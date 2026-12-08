# OMniDialer

**OMniDialer** es el marcador automático FLOSS de [OMniLeads (OML)](https://docs.omnileads.net/), diseñado como alternativa nativa a Wombat para orquestar campañas salientes (progresivas, predictivas y power/voicebot), selección de contactos, reglas de incidencia, agendas, reportes y control de canales en tiempo real.

En su arquitectura actual (**OML 3.0**), OMniDialer está completamente **desacoplado de Asterisk/ARI**: la API Flask y los workers Gearman gestionan la lógica de negocio y el pacing, delegando la originación de llamadas al ACD externo vía Gearman (`acd-call-processor`) y consumiendo eventos telefónicos normalizados (`process-event`).

---

## Arquitectura

```text
  OMniLeads (Django) / UI Admin (HTMX)
                  │ HTTP :1440
                  ▼
         ┌─────────────────┐
         │   dialer_api    │  Flask + GearmanClient + login OML_INTERNAL_SECRET
         └────────┬────────┘
                  │ Gearman (:4730)
                  ▼
     ┌─────────────────────────┐          acd-call-processor          ┌─────────────┐
     │     dialer_worker       │ ───────────────────────────────────► │             │
     │  (especializados por    │                                      │ ACD externo │
     │     GEARMAN_JOBS)       │ ◄─────────────────────────────────── │ (Asterisk)  │
     └────┬───────┬───────┬────┘            process-event             └─────────────┘
          │       │       │
          ▼       ▼       ▼
   PostgreSQL   Redis   Redis Streams
   (OML +       (DB0    (DB2: OML:STREAM:DIALER)
    omnidialer)  + DB3)
                  │
                  ▼
       omnidialer_metrics.py  ──► Prometheus (:7099/metrics)
```

### Componentes principales

| Componente | Ruta | Imagen CI | Responsabilidad |
|------------|------|-----------|-----------------|
| **API & UI Admin** | `interface/src/` | `dialer_api` | API REST Flask (`:1440`), cliente Gearman (`GearmanDialer`) y vista web HTMX protegida por sesión (`/login`). |
| **Workers Gearman** | `workers/handle-campaign/src/` | `dialer_worker` | Motor de campañas (`AverageWorker`), pacing predictivo (`predictive_pacer.py`), guardrails (`origin_guardrails.py`), scheduler de agendas/audit (`SchedulerWorker`) y render HTMX. |
| **Exporter Prometheus** | `workers/handle-campaign/src/omnidialer_metrics.py` | `dialer_worker` | Exporta `/metrics` en `:7099` leyendo Redis DB3 (pacing, canales, ACD, contadores) y Redis OML DB0 (agentes, ocupación, cola ACD). |
| **Esquema SQL** | `omnidialer.sql` | — | Esquema PostgreSQL del dialer (`campaign`, `contact_in_campaign`, `incidence_rule_*`, `jobs`, `system_control`). |

### Uso de Redis y PostgreSQL

- **PostgreSQL Dialer (`omnidialer`)**: persistencia de campañas, contactos, estrategias, reglas de incidencia, estadísticas y control de jobs.
- **PostgreSQL OML (`omnileads`)**: lectura/sincronización de configuración de campañas, bases de contactos y membresía de agentes (opcionalmente desde Redis con `DIALER_AGENT_MEMBERSHIP_FROM_REDIS=true`).
- **Redis OML (DB 0)**: estado de agentes (`OML:AGENT:*`), colas ACD (`acd:queue:{id}:waiting`), cooldown post-llamada (`acd:cooldown:agent:{id}`), configuración de campaña/AMD (`OML:CAMP:*`, `OML:AMD_CONF:*`) y blacklist (`OML:BLACKLIST`).
- **Redis Streams (DB 2)**: publicación de eventos en tiempo real en `OML:STREAM:DIALER` para supervisión y UI.
- **Redis Dialer (DB 3)**: estado operativo indexado sin `SCAN`/`KEYS` en rutas calientes (`campaigns:active`, `OML:CALLS:{id}:DIALER`, `OML:CALLS:INDEX`, `OML:CALLS:PHASE_IDX:*`, `OML:CALLS:RESERVE_IDX:*`, `CAMP:{id}:CHANNELS`, `CAMP:{id}:METRICS`, `CAMP:{id}:PACING`, `CAMP:{id}:COUNTER`, fotos live `OML:ACD:*`, leases HA y locks con TTL). Soporta autenticación ACL mediante `REDIS_USERNAME` y `REDIS_PASSWORD`.

---

## Modos de discado, guardrails y contrato ACD

### Modos de discado

En cada ciclo de `process-campaign`, el worker resuelve el modo de la campaña en orden de prioridad:

1. **`power`**: activo si `CUSTOMDIALERDST != '0'` o `VOICEBOT=true` (llena hasta `max_channels` sin depender de agentes).
2. **`predictive`**: activo si `campaign.initial_predictive_model = true` y `DIALER_PREDICTIVE_ENABLED = true`. Calcula `C_dial` en base a `A_free`, `A_expected` (probabilidad de liberación `P_lib` sobre horizonte `t_ring = ART + AMD`), `C_ringing`, `C_waiting`, `P_hit` (EWMA), `DROP_RATE_EWMA` simétrico, factor `γ`, warm-up por `ATT_COUNT`, `DIALER_MAX_DIAL_RATIO` y kill-switch con histéresis (`THROTTLE_LATCH`).
3. **`progressive`**: `target = A_free × initial_boost_factor` (o progresivo estricto `R=1` durante warm-up, fallback o kill-switch).

Detalle matemático y parámetros completos en [`docs/dialer_modes.md`](docs/dialer_modes.md).

### Guardrails de originación (P0)

Con `DIALER_ORIGIN_GUARDRAILS_ENABLED=true` (default), `process-campaign` frena el lote `CAPS` automáticamente si detecta degradación:

- Backlog de `process-event` en Gearman `>= DIALER_GUARDRAIL_PROCESS_EVENT_QUEUED_MAX` (sondeo en hilo daemon sin bloquear el loop).
- Desfase `OML:CALLS − Ast` (foto ACD live) `> DIALER_GUARDRAIL_CALLS_AST_DELTA_MAX`.
- Desfase `phase_total − OML:CALLS` `> DIALER_GUARDRAIL_PHASE_CALLS_DELTA_MAX`.
- Techo global tenant-wide de originaciones por segundo (`DIALER_GLOBAL_CAPS`).
- Validación opcional de conectividad Redis/Gearman al arranque (`DIALER_REQUIRE_ENDPOINTS=true`).

### Contrato con ACD y AMD

- **Originación**: el worker reserva cupo atómicamente vía Lua en Redis DB3, genera `attempt_id` (`DIALER_ATTEMPT_ID_ENABLED=true`) y encola `acd-call-processor` en Gearman.
- **Eventos de retorno**: el ACD publica eventos normalizados hacia `process-event` (`Dial` con `ANSWER`, `BUSY`, `NOANSWER`, `CONGESTION`, `TIMEOUT`, `CHANUNAVAIL`, `INVALID_NUMBER`, `CANCEL`, `AMD`, `EXIT_SHORTCALL`, `EXIT_ABANDON`, `EXIT_TIMEOUT`, `ChannelDestroyed`, `RouteValidationFailed`, `AmdLatency`).
- **AMD optimizado**: en detecciones `AMD` (MACHINE), el ACD envía un único job `Dial`/`AMD` con `amd_duration` embebido (evitando fan-out de `ChannelDestroyed`/`AmdLatency`); el dialer aplica deduplicación de decrementos y soporta AMD y `EXIT_TIMEOUT` en reglas de incidencia. Ver [`docs/adr-dial-attempt-contract.md`](docs/adr-dial-attempt-contract.md).

---

## Topología de workers y despliegue

El despliegue completo del stack (PostgreSQL, Redis, Gearman, ACD, Nginx y OMniDialer) se orquesta desde el repositorio padre **`omldeploytool`**:

- **Desarrollo / QA local**: Docker Compose (`docker-compose/test-env` o `dev-env`).
- **Producción multi-tenant**: Ansible + Podman Quadlet + systemd (`ansible/roles/dialer/` y `ansible/roles/observability_prometheus/`).

### Especialización de workers (`GEARMAN_JOBS`)

Todos los workers comparten la imagen `dialer_worker` (`workers/handle-campaign/src/Dockerfile`, Python 3.12 Alpine) y se especializan filtrando la variable `GEARMAN_JOBS` (separada por `|`):

| Rol / Servicio | Jobs en `GEARMAN_JOBS` | Escalado típico |
|----------------|------------------------|-----------------|
| `process-campaign` | `process-campaign` | Replicable (N instancias; exclusión por campaña vía lease Redis con TTL) |
| `process-contact` | `process-contact` | Replicable (N instancias) |
| `process-event` | `process-event` | Replicable (N instancias según tasa de eventos/AMD) |
| `manage-campaign` | `create-campaign\|start-campaign\|pause-campaign\|resume-campaign\|stop-campaign\|edit-campaign\|delete-campaign\|change-database` | 1+ |
| `incidence-rules` | `add-incidence-rule-disposition\|create-incidence-rule\|update-incidence-rule\|delete-incidence-rule` | 1+ |
| `schedule-agenda` | `schedule-agenda` (inicia también `SchedulerWorker` con leader lease HA vía `OML_NODE_ID` para encolar audits periódicos) | 1+ (activo/pasivo por lease) |
| `channel-audit` | `audit-active-channels` | 1 |
| `send-reports` | `send-reports` | 1+ |
| `render-template` | `render-template` | 1+ |

### Levantar un worker adicional standalone

Para agregar un worker apuntando a un Gearman/Redis/Postgres existente (en el mismo host o remoto), configurar `.env` con `GEARMAN_JOB_SERVERS`, `GEARMAN_JOBS`, `REDIS_*` y `POSTGRES_*`, y ejecutar:

```bash
docker compose -f docker-compose-single-worker.yml up -d
```

También existen scripts auxiliares para spawns rápidos en Docker local: `add-worker-short-jobs.bash`, `add-worker-long-jobs.bash` y `add-worker-single-job.bash`.

---

## API HTTP y UI Admin

La API Flask escucha en `0.0.0.0:1440` (`interface/src/app.py`).

### Autenticación de la vista Admin

Las rutas de interfaz web (`/` y `/htmx/*`) requieren sesión autenticada mediante `/login` usando `OML_INTERNAL_SECRET`. La sesión utiliza cookie `HttpOnly` / `SameSite=Lax` y la conexión WebSocket de tiempo real autentica contra `WEBSOCKET_SERVER` usando el mismo secreto.

### Endpoints principales

| Grupo | Método y ruta | Descripción |
|-------|---------------|-------------|
| **Campañas** | `POST /create-campaign/<id_campaign>` | Crea campaña (`contact-strategy`, `prefix` opcional). |
| | `POST /edit-campaign/<id_campaign>` | Actualiza estrategia de contacto. |
| | `POST /start-campaign/<id_campaign>` | Inicia campaña (`sync-omnileads` opcional por form). |
| | `POST /pause-campaign/<id_campaign>` | Pausa campaña (`sync-omnileads` opcional). |
| | `POST /resume-campaign/<id_campaign>` | Reanuda campaña pausada. |
| | `POST /stop-campaign/<id_campaign>` | Finaliza campaña (`sync-omnileads` opcional). |
| | `POST /delete-campaign/<id_campaign>` | Elimina campaña. |
| | `POST /change-database/<id_campaign>` | Cambia la base de contactos de una campaña. |
| **Incidencias / AMD** | `POST /create-incidence-rule/<id_campaign>` | Crea regla de incidencia (por estado o calificación). |
| | `POST /update-incidence-rule/<id_campaign>` | Actualiza regla de incidencia. |
| | `POST /delete-incidence-rule/<id_campaign>` | Elimina regla de incidencia. |
| | `POST /add-incidence-rule-disposition/<id_campaign>` | Registra calificación para evaluación de reglas. |
| | `POST /add_amd_event` | Registra evento AMD (`disposition_option: -2`). |
| **Agendas** | `POST /add-agenda/<id_campaign>` | Programa llamada agendada (`schedule-agenda`). |
| **UI Admin (HTMX)** | `GET /`, `GET/POST /login`, `GET /logout` | Panel de administración del dialer. |
| | `GET /htmx/init`, `GET /htmx/stats/<id_campaign>` | Estado inicial y estadísticas de campaña. |
| | `GET /htmx/stats/inner/<id_campaign>` | Contadores de campaña (auto-refresh). |
| | `GET /htmx/pacing/<id_campaign>` | Métricas de pacing predictivo en vivo. |
| | `POST /htmx/manage-dialer/` | Acciones globales (`start`, `stop`, `restart`). |

Los fallos o timeouts de jobs síncronos en Gearman devuelven `502 Bad Gateway` con detalle en JSON (`DialerJobError`). Ver ejemplos de requests en `testing/restclient/`, `testing/curls/endpoints.txt` y referencia extendida en [`interface/API.md`](interface/API.md) (considerar `interface/src/app.py` como fuente de verdad).

---

## Variables de entorno principales

### Core, conexiones y seguridad

| Variable | Default | Descripción |
|----------|---------|-------------|
| `GEARMAN_JOB_SERVERS` | `""` | Servidores Gearman separados por `\|` (ej. `gearman:4730`). |
| `GEARMAN_JOBS` | `""` | Jobs registrados por el worker separados por `\|`. |
| `OML_INTERNAL_SECRET` | `""` | Secreto interno compartido para login Admin y WebSocket OML. |
| `WEBSOCKET_SERVER` | `""` | URL base del canal WebSocket OML (sin secreto). |
| `OML_NODE_ID` | hostname | Identidad de nodo HA (leader lease del scheduler y locks). |
| `REDIS_OML_SERVER` / `REDIS_OML_PORT` | `oml-redis` / `6379` | Redis OML (DB0 estado, DB2 streams). |
| `REDIS_DIALER_SERVER` / `REDIS_DIALER_PORT` / `REDIS_DIALER_DB` | `omnidialer-redis` / `6380` / `3` | Redis operativo del dialer. |
| `REDIS_USERNAME` / `REDIS_PASSWORD` | `omnileads` / `""` | Credenciales ACL Redis (si `REDIS_PASSWORD` está vacío, sin auth). |
| `POSTGRES_OML_*` / `POSTGRES_DIALER_*` | ver `naive.py` | Conexiones a PostgreSQL OML y Dialer (`SERVER`, `PORT`, `USER`, `PASSWORD`, `DB`). |
| `PYTHON_LOGLEVEL` | `INFO` | Nivel de logging (`debug`, `info`, `warning`, `error`). En prod preferir `warning`/`info`. |

### Pacing, rate-limit, audit y guardrails

| Variable | Default código | Descripción |
|----------|----------------|-------------|
| `CAPS` | `3` | Máximo de originaciones por segundo por campaña. |
| `TIME_BETWEEN_CALLS` | `0.5` | Espera (s) entre ciclos idle en modos no predictivos. |
| `DIALER_PREDICTIVE_ENABLED` | `true` | Kill-switch global del modo predictivo (`false` → progresivo R=1). |
| `DIALER_MAX_ABANDON_RATE` | `0.03` | Techo de abandono (`D_max`) que gobierna `γ` y el latch. |
| `DIALER_WARM_UP_SAMPLE_SIZE` | `50` | Mínimo de `ATT_COUNT` en progresivo antes de entrar en predictivo. |
| `DIALER_PREDICTIVE_TICK_MS` | `1000` | Cadencia (ms) del ciclo predictivo cuando no hay contactos. |
| `DIALER_MAX_DIAL_RATIO` | `5` | Tope duro de sobremarcado (`C_dial ≤ floor(A_net × ratio) − C_ringing`). |
| `DIALER_AGENT_MEMBERSHIP_FROM_REDIS` | `false` | Lee membresía de agentes y campañas activas desde Redis en lugar de SQL. |
| `DIALER_CHANNEL_AUDIT_INTERVAL_SEC` | `60` | Cadencia (s) de reconciliación de canales contra snapshots ACD. |
| `DIALER_PROCESS_CAMPAIGN_LOCK_TTL_SEC` | `60` | TTL (s) del lease renovable `PROCESS-CAMPAIGN-{id}`. |
| `DIALER_ORIGIN_GUARDRAILS_ENABLED` | `true` | Habilita backpressure por cola `process-event`, drift `CALLS−Ast`/fases y `GLOBAL_CAPS`. |
| `DIALER_GUARDRAIL_PROCESS_EVENT_QUEUED_MAX` | `100` | Umbral de cola `process-event` para pausar lote CAPS. |
| `DIALER_GUARDRAIL_CALLS_AST_DELTA_MAX` | `15` | Umbral de delta `OML:CALLS − Ast`. |
| `DIALER_GUARDRAIL_PHASE_CALLS_DELTA_MAX` | `20` | Umbral de delta `phase_total − OML:CALLS`. |
| `DIALER_GLOBAL_CAPS` | `0` | Límite global de originaciones/s across workers (`0` = desactivado). |
| `DIALER_REQUIRE_ENDPOINTS` | `false` | Si `true`, falla el arranque del worker si Redis o Gearman no responden. |
| `DIALER_ATTEMPT_ID_ENABLED` | `true` | Genera y propaga `attempt_id` en metadata de `acd-call-processor`. |

Ver listado exhaustivo de variables de tuning en `workers/handle-campaign/src/settings/default.py` y [`docs/dialer_modes.md`](docs/dialer_modes.md).

---

## Observabilidad

### Exporter Prometheus (`omnidialer_metrics.py`)

El módulo `workers/handle-campaign/src/omnidialer_metrics.py` corre como proceso standalone (una réplica, sin dependencia de Gearman) y expone `/metrics` en el puerto `DIALER_METRICS_PORT` (default `7099`):

```bash
python3 workers/handle-campaign/src/omnidialer_metrics.py
```

Variables del exporter: `REDIS_DIALER_*`, `REDIS_OML_*`, `REDIS_USERNAME`, `REDIS_PASSWORD`, `DIALER_METRICS_PORT` (`7099`), `DIALER_METRICS_ADDR` (`0.0.0.0`), `DIALER_METRICS_DISCOVERY_SCAN_SEC` (`300`).

Métricas principales expuestas:
- **Canales y ACD**: `omnidialer_campaign_calls`, `omnidialer_campaign_max_channels`, `omnidialer_campaign_channels{phase}`, `omnidialer_campaign_acd_channels`, `omnidialer_campaign_acd_ringing`, `omnidialer_campaign_acd_queue_waiting`.
- **Pacing predictivo**: `omnidialer_campaign_c_dial`, `omnidialer_campaign_gamma`, `omnidialer_campaign_p_hit`, `omnidialer_campaign_drop_rate_ewma`, `omnidialer_campaign_a_free`, `omnidialer_campaign_a_expected`, `omnidialer_campaign_throttle_latched`, `omnidialer_campaign_mode`.
- **Contadores de sesión**: `omnidialer_campaign_counter{name}` (`ATTEMPTED_CALLS`, `ANSWERED_PSTN`, `ANSWERED_AGENT`, `AMD`, `EXIT_ABANDON`, `EXIT_TIMEOUT`, `ORIGINATE_FAILED`, etc.).
- **Agentes OML**: `omnidialer_agents_by_status{status}`, `omnidialer_agents_occupancy_ratio`, `omnidialer_agents_ready_wait_avg_seconds`, `omnidialer_agents_ready_wait_max_seconds`.

Para monitoreo live desde consola (Podman o Docker Compose) y procedimientos de diagnóstico, ver [`docs/commands.md`](docs/commands.md).

---

## Desarrollo, tests y CI/CD

### Tests unitarios e integración

El runner recomendado es `./run_tests.sh`, que levanta PostgreSQL 14, Redis 7 y Gearman con `docker-compose-test.yml` y `.env-tests`, montando `workers/handle-campaign/src` en `/app` (no requiere rebuild salvo cambios en `requirements.txt`):

```bash
# Suite principal (tests + handler.tests_event_stream)
./run_tests.sh

# Ejecutar un módulo o clase puntual
./run_tests.sh tests.PredictiveConstantsTests
./run_tests.sh test_omnidialer_metrics
./run_tests.sh handler.test_origin_guardrails

# Forzar rebuild de imagen de test
BUILD_IMAGE=true ./run_tests.sh

# Gestionar dependencias manualmente
./run_tests.sh --up
./run_tests.sh --down
```

*(Los scripts legacy `run-tests.sh` y `run-tests.bash` siguen presentes por compatibilidad con CI/flujos anteriores.)*

### Linter (`flake8`)

```bash
# En contenedor Docker (monta el repo en solo lectura)
./run_linter.sh

# Local (igual que en CI; max-line-length = 100 según .flake8)
flake8 --config=.flake8 interface/src workers/handle-campaign/src --statistics --count
```

### Pipeline CI/CD (`.gitlab-ci.yml`)

- Construye y publica únicamente las imágenes **`dialer_api`** (`interface/src/Dockerfile`) y **`dialer_worker`** (`workers/handle-campaign/src/Dockerfile`) en Python 3.12 (`linux/amd64`, con soporte multi-arch `arm64` opcional mediante `ARM64=true`).
- Ejecuta escaneos de seguridad y calidad: **SonarQube**, **Trivy**, **Gitleaks**, **OWASP Dependency-Check** (controlable vía `SKIP_OWASP`) y **SAST** + **flake8** + **unit tests** cuando `FULL=true`.

---

## Utilidades operativas y Troubleshooting

### Scripts de operación

| Script | Ubicación | Uso |
|--------|-----------|-----|
| `admin.py` | `interface/src/admin.py` | Control CLI del dialer (`start`, `stop`, `restart`) cuando no se puede acceder a la UI web. |
| `remove-locks.py` | `workers/handle-campaign/src/remove-locks.py` | Limpieza de emergencia de locks `*PROCESS*` en Redis DB3. |
| `backfill_calls_indices.py` | `workers/handle-campaign/src/backfill_calls_indices.py` | Migración idempotente única para poblar índices `PHASE_IDX`, `RESERVE_IDX` y `OML:CALLS:INDEX` en DB3 tras actualizar desde versiones previas (`--dry-run` disponible). |

### Problemas frecuentes

- **Campaña reporta *"already running"* tras caída abrupta de un worker**: los locks `PROCESS-CAMPAIGN-{id}` usan lease con TTL (`DIALER_PROCESS_CAMPAIGN_LOCK_TTL_SEC`, default 60 s) y se liberan solos al expirar. Si necesitás forzar limpieza inmediata, ejecutar `python3 remove-locks.py` dentro de un contenedor worker.
- **Originación frenada o `C_DIAL=0` en predictivo**: verificar en `CAMP:{id}:PACING` y logs del worker si el pacer entró en `PREDICTIVE_THROTTLED` (latch por `DROP_RATE_EWMA >= D_max`) o si saltó un guardrail P0 (`process_event_backlog`, `calls_ast_delta`, `phase_calls_delta`). Ver secuencias de diagnóstico y remediación en [`docs/commands.md`](docs/commands.md).
- **Desfase `OML:CALLS` vs canales reales en Asterisk**: revisar cola Gearman `process-event` y estado de `audit-active-channels` (`OML:ACD:NODES` / heartbeats). En emergencias, seguir la secuencia de pausa + alineación documentada en [`docs/commands.md`](docs/commands.md).
- **Login Admin rechazado (`/login`)**: confirmar que `OML_INTERNAL_SECRET` esté configurado y coincida entre `dialer_api` y el stack OML.

---

## Documentación relacionada

- [`docs/arq.md`](docs/arq.md) — Bloques Django, dialer y ACD, recorrido de una llamada y cómo escalar.
- [`docs/dialer_modes.md`](docs/dialer_modes.md) — Modos de discado y algoritmo predictivo en detalle.
- [`docs/commands.md`](docs/commands.md) — Runbook operativo de monitoreo live, Redis DB3, Gearman, Podman/Compose y emergencias.
- [`docs/adr-dial-attempt-contract.md`](docs/adr-dial-attempt-contract.md) — ADR del contrato `DialAttempt` / `AttemptResult` multi-ACD.
- [`docs/informe.md`](docs/informe.md) — Informe técnico de arquitectura y backlog de mejoras.
- [`interface/API.md`](interface/API.md) — Contrato HTTP detallado de `dialer_api`.
- [`Changelog.md`](Changelog.md) — Evolución de OMniDialer hacia OML 3.0.
