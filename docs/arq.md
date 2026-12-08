# Arquitectura de OMniDialer

Cómo encajan **Django**, **OMniDialer** y el **ACD** cuando una campaña sale a discar. El detalle del algoritmo predictivo está en [dialer_modes.md](dialer_modes.md). El contrato de intento multi-ACD está en [adr-dial-attempt-contract.md](adr-dial-attempt-contract.md).

---

## 1. Tres bloques, tres responsabilidades

OMniDialer no abre canales SIP. Django no calcula cuántas llamadas lanzar. El ACD no elige el próximo contacto de la base. Cada bloque es dueño de una parte y se hablan por HTTP, Gearman y Redis.

```text
┌──────────────────────────────────────────────────────────────────────────┐
│ Django (omlapp)                                                          │
│  Campañas, contactos, agentes, reglas, calificaciones, reportes, UI     │
│  Escribe Postgres OML + familias Redis (OML:CAMP, OML:AGENT, rutas)      │
│  Ordena al dialer por HTTP :1440                                         │
│  Lee resultados en Redis (COUNTER, PACING, OML:CALLS, CALLDATA)          │
└───────────────┬──────────────────────────────────────┬───────────────────┘
                │ HTTP                                 │ Redis + Postgres
                ▼                                      ▼
┌───────────────────────────────┐        ┌────────────────────────────────┐
│ OMniDialer                    │ Gearman│ ACD (Asterisk + ari-app)       │
│  dialer_api  + workers        │───────►│  Consume acd-call-processor    │
│  Elige contactos, reserva     │        │  Origina por ARI, cola, AMD,   │
│  cupo, calcula C_dial         │◄───────│  bridge con agente             │
│  Aplica reglas e incidencias  │process-│  Publica eventos normalizados  │
└───────────────────────────────┘ event  └────────────────────────────────┘
                │
                ▼
     Redis DB0 / DB2 / DB3  +  Postgres omnidialer  +  Gearman :4730
```

| Bloque | Dueño de | No hace |
|--------|-----------|---------|
| **Django** | Definición de la campaña, base de contactos, agentes, horarios, reglas de incidencia, calificaciones, reportes y la UI de supervisión | No origina, no lleva el loop de pacing |
| **OMniDialer** | Cuántas llamadas salen ahora, a qué contacto, con qué cupo, y qué pasa con el resultado (reintento, fin, agenda) | No abre canales ni habla ARI |
| **ACD** | El canal real: validar ruta, originar, AMD, cola, entregar a un agente, colgar | No elige el próximo contacto ni decrementa `OML:CALLS` por su cuenta como fuente de verdad |

El bus de trabajos es **Gearman** (puerto 4730). El estado operativo compartido es **Redis**. La configuración durable de campañas y contactos vive en **PostgreSQL** (`omnileads` y `omnidialer`).

---

## 2. Qué guarda cada Redis

Un solo Redis, tres bases. Confundir la DB es la causa típica de “la campaña no disca” o “la supervisión no se mueve”.

| DB | Quién escribe | Para qué |
|----|---------------|----------|
| **0** | Django (regeneración) y ACD (estado vivo) | `OML:AGENT:{id}` (STATUS, TIMESTAMP), `OML:CAMP:{id}` (AMD, cola, nombre), `OML:AMD_CONF:*`, `acd:queue:{id}:waiting`, `acd:cooldown:agent:{id}`, `OML:BLACKLIST`, rutas `OML:OUTR:*` |
| **2** | ACD / streams de eventos | `OML:STREAM:DIALER`, `OML:CALLDATA:CAMP:{id}` (KPIs de conectadas no atendidas que lee Django) |
| **3** | OMniDialer (y fotos que publica el ACD) | `OML:CALLS:{id}:DIALER`, fases `CAMP:{id}:CHANNELS`, `CAMP:{id}:METRICS`, `CAMP:{id}:PACING`, `CAMP:{id}:COUNTER`, `campaigns:active`, índices `PHASE_IDX` / `RESERVE_IDX` / `OML:CALLS:INDEX`, snapshots `OML:ACD:{nodo}:CHANNELS` |

PostgreSQL `omnileads` es la fuente de la configuración (campaña, contactos, agentes). PostgreSQL `omnidialer` es la copia operativa que el worker sincroniza al crear o cambiar la campaña (`campaign`, `contact_in_campaign`, reglas, jobs).

---

## 3. Relación con Django

Django habla con el dialer de dos maneras: **órdenes por HTTP** y **lectura/escritura de estado en Redis**. El cliente es `OmnidialerService` (`ominicontacto_app/services/dialer/omnidialer.py`), elegido cuando `OML_DIALER_ENGINE=omnidialer`.

### Órdenes (plano de control)

`DIALER_HOSTNAME` apunta a `dialer_api` (`:1440`). Cada acción de la UI de campaña se traduce en un POST:

| Acción en OML | POST |
|---------------|------|
| Crear campaña | `/create-campaign/{id}` con `contact-strategy` y `prefix` |
| Editar | `/edit-campaign/{id}` |
| Iniciar / pausar / reanudar / finalizar | `/start-campaign/{id}`, `/pause-campaign/{id}`, `/resume-campaign/{id}`, `/stop-campaign/{id}` |
| Borrar | `/delete-campaign/{id}` |
| Cambiar base | `/change-database/{id}` |
| Agenda de agente | `/add-agenda/{id}` |
| Regla de incidencia (estado o calificación) | `/create-incidence-rule/{id}`, `/delete-incidence-rule/{id}` |
| Calificación que dispara incidencia | `/add-incidence-rule-disposition/{id}` |

La API no ejecuta la lógica: encola el job Gearman del mismo nombre. `start-campaign` y `resume-campaign` vuelven enseguida (`background=True`); el worker hace el trabajo.

Al **crear** o **cambiar la base**, el worker copia desde Postgres OML hacia Postgres `omnidialer` (contactos, estrategia, `max_channels`, `initial_boost_factor`, `initial_predictive_model`). A partir de ahí el loop de discado lee esa copia, no el request HTTP.

### Lo que Django deja en Redis antes de que el dialer disque

La regeneración telefónica de Django (no el dialer) publica en DB0 lo que el pacing y el ACD necesitan para existir:

- `OML:CAMP:{id}`: AMD activo, `WRAPUPTIME`, nombre, parámetros de cola.
- Membresía de agentes y estado `OML:AGENT:{id}` (el ACD lo actualiza en cada transición; Django lo crea/regenera).
- Rutas salientes `OML:OUTR:*`. Si no se regeneró, el ACD rechaza el originate (`RouteValidationFailed`) y el dialer libera el cupo.

Sin esa regeneración, subir workers no hace que la campaña disque.

### Lo que Django lee para supervisar y reportar

No consulta la API para los tableros. Lee Redis:

- DB3 `CAMP:{id}:COUNTER` y `OML:CALLS:{id}:DIALER` → efectuadas, contactadas, pendientes, canales abiertos (`obtener_estado_campana`).
- DB3 `CAMP:{id}:PACING` → modo, gamma, `C_dial`, hit, drop (`obtener_pacing_campana`).
- DB2 `OML:CALLDATA:CAMP:{id}` → conectadas no atendidas (abandon / timeout).

Cuando un agente (o un bot) califica, Django además incrementa `CAMP:{id}:COUNTER` y publica en `OML:STREAM:DIALER`. El WebSocket `channels/omnidialer/<OML_INTERNAL_SECRET>` empuja el panel HTMX del dialer; el mismo secreto autentica el login de la UI admin en `:1440`.

---

## 4. Relación con el ACD

El ACD es otro consumidor y otro productor de Gearman. No comparte proceso con el dialer.

### Ida: dialer → ACD

`process-contact` arma un payload (`command`, `number`, `campaign_id`, `contact_id`, `agent_id`, `metadata` con `attempt_id` si `DIALER_ATTEMPT_ID_ENABLED=true`) y lo encola como **`acd-call-processor`**.

En el ACD, `GearmanListener` (`source/ari-app/infrastructure/gearman_listener.py`) registra esa tarea y `DialingService` origina por ARI:

- `command=dial` sin agente → `dial_to_pstn` (salida de campaña).
- `command=dial` con `agent_id` → `dial_to_agent`.

Antes de abrir el canal, el ACD valida la ruta contra `OML:OUTR:*`. Si falla, no hay canal: publica `RouteValidationFailed` (y un `Dial` `INVALID_NUMBER`) para que el dialer devuelva el contacto y baje el cupo.

### Vuelta: ACD → dialer

`LegacyEventForwarder` (`source/ari-app/services/legacy_forwarder.py`) normaliza eventos ARI de llamadas de dialer (`call_type=2`) y los encola como **`process-event`**. El contrato mínimo es `id_campaign`, `contact_id`, `phone_number`, `type`, `dialstatus` y, cuando existe, `callid` / `attempt_id`.

El dialer, en `process-event`:

1. Mueve la fase del canal (`RINGING` → `WAITING_AGENT` → `ONCALL`) o cierra el intento.
2. Decrementa `OML:CALLS:{id}:DIALER` una sola vez (dedup por contacto/callid).
3. Actualiza `CAMP:{id}:METRICS` (hit, fail técnico, abandono) para el pacer.
4. Aplica la regla de incidencia o marca el contacto como finalizado.
5. Encola `send-reports` para refrescar `CAMP:{id}:COUNTER`.

AMD MACHINE es un solo job `Dial` con `dialstatus=AMD` y `amd_duration` embebido. El ACD no reenvía el `ChannelDestroyed` de ese intento. Así la cola `process-event` no se duplica por cada contestador.

### Foto de canales (la red de seguridad)

Cada nodo ACD publica en DB3:

- `OML:ACD:NODES` y `OML:ACD:NODE:{nodo}:HB`
- `OML:ACD:{nodo}:CHANNELS` y `OML:ACD:{nodo}:RINGING`

El worker `audit-active-channels` suma los nodos con heartbeat fresco y reconcilia el cupo del dialer contra Asterisk. No es la fuente primaria (eso son los eventos); corrige drift. Los guardrails de originación usan la misma foto: si `OML:CALLS` se adelanta mucho a los canales reales, o si `process-event` está atrasado, el loop deja de originar.

El pacing también mira DB0: agentes `READY` ponderados por multi-cola, y excluye a quien tenga `acd:cooldown:agent:{id}` (wrapup del ACD). Un agente en ACW no cuenta como libre.

---

## 5. Recorrido de una llamada

Una campaña ya creada, con contactos sincronizados y telefonía regenerada:

```text
1. Supervisor pulsa Iniciar en Django
      └─ POST /start-campaign/{id}
2. dialer_api encola start-campaign (background)
3. Worker manage-campaign marca la campaña ACTIVE y encola process-campaign
4. Un worker process-campaign toma el lease PROCESS-CAMPAIGN-{id}
      (un solo loop por campaña; el lease se renueva, TTL ~60 s)
5. En cada tick:
      horario ok?
      modo = power | predictive | progressive
      N = cupo de este tick (C_dial o boost), capado por max_channels,
          prioridad entre campañas, CAPS y guardrails
6. Toma N contactos (STATUS_SELECTED_CALL)
7. Por contacto, Lua atómica:
      INCR OML:CALLS:{id}:DIALER + fase RINGING
      si no hay cupo → el contacto vuelve a pendiente y no se disca
8. Encola process-contact
9. Worker process-contact:
      blacklist, campaña activa, horario, prefijo
      encola acd-call-processor
      si Gearman rechaza el enqueue → revierte la reserva
10. ACD origina, corre AMD si corresponde, ofrece a la cola
11. ACD encola process-event en cada hito (Dial, AMD, answer, cuelgue)
12. Worker process-event cierra cupo, métricas y regla de incidencia
13. Django ve el cambio en COUNTER / PACING / CALLDATA y en el WebSocket
```

Si el contacto no conecta con un humano y hay regla, el worker lo deja pendiente con `retry_later`. Si conecta con agente (`ANSWERED_AGENT` / éxito), el contacto queda finalizado. Una agenda (`/add-agenda`) no entra por este loop: la atiende `schedule-agenda` (APScheduler) y, a la hora, vuelve a originar por el mismo contrato con el ACD.

---

## 6. Cómo está partido el dialer

Todos los workers son la misma imagen `dialer_worker`. Lo que cambia es `GEARMAN_JOBS`: cada proceso solo registra los jobs de su rol. Gearman reparte un job entre los workers que lo registraron.

| Réplica | Job | Qué limita |
|---------|-----|------------|
| `dialer-api` | — (HTTP) | Pocas requests de control. Una alcanza |
| `dialer-manage-campaign` | create/start/pause/resume/stop/edit/delete/change-database | Ráfagas de supervisión, no de llamadas |
| `dialer-incidence-rules` | reglas y dispositions | Calificaciones concurrentes |
| `dialer-process-campaign@N` | `process-campaign` | **Cuántas campañas activas a la vez.** El lease hace que cada campaña viva en una sola réplica |
| `dialer-process-contact@N` | `process-contact` | **Originaciones por segundo** (trabajo corto: validar y encolar al ACD) |
| `dialer-process-event@N` | `process-event` | **Eventos de vuelta** (AMD, answer, cuelgue). Es el cuello más común |
| `dialer-scheduler` | `schedule-agenda` | Una sola réplica activa: leader lease con `OML_NODE_ID`. El resto espera |
| `dialer-channel-audit` | `audit-active-channels` | Una. Duplicarla no audita mejor |
| `dialer-send-reports` | `send-reports` | Escritura de contadores |
| `dialer-render-template` | `render-template` | HTML del admin HTMX |
| `obs-prometheus-dialer-pacing` | — | Una. Lee Redis y expone `:7099/metrics` |

Defaults de referencia en el deploy (`ansible/vars.yml`): **5** `process-campaign`, **1** `process-contact`, **3** `process-event`. En `tenants_global.yml` el piso de campaña y de eventos es el mismo orden (5 y 3).

---

## 7. Ejemplos de escala

Escalar es subir la réplica del job que está en cola, no “más contenedores de dialer” en general. Más `process-campaign` con una sola campaña activa no disca más rápido: el lease deja una réplica trabajando y el resto ocioso. El techo de esa campaña es `CAPS`, `max_channels`, los agentes libres y la capacidad del ACD.

### Laboratorio o un solo tenant chico

Pocas campañas, poco AMD, agentes en preview.

| Rol | Réplicas | Por qué |
|-----|----------|---------|
| process-campaign | 2 | Dos campañas pueden correr a la vez; la segunda no espera a la primera |
| process-contact | 1 | CAPS bajo (1–3 originates/s) entra en un worker |
| process-event | 2 | Margen para answer + cuelgue sin backlog |
| Resto | 1 cada uno | API, manage, reglas, scheduler, audit, reports, métricas |

`DIALER_GLOBAL_CAPS=0` (apagado). Guardrails en default.

### Varias campañas simultáneas, tráfico moderado

10–20 campañas activas, progresivo o predictivo ya en régimen, AMD ocasional. Es el perfil de los defaults de Ansible.

| Rol | Réplicas | Por qué |
|-----|----------|---------|
| process-campaign | 5–10 | Una réplica por campaña en loop. Con 12 campañas y 5 réplicas, 7 campañas esperan turno de lease |
| process-contact | 1–2 | El trabajo por originate es corto; subir a 2 si `process-contact` aparece con cola en `gearman status` |
| process-event | 3–6 | Cada llamada genera varios eventos. 3 cubre el default; subir si queued se acerca a 100 |
| ACD | 1 nodo | Mientras `core show channels` y el CPU de Asterisk acompañen el `CAPS` |

Si al pasar de 5 a 10 campañas el `CALLS` no crece y no hay cola Gearman, el límite no es el dialer: faltan agentes `READY` o `max_channels`.

### Ráfaga de originación (muchos canales, poco AMD)

Power dialer o predictivo con hit alto, `CAPS` 10–20, `max_channels` grande.

1. Subir `process-contact` a 2–4. Ahí se valida y se encola `acd-call-processor`.
2. Confirmar que el ACD drena `acd-call-processor` (workers Gearman del ACD y CPU de Asterisk). Más contact workers con el ACD saturado solo alargan la cola de originate.
3. Dejar `process-campaign` en “una por campaña”. Subir `CAPS` en la campaña antes que las réplicas de campaign.
4. Vigilar el guardrail `calls_ast_delta` (default 15). Si Redis va 15 canales por delante de la foto ACD, el loop frena solo: hay que esperar eventos, no sumar workers de campaña.

### Mucho AMD (el caso que llena `process-event`)

Cada contestador es al menos un `process-event`, y el histórico sin el cierre unificado era Dial + Destroy + AmdLatency. Con el cierre actual sigue siendo el camino más ruidoso.

Síntoma: `gearman status` muestra `process-event` en cientos o miles, `OML:CALLS` por encima de los canales Asterisk, y el pacer en `C_DIAL=0` o directamente el guardrail `process_event_backlog` (default: cola ≥ 100 corta el lote).

Orden que funciona:

1. Bajar `CAPS` (y el boost) para que deje de entrar más de lo que sale.
2. Subir `dialer_process_event_replicas` (6, 8, 10) en el inventario y redeploy del rol dialer. Cada réplica es un `dialer_process_event@N`.
3. Recién cuando queued baja de ~100, volver a subir CAPS.
4. No compensar con más `process-campaign`: originan más y empeoran la cola.

Más réplicas de eventos en una VM con pocos vCPU suben el load sin vaciar la cola. Si el CPU de `dialer-process-event-*` ya está pegado, el siguiente paso es más CPU, no el undécimo contenedor.

### Dos hosts de workers

Redis, Postgres y Gearman siguen siendo compartidos (no se particiona la DB3 por host). En el segundo host:

- `GEARMAN_JOB_SERVERS=<ip-gearman>:4730`
- las mismas `REDIS_*` y `POSTGRES_*`
- `OML_NODE_ID` distinto por host (lo usa el leader lease del scheduler)
- `GEARMAN_JOBS` solo con el rol que se quiere descargar, típicamente `process-event` o `process-contact`

El lease de campaña sigue siendo global: dos hosts con `process-campaign` no discan la misma campaña dos veces. El scheduler sigue uno solo; el segundo nodo no encola audits duplicados mientras el primero renueve el lease.

Se pueden declarar varios job servers con `|` (`host1:4730|host2:4730`). Eso reparte clientes; no parte el estado de Redis.

### Más de un ACD

Escalar telefonía es otro eje. Cada Asterisk publica su foto bajo su nodo (`OML:ACD:{nodo}:*`). El dialer suma los nodos con heartbeat y el audit no “elige” un Asterisk para decrementar: el cupo sigue en DB3, los canales viven en el nodo que originó.

Hoy el worker encola `acd-call-processor` al Gearman común; el ACD que tenga ese worker registrado toma el job. Sumar un nodo ACD suma capacidad de canales y de AMD en paralelo, siempre que las rutas (`OML:OUTR`) estén regeneradas en los dos y el guardrail siga viendo heartbeats. El scheduler que reparte por `acd_node_id` todavía no es el camino de producción (ver el ADR).

---

## 8. Qué no se arregla con más réplicas

| Síntoma | Réplica que no ayuda | Dónde mirar |
|---------|----------------------|-------------|
| Una campaña “no avanza” y el resto sí | process-campaign de más | Lease de esa campaña, horario, 0 agentes READY, throttle latched |
| `C_DIAL=0` y `MODE=PREDICTIVE_THROTTLED` | Cualquier worker | Drop sobre `D_max`; ver [dialer_modes.md](dialer_modes.md) y [commands.md](commands.md) |
| Cola `process-event` alta | process-campaign o process-contact | Esos originan más. Hay que drenar eventos o bajar CAPS |
| Canales Asterisk en 0 y `OML:CALLS` alto | process-contact | Eventos atrasados o audit; alinear después de pausar |
| Agendas duplicadas o audit doble | Segunda réplica de scheduler sin lease | `OML_NODE_ID` y un solo líder |
| Métricas Prometheus duplicadas | Segunda copia de `omnidialer_metrics.py` | Una sola réplica scrapeando DB3 |

---

## 9. Dónde está cada pieza en el código

| Pieza | Path |
|-------|------|
| API que recibe a Django | `interface/src/app.py`, `interface/src/dialer/multichannel.py` |
| Registro de jobs y filtro `GEARMAN_JOBS` | `workers/handle-campaign/src/app.py` |
| Loop de campaña, reserva, eventos | `workers/handle-campaign/src/handler/naive.py` |
| Fórmula predictiva | `workers/handle-campaign/src/handler/predictive_pacer.py` |
| Freno por backlog / drift | `workers/handle-campaign/src/handler/origin_guardrails.py` |
| `attempt_id` | `workers/handle-campaign/src/handler/dial_attempt.py` |
| Stream hacia supervisión | `workers/handle-campaign/src/handler/event_stream.py` |
| Exporter Prometheus | `workers/handle-campaign/src/omnidialer_metrics.py` |
| Cliente Django | `ominicontacto_app/services/dialer/omnidialer.py` (repo django) |
| Worker Gearman del ACD | `source/ari-app/infrastructure/gearman_listener.py` (repo acd) |
| Eventos hacia `process-event` | `source/ari-app/services/legacy_forwarder.py` (repo acd) |
| Unidades Quadlet y réplicas | `ansible/roles/dialer/templates/`, `dialer_process_*_replicas` |
