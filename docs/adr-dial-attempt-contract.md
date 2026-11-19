# ADR: DialAttempt / AttemptResult (multi-ACD)

**Estado:** propuesto (norte).  
**Esta iteración:** M0 aditivo verificado en compose (`attempt_id` reserve +
metadata + eco process-event) + M1–M2 parcial verificado en soak lab (un finalize
Gearman por AMD MACHINE; ACD skip Destroy; dialer DECR+dedup / no re-send-reports).
Sin ACK ni `credit_token`. El cupo sigue keyed por contact/callid.

## Contexto

El dialer y N Asterisk (ACD) se desacoplan por Gearman. Hoy el cupo
(`OML:CALLS`) se correlaciona con `contact_id` / `callid` / fases, y un intento
AMD puede generar Dial + ChannelDestroyed (+ AmdLatency). El fan-out satura
`process-event` bajo AMD alto.

## Decisión (norte)

Contrato mínimo centrado en `attempt_id` (ULID/UUIDv7, dialer-owned):

1. **DialAttempt** — dialer → ACD (con `credit_token` de reserva previa).
2. **AttemptAck** — ACD → dialer (accepted/rejected, &lt; ~2 s).
3. **AttemptResult** — ACD → dialer (un cierre de negocio idempotente por
   `attempt_id`; `release_credit` → FINALIZE en dialer).

Reglas:

- Ningún DECR de cupo sin `attempt_id`; ningún segundo finalize con el mismo id.
- ACD **nunca** decrementa `OML:CALLS`; solo emite Ack/Result.
- Multi-ACD: dialer elige `acd_node_id`; estado compartido solo en Redis dialer.

## Migración

| Fase | Qué |
|------|-----|
| M0 | Generar/propagar `attempt_id` en reserve + metadata Gearman |
| **M1** | ACD: un job de cierre AMD MACHINE (`Dial AMD` + `amd_duration`) |
| **M2** | Dialer: finalize/DECR dedup; Destroy no-op si ya cerrado |
| M3 | AttemptAck + timeout de ACK |
| M4 | Apagar fan-out legacy como fuente de cupo |
| M5 | Scheduler multi-`acd_node_id` + reject por overload |

**Hecho (M0 aditivo + M1–M2 parcial):**

- M0: dialer genera `attempt_id` en `RESERVE_OK` (`OML:ATTEMPT:{camp}:{contact}`),
  lo manda en `metadata` de `acd-call-processor`; ACD lo guarda en pending dial
  y lo ecoa opcionalmente en Dial / ChannelDestroyed / Dial AMD. Flag
  `DIALER_ATTEMPT_ID_ENABLED` (default true). **No** cambia DECR/cupo.
- ACD no reenvía `ChannelDestroyed` a `process-event` tras Dial AMD
  (`pstn_reported_store` con `credit_via_dial_amd`).
- Dialer: Destroy sin DECR no encola `send-reports`; marker contacto corto
  cruza Dial con callid ↔ Destroy sin callid.

**Fuera de scope aún:** AttemptAck, `credit_token`, DECR keyed por `attempt_id`,
rewrite del pacer, multi-`acd_node_id`.

## Consecuencias

- Menos jobs por intento AMD → cola `process-event` más chica bajo soak.
- El audit de canales sigue como red de seguridad, no como verdad primaria.
- El contrato completo requiere ventana de diseño + tests; no es apaga-fuegos
  de campaña.
