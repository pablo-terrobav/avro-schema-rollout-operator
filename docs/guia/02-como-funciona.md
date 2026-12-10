# 2. Cómo funciona

[Guía](../README.md) · [1. El problema](01-el-problema.md) · **2. Cómo funciona** · [3. Los recursos](03-recursos.md) ·
[4. Los contratos](04-contratos.md) · [5. Las rutas](05-rutas.md)

## La forma: procesos pequeños que se hablan por Kafka

Por cada cluster de Kafka corren seis procesos. Cada uno lee unos topics, decide y publica en el suyo propio, con su
propia identidad de Kafka (mTLS y ACLs: solo puede escribir en su topic). No se llaman entre sí, y no hay base de datos:
**Kafka es la fuente de verdad**, y el estado de cada proceso se reconstruye leyendo sus propios topics al arrancar.

```
   _schemas (SR)        metadata de Kafka (groups, ACLs, topics)       datos de los topics
        │                        │                     │                       │
     watcher                 lineage ◄─────────────────┼───── sampler del wire ┘
        │                        │                   topics
        ▼                        ▼                     ▼
   schemafacts             lineagefacts            topicfacts          HECHOS: lo que pasó
        └────────────────────────┼─────────────────────┘
                                 ▼
                             assessor ──────────►  assessments         JUICIOS: ¿está bien?
                                 ▼
          operador ──órdenes──► coordinator ─────►  rolloutevents      COORDINACIÓN: el proceso
                                 ▼
                             notifier ──────────►  notifications       COMUNICACIÓN: a quién se avisó
```

| Proceso | Qué hace |
|---|---|
| **watcher** | Lee `_schemas` desde el principio, sin consumer group, y mantiene una proyección del Schema Registry. Cada cambio (versión registrada, borrada, compatibilidad cambiada…) es un hecho. Sobrevive a la compactación de `_schemas`: detecta huecos y, si arranca sin historia, publica una foto en lugar de inventar transiciones |
| **lineage** | Pregunta a Kafka quién consume (groups y sus asignaciones) y quién produce (ACL, `describeProducers`) cada topic de tenant. Su *sampler* lee los primeros bytes de los mensajes para saber qué versiones viajan de verdad |
| **topics** | Vigila altas, bajas y cambios de configuración de los topics de tenant |
| **assessor** | Juzga los hechos: clasifica cada versión nueva (FULL, BACKWARD_ONLY, BREAKING…) frente a las anteriores que siguen en uso (lectores y mensajes en los topics, [4](04-contratos.md#assessments-los-juicios)) y aplica las reglas de política |
| **coordinator** | Lleva los rollouts. Valida las órdenes, anuncia, evalúa los acks, vigila plazos, el wire y la monitorización |
| **notifier** | Decide a quién avisar de qué, redacta el aviso y lo entrega (con reintentos). En el lab, el canal es un buzón en ficheros |

Todos son el mismo jar y la misma imagen (`avro-schema-rollout`) en modos distintos. El operador también.

## Tres ideas que lo sostienen

**Event sourcing.** El estado de un rollout no se guarda: se calcula repasando sus eventos en orden, como el saldo de un
extracto bancario. En Kafka **solo hay eventos aceptados, nunca órdenes**: si una orden no vale (liberar antes de
READY), se rechaza con un motivo y no queda nada.

**Ids deterministas.** Cada evento lleva un `eventId` (UUIDv5) calculado de lo que lo identifica, por ejemplo
`bss/_schemas/484/VERSION_REGISTERED`. Si un proceso se relanza y procesa lo mismo otra vez, sale el mismo id y no
publica un duplicado. Por eso los procesos pueden caerse en cualquier momento.

**Hechos, juicios y coordinación separados.** Un hecho no se discute (se registró la v2); un juicio se puede recalcular
si cambian las reglas (la v2 es BACKWARD_ONLY sin rollout). Así, cambiar la política no reescribe la historia.

## El operador: la interfaz para las personas

Sin operador, las órdenes llegan por línea de comandos. Con él, son **recursos de Kubernetes**, y el RBAC de Kubernetes
decide quién puede pedir, confirmar o dispensar:

```
 kubectl apply ─► SchemaRollout (spec) ─► operador ─► ¿qué orden falta? ─► coordinator ─► rolloutevents (Kafka)
                       ▲                                                                       │
                       └──────────────── status = proyección de los eventos ◄──────────────────┘
```

- El `spec` es lo que se pide. El operador compara lo que pide el recurso con el estado reconstruido de Kafka y da,
  como mucho, una orden: pedir, ampliar, liberar, revertir, cancelar.
- El `status` es la **proyección de los eventos de Kafka**, no un estado propio. Va unos segundos por detrás.
- Reconciliar varias veces es seguro: cada orden lleva una clave de idempotencia (el `uid` y la `generation` del
  recurso), así que el mismo recurso en la misma versión da el mismo `eventId`.
- **Borrar un `SchemaRollout` activo no lo cancela en silencio:** un *finalizer* lo convierte en una cancelación
  explícita, que se notifica a los participantes.

Un `SchemaGovernance` por cluster de Kafka despliega la plataforma: los seis procesos, su configuración, la identidad
del operador, los topics de plataforma que falten y los contratos registrados en el Schema Registry. El detalle de los
cuatro recursos está en [3. Los recursos](03-recursos.md).

## Los estados de un rollout

```
                       ┌──────────── cancel (desde cualquier estado antes de liberar) ─────────────┐
                       │                                                                           ▼
 REQUESTED ──approve──► APPROVED ──anuncio──► AWAITING_CONSUMERS ──todos OK──► READY ──liberación──► RELEASED ──sin anomalías──► COMPLETED
                                                  │      ▲                                              │
                                           vence D│      │amplía D                                       └──rollback──► ROLLED_BACK
                                                  ▼      │
                                                 OVERDUE
```

| Estado | Qué significa |
|---|---|
| `REQUESTED` | Pedido. Si la política no exige aprobación (lo normal en el lab), pasa a `APPROVED` en el acto |
| `APPROVED` | El productor puede abrir la ventana BACKWARD y registrar la versión: el assessor no lo denunciará |
| `AWAITING_CONSUMERS` | La versión está registrada y anunciada; se espera a cada participante antes de D |
| `OVERDUE` | Llegó D con pendientes. Se puede ampliar, dispensar o cancelar |
| `READY` | Todos han confirmado o han sido dispensados. **Solo aquí** se puede liberar |
| `RELEASED` | El productor escribe con la versión nueva. Es la fase de monitorización |
| `COMPLETED`, `ROLLED_BACK`, `CANCELLED` | Finales. Dejan el subject libre: solo puede haber un rollout abierto por subject |

## Un rollout de punta a punta

El caso de la demostración 2: el subject `bss.sales.quote.v1-value` está en FORWARD, y el equipo `equipo-sales` quiere
quitar el campo obligatorio `legacyNote`. Hay dos consumidores, `billing-app` y `crm-sync`.

| # | Quién | Qué hace | Qué pasa en Kafka | Estado |
|---|---|---|---|---|
| 0 | — | (antes) el lineage ya ve a los dos groups leyendo el topic | `lineagefacts`: `CONSUMER_GROUP_ATTACHED` ×2 | — |
| 1 | Productor | `kubectl apply` de un `SchemaRollout` con `participants: { auto: true }` | `ROLLOUT_REQUESTED`, `PARTICIPANT_ADDED` ×2 (`OBSERVED`), `ROLLOUT_APPROVED` (`policy:auto`) | `APPROVED` |
| 2 | Productor | Abre la ventana: compatibilidad a `BACKWARD`, registra la v2, vuelve a `FORWARD` | `schemafacts`: dos `COMPATIBILITY_CHANGED` y un `VERSION_REGISTERED`. `assessments`: `BACKWARD_ONLY` cubierto por el rollout, ventana cerrada. **Ninguna violación** | |
| 3 | Sistema | Ve la ventana cerrada con la v2 dentro y anuncia | `ROLLOUT_ANNOUNCED` v2. `notifications`: anuncio a los dos participantes | `AWAITING_CONSUMERS` |
| 4 | `billing-app` | `SchemaRolloutAck` `VERIFIED` con un lector que aún exige `legacyNote` | `CONSUMER_ACK_EVALUATED` **REJECTED**, con el motivo exacto. Aviso a `billing-app` | |
| 5 | `billing-app` | Corrige el lector en el `spec` del ack | `CONSUMER_ACK_EVALUATED` ACCEPTED. Aviso de progreso al productor | |
| 6 | `crm-sync` | `SchemaRolloutAck` `DECLARED` ("estoy listo") | ACCEPTED | |
| 7 | Sistema | Todos han confirmado | `ROLLOUT_READY`. Aviso al productor: "ya puedes liberar" | `READY` |
| 8 | Productor | Despliega y escribe con la v2 | El sampler ve el schema id nuevo: `SCHEMA_ID_FIRST_SEEN`. El coordinador: `ROLLOUT_RELEASED` (`reportedBy = wire-sampler`). **Nadie tiene que decirlo** | `RELEASED` |
| 9 | Sistema | Vigila el lag y los groups durante la ventana; sin anomalías | `ROLLOUT_COMPLETED` (`completedBy = monitoring`) | `COMPLETED` |

Las variantes, cada una con su demostración:

- **Uso prematuro (3):** el productor escribe con la v2 antes de READY. `ROLLOUT_VIOLATION_DETECTED` y el juicio
  `PREMATURE_SCHEMA_USE` (CRITICAL), con aviso a productor, gobierno y pendientes. El rollout sigue: los que faltan aún
  pueden confirmar.
- **Rollback (4):** tras liberar, un consumidor se queda atrás (`ROLLOUT_ANOMALY_DETECTED`, `LAG`), el rollout no se
  cierra solo y el productor revierte (`rollback` en el `spec`). Es seguro: todos leen las dos versiones.
- **Plazo vencido (5):** llega D con pendientes (`ROLLOUT_OVERDUE`) y el productor amplía la fecha en el `spec`.
- **Dispensa y borrado (6):** gobierno dispensa a un participante con un `SchemaRolloutWaiver`; borrar el recurso de un
  rollout activo da una cancelación explícita.
- **Dos clusters (7, solo con el operador):** un rollout en `bss` y otro en `cdr` a la vez, con los mismos consumer
  groups y el mismo namespace de equipo. Cada ack cuenta solo para su rollout y cada aviso se queda en su cluster.
- **Sin rollout (1):** alguien hace la excepción "a mano". `COMPAT_DRIFT` y `UNANNOUNCED_BACKWARD_CHANGE`, y un aviso al
  dueño del dominio.

## Las confirmaciones: tres tipos

Los participantes son **consumer groups que leen un topic**, y ahí caen sistemas muy distintos:

| Tipo | Para quién | Qué comprueba el sistema |
|---|---|---|
| `VERIFIED` | Un consumidor Avro con su propio esquema de lectura (clases generadas) | Que su lector lee la versión nueva y las que quedan en los topics, con la librería de Avro. Si no, `REJECTED` con el motivo |
| `DECLARED` | Un lector sin esquema propio (`GenericRecord`, Kafka Connect, ksqlDB…) | Nada que verificar: queda registrado quién lo afirmó |
| `NOT_AFFECTED` | Algo que no interpreta el contenido (un replicador, un archivador de bytes) | Que traiga justificación |

## Límites conocidos

- **Visibilidad del lineage.** Un consumidor con `assign()` y sin offsets guardados no aparece como participante.
- **`DECLARED` es confianza.** Con metadata nativa no se puede saber con qué esquema lee un consumidor.
- **Las anomalías solo ven lag y groups desaparecidos.** Un consumidor que falla al deserializar y descarta mensajes
  no se detecta.
- **Un rollout por cluster.** El mismo subject en `bss` y en `cdr` son dos rollouts.
- **El operador no comprueba que el namespace de un ack sea el del consumer group** que confirma: sin catálogo no hay
  forma de relacionarlos. Lo limita el RBAC.
- **La política del lab son propuestas** (preaviso de 10 días laborables, ventana de monitorización de 24 h, umbral de
  lag de 1000 mensajes): cada organización decide las suyas.

---

Siguiente: [3. Los recursos](03-recursos.md). El sistema explicado familia a familia, con ejemplos reales del lab, está
en el diario: [`07`](../diario/07-sintesis-e2e.md).
