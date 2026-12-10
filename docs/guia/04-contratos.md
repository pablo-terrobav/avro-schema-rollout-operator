# 4. Los contratos

[Guía](../README.md) · [1. El problema](01-el-problema.md) · [2. Cómo funciona](02-como-funciona.md) ·
[3. Los recursos](03-recursos.md) · **4. Los contratos** · [5. Las rutas](05-rutas.md)

Todo lo que el sistema sabe y decide queda en **seis familias de eventos Avro**, cada una en su topic del cluster que
observa. Son la interfaz pública del sistema: cualquiera con permiso de lectura puede construir encima (un panel, un
archivo, otro proceso).

| Capa | Familia | Topic (en `bss`) | La escribe | Clave | Retención |
|---|---|---|---|---|---|
| Hechos | `schemafacts` | `bss.platform.schemafacts.v1` | watcher | subject | Infinita |
| Hechos | `lineagefacts` | `bss.platform.lineagefacts.v1` | lineage | subject | Infinita |
| Hechos | `topicfacts` | `bss.platform.topicfacts.v1` | topics | subject | Infinita |
| Juicios | `assessments` | `bss.platform.assessments.v1` | assessor | subject | Infinita |
| Coordinación | `rolloutevents` | `bss.platform.rolloutevents.v1` | coordinator | `rolloutId` | Infinita (event sourcing) |
| Comunicación | `notifications` | `bss.platform.notifications.v1` | notifier | `rolloutId` | 90 días |

Los esquemas están en [`contract/avro/`](../../contract/avro/), y cada versión registrada se guarda en
[`contract/history/`](../../contract/history/). El módulo `contract` genera las clases Java, y su test
`ContractHistoryTest` comprueba, sin Schema Registry, que cada contrato tiene su copia al día y que una versión anterior
puede leer el actual (lo que exige `FORWARD_TRANSITIVE`).

## Las convenciones

- **Clave por subject.** En hechos y juicios, la clave es el subject (`bss/sales/quote/v1`): todo lo que pasa sobre un
  contrato llega en orden a la misma partición, venga del Schema Registry, del lineage o de los topics. En rollouts y
  avisos, el `rolloutId`.
- **Una cabecera común** (`header`): `eventId`, `eventType`, `occurredAt` (cuándo pasó), `observedAt` (cuándo lo vio el
  proceso; en `assessments`, cuándo se vio el hecho juzgado, así una reevaluación no parece reciente), `source`, `sourcePosition` (de dónde sale: `_schemas@bss:0:17`), `correlationId` y `causationId` (el
  evento que lo provocó).
- **`eventId` determinista** (UUIDv5) a partir de lo que identifica al evento. Releer la fuente da los mismos ids: no
  hay duplicados aunque un proceso se relance.
- **"Sobre con ranuras opcionales."** Un solo record por familia, con una ranura `[null, Detalle]` por tipo de evento.
  En cada mensaje solo hay una llena, la que dice `eventType`. Una unión de tipos (`data: [A, B]`) rompería FORWARD al
  añadir un tipo; una ranura opcional nueva, no.
- **Todos los enums llevan `UNKNOWN` como default.** Un lector con un esquema viejo que recibe un tipo nuevo lo lee como
  `UNKNOWN` y lo ignora, en lugar de fallar. Por eso `UNKNOWN` nunca se emite.
- **Los contratos se gobiernan en `FORWARD_TRANSITIVE`**: la misma disciplina que el sistema pide a los demás. Solo se
  añaden ranuras, campos con default y símbolos de enum. El `SchemaGovernance` (o `setup`, en Compose) los registra.
- **Identidades técnicas, no datos personales.** Los eventos llevan consumer groups, principals y direcciones lógicas
  (`owner-sales`), no correos.

## Las seis familias

### `schemafacts`: lo que pasa en el Schema Registry

| Tipo | Qué cuenta |
|---|---|
| `VERSION_REGISTERED` | Una versión nueva, con su schema id, sus huellas y el esquema completo (`schemaText`) |
| `VERSION_SOFT_DELETED`, `VERSION_HARD_DELETED` | Un borrado de versión |
| `COMPATIBILITY_CHANGED` | La compatibilidad de un subject (o la global) cambia, de y a |
| `MODE_CHANGED` | El modo del subject (`READWRITE`, `READONLY`, `IMPORT`) |
| `SUBJECT_DELETED` | Un subject entero borrado |
| `STATE_OBSERVED` | Una foto del estado de un subject. Se emite al arrancar sin historia: `_schemas` puede estar compactado y las transiciones que se reconstruirían serían falsas |
| `SOURCE_GAP_DETECTED` | Faltan offsets de `_schemas` desde el último hecho publicado: el cleaner compactó con el watcher parado |

Dos huellas por versión: `fingerprint` (la forma canónica de Avro: la estructura) y `contentFingerprint` (el esquema
completo). Hace falta la segunda porque la forma canónica descarta los defaults, y dos esquemas que solo difieren en un
default tienen la misma estructura pero no la misma compatibilidad.

### `lineagefacts`: quién produce, quién consume y qué viaja

| Tipo | Qué cuenta |
|---|---|
| `CONSUMER_GROUP_ATTACHED`, `CONSUMER_GROUP_DETACHED` | Un group empieza o deja de leer un topic de tenant del subject (por asignación u offsets) |
| `PRODUCER_EVIDENCE_OBSERVED`, `PRODUCER_EVIDENCE_WITHDRAWN` | Indicios de quién produce: una ACL de escritura, un productor activo (`describeProducers`) |
| `SCHEMA_ID_FIRST_SEEN`, `SCHEMA_ID_RETIRED` | El sampler ve por primera vez un schema id en los mensajes, o deja de verlo en una lectura exhaustiva |

Es observación, con nivel de confianza y evidencias, no certeza: lo que la metadata nativa deja ver.

### `topicfacts`: la vida de los topics de tenant

| Tipo | Qué cuenta |
|---|---|
| `TOPIC_CREATED` | Un topic de tenant aparece (`baseline` si ya existía en la primera foto) |
| `TOPIC_DELETED` | Desaparece |
| `TOPIC_CONFIG_CHANGED` | Cambia su configuración propia (p. ej. `retention.ms`), de y a |
| `TOPIC_PARTITIONS_INCREASED` | Se añaden particiones |

### `assessments`: los juicios

| Tipo | Qué cuenta |
|---|---|
| `SCHEMA_CHANGE_CLASSIFIED` | La clasificación de una versión nueva (`FULL`, `BACKWARD_ONLY`, `FORWARD_ONLY`, `BREAKING`, `NO_BASELINE`) frente a la anterior (`vsPrevious`), a las vivas (`vsLive`), a todas incluidas las borradas (`vsAll`) y a **lo que está en uso** (`vsInUse`, la que deciden las reglas: abajo), con los motivos y el rollout que la cubre, si lo hay |
| `POLICY_VIOLATION_DETECTED` | Una regla incumplida, con gravedad (`INFO`, `WARNING`, `CRITICAL`) |
| `COMPAT_WINDOW_CLOSED` | Una ventana fuera de política (p. ej. BACKWARD) se abrió y se cerró: cuánto duró y qué se registró dentro |
| `SUBJECT_FLOOR_CHANGED` | El suelo del subject (la versión más antigua que queda en los topics) cambia |

Un juicio no es un hecho: lleva la versión de las reglas (`rulesetVersion`, hoy la 3) y los eventos en los que se
basa, y se puede recalcular.

**Lo que está en uso (`vsInUse`).** Una versión nueva puede romper dos cosas, y cada una se compara con un conjunto
distinto, el que había en el instante en que se registró:

| Mitad | Pregunta | Se compara con | Si no se sabe |
|---|---|---|---|
| `readers` | ¿Los consumidores de hoy leerán los datos nuevos? (FORWARD) | Las vivas desde la **base**: la versión del último rollout `COMPLETED` del subject, que certifica que nadie lee ya con una anterior | Todas las vivas |
| `data` | ¿Los consumidores actualizados leerán los mensajes que quedan en el topic? (BACKWARD) | Todas las versiones, también las borradas, desde el **suelo del wire** | Las vivas y las borradas por encima de la base |

Así, tras un rollout BACKWARD completado, los cambios siguientes no se comparan con lectores que ya no pueden existir,
y borrar las versiones de debajo de la base es limpieza. Cada mitad dice de dónde sale (`basis`: `COMPLETED_ROLLOUT`,
`WIRE_FLOOR` o `ALL_LIVE`), y los avisos lo cuentan. El porqué, en el diario de la [fase 8](../diario/08-fases.md).

| Regla | Gravedad | Cuándo salta |
|---|---|---|
| `UNANNOUNCED_BACKWARD_CHANGE` | WARNING | Una versión `BACKWARD_ONLY` frente a lo que está en uso, sin un rollout aprobado que la cubra |
| `BREAKING_CHANGE` | CRITICAL | Una versión incompatible en los dos sentidos frente a lo que está en uso |
| `SOFT_DELETE_BYPASS` | CRITICAL | Pasa frente a los lectores en uso, pero no contando las versiones borradas por encima de la base: alguien borró una que aún podía tener lectores para que no se comparase |
| `COMPAT_DRIFT` | WARNING / CRITICAL | La compatibilidad deja de ser `FORWARD*` o `FULL*` (CRITICAL si es `NONE`). Bajar el subject a BACKWARD con un rollout aprobado es la excepción autorizada |
| `SUBJECT_WITHOUT_EXPLICIT_COMPAT` | WARNING | Una versión en un subject sin compatibilidad propia: depende de la global |
| `PREMATURE_SCHEMA_USE` | CRITICAL | En el wire aparece una versión `BACKWARD_ONLY` antes de que su rollout llegue a READY |
| `TOPIC_DELETED_WITH_CONSUMERS` | WARNING | Se borra un topic de tenant con groups vinculados |
| `TENANT_ADDED_DURING_ROLLOUT` | WARNING | Aparece un topic de tenant nuevo de un subject con un rollout abierto |
| `UNBOUNDED_RETENTION` | INFO | Un topic de tenant con retención infinita: su suelo nunca subirá |

### `rolloutevents`: la coordinación

El estado de cada rollout es el *fold* de sus eventos, y en el topic solo hay eventos aceptados.

| Tipo | Qué cuenta |
|---|---|
| `ROLLOUT_REQUESTED`, `ROLLOUT_APPROVED` | La petición (subject, fecha D, dueño, motivo, participantes) y su aprobación (`policy:auto` si no la exige la política) |
| `PARTICIPANT_ADDED` | Un participante, declarado en la petición u observado en el lineage |
| `ROLLOUT_ANNOUNCED` | La versión anunciada, con su huella y el juicio que lo confirma |
| `CONSUMER_ACK_SUBMITTED`, `CONSUMER_ACK_EVALUATED` | Lo que dijo el consumidor y lo que concluyó el sistema (`ACCEPTED` o `REJECTED`, con motivos). Son dos eventos para poder reevaluar sin perder la declaración |
| `PARTICIPANT_WAIVED` | Una dispensa, con justificación |
| `ROLLOUT_READY` | Todos han confirmado o han sido dispensados |
| `ROLLOUT_OVERDUE`, `ROLLOUT_DEADLINE_EXTENDED` | Venció D con pendientes; se amplió |
| `ROLLOUT_VIOLATION_DETECTED` | El wire vio la versión antes de READY. No cambia el estado |
| `ROLLOUT_RELEASED` | Liberado, visto en el wire o dicho por el productor |
| `ROLLOUT_ANOMALY_DETECTED` | Un participante con problemas tras liberar (`LAG`, `GROUP_GONE`). Impide el cierre automático |
| `ROLLOUT_COMPLETED`, `ROLLOUT_ROLLED_BACK`, `ROLLOUT_CANCELLED` | Los tres finales |

### `notifications`: avisar a las personas

| Tipo | Qué cuenta |
|---|---|
| `NOTIFICATION_REQUESTED` | Hay que avisar a alguien de algo (plantilla, destinatario, motivo) |
| `NOTIFICATION_RENDERED` | El texto redactado |
| `NOTIFICATION_DELIVERED`, `NOTIFICATION_FAILED` | La entrega, o un intento fallido (se reintenta hasta tres veces) |

Qué se avisa: los pasos de cada rollout a quien tiene que actuar (anuncio, progreso, ack rechazado, READY, vencido,
violación, liberado, anomalía, final), recordatorios a D-7, D-3 y D-1 a los pendientes, y los juicios sin rollout según
su gravedad (CRITICAL al momento, WARNING en un resumen por subject y ventana, INFO a nadie).

## Versiones de los contratos

| Familia | Versión | Lo último que añadió |
|---|---|---|
| `schemafacts` | v4 | `schemaText` y `contentFingerprint`: hechos autosuficientes |
| `assessments` | v4 | `SUBJECT_FLOOR_CHANGED` |
| `rolloutevents` | v3 | `ROLLOUT_ANOMALY_DETECTED` y `ROLLOUT_ROLLED_BACK` |
| `lineagefacts` | v2 | El wire: `SCHEMA_ID_FIRST_SEEN` y `SCHEMA_ID_RETIRED` |
| `topicfacts`, `notifications` | v1 | — |

Todas las evoluciones han sido añadidos opcionales: un consumidor con una versión anterior sigue leyendo.

---

Siguiente: [5. Las rutas](05-rutas.md). El diseño del contrato está en el diario:
[`04`](../diario/04-contrato-eventos-dominio.md); cada familia, campo a campo y con ejemplos reales, en
[`07`](../diario/07-sintesis-e2e.md).
