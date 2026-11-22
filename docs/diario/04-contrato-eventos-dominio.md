# Sesión 5: contrato de eventos de dominio

> **Documento histórico.** Forma parte del diario de diseño y se deja como se escribió (solo se han generalizado algunos detalles del caso de partida): el estado actual está en [la guía](../guia/). Las referencias `docs/0N` son los documentos de esta carpeta, y los nombres de clases, rutas y objetivos de `make` pueden ser anteriores al renombrado y a la reorganización de la fase 5 ([08 §5.10–5.12](08-fases.md#510-paso-51-el-renombrado--2026-11-21)).

> **Fecha:** 2026-11-10
> **Objetivo:** definir el contrato que desacopla la capa de observación (Watcher, sampler, poller de topics, futuro operador) de la capa de coordinación (rollouts, notificador, agente de IA).
> **Principio:** cualquier componente, incluido un operador de topics, puede producir o consumir estos eventos sin conocer a los demás.

---

## 1. Taxonomía: cuatro capas de eventos

| Capa | Naturaleza | Ejemplo | ¿Se puede recalcular? |
|---|---|---|---|
| **Hechos** (facts) | Lo observado. Inmutable, en pasado | `SchemaVersionRegistered`, `TopicCreated` | No: es la fuente de verdad |
| **Evaluaciones** (assessments) | Juicios derivados de hechos + reglas | `SchemaChangeClassified`, `PolicyViolationDetected` | **Sí**: si cambian las reglas o el suelo, se recalculan |
| **Proceso** (rollout events) | Transiciones del workflow de coordinación | `RolloutAnnounced`, `ConsumerAckEvaluated` | No: son decisiones tomadas |
| **Comunicación** (notifications) | Qué se pidió notificar y si se entregó | `NotificationRequested`, `NotificationDelivered` | No |

**Regla clave:** los hechos nunca llevan juicios. "Se registró la v5" es un hecho; "la v5 es BACKWARD_ONLY" es una evaluación. Si mañana cambia el suelo o la política, se recalculan las evaluaciones sin tocar los hechos.

---

## 2. Topics

Un topic por **familia** de eventos, no uno por tipo ni uno global:

| Familia | Productores | Clave | Retención |
|---|---|---|---|
| `schemafacts` | Watcher (uno por cluster) | `SubjectRef` | Larga (≥1 año) o infinita |
| `topicfacts` | Poller de AdminClient, futuro operador | `SubjectRef` | Larga |
| `lineagefacts` | Inventario de groups, sampler del wire, evidencias de productores | `SubjectRef` | Larga |
| `assessments` | Motor de evaluación | `SubjectRef` | Larga |
| `rolloutevents` | Coordinador | `rolloutId` | **Infinita** (event sourcing) |
| `notifications` | Coordinador / notificador | `rolloutId` o `SubjectRef` | 90 días |

**¿Por qué por familia?**
- Con la nomenclatura del caso de partida (un subject por topic, `TopicNameStrategy`), cada topic tiene **un único schema de valor**.
- Cada familia tiene productores, clave y retención distintos.
- Una sola familia por topic evita uniones de Avro gigantes (ver §5).

**Nombres en la convención del caso de partida** (decisión pendiente):
`<cluster-hogar>.platform.<familia>.v1.<tenant>`. Hay que decidir el **cluster hogar** (¿uno de plataforma?) y qué **tenant** usar para eventos de plataforma que no pertenecen a ninguna marca. La convención exige tenant y aquí no tiene un significado natural.

**Archivo:** todas las familias se podrían replicar a un **almacén analítico** para análisis histórico y para consultas del agente.

**Vistas derivadas internas** (no forman parte del contrato público, al menos de momento): `rollout-state` y `lineage-state`, compactadas, con la foto actual por clave.

---

## 3. Identificadores canónicos

| Referencia | Campos | Forma textual (clave Kafka) |
|---|---|---|
| `SubjectRef` | cluster, domain, subject, majorVersion | `bss/customers/accountcreated/v1` |
| `TopicRef` | `SubjectRef` + tenant | `bss/customers/accountcreated/v1/nimbus` |
| `SchemaVersionRef` | cluster, subjectName, version, schemaId, fingerprint | — |
| `ConsumerGroupRef` | cluster, groupId | `bss/<groupId>` |
| `rolloutId` | ULID | `01JC…` |

**Clave = `SubjectRef`** para hechos y evaluaciones: todo lo que ocurre sobre un contrato llega **ordenado** a la misma partición, venga del SR, de los topics o del wire. Un hecho que afecta a varios subjects (un consumer group que lee varios) **se emite una vez por subject**. Así se normaliza todo a granularidad de contrato.

`fingerprint` = SHA-256 del *Parsing Canonical Form* de Avro. Identifica la **estructura** del esquema independientemente del schema id, que no es comparable entre los SR de distintos clusters. **Ojo:** esa forma descarta `default`, `doc`, `aliases` y `logicalType`, así que dos esquemas con distinto default tienen la misma `fingerprint` y comportamientos de compatibilidad distintos (H-02, `docs/05` §6h). Para saber si dos esquemas son el mismo contrato se usa `contentFingerprint`, el SHA-256 del esquema completo (v4).

---

## 4. Cabecera común (`EventHeader`)

| Campo | Tipo | Descripción |
|---|---|---|
| `eventId` | string | **Determinista** para hechos observados (ver §6) |
| `eventType` | enum (con `default: UNKNOWN`) | Tipo concreto dentro de la familia |
| `occurredAt` | `timestamp-millis` | Cuándo ocurrió (p. ej. timestamp del record de `_schemas`) |
| `observedAt` | `timestamp-millis` | Cuándo lo vio el componente |
| `source` | record `{component, instance, version}` | p. ej. `{watcher-schemas, bss-0, 0.3.1}` |
| `sourcePosition` | `[null, string]` | Posición en la fuente para replays: `_schemas@bss:12345` |
| `correlationId` | `[null, string]` | `rolloutId` cuando aplica |
| `causationId` | `[null, string]` | `eventId` que provocó este evento |

Todos los tiempos en `timestamp-millis`, sin excepciones, para no repetir el clásico riesgo de millis/micros.

**CloudEvents:** la cabecera se mapea 1:1 a sus atributos (`id`, `type`, `source`, `subject`, `time`). Recomendación: la cabecera va **dentro del Avro**, para que el SR la valide, y opcionalmente se replica en headers `ce_*` de Kafka para interoperar con herramientas de terceros.

---

## 5. Patrón de payload: "sobre con ranuras opcionales"

### El problema (verificado con Avro 1.11.3)

| Evolución | BACKWARD | FORWARD |
|---|---|---|
| Union `[A, B]` → `[A, B, C]` (nuevo tipo de evento) | COMPATIBLE | **INCOMPATIBLE** |
| Enum + símbolo, **con** `default` en el enum | COMPATIBLE | COMPATIBLE |
| Enum + símbolo, **sin** `default` en el enum | COMPATIBLE | **INCOMPATIBLE** |
| Nuevo campo `[null, Record]` con `default: null` | COMPATIBLE | COMPATIBLE |

El patrón habitual de "un campo `data` como unión de todos los tipos de evento" **rompe FORWARD** cada vez que se añade un tipo. Sería incoherente con la política que el propio sistema vigila.

### La solución

Cada familia es **un único record** con:
- `header` (con `eventType` como enum **con default `UNKNOWN`**),
- la referencia de clave (`subjectRef`),
- **una ranura opcional por tipo de evento** (`[null, DetalleX]`, `default: null`).

**Invariante:** exactamente una ranura no nula, la que corresponde a `eventType`. La comprueban la librería productora y los tests.

**Evolución:** añadir un tipo nuevo = un símbolo de enum más (con default) + una ranura opcional nueva. Las dos cosas son FULL compatibles. Un consumidor antiguo ve `UNKNOWN` y lo ignora.

### Ejemplo: familia `schemafacts` (esquema ilustrativo)

```json
{
  "type": "record", "name": "SchemaFact", "namespace": "platform.schemaecosystem.v1",
  "fields": [
    {"name": "header", "type": "EventHeader"},
    {"name": "subjectRef", "type": "SubjectRef"},
    {"name": "subjectName", "type": "string"},
    {"name": "versionRegistered",    "type": ["null", {"type": "record", "name": "VersionRegistered", "fields": [
        {"name": "version", "type": "int"},
        {"name": "schemaId", "type": "int"},
        {"name": "fingerprint", "type": "string"},
        {"name": "canonicalSchema", "type": "string"},
        {"name": "previousVersion", "type": ["null", "int"], "default": null}
    ]}], "default": null},
    {"name": "versionSoftDeleted",   "type": ["null", "VersionRef"], "default": null},
    {"name": "versionHardDeleted",   "type": ["null", "VersionRef"], "default": null},
    {"name": "compatibilityChanged", "type": ["null", {"type": "record", "name": "CompatibilityChanged", "fields": [
        {"name": "from", "type": ["null", "string"], "default": null},
        {"name": "to",   "type": ["null", "string"], "default": null},
        {"name": "scope", "type": {"type": "enum", "name": "ConfigScope", "symbols": ["UNKNOWN", "SUBJECT", "GLOBAL"], "default": "UNKNOWN"}}
    ]}], "default": null},
    {"name": "modeChanged",          "type": ["null", "ModeChanged"], "default": null},
    {"name": "subjectDeleted",       "type": ["null", "SubjectDeleted"], "default": null}
  ]
}
```

- `canonicalSchema` va **dentro del hecho**: el evento debe poder reprocesarse aunque la versión se haya borrado del SR.
- `to: null` en `compatibilityChanged` significa "vuelve a la global". Es el caso del subject sin config explícita.

---

## 6. Semántica de entrega

- **At-least-once** extremo a extremo. Los consumidores son **idempotentes por `eventId`**.
- **`eventId` determinista** para hechos observados: `UUIDv5(namespace, sourcePosition + eventType)`. Un replay del Watcher desde el offset 0 produce **los mismos ids**, así que no hay duplicados lógicos aguas abajo.
- Hechos obtenidos por **polling** (AdminClient): `eventId = hash(SubjectRef, eventType, digest del estado observado)`. Dos polls que ven lo mismo no generan dos eventos.
- **Hechos en transiciones, no en cada observación:** se emite `ConsumerGroupAttached` cuando aparece, no "sigue ahí" cada minuto. La foto actual vive en las vistas compactadas.
- **Correcciones:** un hecho nunca se modifica. Si una observación era errónea, se emite un hecho nuevo (p. ej. `ConsumerGroupDetached`).

---

## 7. Catálogo de eventos por familia

### `schemafacts` (fuente: Watcher)

Implementado y validado en el laboratorio (`contract/avro/schemafacts.avsc`, `docs/05` §6d–6f).

| Tipo | Ranura | Desde | Cuándo |
|---|---|---|---|
| `VERSION_REGISTERED` | `versionRegistered` (versión, id, huella, forma canónica, `previousVersion`) | v1 | record `SCHEMA` con `deleted:false` |
| `VERSION_SOFT_DELETED` | `versionSoftDeleted` | v1 | record `SCHEMA` con `deleted:true` |
| `VERSION_HARD_DELETED` | `versionHardDeleted` | v1 | tombstone de `SCHEMA` |
| `COMPATIBILITY_CHANGED` | `compatibilityChanged` (`from`, `to`, `scope`) | v1 | record `CONFIG` que cambia el valor |
| `MODE_CHANGED` | `modeChanged` | v1 | record `MODE` que cambia el valor |
| `SUBJECT_DELETED` | `subjectDeleted` (`upToVersion`, `permanent`) | v1 | `DELETE_SUBJECT` / `CLEAR_SUBJECT` |
| `STATE_OBSERVED` | `stateObserved` (versiones, compatibilidad, modo) | **v2** | foto en un arranque en frío: `_schemas` puede estar compactado y las transiciones reconstruidas serían falsas (`docs/05` D-48) |
| `SOURCE_GAP_DETECTED` | `sourceGap` (`firstMissingOffset`, `lastMissingOffset`) | **v3** | faltan offsets de `_schemas` posteriores al checkpoint: pueden faltar transiciones intermedias (`docs/05` D-60) |

**Semántica para consumidores** (aprendida en el laboratorio):
- Tras una foto o un hueco, las transiciones son **cambios netos respecto a lo último publicado**: `from` es siempre el valor que vieron los consumidores (`docs/05` D-61).
- `from: null` en `COMPATIBILITY_CHANGED` significa "sin valor explícito": rige el global o el default del SR, que no aparece en `_schemas`.
- Para comparar esquemas entre clusters, usar `fingerprint`: ni `schemaId` ni el número de versión son comparables (`docs/05` §6e).

**v4 (`docs/05` §6i):** `VersionRegistered` y las versiones de `STATE_OBSERVED` llevan además `schemaText` (el esquema completo, con defaults) y `contentFingerprint`. Con ello el hecho es **autosuficiente**: un motor de evaluación puede clasificar y recalcular sin consultar el SR. Ambos son `null` en los hechos anteriores a la v4. `fingerprint` y `canonicalSchema` son estructurales y no sirven para decidir compatibilidad.

Versiones registradas del contrato: `bss` v1 (id 5), v2 (id 11), v3 (id 13), v4 (id 14); `cdr` v1 (id 1, igual que la v2 de `bss`), v2 (id 3), v3 (id 4). Todas las evoluciones han consistido en añadir un símbolo de enum (el enum tiene default) y una ranura `[null, X]` con default null, como permite §9.

### `topicfacts` (fuente: poller de AdminClient o futuro operador)

> **Implementado** (`docs/05` §6r, v1) con los cuatro tipos; `via = ADMIN_POLL`, `createdBy`/`deletedBy` null y `baseline` en la primera foto (D-139, D-141).
| Tipo | Campos clave |
|---|---|
| `TOPIC_CREATED` | tenant, partitions, replicationFactor, `createdBy` (nullable), `via` (`OPERATOR`/`ADMIN_POLL`) |
| `TOPIC_DELETED` | tenant, `deletedBy` (nullable), `via` |
| `TOPIC_CONFIG_CHANGED` | tenant, mapa de cambios `{clave: {from, to}}` |
| `TOPIC_PARTITIONS_INCREASED` | tenant, from, to |

### `lineagefacts` (fuentes: inventario de groups, sampler, evidencias)

> **Implementado** (`docs/05` §6p, v1) con `CONSUMER_GROUP_ATTACHED/DETACHED` y `PRODUCER_EVIDENCE_OBSERVED`, más `PRODUCER_EVIDENCE_WITHDRAWN` (añadido, D-127). Métodos reales: ASSIGNMENT, COMMITTED_OFFSETS, ACL, DESCRIBE_PRODUCERS. `SCHEMA_ID_FIRST_SEEN` y `SCHEMA_ID_RETIRED` implementados en la v2 (`docs/05` §6q; `RETIRED` solo con lectura exhaustiva). Pendiente: `ENSURE_TOPIC`. En `rolloutevents` v2: `ROLLOUT_VIOLATION_DETECTED`.
| Tipo | Campos clave |
|---|---|
| `CONSUMER_GROUP_ATTACHED` | group, tenants[], `via` (`ASSIGNMENT`/`COMMITTED_OFFSETS`/`REGEX`) |
| `CONSUMER_GROUP_DETACHED` | group, motivo (sin asignación + offsets expirados) |
| `CONSUMER_GROUP_RESTARTED` | group, generación anterior y nueva (señal débil de despliegue) |
| `PRODUCER_EVIDENCE_OBSERVED` | identidad, tenant, `method` (`ENSURE_TOPIC`/`ACL`/`DESCRIBE_PRODUCERS`/`CLIENT_TELEMETRY`/`AUTHORIZER`), `confidence` |
| `SCHEMA_ID_FIRST_SEEN` | tenant, schemaId, version, fingerprint, firstSeenAt |
| `SCHEMA_ID_RETIRED` | tenant, schemaId: ya no aparece en ninguna partición dentro de la retención. **Es lo que permite calcular el suelo real** |

Los hechos inferidos llevan `confidence` (0–1) y `evidence[]` (lista corta de `{method, detail}`).

### `assessments` (fuente: motor de evaluación)
| Tipo | Campos clave |
|---|---|
| `SCHEMA_CHANGE_CLASSIFIED` | versión evaluada, clase (`NO_BASELINE`/`FULL`/`BACKWARD_ONLY`/`FORWARD_ONLY`/`BREAKING`/`UNKNOWN`) frente a la anterior viva, a todas las vivas y a todas con las soft-deleted (v1 del contrato, `docs/05` §6j); `compatibilityInForce`; `fromSnapshot`; motivos con ruta; `basedOn[]` (eventIds); `rulesetVersion`. Frente al suelo y diff estructural: pendientes |
| `POLICY_VIOLATION_DETECTED` | `ruleId` (implementadas, ruleset 1: `COMPAT_DRIFT`, `UNANNOUNCED_BACKWARD_CHANGE` (desde el ruleset 2, solo si ningún rollout aprobado cubre el cambio), `BREAKING_CHANGE`, `SOFT_DELETE_BYPASS`, `SUBJECT_WITHOUT_EXPLICIT_COMPAT`; `PREMATURE_SCHEMA_USE` (añadida con el wire, `docs/05` §6t; no sube el ruleset); con `topicfacts` (`docs/05` §6v): `TOPIC_DELETED_WITH_CONSUMERS`, `TENANT_ADDED_DURING_ROLLOUT`, `UNBOUNDED_RETENTION`; pendiente: `UNKNOWN_REGISTRATION_ORIGIN`), severidad, `basedOn[]` |
| `COMPAT_WINDOW_CLOSED` | (contrato v2, `docs/05` §6l) ventana de compatibilidad fuera de política cerrada: apertura, cierre, duración, compatibilidad y versiones registradas dentro |
| `SUBJECT_FLOOR_CHANGED` | (contrato v4, `docs/05` §6t) suelo anterior y nuevo, motivo (`FIRST_OBSERVATION`, `RETIRED_FROM_WIRE`, `VERSION_APPEARED`) y versiones vivas en el wire. El suelo por rollout completado no se implementa (D-153) |

`basedOn` + `rulesetVersion` hacen cada evaluación **auditable y recalculable**: se sabe con qué hechos y qué reglas se llegó a ella.

### `rolloutevents` (fuente: coordinador)
*(implementados en el lab, contrato v1: todos salvo `PARTICIPANT_OWNER_RESOLVED`, `ROLLOUT_VIOLATION_DETECTED`, `ROLLOUT_ANOMALY_DETECTED` y `ROLLOUT_ROLLED_BACK`, que dependen de lineage y del sampler del wire (añadidos después, `docs/05` §6q y §6s, en `rolloutevents` v2 y v3); `docs/05` §6m)* `ROLLOUT_REQUESTED`, `ROLLOUT_APPROVED`, `ROLLOUT_ANNOUNCED`, `PARTICIPANT_ADDED`, `PARTICIPANT_OWNER_RESOLVED`, `CONSUMER_ACK_SUBMITTED`, `CONSUMER_ACK_EVALUATED`, `PARTICIPANT_WAIVED`, `ROLLOUT_READY`, `ROLLOUT_OVERDUE`, `ROLLOUT_DEADLINE_EXTENDED`, `ROLLOUT_VIOLATION_DETECTED`, `ROLLOUT_RELEASED`, `ROLLOUT_ANOMALY_DETECTED`, `ROLLOUT_COMPLETED`, `ROLLOUT_CANCELLED`, `ROLLOUT_ROLLED_BACK`

- **Kafka solo transporta eventos aceptados, nunca comandos.** Las peticiones (declarar un rollout, enviar un ack, aplicar un waiver) llegan por API o por PR. El coordinador las valida y, si las acepta, emite el evento.
- El ack se divide en dos: `CONSUMER_ACK_SUBMITTED` (lo que dijo el consumidor, con `readerSchemaFingerprint`) y `CONSUMER_ACK_EVALUATED` (resultado determinista: `VERIFIED`/`REJECTED` con motivos).
- El estado actual de un rollout = fold de sus eventos. La vista `rollout-state` es solo una caché.

### `notifications` (fuente: notificador) *(implementada en el lab, contrato v1: `docs/05` §6n; `renderedBy=AGENT` previsto pero no implementado)*
| Tipo | Campos clave |
|---|---|
| `NOTIFICATION_REQUESTED` | `notificationId` determinista = hash(rolloutId o SubjectRef, eventId causante, destinatario, plantilla); destinatario **lógico** (equipo o group, no email); plantilla; canal |
| `NOTIFICATION_RENDERED` | `renderedBy` (`TEMPLATE`/`AGENT`); si es el agente, modelo y versión del prompt; texto final |
| `NOTIFICATION_DELIVERED` / `NOTIFICATION_FAILED` | canal, intento, error |

Guardar el texto renderizado y quién lo generó hace **auditable lo que dijo el agente**.

---

## 8. Ejemplo de instancia (JSON, ilustrativo)

```json
{
  "header": {
    "eventId": "6f1c…",
    "eventType": "VERSION_REGISTERED",
    "occurredAt": 1765195200000,
    "observedAt": 1765195200412,
    "source": {"component": "watcher-schemas", "instance": "bss-0", "version": "0.3.1"},
    "sourcePosition": "_schemas@bss:18452",
    "correlationId": null,
    "causationId": null
  },
  "subjectRef": {"cluster": "bss", "domain": "customers", "subject": "accountcreated", "majorVersion": "v1"},
  "subjectName": "bss.customers.accountcreated.v1-value",
  "versionRegistered": {"version": 5, "schemaId": 1412, "fingerprint": "sha256:9ab…", "canonicalSchema": "{…}", "previousVersion": 4},
  "versionSoftDeleted": null, "versionHardDeleted": null, "compatibilityChanged": null, "modeChanged": null, "subjectDeleted": null
}
```

---

## 9. Gobierno del propio contrato

El contrato se gobierna con la misma política que vigila:
- Subjects de las familias en **`FORWARD_TRANSITIVE`**.
- Cambios permitidos: ranuras nuevas `[null, X]` con `default: null`, campos nuevos con default y símbolos de enum (todos los enums llevan default).
- **Prohibido:** añadir ramas a unions, eliminar campos sin default y cambiar tipos o logicalTypes.
- Un cambio incompatible implica nueva versión mayor del topic (`.v2.`), con un rollout gestionado por el propio sistema.
- **Contrato con los consumidores:** un `eventType = UNKNOWN` se ignora sin fallar.

---

## 10. Privacidad y datos personales

- Los hechos llevan **identidades técnicas** (principals, groupIds, callers), no datos de contacto.
- Los contactos (emails, canales) se resuelven **en el momento de notificar** y no se guardan en topics de retención larga. Así se evita esparcir datos personales en topics casi infinitos y se facilita su corrección o borrado.

---

## 11. Requisitos para un operador de topics

Para integrarse sin acoplamiento, un operador de topics (como el del caso hipotético de `docs/02` §2) solo tiene que:
1. Emitir `TOPIC_CREATED` y `TOPIC_DELETED` en `topicfacts` con `createdBy`/`deletedBy` y `via: OPERATOR`.
2. Emitir `PRODUCER_EVIDENCE_OBSERVED` (`method: ENSURE_TOPIC`) en `lineagefacts` en cada llamada de *ensure topic*, **deduplicado** (una vez por llamante y topic en cada ventana).
3. Antes de borrar un topic, consultar la vista de lineage (o un endpoint del coordinador) para la guarda de deprecación.

---

## 12. Decisiones pendientes

1. **Cluster hogar** de los topics de plataforma y **tenant** para eventos sin marca.
2. ¿Cabecera solo en Avro, o también en headers `ce_*`?
3. Retenciones concretas por familia y política de archivo en el almacén analítico.
4. ¿Se exponen las vistas derivadas (`rollout-state`, `lineage-state`) como contrato público o se quedan internas?
5. ¿El agente de IA consume `assessments` y `rolloutevents` directamente, o solo a través de una API del coordinador?
