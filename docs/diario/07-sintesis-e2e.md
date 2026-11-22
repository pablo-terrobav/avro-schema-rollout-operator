# 07 · Síntesis E2E del sistema (estado a 2026-11-13)

> **Documento histórico.** Forma parte del diario de diseño y se deja como se escribió (solo se han generalizado algunos detalles del caso de partida): el estado actual está en [la guía](../guia/). Las referencias `docs/0N` son los documentos de esta carpeta, y los nombres de clases, rutas y objetivos de `make` pueden ser anteriores al renombrado y a la reorganización de la fase 5 ([08 §5.10–5.12](08-fases.md#510-paso-51-el-renombrado--2026-11-21)).

Documento de lectura para entender el sistema de punta a punta, con lenguaje sencillo y ejemplos reales sacados del laboratorio. Se va completando tema a tema durante la revisión conjunta. El detalle técnico y las decisiones están en `docs/05` (diario del laboratorio) y `docs/06` (resumen de decisiones).

---

## 0. La idea en una página

> **Escenario imaginario.** Todo el documento parte de un caso hipotético: una organización con varios clusters de Kafka, una política de compatibilidad FORWARD estricta, un topic por tenant (marca) para cada contrato y ningún catálogo de equipos. Los nombres de clusters, dominios, tenants, equipos y aplicaciones son inventados para el laboratorio.

**El problema.** En el caso de partida, los subjects están en `FORWARD`: un productor puede añadir campos con default, pero no puede quitar un campo ni hacerlo obligatorio. A veces hace falta un cambio de ese tipo (un cambio `BACKWARD_ONLY`). Hoy se hace "a mano": bajar la compatibilidad a `BACKWARD`, registrar y volver a `FORWARD`. Nadie avisa a los consumidores, nadie comprueba que estén preparados y nadie vigila si algo se rompe.

**Lo que queremos.** Convertir esa excepción en un proceso coordinado:

1. Los consumidores se actualizan primero (su esquema de lectura debe leer la versión nueva).
2. El productor empieza a escribir con la versión nueva en una fecha D, solo cuando todos están listos.
3. El sistema avisa, comprueba y vigila; las personas solo deciden.

**Restricción de la fase 1.** Solo usamos lo que Kafka y el Schema Registry (SR) ya saben de forma nativa. No hay catálogo de equipos, ni instrumentación en las aplicaciones.

**Cómo está montado.** Varios procesos pequeños. Cada uno lee unos topics, publica en el suyo propio y tiene su propio usuario de Kafka (mTLS + ACLs). Se comunican solo a través de topics, no se llaman entre sí.

```
                 _schemas (SR)          metadata de Kafka (groups, topics, ACLs)     datos de los topics
                     │                         │                       │                    │
                 avro-watcher             avro-lineage            avro-topics        (sampler del wire,
                     │                         │                       │              dentro de lineage)
                     ▼                         ▼                       ▼
              schemafacts               lineagefacts              topicfacts         ← HECHOS (lo que pasó)
                     │                         │                       │
                     └──────────────┬──────────┴───────────────────────┘
                                    ▼
                              avro-assessor  ──────────────▶  assessments           ← JUICIOS (¿está bien?)
                                    │
                                    ▼
                            avro-coordinator ◀── órdenes de personas (pedir, ack, rollback…)
                                    │
                                    ▼
                              rolloutevents                                         ← COORDINACIÓN (el proceso)
                                    │
                                    ▼
                              avro-notifier  ──────────────▶  notifications         ← COMUNICACIÓN (a quién se avisó)
```

Las seis familias de eventos, en una frase cada una:

| Familia | Qué cuenta | Quién la escribe | Tema |
|---|---|---|---|
| `schemafacts` | Lo que ha pasado en el Schema Registry | `avro-watcher` | §1 |
| `lineagefacts` | Quién produce y quién consume cada subject, y qué versiones viajan por los topics | `avro-lineage` | §4 |
| `topicfacts` | Altas, bajas y cambios de configuración de los topics de tenant | `avro-topics` | §5 |
| `assessments` | Juicios: si un hecho incumple la política, y con qué gravedad | `avro-assessor` | §2 |
| `rolloutevents` | El ciclo de vida de cada excepción coordinada | `avro-coordinator` | §3 |
| `notifications` | Qué se avisó, a quién, con qué texto y si llegó | `avro-notifier` | §6 |

### Convenciones comunes a todos los contratos

- **Nomenclatura.** Topics y subjects siguen la del caso de partida: `<cluster>.<dominio>.<subject>.<versión>`. Los nuestros son del dominio `platform` (`bss.platform.schemafacts.v1`). El namespace Avro es `platform.schemaecosystem.v1.<familia>`.
- **"Sobre con ranuras opcionales".** Cada evento tiene una cabecera común (`header`) con `eventType` y una ranura por cada tipo de evento posible, todas `[null, X]` con default `null`. En cada mensaje solo una ranura está rellena: la que dice `eventType`. Así, un solo esquema por topic cubre todos los tipos de evento.
- **Nuestros propios contratos están en FORWARD_TRANSITIVE.** Solo podemos añadir ranuras opcionales y símbolos de enum. Es la misma disciplina que pedimos a los demás.
- **Todos los enums llevan `UNKNOWN` como default.** Es lo que permite añadir símbolos sin romper a nadie. Un consumidor con el esquema viejo que recibe un símbolo que no conoce lo lee como `UNKNOWN`, en vez de fallar. Por eso `UNKNOWN` nunca se emite: es la red de seguridad del lector.
- **`eventId` determinista (UUIDv5).** Se calcula a partir de lo que identifica al evento, por ejemplo `bss/_schemas/484/VERSION_REGISTERED`. Si un proceso se relanza y vuelve a procesar lo mismo, sale el mismo id y no se duplica nada.
- **Dos tiempos.** `occurredAt` es cuándo pasó, y `observedAt` cuándo lo vio nuestro proceso.

---

## 1. `schemafacts`: lo que pasa en el Schema Registry

### 1.1 Qué es y por qué se llama así

El SR guarda todo su estado en un topic interno de Kafka, `_schemas`: cada registro, borrado o cambio de compatibilidad es un mensaje ahí. Ese formato es interno del SR: claves con un `keytype`, mensajes técnicos que no significan nada (`NOOP`) y, sobre todo, **está compactado**. Kafka solo guarda el último valor de cada clave, así que la historia se pierde.

El **Watcher** (`avro-watcher`) lee `_schemas` y traduce cada mensaje relevante a un **hecho** con significado de negocio. Lo publica en `<cluster>.platform.schemafacts.v1`, con retención infinita y sin compactar.

- **"facts" (hechos)** porque solo cuenta lo que ha pasado, sin opinar. "Se registró la v3" es un hecho. "La v3 es un cambio no anunciado" es un juicio, y va en otra familia (`assessments`).
- **"schema"** porque los hechos tratan sobre esquemas. Lineage y topics tienen sus propias familias de hechos.

**Para qué sirve:** es la memoria fiable y legible de todo lo que ha pasado en el SR. El resto del sistema trabaja solo con estos hechos y nunca consulta el SR ni `_schemas`.

**Cómo se comporta el Watcher:**
- Hay uno por cluster, y cada cluster publica sus hechos en sí mismo.
- Nunca registra esquemas: solo observa.
- No usa consumer group: sabe por dónde iba mirando el último hecho que publicó (`sourcePosition`).
- Solo emite cambios reales. Un `CONFIG` que repite el valor vigente o un re-registro idéntico no generan hecho.
- La clave del mensaje es `<cluster>/<dominio>/<subject>/<versión mayor>` (p. ej. `bss/sales/payment/v1`). Así todos los hechos de un subject caen en la misma partición y se leen en orden. Los hechos globales usan `bss/_global`.

### 1.2 El sobre: campos comunes

| Campo | Significado |
|---|---|
| `header.eventId` | Id determinista del hecho |
| `header.eventType` | Qué tipo de hecho es (enum `SchemaFactType`, abajo) |
| `header.occurredAt` | Timestamp del mensaje en `_schemas`: cuándo pasó en el SR |
| `header.observedAt` | Cuándo lo procesó el Watcher |
| `header.source` | Quién lo dice: `component` = `avro-watcher`, `instance` = cluster (`bss`), `version` = versión del Watcher (`0.4.0`) |
| `header.sourcePosition` | De qué mensaje sale: `_schemas@bss:484` = offset 484 de `_schemas` en bss. Sirve de checkpoint y para auditar |
| `header.correlationId`, `causationId` | Previstos para encadenar eventos; en schemafacts van a null |
| `subjectRef` | El subject descompuesto: `cluster`, `domain`, `subject`, `majorVersion`. Para `bss.sales.payment.v1-value` son `bss`, `sales`, `payment`, `v1`. Si el nombre no sigue la nomenclatura, o el hecho es global, los tres últimos van a null |
| `subjectName` | El nombre tal cual en el SR; null en hechos globales |

### 1.3 El enum `SchemaFactType`: los tipos de hecho

Cada valor corresponde a algo que puede pasar en el SR:

| Valor | Qué pasó en el SR | De qué mensaje de `_schemas` sale | Ranura rellena |
|---|---|---|---|
| `UNKNOWN` | Nunca se emite. Es el default para lectores antiguos (ver convenciones) | — | — |
| `VERSION_REGISTERED` | Se registró una versión nueva de un subject | `SCHEMA` con valor | `versionRegistered` |
| `VERSION_SOFT_DELETED` | Se borró una versión "suave": deja de servirse, pero el SR la conserva y puede recuperarse | `SCHEMA` reescrito con `deleted=true` | `versionSoftDeleted` |
| `VERSION_HARD_DELETED` | Se borró una versión definitivamente (solo es posible tras un soft delete) | `SCHEMA` tombstone (valor null) | `versionHardDeleted` |
| `COMPATIBILITY_CHANGED` | Cambió la compatibilidad de un subject o la global | `CONFIG` | `compatibilityChanged` |
| `MODE_CHANGED` | Cambió el modo (`READWRITE`, `READONLY`, `IMPORT`) | `MODE` | `modeChanged` |
| `SUBJECT_DELETED` | Se borró un subject entero | `DELETE_SUBJECT` (soft) o `CLEAR_SUBJECT` (hard) | `subjectDeleted` |
| `STATE_OBSERVED` | No es un cambio: es una **foto** del estado, emitida al arrancar en frío | — (lo genera el Watcher) | `stateObserved` |
| `SOURCE_GAP_DETECTED` | Faltan mensajes en `_schemas`: se compactaron mientras el Watcher estaba parado | — (lo detecta el Watcher) | `sourceGap` |

Los `NOOP` de `_schemas` (sincronización interna del SR) se ignoran.

Los dos últimos tipos existen porque `_schemas` está compactado:

- **`STATE_OBSERVED`.** La primera vez que arranca el Watcher, `_schemas` puede haber perdido mensajes antiguos. Reconstruir transiciones a partir de lo que queda daría una historia falsa. Por eso el Watcher publica una foto por subject ("así está ahora") y una para la configuración global. Desde ahí sigue con transiciones.
- **`SOURCE_GAP_DETECTED`.** Si el Watcher se para y mientras tanto se compactan mensajes posteriores a su checkpoint, al volver ve saltos de offset. Lo dice con este hecho y sigue publicando el **cambio neto** respecto a lo último que publicó: el `from` de una transición es el último valor que vieron los consumidores. Puede haber transiciones intermedias perdidas, y el hecho lo deja dicho.

### 1.4 Las ranuras, una a una

**`versionRegistered`** (la más importante):

| Campo | Significado |
|---|---|
| `version` | Número de versión dentro del subject (1, 2, 3…) |
| `schemaId` | Id global que asigna el SR. Es lo que viaja en cada mensaje de Kafka (bytes 1-4). **No es comparable entre clusters**: cada SR numera por su cuenta |
| `previousVersion` | Versión viva anterior, o null si es la primera |
| `fingerprint` | Huella **estructural**: SHA-256 de la forma canónica de Avro. Ignora `doc`, `default`, alias… Sirve para decir "misma forma" entre clusters, pero dos esquemas que solo difieren en un default dan la misma huella |
| `canonicalSchema` | Esa forma canónica. **Sin defaults**, así que no sirve para juzgar compatibilidad |
| `schemaText` | El esquema completo tal como lo guarda el SR, con defaults. Hace al hecho autosuficiente: se puede clasificar el cambio aunque luego se borre la versión del SR |
| `contentFingerprint` | SHA-256 del esquema completo. Mismo valor = mismo contrato exacto, también entre clusters. Es la que usamos para comparar |

Por qué dos huellas: lo descubrimos en el lab (`shared.region` en bss y cdr, idénticos salvo el default `"EU"` frente a `"ES"`). La huella estructural decía "iguales" y no lo son: un default distinto cambia lo que lee un consumidor. `fingerprint` y `canonicalSchema` se quedaron por compatibilidad del contrato (versiones anteriores), pero las decisiones se toman con `schemaText` y `contentFingerprint`.

**`versionSoftDeleted` / `versionHardDeleted`** (`VersionRef`): `version` y `schemaId`.

**`compatibilityChanged` / `modeChanged`** (`ConfigChanged`):

| Campo | Significado |
|---|---|
| `from` | Valor explícito anterior; null = no había valor explícito (regía el global) |
| `to` | Valor nuevo; null = se quita el valor explícito y pasa a regir el global |
| `scope` | Enum `ConfigScope`: `SUBJECT` (config de un subject), `GLOBAL` (config del SR entero), `UNKNOWN` (default de red de seguridad) |

Los valores de compatibilidad (`BACKWARD`, `FORWARD`, `FULL`, sus `_TRANSITIVE` y `NONE`) van como string y no como enum. Son vocabulario del SR, no nuestro: si el SR añade un valor, no queremos que nuestro contrato lo convierta en `UNKNOWN`.

**`subjectDeleted`**: `upToVersion` (hasta qué versión se borró) y `permanent` (`false` = soft, `true` = hard).

**`stateObserved`** (la foto): `versions` (cada una con `version`, `schemaId`, huellas, `schemaText` y `deleted`), más `compatibility` y `mode` explícitos (null = rige el global) y `scope`.

**`sourceGap`**: `firstMissingOffset` y `lastMissingOffset` de `_schemas`.

### 1.5 Ejemplo real: la historia de `bss.sales.payment.v1-value`

Sacado del topic `bss.platform.schemafacts.v1` del laboratorio (escenario 09). Es la "excepción a mano" que queremos convertir en proceso:

| Offset `_schemas` | Hecho | Detalle | En lenguaje llano |
|---|---|---|---|
| 480 | `COMPATIBILITY_CHANGED` | `from: null → to: FORWARD`, `scope: SUBJECT` | Se fija FORWARD en el subject (antes regía el global) |
| 481 | `VERSION_REGISTERED` | v1, id 23, `{id, legacyRef}` | Primera versión |
| 482 | `VERSION_REGISTERED` | v2, id 24, `+ channel` con default `"web"`, `previousVersion: 1` | Añadir un campo opcional: cambio `FULL`, válido en cualquier compatibilidad |
| 483 | `COMPATIBILITY_CHANGED` | `FORWARD → BACKWARD` | **Se abre la ventana de excepción** |
| 484 | `VERSION_REGISTERED` | v3, id 25, `{id, channel}`: desaparece `legacyRef` | Quitar un campo sin default: en FORWARD el SR lo rechazaría. Es un cambio `BACKWARD_ONLY` |
| 485 | `COMPATIBILITY_CHANGED` | `BACKWARD → FORWARD` | **Se cierra la ventana** |

Lo que aporta frente a mirar el SR directamente:

- En el SR, al final, solo se ve "v3 existe y el subject está en FORWARD". La ventana BACKWARD **no queda en ningún sitio**: el `CONFIG` intermedio desaparece al compactarse `_schemas`. En `schemafacts` queda para siempre, con su hora.
- `schemaText` permite que otro proceso calcule después que v3 es `BACKWARD_ONLY` sin preguntar al SR.
- Los seis hechos van en la misma partición y en orden.

La foto (`STATE_OBSERVED`) se ve en `bss.sales.order.v1-value`: el topic de hechos se recreó con el contrato v4 y el Watcher arrancó en frío. En vez de reconstruir su historia, emitió una foto con v1 (id 15), v2 (id 16)…, cada una con su `schemaText`. Para la configuración global hay otra foto con clave `bss/_global`: `compatibility: BACKWARD`, `scope: GLOBAL`.

### 1.6 Comportamiento ante situaciones especiales (verificado en el lab)

| Situación | Qué hace el sistema | Escenario |
|---|---|---|
| El SR rechaza un registro (409) | No hay hecho: en `_schemas` no se escribe nada | 02 |
| Re-registro idéntico | Mismo id, sin hecho nuevo | 02 |
| Soft delete de una versión | `VERSION_SOFT_DELETED` | 02, 03 |
| Soft delete para "colar" un cambio en FORWARD_TRANSITIVE | Se ve la secuencia y el juicio lo detecta (`SOFT_DELETE_BYPASS`, ver `assessments`) | 03, 08 |
| Watcher parado y `_schemas` compactado | `SOURCE_GAP_DETECTED` y transiciones como cambio neto | 07 |
| Arranque en frío | `STATE_OBSERVED` por subject y uno global | 04, 08 |
| Relanzar el Watcher | No duplica nada: el checkpoint se lee del propio topic de hechos y los ids son deterministas | varios |
| Mismo contrato en dos clusters | Mismo `contentFingerprint`, distinto `schemaId` | 06, 08 |
| Upgrade de Kafka 3.9 → 4.0 con el Watcher en marcha | Sin pérdida de hechos (se cruzó `_schemas` con los hechos) | upgrade |

### 1.7 Versiones del contrato

| Versión | Qué añadió | Por qué |
|---|---|---|
| v1 | Tipos básicos (registro, borrados, compatibilidad, modo, subject borrado) | Traducción directa de `_schemas` |
| v2 | `STATE_OBSERVED` | Arranque en frío sobre un `_schemas` compactado |
| v3 | `SOURCE_GAP_DETECTED` | Huecos por compactación con el Watcher parado |
| v4 | `schemaText` y `contentFingerprint` | La huella estructural no ve los defaults, y los juicios deben poder calcularse solo con los hechos |

Todas las evoluciones son añadidos opcionales: cualquier consumidor con una versión anterior sigue leyendo.

### 1.8 Límites conocidos

- **No dice quién hizo el cambio.** `_schemas` no guarda usuario ni pipeline. Por eso `UNKNOWN_REGISTRATION_ORIGIN` no es derivable en la fase 1.
- **Hueco irrecuperable.** Si el Watcher está parado más tiempo que `min.compaction.lag.ms` de `_schemas`, las transiciones intermedias se pierden. El hecho de hueco lo hace visible, pero no lo recupera. Recomendación de producción: `min.compaction.lag.ms` ≥ máxima parada tolerada (D-51).
- **`SOURCE_GAP_DETECTED` puede ser un falso positivo inocuo** cuando el SR elimina `NOOP` antiguos.
- **Esquemas con referencias** (un esquema que importa otro): la huella usa el texto tal cual, porque no se puede parsear aislado.
- **Estado actual del topic en el lab (`bss`)**: 102 hechos (44 `VERSION_REGISTERED`, 44 `COMPATIBILITY_CHANGED`, 13 `STATE_OBSERVED`, 1 `VERSION_SOFT_DELETED`). Los hechos anteriores a la v4 se descartaron al recrear el topic (D-77).

---

## 2. `assessments`: los juicios sobre los hechos

### 2.1 Qué es y por qué se llama así

Los hechos dicen **qué pasó**. Las evaluaciones (*assessments*) dicen **qué significa** según nuestra política: "la v3 solo es compatible hacia atrás", "eso se hizo sin rollout", "la ventana BACKWARD duró 28 ms".

Las escribe el **motor de evaluación** (`avro-assessor`) en `<cluster>.platform.assessments.v1`. Es un proceso aparte, con su propio usuario. Lee los hechos (`schemafacts`, `lineagefacts`, `topicfacts`) y los rollouts (`rolloutevents`), y no toca ni el SR ni `_schemas`.

Separar hechos de juicios es la decisión de fondo:

| | Hecho (`schemafacts`) | Juicio (`assessments`) |
|---|---|---|
| ¿Puede cambiar? | No: lo que pasó, pasó | Sí: si cambian las reglas, se recalcula |
| ¿De dónde sale? | De la fuente (`_schemas`) | Solo de los hechos (y de los rollouts) |
| ¿Se puede rehacer? | Solo si la fuente aún lo tiene | Siempre: releer los hechos da los mismos juicios |

Por eso cada evaluación lleva `rulesetVersion` (con qué reglas se juzgó) y `basedOn` (en qué hechos se apoya). Un juicio siempre es auditable: puedes ir a los hechos y comprobarlo.

### 2.2 El sobre

Igual que en schemafacts (`header`, `subjectRef`, `subjectName`), con estos matices:

| Campo | Significado aquí |
|---|---|
| `header.eventId` | UUIDv5 de `<cluster>/assess/<ruleset>/<eventId del hecho>/<tipo>[/<regla> o /v<versión>]`. Relanzar el motor no duplica |
| `header.occurredAt` | Cuándo pasó **el hecho** juzgado (no cuándo se juzgó) |
| `header.observedAt` | Cuándo lo juzgó el motor |
| `header.sourcePosition` | Copiado del hecho (`_schemas@bss:484`): se puede rastrear hasta la fuente |
| `header.causationId` | `eventId` del hecho que provocó la evaluación |
| `basedOn` | Lista de `eventId` de los hechos usados. Para clasificar la v3 incluye el hecho de la v3 y los de las versiones con las que se comparó |
| `rulesetVersion` | Versión de las reglas. Hoy es `"2"` |

### 2.3 El enum `AssessmentType`: los cuatro tipos de juicio

| Valor | Qué dice | Ranura |
|---|---|---|
| `UNKNOWN` | Default de red de seguridad; nunca se emite | — |
| `SCHEMA_CHANGE_CLASSIFIED` | "Esta versión, comparada con las anteriores, es de tal clase". Se emite **para cada versión registrada**, haya problema o no. Es el diagnóstico neutro | `schemaChangeClassified` |
| `POLICY_VIOLATION_DETECTED` | "Esto incumple la regla X, con gravedad Y". Hay varias reglas (§2.6) | `policyViolation` |
| `COMPAT_WINDOW_CLOSED` | "Se abrió una ventana fuera de política y se ha cerrado: duró tanto y dentro se registró esto". **No es una violación**, es un registro | `compatWindowClosed` |
| `SUBJECT_FLOOR_CHANGED` | "La versión más antigua que todavía circula por los topics ha cambiado" (se deduce del wire, ver lineage) | `subjectFloorChanged` |

### 2.4 La clasificación de un cambio: `ChangeClassification`

La pregunta de fondo siempre es **quién puede leer a quién**:

- **Backward** (hacia atrás): un consumidor con el esquema **nuevo** lee datos escritos con el **viejo**. Es lo que necesitas si actualizas primero a los consumidores.
- **Forward** (hacia delante): un consumidor con el esquema **viejo** lee datos escritos con el **nuevo**. Es lo que necesitas si el productor se actualiza primero, que es lo normal en el caso de partida, y por eso la política es FORWARD.

Los campos **opcionales** (con default) se pueden añadir y quitar en cualquiera de las tres compatibilidades. La diferencia está en los campos **obligatorios** (sin default):

| Compatibilidad del subject | Campos opcionales | Campos obligatorios |
|---|---|---|
| `BACKWARD` | Añadir y quitar | Solo **quitar** |
| `FORWARD` | Añadir y quitar | Solo **añadir** |
| `FULL` | Añadir y quitar | Ni añadir ni quitar |

El motor clasifica **el cambio** (no la compatibilidad del subject), según quién puede leer a quién:

| Clase del cambio | Viejo lee nuevo | Nuevo lee viejo | Ejemplo típico | Lo admite |
|---|---|---|---|---|
| `FULL` | ✅ | ✅ | Añadir o quitar un campo **opcional** | `BACKWARD`, `FORWARD` y `FULL` |
| `FORWARD_ONLY` | ✅ | ❌ | **Añadir** un campo **obligatorio** (el consumidor nuevo no sabría qué poner al leer datos viejos) | Solo `FORWARD` |
| `BACKWARD_ONLY` | ❌ | ✅ | **Quitar** un campo **obligatorio** (el consumidor viejo lo echa en falta) | Solo `BACKWARD`: es el caso de la excepción coordinada |
| `BREAKING` | ❌ | ❌ | Cambiar el tipo de un campo (`string` → `int`) | Ninguna (solo `NONE`) |
| `NO_BASELINE` | — | — | Primera versión: no hay con qué comparar. **No es FULL**: es "sin comparar" | — |
| `UNKNOWN` | — | — | No se pudo evaluar (hecho sin `schemaText`, de antes de la v4) | — |

Si una versión trae varias modificaciones, la clase sale de comprobar los dos sentidos sobre el esquema entero. Por ejemplo, añadir un obligatorio y quitar otro en la misma versión rompe los dos sentidos: `BREAKING`.

Lo calcula `CompatibilityClassifier`, que usa la misma librería de Avro con la que el SR decide.

### 2.5 La ranura `schemaChangeClassified`: tres comparaciones

Cada versión registrada se compara **tres veces**, porque cada una responde a una pregunta distinta:

| Comparación | Contra qué | Pregunta que responde |
|---|---|---|
| `vsPrevious` | La versión viva anterior | Lo que mira el SR con compatibilidad no transitiva (`FORWARD`) |
| `vsLive` | Todas las versiones vivas | Lo que mira el SR con `_TRANSITIVE`. Es **la que manda** en las reglas, porque los datos viejos de cualquier versión viva pueden seguir en los topics |
| `vsAll` | Todas, incluidas las soft-deleted | ¿Un borrado ha cambiado el resultado? Si `vsLive` y `vsAll` difieren, alguien borró algo que estorbaba |

Cada comparación lleva `changeClass`, `comparedWith` (contra qué versiones), `skippedVersions` (las que no se pudieron comparar) y `reasons` (motivos legibles, con versión y ruta dentro del esquema).

Campos de contexto:

| Campo | Significado |
|---|---|
| `version`, `schemaId`, `contentFingerprint` | Qué versión se juzga |
| `compatibilityInForce` | La compatibilidad que se aplicaba al registrarla: la del subject; si no tiene, la global; si no hay global, `BACKWARD` (el default de Confluent) |
| `fromSnapshot` | `true` si la versión viene de una foto (`STATE_OBSERVED`). De una foto se clasifica pero **no se denuncia nada**: la foto no dice cuándo ni cómo se registró cada versión |
| `coordinatedByRollout` | `rolloutId` del rollout aprobado que cubría el cambio en ese momento, o null. Es el enlace con la coordinación |

### 2.6 Las reglas (ranura `policyViolation`)

Una violación lleva `ruleId` (string abierto: añadir una regla no cambia el contrato), `severity`, `message` legible, `version` y `details` (mapa clave-valor con el contexto).

**Gravedad (`Severity`):** `INFO` (para saberlo), `WARNING` (algo fuera de proceso, revisar) y `CRITICAL` (puede romper consumidores ya). `UNKNOWN` es la red de seguridad.

**Reglas sobre `schemafacts`** (motor principal, `AssessmentEngine`):

| Regla | Gravedad | Cuándo salta | Por qué importa |
|---|---|---|---|
| `UNANNOUNCED_BACKWARD_CHANGE` | WARNING | Versión `BACKWARD_ONLY` frente a las vivas **sin un rollout aprobado** que la cubra | Es justo la excepción "a mano" que queremos eliminar: los consumidores no fueron avisados |
| `BREAKING_CHANGE` | CRITICAL | Versión `BREAKING` frente a las vivas | Nadie puede leer a nadie: rompe en cualquier orden de despliegue |
| `SOFT_DELETE_BYPASS` | CRITICAL | Pasa FORWARD frente a las vivas, pero no frente a todas | Alguien hizo soft delete de una versión para que el SR no la tuviera en cuenta (el agujero de FORWARD_TRANSITIVE que validamos en el lab). Los datos de esa versión pueden seguir en los topics |
| `COMPAT_DRIFT` | WARNING (BACKWARD) / CRITICAL (NONE) | La compatibilidad efectiva deja de ser `FORWARD*` o `FULL*` | Abre la puerta a cambios fuera de política. Con un rollout aprobado, bajar **el subject** a BACKWARD es la excepción autorizada y no se denuncia; bajar a `NONE` o tocar la **global** se denuncia siempre |
| `SUBJECT_WITHOUT_EXPLICIT_COMPAT` | WARNING | Se registra una versión en un subject sin compatibilidad propia (`details.effective` dice cuál se aplicó) | Depende de la global, que alguien puede cambiar para todos a la vez |

**Reglas sobre el wire** (`WireAssessor`, se explica con `lineagefacts`):

| Regla | Gravedad | Cuándo salta |
|---|---|---|
| `PREMATURE_SCHEMA_USE` | CRITICAL | Aparece en un topic un mensaje con una versión `BACKWARD_ONLY` sin que un rollout de esa versión haya llegado a `READY` antes: el productor la usó antes de que los consumidores estuvieran listos |

**Reglas sobre topics** (`TopicAssessor`, se explica con `topicfacts`):

| Regla | Gravedad | Cuándo salta |
|---|---|---|
| `TOPIC_DELETED_WITH_CONSUMERS` | WARNING | Se borra un topic de tenant que tenía consumer groups vinculados |
| `TENANT_ADDED_DURING_ROLLOUT` | WARNING | Se crea un topic de tenant nuevo de un subject con un rollout abierto (pueden aparecer productores o consumidores nuevos a mitad del proceso) |
| `UNBOUNDED_RETENTION` | INFO | Topic de tenant con `retention.ms=-1`: las versiones viejas nunca saldrán del topic y el suelo del subject nunca subirá |

### 2.7 La ventana: `compatWindowClosed`

Una **ventana** se abre cuando la compatibilidad de un subject sale de la política (deja de ser `FORWARD*`/`FULL*`) y se cierra cuando vuelve. Al cerrarse se emite:

| Campo | Significado |
|---|---|
| `openedAt`, `closedAt`, `durationMs` | Cuándo y cuánto |
| `compatibility` | Qué compatibilidad hubo dentro (p. ej. `BACKWARD`) |
| `versionsRegistered` | Qué versiones se colaron por la ventana |
| `openedByEventId` | El hecho que la abrió |
| `coordinatedByRollout` | El rollout que la cubría, o null |

No es una violación porque abrir una ventana puede ser legítimo. Es el **registro de auditoría** de cada excepción, que el SR por sí solo no conserva. El coordinador usa este evento: un `COMPAT_WINDOW_CLOSED` con una versión `BACKWARD_ONLY` dentro, en un subject con rollout aprobado, es lo que dispara el **anuncio** a los consumidores.

### 2.8 El suelo: `subjectFloorChanged`

El **suelo** de un subject es la versión más antigua que todavía se puede encontrar en sus topics de tenant: la peor que un consumidor puede tener que leer. Campos: `previousFloor`, `newFloor`, `liveVersions` (versiones con mensajes vivos) y `reason` (`FIRST_OBSERVATION`, `RETIRED_FROM_WIRE`, `VERSION_APPEARED`). Se explica con detalle en `lineagefacts`, porque sale del sampler del wire.

### 2.9 Ejemplo: los juicios sobre `bss.sales.payment.v1-value`

Son los hechos de §1.5 pasados por el motor (escenario 09; resultados en `docs/05` §6j, §6k y §6o):

| Hecho (`_schemas`) | Juicio | En lenguaje llano |
|---|---|---|
| 480 FORWARD fijado | — | En política: nada que decir |
| 481 v1 | `SCHEMA_CHANGE_CLASSIFIED` v1: `NO_BASELINE` | Primera versión, sin comparar |
| 482 v2 (+`channel` con default) | `SCHEMA_CHANGE_CLASSIFIED` v2: `FULL` frente a v1 | Cambio limpio |
| 483 FORWARD → BACKWARD | `POLICY_VIOLATION_DETECTED` `COMPAT_DRIFT` WARNING (`effective: BACKWARD`) | Se abre una ventana sin rollout. También empieza a contar la ventana |
| 484 v3 (sin `legacyRef`) | `SCHEMA_CHANGE_CLASSIFIED` v3: `BACKWARD_ONLY` en `vsPrevious`, `vsLive` y `vsAll`; motivo: falta `legacyRef`, que v1 y v2 exigen al leer | Un consumidor con v1 o v2 que reciba un mensaje v3 falla |
|  | `POLICY_VIOLATION_DETECTED` `UNANNOUNCED_BACKWARD_CHANGE` WARNING | Y no había rollout: nadie avisó a esos consumidores |
| 485 BACKWARD → FORWARD | `COMPAT_WINDOW_CLOSED`: duró **28 ms**, `compatibility: BACKWARD`, `versionsRegistered: [3]`, `coordinatedByRollout: null` | La ventana queda registrada para siempre |

**El mismo cambio con rollout** (`bss.sales.quote`, escenario 11, y `bss.sales.coupon`, escenario 13): los hechos son casi idénticos, pero el motor ve un rollout aprobado que cubre el subject en ese instante. Resultado: **ni `COMPAT_DRIFT` ni `UNANNOUNCED_BACKWARD_CHANGE`**. La clasificación y la ventana llevan `coordinatedByRollout = <id del rollout>` y el coordinador, al ver esa ventana cerrada, anuncia el cambio a los consumidores. La diferencia entre "violación" y "excepción coordinada" está únicamente en que exista ese rollout.

**Los otros casos del lab:**

| Subject | Qué se hizo | Juicio |
|---|---|---|
| `bss.sales.refund` (FORWARD_TRANSITIVE) | v1 `{id, legacy}`, v2 `{id, legacy con default}`, soft delete de v1, v3 `{id}` | v3: `vsLive` = `FULL`, `vsAll` = `BACKWARD_ONLY` → `SOFT_DELETE_BYPASS` CRITICAL |
| `bss.sales.chargeback` | Compatibilidad a `NONE` y v2 incompatible | `COMPAT_DRIFT` CRITICAL y `BREAKING_CHANGE` CRITICAL; la ventana se cierra con `compatibility: NONE` |
| Subjects sin `CONFIG` propio | Versión registrada | `SUBJECT_WITHOUT_EXPLICIT_COMPAT` WARNING |
| `bss.sales.order` (desde una foto) | Las versiones llegan en `STATE_OBSERVED` | Se clasifican (`fromSnapshot: true`), sin violaciones |

### 2.10 Cómo funciona el motor

- **Clase pura.** `AssessmentEngine` recibe hechos en orden y devuelve juicios, sin Kafka por medio. Así se prueba con tests (cobertura del 95 %) y releer todo da exactamente el mismo resultado.
- **Orden.** Lee todos los hechos y los ordena por `occurredAt` antes de juzgar. La compatibilidad global afecta a todos los subjects y los hechos vienen de particiones distintas.
- **Idempotencia.** Al arrancar lee lo ya publicado en `assessments` y no republica ningún `eventId` existente. Relanzarlo es seguro.
- **Modos.** `assess` (lote) y `assess-live` (en continuo; latencia de ~1 s medida en el lab).
- **Cruce con rollouts.** Lee `rolloutevents` para saber si en el instante del hecho había un rollout aprobado en ese subject.
- **Versionado de reglas.** Añadir una regla **no** sube `rulesetVersion`: relanzar rellena el historial solo con la regla nueva. Cambiar el significado de una regla existente **sí** la sube. Pasó de la 1 a la 2 cuando las reglas empezaron a cruzar con los rollouts: los juicios de la 1 se quedan en el topic como historia, y quien lee debe filtrar por la versión vigente.

### 2.11 Versiones del contrato

| Versión | Qué añadió |
|---|---|
| v1 | Clasificación y violaciones |
| v2 | `COMPAT_WINDOW_CLOSED` |
| v3 | `coordinatedByRollout` en clasificación y ventana (cruce con rollouts) |
| v4 | `SUBJECT_FLOOR_CHANGED` (wire) |

### 2.12 Límites conocidos

- **`UNKNOWN_REGISTRATION_ORIGIN`** ("¿quién registró esto, un pipeline o una persona a mano?") no se puede derivar: `_schemas` no guarda el origen.
- **Lo que no tiene schemaText** (hechos anteriores a la v4) sale como `UNKNOWN`.
- **Gravedades fijas por regla.** No hay un criterio por subject ni por dominio: un `WARNING` en un subject crítico pesa igual que en uno de pruebas.
- **El conjunto de ids publicados vive en memoria** y se llena leyendo `assessments` entero al arrancar. Vale en el lab; en producción, con años de historia, habría que repensarlo.
- **Restos en el lab.** Hay un `PREMATURE_SCHEMA_USE` falso (de antes de corregir la regla) y juicios del ruleset 1. El topic es *append-only*: no se borran, se ignoran.

---

## 3. `rolloutevents`: la coordinación de una excepción

### 3.1 Qué es y por qué se llama así

Un **rollout** es una excepción coordinada: el productor quiere publicar una versión `BACKWARD_ONLY` (normalmente quitar un campo obligatorio) en un subject que está en FORWARD. Para hacerlo sin romper a nadie, los consumidores tienen que actualizarse **antes** que el productor.

El **coordinador** (`avro-coordinator`) lleva la cuenta de cada rollout y publica cada paso en `<cluster>.platform.rolloutevents.v1`. El nombre lo dice: son los **eventos de los rollouts**.

Lo distingue de las otras familias el uso de *event sourcing*:

- **El estado no se guarda en ningún sitio.** El estado de un rollout ("está esperando a 2 consumidores") se calcula repasando sus eventos en orden. Es como un extracto bancario: el saldo no se apunta, se deduce de los movimientos.
- **En Kafka solo hay eventos aceptados, nunca órdenes.** Cuando una persona da una orden ("confirmo", "amplía el plazo"), el coordinador la valida contra el estado. Si es válida, publica el evento resultante. Si no, la rechaza con un motivo y en Kafka no queda nada. Ejemplo real: pedir la liberación antes de `READY` se rechaza.
- **La clave del mensaje es el `rolloutId`**: todos los eventos de un rollout van a la misma partición y en orden.

### 3.2 Quién hace qué

| Actor | Qué aporta | Cómo |
|---|---|---|
| **Productor** (equipo dueño del subject) | Pide el rollout, registra la versión nueva, libera | Órdenes `request`, `released`, `rollback`, `cancel`, `extend` (por ahora, CLI: `make rollout ARGS="..."`) |
| **Gobierno** (`platform-governance`) | Aprueba (si la política lo exige), dispensa participantes | `approve`, `waive` |
| **Consumidores** (participantes) | Confirman que están listos | `ack` |
| **Sistema** | Anuncia, evalúa acks, detecta `READY`, vencimientos, violaciones, liberación, anomalías y fin | Solo, a partir de `assessments`, `lineagefacts` y el reloj |

### 3.3 Los estados

```
                       ┌──────────── cancel ────────────────────────────────┐ (desde cualquier estado abierto)
                       │                                                    ▼
 REQUESTED ──approve──▶ APPROVED ──anuncio──▶ AWAITING_CONSUMERS ──todos OK──▶ READY ──liberación──▶ RELEASED ──ventana sin anomalías──▶ COMPLETED
                                                    │    ▲                                              │
                                              vence D│    │extend                                        └──rollback──▶ ROLLED_BACK
                                                    ▼    │
                                                  OVERDUE
```

| Estado | Significado |
|---|---|
| `REQUESTED` | El productor lo ha pedido. Si la política no exige aprobación, pasa a `APPROVED` en el acto (`approvedBy = policy:auto`) |
| `APPROVED` | Autorizado: el productor ya puede abrir la ventana BACKWARD y registrar la versión. El motor de evaluación no denunciará ese cambio |
| `AWAITING_CONSUMERS` | La versión está registrada y anunciada. Se espera a que cada participante confirme antes de la fecha D |
| `OVERDUE` | Llegó la fecha D con participantes pendientes. Se puede ampliar el plazo (vuelve a `AWAITING_CONSUMERS`), dispensar o cancelar |
| `READY` | Todos han confirmado o han sido dispensados. **Solo aquí** se puede liberar |
| `RELEASED` | El productor ya escribe con la versión nueva. Hace de fase de **monitorización**: se vigila a los consumidores durante una ventana |
| `COMPLETED` | Final feliz: ventana de monitorización sin problemas (o cierre manual) |
| `ROLLED_BACK` | Final: el productor volvió a la versión anterior tras liberar |
| `CANCELLED` | Final: se abandonó antes de liberar |

Los tres últimos son terminales y dejan libre el subject. **Solo puede haber un rollout abierto por subject**: con dos a la vez no se sabría a cuál pertenece un cambio.

La fecha D es un **plazo para los consumidores**, no una autorización: llegar a D no permite liberar. Lo que permite liberar es `READY`.

### 3.4 El enum `RolloutEventType`: los eventos

| Evento | Quién lo provoca | Qué cuenta | Efecto en el estado |
|---|---|---|---|
| `ROLLOUT_REQUESTED` | Productor | Subject, fecha D (`releaseDate`), dueño (`owner`), motivo (`reason`), participantes, contactos y quién lo pide | Crea el rollout en `REQUESTED` |
| `ROLLOUT_APPROVED` | Gobierno, o la política (`policy:auto`) | Quién aprobó | → `APPROVED` |
| `PARTICIPANT_ADDED` | Sistema | Un participante (`participant`) y de dónde sale (`source`): `DECLARED_IN_REQUEST` (lo declaró el productor) u `OBSERVED` (lo descubrió el lineage) | El participante queda pendiente |
| `ROLLOUT_ANNOUNCED` | Sistema | Versión anunciada, su `contentFingerprint` y la evaluación que lo confirmó (`assessmentEventId`) | → `AWAITING_CONSUMERS` |
| `CONSUMER_ACK_SUBMITTED` | Consumidor | **Lo que dijo** el consumidor: tipo de ack, su esquema de lectura (si lo da), justificación, quién | Ninguno: es la declaración |
| `CONSUMER_ACK_EVALUATED` | Sistema | **Lo que concluyó** el coordinador: `ACCEPTED` o `REJECTED`, con motivos | Participante aceptado o rechazado |
| `PARTICIPANT_WAIVED` | Gobierno o productor | Se dispensa a un participante, con justificación obligatoria | Cuenta como si hubiera confirmado |
| `ROLLOUT_READY` | Sistema | Quién confirmó y quién fue dispensado | → `READY` |
| `ROLLOUT_OVERDUE` | Sistema (reloj) | Fecha D vencida y quién falta | → `OVERDUE` |
| `ROLLOUT_DEADLINE_EXTENDED` | Productor | Fecha anterior, fecha nueva, quién y por qué | Nueva D; si estaba `OVERDUE`, vuelve a `AWAITING_CONSUMERS` |
| `ROLLOUT_VIOLATION_DETECTED` | Sistema (wire) | El productor usó la versión **antes** de `READY`: versión, cuándo apareció, en qué estado estaba y quién faltaba | **No cambia el estado**: queda marcado. El proceso sigue y los pendientes aún pueden confirmar |
| `ROLLOUT_RELEASED` | Sistema (wire) o productor | Versión liberada y quién lo dijo (`wire-sampler` o una persona) | → `RELEASED` |
| `ROLLOUT_ANOMALY_DETECTED` | Sistema (monitorización) | Un participante con problemas tras liberar: `kind` = `LAG` (se queda atrás) o `GROUP_GONE` (su group desapareció) | No cambia el estado, pero impide el cierre automático |
| `ROLLOUT_COMPLETED` | Sistema (`monitoring`) o una persona | Versión que pasa a ser el nuevo **suelo** del subject y quién lo cerró | → `COMPLETED` |
| `ROLLOUT_ROLLED_BACK` | Productor | Versión que se deja de usar, quién y por qué | → `ROLLED_BACK` |
| `ROLLOUT_CANCELLED` | Productor | Quién y por qué. Si ya se había anunciado, `softDeleteVersion` indica la versión que conviene borrar para que la próxima evolución no se compare con ella | → `CANCELLED` |
| `UNKNOWN` | — | Red de seguridad; nunca se emite | — |

¿Por qué el ack son **dos** eventos? Para separar lo que dijo el consumidor de lo que concluyó el sistema. Si mañana cambia la forma de evaluar, se puede reevaluar lo que dijeron sin perder su declaración original.

### 3.5 Los tipos de confirmación (`AckType`) y su resultado (`AckResult`)

Los participantes salen del lineage: son **consumer groups que leen un topic**, no "aplicaciones que deserializan este Avro". Ahí caen sistemas muy distintos, y cada tipo de confirmación corresponde a uno de ellos (acordado en la revisión del 2026-11-13):

| `AckType` | Para quién | Qué afirma | Cómo lo evalúa el coordinador |
|---|---|---|---|
| `VERIFIED` | **Consumidor Avro convencional**: deserializa con un esquema de lectura propio (clases generadas, `SpecificRecord`) | "Este es mi esquema de lectura" (adjunta `readerSchemaText`) | Lo **comprueba** con la librería de Avro. Es la confirmación fuerte. Si no puede leer, `REJECTED` con el motivo exacto (p. ej. "no lee la v2: falta el campo X") |
| `DECLARED` | **Lector sin esquema de lectura fijo**: lee con el esquema del escritor (`GenericRecord`, Kafka Connect, ksqlDB, Flink genérico), o equipos que no pueden aportar su `.avsc` | "Estoy listo" | Se acepta: no hay esquema que verificar. El riesgo está en su código (si accede a un campo que desaparece, recibe null o falla). Queda registrado **quién** lo afirmó y cuándo |
| `NOT_AFFECTED` | **No deserializa el contenido**: replicadores (MirrorMaker), archivadores que vuelcan bytes, monitorización de offsets, groups de prueba o abandonados | "Leo el topic, pero no interpreto el Avro" | Se acepta **solo con justificación** (p. ej. "es MirrorMaker, copia bytes") |

Por qué un lector Avro convencional **siempre** está afectado en un cambio `BACKWARD_ONLY`: si el productor quita un campo obligatorio, todo lector cuyo esquema siga exigiendo ese campo falla al leer un mensaje nuevo. Si el campo tuviera default en el lector, el cambio no sería `BACKWARD_ONLY` sino `FULL`. `NOT_AFFECTED` no es para "lectores a los que no les afecta", sino para participantes que no son lectores del contenido.

**Corrección pendiente en `VERIFIED`** (detectada en la revisión). Hoy el coordinador comprueba el esquema del lector contra **todas las versiones vivas del subject en el SR**. Es demasiado estricto, por la misma razón por la que las compatibilidades `_TRANSITIVE` lo son. En un subject que lleva años en FORWARD, la v1 puede seguir viva en el SR sin que quede un solo mensaje v1 en ningún topic. Y en FORWARD no hay garantía de que un lector nuevo lea datos muy viejos. Resultado: se puede rechazar a un consumidor que está perfectamente preparado. Lo correcto es comprobarlo contra:

- la **versión nueva**, que es lo que va a recibir;
- las versiones que **realmente quedan en los topics**, del suelo hacia arriba (lo da el sampler del wire, ver `lineagefacts`). Normalmente serán la actual y la nueva.

No tiene nada que ver con cambiar el subject a `_TRANSITIVE`: la ventana de excepción siempre es FORWARD → BACKWARD → FORWARD.

**Más allá de BACKWARD: la evolución FORWARD también afecta a los consumidores** (planteado en la revisión, sin implementar). En un cambio FORWARD (añadir campos, obligatorios u opcionales), nadie se rompe: el lector antiguo ignora los campos que no conoce. Pero **pierde datos**: el productor ya envía información nueva que el consumidor descarta hasta que se actualice. Cuanto más lejos estén las versiones del productor y del consumidor (producer en v5, consumidor en v2), más cambios se pierden. La diferencia entre los dos casos:

| | Cambio `BACKWARD_ONLY` (excepción) | Cambio FORWARD (lo normal) |
|---|---|---|
| Si el consumidor no se actualiza | **Se rompe**: le llegan mensajes sin campos que él exige | **No se rompe**, pero **pierde datos**: ignora los campos nuevos |
| Quién va primero | Consumidores, obligatoriamente | El productor (por eso la política es FORWARD) |
| Qué haría el sistema | Bloquear la liberación hasta que todos confirmen (lo que hay hoy) | Hacer visible la adopción: qué consumidores siguen leyendo con versiones antiguas y desde cuándo (no bloquear) |
| Qué significaría `VERIFIED` | "Mi esquema lee la versión nueva" | "Mi esquema ya incluye los campos nuevos" (adopción real, no solo lectura) |

Con metadata nativa no se puede saber con qué esquema lee un consumidor: los consumidores no registran nada en el SR. Esto solo se puede conocer por lo que el consumidor declare (los mismos tres tipos de confirmación). Es una línea de trabajo posible, no implementada.

`AckResult`: `ACCEPTED`, `REJECTED` (y `UNKNOWN` como red de seguridad). Un rechazo avisa también al propio participante, con los motivos, para que sepa qué corregir.

### 3.6 De dónde salen los participantes

- **Declarados** (`DECLARED_IN_REQUEST`): el productor los lista en la petición.
- **Observados** (`OBSERVED`): con `auto=true`, el coordinador los toma del **lineage**, es decir, de los consumer groups que leen los topics del subject. Si aparece un group nuevo después de la petición, se añade solo y recibe el anuncio con el plazo que quede.
- Un group que **desaparece** no se quita: sigue bloqueando hasta que confirme o lo dispensen. Un group parado temporalmente no debe colarse.
- En `READY` ya no se añaden participantes: ya se dio luz verde, y un group nuevo se trata a mano.

### 3.7 La política (configurable)

| Parámetro | Valor en el lab | Estado |
|---|---|---|
| Preaviso mínimo entre la petición y D | 10 días laborables | Propuesta del diseño, pendiente de decisión |
| Aprobación obligatoria | No (`policy:auto`) | Pendiente |
| Ventana de monitorización tras liberar | 24 h (45 s en los escenarios) | Pendiente |
| Umbral de lag para anomalía | 1000 mensajes (5 en los escenarios) | Pendiente, y debería poder ser distinto por subject |

La petición se rechaza si no hay participantes, si falta el motivo, si el preaviso es insuficiente o si ya hay otro rollout abierto en el subject.

### 3.8 Ejemplo real: `bss.sales.quote.v1-value` (escenario 11)

El productor quiere quitar `legacyNote`, un campo obligatorio. Es un cambio `BACKWARD_ONLY`. Participantes: `billing-app` y `crm-sync`. En el topic quedaron 14 eventos:

| # | Orden o hecho | Evento(s) | Estado | En llano |
|---|---|---|---|---|
| 1 | `request` (ana, D = 15-dic, participantes `billing-app,crm-sync`) | `ROLLOUT_REQUESTED`, 2 × `PARTICIPANT_ADDED`, `ROLLOUT_APPROVED` (`policy:auto`) | `APPROVED` | Pedido y aprobado por política |
| — | Segunda `request` sobre el mismo subject | **Rechazada**, sin evento | — | Ya hay uno abierto |
| 2 | Ventana BACKWARD → v2 sin `legacyNote` → FORWARD (en el SR) | — (hechos y juicios: `BACKWARD_ONLY`, `coordinatedByRollout`, `COMPAT_WINDOW_CLOSED`) | | Sin violación: está cubierto |
| 3 | El coordinador ve el `COMPAT_WINDOW_CLOSED` con la v2 dentro | `ROLLOUT_ANNOUNCED` v2 | `AWAITING_CONSUMERS` | **Anuncio automático** |
| 4 | `billing-app` envía ack `VERIFIED` con un esquema que exige un campo que la v2 no tiene | `CONSUMER_ACK_SUBMITTED` + `CONSUMER_ACK_EVALUATED` **REJECTED** ("no lee la v2: …") | | El sistema le dice exactamente qué falla |
| 5 | `billing-app` repite con el esquema correcto | `SUBMITTED` + `EVALUATED` **ACCEPTED** | | |
| — | El productor intenta liberar ya | **Rechazado** (no está `READY`) | | La fecha D no autoriza, y aún falta `crm-sync` |
| 6 | `crm-sync` envía ack `DECLARED` | `SUBMITTED` + `EVALUATED` ACCEPTED | | |
| 7 | — | `ROLLOUT_READY` | `READY` | Todos listos |
| 8 | `released` | `ROLLOUT_RELEASED` | `RELEASED` | (en ese escenario aún lo decía una persona) |
| 9 | `complete` | `ROLLOUT_COMPLETED` | `COMPLETED` | La v2 es el nuevo suelo |

**Variante con plazo vencido** (`bss.sales.offer`): con el reloj simulado un día después de D, sale `ROLLOUT_OVERDUE` con los pendientes, y `extend` lo devuelve a `AWAITING_CONSUMERS` con la nueva fecha.

**Lo que se automatizó después** (se verá con `lineagefacts`):

- **Escenario 14**: participantes `OBSERVED` desde el lineage, incluido un group que aparece después del anuncio.
- **Escenario 15**: el productor escribe con la v2 **antes** de `READY` → `ROLLOUT_VIOLATION_DETECTED`. Cuando todos confirman, el sampler ve la v2 en los topics y el sistema emite `ROLLOUT_RELEASED` solo (`reportedBy = wire-sampler`).
- **Escenario 16**: tras liberar, consumidores con lag → `ROLLOUT_ANOMALY_DETECTED` y no se cierra solo; el productor hace `rollback` → `ROLLED_BACK`. Con los consumidores al día, `ROLLOUT_COMPLETED` por `monitoring` al terminar la ventana.

### 3.9 Por qué el rollback es seguro

Cuando el rollout llega a `RELEASED`, todos los consumidores ya leen la versión nueva **y** la anterior: es lo que se comprobó en los acks. Si el productor vuelve a escribir con la versión anterior, nadie se rompe. Por eso el rollback solo se permite desde `RELEASED`.

### 3.10 Versiones del contrato

| Versión | Qué añadió |
|---|---|
| v1 | Ciclo completo: petición, aprobación, anuncio, participantes, acks, dispensas, `READY`, vencimiento y ampliación, liberación, fin y cancelación |
| v2 | `ROLLOUT_VIOLATION_DETECTED` (uso antes de `READY`, visto en el wire) |
| v3 | `ROLLOUT_ANOMALY_DETECTED` y `ROLLOUT_ROLLED_BACK` (monitorización tras liberar) |

### 3.11 Límites conocidos

- **Las órdenes llegan por línea de comandos.** En una versión real llegarían desde una API, un bot de chat o un formulario.
- **Un ack `DECLARED` es confianza pura**: no hay forma de verificarlo con metadata nativa.
- **Las anomalías solo ven lag y groups desaparecidos.** Un consumidor que lee pero falla al deserializar y descarta mensajes no se detecta.
- **Un rollout por cluster.** El mismo subject en `bss` y en `cdr` son dos subjects distintos y, hoy, dos rollouts. Está entre las decisiones abiertas (`docs/03` §10).
- **Las cifras de la política** (preaviso, aprobación, ventana, umbral) son propuestas, pendientes de decisión de la organización.

---

## 4. `lineagefacts`: quién produce, quién consume y qué viaja por los topics

### 4.1 Qué es y por qué se llama así

*Lineage* (linaje) es el mapa de por dónde fluyen los datos: quién escribe en un contrato y quién lo lee. Sin ese mapa, el coordinador no sabe a quién pedir confirmación ni a quién avisar.

En el caso de partida no hay catálogo de equipos, y en la fase 1 solo podemos usar lo que Kafka ya sabe. El proceso `avro-lineage` pregunta periódicamente a Kafka (con el AdminClient) y publica lo que deduce en `<cluster>.platform.lineagefacts.v1`. Son **hechos** porque cuentan lo observado, pero hechos **con grado de confianza**: es una observación indirecta, no una certeza. Por eso cada uno lleva `confidence` y la lista de `evidence` que lo respalda.

Desde la v2 del contrato, el mismo proceso incluye el **sampler del wire**: lee los últimos mensajes de los topics y anota qué schema ids se están escribiendo de verdad.

### 4.2 Antes de nada: topics de tenant y subjects

En el escenario imaginario, un mismo contrato se publica en **varios topics, uno por marca (tenant)**, y todos comparten el subject (TopicNameStrategy sin el sufijo):

```
subject:  bss.sales.quote.v1-value
topics:   bss.sales.quote.v1.nimbus
          bss.sales.quote.v1.koala
          ...
```

`TopicNames` hace esa traducción: `<cluster>.<dominio>.<subject>.<versión>.<tenant>` → subject `<cluster>.<dominio>.<subject>.<versión>-value` + tenant. Todo el lineage se agrega **por subject**, con la lista de tenants en los que se ha visto cada cosa. El dominio `platform` (nuestros propios topics) se ignora.

### 4.3 El enum `LineageFactType`: los tipos de hecho

| Valor | Qué dice | De dónde sale |
|---|---|---|
| `CONSUMER_GROUP_ATTACHED` | "Este consumer group lee este subject, en estos tenants" | Groups con partitions asignadas o con offsets confirmados en los topics del subject |
| `CONSUMER_GROUP_DETACHED` | "Este group ya no aparece vinculado" | Dejó de tener partitions asignadas y offsets |
| `PRODUCER_EVIDENCE_OBSERVED` | "Hay indicios de que esta identidad escribe en este subject" | ACLs de escritura o productores activos en las particiones |
| `PRODUCER_EVIDENCE_WITHDRAWN` | "Ese indicio ha desaparecido" | Se retiró la ACL o caducó el productor |
| `SCHEMA_ID_FIRST_SEEN` | "En este topic de tenant se está escribiendo con este schema id (= esta versión)" | Sampler del wire |
| `SCHEMA_ID_RETIRED` | "Ese schema id ya no está en ningún mensaje de ese topic" | Sampler del wire (con lectura completa) o topic borrado |
| `UNKNOWN` | Red de seguridad, nunca se emite | — |

Como en las demás familias, **solo se emiten cambios**. `ATTACHED` funciona como *upsert*: se vuelve a emitir solo si cambian los tenants, la vía o la confianza. Una segunda pasada sin cambios produce cero hechos.

### 4.4 Consumidores: `consumerGroupAttached` / `consumerGroupDetached`

| Campo | Significado |
|---|---|
| `group` | Nombre del consumer group |
| `tenants` | En qué topics de tenant del subject lo vemos |
| `via` | Enum `AttachVia`: cómo lo sabemos (abajo) |
| `groupState` | Estado del group en Kafka (`Stable`, `Empty`…) |
| `confidence` | Fiabilidad de la evidencia (0-1) |
| `evidence` | Lista de `{method, detail}` que lo justifican |

**`AttachVia`:**

| Valor | Significado | Confianza |
|---|---|---|
| `ASSIGNMENT` | El group tiene miembros vivos con partitions asignadas: **está consumiendo ahora** | 0,95 |
| `COMMITTED_OFFSETS` | No tiene miembros, pero conserva offsets confirmados: **está dormido** (parado, o consume por lotes). Solo se ve mientras Kafka no caduque esos offsets (`offsets.retention.minutes`) | 0,70 |
| `UNKNOWN` | Red de seguridad | — |

`DETACHED` lleva `group` y `reason` (p. ej. "sin partitions asignadas ni offsets confirmados"). Un group que se desvincula **no** se quita de los rollouts abiertos: un consumidor parado temporalmente no debe dejar de bloquear la liberación.

### 4.5 Productores: `producerEvidenceObserved` / `producerEvidenceWithdrawn`

Kafka no tiene un concepto de "productor de un topic". Hay dos indicios, y se combinan porque ninguno basta solo:

| `EvidenceMethod` | Qué dice | Qué falta | Confianza |
|---|---|---|---|
| `ACL` | Esta identidad (principal mTLS) **puede** escribir en el topic | No dice si escribe de verdad | 0,50 |
| `DESCRIBE_PRODUCERS` | Alguien **ha escrito** en esta partición hace poco (lo dice el broker) | La identidad: solo da un `producerId` numérico opaco | 0,80 |

`identity` es el principal (ACL) o el `producerId` (`DESCRIBE_PRODUCERS`). `WITHDRAWN` lleva `identity`, `method` y `reason` (p. ej. "ya no hay una ACL WRITE que lo permita").

Las confianzas son fijas por método y elegidas por criterio, sin calibrar. Quien consume los hechos decide qué umbral exigir.

### 4.6 El wire: `schemaIdFirstSeen` / `schemaIdRetired`

Cada mensaje Avro que escribe un productor con el serializer de Confluent empieza con 5 bytes: un `0x00` (*magic byte*) y el **schema id** (4 bytes). El sampler lee solo esa cabecera, no el contenido. Con eso sabe **qué versión del contrato se está escribiendo realmente** en cada topic de tenant. Es la única forma de ver el comportamiento real del productor con metadata nativa.

**Cómo muestrea:** sin consumer group (`assign()`), lee los **últimos K = 200 mensajes** de cada partición. Si la partición tiene 200 mensajes o menos, la lectura es **exhaustiva**: ha visto todo lo que queda en el topic.

**`schemaIdFirstSeen`:**

| Campo | Significado |
|---|---|
| `tenant`, `schemaId` | Dónde y qué id |
| `version` | Versión del subject con ese id, resuelta con `schemafacts`. **Null = id huérfano**: alguien escribe en este topic con un esquema de otro subject |
| `fingerprint` | Huella de esa versión |
| `firstSeenAt` | Timestamp del mensaje más antiguo con ese id en la muestra. Si la muestra no es exhaustiva, es una cota: el primer uso real pudo ser antes |
| `exhaustive` | Si se leyó la partición entera |
| `evidence` | Método `WIRE_SAMPLE` y detalle |

**`schemaIdRetired`:** `tenant`, `schemaId`, `version` y `reason`. Solo se emite en dos casos:

- **Lectura exhaustiva** en la que el id ya no aparece: la retención ya borró esos mensajes.
- **El topic se ha borrado**: ya no hay datos que un consumidor pueda encontrar.

Con una muestra parcial no se puede afirmar que un id ya no está, así que no se dice nada.

**El suelo.** Con los ids vigentes (vistos y no retirados) se calcula qué versiones quedan en los topics (`liveVersions`) y la más antigua: el **suelo** del subject. Es la versión más vieja que un consumidor puede encontrarse hoy. Cuando cambia, el motor de evaluación emite `SUBJECT_FLOOR_CHANGED` (§2.8). Es justo el dato que debería usar un ack `VERIFIED` (§3.5): comprobar el lector contra lo que queda en los topics, no contra todo lo vivo en el SR.

### 4.7 Para qué lo usan los demás

| Quién | Qué usa | Para qué |
|---|---|---|
| Coordinador | Groups `ATTACHED` | Calcular participantes (`auto=true`) y añadir los que aparecen después (`OBSERVED`) |
| Coordinador | `SCHEMA_ID_FIRST_SEEN` de la versión anunciada | **Antes** de `READY` → `ROLLOUT_VIOLATION_DETECTED`. **En** `READY` → `ROLLOUT_RELEASED` (`reportedBy = wire-sampler`): la liberación se detecta sola |
| Coordinador | Groups conocidos | Saber a quién medir el lag durante la monitorización |
| Motor de evaluación | Wire | `PREMATURE_SCHEMA_USE` (versión `BACKWARD_ONLY` usada sin rollout `READY`) y `SUBJECT_FLOOR_CHANGED` |
| Motor de evaluación | Groups vinculados | `TOPIC_DELETED_WITH_CONSUMERS` (junto con `topicfacts`) |

### 4.8 Ejemplos reales del lab

**Primera pasada en `bss`** (§6p de `docs/05`): 8 hechos.

| Hecho | Qué se vio |
|---|---|
| `ATTACHED` `crm-sync` | `ASSIGNMENT`, tenant `nimbus`: consumiendo en ese momento |
| `ATTACHED` `billing-app` | `COMMITTED_OFFSETS`, tenants `koala` y `nimbus`: dormido, pero con offsets |
| `PRODUCER_EVIDENCE_OBSERVED` × 2 | ACL de escritura de `app-sales-producer` y `app-customers-producer` |
| `PRODUCER_EVIDENCE_OBSERVED` × 3 | `producerId` 3062, 3063 y 3064 activos (`DESCRIBE_PRODUCERS`) |

Una segunda pasada dio cero hechos nuevos.

**Escenario 14, participante que aparece a mitad** (`bss.customers.accountcreated`):

1. El lineage ve a `crm-sync`. Se pide el rollout con `auto=true` y `crm-sync` entra como participante.
2. Se registra la versión BACKWARD y el coordinador anuncia.
3. Arranca un group **nuevo**, `analytics-batch`. El lineage emite `ATTACHED`, el coordinador lo añade como `OBSERVED` (pendiente) y el notificador le manda el anuncio con el plazo que queda.

**Escenario 15, uso prematuro y liberación automática** (mismo subject):

1. Rollout con la v6 anunciada; los participantes no han confirmado.
2. Un "productor" escribe mensajes con el schema id de la v6. El sampler emite `SCHEMA_ID_FIRST_SEEN` (v6) y el coordinador, `ROLLOUT_VIOLATION_DETECTED`, con 4 avisos (productor, gobierno, `crm-sync`, `analytics-batch`).
3. Los participantes confirman → `READY`. Como la v6 ya está en el wire, el coordinador emite `ROLLOUT_RELEASED` por `wire-sampler`, sin que nadie lo comunique.

**Escenario 17, retirada y suelo** (`bss.sales.offer`, un solo topic de tenant):

| Paso | Qué se hizo | Hechos y juicios |
|---|---|---|
| 1 | 3 mensajes con el id de la v1 (38) y 3 con el de la v2 (39) | `FIRST_SEEN` de las dos. Suelo = v1 (`SUBJECT_FLOOR_CHANGED`, `FIRST_OBSERVATION`) |
| 2 | Se borran los 3 primeros mensajes (`DeleteRecords`, que simula la retención). Muestra **parcial** (K=2) | Nada: con una muestra parcial no se puede afirmar |
| 3 | Lectura exhaustiva | `SCHEMA_ID_RETIRED` de la v1. Suelo = v2 (`RETIRED_FROM_WIRE`) |
| 4 | Se borra el topic | Se retiran los ids que quedaban; el suelo desaparece |

### 4.8b Para qué sirven los hechos "de baja" (`DETACHED`, `WITHDRAWN`, `RETIRED`)

El estado del lineage no se guarda: se calcula repasando los hechos, igual que un rollout (§3.1). Si solo hubiera hechos de alta, el mapa **solo podría crecer**. Un group que dejó de consumir hace un año seguiría apareciendo como consumidor, y una versión que ya no está en ningún topic seguiría contando como viva. Los hechos de baja hacen que el mapa refleje **el presente** y dejan en la historia **cuándo** terminó cada relación. Es lo mismo que hace `schemafacts` con los borrados de versiones.

| Hecho de baja | Qué cambia en el estado | Quién lo usa hoy | Para qué |
|---|---|---|---|
| `CONSUMER_GROUP_DETACHED` | El group deja de contar como consumidor del subject | **Coordinador**, al pedir un rollout con `auto=true` | No pedir confirmación a groups que ya no existen |
| | | **Monitorización** tras liberar | Si un participante se desvincula después de `RELEASED`, se marca la anomalía `GROUP_GONE`. Puede que haya caído por culpa del cambio |
| | | **Motor de evaluación** | `TOPIC_DELETED_WITH_CONSUMERS` solo cuenta a los groups vinculados **en ese momento** |
| `PRODUCER_EVIDENCE_WITHDRAWN` | La identidad deja de contar como posible productor (ACL retirada) o como productor reciente (`producerId` caducado) | Solo el mapa (`lineage-graph`). **Ninguna regla ni el coordinador lo usan todavía** | Saber quién puede escribir hoy en un subject, y en el futuro avisar o vigilar a los productores reales |
| `SCHEMA_ID_RETIRED` | La versión deja de estar en los topics de ese tenant | **Motor de evaluación** | Calcular el suelo y emitir `SUBJECT_FLOOR_CHANGED` |
| | | (pendiente) **Ack `VERIFIED`** | Comprobar al consumidor solo contra lo que realmente queda en los topics (§3.5) |
| | | (futuro) **Limpieza del SR** | Saber cuándo una versión antigua ya no la puede encontrar nadie y se podría retirar sin riesgo |

Que se emita una baja no significa que se actúe sobre ella. Un group `DETACHED` **sigue siendo participante** de un rollout abierto: puede estar parado temporalmente (un despliegue, un batch nocturno), y si se quitara solo se saltaría la confirmación. La baja sirve para decidir a quién incluir en un rollout **nuevo**, no para sacar a nadie de uno en marcha.

### 4.9 Puntos ciegos y límites

- **Consumidores invisibles.** Un consumidor con `assign()` y sin commits de offsets no existe para Kafka. Nuestros propios procesos son así.
- **No sabemos con qué esquema lee nadie.** El lineage dice que `crm-sync` lee el subject, pero no si lo hace con la v2 o la v5. Por eso hacen falta los acks (§3.5).
- **Los offsets caducan.** Un group parado más tiempo que la retención de offsets desaparece del lineage.
- **No distingue un consumidor real de uno de prueba.** En el lab, el group temporal `coupon-tmp` entró como participante. Esto conecta con `NOT_AFFECTED` y con los waivers.
- **El `producerId` es opaco.** `DESCRIBE_PRODUCERS` dice que alguien escribió, no quién. Combinarlo con la ACL ayuda, pero no lo resuelve.
- **El sampler lee datos de negocio.** Necesita `Read` sobre los topics de tenant, un privilegio alto. Solo lee la cabecera, pero el permiso es el mismo.
- **K = 200 rara vez es exhaustivo en topics grandes.** Con mucho tráfico, el sampler detecta bien lo que **aparece**, pero casi nunca puede afirmar que algo **se ha retirado**. El suelo subiría muy poco en producción: haría falta una lectura completa periódica u otra estrategia.
- **El wire está simulado.** En el lab solo se escriben los 5 bytes de cabecera, que es exactamente lo que el serializer de Confluent pone delante del Avro.
- **Los ids huérfanos** (`version` null) se registran, pero ninguna regla los juzga todavía.

### 4.10 Versiones del contrato

| Versión | Qué añadió |
|---|---|
| v1 | Consumidores (`ATTACHED`/`DETACHED`) y productores (`OBSERVED`/`WITHDRAWN`) |
| v2 | Wire: `SCHEMA_ID_FIRST_SEEN` y `SCHEMA_ID_RETIRED` |

---

## 5. `topicfacts`: la vida de los topics de tenant

### 5.1 Qué es y por qué se llama así

Son los **hechos sobre los topics**: cuándo aparece un topic de tenant, cuándo desaparece, y cuándo cambia su configuración o su número de particiones. Los publica `avro-topics` en `<cluster>.platform.topicfacts.v1`.

El motivo de tenerlos: los esquemas viven en el SR, pero **los datos viven en los topics**. Lo que les pasa a los topics cambia lo que un consumidor puede encontrarse:

- un **tenant nuevo** a mitad de un rollout trae productores y consumidores que no estaban en la cuenta;
- **borrar un topic** con consumidores los deja sin datos;
- la **retención** decide cuánto tiempo siguen circulando las versiones viejas (y, por tanto, el suelo).

`avro-topics` es un proceso separado de `avro-lineage` a propósito: solo consulta **metadata** (lista de topics, configuración, particiones) y **no tiene permiso de lectura sobre los datos**. El sampler sí lo necesita. Así, cada proceso tiene el mínimo privilegio que le hace falta.

Solo observa topics con la nomenclatura de tenant (`<cluster>.<dominio>.<subject>.<versión>.<tenant>`). Los de `platform` y los demás se ignoran. Cada hecho lleva el `subjectName` al que pertenece el topic y el `topic` concreto.

### 5.2 El enum `TopicFactType`

| Valor | Qué dice | Ranura |
|---|---|---|
| `TOPIC_CREATED` | Ha aparecido un topic de tenant | `topicCreated` |
| `TOPIC_DELETED` | Ha desaparecido | `topicDeleted` |
| `TOPIC_CONFIG_CHANGED` | Ha cambiado su configuración propia | `topicConfigChanged` |
| `TOPIC_PARTITIONS_INCREASED` | Se le han añadido particiones (Kafka no permite quitarlas) | `topicPartitionsIncreased` |
| `UNKNOWN` | Red de seguridad, nunca se emite | — |

### 5.3 Las ranuras

**`topicCreated`:**

| Campo | Significado |
|---|---|
| `tenant` | La marca (`nimbus`, `koala`…) |
| `partitions`, `replicationFactor` | Cómo se creó |
| `configs` | Su configuración **propia** (`retention.ms`, `cleanup.policy`…), no la heredada del cluster |
| `createdBy` | Quién lo creó. Hoy siempre null: Kafka no lo guarda |
| `via` | Enum `TopicVia`: `ADMIN_POLL` (lo descubrimos preguntando a Kafka, lo único que hay hoy) u `OPERATOR` (reservado para cuando un operador de topics informe directamente) |
| `baseline` | `true` si el topic ya existía la primera vez que miramos: su creación real es anterior y desconocida. Es el equivalente de la foto `STATE_OBSERVED` de `schemafacts` |

**`topicDeleted`:** `tenant`, `deletedBy` (null hoy) y `via`.

**`topicConfigChanged`:** `tenant` y `changes`, un mapa `clave → {from, to}`. Un `null` significa "sin valor propio, rige el del cluster". Ejemplo: `retention.ms: {from: "86400000", to: "3600000"}`.

**`topicPartitionsIncreased`:** `tenant`, `from` y `to`.

Solo se registra la configuración **propia** del topic. Si cambiara un valor por defecto del cluster, afectaría a todos los topics a la vez y no aparecería aquí.

### 5.4 Para qué lo usan los demás: los juicios de topics

El motor de evaluación cruza `topicfacts` con el lineage y los rollouts (`TopicAssessor`):

| Regla | Gravedad | Cruce | Por qué importa |
|---|---|---|---|
| `TENANT_ADDED_DURING_ROLLOUT` | WARNING | `TOPIC_CREATED` + rollout abierto del subject | Un tenant nuevo trae productores y consumidores que no estaban en la cuenta del rollout. Salta con cualquier rollout abierto (desde `APPROVED` hasta el cierre), no solo antes de `READY` |
| `TOPIC_DELETED_WITH_CONSUMERS` | WARNING | `TOPIC_DELETED` + groups vinculados (lineage) | Alguien borró un topic que todavía tenía consumidores |
| `UNBOUNDED_RETENTION` | INFO | `TOPIC_CREATED` o cambio con `retention.ms=-1` | Los mensajes no caducan nunca: las versiones viejas nunca saldrán del topic y el suelo del subject nunca subirá |

Se descartó una regla que se había apuntado ("retención por debajo del plazo de un rollout"). Acortar la retención hace que las versiones viejas desaparezcan **antes**, y eso no perjudica al rollout.

### 5.5 Ejemplos reales del lab

**Primera foto** (`bss` y `cdr`): 3 `TOPIC_CREATED` con `baseline = true` en cada cluster. Los topics ya existían.

**Cambios reales en `bss`:**

| Qué se hizo | Hecho |
|---|---|
| `retention.ms` de 1 día a 1 hora, a mano | `TOPIC_CONFIG_CHANGED` `86400000 → 3600000` |
| ~90 s después, **el Topic Operator de Strimzi lo revirtió** solo (el `KafkaTopic` declaraba 1 día) | `TOPIC_CONFIG_CHANGED` `3600000 → 86400000` |
| `bss.sales.quote.v1.koala` de 2 a 4 particiones | `TOPIC_PARTITIONS_INCREASED` `2 → 4` (el operador no puede revertirlo: Kafka no reduce particiones) |
| Alta y baja de un tenant `zafiro` | `TOPIC_CREATED` y `TOPIC_DELETED` |
| Repetir la foto sin cambios | 0 hechos |

Hallazgo colateral: un cambio manual que el operador revierte enseguida **deja rastro igualmente**. Sirve para detectar desvíos entre lo declarado (el `KafkaTopic`) y lo real.

**Escenario 18** (`bss.sales.coupon`, con un rollout abierto):

| Paso | Hechos | Juicios |
|---|---|---|
| Se crea el tenant `nimbus` con `retention.ms=-1` | `TOPIC_CREATED` | `TENANT_ADDED_DURING_ROLLOUT` (WARNING) y `UNBOUNDED_RETENTION` (INFO) |
| Un group lo consume | (lineage) `CONSUMER_GROUP_ATTACHED` | — |
| Se borra el topic con el group aún vinculado | `TOPIC_DELETED` | `TOPIC_DELETED_WITH_CONSUMERS` (WARNING) |
| Poco después | (lineage) `CONSUMER_GROUP_DETACHED`: Kafka borra los offsets del group al borrar el topic | — |

### 5.6 Límites conocidos

- **Ni quién ni cuándo exacto.** Kafka no guarda quién creó o borró un topic. El `occurredAt` es el momento de la foto (el sondeo es cada 5 s en vivo), no el del cambio real. `via = OPERATOR` y `createdBy` quedan reservados para cuando un operador de topics informe directamente.
- **Carrera entre procesos.** `avro-topics` y `avro-lineage` sondean por separado. Al borrar un topic, Kafka borra los offsets de sus groups. Si el lineage ve la desvinculación **antes** de que `avro-topics` vea el borrado, `TOPIC_DELETED_WITH_CONSUMERS` no salta. En el escenario 18 funcionó, pero no está garantizado.
- **Solo topics con nomenclatura de tenant.** Un topic con otro nombre no existe para el sistema.

### 5.7 Versiones del contrato

| Versión | Qué añadió |
|---|---|
| v1 | Alta, baja, cambio de configuración y aumento de particiones |

---

## 6. `notifications`: avisar a las personas

### 6.1 Qué es y por qué se llama así

Todo lo anterior queda en topics que ninguna persona lee. El **notificador** (`avro-notifier`) convierte los eventos de rollout y los juicios importantes en **avisos** a quien tenga que actuar, y deja constancia de cada aviso en `<cluster>.platform.notifications.v1`.

Es una familia propia porque **avisar es comunicación, no un hecho ni una decisión**. Sus preguntas son otras: a quién, con qué texto, por qué canal, y si llegó. Por eso:

- tiene **retención de 90 días**, no infinita: la historia de lo que pasó ya está en hechos, juicios y rollouts;
- la clave del mensaje es el `rolloutId`, así que todos los avisos de un rollout van juntos y en orden.

Es el único proceso que avisa: lee `rolloutevents` y `assessments`, y nadie más manda mensajes a personas.

### 6.2 El ciclo de vida de un aviso: el enum `NotificationEventType`

Cada aviso pasa por varios eventos, todos con el mismo `notificationId`:

```
NOTIFICATION_REQUESTED ──▶ NOTIFICATION_RENDERED ──▶ NOTIFICATION_DELIVERED
                                       │
                                       └──▶ NOTIFICATION_FAILED (intento 1, 2, 3…) ──▶ DELIVERED o se deja de insistir
```

| Valor | Qué cuenta |
|---|---|
| `NOTIFICATION_REQUESTED` | **Qué** hay que avisar y **a quién**: destinatario, plantilla, canal y todos los datos necesarios (`params`). Se decide a partir del evento causante |
| `NOTIFICATION_RENDERED` | **Qué texto** se redactó: título y cuerpo finales, y quién lo redactó |
| `NOTIFICATION_DELIVERED` | Se entregó: canal, número de intento, destino concreto |
| `NOTIFICATION_FAILED` | Falló un intento: canal, intento, error |
| `UNKNOWN` | Red de seguridad, nunca se emite |

¿Por qué separar pedir, redactar y entregar?

- **Lo auditable es lo que se dijo.** El texto se redacta una sola vez y se guarda. Si mañana cambian las plantillas, los avisos antiguos no cambian.
- **Los reintentos reutilizan el texto guardado.** No se redacta de nuevo.
- **`params` guarda todos los datos.** Así un aviso se puede volver a redactar con otra plantilla (o con un agente) sin consultar nada más.

### 6.3 Los campos

**Sobre:** `notificationId` (UUIDv5 de cluster + rollout + evento causante + destinatario + plantilla: el mismo aviso nunca se duplica, por muchas veces que se relance el notificador), `rolloutId` y `subjectName`.

**`notificationRequested`:**

| Campo | Significado |
|---|---|
| `recipient` | Destinatario **lógico**: un equipo (`equipo-customers`, `owner-sales`), un consumer group (`crm-sync`) o `platform-governance`. **Nunca un email**: traducir "quién es `crm-sync`" a una persona o un canal es trabajo del notificador y, en una organización real, de un catálogo que en el caso de partida no existe |
| `recipientKind` | Enum `RecipientKind`: `OWNER` (el equipo productor, dueño del subject), `PARTICIPANT` (un consumidor del rollout), `GOVERNANCE` (gobierno de la plataforma) |
| `template` | Qué plantilla usar (`ANNOUNCED`, `REMINDER`, `VIOLATION`…, tabla abajo) |
| `channel` | Canal de entrega (en el lab, `outbox`) |
| `params` | Datos para redactar: subject, versión, fecha D, pendientes, motivos… |
| `causedByEventId` | El evento de rollout o el juicio que lo provocó |

**`notificationRendered`:** `renderedBy` (enum `RenderedBy`: `TEMPLATE` hoy; `AGENT` previsto para una redacción con IA), `templateVersion`, `title`, `text` y, si lo redacta un agente, `agentModel` y `promptVersion` para que sea auditable.

**`notificationDelivered`:** `channel`, `attempt`, `destination`. **`notificationFailed`:** `channel`, `attempt`, `error`.

### 6.4 Qué se avisa y a quién: avisos de rollout

| Evento de rollout | Plantilla | Productor (`OWNER`) | Gobierno | Participantes |
|---|---|---|---|---|
| `ROLLOUT_ANNOUNCED` | `ANNOUNCED` | — | — | Todos: "actualiza tu lector antes de D" |
| `PARTICIPANT_ADDED` (`OBSERVED`, tras el anuncio) | `ANNOUNCED` | — | — | Solo el nuevo, con el plazo que quede |
| `CONSUMER_ACK_EVALUATED` | `PROGRESS` / `ACK_REJECTED` | Progreso (x/y confirmados, quién falta) | — | Si se rechaza, al afectado, con los motivos |
| `ROLLOUT_READY` | `READY` | "Ya puedes liberar" | — | — |
| `ROLLOUT_OVERDUE` | `OVERDUE` | Sí | Sí | Los pendientes |
| `ROLLOUT_DEADLINE_EXTENDED` | `EXTENDED` | — | — | Los pendientes, con la fecha nueva |
| `ROLLOUT_VIOLATION_DETECTED` | `VIOLATION` | Sí | Sí | **Solo los pendientes**: quien ya confirmó no tiene nada que hacer |
| `ROLLOUT_RELEASED` | `RELEASED` | — | — | Todos: "vigila tus consumidores" |
| `ROLLOUT_ANOMALY_DETECTED` | `ANOMALY` | Sí | — | El afectado |
| `ROLLOUT_ROLLED_BACK` | `ROLLED_BACK` | Sí | Sí | Todos: "no tenéis que hacer nada" |
| `ROLLOUT_COMPLETED` | `COMPLETED` | Sí | — | Todos |
| `ROLLOUT_CANCELLED` | `CANCELLED` | Sí | — | Todos, solo si ya se había anunciado |

No generan aviso la petición, la aprobación, el ack enviado (`SUBMITTED`; el aviso sale con su evaluación) ni la dispensa.

**Recordatorios por reloj** (`REMINDER`): a D-7, D-3 y D-1, solo a los participantes pendientes o rechazados. Si el notificador se ejecuta tarde, manda solo el hito más reciente (no tres de golpe), y cada hito una sola vez por fecha D. Si se amplía el plazo, los hitos cuentan de nuevo para la fecha nueva.

### 6.5 Avisos de juicios (sin rollout)

Los juicios de `assessments` también avisan, según su gravedad:

| Gravedad | A quién | Cómo |
|---|---|---|
| `CRITICAL` | Dueño del dominio (`owner-<dominio>`) + `platform-governance` + los groups que nombre el juicio | **Uno a uno y en el acto**: puede estar rompiendo consumidores ya |
| `WARNING` | Dueño del dominio + groups nombrados | **Agrupados en un resumen** por subject, destinatario y ventana de 15 minutos. El resumen sale al cerrarse la ventana |
| `INFO` | Nadie | Queda en el topic para consulta |

Más reglas:

- **El dueño es lógico.** Sin catálogo, el dueño de `bss.sales.payment` es `owner-sales`, la dirección lógica del dominio.
- **Solo juicios recientes y vigentes.** Se avisan juicios del ruleset vigente observados hace menos de 24 h. Así, la primera ejecución no avisa de toda la historia.
- **Estos avisos usan como `rolloutId`** la convención `assessment/<subject>`. El contrato exige un valor y es la clave de partición.

¿Por qué agrupar por subject **y** ventana? Agrupar solo por subject haría un aviso eterno: un subject con actividad continua acumularía un resumen sin fin, que cambia todo el tiempo. Con ventanas, cada resumen es una foto cerrada que ya no cambia.

### 6.6 Entrega: canal, reintentos e idempotencia

- **Canal del lab: un buzón local.** `.lab/outbox/<cluster>/<destinatario>.log`, un fichero por destinatario, detrás de una interfaz `Channel`. Un chat, email o un gestor de incidencias serían otra implementación de esa interfaz y son decisión de la organización (`docs/03` §10).
- **Reintentos.** Cada intento fallido deja un `NOTIFICATION_FAILED`. Tras 3 intentos se deja de insistir y queda a la vista. Relanzar el notificador reintenta lo pendiente.
- **Idempotencia.** Al arrancar, el notificador lee lo ya publicado. Lo entregado no se repite; lo pedido pero no entregado se reintenta.

### 6.7 Ejemplos reales del buzón del lab

**Lo que recibió el consumidor `crm-sync`** durante los escenarios 15 y 16 (`bss.customers.accountcreated`), resumido:

```
=== [Rollout] Actualiza tu lector de bss.customers.accountcreated.v1-value antes del 2026-12-22T09:00:00Z ===
Se ha registrado la v12 … con un cambio solo compatible hacia atrás: quitar email (A).
Los consumidores deben actualizar su esquema de lectura ANTES de la fecha D …; el productor no liberará hasta que todos confirmen.
Cómo confirmar: envía tu esquema de lector (ack VERIFIED) o declara 'actualizado' / 'no afectado' al coordinador.

=== [Rollout] …: v12 liberada ===
El productor ha liberado la v12. Si ves lag o errores en tus consumidores, avisa al equipo productor.

=== [Rollout] Anomalía tras liberar …: crm-sync ===
Tras liberar la v12, crm-sync muestra una anomalía (LAG: lag 11 > umbral 5). … El rollout no se completará solo mientras haya anomalías.

=== [Rollout] …: revertido ===
El productor ha vuelto a la versión anterior … Los consumidores ya leen la v12 y entienden los datos anteriores: no hay que hacer nada.
```

Después, un segundo rollout (v14) con el ciclo anuncio → liberada → completado.

**Lo que recibió el dueño del dominio `sales`** (`owner-sales`), avisos de juicios:

```
=== [Evaluación] WARNING UNANNOUNCED_BACKWARD_CHANGE: bss.sales.payment.v1-value ===
v3 solo es compatible hacia atrás frente a las versiones vivas y no hay un rollout aprobado que lo cubra
Qué hacer: pide un rollout aprobado para este cambio o revierte la versión.
Detalles:
- comparedWith: [1, 2]

=== [Evaluación] CRITICAL BREAKING_CHANGE: bss.sales.chargeback.v1-value ===
v2 es incompatible en ambos sentidos frente a las versiones vivas
Qué hacer: la versión rompe a lectores y escritores; revierte o publica una versión mayor nueva.
```

**Lo que recibió el group de prueba `coupon-tmp`** (escenario 18): el `TOPIC_DELETED_WITH_CONSUMERS` del topic que le borraron, porque el juicio lo nombraba.

**Agrupación** (`docs/05` §6w): con el historial real de `bss`, los 9 avisos WARNING para `owner-sales` se convirtieron en 5 resúmenes, uno por subject (`coupon`, `credit`, `note`, `payment`, `voucher`).

### 6.8 Límites conocidos

- **Destinatarios lógicos sin resolver.** Nadie sabe hoy quién es `owner-sales` ni a qué equipo pertenece `crm-sync`. Hace falta un catálogo o una tabla de correspondencias, que es decisión de la organización.
- **La audiencia depende solo de la gravedad**, no de la regla concreta. Por ejemplo, no se puede decidir que `SUBJECT_WITHOUT_EXPLICIT_COMPAT` vaya solo a gobierno.
- **No hay acuse de recibo de los avisos de juicios.** No se sabe si alguien los leyó ni si hizo algo.
- **No se agrupan avisos de varios subjects** en un único resumen para el mismo destinatario.
- **Textos que conviene revisar:**
  - El anuncio dice "declara 'actualizado' / 'no afectado'"; habría que alinearlo con el significado acordado de `DECLARED` y `NOT_AFFECTED` (§3.5).
  - El aviso de completado dice "la v14 es el nuevo suelo del subject". Es el suelo según el rollout; el suelo real lo calcula el wire (§4.6) y puede no coincidir.
- **El buzón del lab conserva solo las últimas ejecuciones.** Avisos de escenarios anteriores (como los recordatorios del escenario 12) ya no están en los ficheros, aunque sí quedaron en el topic.

### 6.9 Versiones del contrato

| Versión | Qué contiene |
|---|---|
| v1 | Pedido, redactado, entregado y fallido. Los avisos de juicios y los resúmenes no necesitaron cambiar el contrato: son plantillas nuevas (`ASSESSMENT`, `ASSESSMENT_DIGEST`) |

---

## 7. Un caso de punta a punta

Un único caso recorrido por todas las familias. Está montado con piezas reales del laboratorio: el subject, los consumidores y el productor son los de los escenarios 14, 15 y 16 (`bss.customers.accountcreated`). La columna "Verificado" dice dónde se probó cada paso.

**El punto de partida:**

- Subject `bss.customers.accountcreated.v1-value`, en `FORWARD`, del equipo `equipo-customers` (dominio `customers`).
- Topic de tenant `bss.customers.accountcreated.v1.nimbus`.
- Productor `app-customers-producer`.
- Consumidores `crm-sync` (consumiendo) y, más tarde, `analytics-batch`.
- El equipo quiere **quitar el campo obligatorio `email`**: un cambio `BACKWARD_ONLY`, que FORWARD no admite.

### 7.1 Antes del cambio: el sistema ya sabe cosas

| Qué pasa | Familia | Evento | Verificado |
|---|---|---|---|
| El SR tiene las versiones anteriores | `schemafacts` | `VERSION_REGISTERED` (o `STATE_OBSERVED` si el Watcher arrancó en frío) | 08, 14 |
| Existe el topic de tenant `nimbus` | `topicfacts` | `TOPIC_CREATED` (`baseline` si ya existía) | §6r |
| `crm-sync` lo está consumiendo | `lineagefacts` | `CONSUMER_GROUP_ATTACHED` (`ASSIGNMENT`, `nimbus`) | 14 |
| `app-customers-producer` puede escribir y alguien escribe | `lineagefacts` | `PRODUCER_EVIDENCE_OBSERVED` (`ACL` y `DESCRIBE_PRODUCERS`) | §6p |
| En el topic hay mensajes de la versión actual | `lineagefacts` | `SCHEMA_ID_FIRST_SEEN` de esa versión | 15 |
| Primer suelo del subject | `assessments` | `SUBJECT_FLOOR_CHANGED` (`FIRST_OBSERVATION`) | 17 |

### 7.2 La petición

| # | Quién | Qué | Familia | Eventos | Verificado |
|---|---|---|---|---|---|
| 1 | Productor | `request subject=… release=D owner=equipo-customers reason='quitar email' auto=true` | `rolloutevents` | `ROLLOUT_REQUESTED`; `PARTICIPANT_ADDED crm-sync` (`OBSERVED`, sale del lineage); `ROLLOUT_APPROVED` (`policy:auto`) | 14 |
| | Coordinador | Comprueba preaviso, motivo, participantes y que no haya otro rollout abierto | — | Si algo falla, se rechaza y no hay evento | 11 |

Estado: **`APPROVED`**.

### 7.3 El registro de la versión nueva

| # | Quién | Qué | Familia | Eventos | Verificado |
|---|---|---|---|---|---|
| 2 | Productor (pipeline) | Abre la ventana: el subject pasa a `BACKWARD` | `schemafacts` | `COMPATIBILITY_CHANGED FORWARD → BACKWARD` | 14 |
| | Motor de evaluación | Hay un rollout aprobado: es la excepción autorizada | `assessments` | **Ninguna violación** (sin rollout sería `COMPAT_DRIFT`) | 13 |
| 3 | Productor | Registra la versión sin `email` | `schemafacts` | `VERSION_REGISTERED` (con `schemaText`) | 14 |
| | Motor | Clasifica: `BACKWARD_ONLY`, falta `email`, que exigen las anteriores | `assessments` | `SCHEMA_CHANGE_CLASSIFIED` con `coordinatedByRollout = <rollout>`. **Sin** `UNANNOUNCED_BACKWARD_CHANGE` | 11, 13 |
| 4 | Productor | Cierra la ventana: vuelve a `FORWARD` | `schemafacts` | `COMPATIBILITY_CHANGED BACKWARD → FORWARD` | 14 |
| | Motor | Registra la ventana | `assessments` | `COMPAT_WINDOW_CLOSED` (duración, versión dentro, `coordinatedByRollout`) | 13 |

### 7.4 El anuncio y las confirmaciones

| # | Quién | Qué | Familia | Eventos | Verificado |
|---|---|---|---|---|---|
| 5 | Coordinador | Ve la ventana cerrada con una versión `BACKWARD_ONLY` en un rollout aprobado | `rolloutevents` | `ROLLOUT_ANNOUNCED` (versión, huella, evaluación que lo confirma) | 11, 14 |
| | Notificador | Avisa a los consumidores | `notifications` | `REQUESTED` → `RENDERED` → `DELIVERED` de `ANNOUNCED` para `crm-sync` | 13, 14 |
| 6 | Kafka | Arranca un consumer group nuevo, `analytics-batch` | `lineagefacts` | `CONSUMER_GROUP_ATTACHED analytics-batch` | 14 |
| | Coordinador | Lo suma al rollout | `rolloutevents` | `PARTICIPANT_ADDED analytics-batch` (`OBSERVED`) | 14 |
| | Notificador | Le manda el anuncio con el plazo que queda | `notifications` | `ANNOUNCED` para `analytics-batch` | 14 |
| 7 | Reloj | D-7, D-3, D-1 | `notifications` | `REMINDER` solo a los pendientes | 12 |
| 8 | `crm-sync` | Ack `VERIFIED` con su esquema de lectura | `rolloutevents` | `CONSUMER_ACK_SUBMITTED` + `CONSUMER_ACK_EVALUATED` (`ACCEPTED`, o `REJECTED` con el campo que falla) | 11 |
| | Notificador | Progreso al productor; si se rechaza, motivos al consumidor | `notifications` | `PROGRESS` / `ACK_REJECTED` | 11, 12 |
| 9 | `analytics-batch` | Ack (`VERIFIED` o `DECLARED` según cómo lea, §3.5) | `rolloutevents` | `SUBMITTED` + `EVALUATED` | 15 |
| | Coordinador | Todos han confirmado | `rolloutevents` | `ROLLOUT_READY` | 11, 15 |
| | Notificador | "Ya puedes liberar" | `notifications` | `READY` al productor | 12 |

Estado: **`READY`**. Si D llega antes con pendientes: `ROLLOUT_OVERDUE`, avisos a productor, gobierno y pendientes, y la opción de ampliar el plazo (`ROLLOUT_DEADLINE_EXTENDED`).

### 7.5 La liberación

| # | Quién | Qué | Familia | Eventos | Verificado |
|---|---|---|---|---|---|
| 10 | Productor | Despliega y empieza a escribir con la versión nueva | Kafka | Mensajes con el schema id nuevo en `nimbus` | 15 |
| | Sampler | Ve el id nuevo en el wire | `lineagefacts` | `SCHEMA_ID_FIRST_SEEN` (versión nueva) | 15 |
| | Coordinador | Versión anunciada en el wire **y** rollout en `READY` | `rolloutevents` | `ROLLOUT_RELEASED` (`reportedBy = wire-sampler`): **nadie tiene que comunicarlo** | 15 |
| | Notificador | "Vigila tus consumidores" | `notifications` | `RELEASED` a los participantes | 16 |

Estado: **`RELEASED`**, que es la fase de monitorización. El suelo todavía no cambia: la versión anterior sigue en el topic y sigue siendo la más antigua.

### 7.6 La monitorización y el final

**Camino feliz:**

| # | Quién | Qué | Familia | Eventos | Verificado |
|---|---|---|---|---|---|
| 11 | Coordinador | Durante la ventana, mide el lag de cada participante y comprueba que sigan vinculados | — | Nada, si todo va bien | 16 B |
| 12 | Coordinador | Termina la ventana sin anomalías | `rolloutevents` | `ROLLOUT_COMPLETED` (`completedBy = monitoring`) | 16 B |
| | Notificador | Fin | `notifications` | `COMPLETED` al productor y a los participantes | 16 B |
| 13 | Retención | Los mensajes antiguos caducan; una lectura exhaustiva ya no ve el id viejo | `lineagefacts` | `SCHEMA_ID_RETIRED` (versión anterior) | 17 |
| | Motor | Sube el suelo: la versión nueva es la más antigua que queda | `assessments` | `SUBJECT_FLOOR_CHANGED` (`RETIRED_FROM_WIRE`) | 17 |

**Camino con problemas:**

| # | Quién | Qué | Familia | Eventos | Verificado |
|---|---|---|---|---|---|
| 11' | Coordinador | `crm-sync` se queda atrás (lag por encima del umbral) | `rolloutevents` | `ROLLOUT_ANOMALY_DETECTED` (`LAG`) | 16 A |
| | Notificador | Al productor y al afectado | `notifications` | `ANOMALY` | 16 A |
| | Coordinador | Termina la ventana con la anomalía abierta: **no se completa solo** | — | — | 16 A |
| 12' | Productor | Decide revertir (`rollback` con motivo) | `rolloutevents` | `ROLLOUT_ROLLED_BACK`; el subject queda libre | 16 A |
| | Notificador | A todos: "no tenéis que hacer nada" (los consumidores leen las dos versiones) | `notifications` | `ROLLED_BACK` | 16 A |

### 7.7 Las desviaciones que el sistema detecta por el camino

| Si el productor… | El sistema ve | Y produce | Verificado |
|---|---|---|---|
| …abre la ventana BACKWARD **sin** pedir rollout | `COMPATIBILITY_CHANGED` sin rollout | `COMPAT_DRIFT` (WARNING), `UNANNOUNCED_BACKWARD_CHANGE` (WARNING), `COMPAT_WINDOW_CLOSED` sin rollout; aviso agrupado al dueño | 09, 13 |
| …pone el subject en `NONE` o registra algo incompatible | `COMPATIBILITY_CHANGED → NONE` / clasificación `BREAKING` | `COMPAT_DRIFT` y `BREAKING_CHANGE` (CRITICAL), aviso inmediato | 09 |
| …usa un soft delete para colar el cambio | `vsLive` ≠ `vsAll` | `SOFT_DELETE_BYPASS` (CRITICAL) | 03, 09 |
| …escribe con la versión nueva **antes** de `READY` | `SCHEMA_ID_FIRST_SEEN` en `AWAITING_CONSUMERS` | `ROLLOUT_VIOLATION_DETECTED` (avisos a productor, gobierno y pendientes) y `PREMATURE_SCHEMA_USE` (CRITICAL). El rollout sigue su curso | 15 |
| …o alguien crea un tenant nuevo a mitad del rollout | `TOPIC_CREATED` con rollout abierto | `TENANT_ADDED_DURING_ROLLOUT` (WARNING) | 18 |
| …o alguien borra un topic con consumidores | `TOPIC_DELETED` + groups vinculados | `TOPIC_DELETED_WITH_CONSUMERS` (WARNING) | 18 |

### 7.8 Lo que las personas hacen y lo que no

En todo el caso, las personas solo **deciden**: pedir, registrar la versión (su pipeline), confirmar, ampliar, revertir o cancelar. El sistema hace todo lo demás:

- **detecta** el registro, la ventana, la liberación, los consumidores nuevos y los problemas;
- **comprueba** los esquemas de los consumidores, los plazos y la política;
- **avisa** a quien tiene que actuar, solo a quien tiene que actuar.

Todo queda en seis topics, en orden y con ids deterministas: el caso se puede reconstruir y auditar entero después.

---

## 8. Acuerdos y correcciones de esta revisión (2026-11-13)

Lo que ha salido al repasar el sistema con calma. **Nada de esto está implementado todavía**: es la base para cuando volvamos a hablar de código.

### 8.1 Acuerdos de criterio

| # | Acuerdo | Dónde |
|---|---|---|
| A-1 | **Compatibilidades.** Los campos opcionales (con default) se pueden añadir y quitar en `BACKWARD`, `FORWARD` y `FULL`. La diferencia está en los obligatorios: `BACKWARD` permite quitarlos, `FORWARD` añadirlos, `FULL` ninguna de las dos. Se distingue siempre entre **la clase del cambio** (lo que calcula el motor) y **la compatibilidad del subject** (lo que configura el SR) | §2.4 |
| A-2 | **Fuera las `_TRANSITIVE`.** Son demasiado estrictas; con la tendencia FORWARD basta. La ventana de excepción es siempre `FORWARD → BACKWARD → FORWARD` | §3.5 |
| A-3 | **Los tres tipos de confirmación se mantienen**, cada uno para un tipo de sistema: `VERIFIED` = lector Avro convencional con esquema de lectura propio; `DECLARED` = lector sin esquema fijo (`GenericRecord`, Kafka Connect, ksqlDB, Flink genérico); `NOT_AFFECTED` = no deserializa el contenido (MirrorMaker, sinks de bytes, monitorización, groups de prueba), con justificación | §3.5 |
| A-4 | **La gran limitación de la fase 1** es que Kafka no dice con seguridad quién produce en un topic ni con qué esquema lee cada consumidor. Todo lo demás compensa esa carencia con indicios (lineage, wire) y confirmaciones (acks) | §4.9 |

### 8.2 Correcciones pendientes

| # | Qué corregir | Por qué | Dónde |
|---|---|---|---|
| C-1 | **`VERIFIED` debe comprobar al lector contra la versión nueva y las versiones que realmente quedan en los topics** (del suelo hacia arriba), no contra todas las vivas del SR | Hoy puede rechazar a un consumidor preparado por una versión vieja que sigue en el SR pero ya no está en ningún topic. Es el mismo exceso que las `_TRANSITIVE` | §3.5, §4.6 |
| C-2 | Revisar si `vsLive` (frente a todas las vivas del SR) debe seguir decidiendo las reglas, o pasar a usar lo que hay en el wire, por coherencia con A-2 y C-1 | `UNANNOUNCED_BACKWARD_CHANGE` y `BREAKING_CHANGE` se deciden con `vsLive` | §2.5 |
| C-3 | Texto del anuncio: "declara 'actualizado' / 'no afectado'" → explicar cuándo usar cada tipo de ack según A-3 | Un consumidor no sabría cuál le corresponde | §6.8 |
| C-4 | Texto de "completado": "la vN es el nuevo suelo" → no afirmarlo, o tomar el suelo del wire | El suelo real lo calcula el wire y puede no coincidir | §6.8 |
| C-5 | Regenerar las fuentes Avro también en la carpeta real (`watcher/target/generated-sources`) cuando cambie un contrato | Los errores del IDE de hoy venían de fuentes generadas desactualizadas | — |
| C-6 | **El índice de schema ids del sampler del wire debe leer también la foto `STATE_OBSERVED`**, no solo `VERSION_REGISTERED` (`WireSampler.idIndex`) | Encontrado por los tests de integración (`docs/08`, fase 1). Tras un arranque en frío, las versiones que ya existían solo están en la foto: si su id aparece en el wire, sale sin versión ("posible contrato ajeno") y no cuenta para el suelo. Afecta al suelo observado, a C-1 y a `SUBJECT_FLOOR_CHANGED` | §4.6, `LineageIT` |

**Estado (2026-11-21):** C-1, C-3, C-4 y C-6 están hechas en la fase 2 (`docs/08-fases.md`, §2.11). C-5 ya no aplica tal cual: las fuentes Avro las genera el módulo `contract` (`contract/target/generated-sources`), y basta con `mvn generate-sources` en la carpeta real. **C-2 sigue abierta.**

### 8.3 Ideas nuevas (sin decidir)

| # | Idea | Qué haría falta |
|---|---|---|
| I-1 | **Seguimiento de la adopción en evoluciones FORWARD.** En FORWARD nadie se rompe, pero los consumidores que no se actualizan **pierden datos**: ignoran los campos nuevos. Se trataría de hacer visible quién sigue leyendo con versiones antiguas y desde cuándo, sin bloquear al productor | Con metadata nativa no se ve el esquema del consumidor: solo serviría lo que el consumidor declare (los mismos tipos de ack). En `VERIFIED`, la pregunta pasaría a ser "¿tu esquema ya incluye los campos nuevos?" |

### 8.4 Lo que ya estaba abierto antes de la revisión

Siguen vigentes, y están detallados en `docs/06`:

- **Decisiones de política (de la organización):** preaviso, aprobación, autoridad de waiver, participantes desconocidos, liberar antes de D, un rollout por cluster o agrupado, canales de aviso.
- **Automatización frente a persona:** liberación detectada por el wire, cierre automático, rollback manual.
- **Audiencias de los avisos:** por regla y no solo por gravedad; correspondencia dominio → equipo y group → equipo; acuse de recibo.
- **Umbrales:** lag (global, no por subject), K = 200 del sampler, confianzas del lineage.
- **Límites técnicos:**
  - retención real por tiempo sin probar;
  - suelo que apenas sube en topics grandes;
  - carrera entre los procesos `topics` y `lineage`;
  - ids huérfanos sin regla;
  - groups de prueba tratados como participantes.
- **Calidad:** la lógica de decisión está bien cubierta por tests (90-100 %); la integración con Kafka y el SR solo se ha probado a mano con los escenarios. Falta automatizarla (Testcontainers o comprobaciones en los scripts).

---

## 9. Estructura del repositorio

Se irá completando con las preguntas de la revisión.

### 9.1 Mapa general

| Carpeta / fichero | Qué contiene |
|---|---|
| `docs/` | Documentación: análisis inicial (01-04), diario del laboratorio (05), resumen de decisiones (06), esta síntesis (07) |
| `contract/avro/` | Los seis contratos (`.avsc`) de nuestras familias de eventos. De aquí se generan las clases Java |
| `contract/history/` | Copia de cada versión registrada de cada contrato, para saber qué se registró como cada versión |
| `infra/` | Manifiestos de Kubernetes y Strimzi: operador, namespaces, y por cluster (`bss`, `cdr`) el Kafka, el SR, usuarios con ACLs y topics |
| `pom.xml`, `contract/`, `core/`, `runtime/`, `cli/` | El código Java en 4 módulos Maven (desde la fase 2, `docs/08`): `contract` genera las clases de los contratos; `core` tiene los motores puros, sin Kafka; `runtime` la E/S con Kafka, un subpaquete por proceso; `cli` el `main` y el jar |
| `config/` | Un `.properties` por proceso y cluster |
| `Dockerfile`, `compose.yaml`, `.env`, `demos/` | Modo Docker Compose y demostraciones autoverificables (desde la fase 3, `docs/08`) |
| `scripts/` | Herramientas reutilizables (§9.2) |
| `scenarios/` | Pruebas reproducibles contra el laboratorio (§9.3) |
| `Makefile` | Punto de entrada de todos los comandos (`make cluster-all C=bss`, `make rollout …`) |
| `.lab/` | Fuera de git: kubeconfig aislado, certificados (con claves privadas) y el buzón de avisos (`outbox`) |

### 9.2 `scripts/`: herramientas

Son **herramientas**: utilidades que hacen una tarea de fontanería y se reutilizan. No prueban nada por sí mismas. Hay pocas porque se escribieron una vez.

| Script | Qué hace | Cuándo se usa |
|---|---|---|
| `extract-certs.sh` | Saca de los Secrets de Strimzi los certificados de un `KafkaUser` y los deja en `.lab/certs/<cluster>/<usuario>/`, listos para Java y kcat | Siempre, desde el `Makefile` (`make cluster-certs`), una vez por proceso |
| `register-contract.sh` | Registra uno de nuestros contratos en el SR: fija `FORWARD_TRANSITIVE`, comprueba la compatibilidad y registra. Hace de "pipeline del contrato", porque nuestros procesos nunca registran esquemas | Siempre, desde el `Makefile` (`make contract-register`) |
| `new-cluster.sh` | Genera los manifiestos de un cluster nuevo copiando los de `bss` y cambiando el nombre y los puertos | Una vez, para crear `cdr` |
| `sr-probe.sh` | Sonda: cada 2 s cambia la compatibilidad de un subject de prueba y anota el código HTTP y el tiempo de respuesta. Mide si el SR responde y genera cambios que el Watcher debe convertir en hechos | Upgrade de Kafka 3.9 → 4.0 |
| `watch-roll.sh` | Observa el reinicio del broker durante el upgrade y escribe una línea cada vez que algo cambia, hasta que el cluster queda en la versión esperada | Upgrade |
| `check-facts.sh` | Cruza `_schemas` con el topic de hechos: comprueba que a cada mensaje del SR le corresponde su hecho, para detectar pérdidas | Upgrade (útil en cualquier momento) |

Las tres últimas se escribieron para **medir** el upgrade de Kafka. Gracias a ellas se vio que hubo escrituras en el SR que devolvieron 500 y aun así se aplicaron.

### 9.3 `scenarios/`: pruebas contra el laboratorio

Son **pruebas**: cada una es una historia reproducible contra el laboratorio real. Provoca una situación concreta, casi siempre **a propósito** (un rechazo, una mala práctica, una compactación forzada, un canal caído, un consumidor atrasado, un borrado), para ver cómo reacciona el sistema o validar una hipótesis.

Hay 18 porque **cada funcionalidad trajo su escenario**. Están numerados en orden cronológico: leerlos del 01 al 18 es leer la historia del proyecto.

**1. Entender el Schema Registry y `_schemas`** (antes de construir casi nada):

| # | Qué provoca | Para qué |
|---|---|---|
| 01 | Genera en el SR todos los tipos de mensaje que puede contener `_schemas` (registros, borrados, configs…) | Ver el formato real en crudo antes de escribir el Watcher |
| 02 | Cambios en vivo con el Watcher corriendo: FORWARD, v1, v2 con default, **un intento rechazado (409)**, un re-registro idéntico, un soft delete | Que cada cosa produzca su hecho, y que lo rechazado o repetido no produzca nada |
| 03 | **A propósito:** en FORWARD_TRANSITIVE, borrar la v1 para colar una v3 que chocaba con ella | Validar la hipótesis de que el soft delete se salta la comprobación transitiva. Confirmada |

**2. Hacer robusto el Watcher frente a la compactación:**

| # | Qué provoca | Para qué |
|---|---|---|
| 04 | **Fuerza la compactación** de `_schemas` bajando temporalmente su configuración | Ver qué se pierde de verdad |
| 05 | Lo mismo, con `min.compaction.lag.ms` | Comprobar que ese parámetro protege los cambios recientes (la recomendación de producción) |
| 06 | El mismo esquema en `bss` y `cdr`, escrito de forma distinta (orden, espacios, `doc`) | Que la huella coincida entre clusters aunque los schema ids no |
| 07 | **Watcher parado + cambios + compactación**, y después arrancarlo | Que detecte el hueco (`SOURCE_GAP_DETECTED`) y no invente historia |

**3. Clasificar y juzgar los cambios:**

| # | Qué provoca | Para qué |
|---|---|---|
| 08 | La excepción BACKWARD "a mano", el soft delete y dos esquemas que solo difieren en un default | Probar la clasificación con el texto completo del esquema |
| 09 | **Malas prácticas a propósito:** ventana BACKWARD sin rollout, soft delete para colar un cambio, compatibilidad `NONE` | Que salten las reglas correctas, con su gravedad |
| 10 | Un cambio con el motor en vivo; luego reiniciarlo | Medir la latencia (~1 s) y comprobar que no duplica al reiniciar |

**4. Coordinar el rollout y avisar:**

| # | Qué provoca | Para qué |
|---|---|---|
| 11 | Un rollout completo, con **un ack rechazado**, **un intento de liberar antes de tiempo** y un plazo vencido | El ciclo entero y sus rechazos |
| 12 | Avisos con **un canal caído**, recordatorios con el reloj adelantado | Reintentos sin duplicados; recordatorios solo a quien falta |
| 13 | Los cinco procesos en vivo a la vez: el mismo cambio con rollout y sin rollout | Que nadie tenga que ejecutar nada a mano, y la diferencia entre excepción y violación |

**5. Lineage, wire, topics y monitorización:**

| # | Qué provoca | Para qué |
|---|---|---|
| 14 | Un consumer group que **aparece a mitad** del rollout | Participantes calculados y añadidos solos |
| 15 | **El productor escribe con la versión nueva antes de tiempo** | La violación, y la liberación detectada sola |
| 16 | **Consumidores que se quedan atrás** tras liberar y rollback; después, una segunda vuelta con todo bien | Anomalías, rollback y cierre automático |
| 17 | **Borra mensajes** (simulando la retención) y luego **el topic** | Retirada de versiones y subida del suelo |
| 18 | **Crea un tenant** con retención infinita durante un rollout y **lo borra** con un consumidor vinculado | Las reglas de topics |

**Lo que conviene saber de ellos:**

- **No se comprueban solos.** Ejecutan los pasos y muestran el resultado; el veredicto se daba leyendo la salida. El único con un `exit 1` (el 07) lo usa para negarse a arrancar si el Watcher está en marcha. Son pruebas reales, pero no una red de seguridad automática (§8.4).
- **No todos son independientes ni repetibles tal cual:**
  - el 15 y el 16 necesitan lo que deja el 14;
  - un subject solo admite un rollout abierto;
  - el SR ignora un esquema idéntico a uno anterior.

  Algunos limpian lo que dejó la ejecución anterior; otros obligan a cambiar el esquema para repetirlos.
- **Son pequeños** (de 13 a 65 líneas, unas 700 en total): casi todo son llamadas a `curl` contra el SR, a `kcat` y a `make`. La lógica está en el Java.

---

## 10. Estado de la arquitectura y camino a la publicación (2026-11-21)

Valoración del proyecto tal como estaba antes de empezar las fases, y plan acordado para prepararlo antes de publicarlo. **El avance de cada fase se lleva en `docs/08-fases.md`**; las rutas y nombres de clase de esta sección son los de antes de la fase 2.

### 10.1 Lo que está bien y se mantiene

- **Separación por responsabilidades:** contratos (`contract/`), infraestructura declarativa (`infra/`), código (`watcher/`), herramientas (`scripts/`), pruebas (`scenarios/`) y documentación (`docs/`).
- **Contratos versionados** con su historial, y el `Makefile` como único punto de entrada.
- **Secretos fuera de git** (`.lab/`, `*.p12`, `*.password`).
- **En Java, un patrón limpio y coherente en los seis procesos:** la lógica de decisión está en clases puras (`AssessmentEngine`, `RolloutEngine`, `LineageProjection`…) que reciben hechos y devuelven eventos. La E/S con Kafka está en las clases `*Command`. Gracias a eso la lógica tiene un 90-100 % de cobertura y la idempotencia funciona.

### 10.2 Lo que hay que corregir antes de publicar

**Estructura y documentación:**

1. **El nombre engaña.** El proyecto se llama `avro-notifications-operator`, pero hoy **no es un operador de Kubernetes**. Y el módulo `watcher` (`avro-watcher.jar`) contiene los seis procesos, no solo el Watcher. La decisión es convertirlo en un operador de verdad (§10.4).
2. **La documentación es un diario, no una guía.** `docs/05` (unas 1.550 líneas, 167 decisiones en orden cronológico) y `docs/06` son la historia del proyecto. Para alguien nuevo hace falta un README que lleve de la mano: qué es, cómo levantarlo en 10 minutos, qué demostración probar primero. `docs/07` es la base natural de esa guía.
3. **Los escenarios cuentan la historia, no enseñan a usar el sistema.** Están en orden de construcción, algunos dependen de otros (14 → 15 → 16), no se comprueban solos y varios no se repiten sin limpiar. Se reorganizan en dos grupos:
   - **Demostraciones**: pocas, independientes, que se limpien solas y terminen en ✅ o ❌. Por ejemplo: excepción sin rollout, rollout completo, uso prematuro, rollback.
   - **Experimentos** (`experiments/`): la investigación (compactación forzada, soft delete transitivo, upgrade de Kafka), agrupada por fases. No hacen falta para usar el sistema, pero son lo más interesante para aprender.
4. **Los scripts del upgrade** (`sr-probe`, `watch-roll`, `check-facts`) pasan a acompañar a ese experimento. `extract-certs` y `register-contract` se quedan como herramientas permanentes.
5. **Faltan las piezas de un repo público:** licencia, CI que ejecute los tests y un `CONTRIBUTING` mínimo. Hoy el proyecto ni siquiera es un repositorio git.

**Java:**

1. **Paquetes mal repartidos.** `lab.avrowatcher` mezcla la lógica pura del Watcher (`SchemasProjection`, `Pipeline`) con la E/S de todos los procesos. Lo correcto es un paquete por proceso (lógica + adaptador a Kafka) y uno común (ids, huellas, lectura de topics).
2. **Un solo jar con un `Main` de muchos modos**, cómodo para el lab pero opaco para otros.
3. **`RolloutEngine` ha crecido demasiado** (≈630 líneas): peticiones, acks, plazos, lineage, wire, monitorización y rollback en una clase. Funciona y está probada, pero hay que partirla.
4. **El paquete raíz se llama `lab.*`.**
5. **Los `*Command` no tienen tests** (0 %), y es donde salieron los fallos reales.
6. **Atajos de laboratorio**, como el conjunto de ids publicados en memoria, reconstruido leyendo el topic entero al arrancar.

Valoración: diseño de fondo bueno y lógica fiable; organización de código de prototipo. La refactorización es sobre todo mover y partir, no reescribir.

**Entorno local:** hoy solo funciona tal cual en un Mac con Apple Silicon:
- el `Makefile` usa Colima con `vz` y Rosetta;
- la conexión desde el Mac depende de que Lima reenvíe los NodePorts a `127.0.0.1` (D-34);
- hacen falta Java 21, Maven, kubectl, kcat y Colima, y unos 6-8 GB de RAM.

Con kind, minikube, Docker Desktop, Windows o Linux con otro Kubernetes, falla desde el primer comando.

### 10.3 El plan acordado

| Paso | Qué | Por qué en este orden |
|---|---|---|
| 1 | **Tests de integración con Testcontainers** para los `*Command` (Kafka y SR reales en Docker, desde los propios tests) | Da la red de seguridad antes de mover nada, y funciona en cualquier máquina y en un CI |
| 2 | **Reorganizar el Java:** paquetes por proceso, partir `RolloutEngine`, nombres definitivos. Pensado ya para el operador (§10.4). Incluye las correcciones C-1 a C-6 (§8.2) | Con los tests del paso 1, mover es seguro |
| 3 | **Modo Docker Compose** (Kafka + SR, sin Kubernetes) y **demostraciones autoverificables** | Que cualquiera vea el núcleo del sistema funcionando en minutos, en cualquier sistema operativo |
| 4 | **Lab de Strimzi portable** (kind, k3d o Colima): dirección del broker y puertos configurables | Es donde vive el operador y lo que solo existe con Strimzi (`KafkaUser`, `KafkaTopic`, el Topic Operator) |
| 5 | **Puerta de entrada para GitHub:** README de inicio rápido, licencia, CI, `docs/05` y `docs/06` como historia, escenarios reorganizados en demostraciones y experimentos | Lo último, cuando lo demás ya es estable |

La transformación en operador (§10.4) entra entre los pasos 2 y 4: el paso 2 deja el código preparado y el paso 4 le da su entorno.

### 10.4 La dirección: un operador de Kubernetes de verdad

Hoy el sistema son procesos que se lanzan a mano y órdenes que se dan por línea de comandos (`make rollout ARGS="request …"`). Un **operador** hace lo mismo al estilo Kubernetes: las personas declaran **lo que quieren** en recursos (YAML) y el operador se encarga de que pase. Es el mismo patrón de Strimzi, que también está escrito en Java.

**Recursos propios (CRDs) que tendría sentido definir:**

| Recurso | Quién lo crea | Qué declara | Qué refleja en `status` |
|---|---|---|---|
| `SchemaGovernance` | Plataforma, uno por cluster de Kafka | A qué `Kafka` de Strimzi y a qué SR se aplica, la política (preaviso, aprobación, ventana de monitorización, umbral de lag, tamaño de muestra) | Salud de los componentes, versiones de contratos registradas |
| `SchemaRollout` | El equipo productor | La petición: subject, fecha D, dueño, motivo, participantes (o `auto`). Y sus cambios: ampliar el plazo, cancelar, rollback | Estado del rollout, participantes, confirmaciones, violaciones, anomalías |
| `SchemaRolloutAck` | Cada equipo consumidor | Su confirmación: tipo (`VERIFIED`, `DECLARED`, `NOT_AFFECTED`), su esquema de lectura (p. ej. en un `ConfigMap`) o la justificación | `ACCEPTED` o `REJECTED`, con los motivos |
| `SchemaRolloutWaiver` | Gobierno | La dispensa de un participante, con justificación | Aplicada o no |

**Lo que haría el operador con un `SchemaGovernance`:**
- desplegar los seis componentes;
- crear sus `KafkaUser` con las ACLs mínimas y los `KafkaTopic` de las seis familias (con Strimzi, de forma declarativa);
- registrar los contratos en el SR.

Es decir, lo que hoy hacen `make cluster-users`, `cluster-topics` y `contract-register`.

**Lo que se gana:**
- **GitOps.** Un rollout o una confirmación son un fichero en un repositorio, revisable en un PR y aplicable con Argo CD o Flux. Encaja con el flujo de pipeline de CI del caso de partida (`docs/03`, opción A).
- **RBAC de Kubernetes como autoridad.** Quién puede pedir, confirmar, dispensar o aprobar se resuelve con permisos sobre cada recurso. Responde de forma natural a una de las decisiones abiertas (`docs/03` §10, autoridad de waiver).
- **`kubectl` como interfaz.** `kubectl get schemarollouts` muestra el estado de todos los rollouts, sin herramientas propias.
- **Un solo paso de instalación** (Helm u OLM) en lugar de doce `.properties` y varios `make`.

**Lo que hay que decidir bien (el riesgo principal):**
- **Una sola fuente de verdad.** El diseño actual es *event sourcing*: lo que manda son los eventos aceptados en Kafka. En el operador, el `spec` de un recurso sería **la orden**, Kafka seguiría guardando **los eventos aceptados**, y el `status` sería **una proyección** de esos eventos. Si una orden no es válida (liberar antes de `READY`, un ack de quien no es participante), se rechaza en el `status` o, mejor, con un *admission webhook* antes de guardarse.
- **Qué significa borrar un recurso.** Borrar un `SchemaRollout` no puede cancelar en silencio un rollout anunciado. Haría falta un *finalizer* o una cancelación explícita.
- **Tecnología.** En Java, lo natural es el Java Operator SDK (sobre el cliente Fabric8), con o sin Quarkus. Encaja con el código actual, que ya separa la lógica pura de la E/S.
- **El nombre.** Con este camino, `avro-notifications-operator` deja de engañar, aunque se queda corto: el operador gobierna evoluciones de esquemas y coordina rollouts, no solo notifica. Decidirlo antes del paso 5.

### 10.5 Preguntas abiertas para el diseño del operador

1. ¿Un único despliegue con los seis componentes, o uno por componente? Uno por componente encaja con "una identidad por proceso", pero son seis piezas que operar.
2. ¿El operador sustituye por completo a la línea de comandos, o se mantiene como herramienta de desarrollo?
3. ¿Las confirmaciones viven en el mismo namespace que el rollout, o cada equipo consumidor crea las suyas en su namespace? Lo segundo encaja mejor con el RBAC por equipo.
4. ¿Debería el operador ofrecer también la guarda de borrado de topics (`docs/02` §2), o eso queda para el operador de topics?

### 10.6 Seguimiento por fases

El avance de este plan se documenta fase a fase en [`docs/08-fases.md`](08-fases.md): qué se hizo, cómo se prueba,
qué se encontró y qué queda.
