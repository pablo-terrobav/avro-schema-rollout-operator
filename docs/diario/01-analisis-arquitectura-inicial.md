# Análisis de arquitectura inicial: detección, impacto y notificación de cambios Kafka/Avro

> **Documento histórico.** Forma parte del diario de diseño y se deja como se escribió (solo se han generalizado algunos detalles del caso de partida): el estado actual está en [la guía](../guia/). Las referencias `docs/0N` son los documentos de esta carpeta, y los nombres de clases, rutas y objetivos de `make` pueden ser anteriores al renombrado y a la reorganización de la fase 5 ([08 §5.10–5.12](08-fases.md#510-paso-51-el-renombrado--2026-11-21)).

> **Fecha:** 2026-11-10
> **Estado:** primera sesión de arquitectura conceptual (sin implementación).
> **Restricción de partida:** solo metadata nativa de Kafka y Schema Registry (sin CMDB, Backstage ni DataHub).
> Al final del documento hay un **anexo con aclaraciones y el caso de partida (hipotético)** posteriores a este análisis, que matizan las secciones 0 y 5.

---

## 0. Antes de empezar: tres puntos que cambian el diseño

Hay tres cosas que conviene dejar claras primero, porque condicionan el resto del análisis.

**A. El orden de despliegue depende del diff, no de la compatibilidad configurada en el subject.**
Un subject en `FORWARD` puede recibir un cambio que también es `BACKWARD`; por ejemplo, añadir un campo opcional con default es `FULL`, y entonces se puede desplegar en cualquier orden. También puede pasar al revés: el subject está en `NONE` o alguien lo cambió a `BACKWARD`, y el cambio solo es seguro en un sentido. El sistema debería clasificar cada cambio por sí mismo, ejecutando `SchemaCompatibility.checkReaderWriterCompatibility` de Avro en las dos direcciones contra cada versión que siga viva. Así obtiene la clase real del cambio (FULL / BACKWARD-only / FORWARD-only / BREAKING), sin fiarse de la etiqueta del subject.

**B. Con `auto.register.schemas=true`, registrar el esquema y producir con él son el mismo momento.**
El serializer registra el esquema cuando el productor envía su primer mensaje. En ese caso no se puede avisar a los consumidores "antes": cuando el sistema ve el evento en `_schemas`, el productor ya está escribiendo. En un cambio BACKWARD-only eso es una rotura casi garantizada. **Para que el flujo de "consumidores primero" sea posible hay que poner `auto.register.schemas=false` en producción y registrar desde CI.** Esto no es una función del sistema; es una decisión de gobierno que el sistema necesita como requisito.

**C. Registrar un esquema es una intención, no una adopción.**
Que la versión N esté en el Schema Registry no significa que nadie la use. Para saber qué se está usando hay que mirar el wire (ver §2.3).

Un matiz más sobre las roturas: la `DeserializationException` aparece sobre todo en consumidores con `SpecificRecord` o con un reader schema fijo. Los consumidores con `GenericRecord` usan el writer schema y no fallan al deserializar; fallan más tarde, en la lógica de negocio (NPE, campo ausente). Esas roturas son silenciosas y más difíciles de detectar.

---

## 1. Captura de eventos de mutación (el "CDC del ecosistema")

### 1.1 Schema Registry

| Fuente | Qué da | Límites |
|---|---|---|
| **Consumir `_schemas`** (topic compactado) | Tiempo real. Claves con `keytype`: `SCHEMA` (subject, versión, id, schema, `deleted`), `CONFIG` (cambios de compatibilidad, con `subject=null` para el global), `MODE` (READONLY/IMPORT), `DELETE_SUBJECT`, `CLEAR_SUBJECT`, más tombstones de hard delete. **El timestamp del record es la fecha de registro**, un dato que la API REST de la versión OSS no expone. | Es un formato interno sin contrato público y puede cambiar entre versiones. Hay que reconstruir el estado (compactación + tombstones). Consumir con un group propio y `read_committed` no aplica. Lo más sensato es leerlo desde el principio al arrancar y mantener una proyección propia. |
| **Polling de la API REST** (`/subjects`, `/config/{s}`, `/subjects/{s}/versions`) | Contrato estable. | Latencia según el intervalo de polling, sin timestamps de registro y con coste de N llamadas por subject. Sirve bien como reconciliación periódica de lo que se lee en `_schemas`. |
| **Webhooks** | **No existen en el Schema Registry self-managed (OSS ni Confluent Platform).** En Confluent Cloud hay audit logs de Stream Governance, y conviene comprobar qué eventos cubren en el tier concreto. | — |
| **Resource Extension del SR** (`resource.extension.class`, filtro JAX-RS) | Intercepta `POST /subjects/{s}/versions` y `PUT /config/{s}` **antes** de que se apliquen. Es la única opción que permite **bloquear** de forma nativa. | Código propio dentro del proceso del SR, acoplado a su versión y con impacto en soporte si usáis Confluent. |

Recomendación: **`_schemas` como stream primario, REST como reconciliación y la Resource Extension como gate opcional en una fase 2.**

Eventos que conviene tratar como de primer nivel, además de "nueva versión":
- **Cambio de compatibilidad del subject**, por ejemplo `FORWARD → NONE`. Es deriva respecto a la política de la organización y suele ser la causa real de los incidentes.
- **Soft o hard delete de versiones.** Un consumidor que necesite resolver un schema id borrado falla.
- **Aparición de un subject `...<v+1>-value`.** Es el inicio implícito de una migración mayor (§3.3).

### 1.2 Ciclo de vida de topics

| Fuente | Tiempo real | Identidad (quién) | Bloquea | Comentario |
|---|---|---|---|---|
| **Polling de AdminClient** (`listTopics` + `describeTopics` + `describeConfigs`, con diff) | No (intervalos de 30–60 s) | No | No | Sencillo y robusto. Un topic creado y borrado entre dos polls no se ve. |
| **`__cluster_metadata` (KRaft)** | Sí, en teoría (`TopicRecord`, `RemoveTopicRecord`, `ConfigRecord`) | No | No | **No se puede consumir con un cliente normal.** Solo con herramientas offline (`kafka-metadata-shell`, `kafka-dump-log` sobre snapshots). No es viable en producción. |
| **ZooKeeper watches** | Sí | No | No | Ya no existe en Kafka 4.x. Solo serviría para clusters legacy. |
| **`CreateTopicPolicy` / `AlterConfigPolicy`** (plugins del broker) | Sí, en el momento de la petición | Parcial (`RequestMetadata` incluye el principal en versiones recientes) | **Sí** | Sirve para validar la nomenclatura `<cluster>.<domain>.<subject>.<version>.<tenant>`, comprobar que el subject existe y emitir un evento. **No hay `DeleteTopicPolicy` nativa.** |
| **Authorizer propio** (wrapper sobre `StandardAuthorizer`) | Sí | **Sí** (principal + host) | Sí (denegando) | Ve `CREATE`, `DELETE`, `ALTER_CONFIGS` y también `WRITE` y `READ` (§2). Está en el hot path de cada request, así que tiene que ser asíncrono y deduplicado. |
| **Audit logs de Confluent Server** (`confluent-audit-log-events`) | Sí | Sí | No | Es la mejor opción si tenéis Confluent Platform Enterprise: es formato CloudEvents y está soportado. |

Riesgo a vigilar: con **`auto.create.topics.enable=true`**, un productor o consumidor mal configurado vuelve a crear un topic recién borrado. En este modelo de nomenclatura hay que tenerlo desactivado.

---

## 2. Ingeniería inversa de clientes (lineage nativo)

### 2.1 Consumidores: visibilidad buena pero incompleta

**Estrategia recomendada, en capas:**

1. **Groups activos**: `listConsumerGroups` → `describeConsumerGroups`. Da miembros, `client.id`, `host`, asignación por partición y estado (Stable, Rebalancing, Empty).
2. **Suscripción real, no solo la asignación**:
   - Con el **protocolo nuevo (KIP-848, GA en Kafka 4.0)**, `ConsumerGroupDescribe` devuelve `subscribedTopicNames` y **`subscribedTopicRegex`**.
   - Con el **protocolo clásico**, la suscripción está en el member metadata serializado. Se puede decodificar con `ConsumerProtocol.deserializeSubscription`, pero un regex llega ya expandido a una lista de topics, no como patrón.
3. **Groups dormidos**: `listConsumerGroupOffsets` sobre groups en estado `Empty`. Detecta batch jobs y consumidores parados, siempre dentro de `offsets.retention.minutes` (7 días por defecto).
4. **Stream de `__consumer_offsets`** (opcional): commits en tiempo real con **timestamp de commit** (AdminClient no lo expone) y metadata de group. Sirve para distinguir "consume activamente" de "existe". Igual que `_schemas`, es un formato interno.
5. **Fuentes derivadas del ecosistema**:
   - **Kafka Streams**: group = `application.id`. Los topics internos (`<app>-...-changelog` y `-repartition`) revelan la topología. Ojo: **un cambio de esquema también afecta a sus state stores y changelogs**, no solo a la entrada.
   - **Kafka Connect**: el topic `connect-configs` contiene `topics` y `topics.regex` de los sink connectors y la configuración de los source connectors (que son **productores**).

**Agregación clave para el modelo N:1:** el subject `c.d.s.v1-value` se mapea al conjunto de topics `c.d.s.v1.*`, y de ahí al conjunto de groups con asignación, suscripción u offsets en cualquiera de ellos. El impacto se calcula a nivel subject, porque el esquema es compartido, y se desglosa por tenant.

**Puntos ciegos honestos:**
- **Consumidores con `assign()` manual y sin commits**: invisibles.
- **Spark Structured Streaming y Flink**: guardan los offsets en sus checkpoints. Flink puede hacer commit a Kafka de forma opcional; Spark normalmente no. Son invisibles o intermitentes.
- **No se puede saber qué reader schema (versión) tiene cada consumidor.** Los consumidores no registran nada en el SR. Esta es probablemente **la limitación más importante de todo el sistema**: sabéis *quién* consume, pero no *con qué versión del contrato*. Solo cabe aproximarlo (§3.1).

### 2.2 Productores: opciones reales y sus límites

| Opción | Qué revela | Identidad | Topic | Coste / límites |
|---|---|---|---|---|
| **ACLs** (`describeAcls`, `WRITE` sobre literal o prefijo `c.d.`) | Quién *puede* producir | Principal | Sí (o prefijo) | Barata y de mucho valor si los principals son por aplicación. Da productores **potenciales**, no reales. Si todos comparten principal, no sirve. |
| **`describeProducers`** (KIP-664, Kafka ≥3.0) | Producer IDs activos por partición, epoch y `lastTimestamp` | No (`producerId` es un long opaco) | Sí | Con idempotencia activada por defecto (≥3.0) cubre casi todos los productores. Da **cardinalidad y actividad** ("hay 3 productores escribiendo en el tenant X, el último hace 4 min"), pero no quién es cada uno. Los IDs caducan según `producer.id.expiration.ms` (1 día). |
| **`listTransactions` / `describeTransactions`** | `transactional.id` ↔ `producerId`, y partitions de la transacción abierta | Sí (si el `transactional.id` tiene un nombre útil) | Solo con transacción abierta | Solo productores transaccionales. Cruzado con `describeProducers` resuelve la identidad de ese subconjunto. |
| **Métricas JMX de quotas por `client.id`/`user`** (`kafka.server:type=Produce,...`) | Byte rate por cliente | `client.id` + user | **No** | Desde Kafka 2.0, **si no hay quotas configuradas los sensores se agregan sin tags**. Hay que fijar una quota default muy alta para activarlas. Aun así dicen *quién* produce, no *dónde*. |
| **`BrokerTopicMetrics`** | `BytesInPerSec` por topic | No | Sí | Solo indica si el topic tiene actividad. |
| **Request logger** (`kafka.request.logger` DEBUG/TRACE) | Request header (clientId, principal, dirección) más el resumen del Produce con topics | Sí | Sí | Volumen enorme. **Solo viable en ventanas de muestreo cortas**, por ejemplo una "auditoría de productores" de 10 min por broker. |
| **Logs del authorizer** (`kafka.authorizer.logger`, operaciones permitidas en DEBUG) o **authorizer wrapper** | `(principal, host, WRITE, topic)` | Sí | Sí | El logger nativo es tan ruidoso como el request log. Un wrapper propio que deduplique tuplas y las emita a un topic es la opción **más precisa sin tocar los clientes**, a cambio de meter código en el hot path del broker. |
| **IPs de conexiones activas** | Host origen | Débil | No | AdminClient no las expone. Hace falta ir al SO (`ss`, eBPF) o a JMX (solo conteos). En Kubernetes las IPs son efímeras y requieren mapear pod → workload, que ya es metadata externa. KIP-511 aporta `clientSoftwareName/Version` por conexión, sin IP. |
| **KIP-714, client metrics push** (Kafka ≥3.7, clientes Java ≥3.7 y librdkafka ≥2.5) | Telemetría OTLP **empujada por el cliente**, incluidas métricas `producer.topic.*` con tag de topic | `client.id`, `client_instance_id` y, en el receiver, principal + dirección | **Sí** | **La opción nativa más prometedora a medio plazo.** Requiere un plugin `ClientTelemetry` en el broker, una suscripción con `kafka-client-metrics.sh` y clientes recientes. Los clientes antiguos o no-Java quedan fuera. |
| **Muestreo del wire (schema IDs)** | Qué schema id se escribe en cada tenant topic y desde cuándo | No | Sí | Ver §2.3. |

**Conclusión sobre productores:** no existe una única fuente nativa que dé *identidad + topic + tiempo real + cobertura total*. La combinación pragmática es:

> **ACLs** (quién puede) + **`describeProducers`** (cuántos hay y cuándo escribieron) + **muestreo de schema IDs** (qué versión usan) + **authorizer wrapper o KIP-714** (quién es, en fase 2).

Cada productor del grafo debería llevar un **nivel de confianza y un TTL**, en lugar de modelarse como un hecho cierto.

### 2.3 Muestreo del wire: la señal más infravalorada

Cada mensaje Avro de Confluent empieza por `0x00` seguido de un schema id de 4 bytes. Un "sampler" con `assign()` (sin group, sin commits) que lea las últimas K posiciones de cada partición de cada tenant topic obtiene:

- **Adopción real por tenant**: "el tenant `brandA` escribe con el id 412 (v7) desde las 10:32; `brandB` sigue con el 398 (v6)".
- **Detección post-facto de productores prematuros**: aparece un id nuevo en un cambio BACKWARD-only antes de que los consumidores hayan confirmado el despliegue → alerta crítica.
- **Versiones mínimas vivas**: el id más antiguo dentro de la retención acota qué writer schemas pueden encontrarse todavía los consumidores.
- **Ids huérfanos**: ids que no corresponden al subject esperado, es decir, alguien escribiendo con otro contrato.

Su coste es bajo: unos pocos mensajes por partición cada N minutos. Además, `listOffsets` con `OffsetSpec.maxTimestamp()` da el último timestamp de escritura sin leer payload.

---

## 3. Lógica de decisión y máquina de estados

### 3.1 Clasificación del cambio (100 % determinista)

```
Para la nueva versión N del subject S:
  vivas   = {versiones con schema id observado en el wire dentro de la retención}
            ∪ {versiones registradas después de la creación del group más antiguo activo}   ← aproximación del reader schema
  bwd_ok  = ∀ v ∈ vivas: reader(N) puede leer writer(v)
  fwd_ok  = ∀ v ∈ vivas: reader(v) puede leer writer(N)

  FULL          si bwd_ok ∧ fwd_ok   → cualquier orden
  BACKWARD_ONLY si bwd_ok ∧ ¬fwd_ok  → consumidores primero
  FORWARD_ONLY  si ¬bwd_ok ∧ fwd_ok  → productor primero
  BREAKING      si ¬bwd_ok ∧ ¬fwd_ok → exige nueva <version> mayor
```

Esto resuelve un problema que el Schema Registry no cubre: **con compatibilidad no transitiva (`FORWARD` frente a `FORWARD_TRANSITIVE`) el SR solo compara contra la última versión.** Un consumidor que se quedó en v4 puede romper con v7 aunque v7 sea forward-compatible con v6. Calcular contra las versiones *vivas* detecta ese caso.

### 3.2 Máquina de estados de un rollout de esquema

```
DETECTED ──► CLASSIFIED ──► IMPACT_RESOLVED ──► NOTIFIED
                                                   │
          ┌──────────────── según clase ───────────┤
          ▼                                        ▼
  [BACKWARD_ONLY]                          [FORWARD_ONLY / FULL]
  AWAITING_CONSUMERS                       PRODUCER_RELEASED
   ├─ evidencia por group: ack humano            │
   │  o rebalance/nueva generación del group     │
   │  posterior a la notificación                │
   │  (señal débil de redeploy)                  │
   ├─ si aparece el schema id nuevo en el        │
   │  wire antes de tiempo ──► VIOLATION         │
   ▼                                             ▼
  PRODUCER_UNBLOCKED ──────────────────────► ADOPTING (por tenant, vía sampler)
                                                 │
                              ┌──────────────────┼──────────────────┐
                              ▼                  ▼                  ▼
                          COMPLETED      STALLED (tenant sin    VIOLATION
                                         adoptar tras N días)   (escalado)
  [BREAKING] ──► REJECTED + recomendación: crear subject <version+1>
```

**Cómo bloquear o advertir al productor, siendo realistas:**

| Mecanismo | Cuándo actúa | Viabilidad |
|---|---|---|
| Gate en CI: el pipeline consulta el estado del rollout antes de registrar | Antes del registro | Lo más limpio, siempre que `auto.register=false` |
| Resource Extension del SR que rechaza el `POST` | Antes del registro | Nativo y robusto, pero añade código en el SR |
| `mode=READONLY` en el subject | Antes del registro | Burdo, pero sale de serie |
| Retirar la ACL `WRITE` o fijar una quota de 0 | Después; ya está produciendo | Freno de emergencia, no flujo normal |

Si el registro ya ocurrió con auto-register, **no queda nada que "bloquear"**. Solo se puede detectar, alertar y hacer rollback del productor.

### 3.3 Ciclo de vida de topics

**Alta de un topic para un tenant nuevo** (`c.d.s.v1.brandX`):
1. Validar: nomenclatura, existencia del subject `c.d.s.v1-value` y que su compatibilidad coincide con la política.
2. Impacto: groups que consumen algún topic hermano (`c.d.s.v1.*`) y groups con regex que encaja.
3. **Riesgo sutil que hay que avisar**: un consumidor con regex detecta el topic nuevo tras `metadata.max.age.ms` (5 min por defecto). Si tiene `auto.offset.reset=latest` y el productor empieza a escribir enseguida, **se pierde los primeros mensajes del tenant**. La notificación debe decirlo de forma explícita.
4. Notificar a los consumidores de topics hermanos que *no* tienen regex: "existe un tenant nuevo que quizá deberíais consumir".

**Baja o deprecación** (por migración a `v2`):
1. Disparador: aparece el subject `c.d.s.v2-value` o un topic `c.d.s.v2.*`. Se abre un **tracker de migración** por cada par (tenant, v1→v2).
2. Precondiciones de borrado, todas deterministas:
   - Ningún group tiene miembros con asignación en el topic v1.
   - Lag cero en todos los groups con offsets.
   - Ninguna escritura en N días (`describeProducers` vacío y `maxTimestamp` antiguo).
   - Ningún commit en N días (timestamps de `__consumer_offsets`).
3. Kafka no admite configs custom en topics, así que **no se puede etiquetar un topic como "deprecated" de forma nativa**. El estado vive en un topic compactado propio del sistema.
4. Si el borrado lo hace otra persona: el `CreateTopicPolicy` no cubre deletes, así que hace falta el authorizer o los audit logs para enterarse con identidad. Con polling solo se sabe que desapareció.

---

## 4. Rol del agente de IA: dónde aporta y dónde no

**Regla general:** el LLM **explica, redacta, infiere ownership y prioriza**. **Nunca decide gates ni clasifica compatibilidad.** Todo lo que bloquea o desbloquea debe ser reproducible y auditable.

| Determinista (código) | LLM / agente |
|---|---|
| Clasificación de compatibilidad en las dos direcciones | **Explicar el diff en lenguaje de negocio**: "se elimina `discountCode`; los consumidores de facturación que lo lean recibirán null" |
| Cálculo de impacto (subject → topics → groups) | **Riesgos semánticos que el SR valida como correctos**: `timestamp-millis` → `timestamp-micros` (ambos `long`, compatibles, con valores ×1000); cambio de `scale` en `decimal`; un campo que pasa a `["null", T]` ("ahora puede venir vacío"); un default que cambia de significado (`0` frente a "desconocido"); un rename hecho como delete+add en vez de con `aliases`; **un símbolo nuevo en un enum sin `default`**, que rompe a los lectores antiguos |
| Máquina de estados y evaluación de precondiciones | **Inferir ownership** a partir de convenciones de nombres sin catálogo: emparejar `group.id=billing-invoice-consumer-prod`, `client.id=billing-svc-7f9c`, principal `svc-billing` y `transactional.id=billing-tx-*` en una misma "aplicación probable", con su confianza |
| Muestreo del wire y detección de violaciones | **Redactar la notificación según la audiencia**: acción concreta para el equipo consumidor, resumen para el owner del dominio, changelog automático por versión |
| Gating (CI, SR extension) | **Triaje de evidencia ambigua**: "el group X hizo rebalance tras el aviso, pero `client.software.version` no cambió; probablemente fue un reinicio y no un deploy" |
| | **Responder preguntas** al estilo "¿qué pasa si borro v1 de brandC?" sobre el grafo |

**Guardrails:** salida estructurada (JSON con `confidence` y `evidence[]`), el diff de Avro siempre como input literal para que no haya alucinación sobre el esquema, y un humano en el bucle para cualquier inferencia de ownership antes de usarla para notificar.

Valor añadido honesto: sin catálogo, **la inferencia de ownership es donde más aporta el LLM**, porque convierte identificadores técnicos opacos en "a quién aviso". También es la parte más frágil y conviene tratarla como sugerencia.

---

## 5. Alternativas de arquitectura

### Opción A: observador reactivo standalone
```
_schemas ─┐
AdminClient poll ─┤──► Watcher Service ──► Notificador (Slack/Email/Jira)
Sampler wire ─┘        (estado en memoria/DB)
```
- **A favor:** no toca la plataforma, se construye en semanas y el riesgo operativo es nulo.
- **En contra:** todo llega después del hecho, no puede bloquear, el polling tiene huecos, depende de formatos internos y el estado no se puede reproducir.
- **Encaja como:** MVP para validar el valor de las notificaciones.

### Opción B: gates embebidos en la plataforma (plugins)
```
SR Resource Extension ──┐
CreateTopicPolicy ──────┤──► evento síncrono + decisión allow/deny
Authorizer wrapper ─────┤
ClientTelemetry (714) ──┘
```
- **A favor:** preventivo, con identidad precisa y cobertura de productores real.
- **En contra:** código propio en brokers y en el SR (actualizaciones, soporte de Confluent, latencia en el hot path, un bug puede tumbar el cluster) y hace falta un equipo de plataforma con experiencia.
- **Encaja como:** capa de enforcement selectiva. Empezar por la SR extension, que es la de menor riesgo, y dejar el authorizer para el final.

### Opción C: grafo de lineage event-sourced con Kafka Streams y un agente encima *(recomendada como objetivo)*
```
Fuentes (A y, más adelante, B) ──► topic `platform.ecosystem.events` (normalizado, CloudEvents)
                                         │
                               Kafka Streams
          ┌──────────────┬───────────────┼────────────────┐
     KTable subject→   KTable topic→   KTable topic→     Aggregates
     topics/tenants    groups (+susc.) producers         rollout/migration
                                       (confianza, TTL)  state machines
                                         │
                         topic `platform.rollout.transitions`
                                         │
                ┌────────────────────────┴───────────────┐
         Notificador determinista                  Agente IA (explica,
         (reglas, gates CI vía API)                 redacta, infiere ownership)
```
- **A favor:** reproducible (si cambia la lógica se reconstruye el grafo), auditable, desacopla las fuentes de las decisiones, permite añadir fuentes de la opción B sin rediseñar y el agente consume transiciones ya validadas en lugar de datos crudos.
- **En contra:** más piezas, hay que diseñar con cuidado el modelo de eventos y las ventanas de TTL o confianza, y es una solución sobredimensionada si el número de subjects es pequeño.

**Ruta recomendada:** empezar con A pero publicando ya al topic normalizado de C, de modo que el MVP sea el principio del objetivo. Pasar a C cuando las notificaciones demuestren valor. Añadir de B la SR extension, o el gate en CI con `auto.register=false`, lo antes posible, y KIP-714 o el authorizer cuando se necesite identidad fiable de productores.

---

## 6. Limitaciones de usar solo metadata nativa de Kafka

1. **Reader schema de los consumidores: invisible.** Se sabe quién consume, no con qué versión. Toda la lógica de "¿ya actualizó el consumidor?" se apoya en evidencia indirecta (rebalances, acks humanos).
2. **Identidad de productores: parcial sin plugins.** Sin authorizer, KIP-714 o principals por aplicación, se obtiene cardinalidad y actividad, pero no nombres.
3. **Prevención frente a detección.** Sin `auto.register=false` o un gate en el SR, el sistema solo puede reaccionar después del hecho, justo en el caso (BACKWARD-only) donde más falta haría prevenir.
4. **Consumidores no estándar** (manual assign, Spark, Flink con checkpoints): puntos ciegos estructurales.
5. **Formatos internos** (`_schemas`, `__consumer_offsets`): estables en la práctica, pero sin contrato. Hay que reconciliarlos con las APIs públicas.
6. **Retenciones que borran evidencia**: offsets (7 días), producer IDs (1 día) y retención de datos para el muestreo. Un batch mensual puede quedar fuera de todas las ventanas.
7. **Ownership**: Kafka no sabe nada de equipos. La inferencia por nombres (con o sin LLM) es una heurística. **Esta es la razón principal por la que en una fase 2 acabará haciendo falta algún catálogo**, aunque sea un fichero de ownership versionado en Git.

---

## Preguntas abiertas de esta sesión

- ¿Self-managed (Apache o Confluent Platform) o Confluent Cloud? Cambia mucho lo que se puede hacer en B y si hay audit logs.
- ¿Versión de Kafka y de los clientes? Decide si se puede usar KIP-848 (≥4.0) y KIP-714 (≥3.7).
- ¿Los principals son por aplicación o compartidos? Determina cuánto valen las ACLs como fuente de lineage.
- ¿Se puede imponer `auto.register.schemas=false` en producción?

---

## Anexo: aclaraciones y contexto posteriores (2026-11-10)

**Sobre la sección 0:**
- **A.** Se refería siempre a la compatibilidad *del cambio* (el diff), no a la configuración del subject. Queda como está: el sistema clasifica el diff.
- **B.** `auto.register.schemas` está (casi con seguridad) **deshabilitado**. Los esquemas se registran **antes** de producir y los topics por tenant se crean cuando hacen falta. El riesgo de "registro = producción" no aplica.
- **C.** Registrar siempre se hace con intención explícita de evolución. El registro es el disparador natural del flujo de notificación.

**Caso de partida (hipotético):**
- Varios clusters Kafka (en el laboratorio, `bss` y `cdr`) desplegados con **Strimzi sobre Kubernetes**, más Schema Registry.
- Política oficial: **FORWARD estricto**. Un cambio solo compatible BACKWARD obliga hoy a subir la `<version>` mayor (subject y topics nuevos).
- El **productor** es siempre quien evoluciona el esquema. Los consumidores deciden libremente si adoptan los cambios.
- Objetivo del proyecto: permitir **excepciones BACKWARD coordinadas** (todos los consumidores primero y el productor cuando el último esté actualizado) mediante un sistema de notificaciones con fecha límite de despliegue del productor.

**Respuestas a las preguntas abiertas (sesión 2):**
- **Schema Registry:** uno por cluster. Hay un `_schemas` independiente por cluster y la clave de identidad es `(cluster, subject)`.
- **Creación de topics:** la gestiona un **operador de topics** propio (ver `docs/02` §2). Crea el topic del tenant cuando un productor lo pide y exige que el schema ya esté registrado.
- **Autenticación:** mTLS. Pendiente: tipo de autorización en Strimzi (`simple`, `keycloak`, `opa` o `custom`) y si los principals son por aplicación.
- **Compatibilidad:** hoy `FORWARD`. Se ha propuesto que los subjects nazcan en `FORWARD_TRANSITIVE` y bajen a `FORWARD` cuando haga falta.
