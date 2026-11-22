# Laboratorio local: Strimzi + Schema Registry para validar el Watcher

> **Documento histórico.** Forma parte del diario de diseño y se deja como se escribió (solo se han generalizado algunos detalles del caso de partida): el estado actual está en [la guía](../guia/). Las referencias `docs/0N` son los documentos de esta carpeta, y los nombres de clases, rutas y objetivos de `make` pueden ser anteriores al renombrado y a la reorganización de la fase 5 ([08 §5.10–5.12](08-fases.md#510-paso-51-el-renombrado--2026-11-21)).

> **Nota (2026-11-21):** este documento es el diario del laboratorio y se deja como se escribió. Las rutas de código que cita son las de antes de la fase 2 (`docs/08-fases.md`): `watcher/src/main/java/lab/avrowatcher/` está ahora repartido en los módulos `core/` (motores puros) y `runtime/` (E/S con Kafka), con `cli/` para el `main`. Los `.properties` (`watcher/lab-*.properties`) están en `config/`, y el jar en `cli/target/avro-watcher.jar`. Las clases `*Command` se llaman ahora `*Process`, y `WatcherConfig` es `ProcessConfig`.

> **Inicio:** 2026-11-10
> **Objetivos:**
> 1. Aprender a desplegar y operar Kafka con Strimzi en un entorno parecido al del caso de partida (hipotético).
> 2. Validar el Watcher de `_schemas` contra records reales y comprobar que emite `schemafacts` según el contrato (`docs/04-contrato-eventos-dominio.md`).
> 3. Comprobar en laboratorio las hipótesis abiertas (p. ej. *soft delete* + `FORWARD_TRANSITIVE`).

---

## 1. Registro de decisiones

| # | Decisión | Alternativas consideradas | Motivo |
|---|---|---|---|
| D-01 | **Kubernetes con k3s sobre Colima** (`colima start --kubernetes`) | kind sobre Colima, minikube | Lo más simple. Un solo Kubernetes con un namespace por cluster de Kafka basta para imitar varios clusters |
| D-02 | **Perfil de Colima dedicado `strimzi-lab`** | Reconfigurar el perfil `default` | El `default` tiene contenedores en uso (dos Postgres) que no se deben tocar |
| D-03 | **4 CPU / 8 GB / 40 GB de disco** para la VM | 6 CPU / 12 GB (estimación inicial) | Presupuesto real ≈ 6 GB (§3). El perfil `default` (8 GB) sigue encendido: 16 de 24 GB en VMs |
| D-04 | **`vz` + Rosetta + `--network-address`** | qemu; sin IP propia | `vz` es el hipervisor nativo de Apple Silicon. Rosetta por si alguna imagen solo existe en amd64. La IP propia permite que el Watcher, en el Mac, alcance el listener externo de Kafka |
| D-05 | **Runtime `containerd`** en la VM del laboratorio | `docker` | Con `docker`, Colima cambia el contexto de Docker del Mac al arrancar. Con `containerd` no se toca el entorno Docker existente. Las imágenes se inspeccionan con `colima nerdctl --profile strimzi-lab` |
| D-06 | **k3s `v1.33.13+k3s2`**, sin Traefik | Default de Colima 0.8.4 (`v1.33.3+k3s1`), k8s 1.34 | Último parche de la rama 1.33 (canal oficial de k3s). Kubernetes 1.33 está dentro del rango probado por Strimzi 0.47.0 (1.25–1.33). Traefik no hace falta |
| D-07 | **Strimzi 0.47.0** | 0.45.x (solo 3.x), 1.3.1 (última, solo 4.2/4.3) | Es la última versión que soporta **Kafka 3.9 y 4.0 a la vez**: permite empezar como en el caso de partida (3.9) y practicar el upgrade a 4.0 |
| D-08 | **KRaft**, sin ZooKeeper | ZooKeeper | El caso de partida ya usa KRaft. Kafka 4.0 no soporta ZooKeeper |
| D-09 | **Un Cluster Operator** que vigila los namespaces `bss` y `cdr` (lista explícita) | Un operador por namespace; `watchAnyNamespace` | Menos memoria y RBAC acotado, como en un entorno real |
| D-10 | **Dos clusters de un nodo** (`bss`, `cdr`), arranque progresivo | Más clusters | El segundo cluster basta para validar el multi-cluster; uno más no aporta nada nuevo. `cdr` se crea en la Fase 4 |
| D-11 | **Confluent Schema Registry 7.9.x**, uno por cluster | Apicurio | Hay que validar el formato real de `_schemas`; Apicurio usa otro formato de almacenamiento. 7.9 es la línea contemporánea de Kafka 3.9 |
| D-12 | **Watcher en Java 21 + Maven**, corriendo en el Mac | Go (stack del caso de partida), Kotlin, Gradle | `SchemaCompatibility` de Avro (Java) es la implementación de referencia y deja abierto el camino a Kafka Streams. JDK 21 y Maven ya están instalados |
| D-13 | **Dos niveles de pruebas:** Testcontainers (automáticas) + laboratorio Strimzi (realismo) | Solo laboratorio | El ciclo de desarrollo no depende de tener el laboratorio levantado |
| D-14 | **Contexto de Kubernetes siempre explícito** (`--context colima-strimzi-lab`) y restauración del contexto previo tras `colima start` | Usar el contexto activo | El contexto activo del Mac puede apuntar a otros clusters reales. Ningún comando del laboratorio depende de él |
| D-15 | Fuera de alcance por ahora: **OAuth/Keycloak** y **Prometheus/Grafana** | Incluirlos desde el principio | No aportan a la validación del Watcher y añaden 1–2 GB. Se pueden añadir después |
| D-16 | **Kubeconfig aislado `.lab/kubeconfig`** (solo el contexto del laboratorio, API vía `127.0.0.1`), usado por el `Makefile` | Usar `~/.kube/config` con `--context` | Doble protección: aunque alguien olvide `--context`, desde ese fichero es imposible llegar a los clusters reales. Además rodea el problema P-01. Se regenera con `make kubeconfig` (el puerto cambia al reiniciar la VM) |

---

## 2. Arquitectura del laboratorio

```
macOS (24 GB)
├── Colima "default" (8 GB, docker)  ← intacto: Postgres de otros proyectos
├── Colima "strimzi-lab" (8 GB, containerd, IP propia)
│   └── k3s v1.33.13
│       ├── ns strimzi : Strimzi Cluster Operator 0.47.0
│       ├── ns bss     : Kafka "bss" (KRaft, 1 nodo) + Entity Operator + Schema Registry 7.9
│       └── ns cdr     : Kafka "cdr" (KRaft, 1 nodo) + Entity Operator + Schema Registry 7.9   [Fase 4]
└── Watcher (Java 21, en el Mac)
     ├──mTLS──► 127.0.0.1:32100 (Kafka bss) / 127.0.0.1:32200 (cdr) ──lima──► NodePort
     └──HTTP──► 127.0.0.1:32181 (SR bss)  / 127.0.0.1:32281 (SR cdr)    ──lima──► NodePort

     un proceso por cluster: lee <c>/_schemas ──► SchemasProjection ──► publica en <c>.platform.schemafacts.v1
     (en el mismo cluster, con el contrato registrado en su propio SR)
```

---

## 3. Presupuesto de memoria

| Componente | Cantidad | Aprox. | Ajuste |
|---|---|---|---|
| k3s + pods de sistema | 1 | 0,6–0,8 GB | Traefik desactivado |
| Strimzi Cluster Operator | 1 | 0,4 GB | `resources` del chart (384Mi) |
| Kafka KRaft de un nodo | 2 | ~1,0 GB c/u | Heap de 512 MB con `jvmOptions` |
| Entity Operator (Topic + User Operator) | 2 | ~0,5 GB c/u | Heaps pequeños |
| Schema Registry | 2 | ~0,5 GB c/u | Heap de 256–384 MB |
| SO de la VM + page cache | — | ~1 GB | |
| **Total** | | **≈ 6 GB** | Techo de la VM: 8 GB |

**Medido en la Fase 4** con los dos clusters: **3,3 GB usados** de 8. Por cluster: broker ~0,4–0,45 GB, Entity Operator ~0,3 GB, SR ~0,25–0,3 GB; operador 0,25 GB. La estimación era conservadora.

El Watcher corre en el Mac (~300 MB) y no cuenta en la VM.
Con `vz`, la memoria asignada es un techo: no se reserva entera al arrancar, pero la VM rara vez la devuelve una vez usada.

---

## 4. Fases

| Fase | Contenido | Estado |
|---|---|---|
| 0 | Colima + k3s + Cluster Operator de Strimzi | **Completada** (2026-11-10) |
| 1 | Cluster `bss` + SR sin seguridad. Leer `_schemas` en crudo | **Completada** (2026-11-10) |
| 2 | Listener TLS con mTLS, `KafkaUser` para SR y Watcher, ACLs mínimas, listener externo NodePort | **Completada** (2026-11-10) |
| 3 | Contrato `schemafacts` + Watcher v0 + escenarios, incluida la compactación forzada | **Completada** (2026-11-10) |
| 4 | Cluster `cdr` + su SR. Watcher multi-cluster | **Completada** (2026-11-10). Hallazgo H-01, resuelto en la v0.3 |
| 4b | Watcher v0.3: estado sembrado desde los hechos + detección de huecos (H-01) | **Completada** (2026-11-10) |
| 5 | Upgrade de Kafka 3.9 → 4.0 con el Watcher en marcha | **Completada** (2026-11-10) |
| 6 | Assessments: clasificador de cambios (§6h), contrato v4 que resuelve H-02 (§6i), motor y reglas de política | **Hecha** (2026-11-12): clasificador, contrato v4, motor (§6j), modo en vivo (§6k) y reglas de política (§6l). Las reglas restantes dependen de lineage/topicfacts |
| 7 | Capa de coordinación (opción C): coordinador de rollouts (§6m) | **Hecha en lo que permite la fase 1** (2026-11-12): ciclo `REQUESTED → COMPLETED` con acks verificados y plazos. El cruce con assessments y los modos en vivo están en §6o; falta lo que depende de B/D |
| 7b | Cierre de la capa: assessments cruzados con rollouts (D-88) y procesos en vivo (§6o) | **Hecho** (2026-11-12): `rulesetVersion` 2, `assessments` v3, ciclos en vivo |
| 9 | Lineage (opción B, §6p) | **Hecha en `bss` y `cdr`** (2026-11-12): contrato `lineagefacts` v1, poller con AdminClient, participantes calculados en el coordinador, escenario 14 (`bss`) |
| 10 | Opción D, primer tramo: sampler del wire, violación y liberación (§6q) | **Hecho en `bss`** (2026-11-12): `lineagefacts` v2, `rolloutevents` v2, escenario 15. Falta `topicfacts`, `MONITORING`/`ROLLED_BACK` y las reglas aplazadas |
| 11 | Opción D, segundo tramo: `topicfacts` (§6r) | **Hecho en `bss` y `cdr`** (2026-11-12): contrato v1, poller con AdminClient sin leer datos, `avro-topics`. Nada lo consume todavía |
| 12 | Opción D, tercer tramo: monitorización, anomalías y `ROLLED_BACK` (§6s) | **Hecho en `bss`** (2026-11-12): `rolloutevents` v3, lag y group desvinculado, cierre automático sin anomalías, rollback manual, escenario 16 |
| 13 | Opción D, cuarto tramo: reglas aplazadas `PREMATURE_SCHEMA_USE` y `SUBJECT_FLOOR_CHANGED` (§6t) | **Hecho en `bss`** (2026-11-12): `WireAssessor`, `assessments` v4, libro de rollouts con READY y versión. Queda `UNKNOWN_REGISTRATION_ORIGIN` |
| 14 | Opción D, quinto tramo: prueba en vivo del retiro de ids y suelo real (§6u) | **Hecha en `bss`** (2026-11-12): escenario 17; corregido el retiro de ids de topics borrados |
| 15 | Opción D, sexto tramo: `topicfacts` hacia las evaluaciones (§6v) | **Hecho en `bss`** (2026-11-12): `TopicAssessor`, tres reglas, escenario 18. Las evaluaciones aún no notifican |
| 16 | Notificar los juicios sin rollout (§6w) | **Hecha en `bss`** (2026-11-12): planificador por severidad, plantilla `ASSESSMENT`, `avro-notifier` lee evaluaciones. Política de audiencias provisional |
| 8 | Notificaciones (§6n) | **Hecha** (2026-11-12): planificador, plantillas, recordatorios por reloj, entrega con reintentos, topic con retención de 90 días. Canal del lab: buzón local |

---

## 5. Prerrequisitos en el Mac

| Herramienta | Versión verificada | Uso |
|---|---|---|
| Colima | 0.8.4 | VM y k3s |
| kubectl | 1.34.1 | Cliente de Kubernetes |
| helm | 3.19.0 | Instalación del operador |
| kcat | (instalada por el usuario) | Leer y producir en Kafka, ver metadata y probar mTLS |
| jq / yq | 1.7.1 / 4.53.3 | Manipular JSON y YAML |
| JDK / Maven | 21 / 3.9.11 | Watcher |

---

## 6. Fase 0: plataforma

### Comandos

```bash
make lab-up      # VM de Colima + k3s (restaura el contexto kubectl previo)
make operator    # namespaces + Cluster Operator de Strimzi vía Helm
make status      # nodos, pods y consumo
```

Ficheros:
- `infra/namespaces.yaml`: namespaces `strimzi`, `bss`, `cdr`.
- `infra/strimzi/operator-values.yaml`: valores del chart (namespaces vigilados y recursos).
- `Makefile`: todos los comandos con `--context colima-strimzi-lab` / `--kube-context colima-strimzi-lab`.

### Qué instala el chart de Strimzi
- **CRDs** (`Kafka`, `KafkaNodePool`, `KafkaTopic`, `KafkaUser`, `KafkaConnect`, `KafkaRebalance`…): son recursos de todo el cluster de Kubernetes.
- **Deployment del Cluster Operator** en `strimzi`.
- **RBAC:** ClusterRoles globales más RoleBindings en cada namespace vigilado (`bss`, `cdr`). Por eso los namespaces tienen que existir antes de instalar el chart.

### Resultado (2026-11-10)

| Comprobación | Resultado |
|---|---|
| VM `strimzi-lab` | `Running`, 4 CPU / 8 GiB / 40 GiB, `containerd+k3s`, IP `192.168.64.3` |
| Nodo k3s | `Ready`, `v1.33.13+k3s2`, Ubuntu 24.04.2, containerd 2.1.3 |
| Contexto kubectl global | Restaurado al previo tras `colima start` |
| Helm release `strimzi` | `deployed`, chart 0.47.0 |
| Pod `strimzi-cluster-operator` | `Running`, 0 reinicios |
| CRDs | 10: `kafkas`, `kafkanodepools`, `kafkatopics`, `kafkausers`, `kafkaconnects`, `kafkaconnectors`, `kafkamirrormaker2s`, `kafkabridges`, `kafkarebalances`, `strimzipodsets` |
| RBAC en `bss` y `cdr` | RoleBindings `strimzi-cluster-operator`, `-watched` y `-entity-operator-delegation` |
| Consumo | Nodo: ~0,9 GiB en total. Operador: ~175 MiB (límite 384 MiB) |

**Aprendizajes:**
- El chart **añade su propio namespace** (`strimzi`) a la lista de vigilados: el operador arranca con `STRIMZI_NAMESPACE: bss,cdr,strimzi`.
- El operador limita su heap con `-XX:MaxRAMPercentage=20` sobre el límite del contenedor: el `resources.limits.memory` del chart es lo que de verdad controla su memoria.
- Strimzi 0.47.0 usa internamente `kafka-clients` 4.0.0, aunque gestione brokers 3.9.
- **`StrimziPodSet`** es el CRD con el que Strimzi gestiona los pods de Kafka en lugar de StatefulSets. Lo veremos en acción en la Fase 1.

---

## 6b. Fase 1: cluster `bss` + Schema Registry

### Comandos

```bash
make bss               # KafkaNodePool + Kafka "bss" (espera a Ready)
make bss-sr            # Schema Registry 7.9.11 (Deployment + Service)
make bss-sr-forward    # SR en http://localhost:18081 (dejar abierto en otra terminal)
./scenarios/01-raw-schemas.sh
make bss-schemas-raw   # volcado de _schemas: offset, timestamp, clave y valor
```

Ficheros: `infra/clusters/bss/kafka.yaml`, `infra/clusters/bss/schema-registry.yaml`, `scenarios/01-raw-schemas.sh`.

### Decisiones de esta fase

| # | Decisión | Motivo |
|---|---|---|
| D-17 | **Kafka 3.9.0** (no 3.9.1), `metadataVersion: 3.9-IV0` | Igual que en el caso de partida. El upgrade a 4.0.0 se practica en la Fase 5 |
| D-18 | **Un `KafkaNodePool` "dual-role"** (controller + broker), PVC de 5 GiB en `local-path`, `kraftMetadata: shared` | Mínimo viable en KRaft. El PVC sobrevive a reinicios de la VM |
| D-19 | **Heap de Kafka 512 MB, límite de 1 GiB**; Topic/User Operator con límite de 384 MiB; SR con heap de 256 MB y límite de 640 MiB | Presupuesto de memoria (§3) |
| D-20 | **`auto.create.topics.enable: false`** y factores de replicación a 1 | Como en el caso de partida: los topics no se crean por accidente. Un solo broker |
| D-21 | **Compatibilidad global del SR en el default (BACKWARD)** | Reproduce el escenario "subject sin config explícita" |
| D-22 | **`enableServiceLinks: false`** en el SR | Evita que Kubernetes inyecte variables `SCHEMA_REGISTRY_*` que la imagen de Confluent interpreta como configuración |
| D-23 | **Inspección de `_schemas` con `kubectl exec` + `kafka-console-consumer.sh`** dentro del broker | En la Fase 1 no hay listener externo, y la sesión de Claude Code no alcanza la IP de la VM (P-01). kcat se usará desde el Mac en la Fase 2 |
| D-24 | **SR accesible por `kubectl port-forward`** a `localhost:18081` | HTTP funciona bien con port-forward (a diferencia de Kafka, que anuncia direcciones de broker) |

### Resultado

| Recurso | Estado |
|---|---|
| `kafka/bss` | `Ready`, KRaft, Kafka 3.9.0, metadata 3.9-IV0 |
| `kafkanodepool/dual-role` | 1 réplica, roles controller + broker, node id 0 |
| `strimzipodset/bss-dual-role` | 1/1 pods (Strimzi no usa StatefulSet) |
| PVC `data-0-bss-dual-role-0` | 5 GiB, `Bound`, `local-path` |
| Services | `bss-kafka-bootstrap` (9091 interno de replicación, 9092 plain) y `bss-kafka-brokers` (headless) |
| Entity Operator | 2/2 contenedores (Topic + User Operator) |
| Schema Registry | `Ready`. `_schemas`: 1 partición, RF 1, `cleanup.policy=compact` |
| Consumo | Kafka 392 MiB, Entity Operator 276 MiB, SR 230 MiB |

### Lo que contiene `_schemas` de verdad (volcado real)

```
Offset 0  {"keytype":"NOOP","magic":0} | null
Offset 1  {"keytype":"NOOP","magic":0} | null
Offset 2  {"keytype":"CONFIG","subject":"bss.customers.accountcreated.v1-value","magic":0} | {"subject":…,"compatibilityLevel":"FORWARD"}
Offset 3  {"keytype":"SCHEMA","subject":"bss.customers.accountcreated.v1-value","version":1,"magic":1} | {"subject":…,"version":1,"id":1,"schema":"…","deleted":false}
Offset 4  CONFIG … BACKWARD          ┐
Offset 5  SCHEMA … version 2, id 2   ├─ secuencia de la excepción BACKWARD
Offset 6  CONFIG … FORWARD           ┘
Offset 7  SCHEMA bss.customers.accountdeleted.v1-value v1, id 3   (sin CONFIG: hereda la global)
Offset 8  {"keytype":"MODE","subject":…} | {"subject":…,"mode":"READONLY"}
Offset 9  MODE … READWRITE
Offset 10 SCHEMA … version 1 | {…,"deleted":true}          ← soft delete: se reescribe el record completo
Offset 11 SCHEMA … version 1 | null                        ← hard delete: tombstone
Offset 12 {"keytype":"DELETE_SUBJECT","subject":…} | {"subject":…,"version":1}
Offset 13 {"keytype":"CONFIG","magic":0} | {"compatibilityLevel":"FORWARD"}   ← global: sin "subject"
Offset 14 CONFIG global … BACKWARD
```

### Aprendizajes (verificados)

1. **`NOOP`** aparece al arrancar el SR (sincronización del líder). Se ignora.
2. **Re-registrar un schema idéntico no escribe nada** (paso 2: devuelve el mismo id).
3. **Un registro rechazado (409) no deja rastro en `_schemas`.** El Watcher **no puede ver intentos fallidos**: solo están en los logs del SR o en el CI. El 409 del SR es muy informativo (`READER_FIELD_MISSING_DEFAULT_VALUE`, campo, versión antigua y nivel aplicado).
4. **Claves:** `CONFIG`, `MODE` y `DELETE_SUBJECT` usan `magic: 0`; `SCHEMA` usa `magic: 1` e incluye `version`. La config **global** no lleva `subject` en la clave.
5. **Soft delete** reescribe el record `SCHEMA` completo con `deleted: true` (misma clave). **Hard delete** escribe un **tombstone** con la misma clave.
6. **Borrar un subject** escribe **un único** `DELETE_SUBJECT` con la última versión afectada. **No** reescribe los `SCHEMA` de cada versión: el Watcher tiene que aplicarlo a todas las versiones ≤ `version`.
7. **Subject sin config explícita:** `GET /config/{subject}` devuelve 40408; con `?defaultToGlobal=true` devuelve la global (`BACKWARD`). Confirma la "vía oculta".
8. **Resolución por id tras borrados:** el schema soft-deleted (id 3) **se sigue resolviendo** con `/schemas/ids/3`. El hard-deleted (id 1) devuelve **40403 "Schema 1 not found"**. Confirma la regla "nunca hard delete": rompe la deserialización de mensajes antiguos.
9. **Implicación de diseño importante:** `_schemas` está **compactado por clave**. Las secuencias `CONFIG` (BACKWARD → FORWARD), los cambios de `MODE` y las versiones con hard delete **desaparecen tras la compactación**: solo queda el último valor por clave.
   - Un Watcher que arranca en frío sobre un topic ya compactado **no puede reconstruir el historial**, solo el estado actual. En ese caso debe emitir hechos de "estado observado", no transiciones.
   - El historial de verdad lo guarda **el topic `schemafacts`**, con retención larga. Esto confirma la decisión de retención del contrato (`docs/04`, §2).
   - **Validado** forzando la compactación: escenario (d) en §6d.

---

## 6c. Fase 2: seguridad (mTLS, ACLs y listener externo)

### Comandos

```bash
make bss-users      # KafkaUser: lab-admin, schema-registry, avro-watcher
make bss            # aplica listeners mTLS + authorization simple (rolling restart del broker)
make bss-sr         # SR reconfigurado para hablar mTLS con su propio KafkaUser
make bss-toolbox    # pod con herramientas de Kafka + certificado de lab-admin
make bss-certs      # extrae a .lab/certs/bss/avro-watcher/ los certificados para el Mac
make bss-schemas-raw   # ahora pasa por el toolbox (mTLS)
```

Ficheros: `infra/clusters/bss/{kafka,users,schema-registry,toolbox}.yaml`, `scripts/extract-certs.sh`.

### Decisiones de esta fase

| # | Decisión | Motivo |
|---|---|---|
| D-25 | **Se elimina el listener en claro.** Quedan `tls` (9093, interno) y `external` (9094, NodePort), ambos con `authentication: tls` | Como los listeners mTLS del caso de partida. Con `authorization: simple`, un listener en claro autenticaría como `ANONYMOUS` |
| D-26 | **`authorization: simple`** con `superUsers: [CN=lab-admin]` | ACLs nativas de Kafka gestionadas declarativamente con `KafkaUser`. Los componentes de Strimzi (Entity Operator, etc.) ya son superusuarios por su propio certificado |
| D-27 | **Un `KafkaUser` por aplicación** (`schema-registry`, `avro-watcher`) más uno de administración (`lab-admin`) | Principals por aplicación: es lo que hace útiles las ACLs como fuente de lineage (`docs/01`, §2.2) |
| D-28 | **ACLs del Watcher mínimas:** `Describe` + `Read` sobre `_schemas`, sin ACL de group | El Watcher usa `assign()` sin consumer group. Se ampliarán en la Fase 3 |
| D-29 | **ACLs del SR:** `_schemas` (Create, Describe, DescribeConfigs, Read, Write), group `schema-registry` con prefijo (Describe, Read) y cluster (Describe) | El SR usa un consumer group propio para elegir líder |
| D-30 | **Pod `kafka-toolbox`** con la imagen de Kafka de Strimzi y el certificado de `lab-admin` | Sin listener en claro, las herramientas de consola necesitan mTLS. Reutiliza una imagen ya descargada |
| D-31 | **NodePorts fijos:** bootstrap 32100, broker 0 → 32101 (reservados 32200/32201 para `cdr`) | Direcciones estables para el Watcher y kcat |
| D-32 | ~~`advertisedHost` + `alternativeNames` con la IP de la VM (192.168.64.3)~~ **Sustituida por D-34** | Strimzi no incluye direcciones externas en los certificados de un listener NodePort, así que hay que declararlas. Con la IP de la VM, la conexión desde el Mac seguía bloqueada por macOS (P-04) y la IP quedaba fija (P-03) |
| D-34 | **El broker anuncia `127.0.0.1`** (`advertisedHost` y `alternativeNames`) y los clientes del Mac usan `127.0.0.1:32100` | Colima (lima) **reenvía automáticamente los NodePort de k3s a `127.0.0.1` del Mac**. Las conexiones a localhost no pasan por el permiso de Red local de macOS y no dependen de la IP de la VM. Contrapartida: el listener externo solo sirve a clientes del propio Mac (suficiente para el laboratorio) |
| D-33 | **Certificados para el Mac en `.lab/certs/<cluster>/<usuario>/`** (PKCS12 para Java, PEM para kcat), generados desde los Secrets de Strimzi | Ignorados por git; contienen claves privadas |

### Resultado

| Comprobación | Resultado |
|---|---|
| `KafkaUser` (3) | `Ready`. El User Operator crea un Secret por usuario: `ca.crt`, `user.crt`, `user.key`, `user.p12`, `user.password` |
| Broker | Rolling restart automático al cambiar listeners; `Ready` |
| Schema Registry por mTLS | Arranca, elige líder y **registra** (prueba: id 4). Conserva todos los subjects de la Fase 1 |
| ACLs (`kafka-acls.sh --list`) | Coinciden 1:1 con los `KafkaUser` |
| `CN=avro-watcher` lee `_schemas` | ✅ Permitido |
| `CN=avro-watcher` escribe en `_schemas` | ❌ Denegado (`ClusterAuthorizationException`, ver aprendizaje 2) |
| `CN=avro-watcher` lista consumer groups | Lista vacía: sin permiso, los groups simplemente no aparecen |
| Certificado del broker | SAN `IP Address:127.0.0.1` (D-34) |
| Listener externo con la IP de la VM, desde la terminal de VS Code | ❌ `No route to host` (P-04) |
| Listener externo en `127.0.0.1:32100` desde el Mac, kcat, `CN=avro-watcher`, verificación TLS de hostname | ✅ Metadata (`broker 0 at 127.0.0.1:32101`) y lectura de `_schemas` |
| Sin certificado de cliente | ❌ Rechazado (`Broker transport failure` tras fallar el handshake mTLS) |
| Sin confiar en la CA del cluster | ❌ `certificate verify failed` |

### Prueba desde el Mac (terminal de VS Code)

```bash
make bss-certs
kcat -F .lab/certs/bss/avro-watcher/kcat.conf -L                                    # metadata
kcat -F .lab/certs/bss/avro-watcher/kcat.conf -C -t _schemas -p 0 -o beginning -e \
     -f 'Offset %o | %T | %k => %s\n'                                                 # _schemas
```

`-p 0` hace que kcat use asignación directa de partición (sin consumer group), igual que el Watcher.

### Aprendizajes (verificados)

1. **Los `KafkaUser` con ACLs no quedan `Ready` hasta que el cluster tiene `authorization`.** Se crearon antes de aplicar el cambio en el CR `Kafka`: el `wait` agotó el tiempo, pero pasaron a `Ready` solos en cuanto el User Operator se reinició con la autorización activa.
2. **Un productor sin permiso de escritura recibe `ClusterAuthorizationException`, no `TopicAuthorizationException`.** Desde Kafka 3.0 la idempotencia está activada por defecto y el productor pide primero un *producer id* (`InitProducerId`), que exige `Write` sobre algún topic (o `IdempotentWrite` sobre el cluster). El mensaje confunde: parece un problema de cluster y es un problema de topic.
3. **Consumir con `subscribe()` exige ACL de group; con `assign()` no.** El consumidor de consola sin `--partition` falla con `GroupAuthorizationException`. Con `--partition 0 --offset 0` funciona. Confirma D-28.
4. **Strimzi no usa un Secret "brokers" único:** cada nodo tiene su Secret (`bss-dual-role-0`) con su certificado y su clave. Las CAs están en `bss-cluster-ca(-cert)` (firma los brokers) y `bss-clients-ca(-cert)` (firma los usuarios).
5. **Los certificados de broker incluyen solo DNS internos** (`*.bss.svc`, `*.bss-kafka-brokers…`). Las IPs externas hay que declararlas (D-32).
6. **El consumer group del SR no aparece** en `kafka-consumer-groups.sh --list` (solo se ve el del consumidor de consola). El SR usa su propio protocolo de grupo para la elección de líder. Para el lineage es una buena noticia: no mete ruido entre los consumidores reales. **Confirmado en la Fase 5:** con las herramientas de 4.0, `kafka-groups.sh --list` muestra `schema-registry` de tipo `Classic` y protocolo `sr`. Es un grupo de membresía, no de consumidores, y por eso `kafka-consumer-groups.sh` no lo lista.
7. **La metadata se filtra por ACL:** con `CN=avro-watcher`, `kcat -L` solo muestra el topic `_schemas`. Un principal no ve los topics sobre los que no tiene `Describe`. Para el lineage, el Watcher necesitará `Describe` sobre los topics que quiera inventariar (Fase 3).
8. **Colima reenvía los NodePort a `localhost`:** lima detecta los Services NodePort de k3s y abre `*:32100` y `*:32101` en el Mac (`lsof -iTCP -sTCP:LISTEN | grep lima`). Es la pieza que permite D-34.
9. En macOS, `openssl` es LibreSSL y no tiene `-ext`. Para ver los SAN: `openssl x509 -noout -text | grep -A1 'Subject Alternative Name'`.

---

## 6d. Fase 3: contrato `schemafacts` + Watcher v0

### Comandos

```bash
make bss-phase3          # ACLs ampliadas del Watcher, KafkaTopic de hechos, SR como NodePort 32181
make contract-register   # registra contract/avro/schemafacts.avsc como bss.platform.schemafacts.v1-value (FORWARD_TRANSITIVE)
make watcher-build       # mvn package: genera las clases del contrato, pasa los tests y crea el jar
make watcher-run         # Watcher de bss en primer plano (Ctrl+C = parada ordenada)
make watcher-dump        # imprime el topic de hechos y termina
make watcher-replay      # simula un arranque en frío: imprime lo que publicaría, no escribe nada

./scenarios/02-live-changes.sh          # escenario (c): cambios en vivo
./scenarios/03-softdelete-transitive.sh # hipótesis soft delete + FORWARD_TRANSITIVE
./scenarios/04-forced-compaction.sh     # escenario (d): compactación forzada de _schemas (y restaura la config)
./scenarios/05-compaction-lag.sh        # escenario (e): protección con min.compaction.lag.ms
```

Ficheros:

| Fichero | Contenido |
|---|---|
| `contract/avro/schemafacts.avsc` | Contrato `SchemaFact`: `EventHeader` + `SubjectRef` + una ranura opcional por tipo de hecho (patrón "sobre con ranuras", `docs/04`) |
| `watcher/pom.xml` | Java 21; kafka-clients 3.9.0, Avro 1.11.5, kafka-avro-serializer 7.9.11; `avro-maven-plugin` genera las clases desde `contract/avro`; jar *shaded* |
| `watcher/lab-bss.properties` | Configuración del Watcher para `bss` |
| `watcher/src/main/java/lab/avrowatcher/` | `SchemasRecordParser` (JSON crudo → `SchemasRecord`), `SchemasProjection` (estado + reglas → hechos), `SubjectRefs` (nomenclatura y clave), `EventIds` (UUIDv5), `Fingerprints` (forma canónica + SHA-256), `Checkpoint`, `FactsReader`, `Clients`, `Main` |
| `watcher/src/test/` | Tests JUnit con **volcados reales** de `_schemas` como fixtures: `schemas-dump-bss.txt` (Fase 1), `schemas-dump-bss-full.txt` (0–30 sin compactar) y `schemas-dump-bss-compacted.txt` (tras el escenario (d)) |
| `contract/history/` | Copia de cada versión registrada del contrato (fuera de `contract/avro/`, que el plugin escanea recursivamente) |
| `infra/clusters/bss/topics/schemafacts.yaml` | `KafkaTopic` `bss.platform.schemafacts.v1` |
| `scripts/register-contract.sh` | Fija la compatibilidad, comprueba y registra un contrato (lo que haría su pipeline) |

### Cómo funciona el Watcher v0

1. **Checkpoint:** lee el topic de hechos entero y toma el mayor `sourcePosition` (`_schemas@bss:<offset>`) publicado por este cluster.
2. **Reconstrucción:** lee `_schemas` desde el offset 0 con `assign()` y aplica cada record a la proyección. Hasta el checkpoint, solo reconstruye estado. Después, publica los hechos.
   - **Sin checkpoint (arranque en frío):** no publica transiciones del pasado, sino una **foto** `STATE_OBSERVED` por subject al terminar el catch-up (D-48, añadido tras el escenario (d)).
3. **En vivo:** sigue haciendo `poll()`. Cada record que cambia el estado produce un `SchemaFact`, que se publica de forma síncrona.

Reglas de la proyección (verificadas con los records reales de la Fase 1):

| Record de `_schemas` | Hecho |
|---|---|
| `NOOP` | ninguno |
| `SCHEMA` con `deleted:false` | `VERSION_REGISTERED` (versión, id, `previousVersion`, forma canónica, huella) |
| `SCHEMA` con `deleted:true` | `VERSION_SOFT_DELETED` |
| `SCHEMA` tombstone | `VERSION_HARD_DELETED`. El tombstone no trae id: se toma del estado |
| `CONFIG` con o sin subject | `COMPATIBILITY_CHANGED` (`from`, `to`, `scope` SUBJECT/GLOBAL) |
| `MODE` | `MODE_CHANGED` |
| `DELETE_SUBJECT` | `SUBJECT_DELETED` (`upToVersion`, `permanent:false`). Marca como borradas todas las versiones ≤ `upToVersion` |
| `CLEAR_SUBJECT` | `SUBJECT_DELETED` con `permanent:true` (no observado aún) |
| record que no cambia el estado | ninguno (p. ej. un `CONFIG` que repite el valor vigente) |

### Decisiones de esta fase

| # | Decisión | Motivo |
|---|---|---|
| D-35 | **Topic de hechos `bss.platform.schemafacts.v1`**, con la nomenclatura del caso de partida y sin sufijo de tenant | Con `TopicNameStrategy`, el subject del contrato queda `bss.platform.schemafacts.v1-value`: la plataforma "come su propia comida" y sus subjects son conformes a la nomenclatura |
| D-36 | **El topic lo crea el Topic Operator** (`KafkaTopic`), con 3 particiones, `retention.ms: -1` y `cleanup.policy: delete` | Igual que los topics de negocio. Los hechos son historia: no caducan ni se compactan (justo lo contrario que `_schemas`, ver aprendizaje 9 de la Fase 1). El Watcher no necesita `Create` |
| D-37 | **ACL del Watcher ampliada:** prefijo `bss.platform.` con `Describe`, `DescribeConfigs`, `Read` y `Write` | `Write` para publicar. `Read` porque el checkpoint se lee del propio topic (D-38). El prefijo cubre las futuras familias (`topicfacts`, `lineagefacts`…) |
| D-38 | **Checkpoint sin estado externo:** el último offset publicado se deduce del topic de hechos (máximo `sourcePosition` del cluster) | No hay offsets de consumer group que puedan desincronizarse de lo publicado, ni base de datos. Coste: leer el topic de hechos al arrancar (aceptable con el volumen de `_schemas`; en producción, un topic compactado de checkpoints o leer solo la cola de cada partición) |
| D-39 | **SR expuesto como NodePort 32181** | Lima lo reenvía a `localhost` del Mac, igual que Kafka (D-34). Elimina la dependencia del `port-forward` |
| D-40 | **Un proceso de Watcher por cluster**, con un `.properties` por cluster | Es la unidad natural: un `_schemas` por SR y un SR por cluster. El multi-cluster de la Fase 4 se valida lanzando dos instancias |
| D-41 | **Ningún consumer group:** `assign()` tanto para `_schemas` como para el topic de hechos | Mantiene las ACLs mínimas (D-28) y el estado del Watcher no depende de offsets comprometidos |
| D-42 | **El Watcher nunca registra esquemas:** `auto.register.schemas=false`, `use.latest.version=false`, `avro.remove.java.properties=true`. El contrato lo registra su pipeline (`make contract-register`) con `FORWARD_TRANSITIVE` | Es la misma disciplina que se exige a los productores de negocio (`docs/04`, §7). `avro.remove.java.properties` hace falta porque las clases generadas añaden `avro.java.string` y, sin ella, el serializador no encuentra el esquema registrado |
| D-43 | **Publicación síncrona y en orden** (`send().get()`, `acks=all`, idempotente) | Garantiza que, si el hecho del offset N está escrito, todos los anteriores también. Es lo que hace correcto el checkpoint por máximo (D-38). El volumen de `_schemas` es mínimo, así que el coste no importa |
| D-44 | **La proyección solo emite cambios de estado** | Evita hechos vacíos si el SR reescribe un record igual. Junto con el `eventId` determinista, un replay no genera duplicados lógicos |
| D-45 | **`eventId` = UUIDv5 de `<cluster>/_schemas/<offset>/<tipo>`**, implementado a mano y verificado con el vector de referencia del RFC 9562 | Sin dependencias. El mismo record produce siempre el mismo id, también en otro proceso o tras un reinicio |
| D-46 | **Huella = SHA-256 de la Parsing Canonical Form de Avro.** Si el esquema no se puede parsear aislado (referencias), se usa el texto tal cual | El schema id no es comparable entre SRs de distintos clusters; la huella sí (útil en la Fase 4) |
| D-47 | **Tests unitarios con el volcado real de `_schemas` como fixture**; Testcontainers (D-13) aplazado | El fixture captura el comportamiento real del SR 7.9 sin levantar nada. Testcontainers aportará cuando haya lógica de integración (multi-cluster, compactación) |

### Resultado

| Comprobación | Resultado |
|---|---|
| `make watcher-build` | ✅ 12 tests: 10 de proyección sobre el volcado real y 2 de UUIDv5, incluido el vector del RFC |
| SR por NodePort (`curl localhost:32181/subjects`) | ✅ |
| Registro del contrato | ✅ id 5, `FORWARD_TRANSITIVE` |
| **(a) Arranque en frío** sobre `_schemas` existente (offsets 0–21) | ✅ 16 hechos: offsets 2–14, 17, 20 y 21. Ninguno por los 6 `NOOP`. Tipos, `from`/`to`, `previousVersion` y `schemaId` del hard delete correctos |
| **(c) Cambios en vivo** (`02-live-changes.sh`) | ✅ 4 hechos (config, v1, v2, soft delete) **menos de 1 s** después de cada cambio. El 409 y el re-registro idéntico no generan hecho (no dejan record) |
| **(b) Parada y reinicio** | ✅ Parada ordenada (`wakeup`). Al volver: checkpoint 25, 20 hechos omitidos, **0 duplicados** |
| **Cambios con el Watcher parado** (`03-softdelete-transitive.sh`) | ✅ Al arrancar: checkpoint 25, 5 hechos nuevos (offsets 26–30) |
| `make watcher-dump` | ✅ Se deserializa con las clases generadas y el esquema del SR: el contrato funciona extremo a extremo |
| Particionado | Todos los hechos de un subject caen en la misma partición; los de config global, en `bss/_global` |
| **(d) Compactación forzada** | ✅ Ver la subsección siguiente |

Ejemplo de salida de `make watcher-dump`:

```
p2@7 | bss/platform/schemafacts/v1 | COMPATIBILITY_CHANGED | _schemas@bss:20
  subject=bss.platform.schemafacts.v1-value {"from": null, "to": "FORWARD_TRANSITIVE", "scope": "SUBJECT"} eventId=7b87ccb9-…
p2@8 | bss/platform/schemafacts/v1 | VERSION_REGISTERED | _schemas@bss:21
  subject=bss.platform.schemafacts.v1-value {version=1, schemaId=5, previousVersion=null, fingerprint=sha256:0c1c52…} eventId=02cb368f-…
```

### Hipótesis validada: *soft delete* + `FORWARD_TRANSITIVE`

`scenarios/03-softdelete-transitive.sh`, con control:

| Paso | Esquemas | Resultado |
|---|---|---|
| `FORWARD_TRANSITIVE`, v1 `{id, legacy}` y v2 `{id, legacy default}` | | registradas (ids 8, 9) |
| Intento v3 `{id}` con v1 viva (control) | v3 es compatible con v2 y rompe con v1 | ❌ **409** `READER_FIELD_MISSING_DEFAULT_VALUE` |
| Soft delete de v1 e intento v3 | | ✅ **Aceptada (id 10)** |

**Conclusión: la comprobación transitiva ignora las versiones soft-deleted.** Tiene dos consecuencias:

- **Para la coordinación BACKWARD (`docs/03`):** el soft delete es una vía de escape del transitivo. Retirar una versión antigua cuando ya no quedan lectores de ella deja de ser teórico: es un paso operativo real.
- **Para la gobernanza:** cualquiera con permiso de `DELETE` en el SR puede saltarse `FORWARD_TRANSITIVE` sin cambiar la config. Una secuencia `VERSION_SOFT_DELETED` → `VERSION_REGISTERED` sobre el mismo subject en poco tiempo es un patrón que la capa de *assessments* debería marcar. El Watcher ya emite los dos hechos (offsets 29 y 30 en el lab).

### Aprendizajes (verificados)

1. **Registrar el contrato también escribe en `_schemas`:** el Watcher emite hechos sobre su propio contrato (offsets 20 y 21). No hay bucle, porque publicar hechos no registra esquemas (D-42).
2. **Un `CONFIG` de subject puede existir antes que cualquier versión** (offset 20: config de `schemafacts` antes de registrarlo). La proyección y el contrato lo admiten: hecho de config sobre un subject sin versiones.
3. **El default implícito del SR no está en `_schemas`.** El primer `COMPATIBILITY_CHANGED` global lleva `from: null`. Para un consumidor, `null` significa "lo que diga el default del SR" (`BACKWARD` si no se ha tocado `schema.compatibility.level`). Si hiciera falta el valor real, el Watcher tendría que consultarlo al arrancar con `GET /config`.
4. **`NOOP` y tombstone tienen ambos valor `null`.** Se distinguen por la clave (`keytype`). Por eso la proyección decide primero por `keytype` y solo después mira si el valor es nulo.
5. **`previousVersion` es el número de versión anterior, borrada o no** (v3 del escenario 03 apunta a 2; si v2 estuviera soft-deleted, apuntaría igualmente a 2). Para *assessments*, probablemente interese además "la anterior viva": queda como posible campo del contrato.
6. **Trampa de dependencias:** kafka-clients 3.9 arrastra `slf4j-api` 1.7 y `slf4j-simple` 2.x no enlaza con ella (aviso `StaticLoggerBinder` y logs silenciados). Hay que fijar `slf4j-api` 2.x en el `pom.xml`.
7. **El serializador de Confluent con clases generadas necesita `avro.remove.java.properties=true`** si `auto.register.schemas=false` (D-42).

### Escenario (d): compactación forzada de `_schemas`

**Por qué hay que forzarla.** El cleaner nunca compacta el **segmento activo**. Con los valores por defecto (`segment.ms` = 7 días, `segment.bytes` = 1 GB, `min.cleanable.dirty.ratio` = 0,5), los 31 records del lab (12 KB) no se compactarían nunca. `scenarios/04-forced-compaction.sh` hace lo siguiente:
1. Baja temporalmente `segment.ms=5000`, `min.cleanable.dirty.ratio=0.01` y `delete.retention.ms=0`.
2. Provoca el *roll* con un cambio real en el SR. `segment.ms` solo se evalúa al escribir un record nuevo.
3. Repite el *roll* para una segunda pasada: los tombstones se eliminan en una pasada posterior a la que los limpió por primera vez.
4. Restaura la configuración.

**Resultado:** 31 → 19 records en la primera pasada y → 18 en la segunda.

| Qué pasa al compactar | Consecuencia para el v0 en un arranque en frío |
|---|---|
| Los 6 `NOOP` desaparecen | Inocuo. Tienen valor `null`, así que para el cleaner **son tombstones** |
| La ventana BACKWARD de `accountcreated` (`CONFIG` 2 y 4) desaparece y solo queda FORWARD (6) | Transición falsa `null → FORWARD`. **La excepción BACKWARD coordinada no deja rastro en `_schemas`** |
| El hard delete de v1 (records 3, 10 y 11) desaparece por completo | v2 aparece con `previousVersion=null`, como si v1 nunca hubiera existido |
| `MODE READONLY` (8) y la config global FORWARD (13) desaparecen | Transiciones falsas desde `null` |
| **El orden se invierte:** el soft delete de v1 de `invoiceissued` (25) queda después de v2 (24), porque el soft delete reescribe el record en un offset nuevo | `VERSION_SOFT_DELETED` de una versión que nunca se vio registrada |
| 31 y 32 tienen la misma clave y **sobreviven las dos** | El log solo es "último valor por clave" en la parte ya limpiada; el segmento activo nunca se deduplica |
| `DELETE_SUBJECT` (12) sobrevive, y también el `SCHEMA` (7) que borra lógicamente (`deleted:false`) | Hay que seguir aplicándolo a las versiones ≤ `version` (aprendizaje 6 de la Fase 1) |

En frío, el v0 emitía 25 transiciones sobre el log sin compactar y 18 sobre el compactado, varias de ellas falsas. En cambio, el **estado final** reconstruido es exactamente el mismo; el test `laFotoEsIdenticaConYSinCompactacion` lo comprueba con los dos volcados reales. Esto lleva a la solución: **en frío, foto de estado; transiciones solo en vivo**.

#### Decisiones del escenario

| # | Decisión | Motivo |
|---|---|---|
| D-48 | **Arranque en frío = foto `STATE_OBSERVED`**, un hecho por subject (versiones con id, huella y `deleted`, más compatibilidad y modo explícitos) y otro para la config global. Las transiciones solo se emiten para records posteriores a la foto | Sobre un `_schemas` compactado, las transiciones reconstruidas son falsas; el estado no. `occurredAt` = timestamp del último record que afecta al subject |
| D-49 | **Contrato v2:** símbolo `STATE_OBSERVED` en `SchemaFactType` (el enum tiene default) y ranura `stateObserved: [null, StateObserved]` con default null. Registrado como **versión 2 (id 11) bajo `FORWARD_TRANSITIVE`** | Es la evolución que permite la gobernanza de `docs/04` §7. Un lector v1 verá `eventType=UNKNOWN` y no conocerá la ranura nueva. El SR la acepta (`is_compatible: true`), y el Watcher registró su propio hecho `VERSION_REGISTERED v2, previousVersion=1` |
| D-50 | **La foto se publica con `sourcePosition` = último offset del catch-up** y `eventId` = UUIDv5 de `<cluster>/_schemas/<offset>/STATE_OBSERVED/<clave>`. Si el checkpoint cae en una foto, el Watcher la recalcula y **publica solo los `eventId` que faltan** | Una foto son varios hechos con la misma posición: una caída a mitad la dejaría incompleta. Así se completa sin duplicar. Primera versión: repetir la foto entera en cada reinicio; se descartó porque duplicaba la foto hasta el siguiente cambio |
| D-51 | **Recomendación para producción:** `min.compaction.lag.ms` en `_schemas` ≥ la máxima parada tolerada del Watcher (p. ej. 7 días) | Es el único hueco que queda: un Watcher en caliente pierde transiciones si el cleaner compacta records posteriores a su checkpoint mientras está parado. Este parámetro nativo lo impide (escenario (e)). Coste mínimo: `_schemas` ocupa KB. Hay que acordarlo con quien opere el SR, porque el topic es suyo |
| D-52 | **Modo `replay`** (`make watcher-replay`): simula un arranque en frío sin publicar | Permite comparar el antes y el después de la compactación sin crear topics de hechos. Sirve también como herramienta de diagnóstico |
| D-53 | **Copia de cada versión del contrato en `contract/history/`** | Deja trazable qué se registró como cada versión. Va fuera de `contract/avro/` porque el plugin de Avro escanea recursivamente y generaría clases duplicadas |

#### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 16. Los 4 nuevos (`CompactionSnapshotTest`) usan los volcados reales antes y después de compactar |
| **Arranque en caliente** tras la compactación (checkpoint 30) | ✅ Publica 31 y 32 como transiciones (`null → FULL → FORWARD`, la historia real de ping). El 33 (repetir `FORWARD_TRANSITIVE`) no genera hecho. El 34 es el registro de la v2 del contrato |
| **Arranque en frío real** sobre un topic de hechos vacío (`bss.platform.schemafacts.v1.coldtest`) | ✅ 8 fotos con `sourcePosition` 36 (7 subjects + global) y **ninguna transición falsa** |
| Reinicio tras la foto | ✅ Checkpoint 36, foto con 8 `eventId`: publica 0 |
| Cambio en vivo tras la foto | ✅ Transición normal (offset 37) |
| **(e) `min.compaction.lag.ms=1h`** con las condiciones agresivas de (d) | ✅ El segmento rota, pero el cleaner no toca ninguno de los 26 records en 60 s (sin el parámetro, actuaba en segundos) |
| Foto incompleta tras una caída | ⚠️ La lógica existe (D-50), pero no se ha provocado una caída real a mitad de foto |

Restos del escenario: el topic `bss.platform.schemafacts.v1.coldtest` y su subject se dejaron en el lab. Se pueden borrar con `kubectl delete kafkatopic` y `DELETE /subjects/...`.

#### Aprendizajes (verificados)

1. **La compactación borra justo lo que importa para la coordinación.** La ventana BACKWARD, los hard deletes y los cambios de `MODE` desaparecen de `_schemas`. **El topic `schemafacts` es la única historia** (refuerza D-36, `retention.ms: -1`), y la capa de coordinación (`docs/03`) no puede apoyarse en `_schemas` para auditar una excepción pasada.
2. **El orden de `_schemas` deja de ser causal tras compactar.** Un soft delete reescribe el record en un offset nuevo, así que puede quedar después de versiones más recientes.
3. **Los `NOOP` son tombstones para el cleaner** (valor `null`) y desaparecen en la segunda pasada.
4. **Para que el cleaner actúe hacen falta tres cosas:** un segmento cerrado (y `segment.ms` solo se evalúa al escribir), un ratio de suciedad suficiente y, para borrar tombstones, una segunda pasada pasado `delete.retention.ms`.
5. **Un mismo esquema registrado en otro subject reutiliza el id** (id 11 en `schemafacts.v1-value` y en `schemafacts.v1.coldtest-value`). Los ids son globales por contenido dentro de un SR. Es un motivo más para usar la huella entre clusters (D-46).
6. **`min.compaction.lag.ms` protege los records recientes**, aunque estén duplicados por clave y en segmentos ya cerrados.
7. **Riesgo residual:** si el Watcher está parado más que `min.compaction.lag.ms`, vuelve el problema en caliente. Una mejora posible: arrancar el estado desde el último `STATE_OBSERVED` o desde los hechos ya publicados, en lugar de desde `_schemas`, y marcar como "posible hueco" las transiciones cuyo `from` no cuadre con lo publicado.

### Pendiente

- **Testcontainers** (D-13, D-47).
- Provocar una caída real a mitad de foto (D-50).
- Crecimiento del checkpoint: hoy lee el topic de hechos entero al arrancar (D-38).

---

## 6e. Fase 4: cluster `cdr` y Watcher multi-cluster

### Comandos

```bash
./scripts/new-cluster.sh cdr 322   # genera infra/clusters/cdr/ y watcher/lab-cdr.properties a partir de bss
make cluster-all C=cdr             # Kafka, KafkaUsers, SR, toolbox, certificados, topics y contrato, en orden
make watcher-run C=cdr             # Watcher de cdr (en otra terminal: make watcher-run, que es bss)
./scenarios/06-cross-cluster.sh    # el mismo contrato en los dos clusters
```

Desde esta fase, los targets aceptan `C=<cluster>` (por defecto `bss`): `cluster`, `cluster-users`, `cluster-sr`, `cluster-toolbox`, `cluster-certs`, `cluster-topics`, `schemas-raw`, `contract-register` y `watcher-{run,dump,replay}`. Los targets `bss-*` de las fases anteriores se mantienen.

### Decisiones de esta fase

| # | Decisión | Motivo |
|---|---|---|
| D-54 | **Manifiestos de `cdr` generados desde los de `bss`** con `scripts/new-cluster.sh <cluster> <base-de-puertos>` y versionados tal cual | Los ficheros siguen siendo declarativos y se pueden leer y retocar, como en GitOps. Con muchos clusters lo natural sería Kustomize (base + overlays); para dos, un generador es más fácil de seguir |
| D-55 | **Cada cluster publica sus hechos en sí mismo** (`cdr.platform.schemafacts.v1` en `cdr`) y registra el contrato en su propio SR | Sin dependencias entre clusters, igual que en el caso de partida (un SR por cluster). Si un cluster cae, los demás siguen observándose. La vista agregada es trabajo de un consumidor (o de MirrorMaker) en una fase posterior |
| D-56 | **Puertos de `cdr`:** Kafka 32200 (bootstrap) y 32201 (broker 0), SR 32281 | Esquema `32<n>00/01/81` por cluster, reservado desde D-31 |
| D-57 | **Targets genéricos con `C=<cluster>`** y `bss` por defecto | Un solo Makefile para N clusters, sin romper los comandos ya documentados |
| D-58 | **`make cluster-all C=<cluster>`**: cluster completo desde cero en el orden correcto | Kafka `Ready` → KafkaUsers (necesitan el cluster con `authorization`, aprendizaje 1 de la Fase 2) → SR → toolbox → certificados → topics → contrato. Con las imágenes ya descargadas: **84 s** |

### Resultado

| Comprobación | Resultado |
|---|---|
| `make cluster-all C=cdr` | ✅ 84 s, sin intervención. Contrato registrado en `cdr` con **id 1** (en `bss`, ids 5 y 11) |
| Memoria de la VM con los dos clusters | 3,3 GB usados de 8 (`bss` ≈ 1,1 GB, `cdr` ≈ 0,9 GB, operador 0,25 GB) |
| CAs | Cada cluster tiene su propia *cluster CA* y su propia *clients CA* (mismo `CN=clients-ca v0`, huella distinta) |
| kcat de `cdr` con su certificado | ✅ Metadata: solo `_schemas` y `cdr.platform.schemafacts.v1` (filtrado por ACL) |
| Certificado de usuario de `bss` contra `cdr` (confiando en la CA del broker de `cdr`) | ❌ `tls alert certificate unknown`: el broker rechaza al cliente |
| Cliente de `bss` sin cambios contra `cdr` | ❌ `certificate verify failed`: el cliente no confía en el broker |
| Dos Watchers en paralelo | ✅ `cdr` en frío (1 foto: su contrato) y `bss` en caliente. Cada uno escribe solo en su cluster |
| **Mismo contrato en los dos clusters** (`06-cross-cluster.sh`) | ✅ `bss.shared.customer.v1-value` (id 12) y `cdr.shared.customer.v1-value` (id 2): **misma huella** `sha256:8e96ac…`, aunque en `cdr` se registró con otro orden de atributos, otros espacios y un `doc` |
| Contrato `schemafacts` en los dos clusters | Misma huella `sha256:32644d…`: es la **versión 2** (id 11) en `bss` y la **versión 1** (id 1) en `cdr` |

### Aprendizajes (verificados)

1. **Entre clusters, solo la huella es comparable** *(la de contenido, `contentFingerprint`; ver §6i)*. El schema id no lo es (12 frente a 2), y **el número de versión tampoco** (el mismo esquema es la v2 en un SR y la v1 en otro). Confirma D-46. Para la coordinación entre clusters (`docs/03`), un rollout debe referirse a la huella, no a "la v5".
2. **La Parsing Canonical Form hace su trabajo:** orden de atributos, espacios y `doc` no cambian la huella. *(Matiz, H-02 en §6h–6i: también ignora los `default`, así que esta huella es solo estructural. Para decidir si dos esquemas son el mismo contrato hay que usar `contentFingerprint`.)*
3. **El aislamiento entre clusters es por CA, no por nombre:** los dos `KafkaUser` se llaman `avro-watcher` y tienen el mismo DN (`CN=avro-watcher`), pero cada certificado solo vale en su cluster. Ojo: si en producción los clusters compartieran CA de clientes, el mismo DN tendría permisos en todos los clusters donde exista esa ACL.
4. **Un cluster recién creado también arranca con foto.** El Watcher de `cdr` emitió `STATE_OBSERVED` de su contrato en lugar de `VERSION_REGISTERED`, aunque su `_schemas` no estaba compactado. Es el precio de D-48: el Watcher no puede saber si un log está compactado. Se acepta: en la práctica, un Watcher se despliega sobre SRs que ya tienen historia.
5. **El `sed` de macOS (BSD) no admite `\b`.** La primera versión del generador dejó `bss` sin sustituir en `namespace:` y `strimzi.io/cluster:`. El script lo detectó (comprueba que no queden referencias) y se cambió a `perl -pe`.

### H-01: el arranque en caliente también es incorrecto sobre un `_schemas` compactado — **resuelto en la v0.3 (§6f)**

Apareció sin buscarlo. Al restaurar la configuración tras el escenario (e), `min.compaction.lag.ms` dejó de proteger los records, y el cleaner compactó segmentos cerrados con muchos duplicados de la clave de ping. El Watcher principal de `bss` estaba **parado con checkpoint 34**.

| `_schemas` (ping) | 31 FULL | 32 FORWARD | … 34 = checkpoint … | 37 FULL | 38 FORWARD | 39 FULL | 40 FORWARD |
|---|---|---|---|---|---|---|---|
| Tras la compactación | ✗ | ✗ | | ✗ | ✗ | ✓ | ✓ |
| Hecho publicado al volver | (ya publicado) | (ya publicado) | | — | — | `null → FULL` | `FULL → FORWARD` |

**Dos fallos, no uno:**
1. **Transiciones perdidas** (37 y 38): el riesgo previsto en el aprendizaje 7 del escenario (d).
2. **`from` incorrecto en un record que sí sobrevive.** El 39 dice `null → FULL` y debería decir `FORWARD → FULL`. El Watcher reconstruye el estado *hasta el checkpoint* leyendo `_schemas`, pero 31 y 32 también desaparecieron, porque había versiones más nuevas de su clave **después** del checkpoint. **Con `_schemas` compactado no se puede reconstruir fielmente el estado en el punto del checkpoint.**

**Propuesta (implementada en la v0.3, §6f):**
- **Sembrar el estado desde el topic de hechos**, no desde `_schemas`: última foto más transiciones posteriores, por clave. El topic de hechos no se compacta (D-36), así que es la fuente fiable del estado "en el checkpoint". Corrige el fallo 2.
- **Detectar huecos:** si faltan offsets entre el checkpoint y el fin del catch-up, algo se ha compactado y pueden faltar transiciones. Entonces, al terminar el catch-up, emitir una **foto de resincronización** de las claves afectadas, o de todas si no se pueden identificar, y opcionalmente un hecho `SOURCE_GAP_DETECTED`. Falsos positivos: los `NOOP` también dejan huecos, pero solo cuando pasa `delete.retention.ms` (24 h por defecto). Hace que el fallo 1 sea al menos visible.
- **Prevención:** `min.compaction.lag.ms` en `_schemas` (D-51). Con él activo, este caso no se habría producido.

---

## 6f. Watcher v0.3: estado sembrado desde los hechos y detección de huecos (H-01)

### Comandos

```bash
make watcher-build                       # 21 tests
make contract-register C=bss             # contrato v3 (y C=cdr)
./scenarios/07-warm-compaction.sh        # H-01 provocado: cambios + compactación con el Watcher de bss PARADO
make watcher-run                         # al arrancar: SOURCE_GAP_DETECTED + transiciones con el 'from' correcto
```

### Cómo arranca ahora el Watcher

| Checkpoint | Estado inicial | Records ≤ checkpoint | Al terminar el catch-up | Records > checkpoint |
|---|---|---|---|---|
| Ninguno (frío) | vacío | reconstruyen el estado desde `_schemas` | foto `STATE_OBSERVED` | transiciones |
| Transición | **sembrado con los hechos publicados** | **se ignoran** | — | transiciones; antes de cada hueco, `SOURCE_GAP_DETECTED` |
| Foto (quizá a medias) | sembrado con los hechos publicados | reconstruyen una **proyección aparte** | se publican los hechos de la foto que falten y se siembran | igual que arriba |

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-59 | **En caliente, el estado se siembra con los hechos ya publicados** (`SchemasProjection.seed`, la inversa de `apply`) y los records de `_schemas` hasta el checkpoint se ignoran | El topic de hechos no se compacta (D-36). `_schemas` sí, y con él desaparecen records *anteriores* al checkpoint en cuanto hay versiones más nuevas de su clave *después* (fallo 2 de H-01). Un test comprueba que sembrar con los hechos de un log da el mismo estado que aplicar el log |
| D-60 | **Hecho `SOURCE_GAP_DETECTED`** (`firstMissingOffset`, `lastMissingOffset`), clave `<cluster>/_global`, publicado **justo antes** del record que sigue al hueco, con `sourcePosition` = último offset que falta | Hace visible la pérdida de transiciones intermedias (fallo 1). Al publicarse en orden, el checkpoint por máximo sigue siendo válido y un reinicio no lo repite. Falso positivo conocido: los `NOOP` eliminados (pasado `delete.retention.ms`) también dejan huecos |
| D-61 | **Semántica tras un hueco: "cambio neto respecto a lo publicado".** El `from` de una transición es siempre el último valor que vieron los consumidores | Es lo que necesita un consumidor para mantener su estado. Un record superviviente que coincide con lo publicado no genera hecho (46 en el escenario 07) |
| D-62 | **Contrato v3:** símbolo `SOURCE_GAP_DETECTED` y ranura `sourceGap: [null, SourceGap]`. Registrado en `bss` (versión 3, id 13) y en `cdr` (versión 2, id 3) | Misma regla de evolución que D-49; el SR lo da por compatible en los dos clusters |
| D-63 | **La lógica pasa a una clase pura `Pipeline`**; `Main` solo lee de Kafka y publica | Los casos difíciles (H-01, foto a medias) se prueban con volcados reales sin levantar nada. Con ello se cubre el pendiente "caída a mitad de foto" de D-50 |
| D-64 | `scenarios/04-forced-compaction.sh` **cuenta con kcat desde el Mac** (~1 s por recuento, antes ~8 s) y la segunda pasada espera como máximo 45 s | En el escenario 07, la segunda pasada no tenía nada que compactar y el script tardó más de 10 minutos en rendirse |

### Resultado

| Comprobación | Resultado |
|---|---|
| `make watcher-build` | ✅ 21 tests. Los 5 de `PipelineTest`: equivalencia siembra/log, **H-01 con el volcado real**, referencia del fallo de la v0.2, foto en frío y foto a medias completada sin duplicados |
| Arranque en caliente sobre la historia real (`bss` checkpoint 42, `cdr` checkpoint 5) | ✅ Sembrados con 34 y 3 hechos (en `cdr`, partiendo de una foto). El `CONFIG` que repite `FORWARD_TRANSITIVE` (43 en `bss`, 6 en `cdr`) no genera hecho: el estado sembrado ya lo conocía |
| **H-01 provocado** (`07-warm-compaction.sh`, Watcher parado con checkpoint 44) | ✅ Ver la tabla siguiente |

| `_schemas` (ping) | 40 FORWARD (publicado) | ← checkpoint 44 → | 45 FULL | 46 FORWARD | 47 FULL | 48 FORWARD |
|---|---|---|---|---|---|---|
| Tras compactar | ✗ | | ✗ | ✓ | ✓ | ✓ |
| **v0.3 publica** | | | `SOURCE_GAP_DETECTED 45–45` | nada (igual a lo publicado) | `FORWARD → FULL` ✅ | `FULL → FORWARD` ✅ |
| La v0.2 habría publicado | | | — | `null → FORWARD` ❌ | `FORWARD → FULL` | `FULL → FORWARD` |

### Aprendizajes

1. **La fuente de verdad del Watcher en caliente es su propia salida, no `_schemas`.** `_schemas` solo garantiza el último valor por clave; la historia y el estado "en el checkpoint" solo están en el topic de hechos. Es el mismo principio del *event sourcing*: el log que no se compacta es el que manda.
2. **Un hueco no indica qué claves se han visto afectadas.** Un record compactado tiene siempre un sucesor con la misma clave, pero un tombstone eliminado no lo tiene. Por eso la v0.3 publica el hueco y no intenta adivinar qué claves resincronizar.
3. **Límite que queda:** si el Watcher está parado más que `delete.retention.ms` (24 h por defecto) y hubo un **hard delete**, el tombstone puede desaparecer sin sucesor. El hecho de hueco lo avisa, pero la versión seguirá viva en el estado sembrado. Solo se resolvería consultando la API REST del SR. La prevención sigue siendo `min.compaction.lag.ms` (D-51).

---

## 6g. Fase 5: upgrade de Kafka 3.9.0 → 4.0.0 con los Watchers en marcha

### Procedimiento

```bash
# 0) Descarga previa de la imagen en la VM (D-65): ~4 min a ritmo de Docker Hub/quay
colima ssh --profile strimzi-lab -- sudo ctr -n k8s.io images pull quay.io/strimzi/kafka:0.47.0-kafka-4.0.0

# 1) Instrumentación (cada uno en su terminal o en segundo plano)
make watcher-run C=bss ; make watcher-run C=cdr
./scripts/sr-probe.sh http://localhost:32181 bss.lab.upgrade.v1-value     # escritura en el SR cada 2 s
./scripts/sr-probe.sh http://localhost:32281 cdr.lab.upgrade.v1-value

# 2) bss en dos pasos (D-66): editar infra/clusters/bss/kafka.yaml y aplicar cada vez
#    paso 1: version: 4.0.0 (metadataVersion 3.9-IV0)  -> rolling restart
make cluster C=bss & ./scripts/watch-roll.sh bss 4.0.0 3.9-IV0
#    paso 2: metadataVersion: 4.0-IV3                   -> sin reinicio, IRREVERSIBLE
make cluster C=bss & ./scripts/watch-roll.sh bss 4.0.0 4.0-IV3

# 3) cdr en un solo cambio (D-67): version 4.0.0 + metadataVersion 4.0-IV3
make cluster C=cdr & ./scripts/watch-roll.sh cdr 4.0.0 4.0-IV3

# 4) Toolbox a 4.0 (D-69) y comprobación
make cluster-toolbox C=bss ; make cluster-toolbox C=cdr
./scripts/check-facts.sh bss 50 ; ./scripts/check-facts.sh cdr 7     # offsets de antes del upgrade
```

Scripts nuevos: `scripts/sr-probe.sh` (sonda de escritura), `scripts/watch-roll.sh` (registra cada cambio del pod y del recurso `Kafka` hasta que se alcanza la versión) y `scripts/check-facts.sh` (cruza `_schemas` con el topic de hechos).

### Decisiones de esta fase

| # | Decisión | Motivo |
|---|---|---|
| D-65 | **Descargar la imagen nueva antes del upgrade** | Con un solo broker, el rolling restart deja el cluster sin servicio: si además hay que descargar la imagen (4 min 08 s), la caída se multiplica. En producción, con varios brokers, el rolling evita la caída, pero la descarga previa sigue acortando cada reinicio |
| D-66 | **`bss` en dos pasos:** primero `version`, después `metadataVersion` | Es el procedimiento recomendado. Entre los dos pasos se puede volver a 3.9.0. Strimzi marca ese estado con una condición `Warning` (`KafkaMetadataVersion: … upgrade is incomplete`), sin dejar de estar `Ready` |
| D-67 | **`cdr` en un solo cambio** | Para comparar. Strimzi lo secuencia solo (rolling y, un segundo después, metadata) y el resultado es el mismo, pero sin ventana de vuelta atrás. En producción, mejor D-66 |
| D-68 | **Instrumentar el upgrade:** sonda de escritura en el SR, registro del rolling y cruce `_schemas` ↔ hechos | Permite medir el impacto (cuánto tiempo, qué falla) en lugar de solo comprobar que termina bien |
| D-69 | **Toolbox con la imagen de 4.0.0** | Con las herramientas de 3.9, `kafka-features.sh` muestra `UNKNOWN 25` para `metadata.version`: no conocen `4.0-IV3`. Las herramientas de administración deben ir a la par del broker |
| D-70 | **El Watcher se queda con kafka-clients 3.9.0** | Primero se actualizan los brokers y después los clientes. Los clientes 3.9 funcionan con brokers 4.0 (verificado) |
| D-71 | **Las *features* nuevas no se activan por ahora** (`group.version`, `transaction.version`, `eligible.leader.replicas.version` siguen a 0) | Activar el nuevo protocolo de consumidores (KIP-848) es una decisión aparte, con sus propias pruebas. Ver aprendizaje 6 |

### Resultado

| Comprobación | `bss` (dos pasos) | `cdr` (un cambio) |
|---|---|---|
| Rolling restart: pod borrado → nuevo pod listo | 28 s | 28 s |
| Paso de `metadataVersion` | 2 s, **sin reinicio** (mismo `uid` de pod), 0 fallos en la sonda | 1 s después del rolling, automático |
| **Escritura en el SR no disponible** | **~59 s** (22:30:52 → 22:31:51) y otro corte de ~4 s (`50004`) a las 22:32:06 | **~59 s** (22:42:56 → 22:43:55), con un `50004` y un timeout del cliente |
| Peticiones fallidas en la sonda | 25 de 409 | 21 de 407 |
| Watchers | Siguen corriendo: solo avisos de reconexión, ningún error, sin reiniciar | Igual (5 avisos) |
| `check-facts` | 409 records nuevos: 385 con hecho y 24 `NOOP`. **0 huecos** | 407 records: 387 con hecho, 19 `NOOP` y 1 `CONFIG` que repite el estado. **0 huecos** |
| Estado final | `kafkaVersion 4.0.0`, `metadata.version 4.0-IV3`, sin avisos | Igual |

### Aprendizajes (verificados)

1. **Para el SR, la caída dura el doble que la del broker.** Con el broker fuera 28 s, el SR no aceptó escrituras durante ~59 s: necesita ~30 s más para reconectar su productor y su lector. Después hubo un segundo corte breve (`50004`), probablemente porque el grupo del SR volvió a elegir líder (su coordinador vive en el broker). Un upgrade con un solo broker por cluster corta el registro de esquemas cerca de un minuto.
2. **Escrituras fantasma: un error del SR no significa que el cambio no se haya aplicado.**
   - `bss` 59 y `cdr` 368: la petición recibió `500 / 50001`, pero el record está en `_schemas`. El broker aceptó la escritura justo antes de apagarse y el SR no pudo leerla de vuelta en su espera de ~0,5 s.
   - `cdr` 388: el cliente abandonó la petición (curl, 5 s) y **el SR la aplicó 4 s después**.

   El Watcher refleja siempre lo que de verdad hay en el log. En `cdr` sabía que el valor vigente era `FULL`, mientras el cliente creía que era `FORWARD`. **Consecuencia para `docs/03`:** el pipeline "bajar a BACKWARD → registrar → restaurar FORWARD" no puede fiarse de las respuestas del SR. Se ha añadido como requisito en `docs/03` §11.
3. **Cada petición fallida deja un `NOOP` en `_schemas`.** Antes de escribir, el SR escribe un `NOOP` para sincronizar su lector con el log y espera a leerlo. En las caídas: 23 `NOOP` en `bss` y 19 en `cdr`, uno cada ~2,5 s.
4. **Los clientes Kafka 3.9 del Watcher atraviesan el upgrade sin intervención.** El aviso que se repite (`Connection … terminated during authentication`) aparece porque lima sigue aceptando conexiones TCP en `127.0.0.1:32101` mientras no hay broker detrás, y las cierra en mitad del handshake TLS. Con el `send().get()` síncrono (D-43), el `delivery.timeout.ms` por defecto (120 s) cubrió la caída sin que el Watcher se detuviera.
5. **El paso de `metadataVersion` no reinicia nada:** Strimzi lo aplica con la Admin API (`UpdateFeatures`) en ~2 s.
6. **Subir `metadataVersion` no activa las *features* nuevas.** Tras el upgrade, `group.version`, `transaction.version` y `eligible.leader.replicas.version` siguen en `finalized=0`. **El nuevo protocolo de consumidores de Kafka 4.0 (KIP-848) no está activo en un cluster actualizado**, aunque sí en uno creado directamente en 4.0. En un upgrade real hay que decidir explícitamente si se activa (`kafka-features.sh upgrade --feature group.version=1`) y cuándo.
7. **`kafka-groups.sh` (nuevo en 4.0) muestra el tipo y el protocolo de cada grupo.** Resuelve el aprendizaje 6 de la Fase 2: el grupo del SR es `Classic / sr`.

---

## 6h. Fase 6: assessments (primer tramo: el clasificador) y hallazgo H-02

### Qué se ha hecho

El primer tramo de la capa de evaluaciones (`docs/04` §7, familia `assessments`) es una **función pura**: dado un esquema candidato y los esquemas existentes, dice si el cambio es `FULL`, `BACKWARD_ONLY`, `FORWARD_ONLY` o `BREAKING`, y por qué. No necesita Kafka, el SR ni el lab: se probó sin levantar nada.

```bash
make watcher-build     # 38 tests: 21 del Watcher + 14 del clasificador + 3 sobre esquemas reales del volcado
```

| Fichero (`watcher/src/…/lab/assessor/`) | Contenido |
|---|---|
| `ChangeClass` | `FULL`, `BACKWARD_ONLY`, `FORWARD_ONLY`, `BREAKING`, con la definición de cada dirección |
| `CompatibilityClassifier` | `classify(candidato, existentes)`: usa `SchemaCompatibility` de Avro en las dos direcciones frente a **todos** los esquemas que se le pasan |
| `Classification` | clase, resultado por dirección, motivos (versión, tipo de incompatibilidad y ruta dentro del esquema) y versiones comparadas |

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-72 | **El clasificador vive en el mismo módulo Maven que el Watcher** (paquete `lab.assessor`) | Hasta que exista un segundo proceso no compensa un POM padre. Cuando el motor tenga su propio `main`, se separa en módulos |
| D-73 | **Dirección según Confluent/Avro:** *backward* = el esquema nuevo lee lo escrito con el anterior; *forward* = el anterior lee lo escrito con el nuevo. La clase sale de las dos | Es la definición que el usuario corrigió en la sesión 2 y la que usa el SR. Está en el Javadoc de `ChangeClass` |
| D-74 | **El clasificador compara contra una lista de esquemas, no contra "la anterior"** | El llamador elige: solo la anterior, todas las vivas o las posteriores al suelo. Con `FORWARD` no transitivo el SR solo mira la última versión; comparar con todas detecta lo que él no ve (`docs/01` §3.1) |

### Resultado

| Comprobación | Resultado |
|---|---|
| Casos de Avro verificados en sesiones anteriores | ✅ Campo con default → `FULL`. Campo sin default → `FORWARD_ONLY`. Quitar campo sin default → `BACKWARD_ONLY`. Quitar campo con default → `FULL`. `string → [null,string]` → `BACKWARD_ONLY`. `int → long` → `BACKWARD_ONLY`. `string → int` → `BREAKING`. Símbolo nuevo de enum: `BACKWARD_ONLY` sin default, `FULL` con default de enum. Cambiar solo un default → `FULL` |
| Esquemas reales del SR (`accountcreated` v1 `{id, legacyChannel}` → v2 `{id}`) | ✅ `BACKWARD_ONLY`: es el cambio que el escenario 01 solo pudo registrar bajando a `BACKWARD` |
| `bss.lab.transitive` (escenario 03): v3 frente a la anterior | `FULL` |
| `bss.lab.transitive`: v3 frente a **todas** las vivas | ✅ `BACKWARD_ONLY`: v1 no puede leer a v3. Es lo que `FORWARD_TRANSITIVE` debería haber impedido |
| `bss.lab.transitive`: v3 frente a las vivas **con v1 soft-deleted** | ✅ `FULL`: reproduce con un cálculo la evasión que se vio en el lab (§6d). Un assessment puede señalarla |

### H-02: la huella y `canonicalSchema` no sirven para decidir compatibilidad

**Hallazgo (verificado con Avro 1.11.5).** `Fingerprints` calcula tanto `canonicalSchema` como la huella con la *Parsing Canonical Form*, y esa forma **elimina los `default`** (también `doc`, `aliases` y `logicalType`, entre otros). La compatibilidad depende de los defaults:

| | Forma canónica | Un lector con ese esquema lee al escritor `{id}` |
|---|---|---|
| v1 `s` con `default "retail"` | `…{"name":"s","type":"string"}…` | ✅ compatible |
| v2 `s` con `default "business"` | idéntica a v1 | ✅ compatible |
| v3 `s` **sin** default | **idéntica a v1** | ❌ incompatible |

Consecuencias:
1. **`VersionRegistered.canonicalSchema` no permite clasificar un cambio ni recalcular un assessment.** Contradice lo que dice el propio contrato ("el hecho debe poder reprocesarse aunque la versión se borre del SR").
2. **`fingerprint` no distingue esquemas que solo difieren en defaults.** Dos clusters con el "mismo" esquema según la huella pueden tener comportamientos de compatibilidad distintos. Afecta a D-46, a `docs/04` §3 y a la comparación entre clusters de §6e.
3. **`STATE_OBSERVED` (D-48) tampoco lleva el esquema**, solo la huella: un arranque en frío no deja al motor de evaluación una base desde la que calcular.

**Estado:** **resuelto en el contrato v4 (§6i).**

---

## 6i. Contrato v4: hechos autosuficientes (resuelve H-02)

### Comandos

```bash
make watcher-build                    # 47 tests
make contract-register C=bss          # contrato v4 en bss (y C=cdr)
./scenarios/08-contract-v4.sh         # casos de clasificación en vivo, con los Watchers corriendo
make watcher-classify C=bss           # clasifica cada versión usando SOLO los hechos (no consulta el SR)
```

### Cambios del contrato (v4, aditivo, registrado bajo `FORWARD_TRANSITIVE`)

| Dónde | Campo nuevo | Contenido |
|---|---|---|
| `VersionRegistered` | `schemaText` `[null,string]` | Texto completo del esquema tal como lo guarda el SR, con defaults |
| `VersionRegistered` | `contentFingerprint` `[null,string]` | SHA-256 del esquema completo tal como lo serializa Avro (`Schema.toString()`) |
| `ObservedVersion` (foto `STATE_OBSERVED`) | `schemaText`, `contentFingerprint` | Lo mismo, para que una foto en frío baste para clasificar |

`fingerprint` y `canonicalSchema` se quedan como están, con la documentación corregida: son **estructurales** (sin defaults) y no sirven para decidir compatibilidad.

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-75 | **Los hechos llevan el texto completo del esquema** (`schemaText`), en el hecho y en la foto | El motor de evaluación debe poder trabajar solo con los hechos: no depende de que el SR esté disponible, y los esquemas con hard delete (que el SR ya no devuelve) siguen siendo recalculables. Es lo que exige `docs/04` §1 ("las evaluaciones se pueden recalcular") |
| D-76 | **`contentFingerprint` = SHA-256 de `Schema.toString()`**; `fingerprint` se queda estructural | Dos esquemas con la misma huella de contenido son el mismo contrato, también entre clusters. No depende del formato ni del orden de atributos del texto original. Es **más estricta** que la estructural: un cambio de `doc` ya la cambia (a revisar si molesta) |
| D-77 | **Sin migración de los hechos antiguos.** En el lab se recrearon los topics de hechos y se regeneraron con un arranque en frío | Los hechos de la v0.3 no llevan texto y no se pueden completar. Un Watcher v0.4 sobre ellos arranca en caliente sin problemas (se siembran sin texto), pero esas versiones no se pueden clasificar hasta que una foto las incluya. Pendiente: modo de foto a demanda para rellenar (§9) |
| D-78 | **Modo `classify` (solo lectura)** que lee el topic de hechos y clasifica con el texto de los hechos | Prueba de extremo a extremo de D-75 y embrión del motor. Vive en `lab.avrowatcher` para acceder a `FactsReader`; el motor lo sustituirá |
| D-79 | **Watcher v0.4.0** | Cambia el contenido de los hechos que publica |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 47. Nuevos: `FingerprintsTest` (5) y `FactsAreSelfSufficientTest` (4), con el volcado real |
| **H-02 reproducido en un test** | ✅ v1 (default), v2 (otro default) y v3 (sin default): misma `fingerprint` y `canonicalSchema`, distinta `contentFingerprint` |
| La huella de contenido no depende del formato | ✅ Mismo esquema con otro orden de atributos y espacios: misma huella |
| Registro del contrato v4 | ✅ `bss` v4 (id 14) y `cdr` v3 (id 4), compatibles con todas las versiones anteriores |
| **Arranque en caliente del Watcher v0.4 sobre hechos de la v0.3** | ✅ Sembrado con 425 y 391 hechos sin texto, sin errores. Los hechos nuevos ya llevan texto |
| Escenario 08, **ventana de excepción** (`bss.sales.order`) | ✅ Offsets 467–469: `FORWARD → BACKWARD`, v3, `BACKWARD → FORWARD`. v3 con `FORWARD` da 409 |
| `classify` con el historial mixto | ✅ `order` v3: **`BACKWARD_ONLY`** (el cambio que justifica el proyecto), con los motivos (`legacyCode` sin default en v1 y v2). Las versiones sin texto se omiten y se cuentan (14 y 2) |
| `classify`: evasión por soft delete (`bss.sales.invoice`) | ✅ v3: `FULL` frente a las vivas y **`BACKWARD_ONLY` frente a todas**, con la marca de que difieren por una versión borrada |
| **H-02 entre clusters** (`shared.region`, solo cambia el default: `EU` / `ES`) | ✅ Misma `fingerprint` (`5f3343…`) y distinta `contentFingerprint` (`4bd0f3…` / `1d71e0…`) |
| **Arranque en frío v0.4** sobre topics de hechos vacíos | ✅ 13 fotos en `bss` y 4 en `cdr`. `classify` clasifica **21 y 5 versiones, ninguna sin texto** |
| Reinicio tras la foto | ✅ Checkpoint en la foto (13 y 4 hechos), 0 hechos publicados |

### Aprendizajes

1. **Evolucionar un contrato requiere que los hechos antiguos sigan siendo legibles.** El Watcher v0.4 lee los hechos de la v0.3 con el esquema nuevo sin intervención. Es lo que garantiza `FORWARD_TRANSITIVE` + solo añadir campos `[null, X]` con default (D-49, D-62).
2. **Una foto no recupera la historia de los hard deletes.** En el arranque en frío, `accountcreated` v2 sale como `FULL`, pero solo porque su predecesora (v1, hard delete) ya no existe: el cambio real fue `BACKWARD_ONLY`. El clasificador devuelve `FULL` cuando no tiene nada con lo que comparar, y eso engaña. **El motor debe distinguir "sin base de comparación"** (`comparedWith` vacío) de `FULL` y no emitir una evaluación como si lo fuera.
3. **Las versiones con soft delete sí conservan el texto en la foto** (el SR las guarda). Por eso la evasión de `FORWARD_TRANSITIVE` sigue detectándose tras un arranque en frío.
4. **El `doc` entra en `contentFingerprint`.** Un cambio de documentación crea otra huella de contenido, aunque la compatibilidad no cambie. Es la contrapartida de D-76; si resulta ruidoso, se puede excluir `doc` más adelante con otro campo.
5. **Subir el contrato cuesta poco:** `lab-up` tardó 25 s, el registro es inmediato y los dos clusters siguieron `Ready` tras reiniciar la VM con los datos íntegros.

## 6j. Motor de evaluación (`assessments`): contrato, reglas y proceso propio

### Comandos

```bash
make cluster-users cluster-topics C=bss   # KafkaUser avro-assessor + topic bss.platform.assessments.v1 (idem C=cdr)
make cluster-certs C=bss                  # certificados de avro-watcher y avro-assessor
make contract-register C=bss              # registra schemafacts y assessments (FORWARD_TRANSITIVE)
make assessor-run C=bss                   # lote idempotente: publica en assessments lo que falte
./scenarios/09-assessments-live.sh        # reglas en vivo (Watcher en segundo plano) y después make assessor-run
```

### Qué se ha construido

| Pieza | Dónde | Notas |
|---|---|---|
| Contrato `SchemaAssessment` v1 | `contract/avro/assessments.avsc` | Sobre con ranuras: `schemaChangeClassified` y `policyViolation`. Registrado en `bss` (id 22) y `cdr` (id 6) con `FORWARD_TRANSITIVE` |
| Motor (función pura) | `lab.assessor.AssessmentEngine` | `onFact(hecho, ahora) → evaluaciones`. Sin E/S, como `Pipeline`. Estado reconstruido **solo** con los hechos |
| Proceso | `lab.avrowatcher.AssessCommand` (modo `assess`) | Lee todos los hechos, los pasa por el motor y publica solo lo que no esté ya |
| Identidad | `KafkaUser avro-assessor` | Lee `schemafacts`; lee y escribe `assessments`. No toca `_schemas` |
| Topic | `<c>.platform.assessments.v1` | 3 particiones, clave `SubjectRef`, retención infinita |

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-80 | **Proceso y usuario propios** (`avro-assessor`), distintos del Watcher | Una identidad por aplicación (D-27): el Watcher lee `_schemas`, el motor no puede; el motor escribe evaluaciones, el Watcher no |
| D-81 | **Idempotencia por `eventId`, no por offsets.** Antes de publicar lee `assessments` y omite lo ya publicado. `rulesetVersion` forma parte del id | Relanzar no duplica; cambiar las reglas genera ids nuevos y recalcula todo, como exige `docs/04` §1. Mismo principio que los hechos (D-43, D-59) |
| D-82 | **Primero un lote, no un demonio** | Suficiente para validar el contrato y las reglas. El modo en vivo llegó después (§6k) |
| D-83 | **`NO_BASELINE` y `UNKNOWN` son clases explícitas** de `ChangeClassification`; `FULL` solo si hubo algo con lo que comparar | Corrige el hallazgo de §6i (aprendizaje 2): una primera versión no es `FULL`. `UNKNOWN` = había base pero no se pudo leer; `skippedVersions` dice cuáles |
| D-84 | **Tres comparaciones por versión:** `vsPrevious` (última viva: lo que mira el SR con compatibilidad no transitiva), `vsLive` y `vsAll` (con las soft-deleted) | Que `vsLive` y `vsAll` difieran es la huella de la evasión por soft delete (§6d). `reasons` lleva versión y ruta dentro del esquema |
| D-85 | **Reglas del ruleset 1:** `UNANNOUNCED_BACKWARD_CHANGE` (WARNING, `vsLive` = BACKWARD_ONLY), `BREAKING_CHANGE` (CRITICAL), `SOFT_DELETE_BYPASS` (CRITICAL, pasa FORWARD frente a las vivas pero no frente a todas) y `COMPAT_DRIFT` (la compatibilidad efectiva deja de ser `FORWARD*`/`FULL*`; WARNING, CRITICAL si es `NONE`) | Salen de lo que descubrió el laboratorio. `ruleId` es un string abierto: añadir reglas no cambia el contrato |
| D-86 | **De una foto (`STATE_OBSERVED`) se clasifica pero no se denuncia**, salvo `COMPAT_DRIFT`. `fromSnapshot = true` | La foto no dice cuándo ni cómo se registró cada versión: denunciarlas sería inventar historia (§6i, aprendizaje 2) |
| D-87 | **Los hechos se ordenan por `occurredAt`** (sort estable) antes de evaluarlos | Se leen partición a partición y la compatibilidad global afecta a todos los subjects. Dentro de cada partición se conserva el orden, que es el que importa por contrato. Limitación: relojes distintos entre fuentes |
| D-88 | **`UNANNOUNCED_BACKWARD_CHANGE` hoy salta con toda versión `BACKWARD_ONLY`**, porque aún no existe la capa de rollouts | Cuando exista (`docs/03`), se cruzará con el rollout acordado y solo saltará si no hay uno. El nombre ya expresa la intención |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 53. Nuevos: `AssessmentEngineTest` (6) con el volcado real: primera versión `NO_BASELINE`, v3 de la ventana (`FULL` vs vivas, `BACKWARD_ONLY` vs todas), `SOFT_DELETE_BYPASS`, `COMPAT_DRIFT`, mismos `eventId` al reproducir y marca `fromSnapshot` |
| Contrato registrado | ✅ `bss` id 22, `cdr` id 6, `FORWARD_TRANSITIVE` |
| `assess` sobre las fotos en frío | ✅ `bss`: 21 clasificaciones; `cdr`: 5. Primeras versiones `NO_BASELINE`, no `FULL` |
| **Idempotencia** | ✅ Segunda pasada: 0 publicadas, 21 ya existían (después 35). Offsets finales de `assessments`: 4 + 12 + 19 = 35 |
| Escenario 09, **ventana BACKWARD** (`bss.sales.payment`) | ✅ v3: `BACKWARD_ONLY`, con `COMPAT_DRIFT` al abrir la ventana y `UNANNOUNCED_BACKWARD_CHANGE` al registrar |
| Escenario 09, **evasión por soft delete** (`bss.sales.refund`) | ✅ v3: `FULL` vs vivas, `BACKWARD_ONLY` vs todas → `SOFT_DELETE_BYPASS` CRITICAL |
| Escenario 09, **`NONE` + cambio incompatible** (`bss.sales.chargeback`) | ✅ `COMPAT_DRIFT` CRITICAL y `BREAKING_CHANGE` CRITICAL |
| Total del escenario | ✅ 14 evaluaciones nuevas: 9 clasificaciones y 5 violaciones |

### Aprendizajes

1. **El motor solo ve violaciones si ve las transiciones.** `bss.sales.order` v3 (la ventana de §6i) se clasifica `BACKWARD_ONLY`, pero sin `UNANNOUNCED_BACKWARD_CHANGE`: sus hechos son una foto (D-86). Es el coste de la compactación de `_schemas` (§6d); refuerza la recomendación de `min.compaction.lag.ms`.
2. **Cerrar la ventana no genera evaluación.** `BACKWARD → FORWARD` es conforme a la política, así que no es una violación. Para medir *cuánto duró* la ventana hace falta un evento propio (candidato: `COMPAT_WINDOW_CLOSED`, o resolverlo en la capa de rollouts).
3. **Los tres cortes (`vsPrevious`/`vsLive`/`vsAll`) caben en un solo evento** y bastan para las dos reglas de política más importantes sin lógica extra.
4. **El motor no necesita el Schema Registry para nada** más que el contrato propio: toda la información sale de los hechos (D-75 confirmado).

### P-05: VS Code (`redhat.java`) pisa `watcher/target/classes` con ECJ

**Síntoma:** `mvn package` compila con `javac` pero los tests fallan con `Unresolved compilation problems: Classification cannot be resolved to a type`, y no se genera el jar. **Causa:** el servidor de lenguaje de Java de VS Code compila a la vez en el mismo `target/classes` con el compilador de Eclipse, que no ve bien las fuentes generadas, y deja clases a medias. **Solución:** compilar en una copia fuera del workspace (`rsync` de `contract/` y `watcher/` sin `target`) y copiar el jar, o cerrar VS Code / pausar su compilación automática mientras se hace `make watcher-build`.

---

## 6k. Motor de evaluación en vivo

### Comandos

```bash
make assessor-live C=bss        # se pone al día y sigue los hechos (Ctrl+C para parar)
./scenarios/10-assessor-live.sh # Watcher + motor en vivo, un cambio nuevo y medida de latencia
```

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-89 | **Modo `assess-live`:** arranque idéntico al lote (lee todos los hechos, los ordena por momento y deduplica por `eventId`) y después `poll` continuo sobre el topic de hechos, en orden de llegada | Reutiliza D-81 y D-87: un reinicio no puede publicar duplicados ni cambiar resultados. El orden por `occurredAt` solo hace falta en la puesta al día |
| D-90 | **El conjunto de `eventId` publicados vive en memoria** y se llena al arrancar leyendo `assessments` entero | Simple y correcto en el lab. En producción habría que leer solo la cola o usar una vista compactada (mismo pendiente que el checkpoint del Watcher, D-38) |
| D-91 | **Parada limpia con `wakeup()`** en un shutdown hook; publicación síncrona (como D-43) | Nada queda a medias al pararlo con Ctrl+C ni se reordena la publicación |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 53 (el modo en vivo es E/S; la lógica sigue en el motor puro) |
| Puesta al día con todo ya evaluado | ✅ 31 hechos, 0 publicadas, 35 ya existían |
| **Cambio en vivo** (`bss.sales.credit`, ventana BACKWARD) | ✅ 4 evaluaciones (`NO_BASELINE`, `COMPAT_DRIFT`, `BACKWARD_ONLY`, `UNANNOUNCED_BACKWARD_CHANGE`) visibles **~1 s después** del registro en el SR, con Watcher y motor corriendo a la vez |
| Reinicio del motor | ✅ Puesta al día con 0 publicadas; las 39 evaluaciones existentes se reconocen por `eventId` |

### Aprendizajes

1. **La cadena SR → `_schemas` → Watcher → `schemafacts` → motor → `assessments` tarda ~1 s** en el lab, sin ajustar nada. Suficiente para notificar antes de que el productor despliegue.
2. **Al ser derivado, el motor es desechable:** se puede parar, borrar su topic y volver a arrancar; recalcula lo mismo con los mismos ids.

---

## 6l. Reglas que faltan: subject sin compatibilidad propia y cierre de ventana (contrato `assessments` v2)

### Comandos

```bash
make contract-register C=bss    # assessments v2 (id 33 en bss, id 7 en cdr)
make assessor-run C=bss         # relanzar RELLENA con las reglas nuevas el historial ya evaluado
```

### Cambios del contrato (v2, aditivo, `FORWARD_TRANSITIVE`)

Copia de la v1 en `contract/history/assessments.v1-value.1.avsc`. Nuevo símbolo `COMPAT_WINDOW_CLOSED` en `AssessmentType` (el enum tiene default) y nueva ranura `compatWindowClosed` `[null, CompatWindowClosed]` con default null: `openedAt`, `closedAt`, `durationMs`, `compatibility`, `versionsRegistered[]`, `openedByEventId`. El SR confirmó la compatibilidad con la v1 antes de registrar.

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-92 | **Añadir una regla no cambia `rulesetVersion`.** Los ids llevan el `ruleId`, así que relanzar el motor publica solo la regla nueva sobre el historial. `rulesetVersion` sube cuando cambia la *semántica* de una regla existente | Se rellena el pasado sin duplicar ni tocar lo publicado. Si subiera con cada regla, cada una duplicaría todo el topic |
| D-93 | **`SUBJECT_WITHOUT_EXPLICIT_COMPAT`** (WARNING): versión registrada (no de foto) en un subject sin `CONFIG` propio. `details.effective` dice qué se aplica | Es la política de `docs/01`: cada subject lleva su compatibilidad explícita; depender de la global o del default del SR (`BACKWARD`) es lo que abre la puerta a cambios no deseados |
| D-94 | **`COMPAT_WINDOW_CLOSED` no es una violación**: es un evento propio con duración y versiones registradas dentro. La ventana se abre cuando la compatibilidad **del subject** sale de `FORWARD*`/`FULL*` y se cierra al volver | Es el dato que necesita la coordinación (`docs/03`): cuánto duró la excepción y qué cambió en ella. Un cambio de la compatibilidad global no abre ventanas (solo `COMPAT_DRIFT`) |
| D-95 | **`SUBJECT_FLOOR_CHANGED`, `UNKNOWN_REGISTRATION_ORIGIN` y `PREMATURE_SCHEMA_USE` se aplazan** | Necesitan lo que la fase 1 aún no tiene: el suelo real depende de qué schema ids siguen en el wire (`SCHEMA_ID_RETIRED`, topicfacts) o de los rollouts; el origen de un registro, del lineage; el uso prematuro, de los productores. Un "suelo" calculado solo con el SR (versión viva más baja) llevaría el nombre del concepto pero no su significado |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 55 (+2): cierre de ventana de `accountcreated` con el volcado real (`BACKWARD`, versión 2 dentro, 37 ms) y `SUBJECT_WITHOUT_EXPLICIT_COMPAT` (`ping` sí; `transitive` v3 no) |
| Registro del contrato v2 | ✅ Compatible con la v1; `bss` id 33, `cdr` id 7 |
| **Relleno del historial** al relanzar | ✅ 3 `COMPAT_WINDOW_CLOSED` nuevos (`payment` 28 ms con la v3, `chargeback` `NONE` 28 ms con la v2, `credit` 30 ms con la v2); 0 duplicados de lo anterior. Repetir: 0 publicadas |
| `SUBJECT_WITHOUT_EXPLICIT_COMPAT` en vivo | ✅ `bss.sales.note` registrado sin `CONFIG` → violación WARNING |

### Aprendizajes

1. **Las reglas nuevas se prueban contra el historial real sin migrar nada:** basta relanzar. Es la ventaja de que las evaluaciones sean recalculables (D-81, D-92).
2. **Una ventana dura milisegundos en el lab porque el escenario la abre y cierra seguido.** Lo que importa del evento es que la capa de rollouts podrá exigir *abrirla solo con un rollout acordado* y compararla con la duración prevista.
3. **Las ventanas de antes de una foto no se ven.** Si una foto llega con la compatibilidad ya fuera de política, la ventana se considera abierta desde la foto (fecha de apertura aproximada).

---

## 6m. Capa de coordinación (opción C): el coordinador de rollouts

Primera implementación de `docs/03`, con lo que se puede hacer **solo con metadata nativa** (fase 1). El coordinador convierte la excepción BACKWARD en un proceso con estados, participantes, acks y plazo, y **cierra el círculo con los assessments**: la ventana BACKWARD que antes solo era una violación (`UNANNOUNCED_BACKWARD_CHANGE`) ahora puede ser un cambio *anunciado* con un rollout.

### Comandos

```bash
make cluster-users cluster-topics cluster-certs contract-register C=bss   # KafkaUser avro-coordinator, topic rolloutevents, contrato (id 35 bss, id 8 cdr)
make rollout C=bss ARGS="request subject=bss.sales.quote.v1-value release=2026-12-15T09:00:00Z owner=equipo-sales reason='quitar legacyNote' participants=billing-app,crm-sync by=ana"
make rollout C=bss ARGS="ack id=<rolloutId> participant=billing-app type=verified reader=lector.avsc by=bea"
make rollout C=bss ARGS="status"       # orden status: estado de todos los rollouts
make coordinator-run C=bss             # observa assessments y reloj: anuncia y marca vencidos (idempotente)
./scenarios/11-rollout-e2e.sh          # todo el ciclo, con Watcher y motor de evaluación en vivo
```
Órdenes: `request`, `approve`, `ack` (`type=verified|declared|not_affected`), `waive`, `extend`, `released`, `complete`, `cancel`, `status`. `at=<ISO-8601>` y `-Drollout.now=` simulan el reloj; la política se fija con `ROLLOUT_OPTS="-Drollout.minNoticeBusinessDays=0 -Drollout.requiresApproval=true"`.

### Qué se ha construido

| Pieza | Dónde | Notas |
|---|---|---|
| Contrato `RolloutEvent` v1 | `contract/avro/rolloutevents.avsc` | 13 tipos del catálogo de `docs/04` §7, sobre con ranuras, `FORWARD_TRANSITIVE`. Clave Kafka = `rolloutId` |
| Coordinador (función pura) | `lab.rollout.RolloutEngine` | Estado = *fold* de los eventos (`apply`). Órdenes → eventos aceptados o `RolloutRejectedException`; `onAssessment` y `tick` para observación y reloj |
| Proceso | `lab.avrowatcher.CoordinatorCommand` (modos `rollout` y `coordinate`) | Reproduce el topic de eventos al arrancar; publica solo lo nuevo |
| Identidad y topic | `KafkaUser avro-coordinator`, `<c>.platform.rolloutevents.v1` | Lee hechos y evaluaciones; lee/escribe eventos de rollout. Retención infinita (event sourcing) |

Estados implementados: `REQUESTED → APPROVED → AWAITING_CONSUMERS → READY → RELEASED → COMPLETED`, más `OVERDUE` y `CANCELLED`.

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-96 | **Proceso e identidad propios** (`avro-coordinator`) | Mismo criterio que D-27 y D-80. No escribe hechos ni evaluaciones, y no toca `_schemas` |
| D-97 | **Event sourcing:** el estado de un rollout es el *fold* de sus eventos; las órdenes se validan y solo los eventos aceptados llegan a Kafka | Es lo que fija `docs/04` ("Kafka solo transporta eventos aceptados, nunca comandos"). Reiniciar no pierde nada, y auditar es leer el topic |
| D-98 | **El anuncio lo dispara una evaluación, no `_schemas`:** `COMPAT_WINDOW_CLOSED` de un subject con rollout `APPROVED`, con una versión `BACKWARD_ONLY` dentro y posterior a la petición | Respeta las capas (el coordinador consume `assessments`) y es exactamente "merge + registro de la v5 + FORWARD restaurado" de `docs/03` §4. Reutiliza D-94 |
| D-99 | **Los participantes se declaran en la petición** (`source=DECLARED_IN_REQUEST`) | Calcularlos exige lineage (opción B). El campo `source` ya prevé `OBSERVED` para cuando exista |
| D-100 | **Ack evaluado de forma determinista, en dos eventos** (`SUBMITTED` / `EVALUATED`). `VERIFIED`: el esquema del lector lee **todas las versiones vivas incluida la anunciada** (Avro `SchemaCompatibility`, texto completo de los hechos, D-75). `DECLARED`: aceptado. `NOT_AFFECTED` y *waiver*: exigen justificación | Fuerza de ack de `docs/03` §6. Un ack rechazado deja al participante en `REJECTED` (sigue pendiente) y guarda los motivos con la versión y la ruta |
| D-101 | **`READY` cuando todos los participantes están `ACCEPTED` o `WAIVED`**, y solo se libera en `READY` | Regla clave de `docs/03` §7: la fecha D es un plazo para los consumidores, no autoriza nada |
| D-102 | **Política configurable con los valores propuestos por el diseño** (preaviso 10 días laborables, aprobación opcional). Las decisiones de `docs/03` §10 siguen abiertas | No se cierra en el lab lo que decide la organización; el lab usa preaviso 0 |
| D-103 | **Un solo rollout activo por subject** | Dos excepciones simultáneas sobre el mismo contrato harían ambigua la asociación del anuncio |
| D-104 | **`OVERDUE` una vez por fecha D**; ampliar el plazo vuelve a `AWAITING_CONSUMERS` y vence otra vez con la nueva fecha | El reloj es una entrada más del motor (`tick`), así que se prueba y se simula sin esperar |
| D-105 | **`RELEASED` y `COMPLETED` los comunica una persona** hasta que exista el sampler del wire | Sin ver los schema ids en los topics no se puede observar la liberación; el diseño los dispara por observación (`docs/03` §7) |
| D-106 | **Ids deterministas:** `rolloutId` = UUIDv5(cluster, subject, instante de la petición); `eventId` de lo que decide el sistema (anuncio, listo, vencido) sale del rollout, el tipo y la causa. Los de personas incluyen actor e instante | Releer o relanzar no duplica (mismo principio que D-43, D-81) |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 71 (+16): `RolloutEngineTest` con evaluaciones reales del volcado. Petición (participantes, motivo, preaviso, aprobación opcional, un rollout activo por subject), anuncio desde `COMPAT_WINDOW_CLOSED`, ventana previa a la petición ignorada, ack `VERIFIED` aceptado y rechazado, flujo completo hasta `COMPLETED`, *waiver* y `NOT_AFFECTED` con justificación, `OVERDUE`/ampliar, cancelar con versión a borrar, reproducción de eventos e ids deterministas |
| Contrato y topic | ✅ `rolloutevents` registrado en `bss` (id 35) y `cdr` (id 8); topics y `avro-coordinator` creados en ambos |
| **Escenario 11, ciclo completo en vivo** (`bss.sales.quote`) | ✅ Petición → rechazo de una segunda petición → ventana BACKWARD (v2, quita `legacyNote`) → **`ROLLOUT_ANNOUNCED` automático** con la v2 → ack `VERIFIED` de `billing-app` **rechazado** (esquema con un campo obligatorio que la v2 no tiene) → aceptado con el correcto → liberar antes de `READY`: **rechazado** → `crm-sync` `DECLARED` → `READY` → `RELEASED` → `COMPLETED`. 14 eventos en el topic |
| Escenario 11, vencimiento (`bss.sales.offer`) | ✅ Anunciado y, con el reloj simulado a un día después de D, `ROLLOUT_OVERDUE` con los pendientes |
| Idempotencia | ✅ Repetir `coordinate`: 0 eventos publicados; el estado se reconstruye idéntico al reiniciar |

### Aprendizajes

1. **El orden importa: primero se declara, después se abre la ventana.** Una ventana anterior a la petición no la anuncia (D-98). Es deliberado ("el rollout empieza con una declaración de intención, no con un registro", `docs/03` §1), pero significa que el mecanismo de registro debe comprobar que el rollout existe y está `APPROVED` *antes* de bajar la compatibilidad (`docs/03` §9, punto de control 2).
2. **Un ack `VERIFIED` cierra el hallazgo H-02.** Se puede comprobar de verdad que el lector lee la nueva versión porque los hechos llevan el texto completo con defaults; con la forma canónica no habría sido posible.
3. **Cancelar tras anunciar solo *indica* la versión a borrar** (`softDeleteVersion`): el coordinador no escribe en el Schema Registry. Ejecutar el borrado es trabajo del mecanismo de registro, y debe hacerse con el cuidado de §6d (el soft delete evita `FORWARD_TRANSITIVE`).
4. **Lo que no se puede hacer aún depende de B y D:** participantes calculados, `ROLLOUT_VIOLATION_DETECTED` (uso prematuro de la v5 en el wire), `ROLLOUT_ANOMALY_DETECTED`, `ROLLED_BACK` y el nuevo suelo al completar.

### Todavía sin hacer (siguientes pasos de esta capa)

- **Cruzar `UNANNOUNCED_BACKWARD_CHANGE` con los rollouts** (D-88): el motor de assessments debería leer `rolloutevents` y rebajar o anular la violación si hay un rollout `APPROVED` de ese subject; la ventana cerrada sin rollout sigue siendo una violación.
- ~~Notificaciones~~: hechas en §6n.
- ~~Modo en vivo del coordinador y del notificador~~: hechos en §6o.
- Modo en vivo del coordinador (hoy `coordinate` es un lote; los comandos ya son inmediatos).
- Rollout multi-cluster (`docs/03` §10, punto 6): hoy un rollout es de un cluster.

---

## 6n. Notificaciones: del evento de rollout al aviso entregado

Cada transición del coordinador (§6m) ya emite un evento; esta capa lo convierte en **avisos a las personas correctas**, con plantilla, recordatorios por reloj, entrega y reintentos. Sigue el plan de `docs/03` §8 y la familia `notifications` de `docs/04`.

### Comandos

```bash
make cluster-users cluster-topics cluster-certs contract-register C=bss   # avro-notifier, topic notifications, contrato (id 40 bss, id 9 cdr)
make notifier-run C=bss                    # pide, redacta, entrega (buzón .lab/outbox/bss) y reintenta lo fallido; idempotente
make notifier-run C=bss ROLLOUT_OPTS="-Drollout.now=2026-11-13T12:00:00Z"   # reloj simulado (recordatorios)
make notifier-run C=bss ROLLOUT_OPTS="-Dnotify.failRecipients=pricing"      # canal caído simulado
./scenarios/12-notifications.sh            # anuncio, recordatorios, canal caído y reintento, idempotencia
```

### Qué se ha construido

| Pieza | Dónde | Notas |
|---|---|---|
| Contrato `NotificationEvent` v1 | `contract/avro/notifications.avsc` | `REQUESTED` / `RENDERED` / `DELIVERED` / `FAILED`, sobre con ranuras, `FORWARD_TRANSITIVE`. Clave = `rolloutId`. Registrado en `bss` (id 40) y `cdr` (id 9) |
| Planificador (puro) | `lab.notify.NotificationPlanner` | Evento de rollout + estado *después* de aplicarlo → peticiones; más `reminders(estado, ahora)` |
| Plantillas | `lab.notify.TemplateRenderer` | 9 plantillas en español, deterministas y con versión |
| Ciclo de vida (puro) | `lab.notify.Notifier` | `process(pedido, ya publicado) →` solo los eventos que faltan. Canal inyectado |
| Canal del lab | `lab.notify.OutboxChannel` | Buzón local `.lab/outbox/<cluster>/<destinatario>.log` |
| Proceso | `lab.avrowatcher.NotifierCommand` (modo `notify`) | `KafkaUser avro-notifier`; topic `<c>.platform.notifications.v1` con **retención de 90 días** |

### A quién se avisa (docs/03 §8)

| Evento | Destinatarios | Plantilla |
|---|---|---|
| `ROLLOUT_ANNOUNCED` | Participantes | `ANNOUNCED` (qué cambia, fecha D, cómo confirmar) |
| `CONSUMER_ACK_EVALUATED` | Productor (progreso `n/total`); además, si se rechaza, el propio participante con los motivos | `PROGRESS`, `ACK_REJECTED` |
| Reloj: D-7 / D-3 / D-1 | Participantes pendientes | `REMINDER` |
| `ROLLOUT_READY` | Productor | `READY` |
| `ROLLOUT_OVERDUE` | Productor, gobierno y pendientes | `OVERDUE` (con las opciones) |
| `ROLLOUT_DEADLINE_EXTENDED` | Pendientes | `EXTENDED` |
| `ROLLOUT_RELEASED` | Participantes | `RELEASED` |
| `ROLLOUT_COMPLETED` | Productor y participantes | `COMPLETED` |
| `ROLLOUT_CANCELLED` | Productor y, si ya se había anunciado, participantes | `CANCELLED` (con el soft delete a hacer) |

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-107 | **`notifications` es una familia propia**, con retención de 90 días y clave `rolloutId` | Lo fija `docs/04` §2: a diferencia de hechos y rollouts, es comunicación efímera. Separa qué se pidió, cómo se redactó y si llegó |
| D-108 | **Planificador puro: evento + estado posterior → peticiones.** `notificationId` = UUIDv5(cluster, rollout, evento causante, destinatario, plantilla) | Mismo evento, mismas peticiones: relanzar no duplica. Reproducir los eventos en orden da contadores coherentes (`2/5` es lo que valía en ese momento) |
| D-109 | **Destinatarios lógicos** (equipo productor, consumer group, `platform-governance`), nunca emails | Lo exige `docs/04`. Resolver "quién es este group" a una dirección es del canal, no del dominio |
| D-110 | **Se añade al plan de `docs/03`:** un ack rechazado también avisa al participante, con los motivos | Con solo avisar al productor, el consumidor no sabría que su confirmación no ha valido. Quedan fuera (necesitan B/D) "participante nuevo", "UNKNOWN sin resolver" y "anomalía en MONITORING" |
| D-111 | **Notificador con proceso e identidad propios** (`avro-notifier`): lee solo `rolloutevents` | Todo lo que necesita para redactar viaja en los eventos de rollout y en los `params` de la petición. No ve hechos ni evaluaciones |
| D-112 | **Los `params` se guardan en `NOTIFICATION_REQUESTED`; plantillas deterministas y versionadas; `renderedBy` ya prevé `AGENT`** (modelo y versión de prompt) | La notificación se puede volver a redactar (con plantilla o con un agente) sin recalcular nada. El agente no está implementado |
| D-113 | **Un texto se redacta una sola vez y no cambia** (`NOTIFICATION_RENDERED`): los reintentos reutilizan el texto guardado | Lo auditable es lo que se dijo. Si mañana mejora una plantilla, lo ya enviado no se reescribe |
| D-114 | **Recordatorios por reloj:** D-7, D-3 y D-1, solo el hito más reciente ya alcanzado, una vez por hito y fecha D, solo a quien sigue pendiente o rechazado y nunca en `READY`. Ampliar el plazo genera recordatorios nuevos | Si el notificador se ejecuta tarde no manda tres de golpe; si el plazo cambia, los hitos cambian |
| D-115 | **Entrega con reintentos:** `FAILED` por intento (máx. 3); al agotarlos se deja de insistir y queda a la vista. Relanzar reintenta lo fallido | Un canal caído no puede perder avisos ni duplicar los ya entregados |
| D-116 | **Canal del lab = buzón local** detrás de una interfaz `Channel` | Un chat, email o un gestor de incidencias son decisión de cada organización (`docs/03` §10, punto 7) y exigen credenciales y destinatarios reales. Enchufar uno es implementar la interfaz |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 82 (+11): `NotificationsTest` con un rollout real (volcado del lab). Destinatarios por evento, ack rechazado con motivos, progreso `0/2`→`1/2`, recordatorios por hito, solo pendientes, ninguno en `READY`, ids nuevos al ampliar el plazo, ciclo `REQUESTED→RENDERED→DELIVERED` sin reentrega, canal caído y reintento sin volver a redactar, reintentos agotados, plantillas e ids deterministas |
| Contrato y topics | ✅ `notifications` en `bss` (id 40) y `cdr` (id 9) |
| **Escenario 12 en vivo** (`bss.sales.promo`, D = 2026-11-14) | ✅ Anuncio a `pricing` y `ops`; al estar D a menos de 3 días sale el recordatorio **D-3** a los dos |
| Canal caído simulado para `pricing` | ✅ `FAILED` (intento 1) en sus 4 avisos; el resto se entrega. Al repetir con el canal sano: **4 entregas del intento 2** y nada más |
| Idempotencia | ✅ Tercera ejecución: 0 entregadas, 0 fallidas |
| Recordatorio con el reloj a D-1 tras confirmar `ops` | ✅ Solo `pricing` recibe el **D-1**, y el productor recibe el `PROGRESS` |
| Buzón | ✅ Un fichero por destinatario con título y texto; el de `pricing` contiene anuncio, vencimiento, D-3 y D-1 |

### Aprendizajes

1. **Mirar lo que llega al buzón destapó un defecto que los tests de estructura no veían:** el anuncio salía con el motivo vacío (`...solo compatible hacia atrás: .`) porque el estado del rollout no guardaba el `reason` de la petición, y "Queda 1 días". Corregido con un test que comprueba el texto final.
2. **Entrega *al menos una vez*, no *exactamente una*.** Si el proceso muere entre entregar y publicar `DELIVERED`, la siguiente ejecución reenvía. Para eliminar el duplicado haría falta una clave de idempotencia en el canal (el `notificationId` ya sirve), que depende del canal real.
3. **Los reintentos reutilizan el texto guardado.** Es lo que hace auditable la capa: el topic dice exactamente qué se envió, a quién y en qué intento.
4. **Los recordatorios se calculan sobre el estado final**, no sobre la historia: por eso solo llegan a quien sigue pendiente en el momento de ejecutar.
5. **`contacts` de la petición todavía no se usa:** los destinatarios son lógicos. Mapear un equipo a su canal real será la configuración del canal.

### Todavía sin hacer

- **Modo en vivo del notificador** (hoy `notify` es un lote re-ejecutable; las notificaciones salen cuando se ejecuta).
- **Redacción con agente** (`renderedBy=AGENT`) y plantillas por equipo o idioma.
- Canales reales y resolución de destinatarios (organización).
- Avisos que dependen de B/D: participante nuevo, owner desconocido, anomalías tras liberar.
- Resúmenes / preferencias para no saturar.

---

## 6o. Cierre de la capa de coordinación: assessments cruzados con rollouts y procesos en vivo

Cierra los dos huecos que quedaban entre §6j y §6n: que el motor de evaluación **sepa de los rollouts** (D-88) y que coordinador y notificador funcionen **en vivo**. Con esto, la excepción BACKWARD coordinada funciona de principio a fin sin intervención manual salvo las órdenes de las personas.

### Comandos

```bash
make cluster-users C=bss                  # avro-assessor lee también rolloutevents
make contract-register C=bss              # assessments v3 (id 43 en bss, id 10 en cdr)
make coordinator-live C=bss               # coordinador en vivo (ciclo cada 5 s; -Dloop.seconds=N)
make notifier-live C=bss                  # notificador en vivo
./scenarios/13-live-pipeline.sh           # Watcher + motor + coordinador + notificador en vivo a la vez
```

### Cambios del contrato (`assessments` v3, aditivo, `FORWARD_TRANSITIVE`)

Copia de la v2 en `contract/history/assessments.v1-value.2.avsc`. Campo `coordinatedByRollout` `[null, string]` (default null) en `SchemaChangeClassified` y en `CompatWindowClosed`: el `rolloutId` del rollout aprobado que cubría el cambio cuando ocurrió.

### Decisiones

| # | Decisión | Motivo |
|---|---|---|
| D-117 | **`UNANNOUNCED_BACKWARD_CHANGE` solo salta si no había un rollout aprobado que cubra el subject en el instante del hecho.** Con rollout, la evaluación queda enlazada a él. Cambia la semántica de una regla existente, así que **`rulesetVersion` pasa a `2`** | Es lo que prometía D-88. La cobertura se consulta por **instante del hecho** (no por orden de llegada) en `RolloutLedger`, así que reevaluar el historial da siempre lo mismo. Se declara *antes* de abrir la ventana, como exige D-98. Un rollout aprobado después, cancelado antes o de otro subject no cubre |
| D-118 | **`COMPAT_DRIFT` hacia `BACKWARD` con rollout aprobado no se denuncia; hacia `NONE`, siempre.** `CompatWindowClosed` también lleva `coordinatedByRollout` | Bajar a BACKWARD es exactamente la excepción autorizada (`docs/03` §4). `NONE` no lo cubre ningún rollout: es otra cosa |
| D-119 | **Quien consume `assessments` filtra por la `rulesetVersion` vigente.** El coordinador ignora las de otras versiones; las de la 1 se quedan en el topic como historia | Cambiar de reglas republica todo con ids nuevos (D-81, D-92) y deja ambas versiones. Es el coste de ser recalculable: la historia no se reescribe. Coste conocido: el topic crece (en producción, un cambio de ruleset debería ir acompañado de política de retención o un topic nuevo) |
| D-120 | **`avro-assessor` lee `rolloutevents`** (ACL de solo lectura). Carga los rollouts antes de evaluar y, en vivo, los refresca antes de cada hecho | Dependencia nueva y deliberada: el motor depende de una *interfaz* (`RolloutCoverage`) que implementa la capa de coordinación (`RolloutLedger`), así que los paquetes `lab.assessor` y `lab.rollout` no se importan en círculo |
| D-121 | **Coordinador y notificador en vivo repiten un ciclo idempotente** cada `-Dloop.seconds` (5 por defecto), reconstruyendo su estado de los topics en cada ciclo | Reutiliza lo que ya es idempotente (D-97, D-108, D-115) y evita un estado en memoria que pueda desincronizarse (releer los propios eventos aplicaría dos veces). Coste: se relee el topic entero; leer solo la cola es un pendiente |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 88 (+6): cobertura por rollout (sin violación ni *drift*, `coordinatedByRollout` en la clasificación y en el cierre de ventana), sin rollout sigue igual, rollout aprobado después, cancelado antes o de otro subject no cubre, y el coordinador ignora evaluaciones de otra versión de reglas |
| Contrato y ACL | ✅ `assessments` v3 compatible con v1 y v2 (`bss` id 43, `cdr` id 10); `avro-assessor` con lectura de `rolloutevents` |
| **Reevaluar el historial con el ruleset 2** | ✅ `quote`, `offer` y `promo` (con rollout): **sin** violación ni `COMPAT_DRIFT`. `payment` y `credit` (sin rollout): `UNANNOUNCED_BACKWARD_CHANGE` y `COMPAT_DRIFT` siguen. `chargeback` (`NONE`): `COMPAT_DRIFT` CRITICAL sigue. `refund`: `SOFT_DELETE_BYPASS` sigue |
| **Escenario 13, cinco procesos en vivo** | ✅ `coupon` con rollout: petición → ventana BACKWARD → **anuncio automático del coordinador** (`AWAITING_CONSUMERS`, v2) → **avisos entregados solos** por el notificador a `web` y `app`; el motor clasifica la v2 como `BACKWARD_ONLY` y **no la denuncia**. `voucher` sin rollout: `COMPAT_DRIFT` y `UNANNOUNCED_BACKWARD_CHANGE`. Latencia total, unos segundos (el ciclo de 3 s del escenario) |

### Aprendizajes

1. **Cruzar por tiempo y no por orden hace el resultado reproducible.** El mismo historial da las mismas evaluaciones se evalúe en lote, en vivo o tras reiniciar.
2. **Cambiar la semántica de una regla es un despliegue, no un cambio silencioso:** versión nueva, ids nuevos, historia intacta y consumidores que filtran (D-119). Añadir reglas, en cambio, solo rellena (D-92).
3. **Con varios procesos escribiendo, la carrera es real.** Las órdenes de personas y el coordinador en vivo publican en `rolloutevents` a la vez sin control de concurrencia optimista: una orden validada sobre un estado ligeramente viejo podría chocar con un evento del coordinador. En el lab no ha pasado (los eventos de cada rollout llevan la misma clave y caen en la misma partición, pero no se verifica la versión esperada). Un servicio único que serialice las órdenes (una API) lo resuelve y es el siguiente paso natural si esto pasa de laboratorio.

### Qué queda de la capa de coordinación (nada de esto se puede cerrar sin decidir o sin B/D)

- **Decisiones de política de la organización** (`docs/03` §10): preaviso real, quién aprueba, quién concede waivers, si los UNKNOWN bloquean, liberar antes de D, rollout multi-cluster, canales y contactos.
- **Dependen de lineage (B) o del wire (D)** (participantes calculados y avisos de participante nuevo ya hechos en §6p): `VIOLATION`, `MONITORING`/anomalías, `ROLLED_BACK`, detección de la liberación, nuevo suelo, avisos de participante nuevo.
- **Técnico:** control de concurrencia o API única para las órdenes, lectura de solo la cola en los procesos en vivo, redacción con agente, canales reales.

---

---

## 6p. Lineage (opción B): quién consume y quién produce cada contrato

Con solo metadata nativa de Kafka (AdminClient), sin catálogo ni wire. Contrato `lineagefacts` v1 (`bss` id 48), proceso `avro-lineage` con identidad propia, y cruce con el coordinador para calcular participantes.

### Qué se ha construido

- **Contrato** `contract/avro/lineagefacts.avsc` (v1, sobre con ranuras): `CONSUMER_GROUP_ATTACHED/DETACHED`, `PRODUCER_EVIDENCE_OBSERVED/WITHDRAWN`. Cada evidencia lleva `confidence` y la lista `evidence[]{method, detail}`.
- **`lab.lineage`**: `Snapshot` (topics, groups, ACLs, productores activos), `TopicNames.parse` (topic `<c>.<dominio>.<subject>.<vN>.<tenant>` ↔ subject `<c>.<dominio>.<subject>.<vN>-value`; el dominio `platform` se excluye) y `LineageProjection` (puro: `observe(snapshot, now)` emite solo cambios; el estado se siembra con `seed(hecho)` desde el propio topic).
- **`LineageCommand`**: foto con AdminClient (`listConsumerGroups`/`describeConsumerGroups`/`listConsumerGroupOffsets`, `describeAcls`, `describeProducers`), publicación idempotente y `graph`.
- **Integración**: `coordinate` llama a `engine.observeLineage(...)`; los grupos vistos añaden participantes `OBSERVED` a rollouts `APPROVED`/`AWAITING_CONSUMERS`/`OVERDUE`, y el planificador avisa (`ANNOUNCED`) al participante nuevo si el rollout ya está anunciado. `request ... auto=true` toma los participantes del lineage.
- **Comandos**: `make lineage-run C=bss` (una pasada), `lineage-live` (ciclo), `lineage-graph`; escenario 14.

### Decisiones

| Id | Decisión | Motivo |
|---|---|---|
| D-122 | Topics de tenant en el lab (`quote.v1.nimbus/koala`, `accountcreated.v1.nimbus`) declarados como `KafkaTopic` | Sin topics por tenant no hay nada que mapear a subjects |
| D-123 | Un `KafkaUser` por productor de ejemplo (`app-sales-producer`, `app-customers-producer`) | Con un solo principal, las ACL no distinguirían a nadie |
| D-124 | Confianzas fijas por método: ASSIGNMENT 0,95, COMMITTED_OFFSETS 0,70, DESCRIBE_PRODUCERS 0,80, ACL 0,50 (potencial, no real) | La evidencia no es igual de fiable; el consumidor decide el umbral |
| D-125 | `avro-lineage` con Describe/DescribeConfigs/Read sobre `<c>.`, Describe de groups y Write solo en su topic; `Read` solo hace falta para `describeProducers` (KIP-664) y se puede apagar con `-Dlineage.describeProducers=false` | Mínimo privilegio explícito |
| D-126 | `ATTACHED` es un *upsert*: se emite de nuevo solo si cambian tenants, vía o confianza; claves con `seq` para ids deterministas | Sin ruido en cada pasada |
| D-127 | Se añade `PRODUCER_EVIDENCE_WITHDRAWN` al catálogo (docs/04) | Una evidencia que desaparece (productor parado) tiene que poder retirarse |
| D-128 | Un grupo que desaparece emite `DETACHED` pero **no** se quita de los rollouts abiertos | Un grupo parado temporalmente no debe dejar de bloquear la liberación |
| D-129 | Un rollout `READY` no admite participantes observados nuevos | Ya se dio luz verde; un grupo nuevo se trata a mano |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 108 (+14 de `LineageProjectionTest` y los de participantes observados/planificador) |
| Pasada real en `bss` | ✅ 8 hechos: `crm-sync` (ASSIGNMENT, nimbus), `billing-app` (COMMITTED_OFFSETS, koala+nimbus), ACL de ambos productores y `producerId` 3062/3063/3064 (DESCRIBE_PRODUCERS). Segunda pasada: 0 hechos nuevos |
| **Escenario 14** | ✅ `accountcreated`: el lineage ve `crm-sync`; `request auto=true` lo toma como participante; la v4 BACKWARD abre la ventana y el coordinador en vivo anuncia; un grupo **nuevo** `analytics-batch` aparece después del anuncio, entra como participante `OBSERVED` (PENDING) y recibe el aviso `ANNOUNCED` en `.lab/outbox/bss/analytics-batch.log` |

### Aprendizajes y límites

1. **El SR deduplica el texto idéntico:** registrar un esquema igual a una versión existente devuelve su id y no crea versión ni ventana. La primera versión del escenario 14 se atascó en `APPROVED` por eso; el esquema nuevo debe diferir de todos los anteriores del subject.
2. **Puntos ciegos:** consumidores con `assign()` sin commits no existen para Kafka; la versión de esquema con la que lee un grupo no se conoce; `producerId` es opaco (sin identidad) y solo lo ve quien tiene `Read`.
3. **Los offsets confirmados caducan** (retención de grupos): un consumidor parado mucho tiempo desaparece del lineage.
4. **`RESTARTED` no se implementa:** el AdminClient 3.9 no expone la generación del grupo.
5. **`UNKNOWN_REGISTRATION_ORIGIN` sigue sin derivarse** (D-95).
6. Las ACL dan quién *puede* producir; `describeProducers`, quién *ha* producido hace poco: son señales complementarias, no sustitutas.
7. **`cdr` aplicado y verificado** (`make cluster-users cluster-topics cluster-certs contract-register C=cdr`; `lineagefacts` v1 id 11): ACL de ambos productores, y tras producir 3 mensajes y consumirlos con el grupo `cdr-billing`, `CONSUMER_GROUP_ATTACHED` (COMMITTED_OFFSETS) y `producerId` por `describeProducers`. Los consumidores de `cdr` no se mezclan con los de `bss`.

---

## 6q. Opción D (primer tramo): sampler del wire, violación y liberación detectadas

El sampler lee los tenant topics y dice **qué schema ids se escriben de verdad**; el coordinador lo cruza con el rollout. Es la señal que el diseño llamaba la más infravalorada (`docs/01` §2.3).

### Qué se ha construido

- **Contrato `lineagefacts` v2** (`bss` id 52, `cdr` id 12): `SCHEMA_ID_FIRST_SEEN` (tenant, schemaId, version, fingerprint, firstSeenAt, `exhaustive`, evidencia) y `SCHEMA_ID_RETIRED`. Historia en `contract/history/`.
- **`WireSampler`** (E/S) + **`WireProjection`** (puro, mismo patrón que `LineageProjection`: emite solo cambios y se siembra con los hechos). Va dentro del proceso `avro-lineage` (`lineage-run`/`lineage-live`); `-Dlineage.wire=false` lo apaga y `-Dwire.sampleSize=K` cambia K (200 por defecto).
- **Contrato `rolloutevents` v2** (`bss` id 53, `cdr` id 13): `ROLLOUT_VIOLATION_DETECTED`.
- **`RolloutEngine.observeWire`**: versión anunciada vista en el wire **antes de READY** → violación (una por rollout, no cambia el estado); **en READY** → `ROLLOUT_RELEASED` con `reportedBy = wire-sampler`. `coordinate` lo llama en cada ciclo.
- **Notificaciones**: plantilla `VIOLATION` para el productor, gobierno y los participantes pendientes. `rollout status` marca `⚠ VIOLACIÓN`. `lineage-graph` muestra versiones vivas en el wire y el suelo observado.

### Decisiones

| Id | Decisión | Motivo |
|---|---|---|
| D-130 | El sampler vive en `avro-lineage` y reutiliza su identidad | Ya tiene `Read` sobre `<c>.` (lo exige `describeProducers`); no hace falta un principal nuevo |
| D-131 | Lee con `assign()` los **últimos K** de cada partición; la lectura es *exhaustiva* si la partición cabe entera en K. **`SCHEMA_ID_RETIRED` solo se emite con lectura exhaustiva** | Con una muestra parcial no se puede afirmar que un id ya no está; `firstSeenAt` es entonces una cota |
| D-132 | id → versión se resuelve con los hechos de `schemafacts`, **por subject** | Los ids no son únicos entre subjects (§6d aprendizaje 5). Un id sin versión en el subject es un **id huérfano** (`version` null): posible contrato ajeno |
| D-133 | `firstSeenAt` = timestamp del registro más antiguo con ese id en la muestra; `occurredAt` del hecho = ese instante | El hecho describe cuándo pasó, no cuándo se observó |
| D-134 | La violación es un **evento** (`ROLLOUT_VIOLATION_DETECTED`) y una marca del estado, no un estado nuevo | El rollout debe seguir su curso: los pendientes aún pueden confirmar. Evita un estado del que haya que volver |
| D-135 | En READY, la versión en el wire **es** la liberación; el comando humano `released` queda como respaldo (matiza D-105) | Cumple `docs/03` §7: "READY → RELEASED: sampler" |
| D-136 | La violación avisa al productor, a gobierno y **solo a los pendientes** | Quien ya confirmó no tiene nada que hacer |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 119 (+7 `WireProjectionTest`, +3 motor, +1 notificaciones) |
| Muestreo real (`bss`) | ✅ ids 36 (v1, nimbus) y 49 (v3, koala) vistos; segunda pasada 0 hechos |
| **Escenario 15** | ✅ v5 (FORWARD) → rollout `auto=true` → v6 BACKWARD anunciada → un "productor" escribe con el id de la v6 antes de confirmar → `SCHEMA_ID_FIRST_SEEN` + **VIOLACIÓN** marcada y 4 avisos (productor, gobierno, `crm-sync`, `analytics-batch`) → confirman → READY → **RELEASED por `wire-sampler`** sin intervención |

### Aprendizajes y límites

1. **El wire se simula** con magic byte `0x00` + schema id (el sampler solo lee la cabecera). Los productores reales con el serializer de Confluent producen lo mismo.
2. **Si entre dos pasadas se escriben más de K mensajes**, `firstSeenAt` es una cota superior del primer uso; el id se detecta igualmente.
3. **`SCHEMA_ID_RETIRED` y el suelo real solo están probados con tests**: en vivo hace falta esperar a la retención (o forzarla con `retention.ms` bajo).
4. El sampler lee **datos de negocio**: exige `Read` sobre los tenant topics, un privilegio alto. Es el mismo trade-off que `describeProducers` (D-125).
5. Un mismo escenario no se repite sin limpiar: un subject solo admite un rollout activo y el SR deduplica texto idéntico (el escenario 15 usa versiones con `doc` distinto y cierra los rollouts que queden).
6. **Pendiente de D**: `topicfacts` (altas, bajas y cambios de topics), `MONITORING`/anomalías y `ROLLED_BACK`, reglas `SUBJECT_FLOOR_CHANGED` y `PREMATURE_SCHEMA_USE` (D-95). Esta última necesita decidir si la violación de rollout basta o se quiere también una evaluación sin rollout.

---

## 6r. Opción D (segundo tramo): `topicfacts`, ciclo de vida de los tenant topics

Poller de metadata (sin leer datos) que publica altas, bajas y cambios de los tenant topics. Contrato `topicfacts` v1 (`bss` id 56, `cdr` id 14), proceso `avro-topics` con identidad propia.

### Qué se ha construido

- **Contrato** `contract/avro/topicfacts.avsc` (sobre con ranuras): `TOPIC_CREATED` (tenant, particiones, factor de replicación, configuración propia, `createdBy`, `via`, `baseline`), `TOPIC_DELETED`, `TOPIC_CONFIG_CHANGED` (`{clave: {from, to}}`) y `TOPIC_PARTITIONS_INCREASED`. Clave = `SubjectRef`.
- **`lab.topics.TopicProjection`** (pura): compara la foto con lo publicado y emite solo cambios; estado = fold de los hechos. 7 tests.
- **`TopicsCommand`**: AdminClient (`listTopics`, `describeTopics`, `describeConfigs`) → hechos. `make topics-run | topics-live | topics-list C=<cluster>`.
- **Infra**: `KafkaUser avro-topics` (Describe y DescribeConfigs sobre `<c>.`, Describe de cluster, Write/Read solo en `<c>.platform.topicfacts.v1`; **sin Read de datos**), `KafkaTopic` de hechos (retención infinita), `lab-<c>-topics.properties`.

### Decisiones

| Id | Decisión | Motivo |
|---|---|---|
| D-137 | Principal propio `avro-topics`, sin `Read` sobre datos | El poller de metadata no necesita el privilegio que sí exigen `describeProducers` y el sampler (D-125, D-130) |
| D-138 | Solo se observan topics con nomenclatura de tenant (`TopicNames`); `platform` y los demás se ignoran | Mismo criterio que el lineage |
| D-139 | `baseline = true` en `TOPIC_CREATED` si no había ningún hecho previo: el topic ya existía y su creación real se desconoce | Equivalente a `STATE_OBSERVED` del Watcher (D-49): no se inventa una fecha |
| D-140 | Solo se registra la configuración **propia** del topic (fuente `DYNAMIC_TOPIC_CONFIG`), no la heredada | Los cambios de los valores por defecto del cluster no son del topic |
| D-141 | `createdBy`/`deletedBy` son null y `via = ADMIN_POLL` hasta que un operador (futuro) los informe | La metadata nativa no dice quién; ver `docs/04` §9 (`OPERATOR`) |
| D-142 | `occurredAt` = momento de la foto, no del cambio real | El poller no ve el instante; la resolución es la del ciclo (5 s en vivo) |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 126 (+7 `TopicProjectionTest`) |
| Baseline real | ✅ `bss` y `cdr`: 3 `TOPIC_CREATED` con `baseline` cada uno |
| **Cambios reales en `bss`** | ✅ `retention.ms` 86400000→3600000 (`CONFIG_CHANGED`), `koala` 2→4 particiones, alta y baja de `zafiro`: cada cambio, un hecho; repetir la foto, 0 hechos |
| **El Topic Operator de Strimzi revierte los cambios manuales** | ✅ ~90 s después restauró `retention.ms` y `topicfacts` lo registró (`3600000→86400000`) |

### Aprendizajes y límites

1. **Un cambio manual deja rastro aunque dure poco**: sirve para ver deriva entre lo declarado (KafkaTopic) y lo real. La subida de particiones no se revierte (Kafka no reduce), así que se alineó el CR de `bss.sales.quote.v1.koala`.
2. **Retención de datos = ventana del wire**: un `retention.ms` bajo acorta lo que el sampler puede ver y hace exhaustivas las lecturas (§6q). `TOPIC_CONFIG_CHANGED` es el hecho que permite explicarlo.
3. **Sin quién ni cuándo exacto** (D-141, D-142). Con un operador de topics informando, `via = OPERATOR` y `createdBy` se rellenarían; sigue pendiente.
4. **Aún nada consume `topicfacts`**: el siguiente uso natural es alimentar las evaluaciones (borrar un topic con consumidores, retención por debajo del plazo de un rollout) y avisos; no se ha construido.
5. **Los topics borrados no limpian el lineage ni los rollouts**: el grafo sigue mostrando consumidores de un topic que ya no existe hasta que el group desaparezca.

---

## 6s. Opción D (tercer tramo): monitorización tras liberar, anomalías y `ROLLED_BACK`

Cierra el ciclo de vida del rollout (`docs/03` §7): `RELEASED → MONITORING → COMPLETED | ROLLED_BACK`.

### Qué se ha construido

- **Contrato `rolloutevents` v3** (`bss` id 57, `cdr` id 15): `ROLLOUT_ANOMALY_DETECTED` (participante, `kind` abierto, `lag`, detalle) y `ROLLOUT_ROLLED_BACK` (versión, quién, motivo).
- **`RolloutEngine`**: `releasedAt` y anomalías en el estado, `observeMonitoring(...)`, `rollback(...)`, estado terminal `ROLLED_BACK`. La política gana `monitoringWindow` (24 h) y `lagThreshold` (1000 registros), configurables con `-Drollout.monitoringSeconds` y `-Drollout.lagThreshold`.
- **`MonitoringProbe`** (E/S): por cada rollout `RELEASED`, lag de los participantes que son groups conocidos del lineage (`endOffset - offset confirmado`, solo en los topics del subject) y si siguen vinculados. El coordinador lo llama en cada ciclo.
- **Notificaciones**: `ANOMALY` (productor y participante afectado) y `ROLLED_BACK` (productor, gobierno y participantes). `rollout status` muestra `⚠ ANOMALÍAS`. Orden nueva: `rollout ... rollback id= by= reason=`.
- **Infra**: `avro-coordinator` gana `Describe` de groups y de topics `<c>.` (sin `Read` de datos).

### Decisiones

| Id | Decisión | Motivo |
|---|---|---|
| D-143 | **`RELEASED` hace de fase MONITORING**: no hay estado nuevo, solo `releasedAt` y la ventana | Un estado más obligaría a duplicar transiciones sin aportar información |
| D-144 | Anomalías observables: **lag por encima del umbral** y **group desvinculado**; una por participante y rollout. Los errores de consumo **no** son observables con metadata nativa | Es lo que se puede medir sin tocar a los consumidores (límite documentado) |
| D-145 | Solo se evalúan participantes que son groups conocidos del lineage | Un participante declarado a mano (p. ej. `pricing`) no tiene group del que medir |
| D-146 | Sin anomalías al terminar la ventana, el rollout se completa **solo** (`completedBy = monitoring`); con anomalías abiertas **nunca**: decide una persona (`complete` o `rollback`) | Automatizar el caso sano, no el dudoso (matiza D-105) |
| D-147 | `rollback` solo en `RELEASED` y con motivo; es **terminal** y deja libre el subject. No se hace soft delete de la versión | Rollback seguro (`docs/03` §7): los consumidores ya leen la nueva versión y entienden datos de la anterior; la versión se usó en el wire, no es un rollout cancelado antes de usarse |
| D-148 | El rollback lo comunica una persona; no se deduce del wire | Detectar "vuelve a la versión anterior" en el wire es ambiguo (varios productores, tenants a distinto ritmo) |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 132 (+5 motor de monitorización/rollback, +1 notificaciones) |
| **Escenario 16, A** | ✅ umbral 5 y ventana 45 s: liberación por el wire, +10 mensajes sin consumir → **dos `LAG`** (`crm-sync`, `analytics-batch`) con avisos al productor y a cada afectado; pasada la ventana **no completa solo**; `rollback` → `ROLLED_BACK` con avisos a productor, gobierno y participantes |
| **Escenario 16, B** | ✅ groups al día tras liberar → pasada la ventana, **`COMPLETED` solo** (`monitoring`) |

### Aprendizajes y límites

1. **El lag mide mal lo que no es continuo**: un consumidor batch parado entre ejecuciones da lag alto sin que haya problema. El umbral y la ventana son política y deben ajustarse por subject (`docs/03` §10).
2. **Medir lag es medir al participante, no el cambio**: no distingue lag por la nueva versión de lag por otra causa; por eso solo avisa y no revierte.
3. **Un rollout `RELEASED` no se cancela**: la limpieza de los escenarios 15 y 16 lo completa. Un rollout liberado y olvidado bloquea el subject hasta que pase la ventana o alguien decida.
4. Los **errores de deserialización** (lo que realmente delataría un lector incompatible) solo los ve el propio consumidor: hará falta que reporten (ack de `DECLARED` posterior o métricas) en una fase con más que metadata nativa.

---

## 6t. Opción D (cuarto tramo): reglas aplazadas, `PREMATURE_SCHEMA_USE` y `SUBJECT_FLOOR_CHANGED`

Con el wire ya observado (§6q) se pueden por fin juzgar las dos reglas que D-95 aplazó.

### Qué se ha construido

- **`lab.assessor.WireAssessor`** (puro): juzga los hechos `SCHEMA_ID_FIRST_SEEN`/`RETIRED` de lineagefacts con la clasificación de cada versión (`AssessmentEngine.liveClassOf`) y el libro de rollouts.
  - **`PREMATURE_SCHEMA_USE`** (CRITICAL): una versión `BACKWARD_ONLY` aparece en el wire sin que hubiera, en ese instante, un rollout **de esa versión** que ya hubiera llegado a `READY`.
  - **`SUBJECT_FLOOR_CHANGED`**: el suelo real (versión viva más baja en el wire) cambia; motivos `FIRST_OBSERVATION`, `RETIRED_FROM_WIRE`, `VERSION_APPEARED`.
- **Contrato `assessments` v4** (`bss` id 66, `cdr` id 16): `SUBJECT_FLOOR_CHANGED` y su ranura. `PREMATURE_SCHEMA_USE` es una violación más (`ruleId` abierto), sin cambio de contrato.
- **`RolloutLedger`**: recuerda versión anunciada, `READY` y si se cerró por `COMPLETED`; `readyRollout(subject, versión, instante)`. **Corrección de un fallo del tramo anterior:** `ROLLOUT_ROLLED_BACK` no cerraba el intervalo, así que tras un rollback el subject seguía "cubierto" y un cambio BACKWARD posterior habría pasado por anunciado.
- **`AssessCommand`**: lee también `lineagefacts` (tras los hechos del SR, para tener las versiones ya clasificadas) y en vivo sondea ambos topics. `avro-assessor` gana `Read` sobre `lineagefacts`.

### Decisiones

| Id | Decisión | Motivo |
|---|---|---|
| D-149 | Los juicios del wire van en una clase aparte (`WireAssessor`) y **no suben `RULESET_VERSION`** | Añadir reglas solo rellena (D-92); `AssessmentEngine` sigue siendo función de hechos del SR |
| D-150 | `PREMATURE_SCHEMA_USE` existe **aunque no haya rollout**; complementa a `ROLLOUT_VIOLATION_DETECTED`, que solo existe con rollout | Un productor que usa una versión BACKWARD sin pedir rollout es el caso más grave y el rollout no lo vería |
| D-151 | La licencia es "hubo un rollout **de esa versión** en `READY` antes del primer uso". Sigue valiendo tras `COMPLETED`; un rollout cancelado o revertido solo hasta su cierre | Un tenant nuevo puede estrenar meses después una versión ya normalizada; revertida, vuelve a no estar autorizada |
| D-152 | El suelo es el mínimo de las versiones con ids vigentes (`FIRST_SEEN` − `RETIRED`); los ids huérfanos no cuentan; el primer suelo también se emite (`FIRST_OBSERVATION`) | Es la definición de `docs/01` §2.3; el primer hecho dice desde cuándo se conoce |
| D-153 | El suelo basado en rollouts completados (`docs/04`) **no** se implementa: solo el del wire | El wire es lo que realmente pueden encontrarse los consumidores; un rollout completado sin retirar los ids antiguos no sube el suelo real |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 140 (+6 `WireAssessorTest`, +2 libro de rollouts) |
| Historial real de `bss` | ✅ `quote`: suelo v1; `accountcreated`: suelo v6 y **`PREMATURE_SCHEMA_USE`** de la v6 (escenario 15: usada antes de READY) y de la v8 (escenario 16, primera ejecución: la petición de rollout se rechazó y nunca hubo rollout). Los usos tras `READY` (v10, v12, v14) **no** se denuncian |
| Ruta en vivo | ✅ un id nuevo en el wire → hecho de lineage → juicio del assessor en segundos |

### Aprendizajes y límites

1. **Una regla nueva puede dar un falso positivo que ya queda escrito.** La primera versión licenciaba solo mientras el rollout seguía abierto y denunció la v2 de `quote` (rollout completado hace tiempo) al verla en un tenant nuevo. Se corrigió (D-151), pero el juicio erróneo ya estaba en el topic de evaluaciones, que es append-only: queda como resto del lab (se recalcularía recreando el topic y relanzando `assessor-run`). Es la razón de fondo de que los juicios lleven `rulesetVersion` (D-119).
2. **La regla más estricta encontró un caso real** que la anterior tapaba: la v8 usada sin rollout.
3. **El suelo solo sube con lectura exhaustiva** (§6q): con muestras parciales nunca se emite `RETIRED_FROM_WIRE`. `SCHEMA_ID_RETIRED` y, por tanto, la subida del suelo siguen probados solo con tests.
4. **Sigue sin derivarse `UNKNOWN_REGISTRATION_ORIGIN`** (necesita quién registró el esquema: `ENSURE_TOPIC` de un operador de topics o el log de acceso del SR). Es la única regla de D-95 que queda.
5. **Un id huérfano** (otro contrato escribiendo en el topic) se detecta (`version` null) pero aún no genera juicio.

---

## 6u. Prueba en vivo del retiro de schema ids y del suelo real

Hasta aquí `SCHEMA_ID_RETIRED` y la subida del suelo solo estaban probados con tests (§6q, §6t). El escenario 17 los verifica contra un Kafka real.

### Cómo se probó (`scenarios/17-wire-retirement.sh`)

Subject `bss.sales.offer.v1` (v1 = id 38, v2 = id 39) con un único tenant topic, para que el suelo sea visible:

1. 3 mensajes con el id de la v1 y 3 con el de la v2 → dos `SCHEMA_ID_FIRST_SEEN` y `SUBJECT_FLOOR_CHANGED` (null → v1, `FIRST_OBSERVATION`).
2. Se borran los 3 primeros con `kafka-delete-records` (log start offset 3). **Muestra parcial (K=2): ningún hecho** (no se puede afirmar nada). **Lectura exhaustiva:** `SCHEMA_ID_RETIRED` del id 38 y `SUBJECT_FLOOR_CHANGED` v1 → v2 (`RETIRED_FROM_WIRE`).
3. Se borra el topic → `SCHEMA_ID_RETIRED` del id 39 y suelo v2 → null. Repetir no cambia nada.

### Qué salió de la prueba

- **Un hueco que los tests no veían:** al borrar un topic, sus ids no se retiraban nunca (el sampler solo mira topics que existen) y el suelo se quedaba atascado. Se corrigió: `WireProjection.observe(..., existing, ...)` retira los ids de un tenant topic que ya no existe (motivo "el topic ya no existe"). Sin saber qué topics existen (`existing = null`) no se retira nada. +2 tests (142).
- **`PREMATURE_SCHEMA_USE` sobre un caso real más:** la v2 de `offer` (rollout vencido en el escenario 11, nunca en READY) aparece en el wire y se denuncia, como corresponde.

### Decisiones

| Id | Decisión | Motivo |
|---|---|---|
| D-154 | Los ids de un tenant topic borrado se retiran con motivo propio | Un topic borrado no deja datos que un consumidor pueda encontrar; sin esto el suelo real no sube nunca tras un borrado |
| D-155 | En el lab, la "retención" se fuerza con `DeleteRecords` | Mismo efecto observable (sube el log start offset) y sin esperar al chequeo de retención del broker (`log.retention.check.interval.ms`, 5 min por defecto, no dinámico). La ruta por tiempo real no se ha ejecutado |

### Aprendizajes y límites

1. **La prueba en vivo encontró un fallo de diseño que 140 tests no habían visto**: los tests modelaban muestras, no el ciclo de vida de los topics. Mismo patrón que H-01.
2. **Lo parcial no afirma nada** quedó demostrado con datos reales: con K=2 sobre 3 mensajes vivos no sale ningún retiro aunque el id 38 ya no esté.
3. **El suelo por retiro depende de que el sampler lea la partición entera**: en producción, con topics grandes, K=200 casi nunca es exhaustivo y el suelo real no subirá solo. Hará falta un modo de lectura completa periódica o usar `listOffsets` por tiempo para acotar el id más antiguo sin leer todo (idea pendiente).
4. Con varios tenants el suelo es el mínimo entre todos: un tenant lento mantiene el suelo bajo aunque los demás hayan avanzado. Es el comportamiento buscado (lo que aún puede encontrarse).

---

## 6v. Opción D (sexto tramo): `topicfacts` hacia las evaluaciones

Hasta ahora `topicfacts` (§6r) solo se publicaba. Ahora el motor de evaluación lo cruza con el lineage y los rollouts.

### Qué se ha construido

- **`lab.assessor.TopicAssessor`** (puro, mismo patrón que `WireAssessor`): tres juicios, todos `POLICY_VIOLATION_DETECTED` (sin cambio de contrato ni de ruleset):
  - **`TOPIC_DELETED_WITH_CONSUMERS`** (WARNING): se borra un tenant topic con consumer groups aún vinculados a ese tenant (estado del lineage en ese instante).
  - **`TENANT_ADDED_DURING_ROLLOUT`** (WARNING): aparece un tenant nuevo (no la foto inicial) con un rollout abierto del subject: sus consumidores pueden no ser participantes.
  - **`UNBOUNDED_RETENTION`** (INFO): `retention.ms = -1`, al crear el topic o al cambiarlo.
- **`AssessCommand`**: el assessor lee también `topicfacts` (`avro-assessor` gana `Read`), mezcla los hechos de lineage y de topics por momento en la puesta al día, y en vivo sondea los cuatro topics (hechos del SR, lineage, topicfacts, rollouts).

### Decisiones

| Id | Decisión | Motivo |
|---|---|---|
| D-156 | Los juicios de topics van en una clase aparte (`TopicAssessor`) y no suben el ruleset | Mismo criterio que D-149 (D-92) |
| D-157 | **Se descarta** "retención por debajo del plazo de un rollout" (el ejemplo que yo mismo había dejado apuntado en §6r) | Acortar la retención hace que las versiones antiguas salgan antes del wire: acerca el suelo, no lo aleja. El riesgo para el sistema es la retención **infinita**, que impide que el suelo suba nunca (§6u) |
| D-158 | `TENANT_ADDED_DURING_ROLLOUT` se dispara con cualquier rollout abierto (APPROVED hasta el cierre), no solo antes de READY | Un tenant nuevo con productores y consumidores desconocidos es relevante mientras el rollout no haya terminado |
| D-159 | **Las evaluaciones aún no generan notificaciones**: el planificador solo consume eventos de rollout | Es una pieza aparte (a quién avisar de un juicio sin rollout); queda pendiente en vez de improvisarla |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 147 (+5 `TopicAssessorTest`) |
| **Escenario 18** (`coupon`, rollout abierto) | ✅ tenant `nimbus` nuevo con `retention.ms=-1` → `TENANT_ADDED_DURING_ROLLOUT` + `UNBOUNDED_RETENTION`; un group lo consume y el lineage lo vincula; se borra el topic con el group aún vinculado → `TOPIC_DELETED_WITH_CONSUMERS`; después el lineage lo desvincula; repetir no genera nada |

### Aprendizajes y límites

1. **Kafka borra los offsets de un group al borrar el topic**, así que el group se desvincula solo poco después. El juicio de borrado solo funciona si el lineage aún no ha visto esa desvinculación cuando se procesa `TOPIC_DELETED`.
2. **Carrera entre pollers**: `topics` y `lineage` son procesos independientes con su propio ciclo (5 s) y el `occurredAt` es el de la foto (D-142). Si el lineage desvincula al group *antes* de que `topics` vea el borrado, el aviso se pierde. Mitigarlo exigiría que el poller de topics informe del momento real (operador) o juzgar con una ventana hacia atrás; no se ha hecho.
3. **El test inicial falló por mi error, no por el código**: la segunda foto era "baseline" porque no sembré los hechos de la primera. Confirma D-139: el baseline depende de que existan hechos previos.
4. **Los juicios existen pero nadie se entera** (D-159): están en el topic de evaluaciones y en nada más. Es la brecha más visible que queda entre lo observado y lo notificado.
5. El `coordinate` en vivo habría añadido el group temporal `coupon-tmp` como participante `OBSERVED` del rollout abierto de `coupon` mientras estuvo vinculado (§6p): el lineage no distingue consumidores de prueba.

---

## 6w. Notificar los juicios sin rollout

Cierra la brecha que dejó §6v (D-159): las evaluaciones (`PREMATURE_SCHEMA_USE`, `TOPIC_DELETED_WITH_CONSUMERS`, `BREAKING_CHANGE`, `COMPAT_DRIFT`...) existían pero solo las veía quien leyera el topic.

### Qué se ha construido

- **`AssessmentNotificationPlanner`** (puro): de un `POLICY_VIOLATION_DETECTED` saca a quién avisar. `TemplateRenderer` gana la plantilla `ASSESSMENT` (qué pasó, **qué hacer** según la regla y detalles).
- **`NotifierCommand`**: lee también `assessments` (`avro-notifier` gana `Read`) y reutiliza el ciclo REQUESTED → RENDERED → DELIVERED/FAILED, con reintentos e idempotencia. `-Dnotify.assessments=false` lo apaga; `-Dnotify.assessmentMaxAgeHours` (24) acota la antigüedad.
- **`PREMATURE_SCHEMA_USE`** ahora lleva en `details.groups` los consumer groups vinculados al tenant afectado (el `WireAssessor` sigue también los hechos de lineage).

### Política de audiencias (por defecto; **provisional**, a revisar con gobierno: `docs/03` §10)

| Severidad | Recibe el aviso |
|---|---|
| CRITICAL | owner del dominio + gobierno (+ consumidores afectados) |
| WARNING | owner del dominio (+ consumidores afectados) |
| INFO | nadie (queda visible en el topic de evaluaciones) |
| Sin dominio (juicio global) | solo gobierno |

### Decisiones

| Id | Decisión | Motivo |
|---|---|---|
| D-160 | El notificador **lee evaluaciones** (matiza D-111: antes no las veía) | Es el único proceso que avisa; un segundo notificador duplicaría canal, reintentos e idempotencia |
| D-161 | Audiencia por severidad como arriba, más los consumidores que el propio juicio nombra (`details.groups`) | Lo acordado como punto de partida; los consumidores solo se avisan cuando se conocen |
| D-162 | Sin catálogo (fase 1), el owner es una dirección lógica `owner-<dominio>` | Un canal real la resolvería a un equipo; inventar contactos sería falso |
| D-163 | Solo juicios del ruleset vigente y observados hace menos de 24 h | Evita que la primera ejecución avise de todo el histórico. La frescura se mide por `observedAt` del juicio (cuándo lo produjo el motor) |
| D-164 | Convención de `rolloutId` en `notifications`: `assessment/<subject>` para avisos sin rollout | El contrato lo exige como string y es la clave de partición; cambiarlo a nullable no es compatible FORWARD. Queda documentado en vez de tocar el contrato |

### Resultado

| Comprobación | Resultado |
|---|---|
| Tests | ✅ 153 (+5 planificador, +1 `WireAssessor` con groups) |
| Historial real de `bss` | ✅ 17 juicios recientes → 26 avisos entregados: `owner-sales` (15), `owner-customers` (2), `platform-governance` (8, solo CRITICAL) y el consumidor `coupon-tmp` (`TOPIC_DELETED_WITH_CONSUMERS`, con qué hacer y detalles) |
| Idempotencia | ✅ repetir: 0 entregas nuevas; con `-Dnotify.assessments=false`, 0 juicios |

### Aprendizajes y límites

(Los de la primera versión; la agrupación de abajo responde al 1.)

1. **Avalancha en el primer arranque**: 15 avisos al owner de `sales` en una sola pasada (el historial de hoy del lab). Con la antigüedad acotada es soportable aquí, pero en producción hará falta agrupar (un resumen por subject y regla) y suprimir repeticiones.
2. **Los juicios anteriores a este cambio no llevan `groups`**: los `PREMATURE_SCHEMA_USE` ya publicados no avisaron a `crm-sync`. Solo los nuevos lo hacen (los juicios son append-only).
3. **Dos mapeos siguen sin resolverse** y son política de la organización: dominio → equipo owner y consumer group → equipo (el mismo problema que los participantes de un rollout, `docs/03` §10).
4. **La severidad como único criterio es tosca**: `TOPIC_DELETED_WITH_CONSUMERS` es WARNING pero para el consumidor afectado es lo más urgente. Quizá la audiencia deba depender de la regla, no solo de la severidad.
5. **Sin acuse**: estos avisos no tienen `ack`; son informativos. Si el owner debe responder (justificar un cambio) haría falta un ciclo parecido al de los rollouts.

### Agrupación de avisos por subject (segundo paso de §6w)

Respuesta a la avalancha (aprendizaje 1): los avisos no críticos se agrupan.

- **Unidad de agrupación: `subject × destinatario × ventana`.** Un resumen por cada combinación, con los juicios ordenados y agrupados por regla (el "qué hacer" sale una sola vez por regla). Plantilla `ASSESSMENT_DIGEST`.
- **Lo CRITICAL no se agrupa ni espera**: sale individual e inmediato.
- **El resumen sale al cerrarse la ventana** (`-Dnotify.assessmentWindowSeconds`, 900 por defecto), no antes: así su contenido es completo y su id (`subject`, destinatario, inicio de ventana) es idempotente aunque el notificador se ejecute muchas veces. Coste: hasta una ventana de retraso para lo no crítico.

| Id | Decisión | Motivo |
|---|---|---|
| D-165 | Agrupar por **subject + destinatario + ventana**, no solo por subject | Un subject con actividad continua generaría un aviso eterno con contenido cambiante; la ventana acota y hace el id estable |
| D-166 | CRITICAL fuera de la agrupación: individual e inmediato | Es raro y urgente (un uso prematuro puede romper consumidores ya); esperar a una ventana sería un mal compromiso |
| D-167 | El resumen espera al cierre de su ventana | Un resumen emitido a medias no se podría completar después: el id ya constaría como entregado |

Resultado con el historial real de `bss` (buzón aparte): los 9 avisos WARNING de `owner-sales` pasan a **5 resúmenes**, uno por subject (`coupon`, `credit`, `note`, `payment`, `voucher`); `coupon-tmp` recibe su resumen. 156 tests (+3 de agrupación).

Límites: varios CRITICAL seguidos sobre el mismo subject siguen llegando sueltos; no hay resumen **entre subjects** (un digest diario por owner sería el siguiente nivel); el reparto por regla sigue sin hacerse (aprendizaje 4).

---

## 7. Problemas encontrados

### P-01: `No route to host` hacia la IP de la VM desde VS Code (Fase 0)

- **Síntoma:** `kubectl --context colima-strimzi-lab get nodes` falla con `dial tcp 192.168.64.3:<puerto>: connect: no route to host`. `ping` también falla.
- **Diagnóstico:**
  - Dentro de la VM, k3s funciona: `colima ssh --profile strimzi-lab -- sudo k3s kubectl get nodes` muestra el nodo `Ready`.
  - En el Mac, la ruta sale por `bridge100` y la ARP de la VM está resuelta, así que la red es correcta.
  - Desde la terminal del usuario (fuera de VS Code), `nc -vz 192.168.64.3 <puerto>` **conecta**. Desde procesos lanzados por VS Code, **falla**.
- **Causa:** el permiso de **Red local** de macOS (Privacidad y seguridad, desde macOS 15). Si una aplicación no tiene ese permiso, macOS bloquea sus conexiones a IPs de la red local, incluida la red `192.168.64.0/24` de las VMs de Colima, y devuelve `EHOSTUNREACH`.
- **Solución:** Ajustes del Sistema → Privacidad y seguridad → Red local → activar **Visual Studio Code**, y después cerrar VS Code por completo (Cmd+Q) y volver a abrirlo.
- **Estado tras dar el permiso a VS Code:** desde la terminal integrada de VS Code (usuario) funciona, pero **la sesión de Claude Code sigue sin poder conectar** a `192.168.64.3`. El proceso `claude` parece necesitar su propio permiso de red local.
- **Rodeo aplicado (D-16):** Colima (`limactl`) reenvía la API de k3s a `127.0.0.1:<puerto>`, que no está sujeta al permiso de red local. El kubeconfig aislado `.lab/kubeconfig` apunta ahí. El certificado de k3s incluye `127.0.0.1`, así que TLS funciona sin cambios.
- **Actualización (Fase 2):** la suposición de que los NodePort no se reenviaban a `localhost` era **incorrecta**: lima sí los reenvía (`*:32100`, `*:32101`). Eso permitió D-34, que elimina la dependencia de la IP de la VM también para Kafka.
- **Por qué afecta al laboratorio:** `--network-address` (D-04) da a la VM una IP propia, imprescindible para el listener externo de Kafka que usará el Watcher. El plan B (sin IP propia, port-forwarding a `localhost`) funcionaría para kubectl, pero complica los *advertised listeners*.

### P-02: el primer despliegue del Schema Registry supera el timeout (Fase 1)

- **Síntoma:** `make bss-sr` falla con `timed out waiting for the condition`. El pod se queda en `ContainerCreating` con el evento `Pulling image`.
- **Causa:** la imagen `confluentinc/cp-schema-registry:7.9.11` pesa varios cientos de MB y Docker Hub sirvió a ~3 MB/s. No es un error de configuración.
- **Diagnóstico útil:** `colima ssh --profile strimzi-lab -- sudo ctr -n k8s.io content active` muestra las capas en descarga y su tamaño. (En Colima con runtime containerd, k3s usa `/run/containerd/containerd.sock`, no el socket propio de k3s.)
- **Solución:** timeout del rollout ampliado a 20 minutos. Las siguientes veces la imagen ya está en la VM.

### P-03: la IP de la VM queda fija en el listener externo (Fase 2) — **resuelto por D-34**

> Con D-34 el broker anuncia `127.0.0.1` y la IP de la VM ya no aparece en el YAML. Se conserva el texto como registro.

- **Contexto:** D-32 fija `192.168.64.3` en `advertisedHost` y `alternativeNames` para que el certificado del broker sea válido desde el Mac.
- **Riesgo:** si Colima asigna otra IP a la VM (p. ej. tras borrarla y recrearla), los clientes del Mac fallarán: el broker anunciará la IP antigua y el certificado no coincidirá.
- **Cómo detectarlo:** comparar `colima list` (columna ADDRESS) con `kubectl get kafka bss -n bss -o jsonpath='{.status.listeners[?(@.name=="external")].bootstrapServers}'`.
- **Solución:** actualizar la IP en `infra/clusters/bss/kafka.yaml`, `make bss` (Strimzi regenera el certificado y reinicia el broker) y `make bss-certs`.

### P-04: la terminal de VS Code sigue sin alcanzar la IP de la VM (Fase 2)

- **Síntoma:** `kcat -F .lab/certs/bss/avro-watcher/kcat.conf -L` desde la terminal integrada de VS Code falla con `Connect to ipv4#192.168.64.3:32100 failed: No route to host (after 1ms…)`, a pesar de haber concedido a VS Code el permiso de Red local (P-01).
- **Descartado en el lado del cluster:** desde dentro de la VM, `192.168.64.3:32100/32101` responden. La NetworkPolicy de Strimzi permite 9094 desde cualquier origen. Las reglas `REJECT` de kube-router usan `icmp-port-unreachable`, que daría *Connection refused*, no *No route to host*.
- **Conclusión:** bloqueo de macOS a procesos lanzados desde la terminal integrada de VS Code. No se ha confirmado la causa exacta (atribución del permiso entre VS Code y sus procesos auxiliares).
- **Solución:** D-34. Los clientes del Mac usan `127.0.0.1`, que Colima reenvía a la VM sin pasar por el permiso de Red local. Funciona desde la sesión de Claude Code y **confirmado por el usuario desde la terminal de VS Code** (kcat: metadata y lectura de `_schemas`).

---

## 8. Comandos útiles y seguridad

- **Nunca** ejecutar `kubectl` o `helm` sin `--context colima-strimzi-lab` / `--kube-context colima-strimzi-lab` para cosas del laboratorio.
- Imágenes dentro de la VM: `colima nerdctl --profile strimzi-lab -- --namespace k8s.io images`.
- Shell en la VM: `colima ssh --profile strimzi-lab`.
- Parar sin perder estado: `make lab-stop`. Borrar todo: `make lab-delete`.
- **Retomar tras `make lab-stop`:** `make lab-up` arranca la VM y regenera `.lab/kubeconfig`, porque el puerto de la API cambia en cada arranque. Los certificados de `.lab/certs/` siguen valiendo: las CAs viven en los Secrets del cluster.
- **Targets por cluster:** `make <target> C=cdr`; sin `C`, se aplica a `bss` (D-57). Lista completa: `make help`.
- `make bss-sr-forward` (port-forward a `:18081`) quedó **obsoleto** con D-39: el SR está en `localhost:32181`.
- Contar los records de `_schemas` sin pasar por el toolbox: `kcat -F .lab/certs/<c>/avro-watcher/kcat.conf -C -t _schemas -p 0 -o beginning -e -q -f '%o\n' | wc -l`.

---

## 9. Estado al cierre (2026-11-10) y pendientes

### Estado del laboratorio

| Elemento | Estado |
|---|---|
| VM `strimzi-lab` | Encendida (12/11). 2 clusters (`bss`, `cdr`) en Kafka **4.0.0**, `metadata.version 4.0-IV3`, `group.version` 0 |
| Watchers | Parados (12/11; el escenario 09 los arrancó y los paró): `_schemas` termina en el offset 476 (`bss`) y 420 (`cdr`). Los topics de hechos se recrearon el 12/11 y llevan una foto con texto de esquema; al arrancar retoman en caliente (v0.4) |
| Contrato | `schemafacts`: `bss` v4 (id 14), `cdr` v3 (id 4). `assessments` v4: `bss` id 66, `cdr` id 16. `rolloutevents` v1: `bss` id 35, `cdr` id 8. `notifications` v1: `bss` id 40, `cdr` id 9. `lineagefacts` v2: `bss` id 52, `cdr` id 12. `rolloutevents` v3: `bss` id 57, `cdr` id 15. `topicfacts` v1: `bss` id 56, `cdr` id 14 |
| `_schemas` | Configuración por defecto (los escenarios 04, 05 y 07 la restauran al terminar) |
| Restos de pruebas | Rollouts de prueba en `bss.platform.rolloutevents.v1` (escenario 11: `bss.sales.quote` completado y `bss.sales.offer` vencido; para repetir el escenario hay que recrear el topic, porque un subject solo admite un rollout activo). Subjects del escenario 09 (`bss.sales.payment/refund/chargeback`). Topic `bss.platform.schemafacts.v1.coldtest` y su subject (escenario (d)). Subjects de prueba: `bss.lab.*`, `cdr.lab.upgrade.v1-value`, `*.shared.customer.v1-value`. Se pueden dejar o borrar |

### Pendientes

**Watcher**
- Testcontainers para pruebas de integración automáticas (D-13, D-47).
- El checkpoint lee el topic de hechos entero al arrancar (D-38): en producción, una vista compactada del último estado por clave o leer solo la cola de cada partición.
- Hard delete con el Watcher parado más que `delete.retention.ms`: solo se resuelve consultando la API REST del SR (§6f, aprendizaje 3).
- kafka-clients 4.0 en el Watcher (D-70).
- `previousVersion` "viva" además de la numérica (§6d, aprendizaje 5).

**Assessments**
- Procesos en vivo (motor, coordinador, notificador): leer solo la cola de los topics en vez de enteros (D-90, D-121); control de concurrencia o API única para las órdenes (§6o, aprendizaje 3); desplegarlos como Deployments en el cluster en vez de en el Mac.
- Opción D pendiente: decidir la audiencia por regla y, si hace falta, un digest por owner entre subjects (§6w); mapeo dominio → equipo y group → equipo (política); carrera entre pollers de topics y lineage (§6v), umbrales de lag por subject, juicio de ids huérfanos, lectura completa periódica o por tiempo para que el suelo suba con topics grandes (§6u). `SCHEMA_ID_RETIRED` ya probado en vivo (§6u), la ruta por retención temporal no.
- Lineage: `RESTARTED` y versión de lector, no derivables con AdminClient (§6p).
- Reglas aplazadas (D-95): `SUBJECT_FLOOR_CHANGED` y `PREMATURE_SCHEMA_USE` hechas en §6t; queda `UNKNOWN_REGISTRATION_ORIGIN` (necesita saber quién registró).
- ~~Cruzar `UNANNOUNCED_BACKWARD_CHANGE` con los rollouts~~ (hecho en §6o, D-117).
- Mover `ClassifyCommand`/`AssessCommand` fuera de `lab.avrowatcher` cuando se separen los módulos.
- Foto a demanda del Watcher para rellenar el texto de los hechos anteriores a la v4 (D-77).
- Decidir si `doc` debe formar parte de `contentFingerprint` (D-76).

**Decisiones de plataforma** (para la organización)
- `min.compaction.lag.ms` en `_schemas` (D-51).
- Activar o no las *features* de Kafka 4.0 (KIP-848, `group.version`) tras el upgrade (D-71).
- Si los clusters comparten CA de clientes, el mismo DN tiene permisos en todos (§6e, aprendizaje 3).

**Siguientes piezas del sistema** (solo diseñadas)
- Lineage: inventario de consumer groups y productores (necesita `Describe` sobre los topics, aprendizaje 7 de la Fase 2).
- `topicfacts` (poller de AdminClient o futuro operador).
- Capa de coordinación: hecha en lo que permite la fase 1 (§6m); pendientes en §6m (cruce con assessments, modo en vivo, multi-cluster).
- Notificaciones: hechas (§6n); pendientes en §6n (modo en vivo, agente, canales reales).

