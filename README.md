# avro-schema-rollout-operator

*[English summary](README.en.md)*

Un operador de Kubernetes para **coordinar cambios incompatibles de esquemas Avro en Kafka**: cuando un productor
necesita un cambio que rompe a los consumidores, todos actualizan primero, confirman, y el productor publica en una
fecha acordada. Todo lo que pasa queda como eventos en Kafka.

> Proyecto personal y privado. No publicar ni compartir.

---

## El problema

Una plataforma de Kafka con Schema Registry suele imponer compatibilidad **FORWARD**: el productor puede evolucionar
el esquema y los consumidores con el esquema antiguo siguen leyendo. Es seguro, pero a veces hace falta un cambio
**BACKWARD**, por ejemplo quitar un campo sin valor por defecto: los lectores antiguos lo esperan y fallarían. Ese
cambio solo es seguro si **todos los consumidores actualizan antes** de que el productor escriba con la versión nueva.

Sin coordinación, eso se resuelve con correos y confianza. Este proyecto lo convierte en un proceso con estado:

```
 productor                plataforma                              consumidores
 ─────────                ──────────                              ────────────
 SchemaRollout ───────►   ¿quién lee este subject? (lineage)
 "v2 en la fecha D"       anuncio a cada participante  ─────────►  actualizan su lector
                                                       ◄─────────  SchemaRolloutAck
                          ¿el lector nuevo lee v2? (se verifica)
                          todos confirmados ──► READY
 publica con v2 ───────►  lo ve en el wire ──► liberado
                          lag y groups vigilados ──► cerrado (o rollback)
```

Y si alguien registra un cambio BACKWARD sin rollout, o escribe con la versión nueva antes de tiempo, la plataforma lo
detecta y avisa.

**Restricción de diseño:** solo metadata nativa de Kafka y del Schema Registry (`_schemas`, consumer groups, ACLs,
schema ids en el wire). Sin CMDB ni catálogos externos.

**Caso de partida (hipotético).** El proyecto nace de un escenario imaginario: una organización con varios clusters
de Kafka sobre Kubernetes (Strimzi), política FORWARD estricta, topics `<cluster>.<dominio>.<subject>.<versión>.<tenant>`
con un topic por tenant (nimbus, koala, zafiro) y ningún catálogo de equipos. El laboratorio lo reproduce con dos
clusters, `bss` y `cdr`.

---

## Cómo funciona

Seis procesos por cluster de Kafka. Cada uno lee eventos, decide y publica hechos nuevos en topics Avro del mismo
cluster: Kafka es la fuente de verdad, no hay base de datos.

| Proceso | Lee | Publica |
|---|---|---|
| **watcher** | `_schemas` (sin consumer group) | `schemafacts`: cada alta, borrado o cambio de compatibilidad |
| **lineage** | consumer groups, ACLs, productores activos, schema ids en el wire | `lineagefacts`: quién produce y quién consume cada subject |
| **topics** | metadata de los topics | `topicfacts`: altas, bajas y cambios de los topics por tenant |
| **assessor** | los tres anteriores | `assessments`: juicios de política (BACKWARD sin rollout, uso prematuro…) |
| **coordinator** | órdenes, acks y todo lo anterior | `rolloutevents`: la vida de cada rollout (event sourcing) |
| **notifier** | assessments y rollouts | `notifications`: anuncios, recordatorios D-7/D-3/D-1, avisos |

El **operador** es la interfaz para las personas. Un `SchemaGovernance` por cluster despliega los seis procesos con su
identidad (`KafkaUser`), sus topics (`KafkaTopic`) y sus contratos. Las órdenes son recursos:

```yaml
apiVersion: avrorollout.pablo-terrobav.github.io/v1alpha1
kind: SchemaRollout
metadata: { name: quote-v2, namespace: equipo-sales }
spec:
  governanceRef: { name: bss, namespace: bss }
  subject: bss.sales.quote.v1-value
  releaseDate: "2026-12-15T09:00:00Z"   # la fecha D
  owner: equipo-sales
  reason: "quitar legacyNote"
  participants: { auto: true }        # los consumidores salen del lineage
```

| Recurso | Lo crea | Para |
|---|---|---|
| `SchemaGovernance` (`sgov`) | la plataforma | desplegar la plataforma de un cluster de Kafka |
| `SchemaRollout` (`srol`) | el productor | pedir el cambio; ampliar la fecha, liberar o revertir cambiando el `spec` |
| `SchemaRolloutAck` (`sack`) | cada consumidor | confirmar, con su esquema de lector (se verifica) o declarado |
| `SchemaRolloutWaiver` (`swaiv`) | gobierno | dispensar a un participante, con justificación |

El `spec` es la orden, los eventos de Kafka son los hechos aceptados y el `status` es su proyección.

---

## Cuatro formas de usarlo

| Ruta | Para qué | Necesita | Tiempo |
|---|---|---|---|
| [1. Probarlo](#1-probarlo-docker-compose) | Ver la idea funcionando | Docker | ~15 min |
| [2. En Kubernetes](#2-en-kubernetes-kind-strimzi-y-el-operador) | El operador, con mTLS y ACLs | Docker, kind, kubectl, helm | ~1 h |
| [3. Desarrollar](#3-desarrollar) | Cambiar el código con red de seguridad | Java 21, Maven, Docker | — |
| [4. Experimentos](#4-experimentos) | Lo que se descubrió por el camino | La ruta 2 | — |

`make` (o `make help`) lista todos los comandos agrupados por ruta. En un Mac con Colima, `make colima-up` arranca un
perfil propio (`testcontainers`), aparte del `default`; `make` lo usa si existe y, si no, el Docker del sistema.
`make docker-info` dice cuál, y `DOCKER_SOCKET=unix:///ruta/docker.sock` lo cambia.

### 1. Probarlo (Docker Compose)

Kafka, el Schema Registry y los seis procesos en contenedores. Cada demostración termina en ✅ o ❌ comprobando lo que
el sistema ha publicado.

```bash
make demo-up        # arranca la pila (la primera vez construye la imagen: ~2 min)
make demo           # las cinco demostraciones (~5 min); una sola: make demo-2
make demo-status    # estado de los rollouts
ls .demo/outbox/    # los avisos que ha recibido cada persona
make demo-down      # para y borra los datos
```

| # | Demostración |
|---|---|
| 1 | Excepción BACKWARD sin rollout: se denuncia y se avisa al dueño |
| 2 | Rollout completo: participantes del lineage, un ack rechazado, READY, liberación vista en el wire, cierre automático |
| 3 | Uso prematuro: el productor escribe con la versión nueva antes de que confirmen |
| 4 | Rollback: un consumidor se queda atrás tras liberar y el productor revierte |
| 5 | Plazo vencido y ampliación |

### 2. En Kubernetes (kind, Strimzi y el operador)

Lo que Compose no tiene: Strimzi, mTLS, una identidad con ACLs por proceso, varios clusters de Kafka y el operador.

```bash
make lab-up operator        # el cluster de kind y el Cluster Operator de Strimzi
make cluster-all C=bss      # Kafka, usuarios, Schema Registry, toolbox y topics (C=cdr para el segundo)
make rollout-operator       # el operador: CRD (generados desde el código), RBAC y Deployment
make governance C=bss       # la plataforma de bss, desplegada por el operador
make cluster-all governance C=cdr   # el segundo cluster, con su plataforma: el mismo operador gobierna los dos
make lab-demo-k8s           # ocho demostraciones con recursos (las cinco de arriba, dispensa y borrado, dos clusters, y tras un rollout completado)
KUBECONFIG=.lab/kubeconfig kubectl get sgov,srol,sack,swaiv -A
make lab-stop               # parar sin perder estado (make lab-up lo vuelve a arrancar)
```

**Seguridad:** `kubectl` y `helm` usan siempre `.lab/kubeconfig`, que solo tiene el contexto del lab, y fijan ese
contexto de forma explícita. kind se crea con `--kubeconfig .lab/kubeconfig`, así que el kubeconfig global (que puede
apuntar a clusters reales) no se lee ni se modifica.

### 3. Desarrollar

```bash
make build          # compila, pasa los tests unitarios y genera cli/target/avro-schema-rollout.jar
make it             # además, los tests de integración (Testcontainers: Kafka y Schema Registry reales)
```

Cinco módulos Maven: `contract` (clases generadas de los `.avsc`), `core` (los motores, sin Kafka: Maven lo
garantiza), `runtime` (la E/S con Kafka, un proceso por paquete), `operator` y `cli`.

### 4. Experimentos

[`experiments/`](experiments/) guarda los 18 experimentos con los que se construyó el sistema contra el lab:
compactación de `_schemas`, soft-deletes, huecos de offsets, el wire, el lineage… Lanzan los procesos desde la
máquina, contra el listener externo. Se ejecutan una vez, en orden, sobre un lab recién creado y sin `SchemaGovernance`;
el procedimiento está en [`experiments/README.md`](experiments/README.md).

---

## Estado

Funciona de punta a punta en el laboratorio, pero **no está pensado para producción**: es un proyecto para explorar el
diseño.

- Los seis procesos, el operador y sus cuatro recursos, con 231 tests unitarios y 26 de integración (también de los procesos en vivo).
- Probado con Strimzi 0.47, Kafka 4.0 y Confluent Schema Registry 7.9.
- CI con GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)): los tests, el chart y las
  demostraciones de Compose en cada cambio, y las del operador en kind cada semana. Los cuatro trabajos son objetivos
  de `make`.
- El operador se instala con un chart de Helm ([`charts/`](charts/avro-schema-rollout-operator/)).
- Pendiente: los canales de notificación reales (hoy, un buzón en ficheros) y publicar la imagen y el chart.

---

## Documentación

| | |
|---|---|
| [`docs/guia/`](docs/guia/) | **La guía**: el problema, cómo funciona, los recursos, los contratos y las rutas en detalle |
| [`docs/diario/`](docs/diario/) | El diario de diseño y del laboratorio (01–08), tal como se escribió. Historia: el estado actual está en la guía |
| [`docs/diario/06-resumen-decisiones.md`](docs/diario/06-resumen-decisiones.md) | Las decisiones D-01…D-167, por temas |

El orden de lectura recomendado está en [`docs/README.md`](docs/README.md).

---

## Licencia

[Apache-2.0](LICENSE). Las imágenes de Confluent Schema Registry que usan el lab y las demostraciones se descargan de
su registro y no se redistribuyen; tienen su propia licencia (Confluent Community License).
