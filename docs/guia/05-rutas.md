# 5. Las rutas

[Guía](../README.md) · [1. El problema](01-el-problema.md) · [2. Cómo funciona](02-como-funciona.md) ·
[3. Los recursos](03-recursos.md) · [4. Los contratos](04-contratos.md) · **5. Las rutas**

Cuatro formas de usar el proyecto. Cada una tiene su grupo en `make help` y su fichero de objetivos:

| Ruta | Para qué | Necesita | Objetivos |
|---|---|---|---|
| [1. Probarlo](#ruta-1-probarlo-docker-compose) | Ver la idea funcionando | Docker, `make`, `bash`, `curl` | `make/compose.mk` |
| [2. En Kubernetes](#ruta-2-en-kubernetes-kind-strimzi-y-el-operador) | El operador, con Strimzi, mTLS y ACLs | Lo anterior, `kind`, `kubectl` y `helm` | `make/lab.mk`, `make/operator.mk` |
| [3. Desarrollar](#ruta-3-desarrollar) | Cambiar el código con red de seguridad | Java 21, Maven y Docker | `make/dev.mk` |
| [4. Experimentos](#ruta-4-experimentos) | Repetir lo que se investigó | La ruta 2, Java 21 y `jq` | `experiments/experiments.mk` |

## Antes de empezar: qué Docker se usa

`make` decide qué Docker usar, por este orden:

1. `DOCKER_SOCKET=unix:///ruta/docker.sock`, si se pasa.
2. El perfil `testcontainers` de Colima, si existe (un Mac). Gana al `DOCKER_HOST` del entorno a propósito: otro perfil
   de Colima puede tener cosas que no hay que tocar.
3. El del entorno: `DOCKER_HOST`, o el Docker del sistema (Linux, un CI, Docker Desktop).

`make docker-info` dice cuál usaría y si responde. En un Mac con Colima, `make colima-up` crea y arranca el perfil
`testcontainers` (4 CPU, 8 GB), y `make colima-down` lo para (con él se paran el lab y Compose).

---

## Ruta 1. Probarlo (Docker Compose)

Kafka (KRaft, un nodo), el Schema Registry y los seis procesos en contenedores, sin mTLS y con tiempos cortos
(configuración en `config/compose/`). La imagen de la plataforma se construye con un `Dockerfile` de varias etapas: no
hace falta Java en la máquina.

```bash
make demo-up        # arranca la pila (la primera vez construye la imagen: ~2 min)
make demo           # las cinco demostraciones (~5 min)
make demo-2         # o una sola
make demo-status    # estado de los rollouts
make demo-logs      # los logs de los seis procesos
make demo-down      # para y borra los datos (topics, Schema Registry y buzón)
```

**Qué ver:**

- Cada demostración (`demos/0N-*.sh`) cuenta lo que hace paso a paso y comprueba cada efecto esperando el evento que
  debe aparecer (modo `await`: ✅ o ❌). Al final, un resumen.
- **El buzón**: `.demo/outbox/` tiene un fichero por destinatario con los avisos que ha recibido (anuncios,
  recordatorios, "ya puedes liberar"…).
- El Schema Registry queda en `http://127.0.0.1:18081` (puerto en `.env`).

| # | Demostración | Lo que enseña |
|---|---|---|
| 1 | Excepción BACKWARD sin rollout | El juicio `UNANNOUNCED_BACKWARD_CHANGE` y el resumen al dueño del dominio |
| 2 | Rollout completo | Participantes del lineage, un ack rechazado y corregido, READY, liberación vista en el wire, cierre automático |
| 3 | Uso prematuro | `ROLLOUT_VIOLATION_DETECTED` y `PREMATURE_SCHEMA_USE`; el rollout sigue |
| 4 | Rollback | Un consumidor con lag tras liberar, sin cierre automático, y la reversión |
| 5 | Plazo vencido | `ROLLOUT_OVERDUE` con el reloj simulado y la ampliación |

---

## Ruta 2. En Kubernetes (kind, Strimzi y el operador)

Lo que Compose no tiene: Strimzi, mTLS, una identidad con ACLs por proceso (`KafkaUser`), el Topic Operator, varios
clusters de Kafka y el operador. Todo en **kind** (Kubernetes en Docker), igual en Linux, en un Mac o en un CI. Conviene
dar a Docker 8 GB.

```bash
make lab-up operator        # el cluster de kind (schema-lab) y el Cluster Operator de Strimzi 0.47
make cluster-all C=bss      # Kafka 4.0 (KRaft, un nodo), usuarios, Schema Registry, toolbox y topics
make rollout-operator       # construye la imagen, la carga en kind e instala el operador con su chart de Helm
make governance C=bss       # aplica infra/operator/governance-bss.yaml: el operador despliega la plataforma
make cluster-all governance C=cdr   # el segundo cluster de Kafka y su plataforma, con el mismo operador
make lab-demo-k8s           # ocho demostraciones con recursos (~13 min); una sola: make lab-demo-k8s-2
```

Las demostraciones van contra `bss`; `LAB_CLUSTER=cdr make lab-demo-k8s-2` lanza una contra `cdr`. La 7 usa los dos a
la vez: el mismo subject salvo el prefijo, los mismos consumer groups y el mismo namespace de equipo en cada cluster, y
comprueba que los rollouts, los acks y los avisos no se mezclan, y que quitar la plataforma de uno no toca la del otro.
Con las dos plataformas, el nodo de kind usa unos 5 GB.

Tras cambiar el código, `make rollout-operator` reconstruye la imagen y reinicia el operador, pero la plataforma de
cada cluster y su `checker` siguen con la imagen de antes (la etiqueta `:dev` no cambia): `make platform-restart C=bss`
(y `C=cdr`) los reinicia y espera a que estén en vivo. Con un `checker` viejo, las comprobaciones de un campo nuevo del
contrato fallan: lo lee con el contrato anterior, que no lo tiene.

Si el Mac se duerme, el lab se congela entero y sigue al despertar: las demostraciones aguantan, pero tardan lo que
dure el reposo. En una ejecución larga, `caffeinate -i make lab-demo-k8s` lo evita.

**Qué ver:**

```bash
export KUBECONFIG=$PWD/.lab/kubeconfig
kubectl get sgov -n bss                        # PHASE Ready, COMPONENTS 6/6
kubectl get srol,sack,swaiv -A                 # los recursos de las demostraciones y su fase
kubectl get srol -A -o yaml | less             # el status: participantes, mensaje, último rechazo
make platform-logs C=bss                       # los logs de los seis procesos
make rollout-operator-logs                     # los del operador
make status                                    # nodos, pods y consumo
```

Las demostraciones son las cinco de la ruta 1, con las órdenes como recursos (`kubectl apply` y `kubectl patch`), más
una sexta con lo que solo tiene el operador: una dispensa (`SchemaRolloutWaiver`), `released: true` en el `spec` y
borrar un rollout activo; la séptima, con los dos clusters; y la octava, lo que cambia tras un rollout completado: un
cambio inocente posterior no se denuncia y borrar la versión de antes del rollout es limpieza
([4](04-contratos.md#assessments-los-juicios)). Cada paso se comprueba dos veces: en el `status` del recurso y en los eventos de Kafka.

**El segundo cluster.** `make cluster-all C=cdr` crea `cdr` con sus propios puertos. Para tener allí la plataforma hace
falta un `SchemaGovernance` como el de `bss`. `scripts/new-cluster.sh` genera los manifiestos y la configuración de un
cluster nuevo a partir de `bss`.

**Puertos en la máquina** (solo `127.0.0.1`):

| Cluster | Kafka (listener externo, mTLS) | Schema Registry |
|---|---|---|
| `bss` | 32100 | 32181 |
| `cdr` | 32200 | 32281 |

**Parar y borrar:**

```bash
make lab-stop       # para el cluster sin perder estado; make lab-up lo vuelve a arrancar
make lab-delete     # lo borra todo (irreversible)
```

**Seguridad.** `kubectl` y `helm` usan siempre `.lab/kubeconfig`, que solo tiene el contexto del lab, y además fijan ese
contexto de forma explícita. kind se crea con `--kubeconfig .lab/kubeconfig`, así que el kubeconfig global (que puede
apuntar a clusters reales) no se lee ni se modifica. `make kubeconfig` lo regenera si hace falta.

---

## Ruta 3. Desarrollar

```bash
make build          # compila los cinco módulos, pasa los unitarios y genera cli/target/avro-schema-rollout.jar
make it             # además, los tests de integración (Testcontainers: Kafka y Schema Registry reales)
```

| Módulo | Qué tiene | Depende de |
|---|---|---|
| `contract` | Las clases generadas de `contract/avro/*.avsc` (sin código propio) | — |
| `core` | Los motores puros: proyecciones, clasificación, reglas, rollouts, avisos. Sin Kafka: Maven lo garantiza | `contract` |
| `runtime` | La E/S con Kafka: un `*Process` por proceso (leer, llamar al motor, publicar), `setup` y `await` | `core` |
| `operator` | Los CRD y sus reconciliadores (Java Operator SDK) | `runtime` |
| `cli` | `Main`: todos los modos en un solo jar (`avro-rollout <modo>`) | todos |

**Los tests:**

- **Unitarios** (`contract`, `core`, `operator`, `runtime`): el historial de los contratos, los motores con volcados
  reales de `_schemas` como fixtures, las piezas puras del operador (`GovernanceManifests`, `RolloutReconciliation`) y
  la señal de parada de los procesos en vivo (`Stop`).
- **Integración** (`runtime`, `*IT`): cada proceso contra un Kafka y un Schema Registry reales, en Docker, con las
  mismas imágenes que Compose (`.env`). En modo «una vez» y **en vivo**: el assessor y el Watcher en su hilo
  (`AssessorLiveIT`, que comprueba además que el vivo y el lote publican lo mismo, y `WatcherLiveIT`), y los seis a la
  vez con un rollout hasta `COMPLETED` por la vigilancia (`PlatformLiveIT`). Cada clase usa su propio cluster lógico
  (un prefijo en sus topics y subjects): `LabContainers.cluster()` falla si dos piden el mismo. `make it` tarda unos
  tres minutos.
- **De extremo a extremo**: las demostraciones de las rutas 1 y 2.

**El CI** ([`.github/workflows/ci.yml`](../../.github/workflows/ci.yml)) ejecuta lo mismo con los mismos objetivos:
`make it` (con `make chart-crds-check`), `make chart-lint` y `make demo-up demo` en cada push y cada PR, y la secuencia de la ruta 2 hasta `make lab-demo-k8s` a mano y
cada semana. Esta última monta solo `bss` y se salta la demostración 7 (`DEMOS_SKIP=07`), que necesita los dos clusters:
el runner de un repositorio privado tiene 2 CPU y no los aguanta. Si algo falla, `make ci-diagnostics` vuelca en `ci-diagnostics/` el estado y los logs de Compose y del
lab (sin seguir los logs), y el CI lo guarda como artefacto. En local sirve igual cuando una demostración falla.

**Dónde tocar:** una regla nueva va en `core` (`assessor/`) y no cambia el contrato, porque `ruleId` es abierto. Un
tipo de evento nuevo es una ranura y un símbolo nuevos en el `.avsc` ([4](04-contratos.md#las-convenciones)) y una
copia en `contract/history/` (si falta, `ContractHistoryTest` lo dice y da el nombre). Una orden nueva del operador pasa por `RolloutReconciliation`.

---

## Ruta 4. Experimentos

[`experiments/`](../../experiments/) guarda los 18 experimentos con los que se construyó el sistema: compactación de
`_schemas`, soft deletes, huecos de offsets, arranques en frío, el wire, el lineage, los topics… Lanzan los procesos
**desde la máquina** contra el listener externo del lab, como se hizo al construirlo, y miran lo que pasa: no se
comprueban solos.

Se ejecutan **una vez, en orden, sobre un lab recién creado y sin `SchemaGovernance`** (si no, correrían dos copias de
cada proceso con la misma identidad; los objetivos de esta ruta se niegan a arrancar). El procedimiento, qué enseña
cada uno y qué hace falta tener en marcha está en [`experiments/README.md`](../../experiments/README.md).

---

Volver a la [guía](../README.md). Cómo se construyó cada ruta está en el diario: [`08`](../diario/08-fases.md), fases 3
a 5.
