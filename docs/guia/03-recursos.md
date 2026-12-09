# 3. Los recursos

[Guía](../README.md) · [1. El problema](01-el-problema.md) · [2. Cómo funciona](02-como-funciona.md) ·
**3. Los recursos** · [4. Los contratos](04-contratos.md) · [5. Las rutas](05-rutas.md)

Cuatro recursos de Kubernetes, todos en el grupo `avrorollout.pablo-terrobav.github.io`, versión `v1alpha1` y con
namespace. Los CRD se generan desde las clases Java del módulo `operator` (paquete `operator.crd`); el propio jar los
imprime con `avro-rollout crds`.

| Recurso | Corto | Dónde vive | Lo crea |
|---|---|---|---|
| [`SchemaGovernance`](#schemagovernance) | `sgov` | El namespace del `Kafka` de Strimzi | El equipo de plataforma |
| [`SchemaRollout`](#schemarollout) | `srol` | El namespace del productor | El equipo productor |
| [`SchemaRolloutAck`](#schemarolloutack) | `sack` | El namespace del consumidor | Cada equipo consumidor |
| [`SchemaRolloutWaiver`](#schemarolloutwaiver) | `swaiv` | El namespace de gobierno | Gobierno |

Repartirlos por namespaces es lo que permite que **el RBAC de Kubernetes decida quién puede qué**: un equipo consumidor
puede crear `SchemaRolloutAck` en su namespace y nada más. Las referencias entre recursos (`governanceRef`,
`rolloutRef`) llevan `name` y `namespace`; si falta el namespace, se toma el del recurso que referencia.

En todos, el `status` lleva `observedGeneration` y `conditions`, y se actualiza solo (unos segundos por detrás de Kafka).

```bash
KUBECONFIG=.lab/kubeconfig kubectl get sgov,srol,sack,swaiv -A
```

---

## SchemaGovernance

La plataforma de un cluster de Kafka. El operador genera y mantiene, cada minuto y de forma idempotente:

- un `ConfigMap` con la configuración y un `Deployment` por proceso (seis). Un hash de la configuración va en el pod:
  si cambia, los procesos se reinician;
- el `KafkaUser avro-operator`, la identidad del operador para ese cluster;
- los `KafkaTopic` de plataforma que falten. No llevan propietario: **borrar el gobierno no borra los hechos**;
- los contratos de esos topics, registrados en el Schema Registry.

```yaml
apiVersion: avrorollout.pablo-terrobav.github.io/v1alpha1
kind: SchemaGovernance
metadata: { name: bss, namespace: bss }
spec:
  cluster: bss
  kafkaRef: bss
  schemaRegistryUrl: http://schema-registry.bss.svc:8081
  image: avro-schema-rollout:dev
  settings:
    rollout.minNoticeBusinessDays: "10"
```

| Campo del `spec` | Obligatorio | Qué es |
|---|---|---|
| `cluster` | Sí | Nombre lógico del cluster: el prefijo de los topics de plataforma (`<cluster>.platform.*`) |
| `kafkaRef` | Sí | El recurso `Kafka` de Strimzi, en este namespace |
| `listenerPort` | No | Puerto del listener interno con mTLS (9093) |
| `schemaRegistryUrl` | Sí | El Schema Registry del cluster |
| `image` | No | Imagen de la plataforma (`avro-schema-rollout:dev`) |
| `settings` | No | La política y los tiempos (tabla de abajo) |

| Campo del `status` | Qué dice |
|---|---|
| `phase` | `Progressing`, `Ready` o `Error` |
| `componentsReady` | Procesos listos, como `6/6`; `components` los detalla (proceso → listos/deseados). Listo = se ha puesto al día al arrancar (su `readinessProbe`); no dice que siga sano. Con la fase `Ready`, el operador lo revisa cada minuto |
| `contracts` | Subject de cada contrato → su schema id |
| `message`, `conditions` | Condición `Ready` y, si falla, por qué |

**Ajustes (`settings`)** más útiles; los valores van como texto:

| Clave | Por defecto | Qué hace |
|---|---|---|
| `rollout.minNoticeBusinessDays` | `10` | Preaviso mínimo entre la petición y la fecha D, en días laborables |
| `rollout.requiresApproval` | `false` | Exigir aprobación antes de anunciar (aún no hay recurso para aprobar: ver límites) |
| `rollout.monitoringSeconds` | `86400` | Ventana de monitorización tras liberar |
| `rollout.lagThreshold` | `1000` | Lag de un participante a partir del cual hay anomalía |
| `notify.assessments` | `true` | Avisar también de los juicios sin rollout |
| `notify.assessmentWindowSeconds` | `900` | Ventana del resumen de avisos WARNING por subject |
| `notify.outbox` | — | El buzón del canal del lab |
| `wire.sampleSize` | `200` | Mensajes leídos por partición en el sampler del wire |
| `loop.seconds` | `5` | Segundos entre ciclos de cada proceso |

La lista completa está en la clase `Settings` (`runtime`).

**Lo que no crea:** los `KafkaUser` de los seis procesos, con sus ACL, siguen en
`infra/clusters/<cluster>/users.yaml`.

---

## SchemaRollout

Una excepción BACKWARD coordinada. El `spec` es lo que se pide y lo que se cambia después; el `status` es la proyección
de los eventos de rollout de Kafka.

```yaml
apiVersion: avrorollout.pablo-terrobav.github.io/v1alpha1
kind: SchemaRollout
metadata: { name: quote-v2, namespace: equipo-sales }
spec:
  governanceRef: { name: bss, namespace: bss }
  subject: bss.sales.quote.v1-value
  releaseDate: "2026-12-15T09:00:00Z"
  owner: equipo-sales
  reason: quitar legacyNote
  participants: { auto: true }
status:
  rolloutId: 4743a73c-…
  phase: AWAITING_CONSUMERS
  announcedVersion: 2
  releaseDate: "2026-12-15T09:00:00Z"
  participants: { billing-app: PENDING, crm-sync: ACCEPTED }
  pending: [billing-app]
  message: "esperando a los consumidores: [billing-app]"
```

| Campo del `spec` | Obligatorio | Qué es |
|---|---|---|
| `governanceRef` | Sí | El `SchemaGovernance` del cluster |
| `subject` | Sí | El subject que cambia |
| `releaseDate` | Sí | La fecha D (ISO-8601). Una posterior **amplía** el plazo; no se puede acortar |
| `owner`, `reason` | Sí | El dueño y el motivo |
| `participants.auto` | — | Los participantes salen del lineage: los consumer groups del subject, incluidos los que aparezcan después |
| `participants.names` | — | O los declara el productor (se pueden combinar) |
| `contacts` | No | A quién más avisar |
| `extensionReason` | No | El motivo de la ampliación, cuando cambia `releaseDate` |
| `released` | No | `true`: el productor ha liberado. Solo vale en READY; antes, se queda esperando. Normalmente no hace falta: lo ve el wire |
| `rollback.reason` | No | Revertir tras liberar |
| `cancel.reason` | No | Cancelar antes de liberar |

| Campo del `status` | Qué dice |
|---|---|
| `rolloutId` | El id del rollout en Kafka. Sale del cluster, el subject y el `creationTimestamp` del recurso |
| `phase` | El estado del rollout (`APPROVED`, `AWAITING_CONSUMERS`, `READY`…, ver [2](02-como-funciona.md#los-estados-de-un-rollout)). Antes de existir en Kafka: `PENDING`, `REJECTED` (la petición no se aceptó) o `INVALID` (el `spec` no vale) |
| `announcedVersion`, `releaseDate` | La versión anunciada y la fecha D en vigor |
| `participants`, `pending` | Cada participante (`PENDING`, `REJECTED`, `ACCEPTED`, `WAIVED`) y los que faltan |
| `violationAt` | Cuándo se vio la versión nueva en el wire antes de READY |
| `anomalies` | Participantes con problemas tras liberar (`LAG`, `GROUP_GONE`) |
| `message` | Lo que espera el operador, en palabras |
| `lastRejection` | La última orden que el coordinador rechazó (y que no cambió nada en Kafka), también como `Accepted=False` |

**Comportamientos que conviene saber:**

- **Una orden rechazada se reintenta.** Por ejemplo, una petición con `auto: true` se rechaza si el lineage aún no ha
  visto a ningún consumidor, y se acepta cuando los ve.
- **Borrar el recurso cancela.** Un *finalizer* publica un `ROLLOUT_CANCELLED` explícito y notificado. Si ya se
  liberó (no se puede cancelar), el recurso se queda borrándose hasta que se complete o se revierta, y el `status` lo
  explica.
- **Las personas no constan.** La API de Kubernetes no guarda quién creó el objeto: las órdenes llevan
  `k8s:<namespace>/<nombre>`. La persona está en el registro de auditoría de Kubernetes, si lo hay.

---

## SchemaRolloutAck

La confirmación de un consumidor. Va en el namespace del consumidor.

```yaml
apiVersion: avrorollout.pablo-terrobav.github.io/v1alpha1
kind: SchemaRolloutAck
metadata: { name: quote-v2-billing, namespace: equipo-billing-app }
spec:
  rolloutRef: { name: quote-v2, namespace: equipo-sales }
  participant: billing-app
  type: VERIFIED
  readerConfigMap: { name: billing-reader, key: reader.avsc }
```

| Campo del `spec` | Obligatorio | Qué es |
|---|---|---|
| `rolloutRef` | Sí | El `SchemaRollout`, en el namespace del productor |
| `participant` | Sí | El consumer group que confirma |
| `type` | Sí | `VERIFIED`, `DECLARED` o `NOT_AFFECTED` ([2](02-como-funciona.md#las-confirmaciones-tres-tipos)) |
| `reader` | Con `VERIFIED` | El esquema del lector, en línea… |
| `readerConfigMap` | Con `VERIFIED` | …o en un `ConfigMap` de este namespace (`name`, `key`) |
| `justification` | Con `NOT_AFFECTED` | Por qué no le afecta |

| Campo del `status` | Qué dice |
|---|---|
| `result` | `WAITING` (el rollout aún no está anunciado), `ACCEPTED`, `REJECTED` (el lector no vale) o `INVALID` (la orden no vale) |
| `reasons` | Por qué se rechazó, con la versión y el campo |
| `rolloutId`, `message` | El rollout y lo que espera el operador |

**Corregir un ack es cambiar su `spec` de verdad.** Cada generación del recurso se evalúa una vez. Un `patch` que deja
el mismo valor no sube la generación y no se evalúa otra vez. Tampoco se vuelve a evaluar solo si cambia el `ConfigMap`
del lector.

---

## SchemaRolloutWaiver

La dispensa de un participante: cuenta como si hubiera confirmado. La crea gobierno, en su namespace, con justificación.

```yaml
apiVersion: avrorollout.pablo-terrobav.github.io/v1alpha1
kind: SchemaRolloutWaiver
metadata: { name: quote-v2-legacy, namespace: gobierno }
spec:
  rolloutRef: { name: quote-v2, namespace: equipo-sales }
  participant: legacy-export
  justification: "Aplicación en retirada: deja de consumir antes de D"
```

| Campo | Qué es |
|---|---|
| `spec.rolloutRef`, `spec.participant`, `spec.justification` | El rollout, el participante y por qué. Los tres son obligatorios |
| `status.result` | `WAITING`, `APPLIED` o `INVALID` |

---

## Límites del operador

- **Aún no hay aprobación como recurso:** con `rollout.requiresApproval: "true"`, la aprobación tiene que llegar por
  línea de comandos.
- **No comprueba que el namespace de un ack sea el del consumer group** que dice confirmar.
- **El `status` se refresca cada pocos segundos** reconciliando los recursos abiertos, sin una fuente de eventos de
  Kafka propia. Basta para unos cuantos rollouts; con muchos, haría falta.
- **Sin *admission webhook*** todavía: un recurso mal formado se rechaza al reconciliarlo (`INVALID`), no al crearlo.

## Instalación: el chart de Helm

El operador se instala con su chart, [`charts/avro-schema-rollout-operator`](../../charts/avro-schema-rollout-operator/)
(en el lab, `make rollout-operator`):

```bash
kubectl apply --server-side -f charts/avro-schema-rollout-operator/crds/
helm upgrade --install avro-rollout-operator charts/avro-schema-rollout-operator \
  --namespace avro-rollout-system --create-namespace
```

- **Los CRD** están en `crds/` y se generan desde las clases Java (`make build chart-crds`; el CI falla si no
  coinciden). Helm los instala la primera vez, pero **nunca los actualiza ni los borra**: borrar un CRD borraría todos
  los rollouts. Por eso, en cada actualización, el `kubectl apply` de arriba.
- **Lo que instala:** `ServiceAccount`, `ClusterRole` con su enlace (es de cluster porque vigila todos los namespaces)
  y un `Deployment` de una réplica, en el namespace de la instalación.
- **El pod** corre sin root, con la raíz de solo lectura (`/tmp` y `/work` en memoria), sin capacidades y con seccomp
  `RuntimeDefault`. Se puede cambiar en `podSecurityContext` y `securityContext`.
- **La imagen** es `avro-schema-rollout:dev` por defecto: no hay ninguna publicada, y el lab la construye y la carga
  en kind. Para otra, `--set image.repository=… --set image.tag=…`.
- **Lo que no instala:** los `SchemaGovernance`, uno por cluster de Kafka, como
  [`infra/operator/governance-bss.yaml`](../../infra/operator/governance-bss.yaml).

---

Siguiente: [4. Los contratos](04-contratos.md). El diseño del operador y lo que se encontró al construirlo están en el
diario: [`08` §4.5–4.20](../diario/08-fases.md#45-el-operador-4b-los-recursos).
