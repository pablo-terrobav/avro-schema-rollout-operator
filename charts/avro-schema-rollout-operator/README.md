# Chart del operador

Instala el operador de `avro-schema-rollout`: los cuatro CRD (`SchemaGovernance`, `SchemaRollout`,
`SchemaRolloutAck` y `SchemaRolloutWaiver`), su `ServiceAccount`, un `ClusterRole` con su enlace y un `Deployment`.
Qué hace cada recurso: [docs/guia/03-recursos.md](../../docs/guia/03-recursos.md).

## Instalar y actualizar

```bash
kubectl apply --server-side -f charts/avro-schema-rollout-operator/crds/
helm upgrade --install avro-rollout-operator charts/avro-schema-rollout-operator \
  --namespace avro-rollout-system --create-namespace
```

En el lab, `make rollout-operator` hace lo mismo y además construye la imagen y la carga en kind.

**Los CRD van en `crds/`.** Helm los instala la primera vez, pero no los actualiza en un `upgrade` ni los borra al
desinstalar. Que no los borre es a propósito: borrar un CRD borra todos sus recursos, es decir, todos los rollouts.
Por eso el `kubectl apply` va antes de cada `helm upgrade`. Se generan desde las clases Java (`make build chart-crds`),
y el CI falla si los del chart no coinciden con los del código (`make chart-crds-check`).

**Lo que no instala:** los `SchemaGovernance`, uno por cluster de Kafka y en el namespace de su `Kafka` de Strimzi.
Un ejemplo es [infra/operator/governance-bss.yaml](../../infra/operator/governance-bss.yaml).

## Desinstalar

```bash
helm uninstall avro-rollout-operator --namespace avro-rollout-system
```

Se quedan los CRD, los rollouts y las plataformas que se desplegaron desde cada `SchemaGovernance`.

## Valores

| Valor | Por defecto | Qué es |
|---|---|---|
| `image.repository`, `image.tag` | `avro-schema-rollout`, `dev` | La imagen del operador. Todavía no hay ninguna publicada: el lab la construye y la carga en kind |
| `image.pullPolicy` | `IfNotPresent` | |
| `imagePullSecrets` | `[]` | Para un registro privado |
| `serviceAccount.name` | el nombre de la release | |
| `serviceAccount.annotations` | `{}` | |
| `resources` | 50m / 256Mi, límite 1 CPU / 512Mi | |
| `podSecurityContext` | usuario y grupo `10001`, `runAsNonRoot`, seccomp `RuntimeDefault` | |
| `securityContext` | raíz de solo lectura, sin capacidades, sin escalada de privilegios | `/tmp` y `/work` son volúmenes en memoria |
| `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity` | vacíos | |
| `nameOverride`, `fullnameOverride` | vacíos | |

## Límites

- **Una sola réplica**, con estrategia `Recreate`: no hay elección de líder.
- **Vigila todos los namespaces**, y por eso necesita un `ClusterRole`. Restringirlo a unos namespaces concretos exige
  cambiar el código.
- **El endurecimiento es solo del operador.** Los seis procesos de la plataforma, que el operador genera desde cada
  `SchemaGovernance`, corren como hasta ahora.
