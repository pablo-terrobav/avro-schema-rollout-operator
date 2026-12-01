# Las demostraciones con el operador (fase 4b, docs/diario/08 §4.8). Se carga con: source "$(dirname "$0")/lib.sh"
#
# Las mismas historias que demos/0*.sh, contra el lab (DEMO_TARGET=lab), pero las órdenes de las personas son
# recursos de Kubernetes: un SchemaRollout en el namespace del productor, un SchemaRolloutAck en el del consumidor, un
# SchemaRolloutWaiver en el de gobierno. Las comprobaciones miran las dos cosas: el status de los recursos (kcheck) y
# los eventos de Kafka (check, como siempre). Así se comprueba el operador y que su status dice lo mismo que Kafka.
DEMO_TARGET=lab
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"
KCL=(env KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl --context "$KCTX")
GOV=gobierno

kapply() { "${KCL[@]}" apply -f - >/dev/null; }   # el YAML por la entrada estándar

ns() { # ns <namespace>: el namespace de un equipo (si no existe)
  "${KCL[@]}" create namespace "$1" --dry-run=client -o yaml | kapply; }

# k8s_rollout <nombre> <ns> <subject> <fecha D> <owner> <motivo> (auto | <participante>…): un SchemaRollout
k8s_rollout() {
  local name=$1 n=$2 subject=$3 release=$4 owner=$5 reason=$6; shift 6
  local parts
  if [ "$1" = auto ]; then parts="auto: true"; else parts="names: [$(IFS=,; echo "$*")]"; fi
  ns "$n"
  kapply <<YAML
apiVersion: avrorollout.pablo-terrobav.github.io/v1alpha1
kind: SchemaRollout
metadata: { name: $name, namespace: $n }
spec:
  governanceRef: { name: $CL, namespace: $CL }
  subject: $subject
  releaseDate: "$release"
  owner: $owner
  reason: "$reason"
  participants: { $parts }
YAML
  echo "   kubectl apply: SchemaRollout $n/$name"; }

rollout_id() { # rollout_id <nombre> <ns>: espera a que el operador lo pida y devuelve el rolloutId de su status
  "${KCL[@]}" wait "schemarollout/$1" -n "$2" --for=jsonpath='{.status.rolloutId}' --timeout=60s >/dev/null 2>&1 || true
  "${KCL[@]}" get "schemarollout/$1" -n "$2" -o jsonpath='{.status.rolloutId}'; }

# k8s_ack <nombre> <rollout> <ns del rollout> <participante> <tipo> [<esquema del lector> [configmap]]
# El ack va en el namespace del consumidor (equipo-<participante>). Con "configmap", el lector va en un ConfigMap.
k8s_ack() {
  local name=$1 rollout=$2 rns=$3 p=$4 type=$5 reader=${6:-} how=${7:-inline} n="equipo-$4" extra=""
  ns "$n"
  if [ -n "$reader" ] && [ "$how" = configmap ]; then
    "${KCL[@]}" create configmap "$name-reader" -n "$n" --from-literal=reader.avsc="$reader" \
      --dry-run=client -o yaml | kapply
    extra="readerConfigMap: { name: $name-reader, key: reader.avsc }"
  elif [ -n "$reader" ]; then
    extra="reader: '$reader'"
  fi
  kapply <<YAML
apiVersion: avrorollout.pablo-terrobav.github.io/v1alpha1
kind: SchemaRolloutAck
metadata: { name: $name, namespace: $n }
spec:
  rolloutRef: { name: $rollout, namespace: $rns }
  participant: $p
  type: $type
  $extra
YAML
  echo "   kubectl apply: SchemaRolloutAck $n/$name ($type)"; }

k8s_waiver() { # k8s_waiver <nombre> <rollout> <ns del rollout> <participante> <justificación>
  ns "$GOV"
  kapply <<YAML
apiVersion: avrorollout.pablo-terrobav.github.io/v1alpha1
kind: SchemaRolloutWaiver
metadata: { name: $1, namespace: $GOV }
spec:
  rolloutRef: { name: $2, namespace: $3 }
  participant: $4
  justification: "$5"
YAML
  echo "   kubectl apply: SchemaRolloutWaiver $GOV/$1"; }

k8s_patch() { # k8s_patch <recurso> <ns> <json>: cambiar el spec (ampliar, liberar, revertir…)
  "${KCL[@]}" patch "$1" -n "$2" --type merge -p "$3" >/dev/null; echo "   kubectl patch $1: $3"; }

kcheck() { # kcheck <recurso> <ns> <campo> <valor> [timeout]: espera a que el status lo diga, y cuenta el resultado
  CHECKS=$((CHECKS + 1))
  if "${KCL[@]}" wait "$1" -n "$2" --for=jsonpath="{$3}=$4" --timeout="${5:-60}s" >/dev/null 2>&1; then
    echo "✅ status $1 $3=$4"
  else
    echo "❌ status $1 $3=$4 (es: '$("${KCL[@]}" get "$1" -n "$2" -o jsonpath="{$3}" 2>/dev/null)'," \
      "mensaje: $("${KCL[@]}" get "$1" -n "$2" -o jsonpath='{.status.message}' 2>/dev/null))"
    FAILS=$((FAILS + 1))
  fi; }

not_in_outbox() { # not_in_outbox <destinatario> <texto>: el buzón del cluster actual NO lo contiene (no se cruzan)
  CHECKS=$((CHECKS + 1))
  local n; n=$("${KC[@]}" exec deploy/notifier -- cat "/outbox/$1.log" 2>/dev/null | grep -c "$2" || true)
  if [ "${n:-0}" -eq 0 ]; then echo "✅ buzón de $1 en $CL: nada de $2"
  else echo "❌ buzón de $1 en $CL: $n avisos de $2"; FAILS=$((FAILS + 1)); fi; }

kgone() { # kgone <recurso> <ns>: espera a que el recurso desaparezca (el finalizer lo suelta)
  CHECKS=$((CHECKS + 1))
  if "${KCL[@]}" wait "$1" -n "$2" --for=delete --timeout="${3:-60}s" >/dev/null 2>&1; then echo "✅ $1 ya no existe"
  else echo "❌ $1 sigue existiendo"; FAILS=$((FAILS + 1)); fi; }
