#!/usr/bin/env bash
# Opción D, monitorización y rollback (docs/diario/05 §6s). Requiere los escenarios 14 y 15 (groups crm-sync y analytics-batch,
# subject bss.customers.accountcreated), rolloutevents v3 y el ACL de Describe del coordinador (make cluster-users).
#
#  A) Tras liberar, los participantes se quedan atrás (lag > umbral): el coordinador marca una ANOMALÍA por participante,
#     avisa, y NO completa solo. El productor decide revertir: ROLLED_BACK (rollback seguro) y el subject queda libre.
#  B) Segundo rollout: los participantes consumen al día; pasada la ventana de monitorización sin anomalías el
#     coordinador completa SOLO (completedBy = monitoring).
# Umbral de lag 5 y ventana de 45 s (-Drollout.lagThreshold, -Drollout.monitoringSeconds) para poder verlo en el lab.
set -euo pipefail
# Fechas relativas a hoy (los experimentos no caducan): in_days <n> [HH:MM] -> ISO-8601 en UTC, n días después
in_days() { date -u -d "+$1 days" +%Y-%m-%dT${2:-09:00}:00Z 2>/dev/null || date -u -v+"$1"d +%Y-%m-%dT${2:-09:00}:00Z; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
CT='Content-Type: application/vnd.schemaregistry.v1+json'; BSS=http://localhost:32181
J=cli/target/avro-schema-rollout.jar; O="-Drollout.minNoticeBusinessDays=0 -Dloop.seconds=3 -Drollout.lagThreshold=5 -Drollout.monitoringSeconds=45"
K="env KUBECONFIG=.lab/kubeconfig kubectl --context $KCTX exec -i -n bss deploy/kafka-toolbox --"
B=bss-kafka-bootstrap.bss.svc:9093; T=bss.customers.accountcreated.v1.nimbus
Q=bss.customers.accountcreated.v1-value; C=experiments/config/lab-bss-coordinator.properties
put() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$3\"}" "$1/config/$2" >/dev/null; }
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions" | jq -r .id; }
status() { java -jar $J rollout $C status 2>&1 | grep "$Q" | tail -1 | cut -c1-230; }
produce() { # produce <schemaId> <n>: mensajes con magic byte + id (wire simulado)
  for i in $(seq 1 $2); do printf "\\000\\000\\000\\000\\$(printf '%03o' $1)m$i\n"; done |
    $K bin/kafka-console-producer.sh --bootstrap-server $B --producer.config /tmp/client.properties --topic $T 2>&1 | tail -1; }
catchup() { for g in crm-sync analytics-batch; do
  $K bin/kafka-console-consumer.sh --bootstrap-server $B --consumer.config /tmp/client.properties --topic $T \
    --group $g --from-beginning --timeout-ms 8000 >/dev/null 2>&1 || true; done; }
newrollout() { # newrollout <etiqueta>: v(N) FORWARD + rollout auto + v(N+1) BACKWARD, devuelve el id del esquema nuevo
  local n; n=$(date +%s)
  local a="{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"doc\":\"$1a $n\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"email\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\",\"default\":\"\"}]}"
  local b="{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"doc\":\"$1b $n\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\",\"default\":\"\"}]}"
  put $BSS $Q FORWARD; reg $BSS $Q "$a" >/dev/null
  java $O -jar $J rollout $C request subject=$Q release=$(in_days 31) owner=equipo-customers \
    reason="quitar email ($1)" auto=true by=ana >/dev/null 2>&1
  put $BSS $Q BACKWARD; local id; id=$(reg $BSS $Q "$b"); put $BSS $Q FORWARD; echo "$id"; }
current() { java -jar $J rollout $C status 2>&1 | grep "$Q" | tail -1 | awk '{print $1}'; }
ackall() { for who in crm-sync analytics-batch; do java -jar $J rollout $C ack id=$1 participant=$who type=declared by=$who >/dev/null 2>&1 || true; done; }

mkdir -p .lab/outbox/bss
for id in $(java -jar $J rollout $C status 2>&1 | grep "$Q" | grep -v -E "CANCELLED|COMPLETED|ROLLED_BACK" | awk '{print $1}'); do
  java -jar $J rollout $C cancel id=$id by=ana reason="escenario 16: limpieza" >/dev/null 2>&1 \
    || java -jar $J rollout $C complete id=$id by=ana >/dev/null 2>&1 || true; done
rm -f .lab/outbox/bss/*.log
java -jar $J run experiments/config/lab-bss.properties >/tmp/w17.log 2>&1 & P1=$!
java -jar $J assess-live experiments/config/lab-bss-assessor.properties >/tmp/a17.log 2>&1 & P2=$!
java $O -jar $J lineage-live experiments/config/lab-bss-lineage.properties >/tmp/l17.log 2>&1 & P3=$!
java $O -jar $J coordinate-live $C >/tmp/c17.log 2>&1 & P4=$!
java $O -jar $J notify-live experiments/config/lab-bss-notifier.properties >/tmp/n17.log 2>&1 & P5=$!
trap 'kill $P1 $P2 $P3 $P4 $P5 2>/dev/null || true' EXIT; sleep 14
catchup

echo "== A) liberación con participantes atrasados -> anomalías -> rollback"
SID=$(newrollout A); sleep 12; ID=$(current)
ackall $ID; sleep 8
produce $SID 1; sleep 10; echo "-- liberado por el wire:"; status
produce $SID 10; sleep 14; echo "-- tras 10 mensajes más (lag > 5):"; status
echo "-- avisos de ANOMALY:"; grep -l "Anomalía" .lab/outbox/bss/*.log | xargs -n1 basename
sleep 40; echo "-- pasada la ventana NO se completa solo:"; status
java -jar $J rollout $C rollback id=$ID by=equipo-customers reason="lag en los consumidores tras la liberación" 2>&1 | grep -E "RECHAZADO|ROLLED_BACK" | cut -c1-120
sleep 8; status; echo "-- avisos de ROLLED_BACK:"; grep -l "revertido" .lab/outbox/bss/*.log | xargs -n1 basename

echo "== B) participantes al día -> completado solo por la monitorización"
catchup
SID=$(newrollout B); sleep 12; ID=$(current)
ackall $ID; sleep 8
produce $SID 1; catchup; sleep 6; echo "-- liberado, con los groups al día:"; status
sleep 50; echo "-- pasada la ventana:"; status
