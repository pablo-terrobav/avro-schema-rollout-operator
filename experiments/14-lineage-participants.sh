#!/usr/bin/env bash
# Opción B, lineage (docs/diario/05 §6p). Requiere topics de tenant y apps (make cluster-users cluster-topics C=bss), el contrato
# lineagefacts y tráfico previo en accountcreated con el group crm-sync (si falta, el paso 0 lo crea).
#
#  1) El lineage ve quién consume bss.customers.accountcreated (crm-sync) y quién produce.
#  2) El rollout se pide con auto=true: los participantes salen del lineage, no se declaran a mano.
#  3) Tras el anuncio aparece un consumer group NUEVO (analytics-batch): el lineage lo detecta, el coordinador lo añade
#     como participante OBSERVED y el notificador le manda el anuncio con el plazo que queda.
set -euo pipefail
# Fechas relativas a hoy (los experimentos no caducan): in_days <n> [HH:MM] -> ISO-8601 en UTC, n días después
in_days() { date -u -d "+$1 days" +%Y-%m-%dT${2:-09:00}:00Z 2>/dev/null || date -u -v+"$1"d +%Y-%m-%dT${2:-09:00}:00Z; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
CT='Content-Type: application/vnd.schemaregistry.v1+json'; BSS=http://localhost:32181
J=cli/target/avro-schema-rollout.jar; O="-Drollout.minNoticeBusinessDays=0 -Dloop.seconds=3"
K="env KUBECONFIG=.lab/kubeconfig kubectl --context $KCTX exec -n bss deploy/kafka-toolbox --"
B=bss-kafka-bootstrap.bss.svc:9093
put() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$3\"}" "$1/config/$2" >/dev/null; }
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions" | cut -c1-110; }
# Tráfico previo (D-122): mensajes en el tenant topic y el group crm-sync con offsets confirmados, para que el lineage
# vea a un consumidor de accountcreated. En docs/diario/05 §6p se hizo a mano; aquí, solo si crm-sync aún no existe.
if ! $K bin/kafka-consumer-groups.sh --bootstrap-server $B --command-config /tmp/client.properties --list 2>/dev/null \
     | grep -qx crm-sync; then
  echo "== 0) tráfico previo: 3 mensajes en accountcreated.v1.nimbus y el group crm-sync los consume"
  printf 'a1\na2\na3\n' | env KUBECONFIG=.lab/kubeconfig kubectl --context $KCTX exec -i -n bss deploy/kafka-toolbox -- \
    bin/kafka-console-producer.sh --bootstrap-server $B --producer.config /tmp/client.properties \
    --topic bss.customers.accountcreated.v1.nimbus 2>&1 | tail -1
  $K bin/kafka-console-consumer.sh --bootstrap-server $B --consumer.config /tmp/client.properties \
    --topic bss.customers.accountcreated.v1.nimbus --group crm-sync --from-beginning --max-messages 3 --timeout-ms 15000 2>&1 | tail -1
fi
rm -rf .lab/outbox/bss
java -jar $J run experiments/config/lab-bss.properties >/tmp/w15.log 2>&1 & P1=$!
java -jar $J assess-live experiments/config/lab-bss-assessor.properties >/tmp/a15.log 2>&1 & P2=$!
java $O -jar $J lineage-live experiments/config/lab-bss-lineage.properties >/tmp/l15.log 2>&1 & P3=$!
java $O -jar $J coordinate-live experiments/config/lab-bss-coordinator.properties >/tmp/c15.log 2>&1 & P4=$!
java $O -jar $J notify-live experiments/config/lab-bss-notifier.properties >/tmp/n15.log 2>&1 & P5=$!
trap 'kill $P1 $P2 $P3 $P4 $P5 2>/dev/null || true' EXIT; sleep 16

echo "== 1) lo que ve el lineage"; java -jar $J lineage-graph experiments/config/lab-bss-lineage.properties 2>&1 | grep -v SLF4J

# bss.customers.accountcreated (v2 = {id}): v3 añade 'email' obligatorio (FORWARD, permitido) y v4 lo cambia por 'name'
# con default: BACKWARD_ONLY frente a v3 (un lector v3 no puede leer v4: le falta email). OJO: el esquema nuevo no puede
# coincidir con uno ya registrado en el subject, o el SR devuelve el id existente y no crea versión.
Q=bss.customers.accountcreated.v1-value
Q3='{"type":"record","name":"AccountCreated","namespace":"lab.customers","fields":[{"name":"id","type":"string"},{"name":"email","type":"string"}]}'
Q4='{"type":"record","name":"AccountCreated","namespace":"lab.customers","fields":[{"name":"id","type":"string"},{"name":"name","type":"string","default":""}]}'
put $BSS $Q FORWARD
echo -n "v3 (añade email obligatorio: FORWARD, permitido): "; reg $BSS $Q "$Q3"; echo

echo "== 2) rollout con participantes del lineage (auto=true, sin participants=)"
java $O -jar $J rollout experiments/config/lab-bss-coordinator.properties request subject=$Q release=$(in_days 31) \
  owner=equipo-sales reason="sustituir email por name" auto=true by=ana 2>&1 | grep -E "RECHAZADO|rolloutId|AWAITING|APPROVED" | cut -c1-170
put $BSS $Q BACKWARD; echo -n "v4 (email -> name con default: BACKWARD): "; reg $BSS $Q "$Q4"; echo; put $BSS $Q FORWARD
sleep 12
echo "-- anunciado por el coordinador en vivo:"
java -jar $J rollout experiments/config/lab-bss-coordinator.properties status 2>&1 | grep "$Q" | tail -1 | cut -c1-170

echo "== 3) aparece un consumer group nuevo DESPUÉS del anuncio"
$K bin/kafka-console-consumer.sh --bootstrap-server $B --consumer.config /tmp/client.properties \
  --topic bss.customers.accountcreated.v1.nimbus --group analytics-batch --from-beginning --max-messages 3 --timeout-ms 15000 2>&1 | tail -1
sleep 14
echo "-- participantes ahora:"
java -jar $J rollout experiments/config/lab-bss-coordinator.properties status 2>&1 | grep "$Q" | tail -1 | cut -c1-200
echo "-- lo que recibió analytics-batch:"; head -4 .lab/outbox/bss/analytics-batch.log | cut -c1-200
echo "-- lineage de $Q:"; java -jar $J lineage-graph experiments/config/lab-bss-lineage.properties 2>&1 | grep -A2 "^$Q"
