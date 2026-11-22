#!/usr/bin/env bash
# Opción D, sampler del wire (docs/diario/05 §6q). Requiere el escenario 14 hecho (groups crm-sync y analytics-batch) y los
# contratos lineagefacts v2 y rolloutevents v2.
#
#  1) Un rollout con participantes del lineage; la versión nueva se registra (ventana BACKWARD) y se anuncia.
#  2) El "productor" escribe en el wire con la versión nueva ANTES de que los consumidores confirmen:
#     el sampler ve el schema id (SCHEMA_ID_FIRST_SEEN) y el coordinador marca VIOLATION y avisa.
#  3) Los participantes confirman -> READY, y como la versión ya está en el wire el coordinador detecta la liberación
#     (RELEASED por wire-sampler) sin que nadie la comunique.
# Los mensajes del wire se simulan con magic byte 0x00 + schema id (el sampler solo lee la cabecera).
set -euo pipefail
# Fechas relativas a hoy (los experimentos no caducan): in_days <n> [HH:MM] -> ISO-8601 en UTC, n días después
in_days() { date -u -d "+$1 days" +%Y-%m-%dT${2:-09:00}:00Z 2>/dev/null || date -u -v+"$1"d +%Y-%m-%dT${2:-09:00}:00Z; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
CT='Content-Type: application/vnd.schemaregistry.v1+json'; BSS=http://localhost:32181
J=cli/target/avro-schema-rollout.jar; O="-Drollout.minNoticeBusinessDays=0 -Dloop.seconds=3"
K="env KUBECONFIG=.lab/kubeconfig kubectl --context $KCTX exec -i -n bss deploy/kafka-toolbox --"
B=bss-kafka-bootstrap.bss.svc:9093
Q=bss.customers.accountcreated.v1-value; C=experiments/config/lab-bss-coordinator.properties
put() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$3\"}" "$1/config/$2" >/dev/null; }
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions" | jq -r .id; }
status() { java -jar $J rollout $C status 2>&1 | grep "$Q" | tail -1 | cut -c1-190; }
mkdir -p .lab/outbox/bss

# un rollout activo por subject: cerrar los que queden de otras ejecuciones
for id in $(java -jar $J rollout $C status 2>&1 | grep "$Q" | grep -v -E "CANCELLED|COMPLETED" | awk '{print $1}'); do
  java -jar $J rollout $C cancel id=$id by=ana reason="escenario 15: limpieza" >/dev/null 2>&1 \
    || java -jar $J rollout $C complete id=$id by=ana >/dev/null 2>&1 || true
done
rm -f .lab/outbox/bss/*.log

java -jar $J run experiments/config/lab-bss.properties >/tmp/w16.log 2>&1 & P1=$!
java -jar $J assess-live experiments/config/lab-bss-assessor.properties >/tmp/a16.log 2>&1 & P2=$!
java $O -jar $J lineage-live experiments/config/lab-bss-lineage.properties >/tmp/l16.log 2>&1 & P3=$!
java $O -jar $J coordinate-live $C >/tmp/c16.log 2>&1 & P4=$!
java $O -jar $J notify-live experiments/config/lab-bss-notifier.properties >/tmp/n16.log 2>&1 & P5=$!
trap 'kill $P1 $P2 $P3 $P4 $P5 2>/dev/null || true' EXIT; sleep 14

# Los textos difieren de todas las versiones anteriores (el SR deduplica texto idéntico). v5 añade email obligatorio
# (FORWARD, permitido). v6 lo quita y solo añade un doc: BACKWARD_ONLY frente a v5 (un lector v5 no puede leer v6).
N=$(date +%s)
V5="{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"doc\":\"v5 $N\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"email\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\",\"default\":\"\"}]}"
V6="{\"type\":\"record\",\"name\":\"AccountCreated\",\"namespace\":\"lab.customers\",\"doc\":\"v6 $N\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\",\"default\":\"\"}]}"
put $BSS $Q FORWARD; echo "v5 id=$(reg $BSS $Q "$V5")"

echo "== 1) rollout con participantes del lineage"
java $O -jar $J rollout $C request subject=$Q release=$(in_days 31) owner=equipo-customers \
  reason="quitar email" auto=true by=ana 2>&1 | grep -E "RECHAZADO|rolloutId" | cut -c1-120
ID=$(java -jar $J rollout $C status 2>&1 | grep "$Q" | tail -1 | awk '{print $1}')
put $BSS $Q BACKWARD; ID6=$(reg $BSS $Q "$V6"); put $BSS $Q FORWARD; echo "v6 id=$ID6 (BACKWARD)"
sleep 14; echo "-- tras el anuncio:"; status

echo "== 2) el productor escribe con la v6 antes de que confirmen"
printf "\\000\\000\\000\\000\\$(printf '%03o' $ID6)xyz\n" | $K bin/kafka-console-producer.sh --bootstrap-server $B \
  --producer.config /tmp/client.properties --topic bss.customers.accountcreated.v1.nimbus 2>&1 | tail -1
sleep 16; echo "-- violación detectada:"; status
echo "-- lineagefacts (wire):"; java -jar $J lineage-graph experiments/config/lab-bss-lineage.properties 2>&1 | grep -A4 "^$Q" | grep wire
echo "-- avisos de VIOLATION:"; grep -l "VIOLACIÓN" .lab/outbox/bss/*.log | xargs -n1 basename

echo "== 3) confirman y el coordinador detecta la liberación por el wire"
for who in crm-sync analytics-batch; do
  java -jar $J rollout $C ack id=$ID participant=$who type=declared by=$who >/dev/null 2>&1 || true
done
sleep 14; status
