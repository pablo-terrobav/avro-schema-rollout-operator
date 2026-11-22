#!/usr/bin/env bash
# Opción D, retiro de schema ids y suelo real en vivo (docs/diario/05 §6u). Requiere lineagefacts v2 y assessments v4.
#
# Subject bss.sales.offer.v1 (la v1 y la v2 del escenario 11; sus ids se piden al SR) con UN solo tenant topic para que
# el suelo sea visible.
#  1) Se escriben 3 mensajes con el id de la v1 y 3 con el de la v2: el sampler ve las dos y el suelo es v1.
#  2) Se borran los 3 primeros con DeleteRecords (mismo efecto que la retención por tiempo: sube el log start offset;
#     la retención real la comprueba el broker cada 5 min). Con una muestra PARCIAL (K=2) no se afirma nada;
#     con lectura exhaustiva se emite SCHEMA_ID_RETIRED de la v1 y el suelo sube a v2.
#  3) Se borra el topic: los ids que quedaban se retiran y el suelo desaparece.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
J=cli/target/avro-schema-rollout.jar; T=bss.sales.offer.v1.nimbus; B=bss-kafka-bootstrap.bss.svc:9093
k() { env KUBECONFIG=.lab/kubeconfig kubectl --context "$KCTX" exec -i -n bss deploy/kafka-toolbox -- "$@"; }
adm() { k "$1" --bootstrap-server $B --command-config /tmp/client.properties "${@:2}"; }
wire() { java "$@" -jar $J lineage experiments/config/lab-bss-lineage.properties 2>&1 | grep -E "SCHEMA_ID" | cut -c1-140 || true; }
judge() { java -jar $J assess experiments/config/lab-bss-assessor.properties 2>&1 | grep -E "FLOOR|PREMATURE" | cut -c1-170 || true; }
# Los ids de la v1 y la v2 de offer (en el lab de docs/diario/05 eran 38 y 39; en otro lab son otros)
ID1=$(curl -sS http://localhost:32181/subjects/bss.sales.offer.v1-value/versions/1 | jq -r .id)
ID2=$(curl -sS http://localhost:32181/subjects/bss.sales.offer.v1-value/versions/2 | jq -r .id)
hdr() { printf '\\000\\%03o\\%03o\\%03o\\%03o' $(($1>>24&255)) $(($1>>16&255)) $(($1>>8&255)) $(($1&255)); }  # magic 0 + id (4 bytes)
floor() { java -jar $J lineage-graph experiments/config/lab-bss-lineage.properties 2>&1 | grep -A4 "^bss.sales.offer" | grep "wire" || echo "  (nada en el wire)"; }

echo "== 0) partida limpia: si el topic existe de otra ejecución, se borra (sus ids se retiran)"
adm bin/kafka-topics.sh --delete --topic $T >/dev/null 2>&1 || true; sleep 4
wire; judge
adm bin/kafka-topics.sh --create --topic $T --partitions 1 --replication-factor 1 2>&1 | tail -1
echo "   v1 = id $ID1, v2 = id $ID2"
printf "$(hdr $ID1)a1\n$(hdr $ID1)a2\n$(hdr $ID1)a3\n$(hdr $ID2)b1\n$(hdr $ID2)b2\n$(hdr $ID2)b3\n" |
  k bin/kafka-console-producer.sh --bootstrap-server $B --producer.config /tmp/client.properties --topic $T 2>&1 | tail -1

echo "== 1) el sampler ve las dos versiones; el suelo es la v1"
wire; judge; floor

echo "== 2) se borran los 3 primeros mensajes (los de la v1)"
k bash -c "echo '{\"partitions\":[{\"topic\":\"$T\",\"partition\":0,\"offset\":3}],\"version\":1}' > /tmp/del.json && bin/kafka-delete-records.sh --bootstrap-server $B --command-config /tmp/client.properties --offset-json-file /tmp/del.json" 2>&1 | grep -E "low_watermark" || true
echo "-- muestra parcial (K=2): no se puede afirmar que el id $ID1 ya no está"
wire -Dwire.sampleSize=2; echo "(sin hechos de retiro = correcto)"
echo "-- lectura exhaustiva:"
wire; judge; floor

echo "== 3) se borra el topic: lo que quedaba se retira"
adm bin/kafka-topics.sh --delete --topic $T >/dev/null 2>&1; sleep 4
wire; judge; floor
echo "-- repetir no cambia nada:"; wire; judge
