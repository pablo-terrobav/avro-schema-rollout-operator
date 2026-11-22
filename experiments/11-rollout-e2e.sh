#!/usr/bin/env bash
# Fase 7, coordinación de rollouts de extremo a extremo (docs/diario/05 §6m). Requiere el lab arriba y los
# contratos registrados en bss (make contract-register C=bss), y los Watcher y motor de evaluación en marcha
# (los arranca el propio script).
#
#  1) bss.sales.quote: el productor DECLARA el rollout, luego abre la ventana BACKWARD, registra la v2 (quita un campo)
#     y restaura FORWARD. El coordinador lo ve en las evaluaciones y lo ANUNCIA.
#  2) Dos participantes: billing-app con ack VERIFIED (primero con un esquema que no lee la v2: rechazado;
#     luego con uno que sí) y crm-sync con DECLARED -> READY -> RELEASED -> COMPLETED.
#  3) bss.sales.offer: otro rollout que vence (OVERDUE, con reloj simulado) y se amplía.
set -euo pipefail
# Fechas relativas a hoy (los experimentos no caducan): in_days <n> [HH:MM] -> ISO-8601 en UTC, n días después
in_days() { date -u -d "+$1 days" +%Y-%m-%dT${2:-09:00}:00Z 2>/dev/null || date -u -v+"$1"d +%Y-%m-%dT${2:-09:00}:00Z; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
CT='Content-Type: application/vnd.schemaregistry.v1+json'; BSS=http://localhost:32181
J=cli/target/avro-schema-rollout.jar; O="-Drollout.minNoticeBusinessDays=0"
put() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$3\"}" "$1/config/$2" >/dev/null; }
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions" | cut -c1-110; }
rollout() { java $O -jar $J rollout experiments/config/lab-bss-coordinator.properties "$@" 2>&1 | grep -v "SLF4J\|^\[main\]"; }

java -jar $J run experiments/config/lab-bss.properties >/tmp/w12.log 2>&1 & W=$!
java -jar $J assess-live experiments/config/lab-bss-assessor.properties >/tmp/a12.log 2>&1 & A=$!
trap 'kill $W $A 2>/dev/null || true' EXIT; sleep 12

Q=bss.sales.quote.v1-value
# un rollout activo por subject: cerrar los que queden de otras ejecuciones (así se puede repetir)
cleanup() { for id in $(java -jar $J rollout experiments/config/lab-bss-coordinator.properties status 2>&1 | grep "$1" \
    | grep -v -E "CANCELLED|COMPLETED|ROLLED_BACK" | awk '{print $1}'); do
  java -jar $J rollout experiments/config/lab-bss-coordinator.properties cancel id=$id by=ana reason="escenario 11: limpieza" >/dev/null 2>&1 || true
done; }
cleanup "$Q"; cleanup bss.sales.offer.v1-value
Q1='{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacyNote","type":"string"}]}'
Q2='{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
put $BSS $Q FORWARD; echo -n "v1: "; reg $BSS $Q "$Q1"; echo; sleep 3

echo "== 1) el productor declara el rollout"
rollout request subject=$Q release=$(in_days 24) owner=equipo-sales reason="quitar legacyNote" \
  participants=billing-app,crm-sync contacts="#sales" by=ana
echo "-- una segunda declaración para el mismo subject se rechaza:"
rollout request subject=$Q release=$(in_days 29) owner=x reason=y participants=z by=ana || true
echo "== la excepción: BACKWARD -> v2 -> FORWARD"
put $BSS $Q BACKWARD; echo -n "v2: "; reg $BSS $Q "$Q2"; echo; put $BSS $Q FORWARD; sleep 4
echo "== coordinate (observa las evaluaciones)"; java $O -jar $J coordinate experiments/config/lab-bss-coordinator.properties 2>&1 | grep -v SLF4J
ID=$(java $O -jar $J rollout experiments/config/lab-bss-coordinator.properties status 2>/dev/null | grep "$Q" | tail -1 | cut -d' ' -f1)

echo "== 2) acks"
echo '{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"extra","type":"string"}]}' > /tmp/reader-ko.avsc
echo "$Q2" > /tmp/reader-ok.avsc
rollout ack id=$ID participant=billing-app type=verified reader=/tmp/reader-ko.avsc by=bea
rollout ack id=$ID participant=billing-app type=verified reader=/tmp/reader-ok.avsc by=bea
echo "-- release antes de READY se rechaza:"; rollout released id=$ID by=ana || true
rollout ack id=$ID participant=crm-sync type=declared by=carlos
rollout released id=$ID by=ana
rollout complete id=$ID by=ana

echo "== 3) vencimiento"
F=bss.sales.offer.v1-value
O1='{"type":"record","name":"Offer","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
O2='{"type":"record","name":"Offer","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
put $BSS $F FORWARD; reg $BSS $F "$O1" >/dev/null; echo; sleep 3
rollout request subject=$F release=$(in_days 10) owner=equipo-sales reason="quitar legacy" participants=pricing by=ana
put $BSS $F BACKWARD; reg $BSS $F "$O2" >/dev/null; echo; put $BSS $F FORWARD; sleep 4
java $O -Drollout.now=$(in_days 11) -jar $J coordinate experiments/config/lab-bss-coordinator.properties 2>&1 | grep -v SLF4J
