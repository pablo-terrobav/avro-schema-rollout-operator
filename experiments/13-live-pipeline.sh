#!/usr/bin/env bash
# Cierre de la capa de coordinación (docs/diario/05 §6o): los cinco procesos en vivo a la vez -Watcher, motor de evaluación,
# coordinador y notificador- y nadie ejecuta nada a mano salvo las órdenes de las personas.
#
#  A) bss.sales.coupon CON rollout: petición -> ventana BACKWARD -> el coordinador anuncia solo y el notificador avisa solo.
#     El motor NO denuncia el cambio (D-117) y enlaza la evaluación con el rollout (coordinatedByRollout).
#  B) bss.sales.voucher SIN rollout: la misma ventana BACKWARD si es una violación (UNANNOUNCED_BACKWARD_CHANGE).
# Los ciclos del coordinador y del notificador duran 3 s (-Dloop.seconds=3).
set -euo pipefail
# Fechas relativas a hoy (los experimentos no caducan): in_days <n> [HH:MM] -> ISO-8601 en UTC, n días después
in_days() { date -u -d "+$1 days" +%Y-%m-%dT${2:-09:00}:00Z 2>/dev/null || date -u -v+"$1"d +%Y-%m-%dT${2:-09:00}:00Z; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
CT='Content-Type: application/vnd.schemaregistry.v1+json'; BSS=http://localhost:32181
J=cli/target/avro-schema-rollout.jar; O="-Drollout.minNoticeBusinessDays=0 -Dloop.seconds=3"
put() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$3\"}" "$1/config/$2" >/dev/null; }
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions" | cut -c1-110; }
rm -rf .lab/outbox/bss
java -jar $J run experiments/config/lab-bss.properties >/tmp/w14.log 2>&1 & P1=$!
java -jar $J assess-live experiments/config/lab-bss-assessor.properties >/tmp/a14.log 2>&1 & P2=$!
java $O -jar $J coordinate-live experiments/config/lab-bss-coordinator.properties >/tmp/c14.log 2>&1 & P3=$!
java $O -jar $J notify-live experiments/config/lab-bss-notifier.properties >/tmp/n14.log 2>&1 & P4=$!
trap 'kill $P1 $P2 $P3 $P4 2>/dev/null || true' EXIT; sleep 14

S=bss.sales.coupon.v1-value; V=bss.sales.voucher.v1-value
S1='{"type":"record","name":"Coupon","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
S2='{"type":"record","name":"Coupon","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
V1='{"type":"record","name":"Voucher","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Voucher","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
put $BSS $S FORWARD; put $BSS $V FORWARD; reg $BSS $S "$S1" >/dev/null; reg $BSS $V "$V1" >/dev/null; echo; sleep 3

echo "== A) con rollout"
java $O -jar $J rollout experiments/config/lab-bss-coordinator.properties request subject=$S release=$(in_days 29) \
  owner=equipo-sales reason="quitar legacy" participants=web,app by=ana 2>&1 | grep -E "RECHAZADO|rolloutId"
put $BSS $S BACKWARD; echo -n "v2: "; reg $BSS $S "$S2"; echo; put $BSS $S FORWARD
echo "== B) sin rollout"
put $BSS $V BACKWARD; echo -n "v2: "; reg $BSS $V "$V2"; echo; put $BSS $V FORWARD
echo "(esperando a los ciclos en vivo...)"; sleep 14

echo; echo "== estado del rollout (lo hizo solo el coordinador en vivo)"
java -jar $J rollout experiments/config/lab-bss-coordinator.properties status 2>&1 | grep coupon | cut -c1-160
echo; echo "== avisos entregados solos por el notificador en vivo"
ls .lab/outbox/bss; grep -h "^===" .lab/outbox/bss/web.log
echo; echo "== evaluaciones (ruleset 2)"
grep -E "coupon|voucher" /tmp/a14.log | cut -c1-170
