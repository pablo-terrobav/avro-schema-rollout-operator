#!/usr/bin/env bash
# Fase 8, notificaciones (docs/diario/05 §6n). Requiere contratos y topics de bss (make cluster-users cluster-topics
# cluster-certs contract-register C=bss). Arranca Watcher y motor de evaluación por su cuenta.
#
#  1) bss.sales.promo: rollout con D = pasado mañana y dos participantes. Se anuncia y el notificador avisa a los dos
#     (ANNOUNCED) y, como D está a menos de 3 días, manda el recordatorio D-3. Un canal caído para 'pricing' deja su
#     entrega en FAILED.
#  2) Se repite sin fallo: solo se entrega lo pendiente (reintento), sin duplicar nada.
#  3) 'ops' confirma; con el reloj a D-1 el recordatorio solo llega a quien falta ('pricing').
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
notify() { java $O "$@" -jar $J notify experiments/config/lab-bss-notifier.properties 2>&1 | grep -v "SLF4J"; }
rm -rf .lab/outbox/bss

java -jar $J run experiments/config/lab-bss.properties >/tmp/w13.log 2>&1 & W=$!
java -jar $J assess-live experiments/config/lab-bss-assessor.properties >/tmp/a13.log 2>&1 & A=$!
trap 'kill $W $A 2>/dev/null || true' EXIT; sleep 12

P=bss.sales.promo.v1-value
# un rollout activo por subject: cerrar los que queden de otras ejecuciones (así se puede repetir)
cleanup() { for id in $(java -jar $J rollout experiments/config/lab-bss-coordinator.properties status 2>&1 | grep "$1" \
    | grep -v -E "CANCELLED|COMPLETED|ROLLED_BACK" | awk '{print $1}'); do
  java -jar $J rollout experiments/config/lab-bss-coordinator.properties cancel id=$id by=ana reason="escenario 12: limpieza" >/dev/null 2>&1 || true
done; }
cleanup "$P"
P1='{"type":"record","name":"Promo","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
P2='{"type":"record","name":"Promo","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
put $BSS $P FORWARD; reg $BSS $P "$P1" >/dev/null; echo; sleep 3
rollout request subject=$P release=$(in_days 2) owner=equipo-sales reason="quitar legacy" participants=pricing,ops by=ana | tail -1
put $BSS $P BACKWARD; reg $BSS $P "$P2" >/dev/null; echo; put $BSS $P FORWARD; sleep 4
java $O -jar $J coordinate experiments/config/lab-bss-coordinator.properties 2>&1 | grep -v SLF4J | sed -n 1,2p

echo "== 1) notificar, con el canal caído para 'pricing'"
notify -Dnotify.failRecipients=pricing
echo "== 2) repetir con el canal sano: solo se reintenta lo fallido"
notify
echo "== 2b) y otra vez: nada que hacer"
notify | tail -1

echo "== 3) 'ops' confirma; reloj a D-1: recordatorio solo para 'pricing'"
ID=$(java $O -jar $J rollout experiments/config/lab-bss-coordinator.properties status 2>/dev/null | grep "$P" | tail -1 | cut -d' ' -f1)
rollout ack id=$ID participant=ops type=declared by=olga | tail -1
notify -Drollout.now=$(in_days 1 12:00)

echo; echo "== buzón (lo que recibió cada equipo)"; ls .lab/outbox/bss; echo; sed -n 1,30p .lab/outbox/bss/pricing.log
