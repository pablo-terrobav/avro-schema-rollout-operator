#!/usr/bin/env bash
# Fase 6, motor en vivo (docs/diario/05 §6k): Watcher y motor corren a la vez; se registra un cambio en bss
# y se mide el tiempo hasta que aparece la evaluación. Después se reinicia el motor para comprobar
# que no republica nada. Requiere contratos registrados y el escenario 09 ya ejecutado o no (es independiente).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
CT='Content-Type: application/vnd.schemaregistry.v1+json'; BSS=http://localhost:32181
put() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$3\"}" "$1/config/$2" >/dev/null; }
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions" | cut -c1-110; }
J=cli/target/avro-schema-rollout.jar
java -jar $J run experiments/config/lab-bss.properties >/tmp/watcher-10.log 2>&1 & W=$!
java -jar $J assess-live experiments/config/lab-bss-assessor.properties >/tmp/assessor-10.log 2>&1 & A=$!
trap 'kill $W $A 2>/dev/null || true' EXIT
sleep 12; grep -E "puesta al día|en vivo" /tmp/assessor-10.log

S=bss.sales.credit.v1-value; T0=$(date +%s)
C1='{"type":"record","name":"Credit","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
C2='{"type":"record","name":"Credit","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
put $BSS $S FORWARD; echo -n "v1: "; reg $BSS $S "$C1"; echo
put $BSS $S BACKWARD; echo -n "v2 (ventana): "; reg $BSS $S "$C2"; echo; put $BSS $S FORWARD
for i in $(seq 1 30); do
  n=$(grep -c "$S" /tmp/assessor-10.log || true); [ "$n" -ge 3 ] && break; sleep 1
done
echo "evaluaciones de $S vistas en $(( $(date +%s) - T0 )) s:"; grep "$S" /tmp/assessor-10.log | cut -c1-170
