#!/usr/bin/env bash
# Fase 6, motor de evaluación: reglas en vivo (docs/diario/05 §6j). Requiere el lab arriba y los contratos
# schemafacts y assessments registrados en bss (make contract-register C=bss).
#
#  1) bss.sales.payment.v1-value  (FORWARD): v1, v2 (+field con default, FULL) y v3 (quita un campo:
#     BACKWARD_ONLY) dentro de una ventana BACKWARD. Esperado: COMPAT_DRIFT al abrir la ventana,
#     UNANNOUNCED_BACKWARD_CHANGE al registrar v3 y COMPAT_DRIFT-ausente al restaurar FORWARD.
#  2) bss.sales.refund.v1-value   (FORWARD_TRANSITIVE): v3 entra tras el soft delete de v1.
#     Esperado: SOFT_DELETE_BYPASS (FULL frente a las vivas, BACKWARD_ONLY frente a todas).
#  3) bss.sales.chargeback.v1-value: de BACKWARD a NONE y v2 incompatible. Esperado: COMPAT_DRIFT
#     CRITICAL y BREAKING_CHANGE.
# El Watcher corre en segundo plano durante el escenario; después se ejecuta el motor (lote).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
CT='Content-Type: application/vnd.schemaregistry.v1+json'; BSS=http://localhost:32181
put() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$3\"}" "$1/config/$2" >/dev/null; }
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions" | cut -c1-110; }

java -jar cli/target/avro-schema-rollout.jar run experiments/config/lab-bss.properties >/tmp/watcher-09.log 2>&1 &
W=$!; trap 'kill $W 2>/dev/null || true' EXIT; sleep 6

P=bss.sales.payment.v1-value
P1='{"type":"record","name":"Payment","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacyRef","type":"string"}]}'
P2='{"type":"record","name":"Payment","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacyRef","type":"string"},{"name":"channel","type":"string","default":"web"}]}'
P3='{"type":"record","name":"Payment","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"channel","type":"string","default":"web"}]}'
echo "== 1) payment"; put $BSS $P FORWARD; echo -n "v1: "; reg $BSS $P "$P1"; echo -n "v2: "; reg $BSS $P "$P2"
put $BSS $P BACKWARD; echo -n "v3 (ventana BACKWARD): "; reg $BSS $P "$P3"; put $BSS $P FORWARD

R=bss.sales.refund.v1-value
R1='{"type":"record","name":"Refund","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
R2='{"type":"record","name":"Refund","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string","default":"n/a"}]}'
R3='{"type":"record","name":"Refund","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
echo "== 2) refund"; put $BSS $R FORWARD_TRANSITIVE; echo -n "v1: "; reg $BSS $R "$R1"; echo -n "v2: "; reg $BSS $R "$R2"
echo -n "v3 con v1 viva (409): "; reg $BSS $R "$R3"
echo -n "soft delete v1: "; curl -sS -X DELETE "$BSS/subjects/$R/versions/1"; echo
echo -n "v3: "; reg $BSS $R "$R3"

C=bss.sales.chargeback.v1-value
C1='{"type":"record","name":"Chargeback","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
C2='{"type":"record","name":"Chargeback","namespace":"sales","fields":[{"name":"id","type":"int"}]}'
echo "== 3) chargeback"; put $BSS $C FORWARD; echo -n "v1: "; reg $BSS $C "$C1"
put $BSS $C NONE; echo -n "v2 (tipo incompatible): "; reg $BSS $C "$C2"; put $BSS $C FORWARD

sleep 5
echo "== Watcher"; grep -c "publicado\|VERSION\|COMPAT" /tmp/watcher-09.log || true
