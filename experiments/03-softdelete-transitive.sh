#!/usr/bin/env bash
# Hipótesis (docs/diario/01-03): ¿FORWARD_TRANSITIVE ignora las versiones soft-deleted?
# Diseño con control:
#   v1 = {id, legacy}                  (legacy SIN default)
#   v2 = {id, legacy default "n/a"}    (FORWARD ok con v1)
#   v3 = {id}                          (FORWARD ok con v2 —legacy tiene default—, ROMPE con v1)
#   a) FORWARD_TRANSITIVE, v1, v2. Intento v3          -> 409 esperado (choca con v1): control
#   b) soft delete de v1. Intento v3                   -> si se acepta, el transitivo ignora soft-deleted
set -euo pipefail
SR="${SR:-http://localhost:32181}"
S=bss.lab.transitive.v1-value
CT='Content-Type: application/vnd.schemaregistry.v1+json'
reg() { jq -n --arg s "$1" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$SR/subjects/$S/versions"; echo; }

V1='{"type":"record","name":"T","namespace":"lab","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"T","namespace":"lab","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string","default":"n/a"}]}'
V3='{"type":"record","name":"T","namespace":"lab","fields":[{"name":"id","type":"string"}]}'

echo "a) FORWARD_TRANSITIVE + v1 + v2"; curl -sS -X PUT -H "$CT" --data '{"compatibility":"FORWARD_TRANSITIVE"}' "$SR/config/$S"; echo
reg "$V1"; reg "$V2"
echo "a) v3 con v1 viva (control) -> 409 esperado"; reg "$V3" | cut -c1-200
echo "b) soft delete de v1";  curl -sS -X DELETE "$SR/subjects/$S/versions/1"; echo
echo "b) v3 con v1 soft-deleted"; reg "$V3" | cut -c1-200
echo "versiones vivas:";      curl -sS "$SR/subjects/$S/versions"; echo
echo "versiones incl. borradas:"; curl -sS "$SR/subjects/$S/versions?deleted=true"; echo
