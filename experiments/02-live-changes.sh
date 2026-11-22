#!/usr/bin/env bash
# Fase 3, escenario (c): cambios en vivo con el Watcher corriendo.
# Subject nuevo bss.billing.invoiceissued.v1-value con FORWARD:
#   1) config FORWARD          -> COMPATIBILITY_CHANGED
#   2) v1                      -> VERSION_REGISTERED (previousVersion=null)
#   3) v2 = v1 + campo con default (FULL, pasa FORWARD) -> VERSION_REGISTERED (previousVersion=1)
#   4) intento v3 que quita 'amount' sin default (rompe FORWARD) -> 409, SIN hecho
#   5) re-registro idéntico de v2 -> mismo id, SIN hecho
#   6) soft delete de v1       -> VERSION_SOFT_DELETED
set -euo pipefail
SR="${SR:-http://localhost:32181}"
S=bss.billing.invoiceissued.v1-value
CT='Content-Type: application/vnd.schemaregistry.v1+json'
reg() { jq -n --arg s "$1" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$SR/subjects/$S/versions"; echo; }

V1='{"type":"record","name":"InvoiceIssued","namespace":"bss.billing","fields":[{"name":"invoiceId","type":"string"},{"name":"amount","type":"double"}]}'
V2='{"type":"record","name":"InvoiceIssued","namespace":"bss.billing","fields":[{"name":"invoiceId","type":"string"},{"name":"amount","type":"double"},{"name":"currency","type":"string","default":"EUR"}]}'
V3='{"type":"record","name":"InvoiceIssued","namespace":"bss.billing","fields":[{"name":"invoiceId","type":"string"},{"name":"currency","type":"string","default":"EUR"}]}'

echo "1) config FORWARD";      curl -sS -X PUT -H "$CT" --data '{"compatibility":"FORWARD"}' "$SR/config/$S"; echo
echo "2) v1";                  reg "$V1"
echo "3) v2 (+currency con default)"; reg "$V2"
echo "4) v3 (quita amount) -> 409 esperado"; reg "$V3"
echo "5) re-registro de v2";   reg "$V2"
echo "6) soft delete de v1";   curl -sS -X DELETE "$SR/subjects/$S/versions/1"; echo
