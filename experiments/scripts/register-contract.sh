#!/usr/bin/env bash
# Registra un contrato de eventos en un Schema Registry, como lo haría el pipeline del contrato
# (el Watcher nunca registra: auto.register.schemas=false, D-42).
#
# Uso: experiments/scripts/register-contract.sh <sr-url> <subject> <fichero.avsc> [compatibilidad]
#   p. ej.: experiments/scripts/register-contract.sh http://localhost:32181 bss.platform.schemafacts.v1-value \
#             contract/avro/schemafacts.avsc FORWARD_TRANSITIVE
#
# Orden: 1) fija la compatibilidad del subject (docs/diario/04 §7: FORWARD_TRANSITIVE para los contratos),
#        2) si ya hay versiones, comprueba la compatibilidad contra todas, 3) registra.
set -euo pipefail

SR="${1:?sr-url}"; SUBJECT="${2:?subject}"; AVSC="${3:?avsc}"; COMPAT="${4:-FORWARD_TRANSITIVE}"
CT='Content-Type: application/vnd.schemaregistry.v1+json'
BODY=$(jq -n --rawfile s "$AVSC" '{schemaType:"AVRO", schema:$s}')

echo "== compatibilidad de $SUBJECT -> $COMPAT"
curl -sf -X PUT -H "$CT" --data "{\"compatibility\":\"$COMPAT\"}" "$SR/config/$SUBJECT"; echo

if curl -sf "$SR/subjects/$SUBJECT/versions" >/dev/null 2>&1; then
  echo "== comprobación de compatibilidad contra las versiones existentes"
  curl -sf -X POST -H "$CT" --data "$BODY" "$SR/compatibility/subjects/$SUBJECT/versions?verbose=true" | jq -c .
fi

echo "== registro"
curl -sS -X POST -H "$CT" --data "$BODY" "$SR/subjects/$SUBJECT/versions"; echo
curl -sf "$SR/subjects/$SUBJECT/versions"; echo
