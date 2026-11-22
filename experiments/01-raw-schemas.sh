#!/usr/bin/env bash
# Fase 1: generar en el Schema Registry de "bss" todos los tipos de record que puede contener
# _schemas, para después inspeccionarlos en crudo (make schemas-raw C=bss).
#
# Requisito: SR accesible en $SR (por defecto http://localhost:32181, el NodePort del SR de bss).
# Los subjects siguen la nomenclatura del caso de partida: <cluster>.<domain>.<subject>.<version>-value
set -euo pipefail

SR="${SR:-http://localhost:32181}"
CT="Content-Type: application/vnd.schemaregistry.v1+json"

step() { printf '\n=== %s\n' "$*"; }
# Envía un schema Avro (pasado como JSON) a un subject. jq lo escapa como string.
register() { jq -n --arg s "$2" '{schema: $s}' | curl -sS -X POST -H "$CT" --data @- "$SR/subjects/$1/versions"; echo; }
set_compat() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$2\"}" "$SR/config/$1"; echo; }

SUBJ_OK="bss.customers.accountcreated.v1-value"       # flujo "bueno" (como el pipeline de CI)
SUBJ_NOCFG="bss.customers.accountdeleted.v1-value"    # vía oculta: sin config explícita

V1='{"type":"record","name":"AccountCreated","namespace":"lab.customers","fields":[
  {"name":"id","type":"string"},{"name":"legacyChannel","type":"string"}]}'
# v2: elimina un campo sin default -> solo BACKWARD (el reader antiguo lo necesita)
V2='{"type":"record","name":"AccountCreated","namespace":"lab.customers","fields":[
  {"name":"id","type":"string"}]}'
D1='{"type":"record","name":"AccountDeleted","namespace":"lab.customers","fields":[
  {"name":"id","type":"string"}]}'

step "Config global actual (default de Confluent)";      curl -sS "$SR/config"; echo
step "1. Flujo bueno: CONFIG FORWARD + v1";             set_compat "$SUBJ_OK" FORWARD; register "$SUBJ_OK" "$V1"
step "2. Re-registrar v1 idéntica (no debería escribir nada en _schemas)"; register "$SUBJ_OK" "$V1"
step "3. v2 solo-BACKWARD con FORWARD: el SR debe rechazarla (409)"; register "$SUBJ_OK" "$V2" || true
step "4. Excepción BACKWARD: bajar a BACKWARD, registrar v2, restaurar FORWARD"
set_compat "$SUBJ_OK" BACKWARD; register "$SUBJ_OK" "$V2"; set_compat "$SUBJ_OK" FORWARD
step "5. Subject sin config explícita (vía oculta)";      register "$SUBJ_NOCFG" "$D1"
step "6. Modo READONLY y vuelta a READWRITE"
curl -sS -X PUT -H "$CT" --data '{"mode":"READONLY"}'  "$SR/mode/$SUBJ_NOCFG"; echo
curl -sS -X PUT -H "$CT" --data '{"mode":"READWRITE"}' "$SR/mode/$SUBJ_NOCFG"; echo
step "7. Soft delete de v1 y hard delete de v1";
curl -sS -X DELETE "$SR/subjects/$SUBJ_OK/versions/1"; echo
curl -sS -X DELETE "$SR/subjects/$SUBJ_OK/versions/1?permanent=true"; echo
step "8. Borrado (soft) del subject sin config";           curl -sS -X DELETE "$SR/subjects/$SUBJ_NOCFG"; echo
step "9. Cambio de config global a FORWARD y vuelta a BACKWARD"
curl -sS -X PUT -H "$CT" --data '{"compatibility":"FORWARD"}' "$SR/config"; echo
curl -sS -X PUT -H "$CT" --data '{"compatibility":"BACKWARD"}' "$SR/config"; echo
step "Estado final: subjects (incluidos borrados)";        curl -sS "$SR/subjects?deleted=true"; echo
