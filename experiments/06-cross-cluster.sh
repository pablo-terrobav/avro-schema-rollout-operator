#!/usr/bin/env bash
# Fase 4: el mismo contrato en dos clusters (con los dos Watchers corriendo).
#
# Con la nomenclatura del caso de partida, el "mismo" contrato en dos clusters son dos subjects que solo
# difieren en el prefijo: bss.shared.customer.v1-value y cdr.shared.customer.v1-value.
# Se espera: misma huella (fingerprint), distinto schemaId (cada SR numera por su cuenta) y
# SubjectRef con el mismo domain/subject/majorVersion.
#
# Para que la huella dependa de la forma canónica y no del texto, en cdr se registra el mismo esquema
# con otro orden de atributos, espacios y un "doc" (la Parsing Canonical Form descarta "doc").
set -euo pipefail
CT='Content-Type: application/vnd.schemaregistry.v1+json'
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions"; echo; }

BSS='{"type":"record","name":"Customer","namespace":"shared","fields":[{"name":"id","type":"string"},{"name":"segment","type":"string","default":"retail"}]}'
CDR='{ "namespace": "shared", "name": "Customer", "type": "record", "doc": "registrado en cdr",
       "fields": [ { "type": "string", "name": "id" }, { "name": "segment", "default": "retail", "type": "string" } ] }'

echo "== bss"; curl -sS -X PUT -H "$CT" --data '{"compatibility":"FORWARD"}' http://localhost:32181/config/bss.shared.customer.v1-value; echo
reg http://localhost:32181 bss.shared.customer.v1-value "$BSS"
echo "== cdr"; curl -sS -X PUT -H "$CT" --data '{"compatibility":"FORWARD"}' http://localhost:32281/config/cdr.shared.customer.v1-value; echo
reg http://localhost:32281 cdr.shared.customer.v1-value "$CDR"
