#!/usr/bin/env bash
# Sonda de escritura en un Schema Registry (Fase 5): cada 2 s alterna la compatibilidad de un
# subject de prueba entre FULL y FORWARD y escribe "hora;código HTTP;tiempo;nivel;respuesta".
# Cada escritura correcta es un record nuevo en _schemas, así que la sonda también genera los
# cambios que el Watcher debe convertir en hechos durante el upgrade.
#
# Uso: experiments/scripts/sr-probe.sh <sr-url> <subject> [intervalo-s]     (Ctrl+C o kill para parar)
set -uo pipefail
SR="${1:?sr-url}"; SUBJECT="${2:?subject}"; EVERY="${3:-2}"
CT='Content-Type: application/vnd.schemaregistry.v1+json'
i=0
while true; do
  [ $((i % 2)) -eq 0 ] && level=FULL || level=FORWARD
  out=$(curl -s -m 5 -o /dev/stdout -w ';%{http_code};%{time_total}' -X PUT -H "$CT" \
        --data "{\"compatibility\":\"$level\"}" "$SR/config/$SUBJECT" 2>/dev/null)
  body="${out%;*;*}"; rest="${out#"$body"}"
  echo "$(date +%H:%M:%S)${rest};${level};${body:0:120}"
  i=$((i + 1)); sleep "$EVERY"
done
