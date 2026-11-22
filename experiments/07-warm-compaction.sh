#!/usr/bin/env bash
# Watcher v0.3, H-01 provocado: cambios con el Watcher de bss PARADO y compactación antes de arrancarlo.
#   1) ping: FULL y FORWARD (dos records de la misma clave)
#   2) experiments/04-forced-compaction.sh: añade FULL (roll 1) y FORWARD (roll 2) y compacta
# Esperado al arrancar el Watcher: SOURCE_GAP_DETECTED con los offsets perdidos y transiciones cuyo
# 'from' sale de lo último publicado (FORWARD), no null.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CT='Content-Type: application/vnd.schemaregistry.v1+json'
cfg() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$1\"}" http://localhost:32181/config/bss.lab.ping.v1-value; echo; }
pgrep -f 'avro-schema-rollout.jar run experiments/config/lab-bss' >/dev/null && { echo "Para antes el Watcher de bss"; exit 1; }
cfg FULL; cfg FORWARD
"$ROOT/experiments/04-forced-compaction.sh"
