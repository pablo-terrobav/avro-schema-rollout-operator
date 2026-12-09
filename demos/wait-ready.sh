#!/usr/bin/env bash
# Espera a que los seis procesos estén en vivo: cada uno, al terminar su puesta al día o su primer ciclo, lo escribe en
# un fichero que miran la readinessProbe (lab) y el healthcheck (Compose). Sin esto, una demostración lanzada justo tras
# arrancar podría tocar el SR mientras el Watcher aún hace su arranque en frío, y ese cambio entraría en la foto inicial
# (STATE_OBSERVED) en vez de como transición. Antes se buscaban líneas del log, que kubelet rota (docs/diario/08 §7.9).
set -euo pipefail
cd "$(dirname "$0")/.."
# DEMO_TARGET=lab: los Deployment del cluster LAB_CLUSTER (bss por defecto; make governance); si no, Docker Compose
if [ "${DEMO_TARGET:-compose}" = lab ]; then
  KCTX="${KCTX:-$(KUBECONFIG=.lab/kubeconfig kubectl config current-context)}"
  k() { KUBECONFIG=.lab/kubeconfig kubectl --context "$KCTX" -n "${LAB_CLUSTER:-bss}" "$@"; }
  # listo = (1) el status es del spec actual, y su réplica está actualizada y Ready (tras un cambio, la vieja no
  # cuenta); y (2) el contenedor que corre ahora tiene el fichero: justo tras arrancar el nodo, el status es el de antes
  # de apagarlo hasta que kubelet lo pone al día, y exec siempre llega al contenedor actual
  ready() {
    local s
    s=$(k get "deploy/$1" -o \
      jsonpath='{.metadata.generation}/{.status.observedGeneration} {.status.readyReplicas}/{.status.updatedReplicas}' \
      2>/dev/null) || return 1
    [ "${s#* }" = 1/1 ] && [ "${s%%/*}" = "$(echo "${s%% *}" | cut -d/ -f2)" ] \
      && k exec "deploy/$1" -- test -f /tmp/avro-ready >/dev/null 2>&1
  }
else
  ready() { [ "$(docker compose ps --format '{{.Health}}' "$1" 2>/dev/null)" = healthy ]; }
fi
procs=(watcher assessor coordinator notifier lineage topics)
for _ in $(seq 1 90); do
  pending=()
  for p in "${procs[@]}"; do
    ready "$p" || pending+=("$p")
  done
  [ ${#pending[@]} -eq 0 ] && { echo "Los seis procesos están en vivo."; exit 0; }
  sleep 2
done
echo "❌ Tras 3 min siguen sin estar en vivo: ${pending[*]} (make demo-logs)"; exit 1
