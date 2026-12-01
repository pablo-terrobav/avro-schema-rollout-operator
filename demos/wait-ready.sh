#!/usr/bin/env bash
# Espera a que los seis procesos estén en vivo (cada uno lo dice en su log al terminar su puesta al día o su primer
# ciclo). Sin esto, una demostración lanzada justo tras `make demo-up` podría tocar el SR mientras el Watcher aún hace
# su arranque en frío, y ese cambio entraría en la foto inicial (STATE_OBSERVED) en vez de como transición.
set -euo pipefail
cd "$(dirname "$0")/.."
# DEMO_TARGET=lab: los Deployment del cluster LAB_CLUSTER (bss por defecto; make governance); si no, Docker Compose
if [ "${DEMO_TARGET:-compose}" = lab ]; then
  KCTX="${KCTX:-$(KUBECONFIG=.lab/kubeconfig kubectl config current-context)}"
  logs() { KUBECONFIG=.lab/kubeconfig kubectl --context "$KCTX" -n "${LAB_CLUSTER:-bss}" logs "deploy/$1" 2>/dev/null; }
else
  logs() { docker compose logs --no-log-prefix "$1" 2>/dev/null; }
fi
ready=(
  "watcher|catch-up completo. En vivo."
  "assessor|en vivo: siguiendo"
  "coordinator|eventos de rollout publicados"
  "notifier|notificaciones pedidas"
  "lineage|hechos de lineage nuevos"
  "topics|hechos de topics nuevos"
)
for i in $(seq 1 90); do
  pending=()
  for r in "${ready[@]}"; do
    # sin grep -q: con pipefail, cortar la tubería antes de tiempo (SIGPIPE) la daría por fallida
    logs "${r%%|*}" | grep -F "${r#*|}" >/dev/null || pending+=("${r%%|*}")
  done
  [ ${#pending[@]} -eq 0 ] && { echo "Los seis procesos están en vivo."; exit 0; }
  sleep 2
done
echo "❌ Tras 3 min siguen sin estar en vivo: ${pending[*]} (make demo-logs)"; exit 1
