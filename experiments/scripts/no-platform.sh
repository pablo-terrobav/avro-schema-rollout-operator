#!/usr/bin/env bash
# Los experimentos lanzan los procesos DESDE LA MÁQUINA, con las mismas identidades que la plataforma de dentro del
# cluster. Si el operador ha puesto esa plataforma (hay un SchemaGovernance), correrían dos copias de cada proceso
# sobre los mismos topics. Este guardia lo impide (docs/diario/08 §5.13).
# Uso: experiments/scripts/no-platform.sh <cluster>          (lo llaman make exp-setup, los *-run/*-live y 09-18)
set -euo pipefail
C="${1:-bss}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
if KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl --context "$KCTX" get schemagovernance -n "$C" -o name 2>/dev/null | grep -q .; then
  echo "❌ El cluster $C tiene la plataforma dentro (SchemaGovernance en el namespace $C)." >&2
  echo "   Los experimentos lanzan los procesos desde la máquina: quítala antes con" >&2
  echo "   KUBECONFIG=.lab/kubeconfig kubectl delete schemagovernance $C -n $C   (make governance C=$C la repone)" >&2
  exit 1
fi
