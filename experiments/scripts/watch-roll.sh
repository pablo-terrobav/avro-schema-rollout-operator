#!/usr/bin/env bash
# Observa un cambio en un cluster de Strimzi (Fase 5): cada segundo lee el pod del broker y el recurso
# Kafka y escribe una línea solo cuando algo cambia. Termina cuando el Kafka está Ready con
# status.kafkaVersion = <versión> y status.kafkaMetadataVersion = <metadata>.
#
# Uso: experiments/scripts/watch-roll.sh <cluster> <versión> <metadata>     p. ej.: experiments/scripts/watch-roll.sh bss 4.0.0 3.9-IV0
set -uo pipefail
C="${1:?cluster}"; V="${2:?versión}"; M="${3:?metadataVersion}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
k() { KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl --context "$KCTX" -n "$C" "$@"; }
prev=""; start=$(date +%s)
while true; do
  pod=$(k get pod "$C-dual-role-0" -o jsonpath='{.status.phase}/ready={.status.containerStatuses[0].ready}/restarts={.status.containerStatuses[0].restartCount}/uid={.metadata.uid}/{.spec.containers[0].image}' 2>/dev/null | sed 's#quay.io/strimzi/kafka:##; s#/uid=\([0-9a-f]\{8\}\)[^/]*#/uid=\1#')
  kf=$(k get kafka "$C" -o jsonpath='Ready={.status.conditions[?(@.type=="Ready")].status}{range .status.conditions[?(@.type=="Warning")]}+Warning{end}/kafka={.status.kafkaVersion}/metadata={.status.kafkaMetadataVersion}' 2>/dev/null)
  cur="pod[${pod:-ausente}] kafka[$kf]"
  [ "$cur" != "$prev" ] && { echo "$(date +%H:%M:%S) +$(( $(date +%s) - start ))s $cur"; prev="$cur"; }
  case "$kf" in "Ready=True/kafka=$V/metadata=$M"|"Ready=True+Warning/kafka=$V/metadata=$M") [[ "$pod" == Running/ready=true* ]] && exit 0;; esac
  sleep 1
done
