#!/usr/bin/env bash
# Genera los manifiestos de un cluster nuevo a partir de los de "bss" (Fase 4, D-54).
#
# Uso: scripts/new-cluster.sh <cluster> <base-de-puertos>     p. ej.: scripts/new-cluster.sh cdr 322
#   Kafka bootstrap -> <base>00, broker 0 -> <base>01, Schema Registry -> <base>81
#   bss usa la base 321 (32100, 32101, 32181).
#
# Los ficheros generados se versionan tal cual (declarativos, como en GitOps): se pueden leer y
# modificar a mano. Para muchos clusters lo natural sería Kustomize (base + overlays).
set -euo pipefail
NEW="${1:?cluster}"; BASE="${2:?base de puertos, p. ej. 322}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SRC="$ROOT/infra/clusters/bss"; DST="$ROOT/infra/clusters/$NEW"
[ -e "$DST" ] && { echo "Ya existe $DST"; exit 1; }

mkdir -p "$DST/topics"
for f in $(cd "$SRC" && find . -name '*.yaml'); do
  # perl y no sed: el sed de macOS (BSD) no admite \b (límite de palabra)
  perl -pe "s/\bbss\b/$NEW/g; s/32100/${BASE}00/g; s/32101/${BASE}01/g; s/32181/${BASE}81/g" \
      "$SRC/$f" > "$DST/$f"
done
# Un .properties por proceso (watcher, assessor, coordinator, notifier, lineage, topics), copiados de los de bss
GEN=()
for SRC in "$ROOT"/experiments/config/lab-bss*.properties; do
  OUT="$ROOT/experiments/config/$(basename "$SRC" | sed "s/lab-bss/lab-$NEW/")"
  perl -pe "s/\bbss\b/$NEW/g; s/32181/${BASE}81/g" "$SRC" > "$OUT"
  GEN+=("$OUT")
done
echo "Generado $DST y ${#GEN[@]} ficheros experiments/config/lab-$NEW*.properties"
grep -rn 'bss' "$DST" "${GEN[@]}" && echo "^ revisar: quedan referencias a bss" || echo "Sin referencias a bss"
