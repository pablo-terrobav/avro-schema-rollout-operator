#!/usr/bin/env bash
# Cruza _schemas con el topic de hechos de un cluster (Fase 5): para cada record de _schemas con
# offset > <desde>, ¿hay algún hecho con esa sourcePosition? Resume también los huecos publicados.
#
# Uso: experiments/scripts/check-facts.sh <cluster> <desde-offset>
# Un record sin hecho no siempre es un error: NOOP y CONFIG que repiten el valor vigente no generan
# hecho (D-44). Por eso se muestra el keytype de cada uno.
set -euo pipefail
C="${1:?cluster}"; FROM="${2:?desde-offset}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT

kcat -F "$ROOT/.lab/certs/$C/avro-watcher/kcat.conf" -C -t _schemas -p 0 -o beginning -e -q \
     -f '%o %k\n' 2>/dev/null | awk -v from="$FROM" '$1 > from' \
  | sed -E 's/^([0-9]+) .*"keytype":"([A-Z_]+)".*/\1 \2/' > "$TMP/records"
make -s -C "$ROOT" watcher-dump C="$C" 2>/dev/null | grep '^p[0-9]' \
  | awk -F' \\| ' '{ split($4, a, ":"); print a[2], $3 }' | sort -n > "$TMP/facts"

total=0; covered=0; missing=0
while read -r off type; do
  total=$((total + 1))
  if grep -q "^$off " "$TMP/facts"; then covered=$((covered + 1)); else missing=$((missing + 1)); echo "sin hecho: $off ($type)"; fi
done < "$TMP/records"
echo "records de _schemas > $FROM: $total | con hecho: $covered | sin hecho: $missing"
echo "huecos publicados: $(awk -v from="$FROM" '$1 > from && $2 == "SOURCE_GAP_DETECTED"' "$TMP/facts" | wc -l | tr -d ' ')"
