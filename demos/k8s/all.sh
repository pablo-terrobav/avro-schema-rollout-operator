#!/usr/bin/env bash
# Las demostraciones con el operador (fase 4b), una detrás de otra, con un resumen al final.
cd "$(dirname "$0")"
ok=(); ko=()
for d in [0-9][0-9]-*.sh; do
  if bash "$d"; then ok+=("$d"); else ko+=("$d"); fi
done
echo; echo "════ Resumen (operador): ${#ok[@]} ✅  ${#ko[@]} ❌"
for d in "${ok[@]}"; do echo "  ✅ ${d%.sh}"; done
for d in "${ko[@]}"; do echo "  ❌ ${d%.sh}"; done
[ ${#ko[@]} -eq 0 ]
