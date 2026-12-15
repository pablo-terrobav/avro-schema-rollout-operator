#!/usr/bin/env bash
# Las demostraciones con el operador (fase 4b), una detrás de otra, con un resumen al final.
#
# DEMOS_SKIP="07 08": los números de las que no se ejecutan. Son órdenes explícitas, no detección: si falta un cluster
# y no se ha pedido saltar la demostración que lo usa, falla. Lo usa la CI de GitHub, que monta solo bss (la 07 necesita
# también cdr; docs/diario/08, fase 10).
cd "$(dirname "$0")"
ok=(); ko=(); skipped=()
for d in [0-9][0-9]-*.sh; do
  case " ${DEMOS_SKIP:-} " in *" ${d%%-*} "*) skipped+=("$d"); continue ;; esac
  if bash "$d"; then ok+=("$d"); else ko+=("$d"); fi
done
echo; echo "════ Resumen (operador): ${#ok[@]} ✅  ${#ko[@]} ❌  ${#skipped[@]} omitidas"
for d in "${ok[@]}"; do echo "  ✅ ${d%.sh}"; done
for d in "${ko[@]}"; do echo "  ❌ ${d%.sh}"; done
for d in "${skipped[@]}"; do echo "  ⏭️  ${d%.sh} (omitida: DEMOS_SKIP)"; done
[ ${#ko[@]} -eq 0 ]
