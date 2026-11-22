#!/usr/bin/env bash
# Fase 3, escenario (d): compactación forzada de _schemas.
#
# El cleaner nunca toca el segmento activo, y con los valores por defecto (segment.ms = 7 días,
# min.cleanable.dirty.ratio = 0.5) el _schemas del lab no se compactaría nunca. Se bajan
# temporalmente esos valores, se provoca el roll del segmento con un cambio real en el SR y se
# espera a que el cleaner reduzca el log. Al final se restaura la configuración.
#
#   PASADA 1: compacta el segmento 0 -> queda el último valor por clave (los tombstones siguen).
#   PASADA 2: con delete.retention.ms=0, los tombstones ya limpiados una vez desaparecen.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
SR="${SR:-http://localhost:32181}"
CT='Content-Type: application/vnd.schemaregistry.v1+json'
k() { KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl --context "$KCTX" -n bss "$@"; }
admin() { k exec deploy/kafka-toolbox -- "$@" --bootstrap-server bss-kafka-bootstrap.bss.svc:9093 --command-config /tmp/client.properties 2>/dev/null; }
# Recuento con kcat desde el Mac (~1 s); con el consumidor de consola del toolbox eran ~8 s por llamada.
count() { kcat -F "$ROOT/.lab/certs/bss/avro-watcher/kcat.conf" -C -t _schemas -p 0 -o beginning -e -q -f '%o\n' | wc -l | tr -d ' '; }
segments() { k exec bss-dual-role-0 -c kafka -- sh -c 'ls /var/lib/kafka/data-0/kafka-log0/_schemas-0/ | grep "\.log$" | tr "\n" " "'; echo; }
trigger() {  # cambio real (y distinto cada vez) para que se escriba un record y el segmento rote
  curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$1\"}" "$SR/config/bss.lab.ping.v1-value"; echo
}
wait_shrink() {  # espera (hasta $2 s, 90 por defecto) a que el número de records baje de $1
  local max="${2:-90}" n
  for i in $(seq 1 $((max / 5))); do n=$(count); [ "$n" -lt "$1" ] && { echo "records en _schemas: $n"; return; }; sleep 5; done
  echo "el cleaner no ha actuado en $max s (records: $n): no quedaba nada compactable"; return 1
}

echo "== antes: $(count) records; segmentos: $(segments)"
admin bin/kafka-configs.sh --entity-type topics --entity-name _schemas --alter \
  --add-config segment.ms=5000,min.cleanable.dirty.ratio=0.01,delete.retention.ms=0
sleep 6

echo "== pasada 1: roll del segmento con un cambio real"
before=$(count); trigger FULL
wait_shrink "$before"; echo "segmentos: $(segments)"

echo "== pasada 2: otro roll para que el cleaner elimine los tombstones"
sleep 6; before=$(count); trigger FORWARD
wait_shrink "$before" 45 || true; echo "segmentos: $(segments)"

echo "== restaurando la configuración de _schemas"
admin bin/kafka-configs.sh --entity-type topics --entity-name _schemas --alter \
  --delete-config segment.ms,min.cleanable.dirty.ratio,delete.retention.ms
