#!/usr/bin/env bash
# Fase 3, escenario (e): ¿min.compaction.lag.ms protege las transiciones recientes?
# Con las mismas condiciones agresivas del escenario (d) más min.compaction.lag.ms=1h, se hacen
# dos cambios sobre la misma clave y se fuerza el roll. Si la protección funciona, el cleaner no
# debe tocar ninguno de los records de menos de 1 h, aunque estén duplicados por clave.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
SR="${SR:-http://localhost:32181}"
CT='Content-Type: application/vnd.schemaregistry.v1+json'
S=bss.lab.ping.v1-value
k() { KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl --context "$KCTX" -n bss "$@"; }
admin() { k exec deploy/kafka-toolbox -- "$@" --bootstrap-server bss-kafka-bootstrap.bss.svc:9093 --command-config /tmp/client.properties 2>/dev/null; }
count() { make -s -C "$ROOT" schemas-raw C=bss | grep -c 'Offset:'; }
cfg() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$1\"}" "$SR/config/$S"; echo; }

admin bin/kafka-configs.sh --entity-type topics --entity-name _schemas --alter \
  --add-config segment.ms=5000,min.cleanable.dirty.ratio=0.01,delete.retention.ms=0,min.compaction.lag.ms=3600000
cfg FORWARD; cfg FULL; sleep 6
before=$(count); cfg FORWARD          # este record provoca el roll del segmento
echo "records antes de esperar al cleaner: $((before + 1))"
sleep 60
echo "records tras 60 s: $(count)"
k exec bss-dual-role-0 -c kafka -- sh -c 'ls /var/lib/kafka/data-0/kafka-log0/_schemas-0/ | grep "\.log$" | tr "\n" " "'; echo

echo "== restaurando la configuración de _schemas"
admin bin/kafka-configs.sh --entity-type topics --entity-name _schemas --alter \
  --delete-config segment.ms,min.cleanable.dirty.ratio,delete.retention.ms,min.compaction.lag.ms
