#!/usr/bin/env bash
# Opción D, topicfacts hacia las evaluaciones (docs/diario/05 §6v). Requiere topicfacts v1, lineage y assessments v4, y que el
# avro-assessor lea topicfacts (make cluster-users). Subject bss.sales.coupon.v1 (con un rollout abierto).
#
#  1) Se crea un tenant topic NUEVO con retention.ms=-1 mientras hay un rollout abierto del subject:
#     TENANT_ADDED_DURING_ROLLOUT y UNBOUNDED_RETENTION.
#  2) Un consumer group lo consume (offsets confirmados): el lineage lo vincula a ese tenant.
#  3) Se borra el topic con el group aún vinculado: TOPIC_DELETED_WITH_CONSUMERS.
set -euo pipefail
# Fechas relativas a hoy (los experimentos no caducan): in_days <n> [HH:MM] -> ISO-8601 en UTC, n días después
in_days() { date -u -d "+$1 days" +%Y-%m-%dT${2:-09:00}:00Z 2>/dev/null || date -u -v+"$1"d +%Y-%m-%dT${2:-09:00}:00Z; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
"$ROOT/experiments/scripts/no-platform.sh" bss
# El contexto del lab activo (kind o Colima): el único que hay en el kubeconfig aislado (D-14)
KCTX="${KCTX:-$(KUBECONFIG="$ROOT/.lab/kubeconfig" kubectl config current-context)}"
J=cli/target/avro-schema-rollout.jar; T=bss.sales.coupon.v1.nimbus; B=bss-kafka-bootstrap.bss.svc:9093
Q=bss.sales.coupon.v1-value; C=experiments/config/lab-bss-coordinator.properties
k() { env KUBECONFIG=.lab/kubeconfig kubectl --context "$KCTX" exec -i -n bss deploy/kafka-toolbox -- "$@"; }
adm() { k "$1" --bootstrap-server $B --command-config /tmp/client.properties "${@:2}"; }
topics() { java -jar $J topics experiments/config/lab-bss-topics.properties 2>&1 | grep -E "^p[0-9]" | cut -c1-150 || true; }
lineage() { java -jar $J lineage experiments/config/lab-bss-lineage.properties 2>&1 | grep -E "^p[0-9]" | grep -E "GROUP" | cut -c1-150 || true; }
judge() { java -jar $J assess experiments/config/lab-bss-assessor.properties 2>&1 | grep -E "UNBOUNDED|TENANT_ADDED|TOPIC_DELETED" | cut -c1-170 || true; }

echo "== 0) rollout abierto del subject (si no hay, se abre uno)"
if ! java -jar $J rollout $C status 2>&1 | grep "$Q" | grep -q -E "AWAITING|APPROVED|READY|OVERDUE"; then
  java -Drollout.minNoticeBusinessDays=0 -jar $J rollout $C request subject=$Q release=$(in_days 39) \
    owner=equipo-sales reason="escenario 18" participants=web by=ana 2>&1 | grep -E "RECHAZADO|rolloutId" | cut -c1-100
fi
java -jar $J rollout $C status 2>&1 | grep "$Q" | tail -1 | cut -c1-150
adm bin/kafka-topics.sh --delete --topic $T >/dev/null 2>&1 || true; sleep 4; topics >/dev/null; lineage >/dev/null

echo "== 1) tenant nuevo con retención infinita durante el rollout"
adm bin/kafka-topics.sh --create --topic $T --partitions 1 --replication-factor 1 --config retention.ms=-1 2>&1 | tail -1
sleep 2; topics; judge

echo "== 2) un group lo consume y confirma offsets; el lineage lo vincula"
printf 'x1\nx2\n' | k bin/kafka-console-producer.sh --bootstrap-server $B --producer.config /tmp/client.properties --topic $T 2>&1 | tail -1
k bin/kafka-console-consumer.sh --bootstrap-server $B --consumer.config /tmp/client.properties --topic $T --group coupon-tmp \
  --from-beginning --max-messages 2 --timeout-ms 15000 2>&1 | tail -1
lineage

echo "== 3) se borra el topic con el group aún vinculado"
adm bin/kafka-topics.sh --delete --topic $T >/dev/null 2>&1; sleep 4
topics; judge
echo "-- después el lineage lo desvincula (Kafka borra los offsets del topic):"; lineage
echo "-- repetir no cambia nada:"; topics; lineage; judge | wc -l | xargs echo "juicios ya publicados (sin nuevos):" >/dev/null
