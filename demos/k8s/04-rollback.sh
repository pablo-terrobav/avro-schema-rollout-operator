#!/usr/bin/env bash
# Demostración 4 con el operador: anomalía tras liberar y rollback pedido en el spec del SchemaRollout.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.order$RUN.v1-value"; T="$CL.sales.order$RUN.v1.zafiro"; R="order-$RUN"; NS=equipo-sales
V1='{"type":"record","name":"Order","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Order","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "k8s 4. Rollback tras una anomalía ($S)"
step "v1, un productor y dos consumidores"
compat "$S" FORWARD; ID1=$(register "$S" "$V1"); echo "   v1 → schema id $ID1"
topic "$T"; produce "$T" "$ID1" 3 '{"id":"r%d","legacy":"x"}'
consume "$T" fulfillment; consume "$T" invoicing
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=fulfillment
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=invoicing

step "SchemaRollout, anuncio y dos acks: READY"
k8s_rollout "$R" "$NS" "$S" "$(in_seconds 3600)" equipo-sales "quitar legacy" auto
RID=$(rollout_id "$R" "$NS")
ID2=$(backward_change "$S" "$V2"); echo "   v2 → schema id $ID2"
kcheck "schemarollout/$R" "$NS" .status.phase AWAITING_CONSUMERS
k8s_ack fulfillment-$RUN "$R" "$NS" fulfillment DECLARED
k8s_ack invoicing-$RUN "$R" "$NS" invoicing DECLARED
kcheck "schemarollout/$R" "$NS" .status.phase READY

step "El productor libera; invoicing deja de leer (lag > 5): anomalía en el status"
produce "$T" "$ID2" 10 '{"id":"r%d"}'
consume "$T" fulfillment
kcheck "schemarollout/$R" "$NS" .status.phase RELEASED
kcheck "schemarollout/$R" "$NS" .status.anomalies.invoicing LAG
check notifications rolloutId="$RID" template=ANOMALY recipient=equipo-sales

step "Pasada la ventana de monitorización NO se completa solo"
sleep 25
kcheck "schemarollout/$R" "$NS" .status.phase RELEASED 5

step "El productor revierte: lo pide en el spec del recurso"
k8s_patch "schemarollout/$R" "$NS" '{"spec":{"rollback":{"reason":"invoicing no procesa la v2"}}}'
kcheck "schemarollout/$R" "$NS" .status.phase ROLLED_BACK
check rolloutevents rolloutId="$RID" type=ROLLOUT_ROLLED_BACK rolledBackBy="k8s:$NS/$R"
check notifications rolloutId="$RID" template=ROLLED_BACK recipient=invoicing
finish
