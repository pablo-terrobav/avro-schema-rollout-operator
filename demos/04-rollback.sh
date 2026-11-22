#!/usr/bin/env bash
# Demostración 4: tras liberar, un consumidor se queda atrás (su lag pasa del umbral). Es una anomalía: el rollout ya
# no se completa solo, y el productor decide revertir.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.order$RUN.v1-value"; T="$CL.sales.order$RUN.v1.zafiro"
V1='{"type":"record","name":"Order","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Order","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "4. Rollback tras una anomalía ($S)"
step "v1, un productor y dos consumidores"
compat "$S" FORWARD; ID1=$(register "$S" "$V1"); echo "   v1 → schema id $ID1"
topic "$T"; produce "$T" "$ID1" 3 '{"id":"r%d","legacy":"x"}'
consume "$T" fulfillment; consume "$T" invoicing
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=fulfillment
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=invoicing

step "Rollout pedido, anunciado y confirmado por los dos: READY"
RID=$(request subject="$S" release="$(in_seconds 3600)" owner=equipo-sales reason="quitar legacy" auto=true by=ana)
ID2=$(backward_change "$S" "$V2"); echo "   v2 → schema id $ID2"
check rollout id="$RID" status=AWAITING_CONSUMERS
rollout ack id="$RID" participant=fulfillment type=declared by=fulfillment
rollout ack id="$RID" participant=invoicing type=declared by=invoicing
check rollout id="$RID" status=READY

step "El productor libera; fulfillment sigue al día pero invoicing deja de leer (lag > 5)"
produce "$T" "$ID2" 10 '{"id":"r%d"}'
consume "$T" fulfillment
check rollout id="$RID" status=RELEASED
check rolloutevents rolloutId="$RID" type=ROLLOUT_ANOMALY_DETECTED participant=invoicing kind=LAG
check notifications rolloutId="$RID" template=ANOMALY recipient=equipo-sales

step "Pasada la ventana de monitorización NO se completa solo: lo decide una persona"
sleep 25
check rollout id="$RID" status=RELEASED timeout=5

step "El productor revierte"
rollout rollback id="$RID" by=equipo-sales reason="invoicing no procesa la v2"
check rollout id="$RID" status=ROLLED_BACK
check notifications rolloutId="$RID" template=ROLLED_BACK recipient=invoicing
finish
