#!/usr/bin/env bash
# Demostración 3: el productor escribe con la versión nueva ANTES de que los consumidores confirmen.
# El sampler del wire lo ve y el coordinador lo registra como violación, con la lista de quién queda en riesgo.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.offer$RUN.v1-value"; T="$CL.sales.offer$RUN.v1.koala"
V1='{"type":"record","name":"Offer","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Offer","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "3. Uso prematuro ($S)"
step "v1, un productor y dos consumidores"
compat "$S" FORWARD; ID1=$(register "$S" "$V1"); echo "   v1 → schema id $ID1"
topic "$T"; produce "$T" "$ID1" 3 '{"id":"o%d","legacy":"x"}'
consume "$T" pricing-app; consume "$T" reporting
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=pricing-app
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=reporting

step "Rollout pedido y anunciado"
RID=$(request subject="$S" release="$(in_seconds 3600)" owner=equipo-sales reason="quitar legacy" auto=true by=ana)
ID2=$(backward_change "$S" "$V2"); echo "   v2 → schema id $ID2"
check rollout id="$RID" status=AWAITING_CONSUMERS

step "Solo pricing-app ha confirmado cuando el productor ya escribe con la v2"
rollout ack id="$RID" participant=pricing-app type=declared by=pricing-app
produce "$T" "$ID2" 1 '{"id":"o%d"}'
check rolloutevents rolloutId="$RID" type=ROLLOUT_VIOLATION_DETECTED pending=reporting
check notifications rolloutId="$RID" template=VIOLATION recipient=reporting
outbox reporting "VIOLACIÓN"

step "La violación no cierra el rollout: sigue esperando a reporting"
check rollout id="$RID" status=AWAITING_CONSUMERS timeout=5
finish
