#!/usr/bin/env bash
# Demostración 3 con el operador: uso prematuro. El status del SchemaRollout muestra la violación y sigue esperando.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.offer$RUN.v1-value"; T="$CL.sales.offer$RUN.v1.koala"; R="offer-$RUN"; NS=equipo-sales
V1='{"type":"record","name":"Offer","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Offer","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "k8s 3. Uso prematuro ($S)"
step "v1, un productor y dos consumidores"
compat "$S" FORWARD; ID1=$(register "$S" "$V1"); echo "   v1 → schema id $ID1"
topic "$T"; produce "$T" "$ID1" 3 '{"id":"o%d","legacy":"x"}'
consume "$T" pricing-app; consume "$T" reporting
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=pricing-app
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=reporting

step "SchemaRollout creado y anunciado"
k8s_rollout "$R" "$NS" "$S" "$(in_seconds 3600)" equipo-sales "quitar legacy" auto
RID=$(rollout_id "$R" "$NS")
ID2=$(backward_change "$S" "$V2"); echo "   v2 → schema id $ID2"
kcheck "schemarollout/$R" "$NS" .status.phase AWAITING_CONSUMERS

step "Solo pricing-app ha confirmado cuando el productor ya escribe con la v2"
k8s_ack pricing-$RUN "$R" "$NS" pricing-app DECLARED
kcheck schemarolloutack/pricing-$RUN equipo-pricing-app .status.result ACCEPTED
produce "$T" "$ID2" 1 '{"id":"o%d"}'
check rolloutevents rolloutId="$RID" type=ROLLOUT_VIOLATION_DETECTED pending=reporting
kcheck "schemarollout/$R" "$NS" '.status.pending[0]' reporting
CHECKS=$((CHECKS + 1))
if "${KCL[@]}" wait "schemarollout/$R" -n "$NS" --for=jsonpath='{.status.violationAt}' --timeout=30s >/dev/null 2>&1
then echo "✅ status schemarollout/$R .status.violationAt presente"; else echo "❌ sin violationAt"; FAILS=$((FAILS + 1)); fi
check notifications rolloutId="$RID" template=VIOLATION recipient=reporting

step "La violación no cierra el rollout: sigue esperando a reporting"
kcheck "schemarollout/$R" "$NS" .status.phase AWAITING_CONSUMERS 5
finish
