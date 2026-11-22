#!/usr/bin/env bash
# Demostración 2 con el operador: el rollout completo, con recursos. El productor crea un SchemaRollout (auto: los
# participantes salen del lineage); billing-app crea un SchemaRolloutAck con un lector que no sirve (REJECTED en su
# status), lo corrige (nueva generación: se evalúa otra vez) y crm-sync declara con el suyo. El wire libera y se completa.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.quote$RUN.v1-value"; T="$CL.sales.quote$RUN.v1.nimbus"; R="quote-$RUN"; NS=equipo-sales
V1='{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacyNote","type":"string"}]}'
V2='{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
READER_KO=$V1
READER_OK=$V2

title "k8s 2. Rollout completo ($S)"
step "Hoy: v1 en FORWARD, un productor y dos consumidores (billing-app, crm-sync)"
compat "$S" FORWARD; ID1=$(register "$S" "$V1"); echo "   v1 → schema id $ID1"
topic "$T"; produce "$T" "$ID1" 3 '{"id":"q%d","legacyNote":"nota"}'
consume "$T" billing-app; consume "$T" crm-sync
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=billing-app
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=crm-sync

step "El productor crea un SchemaRollout en su namespace (participantes: auto)"
k8s_rollout "$R" "$NS" "$S" "$(in_seconds 3600)" equipo-sales "quitar legacyNote" auto
kcheck "schemarollout/$R" "$NS" .status.phase APPROVED
RID=$(rollout_id "$R" "$NS"); echo "   rolloutId (del status): $RID"
check rollout id="$RID" status=APPROVED

step "Registra la v2 en su ventana BACKWARD: el coordinador la anuncia y el status lo refleja"
echo "   v2 → schema id $(backward_change "$S" "$V2")"
kcheck "schemarollout/$R" "$NS" .status.phase AWAITING_CONSUMERS
kcheck "schemarollout/$R" "$NS" .status.announcedVersion 2
kcheck "schemarollout/$R" "$NS" .status.participants.billing-app PENDING
check notifications rolloutId="$RID" template=ANNOUNCED recipient=billing-app

step "billing-app confirma en su namespace con un lector (en un ConfigMap) que no lee la v2"
k8s_ack billing-$RUN "$R" "$NS" billing-app VERIFIED "$READER_KO" configmap
kcheck schemarolloutack/billing-$RUN equipo-billing-app .status.result REJECTED
"${KCL[@]}" get schemarolloutack/billing-$RUN -n equipo-billing-app -o jsonpath='{.status.reasons[0]}' | cut -c1-120 \
  | sed 's/^/   motivo: /'; echo
check notifications rolloutId="$RID" template=ACK_REJECTED recipient=billing-app

step "billing-app corrige su lector (nueva generación del recurso: se evalúa otra vez) y crm-sync declara"
"${KCL[@]}" create configmap billing-$RUN-reader -n equipo-billing-app --from-literal=reader.avsc="$READER_OK" \
  --dry-run=client -o yaml | kapply
k8s_patch schemarolloutack/billing-$RUN equipo-billing-app '{"spec":{"justification":"lector corregido '"$RUN"'"}}'
k8s_ack crm-$RUN "$R" "$NS" crm-sync DECLARED
kcheck schemarolloutack/billing-$RUN equipo-billing-app .status.result ACCEPTED
kcheck schemarolloutack/crm-$RUN equipo-crm-sync .status.result ACCEPTED
kcheck "schemarollout/$R" "$NS" .status.phase READY
check rollout id="$RID" status=READY

step "El productor libera escribiendo con la v2: el wire lo ve"
ID2=$(register "$S" "$V2"); produce "$T" "$ID2" 2 '{"id":"q%d"}'
kcheck "schemarollout/$R" "$NS" .status.phase RELEASED
consume "$T" billing-app; consume "$T" crm-sync
kcheck "schemarollout/$R" "$NS" .status.phase COMPLETED 90
check rolloutevents rolloutId="$RID" type=ROLLOUT_COMPLETED completedBy=monitoring
check notifications rolloutId="$RID" template=COMPLETED recipient=billing-app
finish
