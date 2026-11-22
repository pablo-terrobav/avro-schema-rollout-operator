#!/usr/bin/env bash
# Demostración 2: una excepción BACKWARD coordinada de principio a fin.
# Los participantes salen del lineage (los consumer groups que leen el topic), uno confirma enviando su esquema de
# lector (primero uno que no sirve: rechazado), otro declara que está listo, el productor libera (el wire lo ve) y,
# pasada la ventana de monitorización sin anomalías, el rollout se completa solo.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.quote$RUN.v1-value"; T="$CL.sales.quote$RUN.v1.nimbus"
V1='{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacyNote","type":"string"}]}'
V2='{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
# Un lector que exige un campo que la v2 no trae (no puede leerla) y otro preparado (solo 'id')
READER_KO=$(reader quote-ko '{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacyNote","type":"string"}]}')
READER_OK=$(reader quote-ok '{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"}]}')

title "2. Rollout completo ($S)"
step "Hoy: v1 en FORWARD, un productor escribiendo y dos consumidores (billing-app, crm-sync) leyendo"
compat "$S" FORWARD; ID1=$(register "$S" "$V1"); echo "   v1 → schema id $ID1"
topic "$T"; produce "$T" "$ID1" 3 '{"id":"q%d","legacyNote":"nota"}'
consume "$T" billing-app; consume "$T" crm-sync
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=billing-app
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=crm-sync

step "El productor pide el rollout; los participantes los pone el lineage (auto=true)"
RID=$(request subject="$S" release="$(in_seconds 3600)" owner=equipo-sales reason="quitar legacyNote" auto=true by=ana)
echo "   rolloutId: $RID"
check rollout id="$RID" status=APPROVED

step "Registra la v2 (quita legacyNote) en su ventana BACKWARD: el coordinador lo anuncia"
echo "   v2 → schema id $(backward_change "$S" "$V2")"
check rollout id="$RID" status=AWAITING_CONSUMERS
check notifications rolloutId="$RID" template=ANNOUNCED recipient=billing-app
outbox billing-app "VERIFIED"

step "billing-app envía un lector que no lee la v2: rechazado, y se le dice por qué"
rollout ack id="$RID" participant=billing-app type=verified reader="$READER_KO" by=billing-app
check rolloutevents rolloutId="$RID" type=CONSUMER_ACK_EVALUATED participant=billing-app result=REJECTED
check notifications rolloutId="$RID" template=ACK_REJECTED recipient=billing-app

step "billing-app envía su lector ya preparado, y crm-sync declara que está listo: READY"
rollout ack id="$RID" participant=billing-app type=verified reader="$READER_OK" by=billing-app
rollout ack id="$RID" participant=crm-sync type=declared by=crm-sync
check rollout id="$RID" status=READY
check notifications rolloutId="$RID" template=READY recipient=equipo-sales

step "El productor libera: escribe con la v2. Nadie lo comunica, el sampler del wire lo ve"
ID2=$(register "$S" "$V2"); produce "$T" "$ID2" 2 '{"id":"q%d"}'
check rollout id="$RID" status=RELEASED

step "Los consumidores siguen al día; pasada la ventana de monitorización (20 s) se completa solo"
consume "$T" billing-app; consume "$T" crm-sync
check rollout id="$RID" status=COMPLETED timeout=90
check rolloutevents rolloutId="$RID" type=ROLLOUT_COMPLETED completedBy=monitoring
check notifications rolloutId="$RID" template=COMPLETED recipient=billing-app
finish
