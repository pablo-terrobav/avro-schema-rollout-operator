#!/usr/bin/env bash
# Demostración 8 con el operador: después de un rollout completado (C-2, docs/diario/08 §8). El rollout de la v2 quita un
# campo obligatorio y se completa: certifica que nadie lee ya con la v1. La v3, un cambio inocente, ya no se compara con
# los lectores de la v1 (no hay UNANNOUNCED_BACKWARD_CHANGE), aunque vsLive, que sí lo hace, la siga viendo
# BACKWARD_ONLY. Y borrar la v1 para limpiar ya no es un atajo (no hay SOFT_DELETE_BYPASS).
source "$(dirname "$0")/lib.sh"
S="$CL.sales.ticket$RUN.v1-value"; T="$CL.sales.ticket$RUN.v1.nimbus"; R="ticket-$RUN"; NS=equipo-sales
V1='{"type":"record","name":"Ticket","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"fax","type":"string"}]}'
V2='{"type":"record","name":"Ticket","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
V3='{"type":"record","name":"Ticket","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"note","type":["null","string"],"default":null}]}'
V4='{"type":"record","name":"Ticket","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"note","type":["null","string"],"default":null},{"name":"channel","type":["null","string"],"default":null}]}'

title "k8s 8. La base tras un rollout completado ($S)"
step "Hoy: v1 con 'fax' obligatorio, en FORWARD, un productor y un consumidor (billing-app)"
compat "$S" FORWARD; ID1=$(register "$S" "$V1"); echo "   v1 → schema id $ID1"
topic "$T"; produce "$T" "$ID1" 3 '{"id":"t%d","fax":"91 000 00 0%d"}'
consume "$T" billing-app
check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=billing-app

step "Rollout de la v2, que quita 'fax': billing-app confirma, el productor libera y se completa"
k8s_rollout "$R" "$NS" "$S" "$(in_seconds 3600)" equipo-sales "quitar fax" auto
kcheck "schemarollout/$R" "$NS" .status.phase APPROVED
RID=$(rollout_id "$R" "$NS"); echo "   rolloutId (del status): $RID"
echo "   v2 → schema id $(backward_change "$S" "$V2")"
kcheck "schemarollout/$R" "$NS" .status.phase AWAITING_CONSUMERS
k8s_ack billing-$RUN "$R" "$NS" billing-app VERIFIED "$V2" configmap
kcheck "schemarollout/$R" "$NS" .status.phase READY
ID2=$(register "$S" "$V2"); produce "$T" "$ID2" 2 '{"id":"t%d"}'
kcheck "schemarollout/$R" "$NS" .status.phase RELEASED
consume "$T" billing-app
kcheck "schemarollout/$R" "$NS" .status.phase COMPLETED 90
check rolloutevents rolloutId="$RID" type=ROLLOUT_COMPLETED

step "El productor registra una v3 que solo añade un campo opcional (en FORWARD, sin rollout)"
echo "   v3 → schema id $(register "$S" "$V3")"
check assessments subject="$S" type=SCHEMA_CHANGE_CLASSIFIED version=3 basis=COMPLETED_ROLLOUT rolloutId="$RID"
echo "   vsInUse: los lectores se comparan desde la v2, la base que movió el rollout"
check assessments subject="$S" type=SCHEMA_CHANGE_CLASSIFIED version=3 changeClass=BACKWARD_ONLY
echo "   vsLive, frente a todas las vivas (también la v1), la sigue viendo BACKWARD_ONLY: se publica, pero ya no decide"
check_none assessments subject="$S" type=POLICY_VIOLATION_DETECTED ruleId=UNANNOUNCED_BACKWARD_CHANGE version=3

step "Limpieza: soft delete de la v1, que ya está por debajo de la base, y una v4"
curl -sf -X DELETE "$SR/subjects/$S/versions/1" >/dev/null && echo "   v1 borrada (soft delete)"
check schemafacts subject="$S" type=VERSION_SOFT_DELETED version=1
echo "   v4 → schema id $(register "$S" "$V4")"
check assessments subject="$S" type=SCHEMA_CHANGE_CLASSIFIED version=4 basis=COMPLETED_ROLLOUT
check_none assessments subject="$S" type=POLICY_VIOLATION_DETECTED ruleId=SOFT_DELETE_BYPASS
check_none assessments subject="$S" type=POLICY_VIOLATION_DETECTED ruleId=UNANNOUNCED_BACKWARD_CHANGE version=4
finish
