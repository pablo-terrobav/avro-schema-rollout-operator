#!/usr/bin/env bash
# Demostración 6 (solo con el operador): lo que aportan los recursos.
#  a) Una dispensa de gobierno (SchemaRolloutWaiver) y la liberación pedida en el spec (released: true).
#  b) Borrar un SchemaRollout activo no lo cancela en silencio: el finalizer da una cancelación explícita y notificada.
source "$(dirname "$0")/lib.sh"
SA="$CL.sales.coupon$RUN.v1-value"; RA="coupon-$RUN"
SB="$CL.sales.basket$RUN.v1-value"; RB="basket-$RUN"; NS=equipo-sales
V1='{"type":"record","name":"Coupon","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Coupon","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "k8s 6a. Dispensa y liberación en el spec ($SA)"
step "SchemaRollout con dos participantes declarados, anunciado"
compat "$SA" FORWARD; register "$SA" "$V1" >/dev/null
k8s_rollout "$RA" "$NS" "$SA" "$(in_seconds 3600)" equipo-sales "quitar legacy" ledger-app audit-app
RID=$(rollout_id "$RA" "$NS")
echo "   v2 → schema id $(backward_change "$SA" "$V2")"
kcheck "schemarollout/$RA" "$NS" .status.phase AWAITING_CONSUMERS

step "ledger-app declara; audit-app ya no existe y gobierno lo dispensa con justificación"
k8s_ack ledger-$RUN "$RA" "$NS" ledger-app DECLARED
k8s_waiver "audit-$RUN" "$RA" "$NS" audit-app "audit-app se retiró el trimestre pasado"
kcheck "schemarolloutwaiver/audit-$RUN" "$GOV" .status.result APPLIED
kcheck "schemarollout/$RA" "$NS" .status.participants.audit-app WAIVED
kcheck "schemarollout/$RA" "$NS" .status.phase READY

step "El productor dice que libera en el spec (released: true): el operador da la orden"
k8s_patch "schemarollout/$RA" "$NS" '{"spec":{"released":true}}'
kcheck "schemarollout/$RA" "$NS" .status.phase RELEASED
check rolloutevents rolloutId="$RID" type=ROLLOUT_RELEASED reportedBy="k8s:$NS/$RA"

title "k8s 6b. Borrar un SchemaRollout activo ($SB)"
step "Un SchemaRollout anunciado, esperando a su participante"
compat "$SB" FORWARD; register "$SB" "${V1//Coupon/Basket}" >/dev/null
k8s_rollout "$RB" "$NS" "$SB" "$(in_seconds 3600)" equipo-sales "quitar legacy" ledger-app
RIDB=$(rollout_id "$RB" "$NS")
echo "   v2 → schema id $(backward_change "$SB" "${V2//Coupon/Basket}")"
kcheck "schemarollout/$RB" "$NS" .status.phase AWAITING_CONSUMERS

step "kubectl delete: el finalizer lo convierte en una cancelación explícita, que se notifica"
"${KCL[@]}" delete "schemarollout/$RB" -n "$NS" --wait=false >/dev/null; echo "   kubectl delete schemarollout/$RB"
kgone "schemarollout/$RB" "$NS"
check rolloutevents rolloutId="$RIDB" type=ROLLOUT_CANCELLED cancelledBy="k8s:$NS/$RB"
check notifications rolloutId="$RIDB" template=CANCELLED recipient=ledger-app
finish
