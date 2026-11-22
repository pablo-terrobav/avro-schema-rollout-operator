#!/usr/bin/env bash
# Demostración 5 con el operador: plazo vencido y ampliación cambiando la fecha en el spec.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.invoice$RUN.v1-value"; R="invoice-$RUN"; NS=equipo-billing
V1='{"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "k8s 5. Plazo vencido ($S)"
step "SchemaRollout con la fecha D dentro de 45 s y un participante declarado"
compat "$S" FORWARD; register "$S" "$V1" >/dev/null
k8s_rollout "$R" "$NS" "$S" "$(in_seconds 45)" equipo-billing "quitar legacy" ledger-app
RID=$(rollout_id "$R" "$NS")
echo "   v2 → schema id $(backward_change "$S" "$V2")"
kcheck "schemarollout/$R" "$NS" .status.phase AWAITING_CONSUMERS

step "Nadie confirma: al llegar la fecha D el rollout vence"
kcheck "schemarollout/$R" "$NS" .status.phase OVERDUE 90
check notifications rolloutId="$RID" template=OVERDUE recipient=equipo-billing

step "El productor amplía el plazo una hora: cambia la fecha en el spec"
NEW=$(in_seconds 3600)
k8s_patch "schemarollout/$R" "$NS" "{\"spec\":{\"releaseDate\":\"$NEW\",\"extensionReason\":\"ledger-app necesita una semana\"}}"
kcheck "schemarollout/$R" "$NS" .status.phase AWAITING_CONSUMERS
kcheck "schemarollout/$R" "$NS" .status.releaseDate "$NEW"
check rolloutevents rolloutId="$RID" type=ROLLOUT_DEADLINE_EXTENDED
check notifications rolloutId="$RID" template=EXTENDED recipient=ledger-app

step "El operador reconcilia cada 3 s, pero no vuelve a ampliar: una sola ampliación en Kafka"
sleep 9; CHECKS=$((CHECKS + 1))
if avro await "$CFG" rolloutevents rolloutId="$RID" type=ROLLOUT_DEADLINE_EXTENDED count=2 timeout=3 >/dev/null; then
  echo "❌ hay más de una ampliación"; FAILS=$((FAILS + 1))
else echo "✅ rolloutevents rolloutId=$RID type=ROLLOUT_DEADLINE_EXTENDED: exactamente una"; fi
finish
