#!/usr/bin/env bash
# Demostración 5: llega la fecha D (aquí, en un minuto) sin que todos hayan confirmado. El rollout vence, se avisa a
# los pendientes y al dueño, y el productor amplía el plazo.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.invoice$RUN.v1-value"
V1='{"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "5. Plazo vencido ($S)"
step "Rollout con la fecha D dentro de 45 s y un participante declarado (sin lineage)"
compat "$S" FORWARD; register "$S" "$V1" >/dev/null
RID=$(request subject="$S" release="$(in_seconds 45)" owner=equipo-billing reason="quitar legacy" \
  participants=ledger-app by=ana)
echo "   v2 → schema id $(backward_change "$S" "$V2")"
check rollout id="$RID" status=AWAITING_CONSUMERS

step "Nadie confirma: al llegar la fecha D el rollout vence"
check rollout id="$RID" status=OVERDUE timeout=90
check notifications rolloutId="$RID" template=OVERDUE recipient=equipo-billing
outbox equipo-billing "VENCIDO\|fecha D"

step "El productor amplía el plazo una hora: vuelve a esperar a los consumidores"
rollout extend id="$RID" release="$(in_seconds 3600)" by=equipo-billing reason="ledger-app necesita una semana"
check rolloutevents rolloutId="$RID" type=ROLLOUT_DEADLINE_EXTENDED
check rollout id="$RID" status=AWAITING_CONSUMERS
check notifications rolloutId="$RID" template=EXTENDED recipient=ledger-app
finish
