#!/usr/bin/env bash
# Demostración 1: un productor quita un campo con una excepción BACKWARD, pero SIN pedir rollout.
# Nadie avisó a los consumidores: el motor de evaluación lo denuncia y el dueño del dominio recibe el aviso.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.voucher$RUN.v1-value"
V1='{"type":"record","name":"Voucher","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Voucher","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "1. Excepción BACKWARD sin rollout ($S)"
step "El productor registra la v1 con la política de siempre (FORWARD)"
compat "$S" FORWARD; echo "   v1 → schema id $(register "$S" "$V1")"
check schemafacts subject="$S" type=VERSION_REGISTERED

step "Abre la ventana BACKWARD, registra una v2 que quita 'legacy' y la cierra. Sin rollout"
echo "   v2 → schema id $(backward_change "$S" "$V2")"
check assessments subject="$S" type=SCHEMA_CHANGE_CLASSIFIED changeClass=BACKWARD_ONLY
check assessments subject="$S" type=POLICY_VIOLATION_DETECTED ruleId=UNANNOUNCED_BACKWARD_CHANGE

step "El dueño del dominio recibe el aviso (agrupado en una ventana de 20 s)"
check notifications subject="$S" template=ASSESSMENT_DIGEST recipient=owner-sales timeout=60
outbox owner-sales "$S"
finish
