#!/usr/bin/env bash
# Demostración 1 con el operador: una excepción BACKWARD sin rollout. No hay ningún recurso que crear (nadie avisó):
# lo que cambia respecto a la fase 3 es que la plataforma que lo detecta la ha generado un SchemaGovernance.
source "$(dirname "$0")/lib.sh"
S="$CL.sales.voucher$RUN.v1-value"
V1='{"type":"record","name":"Voucher","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
V2='{"type":"record","name":"Voucher","namespace":"sales","fields":[{"name":"id","type":"string"}]}'

title "k8s 1. Excepción BACKWARD sin rollout ($S)"
step "La plataforma de $CL la ha generado el operador desde un SchemaGovernance"
kcheck "schemagovernance/$CL" "$CL" .status.phase Ready
kcheck "schemagovernance/$CL" "$CL" .status.componentsReady 6/6

step "El productor registra la v1 (FORWARD) y después una v2 BACKWARD sin pedir rollout"
compat "$S" FORWARD; echo "   v1 → schema id $(register "$S" "$V1")"
echo "   v2 → schema id $(backward_change "$S" "$V2")"
check assessments subject="$S" type=POLICY_VIOLATION_DETECTED ruleId=UNANNOUNCED_BACKWARD_CHANGE
check notifications subject="$S" template=ASSESSMENT_DIGEST recipient=owner-sales timeout=60
outbox owner-sales "$S"
finish
