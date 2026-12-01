#!/usr/bin/env bash
# Demostración 7 con el operador: dos clusters de Kafka (bss y cdr) gobernados por el mismo operador, a la vez
# (docs/diario/08, fase 7, paso 7.1). Lo traicionero es lo que se repite entre clusters: el mismo nombre de subject salvo
# el prefijo del cluster, los mismos consumer groups (billing-app, crm-sync) y el mismo namespace de cada equipo. Cada
# rollout tiene que avanzar por su cuenta, cada ack contar solo para el suyo y cada aviso quedarse en su cluster.
# Necesita las dos plataformas: make governance C=bss y make governance C=cdr.
source "$(dirname "$0")/lib.sh"
NS=equipo-sales
V1='{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacyNote","type":"string"}]}'
V2='{"type":"record","name":"Quote","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
# Lo de cada cluster (bash 3.2, el del Mac, no tiene arrays asociativos): RID_bss, RID_cdr, ID2_bss, ID2_cdr
set_of() { printf -v "$1_$2" '%s' "$3"; }   # set_of RID bss <valor>
of() { local v="$1_$2"; echo "${!v}"; }        # of RID bss

title "k8s 7. Dos clusters de Kafka con un solo operador (bss y cdr, ejecución $RUN)"

step "1. Las dos plataformas, en marcha a la vez"
for c in bss cdr; do
  kcheck "schemagovernance/$c" "$c" .status.phase Ready 120
  LAB_CLUSTER=$c bash demos/wait-ready.sh | sed "s/^/   $c: /"
done

step "Hoy, en cada cluster: v1 en FORWARD, un productor y los MISMOS consumer groups (billing-app, crm-sync)"
for c in bss cdr; do
  use_cluster "$c"
  S="$c.sales.quote$RUN.v1-value"; T="$c.sales.quote$RUN.v1.nimbus"
  compat "$S" FORWARD; id=$(register "$S" "$V1"); echo "   $c: v1 → schema id $id"
  topic "$T"; produce "$T" "$id" 3 '{"id":"q%d","legacyNote":"nota"}'
  consume "$T" billing-app; consume "$T" crm-sync
  [ "$c" = cdr ] && consume "$T" solo-cdr-reader   # un grupo que solo existe en cdr (prueba 4)
  check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=billing-app
  check lineagefacts subject="$S" type=CONSUMER_GROUP_ATTACHED group=crm-sync
done

step "2. El mismo equipo productor abre un rollout en cada cluster, desde el mismo namespace"
for c in bss cdr; do
  use_cluster "$c"
  k8s_rollout "quote-$RUN-$c" "$NS" "$c.sales.quote$RUN.v1-value" "$(in_seconds 3600)" equipo-sales "quitar legacyNote" auto
done
for c in bss cdr; do
  use_cluster "$c"
  kcheck "schemarollout/quote-$RUN-$c" "$NS" .status.phase APPROVED
  set_of RID "$c" "$(rollout_id "quote-$RUN-$c" "$NS")"; echo "   $c: rolloutId $(of RID "$c")"
  check rollout id="$(of RID "$c")" status=APPROVED
done
CHECKS=$((CHECKS + 1))
if [ -n "$RID_bss" ] && [ "$RID_bss" != "$RID_cdr" ]; then echo "✅ los dos rolloutId son distintos"
else echo "❌ los rolloutId coinciden o faltan: '$RID_bss' / '$RID_cdr'"; FAILS=$((FAILS + 1)); fi

step "Registra la v2 en los dos: cada coordinador anuncia el suyo"
for c in bss cdr; do
  use_cluster "$c"
  set_of ID2 "$c" "$(backward_change "$c.sales.quote$RUN.v1-value" "$V2")"; echo "   $c: v2 → schema id $(of ID2 "$c")"
done
for c in bss cdr; do
  use_cluster "$c"
  kcheck "schemarollout/quote-$RUN-$c" "$NS" .status.phase AWAITING_CONSUMERS
  check notifications rolloutId="$(of RID "$c")" template=ANNOUNCED recipient=billing-app
done

step "3. billing-app tiene consumidores en los dos clusters: confirma en bss con un lector que vale…"
k8s_ack "billing-$RUN-bss" "quote-$RUN-bss" "$NS" billing-app VERIFIED "$V2"
kcheck "schemarolloutack/billing-$RUN-bss" equipo-billing-app .status.result ACCEPTED
kcheck "schemarollout/quote-$RUN-bss" "$NS" .status.participants.billing-app ACCEPTED
echo "   …y su ack de bss no cuenta en cdr:"
kcheck "schemarollout/quote-$RUN-cdr" "$NS" .status.participants.billing-app PENDING

step "…y en cdr, desde el mismo namespace, con un lector que no vale: rechazado solo en cdr"
k8s_ack "billing-$RUN-cdr" "quote-$RUN-cdr" "$NS" billing-app VERIFIED "$V1"
kcheck "schemarolloutack/billing-$RUN-cdr" equipo-billing-app .status.result REJECTED
kcheck "schemarollout/quote-$RUN-bss" "$NS" .status.participants.billing-app ACCEPTED
use_cluster cdr; check notifications rolloutId="$RID_cdr" template=ACK_REJECTED recipient=billing-app
echo "   Los avisos se quedan en su cluster:"
use_cluster bss; not_in_outbox billing-app "$RID_cdr"
use_cluster cdr; not_in_outbox billing-app "$RID_bss"

step "4. Errores que tocan a un solo cluster"
echo "   Un ack a un rollout que no existe: espera, con el motivo en su status"
k8s_ack "fantasma-$RUN" "no-existe-$RUN" "$NS" billing-app DECLARED
kcheck "schemarolloutack/fantasma-$RUN" equipo-billing-app .status.result WAITING 30
"${KCL[@]}" get "schemarolloutack/fantasma-$RUN" -n equipo-billing-app -o jsonpath='{.status.message}' | sed 's/^/   motivo: /'; echo
echo "   Un ack en bss de un grupo que solo existe en cdr: no es participante de bss"
k8s_ack "solo-cdr-$RUN" "quote-$RUN-bss" "$NS" solo-cdr-reader DECLARED
kcheck "schemarolloutack/solo-cdr-$RUN" equipo-solo-cdr-reader .status.result INVALID 30
"${KCL[@]}" get "schemarolloutack/solo-cdr-$RUN" -n equipo-solo-cdr-reader -o jsonpath='{.status.message}' \
  | cut -c1-160 | sed 's/^/   motivo: /'; echo
kcheck "schemarollout/quote-$RUN-bss" "$NS" .status.phase AWAITING_CONSUMERS
kcheck "schemarollout/quote-$RUN-cdr" "$NS" .status.phase AWAITING_CONSUMERS
"${KCL[@]}" delete schemarolloutack "fantasma-$RUN" -n equipo-billing-app --wait=false >/dev/null

step "Se completan los dos, cada uno a su ritmo"
"${KCL[@]}" patch "schemarolloutack/billing-$RUN-cdr" -n equipo-billing-app --type merge \
  -p "{\"spec\":{\"reader\":$(printf '%s' "$V2" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')}}" >/dev/null
echo "   kubectl patch: billing-app corrige su lector de cdr"
kcheck "schemarolloutack/billing-$RUN-cdr" equipo-billing-app .status.result ACCEPTED
for c in bss cdr; do k8s_ack "crm-$RUN-$c" "quote-$RUN-$c" "$NS" crm-sync DECLARED; done
k8s_waiver "solo-cdr-$RUN" "quote-$RUN-cdr" "$NS" solo-cdr-reader "grupo de pruebas del paso 7.1"
for c in bss cdr; do
  use_cluster "$c"
  kcheck "schemarollout/quote-$RUN-$c" "$NS" .status.phase READY
  produce "$c.sales.quote$RUN.v1.nimbus" "$(of ID2 "$c")" 2 '{"id":"q%d"}'
done
for c in bss cdr; do
  use_cluster "$c"
  # El evento, no el status: con la vigilancia de 20 s del lab, un cluster puede estar ya COMPLETED cuando se mira
  check rolloutevents rolloutId="$(of RID "$c")" type=ROLLOUT_RELEASED
  for g in billing-app crm-sync; do consume "$c.sales.quote$RUN.v1.nimbus" "$g"; done
  [ "$c" = cdr ] && consume "$c.sales.quote$RUN.v1.nimbus" solo-cdr-reader
done
for c in bss cdr; do
  use_cluster "$c"
  kcheck "schemarollout/quote-$RUN-$c" "$NS" .status.phase COMPLETED 90
  check notifications rolloutId="$(of RID "$c")" template=COMPLETED recipient=billing-app
done

step "5. Quitar la plataforma de cdr no toca la de bss; volver a crearla la recupera"
"${KCL[@]}" delete schemagovernance cdr -n cdr --wait=false >/dev/null; echo "   kubectl delete schemagovernance cdr"
kgone schemagovernance/cdr cdr 120
kgone deploy/coordinator cdr 120
kcheck schemagovernance/bss bss .status.phase Ready
"${KCL[@]}" apply -f infra/operator/governance-cdr.yaml >/dev/null; echo "   kubectl apply: SchemaGovernance cdr"
kcheck schemagovernance/cdr cdr .status.phase Ready 300
use_cluster cdr; check rollout id="$RID_cdr" status=COMPLETED
finish
