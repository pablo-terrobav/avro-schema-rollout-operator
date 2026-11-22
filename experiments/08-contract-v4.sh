#!/usr/bin/env bash
# Fase 6, contrato v4: casos de clasificación en vivo (con los Watchers v0.4 corriendo).
#
#  1) bss.sales.order.v1-value  (FORWARD): v1, v2 (+currency con default: FULL) y v3 (quita legacyCode:
#     BACKWARD_ONLY). v3 solo entra con la ventana de excepción: bajar a BACKWARD, registrar, restaurar
#     FORWARD (docs/diario/03 §4). Es el cambio que justifica todo el proyecto.
#  2) bss.sales.invoice.v1-value (FORWARD_TRANSITIVE): v1 {id, legacy}, v2 {id, legacy default} y v3 {id}.
#     v3 se rechaza con v1 viva; tras el soft delete de v1 se acepta: FULL frente a las vivas pero
#     BACKWARD_ONLY frente a todas (la evasión de docs/diario/05 §6d).
#  3) shared.region.v1-value en bss y en cdr con el MISMO esquema salvo el default ("EU" / "ES"):
#     misma huella estructural, distinta huella de contenido (H-02).
set -euo pipefail
CT='Content-Type: application/vnd.schemaregistry.v1+json'
BSS=http://localhost:32181; CDR=http://localhost:32281
put() { curl -sS -X PUT -H "$CT" --data "{\"compatibility\":\"$3\"}" "$1/config/$2" >/dev/null; }
reg() { jq -n --arg s "$3" '{schema:$s}' | curl -sS -X POST -H "$CT" --data @- "$1/subjects/$2/versions" | cut -c1-110; }

O=bss.sales.order.v1-value
O1='{"type":"record","name":"Order","namespace":"sales","fields":[{"name":"orderId","type":"string"},{"name":"legacyCode","type":"string"},{"name":"amount","type":"double"}]}'
O2='{"type":"record","name":"Order","namespace":"sales","fields":[{"name":"orderId","type":"string"},{"name":"legacyCode","type":"string"},{"name":"amount","type":"double"},{"name":"currency","type":"string","default":"EUR"}]}'
O3='{"type":"record","name":"Order","namespace":"sales","fields":[{"name":"orderId","type":"string"},{"name":"amount","type":"double"},{"name":"currency","type":"string","default":"EUR"}]}'
echo "== 1) order"; put $BSS $O FORWARD; echo -n "v1: "; reg $BSS $O "$O1"; echo -n "v2: "; reg $BSS $O "$O2"
echo -n "v3 con FORWARD (409 esperado): "; reg $BSS $O "$O3"
echo "-- ventana de excepción: BACKWARD -> v3 -> FORWARD"; put $BSS $O BACKWARD; echo -n "v3: "; reg $BSS $O "$O3"; put $BSS $O FORWARD

I=bss.sales.invoice.v1-value
I1='{"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string"}]}'
I2='{"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"},{"name":"legacy","type":"string","default":"n/a"}]}'
I3='{"type":"record","name":"Invoice","namespace":"sales","fields":[{"name":"id","type":"string"}]}'
echo "== 2) invoice"; put $BSS $I FORWARD_TRANSITIVE; echo -n "v1: "; reg $BSS $I "$I1"; echo -n "v2: "; reg $BSS $I "$I2"
echo -n "v3 con v1 viva (409 esperado): "; reg $BSS $I "$I3"
echo -n "soft delete de v1: "; curl -sS -X DELETE "$BSS/subjects/$I/versions/1"; echo
echo -n "v3 con v1 soft-deleted: "; reg $BSS $I "$I3"

R='{"type":"record","name":"Region","namespace":"shared","fields":[{"name":"code","type":"string","default":"%s"}]}'
echo "== 3) region (solo cambia el default entre clusters)"
put $BSS bss.shared.region.v1-value FORWARD; echo -n "bss (EU): "; reg $BSS bss.shared.region.v1-value "$(printf "$R" EU)"
put $CDR cdr.shared.region.v1-value FORWARD; echo -n "cdr (ES): "; reg $CDR cdr.shared.region.v1-value "$(printf "$R" ES)"
