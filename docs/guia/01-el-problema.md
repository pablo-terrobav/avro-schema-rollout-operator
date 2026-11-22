# 1. El problema

[Guía](../README.md) · **1. El problema** · [2. Cómo funciona](02-como-funciona.md) · [3. Los recursos](03-recursos.md) ·
[4. Los contratos](04-contratos.md) · [5. Las rutas](05-rutas.md)

## El caso de partida (hipotético)

Una organización imaginaria tiene varios clusters de Kafka sobre Kubernetes (Strimzi), cada uno con su Schema Registry.
Sus topics siguen la nomenclatura `<cluster>.<dominio>.<subject>.<versión>.<tenant>`, con un topic por tenant (marca)
para cada contrato: `bss.sales.quote.v1.nimbus`, `bss.sales.quote.v1.koala`… Todos comparten un subject,
`bss.sales.quote.v1-value`. No hay ningún catálogo que diga qué equipo es dueño de qué, ni quién consume qué.

La plataforma impone **FORWARD** en todos los subjects.

## FORWARD, BACKWARD y por qué importa el orden

| Compatibilidad | Qué garantiza | Quién despliega primero | Cambios típicos |
|---|---|---|---|
| **FORWARD** | Un lector con el esquema **anterior** lee datos escritos con el **nuevo** | El productor | Añadir campos; quitar campos con default |
| **BACKWARD** | Un lector con el esquema **nuevo** lee datos escritos con el **anterior** | Los consumidores | Quitar campos; añadir campos con default |
| **FULL** | Las dos cosas | Cualquiera | Añadir o quitar campos con default |

FORWARD es la política cómoda para una plataforma: el productor evoluciona cuando quiere y ningún consumidor se rompe.
Pero no deja hacer un tipo de cambio: **quitar un campo que los lectores exigen** (sin default en su esquema). Un
lector antiguo que recibe un mensaje sin ese campo falla.

A veces ese cambio es necesario: un campo que ya no tiene sentido, un dato que no se debe seguir enviando. El cambio es
`BACKWARD_ONLY`: seguro solo si **todos los consumidores actualizan su esquema de lectura antes** de que el productor
escriba con la versión nueva.

## Cómo se hace hoy (y qué falla)

"A mano": bajar la compatibilidad del subject a `BACKWARD`, registrar la versión nueva y volver a `FORWARD`. El Schema
Registry lo acepta, pero:

- **Nadie avisa a los consumidores.** Sin catálogo, ni siquiera se sabe quiénes son.
- **Nadie comprueba que estén preparados.** "Ya he actualizado" no es lo mismo que "mi esquema lee la versión nueva".
- **Nadie controla cuándo escribe el productor.** Si escribe antes de tiempo, rompe a los que faltan.
- **Nadie vigila después.** Un consumidor que se queda atrás tras el cambio se descubre por sus incidencias.
- **No queda rastro.** Quién lo pidió, quién confirmó y cuándo se liberó se reconstruye con correos.

Y hay caminos peores que la plataforma tampoco ve: poner el subject en `NONE`, tocar la compatibilidad global o hacer
un *soft delete* de una versión para que el Schema Registry deje de compararla.

## Lo que se quiere

Convertir la excepción en un **proceso coordinado**, con la idea de *rollout*:

1. El productor **pide** el cambio, con una fecha D y un motivo.
2. El sistema descubre a los **participantes** (los consumer groups que leen el subject) y les **anuncia** la versión
   nueva cuando se registra.
3. Cada consumidor **confirma**, idealmente con su esquema de lectura, que el sistema **verifica** con Avro.
4. Cuando todos han confirmado (o han sido dispensados), el rollout está **READY**. Solo entonces puede liberar el
   productor. La fecha D es un plazo para los consumidores, no una autorización.
5. El sistema **ve en los topics** cuándo empieza a escribir el productor con la versión nueva y **vigila** a los
   consumidores durante un tiempo. Si todo va bien, cierra; si no, el productor puede **revertir** (es seguro: todos
   leen las dos versiones).

Y, por el camino, **detecta y avisa** de todo lo que se salga del proceso: un cambio BACKWARD sin rollout, uso de la
versión antes de READY, `NONE`, soft deletes, topics borrados con consumidores…

Las personas solo deciden: pedir, confirmar, ampliar, liberar, revertir o cancelar. El sistema detecta, comprueba y
avisa.

## La restricción: solo metadata nativa

Sin catálogo de equipos ni instrumentación en las aplicaciones. Todo sale de lo que Kafka y el Schema Registry ya saben:

| Qué hace falta saber | De dónde sale |
|---|---|
| Qué cambió en los esquemas | El topic `_schemas` del Schema Registry |
| Quién consume un subject | Los consumer groups y sus asignaciones |
| Quién produce | Las ACL de escritura y `describeProducers` |
| Qué versión se escribe de verdad | El *schema id* de los primeros bytes de cada mensaje (el *wire*) |
| Qué topics hay y cómo están | La metadata de los topics |

Esa restricción tiene precio, y la guía lo dice donde toca: un consumidor que lee con `assign()` y no guarda offsets
es invisible, y nadie sabe con qué esquema lee un consumidor salvo que lo diga él.

---

Siguiente: [2. Cómo funciona](02-como-funciona.md). La historia completa del análisis está en el diario:
[`01`](../diario/01-analisis-arquitectura-inicial.md) y [`03`](../diario/03-capa-coordinacion-rollout-backward.md).
