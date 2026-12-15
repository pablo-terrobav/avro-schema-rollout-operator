# Experimentos

Los 18 experimentos con los que se investigó y se construyó el sistema contra el lab de Strimzi, en el orden en que se
hicieron. Cada uno respondió a una pregunta (¿qué hay de verdad en `_schemas`?, ¿qué pasa si se compacta con el
Watcher parado?, ¿se puede ver en el wire que un productor se adelanta?) y lo que se aprendió cambió el diseño. El
detalle de cada uno, con sus resultados y sus decisiones, está en el diario del laboratorio,
[`docs/diario/05`](../docs/diario/05-laboratorio-strimzi.md) §6.

**No son demostraciones.** Las [demostraciones](../demos/) se comprueban solas y se pueden repetir. Los experimentos
**observan**: imprimen lo que pasa y hay que leerlo con su cabecera y con su sección del diario al lado.

## Cómo se ejecutan

Lanzan los procesos **desde la máquina**, contra el listener externo del lab (mTLS en `127.0.0.1:32100` y `32200`), con
el certificado de cada identidad en `.lab/certs/<cluster>/`. Es como se construyó el sistema, antes de que la plataforma
corriera dentro del cluster.

**Tres condiciones:**

1. **Un lab recién creado.** Los experimentos 01-13 se pensaron para ejecutarse una vez: al repetirlos, el Schema
   Registry devuelve el id de un esquema ya registrado y no hay cambio que observar.
2. **En orden.** Unos dependen de los anteriores (el 15 usa los groups del 14; el 17, las versiones del 11).
3. **Sin la plataforma dentro** (sin `SchemaGovernance` en el cluster). Si la hubiera, correrían dos copias de cada
   proceso con las mismas identidades sobre los mismos topics. Un guardia
   ([`scripts/no-platform.sh`](scripts/no-platform.sh)) no deja arrancar los procesos ni los experimentos 09-18 en
   ese caso.

**Hace falta:** lo de la ruta 2 (Docker, `kind`, `kubectl`, `helm`), Java 21 y Maven para el jar, y `jq`.

```bash
# El lab, con los dos clusters (cdr solo lo usan el 06 y el 08), y lo de los experimentos
make lab-up operator cluster-all C=bss cluster-all C=cdr
make build exp-setup C=bss exp-setup C=cdr     # el jar, los certificados y los contratos registrados

bash experiments/01-raw-schemas.sh

# Del 02 al 08, con el Watcher de bss en otra terminal (el 07 lo pide parado; el 06 y el 08, también el de cdr)
make watcher-run C=bss
bash experiments/02-live-changes.sh            # … y así hasta el 08
make assessor-run C=bss                        # al terminar el 08, con los Watchers ya parados

# Del 09 al 18: cada uno arranca y para sus propios procesos
bash experiments/09-assessments-live.sh        # … y así hasta el 18
```

Para volver a empezar: `make lab-delete` y otra vez desde el principio.

## Los experimentos

| # | Qué se investigó | Qué se aprendió | Diario |
|---|---|---|---|
| [01](01-raw-schemas.sh) | Todos los tipos de record que puede tener `_schemas`: versiones, compatibilidad, modo, soft y hard delete, borrado de subject, la config global. Se miran en crudo con `make schemas-raw C=bss` | Un 409 no deja rastro: el Watcher no ve intentos fallidos. El soft delete reescribe el record y el hard delete es un tombstone. Y lo más importante: `_schemas` está **compactado por clave**, así que la historia (una ventana BACKWARD, por ejemplo) desaparece | §6b |
| [02](02-live-changes.sh) | Cambios en vivo con el Watcher corriendo: alta, versión FULL, un intento que rompe FORWARD y un re-registro idéntico | Cuatro hechos, ni uno más: ni el 409 ni el re-registro generan hecho | §6d |
| [03](03-softdelete-transitive.sh) | ¿`FORWARD_TRANSITIVE` tiene en cuenta las versiones soft-deleted? | **No.** Con un soft delete de la v1 entra una v3 que rompe con ella. Es una vía para saltarse la política sin cambiar la configuración, y acabó siendo la regla `SOFT_DELETE_BYPASS` | §6d |
| [04](04-forced-compaction.sh) | Compactación forzada de `_schemas` (segmentos cortos y ratio bajo) | Se pierde justo lo que importa para auditar una excepción, y el orden deja de ser causal. **La única historia fiable es el topic de hechos**, con retención infinita | §6d |
| [05](05-compaction-lag.sh) | ¿`min.compaction.lag.ms` protege los cambios recientes? | Sí: con una hora, el cleaner no toca nada reciente. Es la prevención recomendada para `_schemas` | §6d |
| [06](06-cross-cluster.sh) | El mismo contrato en `bss` y en `cdr` | Entre clusters solo se puede comparar la huella: el schema id y el número de versión no coinciden. El aislamiento es por CA, no por nombre de usuario | §6e |
| [07](07-warm-compaction.sh) | Cambios con el Watcher **parado** y compactación antes de arrancarlo (el hallazgo H-01) | Antes se perdían transiciones y salía un `from` falso. Desde la v0.3, el Watcher siembra su estado desde sus propios hechos y publica `SOURCE_GAP_DETECTED`: `from` sale de lo ya publicado | §6e, §6f |
| [08](08-contract-v4.sh) | La clasificación con el contrato v4: un cambio BACKWARD_ONLY dentro de la ventana, la evasión por soft delete y dos esquemas que solo difieren en un default | La forma canónica de Avro ignora los defaults (H-02): hacen falta el esquema completo en el hecho y una huella de contenido. Con ellos, el motor clasifica sin preguntar al Schema Registry | §6h, §6i |
| [09](09-assessments-live.sh) | Las reglas de política sobre casos reales: una ventana BACKWARD sin rollout, la evasión por soft delete y `NONE` con un cambio incompatible | `COMPAT_DRIFT` y `UNANNOUNCED_BACKWARD_CHANGE` en la ventana, `SOFT_DELETE_BYPASS` en la evasión, y `COMPAT_DRIFT` y `BREAKING_CHANGE` críticos con `NONE`. Sin transiciones (solo una foto) no hay violación que ver: otra vez, la compactación | §6j |
| [10](10-assessor-live.sh) | El motor de evaluación en vivo | Del registro en el Schema Registry a la evaluación, ~1 s. Reiniciar el motor no republica nada: es desechable | §6k |
| [11](11-rollout-e2e.sh) | Un rollout de punta a punta por línea de comandos: anuncio automático, un ack rechazado y corregido, una liberación antes de READY rechazada, y un segundo rollout que vence y se amplía (reloj simulado) | Primero se declara y después se abre la ventana: una ventana anterior a la petición no se anuncia. Un ack `VERIFIED` se puede comprobar de verdad gracias al esquema completo en los hechos | §6m |
| [12](12-notifications.sh) | Los avisos: anuncio, recordatorios D-3 y D-1, un canal caído y el reintento | Mirar el buzón encontró un defecto que los tests no veían (el motivo salía vacío). La entrega es al menos una vez; los recordatorios solo llegan a quien sigue pendiente | §6n |
| [13](13-live-pipeline.sh) | Los procesos en vivo a la vez, sin nadie que los ejecute a mano: un cambio con rollout y otro sin él | Con rollout, el cambio se anuncia y se avisa solo, y el motor no lo denuncia. Sin rollout, se denuncia. Cruzar juicios y rollouts por tiempo hace el resultado reproducible | §6o |
| [14](14-lineage-participants.sh) | Los participantes salen del lineage (`auto=true`), y un consumer group nuevo aparece después del anuncio | El group nuevo entra como participante y recibe el anuncio con el plazo que queda. Puntos ciegos: `assign()` sin offsets, y la versión con la que lee cada group | §6p |
| [15](15-wire-violation-release.sh) | El sampler del wire: el productor escribe con la versión nueva antes de READY, y después todos confirman | Violación detectada y avisada; y, en READY, **la liberación se detecta sola** por el wire. El sampler necesita leer datos de negocio (`Read`), un privilegio alto | §6q |
| [16](16-monitoring-rollback.sh) | La monitorización tras liberar: consumidores con lag y rollback; y un segundo rollout que se cierra solo | El lag mide mal a los consumidores por lotes, y no distingue la causa: por eso solo avisa, no revierte | §6s |
| [17](17-wire-retirement.sh) | El retiro de schema ids del wire y el suelo real del subject, forzando la retención con `DeleteRecords` | Una muestra parcial no afirma nada. La prueba encontró un fallo que los tests no veían: al borrar un topic sus ids no se retiraban | §6u |
| [18](18-topicfacts-assessments.sh) | Los juicios sobre topics: un tenant nuevo con un rollout abierto, retención infinita y un topic borrado con consumidores | Los tres juicios salen. Hay una carrera entre los dos pollers (topics y lineage) que puede perder el último | §6v |

Varios de estos casos (la excepción sin rollout, el rollout completo, el uso prematuro, el rollback, el plazo vencido) tienen su versión autoverificable y repetible en [`demos/`](../demos/).

## Lo que hay aquí

| | |
|---|---|
| `NN-*.sh` | Los experimentos. La cabecera de cada uno dice qué hace, qué espera y qué necesita |
| [`experiments.mk`](experiments.mk) | Sus objetivos de `make` (grupo "Ruta 4" de `make help`): `exp-setup`, `watcher-run`, `assessor-live`, `coordinator-live`, `lineage-run`, `topics-live`, `rollout ARGS="…"`… Sirven también para depurar un proceso desde la máquina |
| [`config/`](config/) | La configuración de cada proceso lanzado desde la máquina, por cluster (`lab-<cluster>-<proceso>.properties`) |
| [`scripts/`](scripts/) | `extract-certs.sh` (los certificados de cada identidad, desde los `Secret` de Strimzi), `register-contract.sh` (registrar un contrato como lo haría su pipeline) y `no-platform.sh` (el guardia) |
| | `sr-probe.sh`, `watch-roll.sh` y `check-facts.sh`: las herramientas del upgrade de Kafka 3.9 a 4.0 con los Watchers en marcha (§6g). El lab ya nace en 4.0, así que ese experimento no se puede repetir tal cual |

## Diferencias conocidas con el diario

Comprobados en un lab nuevo el 2026-11-21 ([`docs/diario/08`](../docs/diario/08-fases.md) §5.13), los 18 dan lo que
cuenta el diario, con una diferencia: en el 04 la compactación deja 36 → 28 records, y el diario contaba 31 → 19 → 18.
Que el punto de partida sea otro se explica porque ahora los contratos se registran antes del 01. Que la segunda pasada
no quite el último tombstone es probablemente por Kafka 4.0, pero no está verificado.

**No se han vuelto a ejecutar desde entonces.** El 2026-12-10 las reglas del assessor pasaron a comparar con lo que
está en uso (`vsInUse`) y no con todas las versiones vivas ([`docs/diario/08`](../docs/diario/08-fases.md), fase 8). Los experimentos que observan esas reglas (09, 11, 13 y
18) pueden dar hoy un resultado distinto del que cuentan la tabla y el diario, por ejemplo en las violaciones
`UNANNOUNCED_BACKWARD_CHANGE` y `SOFT_DELETE_BYPASS`. Lo que se comprueba de verdad en cada cambio son las
[demostraciones](../demos/) y los tests.

Los nombres que cita el diario son los de entonces: `scenarios/` es esta carpeta, y los objetivos y rutas pueden haber
cambiado (`docs/diario/08` §5.10-5.12).
