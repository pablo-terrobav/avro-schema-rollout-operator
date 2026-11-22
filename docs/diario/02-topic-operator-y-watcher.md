# Sesión 3: operador de topics (caso hipotético), corrección Avro y diseño del Watcher de `_schemas`

> **Documento histórico.** Forma parte del diario de diseño y se deja como se escribió (solo se han generalizado algunos detalles del caso de partida): el estado actual está en [la guía](../guia/). Las referencias `docs/0N` son los documentos de esta carpeta, y los nombres de clases, rutas y objetivos de `make` pueden ser anteriores al renombrado y a la reorganización de la fase 5 ([08 §5.10–5.12](08-fases.md#510-paso-51-el-renombrado--2026-11-21)).

> **Fecha:** 2026-11-10
> **Nota:** la §2 describe un operador de topics **hipotético**, parte del caso de partida imaginario del proyecto. Interesan sus *ideas*, no una implementación concreta.

---

## 1. Corrección: añadir un default frente a hacer un campo nullable

Comprobado con Avro 1.11.3 (`SchemaCompatibility.checkReaderWriterCompatibility`):

| Cambio | BACKWARD (reader nuevo, datos viejos) | FORWARD (reader viejo, datos nuevos) |
|---|---|---|
| v1 `a: string` → v2 `a: string, default ""` | COMPATIBLE | **COMPATIBLE** |
| v2 (con default) → v3 (`a` eliminado) | COMPATIBLE | COMPATIBLE |
| v1 → v3 (salto transitivo) | COMPATIBLE | **INCOMPATIBLE** |
| v1 `a: string` → `a: ["null","string"], default null` | COMPATIBLE | **INCOMPATIBLE** |

- **Hacer un campo nullable** (union con `null`) es solo BACKWARD: un reader antiguo de tipo `string` no puede recibir `null`.
- **Añadir un default** es FULL. El default solo se usa en el lado del reader cuando el writer no trae el campo, y no cambia lo que se escribe en el wire.
- **Conclusión:** con `FORWARD` no transitivo, el SR acepta v1→v2 y v2→v3 por separado, pero v3 rompe a un consumidor que se quedó en v1. `FORWARD_TRANSITIVE` lo impide.

---

## 2. Caso hipotético: un operador de topics

En el caso de partida, la creación de topics no la hace el propio Kafka ni los `KafkaTopic` de Strimzi, sino un **operador de topics** propio. Interesan sus *ideas* y los riesgos que plantea, no una implementación concreta: un operador distinto debería emitir los mismos eventos de dominio descritos en §4.

**Cómo funciona el operador del escenario** (a grandes rasgos):
- Antes de producir, un productor le pide el topic de su tenant (*ensure topic*), identificando cluster, dominio, subject, versión y tenant. El operador lo crea si no existe, sin pasar por los `KafkaTopic` de Strimzi.
- En algunos casos también **registra el esquema** del contrato, **sin fijar la compatibilidad** del subject. El registro habitual va por otro camino, que sí fija `FORWARD`; si ese camino falla, nadie se entera.
- Cada cluster tiene **un SR propio**.

**Implicaciones para el sistema de notificaciones:**
1. **Lineage de productores casi gratis:** la llamada de *ensure topic* identifica al llamante por topic exacto. Bastaría con emitir un evento `(llamante, cluster, dominio, subject, versión, tenant)`.
2. **Vía oculta de registro:** si falla el registro habitual, el alta de un tenant nuevo puede registrar el esquema y **el subject se queda sin compatibilidad explícita** (hereda la global del SR; en Confluent, por defecto, `BACKWARD`). Un alta de tenant puede ser una evolución de esquema no anunciada.
3. **Borrado sin salvaguardas:** si el borrado de un topic no comprueba consumer groups activos ni lag, ese es el sitio natural para una guarda de deprecación.
4. **Si los productores pueden escribir en el SR**, no se puede asumir que `auto.register.schemas` esté desactivado en todos. Conviene detectarlo.
5. Una **API de solo lectura** del operador sería un punto de integración natural para un agente de IA.

**Requisitos para un operador** (derivados de lo anterior):
- Emitir eventos de dominio en cada alta, borrado y llamada de *ensure topic*, con identidad del llamante.
- Registrar el esquema **antes** de crear el topic, o no registrarlo, y nunca dejar un subject sin compatibilidad explícita.
- Hacer del borrado una operación guardada (consumidores activos, lag, última escritura).

---

## 3. Watcher de `_schemas`

### 3.1 Contenido del topic (single partition, compactado)

| `keytype` | Valor | Significado |
|---|---|---|
| `SCHEMA` | `{subject, version, id, schema, deleted}` | Nueva versión, o soft delete si `deleted: true` |
| `SCHEMA` con valor `null` | tombstone | Hard delete de esa versión |
| `CONFIG` | `{compatibilityLevel}` o `null` | Cambio de compatibilidad (`null` = vuelve a la global). Con `subject: null` es la config global |
| `MODE` | `READWRITE`/`READONLY`/`IMPORT` | Congelación o importación |
| `DELETE_SUBJECT` / `CLEAR_SUBJECT` | versión hasta la que se borra | Borrado de subject |
| `NOOP` | — | Sincronización interna del SR; se ignora |

- El **timestamp del record** es la fecha de registro.
- Re-registrar un schema idéntico **no escribe nada**, así que cada `SCHEMA` nuevo es un cambio real.

### 3.2 Diseño del consumo

- **Una instancia lógica por cluster**. La clave interna es `(cluster, subject, version)`.
- **Siempre desde el offset 0 al arrancar**, con `assign()` y sin consumer group. Se reconstruye la proyección completa: subject → versiones, ids, timestamps, config y modo.
- **Modo catch-up:** guardar el *high watermark* al arrancar y no notificar hasta alcanzarlo.
- **Ledger de notificaciones** indexado por `(cluster, subject, version, tipo)` para tener idempotencia entre reinicios y réplicas.
- **Reconciliación periódica** contra la REST de un despliegue de solo lectura del SR (nunca contra el de escritura).
- Alternativa de MVP si no hay `READ` sobre `_schemas`: polling de la REST de solo lectura, perdiendo timestamps y parte del detalle de `CONFIG`.

### 3.3 Enriquecimiento

```
_schemas (×N) ──► Parser ──► Proyección ──► Enriquecedor ──────────────────────► Eventos de dominio
                              (estado)       ├─ diff estructural (campos, tipos,     SchemaVersionRegistered
                                             │  defaults, enums, logicalTypes, doc)  CompatibilityChanged
                                             ├─ clase del cambio: FULL/BWD/FWD/BRK   SubjectDeleted / SoftDeleted
                                             │  vs. anterior, vs. todas, vs. suelo   MajorVersionAppeared
                                             ├─ topics del tenant (creado / declarado)    PolicyViolationDetected
                                             ├─ consumer groups (AdminClient)
                                             └─ productores (callers del ensure-topic)
```

### 3.4 Detectores

| Detector | Regla | Por qué importa |
|---|---|---|
| **Subject sin CONFIG explícita** | Un `SCHEMA` v1 sin `CONFIG` asociado tras X minutos | Vía oculta del operador: el subject hereda la compatibilidad global |
| **Deriva de compatibilidad** | `CONFIG` ≠ `FORWARD`/`FORWARD_TRANSITIVE` sin rollout abierto | Excepciones no autorizadas |
| **Cambio solo BACKWARD en la misma `<version>`** | Clase BWD con la config en FORWARD | Caso a gestionar: abre o exige un rollout |
| **Rotura transitiva** | Compatible con la anterior pero no con versiones vivas más antiguas | El ejemplo v1 → v3 de §1 |
| **Registro sin origen conocido** | No coincide con un registro del pipeline de CI ni con un alta del operador | `auto.register` encendido en algún productor |
| **Nueva versión mayor** | Aparece `...v(N+1)-value` | Abre el tracker de migración y deprecación |
| **Soft o hard delete** | Records `deleted` o tombstones | Un hard delete rompe la lectura de mensajes antiguos |
| **Drift entre repo y SR** | `.avsc` en master ≠ última versión registrada | Fallos silenciosos del pipeline (requiere leer el repo) |

### 3.5 Origen del cambio: el monorepo

`_schemas` dice **qué** cambió, no **quién** ni **por qué**. Esa información está en el monorepo: el `.avsc` modificado, el PR, su autor y **CODEOWNERS** de esa ruta (el equipo productor). Correlacionar `SCHEMA` registrado ↔ commit (vía los metadatos del `.avsc`) convierte cada evento en "el equipo X cambió el contrato Y en el PR Z". No es un catálogo externo: es la fuente de verdad de los propios esquemas.

---

## 4. ¿Watcher y sistema de notificaciones son sistemas distintos?

**Respuesta: no. Son dos subsistemas de un mismo sistema, de naturaleza distinta, y conviene separarlos por un contrato de eventos.**

| | Capa de observación (Watcher y otros sensores) | Capa de coordinación (Rollout Coordinator + Notificador) |
|---|---|---|
| Pregunta que responde | ¿Qué ha pasado? | ¿Qué tiene que pasar, quién, cuándo? |
| Naturaleza | Reactiva, hechos, sin estado de negocio | Workflow con estado: rollouts, fechas D, acks, escalados |
| Disparador | Records de `_schemas`, AdminClient, sampler del wire, eventos del operador | Intención del productor (anuncio de excepción BACKWARD con fecha D) más los hechos de la capa de observación |
| Valor por sí sola | Gobierno: violaciones de política, deriva, registros anómalos | Ninguno sin hechos: necesita a la capa de observación para verificar |
| Ejemplo | "Se registró v5 de X en `bss`, clase BACKWARD-only, subject en FORWARD" | "Rollout X v4→v5: 3 de 5 consumidores confirmados, el productor libera el 01/12" |

**Contrato entre capas:** un topic de eventos de dominio normalizados (CloudEvents), independiente de qué componente los produce. El Watcher, el sampler del wire y un **operador de topics** publican en él. El coordinador y el agente de IA consumen de él.
