# Sesión 4: capa de coordinación para excepciones BACKWARD

> **Documento histórico.** Forma parte del diario de diseño y se deja como se escribió (solo se han generalizado algunos detalles del caso de partida): el estado actual está en [la guía](../guia/). Las referencias `docs/0N` son los documentos de esta carpeta, y los nombres de clases, rutas y objetivos de `make` pueden ser anteriores al renombrado y a la reorganización de la fase 5 ([08 §5.10–5.12](08-fases.md#510-paso-51-el-renombrado--2026-11-21)).

> **Fecha:** 2026-11-10
> **Alcance:** cómo anuncia el productor una excepción BACKWARD dentro de la misma `<version>` y qué estados recorre el rollout hasta completarse.
> **Depende de:** la capa de observación (`docs/02-topic-operator-y-watcher.md`, §4), que aporta los hechos.

---

## 1. Principio rector

**El rollout empieza con una declaración de intención del productor, no con un registro en el Schema Registry.**
La capa de observación no inicia nada: **verifica** que lo registrado y lo producido coincide con lo declarado y **detecta** a quien se salta el proceso.

---

## 2. Actores

| Actor | Rol en el rollout |
|---|---|
| **Equipo productor** | Propietario del cambio. Declara el rollout, fija la fecha D y libera cuando el sistema lo permite |
| **Equipos consumidores** | Participantes. Actualizan su reader schema y confirman |
| **Gobierno / plataforma** | Aprueba la excepción (opcional, según la política) y resuelve escalados y waivers |
| **Coordinador** | Mantiene el estado, calcula participantes, envía notificaciones y evalúa precondiciones |
| **Capa de observación** | Aporta los hechos: registro en SR, cambios de config, consumer groups, schema ids en el wire, lag |

---

## 3. Punto de entrada: *rollout as code* en el PR del `.avsc`

### Opciones

| Opción | A favor | En contra |
|---|---|---|
| **A. Declaración en el propio PR del monorepo** (fichero junto al `.avsc` o sección del PR) | Auditable, versionado, revisable por CODEOWNERS, encaja con el flujo actual (merge → pipeline de CI → registro) | Acopla el proceso al monorepo |
| B. API / CLI del coordinador | Independiente del repo | Otra herramienta más; se puede olvidar o saltar |
| C. CR `SchemaRollout` en Kubernetes | GitOps, `kubectl`, conditions estándar | Los equipos de producto no suelen tocar CRs |

**Recomendación:** A como interfaz para humanos y C (o una BD) como **estado en ejecución** del coordinador. El PR declara; el coordinador materializa y gestiona el estado.

### Declaración propuesta (ilustrativa)

```yaml
# <ruta-del-avsc>/rollout.yaml
kind: SchemaRolloutRequest
subject: bss.customers.accountcreated.v1-value   # o derivado de la convención del .avsc
releaseDate: 2026-12-15                          # fecha D
reason: "Eliminar campo legacyChannel, sustituido por channel en v4"
owner: equipo-customers
contacts: ["canal o lista del equipo"]
# changeClass NO se declara: la calcula el CI. Lo declarado nunca se da por bueno.
```

### Gate en CI del PR (determinista)

1. Diff del `.avsc` contra la última versión registrada en el SR del cluster.
2. Clasificación en las dos direcciones contra todas las versiones vivas: FULL / FORWARD_ONLY / BACKWARD_ONLY / BREAKING.
3. Reglas:
   - **FULL o FORWARD_ONLY** → flujo normal (notificación informativa, sin rollout).
   - **BACKWARD_ONLY sin `rollout.yaml`** → **el CI falla**: "requiere declarar un rollout o subir `<version>`".
   - **BACKWARD_ONLY con `rollout.yaml`** → valida el preaviso mínimo (D − hoy ≥ N días laborables) y crea el rollout en estado `DRAFT`.
   - **BREAKING** → falla: requiere una nueva `<version>`.
4. Comentario automático en el PR: diff explicado (agente), clase del cambio y **lista provisional de consumidores afectados**.

---

## 4. Cuándo registrar la v5 en el SR

**Recomendación: registrar al hacer merge (anuncio), no en la fecha D.**

- El schema id de la v5 existe desde el principio, así que el sampler del wire puede detectar con exactitud un uso prematuro.
- Los consumidores pueden validar su reader schema contra la v5 real registrada.

Secuencia en el registro (la ejecuta el mecanismo de registro, solo si el rollout está aprobado):

1. Bajar la compatibilidad del subject a `BACKWARD`.
2. Registrar la v5.
3. **Restaurar `FORWARD` de inmediato.** Con FORWARD no transitivo, la siguiente versión se compara contra la v5, lo cual es correcto una vez completado el rollout.
4. El Watcher ve la secuencia `CONFIG → SCHEMA → CONFIG` y la **asocia al rollout**. Una secuencia sin rollout es una violación.

Con `FORWARD_TRANSITIVE` como default, el paso 3 no basta: ver la variante del *soft delete* (pendiente de validar en laboratorio) o mantener el suelo en el coordinador.

**Riesgo a vigilar:** si los `.avsc` se publican como artefacto compartido (clases generadas), cualquier equipo que actualice la dependencia recibe la v5. Para los consumidores es justo lo que se busca. Para el productor, desplegarla antes de `READY` es una violación, y la detecta el sampler.

---

## 5. Participantes: quién tiene que confirmar

Al pasar a `ANNOUNCED` se calcula una **foto inicial** de participantes:

- Consumer groups con asignación activa en cualquier topic `cluster.domain.subject.version.*`.
- Consumer groups dormidos con offsets en esos topics (dentro de la retención de offsets).
- Para cada group: owner probable (heurística de nombres + agente, con nivel de confianza) o `UNKNOWN`.

**Participantes dinámicos:** un group que empieza a consumir después del anuncio se añade automáticamente y recibe la notificación con el plazo que quede.
**Tenants nuevos durante el rollout:** no cambian nada; los participantes se calculan a nivel subject.

---

## 6. Tipos de confirmación (ack) de un consumidor

| Tipo | Cómo se obtiene | Fuerza |
|---|---|---|
| **VERIFIED** | El consumidor envía su reader schema (o la versión generada) y el sistema comprueba que lee la v5 **y** todas las versiones vivas en retención | Fuerte |
| **DECLARED** | El consumidor afirma "actualizado" sin aportar el schema | Media |
| **NOT_AFFECTED** | Justificación: group retirado, `GenericRecord` que no usa el campo, etc. | Media, requiere texto |
| **WAIVED** | El productor o gobierno asume el riesgo de forma nominal | Decisión explícita y registrada |
| *(señal)* rebalance o nueva generación del group tras la notificación | Automática | Débil: solo apoya, nunca cierra un ack |

**Automatización posible:** un paso en el CI o CD del consumidor que envíe `group.id + reader schema` al coordinador en cada despliegue. Así el ack VERIFIED sale solo con el despliegue.

---

## 7. Máquina de estados del rollout

```
DRAFT ──(aprobación, si aplica)──► APPROVED ──(merge + registro v5 + FORWARD restaurado)──► ANNOUNCED
                                                                                              │
                                                                                              ▼
                                         ┌──────────────────────────────────── AWAITING_CONSUMERS
                                         │  recordatorios D-7, D-3, D-1               │        │
                                         │  participantes nuevos se añaden            │        │ v5 en el wire
                                         │                                            │        ▼
                                         │                          todos en estado   │     VIOLATION ──► escalado
                                         │                          terminal          │        (decisión: rollback
                                         │                                            ▼         o forzar READY)
                         llega D sin     │                                         READY ──► notifica al productor:
                         estar READY     ▼                                            │      "puedes liberar"
                                     OVERDUE ──► extender D (renotifica)               │
                                         │   ──► waiver de pendientes ──► READY        ▼
                                         │   ──► cancelar ──► CANCELLED          RELEASED (sampler ve la v5
                                         │                                         en los topics de tenant)
                                                                                      │
                                                                                      ▼
                                                                                 MONITORING (lag y errores
                                                                                 de los participantes, N horas)
                                                                                      │
                                                                     ┌────────────────┴───────────────┐
                                                                     ▼                                ▼
                                                                COMPLETED                       ROLLED_BACK
                                                          (suelo del subject = v5)       (el productor vuelve a v4)
```

### Reglas clave

- **El productor solo libera en `READY`.** La fecha D es el plazo para los consumidores y no autoriza nada por sí sola.
- **`READY` antes de D:** el productor puede liberar antes. Es decisión suya, y la política puede fijar "nunca antes de D" si se prefiere previsibilidad.
- **Rollback seguro:** tras liberar, volver a v4 no rompe a nadie. Los consumidores ya están en la v5 y leen datos v4 (BACKWARD). Es una propiedad útil de este tipo de rollout.
- **Cancelación:** si el rollout se cancela con la v5 ya registrada, hay que hacer **soft delete de la v5**. Si no, la siguiente evolución se comparará contra una versión que nunca se usó.
- **`COMPLETED` sube el suelo:** a partir de ahí, los checks transitivos del sistema empiezan en la v5.

### Quién dispara cada transición

| Transición | Disparador |
|---|---|
| DRAFT → APPROVED | Gobierno (o automática si la política no exige aprobación) |
| APPROVED → ANNOUNCED | Merge del PR + evento del Watcher que confirma el registro |
| AWAITING_CONSUMERS → READY | Coordinador, cuando todos los participantes están en estado terminal |
| → VIOLATION | Sampler: schema id de la v5 en el wire antes de READY |
| → OVERDUE | Reloj: llega D |
| OVERDUE → READY / CANCELLED / nueva D | Productor + gobierno |
| READY → RELEASED | Sampler: primera aparición de la v5 en el wire |
| MONITORING → COMPLETED | Reloj + ausencia de anomalías de lag o errores |

---

## 8. Plan de notificaciones

> **Ampliado** (`docs/05` §6w): los juicios sin rollout también se notifican (CRITICAL: owner + gobierno; WARNING: owner; INFO: nadie; más los consumidores que el juicio nombre). Política provisional.

| Evento | Audiencia | Contenido |
|---|---|---|
| ANNOUNCED | Participantes | Cambio explicado, topics y tenants afectados, fecha D, cómo confirmar |
| Participante nuevo | Ese participante | Lo mismo, con el plazo restante |
| Recordatorio D-7 / D-3 / D-1 | Participantes pendientes | Plazo y estado |
| Ack recibido | Productor | Progreso (`3/5 confirmados`) |
| UNKNOWN sin resolver | Productor + gobierno | Groups sin owner que bloquean el rollout |
| READY | Productor | "Puedes liberar" |
| OVERDUE | Productor + gobierno + pendientes | Escalado con opciones |
| VIOLATION | Productor + gobierno (urgente) | Uso prematuro de la v5, consumidores en riesgo |
| RELEASED | Participantes | Informativo |
| Anomalía en MONITORING | Productor + participante afectado | Lag o errores tras la liberación |
| COMPLETED | Todos | Cierre y changelog |

---

## 9. Puntos de control (sin bloquear la producción a nivel de broker)

1. **CI del PR:** clasificación + declaración obligatoria para BACKWARD_ONLY.
2. **Registro:** solo se baja la compatibilidad si el rollout está aprobado.
3. **Despliegue del productor (opcional):** su pipeline pregunta "¿rollout X en READY?" antes de desplegar.
4. **Red de seguridad:** el sampler detecta el uso prematuro y dispara VIOLATION.

---

## 10. Decisiones de política pendientes

1. **Preaviso mínimo** entre el anuncio y D (por ejemplo, 10 días laborables).
2. **¿Requiere aprobación** la excepción? ¿Quién la da?
3. **Autoridad de waiver:** ¿el productor solo, o también gobierno?
4. **Participantes UNKNOWN:** ¿bloquean siempre o caducan tras X días de inactividad del group?
5. **¿Se permite liberar antes de D** si el rollout está READY?
6. **Multi-cluster:** el mismo evento en `bss` y `cdr` son subjects distintos. ¿Un rollout por cluster o uno que agrupe varios?
7. **Canales de notificación** (chat, email, gestor de incidencias…) y dónde vive la información de contacto de los equipos.

---

## 11. Requisitos que salen del laboratorio (`docs/05`)

1. **El pipeline no puede fiarse de las respuestas del SR** (`docs/05` §6g, aprendizaje 2). En el upgrade de Kafka hubo escrituras que devolvieron `500` y **sí se aplicaron**, y una que el cliente dio por perdida y se aplicó 4 s después. Cada paso de "bajar a BACKWARD → registrar → restaurar FORWARD" debe:
   - ser **idempotente** y comprobar el estado con un `GET` tras cualquier error o timeout;
   - **restaurar siempre FORWARD** en un bloque de limpieza (también si el paso anterior "falló");
   - contrastarse con los hechos del Watcher. La capa de coordinación debe **alertar** si ve `COMPATIBILITY_CHANGED → BACKWARD` sin el `VERSION_REGISTERED` y la vuelta a FORWARD que se esperan en un plazo corto: es una ventana abierta por un pipeline que creyó haber fallado.
2. **Las ventanas BACKWARD solo se pueden auditar con el topic de hechos.** `_schemas` las pierde al compactarse (`docs/05` §6d), así que el registro de un rollout no puede depender de `_schemas`.
3. **El soft delete se salta `FORWARD_TRANSITIVE`** (`docs/05` §6d, hipótesis validada). Retirar una versión antigua es un paso posible del rollout, pero también una vía de evasión que hay que vigilar.
4. **Las referencias entre clusters se hacen por `contentFingerprint`** (huella del esquema completo), no por número de versión, ni por schema id, ni por la huella estructural, que no ve los defaults (`docs/05` §6e y §6h).
5. **Un rollout debe poder recalcular su clasificación solo con los hechos** (`schemaText`, `docs/05` §6i). Una versión sin base de comparación no es `FULL`: es "sin clasificar".


---

## 12. Estado de la implementación (laboratorio, 2026-11-12)

Primera versión del coordinador en `docs/05` §6m. Implementado con metadata nativa: `REQUESTED → APPROVED → ANNOUNCED/AWAITING_CONSUMERS → READY → RELEASED → COMPLETED`, más `OVERDUE`, `DEADLINE_EXTENDED` y `CANCELLED`; acks `VERIFIED` (comprobados con el texto completo de los esquemas), `DECLARED`, `NOT_AFFECTED` y waivers; participantes declarados en la petición. **Lineage implementado después** (`docs/05` §6p): participantes calculados desde groups (`auto=true`) y aviso al participante nuevo. **Sampler del wire implementado después** (`docs/05` §6q): `VIOLATION` (marca, no estado, D-134) y `READY → RELEASED` por el wire. **No implementado**:, `MONITORING`/anomalías, `ROLLED_BACK`, y los avisos que dependen de ellos (UNKNOWN, anomalías). **Las notificaciones de §8 están implementadas** (`docs/05` §6n), con una adición: un ack rechazado avisa también al participante. Desviaciones deliberadas: `RELEASED` y `COMPLETED` los comunica una persona (D-105) y la fecha de petición debe ser anterior a la ventana BACKWARD (D-98).

**Cierre (2026-11-12, `docs/05` §6o):** el motor de evaluación cruza con los rollouts: una ventana BACKWARD cubierta por un rollout aprobado deja de ser una violación y queda enlazada a él (`coordinatedByRollout`); sin rollout sigue siéndolo. Coordinador y notificador funcionan en vivo. Las decisiones de §10 siguen abiertas y no se han cerrado en el laboratorio.
