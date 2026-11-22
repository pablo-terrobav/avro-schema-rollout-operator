# 06 · Resumen de decisiones por temas (D-01 … D-167)

> **Documento histórico.** Forma parte del diario de diseño y se deja como se escribió (solo se han generalizado algunos detalles del caso de partida): el estado actual está en [la guía](../guia/). Las referencias `docs/0N` son los documentos de esta carpeta, y los nombres de clases, rutas y objetivos de `make` pueden ser anteriores al renombrado y a la reorganización de la fase 5 ([08 §5.10–5.12](08-fases.md#510-paso-51-el-renombrado--2026-11-21)).

Guía para la revisión conjunta. El detalle y las alternativas descartadas de cada decisión están en `docs/05-laboratorio-strimzi.md`.

Leyenda: 🟢 sólida (técnica, verificada en el lab) · 🟡 provisional (válida para el lab, la política real depende de la organización) · 🔴 abierta / requiere tu decisión.

---

## 1. Plataforma del laboratorio (D-01…D-16, D-19…D-20, D-31, D-54…D-58)

| Tema | Decisión | Estado |
|---|---|---|
| Infra | k3s sobre Colima con perfil dedicado `strimzi-lab`, `vz`+Rosetta, containerd, 4 CPU/8 GB (D-01…D-06) | 🟢 |
| Aislamiento | Kubeconfig propio `.lab/kubeconfig`, contexto siempre explícito (D-14, D-16) | 🟢 |
| Kafka | Strimzi 0.47.0, KRaft, un nodo dual-role, `auto.create.topics=false` (D-07…D-10, D-17…D-20) | 🟢 |
| Schema Registry | Confluent 7.9.x, uno por cluster; compat global por defecto (BACKWARD) para reproducir "subject sin config" (D-11, D-21, D-22) | 🟢 |
| Multi-cluster | `bss` y `cdr`, manifiestos de `cdr` generados desde `bss`; cada cluster publica en sí mismo; puertos `32<n>00/01/81`; `make C=<cluster>` (D-54…D-58) | 🟢 |
| Alcance | Sin OAuth/Keycloak ni Prometheus/Grafana (D-15) | 🟡 |
| Lenguaje | Watcher en Java 21 + Maven por `SchemaCompatibility` de Avro (D-12) | 🟢 |
| Pruebas | Unitarias con volcados reales de `_schemas`; Testcontainers aplazado (D-13, D-47) | 🟡 |

## 2. Seguridad y accesos (D-25…D-34, D-37, D-41)

- Solo listeners mTLS (tls interno + external NodePort); sin listener en claro (D-25).
- `authorization: simple`, un único superusuario (`lab-admin`) y **un KafkaUser por aplicación** con ACLs mínimas (D-26…D-29). Esta regla se repite en todos los procesos nuevos (D-80, D-96, D-111, D-125, D-130, D-137). 🟢
- Ningún consumer group: todo con `assign()` (D-41). 🟢
- Acceso desde el Mac por `127.0.0.1` (Lima reenvía NodePorts) con certificados en `.lab/certs/` (D-32→D-34, D-33, D-39). 🟢

## 3. Hechos de esquema: contrato y Watcher (D-35…D-50, D-59…D-64, D-75…D-79)

- Topic `<c>.platform.schemafacts.v1`, retención infinita, creado por Topic Operator (D-35, D-36). 🟢
- **Watcher nunca registra esquemas**; publicación síncrona, en orden, idempotente (D-42, D-43). 🟢
- Solo emite cambios de estado; `eventId` = UUIDv5 determinista (D-44, D-45). 🟢
- Checkpoint deducido del propio topic de hechos, sin estado externo (D-38). 🟢
- Huellas: estructural (D-46) y `contentFingerprint` del esquema completo (D-76); los hechos llevan `schemaText` (D-75) para que el motor trabaje solo con hechos. 🟢
- Arranque en frío = foto `STATE_OBSERVED` (D-48…D-50); en caliente se siembra con lo ya publicado (D-59). 🟢
- Huecos de compactación: `SOURCE_GAP_DETECTED` y semántica de "cambio neto" (D-60…D-62). Recomendación de producción: `min.compaction.lag.ms` ≥ máxima parada tolerada (D-51). 🟡 (la cifra depende de la organización)
- Contratos evolucionados solo con ranuras opcionales `[null,X]` bajo FORWARD_TRANSITIVE, historial en `contract/history/` (D-49, D-53, D-62). 🟢
- Sin migración de hechos antiguos en el lab (D-77). 🟡

## 4. Upgrade Kafka 3.9 → 4.0 (D-65…D-71)

`bss` en dos pasos y `cdr` en uno para comparar; instrumentación con sonda de escritura; Watcher se queda con clientes 3.9; features nuevas sin activar. Aprendizaje clave: el pipeline **no puede fiarse de las respuestas del SR** (500 que sí se aplican). 🟢

## 5. Clasificación y motor de evaluaciones (D-72…D-95, D-117…D-121)

- Clasificador en el mismo módulo, compara contra una lista de esquemas (D-72, D-74); dirección backward/forward según Confluent (D-73); `NO_BASELINE`/`UNKNOWN` explícitos (D-83). 🟢
- Tres comparaciones por versión: `vsPrevious`, `vsLive`, `vsAll` (D-84). 🟢
- Reglas ruleset 1 (D-85): `UNANNOUNCED_BACKWARD_CHANGE` (WARNING), `BREAKING_CHANGE` y `SOFT_DELETE_BYPASS` (CRITICAL). Más `SUBJECT_WITHOUT_EXPLICIT_COMPAT` (D-93) y `COMPAT_WINDOW_CLOSED` como evento, no violación (D-94). 🟢
- Una foto se clasifica pero no se denuncia, salvo `COMPAT_DRIFT` (D-86). 🟢
- Idempotencia por `eventId`; **añadir reglas no sube `rulesetVersion`** (D-81, D-92). 🟡 (convención nuestra, cómoda pero hay que revisarla antes de producción)
- Modo lote y en vivo, ordenando por `occurredAt` (D-82, D-87, D-89…D-91). El conjunto de ids vive en memoria (D-90) 🟡.
- Cruce con rollouts: una ventana BACKWARD cubierta por un rollout aprobado deja de ser violación y queda enlazada; `COMPAT_DRIFT` a `NONE` siempre se denuncia (D-117, D-118). Consumidores filtran por `rulesetVersion` vigente (D-119). 🟢
- Diferidas al principio (D-95) y resueltas después: `SUBJECT_FLOOR_CHANGED` y `PREMATURE_SCHEMA_USE` (ver §9). `UNKNOWN_REGISTRATION_ORIGIN`: 🔴 no derivable con metadata nativa.

## 6. Coordinación de rollouts (D-96…D-106)

- Event sourcing: estado = fold de eventos; solo se publican eventos aceptados (D-97). 🟢
- Participantes declarados en la petición (D-99); luego observados vía lineage (D-129). 🟢
- Acks deterministas `SUBMITTED`/`EVALUATED`: `VERIFIED` = el esquema del lector lee todas las versiones vivas incluida la nueva (D-100). 🟢
- `READY` cuando todos `ACCEPTED` o `WAIVED`; solo se libera en `READY` (D-101). 🟢
- Un rollout activo por subject (D-103); `OVERDUE` una vez por fecha D (D-104). 🟢
- **D-102 🔴 Política por defecto** (preaviso 10 días laborables, aprobación opcional): valores de diseño, las siete cuestiones de `docs/03` §10 siguen abiertas (preaviso, aprobación, autoridad de waiver, participantes UNKNOWN, liberar antes de D, rollout por cluster o agrupado, canales).
- D-105 (liberación humana) quedó **matizada** por D-135 (el wire es la liberación; el comando humano es respaldo). 🟡

## 7. Notificaciones (D-107…D-116, D-159…D-167)

- Familia propia `notifications`, retención 90 días, clave `rolloutId` (D-107). 🟢
- Planificador puro; ids deterministas (D-108); textos deterministas, guardados una sola vez y auditables, con hueco para redacción por agente (D-112, D-113). 🟢
- Destinatarios **lógicos**, nunca emails (D-109); ack rechazado avisa al participante (D-110). 🟢
- Recordatorios D-7/3/1 solo a pendientes o rechazados (D-114); entrega con 3 reintentos (D-115). 🟡 (hitos y reintentos son política)
- Canal del lab = buzón local tras interfaz `Channel` (D-116). 🔴 Canal real = decisión de la organización.
- **Avisos de evaluaciones** (D-160…D-167): notificador también lee `assessments` (D-160). Audiencia por severidad: CRITICAL → owner + `platform-governance`, individual e inmediato (D-166); WARNING → owner agrupado en resumen por **subject × destinatario × ventana** de 15 min (D-165), emitido al cerrar la ventana (D-167); INFO ninguno. Owner = `owner-<dominio>` lógico (D-162). Solo ruleset vigente y < 24 h (D-163). `rolloutId = assessment/<subject>` (D-164). 🟡
  - 🔴 Pendiente de política: audiencia por regla (no solo por severidad), mapeo dominio→equipo, ack de avisos, resumen entre subjects.

## 8. Lineage (D-122…D-129)

- Evidencia con confianzas fijas: ASSIGNMENT 0,95; COMMITTED_OFFSETS 0,70; DESCRIBE_PRODUCERS 0,80; ACL 0,50 (D-124). 🟡 (números elegidos por criterio, sin calibrar)
- `ATTACHED` como upsert (D-126); `PRODUCER_EVIDENCE_WITHDRAWN` (D-127).
- Un grupo desaparecido emite `DETACHED` pero **sigue bloqueando** rollouts abiertos (D-128); un rollout `READY` no admite observados nuevos (D-129). 🟢/🟡
- Principal `avro-lineage` con `Read` solo por `describeProducers` (D-125).

## 9. Wire sampler y juicios (D-130…D-136, D-149…D-155)

- Magic byte 0x00 + schema id; últimos K=200 por partición con `assign()`; lectura exhaustiva solo si cabe la partición (D-131). `SCHEMA_ID_RETIRED` solo con lectura exhaustiva o topic borrado (D-131, D-154). 🟢
- id→versión por subject desde schemafacts (D-132); `firstSeenAt` = timestamp del registro más antiguo (D-133). 🟢
- Violación = evento + marca, no estado (D-134); en READY el wire **es** la liberación (D-135); avisa al productor, a gobierno y a los pendientes (D-136). 🟡 (automatización de la liberación)
- `WireAssessor` aparte, sin subir ruleset (D-149). `PREMATURE_SCHEMA_USE` existe con o sin rollout (D-150); licencia = rollout de esa versión en READY antes del primer uso, vigente tras COMPLETED (D-151). 🟢
- Suelo = mínimo de versiones con ids vivos; huérfanos no cuentan (D-152); suelo por rollouts completados **no** implementado (D-153). 🟡
- Lab: retención forzada con `DeleteRecords` (D-155). 🟢

## 10. Topicfacts y juicios de topics (D-137…D-142, D-156…D-159)

- Principal `avro-topics` sin `Read` (D-137); solo topics con nomenclatura de tenant (D-138).
- `baseline=true` si no había hechos previos (D-139); solo config propia (D-140); `createdBy/deletedBy` null hasta que haya operador (D-141); `occurredAt` = momento de la foto (D-142). 🟡
- `TopicAssessor` aparte (D-156): `TOPIC_DELETED_WITH_CONSUMERS`, `TENANT_ADDED_DURING_ROLLOUT` (con cualquier rollout abierto, D-158), `UNBOUNDED_RETENTION`. Descartada la regla "retención por debajo del plazo del rollout" (D-157). 🟢

## 11. Monitorización y rollback (D-143…D-148)

- `RELEASED` hace de fase MONITORING con ventana (D-143). 🟢
- Anomalías observables: lag > umbral y group desvinculado; los errores de consumo no se observan (D-144); solo groups conocidos del lineage (D-145). 🟡 (umbral global, no por subject)
- Sin anomalías al cerrar la ventana → COMPLETED automático; con anomalías, decide una persona (D-146). 🔴 Grado de automatización.
- `rollback` solo en RELEASED, con motivo, terminal, sin soft delete; lo comunica una persona (D-147, D-148). 🔴 Idem.

---

## Resumen de decisiones que necesitan tu criterio

1. **D-102 / docs/03 §10**: preaviso, aprobación, autoridad de waiver, participantes UNKNOWN, liberar antes de D, rollout por cluster, canales.
2. **Automatización vs persona**: D-135 (liberación por wire), D-146 (completado automático), D-147/148 (rollback humano).
3. **Audiencias** (D-161…D-163): por regla, mapeo dominio→equipo y group→equipo, ack de avisos.
4. **Agrupación** (D-165…D-167): ventana de 15 min y resumen por subject; ¿entre subjects?
5. **Umbrales**: lag global (D-144), K=200 del sampler, confianzas de lineage (D-124).
6. **Convención `rulesetVersion` fija** (D-92).

## Límites técnicos conocidos

- Retención real por tiempo sin probar; con K=200 el suelo rara vez sube en topics grandes.
- Carrera entre los pollers de topics y lineage.
- Ids huérfanos sin juicio; `UNKNOWN_REGISTRATION_ORIGIN` no derivable.
- Groups de prueba aparecen como participantes OBSERVED.
- Sampler, monitorización, juicios y avisos de evaluación solo verificados en vivo en `bss`; en `cdr` solo contratos y ACLs.
