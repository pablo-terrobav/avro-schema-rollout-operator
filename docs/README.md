# Documentación

Dos partes: **la guía**, corta y al día, y **el diario**, la historia de cómo se diseñó y se construyó, tal como se
escribió.

## Orden de lectura

| Si quieres… | Lee |
|---|---|
| Entender qué problema resuelve | [Guía 1: el problema](guia/01-el-problema.md) |
| Entender cómo funciona | [Guía 2: cómo funciona](guia/02-como-funciona.md) |
| Usarlo | [Guía 5: las rutas](guia/05-rutas.md) y, para el operador, [guía 3: los recursos](guia/03-recursos.md) |
| Construir encima de sus eventos | [Guía 4: los contratos](guia/04-contratos.md) |
| Saber por qué es así | [Diario 06: las decisiones, por temas](diario/06-resumen-decisiones.md) y, para el detalle, el [diario del laboratorio](diario/05-laboratorio-strimzi.md) |

## La guía

| | |
|---|---|
| [1. El problema](guia/01-el-problema.md) | FORWARD, la excepción BACKWARD, por qué hace falta coordinarla y la restricción de solo usar metadata nativa |
| [2. Cómo funciona](guia/02-como-funciona.md) | Los seis procesos, las ideas que los sostienen, el operador, los estados de un rollout y un rollout de punta a punta |
| [3. Los recursos](guia/03-recursos.md) | Referencia de `SchemaGovernance`, `SchemaRollout`, `SchemaRolloutAck` y `SchemaRolloutWaiver` |
| [4. Los contratos](guia/04-contratos.md) | Las seis familias de eventos, sus convenciones, las reglas y las versiones |
| [5. Las rutas](guia/05-rutas.md) | Compose, kind con el operador, desarrollo y experimentos: requisitos, comandos y qué ver |

## El diario

Los documentos se escribieron en orden, del análisis al operador, y se dejan como están. Llevan un aviso al principio:
los nombres de clases, rutas y objetivos de `make` pueden ser anteriores a la reorganización de la fase 5.

| | |
|---|---|
| [01. Análisis inicial](diario/01-analisis-arquitectura-inicial.md) | Las fuentes de metadata nativa, la detección de impacto y la notificación. Anexo con el caso de partida hipotético |
| [02. Operador de topics y Watcher](diario/02-topic-operator-y-watcher.md) | Una corrección sobre la compatibilidad Avro, las ideas de un operador de topics hipotético y el diseño del Watcher |
| [03. Capa de coordinación](diario/03-capa-coordinacion-rollout-backward.md) | El rollout como código, los tipos de ack, la máquina de estados y los avisos. §11: los requisitos que salieron del laboratorio |
| [04. Contrato de eventos](diario/04-contrato-eventos-dominio.md) | Las cuatro capas, las familias de topics, la cabecera común, el "sobre con ranuras" y el gobierno del contrato |
| [05. Laboratorio](diario/05-laboratorio-strimzi.md) | El diario del laboratorio: decisiones D-01…D-167, cada fase con comandos, resultados y aprendizajes, problemas y hallazgos |
| [06. Resumen de decisiones](diario/06-resumen-decisiones.md) | Las decisiones D-01…D-167 agrupadas por temas, con las provisionales y las abiertas marcadas |
| [07. Síntesis E2E](diario/07-sintesis-e2e.md) | El sistema familia a familia, campo a campo, con ejemplos reales del lab. §10: el camino al operador |
| [08. Fases](diario/08-fases.md) | El camino a la publicación y al operador, fase a fase: qué se hizo, cómo se prueba, qué se encontró y qué queda |

## El repositorio

```
contract/                    módulo: los contratos Avro y sus clases generadas
  avro/*.avsc                las seis familias de eventos (versión vigente)
  history/                   copia de cada versión registrada
core/                        módulo: los motores puros, sin Kafka
  src/main/java/…/common/    ids, referencias, huellas, clasificación de compatibilidad, nombres de topics
  src/main/java/…/watcher/   proyección de _schemas, arranque en frío y caliente, huecos
  src/main/java/…/assessor/  las reglas de política (esquemas, wire, topics)
  src/main/java/…/rollout/   la fachada RolloutEngine: órdenes, observaciones, reloj, verificación de acks;
                             model/ (el estado como fold de eventos) y RolloutReconciliation (la decisión del operador)
  src/main/java/…/notify/    qué avisar, plantillas, entrega
  src/main/java/…/lineage/   lineage y wire
  src/main/java/…/topics/    topics de tenant
  src/main/java/…/check/     las condiciones de await
  src/test/                  unitarios, con volcados reales de _schemas como fixtures
runtime/                     módulo: la E/S con Kafka, un *Process por proceso, setup y await
  src/test/                  tests de integración (Testcontainers)
operator/                    módulo: el operador (Java Operator SDK): crd/ y un reconciliador por recurso
cli/                         módulo: Main; empaqueta cli/target/avro-schema-rollout.jar
config/compose/              configuración del modo Docker Compose
Dockerfile, compose.yaml     la imagen (todos los procesos y el operador) y la pila de Compose; versiones en .env
demos/                       las demostraciones autoverificables de Compose; k8s/, las del operador
infra/
  kind.yaml                  el cluster del lab: un nodo y los puertos en 127.0.0.1
  namespaces.yaml            strimzi, bss, cdr
  strimzi/                   valores del chart del Cluster Operator
  clusters/<cluster>/        Kafka, KafkaUser con sus ACL, Schema Registry, toolbox y topics de cada cluster
  demo/<cluster>/            lo que usan las demostraciones en el lab: checker (solo lectura) y demo-client
  operator/                  governance-<cluster>.yaml: la plataforma de cada cluster, pedida al operador
charts/                      el chart de Helm del operador: crds/ (generados del código), RBAC y Deployment
experiments/                 los 18 experimentos, sus scripts, su configuración y sus objetivos de make
scripts/new-cluster.sh       genera los manifiestos de un cluster nuevo a partir de bss
Makefile, make/*.mk          todos los comandos, un fichero por ruta (make help)
docs/                        esta documentación: guia/ y diario/
.lab/, .demo/                (no versionados) kubeconfig aislado, certificados y buzones
```
