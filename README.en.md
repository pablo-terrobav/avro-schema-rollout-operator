# avro-schema-rollout-operator

*[Leer en castellano](README.md). The full documentation is in Spanish; this page is a short summary.*

A Kubernetes operator to **coordinate breaking Avro schema changes in Kafka**: when a producer needs a change that
would break its consumers, every consumer upgrades first and confirms, and the producer releases on an agreed date.
Everything that happens is recorded as events in Kafka.

> Personal, private project. Do not publish or share.

## The problem

Kafka platforms with a Schema Registry often enforce **FORWARD** compatibility: producers evolve the schema and
consumers on the old schema keep reading. That is safe, but sometimes a **BACKWARD** change is needed, such as removing
a field with no default value. Old readers expect that field and would fail, so the change is only safe if **all
consumers upgrade before** the producer writes with the new version.

Without coordination this relies on email and trust. This project turns it into a stateful process:

```
 producer                 platform                                consumers
 ────────                 ────────                                ─────────
 SchemaRollout ───────►   who reads this subject? (lineage)
 "v2 on date D"           announcement to each participant ─────►  upgrade their reader
                                                        ◄───────  SchemaRolloutAck
                          does the new reader read v2? (verified)
                          all confirmed ──► READY
 writes with v2 ──────►   seen on the wire ──► released
                          lag and groups watched ──► closed (or rollback)
```

It also detects a BACKWARD change registered without a rollout, and a producer using the new version too early.

**Design constraint:** only native Kafka and Schema Registry metadata (`_schemas`, consumer groups, ACLs, schema ids
on the wire). No CMDB or external catalogue.

## How it works

Each Kafka cluster runs six processes: **watcher**, **lineage**, **topics**, **assessor**, **coordinator** and
**notifier**. Each one reads events, makes a decision and publishes new facts to Avro topics on the same cluster.
Kafka is the source of truth, and there is no database.

The **operator** is the interface for people. A `SchemaGovernance` per cluster deploys the six processes with their
identities (`KafkaUser`), topics (`KafkaTopic`) and contracts. Requests are resources:

| Resource | Created by | Purpose |
|---|---|---|
| `SchemaGovernance` | the platform | deploy the platform for one Kafka cluster |
| `SchemaRollout` | the producer | request the change; extend, release or roll back by editing the `spec` |
| `SchemaRolloutAck` | each consumer | confirm, with a reader schema (verified) or declared |
| `SchemaRolloutWaiver` | governance | exempt a participant, with a justification |

The `spec` is the request, Kafka events are the accepted facts, and the `status` is their projection.

## Try it

`make help` lists every command, grouped by route.

```bash
# 1. Docker only: Kafka, Schema Registry and the six processes in Compose, five self-checking demos
make demo-up demo demo-down

# 2. Kubernetes: kind, Strimzi (mTLS, ACLs) and one operator for two Kafka clusters, eight demos with resources
make lab-up operator cluster-all C=bss rollout-operator governance C=bss
make cluster-all governance C=cdr
make lab-demo-k8s

# 3. Develop: Java 21, Maven and Docker (Testcontainers)
make build it
```

On macOS with Colima, `make colima-up` starts a dedicated profile. `make docker-info` shows which Docker `make` will
use. The lab always uses its own kubeconfig (`.lab/kubeconfig`), so it never reads or modifies your global one.

## Status

The project works end to end in the lab, but it is **not meant for production**: its purpose is to explore the design.
It has been tested with Strimzi 0.47, Kafka 4.0 and Confluent Schema Registry 7.9.

CI runs on GitHub Actions: the tests and the Compose demos on every change, and the operator demos on kind every week.

The operator is installed with a Helm chart ([`charts/`](charts/avro-schema-rollout-operator/)).

Still to do:
- real notification channels (today they are written to local files)
- publishing the image and the chart

## License

[Apache-2.0](LICENSE). The Confluent Schema Registry images are pulled from Confluent's registry and are not
redistributed. They have their own license (Confluent Community License).
