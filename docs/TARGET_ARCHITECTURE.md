# Target Architecture — Configurable Data Engineering & Data Science Platform

Status: Accepted baseline, 2026-12-04. Supersedes the architecture posters as the written reference.
Related ADRs: ADR-0001…0008, ADR-0009 (Arrow), ADR-0010 (lifecycle axis), ADR-0011 (RisingWave as external engine).

**Architecture law: the pipeline definition describes WHAT. The planner decides HOW.**

---

## 1. Overview

The platform has three planes plus cross-cutting governance:

```
                    Users: engineers, analysts, data scientists, SRE, governance
                                              │
 ┌──────────┐   ┌─────────────────────────────▼─────────────────────────────┐   ┌──────────┐
 │ Sources  │   │ CONTROL PLANE   Web UI · REST API (Axum) · Pipeline        │   │ Targets  │
 │          │   │                 designer · Registry · Scheduler · Env &    │   │          │
 │ Databases│   │                 deploy manager · Monitoring · RBAC/policy  │   │ Oper. DB │
 │ Files    │   │                 · Metadata & catalog                       │   │ Data lake│
 │ Object   │   ├────────────────────────────────────────────────────────────┤   │ Warehouse│
 │  storage │   │ PLANNING PLANE  Intent DSL · AST · Canonical IR · Type     │   │ Lakehouse│
 │ APIs/SaaS│──▶│                 analysis · Capability discovery · Workload │──▶│ BI/AI-ML │
 │ Streams/ │   │                 classifier · Cost/optimiser · Physical     │   │ Files/   │
 │  CDC     │   │                 plan · Plan explainer                      │   │  APIs    │
 │ ERP/CRM  │   ├────────────────────────────────────────────────────────────┤   │          │
 │          │   │ EXECUTION PLANE Native Rust runtime (Arrow) · DataFusion · │   │          │
 │          │   │                 External streaming engine (RisingWave) ·   │   │          │
 │          │   │                 State/checkpoints · Quality · Error/retry  │   │          │
 └──────────┘   └────────────────────────────────────────────────────────────┘   └──────────┘
                 CROSS-CUTTING: Lineage · Observability · Security · Data contracts
```

## 2. Components and status (code baseline v9)

Legend: **B** built · **P** partial · **C** contract only · **N** not started

| Plane | Component | Role | Status | Code today |
|---|---|---|---|---|
| Control | Web UI | Operator/analyst console | N | — |
| Control | REST API (Axum) | Programmatic control | N | CLI only |
| Control | Pipeline designer | Visual authoring | N | — |
| Control | Pipeline registry | Versioning, templates | P | Versioned model, in-memory registry |
| Control | Scheduler | Cron, dependencies, triggers | N | — |
| Control | Env & deploy manager | dev/test/prod promotion | N | — |
| Control | Monitoring | Run health, SLAs | P | JSONL telemetry, alert snapshots |
| Control | RBAC & policy | Authorization, tenancy | C | In-memory RBAC adapter |
| Control | Metadata & catalog | Datasets, owners, glossary | P | Fsynced local JSON catalog |
| Planning | Intent DSL | WHAT: sources, sinks, transforms, SLA | P | YAML `platform/v1` |
| Planning | AST builder | Expressions | P | No CASE, limited operators |
| Planning | Canonical IR | Engine-neutral semantics | B | Typed, validated, 13 operators declared |
| Planning | Type analysis | Inference/checking | P | Primitive types only |
| Planning | Capability discovery | Connector/executor facts | B | Versioned vocabulary |
| Planning | Workload classifier | Batch/incremental/CDC/stream/analytical | N | — |
| Planning | Cost & optimiser | Pushdown, partitioning, executor choice | P | Estimates, limits, policy |
| Planning | Physical plan | Execution graph + resources | P | Produced, **not used by runner** |
| Planning | Plan explainer | Why this plan | P | IR explain only |
| Execution | Native Rust runtime | Small/medium jobs | P | Sync, 5 operators, row maps |
| Execution | DataFusion | Joins, aggregates, columnar | C | Adapter contract |
| Execution | Streaming engine | CDC, stateful streams | C | Primitives only |
| Execution | State & checkpoints | Cursors, offsets, replay | P | Filesystem store, not wired |
| Execution | Quality engine | Rules, quarantine | P | In-memory, not wired |
| Execution | Error & retry | Bounded retries, DLQ | P | Diagnostics only |
| Cross-cutting | Lineage | Provenance | P | Operator edges in memory |
| Cross-cutting | Observability | Logs, metrics, traces | P | JSONL, redaction |
| Cross-cutting | Security | Secrets, TLS, audit | P | SecretValue, env provider, audit JSONL, no TLS |
| Cross-cutting | Data contracts | Producer/consumer schemas | N | — |

## 3. Configuration model (ADR-0010)

Three orthogonal settings plus an optional template:

| Key | Meaning | Values |
|---|---|---|
| `profile` | Capability set and resource class | `lean` · `standard` · `analytical` · `enterprise` |
| `lifecycle` | When the pipeline runs | `one_time` · `scheduled` · `continuous` |
| `execution` | How data moves (optional; planner infers if absent) | `batch` · `incremental` · `streaming` · `hybrid` |
| `solution` | Named template that pre-fills the above | `one-time-ingestion` · `scheduled-elt` · `bi-data-product` · `cdc-realtime` · `aiml-data-product` · `data-marketplace` |

Solution templates:

| Solution | lifecycle | execution | Defaults |
|---|---|---|---|
| one-time-ingestion | one_time | batch | quality on, reconcile + archive, no scheduler |
| scheduled-elt | scheduled | incremental | cron required, retries, checkpoint |
| bi-data-product | scheduled or continuous | batch/incremental | freshness SLA, quality high, catalog publish |
| cdc-realtime | continuous | streaming | `cdc: true`, checkpoint, replay |
| aiml-data-product | scheduled | batch/hybrid | snapshot pinning, manifest, reproducibility |
| data-marketplace | continuous | batch | governance on, RBAC, catalog publish |

Example:

```yaml
apiVersion: platform/v2
kind: Pipeline
metadata: { name: orders-cdc }
spec:
  solution: cdc-realtime
  profile: lean
  lifecycle: continuous
  execution: streaming
  source: { connector: postgresql, config: { url: secret://orders-db, table: orders }, cdc: true }
  sink:   { connector: postgresql, config: { url: secret://replica, table: orders }, mode: upsert, keys: [order_id] }
  state:  { checkpoint: true }
  quality: { level: high }
```

## 4. Planner: WHAT → HOW

1. Solution definition (sources, targets, transforms, volume, latency/SLA)
2. Canonical IR
3. Capability analysis (connector + executor capabilities, pushdown, partitions, state needs)
4. Workload classification (batch / incremental / CDC / streaming / analytical)
5. Optimisation and cost (pushdown, partitioning, executor selection, resources, constraint validation)
6. Physical plan (execution graph, settings, resource profile, strategy, explanation)

Rule: any unsupported function, ordering, null behaviour or state guarantee disqualifies an executor. Semantics never change silently when execution moves between engines.

## 5. Data plane format (ADR-0009)

All executors exchange **Apache Arrow `RecordBatch`** streams. Connectors read into and write from Arrow. The native runtime uses Arrow compute kernels; DataFusion consumes the same batches; Parquet/Iceberg are Arrow-native. The `arrow` crate version is pinned to the one DataFusion uses.

## 6. Transformation authoring

All forms compile to the canonical IR:

| Form | Audience | Compiles via |
|---|---|---|
| Declarative DSL (YAML/JSON) | Data engineers | DSL → AST → IR |
| SQL | SQL users | `sqlparser` → IR (never handed directly to DataFusion) |
| Visual designer | Business users | Emits the YAML DSL |
| Canonical IR | Internal | — |

IR operators: Scan, Filter, Project, Cast, Join, Lookup, Normalize, Denormalize, Aggregate, Deduplicate, Sort, Window, Sink.
Expression AST: Literal, FieldRef, Unary, Binary, FunctionCall, Case, Cast, NullPredicate.

## 7. Execution engines

| Engine | Used for | Packaging |
|---|---|---|
| Native Rust (Arrow kernels) | Lean/standard batch, simple operators | Always in the binary |
| DataFusion | Joins, aggregates, windows, large columnar work | Cargo feature `engine-datafusion` (on in standard builds) |
| RisingWave (external, ADR-0011) | Continuous CDC/streaming with stateful SQL | Separate service; adapter speaks PostgreSQL wire protocol; no new binary dependency |

## 8. Connectors

Common contract: identity, version, config schema, secret-reference fields, lifecycle, capability discovery, schema extraction, pushdown, read/write semantics, partitioning, incremental/CDC, transactions, error handling & retry, limitations, conformance evidence.

| Family | Systems | Building block |
|---|---|---|
| Relational | PostgreSQL, MySQL/MariaDB, SQL Server, Oracle, Db2, SAP HANA | `tokio-postgres`, `sqlx`, `tiberius`, ODBC (`odbc-api`) |
| Files | CSV, JSON/JSONL, Excel, Parquet, Avro, XML | `arrow-csv`, `arrow-json`, `calamine`, `parquet`, `apache-avro` |
| Object storage | S3, MinIO, ADLS/Azure Blob, GCS | `object_store` |
| APIs/apps | REST, SFTP, SaaS (long tail via Singer/Airbyte bridge) | `reqwest`, `russh-sftp` |
| Streaming | NATS JetStream, Kafka, MQTT; CDC via Postgres logical replication / Debezium | `async-nats`, `rdkafka` |
| Lakehouse/warehouse | Iceberg, Delta; Snowflake/BigQuery/Redshift | `iceberg-rust`, `deltalake`, vendor drivers |

## 9. Deployment topologies

| Topology | Shape |
|---|---|
| Lean single node | One binary/container; file or Postgres state |
| Standard | Control plane + scheduler + workers + Postgres metadata DB (Docker Compose or Helm) |
| Streaming/CDC | Standard + NATS/Kafka + external RisingWave + durable state |
| Enterprise | HA control plane behind a load balancer, worker pool on K8s, HA metadata DB, object storage, multi-tenant RBAC |

## 10. Reference pipelines (acceptance ladder)

| # | Pipeline | Proves |
|---|---|---|
| Ex1 | CSV → PostgreSQL (mapping, validation, upsert) | Lean |
| A | RDBMS/files → Parquet on object storage | One-time ingestion |
| Ex2 | SAP HANA → PostgreSQL (joins, lookups, rules, incremental) | Standard batch |
| B | Incremental ELT → warehouse | Scheduled ELT |
| D | BI data product | Freshness + quality SLAs |
| Ex3/C | Source DB → CDC → NATS → RisingWave → operational DB / lake | Continuous streaming |
| Ex4 | Many sources → Parquet → Iceberg | Lakehouse |
| E | Feature/training datasets (stops before model training) | AI/ML data products |

## 11. Architectural patterns

| Pattern | Where |
|---|---|
| Ports & adapters | Core shape: IR/planner as domain, connectors/executors as adapters |
| Event sourcing + CQRS | Control-plane run history and audit |
| Kappa | Real-time profile: durable log, replay for backfill |
| Actor model | Worker supervision (Tokio tasks), no actor framework |
| Data mesh | Positioning: the self-service platform layer for domain data products |

## 12. Out of scope

Model training, registry and inference (hand off to MLOps tools). Data marketplace until a customer asks for it.
