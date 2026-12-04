# ADR-0011: RisingWave runs as an external streaming engine behind an executor adapter

## Status
Accepted — 2026-12-04. Extends ADR-0006 (Optional analytical engines).

## Context
The architecture visuals name RisingWave as the streaming runtime for CDC and real-time profiles. RisingWave is a distributed streaming database (meta, compute, compactor and frontend nodes, with state on object storage). Embedding it is not possible in practice, and making it a build dependency would break ADR-0005 (native Rust first) and the Lean promise of a small single binary.

RisingWave speaks the PostgreSQL wire protocol and is driven with SQL: `CREATE SOURCE`, `CREATE MATERIALIZED VIEW`, `CREATE SINK`.

## Decision
- RisingWave is an **external engine**, deployed and operated separately (by us or the client), like a database.
- A new crate `executor-risingwave` implements `executor-api`. It:
  1. receives the physical plan for the streaming subset of the IR (Scan from CDC/stream source, Filter, Project, Cast, Join, Aggregate, Window, Sink);
  2. compiles it to RisingWave SQL DDL, named deterministically from pipeline id + version;
  3. applies it over pgwire using the `tokio-postgres` client already used by the PostgreSQL connector — no new heavyweight dependency;
  4. reports status, lag and throughput by polling RisingWave system catalogs, and maps errors into platform diagnostics;
  5. supports deploy, update (blue/green by version suffix), pause and drop.
- The executor declares capabilities (supported functions, window types, delivery guarantees). The planner selects it only for `lifecycle: continuous` + `execution: streaming` plans whose operators it supports; otherwise it rejects the plan with a diagnostic.
- RisingWave owns streaming state and checkpoints. CDP records the deployed DDL, source offsets reported by RisingWave, and run evidence in its own catalog, so lineage and audit stay engine-independent.
- Simple continuous pipelines without stateful operators (e.g. CDC replication with mapping) run in the native runtime and do not need RisingWave.

## Consequences
Positive: Lean builds stay small; streaming gets a mature engine without us writing one; the adapter is mostly SQL generation.
Negative: clients needing stateful streaming must run RisingWave (operational cost; documented in the Streaming/CDC deployment profile). Semantic conformance between native, DataFusion and RisingWave execution needs a dedicated golden test suite. RisingWave version compatibility must be tracked per release.

## Alternatives considered
- Build a native streaming executor: months of work on state, timers and exactly-once. Deferred.
- Arroyo (Rust): similar external-cluster model, smaller SQL surface; may be added later behind the same executor API.
