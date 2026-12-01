# Master Development Prompt — Configurable Rust Data Platform

## Mission
Build a production-grade, vendor-neutral, configuration-driven Rust data platform for batch, incremental, CDC, streaming, analytical and AI/ML workloads.

## Architectural law
**Pipeline definition describes WHAT. The planner decides HOW.**

## Non-negotiable rules
1. Keep the core narrow.
2. Compile all authoring forms into canonical semantics and IR.
3. Select execution from capabilities, workload signals, resource policy and deployment profile.
4. Activate optional engines only when required.
5. Keep connector-specific behavior at connector boundaries.
6. Preserve semantic equivalence across executors.
7. Treat state, lineage, quality, metadata, security and observability as first-class.
8. No customer engagement, migration project, ETL product, cloud provider or database vendor is a foundation dependency.
9. Prefer correctness and explainability before optimization.

## Required core
platform-core, pipeline-model, transformation-dsl, transformation-ast, transformation-ir, connector-api, connector-registry, planner, executor-api, executor-rust, validation, lineage, checkpoint and observability.

## Optional extensions
Enterprise connectors; object storage; REST/SFTP; NATS/Kafka; DataFusion; Polars; streaming; lakehouse.

## Operators
Scan, Filter, Project, Cast, Join, Lookup, Normalize, Denormalize, Aggregate, Deduplicate, Sort, Window, Sink.

## Profiles
Lean, Standard, Analytical, CDC, Realtime, AI/ML, Enterprise.

## First complete vertical slice
CSV → PostgreSQL with schema validation, mapping, filtering, structured logging, deterministic tests, state interfaces and planner-generated physical plan.

## Completion rule
A feature is complete only when implementation, semantics, tests, telemetry, documentation, compatibility assessment and acceptance evidence are present.
