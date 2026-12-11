# ADR-0013: Customer data lives in PostgreSQL behind store interfaces

## Status
Accepted — 2026-12-11 (E16-1). Extends ADR-0005 (native Rust first). Applies to the customer-data modules in `docs/CUSTOMER_MODULES_PLAN.md`.

## Context
The customer modules need a profile store, an event store, an identity graph and a search index. The pilot already runs PostgreSQL for the control plane. Targets for the reference size: 10M profiles, 1B events, profile read p95 < 50 ms, Explorer filter p95 < 2 s.

## Decision
- **Profiles and identities:** PostgreSQL tables in the control schema, keyed by `(workspace, profile_id)`; attributes in `jsonb`, validated and classified by the canonical model (`schemas/customer-v1.schema.json`), which is generated from the Rust definition and checked in a test.
- **Events:** append-only, partitioned by day in PostgreSQL, archived to Parquet through the lakehouse crate and dropped by retention policy (E16-4).
- **Identity graph:** PostgreSQL edge tables, clustered incrementally (E21).
- **Search:** PostgreSQL trigram and full-text first, behind a trait so OpenSearch can replace it (E16-8).
- **Personal data:** every attribute is classified in the model. API responses mask `pii` attributes; there is no unmasked read path until the reveal permission and its audit exist (E17-3, E17-4).
- **Isolation:** every row carries a workspace; row-level security enforces it in the database (E17-2).
- **Everything that moves data is a pipeline**, so ingestion and audience syncs keep plans, evidence and lineage.

## Consequences
Positive: one datastore to run and back up; transactional identity merges; no new infrastructure for the pilot.
Negative: no horizontal write scale and slower graph traversal than a graph database; analytics on a billion events are slower than a columnar engine.

## Revisit when
More than ~50M profiles; the 10M targets are missed in the load test; behavioural segments exceed the refresh window (then move events to a columnar store behind the same interface).

## Alternatives considered
A graph database for identities (extra operations, weak fit for the pilot); ClickHouse for events (good later, premature now); OpenSearch from day one (operational weight before Explorer needs it).
