# ADR-0009: Apache Arrow record batches as the in-memory data format

## Status
Accepted — 2026-12-04

## Context
The native executor and runner pass data as `Vec<BTreeMap<String, serde_json::Value>>`. Every row is a heap map, every value is boxed JSON, and the whole dataset is materialised before the sink runs. This blocks four things the target architecture needs:

- the optional DataFusion engine (ADR-0006), which consumes Arrow;
- Parquet, Iceberg and object-storage formats, which are Arrow-native;
- bounded memory for large loads (streaming batches instead of whole datasets);
- typed values (decimal, timestamp with timezone, binary, nested) that JSON values cannot represent exactly.

## Decision
All executors, connectors and governance components exchange data as streams of Apache Arrow `RecordBatch` values with an explicit Arrow `Schema`.

- A batch stream is `Stream<Item = Result<RecordBatch, Diagnostic>>` (async, Tokio).
- Default batch size: 8,192 rows, configurable per pipeline and bounded by the profile's memory policy.
- The canonical IR's semantic types map one-to-one to Arrow data types; the mapping table lives in the `data-batch` crate (which also re-exports the single pinned `arrow` version) and is covered by round-trip tests. `platform-core` stays free of the Arrow dependency.
- The native runtime implements operators with `arrow` compute kernels. DataFusion executes the same batches without conversion.
- The `arrow` and `parquet` crate versions are pinned to the versions the selected DataFusion release depends on, and upgraded together.
- Quality rules, lineage sampling and run statistics operate on batches; row-level evidence keeps row indexes, never values.

## Consequences
Positive:
- DataFusion, Parquet, Iceberg and `object_store` integrate without conversion layers.
- Memory is bounded by batch size, not dataset size; vectorised kernels speed up the native runtime.
- Exact types for decimals, timestamps and binary data.

Negative:
- The `executor-rust`, `pipeline-runner`, `quality` and connector crates must be rewritten around batches (Epic E1).
- The `arrow` dependency (~ a few MB) enters the Lean build. Acceptable: it replaces hand-written row handling and is required by every later profile.
- Arrow/DataFusion upgrades become a coordinated, scheduled task.

## Alternatives considered
- Keep row maps for Lean, Arrow for analytical: two data paths, two conformance suites, double the bugs. Rejected.
- Polars `DataFrame` as the exchange format: less stable Rust API, eager-oriented, weaker fit with the planner's logical plans. Rejected for the exchange format; Polars remains possible as an engine.
