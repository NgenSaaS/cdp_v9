# ADR-0012: The DataFusion executor shares the row-level operators

## Status
Accepted (E4-1)

## Context
ADR-0006 keeps DataFusion optional. The pilot needs joins, lookups, aggregates and windows, which the native executor doesn't run. The expression language has 59 functions with defined null and type rules. Translating each one to a DataFusion expression would give two implementations that can drift apart.

## Decision
- **Relational operators run on DataFusion:** join, lookup, aggregate, window, normalize, denormalize, sort and deduplicate.
- **Row-level operators stay native:** filter, project, derive, cast and quality run on the native operators, even inside a DataFusion plan.
- **Order is defined:** every input carries an ordinal, and each operator restores a documented order. Results don't depend on DataFusion's partitioning or thread count.
- **References come through the connectors:** join and lookup references are read by the platform's connectors, with the columns a lookup needs pushed down to the source.
- **Availability:**
  - The executor is behind the `datafusion` cargo feature, so Lean builds don't carry it.
  - The Standard, Analytical and Enterprise profiles may use it. Lean may not.
  - Standard prefers the native engine and falls back to DataFusion; Analytical and Enterprise prefer DataFusion.

## Consequences
- **Positive:**
  - An expression means the same thing on both executors.
  - The conformance suite compares the two on the operators both run, and checks golden outputs for the rest.
  - Output order is repeatable, which evidence and reconciliation need.
- **Negative:**
  - A DataFusion plan spools its input and each intermediate result to disk (Arrow IPC). It works within a memory pool (`CDP_DATAFUSION_MEMORY_MB`), and sorts, aggregates and windows spill beyond it. This costs disk I/O in exchange for bounded memory. Join and lookup references stay in memory.
  - Row-level steps between relational ones move data between DataFusion and Arrow batches.
  - Native table providers with filter pushdown are left for later.
