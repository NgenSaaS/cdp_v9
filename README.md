# Configurable Rust Data Platform — TRUE FULL v9

This is the corrected full deliverable package, created using the supplied source document as the terminology/framing baseline.

The source establishes that the platform is an engineering and operational contract for architecture review, implementation, testing, deployment and production support; is independent of customer engagements, migration projects and single vendors; serves heterogeneous workloads; and requires explicit configuration, validation, failure/recovery, observability, governance, testing and production-readiness behavior.

This package expands those principles into substantive multi-section documents, architecture specifications, configuration contracts, engineering roadmap, ADRs, connector/executor specifications, examples, diagrams and presentations.

**Architecture law: Pipeline definition describes WHAT. The planner decides HOW.**

## Quick start

```bash
cargo test --workspace
cargo run -p pipeline-cli -- validate configs/lean-csv-to-postgres.yaml

# The plan, the executor choice (with rejected executors) and the policy checks
cargo run -p pipeline-cli -- explain configs/lean-csv-to-postgres.yaml          # text
cargo run -p pipeline-cli -- explain --json configs/lean-csv-to-postgres.yaml   # JSON with the plan hash

# End to end against the Compose PostgreSQL
docker compose up -d --wait postgres
export CDP_SECRET_LEAN_PG_URL=postgres://platform:platform@localhost:55432/platform_test
cargo run -p pipeline-cli -- run configs/lean-csv-to-postgres.yaml

# Upgrade an older document to platform/v2
cargo run -p pipeline-cli -- migrate old-pipeline.yaml > pipeline.yaml
```

Pipelines use the `platform/v2` contract (ADR-0010): `profile` (capability set), `lifecycle` (`one_time`, `scheduled`, `continuous`) and optional `execution` (`batch`, `incremental`, `streaming`, `hybrid`), or a `solution` template that fills them in. Credentials are never written inline: `secret://<name>` reads `CDP_SECRET_<NAME>` from the environment, and `secret://<provider>/<key>` names a provider explicitly. See `docs/TARGET_ARCHITECTURE.md` and `docs/IMPLEMENTATION_PLAN.md`.

Transformations can filter, derive and project with SQL-like expressions; see `docs/reference/expressions.md`.

### File sources

`csv` and `json` sources stream Arrow record batches (ADR-0009), so memory is bounded by `batch_size` (default 8192) rather than the file size. A sort holds all rows, and deduplication keeps its seen keys.

| Option | Sources | Meaning |
| --- | --- | --- |
| `path` | both | Input file |
| `delimiter`, `has_headers` | csv | One ASCII character (default `,`); without headers, columns are `column_1..N`. CSV columns are text, so use a `cast` to type them |
| `fields`, `max_bytes` | json | Keep only these keys; refuse inputs larger than this. JSON Lines stream; a JSON array is read whole |
| `batch_size` | both | Records per batch, 1 to 1,000,000 |
| `on_malformed` | both | `fail` (default), `skip`, or `quarantine` |
| `quarantine_path` | both | Required with `quarantine`: JSON Lines of `{line, reason, raw}` for each rejected record |

Diagnostics name the line and the reason, never the record's values. In JSON, the first batch fixes the schema: a key missing later becomes NULL, and a new key fails with `PLAT-SRC-004`.

## Workspace layout

| Crate | Responsibility |
|---|---|
| `platform-core` | Identifiers, diagnostics, secrets |
| `pipeline-model` | `platform/v2` contract, migrations, validation |
| `transformation` | Expression AST, DSL, canonical IR |
| `data-batch` | Arrow version pin, type mapping, batch streams (ADR-0009) |
| `connectors` | Connector contract, registry, built-in connectors |
| `planner` | Capability-aware physical planning |
| `executor-api`, `executor-native` | Executor contract; Lean operators on Arrow |
| `state` | Checkpoints, CDC replay guards, streaming primitives |
| `governance` | Lineage, quality, metadata, observability, data products |
| `lakehouse` | Snapshot tables |
| `control-plane` | Registry, runs, audit, RBAC |
| `apps/pipeline-cli` | Runner library and the `pipeline` CLI |

`scripts/check-deps.py` enforces the allowed dependency direction in CI.
