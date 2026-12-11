# Concepts

**A pipeline document describes what; the planner decides how.** You write a `platform/v2` YAML document: a source, optional transformations, a sink. You do not say which engine runs it.

| Term | Meaning |
| --- | --- |
| Document | The YAML contract, versioned `platform/v2`. Older versions upgrade with `pipeline-cli migrate` |
| Profile | The capability set a pipeline may use: `lean`, `standard`, `analytical`, `enterprise`. A pipeline asking for more than its profile allows is refused before it reads anything |
| Lifecycle | `one_time`, `scheduled` or `continuous` |
| Solution | A template that fills in profile, lifecycle and defaults (`pipeline-cli init`) |
| Planner | Turns the document into a plan with a stable hash, classifies the workload (bulk load, incremental sync, replication, file feed, analytical, streaming) and picks an executor |
| Executor | The engine that runs the plan: the native Rust engine, or DataFusion for joins, aggregates and windows. `explain` names the executor and the ones rejected, with reasons |
| Connector | A source or sink. Each declares its capabilities, and the reference lists them |
| Run | One execution. It has an id, counts, a checkpoint when incremental, and an evidence bundle |
| Evidence | `evidence.json`, a readable `evidence.html` and the plan, written for every run: what ran, what it read and wrote, which rules passed |
| Quality rule | A check on the data (not null, unique, ranges, reconciliation) that can warn, quarantine or fail the run |
| Secret reference | `secret://...` in place of a credential. Credentials are never written in a document, and the platform rejects one that is |
| Control plane | The optional PostgreSQL-backed scheduler, workers, job queue, catalog, audit log and API. A single `run` needs none of it |

## Why it behaves the way it does

- **Fail before reading.** Validation, the profile check and the policy check run first, so a bad document costs nothing.
- **Reruns are safe.** Incremental loads checkpoint a cursor, and writes can be keyed, so a rerun after a failure does not duplicate rows.
- **Nothing sensitive leaves.** Resolved secrets are scrubbed from diagnostics, plans and evidence.
- **The output is checkable.** A run's evidence and a published data product can be verified later from their recorded hashes.
