# ADR-0010: Lifecycle and execution mode are separate from profile

## Status
Accepted — 2026-12-04. Amends ADR-0004 (Profiles).

## Context
`spec.profile` currently carries seven values (lean, standard, analytical, cdc, realtime, aiml, enterprise) that mix two unrelated questions:

- *How much capability and resource does this pipeline need?* (lean vs analytical vs enterprise)
- *When and how does it run?* (once, on a schedule, continuously; batch vs streaming)

As a result a small, continuously running CDC replication — the most common migration workload — cannot be expressed: it is both "lean" and "cdc". The architecture blueprint also introduces solution types (one-time ingestion, scheduled ELT, BI data product, CDC/realtime, AI/ML data product, data marketplace) that are combinations of these questions.

## Decision
Pipeline configuration `platform/v2` splits the concept into three keys plus an optional template:

| Key | Values | Required |
|---|---|---|
| `profile` | `lean`, `standard`, `analytical`, `enterprise` | Yes (default `lean`) |
| `lifecycle` | `one_time`, `scheduled`, `continuous` | Yes |
| `execution` | `batch`, `incremental`, `streaming`, `hybrid` | No — the planner's workload classifier infers it; an explicit value is a constraint the planner must honour or reject |
| `solution` | named template | No — pre-fills the keys above; explicit keys override it |

Validation rules:
- `lifecycle: scheduled` requires `schedule` (cron, timezone).
- `lifecycle: one_time` with `execution: streaming` is invalid.
- `lifecycle: continuous` with `execution: batch` means polling micro-batches and requires `poll_interval`.
- `execution: incremental` or `streaming` requires a `state` block with a durable checkpoint store.

Migration `platform/v1 → v2` (automatic, with a diagnostic per rewritten field):

| v1 profile | v2 profile | lifecycle | execution |
|---|---|---|---|
| lean | lean | one_time | batch |
| standard | standard | one_time | batch |
| analytical | analytical | one_time | batch |
| cdc | lean | continuous | streaming |
| realtime | standard | continuous | streaming |
| aiml | analytical | scheduled | hybrid |
| enterprise | enterprise | one_time | batch |

## Consequences
Positive: every solution type becomes expressible; the scheduler and continuous runner key off `lifecycle` alone; capability activation keys off `profile` alone.
Negative: one more migration to maintain; documentation and examples must move to v2; v1 remains readable for two minor releases.
