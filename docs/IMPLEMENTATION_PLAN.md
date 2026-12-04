# Implementation Plan — CDP to market with a pilot client

Status: Draft for founders' review, 2026-12-04. Companion to `docs/TARGET_ARCHITECTURE.md` and ADR-0009/0010/0011.
Supersedes the release sequence in `docs/PRODUCTION_BACKLOG.md` (its epics are folded in below).

## 1. Goal

Ship **CDP 1.0 (GA) by 16 July 2027**, proven in production at one pilot client, with batch, incremental and CDC pipelines running under the evidence, lineage and recovery guarantees the architecture promises — and with everything a second client needs to onboard without the founding engineers.

Plan at a glance: **5 releases, 16 two-week sprints, 16 epics, 88 stories, 463 points** against ~540 points of capacity (86% loaded; the slack sits in R3–R4 for pilot change requests).

## 2. Planning assumptions

| Area | Assumption (change these and the plan moves) |
|---|---|
| Pilot client | Mid-market, legacy ETL estate (Kettle or similar), 20–40 batch jobs, 2–5 CDC feeds. Sources: one legacy RDBMS (Oracle/SQL Server/HANA via ODBC), MySQL or PostgreSQL, files over SFTP. Targets: PostgreSQL + Parquet on object storage. Real-time testing happens in the pilot's environment (R3). |
| Team | 5 engineers: 2 core Rust (planner, executors), 1 connectors, 1 platform/DevOps/security, 1 full-stack (API from R2, console in R4). CTO as architect/reviewer. A separate delivery lead runs the pilot workstream. |
| Sizing | 1 point ≈ 1 ideal engineer-day. ~7 points per engineer per sprint after meetings and pilot support → 35/sprint; 25/sprint in S0–S1 (setup, year-end holidays). |
| Calendar | Sprint 0 starts Monday 7 Dec 2026; 2-week sprints; GA at the end of S15 (16 Jul 2027). |
| Architecture | ADR-0009 Arrow batches, ADR-0010 lifecycle/execution split, ADR-0011 RisingWave as external engine are accepted and not revisited. |

## 3. What we are deliberately not building before GA

Opinionated cuts — each one protects the pilot timeline:

- **No visual pipeline designer.** YAML + SQL + the Kettle translator cover the pilot. The console is read-mostly.
- **No home-grown streaming engine.** Stateless CDC replication runs natively; anything stateful goes to RisingWave (ADR-0011).
- **No full orchestrator.** A small cron + dependency scheduler, plus hooks for the pilot's existing Airflow/Dagster/Control-M.
- **No hand-written joins/aggregates.** DataFusion executes them; the native runtime keeps only simple Arrow-kernel operators.
- **No long-tail SaaS connectors.** One REST source in R3; a Singer/Airbyte bridge is a post-GA option.
- **No AI/ML training, registry or inference.** The platform stops at reproducible feature/training datasets.
- **No multi-tenant SaaS hosting.** 1.0 is self-hosted (Compose, Helm, air-gapped bundle).

## 4. Releases and gates

| Release | Name | Sprints | Dates | Points (load) | Exit gate |
|---|---|---|---|---|---|
| R0 | Foundations | S0–S1 | 7 Dec 2026 – 1 Jan 2027 | 41 / 50 (82%) | Repo clean, CI green, pilot inventory signed off, Arrow core started |
| R1 | Pilot Alpha | S2–S5 | 4 Jan – 26 Feb 2027 | 138 / 140 (99%) | First 5 pilot pipelines run in the client's UAT on v2 config, with reconciliation evidence |
| R2 | Pilot Production | S6–S9 | 1 Mar – 23 Apr 2027 | 132 / 140 (94%) | Pilot batch pipelines in production, scheduled, monitored, 2 weeks without Sev-1 |
| R3 | Continuous / CDC | S10–S12 | 26 Apr – 4 Jun 2027 | 86 / 105 (82%) | Pilot CDC feeds live in the client environment within the agreed lag SLO, replay drill passed |
| R4 | GA 1.0 | S13–S15 | 7 Jun – 16 Jul 2027 | 66 / 105 (63%) | 1.0 released: docs, packaging, security review, benchmark, case study, client #2 onboarding kit |

## 5. Pilot workstream (runs in parallel, owned by the delivery lead)

| Step | When | Output | Feeds |
|---|---|---|---|
| P1 Discovery and inventory | S0 | Pipeline inventory (sources, volumes, schedules, SLAs, transformations), top-15 legacy steps, CDC candidates, security constraints | Fixes the E5 connector list and E14-1 step list |
| P2 Environments and access | S0–S1 | UAT and prod access, secret store, network paths, sample data agreement | E8-2, E10-4 |
| P3 Acceptance criteria | S1 | Per-pipeline reconciliation rules, lag SLO for CDC, support hours, Sev definitions | E7-3, E11-7 |
| P4 Migration wave 1 (5 pipelines) | S4–S5 | Running in UAT with evidence and reconciliation | R1 gate |
| P5 Waves 2–3 (remaining batch) | S6–S9 | Production cut-over, legacy jobs retired | R2 gate |
| P6 CDC feeds | S10–S12 | Live CDC with lag/replay drills | R3 gate |
| P7 Hypercare and case study | S13–S15 | Metrics before/after, approved case study | E15-4 |

**Feedback loop:** every pilot defect or change request enters the backlog with a `pilot` label and is triaged weekly; R3–R4 carry ~60 points of buffer for them.

## 6. Epics

| Epic | Name | Purpose | Points | Releases |
|---|---|---|---|---|
| E0 | Engineering baseline | Make the repo shippable and the build trustworthy. | 18 | R0, R2 |
| E1 | Arrow data core (ADR-0009) | Every component exchanges Arrow RecordBatch streams. | 34 | R0, R1, R2 |
| E2 | Config v2 and lifecycle (ADR-0010) | Separate profile, lifecycle and execution; ship solution templates. | 19 | R0, R1, R2, R3 |
| E3 | Planner-driven execution | The runner executes the physical plan, never the raw spec. | 26 | R1, R2 |
| E4 | DataFusion executor | Production joins, aggregates and windows without hand-writing them. | 34 | R1, R3 |
| E5 | Connector pack 1 (pilot) | The connectors the pilot needs; final list fixed in S0 discovery. | 54 | R1, R2, R3 |
| E6 | State, incremental and recovery | Never lose or duplicate data on rerun. | 23 | R1, R2 |
| E7 | Run evidence and governance | Every run proves what it did. This is the differentiator. | 33 | R1, R2 |
| E8 | Security | Safe to run inside a client's network. | 27 | R1, R2, R4 |
| E9 | Control plane and orchestration | Run many pipelines safely without a person at the CLI. | 37 | R2, R3 |
| E10 | Observability and operations | The pilot's ops team can run it without us. | 20 | R2, R4 |
| E11 | Continuous and streaming (ADR-0011) | CDC and streaming, tested live with the pilot. | 52 | R3 |
| E12 | Lakehouse and data products | Governed outputs for analytics and ML. | 18 | R2, R4 |
| E13 | Web console (read-mostly) | See and operate runs; authoring stays in YAML until after GA. | 21 | R4 |
| E14 | Migration accelerators | Turn legacy ETL into CDP pipelines quickly. | 23 | R2, R3 |
| E15 | Product readiness and launch | Everything a second client needs. | 24 | R4 |

## 7. Backlog by epic

Priority: everything in R0–R2 is P0 for the pilot; R3 is P0 for CDC sign-off; R4 is P0 for GA except where marked post-GA.

### E0 — Engineering baseline

Make the repo shippable and the build trustworthy.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E0-1 | Move Chennai blueprint, restyle script, tmp/ and 14_Reference_Implementation out of the repo; stop committing generated .docx/.pdf | 1 | R0 | Repo contains only product code, docs source and ADRs |
| E0-2 | Stable toolchain channel, fix clippy, add cargo-deny (licences, advisories) and CycloneDX SBOM to CI | 3 | R0 | CI green on clean checkout; SBOM artifact per build |
| E0-3 | Consolidate 30 crates into ~12 aligned to the target architecture | 5 | R0 | Workspace builds; dependency-direction check in CI |
| E0-4 | Integration test infra: Compose + testcontainers for PostgreSQL, MySQL, SQL Server, MinIO, NATS | 5 | R0 | `cargo test --features it` runs all connector suites in CI |
| E0-5 | Replace archived serde_yaml with a maintained parser | 1 | R0 | Same golden configs parse identically |
| E0-6 | Release pipeline: semver tags, signed multi-arch images, changelog | 3 | R2 | Tag produces signed image + release notes |

### E1 — Arrow data core (ADR-0009)

Every component exchanges Arrow RecordBatch streams.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E1-1 | IR semantic type ↔ Arrow type mapping incl. decimal, timestamp-tz, date, binary, nested; golden tests | 5 | R0 | Mapping table + round-trip tests for every type |
| E1-2 | Async BatchStream abstraction in executor-api; Tokio runtime in runner | 5 | R0 | All executors implement the trait; runner is async |
| E1-3 | Native operators on Arrow kernels: Filter, Project, Cast, Sort, Deduplicate | 8 | R0 | Existing operator tests ported and passing on batches |
| E1-4 | Expression evaluation on batches incl. CASE and the function registry (string, date, numeric) | 8 | R1 | Function registry ≥ 40 functions with null-semantics tests |
| E1-5 | CSV/JSON readers on arrow-csv/arrow-json: schema inference, malformed-row policy (fail/skip/quarantine) | 5 | R1 | 1M-row CSV loads in bounded memory |
| E1-6 | Memory policy per profile: batch size, in-flight batches, backpressure | 3 | R2 | Peak RSS stays under profile limit in a 10M-row test |

### E2 — Config v2 and lifecycle (ADR-0010)

Separate profile, lifecycle and execution; ship solution templates.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E2-1 | platform/v2 schema: profile, lifecycle, execution, schedule, poll_interval, state; validation matrix | 5 | R0 | Every invalid combination in ADR-0010 rejected with a stable diagnostic code |
| E2-2 | v1 → v2 migrator and `pipeline migrate` command | 3 | R1 | All v1 examples migrate; diagnostics list each rewritten field |
| E2-3 | Six solution templates; `pipeline init --solution <name>` | 3 | R2 | Each template validates and dry-runs |
| E2-4 | `secret://` references everywhere; reject inline credentials outside dev | 3 | R0 | Sample configs contain no plaintext secrets |
| E2-5 | JSON Schema export for editor autocomplete | 2 | R2 | VS Code validates a v2 file |
| E2-6 | Run parameters and templating (dates, watermarks, env) | 3 | R3 | Backfill by date range without editing YAML |

### E3 — Planner-driven execution

The runner executes the physical plan, never the raw spec.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E3-1 | Runner path YAML → AST → IR → planner → physical plan → executor; delete direct spec execution | 8 | R1 | No code path executes `pipeline.spec` directly |
| E3-2 | Workload classifier from lifecycle, execution and source capabilities | 3 | R2 | Classification recorded in explain output |
| E3-3 | Executor selection (native vs DataFusion vs RisingWave) by operator coverage; rejection diagnostics | 5 | R1 | Unsupported plans fail before any data moves |
| E3-4 | Projection and filter pushdown to SQL sources with equivalence tests | 5 | R2 | Pushed and non-pushed plans return identical results |
| E3-5 | `pipeline explain`: physical plan, chosen/rejected executors, policy evidence (text + JSON) | 3 | R1 | Explain output in every run evidence bundle |
| E3-6 | Persist plan + hash per run | 2 | R2 | Run evidence links to exact plan |

### E4 — DataFusion executor

Production joins, aggregates and windows without hand-writing them.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E4-1 | IR → DataFusion LogicalPlan: Join, Lookup, Aggregate, Window, Normalize, Denormalize | 13 | R1 | All IR operators executable; golden outputs match |
| E4-2 | Table providers bridging CDP connectors into DataFusion | 5 | R1 | DataFusion reads pilot sources with pushdown |
| E4-3 | Executor conformance suite: native vs DataFusion on golden datasets (nulls, order, types) | 8 | R1 | Suite in CI; zero unexplained differences |
| E4-4 | SQL authoring: `sql:` transforms compiled via sqlparser → IR (SELECT, JOIN, GROUP BY, CASE) | 8 | R3 | SQL and YAML versions of a pipeline produce the same IR |

### E5 — Connector pack 1 (pilot)

The connectors the pilot needs; final list fixed in S0 discovery.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E5-1 | PostgreSQL source (full, incremental, partitioned) + sink via binary COPY, upsert via staging, TLS | 8 | R1 | 10M rows load ≥ 5× faster than current row inserts |
| E5-2 | MySQL/MariaDB source and sink | 5 | R1 | Contract suite passes against MySQL 8 |
| E5-3 | SQL Server source and sink | 5 | R1 | Contract suite passes against SQL Server 2022 |
| E5-4 | ODBC source for Oracle, Db2, SAP HANA with per-vendor type maps | 8 | R1 | Pilot's legacy DB read with exact decimals and timestamps |
| E5-5 | Files: Excel, Parquet read/write, fixed-width; globbing; archive-after-load | 5 | R1 | Pilot file feeds load and archive |
| E5-6 | Object storage via object_store (S3/MinIO, ADLS, GCS) for all file connectors | 5 | R2 | Same pipeline runs on local disk and MinIO |
| E5-7 | SFTP source/sink with host-key verification and resume | 5 | R2 | Interrupted 2 GB transfer resumes |
| E5-8 | Connector contract suite per connector in CI | 5 | R1 | Every shipped connector has a passing suite + limitations page |
| E5-9 | REST API source: pagination, OAuth2/API key, rate limits | 8 | R3 | Pilot SaaS feed ingested incrementally |

### E6 — State, incremental and recovery

Never lose or duplicate data on rerun.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E6-1 | PostgreSQL state store (checkpoints, leases with fencing tokens); filesystem store for Lean | 5 | R1 | Two runners cannot own the same pipeline |
| E6-2 | Incremental cursors/watermarks end to end; commit only after durable sink effect | 5 | R1 | Kill-after-sink test shows no data loss |
| E6-3 | Idempotent sinks: keyed upsert and staging-swap | 5 | R1 | Rerunning a completed run changes nothing |
| E6-4 | Recovery suite: kill at every phase; verify no loss/duplication | 5 | R2 | Suite runs nightly |
| E6-5 | Backfill command with ranges, isolated from the live cursor | 3 | R2 | Backfill does not move the live watermark |

### E7 — Run evidence and governance

Every run proves what it did. This is the differentiator.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E7-1 | Run evidence bundle v1 (JSON + HTML): counts, timings, plan hash, quality, checkpoint, diagnostics | 5 | R1 | Bundle produced for every run; HTML readable by the client |
| E7-2 | Quality rules as plan operators: warn/fail/quarantine; quarantine table or file | 8 | R1 | Bad rows land in quarantine with reason codes |
| E7-3 | Reconciliation operator: source vs target counts, sums and hashes by key range | 5 | R1 | Migration sign-off report generated automatically |
| E7-4 | Dataset and column lineage from the IR; OpenLineage events | 5 | R2 | Lineage visible in Marquez or the pilot's catalog |
| E7-5 | Metadata catalog in PostgreSQL: datasets, schemas, owners, classification, run history | 5 | R2 | Catalog queryable via API |
| E7-6 | Schema drift detection with policy (fail / additive evolve) | 5 | R2 | New source column handled per policy, recorded in evidence |

### E8 — Security

Safe to run inside a client's network.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E8-1 | TLS with certificate validation for every network connector | 3 | R1 | No `NoTls` code path in release builds |
| E8-2 | Secret providers: env, file, Vault, one cloud secret manager (per pilot) | 5 | R1 | Pilot secrets never appear in config files |
| E8-3 | Redaction audit across logs, evidence and errors | 3 | R1 | Automated test greps all outputs for seeded secrets |
| E8-4 | RBAC on the API (admin, engineer, operator, viewer) with OIDC login | 8 | R2 | Authorization matrix tests for every endpoint |
| E8-5 | Append-only audit log in PostgreSQL | 3 | R2 | Every privileged action audited |
| E8-6 | Security review, pen-test preparation, DPDP data-handling notes | 5 | R4 | Findings triaged; no open high-severity items |

### E9 — Control plane and orchestration

Run many pipelines safely without a person at the CLI.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E9-1 | Durable registry in PostgreSQL: pipelines, versions, runs, artifacts; migrations | 8 | R2 | Survives restart; schema migrations tested |
| E9-2 | Axum REST API with OpenAPI: register, validate, plan, run, cancel, runs, evidence | 8 | R2 | CLI and API give identical results |
| E9-3 | Worker queue on PostgreSQL (SKIP LOCKED): leases, heartbeats, retries, concurrency limits | 8 | R2 | Worker crash → job resumes on another worker |
| E9-4 | Scheduler: cron + timezone, pipeline dependencies, misfire policy | 5 | R2 | Pilot's nightly chain runs unattended |
| E9-5 | External orchestrator hooks: Airflow operator, Dagster resource, stable exit codes | 3 | R2 | Pilot's existing scheduler can trigger runs |
| E9-6 | Environment promotion dev → test → prod with config overlays | 5 | R3 | Same pipeline version promoted without edits |

### E10 — Observability and operations

The pilot's ops team can run it without us.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E10-1 | tracing + OpenTelemetry traces with run/stage/operator correlation ids | 3 | R2 | One trace per run in the pilot's collector |
| E10-2 | Prometheus metrics: rows, bytes, duration, failures, lag, checkpoint age | 3 | R2 | Metrics scraped in pilot |
| E10-3 | Alert rules and a Grafana dashboard pack | 3 | R2 | Alerts link to runbooks |
| E10-4 | Deployment: Compose (Lean/Standard), Helm chart, air-gapped bundle | 5 | R2 | Clean install in pilot env < 1 hour |
| E10-5 | Runbooks: failure, replay, backfill, upgrade, rollback; pilot on-call guide | 3 | R2 | Ops team runs a drill unaided |
| E10-6 | Upgrade and rollback tests across versions | 3 | R4 | N-1 → N upgrade and rollback pass |

### E11 — Continuous and streaming (ADR-0011)

CDC and streaming, tested live with the pilot.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E11-1 | Continuous lifecycle runner: long-running workers, graceful shutdown, polling micro-batch mode | 5 | R3 | Runs 7 days without leak or restart |
| E11-2 | Native PostgreSQL CDC via logical replication (pgoutput) | 8 | R3 | Inserts/updates/deletes replicated with ordered commits |
| E11-3 | Debezium ingestion (MySQL, SQL Server, Oracle) via NATS JetStream or Kafka | 8 | R3 | Pilot's non-Postgres source captured |
| E11-4 | NATS JetStream and Kafka source/sink connectors | 8 | R3 | Contract suites pass; offsets checkpointed |
| E11-5 | executor-risingwave: IR → RisingWave DDL; deploy, update, pause, drop; status polling | 13 | R3 | Stateful join/aggregate stream runs in RisingWave from a CDP pipeline |
| E11-6 | Streaming conformance golden tests (native vs RisingWave) | 5 | R3 | Same results on bounded replays |
| E11-7 | Pilot CDC validation in client environment: lag SLO, replay and failover drills | 5 | R3 | Signed off by the pilot's data owner |

### E12 — Lakehouse and data products

Governed outputs for analytics and ML.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E12-1 | Partitioned Parquet sink: file sizing, atomic commit manifest | 5 | R2 | No partial files visible to readers |
| E12-2 | Iceberg sink via iceberg-rust with REST catalog; additive schema evolution | 8 | R4 | Tables readable by Trino/Spark/DuckDB |
| E12-3 | Data-product manifests: versioned datasets, snapshot pinning, quality gate | 5 | R4 | Dataset regenerates identically from its manifest |

### E13 — Web console (read-mostly)

See and operate runs; authoring stays in YAML until after GA.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E13-1 | Runs list and detail with evidence viewer and logs | 8 | R4 | Operator diagnoses a failed run without CLI |
| E13-2 | Pipeline catalog: versions, explain-plan view, lineage graph | 8 | R4 | Lineage and plan browsable |
| E13-3 | Trigger, cancel and backfill actions under RBAC | 5 | R4 | Actions audited |

### E14 — Migration accelerators

Turn legacy ETL into CDP pipelines quickly.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E14-1 | Kettle .ktr/.kjb → CDP YAML for the 15 most common steps; unsupported-step report | 13 | R2 | ≥ 60% of the pilot's jobs convert without manual edits |
| E14-2 | Mapping spreadsheet (.xlsx) → YAML generator | 5 | R3 | Analyst-maintained mappings become pipelines |
| E14-3 | Migration assessment report: inventory and complexity scoring | 5 | R3 | Report produced for the pilot estate |

### E15 — Product readiness and launch

Everything a second client needs.

| ID | Story | Pts | Release | Acceptance |
|---|---|---|---|---|
| E15-1 | Docs site: 5-minute quickstart, concepts, generated config reference, connector matrix, ops guide | 8 | R4 | New engineer runs a pipeline from docs alone |
| E15-2 | Editions, licence model, versioning and support policy (decision + docs) | 3 | R4 | Published on the docs site |
| E15-3 | Public benchmark: 1M and 10M rows vs Sling and faucet-stream | 3 | R4 | Reproducible scripts in repo |
| E15-4 | Pilot case study with before/after metrics | 2 | R4 | Approved by the client |
| E15-5 | Client #2 onboarding kit: install checklist, SOW technical annex, training deck | 3 | R4 | Dry-run onboarding done internally |
| E15-6 | Demo environment with sample pipelines | 5 | R4 | Public demo resets nightly |

## 8. Sprint plan

| Sprint | Dates | Engineering focus | Points | Pilot |
|---|---|---|---|---|
| S0 | 7–18 Dec 2026 | Repo clean-up, CI, crate consolidation, test infra, Arrow type mapping (E0-1..5, E1-1) | 20 | P1 discovery |
| S1 | 21 Dec – 1 Jan | Async BatchStream, Arrow operators, v2 schema, secret refs (E1-2/3, E2-1/4) | 21 | P2 environments, P3 criteria |
| S2 | 4–15 Jan 2027 | Planner-driven runner, expressions, CSV/JSON on Arrow, v1→v2 migrator, state store, DataFusion table providers (E3-1, E1-4/5, E2-2, E6-1, E4-2) | 34 | Wave-1 mappings |
| S3 | 18–29 Jan | IR → DataFusion translator, PostgreSQL COPY, incremental cursors, idempotent sinks, TLS (E4-1, E5-1, E6-2/3, E8-1) | 34 | Wave-1 build |
| S4 | 1–12 Feb | Pilot DB and file connectors, quality operators, redaction audit (E5-2/3/4/5, E7-2, E8-3) | 34 | Wave-1 UAT starts |
| S5 | 15–26 Feb | Evidence bundle, reconciliation, secret providers, conformance and contract suites, executor selection, explain (E7-1/3, E8-2, E4-3, E5-8, E3-3/5) | 36 | **R1 gate: 5 pipelines in UAT** |
| S6 | 1–12 Mar | Registry, API, worker queue; release pipeline, schema export, workload classifier, plan persistence (E9-1/2/3, E0-6, E2-5, E3-2/6) | 34 | Wave 2 |
| S7 | 15–26 Mar | Kettle translator, scheduler, orchestrator hooks, RBAC/OIDC, audit, solution templates (E14-1, E9-4/5, E8-4/5, E2-3) | 35 | Wave 2 |
| S8 | 29 Mar – 9 Apr | OTel, metrics, alerts, Helm/air-gapped, runbooks; object storage, SFTP, Parquet sink, memory policy (E10-1..5, E5-6/7, E12-1, E1-6) | 35 | Prod cut-over prep |
| S9 | 12–23 Apr | Lineage, catalog, drift, recovery suite, backfill, pushdown (E7-4/5/6, E6-4/5, E3-4) | 28 | **R2 gate: batch in production** |
| S10 | 26 Apr – 7 May | Continuous runner, PostgreSQL CDC, NATS/Kafka; run parameters, assessment report (E11-1/2/4, E2-6, E14-3) | 29 | CDC environment |
| S11 | 10–21 May | Debezium path, RisingWave adapter, SQL authoring (E11-3/5, E4-4) | 29 | CDC in UAT |
| S12 | 24 May – 4 Jun | Streaming conformance, pilot CDC drills; REST source, env promotion, mapping generator (E11-6/7, E5-9, E9-6, E14-2) | 28 | **R3 gate: CDC live** |
| S13 | 7–18 Jun | Console runs/evidence, Iceberg sink, docs site (E13-1, E12-2, E15-1) | 24 | Hypercare |
| S14 | 21 Jun – 2 Jul | Console catalog/lineage/actions, data-product manifests, security review, upgrade tests (E13-2/3, E12-3, E8-6, E10-6) | 26 | Case-study metrics |
| S15 | 5–16 Jul | Benchmark, packaging/licence, onboarding kit, demo env, release hardening (E15-2..6) | 16 | **R4 gate: GA 1.0** |

## 9. Definition of done (every story)

- Code reviewed, `cargo fmt`, `clippy -D warnings`, tests green in CI on a clean checkout.
- New behaviour has unit tests; connectors pass the contract suite; operators pass the conformance suite.
- Diagnostics have stable codes; no secrets in logs, evidence or errors (redaction test).
- Persisted artifacts are versioned; breaking changes ship with a migration and fixture.
- Docs page or reference entry updated; ADR written if architecture changed.
- For pilot-facing stories: demonstrated on pilot UAT data or a sanitized copy.

## 10. Risks and mitigations

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Arrow rewrite (E1) overruns and starves R1 | Medium | High | Start in S1; keep native operators minimal and push everything else to DataFusion; weekly burn-down check, cut E1-4 functions to the pilot's list if late |
| Pilot's legacy DB is awkward over ODBC (types, drivers, performance) | Medium | High | Driver/type spike in S0 against a pilot sample; fall back to bulk export files + file connector |
| Kettle translator coverage too low | Medium | Medium | Measure on real pilot jobs in S7; target 60%; manual mapping via spreadsheet generator as backup |
| RisingWave operational burden at the pilot | Medium | Medium | Use native stateless CDC where possible; offer RisingWave as managed-by-us; ADR-0011 keeps it optional |
| Scope creep from pilot requests | High | Medium | Weekly triage; ~60 points buffer in R3–R4; change requests beyond buffer move post-GA |
| Key-person dependency on Rust engineers | Medium | High | Pairing on planner/executor, ADRs, recorded design sessions; hire a 6th engineer if R1 burn-down < 85% by S4 |
| Security finding blocks production | Low | High | TLS/secrets/redaction in R1; RBAC/audit in R2; external review in R4 |

## 11. Success metrics

| Metric | Target at GA |
|---|---|
| Pilot pipelines in production | 100% of agreed batch scope; agreed CDC feeds |
| Reconciliation | 100% of migrated pipelines signed off with automated reports |
| Reliability | ≥ 99% successful scheduled runs over the last 30 days; zero data-loss incidents |
| CDC | Lag within pilot SLO for 95% of the time; replay drill passed |
| Performance | Published benchmark; 10M-row PostgreSQL load in bounded memory |
| Delivery speed | New pipeline from YAML/translator to UAT in ≤ 1 day (median) |
| Onboarding | Client #2 installs from docs in < 1 day without founder help |

## 12. Decisions needed from the founders

1. Confirm the pilot's actual source/target systems (fixes E5 and the ODBC/Debezium scope) — needed by end of S0.
2. Licence and editions: Apache-2.0 Lean runtime with commercial Standard/Enterprise, or fully open with paid support (E15-2) — needed by S12.
3. Who operates RisingWave at the pilot: the client or us (ADR-0011) — needed by S9.
4. Hiring: approve a 6th engineer if the R1 gate slips.

## 13. Decisions log

| Date | Decision | Owner |
|---|---|---|
| 4 Dec 2026 | R1 staffing: keep 5 engineers and the minimal native runtime (DataFusion runs everything else). Hire a 6th engineer if R1 burn-down is under 85% at the S4 review (12 Feb 2027). Don't cut evidence or reconciliation to recover time. | Founders |
| 4 Dec 2026 | Pilot discovery runs in S0 (7–18 Dec). Its inventory confirms source/target systems and the legacy tool, and fixes E5 and E14-1. | Delivery lead |
| 4 Dec 2026 | Scope cuts accepted: no visual designer, full scheduler, home-grown streaming engine or hosted SaaS before GA. The pilot contract must not promise them. | Founders |

---
Generated from `docs/plan/backlog.py` by `python docs/plan/render.py`; edit the data there and re-render to keep totals consistent.
