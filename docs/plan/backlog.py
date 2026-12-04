"""Single source of truth for the CDP go-to-market backlog. Generates markdown + totals."""
import json, sys

RELEASES = [
    ("R0", "Foundations", "S0–S1", "7 Dec 2026 – 1 Jan 2027",
     "Repo clean, CI green, pilot inventory signed off, Arrow core started"),
    ("R1", "Pilot Alpha", "S2–S5", "4 Jan – 26 Feb 2027",
     "First 5 pilot pipelines run in the client's UAT on v2 config, with reconciliation evidence"),
    ("R2", "Pilot Production", "S6–S9", "1 Mar – 23 Apr 2027",
     "Pilot batch pipelines in production, scheduled, monitored, 2 weeks without Sev-1"),
    ("R3", "Continuous / CDC", "S10–S12", "26 Apr – 4 Jun 2027",
     "Pilot CDC feeds live in the client environment within the agreed lag SLO, replay drill passed"),
    ("R4", "GA 1.0", "S13–S15", "7 Jun – 16 Jul 2027",
     "1.0 released: docs, packaging, security review, benchmark, case study, client #2 onboarding kit"),
]

# (id, title, points, release, acceptance)
EPICS = [
 ("E0", "Engineering baseline", "Make the repo shippable and the build trustworthy.", [
  ("E0-1", "Move Chennai blueprint, restyle script, tmp/ and 14_Reference_Implementation out of the repo; stop committing generated .docx/.pdf", 1, "R0", "Repo contains only product code, docs source and ADRs"),
  ("E0-2", "Stable toolchain channel, fix clippy, add cargo-deny (licences, advisories) and CycloneDX SBOM to CI", 3, "R0", "CI green on clean checkout; SBOM artifact per build"),
  ("E0-3", "Consolidate 30 crates into ~12 aligned to the target architecture", 5, "R0", "Workspace builds; dependency-direction check in CI"),
  ("E0-4", "Integration test infra: Compose + testcontainers for PostgreSQL, MySQL, SQL Server, MinIO, NATS", 5, "R0", "`cargo test --features it` runs all connector suites in CI"),
  ("E0-5", "Replace archived serde_yaml with a maintained parser", 1, "R0", "Same golden configs parse identically"),
  ("E0-6", "Release pipeline: semver tags, signed multi-arch images, changelog", 3, "R2", "Tag produces signed image + release notes"),
 ]),
 ("E1", "Arrow data core (ADR-0009)", "Every component exchanges Arrow RecordBatch streams.", [
  ("E1-1", "IR semantic type ↔ Arrow type mapping incl. decimal, timestamp-tz, date, binary, nested; golden tests", 5, "R0", "Mapping table + round-trip tests for every type"),
  ("E1-2", "Async BatchStream abstraction in executor-api; Tokio runtime in runner", 5, "R0", "All executors implement the trait; runner is async"),
  ("E1-3", "Native operators on Arrow kernels: Filter, Project, Cast, Sort, Deduplicate", 8, "R0", "Existing operator tests ported and passing on batches"),
  ("E1-4", "Expression evaluation on batches incl. CASE and the function registry (string, date, numeric)", 8, "R1", "Function registry ≥ 40 functions with null-semantics tests"),
  ("E1-5", "CSV/JSON readers on arrow-csv/arrow-json: schema inference, malformed-row policy (fail/skip/quarantine)", 5, "R1", "1M-row CSV loads in bounded memory"),
  ("E1-6", "Memory policy per profile: batch size, in-flight batches, backpressure", 3, "R2", "Peak RSS stays under profile limit in a 10M-row test"),
 ]),
 ("E2", "Config v2 and lifecycle (ADR-0010)", "Separate profile, lifecycle and execution; ship solution templates.", [
  ("E2-1", "platform/v2 schema: profile, lifecycle, execution, schedule, poll_interval, state; validation matrix", 5, "R0", "Every invalid combination in ADR-0010 rejected with a stable diagnostic code"),
  ("E2-2", "v1 → v2 migrator and `pipeline migrate` command", 3, "R1", "All v1 examples migrate; diagnostics list each rewritten field"),
  ("E2-3", "Six solution templates; `pipeline init --solution <name>`", 3, "R2", "Each template validates and dry-runs"),
  ("E2-4", "`secret://` references everywhere; reject inline credentials outside dev", 3, "R0", "Sample configs contain no plaintext secrets"),
  ("E2-5", "JSON Schema export for editor autocomplete", 2, "R2", "VS Code validates a v2 file"),
  ("E2-6", "Run parameters and templating (dates, watermarks, env)", 3, "R3", "Backfill by date range without editing YAML"),
 ]),
 ("E3", "Planner-driven execution", "The runner executes the physical plan, never the raw spec.", [
  ("E3-1", "Runner path YAML → AST → IR → planner → physical plan → executor; delete direct spec execution", 8, "R1", "No code path executes `pipeline.spec` directly"),
  ("E3-2", "Workload classifier from lifecycle, execution and source capabilities", 3, "R2", "Classification recorded in explain output"),
  ("E3-3", "Executor selection (native vs DataFusion vs RisingWave) by operator coverage; rejection diagnostics", 5, "R1", "Unsupported plans fail before any data moves"),
  ("E3-4", "Projection and filter pushdown to SQL sources with equivalence tests", 5, "R2", "Pushed and non-pushed plans return identical results"),
  ("E3-5", "`pipeline explain`: physical plan, chosen/rejected executors, policy evidence (text + JSON)", 3, "R1", "Explain output in every run evidence bundle"),
  ("E3-6", "Persist plan + hash per run", 2, "R2", "Run evidence links to exact plan"),
 ]),
 ("E4", "DataFusion executor", "Production joins, aggregates and windows without hand-writing them.", [
  ("E4-1", "IR → DataFusion LogicalPlan: Join, Lookup, Aggregate, Window, Normalize, Denormalize", 13, "R1", "All IR operators executable; golden outputs match"),
  ("E4-2", "Table providers bridging CDP connectors into DataFusion", 5, "R1", "DataFusion reads pilot sources with pushdown"),
  ("E4-3", "Executor conformance suite: native vs DataFusion on golden datasets (nulls, order, types)", 8, "R1", "Suite in CI; zero unexplained differences"),
  ("E4-4", "SQL authoring: `sql:` transforms compiled via sqlparser → IR (SELECT, JOIN, GROUP BY, CASE)", 8, "R3", "SQL and YAML versions of a pipeline produce the same IR"),
 ]),
 ("E5", "Connector pack 1 (pilot)", "The connectors the pilot needs; final list fixed in S0 discovery.", [
  ("E5-1", "PostgreSQL source (full, incremental, partitioned) + sink via binary COPY, upsert via staging, TLS", 8, "R1", "10M rows load ≥ 5× faster than current row inserts"),
  ("E5-2", "MySQL/MariaDB source and sink", 5, "R1", "Contract suite passes against MySQL 8"),
  ("E5-3", "SQL Server source and sink", 5, "R1", "Contract suite passes against SQL Server 2022"),
  ("E5-4", "ODBC source for Oracle, Db2, SAP HANA with per-vendor type maps", 8, "R1", "Pilot's legacy DB read with exact decimals and timestamps"),
  ("E5-5", "Files: Excel, Parquet read/write, fixed-width; globbing; archive-after-load", 5, "R1", "Pilot file feeds load and archive"),
  ("E5-6", "Object storage via object_store (S3/MinIO, ADLS, GCS) for all file connectors", 5, "R2", "Same pipeline runs on local disk and MinIO"),
  ("E5-7", "SFTP source/sink with host-key verification and resume", 5, "R2", "Interrupted 2 GB transfer resumes"),
  ("E5-8", "Connector contract suite per connector in CI", 5, "R1", "Every shipped connector has a passing suite + limitations page"),
  ("E5-9", "REST API source: pagination, OAuth2/API key, rate limits", 8, "R3", "Pilot SaaS feed ingested incrementally"),
 ]),
 ("E6", "State, incremental and recovery", "Never lose or duplicate data on rerun.", [
  ("E6-1", "PostgreSQL state store (checkpoints, leases with fencing tokens); filesystem store for Lean", 5, "R1", "Two runners cannot own the same pipeline"),
  ("E6-2", "Incremental cursors/watermarks end to end; commit only after durable sink effect", 5, "R1", "Kill-after-sink test shows no data loss"),
  ("E6-3", "Idempotent sinks: keyed upsert and staging-swap", 5, "R1", "Rerunning a completed run changes nothing"),
  ("E6-4", "Recovery suite: kill at every phase; verify no loss/duplication", 5, "R2", "Suite runs nightly"),
  ("E6-5", "Backfill command with ranges, isolated from the live cursor", 3, "R2", "Backfill does not move the live watermark"),
 ]),
 ("E7", "Run evidence and governance", "Every run proves what it did. This is the differentiator.", [
  ("E7-1", "Run evidence bundle v1 (JSON + HTML): counts, timings, plan hash, quality, checkpoint, diagnostics", 5, "R1", "Bundle produced for every run; HTML readable by the client"),
  ("E7-2", "Quality rules as plan operators: warn/fail/quarantine; quarantine table or file", 8, "R1", "Bad rows land in quarantine with reason codes"),
  ("E7-3", "Reconciliation operator: source vs target counts, sums and hashes by key range", 5, "R1", "Migration sign-off report generated automatically"),
  ("E7-4", "Dataset and column lineage from the IR; OpenLineage events", 5, "R2", "Lineage visible in Marquez or the pilot's catalog"),
  ("E7-5", "Metadata catalog in PostgreSQL: datasets, schemas, owners, classification, run history", 5, "R2", "Catalog queryable via API"),
  ("E7-6", "Schema drift detection with policy (fail / additive evolve)", 5, "R2", "New source column handled per policy, recorded in evidence"),
 ]),
 ("E8", "Security", "Safe to run inside a client's network.", [
  ("E8-1", "TLS with certificate validation for every network connector", 3, "R1", "No `NoTls` code path in release builds"),
  ("E8-2", "Secret providers: env, file, Vault, one cloud secret manager (per pilot)", 5, "R1", "Pilot secrets never appear in config files"),
  ("E8-3", "Redaction audit across logs, evidence and errors", 3, "R1", "Automated test greps all outputs for seeded secrets"),
  ("E8-4", "RBAC on the API (admin, engineer, operator, viewer) with OIDC login", 8, "R2", "Authorization matrix tests for every endpoint"),
  ("E8-5", "Append-only audit log in PostgreSQL", 3, "R2", "Every privileged action audited"),
  ("E8-6", "Security review, pen-test preparation, DPDP data-handling notes", 5, "R4", "Findings triaged; no open high-severity items"),
 ]),
 ("E9", "Control plane and orchestration", "Run many pipelines safely without a person at the CLI.", [
  ("E9-1", "Durable registry in PostgreSQL: pipelines, versions, runs, artifacts; migrations", 8, "R2", "Survives restart; schema migrations tested"),
  ("E9-2", "Axum REST API with OpenAPI: register, validate, plan, run, cancel, runs, evidence", 8, "R2", "CLI and API give identical results"),
  ("E9-3", "Worker queue on PostgreSQL (SKIP LOCKED): leases, heartbeats, retries, concurrency limits", 8, "R2", "Worker crash → job resumes on another worker"),
  ("E9-4", "Scheduler: cron + timezone, pipeline dependencies, misfire policy", 5, "R2", "Pilot's nightly chain runs unattended"),
  ("E9-5", "External orchestrator hooks: Airflow operator, Dagster resource, stable exit codes", 3, "R2", "Pilot's existing scheduler can trigger runs"),
  ("E9-6", "Environment promotion dev → test → prod with config overlays", 5, "R3", "Same pipeline version promoted without edits"),
 ]),
 ("E10", "Observability and operations", "The pilot's ops team can run it without us.", [
  ("E10-1", "tracing + OpenTelemetry traces with run/stage/operator correlation ids", 3, "R2", "One trace per run in the pilot's collector"),
  ("E10-2", "Prometheus metrics: rows, bytes, duration, failures, lag, checkpoint age", 3, "R2", "Metrics scraped in pilot"),
  ("E10-3", "Alert rules and a Grafana dashboard pack", 3, "R2", "Alerts link to runbooks"),
  ("E10-4", "Deployment: Compose (Lean/Standard), Helm chart, air-gapped bundle", 5, "R2", "Clean install in pilot env < 1 hour"),
  ("E10-5", "Runbooks: failure, replay, backfill, upgrade, rollback; pilot on-call guide", 3, "R2", "Ops team runs a drill unaided"),
  ("E10-6", "Upgrade and rollback tests across versions", 3, "R4", "N-1 → N upgrade and rollback pass"),
 ]),
 ("E11", "Continuous and streaming (ADR-0011)", "CDC and streaming, tested live with the pilot.", [
  ("E11-1", "Continuous lifecycle runner: long-running workers, graceful shutdown, polling micro-batch mode", 5, "R3", "Runs 7 days without leak or restart"),
  ("E11-2", "Native PostgreSQL CDC via logical replication (pgoutput)", 8, "R3", "Inserts/updates/deletes replicated with ordered commits"),
  ("E11-3", "Debezium ingestion (MySQL, SQL Server, Oracle) via NATS JetStream or Kafka", 8, "R3", "Pilot's non-Postgres source captured"),
  ("E11-4", "NATS JetStream and Kafka source/sink connectors", 8, "R3", "Contract suites pass; offsets checkpointed"),
  ("E11-5", "executor-risingwave: IR → RisingWave DDL; deploy, update, pause, drop; status polling", 13, "R3", "Stateful join/aggregate stream runs in RisingWave from a CDP pipeline"),
  ("E11-6", "Streaming conformance golden tests (native vs RisingWave)", 5, "R3", "Same results on bounded replays"),
  ("E11-7", "Pilot CDC validation in client environment: lag SLO, replay and failover drills", 5, "R3", "Signed off by the pilot's data owner"),
 ]),
 ("E12", "Lakehouse and data products", "Governed outputs for analytics and ML.", [
  ("E12-1", "Partitioned Parquet sink: file sizing, atomic commit manifest", 5, "R2", "No partial files visible to readers"),
  ("E12-2", "Iceberg sink via iceberg-rust with REST catalog; additive schema evolution", 8, "R4", "Tables readable by Trino/Spark/DuckDB"),
  ("E12-3", "Data-product manifests: versioned datasets, snapshot pinning, quality gate", 5, "R4", "Dataset regenerates identically from its manifest"),
 ]),
 ("E13", "Web console (read-mostly)", "See and operate runs; authoring stays in YAML until after GA.", [
  ("E13-1", "Runs list and detail with evidence viewer and logs", 8, "R4", "Operator diagnoses a failed run without CLI"),
  ("E13-2", "Pipeline catalog: versions, explain-plan view, lineage graph", 8, "R4", "Lineage and plan browsable"),
  ("E13-3", "Trigger, cancel and backfill actions under RBAC", 5, "R4", "Actions audited"),
 ]),
 ("E14", "Migration accelerators", "Turn legacy ETL into CDP pipelines quickly.", [
  ("E14-1", "Kettle .ktr/.kjb → CDP YAML for the 15 most common steps; unsupported-step report", 13, "R2", "≥ 60% of the pilot's jobs convert without manual edits"),
  ("E14-2", "Mapping spreadsheet (.xlsx) → YAML generator", 5, "R3", "Analyst-maintained mappings become pipelines"),
  ("E14-3", "Migration assessment report: inventory and complexity scoring", 5, "R3", "Report produced for the pilot estate"),
 ]),
 ("E15", "Product readiness and launch", "Everything a second client needs.", [
  ("E15-1", "Docs site: 5-minute quickstart, concepts, generated config reference, connector matrix, ops guide", 8, "R4", "New engineer runs a pipeline from docs alone"),
  ("E15-2", "Editions, licence model, versioning and support policy (decision + docs)", 3, "R4", "Published on the docs site"),
  ("E15-3", "Public benchmark: 1M and 10M rows vs Sling and faucet-stream", 3, "R4", "Reproducible scripts in repo"),
  ("E15-4", "Pilot case study with before/after metrics", 2, "R4", "Approved by the client"),
  ("E15-5", "Client #2 onboarding kit: install checklist, SOW technical annex, training deck", 3, "R4", "Dry-run onboarding done internally"),
  ("E15-6", "Demo environment with sample pipelines", 5, "R4", "Public demo resets nightly"),
 ]),
]

def totals():
    by_rel = {r[0]: 0 for r in RELEASES}
    by_epic = {}
    for eid, name, _, items in EPICS:
        s = 0
        for _id, _t, pts, rel, _a in items:
            by_rel[rel] += pts; s += pts
        by_epic[eid] = s
    return by_rel, by_epic

if __name__ == "__main__":
    by_rel, by_epic = totals()
    print(json.dumps({"by_release": by_rel, "by_epic": by_epic, "total": sum(by_rel.values()),
                      "stories": sum(len(e[3]) for e in EPICS)}, indent=1))
