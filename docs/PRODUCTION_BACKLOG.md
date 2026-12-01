# Production Backlog — Configurable Rust Data Platform

## Product objective

Deliver a vendor-neutral, configuration-driven data platform that reliably runs batch, incremental, CDC, streaming, analytical, lakehouse, and AI/ML data workloads. A feature is complete only when its implementation, semantics, automated tests, telemetry, documentation, compatibility assessment, and release evidence are complete.

## Delivery rules

- Pipeline configuration defines intent. Canonical IR preserves semantics. The planner selects physical execution.
- Lean builds must not take a dependency on analytical, streaming, cloud, or vendor SDKs.
- Every persisted artifact is versioned: configuration, IR, physical plan where persisted, state/checkpoints, metadata, lineage, dataset manifests, and control-plane records.
- Every production connector must pass the shared connector contract suite.
- Every executor must pass the canonical semantic conformance suite for each supported operator.
- No release moves forward with unmapped requirements, an unredacted secret, an incompatible migration, or missing recovery evidence.

## Release sequence

| Release | Outcome | Exit decision |
|---|---|---|
| R0 | Engineering baseline | Reproducible build and enforced quality gates |
| R1 | Production Lean profile | Secure, observable CSV/JSON to PostgreSQL deployments |
| R2 | Standard batch and incremental | Durable state, MySQL, quality, lineage, metadata |
| R3 | Analytical profile | Parquet, object storage, DataFusion/Polars, benchmarks |
| R4 | CDC and realtime profile | Kafka/NATS, CDC, streaming state, recovery |
| R5 | Lakehouse and AI/ML profile | Snapshot tables, reproducible datasets, schema evolution |
| R6 | Enterprise control plane | API, durable job registry, RBAC, audit, operations |
| R7 | Production certification | Security, performance, chaos, compatibility, support readiness |

---

## EPIC 0 — Engineering, repository, and supply-chain baseline

**Priority:** P0. **Target release:** R0. **Dependencies:** none.

### Backlog items

- [~] **E0-01: Normalize workspace structure.** Workspace members, applications, connectors, and extensions are normalized. Dependency-direction checks and ownership metadata remain pending.
- [~] **E0-02: Establish CI pipeline.** Formatting, clippy, workspace tests, configuration validation, and PostgreSQL end-to-end execution run in CI. SBOM, license/vulnerability scans, dependency-direction checks, and artifact upload remain pending.
- [~] **E0-03: Establish test environments.** PostgreSQL Compose environment with deterministic schema initialization is present. MySQL, Kafka, NATS, MinIO/S3-compatible storage, and OpenTelemetry profiles remain pending.
- [~] **E0-04: Create test-data governance.** `docs/TEST_DATA_GOVERNANCE.md` defines synthetic/public/derived-sanitized fixture rules, deterministic seeds, retention, and approval requirements. Automated fixture classification enforcement remains pending.
- [ ] **E0-05: Add code coverage and mutation/fuzz programs.** Enforce 95% line and 90% branch coverage for core, validation, planner, state, and native executor. Run mutation testing and fuzzing on scheduled builds.
- [~] **E0-06: Publish contribution standards.** Contribution guidance now defines definition of done, public-artifact compatibility, diagnostics/secrets rules, ADR expectations, and release/changelog rules in `docs/CONTRIBUTING.md`. A centralized error-code registry and automated compatibility check remain pending.

**Acceptance criteria:** clean checkout builds on supported OS targets; CI produces an SBOM and test evidence bundle; all tests run in disposable infrastructure; core dependency direction is automatically enforced.

## EPIC 1 — Platform contracts and compatibility

**Priority:** P0. **Target release:** R0–R1. **Dependencies:** EPIC 0.

### Backlog items

- [~] **E1-01: Complete versioned configuration schema.** Pipeline, metadata, endpoint, and specification boundaries reject unknown fields; comprehensive schemas for state, quality, security, and operational policies remain pending.
- [~] **E1-02: Implement migration registry.** Explicit `platform/v0` to `platform/v1` pipeline migration is implemented for shape-compatible documents. IR, checkpoint, metadata, manifest, control-plane migrations, and downgrade policy remain pending.
- [~] **E1-03: Stabilize diagnostics.** Stable codes, paths, severity, and remediation support are now in the shared diagnostic contract and applied to validation/execution/connector errors. Telemetry redacts common secret markers and credential-bearing URLs. Full error-code registry and complete secret-safe context audit remain pending.
- [~] **E1-04: Complete semantic type system.** Primitive null, boolean, integer, float, string, and JSON types plus schema-based expression inference are implemented. Decimal, timestamp/timezone, binary, nested types, coercion matrix, and comprehensive null semantics remain pending.
- [~] **E1-05: Complete DSL and AST.** Field references, JSON literals, equality predicates, registered functions, casts, and null predicates are implemented with typed function metadata. CASE expressions, source locations, full precedence, and operator-specific diagnostics remain pending.
- [~] **E1-06: Complete canonical IR.** IR nodes now use typed output schemas and validate duplicate IDs, input cardinality, source references, and provenance. Operator-specific schemas, typed expressions, serialization migration, and full compatibility fixtures remain pending.

**Acceptance criteria:** every public artifact round-trips; incompatible changes fail with a migration diagnostic; AST/IR golden fixtures cover all operators and expression forms; compatibility tests span supported versions.

## EPIC 2 — Lean profile runtime

**Priority:** P0. **Target release:** R1. **Dependencies:** EPIC 0–1.

### Backlog items

- [~] **E2-01: Production CSV reader.** Lean runner supports configurable ASCII delimiters, headers/headerless records, CSV quoting/escaping via the parser, unequal-row diagnostics, and duplicate-header rejection. Encoding control, malformed-row policy/quarantine, schema discovery, partitioned reads, and metrics remain pending.
- [~] **E2-02: Production JSON/JSONL reader.** Lean runner reads JSON arrays and JSONL, validates object records, supports top-level field projection and configurable size limits, and emits structured diagnostics. Schema discovery, nested projection, and malformed-record policy/quarantine remain pending.
- [~] **E2-03: Complete native operator execution.** Lean runtime implements Filter, Project, Cast, deterministic Deduplicate, and stable Sort with argument-error tests. Scan/Sink orchestration is provided by the runner; Join, Lookup, Normalize, Denormalize, Aggregate, and Window semantics remain pending.
- [~] **E2-04: Harden PostgreSQL sink.** Lean sink performs identifier validation, transactional inserts/upserts, and preflight validation of conflict keys and row-schema consistency before connecting. Schema inspection/create/alter policy, typed bindings, bulk copy, transaction sizing, retries, idempotency keys, TLS, and quarantine remain pending.
- [~] **E2-05: Build runner lifecycle.** CLI provides validate, explain, dry-run, and run commands with standardized read/validation failures. Runner produces dry-run/run reports. Plan persistence, cancellation, retries, evidence artifacts, and richer exit-code contract tests remain pending.
- [ ] **E2-06: Lean end-to-end suite.** Exercise empty input, malformed rows, nulls, type boundaries, duplicate keys, transaction failure, interruption, retry, idempotent rerun, sink mismatch, and redaction.

**Acceptance criteria:** containerized CSV/JSON to PostgreSQL workloads run safely at supported volume; tests prove rollback/retry behavior; run report includes row/byte counts, timing, retries, diagnostics, and artifact identifiers.

## EPIC 3 — Connector platform and supported connectors

**Priority:** P0 for PostgreSQL, P1 for MySQL/Parquet, P2 for extensions. **Target release:** R1–R4. **Dependencies:** EPIC 1–2.

### Backlog items

- [~] **E3-01: Publish connector SDK.** Connector SDK exposes a versioned contract shape for config schema, secret references, lifecycle, schema discovery, retries, state, telemetry, limitations, and conformance evidence alongside validated capabilities. Built-in CSV, JSON, PostgreSQL, MySQL, and Parquet declarations now provide explicit operational metadata; live runtime semantics remain pending where adapters are feature-gated.
- [~] **E3-02: Build connector contract suite.** Shared connector verification runs implementation validation, descriptor/vocabulary validation, and contract validation during registry registration; every built-in adapter has a direct shared-verification test. Per-connector infrastructure tests for lifecycle, retries, TLS/auth, state, redaction, metrics, and shutdown remain pending.
- [ ] **E3-03: Implement PostgreSQL source.** Add full/incremental reads, projection/filter pushdown, partitioning, transaction isolation choices, and source schema discovery.
- [ ] **E3-04: Implement MySQL/MariaDB runtime.** Add source/sink connectivity, typed schemas, bulk writes, upserts, incremental cursor support, secure authentication, and integration tests against MySQL.
- [ ] **E3-05: Implement Parquet runtime.** Add local and object-store I/O, schema mapping, row-group pruning, column projection, predicate pushdown limits, partition reads, and conformance fixtures.
- [ ] **E3-06: Implement object-storage adapters.** Deliver S3-compatible first, then GCS and Azure Blob behind the same contract. Include credentials, multipart behavior, retries, encryption, and observability.
- [ ] **E3-07: Implement REST and SFTP adapters.** Include pagination, rate limits, request retries, schemas, secure host validation, and resumable transfers where supported.
- [ ] **E3-08: Implement enterprise database extensions.** Add HANA, Oracle, SQL Server, and Db2 as separately versioned adapters with vendor-specific CI environments and compatibility matrices.

**Acceptance criteria:** each production connector has a runtime implementation, container/vendor integration suite, declared limitations, telemetry, security configuration, and published compatibility table.

## EPIC 4 — Capability planner and physical execution

**Priority:** P0. **Target release:** R1–R3. **Dependencies:** EPIC 1–3.

### Backlog items

- [~] **E4-01: Complete capability vocabulary.** Connector API now publishes and validates a versioned core vocabulary with parameter names and caveats for reads/writes, projection/filter pushdown, partitions, transactions, bulk writes, upserts, incremental, CDC, replay, streaming, object storage, and storage formats; extensions must be `x-` namespaced. Connector-specific evidence, value-type schemas, and planner use of every capability remain pending.
- [~] **E4-02: Implement planner pipeline.** A structured request boundary now validates canonical IR and source/sink descriptors, requires read/write capabilities, applies executor/profile rules, pushdown and partition selection, checkpoint placement, resource policy evaluation, deterministic stages, and explain evidence. IR normalization, candidate enumeration, cross-engine capability matching, and cost-based optimization remain pending.
- [~] **E4-03: Add cost and resource model.** The planner now accepts validated row/byte/selectivity/partition statistics, derives deterministic output, network, peak-memory, and startup estimates, records unknown statistics explicitly, and enforces configured row/byte/memory limits. CPU, connector/catalog statistics collection, real network topology, and cost-based candidate selection remain pending.
- [~] **E4-04: Implement plan policy controls.** Planner supports executor allowlists, partition limits, required checkpoints for incremental sources, and policy explain evidence. Regional/classification, cost, concurrency, and delivery-semantics controls remain pending.
- [~] **E4-05: Build planner conformance suite.** Public physical-plan invariants plus deterministic planning, serialization round-trip, and negative policy/statistics cases are tested. Golden plan fixtures, property tests, pushdown semantic-equivalence, and explain snapshots remain pending.

**Acceptance criteria:** planner rejects impossible or semantically unsafe plans before execution; explain output identifies selected/rejected alternatives and policy constraints; planner changes pass compatibility and semantic regression tests.

## EPIC 5 — Analytical profile

**Priority:** P1. **Target release:** R3. **Dependencies:** EPIC 3–4.

### Backlog items

- [ ] **E5-01: Integrate DataFusion adapter.** Translate physical plans to DataFusion, map errors and telemetry, enforce supported IR subset, and retain canonical provenance.
- [ ] **E5-02: Integrate Polars adapter.** Translate supported plans, map types and expressions, capture execution evidence, and define explicit unsupported cases.
- [ ] **E5-03: Executor conformance suite.** Execute shared golden datasets through Native Rust, DataFusion, and Polars. Compare row values, schema, null behavior, ordering guarantees, diagnostics, lineage, and quality evidence.
- [ ] **E5-04: Analytical benchmarks.** Measure throughput, startup time, memory, CPU, network movement, and checkpoint overhead at representative dataset sizes. Establish regression thresholds.
- [ ] **E5-05: Engine lifecycle controls.** Implement feature activation, dependency packaging, executor health checks, resource limits, cancellation, and safe fallback to the native executor.

**Acceptance criteria:** engines are optional at build/deploy time; selected engine passes the relevant conformance suite; published benchmark report shows the planner selection rationale.

## EPIC 6 — State, incremental processing, and recovery

**Priority:** P0. **Target release:** R2. **Dependencies:** EPIC 2–4.

### Backlog items

- [~] **E6-01: Persistent state-store implementations.** Lean deployments have a filesystem-backed checkpoint store that fsyncs validated versioned checkpoints and detects corruption/identity mismatch. PostgreSQL/object-store shared state, atomic replace/journaling, and managed deployment implementations remain pending.
- [~] **E6-02: State locking and concurrency.** In-memory lease manager issues monotonic fencing tokens, rejects concurrent ownership, and rejects stale releases. Durable/distributed leases, expiry/abandoned-run recovery, and operator controls remain pending.
- [~] **E6-03: Incremental semantics.** Cursor/watermark progress validation and ordered, isolated backfill definitions are implemented in the state contract. Source integration, late-data policy execution, source/sink consistency coordination, and state migrations remain pending.
- [~] **E6-04: Delivery guarantees.** Checkpoint commits and in-memory store persistence reject non-durable, empty-position, and unsupported-version source progress. End-to-end delivery guarantees, idempotency evidence, and run-evidence reporting remain pending.
- [ ] **E6-05: Recovery suite.** Inject termination before/after source read, sink durability, checkpoint write, and acknowledgement. Test corruption, missing state, replay, duplicates, and partial backfill.

**Acceptance criteria:** source progress is never committed before durable sink effect; recovery decisions are visible in evidence; persistent-state compatibility fixtures pass on supported upgrades.

## EPIC 7 — Governance, quality, lineage, metadata, and observability

**Priority:** P0. **Target release:** R2. **Dependencies:** EPIC 1–2.

### Backlog items

- [~] **E7-01: Complete quality engine.** In-memory evaluator supports required/completeness, uniqueness, equality/business assertions, numeric range, referential integrity, validated rule definitions, explicit pass/warn/fail/quarantine outcomes, and safe row-index evidence without data values. Distributions, durable row quarantine, pipeline integration, and durable evidence remain pending.
- [~] **E7-02: Implement durable metadata catalog.** Validated in-memory and versioned, fsynced local JSON catalogs support deterministic upsert/get/list of dataset identity, schema version, ownership, classification, and pipeline version, including corruption detection. Atomic replacement, multi-writer coordination, run history, quality status, retention, and migrations remain pending.
- [~] **E7-03: Complete lineage.** In-memory lineage derives stable, de-duplicated operator edges from validated canonical IR and exposes upstream/downstream queries. Dataset/column lineage, executor conformance, persistence, and exports remain pending.
- [~] **E7-04: Add audit service.** Audit event shape and validation are implemented for in-memory control-plane events and a local append-only, fsynced JSONL audit log with validated readback/corruption detection. Filesystem-backed immutability, retention, search, centralized storage, and authorization controls remain pending.
- [~] **E7-05: Implement telemetry exporters.** A validated, versioned, fsynced JSONL exporter preserves structured local telemetry and deterministic durable run summaries; events retain existing secret redaction helpers. OTLP traces, Prometheus/OTel metrics, remote exporter retries/buffering, and pipeline wiring remain pending.
- [~] **E7-06: Build dashboards and alerts.** Deterministic local operational snapshots and threshold alerts now cover per-run throughput/row volume and retry counts. Run failures, lag, checkpoint age, quality/quarantine, memory/CPU/state growth, dashboard rendering, and external notification delivery remain pending.

**Acceptance criteria:** every production run emits trace-correlated evidence; sensitive values are masked; quality/lineage results stay stable when execution engine changes; alerts have tested runbook links.

## EPIC 8 — Security and compliance

**Priority:** P0. **Target release:** R1–R7. **Dependencies:** EPIC 0–7.

### Backlog items

- [~] **E8-01: Secret-provider integration.** Core exposes opaque redacted `SecretValue`, provider contract, deterministic local memory provider, and `env` provider. File/Vault/cloud providers, configuration wiring, rotation, and full secret-artifact enforcement remain pending.
- [ ] **E8-02: Transport and identity.** Enforce TLS configuration, certificate validation, connector authentication schemes, service identities, and credential rotation behavior.
- [~] **E8-03: Authorization.** Control-plane defines pipeline/run/artifact/audit permissions, pluggable authorizer contract, deterministic RBAC adapter, and authorized registration/start methods. Deployment identity integration, resource-scoped roles, tenant isolation, and complete privileged-action coverage remain pending.
- [ ] **E8-04: Security testing.** Add static analysis, dependency/CVE/license scans, secret scanning, log-redaction tests, authorization matrices, fuzzing, and penetration-test preparation.
- [ ] **E8-05: Compliance controls.** Define data classification, retention, deletion, audit retention, encryption requirements, regional restrictions, and customer evidence packages.

**Acceptance criteria:** no secret appears in logs, diagnostics, lineage, metadata, or API responses; authorization is enforced at every control-plane action; security scans and remediation records are release artifacts.

## EPIC 9 — CDC and realtime streaming

**Priority:** P1. **Target release:** R4. **Dependencies:** EPIC 3–8.

### Backlog items

- [ ] **E9-01: Kafka and NATS/JetStream connectors.** Implement producer/consumer lifecycle, partitions, offsets, acknowledgement, ordering, retry, dead-letter policy, security, and metrics.
- [~] **E9-02: CDC adapters.** In-memory CDC replay guard accepts an initial zero position, suppresses duplicates, rejects backward positions, and supports strict contiguous-gap detection. PostgreSQL/MySQL adapters, persisted positions, transaction boundaries, snapshots, DDL/schema events, and reconnect behavior remain pending.
- [~] **E9-03: Streaming executor.** Streaming primitives support monotonic watermarks, explicit drop/process/quarantine late-event disposition, bounded backpressure validation, and capacity enforcement. Window execution, keyed state, timers, checkpointing, cancellation, and connector/runtime integration remain pending.
- [ ] **E9-04: CDC/stream delivery semantics.** Implement deduplication, idempotent apply, replay, failover, duplicate suppression, and source/sink coordination.
- [ ] **E9-05: Long-running certification.** Run replay, out-of-order, poison-event, network partition, broker restart, consumer restart, and 24-hour soak suites.

**Acceptance criteria:** supported transports recover from broker and process failures without violating declared delivery semantics; ordering and late-data policies appear in run evidence.

## EPIC 10 — Lakehouse and schema evolution

**Priority:** P1. **Target release:** R5. **Dependencies:** EPIC 3, 5–8.

### Backlog items

- [ ] **E10-01: Select and integrate initial table format.** Choose a table format through an ADR, implement catalog/table/snapshot APIs, and maintain vendor-neutral interfaces.
- [~] **E10-02: Implement snapshot commits.** In-memory table history provides parent-linked snapshots and validated manifest/schema/table identity on the new commit path. Atomic durable writes, concurrency behavior, aborted-write cleanup, retries, and rollback remain pending.
- [ ] **E10-03: Implement schema evolution.** Support additive columns, removals, renames, promotions, partition evolution, and compatibility policy with migration evidence.
- [ ] **E10-04: Add time travel and restore.** Support snapshot lookup, rollback, retention cleanup, and audit evidence.
- [ ] **E10-05: Lakehouse certification.** Test object-store failure, manifest corruption, concurrent writes, evolution matrix, snapshot isolation, and table-read equivalence.

**Acceptance criteria:** snapshot and schema operations are atomic under declared storage guarantees; time-travel and rollback are tested; all table operations produce lineage and metadata records.

## EPIC 11 — AI/ML data products

**Priority:** P2. **Target release:** R5. **Dependencies:** EPIC 5, 7, 10.

### Backlog items

- [ ] **E11-01: Data-product templates.** Publish feature and training dataset templates with source versions, transformations, schema, quality gates, lineage, and snapshot selection.
- [~] **E11-02: Reproducibility controls.** Data-product manifests validate platform version, snapshot, lineage digest, unique schema, and passed quality before publication; stable IDs support pinning. Input/IR/executor evidence, durable manifests, and compatibility/rollback workflows remain pending.
- [ ] **E11-03: Feature compatibility.** Track feature names/types/semantics, training-serving compatibility, deprecation, and rollback.
- [ ] **E11-04: ML workload certification.** Test deterministic regeneration, schema changes, snapshot pinning, data leakage controls, quality failure, and manifest rollback.

**Acceptance criteria:** a published dataset can be regenerated from its manifest; every training/feature output has a deterministic identity and complete lineage.

## EPIC 12 — Control plane and operations

**Priority:** P0. **Target release:** R6. **Dependencies:** EPIC 1–9.

### Backlog items

- [ ] **E12-01: Durable registry.** Persist pipelines, versions, jobs, runs, artifacts, plans, state references, and evidence with migrations and retention.
- [ ] **E12-02: HTTP/gRPC API.** Publish versioned API definitions for registration, validation, planning, run control, logs/evidence, artifacts, lineage, metadata, and health.
- [ ] **E12-03: Authentication and RBAC adapters.** Integrate deployment identity provider, authorization checks, audit, tenancy boundaries, and API rate limits.
- [~] **E12-04: Worker orchestration.** In-memory control plane guards start/transition/cancel/retry lifecycle actions and increments retry attempts with audit evidence. Queueing, leases, worker assignment/heartbeats, concurrency limits, durable recovery, and orchestration remain pending.
- [ ] **E12-05: Operator experience.** Provide CLI parity, API documentation, event stream, run history, explain-plan retrieval, and actionable failure diagnostics.
- [ ] **E12-06: Control-plane certification.** Test API compatibility, auth matrix, idempotency, race conditions, state transitions, cancellation, retry, audit, recovery, and persistence migrations.

**Acceptance criteria:** multiple authorized users can operate durable runs safely; CLI and API produce equivalent behavior; all state transitions and privileged actions are audited.

## EPIC 13 — Packaging, performance, and production certification

**Priority:** P0. **Target release:** R7. **Dependencies:** every preceding epic.

### Backlog items

- [~] **E13-01: Packaging.** Lean CLI has a reproducible multi-stage non-root container definition and deployment guidance. Signed/versioned images, SBOMs, release artifacts, Helm/manifests, and upgrade/rollback packages remain pending.
- [~] **E13-02: Deployment profiles.** Lean single-node deployment guidance and container boundary are documented; the Compose environment is explicitly acceptance-only. Managed batch, analytical, realtime, and enterprise reference architectures remain pending.
- [ ] **E13-03: Performance suite.** Establish representative baseline workloads, SLOs, load/stress/soak tests, memory limits, startup targets, and regression budgets.
- [ ] **E13-04: Chaos and resilience suite.** Inject source/sink/network/state/worker/broker/object-store failures. Validate alerts, runbooks, recovery, and data correctness.
- [ ] **E13-05: Upgrade certification.** Test matrix for supported Rust version, OS/container base, configuration, IR, checkpoint, connector, catalog, API, and database upgrades.
- [ ] **E13-06: Production readiness review.** Complete security review, privacy/compliance review, operational ownership, on-call model, support handbook, capacity plan, disaster recovery drill, and customer acceptance criteria.

**Acceptance criteria:** clean-environment installation passes; supported deployment profiles meet documented SLOs; chaos/recovery drills pass; release package contains all required evidence and rollback procedures.

---

## Cross-cutting test backlog

- [ ] Maintain unit coverage for all decisions and error branches.
- [ ] Add property tests for parsers, typing, planner invariants, state transitions, and checkpoint protocol.
- [ ] Add fuzz targets for YAML/JSON/DSL parsing, IR deserialization, connector configuration, and protocol boundaries.
- [ ] Maintain golden fixtures for configuration, diagnostics, AST, IR, physical plans, output datasets, lineage, quality, and telemetry.
- [ ] Run connector contract tests in every connector’s supported infrastructure.
- [ ] Run executor conformance tests for every supported operator and engine.
- [ ] Run compatibility tests for current and previous supported artifact versions.
- [ ] Run performance, security, recovery, and E2E suites on every release candidate.

## Production-release checklist

- [ ] Requirement traceability covers every SRS requirement with test and evidence links.
- [ ] All mandatory CI checks pass from a clean checkout.
- [ ] Dependency, license, SBOM, vulnerability, secret-scan, and security-review evidence is attached.
- [ ] Connector/executor support matrix and known limitations are published.
- [ ] Coverage, benchmark, load, soak, and chaos reports meet release thresholds.
- [ ] Compatibility impact and migration paths are reviewed.
- [ ] Dashboards, alerts, runbooks, ownership, incident process, and rollback procedure are exercised.
- [ ] Customer acceptance scenarios pass in the target production profile.
