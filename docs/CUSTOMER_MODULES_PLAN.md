# Customer data modules: epics and backlog

Status: Draft for founders' review, 2026-12-11. Companion to `docs/IMPLEMENTATION_PLAN.md` (R0–R4, GA 1.0 on 16 Jul 2027), `docs/TARGET_ARCHITECTURE.md` and the Zorvek design mock-ups in `mockups/zorvek`.

## 1. What is being added, and what it changes

Ten modules in two groups, shown in the console navigation:

- **Workspace:** Overview, Customer 360, Customer Explorer, Segments, Audiences.
- **Data management:** Data Sources, Data Ingestion, Data Mapping, Identity Resolution, Data Quality.

The platform today moves and checks data (pipelines, runs, evidence, lineage). These modules add what a customer data platform needs on top: a **unified customer profile**, **identity resolution**, and the screens and APIs to explore, segment and activate it. The plan has **11 new epics (E16–E26), 87 stories, 602 points**, in four releases after GA.

**This conflicts with two scope cuts in the GA plan (section 3 there) and needs a founders' decision:**

1. *"No visual pipeline designer / console is read-mostly"* — the wizard, mapping editor and segment builder are authoring screens. They write registry rows and generated pipelines, not hand-drawn pipeline graphs, but they do move the console past read-mostly.
2. *"No AI/ML training, registry or inference"* — nothing here needs it. Mapping suggestions are deterministic rules, not a model. The mock-up's AI assistant panel is **not** in this plan.

The plan is therefore scheduled **after GA** so the pilot timeline is not touched. Starting earlier means taking people from R1–R4, which have ~14% slack.

## 2. Requirements

**Functional (summary; each module's detail is its epic):**

| Module | The user can… |
|---|---|
| Overview | see platform and customer-data health, recent activity and what to set up next |
| Data Sources | register, test, pause and remove sources without exposing credentials |
| Data Ingestion | load by batch, API and stream; see lag and backlog; replay and reprocess failures |
| Data Mapping | map source fields to the customer model, preview, version and roll back |
| Identity Resolution | merge records into one person, see why, review doubtful matches, undo a merge |
| Data Quality | see scores and failing rules, inspect and reprocess failed records |
| Customer Explorer | filter millions of profiles, save searches, export under policy |
| Customer 360 | see one customer's attributes with provenance, identity graph, timeline and consent |
| Segments | define, estimate, publish and keep segments current |
| Audiences | send a segment to a destination with consent applied and a reconciliation |

**Non-functional (targets to confirm in M1; they drive the stories' acceptance criteria):**

| Area | Target |
|---|---|
| Scale | 10M unified profiles, 1B events, 50 live segments (reference size) |
| Read latency | profile point read p95 < 50 ms; Explorer filter p95 < 2 s at 10M |
| Ingestion | 5,000 events/s sustained through the collection API |
| Freshness | segment refresh hourly; event to profile < 5 minutes |
| Privacy | PII masked by default; every reveal audited; erasure across all stores |
| Isolation | workspace isolation enforced in the database, not only in the API |
| Security | credentials only as `secret://` references; same OIDC/RBAC as the rest of the platform |
| Operability | each module exposes metrics and run evidence like any pipeline |

## 3. Planning assumptions

| Area | Assumption |
|---|---|
| Start | Sprint 16 begins Monday 19 Jul 2027, the week after GA. 2-week sprints. |
| Team | The same 5 engineers (about 35 points a sprint) plus a front-end engineer and a part-time designer from M1. Without these the console stories (about 40% of points) double in length. |
| Sizing | 1 point ≈ 1 ideal engineer-day, as in the GA plan. |
| Architecture | ADR-0009 to ADR-0012 stand. New: ADR-0013 (customer data stores, accepted with the first slice of M1) and ADR-0014 (identity resolution) are the first stories of E16 and E21. |
| Hosting | Self-hosted, as in 1.0. No multi-tenant SaaS. |

## 4. High-level design

```
 Sources (DB, files, SaaS, Kafka)      Web / app SDKs
        |                                   |
        v                                   v
  [E18 Source registry] --test/discover--> [E19 Collection API]
        |                                   |
        v                                   v
  [E19 Ingestion jobs = platform/v2 pipelines]   <- existing planner, runner, evidence
        |  mapping (E20)  |  quality rules (E22)        |  quarantine / DLQ
        v                 v                              v
  +---------------------------------------------------------------+
  |  Profile store (PostgreSQL)   Event store (partitioned + Parquet)|
  |  Identity graph (PostgreSQL)  Search index (behind an interface) |
  +---------------------------------------------------------------+
        ^  identity resolution (E21) rewrites clusters incrementally
        |
  /v1/customers  /v1/segments  /v1/audiences  /v1/sources ...   (OpenAPI, RBAC, audit)
        |
  Console modules: Overview, Explorer, 360, Segments, Audiences, Sources, Mapping, Identity, Quality
        |
  [E26 Audience sync = platform/v2 pipelines] --> destinations (files, DB, Kafka, REST)
```

Principle: **everything that moves data is a pipeline**, so it inherits plans, run evidence, lineage, retries and audit. The new code is the customer model, the stores, identity resolution, the query/segment engine and the screens.

## 5. Core data model (v1, to be finalised in E16-2)

| Entity | Key fields |
|---|---|
| `profile` | `profile_id`, `workspace_id`, attributes (typed, classified), `created_at`, `updated_at`, `confidence` |
| `identity` | `identity_id`, `profile_id`, `type` (email, phone, device, crm id…), `value_normalised`, `source`, `first_seen`, `confidence` |
| `match_decision` | `decision_id`, `rule`, `score`, `outcome` (auto, review, rejected), `decided_by`, `evidence`, `reversed_by` |
| `event` | `event_id`, `workspace_id`, `profile_id`, `type`, `ts`, `properties`, `source`, `idempotency_key` |
| `consent` | `profile_id`, `purpose`, `state`, `basis`, `ts`, `source`, history rows are append-only |
| `segment` / `segment_version` / `segment_member` | definition JSON, version, status; membership with entered/exited timestamps |
| `audience` / `audience_sync` | segment version, destination, schedule; each sync links to its run |
| `source` / `mapping_version` | registry record with secret references; immutable mapping versions |

## 6. Decisions and trade-offs

| Decision | Chosen for M1–M4 | Alternative | Why / what we give up | Revisit when |
|---|---|---|---|---|
| Profile and graph store | PostgreSQL | Dedicated graph or document database | One datastore the pilot already runs; we lose graph traversal speed and horizontal write scale | > 50M profiles or p95 targets missed |
| Event store | Partitioned PostgreSQL + Parquet archive | ClickHouse or a lakehouse engine | Fewer moving parts; slower analytics on a billion events | Behavioural segments exceed refresh window |
| Search | PostgreSQL trigram/FTS behind an interface | OpenSearch from day one | Faster to ship, less operational burden; weaker fuzzy search | Explorer p95 > 2 s at 10M |
| Identity matching | Deterministic first, probabilistic second, human review | ML entity resolution | Explainable and auditable; lower recall on messy data | Review queue grows faster than it is cleared |
| Mapping suggestions | Rules over names, types, samples | LLM-based suggestions | No data leaves the platform; fewer suggestions | After GA, as an optional module |
| Segment evaluation | Scheduled batch into a membership table | Real-time evaluation | Cheap and predictable; up to an hour stale | A client needs triggered journeys |
| Segment editing | Visual builder; SQL view read-only | Free SQL editing | SQL injection and PII leakage risk avoided | Demand from analysts, then with a validated, allow-listed SQL subset |
| Workspace isolation | Row-level security in the database | API-level checks only | Stronger guarantee; more care in every query | — |

## 7. What is reused from the platform

| Existing | Used for |
|---|---|
| Connectors and secret providers | Sources, discovery, destinations |
| Planner, runner, worker queue | Ingestion and audience-sync pipelines |
| Quality operators and evidence | Quality scores and failed records |
| Lineage catalog | Per-attribute lineage on Customer 360 |
| RBAC, OIDC, audit chain | Permissions, PII reveal, approvals |
| Backfill, retries, scheduler | Replay and refresh |
| Console shell | All new screens (no new framework) |

## 8. Releases and gates

| Release | Name | Sprints | Dates | Points (load) | Exit gate |
|---|---|---|---|---|---|
| M1 | Customer data foundation | S16–S19 | 19 Jul – 10 Sep 2027 | 115 / 140 (82%) | Profile store and /v1/customers API live; sources registered and tested from the console; Overview page on real data |
| M2 | Ingest, map, resolve, check | S20–S24 | 13 Sep – 19 Nov 2027 | 164 / 175 (94%) | A client source flows through mapping and deterministic identity resolution into the profile store, with quality scores |
| M3 | Explore and understand | S25–S30 | 22 Nov 2027 – 11 Feb 2028 | 164 / 175 (94%) | Explorer and Customer 360 on 10M synthetic profiles within the latency targets; probabilistic matching with a review queue |
| M4 | Segment and activate | S31–S35 | 14 Feb – 21 Apr 2028 | 159 / 175 (91%) | Segments published, evaluated on schedule and synced to a destination with consent applied |

Done: 198 of 602 points (35 stories done, 50 partly). Total 602 points against 665 of capacity. Year-end holidays fall in M3, which is why its capacity is for six sprints. There is no pilot-change buffer in this plan; client change requests beyond ~10% push M4 out.

## 9. Epics

| Epic | Name | Purpose | Points | Releases |
|---|---|---|---|---|
| E16 | Customer data foundation | One governed model for people, identities and events that every module reads. | 56 | M1, M3, M4 |
| E17 | Workspace shell and Overview | The frame around the modules: workspaces, permissions, audit, and the landing page. | 39 | M1, M2, M3 |
| E18 | Data sources | Register, test and manage the systems customer data comes from. | 49 | M1, M2 |
| E19 | Data ingestion | Move customer data in, in batch, by API and as a stream, and see how it is going. | 54 | M1, M2, M4 |
| E20 | Data mapping | Turn each source's fields into the canonical customer model, visibly and reversibly. | 47 | M2, M3, M4 |
| E21 | Identity resolution | Decide which records are the same person, show why, and allow undoing it. | 76 | M2, M3, M4 |
| E22 | Data quality for customer data | Build on the platform's quality rules and evidence; add scores, quarantine and a console. | 52 | M1, M2, M3, M4 |
| E23 | Customer Explorer | Find any customer or group of customers, quickly and safely. | 48 | M3, M4 |
| E24 | Customer 360 | One page that explains a customer: attributes, identity, history, consent. | 68 | M3, M4 |
| E25 | Segments | Define groups of customers once, keep them current, and know how big they are. | 68 | M4 |
| E26 | Audiences | Hand a segment to another system, with consent applied, and prove what was sent. | 45 | M4 |

## 10. Backlog by epic

Priority: M1 is P0 for everything after it. Console stories need the matching API story merged first. Stories that touch customer data also need E17-2 (workspace isolation) and E16-5 (PII masking) done.

### E16 — Customer data foundation

One governed model for people, identities and events that every module reads.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E16-1 | ADR-0013 customer data architecture: profile store, event store, search, identity graph; build vs buy | 3 | M1 | ADR accepted; load-test plan agreed | done: ADR-0013 |
| E16-2 | Canonical customer model v1 (profile, identity, event, consent) as versioned JSON Schema with compatibility rules | 5 | M1 | Schema published; breaking change needs a new version | done: crates/control customers.rs; schemas/customer-v1.schema.json (generated, checked in a test) |
| E16-3 | Profile store in PostgreSQL: tables, indexes, upsert path through the existing PostgreSQL sink, migrations | 8 | M1 | 10M synthetic profiles load; point read p95 < 50 ms | done: store, upsert and paging done; at 10,000,000 synthetic profiles point read p50 1.0 ms and p95 1.4 ms through the API (release build, 2 shared vCPUs, ordinary DB role); the load was plain SQL (generate_series), not the PostgreSQL sink upsert path (that path was not part of this measurement); see docs/EXPLORER_SCALE_REPORT.md |
| E16-4 | Event store: append-only, partitioned by day, retention policy, Parquet archive through the lakehouse crate | 8 | M1 | Old partitions archived and dropped by policy | partial: customer_events partitioned by day (created on first write), idempotent append, per-customer timeline, retention by dropping day partitions, RLS; Parquet archive not yet |
| E16-5 | Field classification (PII tags) in the model; API serialisation masks by default | 5 | M1 | No endpoint returns an unmasked PII field without the reveal permission | done: pii attributes masked in every response; no reveal path yet |
| E16-6 | /v1/customers read/write service with OpenAPI, cursor pagination, ETag | 8 | M1 | Contract tests; listed in openapi.json and the route test | done: GET list/one, PUT one, POST /v1/customers/batch (partial success), ETag, cursor paging; in openapi.json and the role matrix |
| E16-7 | Synthetic customer generator (seeded, labelled as mock) for tests, demos and load tests | 3 | M1 | Same seed gives the same 10M profiles | done: control::customers::synthetic; 32k profiles/s load |
| E16-8 | Search index behind an interface: PostgreSQL trigram/FTS first, OpenSearch adapter later | 8 | M3 | Explorer queries meet the p95 target at 10M | partial: Prefix search on an indexed text attribute is an index range scan (3 ms at 3M profiles, no-match 1.4 s to 3 ms). Substring and full-text search cannot use an index under row-level security (the operators are not leakproof) and still scan (1.2 s at 3M); the OpenSearch adapter is not built and needs a decision on running one. No interface trait yet: the one backend is PostgreSQL. |
| E16-9 | Erasure primitive across profiles, events, index, exports and archives (GDPR right to erasure) | 8 | M4 | Erasure verified end to end with an audit record | partial: POST /v1/customers/{id}/erase (admin, new Erase permission; body: confirm = the id, reason of 8+ characters) removes the customer and everyone merged into it in one transaction: profile, source records and their match keys, events, consent and its history, segment and audience membership and history, rows a failed ingestion kept, rows waiting in a landing table, aliases and separations; stored export files that name them are cleared; the decision log keeps its rows but loses the ids and key fingerprints. The erasure is recorded (GET /v1/erasures, audit) under a SHA-256 of the id, never the id; the audit entry names the erasure number. Migration 32 lets the append-only logs (decision, consent history, segment history) be cleared only inside an erasure transaction; tested that they stay append-only outside it. A 360-view Erase panel (admin) confirms by id. Tested end to end for a plain customer and for a cluster built by a merge, and that another customer is untouched. Not covered, and returned with every answer: audit entries written before the erasure still name the opaque id; copies already delivered to a destination; a source that still holds the record lands it again. Not yet: no search index or archive exists to erase from (E16-8), cached segment member counts stay stale until the next evaluation, no bulk or scheduled erasure, no console list of erasures, the console panel was not browser-checked. Console: an admin-only Erasures page lists the record (hash, actor, reason, counts). Update: cached segment member counts are recomputed inside the erasure transaction (tested); the erasure list page exists. Still not built: bulk or scheduled erasure; there is no search index or archive to erase from. |

### E17 — Workspace shell and Overview

The frame around the modules: workspaces, permissions, audit, and the landing page.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E17-1 | Navigation config and route guards by permission for the new modules | 3 | M1 | Hidden and blocked for roles without access | done: console navigation filtered by role; Overview, Data Sources routes; jump palette uses the same list |
| E17-2 | Workspace model: workspace id on every customer-data row; row-level security in PostgreSQL | 8 | M1 | Cross-workspace read impossible in an isolation test | done: row-level security FORCEd on customer_profiles and data_sources; tested through a raw connection; holds only when the platform connects as an ordinary role, which Overview reports (isolation_enforced) |
| E17-3 | Customer-data permissions (pii.read, pii.reveal, segment.publish, export) added to RBAC and the OIDC role map | 5 | M1 | Permission matrix tested per role | done: permission matrix: customer write and segment.publish need engineer, pii.reveal and export need admin, a write key (collector) holds none; tested for every role in auth.rs; roles reach the OIDC claim map as before, so no new claims. The two new permissions guard routes that do not exist yet (segments E25, exports E23-5), which must use them; export of unmasked data will also need pii.reveal |
| E17-4 | Reveal-PII audit: every unmasked read recorded with actor, reason and record | 5 | M1 | Audit chain verifies; reveal without a reason is refused | done: admin-only reveal with a reason of 8+ characters; denied attempts and reveals are audited; no value in the log |
| E17-5 | Overview API: counts, health and recent activity from real tables | 5 | M1 | No hard-coded numbers; each tile links to its module | done: GET /v1/overview from real tables (profiles, sources, runs, checklist); platform-wide vs workspace counts labelled |
| E17-6 | Overview page: KPI tiles, activity feed, setup checklist | 5 | M1 | New workspace sees its checklist; numbers match the APIs | done: Overview page: KPI tiles and setup checklist. The activity feed is E17-7 |
| E17-7 | Activity feed and notifications from the audit log | 5 | M2 | Failed syncs and quality breaches appear within a minute | partial: GET /v1/activity merges audit events (changes, refusals, failures; reads and names excluded), failed ingestion syncs with their reason, and open failed records from the last 24 h per source; newest first; shown on the Overview page. Computed on request, so a failure appears at once. Not yet: no push or email notifications, no per-user read state, the audit entries are not filtered by workspace, and a quality breach is only 'records waiting', not a score threshold |
| E17-8 | Jump palette covers customers, segments and audiences (permission-aware) | 3 | M3 | A user never sees a result they cannot open | partial: The jump palette (Ctrl K, /) finds pages, pipelines, runs, segments, audiences and a customer by exact id. Lists come from the role-checked API, so a role never sees a result it cannot open. Customer lookup is exact id only (masked read, no reveal), not a free-text search. Checked by hand in headless Chrome; no CI browser test. |

### E18 — Data sources

Register, test and manage the systems customer data comes from.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E18-1 | Source registry: named source configs (type, secret references, owner) in the control database; CRUD API | 8 | M1 | No credential value stored or returned, only secret:// references | done: data_sources table (RLS), PUT/GET/DELETE /v1/sources, inline credentials refused (PLAT-SECRET-001/002), source.* audited |
| E18-2 | Connection test API: secret resolves, TLS, authentication, read permission; stable diagnostic codes | 5 | M1 | Each failure maps to one remediation message | done: POST /v1/sources/{name}/test: secrets, connect, read; stable codes PLAT-DSRC-102/103, PLAT-PG-001; PostgreSQL and file sources; other connectors answer PLAT-DSRC-100 |
| E18-3 | Schema discovery API through the connector contract, with masked samples | 8 | M1 | Works for PostgreSQL, MySQL, SQL Server, CSV/SFTP | partial: GET /v1/sources/{name}/schema for PostgreSQL; no samples yet; MySQL, SQL Server, CSV/SFTP not yet |
| E18-4 | Console: sources list with filters, status and detail drawer | 5 | M1 | Matches the approved mock-up; data from the registry | done: sources list and detail page with test and schema; filters and detail drawer not yet Filters added: the sources list has a name or owner search and connector and health filters (in the page; the list is small). The detail opens as a page, not a drawer. Checked in the CI browser test. |
| E18-5 | Console: eight-step connection wizard (type, credentials by reference, test, schema, mapping, sync, validate, review) | 13 | M2 | A new source can be created end to end without the CLI | partial: console wizard at #/connect (link on Data Sources): details, secret reference and table, then save and test in one step; refuses a missing name, an inline password or no table before sending; a failed test shows each check with its remediation and the source stays saved for a retry; checked in headless Chrome (validation messages, failing test for an unset secret, source listed as failing). PostgreSQL only; no per-connector forms for the others, no automated browser test in CI |
| E18-6 | Source health: last sync, freshness, failure reasons derived from runs | 5 | M2 | Failed run shows its reason on the source | partial: GET /v1/sources/health derives healthy, stale (24 h without data), failing, paused or never_synced from the ingestion pipeline's runs, the landed records and the last connection test; a failure shows its source (run or test) and message; console shows it on the list and source page. Tested for state precedence and never_synced/paused; a failed-run reason is not covered by an integration test |
| E18-7 | Pause, resume, disconnect with an impact preview of dependent pipelines; audited | 5 | M2 | Disconnect lists what will stop before it happens | partial: POST /v1/sources/{name}/pause and /resume (audited) stop promotion (PLAT-DSRC-002) and the schedules of dependent pipelines, resuming only what pausing stopped; GET /v1/sources/{name}/impact lists dependents (generated ingestion pipeline, or any pipeline using a secret reference of the source), their schedules and waiting jobs; console Disconnect shows that list before it deletes. Tested end to end (migration 21). Dependence is by secret reference, so a pipeline using the same database through another reference is not found; plan and the connection test are not blocked while paused |

### E19 — Data ingestion

Move customer data in, in batch, by API and as a stream, and see how it is going.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E19-1 | Ingestion jobs generated as platform/v2 pipelines from source + mapping + target (reuse planner and runner) | 8 | M1 | Every job has a plan, evidence and lineage like any pipeline | partial: plan endpoint generates a platform/v2 pipeline (source, project, landing sink); run it with the CLI. PostgreSQL sources only; not yet registered or scheduled from the API |
| E19-2 | Batch and incremental ingestion of customer sources into the profile and event stores | 5 | M1 | Rerun is idempotent; counts reconcile | done: promote validates and writes profiles, rejects with reasons, idempotent (tested). The ingestion plan takes incremental.column: the generated pipeline then reads only rows past the stored watermark (the engine keeps it with the pipeline checkpoint) and merges by profile id into a landing table made unique on profile_id (refused with the repeated ids if it already holds some). Tested through two real runs of the generated pipeline: the second reads only the new and the changed row, and promote replaces the changed profile. Without it the load stays a full reload. Deleted source rows are not seen by an incremental load; run a full load to catch them. Console: no control for it yet (API only). |
| E19-3 | Event collection API: single and batch, write keys, rate limits, idempotency keys | 13 | M2 | 5,000 events/s sustained; duplicates dropped | partial: POST /v1/events takes single or batch (up to 1,000), an event id is the idempotency key (duplicates dropped and counted), and now write keys: POST/GET/DELETE /v1/write-keys (engineer role, audited), key shown once, only its hash stored, locked to one workspace, can do nothing but send events (403 elsewhere), revoked keys stop at once; per-key token-bucket rate limit with 429 and Retry-After. Measured on a debug build, one server, local PostgreSQL, 4 Python clients sending 1,000-event batches: about 67,000 events/s for 20 s with the monitor recording every batch, batch p95 76 ms, database count equals accepted count; an event with an id must carry a ts, because a retry without one would be stamped later and stored again. Not yet: no CORS for browser use, rate limits are per server process (not shared across replicas), not measured on a release build or a remote database, no console key page, a write key cannot be limited to event types |
| E19-4 | Streaming ingestion from Kafka/NATS into the event store | 8 | M2 | Lag within SLO; replay drill passes |  |
| E19-5 | Ingestion monitor: backlog, lag, throughput, errors (metrics API and console) | 5 | M2 | Lag chart matches the metrics endpoint | partial: every collection request is recorded per minute and sender (migration 20: accepted, duplicates, invalid batches, rate-limited batches, last seen); GET /v1/ingestion/monitor?minutes=1..1440 returns totals, average and peak events per second, a zero-filled per-minute series, senders and lag since the last stored event; console page Data Ingestion draws the same series (checked in headless Chrome against real traffic: 2 batches accepted, 4 rate-limited, 1 invalid, 1 duplicate all matched the endpoint); no measurable cost (67k events/s with recording on). Not yet: collection is synchronous so there is no backlog to show and no lag for streaming (E19-4); no Prometheus export of these counters; no retention on the stats table; bars are per minute even for a 24 h window |
| E19-6 | Replay and backfill from the console with approval | 5 | M2 | Backfill reuses E9 backfill; approval recorded | partial: Backfill from the console with approval: an operator requests a range with a reason (POST /v1/backfills, audited), an administrator approves or rejects it (backfill.decide, new Approve permission), approval queues the E9 backfill run and the request keeps requester, decider and job id. A request that could never run is refused up front. The direct run API now refuses a backfill below the administrator role (it points to POST /v1/backfills); an administrator token still starts one directly (kept for automation). With CDP_REQUIRE_SECOND_APPROVER=1 the requester cannot decide their own request (off by default, so a one-person install is not stuck; tested against a real server). Not yet: replay of rejected events is not covered; no notification to approvers. |
| E19-7 | Dead-letter queue with reprocess | 5 | M2 | Poison records isolated; reprocess after a fix | done: Failed rows stay masked (decision 3), so reprocess re-reads the source: POST /v1/quality/failed/reprocess?source= (engineer, audited quality.reprocess) reads the source's open failed records again from the source by id, through the saved mapping, and runs them through the same checks as a promotion (shared code, one row path). Rows now valid land and their failed record resolves; rows still failing stay open with new reasons; rows gone from the source are counted and stay open. No raw value is kept (decision 3). PostgreSQL sources only. Console: Reprocess from source on the Data Quality page. Tested at control level and end to end through the API. |
| E19-8 | Load and soak test of the ingestion path | 5 | M4 | Report published with numbers | partial: benchmarks/ingest_load.py and docs/INGESTION_LOAD_REPORT.md: 4 threads x 200-event batches for 240 s on a debug build, 2 shared vCPUs: 8,382,800 events accepted at 34,925 events/s, p99 39 ms per request, no errors, re-send recognised as duplicates, stored rows equal accepted (9,278,800 across two passes), API peak memory 87 MB. Limits stated in the report: minutes not hours, debug build, one node, no streaming source, no read load alongside, no failover. |

### E20 — Data mapping

Turn each source's fields into the canonical customer model, visibly and reversibly.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E20-1 | Mapping model: source field to canonical attribute with transform; versioned and stored | 8 | M2 | A mapping version is immutable once used by a run | done: customer_mappings: append-only versions per source, id column plus attribute-to-column map; plan records the version used (used_at); GET/PUT mapping and versions endpoints |
| E20-2 | Mapping compiler to pipeline transformations (derive, cast, rename) with validation | 5 | M2 | Invalid mapping fails before any data moves | partial: mapping checked against the model before storing (every reason listed) and compiled by the ingestion plan; source columns are not yet checked against the source schema; derive and cast transforms beyond the typed casts not yet available |
| E20-3 | Deterministic suggestion service from names, types and sample values, with a confidence | 8 | M2 | Suggestions are labelled as suggestions; accuracy measured on the sample sets | partial: deterministic suggestions (names, types, sample values) with confidence and reasons, labelled as suggestions, no sample value returned; POST /v1/sources/{name}/mapping/suggest. Accuracy: 19 of 19 on 3 sets of my own (not independent data), so real-world accuracy is unmeasured; PostgreSQL only |
| E20-4 | Console mapping editor: link fields, transform preview on sample rows, validation errors | 13 | M2 | Preview matches what the run produces | partial: console mapping editor on the source page: link columns, fill in suggestions (labelled, with confidence and reasons), preview first rows with personal values masked using the same checks as promotion, save a version. Checked in a browser at desktop and phone widths. Not yet: drag-to-link, derive and cast transforms, transform preview beyond typing, PostgreSQL sources only |
| E20-5 | Import and export mappings as a workbook (reuse generate-from-mapping) | 3 | M2 | Round trip keeps every mapping | done: GET/PUT /v1/sources/{name}/mapping/workbook: export a version as .xlsx, import one as a new version (only if changed); round trip keeps every link (tested); refusals list every reason; documented in docs/migration/MAPPING.md. Uses rust_xlsxwriter (passes cargo deny) |
| E20-6 | Version history, diff, rollback and impact analysis | 5 | M3 | Rollback shows affected pipelines first | partial: GET .../mapping/diff?from=&to= lists attributes added, removed or pointed at another column and an id column change; GET .../mapping/impact?version= shows, before anything changes, that difference from the latest version, the version number a rollback would create and the pipeline that reads the mapping with its last success; POST .../mapping/rollback saves the old content as the next version (history kept, audited mapping.rollback; no change when the latest already matches). Tested through the API. The affected list is the one ingestion pipeline of the source: no other pipelines read a mapping yet. No console view. Console: a Mapping history panel on the source page lists versions, shows the changes between neighbours, and previews a rollback (diff plus the pipelines that read it) before saving it as a new version; checked in headless Chrome. |
| E20-7 | Custom attributes: define, type and classify | 5 | M4 | Custom field appears in Explorer and Segments | partial: A workspace can define custom attributes (PUT /v1/customers/model/attributes/{name}): x_ for open data, xp_ for personal data, so the class is in the name and masking cannot be missed. Typed text/number/bool/date, type fixed once defined, at most 50 per workspace. They can be written through the profile API and used in the explorer, saved searches, segments and exports. A source mapping can target them (checked against the workspace's own attributes; the landing table gets the column; values are typed and quarantined like built-in ones). Not yet: removing or renaming them, a console screen to define them. Console: a Data Model page lists every attribute (built in and the workspace's own, with an Indexed column), lets an engineer add one and an admin index one; checked in headless Chrome. Removal (decision 9): DELETE /v1/customers/model/attributes/{name} (audited model.attribute.remove) works only when no profile or record holds a value and no segment version, saved search, mapping, survivorship or source rule names it and it has no index; otherwise PLAT-CUST-002 lists what uses it. Rename is deliberately not offered: define a new attribute, move the data, remove the old one. |

### E21 — Identity resolution

Decide which records are the same person, show why, and allow undoing it.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E21-1 | ADR-0014 identity resolution: deterministic first, probabilistic second, graph in PostgreSQL | 3 | M2 | ADR accepted | done: 05_ADR/ADR-0014-Identity-Resolution.md, accepted by engineering; the founder decision on probabilistic matching (E21-5) stays open |
| E21-2 | Identifier normalisation: email, phone (E.164), address | 5 | M2 | Golden tests per locale | partial: crates/control normalise.rs: email, phone to E.164 and address key, with golden tests for 14 regions; anything unsure is refused, not guessed. Phone rules are a table of 14 regions, not a full numbering-plan library; not yet applied during ingestion Now applied during ingestion: a phone that can be read with certainty is stored in E.164 (unit-tested: the same number written two ways is one value); one that cannot is left as given. Still a 14-region table, not a full numbering-plan library. |
| E21-3 | Deterministic matching on exact keys; incremental clustering (union-find) with a stable profile id | 13 | M2 | Adding one record touches only its cluster | partial: records, hashed keys, incremental clusters, stable id (oldest profile survives, merged ids stay as aliases), guards (oversized key, birth-date conflict, placeholders), append-only decision log; promote?resolve=true, GET /v1/customers/{id}/identity, GET /v1/identity/stats; tested end to end. Not yet: events are not re-pointed to the survivor, resolution is chosen per promote call (not a workspace setting), no throughput measurement. A changed key never splits a cluster (that is unmerge, E21-7) Events recorded under a merged id are on the survivor's timeline, read through the alias (never rewritten, so unmerge gives each profile its own back; tested). Resolution on promote is now a workspace setting (GET and PUT /v1/identity/settings, migration 36, audited identity.settings); ?resolve= on a promote call still overrides it. Throughput still not measured. |
| E21-4 | Survivorship rules per attribute (most recent, most trusted source) | 8 | M2 | Winning source recorded for every attribute | partial: per-attribute rules (recent = default, trusted = source order with fallback to newest; nulls never win), saved per workspace via GET/PUT /v1/identity/survivorship (engineer role, audited), winning source and record kept per attribute and returned as provenance on GET /v1/customers/{id}/identity; tested with bad rules, fallback and workspace isolation. Not yet: rules apply when a profile is next resolved (no bulk recompute), no console editor, no per-attribute 'most complete' strategy Console: an Identity Resolution page shows the counts and edits the survivorship rules (checked in headless Chrome). |
| E21-5 | Probabilistic matching: scored comparisons, auto-merge and review thresholds | 13 | M3 | Precision and recall reported on a labelled set | partial: Scored matching (crates/control/src/matching.rs): Jaro-Winkler and token similarity per field, nickname table, weighted average over the fields both profiles have; different emails or phones are not evidence against (people have several); too little evidence scores 0; a different birth date caps the score at 0.4. Candidate pairs come from 6 blocking schemes (matchqueue.rs). Per-workspace review threshold (default 0.75) and optional auto-merge threshold (off by default, per decision 2). Migration 35. Not yet: weights are hand-set, not learned; recall is bounded by the blocking schemes. |
| E21-6 | Review queue: candidate pairs with evidence; approve or reject | 8 | M3 | Decisions feed back into matching | done: GET /v1/identity/candidates (pending, approved, rejected; keyset by score), POST /v1/identity/candidates/{id}/decision: approve merges (oldest profile survives, logged, can be unmerged), reject writes an identity_separation; both store a label. Evidence lists field, weight, similarity and verdict only, never a personal value. Tested at control level and in the browser smoke test. |
| E21-7 | Unmerge with audit and deterministic replay | 8 | M3 | Merge then unmerge returns the original profiles | partial: POST /v1/identity/merges/{id}/unmerge (engineer, audited identity.unmerge, reason of 8+ characters) moves the records the absorbed profile held at merge time back to its old id, removes the alias, rebuilds both profiles from their records by the survivorship rules, stores the pair in identity_separations (migration 27) so matching never merges them again, and logs an unmerge line naming the merge; merge ids are in the identity decisions. Tested: merge, unmerge returns the original profiles with their own values, a second unmerge and a re-resolve both refused or blocked. Limits: refused when the records have since moved to different profiles (undo later merges first); records that joined after the merge stay with the survivor; aliases that were re-pointed during the merge are not split; replay of a whole history is not built. Console: unmerge is on the customer Identity tab (E24-6); the console view mentioned as missing now exists. |
| E21-8 | Match rules console: rules, thresholds, test on a sample, statistics | 8 | M3 | Rule change shows its effect before publishing | done: Console Identity page: Possible duplicates queue (Merge / Keep apart, Look for duplicates scan), Matching rules panel (thresholds, per-field weights, Preview the effect, which counts pairs that would move between auto, review and below without saving; Save). POST /v1/identity/match/preview, GET and PUT /v1/identity/match-config, POST /v1/identity/match/scan. Checked in headless Chrome and in the CI console smoke test. |
| E21-9 | Quality gate: precision and recall on a labelled dataset in CI | 5 | M4 | Regression below threshold fails the build | done: Unit test scores 72 synthetic labelled pairs (crates/control/testdata/match_labelled.json) and fails the build below precision 0.95 or recall 0.9 at the default threshold (today 1.000 and 1.000; lowest true match 0.952, highest false one 0.669). Live: POST /v1/identity/labels and GET /v1/identity/match/quality sweep thresholds over a workspace's own labels. Limit: labels taken from the queue are biased toward pairs above the review threshold. |
| E21-10 | Scale test: 10M identities, incremental batch | 5 | M4 | Time and memory published | partial: apps/pipeline-cli/tests/match_scale.rs (ignored, run with --ignored --nocapture). Measured on a 2-core 8 GB box, 22k profiles: full scan 2.3 s; 110k profiles (309k pairs compared, 41.7k queued): full scan 33 s, incremental with nothing new 1.4 s, 300 new profiles 1.7 s. A full scan costs about 0.1 ms per compared pair and the pair count grows faster than the profile count in crowded blocks. Not measured: 10M identities (not feasible on this machine); memory was not recorded. |

### E22 — Data quality for customer data

Build on the platform's quality rules and evidence; add scores, quarantine and a console.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E22-1 | Quality results API: rule outcomes per run and source, with history (from run evidence) | 5 | M1 | Matches evidence.json for the same run | done: GET /v1/quality/results?pipeline=|source=&limit= (read) returns, per run newest first, each rule's checked, failed and pass rate read from the evidence.json the run kept, plus a trend per pipeline and rule (new, steady, improving, worsening); a test runs two real worker runs and compares every rule with the stored evidence.json. Missing: a console view, filtering by rule, and runs that kept no evidence (failed runs) are not listed. Closed: ?rule= limits every run and the trends to one rule; failed runs are listed with their error (state: failed); the Data Quality source page has a Rule results by run panel with a rule filter and trend table. Tested against stored evidence. |
| E22-2 | Quality scores per source and dimension (validity, completeness, uniqueness, consistency, freshness) | 8 | M2 | Score definition documented and reproducible | partial: five scores (validity, completeness, uniqueness, consistency, freshness) per source plus an overall mean, each with the counts behind it, no customer values; definitions are in crates/control/src/quality.rs and tested against hand-computed numbers; GET /v1/sources/{name}/quality. Not yet: scores cover only records landed with resolve=true, no history over time, fixed freshness thresholds (24 h to 7 d), no console view (E22-5) |
| E22-3 | Rule library for customer data (email, phone, country, birth date) as templates | 5 | M2 | Applied to a source in one step | partial: six customer rule templates (email_present, email_valid, phone_valid, country_known, birth_date_plausible, contactable) and two bundles; GET /v1/quality/rule-templates; PUT /v1/sources/{name}/rules switches a bundle or rules on in one call (engineer role, audited); applied at promotion and in the mapping preview, failures go to the quarantine with the rule name and never the value; tested end to end and per rule. Not yet: only quarantine on failure (no warn or fail modes), no custom or expression rules for customer sources, no console editor (E22-5) |
| E22-4 | Quarantine store in the database and failed-records API (today quarantine goes to files) | 8 | M2 | Failed record shows rule, value and source | partial: failed customer rows live in the database (one row per record; a new failure replaces the old one, a later good promotion marks it resolved); GET /v1/quality/failed shows rule per attribute, masked failed value, masked row and source, with counts by status, paging and workspace isolation; POST /v1/quality/failed/{id}/dismiss with a note is audited and final; tested through the real promote path. Not yet: only customer-source rejects (pipeline quarantine still goes to files), the raw failed value is kept masked so a fix must come from the source, no reprocess (E22-6) or console (E22-5) Reprocess now exists (E22-6). |
| E22-5 | Console: scores, rule editor, failed records, reprocess and dismiss | 13 | M2 | Dismiss is audited | partial: Data Quality page in the console (#/quality/<source>): five score cards with the counts behind them, rule switches with one-click bundles (engineer role), failed records with rule, masked value, status filter and an audited dismiss that needs a note; checked in headless Chrome in dark and light themes and at phone width (rules switched on, dismiss refused without a note, dismissed record shown with its note). Not yet: no reprocess button (E22-6), no rule editor for custom expressions, no score history chart, no automated browser test in CI Reprocess button added (E22-6). |
| E22-6 | Reprocess quarantined records through their pipeline | 5 | M3 | Fixed records land; still-failing ones stay | done: POST /v1/quality/failed/reprocess?source= (engineer, audited quality.reprocess) reads the source's open failed records again from the source by id, through the saved mapping, and runs them through the same checks as a promotion (shared code, one row path). Rows now valid land and their failed record resolves; rows still failing stay open with new reasons; rows gone from the source are counted and stay open. No raw value is kept (decision 3). PostgreSQL sources only. Console: Reprocess from source on the Data Quality page. Tested at control level and end to end through the API. |
| E22-7 | Profiling job: nulls, distinct counts, distributions | 5 | M4 | Sampled profile for a 100M-row table in bounded memory | partial: GET /v1/quality/profile?workspace=&limit= (read): per customer attribute (built-in and custom) non-null count and null rate, distinct values in the sample, top 5 values (open attributes only, never personal), min, max, mean and a 10-bucket histogram for numbers, range for open dates, true count for booleans. Memory is bounded by a sample of at most limit profiles (default 100,000, max 1,000,000) copied to a temporary table, with block sampling once the table is over twice that. Measured: 3M profiles on a debug build, 2 shared vCPUs, 100,000 sampled in 1.5 s. Not measured at 100M rows. Not yet: runs on request only (no schedule, no stored history), covers customer attributes only, not source tables or pipeline datasets; distinct counts are the sample's, not extrapolated. Console: a profile panel on the Data Quality page. |
| E22-8 | Freshness SLAs and alerts | 3 | M4 | Breach raises an alert and a feed entry | done: PUT /v1/sources/{name}/freshness (engineer, audited) sets hours 1-720 or clears to the default of 24; a source quiet for longer is stale in /v1/sources/health (sla_breached, overdue_hours) and appears in the activity feed as a freshness_breach with its SLA; a paused source is not late (tested through the API, including clearing and bad input). The alert is the health state plus the feed entry: no push, email or webhook. Setting field added to the source page in the console (syntax-checked only). |

### E23 — Customer Explorer

Find any customer or group of customers, quickly and safely.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E23-1 | Query model: nested AND/OR filters as JSON compiled to parameterised SQL over an allow-list of fields | 8 | M3 | No SQL built by string concatenation; fuzz tests | done: crates/control query.rs: nested and/or/not filters as JSON over the 17 model fields, operators eq ne gt gte lt lte in contains starts_with is_null, compiled to one SQL condition; field names come only from the model's static list and every value is a bound, typed parameter (never in the SQL text; LIKE wildcards escaped); limits of 6 levels, 100 conditions, 500 list values; personal-data fields can only be tested for presence unless the caller may reveal. Tested: unit tests, a seeded fuzz of 20,000 random filters (no panic, no value in the SQL, placeholders match parameters) and, against PostgreSQL, correct counts, workspace isolation and 300 random filters all accepted by the database. No endpoint yet (E23-2); no index tuning, so speed at 10M is E23-7 |
| E23-2 | /v1/customers/search: cursor pagination, sorting, count estimate | 8 | M3 | Stable ordering across pages | partial: POST /v1/customers/search: E23-1 filter, sort on any non-personal field or the id, limit up to 500, opaque cursor tied to its sort, optional exact total; results masked. Order is total (ties break on the id, missing values last both ways); tested by paging a 30-profile set with repeats and gaps at sizes 1 to 30 and comparing with the one-page order, plus filtered paging, workspace isolation and refusals. Measured on 1,000,000 synthetic profiles (plain SQL against a local PostgreSQL, not through the API): filter + id order 0.2 ms (rare filter that matches nothing: 208 ms, a full primary-key scan), sort on a profile attribute 326 ms (0.27 ms with a matching expression index, 47 MB per index), filtered count 105 ms; so 10M would be about 10x for the unindexed paths and misses the 2 s target for sorts and counts until E23-7 adds indexes; a GIN index was not used by the planner. Not yet: the total is an exact count, not an estimate, so it is slow at 10M (E23-7); no index tuned for sorts; no revealing filter for admins |
| E23-3 | Saved searches | 3 | M3 | Owner and shared visibility | partial: saved searches (migration 22, row-level security): PUT/GET/DELETE /v1/searches/{name}, GET /v1/searches, POST /v1/searches/{name}/run with paging; private to the owner until shared with the workspace; only the owner or an admin changes or deletes (403 otherwise; an admin's edit keeps the owner); the definition is checked on save so a stored search always compiles; saving and deleting need engineer and are audited. Tested against PostgreSQL (visibility, ownership, workspace isolation, run) and by the route/role matrix. Not yet: no API-level test of the run endpoint, no search folders or tags, no console (E23-4) API test of the run endpoint added (filter and sort from the stored definition, cursor paging, count, masked, 404 for an unknown name or another workspace). Folders and tags are still not built. |
| E23-4 | Console: result table with virtual scrolling, filter builder, column chooser | 13 | M3 | 10,000 rows scroll smoothly | partial: Customer Explorer page (#/customers, in the Workspace menu): filter builder with AND conditions per field and type-aware operators, sort and direction, column chooser, Load more paging with the exact total, save and re-run named searches (share option for engineers). Personal fields offer only 'is empty' and results are masked (checked: no clear email in the page). Driven in headless Chrome against 60 profiles: paging 50 then 60, filter and sort, save, reload saved, no page errors. Not yet: no virtual scrolling (pages are loaded 50 at a time and kept in the page), no OR groups or nesting in the builder (the API supports them), no row click to Customer 360 (E24), no automated browser test in CI Update: the filter builder has Match all / Match any (OR) and the console test covers it in CI; rows open Customer 360. Still not built: virtual scrolling and nested groups in the builder. |
| E23-5 | Export as an async job with approval, PII policy and expiring download | 8 | M3 | Masked unless the role allows; audited | partial: POST /v1/exports (engineer, audited export.create) queues a CSV or JSON Lines export of the customers a filter matches (columns, reason of 8+ characters) and returns 202; a background thread builds the file in pages, up to 100,000 customers, and keeps it 24 hours (migration 28). Personal fields are masked; include_pii waits as awaiting_approval until an admin approves or rejects at POST /v1/exports/{id}/decision (audited), and its download needs admin. GET /v1/exports, /{id} and /{id}/download (audited export.download); cells starting with = + - @ get an apostrophe. Tested through the API: masked file has no clear email, filter, formula guard, approval, rejection, unready and unknown ids, audit entries. Not tested: the engineer-role 403 on a clear download (checked in code only). Limits: the the approver may be the requester unless CDP_REQUIRE_SECOND_APPROVER=1 is set (refused with 403; off by default); a job interrupted by a restart is found by the scheduler (running over 30 minutes, or queued over 5) and run again from the start, migration 37, tested; the file is stored in the database, so large exports are bounded by the row cap; no destinations other than download. Console: an Exports page lists requests and lets an admin approve or reject (checked in headless Chrome; approving was not clicked through because the requester cannot approve their own). Approver notice (decision 9): GET /v1/approvals (admin) lists exports with personal data and backfills waiting; the console has an Approvals page and a count on the menu; setting CDP_APPROVAL_WEBHOOK (plain URL or secret:// reference) also posts a message with kind, workspace, id and requester only, never a reason, filter or value; a failed post is logged and never fails the request. Not built: email, chat-app formats, per-approver routing. |
| E23-6 | Bulk actions: add to segment or audience | 3 | M3 | Selection of 1M uses the query, not row ids | partial: POST /v1/customers/bulk (engineer, audited customer.bulk) takes the explorer filter, saves it as a segment, publishes and evaluates it, and optionally creates a pull audience for a consent purpose; a list of ids is refused, so a selection of any size is one small request, and the segment keeps following the filter. The same filter again adds no version. Tested through the API (counts, members, repeat, audience, five bad requests, audit) and by hand in headless Chrome (Use this selection panel on the explorer). Limits: the only actions are save as segment and as audience, nothing is added to an existing segment (segments are defined by filters, not lists); the audience is not synced (that needs admin); no CI browser test. |
| E23-7 | Performance: filters over 10M profiles | 5 | M4 | p95 under 2 s on the reference hardware | partial: Measured at 10,000,000 profiles (docs/EXPLORER_SCALE_REPORT.md, benchmarks/explorer_scale.py; 2 shared vCPUs, ordinary DB role so row-level security applies). Finding: PostgreSQL does not use an expression index on attributes->>'x' under row-level security (the operator is not leakproof), so an unindexed filter that matches nothing took 4.2 s and a sort on an attribute 2.0 to 2.9 s. Fix: POST /v1/customers/indexes (admin, audited, new Tune permission) gives an attribute a stored generated column and two b-tree indexes (asc and desc); filters and sorts use the column automatically. After indexing city, country, lifecycle_stage and lifetime_value every measured query is under 10 ms at p95 except exact counts (country 876 ms for 1.25M matches; city 77 ms). Tested: an indexed attribute answers identically before and after (filters, both sorts, paging, writes after the column exists); personal data, dates and unknown attributes are refused. Not yet: filters or sorts on attributes nobody indexed are still slow, but a search now names them (unindexed in the response, shown in the Explorer) once the table holds 100,000 profiles; no automatic choice of which attributes to index; the after run used a debug build; write cost measured (one write at a time: under 1 ms extra with four indexed attributes; a 500k-row bulk insert is about 11 times slower, see the scale report) but not with many concurrent writers; deep paging measured (under 2 s to 1M rows deep; a filter plus a sort on another attribute is the slowest, 0.7 s at 400k rows deep); behaviour filters not measured; the 'reference hardware' is not defined, this is a small shared machine. |

### E24 — Customer 360

One page that explains a customer: attributes, identity, history, consent.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E24-1 | Profile aggregate API with the source and survivorship rule behind each attribute | 5 | M3 | Every attribute has provenance | partial: GET /v1/customers/{id}/aggregate: all 17 model attributes, masked, with classification and where each came from (source, record and the survivorship rule, or 'direct' for a value written to the profile; none when nobody supplied it); follows merged ids; tested for origin, masking, an empty attribute and a missing customer; the source/rule case is covered through identity_of's provenance test. Not yet: no per-attribute change history, no API test of a source-sourced attribute through the aggregate itself |
| E24-2 | Timeline API: events by time and type, paginated | 8 | M3 | 1M events for one customer pages in bounded time | partial: the timeline GET /v1/customers/{id}/events now filters by type and from-time and pages by (time, id) so events sharing a second are never skipped or repeated (tested: 9 events with 7 tied, pages of 2, each exactly once); each event shows its source. Not measured at 1M events for one customer (the (workspace, profile, ts) index is there but the keyset condition on (ts, id) was not timed); no event inspector in the console (E24-7) |
| E24-3 | Identity graph API: nodes, edges, confidence, explanation | 5 | M3 | Edge shows the rule that created it | partial: GET /v1/customers/{id}/identity/graph: nodes (profile, source records, merged profiles) and edges with rule, confidence (1.0: only exact-key rules exist) and a plain explanation; merges show a key fingerprint, never the key; merges refused for conflicting birth dates are listed apart. Tested on the two-record merge case. Not yet: confidence is constant until probabilistic matching (E21-5) exists, and the graph is one hop from the surviving profile |
| E24-4 | Consent and preferences: model, API, change history, audited changes | 8 | M3 | A withdrawal is honoured by segments and audiences | partial: Consent per purpose with an append-only history (who, why, when); a repeat writes nothing; GET and PUT routes, audited. Search filters take a consent condition, so a withdrawal leaves a segment at once. Not yet: console tab, preference centre, import of consent from sources. |
| E24-5 | Console: header and tabs (overview, personal, contact, transactions, behaviour, segments) | 13 | M3 | Matches the mock-up; PII masked by default | partial: Customer page at #/customer/<id> opened from the Explorer: tabs Profile (with where each value came from), Timeline (paged), Identity (edges with rule, confidence, reason; refused merges), Consent (grant or withdraw, history). Checked by hand in headless Chrome, not in CI. |
| E24-6 | Console: interactive identity graph with merge explanation and an unmerge request | 13 | M3 | Unmerge goes through E21-7 | partial: The customer's Identity tab draws the graph (profile in the middle; source records and merged-in profiles around it; merge links highlighted); selecting a link or a circle, or a table row, explains it in words with rule, confidence and time; an engineer can request an unmerge with a reason (POST /v1/identity/merges/{id}/unmerge, E21-7) from a merge link, viewers are told it needs the engineer role. Checked in headless Chrome (light theme) on a seeded merge; the edge carries merge_id, tested. Not yet: no pan/zoom or layout for very large graphs, probabilistic links (E21-5) do not exist so confidence is always 1, no browser test in CI, the unmerge action itself was only exercised through the API test (the console call hit a refusal on my hand-seeded merge). |
| E24-7 | Console: timeline with filters, date range, event inspector | 8 | M3 | Source of each event visible | partial: Timeline tab of Customer 360 has an event-type filter and a from/to date range (sent to the API), a source filter and a click-to-inspect panel showing the whole event as JSON; the source is a column of every row. Checked by hand in headless Chrome against seeded events (type, date range, source, inspector; no script errors). The source filter applies to the events already loaded, not on the server; no CI browser test. |
| E24-8 | PII reveal flow in the console (reason required) | 3 | M3 | Calls E17-4 | done: Admin-only reveal on the Profile tab asks for a reason of at least 8 characters, is logged by the API, and the values stay on screen until reload. Not yet: automatic re-masking after a timer. Revealed values are masked again after 60 seconds and when the page is left; checked in the CI browser test with a stepped clock. |
| E24-9 | Per-attribute lineage to the pipeline run and source | 5 | M4 | Link opens the run | partial: A record promoted with resolve=true is stamped with the newest succeeded run of its source's generated ingest pipeline (migration 31, customer_records.job_id); the 360 aggregate puts job_id in each source-supplied attribute's provenance and the Profile tab shows a run link that opens #/run/<id>. Tested: the stamp is the newest succeeded run (not a failed one), and a later no-change promotion keeps the run that last changed the record. Limits: the run is inferred at promotion time (newest succeeded run), not carried on the row, so two runs loaded before one promotion show the later one; records promoted before this change have no link; attributes written directly or by pipelines other than the generated ingest pipeline have none; the console link was not browser-checked. |

### E25 — Segments

Define groups of customers once, keep them current, and know how big they are.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E25-1 | Segment definition: model, versions, validation (reuses the Explorer query model) | 8 | M4 | Invalid definitions refused with a diagnostic | done: Segments are named, versioned filters using the Explorer query model; bad definitions and personal-field comparisons are refused with a diagnostic; versions are append-only. |
| E25-2 | Scheduled evaluation into a membership table; incremental where possible | 13 | M4 | 10M profiles, 50 segments evaluated within the refresh window | partial: Evaluation into a membership table works on request (POST evaluate) and logs only the differences. Not yet: a schedule, incremental evaluation, and the 10M-profile / 50-segment timing. Scheduled refresh: PUT /v1/refresh-schedules/{kind}/{name} (admin, audited refresh.schedule; cron and time zone, at most every 5 minutes) makes `pipeline scheduler` evaluate the segment or sync the audience when due (migration 33; one run for any number of missed fires; claimed before it starts so two schedulers never repeat it); the result stays on the schedule and each run is audited as refresh.run. Console: a Schedule panel on the segment and audience pages. Run through the real scheduler process against PostgreSQL. Limits: a run lost to a crash is not retried until the next fire; evaluation is a full re-evaluation, not incremental; admin-only because a scheduled audience sync sends data out. A refresh that was claimed but never finished (the scheduler crashed) is run again after 30 minutes. |
| E25-3 | Audience-size estimate on a sample with a confidence interval | 8 | M4 | Estimate within 5% of the exact count at 95% confidence | partial: POST /v1/customers/estimate reads a random sample (default 20,000) and returns the estimate with a 95% Wilson interval; a workspace no larger than the sample is counted exactly. Tested: the interval holds the true count on a seeded 4,000-profile workspace. The 5% acceptance cannot hold for rare audiences (a 1% audience on 20,000 rows has about +/-14% relative width), so the interval is returned rather than promised. Not measured at 10M. |
| E25-4 | Behavioural conditions: did or did not do an event N times in a window | 13 | M4 | Matches a hand-computed reference set | done: A filter condition {"event": {type, within_days 1-365, count {op, value}}} counts a customer's events in the window; "did not" is count eq 0. All values are bound, unknown keys refused; matches a hand-counted reference (tested, including window edges and workspace isolation). Used by searches and segments alike. Not timed at 10M events. |
| E25-5 | Console builder: nested groups, reorder, estimate, preview, overlap | 13 | M4 | Matches the mock-up; every edit re-estimates | partial: Console Segments list and builder (#/segments, #/segment/<name>): nested all/any groups, attribute, consent and behaviour conditions, reorder, an estimate that refreshes after every edit, a 10-customer preview, save as a new version, publish, evaluate, roll back. Checked by hand in headless Chrome, not in CI. Not yet: overlap between segments, NOT in the builder (shown read-only), drag to reorder (buttons instead). |
| E25-6 | Read-only SQL view of the definition (editing is out of scope for M4) | 3 | M4 | Generated SQL equals the executed query | done: POST /v1/customers/sql returns the query a filter runs as, with values listed separately; count_customers builds its text from the same function, and a test executes the shown text with the listed values and gets the API's count. Shown read-only on the segment page. |
| E25-7 | Publish workflow: draft, review, live; audit and rollback | 5 | M4 | Publish needs segment.publish | partial: Edits make new versions; publishing needs the engineer role (segment.publish) and is audited; rollback publishes a copy of an older version. Not yet: a separate review step. |
| E25-8 | Membership history: entered and exited | 5 | M4 | Counts reconcile with snapshots | partial: Entries and exits are logged with the version that caused them, paged, and entries minus exits equals the member count (tested). No snapshots yet to reconcile against. |

### E26 — Audiences

Hand a segment to another system, with consent applied, and prove what was sent.

| ID | Story | Pts | Release | Acceptance | Status |
|---|---|---|---|---|---|
| E26-1 | Audience model: a segment snapshot plus refresh schedule and destinations | 5 | M4 | Audience changes are versioned | done: An audience is a segment, a consent purpose and a destination; every change makes a version (append-only). Only a pull destination exists (changes are read through the API); other kinds are refused with a message. Pushing is E26-3. Scheduled refresh: PUT /v1/refresh-schedules/{kind}/{name} (admin, audited refresh.schedule; cron and time zone, at most every 5 minutes) makes `pipeline scheduler` evaluate the segment or sync the audience when due (migration 33; one run for any number of missed fires; claimed before it starts so two schedulers never repeat it); the result stays on the schedule and each run is audited as refresh.run. Console: a Schedule panel on the segment and audience pages. Run through the real scheduler process against PostgreSQL. Limits: a run lost to a crash is not retried until the next fire; evaluation is a full re-evaluation, not incremental; admin-only because a scheduled audience sync sends data out. |
| E26-2 | Consent and suppression applied by purpose at sync time | 8 | M4 | Withdrawn customers never leave; excluded count reported | done: A sync keeps only customers with a recorded grant for the audience's purpose; a withdrawal turns into a removal; each sync reports how many were left out for want of consent. Tested with granted, withdrawn and never-asked customers. |
| E26-3 | Destination sync through existing sinks (files/SFTP, PostgreSQL, Kafka, REST) with run evidence | 13 | M4 | Each sync has evidence, lineage and a plan |  |
| E26-4 | Sync diff (adds and removes only) and idempotency | 8 | M4 | Replay does not duplicate | done: A sync writes only adds and removes against what the destination holds; syncing again changes nothing; a repeated key returns the first answer without a new sync (tested). Changes are append-only. |
| E26-5 | Console: audiences list, sync status and history, manual sync | 8 | M4 | Failure reason visible | partial: Console Audiences list and page (#/audiences, #/audience/<name>): create or save a version (segment and purpose), manual sync (admin), sync history with changes, left-out count, holds, failure reason or reconciliation result. Create, sync and list were driven in headless Chrome; the failure display was not driven in the browser (the API records it, tested). Not in CI. |
| E26-6 | Audience reconciliation report: sent vs received counts | 3 | M4 | Report stored with the run | done: The destination reports how many members it holds (POST .../ack); the count is stored with the run and flagged when it differs from what was sent. The received count is self-reported by the destination. |

## 11. Order of work inside each release

| Release | Order |
|---|---|
| M1 | E16-1/2 (decide and fix the model) → E16-3/4/6 (stores and API) → E17-2/3/4/5 (isolation, permissions, audit) → E18-1/2/3 (registry) → E19-1/2 (ingestion as pipelines) → E18-4, E17-1/6 (first screens) |
| M2 | E20-1/2 and E21-1..4 (mapping and deterministic identity) → E19-3..7 (API, stream, DLQ) → E22-2..5 (quality) → E18-5 (wizard) → E20-3..5 (editor) |
| M3 | E21-5..8 (probabilistic, review, unmerge) → E23 (Explorer) → E24 (Customer 360) → E16-8 (search) → E17-8, E20-6, E22-6 |
| M4 | E25 (Segments) → E26 (Audiences) → deferred hardening: E16-9 erasure, E23-7, E21-9/10, E19-8, E22-7/8, E20-7 |

Erasure (E16-9) is deliberately in M4 but **must be done before any real personal data is loaded in production**. If a client loads real data earlier, pull it forward.

## 12. Risks

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Scope grows past GA while the pilot is still running | High | High | Start only after the R4 gate; founders decide in section 13 |
| Identity resolution quality is poor on real data | Medium | High | Labelled-set precision/recall gate (E21-9); human review queue; unmerge |
| PostgreSQL does not meet 10M-profile latency | Medium | Medium | Load tests in M1 (E16-3, E16-7); search behind an interface |
| Privacy incident (PII shown, not erased) | Low | Very high | Masking by default, audited reveal, erasure, isolation tests before real data |
| Front-end effort underestimated | High | Medium | Dedicated front-end engineer; reuse the existing shell and component set |
| Segment evaluation too slow on behavioural rules | Medium | Medium | Hourly batch, incremental evaluation, event-store partitioning |
| Consent honoured in the app but not in syncs | Low | High | Consent applied inside the sync pipeline (E26-2) with a test per destination |

## 13. Decisions needed from the founders

1. Take on these modules after GA, at all, given the GA scope cuts (section 1). Needed before any M1 work.
2. Staffing: a front-end engineer and part-time designer from 19 Jul 2027, or accept roughly twice the duration.
3. Who owns real customer data in the pilot (controller vs processor), and whether production data is loaded before M4 (it forces E16-9 forward).
4. Whether destinations in M4 are files, databases, Kafka and REST only, or a named ad/marketing tool (each one is a separate connector story, not in these totals).
5. The AI assistant panel in the mock-ups is out of scope; confirm it stays out.

## 14. Not in this plan

AI assistant and model-based suggestions; predictive models and recommendations; campaigns and journeys; a billing module; free SQL editing of segments; multi-tenant SaaS hosting; named third-party marketing destinations; real-time (per-event) segment membership.

---
Generated from `docs/plan/modules.py` by `python docs/plan/render_modules.py`; edit the data there and re-render to keep totals consistent.
