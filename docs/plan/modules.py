"""Backlog for the customer-data modules (Workspace and Data Management). Generates docs/CUSTOMER_MODULES_PLAN.md.
Kept apart from backlog.py so the signed-off GA plan (R0-R4) does not move."""
import json

RELEASES = [
    ("M1", "Customer data foundation", "S16–S19", "19 Jul – 10 Sep 2027", 140,
     "Profile store and /v1/customers API live; sources registered and tested from the console; Overview page on real data"),
    ("M2", "Ingest, map, resolve, check", "S20–S24", "13 Sep – 19 Nov 2027", 175,
     "A client source flows through mapping and deterministic identity resolution into the profile store, with quality scores"),
    ("M3", "Explore and understand", "S25–S30", "22 Nov 2027 – 11 Feb 2028", 175,
     "Explorer and Customer 360 on 10M synthetic profiles within the latency targets; probabilistic matching with a review queue"),
    ("M4", "Segment and activate", "S31–S35", "14 Feb – 21 Apr 2028", 175,
     "Segments published, evaluated on schedule and synced to a destination with consent applied"),
]

# (id, title, points, release, acceptance)
EPICS = [
 ("E16", "Customer data foundation", "One governed model for people, identities and events that every module reads.", [
  ("E16-1", "ADR-0013 customer data architecture: profile store, event store, search, identity graph; build vs buy", 3, "M1", "ADR accepted; load-test plan agreed"),
  ("E16-2", "Canonical customer model v1 (profile, identity, event, consent) as versioned JSON Schema with compatibility rules", 5, "M1", "Schema published; breaking change needs a new version"),
  ("E16-3", "Profile store in PostgreSQL: tables, indexes, upsert path through the existing PostgreSQL sink, migrations", 8, "M1", "10M synthetic profiles load; point read p95 < 50 ms"),
  ("E16-4", "Event store: append-only, partitioned by day, retention policy, Parquet archive through the lakehouse crate", 8, "M1", "Old partitions archived and dropped by policy"),
  ("E16-5", "Field classification (PII tags) in the model; API serialisation masks by default", 5, "M1", "No endpoint returns an unmasked PII field without the reveal permission"),
  ("E16-6", "/v1/customers read/write service with OpenAPI, cursor pagination, ETag", 8, "M1", "Contract tests; listed in openapi.json and the route test"),
  ("E16-7", "Synthetic customer generator (seeded, labelled as mock) for tests, demos and load tests", 3, "M1", "Same seed gives the same 10M profiles"),
  ("E16-8", "Search index behind an interface: PostgreSQL trigram/FTS first, OpenSearch adapter later", 8, "M3", "Explorer queries meet the p95 target at 10M"),
  ("E16-9", "Erasure primitive across profiles, events, index, exports and archives (GDPR right to erasure)", 8, "M4", "Erasure verified end to end with an audit record"),
 ]),
 ("E17", "Workspace shell and Overview", "The frame around the modules: workspaces, permissions, audit, and the landing page.", [
  ("E17-1", "Navigation config and route guards by permission for the new modules", 3, "M1", "Hidden and blocked for roles without access"),
  ("E17-2", "Workspace model: workspace id on every customer-data row; row-level security in PostgreSQL", 8, "M1", "Cross-workspace read impossible in an isolation test"),
  ("E17-3", "Customer-data permissions (pii.read, pii.reveal, segment.publish, export) added to RBAC and the OIDC role map", 5, "M1", "Permission matrix tested per role"),
  ("E17-4", "Reveal-PII audit: every unmasked read recorded with actor, reason and record", 5, "M1", "Audit chain verifies; reveal without a reason is refused"),
  ("E17-5", "Overview API: counts, health and recent activity from real tables", 5, "M1", "No hard-coded numbers; each tile links to its module"),
  ("E17-6", "Overview page: KPI tiles, activity feed, setup checklist", 5, "M1", "New workspace sees its checklist; numbers match the APIs"),
  ("E17-7", "Activity feed and notifications from the audit log", 5, "M2", "Failed syncs and quality breaches appear within a minute"),
  ("E17-8", "Jump palette covers customers, segments and audiences (permission-aware)", 3, "M3", "A user never sees a result they cannot open"),
 ]),
 ("E18", "Data sources", "Register, test and manage the systems customer data comes from.", [
  ("E18-1", "Source registry: named source configs (type, secret references, owner) in the control database; CRUD API", 8, "M1", "No credential value stored or returned, only secret:// references"),
  ("E18-2", "Connection test API: secret resolves, TLS, authentication, read permission; stable diagnostic codes", 5, "M1", "Each failure maps to one remediation message"),
  ("E18-3", "Schema discovery API through the connector contract, with masked samples", 8, "M1", "Works for PostgreSQL, MySQL, SQL Server, CSV/SFTP"),
  ("E18-4", "Console: sources list with filters, status and detail drawer", 5, "M1", "Matches the approved mock-up; data from the registry"),
  ("E18-5", "Console: eight-step connection wizard (type, credentials by reference, test, schema, mapping, sync, validate, review)", 13, "M2", "A new source can be created end to end without the CLI"),
  ("E18-6", "Source health: last sync, freshness, failure reasons derived from runs", 5, "M2", "Failed run shows its reason on the source"),
  ("E18-7", "Pause, resume, disconnect with an impact preview of dependent pipelines; audited", 5, "M2", "Disconnect lists what will stop before it happens"),
 ]),
 ("E19", "Data ingestion", "Move customer data in, in batch, by API and as a stream, and see how it is going.", [
  ("E19-1", "Ingestion jobs generated as platform/v2 pipelines from source + mapping + target (reuse planner and runner)", 8, "M1", "Every job has a plan, evidence and lineage like any pipeline"),
  ("E19-2", "Batch and incremental ingestion of customer sources into the profile and event stores", 5, "M1", "Rerun is idempotent; counts reconcile"),
  ("E19-3", "Event collection API: single and batch, write keys, rate limits, idempotency keys", 13, "M2", "5,000 events/s sustained; duplicates dropped"),
  ("E19-4", "Streaming ingestion from Kafka/NATS into the event store", 8, "M2", "Lag within SLO; replay drill passes"),
  ("E19-5", "Ingestion monitor: backlog, lag, throughput, errors (metrics API and console)", 5, "M2", "Lag chart matches the metrics endpoint"),
  ("E19-6", "Replay and backfill from the console with approval", 5, "M2", "Backfill reuses E9 backfill; approval recorded"),
  ("E19-7", "Dead-letter queue with reprocess", 5, "M2", "Poison records isolated; reprocess after a fix"),
  ("E19-8", "Load and soak test of the ingestion path", 5, "M4", "Report published with numbers"),
 ]),
 ("E20", "Data mapping", "Turn each source's fields into the canonical customer model, visibly and reversibly.", [
  ("E20-1", "Mapping model: source field to canonical attribute with transform; versioned and stored", 8, "M2", "A mapping version is immutable once used by a run"),
  ("E20-2", "Mapping compiler to pipeline transformations (derive, cast, rename) with validation", 5, "M2", "Invalid mapping fails before any data moves"),
  ("E20-3", "Deterministic suggestion service from names, types and sample values, with a confidence", 8, "M2", "Suggestions are labelled as suggestions; accuracy measured on the sample sets"),
  ("E20-4", "Console mapping editor: link fields, transform preview on sample rows, validation errors", 13, "M2", "Preview matches what the run produces"),
  ("E20-5", "Import and export mappings as a workbook (reuse generate-from-mapping)", 3, "M2", "Round trip keeps every mapping"),
  ("E20-6", "Version history, diff, rollback and impact analysis", 5, "M3", "Rollback shows affected pipelines first"),
  ("E20-7", "Custom attributes: define, type and classify", 5, "M4", "Custom field appears in Explorer and Segments"),
 ]),
 ("E21", "Identity resolution", "Decide which records are the same person, show why, and allow undoing it.", [
  ("E21-1", "ADR-0014 identity resolution: deterministic first, probabilistic second, graph in PostgreSQL", 3, "M2", "ADR accepted"),
  ("E21-2", "Identifier normalisation: email, phone (E.164), address", 5, "M2", "Golden tests per locale"),
  ("E21-3", "Deterministic matching on exact keys; incremental clustering (union-find) with a stable profile id", 13, "M2", "Adding one record touches only its cluster"),
  ("E21-4", "Survivorship rules per attribute (most recent, most trusted source)", 8, "M2", "Winning source recorded for every attribute"),
  ("E21-5", "Probabilistic matching: scored comparisons, auto-merge and review thresholds", 13, "M3", "Precision and recall reported on a labelled set"),
  ("E21-6", "Review queue: candidate pairs with evidence; approve or reject", 8, "M3", "Decisions feed back into matching"),
  ("E21-7", "Unmerge with audit and deterministic replay", 8, "M3", "Merge then unmerge returns the original profiles"),
  ("E21-8", "Match rules console: rules, thresholds, test on a sample, statistics", 8, "M3", "Rule change shows its effect before publishing"),
  ("E21-9", "Quality gate: precision and recall on a labelled dataset in CI", 5, "M4", "Regression below threshold fails the build"),
  ("E21-10", "Scale test: 10M identities, incremental batch", 5, "M4", "Time and memory published"),
 ]),
 ("E22", "Data quality for customer data", "Build on the platform's quality rules and evidence; add scores, quarantine and a console.", [
  ("E22-1", "Quality results API: rule outcomes per run and source, with history (from run evidence)", 5, "M1", "Matches evidence.json for the same run"),
  ("E22-2", "Quality scores per source and dimension (validity, completeness, uniqueness, consistency, freshness)", 8, "M2", "Score definition documented and reproducible"),
  ("E22-3", "Rule library for customer data (email, phone, country, birth date) as templates", 5, "M2", "Applied to a source in one step"),
  ("E22-4", "Quarantine store in the database and failed-records API (today quarantine goes to files)", 8, "M2", "Failed record shows rule, value and source"),
  ("E22-5", "Console: scores, rule editor, failed records, reprocess and dismiss", 13, "M2", "Dismiss is audited"),
  ("E22-6", "Reprocess quarantined records through their pipeline", 5, "M3", "Fixed records land; still-failing ones stay"),
  ("E22-7", "Profiling job: nulls, distinct counts, distributions", 5, "M4", "Sampled profile for a 100M-row table in bounded memory"),
  ("E22-8", "Freshness SLAs and alerts", 3, "M4", "Breach raises an alert and a feed entry"),
 ]),
 ("E23", "Customer Explorer", "Find any customer or group of customers, quickly and safely.", [
  ("E23-1", "Query model: nested AND/OR filters as JSON compiled to parameterised SQL over an allow-list of fields", 8, "M3", "No SQL built by string concatenation; fuzz tests"),
  ("E23-2", "/v1/customers/search: cursor pagination, sorting, count estimate", 8, "M3", "Stable ordering across pages"),
  ("E23-3", "Saved searches", 3, "M3", "Owner and shared visibility"),
  ("E23-4", "Console: result table with virtual scrolling, filter builder, column chooser", 13, "M3", "10,000 rows scroll smoothly"),
  ("E23-5", "Export as an async job with approval, PII policy and expiring download", 8, "M3", "Masked unless the role allows; audited"),
  ("E23-6", "Bulk actions: add to segment or audience", 3, "M3", "Selection of 1M uses the query, not row ids"),
  ("E23-7", "Performance: filters over 10M profiles", 5, "M4", "p95 under 2 s on the reference hardware"),
 ]),
 ("E24", "Customer 360", "One page that explains a customer: attributes, identity, history, consent.", [
  ("E24-1", "Profile aggregate API with the source and survivorship rule behind each attribute", 5, "M3", "Every attribute has provenance"),
  ("E24-2", "Timeline API: events by time and type, paginated", 8, "M3", "1M events for one customer pages in bounded time"),
  ("E24-3", "Identity graph API: nodes, edges, confidence, explanation", 5, "M3", "Edge shows the rule that created it"),
  ("E24-4", "Consent and preferences: model, API, change history, audited changes", 8, "M3", "A withdrawal is honoured by segments and audiences"),
  ("E24-5", "Console: header and tabs (overview, personal, contact, transactions, behaviour, segments)", 13, "M3", "Matches the mock-up; PII masked by default"),
  ("E24-6", "Console: interactive identity graph with merge explanation and an unmerge request", 13, "M3", "Unmerge goes through E21-7"),
  ("E24-7", "Console: timeline with filters, date range, event inspector", 8, "M3", "Source of each event visible"),
  ("E24-8", "PII reveal flow in the console (reason required)", 3, "M3", "Calls E17-4"),
  ("E24-9", "Per-attribute lineage to the pipeline run and source", 5, "M4", "Link opens the run"),
 ]),
 ("E25", "Segments", "Define groups of customers once, keep them current, and know how big they are.", [
  ("E25-1", "Segment definition: model, versions, validation (reuses the Explorer query model)", 8, "M4", "Invalid definitions refused with a diagnostic"),
  ("E25-2", "Scheduled evaluation into a membership table; incremental where possible", 13, "M4", "10M profiles, 50 segments evaluated within the refresh window"),
  ("E25-3", "Audience-size estimate on a sample with a confidence interval", 8, "M4", "Estimate within 5% of the exact count at 95% confidence"),
  ("E25-4", "Behavioural conditions: did or did not do an event N times in a window", 13, "M4", "Matches a hand-computed reference set"),
  ("E25-5", "Console builder: nested groups, reorder, estimate, preview, overlap", 13, "M4", "Matches the mock-up; every edit re-estimates"),
  ("E25-6", "Read-only SQL view of the definition (editing is out of scope for M4)", 3, "M4", "Generated SQL equals the executed query"),
  ("E25-7", "Publish workflow: draft, review, live; audit and rollback", 5, "M4", "Publish needs segment.publish"),
  ("E25-8", "Membership history: entered and exited", 5, "M4", "Counts reconcile with snapshots"),
 ]),
 ("E26", "Audiences", "Hand a segment to another system, with consent applied, and prove what was sent.", [
  ("E26-1", "Audience model: a segment snapshot plus refresh schedule and destinations", 5, "M4", "Audience changes are versioned"),
  ("E26-2", "Consent and suppression applied by purpose at sync time", 8, "M4", "Withdrawn customers never leave; excluded count reported"),
  ("E26-3", "Destination sync through existing sinks (files/SFTP, PostgreSQL, Kafka, REST) with run evidence", 13, "M4", "Each sync has evidence, lineage and a plan"),
  ("E26-4", "Sync diff (adds and removes only) and idempotency", 8, "M4", "Replay does not duplicate"),
  ("E26-5", "Console: audiences list, sync status and history, manual sync", 8, "M4", "Failure reason visible"),
  ("E26-6", "Audience reconciliation report: sent vs received counts", 3, "M4", "Report stored with the run"),
 ]),
]

# Progress: story id -> (state, note). Only what is merged and tested is "done".
STATUS = {
    "E21-3": ("partial", "records, hashed keys, incremental clusters, stable id (oldest profile survives, merged ids stay as aliases), guards (oversized key, birth-date conflict, placeholders), append-only decision log; promote?resolve=true, GET /v1/customers/{id}/identity, GET /v1/identity/stats; tested end to end. Not yet: events are not re-pointed to the survivor, resolution is chosen per promote call (not a workspace setting), no throughput measurement. A changed key never splits a cluster (that is unmerge, E21-7)"),
    "E21-4": ("partial", "per-attribute rules (recent = default, trusted = source order with fallback to newest; nulls never win), saved per workspace via GET/PUT /v1/identity/survivorship (engineer role, audited), winning source and record kept per attribute and returned as provenance on GET /v1/customers/{id}/identity; tested with bad rules, fallback and workspace isolation. Not yet: rules apply when a profile is next resolved (no bulk recompute), no console editor, no per-attribute 'most complete' strategy"),
    "E22-2": ("partial", "five scores (validity, completeness, uniqueness, consistency, freshness) per source plus an overall mean, each with the counts behind it, no customer values; definitions are in crates/control/src/quality.rs and tested against hand-computed numbers; GET /v1/sources/{name}/quality. Not yet: scores cover only records landed with resolve=true, no history over time, fixed freshness thresholds (24 h to 7 d), no console view (E22-5)"),
    "E22-4": ("partial", "failed customer rows live in the database (one row per record; a new failure replaces the old one, a later good promotion marks it resolved); GET /v1/quality/failed shows rule per attribute, masked failed value, masked row and source, with counts by status, paging and workspace isolation; POST /v1/quality/failed/{id}/dismiss with a note is audited and final; tested through the real promote path. Not yet: only customer-source rejects (pipeline quarantine still goes to files), the raw failed value is kept masked so a fix must come from the source, no reprocess (E22-6) or console (E22-5)"),
    "E22-3": ("partial", "six customer rule templates (email_present, email_valid, phone_valid, country_known, birth_date_plausible, contactable) and two bundles; GET /v1/quality/rule-templates; PUT /v1/sources/{name}/rules switches a bundle or rules on in one call (engineer role, audited); applied at promotion and in the mapping preview, failures go to the quarantine with the rule name and never the value; tested end to end and per rule. Not yet: only quarantine on failure (no warn or fail modes), no custom or expression rules for customer sources, no console editor (E22-5)"),
    "E22-5": ("partial", "Data Quality page in the console (#/quality/<source>): five score cards with the counts behind them, rule switches with one-click bundles (engineer role), failed records with rule, masked value, status filter and an audited dismiss that needs a note; checked in headless Chrome in dark and light themes and at phone width (rules switched on, dismiss refused without a note, dismissed record shown with its note). Not yet: no reprocess button (E22-6), no rule editor for custom expressions, no score history chart, no automated browser test in CI"),
    "E19-3": ("partial", "POST /v1/events takes single or batch (up to 1,000), an event id is the idempotency key (duplicates dropped and counted), and now write keys: POST/GET/DELETE /v1/write-keys (engineer role, audited), key shown once, only its hash stored, locked to one workspace, can do nothing but send events (403 elsewhere), revoked keys stop at once; per-key token-bucket rate limit with 429 and Retry-After. Measured on a debug build, one server, local PostgreSQL, 4 Python clients sending 1,000-event batches: about 67,000 events/s for 20 s with the monitor recording every batch, batch p95 76 ms, database count equals accepted count; an event with an id must carry a ts, because a retry without one would be stamped later and stored again. Not yet: no CORS for browser use, rate limits are per server process (not shared across replicas), not measured on a release build or a remote database, no console key page, a write key cannot be limited to event types"),
    "E19-5": ("partial", "every collection request is recorded per minute and sender (migration 20: accepted, duplicates, invalid batches, rate-limited batches, last seen); GET /v1/ingestion/monitor?minutes=1..1440 returns totals, average and peak events per second, a zero-filled per-minute series, senders and lag since the last stored event; console page Data Ingestion draws the same series (checked in headless Chrome against real traffic: 2 batches accepted, 4 rate-limited, 1 invalid, 1 duplicate all matched the endpoint); no measurable cost (67k events/s with recording on). Not yet: collection is synchronous so there is no backlog to show and no lag for streaming (E19-4); no Prometheus export of these counters; no retention on the stats table; bars are per minute even for a 24 h window"),
    "E18-6": ("partial", "GET /v1/sources/health derives healthy, stale (24 h without data), failing, paused or never_synced from the ingestion pipeline's runs, the landed records and the last connection test; a failure shows its source (run or test) and message; console shows it on the list and source page. Tested for state precedence and never_synced/paused; a failed-run reason is not covered by an integration test"),
    "E18-7": ("partial", "POST /v1/sources/{name}/pause and /resume (audited) stop promotion (PLAT-DSRC-002) and the schedules of dependent pipelines, resuming only what pausing stopped; GET /v1/sources/{name}/impact lists dependents (generated ingestion pipeline, or any pipeline using a secret reference of the source), their schedules and waiting jobs; console Disconnect shows that list before it deletes. Tested end to end (migration 21). Dependence is by secret reference, so a pipeline using the same database through another reference is not found; plan and the connection test are not blocked while paused"),
    "E17-7": ("partial", "GET /v1/activity merges audit events (changes, refusals, failures; reads and names excluded), failed ingestion syncs with their reason, and open failed records from the last 24 h per source; newest first; shown on the Overview page. Computed on request, so a failure appears at once. Not yet: no push or email notifications, no per-user read state, the audit entries are not filtered by workspace, and a quality breach is only 'records waiting', not a score threshold"),
    "E18-5": ("partial", "console wizard at #/connect (link on Data Sources): details, secret reference and table, then save and test in one step; refuses a missing name, an inline password or no table before sending; a failed test shows each check with its remediation and the source stays saved for a retry; checked in headless Chrome (validation messages, failing test for an unset secret, source listed as failing). PostgreSQL only; no per-connector forms for the others, no automated browser test in CI"),
    "E19-7": ("partial", "NOT started, needs a decision: the landing table is emptied after promotion and failed values are kept masked on purpose, so there is nothing to reprocess from. A dead-letter queue and E22-6 reprocess need the raw failed row kept (with its personal data, under retention and access rules) or the source re-read; the founder should choose"),
    "E23-1": ("done", "crates/control query.rs: nested and/or/not filters as JSON over the 17 model fields, operators eq ne gt gte lt lte in contains starts_with is_null, compiled to one SQL condition; field names come only from the model's static list and every value is a bound, typed parameter (never in the SQL text; LIKE wildcards escaped); limits of 6 levels, 100 conditions, 500 list values; personal-data fields can only be tested for presence unless the caller may reveal. Tested: unit tests, a seeded fuzz of 20,000 random filters (no panic, no value in the SQL, placeholders match parameters) and, against PostgreSQL, correct counts, workspace isolation and 300 random filters all accepted by the database. No endpoint yet (E23-2); no index tuning, so speed at 10M is E23-7"),
    "E23-2": ("partial", "POST /v1/customers/search: E23-1 filter, sort on any non-personal field or the id, limit up to 500, opaque cursor tied to its sort, optional exact total; results masked. Order is total (ties break on the id, missing values last both ways); tested by paging a 30-profile set with repeats and gaps at sizes 1 to 30 and comparing with the one-page order, plus filtered paging, workspace isolation and refusals. Measured on 1,000,000 synthetic profiles (plain SQL against a local PostgreSQL, not through the API): filter + id order 0.2 ms (rare filter that matches nothing: 208 ms, a full primary-key scan), sort on a profile attribute 326 ms (0.27 ms with a matching expression index, 47 MB per index), filtered count 105 ms; so 10M would be about 10x for the unindexed paths and misses the 2 s target for sorts and counts until E23-7 adds indexes; a GIN index was not used by the planner. Not yet: the total is an exact count, not an estimate, so it is slow at 10M (E23-7); no index tuned for sorts; no revealing filter for admins"),
    "E23-3": ("partial", "saved searches (migration 22, row-level security): PUT/GET/DELETE /v1/searches/{name}, GET /v1/searches, POST /v1/searches/{name}/run with paging; private to the owner until shared with the workspace; only the owner or an admin changes or deletes (403 otherwise; an admin's edit keeps the owner); the definition is checked on save so a stored search always compiles; saving and deleting need engineer and are audited. Tested against PostgreSQL (visibility, ownership, workspace isolation, run) and by the route/role matrix. Not yet: no API-level test of the run endpoint, no search folders or tags, no console (E23-4)"),
    "E23-4": ("partial", "Customer Explorer page (#/customers, in the Workspace menu): filter builder with AND conditions per field and type-aware operators, sort and direction, column chooser, Load more paging with the exact total, save and re-run named searches (share option for engineers). Personal fields offer only 'is empty' and results are masked (checked: no clear email in the page). Driven in headless Chrome against 60 profiles: paging 50 then 60, filter and sort, save, reload saved, no page errors. Not yet: no virtual scrolling (pages are loaded 50 at a time and kept in the page), no OR groups or nesting in the builder (the API supports them), no row click to Customer 360 (E24), no automated browser test in CI"),
    "E24-1": ("partial", "GET /v1/customers/{id}/aggregate: all 17 model attributes, masked, with classification and where each came from (source, record and the survivorship rule, or 'direct' for a value written to the profile; none when nobody supplied it); follows merged ids; tested for origin, masking, an empty attribute and a missing customer; the source/rule case is covered through identity_of's provenance test. Not yet: no per-attribute change history, no API test of a source-sourced attribute through the aggregate itself"),
    "E24-2": ("partial", "the timeline GET /v1/customers/{id}/events now filters by type and from-time and pages by (time, id) so events sharing a second are never skipped or repeated (tested: 9 events with 7 tied, pages of 2, each exactly once); each event shows its source. Not measured at 1M events for one customer (the (workspace, profile, ts) index is there but the keyset condition on (ts, id) was not timed); no event inspector in the console (E24-7)"),
    "E24-3": ("partial", "GET /v1/customers/{id}/identity/graph: nodes (profile, source records, merged profiles) and edges with rule, confidence (1.0: only exact-key rules exist) and a plain explanation; merges show a key fingerprint, never the key; merges refused for conflicting birth dates are listed apart. Tested on the two-record merge case. Not yet: confidence is constant until probabilistic matching (E21-5) exists, and the graph is one hop from the surviving profile"),
    "E24-4": ("partial", "Consent per purpose with an append-only history (who, why, when); a repeat writes nothing; GET and PUT routes, audited. Search filters take a consent condition, so a withdrawal leaves a segment at once. Not yet: console tab, preference centre, import of consent from sources."),
    "E24-5": ("partial", "Customer page at #/customer/<id> opened from the Explorer: tabs Profile (with where each value came from), Timeline (paged), Identity (edges with rule, confidence, reason; refused merges), Consent (grant or withdraw, history). Checked by hand in headless Chrome, not in CI."),
    "E24-8": ("partial", "Admin-only reveal on the Profile tab asks for a reason of at least 8 characters, is logged by the API, and the values stay on screen until reload. Not yet: automatic re-masking after a timer."),
    "E21-1": ("done", "05_ADR/ADR-0014-Identity-Resolution.md, accepted by engineering; the founder decision on probabilistic matching (E21-5) stays open"),
    "E21-2": ("partial", "crates/control normalise.rs: email, phone to E.164 and address key, with golden tests for 14 regions; anything unsure is refused, not guessed. Phone rules are a table of 14 regions, not a full numbering-plan library; not yet applied during ingestion"),
    "E20-5": ("done", "GET/PUT /v1/sources/{name}/mapping/workbook: export a version as .xlsx, import one as a new version (only if changed); round trip keeps every link (tested); refusals list every reason; documented in docs/migration/MAPPING.md. Uses rust_xlsxwriter (passes cargo deny)"),
    "E20-4": ("partial", "console mapping editor on the source page: link columns, fill in suggestions (labelled, with confidence and reasons), preview first rows with personal values masked using the same checks as promotion, save a version. Checked in a browser at desktop and phone widths. Not yet: drag-to-link, derive and cast transforms, transform preview beyond typing, PostgreSQL sources only"),
    "E20-3": ("partial", "deterministic suggestions (names, types, sample values) with confidence and reasons, labelled as suggestions, no sample value returned; POST /v1/sources/{name}/mapping/suggest. Accuracy: 19 of 19 on 3 sets of my own (not independent data), so real-world accuracy is unmeasured; PostgreSQL only"),
    "E20-1": ("done", "customer_mappings: append-only versions per source, id column plus attribute-to-column map; plan records the version used (used_at); GET/PUT mapping and versions endpoints"),
    "E20-2": ("partial", "mapping checked against the model before storing (every reason listed) and compiled by the ingestion plan; source columns are not yet checked against the source schema; derive and cast transforms beyond the typed casts not yet available"),
    "E19-1": ("partial", "plan endpoint generates a platform/v2 pipeline (source, project, landing sink); run it with the CLI. PostgreSQL sources only; not yet registered or scheduled from the API"),
    "E19-2": ("partial", "promote validates and writes profiles, rejects with reasons, idempotent (tested); full reload of a table, no incremental watermark yet"),
    "E16-1": ("done", "ADR-0013"),
    "E16-2": ("done", "crates/control customers.rs; schemas/customer-v1.schema.json (generated, checked in a test)"),
    "E16-3": ("partial", "store, upsert, paging done; p95 0.54 ms at 1M profiles; 10M not yet measured"),
    "E16-5": ("done", "pii attributes masked in every response; no reveal path yet"),
    "E16-4": ("partial", "customer_events partitioned by day (created on first write), idempotent append, per-customer timeline, retention by dropping day partitions, RLS; Parquet archive not yet"),
    "E16-6": ("done", "GET list/one, PUT one, POST /v1/customers/batch (partial success), ETag, cursor paging; in openapi.json and the role matrix"),
    "E16-7": ("done", "control::customers::synthetic; 32k profiles/s load"),
    "E18-1": ("done", "data_sources table (RLS), PUT/GET/DELETE /v1/sources, inline credentials refused (PLAT-SECRET-001/002), source.* audited"),
    "E18-2": ("done", "POST /v1/sources/{name}/test: secrets, connect, read; stable codes PLAT-DSRC-102/103, PLAT-PG-001; PostgreSQL and file sources; other connectors answer PLAT-DSRC-100"),
    "E18-3": ("partial", "GET /v1/sources/{name}/schema for PostgreSQL; no samples yet; MySQL, SQL Server, CSV/SFTP not yet"),
    "E17-1": ("done", "console navigation filtered by role; Overview, Data Sources routes; jump palette uses the same list"),
    "E17-5": ("done", "GET /v1/overview from real tables (profiles, sources, runs, checklist); platform-wide vs workspace counts labelled"),
    "E17-6": ("done", "Overview page: KPI tiles and setup checklist. The activity feed is E17-7"),
    "E18-4": ("partial", "sources list and detail page with test and schema; filters and detail drawer not yet"),
    "E17-2": ("done", "row-level security FORCEd on customer_profiles and data_sources; tested through a raw connection; holds only when the platform connects as an ordinary role, which Overview reports (isolation_enforced)"),
    "E17-3": ("done", "permission matrix: customer write and segment.publish need engineer, pii.reveal and export need admin, a write key (collector) holds none; tested for every role in auth.rs; roles reach the OIDC claim map as before, so no new claims. The two new permissions guard routes that do not exist yet (segments E25, exports E23-5), which must use them; export of unmasked data will also need pii.reveal"),
    "E17-4": ("done", "admin-only reveal with a reason of 8+ characters; denied attempts and reveals are audited; no value in the log"),
}

def totals():
    by_rel = {r[0]: 0 for r in RELEASES}
    by_epic = {}
    for eid, _n, _p, items in EPICS:
        by_epic[eid] = sum(i[2] for i in items)
        for i in items:
            by_rel[i[3]] += i[2]
    return by_rel, by_epic

if __name__ == "__main__":
    r, e = totals()
    print(json.dumps({"by_release": r, "by_epic": e, "total": sum(r.values()), "stories": sum(len(x[3]) for x in EPICS)}, indent=1))
