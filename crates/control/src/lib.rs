//! The control plane (E9-1, E9-3, E9-4) on `PostgreSQL`: a registry of
//! pipeline versions, a scheduler that turns cron schedules into jobs, and a
//! job queue that workers claim with leases.
//!
//! * **Registry:** each registration of a changed document is a new
//!   version; jobs run the version they were queued with.
//! * **Scheduler:** cron in the schedule's IANA time zone (daylight saving
//!   handled), at most one active scheduler (advisory lock), and a misfire
//!   policy for fire times it missed: `run_once`, `catch_up` or `skip`. A
//!   fire time becomes one job, never two (unique per pipeline and time).
//! * **Queue:** workers claim with `FOR UPDATE SKIP LOCKED` under a lease
//!   that heartbeats extend. A worker that dies loses its lease and the job
//!   is queued again. Failures retry with exponential backoff up to the
//!   schedule's limit. One job per pipeline runs at a time, and a job waits
//!   until every `depends_on` pipeline has succeeded for the same fire time.
//!
//! * **Runs:** each job records its run id, row counts and timings; a
//!   succeeded job keeps its evidence bundle as artifacts.
//! * **Catalog:** datasets, owners, classification, schemas, the runs that
//!   touched them, and dataset and column lineage (E7-4, E7-5).
//! * **Customers:** profiles under the canonical customer model, with
//!   personal data classified and masked (E16).
//! * **Sources:** named connector configurations per workspace, holding
//!   secret references only (E18).
//! * **Audit:** an append-only, hash-chained log of privileged actions
//!   (E8-5).
//!
//! Every table lives in one schema (default `cdp_control`), created and
//! migrated on connect.
pub mod accounts;
pub mod activity;
pub mod activity_delivery;
pub mod agents;
pub mod anomalies;
pub mod appearance;
pub mod archive;
pub mod audience_delivery;
pub mod audiences;
pub mod audit;
pub mod backfills;
pub mod bulk;
pub mod catalog;
pub mod client_identity;
pub mod configcode;
pub mod consent;
pub mod customer_keys;
pub mod customers;
pub mod customfields;
pub mod devices;
pub mod erasure;
pub mod erasure_requests;
pub mod event_refresh;
pub mod events;
pub mod exports;
pub mod feed;
pub mod fleet;
pub mod groups;
pub mod identity;
pub mod ingest;
pub mod ingestlog;
pub mod job_defs;
pub mod lifecycle;
pub mod machines;
pub mod mappings;
pub mod matching;
pub mod matchqueue;
pub mod metrics;
pub mod normalise;
pub mod overview;
pub mod privacy;
pub mod profile;
pub mod quality;
pub mod quarantine;
pub mod query;
pub mod queue;
pub mod refresh;
pub mod registry;
pub mod retention;
pub mod rule_expr;
pub mod rules;
pub mod runs;
pub mod schedule;
pub mod scim;
pub mod searches;
pub mod segments;
pub mod segsnap;
pub mod sources;
pub mod streams;
pub mod subject_requests;
pub mod suggest;
pub mod suggestlog;
pub mod tracking;
pub mod traits;
pub mod transforms;
pub mod usage;
pub mod writekeys;

use platform_core::Diagnostic;
use postgres::Client;

pub(crate) fn db_error(what: &str, error: &postgres::Error) -> Diagnostic {
    Diagnostic::invalid(
        "control",
        format!(
            "{what}: {}",
            platform_core::redact(
                &error
                    .as_db_error()
                    .map_or_else(|| error.to_string(), |db| db.message().to_owned())
            )
        ),
    )
    .with_code("PLAT-CTL-001")
}

/// The key a pipeline is stored under. A customer's pipelines are `<workspace>/<name>`; those of the
/// `default` workspace keep their plain name, so existing installs and their documents do not change
/// (E36-2). Names are identifiers (no `/`), so no two customers' keys can collide.
#[must_use]
pub fn pipeline_key(workspace: &str, name: &str) -> String {
    if workspace == "default" {
        name.to_owned()
    } else {
        format!("{workspace}/{name}")
    }
}

/// The workspace a pipeline key belongs to.
#[must_use]
pub fn key_workspace(key: &str) -> &str {
    key.split_once('/').map_or("default", |(w, _)| w)
}

/// The name a pipeline key shows to its customer.
#[must_use]
pub fn key_name(key: &str) -> &str {
    key.split_once('/').map_or(key, |(_, n)| n)
}

/// The control database.
pub struct Control {
    client: Client,
    schema: String,
    /// The customer the audit entries of [`Control::audit`] belong to (E36-2).
    audit_workspace: String,
}

/// Every migration, in order. Never edit one that has shipped.
const MIGRATIONS: &[&str] = &[
    r"
CREATE TABLE {s}.pipelines (
    name text PRIMARY KEY,
    version integer NOT NULL,
    hash text NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE {s}.pipeline_versions (
    name text NOT NULL REFERENCES {s}.pipelines (name) ON DELETE CASCADE,
    version integer NOT NULL,
    yaml text NOT NULL,
    hash text NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (name, version)
);
CREATE TABLE {s}.schedules (
    pipeline text PRIMARY KEY REFERENCES {s}.pipelines (name) ON DELETE CASCADE,
    cron text NOT NULL,
    timezone text NOT NULL,
    misfire text NOT NULL,
    depends_on text[] NOT NULL DEFAULT '{}',
    max_attempts integer NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    next_fire_at timestamptz NOT NULL
);
CREATE TABLE {s}.jobs (
    id bigserial PRIMARY KEY,
    pipeline text NOT NULL REFERENCES {s}.pipelines (name) ON DELETE CASCADE,
    version integer NOT NULL,
    scheduled_for timestamptz NOT NULL,
    reason text NOT NULL,
    depends_on text[] NOT NULL DEFAULT '{}',
    state text NOT NULL DEFAULT 'queued'
        CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    attempts integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL,
    run_after timestamptz NOT NULL DEFAULT now(),
    lease_owner text,
    lease_until timestamptz,
    heartbeat_at timestamptz,
    run_id text,
    rows_written bigint,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    UNIQUE (pipeline, scheduled_for)
);
CREATE INDEX jobs_queued ON {s}.jobs (run_after, id) WHERE state = 'queued';
CREATE INDEX jobs_running ON {s}.jobs (lease_until) WHERE state = 'running';
",
    r"
ALTER TABLE {s}.jobs ADD COLUMN rows_read bigint;
CREATE TABLE {s}.artifacts (
    job_id bigint NOT NULL REFERENCES {s}.jobs (id) ON DELETE CASCADE,
    name text NOT NULL,
    media_type text NOT NULL,
    content text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, name)
);
",
    r"
CREATE TABLE {s}.audit_log (
    id bigserial PRIMARY KEY,
    at timestamptz NOT NULL,
    actor text NOT NULL,
    role text,
    action text NOT NULL,
    resource text NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('allowed', 'denied', 'succeeded', 'failed')),
    detail text,
    source text NOT NULL,
    hash text NOT NULL
);
CREATE INDEX audit_log_actor ON {s}.audit_log (actor, id);
CREATE FUNCTION {s}.audit_log_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the audit log is append-only';
END
$$;
CREATE TRIGGER audit_log_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON {s}.audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION {s}.audit_log_append_only();
",
    r"
CREATE TABLE {s}.datasets (
    id bigserial PRIMARY KEY,
    namespace text NOT NULL,
    name text NOT NULL,
    connector text,
    owner text,
    description text,
    tags text[] NOT NULL DEFAULT '{}',
    classification jsonb NOT NULL DEFAULT '{}',
    schema jsonb,
    first_seen timestamptz NOT NULL DEFAULT now(),
    last_seen timestamptz NOT NULL DEFAULT now(),
    UNIQUE (namespace, name)
);
CREATE TABLE {s}.dataset_runs (
    dataset_id bigint NOT NULL REFERENCES {s}.datasets (id) ON DELETE CASCADE,
    job_id bigint NOT NULL REFERENCES {s}.jobs (id) ON DELETE CASCADE,
    pipeline text NOT NULL,
    role text NOT NULL CHECK (role IN ('input', 'output')),
    rows bigint,
    at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset_id, job_id, role)
);
CREATE INDEX dataset_runs_recent ON {s}.dataset_runs (dataset_id, at DESC);
CREATE TABLE {s}.dataset_lineage (
    input_id bigint NOT NULL REFERENCES {s}.datasets (id) ON DELETE CASCADE,
    output_id bigint NOT NULL REFERENCES {s}.datasets (id) ON DELETE CASCADE,
    pipeline text NOT NULL,
    last_job bigint,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (input_id, output_id, pipeline)
);
CREATE INDEX dataset_lineage_down ON {s}.dataset_lineage (output_id);
CREATE TABLE {s}.column_lineage (
    output_id bigint NOT NULL REFERENCES {s}.datasets (id) ON DELETE CASCADE,
    output_column text NOT NULL,
    input_id bigint NOT NULL REFERENCES {s}.datasets (id) ON DELETE CASCADE,
    input_column text NOT NULL,
    derivation text NOT NULL,
    pipeline text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (output_id, output_column, input_id, input_column, pipeline)
);
",
    r"
ALTER TABLE {s}.jobs ADD COLUMN bytes_written bigint;
CREATE INDEX jobs_finished ON {s}.jobs (pipeline, state, finished_at);
",
    r"
ALTER TABLE {s}.jobs ADD COLUMN parameters jsonb NOT NULL DEFAULT '{}';
",
    r"
ALTER TABLE {s}.pipeline_versions ADD COLUMN promoted_from text;
",
    r"
CREATE TABLE {s}.job_logs (
    id bigserial PRIMARY KEY,
    job_id bigint NOT NULL REFERENCES {s}.jobs (id) ON DELETE CASCADE,
    at timestamptz NOT NULL DEFAULT now(),
    level text NOT NULL,
    message text NOT NULL
);
CREATE INDEX job_logs_job ON {s}.job_logs (job_id, id);
",
    r"
CREATE TABLE {s}.customer_profiles (
    workspace text NOT NULL,
    profile_id text NOT NULL,
    attributes jsonb NOT NULL,
    version integer NOT NULL DEFAULT 1,
    synthetic boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, profile_id)
);
",
    // Workspace isolation (E17-2): the database refuses rows outside the
    // workspace a connection has set, even for the table owner (FORCE). A
    // connection that sets none sees nothing.
    r"
ALTER TABLE {s}.customer_profiles ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.customer_profiles FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.customer_profiles
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Data sources (E18-1): named connector configurations per workspace.
    r"
CREATE TABLE {s}.data_sources (
    workspace text NOT NULL,
    name text NOT NULL,
    connector text NOT NULL,
    config jsonb NOT NULL,
    description text,
    owner text,
    paused boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    last_test jsonb,
    PRIMARY KEY (workspace, name)
);
ALTER TABLE {s}.data_sources ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.data_sources FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.data_sources
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // The event store (E16-4): append-only, one partition per day, created on
    // first write. The primary key repeats the partition column.
    r"
CREATE TABLE {s}.customer_events (
    workspace text NOT NULL,
    event_id text NOT NULL,
    ts timestamptz NOT NULL,
    profile_id text NOT NULL,
    kind text NOT NULL,
    properties jsonb NOT NULL DEFAULT '{}',
    source text,
    PRIMARY KEY (workspace, event_id, ts)
) PARTITION BY RANGE (ts);
CREATE INDEX customer_events_profile ON {s}.customer_events (workspace, profile_id, ts DESC);
ALTER TABLE {s}.customer_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.customer_events FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.customer_events
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Rows an ingestion refused (E19-2): the reasons and the row, to correct
    // and reprocess. Isolated like the other customer tables.
    r"
CREATE TABLE {s}.customer_rejects (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    source text NOT NULL,
    profile_id text NOT NULL,
    reasons jsonb NOT NULL,
    row_data jsonb NOT NULL,
    at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE {s}.customer_rejects ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.customer_rejects FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.customer_rejects
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Mapping versions (E20-1): append-only; a version is never rewritten.
    r"
CREATE TABLE {s}.customer_mappings (
    workspace text NOT NULL,
    source text NOT NULL,
    version integer NOT NULL,
    id_column text NOT NULL,
    mapping jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    used_at timestamptz,
    PRIMARY KEY (workspace, source, version)
);
ALTER TABLE {s}.customer_mappings ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.customer_mappings FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.customer_mappings
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Identity resolution (E21-3, ADR-0014). Source records, the hashed match
    // keys that link them, the aliases of merged profile ids, the keys too
    // widely shared to link anyone, and an append-only log of every decision.
    // All isolated by workspace.
    r"
CREATE TABLE {s}.customer_records (
    workspace text NOT NULL,
    source text NOT NULL,
    record_id text NOT NULL,
    profile_id text NOT NULL,
    attributes jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, source, record_id)
);
CREATE INDEX customer_records_profile ON {s}.customer_records (workspace, profile_id);
CREATE TABLE {s}.identity_keys (
    workspace text NOT NULL,
    kind text NOT NULL,
    key_hash text NOT NULL,
    source text NOT NULL,
    record_id text NOT NULL,
    PRIMARY KEY (workspace, kind, key_hash, source, record_id)
);
CREATE INDEX identity_keys_record ON {s}.identity_keys (workspace, source, record_id);
CREATE TABLE {s}.profile_aliases (
    workspace text NOT NULL,
    alias_id text NOT NULL,
    profile_id text NOT NULL,
    PRIMARY KEY (workspace, alias_id)
);
CREATE TABLE {s}.identity_oversized (
    workspace text NOT NULL,
    kind text NOT NULL,
    key_hash text NOT NULL,
    records bigint NOT NULL,
    first_seen timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, kind, key_hash)
);
CREATE TABLE {s}.identity_merges (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    at timestamptz NOT NULL DEFAULT now(),
    action text NOT NULL,
    rule text NOT NULL,
    key_hash text,
    survivor text NOT NULL,
    absorbed text,
    members jsonb NOT NULL DEFAULT '[]'
);
CREATE INDEX identity_merges_workspace ON {s}.identity_merges (workspace, id);
CREATE FUNCTION {s}.identity_merges_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the identity decision log is append-only';
END
$$;
CREATE TRIGGER identity_merges_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON {s}.identity_merges
    FOR EACH STATEMENT EXECUTE FUNCTION {s}.identity_merges_append_only();
ALTER TABLE {s}.customer_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.customer_records FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.customer_records
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.identity_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.identity_keys FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.identity_keys
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.profile_aliases ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.profile_aliases FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.profile_aliases
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.identity_oversized ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.identity_oversized FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.identity_oversized
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.identity_merges ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.identity_merges FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.identity_merges
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    r"
CREATE TABLE {s}.survivorship_rules (
    workspace text NOT NULL,
    attribute text NOT NULL,
    strategy text NOT NULL,
    sources jsonb NOT NULL DEFAULT '[]',
    PRIMARY KEY (workspace, attribute)
);
ALTER TABLE {s}.survivorship_rules ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.survivorship_rules FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.survivorship_rules
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.customer_profiles ADD COLUMN provenance jsonb NOT NULL DEFAULT '{}';
",
    // Quarantine store (E22-4): one open row per failed record, with what
    // failed (masked), a status and a dismiss note.
    r"
DELETE FROM {s}.customer_rejects a USING {s}.customer_rejects b
    WHERE a.profile_id <> '' AND a.workspace = b.workspace AND a.source = b.source
      AND a.profile_id = b.profile_id AND a.id < b.id;
ALTER TABLE {s}.customer_rejects
    ADD COLUMN status text NOT NULL DEFAULT 'open',
    ADD COLUMN failed_values jsonb NOT NULL DEFAULT '{}',
    ADD COLUMN note text,
    ADD COLUMN closed_at timestamptz;
CREATE UNIQUE INDEX customer_rejects_record ON {s}.customer_rejects (workspace, source, profile_id)
    WHERE profile_id <> '';
",
    // Rules switched on for a source (E22-3).
    r"
CREATE TABLE {s}.source_rules (
    workspace text NOT NULL,
    source text NOT NULL,
    rule text NOT NULL,
    PRIMARY KEY (workspace, source, rule)
);
ALTER TABLE {s}.source_rules ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.source_rules FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.source_rules
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Write keys (E19-3): event-only credentials, stored as hashes.
    r"
CREATE TABLE {s}.write_keys (
    id text PRIMARY KEY,
    workspace text NOT NULL,
    key_hash text NOT NULL UNIQUE,
    name text NOT NULL,
    rate_per_sec integer NOT NULL,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);
CREATE INDEX write_keys_workspace ON {s}.write_keys (workspace, created_at DESC);
",
    // What each ingestion channel took in, per minute and sender (E19-5).
    r"
CREATE TABLE {s}.ingest_stats (
    workspace text NOT NULL,
    minute timestamptz NOT NULL,
    channel text NOT NULL,
    actor text NOT NULL,
    batches bigint NOT NULL DEFAULT 0,
    accepted bigint NOT NULL DEFAULT 0,
    duplicates bigint NOT NULL DEFAULT 0,
    invalid_batches bigint NOT NULL DEFAULT 0,
    rate_limited bigint NOT NULL DEFAULT 0,
    refused_events bigint NOT NULL DEFAULT 0,
    last_at timestamptz NOT NULL,
    PRIMARY KEY (workspace, minute, channel, actor)
);
ALTER TABLE {s}.ingest_stats ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.ingest_stats FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.ingest_stats
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Pausing a source remembers which schedules it stopped (E18-7).
    r"
ALTER TABLE {s}.data_sources
    ADD COLUMN paused_at timestamptz,
    ADD COLUMN paused_by text,
    ADD COLUMN paused_schedules jsonb NOT NULL DEFAULT '[]';
",
    // Saved searches (E23-3): a filter and a sort kept under a name, private
    // to the owner or shared with the workspace.
    r"
CREATE TABLE {s}.saved_searches (
    workspace text NOT NULL,
    name text NOT NULL,
    owner text NOT NULL,
    shared boolean NOT NULL DEFAULT false,
    description text,
    definition jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, name)
);
ALTER TABLE {s}.saved_searches ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.saved_searches FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.saved_searches
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Consent and preferences (E24-4): the current state per customer and
    // purpose, and an append-only history of every change.
    r"
CREATE TABLE {s}.consent_records (
    workspace text NOT NULL,
    profile_id text NOT NULL,
    purpose text NOT NULL,
    status text NOT NULL CHECK (status IN ('granted', 'withdrawn')),
    changed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, profile_id, purpose)
);
CREATE TABLE {s}.consent_history (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    profile_id text NOT NULL,
    purpose text NOT NULL,
    status text NOT NULL,
    at timestamptz NOT NULL DEFAULT now(),
    actor text NOT NULL,
    reason text
);
CREATE INDEX consent_history_profile ON {s}.consent_history (workspace, profile_id, id DESC);
ALTER TABLE {s}.consent_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.consent_records FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.consent_records
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.consent_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.consent_history FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.consent_history
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
CREATE FUNCTION {s}.consent_history_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'consent_history is append-only';
END;
$$;
CREATE TRIGGER consent_history_no_change BEFORE UPDATE OR DELETE ON {s}.consent_history
    FOR EACH ROW EXECUTE FUNCTION {s}.consent_history_append_only();
",
    // Segments (E25): a named, versioned filter. Editing makes a new version;
    // publishing picks the one that is evaluated. Membership is a table, and
    // every entry and exit is logged.
    r"
CREATE TABLE {s}.segments (
    workspace text NOT NULL, name text NOT NULL,
    description text, owner text NOT NULL,
    version integer NOT NULL, published_version integer,
    published_by text, published_at timestamptz,
    evaluated_at timestamptz, member_count bigint,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, name)
);
CREATE TABLE {s}.segment_versions (
    workspace text NOT NULL, name text NOT NULL, version integer NOT NULL,
    definition jsonb NOT NULL, created_by text NOT NULL, note text,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, name, version)
);
CREATE TABLE {s}.segment_members (
    workspace text NOT NULL, segment text NOT NULL, profile_id text NOT NULL,
    entered_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, segment, profile_id)
);
CREATE TABLE {s}.segment_history (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL, segment text NOT NULL, profile_id text NOT NULL,
    change text NOT NULL CHECK (change IN ('entered', 'exited')),
    version integer NOT NULL, at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX segment_history_segment ON {s}.segment_history (workspace, segment, id DESC);
CREATE FUNCTION {s}.segment_log_append_only() RETURNS trigger LANGUAGE plpgsql AS $f$
BEGIN RAISE EXCEPTION 'segment versions and history are append-only'; END $f$;
CREATE TRIGGER segment_versions_no_change BEFORE UPDATE OR DELETE ON {s}.segment_versions
    FOR EACH ROW EXECUTE FUNCTION {s}.segment_log_append_only();
CREATE TRIGGER segment_history_no_change BEFORE UPDATE OR DELETE ON {s}.segment_history
    FOR EACH ROW EXECUTE FUNCTION {s}.segment_log_append_only();
ALTER TABLE {s}.segments ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.segments FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.segments
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.segment_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.segment_versions FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.segment_versions
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.segment_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.segment_members FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.segment_members
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.segment_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.segment_history FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.segment_history
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Audiences (E26): a segment sent to a destination for one consent
    // purpose. The members table is what the destination holds now; each sync
    // writes only the differences, and they are kept.
    r"
CREATE TABLE {s}.audiences (
    workspace text NOT NULL, name text NOT NULL,
    description text, owner text NOT NULL,
    segment text NOT NULL, purpose text NOT NULL, destination jsonb NOT NULL,
    version integer NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, name)
);
CREATE TABLE {s}.audience_versions (
    workspace text NOT NULL, name text NOT NULL, version integer NOT NULL,
    segment text NOT NULL, purpose text NOT NULL, destination jsonb NOT NULL,
    created_by text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, name, version)
);
CREATE TABLE {s}.audience_members (
    workspace text NOT NULL, audience text NOT NULL, profile_id text NOT NULL,
    PRIMARY KEY (workspace, audience, profile_id)
);
CREATE TABLE {s}.audience_syncs (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL, audience text NOT NULL, version integer NOT NULL,
    idempotency_key text, requested_by text NOT NULL,
    status text NOT NULL CHECK (status IN ('succeeded', 'failed')),
    started_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz,
    segment_evaluated_at timestamptz,
    in_segment bigint, eligible bigint, excluded_no_consent bigint,
    added bigint, removed bigint, held bigint,
    received bigint, reconciled boolean, error text
);
CREATE UNIQUE INDEX audience_syncs_key ON {s}.audience_syncs (workspace, audience, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
CREATE INDEX audience_syncs_audience ON {s}.audience_syncs (workspace, audience, id DESC);
CREATE TABLE {s}.audience_changes (
    sync_id bigint NOT NULL, workspace text NOT NULL, audience text NOT NULL,
    profile_id text NOT NULL, change text NOT NULL CHECK (change IN ('add', 'remove')),
    PRIMARY KEY (sync_id, profile_id)
);
CREATE TRIGGER audience_versions_no_change BEFORE UPDATE OR DELETE ON {s}.audience_versions
    FOR EACH ROW EXECUTE FUNCTION {s}.segment_log_append_only();
CREATE TRIGGER audience_changes_no_change BEFORE UPDATE OR DELETE ON {s}.audience_changes
    FOR EACH ROW EXECUTE FUNCTION {s}.segment_log_append_only();
ALTER TABLE {s}.audiences ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.audiences FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.audiences
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.audience_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.audience_versions FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.audience_versions
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.audience_members ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.audience_members FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.audience_members
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.audience_syncs ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.audience_syncs FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.audience_syncs
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.audience_changes ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.audience_changes FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.audience_changes
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Freshness SLA per source (E22-8): how many hours without data before the
    // source counts as late. Unset means the default of 24.
    r"
ALTER TABLE {s}.data_sources ADD COLUMN freshness_sla_hours integer
    CHECK (freshness_sla_hours IS NULL OR freshness_sla_hours BETWEEN 1 AND 720);
",
    // Unmerge (E21-7): two profiles an operator separated are never merged
    // again by matching. The pair is stored with the smaller id first.
    r"
CREATE TABLE {s}.identity_separations (
    workspace text NOT NULL,
    a text NOT NULL,
    b text NOT NULL,
    actor text NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, a, b),
    CHECK (a < b)
);
ALTER TABLE {s}.identity_separations ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.identity_separations FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.identity_separations
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Exports (E23-5): a file of customers built by a background job, kept
    // for a day. A clear (unmasked) export waits for an administrator.
    r"
CREATE TABLE {s}.exports (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    requested_by text NOT NULL,
    filter jsonb NOT NULL,
    columns jsonb NOT NULL,
    format text NOT NULL CHECK (format IN ('csv', 'jsonl')),
    include_pii boolean NOT NULL DEFAULT false,
    reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('awaiting_approval', 'queued', 'running', 'done', 'failed', 'rejected', 'expired')),
    approved_by text,
    rows bigint,
    content text,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    expires_at timestamptz
);
CREATE INDEX exports_workspace ON {s}.exports (workspace, id DESC);
ALTER TABLE {s}.exports ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.exports FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.exports
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Custom customer attributes (E20-7). The class is in the name (x_ open,
    // xp_ personal); the type cannot change once defined.
    r"
CREATE TABLE {s}.custom_attributes (
    workspace text NOT NULL,
    name text NOT NULL CHECK (name ~ '^xp?_[a-z0-9_]{1,45}$'),
    kind text NOT NULL CHECK (kind IN ('text', 'number', 'bool', 'date')),
    description text,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, name)
);
ALTER TABLE {s}.custom_attributes ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.custom_attributes FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.custom_attributes
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // 30: backfill requests (E19-6). A reload of a cursor range waits for an administrator.
    r"
CREATE TABLE {s}.backfill_requests (
    id bigserial PRIMARY KEY,
    pipeline text NOT NULL,
    range_from text NOT NULL,
    range_to text,
    reason text NOT NULL,
    requested_by text NOT NULL,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'approved', 'rejected', 'failed')),
    decided_by text,
    decided_at timestamptz,
    job_id bigint,
    error text,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX backfill_requests_recent ON {s}.backfill_requests (id DESC);
",
    // 31: which run loaded a source record (E24-9), so an attribute's lineage can open the run.
    r"
ALTER TABLE {s}.customer_records ADD COLUMN job_id bigint;
",
    // 32: erasure (E16-9). The record of an erasure holds a hash, never the id; the decision log
    // stays append-only except inside an erasure transaction, which may redact it.
    r"
CREATE TABLE {s}.erasure_log (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    subject_hash text NOT NULL,
    actor text NOT NULL,
    reason text NOT NULL,
    counts jsonb NOT NULL,
    at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX erasure_log_workspace ON {s}.erasure_log (workspace, id DESC);
CREATE OR REPLACE FUNCTION {s}.identity_merges_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND current_setting('cdp.erasing', true) = 'on' THEN
        RETURN NULL;
    END IF;
    RAISE EXCEPTION 'the identity decision log is append-only';
END
$$;
-- The histories that name a profile may be cleared of it, but only inside an erasure.
CREATE OR REPLACE FUNCTION {s}.consent_history_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' AND current_setting('cdp.erasing', true) = 'on' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'consent_history is append-only';
END;
$$;
CREATE OR REPLACE FUNCTION {s}.segment_log_append_only() RETURNS trigger LANGUAGE plpgsql AS $f$
BEGIN
    IF TG_OP = 'DELETE' AND current_setting('cdp.erasing', true) = 'on' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'segment versions and history are append-only';
END $f$;
",
    // Scheduled refresh of segments and audiences. The policy lets the scheduler (which sets
    // cdp.scheduler) read every workspace's schedules; nothing else.
    r"
CREATE TABLE {s}.refresh_schedules (
    workspace text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('segment', 'audience')),
    name text NOT NULL,
    cron text NOT NULL,
    timezone text NOT NULL DEFAULT 'UTC',
    enabled boolean NOT NULL DEFAULT true,
    next_fire_at timestamptz NOT NULL,
    last_run_at timestamptz,
    last_status text,
    last_error text,
    PRIMARY KEY (workspace, kind, name)
);
CREATE INDEX refresh_schedules_due ON {s}.refresh_schedules (next_fire_at) WHERE enabled;
ALTER TABLE {s}.refresh_schedules ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.refresh_schedules FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.refresh_schedules
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
",
    // A claimed refresh records when it started, so one lost to a crash is found.
    r"
ALTER TABLE {s}.refresh_schedules ADD COLUMN running_since timestamptz;
",
    // Scored matching and its review queue (E21-5, E21-6): thresholds and weights per
    // workspace, candidate pairs awaiting a person, and the labelled pairs that measure
    // precision and recall. Candidates and labels hold masked views and scores, never
    // raw personal values.
    r"
CREATE TABLE {s}.match_config (
    workspace text PRIMARY KEY,
    review double precision NOT NULL,
    auto double precision,
    weights jsonb NOT NULL,
    last_scan_at timestamptz,
    updated_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE {s}.match_candidates (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    a text NOT NULL,
    b text NOT NULL,
    score double precision NOT NULL,
    evidence jsonb NOT NULL,
    a_view jsonb NOT NULL,
    b_view jsonb NOT NULL,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'approved', 'rejected', 'merged_auto')),
    created_at timestamptz NOT NULL DEFAULT now(),
    decided_by text,
    decided_at timestamptz,
    note text,
    merge_id bigint,
    UNIQUE (workspace, a, b),
    CHECK (a < b)
);
CREATE INDEX match_candidates_queue ON {s}.match_candidates (workspace, status, score DESC, id);
CREATE TABLE {s}.match_labels (
    workspace text NOT NULL,
    a text NOT NULL,
    b text NOT NULL,
    is_match boolean NOT NULL,
    score double precision NOT NULL,
    source text NOT NULL CHECK (source IN ('review', 'import')),
    actor text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, a, b),
    CHECK (a < b)
);
ALTER TABLE {s}.match_config ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.match_config FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.match_config
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.match_candidates ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.match_candidates FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.match_candidates
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.match_labels ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.match_labels FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.match_labels
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // 36: identity settings per workspace (E21-3). Whether a promotion resolves rows into
    // clusters is a choice of the workspace, not of each call.
    "
CREATE TABLE {s}.identity_settings (
    workspace text PRIMARY KEY,
    resolve_on_promote boolean NOT NULL DEFAULT false,
    updated_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE {s}.identity_settings ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.identity_settings FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.identity_settings
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // 37: an export interrupted by a restart is found and run again (E23-5). The scheduler,
    // like for refreshes, may read every workspace's exports to do that; nothing else may.
    "
ALTER TABLE {s}.exports ADD COLUMN started_at timestamptz;
DROP POLICY workspace_isolation ON {s}.exports;
CREATE POLICY workspace_isolation ON {s}.exports
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
",
    // 38: quality scores kept over time (E22-2). One row per source per snapshot, only scores
    // and counts. The scheduler may list every workspace's sources, to snapshot them; it
    // can read them, not change them.
    "
CREATE TABLE {s}.quality_history (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    source text NOT NULL,
    taken_at timestamptz NOT NULL DEFAULT now(),
    overall double precision,
    scores jsonb NOT NULL
);
CREATE INDEX quality_history_source ON {s}.quality_history (workspace, source, taken_at DESC);
ALTER TABLE {s}.quality_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.quality_history FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.quality_history
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
CREATE POLICY scheduler_lists_sources ON {s}.data_sources FOR SELECT
    USING (current_setting('cdp.scheduler', true) = 'on');
",
    // 39: what changed on a profile, and when (E24-1). A trigger writes one row per change of a
    // profile's attributes: an open attribute with its old and new value, a personal one only
    // as 'changed' (no value is kept), so the history holds nothing erasure would have to mask.
    // It keeps the newest 200 changes per profile, and erasure deletes them.
    "
CREATE TABLE {s}.profile_changes (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    profile_id text NOT NULL,
    version integer NOT NULL,
    at timestamptz NOT NULL DEFAULT now(),
    changes jsonb NOT NULL
);
CREATE INDEX profile_changes_profile ON {s}.profile_changes (workspace, profile_id, id DESC);
ALTER TABLE {s}.profile_changes ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.profile_changes FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.profile_changes
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
CREATE FUNCTION {s}.log_profile_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    k text;
    diff jsonb := '{}'::jsonb;
    personal text[] := ARRAY['email','phone','first_name','last_name','birth_date','address_line','postal_code'];
BEGIN
    IF TG_OP = 'INSERT' THEN
        diff := jsonb_build_object('created', true);
    ELSE
        IF NEW.attributes IS NOT DISTINCT FROM OLD.attributes THEN
            RETURN NEW;
        END IF;
        FOR k IN SELECT jsonb_object_keys(OLD.attributes || NEW.attributes) LOOP
            IF OLD.attributes -> k IS DISTINCT FROM NEW.attributes -> k THEN
                IF k = ANY(personal) OR left(k, 3) = 'xp_' THEN
                    diff := diff || jsonb_build_object(k, jsonb_build_object('changed', true));
                ELSE
                    diff := diff || jsonb_build_object(k, jsonb_build_object('from', OLD.attributes -> k, 'to', NEW.attributes -> k));
                END IF;
            END IF;
        END LOOP;
    END IF;
    INSERT INTO {s}.profile_changes (workspace, profile_id, version, changes) VALUES (NEW.workspace, NEW.profile_id, NEW.version, diff);
    DELETE FROM {s}.profile_changes WHERE workspace = NEW.workspace AND profile_id = NEW.profile_id
        AND id < (SELECT id FROM {s}.profile_changes WHERE workspace = NEW.workspace AND profile_id = NEW.profile_id
                  ORDER BY id DESC OFFSET 199 LIMIT 1);
    RETURN NEW;
END
$$;
CREATE TRIGGER profile_changes_log AFTER INSERT OR UPDATE ON {s}.customer_profiles
    FOR EACH ROW EXECUTE FUNCTION {s}.log_profile_change();
",
    // Segment snapshots (E25-8): a count and a digest of a segment's members at a moment, and
    // the last history row then, to reconcile the entry and exit log against.
    r"
CREATE TABLE {s}.segment_snapshots (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL, segment text NOT NULL,
    version integer NOT NULL, member_count bigint NOT NULL, digest text NOT NULL,
    history_id bigint NOT NULL, taken_by text NOT NULL,
    taken_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX segment_snapshots_segment ON {s}.segment_snapshots (workspace, segment, id DESC);
ALTER TABLE {s}.segment_snapshots ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.segment_snapshots FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.segment_snapshots
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Segment review (E25-7): a second person looks at a version before it goes live.
    r"
CREATE TABLE {s}.segment_reviews (
    workspace text NOT NULL, segment text NOT NULL, version integer NOT NULL,
    reviewer text NOT NULL, note text,
    reviewed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, segment, version, reviewer)
);
ALTER TABLE {s}.segment_reviews ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.segment_reviews FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.segment_reviews
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Incremental segment evaluation (E25-2): which version the members were last computed for,
    // when the last full pass was (one a day is forced), and an index to find the profiles written since.
    r"
ALTER TABLE {s}.segments ADD COLUMN evaluated_version integer, ADD COLUMN full_evaluated_at timestamptz;
CREATE INDEX customer_profiles_updated ON {s}.customer_profiles (workspace, updated_at);
",
    // Warn mode for a rule (E22-3): a row that breaks a warn rule still lands; the warning is kept.
    r"
ALTER TABLE {s}.source_rules ADD COLUMN mode text NOT NULL DEFAULT 'fail' CHECK (mode IN ('fail', 'warn'));
CREATE TABLE {s}.customer_warnings (
    workspace text NOT NULL,
    source text NOT NULL,
    profile_id text NOT NULL,
    reasons jsonb NOT NULL,
    at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, source, profile_id)
);
ALTER TABLE {s}.customer_warnings ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.customer_warnings FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.customer_warnings
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Profiling history (E22-7): per attribute the fill rate and distinct count at a moment; no values.
    r"
CREATE TABLE {s}.profile_history (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    taken_at timestamptz NOT NULL DEFAULT now(),
    profiles bigint NOT NULL,
    sampled boolean NOT NULL,
    attributes jsonb NOT NULL
);
CREATE INDEX profile_history_by_ws ON {s}.profile_history (workspace, id DESC);
ALTER TABLE {s}.profile_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.profile_history FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.profile_history
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Ingestion counters for the metrics endpoint and its retention (E19-5): the scheduler and
    // the scrape read every workspace's rows, as for schedules; nothing else does.
    r"
DROP POLICY workspace_isolation ON {s}.ingest_stats;
CREATE POLICY workspace_isolation ON {s}.ingest_stats
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
",
    // A write key may be limited to some event types (E19-3); none listed means any.
    r"
ALTER TABLE {s}.write_keys ADD COLUMN kinds text[] NOT NULL DEFAULT '{}';
",
    // Which activity each person has seen (E17-7): one marker per person and workspace.
    r"
CREATE TABLE {s}.activity_seen (
    workspace text NOT NULL,
    subject text NOT NULL,
    seen_at timestamptz NOT NULL,
    PRIMARY KEY (workspace, subject)
);
ALTER TABLE {s}.activity_seen ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.activity_seen FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.activity_seen
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Parquet archives of old event days (E16-4): one file per workspace and day.
    r"
CREATE TABLE {s}.event_archives (
    workspace text NOT NULL,
    day date NOT NULL,
    path text NOT NULL,
    rows bigint NOT NULL,
    bytes bigint NOT NULL,
    sha256 text NOT NULL,
    archived_at timestamptz NOT NULL,
    PRIMARY KEY (workspace, day)
);
ALTER TABLE {s}.event_archives ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.event_archives FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.event_archives
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
",
    // The scheduler may look across workspaces to drop a day partition once every workspace's
    // events for it have been archived (E16-4); it reads and deletes nothing else.
    r"
DROP POLICY workspace_isolation ON {s}.customer_events;
CREATE POLICY workspace_isolation ON {s}.customer_events
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Scheduled erasure (E16-9): a request to erase a customer once a grace period has passed.
    // The id is kept only while the request is pending; the scheduler clears it when it runs
    // or when the request is cancelled.
    r"
CREATE TABLE {s}.erasure_requests (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    subject_hash text NOT NULL,
    customer_id text,
    reason text NOT NULL,
    requested_by text NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT now(),
    due_at timestamptz NOT NULL,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'cancelled', 'failed')),
    erasure_id bigint,
    note text,
    finished_at timestamptz
);
CREATE INDEX erasure_requests_due ON {s}.erasure_requests (due_at) WHERE state = 'pending';
CREATE INDEX erasure_requests_workspace ON {s}.erasure_requests (workspace, id DESC);
ALTER TABLE {s}.erasure_requests ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.erasure_requests FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.erasure_requests
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
",
    // What has been sent of the activity feed, per workspace and channel (E17-7).
    r"
CREATE TABLE {s}.activity_delivery (
    workspace text NOT NULL,
    channel text NOT NULL,
    delivered_until timestamptz NOT NULL,
    last_sent_at timestamptz NOT NULL,
    PRIMARY KEY (workspace, channel)
);
ALTER TABLE {s}.activity_delivery ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.activity_delivery FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.activity_delivery
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Token buckets of write keys, shared by every server process (E19-3). No workspace and no
    // row-level security, like write_keys: it holds a key id and a number.
    r"
CREATE TABLE {s}.rate_buckets (
    key_id text PRIMARY KEY,
    tokens double precision NOT NULL,
    updated_at timestamptz NOT NULL
);
",
    // How suggested mappings fared against what people saved (E20-3): the latest suggestion per
    // source, and one row per suggested or saved attribute once a mapping is saved. Attribute
    // names, column names of the suggestion and confidences only: no value.
    r"
CREATE TABLE {s}.suggestion_pending (
    workspace text NOT NULL,
    source text NOT NULL,
    links jsonb NOT NULL,
    at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, source)
);
CREATE TABLE {s}.suggestion_outcomes (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    source text NOT NULL,
    at timestamptz NOT NULL DEFAULT now(),
    attribute text NOT NULL,
    confidence double precision,
    outcome text NOT NULL CHECK (outcome IN ('kept', 'changed', 'dropped', 'added'))
);
CREATE INDEX suggestion_outcomes_workspace ON {s}.suggestion_outcomes (workspace, id DESC);
ALTER TABLE {s}.suggestion_pending ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.suggestion_pending FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.suggestion_pending
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.suggestion_outcomes ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.suggestion_outcomes FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.suggestion_outcomes
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Which profiles a source wrote when it was promoted without identity resolution (E22-2), so
    // quality scores can cover them. Ids and times only.
    r"
CREATE TABLE {s}.source_profiles (
    workspace text NOT NULL,
    source text NOT NULL,
    profile_id text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, source, profile_id)
);
ALTER TABLE {s}.source_profiles ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.source_profiles FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.source_profiles
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Rules a workspace wrote as expressions (E22-3): a name, a note and the condition a row must
    // meet, in the segment filter language. The condition names attributes and compares them
    // with the rule author's own constants.
    r"
CREATE TABLE {s}.custom_rules (
    workspace text NOT NULL,
    name text NOT NULL,
    description text NOT NULL DEFAULT '',
    expression jsonb NOT NULL,
    updated_by text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, name)
);
ALTER TABLE {s}.custom_rules ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.custom_rules FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.custom_rules
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Event streams (E19-4): a Kafka topic or NATS subject read continuously into the event
    // store. The configuration holds secret references only; the checkpoint is the last
    // position stored, so a restart resumes and a redelivery is recognised. Rejects keep the
    // position and the reason, never the message.
    r"
CREATE TABLE {s}.event_streams (
    workspace text NOT NULL,
    name text NOT NULL,
    kind text NOT NULL,
    config jsonb NOT NULL,
    mapping jsonb NOT NULL,
    checkpoint text,
    paused boolean NOT NULL DEFAULT false,
    state text NOT NULL DEFAULT 'idle',
    lag bigint,
    consumed bigint NOT NULL DEFAULT 0,
    duplicates bigint NOT NULL DEFAULT 0,
    rejected bigint NOT NULL DEFAULT 0,
    last_error text,
    last_polled_at timestamptz,
    updated_by text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, name)
);
CREATE TABLE {s}.event_stream_rejects (
    workspace text NOT NULL,
    stream text NOT NULL,
    position text NOT NULL,
    reason text NOT NULL,
    at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX event_stream_rejects_by_stream ON {s}.event_stream_rejects (workspace, stream, at DESC);
ALTER TABLE {s}.event_streams ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.event_streams FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.event_streams
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.event_stream_rejects ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.event_stream_rejects FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.event_stream_rejects
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Audience deliveries (E26-3): pushing the changes of a sync to a file, SFTP, PostgreSQL,
    // Kafka or REST destination. One delivery per sync (or per erasure), tried with backoff;
    // the evidence holds counts, a checksum and the attempts, never a customer id. A delivery
    // for an erasure keeps the erased ids in audience_removals only until the destination has
    // been told to remove them.
    r"
CREATE TABLE {s}.audience_deliveries (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    audience text NOT NULL,
    sync_id bigint,
    reason text NOT NULL DEFAULT 'sync' CHECK (reason IN ('sync', 'erasure')),
    destination jsonb NOT NULL,
    purpose text NOT NULL,
    status text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'sending', 'retrying', 'delivered', 'failed')),
    attempts integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 5,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    claimed_at timestamptz,
    queued_at timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    adds_sent bigint,
    removes_sent bigint,
    withheld bigint,
    batches integer,
    bytes bigint,
    checksum text,
    last_error text,
    evidence jsonb NOT NULL DEFAULT '{}'
);
CREATE UNIQUE INDEX audience_deliveries_sync ON {s}.audience_deliveries (workspace, audience, sync_id)
    WHERE sync_id IS NOT NULL;
CREATE INDEX audience_deliveries_due ON {s}.audience_deliveries (next_attempt_at)
    WHERE status IN ('queued', 'retrying', 'sending');
CREATE TABLE {s}.audience_removals (
    delivery_id bigint NOT NULL REFERENCES {s}.audience_deliveries (id) ON DELETE CASCADE,
    workspace text NOT NULL,
    audience text NOT NULL,
    profile_id text NOT NULL,
    PRIMARY KEY (delivery_id, profile_id)
);
ALTER TABLE {s}.audience_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.audience_deliveries FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.audience_deliveries
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
ALTER TABLE {s}.audience_removals ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.audience_removals FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.audience_removals
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
",
    // Computed traits (E27-1): a value per profile worked out from its events and stored as a
    // custom attribute of the same name.
    r"
CREATE TABLE {s}.customer_traits (
    workspace text NOT NULL,
    name text NOT NULL,
    definition jsonb NOT NULL,
    version integer NOT NULL DEFAULT 1,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    last_computed_at timestamptz,
    last_profiles bigint,
    last_error text,
    PRIMARY KEY (workspace, name)
);
ALTER TABLE {s}.customer_traits ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.customer_traits FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.customer_traits
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // A trait can be recomputed on a schedule (E27-3), like a segment or an audience.
    r"
ALTER TABLE {s}.refresh_schedules DROP CONSTRAINT refresh_schedules_kind_check;
ALTER TABLE {s}.refresh_schedules ADD CONSTRAINT refresh_schedules_kind_check
    CHECK (kind IN ('segment', 'audience', 'trait'));
",
    // The change feed (E29-2): every change to a profile, or to its consent, gives the profile a
    // new place in one sequence, so a reader can ask for what changed after the last place it saw.
    // No id is kept anywhere new: an erased profile's row is simply gone.
    r"
CREATE SEQUENCE IF NOT EXISTS {s}.feed_seq;
ALTER TABLE {s}.customer_profiles
    ADD COLUMN feed_seq bigint NOT NULL DEFAULT nextval('{s}.feed_seq'),
    ADD COLUMN feed_at timestamptz NOT NULL DEFAULT now();
CREATE INDEX customer_profiles_feed ON {s}.customer_profiles (workspace, feed_seq);
CREATE OR REPLACE FUNCTION {s}.feed_touch() RETURNS trigger LANGUAGE plpgsql AS $f$
BEGIN
    NEW.feed_seq := nextval('{s}.feed_seq');
    NEW.feed_at := now();
    RETURN NEW;
END $f$;
CREATE TRIGGER customer_profiles_feed BEFORE UPDATE ON {s}.customer_profiles
    FOR EACH ROW EXECUTE FUNCTION {s}.feed_touch();
CREATE OR REPLACE FUNCTION {s}.feed_consent_touch() RETURNS trigger LANGUAGE plpgsql AS $f$
BEGIN
    UPDATE {s}.customer_profiles SET feed_seq = nextval('{s}.feed_seq')
    WHERE workspace = NEW.workspace AND profile_id = NEW.profile_id;
    RETURN NEW;
END $f$;
CREATE TRIGGER consent_records_feed AFTER INSERT OR UPDATE ON {s}.consent_records
    FOR EACH ROW EXECUTE FUNCTION {s}.feed_consent_touch();
",
    // Data subject requests: access and erasure, with approval, a due date and evidence (E30-1).
    r"
CREATE TABLE {s}.subject_requests (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('access', 'erasure')),
    subject_hash text NOT NULL,
    customer_id text,
    reason text NOT NULL,
    requested_by text NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT now(),
    due_at timestamptz NOT NULL,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'approved', 'rejected', 'cancelled', 'done', 'failed')),
    decided_by text,
    decided_at timestamptz,
    note text,
    erasure_request_id bigint,
    evidence_checksum text,
    evidence_at timestamptz,
    finished_at timestamptz
);
CREATE INDEX subject_requests_workspace ON {s}.subject_requests (workspace, id DESC);
CREATE INDEX subject_requests_open ON {s}.subject_requests (workspace, due_at) WHERE state IN ('pending', 'approved');
ALTER TABLE {s}.subject_requests ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.subject_requests FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.subject_requests
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Retention policies per data class and a record of what each run removed (E30-5).
    r"
CREATE TABLE {s}.retention_policies (
    workspace text NOT NULL,
    class text NOT NULL,
    days integer NOT NULL CHECK (days BETWEEN 1 AND 3650),
    updated_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, class)
);
CREATE TABLE {s}.retention_runs (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    class text NOT NULL,
    at timestamptz NOT NULL,
    cutoff timestamptz NOT NULL,
    removed bigint NOT NULL,
    dry_run boolean NOT NULL,
    trigger text NOT NULL CHECK (trigger IN ('manual', 'schedule')),
    actor text NOT NULL
);
CREATE INDEX retention_runs_workspace ON {s}.retention_runs (workspace, id DESC);
ALTER TABLE {s}.retention_policies ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.retention_policies FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.retention_policies
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.retention_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.retention_runs FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.retention_runs
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // A per-source volume floor: a run that lands less than this percent of the recent average is flagged (E31-1).
    r"
ALTER TABLE {s}.data_sources ADD COLUMN volume_min_percent integer
    CHECK (volume_min_percent IS NULL OR volume_min_percent BETWEEN 0 AND 100);
",
    // The tracking plan: expected events and fields, a mode per workspace, and counts of what broke it (E31-3).
    r"
CREATE TABLE {s}.tracking_settings (
    workspace text PRIMARY KEY,
    mode text NOT NULL CHECK (mode IN ('off', 'warn', 'enforce')),
    updated_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE {s}.tracking_plan (
    workspace text NOT NULL,
    kind text NOT NULL,
    required text[] NOT NULL DEFAULT '{}',
    updated_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, kind)
);
CREATE TABLE {s}.tracking_violations (
    workspace text NOT NULL,
    kind text NOT NULL,
    problem text NOT NULL,
    seen bigint NOT NULL DEFAULT 0,
    refused bigint NOT NULL DEFAULT 0,
    first_at timestamptz NOT NULL DEFAULT now(),
    last_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, kind, problem)
);
ALTER TABLE {s}.tracking_settings ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.tracking_settings FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.tracking_settings
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.tracking_plan ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.tracking_plan FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.tracking_plan
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
ALTER TABLE {s}.tracking_violations ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.tracking_violations FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.tracking_violations
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Schema changes on catalogued datasets (E31-2): a column added, dropped or retyped.
    "
CREATE TABLE {s}.schema_changes (
    id bigserial PRIMARY KEY,
    dataset_id bigint NOT NULL REFERENCES {s}.datasets (id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('added', 'dropped', 'retyped')),
    column_name text NOT NULL,
    from_type text,
    to_type text,
    seen_at timestamptz NOT NULL DEFAULT now(),
    dismissed_by text,
    dismissed_at timestamptz
);
CREATE INDEX schema_changes_open ON {s}.schema_changes (seen_at DESC) WHERE dismissed_at IS NULL;
",
    // Groups above the person (E33-1): which attribute puts people into an account or household.
    "
CREATE TABLE {s}.group_kinds (
    workspace text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('account', 'household')),
    attribute text NOT NULL,
    updated_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, kind)
);
ALTER TABLE {s}.group_kinds ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.group_kinds FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.group_kinds
    USING (workspace = current_setting('cdp.workspace', true))
    WITH CHECK (workspace = current_setting('cdp.workspace', true));
",
    // Segments that follow events (E34-1): marked dirty when events arrive, evaluated by the scheduler.
    "
CREATE TABLE {s}.event_refresh (
    workspace text NOT NULL,
    segment text NOT NULL,
    min_interval_seconds integer NOT NULL CHECK (min_interval_seconds BETWEEN 60 AND 86400),
    dirty_since timestamptz,
    last_run_at timestamptz,
    last_status text,
    last_error text,
    updated_by text NOT NULL,
    PRIMARY KEY (workspace, segment)
);
ALTER TABLE {s}.event_refresh ENABLE ROW LEVEL SECURITY;
ALTER TABLE {s}.event_refresh FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON {s}.event_refresh
    USING (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on')
    WITH CHECK (workspace = current_setting('cdp.workspace', true) OR current_setting('cdp.scheduler', true) = 'on');
",
    // Customer accounts (E36-1): a workspace exists only as part of an account.
    "
CREATE TABLE {s}.customer_accounts (
    id text PRIMARY KEY CHECK (id ~ '^[a-z0-9_-]{1,64}$'),
    name text NOT NULL,
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended', 'archived')),
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO {s}.customer_accounts (id, name, created_by) VALUES ('default', 'Default', 'platform');
",
    // Customer scope on the pipeline side (E36-2): the pipeline's workspace, and the workspace of
    // each audit entry. The audit hash chain does not cover the new column.
    "
ALTER TABLE {s}.pipelines ADD COLUMN workspace text NOT NULL DEFAULT 'default';
CREATE INDEX pipelines_workspace ON {s}.pipelines (workspace, name);
ALTER TABLE {s}.audit_log ADD COLUMN workspace text NOT NULL DEFAULT 'default';
CREATE INDEX audit_log_workspace ON {s}.audit_log (workspace, id);
",
    // A customer's share of the workers (E36-8): the most runs it may have going at once; empty is
    // no limit.
    "
ALTER TABLE {s}.customer_accounts ADD COLUMN max_concurrent_runs integer CHECK (max_concurrent_runs > 0);
",
    // Customer API keys (E36-18): a credential for one customer's workspace, with a limited role.
    // No row-level security: a key is found by its hash before the customer is known.
    "
CREATE TABLE {s}.customer_keys (
    id          text PRIMARY KEY,
    workspace   text NOT NULL REFERENCES {s}.customer_accounts (id),
    key_hash    text NOT NULL UNIQUE,
    name        text NOT NULL,
    role        text NOT NULL CHECK (role IN ('viewer', 'operator', 'engineer')),
    created_by  text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz
);
CREATE INDEX customer_keys_workspace ON {s}.customer_keys (workspace, created_at DESC);
",
    // Key expiry (E36-19): a key may stop working at a set time.
    "
ALTER TABLE {s}.customer_keys ADD COLUMN expires_at timestamptz;
",
    // Client agents (E36-24): a program in the customer's own network that claims that customer's
    // jobs over HTTP. A pipeline runs on an agent when pipelines.agent_id names one; cloud workers
    // never claim such a pipeline. Like customer_keys there is no row-level security: the agent
    // is found by its token hash before its customer is known. No foreign key to the customer:
    // an install that has no accounts (the default workspace) may use agents too.
    "
CREATE TABLE {s}.agents (
    id           text PRIMARY KEY,
    workspace    text NOT NULL,
    name         text NOT NULL,
    key_hash     text NOT NULL UNIQUE,
    created_by   text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    revoked_at   timestamptz,
    last_seen_at timestamptz
);
CREATE UNIQUE INDEX agents_live_name ON {s}.agents (workspace, name) WHERE revoked_at IS NULL;
ALTER TABLE {s}.pipelines ADD COLUMN agent_id text REFERENCES {s}.agents (id);
",
    // Agent enrolment, token rotation and health (E36-25). An enrolment is a one-time, expiring
    // token that an administrator hands over; the agent trades it for its own token, so no
    // long-lived secret is ever copied by hand. A rotated token keeps its predecessor valid for a
    // short grace period. The agent reports its version and host, and the platform counts the
    // runs it finished and keeps the last error.
    "
CREATE TABLE {s}.agent_enrolments (
    id         text PRIMARY KEY,
    workspace  text NOT NULL,
    name       text NOT NULL,
    key_hash   text NOT NULL UNIQUE,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    used_at    timestamptz,
    agent_id   text REFERENCES {s}.agents (id)
);
ALTER TABLE {s}.agents
    ADD COLUMN prev_key_hash       text,
    ADD COLUMN prev_key_expires_at timestamptz,
    ADD COLUMN key_rotated_at      timestamptz,
    ADD COLUMN version             text,
    ADD COLUMN host                text,
    ADD COLUMN os                  text,
    ADD COLUMN concurrency         integer,
    ADD COLUMN started_at          timestamptz,
    ADD COLUMN reported_at         timestamptz,
    ADD COLUMN runs_ok             bigint NOT NULL DEFAULT 0,
    ADD COLUMN runs_failed         bigint NOT NULL DEFAULT 0,
    ADD COLUMN last_run_at         timestamptz,
    ADD COLUMN last_error          text,
    ADD COLUMN last_error_at       timestamptz;
CREATE INDEX agents_prev_key ON {s}.agents (prev_key_hash) WHERE prev_key_hash IS NOT NULL;
",
    // Which worker or agent took each run (E36-27). The lease owner is cleared when a run ends,
    // so the console could not say where a finished run ran; this keeps it.
    "
ALTER TABLE {s}.jobs ADD COLUMN ran_on text;
CREATE INDEX jobs_ran_on ON {s}.jobs (ran_on, started_at) WHERE ran_on IS NOT NULL;
",
    // Jobs (E36-28): a client's pipelines in stages, run as one unit.
    "
CREATE TABLE {s}.job_definitions (
    workspace text NOT NULL,
    name text NOT NULL,
    description text,
    stages jsonb NOT NULL,
    cron text,
    timezone text NOT NULL DEFAULT 'UTC',
    enabled boolean NOT NULL DEFAULT true,
    next_fire_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    updated_by text,
    PRIMARY KEY (workspace, name)
);
CREATE TABLE {s}.job_runs (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    job text NOT NULL,
    stages jsonb NOT NULL,
    state text NOT NULL,
    reason text NOT NULL,
    stage integer NOT NULL,
    from_stage integer NOT NULL DEFAULT 0,
    requested_by text,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);
CREATE INDEX job_runs_by_job ON {s}.job_runs (workspace, job, id DESC);
CREATE UNIQUE INDEX job_runs_one_running ON {s}.job_runs (workspace, job) WHERE state = 'running';
ALTER TABLE {s}.jobs ADD COLUMN job_run_id bigint, ADD COLUMN job_stage integer;
CREATE INDEX jobs_by_job_run ON {s}.jobs (job_run_id) WHERE job_run_id IS NOT NULL;
",
    // Machines (E36-31): a client's own computers, by public key, that may open sealed downloads.
    "
CREATE TABLE {s}.machines (
    workspace text NOT NULL,
    name text NOT NULL,
    public_key text NOT NULL,
    fingerprint text NOT NULL,
    description text,
    added_by text,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    revoked_by text,
    last_sealed_at timestamptz,
    seals bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (workspace, name)
);
",
    // Appearance (E36-32): the console's theme for each client, and the platform's defaults.
    "
CREATE TABLE {s}.appearance (
    workspace text PRIMARY KEY,
    settings jsonb NOT NULL DEFAULT '{}',
    client_defaults jsonb NOT NULL DEFAULT '{}',
    locks jsonb NOT NULL DEFAULT '[]',
    updated_by text,
    updated_at timestamptz NOT NULL DEFAULT now()
);
",
    // Stopping a running job (E37-1): who asked, and when. The worker reads it with its heartbeat.
    "
ALTER TABLE {s}.jobs ADD COLUMN stop_requested_at timestamptz;
ALTER TABLE {s}.jobs ADD COLUMN stop_requested_by text;
",
    // Client quotas (E37-2): runs waiting at once, and rows written in a day.
    "
ALTER TABLE {s}.customer_accounts ADD COLUMN max_queued_runs integer CHECK (max_queued_runs > 0);
ALTER TABLE {s}.customer_accounts ADD COLUMN max_rows_per_day bigint CHECK (max_rows_per_day > 0);
",
    // A client's own identity provider (E37-4): its people sign in with their company accounts.
    "
CREATE TABLE {s}.client_identity (
    workspace text PRIMARY KEY REFERENCES {s}.customer_accounts (id),
    issuer text NOT NULL,
    audience text NOT NULL,
    roles_claim text NOT NULL DEFAULT 'roles',
    role_map jsonb NOT NULL DEFAULT '[]',
    name_claim text NOT NULL DEFAULT 'email',
    client_id text,
    updated_by text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (issuer, audience)
);
",
    // Usage metering per client (E38-4): what its runs did each day, kept after the runs.
    "
CREATE TABLE {s}.usage_daily (
    workspace text NOT NULL,
    day date NOT NULL,
    runs bigint NOT NULL,
    failed bigint NOT NULL,
    rows_read bigint NOT NULL,
    rows_written bigint NOT NULL,
    bytes_written bigint NOT NULL,
    run_seconds bigint NOT NULL,
    metered_at timestamptz NOT NULL,
    PRIMARY KEY (workspace, day)
);
",
    // Data-quality anomalies (E38-5): nulls per column with each dataset run, and what was unusual.
    "
ALTER TABLE {s}.dataset_runs ADD COLUMN nulls jsonb;
CREATE TABLE {s}.anomalies (
    id bigserial PRIMARY KEY,
    workspace text NOT NULL,
    dataset_id bigint NOT NULL REFERENCES {s}.datasets (id) ON DELETE CASCADE,
    job_id bigint,
    pipeline text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('volume', 'nulls', 'late')),
    column_name text,
    value double precision NOT NULL,
    expected_low double precision NOT NULL,
    expected_high double precision NOT NULL,
    message text NOT NULL,
    found_at timestamptz NOT NULL DEFAULT now(),
    acknowledged_by text,
    acknowledged_at timestamptz
);
CREATE INDEX anomalies_recent ON {s}.anomalies (workspace, found_at DESC);
CREATE UNIQUE INDEX anomalies_once ON {s}.anomalies (dataset_id, kind, coalesce(column_name, ''), coalesce(job_id, 0));
",
    // Saturation metrics (E39-1): worker slots that polled lately, and running counters.
    "
CREATE TABLE {s}.worker_slots (
    slot text PRIMARY KEY,
    seen_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE {s}.counters (
    name text PRIMARY KEY,
    value bigint NOT NULL DEFAULT 0
);
",
    // A client's people and groups from its identity provider over SCIM (E39-6).
    "
CREATE TABLE {s}.scim_tokens (
    workspace text PRIMARY KEY REFERENCES {s}.customer_accounts (id) ON DELETE CASCADE,
    token_hash text NOT NULL UNIQUE,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE {s}.scim_users (
    workspace text NOT NULL REFERENCES {s}.customer_accounts (id) ON DELETE CASCADE,
    id text NOT NULL,
    user_name text NOT NULL,
    external_id text,
    display_name text,
    active boolean NOT NULL DEFAULT true,
    emails jsonb NOT NULL DEFAULT '[]',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, id)
);
CREATE UNIQUE INDEX scim_users_name ON {s}.scim_users (workspace, lower(user_name));
CREATE TABLE {s}.scim_groups (
    workspace text NOT NULL REFERENCES {s}.customer_accounts (id) ON DELETE CASCADE,
    id text NOT NULL,
    display_name text NOT NULL,
    external_id text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace, id),
    UNIQUE (workspace, display_name)
);
CREATE TABLE {s}.scim_members (
    workspace text NOT NULL,
    group_id text NOT NULL,
    user_id text NOT NULL,
    PRIMARY KEY (workspace, group_id, user_id),
    FOREIGN KEY (workspace, group_id) REFERENCES {s}.scim_groups (workspace, id) ON DELETE CASCADE,
    FOREIGN KEY (workspace, user_id) REFERENCES {s}.scim_users (workspace, id) ON DELETE CASCADE
);
",
];

impl Control {
    /// Connects (under the platform's TLS policy) and migrates `schema`.
    ///
    /// # Errors
    /// Returns a connection or migration diagnostic.
    pub fn connect(url: &str, schema: &str) -> Result<Self, Diagnostic> {
        if platform_core::Identifier::parse(schema).is_err() || schema.contains(['.', '-']) {
            return Err(Diagnostic::invalid(
                "control.schema",
                "use letters, digits and underscores",
            ));
        }
        let (client, _) = connectors::pg::connect(url, &serde_json::Value::Null)?;
        let mut control = Self {
            client,
            schema: schema.to_owned(),
            audit_workspace: "default".to_owned(),
        };
        control.migrate()?;
        Ok(control)
    }

    fn migrate(&mut self) -> Result<(), Diagnostic> {
        let s = self.schema.clone();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("migrate", &e))?;
        tx.batch_execute(&format!(
            "SELECT pg_advisory_xact_lock(hashtext('cdp-control-migrate'));
             CREATE SCHEMA IF NOT EXISTS {s};
             CREATE TABLE IF NOT EXISTS {s}.migrations (
                 version integer PRIMARY KEY,
                 applied_at timestamptz NOT NULL DEFAULT now()
             );"
        ))
        .map_err(|e| db_error("migrate", &e))?;
        let applied: i32 = tx
            .query_one(
                &format!("SELECT coalesce(max(version), 0) FROM {s}.migrations"),
                &[],
            )
            .map_err(|e| db_error("migrate", &e))?
            .get(0);
        for (index, sql) in MIGRATIONS.iter().enumerate() {
            let version = i32::try_from(index + 1).unwrap_or(i32::MAX);
            if version <= applied {
                continue;
            }
            tx.batch_execute(&sql.replace("{s}", &s))
                .map_err(|e| db_error(&format!("migration {version}"), &e))?;
            tx.execute(
                &format!("INSERT INTO {s}.migrations (version) VALUES ($1)"),
                &[&version],
            )
            .map_err(|e| db_error("migrate", &e))?;
        }
        tx.commit().map_err(|e| db_error("migrate", &e))
    }

    /// Records later [`Control::audit`] entries under this customer's workspace.
    pub fn for_workspace(&mut self, workspace: &str) {
        workspace.clone_into(&mut self.audit_workspace);
    }

    /// The schema's name, for SQL.
    pub(crate) fn s(&self) -> &str {
        &self.schema
    }
}
