//! Control plane suite (E9-1, E9-3, E9-4) against `PostgreSQL`: registry
//! versions, scheduler misfire policies, the queue's leases, retries and
//! dependencies, and workers running real pipelines.
#![cfg(feature = "it")]

use chrono::{DateTime, Duration, TimeZone, Utc};
use control::Control;
use control::queue::Outcome;
use pipeline_cli::control_plane::{ControlDb, WorkerOptions, run_worker};
use pipeline_cli::{RunOptions, StateLocation, validate_yaml};
use std::path::Path;

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        eprintln!("skipping: CDP_IT_PG_URL is not set");
    }
    url
}

fn schema(tag: &str) -> String {
    format!("cdp_it_{tag}_{}", std::process::id())
}

fn at(h: u32, m: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 5, h, m, 0).unwrap()
}

/// A CSV-to-Parquet pipeline; `extra` goes under `spec`.
fn pipeline(dir: &Path, name: &str, source: &str, extra: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n{extra}  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
        dir.join(source).display(),
        dir.join(format!("{name}.parquet")).display()
    )
}

fn register(
    control: &mut Control,
    yaml: &str,
    now: DateTime<Utc>,
) -> control::registry::Registered {
    let pipeline = validate_yaml(yaml).unwrap_or_else(|e| panic!("{e:?}"));
    control.register(&pipeline, yaml, now).unwrap()
}

fn drop_schema(url: &str, schema: &str) {
    let mut client = connectors::pg::connect(url, &serde_json::Value::Null)
        .unwrap()
        .0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
fn registry_versions_and_scheduler_misfires() {
    let Some(url) = database() else {
        return;
    };
    let schema = schema("sched");
    let dir = std::env::temp_dir();
    let mut control = Control::connect(&url, &schema).unwrap();
    let yaml = |misfire: &str| {
        pipeline(
            &dir,
            &format!("nightly-{}", misfire.replace('_', "-")),
            "in.csv",
            &format!(
                "  schedule: {{ cron: '0 * * * *', timezone: Asia/Kolkata, misfire: {misfire} }}\n"
            ),
        )
    };
    let first = register(&mut control, &yaml("run_once"), at(6, 10));
    assert_eq!((first.version, first.changed), (1, true));
    assert_eq!(
        first.next_fire_at,
        Some(at(6, 30)),
        "Kolkata hours fall on :30 UTC"
    );
    let same = register(&mut control, &yaml("run_once"), at(6, 20));
    assert_eq!((same.version, same.changed), (1, false));
    let edited = yaml("run_once").replace("in.csv", "in-v2.csv");
    assert_eq!(register(&mut control, &edited, at(6, 20)).version, 2);
    assert!(
        control
            .version("nightly-run-once", 1)
            .unwrap()
            .yaml
            .contains("in.csv")
    );
    register(&mut control, &yaml("catch_up"), at(6, 10));
    register(&mut control, &yaml("skip"), at(6, 10));

    // The scheduler was down from 06:30 to 09:32: fire times 06:30, 07:30,
    // 08:30 were missed and 09:30 is on time.
    let tick = control.tick(at(9, 32)).unwrap();
    assert!(tick.leader);
    let queued = |name: &str| -> Vec<DateTime<Utc>> {
        tick.queued
            .iter()
            .filter(|(p, _)| p == name)
            .map(|(_, t)| *t)
            .collect()
    };
    assert_eq!(
        queued("nightly-catch-up"),
        [at(6, 30), at(7, 30), at(8, 30), at(9, 30)]
    );
    assert_eq!(
        queued("nightly-run-once"),
        [at(9, 30)],
        "the on-time fire is enough"
    );
    assert_eq!(queued("nightly-skip"), [at(9, 30)]);
    assert_eq!(tick.skipped, 3 + 3);
    let again = control.tick(at(9, 33)).unwrap();
    assert_eq!(again.queued, [], "a fire time is queued once");

    // Down for a whole day with run_once: one job, for the latest fire.
    let late = control
        .tick(at(9, 30) + Duration::days(1) + Duration::minutes(20))
        .unwrap();
    let run_once: Vec<_> = late
        .queued
        .iter()
        .filter(|(p, _)| p == "nightly-run-once")
        .collect();
    assert_eq!(run_once.len(), 1);
    assert_eq!(run_once[0].1, at(9, 30) + Duration::days(1));

    // A paused schedule queues nothing; resuming continues from now.
    control
        .set_enabled("nightly-skip", false, at(12, 0))
        .unwrap();
    let paused = control.tick(at(9, 30) + Duration::days(2)).unwrap();
    assert!(paused.queued.iter().all(|(p, _)| p != "nightly-skip"));
    control
        .set_enabled("nightly-skip", true, at(9, 31) + Duration::days(2))
        .unwrap();
    let resumed = control.tick(at(10, 31) + Duration::days(2)).unwrap();
    let skip: Vec<_> = resumed
        .queued
        .iter()
        .filter(|(p, _)| p == "nightly-skip")
        .collect();
    assert_eq!(skip.len(), 1, "only the fire after resuming: {skip:?}");
    drop(control);
    drop_schema(&url, &schema);
}

#[test]
fn queue_leases_retries_and_cancellation() {
    let Some(url) = database() else {
        return;
    };
    let schema = schema("queue");
    let dir = std::env::temp_dir();
    let mut control = Control::connect(&url, &schema).unwrap();
    register(
        &mut control,
        &pipeline(
            &dir,
            "flaky",
            "missing.csv",
            "  schedule: { cron: '0 2 * * *', retries: 1 }\n",
        ),
        Utc::now(),
    );
    let first = control.trigger("flaky", Utc::now()).unwrap();
    let second = control
        .trigger("flaky", Utc::now() + Duration::seconds(1))
        .unwrap();

    control.worker_seen("w1").unwrap();
    let job = control.claim("w1", 1).unwrap().expect("a job");
    assert_eq!((job.id, job.attempt, job.max_attempts), (first, 1, 2));
    // Saturation metrics (E39-1): one slot alive, busy with the job.
    let busy = control.metrics().unwrap();
    assert_eq!(
        (busy.slots_total, busy.slots_busy, busy.lease_reaps),
        (1, 1, 0)
    );
    assert!(busy.connections >= 1 && busy.connections_max >= busy.connections);
    assert!(busy.database_bytes > 0);
    assert!(
        control.claim("w2", 60).unwrap().is_none(),
        "one run per pipeline at a time"
    );
    // w1 stops heartbeating; its lease lapses and the job is queued again.
    std::thread::sleep(std::time::Duration::from_millis(1500));
    assert!(
        !control.heartbeat(job.id, "w2", 60).unwrap(),
        "only the owner renews"
    );
    assert_eq!(control.reap().unwrap(), 1);
    assert_eq!(control.reap().unwrap(), 0, "nothing more to reclaim");
    let after = control.metrics().unwrap();
    assert_eq!(
        (after.slots_busy, after.lease_reaps),
        (0, 1),
        "the reap is counted once"
    );
    let stale = Outcome::Succeeded {
        run_id: "late".into(),
        rows_read: 0,
        rows_written: 0,
        bytes_written: 0,
        artifacts: vec![],
        lineage: None,
    };
    assert!(
        !control.complete(&job, "w1", &stale).unwrap(),
        "a lost lease changes nothing"
    );

    let retry = control.claim("w2", 60).unwrap().expect("requeued");
    assert_eq!((retry.id, retry.attempt), (first, 2));
    let failed = Outcome::Failed {
        error: "boom".into(),
    };
    assert!(control.complete(&retry, "w2", &failed).unwrap());
    let jobs = control.jobs(Some("flaky"), 10).unwrap();
    let row = jobs.iter().find(|j| j.id == first).unwrap();
    assert_eq!(
        (row.state.as_str(), row.attempts),
        ("failed", 2),
        "out of attempts"
    );
    assert_eq!(row.error.as_deref(), Some("boom"));

    control.cancel(second).unwrap();
    assert!(control.cancel(second).is_err(), "only queued jobs cancel");
    assert!(control.claim("w3", 60).unwrap().is_none());
    drop(control);
    drop_schema(&url, &schema);
}

#[test]
fn workers_run_dependencies_in_order_and_retry_failures() {
    let Some(url) = database() else {
        return;
    };
    let schema = schema("work");
    let dir = std::env::temp_dir().join(format!("cdp-control-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("orders.csv"), "id,amount\n1,10\n2,20\n").unwrap();
    let mut control = Control::connect(&url, &schema).unwrap();
    register(
        &mut control,
        &pipeline(
            &dir,
            "extract",
            "orders.csv",
            "  schedule: { cron: '0 2 * * *' }\n",
        ),
        Utc::now(),
    );
    register(
        &mut control,
        &pipeline(
            &dir,
            "report",
            "orders.csv",
            "  schedule: { cron: '0 2 * * *', depends_on: [extract] }\n",
        ),
        Utc::now(),
    );
    register(
        &mut control,
        &pipeline(
            &dir,
            "broken",
            "absent.csv",
            "  schedule: { cron: '0 2 * * *', retries: 0 }\n",
        ),
        Utc::now(),
    );
    // The dependent job is queued first, but must wait for its upstream.
    let now = Utc::now();
    let report = control.trigger("report", now).unwrap();
    let extract = control
        .trigger("extract", now + Duration::seconds(1))
        .unwrap();
    let broken = control
        .trigger("broken", now + Duration::seconds(2))
        .unwrap();

    let db = ControlDb {
        url: url.clone(),
        schema: schema.clone(),
    };
    let mut options = WorkerOptions::new("it-worker");
    options.once = true;
    options.concurrency = 2;
    options.run = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    let done = run_worker(&db, &options).unwrap();
    assert_eq!((done.succeeded, done.failed), (2, 1), "{done:?}");
    let jobs = control.jobs(None, 10).unwrap();
    let state = |id: i64| jobs.iter().find(|j| j.id == id).unwrap();
    assert_eq!(state(extract).state, "succeeded");
    assert_eq!(state(report).state, "succeeded");
    assert!(state(report).run_id.is_some());
    assert_eq!(state(broken).state, "failed");
    assert!(
        state(broken)
            .error
            .as_deref()
            .unwrap_or_default()
            .starts_with("PLAT-SRC-003"),
        "{:?}",
        state(broken).error
    );
    assert!(dir.join("report.parquet").exists());
    drop(control);
    drop_schema(&url, &schema);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_database_from_the_previous_release_migrates_in_place() {
    let Some(url) = database() else {
        return;
    };
    let schema = schema("migrate");
    let dir = std::env::temp_dir().join(format!("cdp-migrate-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut control = Control::connect(&url, &schema).unwrap();
    register(
        &mut control,
        &pipeline(
            &dir,
            "kept",
            "orders.csv",
            "  schedule: { cron: '0 2 * * *' }\n",
        ),
        Utc::now(),
    );
    let job = control.trigger("kept", Utc::now()).unwrap();
    drop(control);
    // Roll the schema back to migration 1, as the first release left it.
    let mut admin = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    admin
        .batch_execute(&format!(
            "DROP TABLE {schema}.scim_members, {schema}.scim_groups, {schema}.scim_users, {schema}.scim_tokens;
             DROP TABLE {schema}.worker_slots, {schema}.counters;
             DROP TABLE {schema}.anomalies;
             DROP TABLE {schema}.column_lineage, {schema}.dataset_lineage,
                 {schema}.dataset_runs, {schema}.schema_changes, {schema}.datasets;
             DROP TABLE {schema}.audit_log;
             ALTER TABLE {schema}.pipelines DROP COLUMN agent_id;
             DROP TABLE {schema}.agent_enrolments;
             DROP TABLE {schema}.job_definitions, {schema}.job_runs;
             DROP TABLE {schema}.machines;
             DROP TABLE {schema}.appearance;
             DROP TABLE {schema}.client_identity;
             DROP TABLE {schema}.usage_daily;
             ALTER TABLE {schema}.agents DROP COLUMN prev_key_hash, DROP COLUMN prev_key_expires_at, DROP COLUMN key_rotated_at, DROP COLUMN version, DROP COLUMN host, DROP COLUMN os, DROP COLUMN concurrency, DROP COLUMN started_at, DROP COLUMN reported_at, DROP COLUMN runs_ok, DROP COLUMN runs_failed, DROP COLUMN last_run_at, DROP COLUMN last_error, DROP COLUMN last_error_at;
             DROP TABLE {schema}.customer_profiles, {schema}.data_sources, {schema}.customer_events, {schema}.customer_rejects, {schema}.customer_mappings, {schema}.customer_records, {schema}.identity_keys, {schema}.profile_aliases, {schema}.identity_oversized, {schema}.identity_merges, {schema}.survivorship_rules, {schema}.source_rules, {schema}.write_keys, {schema}.ingest_stats, {schema}.saved_searches, {schema}.consent_records, {schema}.consent_history, {schema}.segments, {schema}.segment_versions, {schema}.segment_members, {schema}.segment_history, {schema}.audiences, {schema}.audience_versions, {schema}.audience_members, {schema}.audience_syncs, {schema}.audience_changes, {schema}.identity_separations, {schema}.exports, {schema}.custom_attributes, {schema}.backfill_requests, {schema}.erasure_log, {schema}.refresh_schedules, {schema}.match_config, {schema}.match_candidates, {schema}.match_labels, {schema}.identity_settings, {schema}.quality_history, {schema}.profile_changes, {schema}.segment_snapshots, {schema}.segment_reviews, {schema}.customer_warnings, {schema}.profile_history, {schema}.activity_seen, {schema}.event_archives, {schema}.erasure_requests, {schema}.activity_delivery, {schema}.rate_buckets, {schema}.suggestion_pending, {schema}.suggestion_outcomes, {schema}.source_profiles, {schema}.custom_rules, {schema}.event_streams, {schema}.event_stream_rejects, {schema}.audience_removals, {schema}.audience_deliveries, {schema}.customer_traits, {schema}.subject_requests, {schema}.retention_policies, {schema}.retention_runs, {schema}.tracking_settings, {schema}.tracking_plan, {schema}.tracking_violations, {schema}.group_kinds, {schema}.event_refresh, {schema}.customer_keys, {schema}.agents, {schema}.customer_accounts;
             DROP FUNCTION {schema}.identity_merges_append_only();
             DROP FUNCTION {schema}.audit_log_append_only();
             DROP FUNCTION {schema}.consent_history_append_only();
             DROP FUNCTION {schema}.segment_log_append_only();
             DROP FUNCTION {schema}.log_profile_change();
             DROP FUNCTION {schema}.feed_touch();
             DROP FUNCTION {schema}.feed_consent_touch();
             DROP TABLE {schema}.job_logs;
             DROP TABLE {schema}.artifacts;
             DROP INDEX {schema}.jobs_finished;
             ALTER TABLE {schema}.jobs DROP COLUMN rows_read, DROP COLUMN bytes_written,
                 DROP COLUMN parameters, DROP COLUMN ran_on,
                 DROP COLUMN job_run_id, DROP COLUMN job_stage,
                 DROP COLUMN stop_requested_at, DROP COLUMN stop_requested_by;
             ALTER TABLE {schema}.pipeline_versions DROP COLUMN promoted_from;
             ALTER TABLE {schema}.pipelines DROP COLUMN workspace;
             DELETE FROM {schema}.migrations WHERE version > 1;"
        ))
        .unwrap();
    // Two processes upgrading at once: one applies, the other finds it done.
    let upgrades: Vec<_> = (0..2)
        .map(|_| {
            let (url, schema) = (url.clone(), schema.clone());
            std::thread::spawn(move || Control::connect(&url, &schema).map(|_| ()))
        })
        .collect();
    for upgrade in upgrades {
        upgrade.join().unwrap().unwrap();
    }
    let mut control = Control::connect(&url, &schema).unwrap();
    let row = control.job(job).unwrap();
    assert_eq!((row.pipeline.as_str(), row.rows_read), ("kept", None));
    assert_eq!(control.artifacts(job).unwrap(), []);
    assert!(
        row.parameters.is_empty(),
        "jobs from before parameters have none"
    );
    let versions: Vec<i32> = admin
        .query(
            &format!("SELECT version FROM {schema}.migrations ORDER BY version"),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        versions,
        [
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46,
            47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68,
            69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85
        ]
    );
    drop_schema(&url, &schema);
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[test]
fn a_worker_stops_cleanly_on_sigterm() {
    let Some(url) = database() else {
        return;
    };
    let schema = schema("sigterm");
    let mut worker = std::process::Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["worker", "--schema", &schema])
        .env("CDP_CONTROL_URL", &url)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Let it connect and start polling.
    std::thread::sleep(std::time::Duration::from_secs(2));
    let sent = std::process::Command::new("kill")
        .args(["-TERM", &worker.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
    let started = std::time::Instant::now();
    let status = loop {
        if let Some(status) = worker.try_wait().unwrap() {
            break status;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the worker did not stop"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    };
    assert!(
        status.success(),
        "{status:?}: a clean exit, not death by signal"
    );
    let mut out = String::new();
    std::io::Read::read_to_string(&mut worker.stdout.take().unwrap(), &mut out).unwrap();
    assert_eq!(out.trim(), "worker succeeded=0 failed=0");
    drop_schema(&url, &schema);
}
