//! Stopping running jobs (E37-1) against `PostgreSQL`: a cancelled running job is asked to stop
//! through its heartbeat and ends `cancelled` with no retry; a run past its `spec.timeout` is
//! stopped; neither commits its sink.
#![cfg(feature = "it")]

use chrono::Utc;
use control::Control;
use control::queue::{Lease, Outcome};
use pipeline_cli::control_plane::{ControlDb, WorkerOptions, run_worker};
use pipeline_cli::stop::{STOPPED, StopSignal};
use pipeline_cli::{RunOptions, StateLocation, run_yaml_with, validate_yaml};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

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

fn drop_schema(url: &str, schema: &str) {
    let mut client = connectors::pg::connect(url, &serde_json::Value::Null)
        .unwrap()
        .0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-stop-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A CSV large enough that, read one row per batch, a run takes far longer than the test waits.
fn big_csv(path: &Path, rows: usize) {
    let mut text = String::with_capacity(rows * 12);
    text.push_str("id,amount\n");
    for i in 0..rows {
        let _ = writeln!(text, "{i},{}", i % 97);
    }
    std::fs::write(path, text).unwrap();
}

/// A CSV-to-CSV pipeline reading one row per batch; `extra` goes under `spec`.
fn pipeline(dir: &Path, name: &str, extra: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n{extra}  source: {{ connector: csv, config: {{ path: '{}', batch_size: 1 }} }}\n  sink: {{ connector: csv, config: {{ path: '{}' }} }}\n",
        dir.join("big.csv").display(),
        dir.join(format!("{name}.out.csv")).display()
    )
}

fn options(dir: &Path) -> RunOptions {
    RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    }
}

#[test]
fn a_cancelled_running_job_is_told_to_stop_and_is_not_retried() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_stopq_{}", std::process::id());
    let dir = scratch("queue");
    let mut control = Control::connect(&url, &schema).unwrap();
    let yaml = pipeline(
        &dir,
        "orders",
        "  schedule: { cron: '0 2 * * *', retries: 2 }\n",
    );
    let parsed = validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
    control.register(&parsed, &yaml, Utc::now()).unwrap();

    let first = control.trigger("orders", Utc::now()).unwrap();
    let job = control.claim("w1", 60).unwrap().expect("a job to claim");
    assert_eq!(job.id, first);
    assert_eq!(
        control.heartbeat_lease(first, "w1", 60).unwrap(),
        Lease::Held
    );
    assert!(
        control.cancel_by(first, "alice").unwrap(),
        "running: asked to stop"
    );
    let row = control.job(first).unwrap();
    assert_eq!(row.state, "running", "it stops at its next batch, not here");
    assert_eq!(row.stop_requested_by.as_deref(), Some("alice"));
    assert!(row.stop_requested_at.is_some());
    assert_eq!(
        control.heartbeat_lease(first, "w1", 60).unwrap(),
        Lease::Stop { by: "alice".into() }
    );
    assert!(
        control.heartbeat(first, "w1", 60).unwrap(),
        "the lease is still held"
    );
    assert_eq!(
        control.heartbeat_lease(first, "someone-else", 60).unwrap(),
        Lease::Lost
    );
    let failed = Outcome::Failed {
        error: "stopped".into(),
    };
    assert!(control.complete(&job, "w1", &failed).unwrap());
    let row = control.job(first).unwrap();
    assert_eq!(
        (row.state.as_str(), row.attempts),
        ("cancelled", 1),
        "a stopped run is not retried, whatever its retries"
    );
    assert!(row.finished_at.is_some());
    let again = control.cancel_by(first, "alice").unwrap_err();
    assert_eq!(again.code, "PLAT-CTL-004");

    // A queued job is cancelled at once.
    let queued = control.trigger("orders", Utc::now()).unwrap();
    assert!(!control.cancel_by(queued, "bob").unwrap());
    let row = control.job(queued).unwrap();
    assert_eq!(row.state, "cancelled");
    assert_eq!(row.stop_requested_by.as_deref(), Some("bob"));

    // A worker that died after the stop was asked: the reaper cancels instead of requeueing.
    let third = control.trigger("orders", Utc::now()).unwrap();
    let job = control.claim("w2", 60).unwrap().expect("a job to claim");
    assert_eq!(job.id, third);
    control.cancel(third).unwrap();
    let mut client = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    client
        .execute(
            &format!(
                "UPDATE {schema}.jobs SET lease_until = now() - interval '1 minute' WHERE id = $1"
            ),
            &[&third],
        )
        .unwrap();
    assert_eq!(control.reap().unwrap(), 1);
    assert_eq!(control.job(third).unwrap().state, "cancelled");

    drop(control);
    drop_schema(&url, &schema);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_stopped_run_commits_nothing() {
    let dir = scratch("run");
    std::fs::write(dir.join("big.csv"), "id,amount\n1,10\n2,20\n").unwrap();
    let yaml = pipeline(&dir, "orders", "  schedule: { cron: '0 2 * * *' }\n");
    let stop = StopSignal::default();
    stop.stop(STOPPED, "cancelled in a test");
    let errors = run_yaml_with(
        &yaml,
        &RunOptions {
            stop: Some(stop),
            ..options(&dir)
        },
    )
    .expect_err("a stopped run fails");
    assert!(errors.iter().any(|e| e.code == STOPPED), "{errors:?}");
    assert!(
        !dir.join("orders.out.csv").exists(),
        "the sink did not commit"
    );
    // The same run without the stop commits.
    run_yaml_with(&yaml, &options(&dir)).unwrap_or_else(|e| panic!("{e:?}"));
    assert!(dir.join("orders.out.csv").exists());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn workers_stop_runs_that_are_cancelled_or_too_long() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_stopw_{}", std::process::id());
    let dir = scratch("worker");
    big_csv(&dir.join("big.csv"), 2_000_000);
    let mut control = Control::connect(&url, &schema).unwrap();
    for (name, extra) in [
        ("slow", "  schedule: { cron: '0 2 * * *', retries: 2 }\n"),
        (
            "limited",
            "  timeout: 2s\n  schedule: { cron: '0 2 * * *', retries: 0 }\n",
        ),
    ] {
        let yaml = pipeline(&dir, name, extra);
        let parsed = validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
        control.register(&parsed, &yaml, Utc::now()).unwrap();
    }
    let db = ControlDb {
        url: url.clone(),
        schema: schema.clone(),
    };
    let mut worker = WorkerOptions::new("it-stop");
    worker.once = true;
    worker.lease_seconds = 3;
    worker.run = options(&dir);

    // Past its time limit: stopped by the worker itself.
    let limited = control.trigger("limited", Utc::now()).unwrap();
    let started = Instant::now();
    let done = run_worker(&db, &worker).unwrap();
    assert_eq!((done.succeeded, done.failed), (0, 1), "{done:?}");
    assert!(
        started.elapsed() < Duration::from_secs(120),
        "stopped at its limit, not read to the end"
    );
    let row = control.job(limited).unwrap();
    assert_eq!(row.state, "failed");
    let error = row.error.unwrap_or_default();
    assert!(error.contains("time limit of 2s"), "{error}");
    assert!(!dir.join("limited.out.csv").exists(), "nothing committed");

    // Cancelled while it runs: stopped through the heartbeat, cancelled, not retried.
    let slow = control.trigger("slow", Utc::now()).unwrap();
    let running = {
        let (db, worker) = (db.clone(), worker.clone());
        std::thread::spawn(move || run_worker(&db, &worker))
    };
    let waited = Instant::now();
    while control.job(slow).unwrap().state != "running" {
        assert!(waited.elapsed() < Duration::from_secs(60), "never started");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(control.cancel_by(slow, "it-admin").unwrap());
    let done = running.join().unwrap().unwrap();
    assert_eq!(done.failed, 1, "{done:?}");
    let row = control.job(slow).unwrap();
    assert_eq!((row.state.as_str(), row.attempts), ("cancelled", 1));
    let error = row.error.unwrap_or_default();
    assert!(error.contains("cancelled by it-admin"), "{error}");
    assert!(!dir.join("slow.out.csv").exists(), "nothing committed");

    drop(control);
    drop_schema(&url, &schema);
    let _ = std::fs::remove_dir_all(dir);
}

/// A run stopped while its source query has not yet returned a row stops at once, and the query
/// is cancelled on the server (E37-7).
#[test]
fn a_stop_cancels_a_source_query_that_is_still_working() {
    let Some(url) = database() else {
        return;
    };
    let dir = scratch("waiting");
    let tag = format!("cdp_stop_probe_{}", std::process::id());
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: waiting }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 2 * * *' }}\n  source: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', query: \"SELECT 1 AS id, '{tag}' AS tag FROM pg_sleep(60)\" }} }}\n  sink: {{ connector: csv, config: {{ path: '{}' }} }}\n",
        dir.join("waiting.out.csv").display()
    );
    let stop = StopSignal::default();
    let stopper = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(2));
            stop.stop(STOPPED, "cancelled in a test");
        })
    };
    let started = Instant::now();
    let errors = run_yaml_with(
        &yaml,
        &RunOptions {
            stop: Some(stop),
            ..options(&dir)
        },
    )
    .expect_err("a stopped run fails");
    stopper.join().unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "stopped while the query slept: {:?}",
        started.elapsed()
    );
    assert!(errors.iter().any(|e| e.code == STOPPED), "{errors:?}");
    assert!(!dir.join("waiting.out.csv").exists());
    // The server no longer runs the query.
    let mut client = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    let waited = Instant::now();
    loop {
        let running: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE $1 AND pid <> pg_backend_pid()",
                &[&format!("%{tag}%")],
            )
            .unwrap()
            .get(0);
        if running == 0 {
            break;
        }
        assert!(
            waited.elapsed() < Duration::from_secs(10),
            "the query still runs on the server"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A service from `docker compose --profile it`, or `None` (an error under `CDP_IT_REQUIRE_ALL`).
fn service(name: &str) -> Option<String> {
    let url = std::env::var(name).ok().filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{name} is required"
        );
        eprintln!("skipping: {name} is not set");
    }
    url
}

/// Runs `source` with a stop after two seconds; returns how long the run took.
fn stopped_while_reading(dir: &Path, source: &str) -> Duration {
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: waiting }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 2 * * *' }}\n  source: {source}\n  sink: {{ connector: csv, config: {{ path: '{}' }} }}\n",
        dir.join("waiting.out.csv").display()
    );
    let stop = StopSignal::default();
    let stopper = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(2));
            stop.stop(STOPPED, "cancelled in a test");
        })
    };
    let started = Instant::now();
    let errors = run_yaml_with(
        &yaml,
        &RunOptions {
            stop: Some(stop),
            ..options(dir)
        },
    )
    .expect_err("a stopped run fails");
    stopper.join().unwrap();
    assert!(errors.iter().any(|e| e.code == STOPPED), "{errors:?}");
    assert!(!dir.join("waiting.out.csv").exists());
    started.elapsed()
}

/// `MySQL`: the reader stops, and `KILL QUERY` ends the sleeping query on the server (E37-7).
#[test]
fn a_stop_kills_a_mysql_query_that_is_still_working() {
    use mysql::prelude::Queryable;
    let Some(url) = service("CDP_IT_MYSQL_URL") else {
        return;
    };
    let dir = scratch("waiting-mysql");
    let tag = format!("cdp_stop_probe_{}", std::process::id());
    let took = stopped_while_reading(
        &dir,
        &format!(
            "{{ connector: mysql, config: {{ url: 'secret://env/CDP_IT_MYSQL_URL', query: \"SELECT 1 AS id, '{tag}' AS tag FROM (SELECT SLEEP(60) AS s) AS w\" }} }}"
        ),
    );
    assert!(took < Duration::from_secs(20), "{took:?}");
    let mut admin = connectors::mysql_io::connect(&url, &serde_json::Value::Null).unwrap();
    let waited = Instant::now();
    loop {
        let running: Vec<u64> = admin
            .exec(
                "SELECT ID FROM information_schema.PROCESSLIST WHERE INFO LIKE ? AND ID <> CONNECTION_ID()",
                (format!("%{tag}%"),),
            )
            .unwrap();
        if running.is_empty() {
            break;
        }
        assert!(
            waited.elapsed() < Duration::from_secs(10),
            "the query still runs on the server"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// SQL Server: the reader stops and drops its query and its connection (E37-7).
#[test]
fn a_stop_ends_a_sql_server_read_that_is_still_working() {
    if service("CDP_IT_MSSQL_URL").is_none() {
        return;
    }
    let dir = scratch("waiting-mssql");
    // Counts a four-way cross join of the catalog (about 10^13 rows): no row comes back for a
    // long time. CI found a three-way one counted in under two seconds.
    let took = stopped_while_reading(
        &dir,
        "{ connector: sqlserver, config: { url: 'secret://env/CDP_IT_MSSQL_URL', query: \"SELECT COUNT_BIG(*) AS n FROM sys.all_objects a CROSS JOIN sys.all_objects b CROSS JOIN sys.all_objects c CROSS JOIN sys.all_objects d\" } }",
    );
    assert!(took < Duration::from_secs(20), "{took:?}");
    let _ = std::fs::remove_dir_all(dir);
}
