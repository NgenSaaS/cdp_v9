//! A customer's share of the workers (E36-8): runs of a suspended customer wait, and a customer
//! at its concurrency limit leaves its other runs queued while other customers still run.
#![cfg(feature = "it")]
use chrono::Utc;
use control::Control;
use control::accounts::Status;
use pipeline_cli::validate_yaml;

fn doc(name: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '/tmp/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '/tmp/out.parquet' }} }}\n"
    )
}

#[test]
fn the_queue_respects_a_customers_status_and_limit() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let schema = format!("cdp_it_limits_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["acme", "globex"] {
        c.create_account(id, id, "test").unwrap();
    }
    let now = Utc::now();
    let mut keys = Vec::new();
    for (ws, name) in [
        ("acme", "a1"),
        ("acme", "a2"),
        ("acme", "a3"),
        ("globex", "g1"),
    ] {
        let yaml = doc(name);
        let pipeline = validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
        c.register_in(ws, &pipeline, &yaml, now, None).unwrap();
        let key = control::pipeline_key(ws, name);
        c.trigger(&key, now).unwrap();
        keys.push(key);
    }

    // acme may have one run going: its first run is claimed, its others wait, globex's still runs.
    c.set_account_limit("acme", Some(1)).unwrap();
    let first = c.claim("w1", 60).unwrap().expect("a run");
    assert_eq!(first.pipeline, "acme/a1");
    let second = c.claim("w2", 60).unwrap().expect("globex runs");
    assert_eq!(second.pipeline, "globex/g1");
    assert!(c.claim("w3", 60).unwrap().is_none(), "acme is at its limit");

    // Raising the limit lets the next one go; a suspended customer's runs wait.
    c.set_account_limit("acme", None).unwrap();
    c.set_account_status("acme", Status::Suspended).unwrap();
    assert!(c.claim("w3", 60).unwrap().is_none(), "acme is suspended");
    c.set_account_status("acme", Status::Active).unwrap();
    assert_eq!(c.claim("w3", 60).unwrap().unwrap().pipeline, "acme/a2");

    // A limit below one is refused and an unknown customer is reported.
    assert!(c.set_account_limit("acme", Some(0)).is_err());
    assert!(c.set_account_limit("nobody", Some(2)).is_err());
    assert_eq!(
        c.account("acme").unwrap().unwrap().max_concurrent_runs,
        None
    );
}

#[test]
fn the_scheduler_leaves_a_suspended_customers_schedules_alone() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let schema = format!("cdp_it_sched_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    c.create_account("acme", "acme", "test").unwrap();
    let start = Utc::now() - chrono::Duration::hours(3);
    let yaml = |name: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 * * * *' }}\n  source: {{ connector: csv, config: {{ path: '/tmp/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '/tmp/out.parquet' }} }}\n"
        )
    };
    for (ws, name) in [("acme", "nightly"), ("default", "plain")] {
        let text = yaml(name);
        let pipeline = validate_yaml(&text).unwrap_or_else(|e| panic!("{e:?}"));
        c.register_in(ws, &pipeline, &text, start, None).unwrap();
    }
    c.set_account_status("acme", Status::Suspended).unwrap();
    let tick = c.tick(Utc::now()).unwrap();
    let names: Vec<&str> = tick.queued.iter().map(|(n, _)| n.as_str()).collect();
    assert!(names.contains(&"plain"), "{names:?}");
    assert!(!names.iter().any(|n| n.starts_with("acme/")), "{names:?}");

    // Active again: the missed fire times are handled by the misfire policy (run once by default).
    c.set_account_status("acme", Status::Active).unwrap();
    let tick = c.tick(Utc::now()).unwrap();
    assert_eq!(
        tick.queued
            .iter()
            .filter(|(n, _)| n.starts_with("acme/"))
            .count(),
        1,
        "{:?}",
        tick.queued
    );
}

#[test]
fn a_customer_with_many_queued_runs_does_not_take_every_worker() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let schema = format!("cdp_it_fair_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["acme", "globex"] {
        c.create_account(id, id, "test").unwrap();
    }
    let start = Utc::now() - chrono::Duration::minutes(10);
    // acme queued four runs first; globex queued one later.
    for (i, (ws, name)) in [
        ("acme", "a1"),
        ("acme", "a2"),
        ("acme", "a3"),
        ("acme", "a4"),
        ("globex", "g1"),
    ]
    .into_iter()
    .enumerate()
    {
        let yaml = doc(name);
        let pipeline = validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
        let at = start + chrono::Duration::seconds(i64::try_from(i).unwrap());
        c.register_in(ws, &pipeline, &yaml, at, None).unwrap();
        c.trigger(&control::pipeline_key(ws, name), at).unwrap();
    }
    let first = c.claim("w1", 60).unwrap().expect("a run");
    assert_eq!(first.pipeline, "acme/a1", "the oldest run goes first");
    let second = c.claim("w2", 60).unwrap().expect("a run");
    assert_eq!(
        second.pipeline, "globex/g1",
        "globex has nothing running, so it goes before acme's second run"
    );
    let third = c.claim("w3", 60).unwrap().expect("a run");
    assert_eq!(third.pipeline, "acme/a2");
}

/// A client's quotas (E37-2): runs asked for by hand beyond its waiting limit, or once it wrote
/// its rows for the day, are refused with a clear code; its queued runs wait while it is over its
/// rows; the scheduler's fire times are never refused.
#[test]
fn a_client_over_its_quota_is_refused_and_its_queue_waits() {
    use control::accounts::{Limits, QUEUE_FULL, ROWS_SPENT};
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let schema = format!("cdp_it_quota_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["acme", "globex"] {
        c.create_account(id, id, "test").unwrap();
    }
    let now = Utc::now();
    for (ws, name) in [("acme", "a1"), ("acme", "a2"), ("globex", "g1")] {
        let yaml = doc(name);
        let pipeline = validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
        c.register_in(ws, &pipeline, &yaml, now, None).unwrap();
    }
    let (a1, a2, g1) = (
        control::pipeline_key("acme", "a1"),
        control::pipeline_key("acme", "a2"),
        control::pipeline_key("globex", "g1"),
    );

    // Two runs may wait: a third is refused, and another client is not affected.
    let limits = Limits {
        max_queued_runs: Some(2),
        ..Limits::default()
    };
    let account = c.set_account_limits("acme", limits).unwrap();
    assert_eq!(account.max_queued_runs, Some(2));
    assert_eq!(account.view()["max_queued_runs"], 2);
    c.trigger(&a1, now).unwrap();
    c.trigger(&a2, now).unwrap();
    let later = |n: i64| now + chrono::Duration::seconds(n);
    let refused = c.trigger(&a1, later(1)).unwrap_err();
    assert_eq!(refused.code, QUEUE_FULL, "{refused:?}");
    c.trigger(&g1, now).unwrap();
    let usage = c.account_usage().unwrap();
    assert_eq!(usage["acme"].queued, 2);

    // Once a run has started there is room again.
    let started = c.claim("w1", 60).unwrap().expect("a run");
    assert_eq!(
        started.pipeline, a1,
        "acme has no run going, so it goes first"
    );
    c.trigger(&a1, later(2)).unwrap();

    // Rows: a run that wrote 1,000 rows spends acme's 500 a day; new runs are refused and the
    // queued ones wait while globex still runs.
    c.complete(
        &started,
        "w1",
        &control::queue::Outcome::Succeeded {
            run_id: "r1".into(),
            rows_read: 1000,
            rows_written: 1000,
            bytes_written: 10,
            artifacts: vec![],
            lineage: None,
        },
    )
    .unwrap();
    c.set_account_limits(
        "acme",
        Limits {
            max_rows_per_day: Some(500),
            ..Limits::default()
        },
    )
    .unwrap();
    assert_eq!(c.account_usage().unwrap()["acme"].rows_24h, 1000);
    let refused = c.trigger(&a2, later(3)).unwrap_err();
    assert_eq!(refused.code, ROWS_SPENT, "{refused:?}");
    let next = c.claim("w2", 60).unwrap().expect("globex runs");
    assert_eq!(next.pipeline, g1);
    assert!(
        c.claim("w3", 60).unwrap().is_none(),
        "acme's queued runs wait while it is over its rows"
    );

    // Lifting the limit lets them go; a limit below one is refused.
    c.set_account_limits("acme", Limits::default()).unwrap();
    assert!(c.claim("w3", 60).unwrap().is_some());
    assert!(
        c.set_account_limits(
            "acme",
            Limits {
                max_rows_per_day: Some(0),
                ..Limits::default()
            }
        )
        .is_err()
    );
    let mut admin = connectors::pg::connect(&url, &serde_json::Value::Null)
        .unwrap()
        .0;
    admin
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
