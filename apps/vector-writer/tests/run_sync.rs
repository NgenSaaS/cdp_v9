//! The running service (E29-7): `start_with_token` with a full configuration copies the feed into
//! a real pgvector, sweeps out a customer the platform no longer lists, and reports it on
//! /metrics; and it stays up, reporting failures, when its database cannot be reached.
#![cfg(feature = "it")]
mod common;
use common::{World, profile, raw, serve};
use std::io::{Read, Write};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use vector_writer::{Config, start_with_token};

fn get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out.split("\r\n\r\n").nth(1).unwrap_or_default().to_owned()
}

fn metric(addr: std::net::SocketAddr, name: &str) -> u64 {
    get(addr, "/metrics")
        .lines()
        .find_map(|l| {
            l.strip_prefix(&format!("{name} "))
                .and_then(|v| v.trim().parse().ok())
        })
        .unwrap_or(0)
}

fn wait_for(what: &str, mut f: impl FnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(20);
    while Instant::now() < until {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out waiting for {what}");
}

fn config(base: &str, pg_secret: &str, dir: &std::path::Path, table: &str) -> Config {
    Config::parse(&format!(
        "platform:\n  url: {base}\n  token: secret://env/PLATFORM_TOKEN\n  workspace: acme\nlisten: 127.0.0.1:0\npoll_seconds: 1\n\
         embedding:\n  provider: openai_compatible\n  url: {base}/v1/embeddings\n  model: m\n  max_retries: 0\n  dimensions: 4\n\
         guard:\n  text_fields: [bio]\n  metadata_fields: [city]\n\
         target:\n  kind: pgvector\n  url: secret://env/{pg_secret}\n  table: {table}\n\
         sync:\n  purpose: personalisation\n  checkpoint: {}/cp.json\n",
        dir.display()
    ))
    .unwrap()
}

#[test]
fn the_service_copies_the_feed_sweeps_strangers_and_reports_it() {
    let world = Arc::new(Mutex::new(World::default()));
    let base = serve(world.clone());
    let dir = std::env::temp_dir().join(format!("vw-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let table = format!("vw_run_{}", std::process::id());
    raw()
        .batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    {
        let mut w = world.lock().unwrap();
        w.events = vec![
            profile(1, "p1", "tea for two", "Oslo"),
            profile(2, "p2", "an erased customer", "Rome"),
        ];
        // The platform lists only p1 as eligible: p2 was erased and left no event.
        w.eligible = vec!["p1".into()];
    }
    // The database's address comes from the environment, as a deployment would give it.
    let cfg = config(&base, "VW_IT_PGVECTOR_URL", &dir, &table);
    let stop = Arc::new(AtomicBool::new(false));
    let handle = start_with_token(&cfg, "t0ken".into(), stop).unwrap();
    wait_for("both points written", || {
        metric(handle.addr, "vector_writer_points_written_total") >= 2
    });
    wait_for("the stranger swept", || {
        metric(handle.addr, "vector_writer_points_swept_total") >= 1
    });
    let ids: Vec<String> = raw()
        .query(&format!("SELECT id FROM {table} ORDER BY id"), &[])
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        ids,
        vec!["p1"],
        "p2 was written from the feed and then swept: erasure reached the vectors"
    );
    assert!(metric(handle.addr, "vector_writer_sync_last_ok_timestamp_seconds") > 0);
    handle.stop();
    raw()
        .batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_service_stays_up_and_says_so_when_its_database_cannot_be_used() {
    let world = Arc::new(Mutex::new(World::default()));
    let base = serve(world);
    let dir = std::env::temp_dir().join(format!("vw-run-bad-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // PATH is a variable that is always set and is certainly not a database address.
    let cfg = config(&base, "PATH", &dir, "never_made");
    let handle = start_with_token(&cfg, "t0ken".into(), Arc::new(AtomicBool::new(false))).unwrap();
    wait_for("failures counted", || {
        metric(handle.addr, "vector_writer_sync_failures_total") >= 1
    });
    assert_eq!(
        get(handle.addr, "/healthz").trim(),
        "ok",
        "the service itself is fine"
    );
    assert_eq!(
        metric(handle.addr, "vector_writer_sync_last_ok_timestamp_seconds"),
        0,
        "and says it has never synced"
    );
    handle.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

fn get_with(addr: std::net::SocketAddr, path: &str, bearer: Option<&str>) -> (u16, String) {
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let auth = bearer.map_or(String::new(), |b| format!("Authorization: Bearer {b}\r\n"));
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: x\r\n{auth}Connection: close\r\n\r\n"
    )
    .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    let code = out
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    (
        code,
        out.split("\r\n\r\n").nth(1).unwrap_or_default().to_owned(),
    )
}

#[test]
fn the_console_view_shows_rules_blocks_and_runs_without_customer_content() {
    let world = Arc::new(Mutex::new(World::default()));
    let base = serve(world.clone());
    let dir = std::env::temp_dir().join(format!("vw-view-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let table = format!("vw_view_{}", std::process::id());
    raw()
        .batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    {
        let mut w = world.lock().unwrap();
        w.events = vec![
            profile(1, "p1", "tea for two", "Oslo"),
            profile(2, "p2", "wants the forbidden thing", "Rome"),
        ];
        w.eligible = vec!["p1".into(), "p2".into()];
    }
    // HOME is always set; its value stands in for the token the deployment would supply.
    let token = std::env::var("HOME").unwrap();
    let text = format!(
        "platform:\n  url: {base}\n  token: secret://env/PLATFORM_TOKEN\n  workspace: acme\nlisten: 127.0.0.1:0\npoll_seconds: 1\nstatus_token: secret://env/HOME\n\
         embedding:\n  provider: openai_compatible\n  url: {base}/v1/embeddings\n  model: m\n  max_retries: 0\n  dimensions: 4\n\
         guard:\n  text_fields: [bio]\n  metadata_fields: [city]\n  deny_terms: [forbidden]\n\
         budget:\n  daily_requests: 1000\n\
         target:\n  kind: pgvector\n  url: secret://env/VW_IT_PGVECTOR_URL\n  table: {table}\n\
         sync:\n  purpose: personalisation\n  checkpoint: {d}/cp.json\n  evidence_dir: {d}/ev\n",
        d = dir.display()
    );
    let cfg = Config::parse(&text).unwrap();
    let handle = start_with_token(&cfg, "t0ken".into(), Arc::new(AtomicBool::new(false))).unwrap();
    wait_for("one point written", || {
        metric(handle.addr, "vector_writer_points_written_total") >= 1
    });

    assert_eq!(get_with(handle.addr, "/v1/status", None).0, 401);
    assert_eq!(get_with(handle.addr, "/v1/status", Some("wrong")).0, 401);
    let mut view = serde_json::Value::Null;
    wait_for("a snapshot with the block", || {
        let (code, body) = get_with(handle.addr, "/v1/status", Some(&token));
        view = serde_json::from_str(&body).unwrap_or_default();
        code == 200
            && view["recent_blocks"]
                .as_array()
                .is_some_and(|b| !b.is_empty())
    });
    assert_eq!(view["source"], "platform_feed");
    assert_eq!(view["target"], "pgvector");
    assert_eq!(view["guardrails"]["deny_terms"], 1);
    assert_eq!(view["blocked"]["deny_term"], 1);
    assert_eq!(view["recent_blocks"][0]["id"], "p2");
    assert_eq!(view["recent_blocks"][0]["reason"], "deny_term");
    assert_eq!(view["spend"]["daily_requests_cap"], 1000);
    assert!(view["spend"]["day_requests"].as_u64().unwrap() >= 1);
    assert_ne!(view["runs"].as_array().unwrap().as_slice(), []);
    // Neither a customer's words nor the phrase the rule looks for is in the view.
    let whole = view.to_string();
    for secret in ["tea for two", "forbidden", "Oslo", "Rome", &token] {
        assert!(!whole.contains(secret), "the view holds {secret}");
    }
    handle.stop();
    raw()
        .batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
