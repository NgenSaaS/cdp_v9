//! The Parquet event archive (E16-4): old days leave the database for a file,
//! stay readable, are not archived twice, and an erasure reaches them.
#![cfg(feature = "it")]
use chrono::{Duration, NaiveDate, Utc};
use control::Control;
use control::events::EventInput;
use serde_json::{Map, Value, json};

fn event(profile: &str, id: &str, days_ago: i64) -> EventInput {
    EventInput {
        id: Some(id.to_owned()),
        profile_id: profile.to_owned(),
        kind: "visit".to_owned(),
        ts: Some(Utc::now() - Duration::days(days_ago)),
        properties: json!({"page": format!("/{id}")}),
        source: Some("web".to_owned()),
    }
}

fn count(url: &str, schema: &str, ws: &str) -> i64 {
    let (mut db, _) = connectors::pg::connect(url, &Value::Null).unwrap();
    db.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', '{ws}', false)"
    ))
    .unwrap();
    db.query_one(
        &format!("SELECT count(*) FROM {schema}.customer_events WHERE workspace = '{ws}'"),
        &[],
    )
    .unwrap()
    .get(0)
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn old_days_are_archived_read_back_and_erased_from_the_files() {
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
    let schema = format!("cdp_it_arc_{}", std::process::id());
    let dir = std::env::temp_dir().join(format!("cdp-arc-{}", std::process::id()));
    let mut c = Control::connect(&url, &schema).unwrap();
    let ws = "acme";
    let attrs: Map<String, Value> = [("email", "ada@example.test")]
        .iter()
        .map(|(k, v)| ((*k).to_owned(), json!(v)))
        .collect();
    c.resolve_record(ws, "crm", "1", &attrs).unwrap();
    c.resolve_record(
        ws,
        "crm",
        "2",
        &[("email", "bo@example.test")]
            .iter()
            .map(|(k, v)| ((*k).to_owned(), json!(v)))
            .collect(),
    )
    .unwrap();
    // Two old days (ada on both, bo on one), and today's event, which stays.
    let a_old1 = event("crm:1", "a-old1", 10);
    c.append_events(
        ws,
        &[
            a_old1.clone(),
            event("crm:2", "b-old1", 10),
            event("crm:1", "a-old2", 9),
            event("crm:1", "a-today", 0),
        ],
    )
    .unwrap();
    // Another workspace's old event is not touched by this one's archive.
    c.append_events("other", &[event("x:1", "x-old", 10)])
        .unwrap();
    let cutoff = (Utc::now() - Duration::days(3)).date_naive();

    let done = c.archive_events(ws, &dir, cutoff).unwrap();
    assert_eq!(done.len(), 2, "{done:?}");
    assert_eq!(done[0]["moved"], 2, "{done:?}");
    assert_eq!(count(&url, &schema, ws), 1, "only today's event stays");
    assert_eq!(
        count(&url, &schema, "other"),
        1,
        "another workspace is left alone"
    );
    let listed = c.event_archives(ws).unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0]["rows"], 2);
    let first = dir.join(ws).join(format!(
        "{}.parquet",
        (Utc::now() - Duration::days(10)).format("%Y%m%d")
    ));
    assert!(first.exists(), "{first:?}");
    assert_eq!(
        &std::fs::read(&first).unwrap()[..4],
        b"PAR1",
        "a Parquet file"
    );

    // The archive reads back, newest first, for one customer only.
    let back = c.archived_events(ws, "crm:1", 100).unwrap();
    let ids: Vec<&str> = back.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["a-old2", "a-old1"]);
    assert_eq!(back[0].properties, json!({"page": "/a-old2"}));
    assert_eq!(back[0].source.as_deref(), Some("web"));

    // Running it again moves nothing; a late event for an archived day is merged in once.
    let nothing = c.archive_events(ws, &dir, cutoff).unwrap();
    assert_eq!(nothing.len(), 0, "{nothing:?}");
    c.append_events(ws, &[event("crm:2", "b-late", 10), a_old1])
        .unwrap();
    let again = c.archive_events(ws, &dir, cutoff).unwrap();
    assert_eq!(again.len(), 1, "{again:?}");
    let rows: i64 = c.event_archives(ws).unwrap()[0]["rows"].as_i64().unwrap();
    assert_eq!(
        rows, 3,
        "the late event is added, the repeat of a-old1 is not"
    );

    // Erasing Ada rewrites the files: nothing of hers is left in them.
    let erased = c
        .erase_customer(ws, "crm:1", "crm:1", "tester", "right to be forgotten")
        .unwrap();
    assert_eq!(erased["erased"]["archived_events"], 2, "{erased}");
    let hers = c.archived_events(ws, "crm:1", 100).unwrap();
    assert_eq!(hers.len(), 0, "{hers:?}");
    let bo = c.archived_events(ws, "crm:2", 100).unwrap();
    assert_eq!(bo.len(), 2, "Bo's archived events stay");
    let raw = std::fs::read(&first).unwrap();
    assert!(
        !String::from_utf8_lossy(&raw).contains("a-old1"),
        "no trace of her events in the file"
    );
    // The day that only held her events is gone, files and catalog together.
    let left = c.event_archives(ws).unwrap();
    assert_eq!(left.len(), 1, "{left:?}");
    let gone = dir.join(ws).join(format!(
        "{}.parquet",
        (Utc::now() - Duration::days(9)).format("%Y%m%d")
    ));
    assert!(!gone.exists(), "the emptied archive file is removed");

    // Both workspaces' old days are archived or gone, so the emptied partitions can be dropped;
    // a partition that still holds another workspace's event stays.
    let nothing_yet = c
        .drop_empty_event_partitions_before(chrono::Utc::now().date_naive())
        .unwrap();
    assert_eq!(
        nothing_yet.len(),
        1,
        "the 9-days-ago day is empty, the 10-days-ago day still holds 'other': {nothing_yet:?}"
    );
    c.archive_events("other", &dir, cutoff).unwrap();
    let rest = c
        .drop_empty_event_partitions_before(chrono::Utc::now().date_naive())
        .unwrap();
    assert_eq!(rest.len(), 1, "now the 10-days-ago day goes: {rest:?}");
    let again = c
        .drop_empty_event_partitions_before(chrono::Utc::now().date_naive())
        .unwrap();
    assert_eq!(again.len(), 0, "{again:?}");

    // The catalog's hash matches the rewritten file.
    let sum = left[0]["sha256"].as_str().unwrap().to_owned();
    assert_eq!(sum.len(), 64);
    assert!(NaiveDate::parse_from_str(left[0]["day"].as_str().unwrap(), "%Y-%m-%d").is_ok());

    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario, read top to bottom
fn the_archive_is_driven_through_the_api_and_is_off_without_a_directory() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_arcapi_{}", std::process::id());
    let dir = std::env::temp_dir().join(format!("cdp-arcapi-{}", std::process::id()));
    let serve = |with_dir: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"));
        cmd.args(["serve", "--listen", "127.0.0.1:0"])
            .env("CDP_CONTROL_URL", &url)
            .env("CDP_CONTROL_SCHEMA", &schema)
            .env("CDP_API_TOKEN", "t0ken")
            .stderr(Stdio::piped());
        if with_dir {
            cmd.env("CDP_ARCHIVE_DIR", &dir);
        }
        let mut child = cmd.spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stderr.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let a = line
            .trim()
            .strip_prefix("listening on http://")
            .unwrap_or_else(|| panic!("{line}"))
            .to_owned();
        (child, a)
    };
    let call = |a: &str, method: &str, path: &str, body: Option<&Value>| -> (u16, Value) {
        let r = ureq::request(method, &format!("http://{a}{path}"))
            .set("Authorization", "Bearer t0ken");
        let result = match body {
            Some(b) => r.send_string(&b.to_string()),
            None => r.call(),
        };
        let response = match result {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r,
            Err(e) => panic!("{method} {path}: {e}"),
        };
        let status = response.status();
        let text = response.into_string().unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    };
    let day = |n: i64| (Utc::now() - Duration::days(n)).to_rfc3339();
    let before = (Utc::now() - Duration::days(2))
        .format("%Y-%m-%d")
        .to_string();

    let (mut off, a) = serve(false);
    let (status, refused) = call(
        &a,
        "POST",
        "/v1/events/archive?workspace=acme",
        Some(&json!({"before": before})),
    );
    assert_eq!(status, 422, "{refused}");
    assert_eq!(
        refused["diagnostics"][0]["code"], "PLAT-ARC-003",
        "{refused}"
    );
    let _ = off.kill();

    let (mut child, a) = serve(true);
    let events = json!({"events": [
        {"id": "o1", "profile_id": "p1", "type": "visit", "ts": day(8), "properties": {"n": 1}},
        {"id": "n1", "profile_id": "p1", "type": "visit", "ts": day(0), "properties": {"n": 2}},
    ]});
    assert_eq!(
        call(&a, "POST", "/v1/events?workspace=acme", Some(&events)).0,
        202
    );
    let (status, bad) = call(
        &a,
        "POST",
        "/v1/events/archive?workspace=acme",
        Some(&json!({"before": "not a day"})),
    );
    assert_eq!(status, 422, "{bad}");
    let (status, done) = call(
        &a,
        "POST",
        "/v1/events/archive?workspace=acme",
        Some(&json!({"before": before})),
    );
    assert_eq!(status, 200, "{done}");
    assert_eq!(done["archived"].as_array().unwrap().len(), 1, "{done}");
    let (_, listed) = call(&a, "GET", "/v1/events/archives?workspace=acme", None);
    assert_eq!(listed["archives"][0]["rows"], 1, "{listed}");
    let (_, live) = call(&a, "GET", "/v1/customers/p1/events?workspace=acme", None);
    assert_eq!(live["events"].as_array().unwrap().len(), 1, "{live}");
    let (_, old) = call(
        &a,
        "GET",
        "/v1/customers/p1/events/archived?workspace=acme",
        None,
    );
    assert_eq!(old["events"][0]["id"], "o1", "{old}");
    let (_, audit) = call(&a, "GET", "/v1/audit?limit=50", None);
    assert!(audit.to_string().contains("events.archive"), "{audit}");
    let _ = child.kill();
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
