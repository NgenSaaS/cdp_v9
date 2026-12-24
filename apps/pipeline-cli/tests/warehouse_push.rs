//! Audience destinations in Snowflake and Databricks (E28-3, E28-4), against a local server that
//! speaks the shape of their SQL APIs. This proves what the platform sends and how it behaves when a
//! statement is still running or fails; it does not prove anything against the real services.
#![cfg(feature = "it")]
use connectors::secrets::PlatformSecrets;
use control::Control;
use pipeline_cli::audience_delivery::{deliver_now, run_one};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

type Seen = Arc<Mutex<Vec<(String, String, HashMap<String, String>, Value)>>>;

/// A fake warehouse. The first statement posted is "still running" and is asked about once;
/// after that every statement succeeds, unless `fail` is set (Databricks reports FAILED).
#[allow(clippy::too_many_lines)] // a small HTTP server, top to bottom
fn warehouse(kind: &'static str, fail: bool) -> (String, Seen) {
    let databricks = kind == "databricks";
    let bigquery = kind == "bigquery";
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let keep = seen.clone();
    std::thread::spawn(move || {
        let mut posts = 0;
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut raw = Vec::new();
            let mut buf = [0u8; 8192];
            let (head, mut body) = loop {
                let n = stream.read(&mut buf).unwrap_or(0);
                raw.extend_from_slice(&buf[..n]);
                if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break (
                        String::from_utf8_lossy(&raw[..at]).into_owned(),
                        raw[at + 4..].to_vec(),
                    );
                }
                if n == 0 {
                    break (String::new(), Vec::new());
                }
            };
            let mut lines = head.lines();
            let first = lines.next().unwrap_or_default().to_owned();
            let (method, path) = {
                let mut parts = first.split_whitespace();
                (
                    parts.next().unwrap_or_default().to_owned(),
                    parts.next().unwrap_or_default().to_owned(),
                )
            };
            let headers: HashMap<String, String> = lines
                .filter_map(|l| l.split_once(':'))
                .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
                .collect();
            let length: usize = headers
                .get("content-length")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            while body.len() < length {
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                body.extend_from_slice(&buf[..n]);
            }
            let json_body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            keep.lock()
                .unwrap()
                .push((method.clone(), path.clone(), headers, json_body));
            let (status, answer) = if bigquery && fail && method == "POST" {
                (
                    403,
                    json!({"error": {"code": 403, "message": "Access Denied: table members"}}),
                )
            } else if bigquery && method == "POST" {
                posts += 1;
                if posts == 1 {
                    (
                        200,
                        json!({"jobComplete": false, "jobReference": {"jobId": "j1", "location": "EU"}}),
                    )
                } else {
                    (200, json!({"jobComplete": true}))
                }
            } else if bigquery {
                (200, json!({"jobComplete": true}))
            } else if method == "POST" {
                posts += 1;
                match (databricks, posts, fail) {
                    (true, _, true) => (
                        200,
                        json!({"statement_id": "s", "status": {"state": "FAILED", "error": {"message": "table not found"}}}),
                    ),
                    (true, 1, _) => (
                        200,
                        json!({"statement_id": "s1", "status": {"state": "PENDING"}}),
                    ),
                    (true, _, _) => (
                        200,
                        json!({"statement_id": "s2", "status": {"state": "SUCCEEDED"}}),
                    ),
                    (false, 1, _) => (
                        202,
                        json!({"statementHandle": "h1", "statementStatusUrl": "/api/v2/statements/h1"}),
                    ),
                    (false, _, _) => (200, json!({"statementHandle": "h2"})),
                }
            } else if databricks {
                (
                    200,
                    json!({"statement_id": "s1", "status": {"state": "SUCCEEDED"}}),
                )
            } else {
                (200, json!({"statementHandle": "h1"}))
            };
            let text = answer.to_string();
            let reason = if status == 202 { "Accepted" } else { "OK" };
            let _ = write!(
                stream,
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    (url, seen)
}

fn env(name: &str) -> Option<String> {
    let value = std::env::var(name).ok().filter(|u| !u.is_empty());
    if value.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{name} is required"
        );
    }
    value
}

fn n(v: &Value, key: &str) -> i64 {
    v[key].as_i64().unwrap_or_else(|| panic!("{key} in {v}"))
}

fn set_up(c: &mut Control) {
    for id in ["p1", "p2", "p3"] {
        let map: Map<String, Value> = json!({"city": "Pune"}).as_object().unwrap().clone();
        c.put_profile("acme", id, &map).unwrap();
        c.set_consent("acme", id, "ads", "granted", "ana", None)
            .unwrap();
    }
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "eve", None).unwrap();
}

fn statements(seen: &Seen) -> Vec<(String, Value)> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|(m, ..)| m == "POST")
        .map(|(_, p, _, b)| (p.clone(), b.clone()))
        .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story per warehouse, top to bottom
fn snowflake_and_databricks_destinations_send_checked_statements_and_wait_for_them() {
    let Some(pg) = env("CDP_IT_PG_URL") else {
        return;
    };
    for kind in ["snowflake", "databricks"] {
        let databricks = kind == "databricks";
        let (address, seen) = warehouse(
            if databricks {
                "databricks"
            } else {
                "snowflake"
            },
            false,
        );
        let tag = std::process::id();
        let schema = format!("cdp_it_wh{}_{tag}", &kind[..4]);
        let mut c = Control::connect(&pg, &schema).unwrap();
        let dir = std::env::temp_dir().join(format!("cdp-wh-{kind}-{tag}"));
        std::fs::create_dir_all(&dir).unwrap();

        std::fs::write(dir.join("acme.wh-url"), &address).unwrap();

        std::fs::write(dir.join("acme.wh-token"), "tok-very-secret-123").unwrap();
        let secrets = PlatformSecrets::with_file_directory(&dir);
        set_up(&mut c);

        // Refused: a token that is not a secret reference, a table that is not three names.
        let base = |extra: Value| {
            let mut d = json!({"kind": kind, "url": "secret://file/acme.wh-url", "token": "secret://file/acme.wh-token",
                "table": "DB.PUBLIC.MEMBERS", "audience_column": "audience"});
            if databricks {
                d["warehouse_id"] = json!("abc-123");
            }
            for (k, v) in extra.as_object().unwrap() {
                d[k] = v.clone();
            }
            d
        };
        assert!(
            c.put_audience(
                "acme",
                "w",
                "ana",
                None,
                "pune",
                "ads",
                &base(json!({"token": "hunter22"}))
            )
            .is_err()
        );
        assert!(
            c.put_audience(
                "acme",
                "w",
                "ana",
                None,
                "pune",
                "ads",
                &base(json!({"table": "MEMBERS"}))
            )
            .is_err()
        );
        assert!(
            c.put_audience(
                "acme",
                "w",
                "ana",
                None,
                "pune",
                "ads",
                &base(json!({"table": "a.b.c; drop"}))
            )
            .is_err()
        );
        c.put_audience("acme", "w", "ana", None, "pune", "ads", &base(json!({})))
            .unwrap();

        let one = n(&c.sync_audience("acme", "w", "eve", None).unwrap(), "id");
        let done = deliver_now(&mut c, "acme", "w", one, &secrets).unwrap();
        assert_eq!(
            (done["status"].as_str().unwrap(), n(&done, "adds_sent")),
            ("delivered", 3),
            "{kind}: {done}"
        );
        let sent = statements(&seen);
        assert_eq!(sent.len(), 1, "{kind}: one statement for three additions");
        let (path, body) = &sent[0];
        assert!(
            body["statement"]
                .as_str()
                .unwrap()
                .starts_with("MERGE INTO DB.PUBLIC.MEMBERS")
                || body["statement"]
                    .as_str()
                    .unwrap()
                    .starts_with("MERGE INTO DB.PUBLIC.MEMBERS")
        );
        assert!(
            !body["statement"].as_str().unwrap().contains('\''),
            "{kind}: no value is written into the SQL text"
        );
        if databricks {
            assert_eq!(path, "/api/2.0/sql/statements/");
            let names: Vec<&str> = body["parameters"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p["value"].as_str().unwrap())
                .collect();
            assert_eq!(names, ["p1", "w", "p2", "w", "p3", "w"]);
            assert_eq!(body["warehouse_id"], "abc-123");
        } else {
            assert_eq!(path, "/api/v2/statements");
            assert_eq!(
                body["bindings"]["1"],
                json!({"type": "TEXT", "value": "p1"})
            );
            assert_eq!(body["bindings"]["6"], json!({"type": "TEXT", "value": "w"}));
        }
        // The running statement was asked about before the delivery was called done.
        let gets = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, ..)| m == "GET")
            .count();
        assert_eq!(
            gets, 1,
            "{kind}: waited for the statement that was still running"
        );
        // The token went in a header and nowhere else.
        let auth = seen.lock().unwrap()[0].2.get("authorization").cloned();
        assert_eq!(auth.as_deref(), Some("Bearer tok-very-secret-123"));
        assert!(
            !done.to_string().contains("tok-very-secret-123"),
            "{kind}: evidence holds no token"
        );

        // A repeat sends the same MERGE, which the warehouse treats as a no-op.
        let before = statements(&seen).len();
        let (mut db, _) = connectors::pg::connect(&pg, &Value::Null).unwrap();
        db.execute("SELECT set_config('cdp.workspace', 'acme', false)", &[])
            .unwrap();
        db.execute(
            &format!(
                "UPDATE {schema}.audience_deliveries SET status = 'queued' WHERE sync_id = $1"
            ),
            &[&one],
        )
        .unwrap();
        let d = c.claim_delivery().unwrap().unwrap();
        run_one(&mut c, &d, &secrets).unwrap();
        let again = statements(&seen);
        assert_eq!(again.len(), before + 1);
        assert_eq!(
            again[before].1["statement"], body["statement"],
            "{kind}: a repeat is the same MERGE"
        );

        // A withdrawal becomes a removal.
        c.set_consent("acme", "p2", "ads", "withdrawn", "ana", None)
            .unwrap();
        let two = n(&c.sync_audience("acme", "w", "eve", None).unwrap(), "id");
        let done = deliver_now(&mut c, "acme", "w", two, &secrets).unwrap();
        assert_eq!((n(&done, "adds_sent"), n(&done, "removes_sent")), (0, 1));
        let last = statements(&seen).pop().unwrap().1;
        assert!(
            last["statement"]
                .as_str()
                .unwrap()
                .contains("WHEN MATCHED THEN DELETE"),
            "{kind}"
        );
        drop(c);
        let _ = std::fs::remove_dir_all(&dir);
        let (mut admin, _) = connectors::pg::connect(&pg, &Value::Null).unwrap();
        admin
            .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .unwrap();
    }
}

#[test]
fn a_statement_the_warehouse_refuses_fails_the_delivery_with_the_warehouse_reason() {
    let Some(pg) = env("CDP_IT_PG_URL") else {
        return;
    };
    let (address, _seen) = warehouse("databricks", true);
    let tag = std::process::id();
    let schema = format!("cdp_it_whfail_{tag}");
    let mut c = Control::connect(&pg, &schema).unwrap();
    let dir = std::env::temp_dir().join(format!("cdp-whfail-{tag}"));
    std::fs::create_dir_all(&dir).unwrap();

    std::fs::write(dir.join("acme.wh-url"), &address).unwrap();

    std::fs::write(dir.join("acme.wh-token"), "tok-very-secret-123").unwrap();
    let secrets = PlatformSecrets::with_file_directory(&dir);
    set_up(&mut c);
    c.put_audience(
        "acme", "w", "ana", None, "pune", "ads",
        &json!({"kind": "databricks", "url": "secret://file/acme.wh-url", "token": "secret://file/acme.wh-token",
                "table": "main.crm.members", "warehouse_id": "abc-123"}),
    )
    .unwrap();
    let one = n(&c.sync_audience("acme", "w", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "w", one, &secrets).unwrap();
    assert_ne!(done["status"], "delivered", "{done}");
    let text = done.to_string();
    assert!(
        text.contains("table not found"),
        "the warehouse's reason is shown: {text}"
    );
    assert!(!text.contains("tok-very-secret-123"), "{text}");
    drop(c);
    let _ = std::fs::remove_dir_all(&dir);
    let (mut admin, _) = connectors::pg::connect(&pg, &Value::Null).unwrap();
    admin
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
fn a_bigquery_destination_sends_named_parameters_waits_and_shows_the_refusal() {
    let Some(pg) = env("CDP_IT_PG_URL") else {
        return;
    };
    let tag = std::process::id();
    for refuse in [false, true] {
        let (address, seen) = warehouse("bigquery", refuse);
        let schema = format!("cdp_it_bq{}_{tag}", u8::from(refuse));
        let mut c = Control::connect(&pg, &schema).unwrap();
        let dir = std::env::temp_dir().join(format!("cdp-bq{}-{tag}", u8::from(refuse)));
        std::fs::create_dir_all(&dir).unwrap();

        std::fs::write(dir.join("acme.wh-url"), &address).unwrap();

        std::fs::write(dir.join("acme.wh-token"), "ya29.very-secret-token").unwrap();
        let secrets = PlatformSecrets::with_file_directory(&dir);
        set_up(&mut c);
        let dest = json!({"kind": "bigquery", "url": "secret://file/acme.wh-url", "token": "secret://file/acme.wh-token",
            "table": "my-proj.crm.members", "audience_column": "audience", "location": "EU"});
        assert!(
            c.put_audience("acme", "w", "ana", None, "pune", "ads",
                &json!({"kind": "bigquery", "url": "secret://file/acme.wh-url", "token": "plain", "table": "my-proj.crm.members"}))
                .is_err(),
            "the token must be a secret reference"
        );
        c.put_audience("acme", "w", "ana", None, "pune", "ads", &dest)
            .unwrap();
        let one = n(&c.sync_audience("acme", "w", "eve", None).unwrap(), "id");
        let done = deliver_now(&mut c, "acme", "w", one, &secrets).unwrap();
        let text = done.to_string();
        assert!(
            !text.contains("ya29.very-secret-token"),
            "no token in the evidence: {text}"
        );
        if refuse {
            assert_ne!(done["status"], "delivered", "{text}");
            assert!(
                text.contains("Access Denied"),
                "the reason is shown: {text}"
            );
        } else {
            assert_eq!(done["status"], "delivered", "{text}");
            let sent = statements(&seen);
            assert_eq!(sent.len(), 1, "one query for three additions");
            let (path, body) = &sent[0];
            assert_eq!(path, "/bigquery/v2/projects/my-proj/queries");
            let sql = body["query"].as_str().unwrap();
            assert!(sql.starts_with("MERGE INTO `my-proj.crm.members`"), "{sql}");
            assert!(sql.contains("UNION ALL") && sql.contains("@p0") && !sql.contains('\''));
            assert_eq!(body["parameterMode"], "NAMED");
            assert_eq!(body["location"], "EU");
            let values: Vec<&str> = body["queryParameters"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p["parameterValue"]["value"].as_str().unwrap())
                .collect();
            assert_eq!(values, ["p1", "w", "p2", "w", "p3", "w"]);
            let gets = seen
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, ..)| m == "GET")
                .count();
            assert_eq!(gets, 1, "asked about the running job once");
            let auth = seen.lock().unwrap()[0].2.get("authorization").cloned();
            assert_eq!(auth.as_deref(), Some("Bearer ya29.very-secret-token"));
        }
        drop(c);
        let _ = std::fs::remove_dir_all(&dir);
        let (mut admin, _) = connectors::pg::connect(&pg, &Value::Null).unwrap();
        admin
            .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .unwrap();
    }
}
