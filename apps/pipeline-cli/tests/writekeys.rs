//! Write keys and the event collection API (E19-3): a key sends events into
//! one workspace and nothing else, is rate limited, drops duplicates, and
//! stops working when revoked.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let address = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    (child, address)
}

/// Returns the status, the Retry-After header and the body.
fn call(
    address: &str,
    token: &str,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> (u16, Option<String>, Value) {
    let request = ureq::request(method, &format!("http://{address}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let result = match body {
        Some(b) => request.send_string(&b.to_string()),
        None => request.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{method} {path}: {e}"),
    };
    let status = response.status();
    let retry = response.header("retry-after").map(str::to_owned);
    let text = response.into_string().unwrap();
    (
        status,
        retry,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

fn events(ids: std::ops::Range<u32>) -> Value {
    json!({ "events": ids.map(|i| json!({
        "id": format!("e{i}"), "profile_id": "p1", "type": "page_view",
        "ts": "2026-12-01T10:00:00Z", "properties": {"n": i},
    })).collect::<Vec<_>>() })
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_write_key_sends_events_into_its_workspace_and_nothing_else() {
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
    let schema = format!("cdp_it_wk_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&a, "t0ken", m, p, b);

    // A key is created once and shown once; bad requests are refused.
    let (status, _, bad) = admin(
        "POST",
        "/v1/write-keys?workspace=acme",
        Some(&json!({"name": "", "rate_per_sec": 5})),
    );
    assert_eq!(status, 422, "{bad}");
    let (status, _, made) = admin(
        "POST",
        "/v1/write-keys?workspace=acme",
        Some(&json!({"name": "website", "rate_per_sec": 5})),
    );
    assert_eq!(status, 201, "{made}");
    let key = made["key"].as_str().unwrap().to_owned();
    let id = made["id"].as_str().unwrap().to_owned();
    assert!(key.starts_with("cdpw_") && key.contains(&id), "{key}");
    let (_, _, listed) = admin("GET", "/v1/write-keys?workspace=acme", None);
    assert_eq!(listed["keys"][0]["name"], "website");
    assert!(
        !listed.to_string().contains(&key),
        "the key is never listed"
    );
    let (_, _, other) = admin("GET", "/v1/write-keys?workspace=other", None);
    assert_eq!(other["keys"], json!([]));

    // The key sends events; a repeat of the same ids is dropped.
    let send =
        |ws: &str, body: &Value| call(&a, &key, "POST", &format!("/v1/events{ws}"), Some(body));
    let (status, _, done) = send("", &events(0..3));
    assert_eq!(status, 202, "{done}");
    assert_eq!(done, json!({"accepted": 3, "duplicates": 0}));
    let (_, _, again) = send("", &events(0..3));
    assert_eq!(again, json!({"accepted": 0, "duplicates": 3}));
    // They landed in the key's workspace, not another one.
    let (_, _, mine) = admin("GET", "/v1/customers/p1/events?workspace=acme", None);
    assert_eq!(mine["events"].as_array().unwrap().len(), 3, "{mine}");
    let (_, _, theirs) = admin("GET", "/v1/customers/p1/events?workspace=other", None);
    assert_eq!(theirs["events"].as_array().unwrap().len(), 0, "{theirs}");

    // It cannot name another workspace, read anything or manage keys.
    let (status, _, refused) = send("?workspace=other", &events(10..11));
    assert_eq!(status, 403, "{refused}");
    assert_eq!(
        refused["diagnostics"][0]["code"], "PLAT-ACCT-005",
        "{refused}"
    );
    for (method, path) in [
        ("GET", "/v1/customers?workspace=acme"),
        ("GET", "/v1/write-keys?workspace=acme"),
        ("GET", "/v1/overview"),
        ("POST", "/v1/write-keys?workspace=acme"),
    ] {
        let (status, _, answer) = call(&a, &key, method, path, Some(&json!({})));
        assert_eq!(status, 403, "{method} {path}: {answer}");
    }

    // An id without a time is refused: a retry would be stamped later and
    // stored again. (An id and a time are the event's key.)
    let (status, _, why) = send(
        "",
        &json!({"events": [{"id": "x1", "profile_id": "p1", "type": "page_view"}]}),
    );
    assert_eq!(status, 422, "{why}");
    assert!(
        why.to_string().contains("ts: required when id is given"),
        "{why}"
    );

    // An invalid event refuses the whole batch and is counted as such.
    let (status, _, invalid) = send(
        "",
        &json!({"events": [{"profile_id": "p1", "type": "Bad Type"}]}),
    );
    assert_eq!(status, 422, "{invalid}");

    // Rate: 5 a second, a burst of ten. Keep sending ten at a time: the key
    // is refused with a Retry-After, and a refused batch stores nothing.
    let mut stored = 3_usize;
    let mut limited = 0_u32;
    for round in 0..5_u32 {
        let from = 100 + round * 10;
        let (status, retry, answer) = send("", &events(from..from + 10));
        if status == 429 {
            assert_eq!(answer["diagnostics"][0]["code"], "PLAT-API-429");
            assert!(retry.is_some_and(|r| r.parse::<u32>().is_ok_and(|s| s >= 1)));
            limited += 1;
            break;
        }
        assert_eq!(status, 202, "{answer}");
        stored += 10;
    }
    assert_eq!(limited, 1, "the key was never rate limited");
    let (_, _, all) = admin(
        "GET",
        "/v1/customers/p1/events?workspace=acme&limit=500",
        None,
    );
    assert_eq!(all["events"].as_array().unwrap().len(), stored, "{all}");

    // The monitor shows what came in and what was refused.
    let (status, _, mon) = admin(
        "GET",
        "/v1/ingestion/monitor?workspace=acme&minutes=5",
        None,
    );
    assert_eq!(status, 200, "{mon}");
    let t = &mon["totals"];
    assert_eq!(t["accepted"], stored, "{mon}");
    assert_eq!(t["duplicates"], 3, "{mon}");
    assert_eq!(t["invalid_batches"], 2, "{mon}");
    assert_eq!(t["rate_limited"], 1, "{mon}");
    assert_eq!(mon["per_minute"].as_array().unwrap().len(), 5);
    assert!(mon["lag_seconds"].as_i64().is_some_and(|l| l < 60), "{mon}");
    assert_eq!(mon["senders"][0]["actor"], format!("writekey:{id}"));
    // The per-minute series adds up to the totals.
    let summed: i64 = mon["per_minute"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["accepted"].as_i64().unwrap())
        .sum();
    assert_eq!(summed, t["accepted"].as_i64().unwrap());
    let (_, _, none) = admin("GET", "/v1/ingestion/monitor?workspace=other", None);
    assert_eq!(none["totals"]["accepted"], 0);
    assert!(none["last_event_at"].is_null());
    let (status, _, _) = admin(
        "GET",
        "/v1/ingestion/monitor?workspace=acme&minutes=0",
        None,
    );
    assert_eq!(status, 422);

    // A wrong key is a 401; a revoked key stops at once.
    let (status, _, _) = call(
        &a,
        "cdpw_0000_nope",
        "POST",
        "/v1/events",
        Some(&events(0..1)),
    );
    assert_eq!(status, 401);
    let (status, _, _) = admin(
        "DELETE",
        &format!("/v1/write-keys/{id}?workspace=acme"),
        None,
    );
    assert_eq!(status, 200);
    let (status, _, _) = send("", &events(200..201));
    assert_eq!(status, 401, "a revoked key is refused");
    let (status, _, _) = admin(
        "DELETE",
        &format!("/v1/write-keys/{id}?workspace=acme"),
        None,
    );
    assert_eq!(status, 404, "already revoked");

    // The audit log names the key, not its secret.
    let (_, _, log) = admin("GET", "/v1/audit?limit=200", None);
    let text = log.to_string();
    assert!(
        text.contains("writekey.create") && text.contains("writekey.revoke"),
        "{text}"
    );
    assert!(text.contains(&format!("writekey:{id}")), "{text}");
    assert!(!text.contains(&key), "the key is never logged");

    let _ = child.kill();
    let _ = child.wait();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn a_key_limited_to_event_types_sends_only_those() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_wkk_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&a, "t0ken", m, p, b);
    let (status, _, bad) = admin(
        "POST",
        "/v1/write-keys?workspace=acme",
        Some(&json!({"name": "web", "kinds": ["Not Valid"]})),
    );
    assert_eq!(status, 422, "{bad}");
    let (status, _, made) = admin(
        "POST",
        "/v1/write-keys?workspace=acme",
        Some(&json!({"name": "web", "kinds": ["page_view"]})),
    );
    assert_eq!(status, 201, "{made}");
    assert_eq!(made["kinds"], json!(["page_view"]));
    let key = made["key"].as_str().unwrap().to_owned();
    let (_, _, listed) = admin("GET", "/v1/write-keys?workspace=acme", None);
    assert_eq!(listed["keys"][0]["kinds"], json!(["page_view"]), "{listed}");
    let event = |id: &str, kind: &str| json!({"events": [{"id": id, "profile_id": "p1", "type": kind, "ts": "2026-01-01T00:00:00Z"}]});
    let send = |body: &Value| call(&a, &key, "POST", "/v1/events", Some(body));
    let (status, _, ok) = send(&event("e1", "page_view"));
    assert_eq!(status, 202, "{ok}");
    let (status, _, refused) = send(&event("e2", "purchase"));
    assert_eq!(status, 403, "{refused}");
    assert!(refused.to_string().contains("purchase"), "{refused}");
    // A batch with one outside type is refused whole.
    let mixed = json!({"events": [
        {"id": "e3", "profile_id": "p1", "type": "page_view", "ts": "2026-01-01T00:00:00Z"},
        {"id": "e4", "profile_id": "p1", "type": "purchase", "ts": "2026-01-01T00:00:00Z"}]});
    let (status, _, _) = send(&mixed);
    assert_eq!(status, 403);
    let (_, _, mine) = admin("GET", "/v1/customers/p1/events?workspace=acme", None);
    assert_eq!(mine["events"].as_array().unwrap().len(), 1, "{mine}");
    // An unrestricted key still sends any type.
    let (_, _, any) = admin(
        "POST",
        "/v1/write-keys?workspace=acme",
        Some(&json!({"name": "server"})),
    );
    let any_key = any["key"].as_str().unwrap().to_owned();
    let (status, _, ok) = call(
        &a,
        &any_key,
        "POST",
        "/v1/events",
        Some(&event("e5", "purchase")),
    );
    assert_eq!(status, 202, "{ok}");
    let _ = child.kill();
    let _ = child.wait();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
