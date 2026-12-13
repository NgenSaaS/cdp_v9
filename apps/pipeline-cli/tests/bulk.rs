//! Bulk actions (E23-6): a selection is a filter, saved as a segment and
//! optionally an audience; ids are not accepted.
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

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_filter_becomes_a_segment_and_an_audience_without_ids() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_REQUIRE_ALL requires CDP_IT_PG_URL"
        );
        return;
    };
    let schema = format!("cdp_it_bulk_{}", std::process::id());
    let (mut child, addr) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&addr, "t0ken", m, p, b);
    let profiles: Vec<Value> = (0..40)
        .map(|n| json!({"id": format!("c{n}"), "attributes": {"city": if n % 4 == 0 { "Pune" } else { "Oslo" }}}))
        .collect();
    assert_eq!(
        admin(
            "POST",
            "/v1/customers/batch",
            Some(&json!({ "profiles": profiles }))
        )
        .0,
        200
    );
    let pune = json!({"field": "city", "op": "eq", "value": "Pune"});

    let (status, _, out) = admin(
        "POST",
        "/v1/customers/bulk",
        Some(
            &json!({"filter": pune, "segment": "pune-people", "description": "from the explorer"}),
        ),
    );
    assert_eq!(status, 200, "{out}");
    assert_eq!(
        (out["matched"].as_i64(), out["segment_created"].as_bool()),
        (Some(10), Some(true))
    );
    assert!(out["audience"].is_null());
    let (_, _, members) = admin("GET", "/v1/segments/pune-people/members?limit=100", None);
    assert_eq!(
        members["members"].as_array().unwrap().len(),
        10,
        "{members}"
    );

    // The same selection again saves nothing new.
    let (_, _, again) = admin(
        "POST",
        "/v1/customers/bulk",
        Some(&json!({"filter": pune, "segment": "pune-people"})),
    );
    assert_eq!(again["segment_created"], false);
    let (_, _, seg) = admin("GET", "/v1/segments/pune-people", None);
    assert_eq!(seg["versions"].as_array().map_or(1, Vec::len), 1, "{seg}");

    // Adding a second selection to the existing segment widens it; repeating it changes nothing.
    let oslo = json!({"field": "city", "op": "eq", "value": "Oslo"});
    let add = json!({"filter": oslo, "segment": "pune-people", "mode": "add"});
    let (status, _, out) = admin("POST", "/v1/customers/bulk", Some(&add));
    assert_eq!(status, 200, "{out}");
    assert_eq!(out["matched"], 40, "{out}");
    let (_, _, members) = admin("GET", "/v1/segments/pune-people/members?limit=100", None);
    assert_eq!(
        members["members"].as_array().unwrap().len(),
        40,
        "{members}"
    );
    let (_, _, again) = admin("POST", "/v1/customers/bulk", Some(&add));
    assert_eq!(again["segment_created"], false, "{again}");
    let (_, _, seg) = admin("GET", "/v1/segments/pune-people", None);
    assert_eq!(seg["versions"].as_array().map_or(0, Vec::len), 2, "{seg}");
    let none = json!({"filter": pune, "segment": "no-such-segment", "mode": "add"});
    assert_eq!(admin("POST", "/v1/customers/bulk", Some(&none)).0, 422);
    let odd = json!({"filter": pune, "segment": "pune-people", "mode": "merge"});
    assert_eq!(admin("POST", "/v1/customers/bulk", Some(&odd)).0, 422);

    // With an audience.
    let (status, _, out) = admin(
        "POST",
        "/v1/customers/bulk",
        Some(&json!({
            "filter": {"field": "city", "op": "eq", "value": "Oslo"},
            "segment": "oslo-people",
            "audience": {"name": "oslo-news", "purpose": "marketing_email"}
        })),
    );
    assert_eq!(status, 200, "{out}");
    assert_eq!(out["matched"], 30);
    assert_eq!(out["audience"]["name"], "oslo-news");
    assert_eq!(admin("GET", "/v1/audiences/oslo-news", None).0, 200);

    // Ids are refused; so are a bad filter and half an audience.
    for body in [
        json!({"ids": ["c1", "c2"], "filter": pune, "segment": "x"}),
        json!({"segment": "x"}),
        json!({"filter": {"field": "nope", "op": "eq", "value": 1}, "segment": "x"}),
        json!({"filter": pune, "segment": "x", "audience": {"name": "a"}}),
        json!({"filter": pune}),
    ] {
        assert_eq!(
            admin("POST", "/v1/customers/bulk", Some(&body)).0,
            422,
            "{body}"
        );
    }
    assert_eq!(admin("GET", "/v1/segments/x", None).0, 404);

    let (_, _, log) = admin("GET", "/v1/audit?limit=50", None);
    assert!(
        log.as_array()
            .unwrap()
            .iter()
            .any(|e| e["action"] == "customer.bulk" && e["detail"] == "default/pune-people")
    );
    child.kill().unwrap();
    let _ = child.wait();
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
