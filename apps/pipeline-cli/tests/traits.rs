//! Computed traits (E27): defined from events, stored as an attribute, usable in a search.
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
fn a_trait_is_worked_out_from_events_and_filters_like_any_attribute() {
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
    let schema = format!("cdp_it_trait_{}", std::process::id());
    let (mut child, addr) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&addr, "t0ken", m, p, b);
    let put = |name: &str, body: Value| admin("PUT", &format!("/v1/traits/{name}"), Some(&body));
    let compute = |name: &str| admin("POST", &format!("/v1/traits/{name}/compute"), None);
    let day = |ago: i64| (chrono::Utc::now() - chrono::Duration::days(ago)).to_rfc3339();

    admin(
        "POST",
        "/v1/customers/batch",
        Some(&json!({"profiles": [
            {"id": "p1", "attributes": {"city": "Pune"}},
            {"id": "p2", "attributes": {"city": "Pune"}},
            {"id": "p3", "attributes": {"city": "Oslo"}},
        ]})),
    );
    let events = json!({"events": [
        {"id": "e1", "profile_id": "p1", "type": "purchase", "ts": day(1), "properties": {"amount": 10, "city": "Pune"}},
        {"id": "e2", "profile_id": "p1", "type": "purchase", "ts": day(2), "properties": {"amount": "20.5", "city": "Goa"}},
        {"id": "e3", "profile_id": "p1", "type": "purchase", "ts": day(3), "properties": {"amount": "abc"}},
        {"id": "e4", "profile_id": "p1", "type": "purchase", "ts": day(40), "properties": {"amount": 1000, "city": "Oslo"}},
        {"id": "e5", "profile_id": "p2", "type": "purchase", "ts": day(1), "properties": {"amount": 5}},
        {"id": "e6", "profile_id": "p2", "type": "refund", "ts": day(1), "properties": {"amount": 99}},
    ]});
    assert_eq!(admin("POST", "/v1/events", Some(&events)).0, 202);

    // Definitions: good ones, and the refusals.
    let spend =
        json!({"event_kind": "purchase", "aggregate": "sum", "field": "amount", "window_days": 30});
    assert_eq!(put("x_spend_30d", spend.clone()).0, 201);
    assert_eq!(
        put("x_spend_30d", spend.clone()).0,
        200,
        "saving again is fine"
    );
    assert_eq!(
        put(
            "x_orders",
            json!({"event_kind": "purchase", "aggregate": "count"})
        )
        .0,
        201
    );
    assert_eq!(
        put(
            "x_last_city",
            json!({"event_kind": "purchase", "aggregate": "last", "field": "city"})
        )
        .0,
        201
    );
    assert_eq!(
        put(
            "x_biggest",
            json!({"event_kind": "purchase", "aggregate": "max", "field": "amount"})
        )
        .0,
        201
    );
    for (name, body) in [
        (
            "xp_secret",
            json!({"event_kind": "purchase", "aggregate": "count"}),
        ),
        (
            "spend",
            json!({"event_kind": "purchase", "aggregate": "count"}),
        ),
        (
            "x_a",
            json!({"event_kind": "purchase", "aggregate": "median", "field": "amount"}),
        ),
        ("x_b", json!({"event_kind": "purchase", "aggregate": "sum"})),
        (
            "x_c",
            json!({"event_kind": "purchase", "aggregate": "count", "field": "amount"}),
        ),
        (
            "x_d",
            json!({"event_kind": "Purchase; drop", "aggregate": "count"}),
        ),
        (
            "x_e",
            json!({"event_kind": "purchase", "aggregate": "sum", "field": "amount", "window_days": 0}),
        ),
        (
            "x_f",
            json!({"event_kind": "purchase", "aggregate": "sum", "field": "a'b"}),
        ),
        (
            "x_g",
            json!({"event_kind": "purchase", "aggregate": "sum", "field": "amount", "extra": 1}),
        ),
    ] {
        assert_eq!(put(name, body).0, 422, "{name}");
    }
    assert_eq!(
        put(
            "x_orders",
            json!({"event_kind": "purchase", "aggregate": "last", "field": "city"})
        )
        .0,
        422,
        "a type cannot change"
    );

    // Preview stores nothing.
    let (status, _, p) = admin("POST", "/v1/traits/x_spend_30d/preview", None);
    assert_eq!(status, 200, "{p}");
    assert_eq!(p["sample"].as_array().unwrap().len(), 2, "{p}");
    let (_, _, before) = admin("GET", "/v1/customers/p1", None);
    assert!(
        before["attributes"].get("x_spend_30d").is_none(),
        "{before}"
    );

    // Compute: the window, the unreadable number, the other kind of event.
    let (status, _, out) = compute("x_spend_30d");
    assert_eq!(
        (status, out["profiles_with_value"].as_i64()),
        (200, Some(2)),
        "{out}"
    );
    for name in ["x_orders", "x_last_city", "x_biggest"] {
        assert_eq!(compute(name).0, 200, "{name}");
    }
    let value = |id: &str, name: &str| {
        let (_, _, p) = admin("GET", &format!("/v1/customers/{id}"), None);
        p["attributes"][name].clone()
    };
    assert_eq!(value("p1", "x_spend_30d").as_f64(), Some(30.5));
    assert_eq!(
        value("p2", "x_spend_30d").as_f64(),
        Some(5.0),
        "refunds are another kind"
    );
    assert!(value("p3", "x_spend_30d").is_null(), "no events, no value");
    assert_eq!(
        value("p1", "x_orders").as_i64(),
        Some(4),
        "count ignores the window and the field"
    );
    assert_eq!(
        value("p1", "x_last_city").as_str(),
        Some("Pune"),
        "the latest event with a city"
    );
    assert_eq!(
        value("p1", "x_biggest").as_f64(),
        Some(1000.0),
        "the old purchase is outside only the 30-day trait"
    );

    // A trait is an ordinary attribute: filter and sort on it.
    let (status, _, r) = admin(
        "POST",
        "/v1/customers/search",
        Some(&json!({"filter": {"field": "x_spend_30d", "op": "gt", "value": 10}, "count": true})),
    );
    assert_eq!((status, r["total"].as_i64()), (200, Some(1)), "{r}");
    assert_eq!(r["profiles"][0]["id"], "p1");

    // New events change the value once; computing again changes nothing.
    let more = json!({"events": [
        {"id": "e7", "profile_id": "p2", "type": "purchase", "ts": day(0), "properties": {"amount": 100}},
    ]});
    assert_eq!(admin("POST", "/v1/events", Some(&more)).0, 202);
    let (_, _, out) = compute("x_spend_30d");
    assert_eq!(out["changed"].as_i64(), Some(1), "{out}");
    assert_eq!(value("p2", "x_spend_30d").as_f64(), Some(105.0));
    let (_, _, out) = compute("x_spend_30d");
    assert_eq!(out["changed"].as_i64(), Some(0), "{out}");

    // A segment on a trait evaluates like one on any attribute (E27-5).
    assert_eq!(
        admin(
            "PUT",
            "/v1/segments/big-spenders",
            Some(&json!({"definition": {"filter": {"field": "x_spend_30d", "op": "gte", "value": 100}}}))
        )
        .0,
        201
    );
    assert_eq!(
        admin(
            "POST",
            "/v1/segments/big-spenders/publish",
            Some(&json!({}))
        )
        .0,
        200
    );
    let (_, _, ev) = admin(
        "POST",
        "/v1/segments/big-spenders/evaluate",
        Some(&json!({})),
    );
    assert_eq!(ev["members"], 1, "only p2 spent 100 or more: {ev}");

    // A trait recomputes on a schedule (E27-3). One more purchase arrives; the scheduler pass
    // (given a later clock, as the real one is) brings the value up to date.
    let schedule = |kind: &str, name: &str| {
        admin(
            "PUT",
            &format!("/v1/refresh-schedules/{kind}/{name}"),
            Some(&json!({"cron": "*/10 * * * *"})),
        )
    };
    assert_eq!(schedule("trait", "x_spend_30d").0, 200);
    assert_ne!(
        schedule("trait", "x_nope").0,
        200,
        "a trait that does not exist has no schedule"
    );
    let late = json!({"events": [
        {"id": "e8", "profile_id": "p3", "type": "purchase", "ts": day(0), "properties": {"amount": 7}},
    ]});
    assert_eq!(admin("POST", "/v1/events", Some(&late)).0, 202);
    assert!(value("p3", "x_spend_30d").is_null(), "not yet");
    let mut control = control::Control::connect(&url, &schema).unwrap();
    let runs = control
        .run_due_refreshes(chrono::Utc::now() + chrono::Duration::days(2))
        .unwrap();
    assert!(
        runs.iter()
            .any(|r| r.kind == "trait" && r.name == "x_spend_30d" && r.error.is_none()),
        "{runs:?}"
    );
    assert_eq!(
        value("p3", "x_spend_30d").as_f64(),
        Some(7.0),
        "the scheduled run stored it"
    );
    drop(control);

    // Listing, another workspace, and deleting the definition (the attribute stays).
    let (_, _, list) = admin("GET", "/v1/traits", None);
    assert_eq!(list["traits"].as_array().unwrap().len(), 4);
    let (_, _, other) = admin("GET", "/v1/traits?workspace=elsewhere", None);
    assert_eq!(other["traits"], json!([]));
    assert_eq!(admin("DELETE", "/v1/traits/x_biggest", None).0, 200);
    assert_eq!(admin("GET", "/v1/traits/x_biggest", None).0, 404);
    assert_eq!(value("p1", "x_biggest").as_f64(), Some(1000.0));

    child.kill().ok();
    child.wait().ok();
}

#[test]
fn a_live_trait_follows_arriving_events_once_and_leaves_others_alone() {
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
    let schema = format!("cdp_it_live_{}", std::process::id());
    let (mut child, addr) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&addr, "t0ken", m, p, b);
    let value = |id: &str, name: &str| {
        let (_, _, p) = admin("GET", &format!("/v1/customers/{id}"), None);
        p["attributes"][name].clone()
    };
    let send = |events: Value| admin("POST", "/v1/events", Some(&json!({ "events": events })));
    let ago = |days: i64| (chrono::Utc::now() - chrono::Duration::days(days)).to_rfc3339();

    admin(
        "POST",
        "/v1/customers/batch",
        Some(&json!({"profiles": [
            {"id": "p1", "attributes": {"city": "Pune"}},
            {"id": "p2", "attributes": {"city": "Oslo"}},
        ]})),
    );
    let live =
        json!({"event_kind": "purchase", "aggregate": "sum", "field": "amount", "live": true});
    assert_eq!(admin("PUT", "/v1/traits/x_live_spend", Some(&live)).0, 201);
    let manual = json!({"event_kind": "purchase", "aggregate": "count"});
    assert_eq!(
        admin("PUT", "/v1/traits/x_manual_orders", Some(&manual)).0,
        201
    );
    let (status, _, body) = admin(
        "PUT",
        "/v1/traits/x_bad_live",
        Some(&json!({"event_kind": "purchase", "aggregate": "count", "live": "yes"})),
    );
    assert_eq!(status, 422, "{body}");

    // The value is there as soon as the event is, with no compute.
    send(
        json!([{"id": "e1", "profile_id": "p1", "type": "purchase", "ts": ago(1), "properties": {"amount": 10}}]),
    );
    assert_eq!(value("p1", "x_live_spend").as_f64(), Some(10.0));
    assert!(value("p2", "x_live_spend").is_null(), "p2 had no event");
    assert!(
        value("p1", "x_manual_orders").is_null(),
        "a trait that is not live waits for its compute"
    );

    let e2_at = ago(0);
    // A second event adds; the same event sent again changes nothing; a late one still counts.
    send(
        json!([{"id": "e2", "profile_id": "p1", "type": "purchase", "ts": e2_at, "properties": {"amount": 5}}]),
    );
    assert_eq!(value("p1", "x_live_spend").as_f64(), Some(15.0));
    send(
        json!([{"id": "e2", "profile_id": "p1", "type": "purchase", "ts": e2_at, "properties": {"amount": 5}}]),
    );
    assert_eq!(
        value("p1", "x_live_spend").as_f64(),
        Some(15.0),
        "repeated once"
    );
    send(
        json!([{"id": "e3", "profile_id": "p1", "type": "purchase", "ts": ago(100), "properties": {"amount": 1000}}]),
    );
    assert_eq!(
        value("p1", "x_live_spend").as_f64(),
        Some(1015.0),
        "late event"
    );

    // Another kind of event does not touch it, and it equals a full compute.
    send(
        json!([{"id": "e4", "profile_id": "p1", "type": "refund", "ts": ago(0), "properties": {"amount": 99}}]),
    );
    assert_eq!(value("p1", "x_live_spend").as_f64(), Some(1015.0));
    let (_, _, out) = admin("POST", "/v1/traits/x_live_spend/compute", None);
    assert_eq!(
        out["changed"].as_i64(),
        Some(0),
        "live already equals a full compute: {out}"
    );

    child.kill().ok();
    child.wait().ok();
}
