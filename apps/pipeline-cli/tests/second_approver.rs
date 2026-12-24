//! Four-eyes on decisions (`CDP_REQUIRE_SECOND_APPROVER=1`): the person who
//! asked for an export or a backfill cannot decide it. Off by default.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str, strict: bool) -> (Child, String) {
    let mut command = Command::new(CLI);
    command
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
        .stderr(Stdio::piped());
    if strict {
        command.env("CDP_REQUIRE_SECOND_APPROVER", "1");
    }
    let mut child = command.spawn().unwrap();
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

fn call(address: &str, method: &str, path: &str, body: &str) -> (u16, Value) {
    let request = ureq::request(method, &format!("http://{address}{path}"))
        .set("Authorization", "Bearer t0ken");
    let result = if body.is_empty() {
        request.call()
    } else {
        request.send_string(body)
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
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn the_requester_cannot_decide_their_own_request_when_a_second_approver_is_required() {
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
    let schema = format!("cdp_it_four_{}", std::process::id());
    let (mut strict, strict_at) = serve(&url, &schema, true);
    let (mut lax, lax_at) = serve(&url, &schema, false);
    let yaml = "apiVersion: platform/v2
kind: Pipeline
metadata: { name: ledger-four }
spec:
  lifecycle: one_time
  source:
    connector: postgresql
    config: { url: secret://env/CDP_IT_PG_URL, table: public.src, incremental: { column: id } }
  sink:
    connector: postgresql
    config: { url: secret://env/CDP_IT_PG_URL, table: public.dst, keys: [id], mode: upsert }
";
    assert_eq!(call(&lax_at, "POST", "/v1/pipelines", yaml).0, 201);
    let export = |at: &str| {
        let body = json!({"format": "csv", "columns": ["city"], "include_pii": true, "reason": "four eyes check"});
        let (status, made) = call(at, "POST", "/v1/exports?workspace=acme", &body.to_string());
        assert_eq!(status, 202, "{made}");
        made["id"].as_i64().unwrap()
    };
    let backfill = |at: &str| {
        let body =
            json!({"pipeline": "ledger-four", "from": "3", "reason": "repair rows after a fix"});
        let (status, made) = call(at, "POST", "/v1/backfills", &body.to_string());
        assert_eq!(status, 202, "{made}");
        made["id"].as_i64().unwrap()
    };
    let approve = r#"{"approve": true}"#;

    // Required: the requester is refused for both, and the request stays pending.
    let (e, b) = (export(&strict_at), backfill(&strict_at));
    for (path, what) in [
        (format!("/v1/exports/{e}/decision?workspace=acme"), "export"),
        (format!("/v1/backfills/{b}/decision"), "backfill"),
    ] {
        let (status, refused) = call(&strict_at, "POST", &path, approve);
        assert_eq!(status, 403, "{what}: {refused}");
        assert_eq!(refused["diagnostics"][0]["code"], "PLAT-API-403", "{what}");
    }
    let (_, still) = call(
        &strict_at,
        "GET",
        &format!("/v1/exports/{e}?workspace=acme"),
        "",
    );
    assert_eq!(still["status"], "awaiting_approval", "{still}");
    let (_, listed) = call(&strict_at, "GET", "/v1/backfills", "");
    let row = listed["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == b)
        .unwrap();
    assert_eq!(row["state"], "pending", "{row}");

    // Not required (the default): the same caller may decide.
    let (e2, b2) = (export(&lax_at), backfill(&lax_at));
    let (status, done) = call(
        &lax_at,
        "POST",
        &format!("/v1/exports/{e2}/decision?workspace=acme"),
        approve,
    );
    assert_eq!(status, 200, "{done}");
    let (status, done) = call(
        &lax_at,
        "POST",
        &format!("/v1/backfills/{b2}/decision"),
        approve,
    );
    assert_eq!(status, 200, "{done}");

    let _ = strict.kill();
    let _ = lax.kill();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_segment_needs_a_review_by_someone_else_before_it_goes_live_when_required() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_review_{}", std::process::id());
    let (mut strict, strict_at) = serve(&url, &schema, true);
    let (mut lax, lax_at) = serve(&url, &schema, false);
    let def = r#"{"definition": {"filter": {"field": "city", "op": "eq", "value": "Pune"}}}"#;

    // Required: the author's version cannot go live, and cannot be reviewed by the author.
    assert_eq!(
        call(&strict_at, "PUT", "/v1/segments/rv?workspace=acme", def).0,
        201
    );
    let (status, refused) = call(
        &strict_at,
        "POST",
        "/v1/segments/rv/publish?workspace=acme",
        "{}",
    );
    assert_eq!(status, 403, "{refused}");
    let (status, refused) = call(
        &strict_at,
        "POST",
        "/v1/segments/rv/review?workspace=acme",
        "{}",
    );
    assert_eq!(status, 403, "{refused}");
    let (_, state) = call(
        &strict_at,
        "GET",
        "/v1/segments/rv/reviews?workspace=acme",
        "",
    );
    assert_eq!(
        (state["required"].clone(), state["reviewed"].clone()),
        (json!(true), json!(false)),
        "{state}"
    );
    // A selection saved from the explorer waits for review too, instead of going live.
    let bulk =
        r#"{"filter": {"field": "city", "op": "eq", "value": "Pune"}, "segment": "rv-bulk"}"#;
    let (status, out) = call(
        &strict_at,
        "POST",
        "/v1/customers/bulk?workspace=acme",
        bulk,
    );
    assert_eq!(
        (status, out["needs_review"].clone()),
        (200, json!(true)),
        "{out}"
    );
    let (_, seg) = call(&strict_at, "GET", "/v1/segments/rv-bulk?workspace=acme", "");
    assert!(seg["published_version"].is_null(), "{seg}");

    // Not required: the author reviews and publishes alone, as before.
    let (status, done) = call(
        &lax_at,
        "POST",
        "/v1/segments/rv/publish?workspace=acme",
        "{}",
    );
    assert_eq!(status, 200, "{done}");
    let (status, done) = call(
        &lax_at,
        "POST",
        "/v1/segments/rv/review?workspace=acme",
        r#"{"note": "looks right"}"#,
    );
    assert_eq!(status, 200, "{done}");
    let (_, state) = call(&lax_at, "GET", "/v1/segments/rv/reviews?workspace=acme", "");
    assert_eq!(state["required"], false);
    assert_eq!(state["reviews"][0]["note"], "looks right", "{state}");
    assert_eq!(
        call(
            &lax_at,
            "POST",
            "/v1/segments/nope/review?workspace=acme",
            "{}"
        )
        .0,
        422
    );

    let _ = strict.kill();
    let _ = lax.kill();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
