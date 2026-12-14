//! Event collection from browsers and from several servers (E19-3): the rate limit of a write
//! key is one budget however many server processes there are, and only the listed origins may
//! call the events endpoint across origins, nothing else.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str, scope: Option<&str>) -> (Child, String) {
    let mut command = Command::new(CLI);
    command
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env(
            "CDP_CORS_ORIGINS",
            "https://shop.example, https://app.example/",
        )
        .stderr(Stdio::piped());
    if let Some(scope) = scope {
        command.env("CDP_RATE_LIMIT_SCOPE", scope);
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

struct Answer {
    status: u16,
    body: Value,
    origin: Option<String>,
    retry_after: Option<String>,
    exposed: Option<String>,
}

fn call(
    a: &str,
    token: &str,
    method: &str,
    path: &str,
    origin: Option<&str>,
    body: Option<&Value>,
) -> Answer {
    let mut r = ureq::request(method, &format!("http://{a}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    if let Some(o) = origin {
        r = r.set("Origin", o);
    }
    let result = match body {
        Some(b) => r.send_string(&b.to_string()),
        None => r.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{method} {path}: {e}"),
    };
    let header = |n: &str| response.header(n).map(str::to_owned);
    let (origin, retry_after, exposed) = (
        header("access-control-allow-origin"),
        header("retry-after"),
        header("access-control-expose-headers"),
    );
    let status = response.status();
    let text = response.into_string().unwrap();
    Answer {
        status,
        body: serde_json::from_str(&text).unwrap_or(Value::String(text)),
        origin,
        retry_after,
        exposed,
    }
}

fn batch(prefix: &str, n: u32) -> Value {
    json!({ "events": (0..n).map(|i| json!({
        "id": format!("{prefix}-{i}"), "profile_id": "p1", "type": "page_view",
        "ts": "2026-01-01T00:00:00Z",
    })).collect::<Vec<_>>() })
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario, read top to bottom
fn replicas_share_one_budget_and_only_listed_origins_may_send_events() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_lim_{}", std::process::id());
    let (mut first, a) = serve(&url, &schema, None);
    let (mut second, b) = serve(&url, &schema, None);
    let made = call(
        &a,
        "t0ken",
        "POST",
        "/v1/write-keys?workspace=acme",
        None,
        Some(&json!({"name": "web", "rate_per_sec": 10})),
    );
    assert_eq!(made.status, 201, "{}", made.body);
    let key = made.body["key"].as_str().unwrap().to_owned();

    // Capacity is two seconds of the rate: 20 events. One server takes 15 of them, so the other
    // has 5 left and refuses a batch of 15, though its own bucket is full.
    let sent = call(&a, &key, "POST", "/v1/events", None, Some(&batch("a", 15)));
    assert_eq!(sent.status, 202, "{}", sent.body);
    let refused = call(&b, &key, "POST", "/v1/events", None, Some(&batch("b", 15)));
    assert_eq!(refused.status, 429, "{}", refused.body);
    assert!(refused.retry_after.is_some());
    // A batch that fits is taken by either.
    assert_eq!(
        call(&b, &key, "POST", "/v1/events", None, Some(&batch("c", 3))).status,
        202
    );

    // Browsers: a listed origin gets its preflight answered and its answers marked.
    let pre = call(
        &a,
        "",
        "OPTIONS",
        "/v1/events",
        Some("https://shop.example"),
        None,
    );
    assert_eq!(pre.status, 204);
    assert_eq!(pre.origin.as_deref(), Some("https://shop.example"));
    let pre = call(
        &b,
        "",
        "OPTIONS",
        "/v1/events",
        Some("https://app.example"),
        None,
    );
    assert_eq!(
        (pre.status, pre.origin.as_deref()),
        (204, Some("https://app.example")),
        "a trailing slash in the setting is ignored"
    );
    let marked = call(
        &a,
        &key,
        "POST",
        "/v1/events",
        Some("https://shop.example"),
        Some(&batch("d", 1)),
    );
    assert_eq!(marked.status, 202);
    assert_eq!(marked.origin.as_deref(), Some("https://shop.example"));
    let limited = call(
        &a,
        &key,
        "POST",
        "/v1/events",
        Some("https://shop.example"),
        Some(&batch("e", 40)),
    );
    assert_eq!(limited.status, 429);
    assert!(
        limited.origin.is_some() && limited.exposed.as_deref() == Some("retry-after"),
        "a page can read Retry-After"
    );
    // An origin that is not listed gets nothing, and neither does any other path.
    let evil = call(
        &a,
        "",
        "OPTIONS",
        "/v1/events",
        Some("https://evil.example"),
        None,
    );
    assert_ne!(evil.status, 204);
    assert!(evil.origin.is_none());
    let evil = call(
        &a,
        &key,
        "POST",
        "/v1/events",
        Some("https://evil.example"),
        Some(&batch("f", 1)),
    );
    assert!(
        evil.origin.is_none(),
        "the request is not forbidden, the page just cannot read it"
    );
    let other = call(
        &a,
        "t0ken",
        "OPTIONS",
        "/v1/customers",
        Some("https://shop.example"),
        None,
    );
    assert!(other.origin.is_none() && other.status != 204);
    let other = call(
        &a,
        "t0ken",
        "GET",
        "/v1/customers?workspace=acme",
        Some("https://shop.example"),
        None,
    );
    assert!(
        other.origin.is_none(),
        "the admin API is never cross-origin"
    );

    // With the scope set to the process, the buckets are separate again.
    let (mut local, c) = serve(&url, &schema, Some("process"));
    let sent = call(&c, &key, "POST", "/v1/events", None, Some(&batch("g", 15)));
    assert_eq!(
        sent.status, 202,
        "a process-local bucket starts full: {}",
        sent.body
    );

    for child in [&mut first, &mut second, &mut local] {
        let _ = child.kill();
        let _ = child.wait();
    }
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
