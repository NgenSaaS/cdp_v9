//! Freshness SLAs (E22-8): a source quiet for longer than its SLA is late,
//! shows in the health list and raises a line in the activity feed.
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
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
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
fn a_source_quiet_past_its_sla_is_late_and_shows_in_the_feed() {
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
    let schema = format!("cdp_it_fresh_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&a, "t0ken", m, p, b);
    let (status, _, _) = admin(
        "PUT",
        "/v1/sources/crm",
        Some(
            &json!({"connector": "postgresql", "config": {"url": "secret://env/FRESH_URL", "table": "t"}}),
        ),
    );
    assert_eq!(status, 201);

    // The source last landed data 30 hours ago.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "SELECT set_config('cdp.workspace', 'default', false);
         INSERT INTO {schema}.customer_records (workspace, source, record_id, profile_id, attributes, updated_at)
         VALUES ('default', 'crm', 'r1', 'p1', '{{}}', now() - interval '30 hours')"
    ))
    .unwrap();
    let health = |name: &str| {
        let (_, _, h) = admin("GET", "/v1/sources/health", None);
        h["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == name)
            .unwrap()
            .clone()
    };
    let feed = || {
        let (_, _, f) = admin("GET", "/v1/activity?limit=50", None);
        f["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| i["kind"] == "freshness_breach")
            .cloned()
            .collect::<Vec<_>>()
    };

    // The default of 24 hours: 30 hours of silence is late.
    let late = health("crm");
    assert_eq!(
        (
            late["state"].as_str(),
            late["freshness_sla_hours"].as_i64(),
            late["sla_breached"].as_bool()
        ),
        (Some("stale"), Some(24), Some(true)),
        "{late}"
    );
    assert!(late["overdue_hours"].as_i64().unwrap() >= 5, "{late}");
    let entries = feed();
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(entries[0]["source"], "crm");
    assert!(
        entries[0]["text"].as_str().unwrap().contains("24 hours"),
        "{entries:?}"
    );

    // A looser SLA clears it; a tighter one brings it back.
    let (status, _, set) = admin(
        "PUT",
        "/v1/sources/crm/freshness",
        Some(&json!({"hours": 48})),
    );
    assert_eq!(
        (
            status,
            set["freshness_sla_hours"].as_i64(),
            set["custom"].as_bool()
        ),
        (200, Some(48), Some(true)),
        "{set}"
    );
    let ok = health("crm");
    assert_eq!(
        (
            ok["state"].as_str(),
            ok["sla_breached"].as_bool(),
            ok["sla_custom"].as_bool()
        ),
        (Some("healthy"), Some(false), Some(true)),
        "{ok}"
    );
    assert_eq!(feed().len(), 0);
    admin(
        "PUT",
        "/v1/sources/crm/freshness",
        Some(&json!({"hours": 12})),
    );
    assert_eq!(health("crm")["state"], "stale");
    assert_eq!(feed()[0]["sla_hours"], 12);

    // Back to the default; a pause hides the breach; bad input is refused.
    admin(
        "PUT",
        "/v1/sources/crm/freshness",
        Some(&json!({"hours": null})),
    );
    assert_eq!(health("crm")["freshness_sla_hours"], 24);
    admin("POST", "/v1/sources/crm/pause", None);
    assert_eq!(health("crm")["state"], "paused");
    assert_eq!(feed().len(), 0, "a paused source is not late");
    for bad in [
        json!({"hours": 0}),
        json!({"hours": 721}),
        json!({"hours": "soon"}),
    ] {
        let (status, _, body) = admin("PUT", "/v1/sources/crm/freshness", Some(&bad));
        assert_eq!(status, 422, "{bad}: {body}");
    }
    let (status, _, _) = admin(
        "PUT",
        "/v1/sources/nope/freshness",
        Some(&json!({"hours": 5})),
    );
    assert_eq!(status, 404);

    let _ = child.kill();
    let _ = child.wait();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
