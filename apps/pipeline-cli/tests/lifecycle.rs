//! Source lifecycle (E18-6, E18-7): health, the impact of disconnecting,
//! and pausing and resuming a source with what depends on it.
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
fn a_paused_source_stops_its_work_and_resumes_it() {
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
    let schema = format!("cdp_it_life_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&a, "t0ken", m, p, b);

    let (status, _, made) = admin(
        "PUT",
        "/v1/sources/crm",
        Some(&json!({"connector": "postgresql",
            "config": {"url": "secret://env/LIFE_CRM_URL", "table": "customers"}})),
    );
    assert_eq!(status, 201, "{made}");

    // A source that never synced says so.
    let (_, _, health) = admin("GET", "/v1/sources/health", None);
    assert_eq!(health["sources"][0]["name"], "crm", "{health}");
    assert_eq!(health["sources"][0]["state"], "never_synced", "{health}");

    // A pipeline that uses the source's secret depends on it; an unrelated one does not.
    let dir = std::env::temp_dir().join(format!("cdp_life_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let yaml = |name: &str, url: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 * * * *' }}\n  source: {{ connector: postgresql, config: {{ url: '{url}', table: t }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}/{name}.parquet' }} }}\n",
            dir.display()
        )
    };
    for (name, secret) in [
        ("uses-crm", "secret://env/LIFE_CRM_URL"),
        ("other", "secret://env/LIFE_OTHER_URL"),
    ] {
        let request =
            ureq::post(&format!("http://{a}/v1/pipelines")).set("Authorization", "Bearer t0ken");
        let response = request.send_string(&yaml(name, secret)).unwrap();
        assert_eq!(response.status(), 201);
    }
    let (status, _, impact) = admin("GET", "/v1/sources/crm/impact", None);
    assert_eq!(status, 200, "{impact}");
    let names: Vec<&str> = impact["pipelines"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["pipeline"].as_str())
        .collect();
    assert_eq!(names, ["uses-crm"], "{impact}");
    assert_eq!(impact["pipelines"][0]["schedule"]["enabled"], true);
    let (status, _, _) = admin("GET", "/v1/sources/nope/impact", None);
    assert_eq!(status, 404);

    // Pausing stops promotion and the dependent schedule, and only that one.
    let (status, _, paused) = admin("POST", "/v1/sources/crm/pause", None);
    assert_eq!(status, 200, "{paused}");
    assert_eq!(paused["schedules"], json!(["uses-crm"]));
    let (_, _, health) = admin("GET", "/v1/sources/health", None);
    assert_eq!(health["sources"][0]["state"], "paused", "{health}");
    let (status, _, refused) = admin("POST", "/v1/sources/crm/ingestion/promote", None);
    assert_eq!(status, 422, "{refused}");
    assert_eq!(
        refused["diagnostics"][0]["code"], "PLAT-DSRC-002",
        "{refused}"
    );
    let (status, _, refused) = admin("POST", "/v1/sources/crm/ingestion/plan", Some(&json!({})));
    assert_eq!(
        status, 422,
        "a paused source builds no ingestion plan: {refused}"
    );
    assert_eq!(
        refused["diagnostics"][0]["code"], "PLAT-DSRC-002",
        "{refused}"
    );
    let (_, _, impact) = admin("GET", "/v1/sources/crm/impact", None);
    assert_eq!(
        impact["pipelines"][0]["schedule"]["enabled"], false,
        "{impact}"
    );
    let (_, _, again) = admin("POST", "/v1/sources/crm/pause", None);
    assert_eq!(again["changed"], false, "pausing twice changes nothing");

    // Resuming restarts only what pausing stopped.
    let (status, _, resumed) = admin("POST", "/v1/sources/crm/resume", None);
    assert_eq!(status, 200, "{resumed}");
    assert_eq!(resumed["schedules"], json!(["uses-crm"]));
    let (_, _, impact) = admin("GET", "/v1/sources/crm/impact", None);
    assert_eq!(
        impact["pipelines"][0]["schedule"]["enabled"], true,
        "{impact}"
    );
    let (_, _, health) = admin("GET", "/v1/sources/health", None);
    assert_eq!(health["sources"][0]["state"], "never_synced", "{health}");

    // Both changes are audited.
    let (_, _, log) = admin("GET", "/v1/audit?limit=200", None);
    let text = log.to_string();
    assert!(
        text.contains("source.pause") && text.contains("source.resume"),
        "{text}"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn the_activity_feed_shows_changes_and_names_no_one() {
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
    let schema = format!("cdp_it_feed_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&a, "t0ken", m, p, b);

    let (_, _, empty) = admin("GET", "/v1/activity", None);
    assert_eq!(empty["items"], json!([]), "{empty}");

    admin(
        "PUT",
        "/v1/sources/crm",
        Some(
            &json!({"connector": "postgresql", "config": {"url": "secret://env/FEED_URL", "table": "t"}}),
        ),
    );
    admin("POST", "/v1/sources/crm/pause", None);
    let (status, _, feed) = admin("GET", "/v1/activity?limit=10", None);
    assert_eq!(status, 200, "{feed}");
    let text = feed.to_string();
    assert!(text.contains("source pause"), "{text}");
    assert!(!text.contains("token"), "the feed names no actor: {text}");
    assert!(
        !text.contains("audit read"),
        "reading is not activity: {text}"
    );
    let (_, _, one) = admin("GET", "/v1/activity?limit=1", None);
    assert_eq!(one["items"].as_array().unwrap().len(), 1);

    // Only this workspace's entries show; another workspace sees none of them.
    let (_, _, other) = admin("GET", "/v1/activity?workspace=other", None);
    assert_eq!(other["items"], json!([]), "{other}");
    // Everything is unread until the caller marks the feed seen; then only newer items are.
    assert!(feed["unread"].as_i64().unwrap() >= 1, "{feed}");
    assert_eq!(feed["items"][0]["unread"], true, "{feed}");
    let (status, _, seen) = admin("POST", "/v1/activity/seen", None);
    assert_eq!(status, 200, "{seen}");
    let (_, _, after) = admin("GET", "/v1/activity", None);
    assert_eq!(after["unread"], 0, "{after}");
    std::thread::sleep(std::time::Duration::from_millis(50));
    admin("POST", "/v1/sources/crm/resume", None);
    let (_, _, later) = admin("GET", "/v1/activity", None);
    assert_eq!(later["unread"], 1, "{later}");
    assert_eq!(later["items"][0]["unread"], true, "{later}");
    assert_eq!(later["items"][1]["unread"], false, "{later}");

    let _ = child.kill();
    let _ = child.wait();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
