//! A backfill queued through the API is run by a worker over its range.
//!
//! Its own test binary: a run resolves the database password from its
//! `secret://` reference, and the process then redacts that text everywhere,
//! which would change the other API tests' answers.
#![cfg(feature = "it")]
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use pipeline_cli::api::{ApiOptions, router};
use pipeline_cli::control_plane::ControlDb;
use serde_json::Value;
use tower::ServiceExt;

fn app(url: &str, schema: &str, token: Option<&str>) -> Router {
    router(&ApiOptions {
        db: ControlDb {
            url: url.to_owned(),
            schema: schema.to_owned(),
        },
        token: token.map(str::to_owned),
        metrics_token: None,
        oidc: None,
    })
}

/// Calls the API; returns the status and the body (JSON when it parses).
async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<&str>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let request = request
        .body(body.map_or_else(Body::empty, |b| Body::from(b.to_owned())))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url
}

fn scratch(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-api-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn drop_schema(url: &str, schema: &str) {
    sql(url, &format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
}

fn sql(url: &str, statements: &str) {
    let (url, statements) = (url.to_owned(), statements.to_owned());
    std::thread::spawn(move || {
        let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
        client.batch_execute(&statements).unwrap();
    })
    .join()
    .unwrap();
}

fn column_text(url: &str, query: &str) -> Vec<String> {
    let (url, query) = (url.to_owned(), query.to_owned());
    std::thread::spawn(move || {
        let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
        client
            .query(&query, &[])
            .unwrap()
            .iter()
            .map(|r| r.get::<_, String>(0))
            .collect()
    })
    .join()
    .unwrap()
}

fn work_once(url: &str, schema: &str, dir: &std::path::Path, id: &str) {
    let mut options = pipeline_cli::control_plane::WorkerOptions::new(id);
    options.once = true;
    options.run = pipeline_cli::RunOptions {
        state: pipeline_cli::StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..pipeline_cli::RunOptions::default()
    };
    let db = ControlDb {
        url: url.to_owned(),
        schema: schema.to_owned(),
    };
    let done = std::thread::spawn(move || pipeline_cli::control_plane::run_worker(&db, &options))
        .join()
        .unwrap()
        .unwrap();
    assert_eq!(done.succeeded, 1);
}

/// A backfill queued through the API is run by a worker over its range,
/// repairs rows already loaded, and leaves the live cursor alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_runs_through_the_queue_and_leaves_the_live_cursor() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_bkf_{}", std::process::id());
    let data = format!("cdp_it_bkf_data_{}", std::process::id());
    let dir = scratch("backfill-queue");
    sql(
        &url,
        &format!(
            "CREATE SCHEMA {data};
                 CREATE TABLE {data}.src (id int PRIMARY KEY, v text);
                 CREATE TABLE {data}.dst (id int PRIMARY KEY, v text);
                 INSERT INTO {data}.src SELECT g, 'old' FROM generate_series(1, 6) g;"
        ),
    );
    let yaml = format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: ledger-bkf }}
spec:
  lifecycle: one_time
  source:
    connector: postgresql
    config: {{ url: secret://env/CDP_IT_PG_URL, table: {data}.src, incremental: {{ column: id }} }}
  sink:
    connector: postgresql
    config: {{ url: secret://env/CDP_IT_PG_URL, table: {data}.dst, keys: [id], mode: upsert }}
"
    );
    let app = app(&url, &schema, None);
    let (status, body) = call(&app, "POST", "/v1/pipelines", Some(&yaml), None).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // The live run loads all six rows and moves the cursor to 6.
    let (status, queued) = call(&app, "POST", "/v1/pipelines/ledger-bkf/runs", None, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
    work_once(&url, &schema, &dir, "bkf-live");
    let loaded = || column_text(&url, &format!("SELECT v FROM {data}.dst ORDER BY id"));
    assert_eq!(loaded(), ["old"; 6]);

    // Rows 3 and 4 change at the source after they were loaded.
    sql(
        &url,
        &format!("UPDATE {data}.src SET v = 'fixed' WHERE id IN (3, 4, 6);"),
    );
    let (status, queued) = call(
        &app,
        "POST",
        "/v1/pipelines/ledger-bkf/runs",
        Some(r#"{"backfill": {"from": "3", "to": "5"}}"#),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
    let id = queued["id"].as_i64().unwrap();
    work_once(&url, &schema, &dir, "bkf-range");
    // [3, 5) repaired; 6 is outside the range and still old.
    assert_eq!(
        loaded(),
        ["old", "old", "fixed", "fixed", "old", "old"],
        "only the range is reloaded"
    );
    let (_, run) = call(&app, "GET", &format!("/v1/runs/{id}"), None, None).await;
    assert_eq!(run["state"], "succeeded", "{run}");
    assert_eq!(run["backfill"], serde_json::json!({"from": "3", "to": "5"}));
    assert_eq!(run["rows_read"], 2, "{run}");
    let (_, log) = call(&app, "GET", &format!("/v1/runs/{id}/logs"), None, None).await;
    assert!(
        log["lines"].as_array().unwrap().iter().any(|l| l["message"]
            .as_str()
            .unwrap()
            .contains("backfill from 3 to 5")),
        "{log}"
    );

    // The live cursor stayed at 6: the next live run sees only newer rows.
    sql(&url, &format!("INSERT INTO {data}.src VALUES (7, 'new');"));
    let (_, queued) = call(&app, "POST", "/v1/pipelines/ledger-bkf/runs", None, None).await;
    work_once(&url, &schema, &dir, "bkf-after");
    let (_, run) = call(
        &app,
        "GET",
        &format!("/v1/runs/{}", queued["id"].as_i64().unwrap()),
        None,
        None,
    )
    .await;
    assert_eq!(
        run["rows_read"], 1,
        "the live cursor was not moved back: {run}"
    );
    // Row 6 was never part of a live run after its change, by design: the
    // incremental source does not revisit it. That is what a backfill is for.
    assert_eq!(loaded().last().map(String::as_str), Some("new"));

    drop_schema(&url, &schema);
    drop_schema(&url, &data);
}
