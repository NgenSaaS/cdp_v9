//! A backfill is requested, waits for an administrator, and only then is queued (E19-6).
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
    std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one story, top to bottom
async fn a_backfill_waits_for_approval_and_the_decision_is_recorded() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_bkfa_{}", std::process::id());
    let yaml = "apiVersion: platform/v2
kind: Pipeline
metadata: { name: ledger-apr }
spec:
  lifecycle: one_time
  source:
    connector: postgresql
    config: { url: secret://env/CDP_IT_PG_URL, table: public.src, incremental: { column: id } }
  sink:
    connector: postgresql
    config: { url: secret://env/CDP_IT_PG_URL, table: public.dst, keys: [id], mode: upsert }
";
    let app = app(&url, &schema, None);
    let (status, body) = call(&app, "POST", "/v1/pipelines", Some(yaml), None).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // Refused up front: no reason, no range, unknown pipeline.
    for bad in [
        r#"{"pipeline":"ledger-apr","from":"3","reason":"short"}"#,
        r#"{"pipeline":"ledger-apr","from":" ","reason":"a long enough reason"}"#,
        r#"{"pipeline":"nope","from":"3","reason":"a long enough reason"}"#,
        r#"{"pipeline":"ledger-apr"}"#,
    ] {
        let (status, body) = call(&app, "POST", "/v1/backfills", Some(bad), None).await;
        assert!(status.is_client_error(), "{bad}: {status} {body}");
    }

    // A good request is pending and queues no run.
    let (status, req) = call(
        &app,
        "POST",
        "/v1/backfills",
        Some(r#"{"pipeline":"ledger-apr","from":"3","to":"5","reason":"repair rows after a fix"}"#),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{req}");
    assert_eq!(
        (req["state"].as_str(), req["job_id"].is_null()),
        (Some("pending"), true)
    );
    let id = req["id"].as_i64().unwrap();
    let (_, runs) = call(&app, "GET", "/v1/runs?pipeline=ledger-apr", None, None).await;
    assert_eq!(
        runs.as_array().unwrap().len(),
        0,
        "nothing runs before approval: {runs}"
    );

    // Approval needs a clear answer, queues the run once, and cannot be repeated.
    let decide = |approve: &str| format!(r#"{{"approve": {approve}}}"#);
    let path = format!("/v1/backfills/{id}/decision");
    let (status, _) = call(&app, "POST", &path, Some("{}"), None).await;
    assert!(status.is_client_error());
    let (status, done) = call(&app, "POST", &path, Some(&decide("true")), None).await;
    assert_eq!(status, StatusCode::OK, "{done}");
    assert_eq!(done["state"], "approved");
    assert!(done["decided_by"].is_string(), "{done}");
    let job = done["job_id"]
        .as_i64()
        .expect("an approved request starts a run");
    let (status, again) = call(&app, "POST", &path, Some(&decide("true")), None).await;
    assert!(status.is_client_error(), "{again}");
    let (_, run) = call(&app, "GET", &format!("/v1/runs/{job}"), None, None).await;
    assert_eq!(
        run["backfill"],
        serde_json::json!({"from": "3", "to": "5"}),
        "{run}"
    );

    // A rejected request never runs.
    let (_, second) = call(
        &app,
        "POST",
        "/v1/backfills",
        Some(r#"{"pipeline":"ledger-apr","from":"7","reason":"second look at it"}"#),
        None,
    )
    .await;
    let id2 = second["id"].as_i64().unwrap();
    let (_, no) = call(
        &app,
        "POST",
        &format!("/v1/backfills/{id2}/decision"),
        Some(&decide("false")),
        None,
    )
    .await;
    assert_eq!(
        (no["state"].as_str(), no["job_id"].is_null()),
        (Some("rejected"), true),
        "{no}"
    );
    let (_, runs) = call(&app, "GET", "/v1/runs?pipeline=ledger-apr", None, None).await;
    assert_eq!(runs.as_array().unwrap().len(), 1, "{runs}");

    let (_, list) = call(&app, "GET", "/v1/backfills", None, None).await;
    assert_eq!(list["requests"].as_array().unwrap().len(), 2, "{list}");
    let (_, audit) = call(&app, "GET", "/v1/audit", None, None).await;
    let text = audit.to_string();
    assert!(
        text.contains("backfill.request") && text.contains("backfill.decide"),
        "{text}"
    );
    sql(&url, &format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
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
