//! Running a saved search through the API (E23-3): same filter and sort as the stored
//! definition, paged by cursor, masked, counted on request, 404 for an unknown name, and one
//! workspace never sees another's search.
#![cfg(feature = "it")]
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use pipeline_cli::api::{ApiOptions, router};
use pipeline_cli::control_plane::ControlDb;
use serde_json::{Value, json};
use tower::ServiceExt;

const TOKEN: &str = "search-token";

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

fn app(url: &str, schema: &str) -> Router {
    router(&ApiOptions {
        db: ControlDb {
            url: url.to_owned(),
            schema: schema.to_owned(),
        },
        token: Some(TOKEN.to_owned()),
        metrics_token: None,
        oidc: None,
    })
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: &str,
    extra: &[(&str, &str)],
) -> (StatusCode, Value, axum::http::HeaderMap) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {TOKEN}"));
    for (k, v) in extra {
        request = request.header(*k, *v);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
        headers,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_saved_search_runs_through_the_api_with_paging_and_a_count() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_srun_{}", std::process::id());
    let app = app(&url, &schema);
    for (id, city, email) in [
        ("c1", "London", "a@example.test"),
        ("c2", "London", "b@example.test"),
        ("c3", "London", "c@example.test"),
        ("c4", "Oslo", "d@example.test"),
    ] {
        let (status, body, _) = call(
            &app,
            "PUT",
            &format!("/v1/customers/{id}?workspace=acme"),
            &json!({ "attributes": { "city": city, "email": email } }).to_string(),
            &[],
        )
        .await;
        assert!(status.is_success(), "{body}");
    }
    let (status, body, _) = call(
        &app,
        "PUT",
        "/v1/searches/londoners?workspace=acme",
        &json!({ "definition": { "filter": { "field": "city", "op": "eq", "value": "London" }, "sort": { "field": "profile_id" } } }).to_string(),
        &[],
    )
    .await;
    assert!(status.is_success(), "{body}");

    let run = |body: Value, workspace: &'static str| {
        let app = app.clone();
        async move {
            call(
                &app,
                "POST",
                &format!("/v1/searches/londoners/run?workspace={workspace}"),
                &body.to_string(),
                &[],
            )
            .await
        }
    };
    let (status, first, _) = run(json!({ "limit": 2, "count": true }), "acme").await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let ids = |v: &Value| -> Vec<String> {
        v["profiles"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["id"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(ids(&first), ["c1", "c2"], "{first}");
    assert_eq!(first["total"], 3, "{first}");
    assert!(!first.to_string().contains("a@example.test"), "masked");
    let cursor = first["next"].as_str().expect("a next cursor").to_owned();
    let (_, second, _) = run(json!({ "limit": 2, "cursor": cursor }), "acme").await;
    assert_eq!(ids(&second), ["c3"], "{second}");
    assert!(second["next"].is_null(), "{second}");

    // Another workspace has no such search; neither does anyone for an unknown name.
    let (status, _, _) = run(json!({}), "other").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _) = call(
        &app,
        "POST",
        "/v1/searches/nobody/run?workspace=acme",
        "",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
