//! Customer profiles (E16): the API stores profiles under the customer model,
//! returns personal data masked, pages by cursor, and answers `ETag`s.
#![cfg(feature = "it")]
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use pipeline_cli::api::{ApiOptions, router};
use pipeline_cli::control_plane::ControlDb;
use serde_json::{Value, json};
use tower::ServiceExt;

const TOKEN: &str = "cust-token";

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
#[allow(clippy::too_many_lines)] // one story: write, mask, version, page
async fn profiles_are_stored_masked_versioned_and_paged() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_cust_{}", std::process::id());
    let app = app(&url, &schema);
    let put = |id: &str, attrs: &Value| {
        let (uri, body) = (
            format!("/v1/customers/{id}?workspace=acme"),
            json!({ "attributes": attrs }).to_string(),
        );
        let app = app.clone();
        async move { call(&app, "PUT", &uri, &body, &[]).await }
    };

    let ada = json!({ "email": "Ada@Example.test", "first_name": "Ada", "country": "gb", "city": "London" });
    let (status, body, headers) = put("c1", &ada).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(headers["etag"], "\"v1\"");
    assert_eq!(body["attributes"]["email"], "a***@e***.test");
    assert_eq!(body["attributes"]["country"], "GB");
    assert_eq!(body["attributes"]["city"], "London");
    assert!(!body.to_string().contains("ada@example"), "no clear PII");

    // The same write changes nothing; a different one is version 2.
    let (status, body, _) = put("c1", &ada).await;
    assert_eq!(
        (status, body["version"].clone()),
        (StatusCode::OK, json!(1))
    );
    let (status, body, headers) = put(
        "c1",
        &json!({ "email": "ada@example.test", "city": "Leeds" }),
    )
    .await;
    assert_eq!(
        (status, body["version"].clone()),
        (StatusCode::OK, json!(2))
    );
    assert_eq!(headers["etag"], "\"v2\"");

    // ETag revalidation.
    let (status, _, _) = call(
        &app,
        "GET",
        "/v1/customers/c1?workspace=acme",
        "",
        &[("if-none-match", "\"v2\"")],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    let (status, body, _) = call(
        &app,
        "GET",
        "/v1/customers/c1?workspace=acme",
        "",
        &[("if-none-match", "\"v1\"")],
    )
    .await;
    assert_eq!(
        (status, body["attributes"]["city"].clone()),
        (StatusCode::OK, json!("Leeds"))
    );

    // Refusals: unknown attribute, bad value, wrong body, bad workspace.
    let (status, body, _) = put("c2", &json!({ "shoe_size": 9, "email": "nope" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["diagnostics"].as_array().unwrap().len(), 2);
    let (status, _, _) = call(&app, "PUT", "/v1/customers/c2", "[]", &[]).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _, _) = call(&app, "GET", "/v1/customers?workspace=Bad%20Name", "", &[]).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _, _) = call(&app, "GET", "/v1/customers/missing?workspace=acme", "", &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Workspaces are separate.
    let (status, _, _) = call(&app, "GET", "/v1/customers/c1", "", &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "c1 is in acme, not default");

    // Cursor paging over five profiles.
    for n in 2..=5 {
        let (status, _, _) = put(&format!("c{n}"), &json!({ "city": "Paris" })).await;
        assert_eq!(status, StatusCode::CREATED);
    }
    let mut seen = Vec::new();
    let mut after = String::new();
    loop {
        let uri = format!("/v1/customers?workspace=acme&limit=2&after={after}");
        let (status, page, _) = call(&app, "GET", &uri, "", &[]).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        for p in page["profiles"].as_array().unwrap() {
            seen.push(p["id"].as_str().unwrap().to_owned());
        }
        match page["next"].as_str() {
            Some(next) => next.clone_into(&mut after),
            None => break,
        }
    }
    assert_eq!(seen, ["c1", "c2", "c3", "c4", "c5"]);

    let (_, model, _) = call(&app, "GET", "/v1/customer-model", "", &[]).await;
    assert!(
        model["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["name"] == "email" && a["classification"] == "pii")
    );

    // The audit log names the write, not its values.
    let (_, log, _) = call(&app, "GET", "/v1/audit?limit=50", "", &[]).await;
    let entries = log.as_array().unwrap();
    assert!(entries.iter().any(|e| e["action"] == "customer.write"
        && e["outcome"] == "succeeded"
        && e["detail"] == "acme/c1 v2"));
    assert!(!log.to_string().contains("ada@example"));
}

#[test]
fn the_generator_loads_the_same_customers_every_time() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_seed_{}", std::process::id());
    let mut control = control::Control::connect(&url, &schema).unwrap();
    assert_eq!(control.seed_synthetic("load", 9, 5000).unwrap(), 5000);
    assert_eq!(
        control.seed_synthetic("load", 9, 5000).unwrap(),
        0,
        "repeatable"
    );
    assert_eq!(control.count_profiles("load").unwrap(), 5000);
    let first = control
        .profile("load", "syn-9-0000000042")
        .unwrap()
        .unwrap();
    assert!(first.synthetic);
    assert_eq!(
        serde_json::Value::Object(first.attributes),
        control::customers::synthetic::attributes(9, 42)
    );
}
