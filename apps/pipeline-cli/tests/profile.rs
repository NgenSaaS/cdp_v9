//! Profiling (E22-7): figures per customer attribute from a bounded sample.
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
async fn attributes_are_profiled_from_a_bounded_sample_without_personal_values() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_prof_{}", std::process::id());
    let app = app(&url, &schema, None);
    let put = |id: &'static str, body: &'static str| {
        let app = app.clone();
        async move {
            let (s, b) = call(
                &app,
                "PUT",
                &format!("/v1/customers/{id}"),
                Some(body),
                None,
            )
            .await;
            assert_eq!(s, StatusCode::CREATED, "{b}");
        }
    };
    put("a", r#"{"attributes":{"email":"a@x.io","city":"Oslo","lifetime_value":10,"email_verified":true}}"#).await;
    put("b", r#"{"attributes":{"email":"b@x.io","city":"Oslo","lifetime_value":20,"email_verified":false}}"#).await;
    put("c", r#"{"attributes":{"email":"c@x.io","city":"Rome","lifetime_value":30,"email_verified":true}}"#).await;
    put("d", r#"{"attributes":{"city":"Rome","lifetime_value":40}}"#).await;
    let (s, _) = call(
        &app,
        "PUT",
        "/v1/customers/z?workspace=other",
        Some(r#"{"attributes":{"city":"Lima"}}"#),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    let (s, p) = call(&app, "GET", "/v1/quality/profile", None, None).await;
    assert_eq!(s, StatusCode::OK, "{p}");
    assert_eq!(
        (p["profiles_in_sample"].as_i64(), p["sampled"].as_bool()),
        (Some(4), Some(false)),
        "{p}"
    );
    let attr = |name: &str| {
        p["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["name"] == name)
            .unwrap()
            .clone()
    };

    let email = attr("email");
    assert_eq!(
        (
            email["non_null"].as_i64(),
            email["distinct_in_sample"].as_i64()
        ),
        (Some(3), Some(3))
    );
    assert_eq!(email["null_rate"].as_f64(), Some(0.25));
    assert!(
        email.get("top_values").is_none(),
        "personal values must not be listed: {email}"
    );
    assert!(
        !p.to_string().contains("@x.io"),
        "a personal value leaked: {p}"
    );

    let city = attr("city");
    assert_eq!(city["distinct_in_sample"], 2);
    assert_eq!(city["top_values"].as_array().unwrap().len(), 2, "{city}");
    assert_eq!(city["top_values"][0]["count"], 2);

    let ltv = attr("lifetime_value");
    assert_eq!(
        (
            ltv["min"].as_f64(),
            ltv["max"].as_f64(),
            ltv["mean"].as_f64()
        ),
        (Some(10.0), Some(40.0), Some(25.0))
    );
    let buckets: i64 = ltv["histogram"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b.as_i64().unwrap())
        .sum();
    assert_eq!(buckets, 4, "every value lands in a bucket: {ltv}");
    assert_eq!(attr("email_verified")["true_count"], 2);
    assert_eq!(attr("loyalty_tier")["non_null"], 0);

    // The sample is capped; the profile says so. Another workspace is separate.
    let (s, small) = call(&app, "GET", "/v1/quality/profile?limit=2", None, None).await;
    assert_eq!(s, StatusCode::OK, "{small}");
    assert_eq!(
        (
            small["profiles_in_sample"].as_i64(),
            small["sampled"].as_bool()
        ),
        (Some(2), Some(true)),
        "{small}"
    );
    let (_, other) = call(
        &app,
        "GET",
        "/v1/quality/profile?workspace=other",
        None,
        None,
    )
    .await;
    assert_eq!(other["profiles_in_sample"], 1, "{other}");
    for bad in ["limit=0", "limit=99999999", "workspace=Bad%20Name"] {
        let (s, b) = call(
            &app,
            "GET",
            &format!("/v1/quality/profile?{bad}"),
            None,
            None,
        )
        .await;
        assert!(s.is_client_error(), "{bad}: {s} {b}");
    }

    // A table far larger than the sample is read by block sampling, and the profile stays within the cap.
    sql(
        &url,
        &format!(
            "SELECT set_config('cdp.workspace', 'big', false);
             INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes)
               SELECT 'big', 'p' || g, jsonb_build_object('city', 'c' || (g % 7), 'lifetime_value', g) FROM generate_series(1, 20000) g;
             ANALYZE {schema}.customer_profiles;"
        ),
    );
    let (s, big) = call(
        &app,
        "GET",
        "/v1/quality/profile?workspace=big&limit=2000",
        None,
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{big}");
    let taken = big["profiles_in_sample"].as_i64().unwrap();
    assert!((1..=2000).contains(&taken), "{big}");
    assert_eq!(big["sampled"], true);
    assert!(big["sample_percent"].as_f64().unwrap() < 100.0, "{big}");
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
