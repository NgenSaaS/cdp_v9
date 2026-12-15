//! The interactive API reference (`/docs`) exists only when switched on.
//! Building the router does not connect to the database, so no server is needed.
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use pipeline_cli::api::{ApiOptions, router_with_docs};
use pipeline_cli::control_plane::ControlDb;
use tower::ServiceExt;

fn app(docs: bool) -> Router {
    router_with_docs(
        &ApiOptions {
            db: ControlDb {
                url: "postgres://nobody@127.0.0.1:1/none".to_owned(),
                schema: "docs_test".to_owned(),
            },
            token: Some("t0ken-for-the-test".to_owned()),
            metrics_token: None,
            oidc: None,
        },
        docs,
    )
}

async fn get(app: &Router, uri: &str) -> (StatusCode, axum::http::HeaderMap, usize) {
    let response = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, headers, bytes.len())
}

#[tokio::test]
async fn off_the_reference_does_not_exist() {
    let app = app(false);
    for path in ["/docs", "/docs/boot.js", "/docs/rapidoc.js"] {
        let (status, _, _) = get(&app, path).await;
        assert_ne!(
            status,
            StatusCode::OK,
            "{path} is served while docs are off"
        );
        assert!(
            status.is_client_error(),
            "{path} answers {status} while docs are off"
        );
    }
}

#[tokio::test]
async fn on_the_files_are_served_with_the_console_policy_and_the_spec_still_needs_a_token() {
    let app = app(true);
    let (status, headers, _) = get(&app, "/docs").await;
    assert_eq!(status, StatusCode::OK);
    let policy = headers[header::CONTENT_SECURITY_POLICY].to_str().unwrap();
    assert!(policy.contains("script-src 'self'"), "{policy}");
    assert!(policy.contains("connect-src 'self'"), "{policy}");
    assert!(policy.contains("frame-ancestors 'none'"), "{policy}");
    assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");

    let (status, headers, size) = get(&app, "/docs/rapidoc.js").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/javascript")
    );
    assert!(size > 100_000, "the library is {size} bytes");
    let (status, _, _) = get(&app, "/docs/boot.js").await;
    assert_eq!(status, StatusCode::OK);

    // The page holds no data; the specification and every call need the token.
    let (status, _, _) = get(&app, "/v1/openapi.json").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}
