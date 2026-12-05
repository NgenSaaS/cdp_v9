//! The REST API (E9-2): `pipeline serve`.
//!
//! The API answers the same questions as the CLI with the same JSON
//! documents ([`crate::views`]): validate and plan a document, register
//! pipelines, queue and cancel runs, list runs and read the evidence a run
//! kept. Runs execute on `pipeline worker` processes, as scheduled runs do.
//!
//! Errors carry the CLI's exit code and diagnostics; the HTTP status
//! follows the exit code (invalid 422, unavailable 503, busy 409) and
//! unknown pipelines, runs and artifacts are 404.
//!
//! Until OIDC and roles arrive (E8-4), the API serves loopback only unless
//! a bearer token is set (`CDP_API_TOKEN`), which every `/v1` call must
//! then present.
use crate::control_plane::ControlDb;
use crate::views;
use axum::Router;
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use control::Control;
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

/// Every route, as `(method, path)`; the `OpenAPI` document lists exactly these.
pub const ROUTES: [(&str, &str); 16] = [
    ("get", "/healthz"),
    ("get", "/readyz"),
    ("get", "/v1/openapi.json"),
    ("post", "/v1/validate"),
    ("post", "/v1/plan"),
    ("get", "/v1/pipelines"),
    ("post", "/v1/pipelines"),
    ("get", "/v1/pipelines/{name}"),
    ("get", "/v1/pipelines/{name}/versions/{version}"),
    ("post", "/v1/pipelines/{name}/runs"),
    ("post", "/v1/pipelines/{name}/pause"),
    ("post", "/v1/pipelines/{name}/resume"),
    ("get", "/v1/runs"),
    ("get", "/v1/runs/{id}"),
    ("post", "/v1/runs/{id}/cancel"),
    ("get", "/v1/runs/{id}/artifacts/{artifact}"),
];

/// The `OpenAPI` 3.1 description of the API.
pub const OPENAPI: &str = include_str!("openapi.json");

/// The most runs one listing returns.
const MAX_LIMIT: i64 = 500;
/// Idle control-database connections kept for reuse.
const IDLE_CONNECTIONS: usize = 8;

/// Settings for [`router`] and [`serve`].
#[derive(Clone, Debug)]
pub struct ApiOptions {
    pub db: ControlDb,
    /// The bearer token `/v1` calls must present, if any.
    pub token: Option<String>,
}

/// Control-database connections, reused between requests.
struct Pool {
    db: ControlDb,
    idle: Mutex<Vec<Control>>,
}

impl Pool {
    fn with<R>(
        &self,
        f: impl FnOnce(&mut Control) -> Result<R, Diagnostic>,
    ) -> Result<R, Diagnostic> {
        let reused = self.idle.lock().ok().and_then(|mut idle| idle.pop());
        let mut control = match reused {
            Some(control) => control,
            None => self.db.connect()?,
        };
        let result = f(&mut control);
        // A database error may have broken the connection: do not reuse it.
        let broken = matches!(&result, Err(d) if d.code == "PLAT-CTL-001");
        if !broken
            && let Ok(mut idle) = self.idle.lock()
            && idle.len() < IDLE_CONNECTIONS
        {
            idle.push(control);
        }
        result
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        // The synchronous client cannot be dropped on an async runtime
        // thread (it blocks on its own runtime): close them on a plain one.
        let idle = self.idle.get_mut().map(std::mem::take).unwrap_or_default();
        if !idle.is_empty() {
            let _ = std::thread::spawn(move || drop(idle)).join();
        }
    }
}

struct ApiState {
    pool: Pool,
    token: Option<String>,
}

type Shared = Arc<ApiState>;

/// A failed request: the CLI's failure document with a matching status.
pub struct ApiError(Vec<Diagnostic>);

impl From<Diagnostic> for ApiError {
    fn from(diagnostic: Diagnostic) -> Self {
        Self(vec![diagnostic])
    }
}

impl From<Vec<Diagnostic>> for ApiError {
    fn from(diagnostics: Vec<Diagnostic>) -> Self {
        Self(diagnostics)
    }
}

/// The HTTP status for a failure.
#[must_use]
pub fn status_for(diagnostics: &[Diagnostic]) -> StatusCode {
    let first = diagnostics.iter().find(|d| d.is_error());
    match first.map(|d| d.code.as_str()) {
        Some("PLAT-CTL-003" | "PLAT-CTL-005" | "PLAT-API-404") => StatusCode::NOT_FOUND,
        Some("PLAT-CTL-004") => StatusCode::CONFLICT,
        Some("PLAT-CTL-001") => StatusCode::SERVICE_UNAVAILABLE,
        Some("PLAT-API-401") => StatusCode::UNAUTHORIZED,
        _ => match crate::exit::code(diagnostics) {
            crate::exit::INVALID | crate::exit::DATA_REJECTED => StatusCode::UNPROCESSABLE_ENTITY,
            crate::exit::UNAVAILABLE => StatusCode::SERVICE_UNAVAILABLE,
            crate::exit::BUSY => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        },
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (status_for(&self.0), axum::Json(views::failed(&self.0))).into_response()
    }
}

type ApiResult = Result<Response, ApiError>;

fn ok(value: Value) -> Response {
    axum::Json(value).into_response()
}

/// Runs blocking work (the synchronous database client, planning) on its
/// own thread, outside the async runtime.
async fn blocking<R: Send + 'static>(
    f: impl FnOnce() -> Result<R, ApiError> + Send + 'static,
) -> Result<R, ApiError> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = sender.send(f());
    });
    receiver.await.unwrap_or_else(|_| {
        Err(
            Diagnostic::invalid("api", "the request stopped unexpectedly")
                .with_code("PLAT-API-500")
                .into(),
        )
    })
}

async fn with_control<R: Send + 'static>(
    state: &Shared,
    f: impl FnOnce(&mut Control) -> Result<R, Diagnostic> + Send + 'static,
) -> Result<R, ApiError> {
    let state = state.clone();
    blocking(move || state.pool.with(f).map_err(ApiError::from)).await
}

/// The API's routes over the control database.
pub fn router(options: &ApiOptions) -> Router {
    let state: Shared = Arc::new(ApiState {
        pool: Pool {
            db: options.db.clone(),
            idle: Mutex::new(Vec::new()),
        },
        token: options.token.clone(),
    });
    let v1 = Router::new()
        .route("/openapi.json", get(openapi))
        .route("/validate", post(validate))
        .route("/plan", post(plan))
        .route("/pipelines", get(list_pipelines).post(register))
        .route("/pipelines/{name}", get(pipeline))
        .route("/pipelines/{name}/versions/{version}", get(version))
        .route("/pipelines/{name}/runs", post(trigger))
        .route("/pipelines/{name}/pause", post(pause))
        .route("/pipelines/{name}/resume", post(resume))
        .route("/runs", get(runs))
        .route("/runs/{id}", get(run))
        .route("/runs/{id}/cancel", post(cancel))
        .route("/runs/{id}/artifacts/{artifact}", get(artifact))
        .route_layer(middleware::from_fn_with_state(state.clone(), authenticate));
    Router::new()
        .route(
            "/healthz",
            get(|| async { axum::Json(json!({ "status": "ok" })) }),
        )
        .route("/readyz", get(ready))
        .nest("/v1", v1)
        .fallback(|| async {
            ApiError::from(
                Diagnostic::invalid("path", "no such route; see /v1/openapi.json")
                    .with_code("PLAT-API-404"),
            )
        })
        .with_state(state)
}

/// Compares in time independent of where the inputs differ.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn authenticate(
    State(state): State<Shared>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Response {
    if let Some(token) = &state.token {
        let presented = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        if !presented.is_some_and(|p| same(p.as_bytes(), token.as_bytes())) {
            return ApiError::from(
                Diagnostic::invalid("authorization", "a valid bearer token is required")
                    .with_code("PLAT-API-401"),
            )
            .into_response();
        }
    }
    next.run(request).await
}

async fn ready(State(state): State<Shared>) -> ApiResult {
    with_control(&state, Control::ping).await?;
    Ok(ok(json!({ "status": "ready" })))
}

async fn openapi() -> Response {
    ([(header::CONTENT_TYPE, "application/json")], OPENAPI).into_response()
}

async fn validate(body: String) -> ApiResult {
    let (pipeline, warnings) =
        blocking(move || crate::validate_yaml_with_warnings(&body).map_err(ApiError::from)).await?;
    Ok(ok(views::validated(&pipeline, &warnings)))
}

async fn plan(body: String) -> ApiResult {
    let text = blocking(move || crate::explain_yaml(&body).map_err(ApiError::from)).await?;
    let value: Value = serde_json::from_str(&text).map_err(|e| {
        ApiError::from(Diagnostic::invalid("explain", e.to_string()).with_code("PLAT-API-500"))
    })?;
    Ok(ok(value))
}

async fn register(State(state): State<Shared>, body: String) -> ApiResult {
    let pipeline = blocking({
        let body = body.clone();
        move || crate::validate_yaml(&body).map_err(ApiError::from)
    })
    .await?;
    let registered = with_control(&state, move |c| {
        c.register(&pipeline, &body, chrono::Utc::now())
    })
    .await?;
    let status = if registered.changed {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, axum::Json(views::registered(&registered))).into_response())
}

async fn list_pipelines(State(state): State<Shared>) -> ApiResult {
    let pipelines = with_control(&state, Control::pipelines).await?;
    Ok(ok(pipelines
        .iter()
        .map(|p| views::pipeline(p, None))
        .collect()))
}

async fn pipeline(State(state): State<Shared>, Path(name): Path<String>) -> ApiResult {
    let (row, versions) = with_control(&state, move |c| {
        Ok((c.pipeline(&name)?, c.versions(&name)?))
    })
    .await?;
    Ok(ok(views::pipeline(&row, Some(&versions))))
}

async fn version(
    State(state): State<Shared>,
    Path((name, version)): Path<(String, i32)>,
) -> ApiResult {
    let v = with_control(&state, move |c| c.version(&name, version)).await?;
    Ok(ok(
        json!({ "name": v.name, "version": v.version, "yaml": v.yaml }),
    ))
}

async fn trigger(State(state): State<Shared>, Path(name): Path<String>) -> ApiResult {
    let job = with_control(&state, move |c| {
        let id = c.trigger(&name, chrono::Utc::now())?;
        c.job(id)
    })
    .await?;
    Ok((StatusCode::ACCEPTED, axum::Json(views::job(&job, None))).into_response())
}

async fn set_enabled(state: &Shared, name: String, enabled: bool) -> ApiResult {
    let row = with_control(state, move |c| {
        c.set_enabled(&name, enabled, chrono::Utc::now())?;
        c.pipeline(&name)
    })
    .await?;
    Ok(ok(views::pipeline(&row, None)))
}

async fn pause(State(state): State<Shared>, Path(name): Path<String>) -> ApiResult {
    set_enabled(&state, name, false).await
}

async fn resume(State(state): State<Shared>, Path(name): Path<String>) -> ApiResult {
    set_enabled(&state, name, true).await
}

#[derive(serde::Deserialize)]
struct RunsQuery {
    pipeline: Option<String>,
    limit: Option<i64>,
}

async fn runs(State(state): State<Shared>, Query(query): Query<RunsQuery>) -> ApiResult {
    let limit = query.limit.unwrap_or(20).clamp(1, MAX_LIMIT);
    let jobs = with_control(&state, move |c| c.jobs(query.pipeline.as_deref(), limit)).await?;
    Ok(ok(jobs.iter().map(|j| views::job(j, None)).collect()))
}

async fn run(State(state): State<Shared>, Path(id): Path<i64>) -> ApiResult {
    let (job, artifacts) =
        with_control(&state, move |c| Ok((c.job(id)?, c.artifacts(id)?))).await?;
    Ok(ok(views::job(&job, Some(&artifacts))))
}

async fn cancel(State(state): State<Shared>, Path(id): Path<i64>) -> ApiResult {
    let job = with_control(&state, move |c| {
        c.cancel(id)?;
        c.job(id)
    })
    .await?;
    Ok(ok(views::job(&job, None)))
}

async fn artifact(State(state): State<Shared>, Path((id, name)): Path<(i64, String)>) -> ApiResult {
    let artifact = with_control(&state, move |c| c.artifact(id, &name)).await?;
    Ok((
        [
            (header::CONTENT_TYPE, artifact.media_type),
            // Evidence pages are documents, not part of the API's origin.
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; style-src 'unsafe-inline'".to_owned(),
            ),
        ],
        artifact.content,
    )
        .into_response())
}

/// Serves the API on `listen` until interrupted.
///
/// # Errors
/// Returns `PLAT-API-001` for a non-loopback address without a token, or a
/// control-database or listener diagnostic.
pub fn serve(listen: SocketAddr, options: &ApiOptions) -> Result<(), Diagnostic> {
    if !listen.ip().is_loopback() && options.token.is_none() {
        return Err(Diagnostic::invalid(
            "listen",
            format!("{listen} is not a loopback address; set CDP_API_TOKEN to serve it"),
        )
        .with_code("PLAT-API-001"));
    }
    // Fail fast on a bad database (and migrate before the first request).
    options.db.connect()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| Diagnostic::invalid("api", e.to_string()).with_code("PLAT-API-002"))?;
    let app = router(options);
    runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind(listen).await.map_err(|e| {
            Diagnostic::invalid("listen", format!("{listen}: {e}")).with_code("PLAT-API-002")
        })?;
        let bound = listener
            .local_addr()
            .map_err(|e| Diagnostic::invalid("listen", e.to_string()).with_code("PLAT-API-002"))?;
        eprintln!("listening on http://{bound}");
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown())
            .await
            .map_err(|e| Diagnostic::invalid("api", e.to_string()).with_code("PLAT-API-002"))
    })
}

async fn shutdown() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {},
        () = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_openapi_document_lists_exactly_the_routes() {
        let document: Value = serde_json::from_str(OPENAPI).unwrap();
        assert_eq!(document["openapi"], "3.1.0");
        let mut documented: Vec<(String, String)> = document["paths"]
            .as_object()
            .unwrap()
            .iter()
            .flat_map(|(path, methods)| {
                methods
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(|m| (m.clone(), path.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        documented.sort();
        let mut routed: Vec<(String, String)> = ROUTES
            .iter()
            .map(|(m, p)| ((*m).to_owned(), (*p).to_owned()))
            .collect();
        routed.sort();
        assert_eq!(documented, routed);
        assert_eq!(
            document["info"]["version"],
            env!("CARGO_PKG_VERSION"),
            "bump the OpenAPI version with the release"
        );
    }

    #[test]
    fn statuses_follow_the_failure_class() {
        let status = |code: &str| status_for(&[Diagnostic::invalid("x", "y").with_code(code)]);
        assert_eq!(status("PLAT-CTL-003"), StatusCode::NOT_FOUND);
        assert_eq!(status("PLAT-CTL-005"), StatusCode::NOT_FOUND);
        assert_eq!(status("PLAT-CTL-004"), StatusCode::CONFLICT);
        assert_eq!(status("PLAT-CTL-001"), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(status("PLAT-CONFIG-002"), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(status("PLAT-PG-001"), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(status("PLAT-STATE-001"), StatusCode::CONFLICT);
        assert_eq!(status("PLAT-API-401"), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn token_comparison() {
        assert!(same(b"secret", b"secret"));
        assert!(!same(b"secret", b"secreT"));
        assert!(!same(b"secret", b"secret2"));
    }
}
