//! The seal service (E36-31): its own process, the only one that reads secret values for sealed
//! downloads.
//!
//! The API process never reads a client's secrets. To make a sealed download it sends this
//! service the portable document, the client, and the machine's public key, with the service's
//! token; the service checks that every reference in the document belongs to that client (the
//! same rule as a client's runs, [`crate::secret_scope`]), resolves them with its own secret
//! store credentials (give it a read-only token on the clients' secret paths), encrypts the
//! document and the values to the machine's key, and returns only the sealed file. It logs who
//! sealed what for which machine and the secret names, never a value.
use crate::sealed;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::{DateTime, Utc};
use connectors::secrets::PlatformSecrets;
use platform_core::Diagnostic;
use platform_core::SecretProvider;
use serde::Deserialize;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;

/// What the API asks the service to seal.
#[derive(Deserialize)]
pub struct SealRequest {
    pub workspace: String,
    pub kind: String,
    pub name: String,
    #[serde(default)]
    pub version: Option<i64>,
    #[serde(default)]
    pub hash: Option<String>,
    pub machine: String,
    pub public_key: String,
    pub document: String,
    pub expires_at: String,
    pub sealed_by: String,
}

struct Sealer {
    token: String,
    secrets: PlatformSecrets,
    mount: String,
    env_allow: String,
}

fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn refused(status: StatusCode, diagnostics: &[Diagnostic]) -> Response {
    let redacted: Vec<Diagnostic> = diagnostics.iter().map(Diagnostic::redacted).collect();
    (status, axum::Json(crate::views::failed(&redacted))).into_response()
}

/// Seals one request with these secrets; the file's text and the secret names.
///
/// # Errors
/// `PLAT-SEAL-005` for a request outside the rules, `PLAT-SECRET-020` for a secret that is not the
/// client's, or the secret store's diagnostic.
pub fn seal_request(
    request: &SealRequest,
    secrets: &dyn SecretProvider,
    mount: &str,
    env_allow: &str,
    now: DateTime<Utc>,
) -> Result<(String, Vec<String>), Diagnostic> {
    let bad = |m: &str| Diagnostic::invalid("seal", m.to_owned()).with_code("PLAT-SEAL-005");
    if !matches!(request.kind.as_str(), "pipeline" | "job") {
        return Err(bad("kind is pipeline or job"));
    }
    if request.workspace.is_empty() || request.machine.is_empty() || request.name.is_empty() {
        return Err(bad("give the client, the machine and what to seal"));
    }
    let public = sealed::parse_public(&request.public_key)?;
    let expires = DateTime::parse_from_rfc3339(&request.expires_at)
        .map_err(|_| bad("expires_at is an RFC 3339 time"))?
        .with_timezone(&Utc);
    if expires <= now || expires > now + chrono::Duration::days(sealed::MAX_DAYS) {
        return Err(bad("a sealed download lasts from a minute to 90 days"));
    }
    // A client seals only its own secrets. The `default` workspace is the operator's.
    crate::secret_scope::check_text(&request.workspace, &request.document, mount, env_allow)?;
    // ...and reads them with the client's own store token, when there is one (E37-10).
    let _client = connectors::secrets::client_scope(Some(&request.workspace));
    let keys = sealed::reference_keys(&request.document)?;
    let mut values = std::collections::BTreeMap::new();
    for key in &keys {
        let (provider, path) = key.split_once('/').unwrap_or(("env", key));
        let reference = platform_core::SecretReference {
            provider: provider.to_owned(),
            key: path.to_owned(),
        };
        let value = secrets.resolve(&reference)?;
        values.insert(key.clone(), value.expose_for_connector().to_owned());
    }
    let payload = sealed::Payload {
        kind: request.kind.clone(),
        name: request.name.clone(),
        workspace: request.workspace.clone(),
        version: request.version,
        hash: request.hash.clone(),
        sealed_by: request.sealed_by.clone(),
        sealed_at: now.to_rfc3339(),
        expires_at: expires.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        document: request.document.clone(),
        secrets: values,
    };
    let text = sealed::seal(&payload, &request.machine, &public)?;
    Ok((text, keys))
}

async fn seal(State(sealer): State<Arc<Sealer>>, headers: HeaderMap, body: String) -> Response {
    let given = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if !same(given.as_bytes(), sealer.token.as_bytes()) {
        return refused(
            StatusCode::UNAUTHORIZED,
            &[
                Diagnostic::invalid("token", "the seal service's token is needed")
                    .with_code("PLAT-SEAL-006"),
            ],
        );
    }
    let request: SealRequest = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => {
            return refused(
                StatusCode::BAD_REQUEST,
                &[Diagnostic::invalid("body", e.to_string()).with_code("PLAT-SEAL-005")],
            );
        }
    };
    let sealer2 = Arc::clone(&sealer);
    let done = tokio::task::spawn_blocking(move || {
        let out = seal_request(
            &request,
            &sealer2.secrets,
            &sealer2.mount,
            &sealer2.env_allow,
            Utc::now(),
        );
        (request, out)
    })
    .await;
    match done {
        Ok((request, Ok((file, names)))) => {
            eprintln!(
                "sealed {} {}/{} for machine {} by {}; secrets: {}",
                request.kind,
                request.workspace,
                request.name,
                request.machine,
                request.sealed_by,
                if names.is_empty() {
                    "none".to_owned()
                } else {
                    names.join(", ")
                }
            );
            axum::Json(json!({ "file": file, "secrets": names })).into_response()
        }
        Ok((_, Err(d))) => {
            let status = if d.code == "PLAT-SECRET-020"
                || d.code == "PLAT-SEAL-005"
                || d.code == "PLAT-SEAL-002"
            {
                StatusCode::UNPROCESSABLE_ENTITY
            } else {
                StatusCode::BAD_GATEWAY
            };
            refused(status, &[d])
        }
        Err(e) => refused(
            StatusCode::INTERNAL_SERVER_ERROR,
            &[Diagnostic::invalid("seal", e.to_string()).with_code("PLAT-SEAL-010")],
        ),
    }
}

/// Serves the seal service on `listen` until interrupted. Its token is `CDP_SEALER_TOKEN`.
///
/// # Errors
/// `PLAT-SEAL-006` without a token, or a listener diagnostic.
pub fn serve(listen: SocketAddr) -> Result<(), Diagnostic> {
    let token = std::env::var("CDP_SEALER_TOKEN").unwrap_or_default();
    if token.len() < 16 {
        return Err(Diagnostic::invalid(
            "CDP_SEALER_TOKEN",
            "set CDP_SEALER_TOKEN (at least 16 characters) to the token the API sends",
        )
        .with_code("PLAT-SEAL-006"));
    }
    let sealer = Arc::new(Sealer {
        token,
        secrets: PlatformSecrets::from_env(),
        mount: std::env::var("CDP_SECRETS_MOUNT").unwrap_or_else(|_| "cdp".to_owned()),
        env_allow: std::env::var("CDP_CUSTOMER_ENV_ALLOW").unwrap_or_default(),
    });
    let app = axum::Router::new()
        .route("/v1/seal", post(seal))
        .route("/healthz", get(|| async { "ok" }))
        .layer(axum::extract::DefaultBodyLimit::max(8 * 1024 * 1024))
        .with_state(sealer);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| Diagnostic::invalid("sealer", e.to_string()).with_code("PLAT-SEAL-010"))?;
    runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind(listen).await.map_err(|e| {
            Diagnostic::invalid("listen", format!("{listen}: {e}")).with_code("PLAT-SEAL-010")
        })?;
        let bound = listener
            .local_addr()
            .map_err(|e| Diagnostic::invalid("listen", e.to_string()).with_code("PLAT-SEAL-010"))?;
        eprintln!("seal service listening on http://{bound}");
        axum::serve(listener, app)
            .await
            .map_err(|e| Diagnostic::invalid("sealer", e.to_string()).with_code("PLAT-SEAL-010"))
    })
}

/// Asks the seal service at `CDP_SEALER_URL` to seal; what it returns (`file`, `secrets`).
///
/// # Errors
/// `PLAT-SEAL-501` when no seal service is set up, or the service's refusal.
pub fn request_seal(body: &serde_json::Value) -> Result<serde_json::Value, Vec<Diagnostic>> {
    let url = std::env::var("CDP_SEALER_URL").unwrap_or_default();
    let token = std::env::var("CDP_SEALER_TOKEN").unwrap_or_default();
    if url.is_empty() || token.is_empty() {
        return Err(vec![
            Diagnostic::invalid(
                "sealer",
                "sealed downloads are not set up here: run the seal service and set CDP_SEALER_URL and CDP_SEALER_TOKEN for the API",
            )
            .with_code("PLAT-SEAL-501"),
        ]);
    }
    let unreachable = |e: String| {
        vec![
            Diagnostic::invalid("sealer", format!("the seal service did not answer: {e}"))
                .with_code("PLAT-SEAL-502"),
        ]
    };
    let response = connectors::http::builder()
        .build()
        .post(&format!("{}/v1/seal", url.trim_end_matches('/')))
        .set("Authorization", &format!("Bearer {token}"))
        .set("Content-Type", "application/json")
        .timeout(std::time::Duration::from_secs(60))
        .send_string(&body.to_string());
    let read = |r: ureq::Response| -> Result<serde_json::Value, String> {
        let text = r.into_string().map_err(|e| e.to_string())?;
        serde_json::from_str(&text).map_err(|e| e.to_string())
    };
    match response {
        Ok(r) => read(r).map_err(unreachable),
        Err(ureq::Error::Status(_, r)) => {
            let value: serde_json::Value = read(r).unwrap_or_default();
            let diagnostics: Vec<Diagnostic> = value["diagnostics"]
                .as_array()
                .map(|list| {
                    list.iter()
                        .map(|d| {
                            Diagnostic::invalid(
                                d["path"].as_str().unwrap_or("sealer"),
                                d["message"].as_str().unwrap_or("the seal service refused"),
                            )
                            .with_code(d["code"].as_str().unwrap_or("PLAT-SEAL-502"))
                        })
                        .collect()
                })
                .unwrap_or_default();
            Err(if diagnostics.is_empty() {
                unreachable("refused".to_owned())
            } else {
                diagnostics
            })
        }
        Err(e) => Err(unreachable(e.to_string())),
    }
}
