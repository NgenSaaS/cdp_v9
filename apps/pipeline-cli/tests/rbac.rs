//! Access control (E8-4) and the audit log (E8-5): OIDC access tokens from a
//! local identity provider, the authorization matrix for every route, and
//! the append-only, hash-chained audit log.
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use pipeline_cli::api::{ApiOptions, router};
use pipeline_cli::auth::{Oidc, OidcConfig, Role};
use pipeline_cli::control_plane::ControlDb;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tower::ServiceExt;

fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | (u32::from(*b) << (16 - 8 * i)));
        for i in 0..=chunk.len() {
            out.push(char::from(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize]));
        }
    }
    out
}

/// A signing key: PKCS#8 for signing, a JWK for the key set.
struct Key {
    pkcs8: Vec<u8>,
    jwk: Value,
}

fn key(kid: &str) -> Key {
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    Key {
        jwk: json!({
            "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": kid,
            "x": base64url(pair.public_key().as_ref()),
        }),
        pkcs8: pkcs8.as_ref().to_vec(),
    }
}

/// A local identity provider: discovery and a key set it can rotate.
struct Provider {
    issuer: String,
    keys: Arc<Mutex<Vec<Value>>>,
}

fn provider() -> Provider {
    let keys: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let (sender, receiver) = std::sync::mpsc::channel();
    let served = keys.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let issuer = format!("http://{}", listener.local_addr().unwrap());
            sender.send(issuer.clone()).unwrap();
            let app = Router::new()
                .route(
                    "/.well-known/openid-configuration",
                    axum::routing::get(move || {
                        let issuer = issuer.clone();
                        async move {
                            axum::Json(
                                json!({ "issuer": issuer, "jwks_uri": format!("{issuer}/jwks") }),
                            )
                        }
                    }),
                )
                .route(
                    "/jwks",
                    axum::routing::get(move || {
                        let keys = served.lock().unwrap().clone();
                        async move { axum::Json(json!({ "keys": keys })) }
                    }),
                );
            axum::serve(listener, app).await.unwrap();
        });
    });
    Provider {
        issuer: receiver.recv().unwrap(),
        keys,
    }
}

fn sign(key: &Key, kid: &str, claims: &Value) -> String {
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some(kid.to_owned());
    jsonwebtoken::encode(&header, claims, &EncodingKey::from_ed_der(&key.pkcs8)).unwrap()
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn claims(issuer: &str, subject: &str, roles: &[&str]) -> Value {
    json!({ "iss": issuer, "aud": "cdp", "sub": subject, "exp": now() + 300, "roles": roles })
}

fn oidc(provider: &Provider, roles_claim: &str, role_map: Vec<(String, Role)>) -> Arc<Oidc> {
    let config = OidcConfig {
        issuer: provider.issuer.clone(),
        audience: "cdp".into(),
        roles_claim: roles_claim.into(),
        role_map,
    };
    // Discovery blocks on HTTP: keep it off the test's runtime thread.
    Arc::new(
        std::thread::spawn(move || Oidc::discover(config))
            .join()
            .unwrap()
            .unwrap()
            .with_refresh_interval(Duration::ZERO),
    )
}

fn app(url: &str, schema: &str, oidc: Arc<Oidc>, token: Option<&str>) -> Router {
    router(&ApiOptions {
        db: ControlDb {
            url: url.to_owned(),
            schema: schema.to_owned(),
        },
        token: token.map(str::to_owned),
        metrics_token: None,
        oidc: Some(oidc),
    })
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: &str,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // one table of refused tokens
async fn tokens_are_checked_for_signature_issuer_audience_lifetime_and_role() {
    let idp = provider();
    let good = key("k1");
    idp.keys.lock().unwrap().push(good.jwk.clone());
    // Token checks come before any database work.
    let app = app(
        "postgres://x@127.0.0.1:1/x",
        "cdp_control",
        oidc(&idp, "roles", vec![]),
        None,
    );
    let me = |token: String| {
        let app = app.clone();
        async move { call(&app, "GET", "/v1/me", "", Some(&token)).await }
    };
    let (status, body) = me(sign(
        &good,
        "k1",
        &claims(&idp.issuer, "ana", &["viewer", "operator"]),
    ))
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // `customers` null: this deployment does not limit people by customer.
    assert_eq!(
        body,
        json!({ "subject": "ana", "role": "operator", "customers": null })
    );

    let refused = [
        (
            "expired",
            sign(
                &good,
                "k1",
                &json!({ "iss": idp.issuer, "aud": "cdp", "sub": "a", "exp": now() - 600, "roles": ["admin"] }),
            ),
        ),
        (
            "wrong audience",
            sign(
                &good,
                "k1",
                &json!({ "iss": idp.issuer, "aud": "other", "sub": "a", "exp": now() + 300, "roles": ["admin"] }),
            ),
        ),
        (
            "wrong issuer",
            sign(
                &good,
                "k1",
                &claims("http://127.0.0.1:9/evil", "a", &["admin"]),
            ),
        ),
        (
            "forged with the same key id",
            sign(&key("k1"), "k1", &claims(&idp.issuer, "a", &["admin"])),
        ),
        (
            "unknown key id",
            sign(&good, "nobody", &claims(&idp.issuer, "a", &["admin"])),
        ),
        (
            "not yet valid",
            sign(
                &good,
                "k1",
                &json!({ "iss": idp.issuer, "aud": "cdp", "sub": "a", "exp": now() + 3000, "nbf": now() + 1200, "roles": ["admin"] }),
            ),
        ),
        (
            "HMAC",
            jsonwebtoken::encode(
                &Header {
                    kid: Some("k1".into()),
                    ..Header::new(Algorithm::HS256)
                },
                &claims(&idp.issuer, "a", &["admin"]),
                &EncodingKey::from_secret(b"k1"),
            )
            .unwrap(),
        ),
        (
            "unsigned",
            format!(
                "{}.{}.",
                base64url(br#"{"alg":"none","kid":"k1"}"#),
                base64url(claims(&idp.issuer, "a", &["admin"]).to_string().as_bytes())
            ),
        ),
        ("garbage", "not-a-token".to_owned()),
    ];
    for (case, token) in refused {
        let (status, body) = me(token).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{case}: {body}");
        assert_eq!(body["diagnostics"][0]["code"], "PLAT-API-401", "{case}");
    }
    let (status, body) = me(sign(&good, "k1", &claims(&idp.issuer, "bo", &["staff"]))).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "no role: {body}");

    // Key rotation: a new key id is fetched when first seen.
    let rotated = key("k2");
    idp.keys.lock().unwrap().push(rotated.jwk.clone());
    let (status, _) = me(sign(
        &rotated,
        "k2",
        &claims(&idp.issuer, "cy", &["viewer"]),
    ))
    .await;
    assert_eq!(status, StatusCode::OK);

    // Group names mapped to roles, from a nested claim.
    let mapped = router(&ApiOptions {
        db: ControlDb {
            url: "postgres://x@127.0.0.1:1/x".into(),
            schema: "cdp_control".into(),
        },
        token: None,
        metrics_token: None,
        oidc: Some(oidc(
            &idp,
            "realm_access.roles",
            vec![("cdp-engineers".into(), Role::Engineer)],
        )),
    });
    let token = sign(
        &good,
        "k1",
        &json!({ "iss": idp.issuer, "aud": "cdp", "sub": "di", "exp": now() + 300, "realm_access": { "roles": ["cdp-engineers", "viewer"] } }),
    );
    let (status, body) = call(&mapped, "GET", "/v1/me", "", Some(&token)).await;
    assert_eq!(
        (status, body["role"].clone()),
        (StatusCode::OK, json!("engineer"))
    );
}

#[cfg(feature = "it")]
mod database {
    use super::*;
    use pipeline_cli::api::ROUTES;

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

    /// Runs synchronous database work off the runtime thread.
    fn sql(url: &str, statements: &str) -> Result<(), String> {
        let (url, statements) = (url.to_owned(), statements.to_owned());
        std::thread::spawn(move || {
            let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
            client.batch_execute(&statements).map_err(|e| {
                e.as_db_error()
                    .map_or_else(|| e.to_string(), |d| d.message().to_owned())
            })
        })
        .join()
        .unwrap()
    }

    fn pipeline_yaml(dir: &std::path::Path) -> String {
        std::fs::write(dir.join("orders.csv"), "id\n1\n").unwrap();
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: orders }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 2 * * *' }}\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
            dir.join("orders.csv").display(),
            dir.join("orders.parquet").display()
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::too_many_lines)] // the matrix, then what the log shows
    async fn every_route_enforces_its_role_and_privileged_calls_are_audited() {
        let Some(url) = database() else {
            return;
        };
        let schema = format!("cdp_it_rbac_{}", std::process::id());
        let dir = std::env::temp_dir().join(format!("cdp-rbac-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let idp = provider();
        let signer = key("k1");
        idp.keys.lock().unwrap().push(signer.jwk.clone());
        let app = app(
            &url,
            &schema,
            oidc(&idp, "roles", vec![]),
            Some("break-glass"),
        );
        let token = |role: &str| {
            sign(
                &signer,
                "k1",
                &claims(&idp.issuer, &format!("{role}-user"), &[role]),
            )
        };
        let yaml = pipeline_yaml(&dir);
        let (status, body) = call(
            &app,
            "POST",
            "/v1/pipelines",
            &yaml,
            Some(&token("engineer")),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");

        // A direct backfill needs the administrator role: below it, ask with POST /v1/backfills.
        let backfill = r#"{"backfill": {"from": "2026-11-01"}}"#;
        for role in ["operator", "engineer"] {
            let (status, refused) = call(
                &app,
                "POST",
                "/v1/pipelines/orders/runs",
                backfill,
                Some(&token(role)),
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{role}: {refused}");
            assert_eq!(refused["diagnostics"][0]["code"], "PLAT-API-403");
        }
        // An administrator gets past that gate (this pipeline has nothing to range over).
        let (status, answer) = call(
            &app,
            "POST",
            "/v1/pipelines/orders/runs",
            backfill,
            Some(&token("admin")),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
        assert_eq!(answer["diagnostics"][0]["code"], "PLAT-BKF-001", "{answer}");

        // The authorization matrix: every route, every role, and no token.
        for route in ROUTES {
            let uri = route
                .path
                .replace("{name}", "orders")
                .replace("{version}", "1")
                .replace("{id}", "1")
                .replace("{artifact}", "evidence.json");
            let method = route.method.to_uppercase();
            let body = if route.path == "/v1/pipelines"
                || route.path.ends_with("validate")
                || route.path.ends_with("plan")
            {
                yaml.as_str()
            } else {
                ""
            };
            let (status, _) = call(&app, &method, &uri, body, None).await;
            if route.permission == pipeline_cli::auth::Permission::Public {
                if route.path == "/v1/agent/enrol" || route.path.starts_with("/scim/v2/") {
                    // Public to the guard because its own bearer token is the proof (an
                    // enrolment token; a client's SCIM token, E39-6): with none, the answer is
                    // 401 from the handler.
                    assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
                    continue;
                }
                if method == "POST" {
                    // The sign-in code exchange needs a body; it only has to
                    // be reachable without a token.
                    assert!(
                        status != StatusCode::UNAUTHORIZED && status != StatusCode::FORBIDDEN,
                        "{method} {uri} is public"
                    );
                    continue;
                }
                assert_eq!(status, StatusCode::OK, "{method} {uri} is public");
                continue;
            }
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {uri} without a token"
            );
            for role in Role::ALL {
                let (status, answer) =
                    call(&app, &method, &uri, body, Some(&token(role.as_str()))).await;
                if role.allows(route.permission) {
                    assert!(
                        status != StatusCode::FORBIDDEN
                            && status != StatusCode::UNAUTHORIZED
                            && status != StatusCode::SERVICE_UNAVAILABLE,
                        "{method} {uri} as {role:?}: {status} {answer}"
                    );
                } else {
                    assert_eq!(
                        status,
                        StatusCode::FORBIDDEN,
                        "{method} {uri} as {role:?}: {answer}"
                    );
                    assert_eq!(answer["diagnostics"][0]["code"], "PLAT-API-403");
                }
            }
        }
        let (status, _) = call(&app, "GET", "/v1/audit", "", Some("break-glass")).await;
        assert_eq!(status, StatusCode::OK, "the shared token acts as admin");

        // What the audit log shows.
        let (_, log) = call(
            &app,
            "GET",
            "/v1/audit?limit=500",
            "",
            Some(&token("admin")),
        )
        .await;
        // The log grows with every route this test calls and one page holds 500 entries, so the
        // actions asserted on below are fetched by name as well.
        let mut all = log.as_array().unwrap().clone();
        for action in [
            "pipeline.register",
            "run.trigger",
            "audit.read",
            "run.cancel",
        ] {
            let (_, more) = call(
                &app,
                "GET",
                &format!("/v1/audit?limit=500&action={action}"),
                "",
                Some(&token("admin")),
            )
            .await;
            all.extend(more.as_array().unwrap().iter().cloned());
        }
        all.sort_by_key(|e| std::cmp::Reverse(e["id"].as_i64().unwrap_or(0)));
        all.dedup_by_key(|e| e["id"].as_i64().unwrap_or(0));
        let entries = &all;
        let has = |actor: &str, action: &str, outcome: &str| {
            entries
                .iter()
                .any(|e| e["actor"] == actor && e["action"] == action && e["outcome"] == outcome)
        };
        assert!(has("engineer-user", "pipeline.register", "allowed"));
        assert!(has("engineer-user", "pipeline.register", "succeeded"));
        assert!(has("viewer-user", "pipeline.register", "denied"));
        assert!(has("operator-user", "run.trigger", "succeeded"));
        assert!(has("engineer-user", "audit.read", "denied"));
        assert!(has("anonymous", "run.cancel", "denied"));
        assert!(has("token", "audit.read", "succeeded"));
        // The first registration (entries are newest first).
        let register = entries
            .iter()
            .rev()
            .find(|e| e["action"] == "pipeline.register" && e["outcome"] == "succeeded")
            .unwrap();
        assert_eq!(register["detail"], "orders v1");
        assert_eq!(register["role"], "engineer");
        assert!(
            !entries
                .iter()
                .any(|e| e["action"] == "request" && e["outcome"] != "denied"),
            "reads are not audited unless refused"
        );

        // The CLI audits as its user, and the chain verifies.
        let cli = env!("CARGO_BIN_EXE_pipeline-cli");
        let env = [
            ("CDP_CONTROL_URL", url.as_str()),
            ("CDP_CONTROL_SCHEMA", schema.as_str()),
            ("CDP_ACTOR", "ops-cli"),
        ];
        let status = std::process::Command::new(cli)
            .args(["pause", "orders"])
            .envs(env)
            .status()
            .unwrap();
        assert!(status.success());
        let output = std::process::Command::new(cli)
            .args(["audit", "--json", "--actor", "ops-cli"])
            .envs(env)
            .output()
            .unwrap();
        let cli_log: Value = serde_json::from_slice(&output.stdout).unwrap();
        let actions: Vec<(&str, &str, &str)> = cli_log
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                (
                    e["action"].as_str().unwrap(),
                    e["outcome"].as_str().unwrap(),
                    e["source"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            actions,
            [
                ("audit.read", "allowed", "cli"),
                ("schedule.pause", "succeeded", "cli"),
                ("schedule.pause", "allowed", "cli")
            ]
        );
        let verify = std::process::Command::new(cli)
            .args(["audit", "--verify", "--json"])
            .envs(env)
            .output()
            .unwrap();
        let verified: Value = serde_json::from_slice(&verify.stdout).unwrap();
        assert_eq!(verified["status"], "verified", "{verified}");

        // Append-only: changes are refused; a change made with the trigger
        // disabled breaks the chain.
        let error = sql(&url, &format!("UPDATE {schema}.audit_log SET actor = 'x'")).unwrap_err();
        assert!(error.contains("append-only"), "{error}");
        assert!(sql(&url, &format!("DELETE FROM {schema}.audit_log")).is_err());
        assert!(sql(&url, &format!("TRUNCATE {schema}.audit_log")).is_err());
        sql(
            &url,
            &format!(
                "ALTER TABLE {schema}.audit_log DISABLE TRIGGER audit_log_append_only;
                 DELETE FROM {schema}.audit_log WHERE id = (SELECT min(id) + 2 FROM {schema}.audit_log);
                 ALTER TABLE {schema}.audit_log ENABLE TRIGGER audit_log_append_only;"
            ),
        )
        .unwrap();
        let verify = std::process::Command::new(cli)
            .args(["audit", "--verify", "--json"])
            .envs(env)
            .output()
            .unwrap();
        assert_eq!(verify.status.code(), Some(pipeline_cli::exit::INVALID));
        let failed: Value = serde_json::from_slice(&verify.stdout).unwrap();
        assert_eq!(failed["diagnostics"][0]["code"], "PLAT-AUDIT-001");

        drop(app);
        sql(&url, &format!("DROP SCHEMA {schema} CASCADE")).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn personal_data_is_revealed_only_to_admins_with_a_reason_and_on_the_log() {
        let Some(url) = database() else {
            return;
        };
        let schema = format!("cdp_it_reveal_{}", std::process::id());
        let idp = provider();
        let signer = key("k1");
        idp.keys.lock().unwrap().push(signer.jwk.clone());
        let app = app(&url, &schema, oidc(&idp, "roles", vec![]), None);
        let token = |role: &str| {
            sign(
                &signer,
                "k1",
                &claims(&idp.issuer, &format!("{role}-user"), &[role]),
            )
        };
        let body = r#"{"attributes":{"email":"ada@example.test","city":"London"}}"#;
        let (status, _) = call(
            &app,
            "PUT",
            "/v1/customers/c1?workspace=acme",
            body,
            Some(&token("engineer")),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let uri = "/v1/customers/c1?workspace=acme";
        let reveal = "/v1/customers/c1?workspace=acme&reveal=fraud%20review%20case%2042";

        let (status, masked) = call(&app, "GET", uri, "", Some(&token("viewer"))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(masked["attributes"]["email"], "a***@e***.test");
        assert!(masked.get("revealed").is_none());

        for role in ["viewer", "operator", "engineer"] {
            let (status, answer) = call(&app, "GET", reveal, "", Some(&token(role))).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{role}");
            assert_eq!(answer["diagnostics"][0]["code"], "PLAT-API-403");
            assert!(!answer.to_string().contains("ada@example"), "{role}");
        }
        let (status, _) = call(
            &app,
            "GET",
            "/v1/customers/c1?workspace=acme&reveal=short",
            "",
            Some(&token("admin")),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "a reason is required"
        );

        let (status, clear) = call(&app, "GET", reveal, "", Some(&token("admin"))).await;
        assert_eq!(status, StatusCode::OK, "{clear}");
        assert_eq!(clear["attributes"]["email"], "ada@example.test");
        assert_eq!(clear["revealed"], true);

        let (_, log) = call(
            &app,
            "GET",
            "/v1/audit?limit=100",
            "",
            Some(&token("admin")),
        )
        .await;
        let entries = log.as_array().unwrap();
        let has = |actor: &str, outcome: &str, detail: Option<&str>| {
            entries.iter().any(|e| {
                e["actor"] == actor
                    && e["action"] == "customer.reveal"
                    && e["outcome"] == outcome
                    && e["resource"] == "acme/c1"
                    && detail.is_none_or(|d| e["detail"] == d)
            })
        };
        assert!(has("viewer-user", "denied", None));
        assert!(has("engineer-user", "denied", None));
        assert!(has("admin-user", "succeeded", Some("fraud review case 42")));
        assert!(
            !log.to_string().contains("ada@example"),
            "the log holds no values"
        );
        drop(app);
        sql(&url, &format!("DROP SCHEMA {schema} CASCADE")).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_search_on_personal_data_needs_an_admin_a_reason_and_goes_on_the_log() {
        let Some(url) = database() else {
            return;
        };
        let schema = format!("cdp_it_reveal_search_{}", std::process::id());
        let idp = provider();
        let signer = key("k1");
        idp.keys.lock().unwrap().push(signer.jwk.clone());
        let app = app(&url, &schema, oidc(&idp, "roles", vec![]), None);
        let token = |role: &str| {
            sign(
                &signer,
                "k1",
                &claims(&idp.issuer, &format!("{role}-user"), &[role]),
            )
        };
        for (id, email) in [("c1", "ada@example.test"), ("c2", "bob@example.test")] {
            let body = format!(r#"{{"attributes":{{"email":"{email}","city":"London"}}}}"#);
            let (status, _) = call(
                &app,
                "PUT",
                &format!("/v1/customers/{id}?workspace=acme"),
                &body,
                Some(&token("engineer")),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED);
        }
        let uri = "/v1/customers/search?workspace=acme";
        let filter = r#""filter":{"field":"email","op":"eq","value":"ada@example.test"}"#;
        let plain = format!("{{{filter}}}");
        let asked = format!(r#"{{{filter},"reveal":"fraud review case 42"}}"#);

        // Without a reveal the value cannot be tested, for anyone.
        let (status, answer) = call(&app, "POST", uri, &plain, Some(&token("admin"))).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
        assert!(answer.to_string().contains("personal data"));
        // Only an admin may ask, and a reason is needed.
        for role in ["viewer", "operator", "engineer"] {
            let (status, answer) = call(&app, "POST", uri, &asked, Some(&token(role))).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{role}");
            assert!(!answer.to_string().contains("ada@example"), "{role}");
        }
        let short = format!(r#"{{{filter},"reveal":"short"}}"#);
        let (status, _) = call(&app, "POST", uri, &short, Some(&token("admin"))).await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "a reason is required"
        );

        // The admin finds the one profile, and what comes back is still masked.
        let (status, found) = call(&app, "POST", uri, &asked, Some(&token("admin"))).await;
        assert_eq!(status, StatusCode::OK, "{found}");
        let profiles = found["profiles"].as_array().unwrap();
        assert_eq!(profiles.len(), 1, "{found}");
        assert_eq!(profiles[0]["id"], "c1");
        assert_eq!(profiles[0]["attributes"]["email"], "a***@e***.test");
        assert!(!found.to_string().contains("ada@example"));
        // A personal attribute still cannot be sorted on.
        let sorted =
            format!(r#"{{{filter},"reveal":"fraud review case 42","sort":{{"field":"email"}}}}"#);
        let (status, _) = call(&app, "POST", uri, &sorted, Some(&token("admin"))).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

        let (_, log) = call(
            &app,
            "GET",
            "/v1/audit?limit=100",
            "",
            Some(&token("admin")),
        )
        .await;
        let entries = log.as_array().unwrap();
        let has = |actor: &str, outcome: &str, detail: Option<&str>| {
            entries.iter().any(|e| {
                e["actor"] == actor
                    && e["action"] == "customer.search.reveal"
                    && e["outcome"] == outcome
                    && e["resource"] == "acme/search"
                    && detail.is_none_or(|d| e["detail"] == d)
            })
        };
        assert!(has("viewer-user", "denied", None));
        assert!(has("engineer-user", "denied", None));
        assert!(has(
            "admin-user",
            "succeeded",
            Some("fraud review case 42 (fields: email)")
        ));
        assert!(
            !log.to_string().contains("ada@example"),
            "the log holds the attribute names, never the values"
        );
        drop(app);
        sql(&url, &format!("DROP SCHEMA {schema} CASCADE")).unwrap();
    }
}
