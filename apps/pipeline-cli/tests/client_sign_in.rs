//! A client's own identity provider (E37-4): a platform administrator records the client's
//! issuer; a token from it works only in that client's workspace, as the person it names, with
//! at most the engineer role; the audit log names the person; suspending the client or removing
//! its provider stops the token.
#![cfg(feature = "it")]
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn b64url(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | (u32::from(*b) << (16 - 8 * i)));
        for i in 0..=chunk.len() {
            out.push(char::from(A[((n >> (18 - 6 * i)) & 63) as usize]));
        }
    }
    out
}

/// A client's provider on this machine: its issuer, and the key it signs with.
fn provider() -> (String, Vec<u8>) {
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let jwk = json!({ "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "acme-1",
        "x": b64url(pair.public_key().as_ref()) });
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let issuer = format!("http://{}", listener.local_addr().unwrap());
            sender.send(issuer.clone()).unwrap();
            let app = axum::Router::new()
                .route(
                    "/.well-known/openid-configuration",
                    axum::routing::get(move || {
                        let i = issuer.clone();
                        async move {
                            axum::Json(json!({
                                "issuer": i, "jwks_uri": format!("{i}/jwks"),
                                "authorization_endpoint": format!("{i}/authorize"),
                                "token_endpoint": format!("{i}/token"),
                            }))
                        }
                    }),
                )
                .route(
                    "/jwks",
                    axum::routing::get(move || {
                        let jwk = jwk.clone();
                        async move { axum::Json(json!({ "keys": [jwk] })) }
                    }),
                );
            axum::serve(listener, app).await.unwrap();
        });
    });
    (receiver.recv().unwrap(), pkcs8.as_ref().to_vec())
}

fn token(key: &[u8], claims: &Value) -> String {
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some("acme-1".into());
    jsonwebtoken::encode(&header, claims, &EncodingKey::from_ed_der(key)).unwrap()
}

fn serve(url: &str, schema: &str, admin: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", admin)
        .env("CDP_CUSTOMER_ACCOUNTS", "required")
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

fn call(a: &str, token: &str, method: &str, path: &str, body: Option<&str>) -> (u16, Value) {
    let request = ureq::request(method, &format!("http://{a}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let result = match body {
        Some(b) => request.send_string(b),
        None => request.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

#[test]
#[allow(clippy::too_many_lines)] // one story: set up, sign in, stay inside, audit, stop
fn a_clients_people_sign_in_with_its_own_provider() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let id = std::process::id();
    let schema = format!("cdp_it_idp_{id}");
    let admin = format!("adm-{id}-z");
    let (issuer, key) = provider();
    let (mut server, a) = serve(&url, &schema, &admin);
    for client in ["acme", "globex"] {
        let (s, r) = call(
            &a,
            &admin,
            "POST",
            "/v1/accounts",
            Some(&json!({"id": client, "name": client}).to_string()),
        );
        assert_eq!(s, 201, "{r}");
    }

    // The administrator records acme's provider; groups map to roles, never above engineer.
    let identity = json!({
        "issuer": issuer, "audience": "zorvek", "roles_claim": "groups",
        "role_map": [{"value": "zv-ops", "role": "operator"}, {"value": "zv-eng", "role": "engineer"}],
        "client_id": "zorvek-console",
    });
    let (s, saved) = call(
        &a,
        &admin,
        "PUT",
        "/v1/accounts/acme/identity",
        Some(&identity.to_string()),
    );
    assert_eq!(s, 200, "{saved}");
    assert_eq!(saved["name_claim"], "email");
    let admin_grant = json!({"issuer": issuer, "audience": "zorvek",
        "role_map": [{"value": "x", "role": "admin"}]});
    let (s, _) = call(
        &a,
        &admin,
        "PUT",
        "/v1/accounts/acme/identity",
        Some(&admin_grant.to_string()),
    );
    assert_eq!(s, 422, "a client's provider cannot grant admin");
    let (s, taken) = call(
        &a,
        &admin,
        "PUT",
        "/v1/accounts/globex/identity",
        Some(&identity.to_string()),
    );
    assert_eq!(
        s, 409,
        "one issuer and audience belong to one client: {taken}"
    );
    let (s, _) = call(
        &a,
        &admin,
        "PUT",
        "/v1/accounts/globex/identity",
        Some(&json!({"issuer": "http://127.0.0.1:9", "audience": "zorvek"}).to_string()),
    );
    assert!(
        s >= 500,
        "a provider that cannot be reached is refused now: {s}"
    );

    // Ada signs in as a person of acme, with the role her group maps to.
    let now = chrono::Utc::now().timestamp();
    let claims = |groups: Value, aud: &str, exp: i64| {
        json!({"iss": issuer, "aud": aud, "sub": "00u1", "email": "ada@acme.example",
               "groups": groups, "exp": exp})
    };
    let ada = token(&key, &claims(json!(["zv-ops"]), "zorvek", now + 300));
    let (s, me) = call(&a, &ada, "GET", "/v1/me", None);
    assert_eq!(s, 200, "{me}");
    assert_eq!(me["subject"], "acme:ada@acme.example");
    assert_eq!(me["role"], "operator");
    assert_eq!(me["customers"], json!(["acme"]));
    assert_eq!(call(&a, &ada, "GET", "/v1/pipelines", None).0, 200);
    assert_eq!(
        call(&a, &ada, "GET", "/v1/pipelines?workspace=globex", None).0,
        403,
        "only her own client"
    );
    assert_eq!(call(&a, &ada, "GET", "/v1/accounts", None).0, 403);
    let engineer = token(
        &key,
        &claims(json!(["zv-eng", "admins"]), "zorvek", now + 300),
    );
    let (_, me) = call(&a, &engineer, "GET", "/v1/me", None);
    assert_eq!(me["role"], "engineer", "at most engineer: {me}");
    let nobody = token(&key, &claims(json!(["other"]), "zorvek", now + 300));
    assert_eq!(call(&a, &nobody, "GET", "/v1/me", None).0, 403, "no role");
    let wrong_audience = token(&key, &claims(json!(["zv-ops"]), "other", now + 300));
    assert_eq!(call(&a, &wrong_audience, "GET", "/v1/me", None).0, 401);
    let expired = token(&key, &claims(json!(["zv-ops"]), "zorvek", now - 600));
    assert_eq!(call(&a, &expired, "GET", "/v1/me", None).0, 401);

    // What she does is recorded under her name.
    let document = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: orders }\nspec:\n  lifecycle: one_time\n  source: { connector: csv, config: { path: '/tmp/in.csv' } }\n  sink: { connector: parquet, config: { path: '/tmp/out.parquet' } }\n";
    let (s, r) = call(&a, &engineer, "POST", "/v1/pipelines", Some(document));
    assert!(s < 300, "{r}");
    let (s, r) = call(&a, &ada, "POST", "/v1/pipelines/orders/runs", None);
    assert!(s < 300, "{r}");
    let (_, audit) = call(&a, &admin, "GET", "/v1/audit?workspace=acme&limit=50", None);
    assert!(
        audit.to_string().contains("acme:ada@acme.example"),
        "{audit}"
    );

    // The console finds acme's sign-in by its id; an unknown client has none.
    let (_, start) = call(&a, &admin, "GET", "/console/oidc?client=acme", None);
    assert_eq!(start["enabled"], true, "{start}");
    assert_eq!(start["client_id"], "zorvek-console");
    assert_eq!(
        start["authorization_endpoint"],
        format!("{issuer}/authorize")
    );
    let (_, none) = call(&a, &admin, "GET", "/console/oidc?client=globex", None);
    assert_eq!(none["enabled"], false);

    // Suspending the client stops its people; so does removing its provider.
    assert_eq!(
        call(&a, &admin, "POST", "/v1/accounts/acme/suspend", None).0,
        200
    );
    assert_ne!(call(&a, &ada, "GET", "/v1/me", None).0, 200);
    assert_eq!(
        call(&a, &admin, "POST", "/v1/accounts/acme/resume", None).0,
        200
    );
    assert_eq!(call(&a, &ada, "GET", "/v1/me", None).0, 200);
    assert_eq!(
        call(&a, &admin, "DELETE", "/v1/accounts/acme/identity", None).0,
        200
    );
    assert_eq!(call(&a, &ada, "GET", "/v1/me", None).0, 401);
    let (_, gone) = call(&a, &admin, "GET", "/v1/accounts/acme/identity", None);
    assert!(gone.is_null());

    let _ = server.kill();
    let _ = server.wait();
    let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
