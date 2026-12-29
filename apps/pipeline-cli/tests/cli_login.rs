//! Signing in to the command line as a person (E39-7): `remote login` runs the OAuth device
//! flow against the client's provider, keeps the token, renews it when it expires, and
//! `remote logout` forgets it. The provider here is a local one that approves on the second
//! poll.
#![cfg(feature = "it")]
use axum::response::IntoResponse;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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

fn sign(key: &[u8], claims: &Value) -> String {
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some("acme-1".into());
    jsonwebtoken::encode(&header, claims, &EncodingKey::from_ed_der(key)).unwrap()
}

/// A provider with a device flow: the first poll is pending, the second approves; refresh
/// tokens are counted.
fn provider() -> (String, Arc<AtomicUsize>) {
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let jwk = json!({ "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "acme-1",
        "x": b64url(pair.public_key().as_ref()) });
    let key = pkcs8.as_ref().to_vec();
    let refreshed = Arc::new(AtomicUsize::new(0));
    let polls = Arc::new(AtomicUsize::new(0));
    let (sender, receiver) = std::sync::mpsc::channel();
    let counter = refreshed.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let issuer = format!("http://{}", listener.local_addr().unwrap());
            sender.send(issuer.clone()).unwrap();
            let discovery = {
                let i = issuer.clone();
                move || {
                    let i = i.clone();
                    async move {
                        axum::Json(json!({
                            "issuer": i, "jwks_uri": format!("{i}/jwks"),
                            "authorization_endpoint": format!("{i}/authorize"),
                            "token_endpoint": format!("{i}/token"),
                            "device_authorization_endpoint": format!("{i}/device"),
                        }))
                    }
                }
            };
            let device = {
                let i = issuer.clone();
                move |body: String| {
                    let i = i.clone();
                    async move {
                        assert!(body.contains("client_id=zorvek-cli"), "{body}");
                        assert!(body.contains("offline_access"), "{body}");
                        axum::Json(json!({
                            "device_code": "dc-1", "user_code": "WDJB-MJHT",
                            "verification_uri": format!("{i}/activate"),
                            "verification_uri_complete": format!("{i}/activate?user_code=WDJB-MJHT"),
                            "interval": 1, "expires_in": 60,
                        }))
                    }
                }
            };
            let token = {
                let i = issuer.clone();
                move |body: String| {
                    let (i, key, polls, counter) = (i.clone(), key.clone(), polls.clone(), counter.clone());
                    async move {
                        let now = chrono::Utc::now().timestamp();
                        let mint = |n: usize| sign(&key, &json!({"iss": i, "aud": "zorvek", "sub": "00u1",
                            "email": "ada@acme.example", "groups": ["zv-ops"], "exp": now + 600, "n": n}));
                        if body.contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Adevice_code") {
                            if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                                return (axum::http::StatusCode::BAD_REQUEST, axum::Json(json!({"error": "authorization_pending"}))).into_response();
                            }
                            return axum::Json(json!({"access_token": mint(0), "refresh_token": "rt-1", "expires_in": 600, "token_type": "Bearer"})).into_response();
                        }
                        if body.contains("grant_type=refresh_token") && body.contains("refresh_token=rt-") {
                            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                            return axum::Json(json!({"access_token": mint(n), "refresh_token": format!("rt-{}", n + 1), "expires_in": 600})).into_response();
                        }
                        (axum::http::StatusCode::BAD_REQUEST, axum::Json(json!({"error": "invalid_grant"}))).into_response()
                    }
                }
            };
            let app = axum::Router::new()
                .route("/.well-known/openid-configuration", axum::routing::get(discovery))
                .route("/jwks", axum::routing::get(move || {
                    let jwk = jwk.clone();
                    async move { axum::Json(json!({ "keys": [jwk] })) }
                }))
                .route("/device", axum::routing::post(device))
                .route("/token", axum::routing::post(token));
            axum::serve(listener, app).await.unwrap();
        });
    });
    (receiver.recv().unwrap(), refreshed)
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

fn cli(a: &str, file: &std::path::Path, args: &[&str]) -> std::process::Output {
    Command::new(CLI)
        .args(["remote", "--server", &format!("http://{a}"), "--json"])
        .args(args)
        .env("CDP_LOGIN_FILE", file)
        .env_remove("CDP_API_KEY")
        .env_remove("CDP_API_KEY_FILE")
        .output()
        .unwrap()
}

#[test]
#[allow(clippy::too_many_lines)] // one story: sign in, use, renew, sign out
fn a_person_signs_in_to_the_command_line_and_stays_signed_in() {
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
    let schema = format!("cdp_it_login_{id}");
    let admin = format!("adm-{id}-l");
    let (issuer, refreshed) = provider();
    let (mut server, a) = serve(&url, &schema, &admin);
    let (s, r) = call(
        &a,
        &admin,
        "POST",
        "/v1/accounts",
        Some(&json!({"id": "acme", "name": "Acme"}).to_string()),
    );
    assert_eq!(s, 201, "{r}");
    let identity = json!({"issuer": issuer, "audience": "zorvek", "roles_claim": "groups",
        "role_map": [{"value": "zv-ops", "role": "operator"}], "client_id": "zorvek-cli"});
    let (s, r) = call(
        &a,
        &admin,
        "PUT",
        "/v1/accounts/acme/identity",
        Some(&identity.to_string()),
    );
    assert_eq!(s, 200, "{r}");
    let dir = std::env::temp_dir().join(format!("cdp-login-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    let file = dir.join("login.json");

    let out = cli(&a, &file, &["login", "--client", "acme"]);
    let told = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        out.status.success(),
        "{told}{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(
        told.contains("WDJB-MJHT") && told.contains("/activate?user_code=WDJB-MJHT"),
        "{told}"
    );
    let said: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        (said["status"].as_str(), said["renewable"].as_bool()),
        (Some("signed_in"), Some(true))
    );
    assert!(
        !out.stdout.windows(3).any(|w| w == b"eyJ"),
        "the token is not printed"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    let me = cli(&a, &file, &["whoami"]);
    assert!(
        me.status.success(),
        "{}",
        String::from_utf8_lossy(&me.stderr)
    );
    let me: Value = serde_json::from_slice(&me.stdout).unwrap();
    assert_eq!(
        (me["subject"].as_str(), me["role"].as_str()),
        (Some("acme:ada@acme.example"), Some("operator"))
    );

    // Expired: renewed with the refresh token, and the new one is kept.
    let mut saved: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    saved["expires_at"] = json!(1);
    std::fs::write(&file, saved.to_string()).unwrap();
    let again = cli(&a, &file, &["whoami"]);
    assert!(
        again.status.success(),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    assert_eq!(refreshed.load(Ordering::SeqCst), 1);
    let renewed: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    assert_eq!(renewed["refresh_token"], "rt-2");
    assert!(renewed["expires_at"].as_u64().unwrap() > 1_000_000);

    // Signed out: nothing kept, and a command asks for a key or a sign-in.
    let gone = cli(&a, &file, &["logout"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&gone.stdout).unwrap()["status"],
        "signed_out"
    );
    assert!(!file.exists());
    let refused = cli(&a, &file, &["whoami"]);
    assert!(!refused.status.success());
    let why = String::from_utf8_lossy(&refused.stdout).into_owned()
        + &String::from_utf8_lossy(&refused.stderr);
    assert!(why.contains("remote login"), "{why}");

    let _ = server.kill();
    let _ = std::fs::remove_dir_all(&dir);
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
