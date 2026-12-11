//! The console's browser sign-in (authorization code with PKCE): the server
//! tells the page where to send the browser and trades the code for a token
//! at a local identity provider, which checks what a real one would check.
use axum::body::Body;
use axum::http::{Request, StatusCode};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use pipeline_cli::api::{ApiOptions, router};
use pipeline_cli::auth::{LoginClient, Oidc, OidcConfig};
use pipeline_cli::control_plane::ControlDb;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

const CLIENT: &str = "cdp-console";
const SECRET: &str = "s3cret-for-the-test";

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

/// What the provider remembers from the authorization request.
#[derive(Clone, Default)]
struct Grants {
    /// code -> (PKCE challenge, redirect URI)
    issued: Arc<Mutex<Vec<(String, String, String)>>>,
}

fn provider(grants: Grants) -> String {
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let jwk = json!({ "kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "k1",
        "x": b64url(pair.public_key().as_ref()) });
    let pkcs8 = pkcs8.as_ref().to_vec();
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
            let discovery = issuer.clone();
            let token_issuer = issuer.clone();
            let app = axum::Router::new()
                .route(
                    "/.well-known/openid-configuration",
                    axum::routing::get(move || {
                        let i = discovery.clone();
                        async move {
                            axum::Json(json!({
                                "issuer": i,
                                "jwks_uri": format!("{i}/jwks"),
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
                )
                .route(
                    "/token",
                    axum::routing::post(move |body: axum::body::Bytes| {
                        let grants = grants.clone();
                        let pkcs8 = pkcs8.clone();
                        let issuer = token_issuer.clone();
                        async move {
                            let form: Vec<(String, String)> =
                                url::form_urlencoded::parse(&body).into_owned().collect();
                            let field = |name: &str| {
                                form.iter()
                                    .find(|(k, _)| k == name)
                                    .map(|(_, v)| v.clone())
                                    .unwrap_or_default()
                            };
                            let known = grants.issued.lock().unwrap().clone();
                            let grant = known.iter().find(|(code, ..)| *code == field("code"));
                            let proof = b64url(&Sha256::digest(field("code_verifier").as_bytes()));
                            let valid = field("grant_type") == "authorization_code"
                                && field("client_id") == CLIENT
                                && field("client_secret") == SECRET
                                && grant.is_some_and(|(_, challenge, redirect)| {
                                    *challenge == proof && *redirect == field("redirect_uri")
                                });
                            if !valid {
                                return (
                                    StatusCode::BAD_REQUEST,
                                    axum::Json(json!({ "error": "invalid_grant" })),
                                );
                            }
                            let mut header = Header::new(Algorithm::EdDSA);
                            header.kid = Some("k1".into());
                            let claims = json!({
                                "iss": issuer, "aud": "cdp", "sub": "ada",
                                "exp": chrono::Utc::now().timestamp() + 300,
                                "roles": ["operator"],
                            });
                            let token = jsonwebtoken::encode(
                                &header,
                                &claims,
                                &EncodingKey::from_ed_der(&pkcs8),
                            )
                            .unwrap();
                            (
                                StatusCode::OK,
                                axum::Json(json!({ "access_token": token, "expires_in": 300 })),
                            )
                        }
                    }),
                );
            axum::serve(listener, app).await.unwrap();
        });
    });
    receiver.recv().unwrap()
}

fn app(issuer: &str, login: Option<LoginClient>) -> axum::Router {
    let config = OidcConfig {
        issuer: issuer.to_owned(),
        audience: "cdp".into(),
        roles_claim: "roles".into(),
        role_map: Vec::new(),
    };
    let oidc = std::thread::spawn(move || {
        let oidc = Oidc::discover(config).unwrap();
        match login {
            Some(login) => oidc.with_login(login).unwrap(),
            None => oidc,
        }
    })
    .join()
    .unwrap();
    router(&ApiOptions {
        // Nothing here touches the database.
        db: ControlDb {
            url: "postgres://nobody@127.0.0.1:1/none".into(),
            schema: "unused".into(),
        },
        token: None,
        metrics_token: None,
        oidc: Some(Arc::new(oidc)),
    })
}

async fn call(
    app: &axum::Router,
    method: &str,
    path: &str,
    body: Option<Value>,
    bearer: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(token) = bearer {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let body = match body {
        Some(b) => {
            request = request.header("content-type", "application/json");
            Body::from(b.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_browser_signs_in_with_a_code_and_the_token_works() {
    let grants = Grants::default();
    let issuer = provider(grants.clone());
    let app = app(
        &issuer,
        Some(LoginClient {
            client_id: CLIENT.into(),
            client_secret: Some(SECRET.into()),
            scope: "openid profile".into(),
        }),
    );

    // The page asks where to send the browser.
    let (status, info) = call(&app, "GET", "/console/oidc", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(info["enabled"], true);
    assert_eq!(info["client_id"], CLIENT);
    assert_eq!(
        info["authorization_endpoint"],
        format!("{issuer}/authorize")
    );
    assert!(
        info.get("client_secret").is_none(),
        "the secret never reaches the page"
    );

    // The browser authorises: the provider remembers the PKCE challenge.
    let verifier = "v".repeat(48);
    let challenge = b64url(&Sha256::digest(verifier.as_bytes()));
    let redirect = "http://127.0.0.1:8080/console";
    grants
        .issued
        .lock()
        .unwrap()
        .push(("the-code".into(), challenge, redirect.into()));

    let exchange = |code: &str, verifier: &str, redirect: &str| json!({ "code": code, "code_verifier": verifier, "redirect_uri": redirect });
    // Wrong verifier, wrong code and a foreign redirect are all refused.
    for body in [
        exchange("the-code", &"x".repeat(48), redirect),
        exchange("other", &verifier, redirect),
    ] {
        let (status, refused) = call(&app, "POST", "/console/oidc/token", Some(body), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{refused}");
    }
    let (status, _) = call(
        &app,
        "POST",
        "/console/oidc/token",
        Some(exchange(
            "the-code",
            &verifier,
            "https://evil.example/steal",
        )),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "the redirect must end in /console"
    );

    // The right code trades for a token that the API accepts.
    let (status, token) = call(
        &app,
        "POST",
        "/console/oidc/token",
        Some(exchange("the-code", &verifier, redirect)),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{token}");
    let access = token["access_token"].as_str().unwrap();
    let (status, me) = call(&app, "GET", "/v1/me", None, Some(access)).await;
    assert_eq!(status, StatusCode::OK, "{me}");
    assert_eq!(me["subject"], "ada");
    assert_eq!(me["role"], "operator");
    // Without it the API still refuses.
    let (status, _) = call(&app, "GET", "/v1/me", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_client_id_the_console_offers_only_a_pasted_token() {
    let issuer = provider(Grants::default());
    let app = app(&issuer, None);
    let (status, info) = call(&app, "GET", "/console/oidc", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(info["enabled"], false);
    let (status, _) = call(
        &app,
        "POST",
        "/console/oidc/token",
        Some(json!({ "code": "c", "code_verifier": "v", "redirect_uri": "http://x/console" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
