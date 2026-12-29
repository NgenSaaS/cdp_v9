//! SCIM 2.0 provisioning of a client's people (E39-6): the client's provider creates,
//! deactivates and removes people and groups; with SCIM on, only provisioned, active people
//! sign in, and their SCIM groups give their role.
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

fn role(a: &str, person: &str) -> (u16, Value) {
    call(a, person, "GET", "/v1/me", None)
}

#[test]
#[allow(clippy::too_many_lines)] // one story: on, provision, groups, deactivate, remove, off
fn a_clients_directory_decides_who_signs_in() {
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
    let schema = format!("cdp_it_scim_{id}");
    let admin = format!("adm-{id}-s");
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
    let identity = json!({
        "issuer": issuer, "audience": "zorvek", "roles_claim": "groups",
        "role_map": [{"value": "zv-ops", "role": "operator"}, {"value": "zv-eng", "role": "engineer"}],
    });
    let (s, r) = call(
        &a,
        &admin,
        "PUT",
        "/v1/accounts/acme/identity",
        Some(&identity.to_string()),
    );
    assert_eq!(s, 200, "{r}");
    let now = chrono::Utc::now().timestamp();
    let ada = token(
        &key,
        &json!({"iss": issuer, "aud": "zorvek", "sub": "00u1",
        "email": "ada@acme.example", "groups": ["zv-ops"], "exp": now + 600}),
    );
    assert_eq!(
        role(&a, &ada).1["role"],
        "operator",
        "before SCIM, the token decides"
    );

    // SCIM on: a token for acme's directory, shown once.
    let (s, made) = call(&a, &admin, "POST", "/v1/accounts/acme/scim", None);
    assert_eq!(s, 201, "{made}");
    let scim = made["token"].as_str().unwrap().to_owned();
    let (_, other) = call(&a, &admin, "POST", "/v1/accounts/globex/scim", None);
    let globex = other["token"].as_str().unwrap().to_owned();
    let (_, status) = call(&a, &admin, "GET", "/v1/accounts/acme/scim", None);
    assert_eq!(
        (status["enabled"].as_bool(), status["people"].as_i64()),
        (Some(true), Some(0))
    );
    let (s, refused) = role(&a, &ada);
    assert_eq!(s, 401, "not provisioned yet: {refused}");

    let base = "/scim/v2/acme";
    assert_eq!(
        call(&a, &globex, "GET", &format!("{base}/Users"), None).0,
        401,
        "another client's token"
    );
    assert_eq!(
        call(&a, &admin, "GET", &format!("{base}/Users"), None).0,
        401,
        "not a SCIM token"
    );
    let config = ureq::get(&format!("http://{a}{base}/ServiceProviderConfig"))
        .set("Authorization", &format!("Bearer {scim}"))
        .call()
        .unwrap();
    assert_eq!(config.header("content-type"), Some("application/scim+json"));

    // The provider adds Ada; she signs in with her token's role (she is in no SCIM group).
    let user = json!({"schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
        "userName": "ada@acme.example", "name": {"givenName": "Ada", "familyName": "Lovelace"},
        "emails": [{"value": "ada@acme.example", "primary": true}], "active": true, "externalId": "00u1"});
    let (s, created) = call(
        &a,
        &scim,
        "POST",
        &format!("{base}/Users"),
        Some(&user.to_string()),
    );
    assert_eq!(s, 201, "{created}");
    assert_eq!(created["displayName"], "Ada Lovelace");
    let ada_id = created["id"].as_str().unwrap().to_owned();
    let (s, twice) = call(
        &a,
        &scim,
        "POST",
        &format!("{base}/Users"),
        Some(&user.to_string()),
    );
    assert_eq!((s, twice["scimType"].as_str()), (409, Some("uniqueness")));
    let (_, found) = call(
        &a,
        &scim,
        "GET",
        &format!("{base}/Users?filter=userName%20eq%20%22ADA%40acme.example%22"),
        None,
    );
    assert_eq!(found["totalResults"], 1, "{found}");
    let (s, bad) = call(
        &a,
        &scim,
        "GET",
        &format!("{base}/Users?filter=userName%20sw%20%22a%22"),
        None,
    );
    assert_eq!((s, bad["scimType"].as_str()), (400, Some("invalidFilter")));
    assert_eq!(role(&a, &ada).1["role"], "operator");
    assert_eq!(
        call(
            &a,
            &scim,
            "GET",
            &format!("/scim/v2/globex/Users/{ada_id}"),
            None
        )
        .0,
        401
    );

    // A SCIM group mapped to engineer gives her engineer; removing her falls back to the token.
    let group = json!({"schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"],
        "displayName": "zv-eng", "members": [{"value": ada_id}]});
    let (s, eng) = call(
        &a,
        &scim,
        "POST",
        &format!("{base}/Groups"),
        Some(&group.to_string()),
    );
    assert_eq!(s, 201, "{eng}");
    let eng_id = eng["id"].as_str().unwrap().to_owned();
    assert_eq!(role(&a, &ada).1["role"], "engineer");
    let remove = json!({"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "remove", "path": format!("members[value eq \"{ada_id}\"]")}]});
    let (s, patched) = call(
        &a,
        &scim,
        "PATCH",
        &format!("{base}/Groups/{eng_id}"),
        Some(&remove.to_string()),
    );
    assert_eq!(s, 200, "{patched}");
    assert_eq!(patched["members"].as_array().unwrap().len(), 0);
    assert_eq!(role(&a, &ada).1["role"], "operator");
    // A group that maps to no role, and no other: refused.
    let other = json!({"schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"],
        "displayName": "zv-finance", "members": [{"value": ada_id}]});
    assert_eq!(
        call(
            &a,
            &scim,
            "POST",
            &format!("{base}/Groups"),
            Some(&other.to_string())
        )
        .0,
        201
    );
    assert_eq!(role(&a, &ada).0, 403);
    let add = json!({"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "add", "path": "members", "value": [{"value": ada_id}]}]});
    assert_eq!(
        call(
            &a,
            &scim,
            "PATCH",
            &format!("{base}/Groups/{eng_id}"),
            Some(&add.to_string())
        )
        .0,
        200
    );
    assert_eq!(role(&a, &ada).1["role"], "engineer");

    // Deactivated (as Entra sends it: a text value) she is refused; reactivated, back.
    let off = json!({"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "Replace", "path": "active", "value": "False"}]});
    let (s, inactive) = call(
        &a,
        &scim,
        "PATCH",
        &format!("{base}/Users/{ada_id}"),
        Some(&off.to_string()),
    );
    assert_eq!((s, inactive["active"].as_bool()), (200, Some(false)));
    let (s, why) = role(&a, &ada);
    assert_eq!(s, 401, "{why}");
    let on = json!({"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
        "Operations": [{"op": "replace", "value": {"active": true}}]});
    assert_eq!(
        call(
            &a,
            &scim,
            "PATCH",
            &format!("{base}/Users/{ada_id}"),
            Some(&on.to_string())
        )
        .0,
        200
    );
    assert_eq!(role(&a, &ada).0, 200);

    // Removed, she is refused, and her memberships go with her.
    assert_eq!(
        call(&a, &scim, "DELETE", &format!("{base}/Users/{ada_id}"), None).0,
        204
    );
    assert_eq!(role(&a, &ada).0, 401);
    let (_, eng_after) = call(&a, &scim, "GET", &format!("{base}/Groups/{eng_id}"), None);
    assert_eq!(eng_after["members"].as_array().unwrap().len(), 0);
    assert_eq!(
        call(&a, &scim, "GET", &format!("{base}/Users/{ada_id}"), None).0,
        404
    );

    // The changes are audited under the client's SCIM identity.
    let (_, audit) = call(
        &a,
        &admin,
        "GET",
        "/v1/audit?workspace=acme&actor=scim:acme",
        None,
    );
    let actions: Vec<&str> = audit
        .as_array()
        .map(|e| e.iter().filter_map(|x| x["action"].as_str()).collect())
        .unwrap_or_default();
    for action in [
        "scim.user.create",
        "scim.group.create",
        "scim.group.patch",
        "scim.user.patch",
        "scim.user.delete",
    ] {
        assert!(actions.contains(&action), "{action} in {audit}");
    }

    // SCIM off: the token decides again; a replaced token stops the old one.
    let (_, again) = call(&a, &admin, "POST", "/v1/accounts/acme/scim", None);
    assert_eq!(
        call(&a, &scim, "GET", &format!("{base}/Users"), None).0,
        401,
        "replaced"
    );
    assert_eq!(
        call(
            &a,
            again["token"].as_str().unwrap(),
            "GET",
            &format!("{base}/Users"),
            None
        )
        .0,
        200
    );
    assert_eq!(
        call(&a, &admin, "DELETE", "/v1/accounts/acme/scim", None).0,
        204
    );
    assert_eq!(role(&a, &ada).1["role"], "operator");

    let _ = server.kill();
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
