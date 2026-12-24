//! A customer's secrets in a real `OpenBao` (E35-1, E36-3): the API writes through a token that
//! cannot read, a pipeline reads through a different token, and a value is never returned.
//! Needs `CDP_IT_OPENBAO_URL` (the compose `it` profile runs `OpenBao` in dev mode, root token `root`).
#![cfg(feature = "it")]
use connectors::secrets::VaultSecretProvider;
use platform_core::{SecretProvider, SecretReference, SecretValue};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");
const VALUE: &str = "mysql://etl:Zx9-not-a-real-secret@db.internal:3306/orders";

fn bao(vault: &str, token: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let r = ureq::request(method, &format!("{vault}/v1/{path}")).set("X-Vault-Token", token);
    let result = match body {
        Some(b) => r.send_string(&b.to_string()),
        None => r.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{path}: {e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

fn serve(url: &str, schema: &str, vault: Option<(&str, &str)>) -> (Child, String) {
    let mut command = Command::new(CLI);
    command
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env_remove("VAULT_ADDR")
        .env_remove("CDP_SECRETS_WRITE_TOKEN")
        .stderr(Stdio::piped());
    if let Some((addr, token)) = vault {
        command
            .env("VAULT_ADDR", addr)
            .env("CDP_SECRETS_WRITE_TOKEN", token);
    }
    let mut child = command.spawn().unwrap();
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

fn call(a: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, String) {
    let r =
        ureq::request(method, &format!("http://{a}{path}")).set("Authorization", "Bearer t0ken");
    let result = match body {
        Some(b) => r.send_string(&b.to_string()),
        None => r.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    (
        response.status(),
        response.into_string().unwrap_or_default(),
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one story: provision, write, list, read back by a pipeline, delete
fn secrets_are_written_by_the_api_and_read_only_by_a_pipeline() {
    let (Some(vault), Some(url)) = (
        std::env::var("CDP_IT_OPENBAO_URL")
            .ok()
            .filter(|u| !u.is_empty()),
        std::env::var("CDP_IT_PG_URL")
            .ok()
            .filter(|u| !u.is_empty()),
    ) else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_OPENBAO_URL and CDP_IT_PG_URL are required"
        );
        return;
    };
    let root = "root";
    // Provision: a KV v2 mount, a write-only policy for the API and a read-only one for workers.
    let _ = bao(
        &vault,
        root,
        "POST",
        "sys/mounts/cdp",
        Some(&json!({"type": "kv", "options": {"version": "2"}})),
    );
    let policies = [
        (
            "cdp-api",
            r#"path "cdp/data/*" { capabilities = ["create", "update"] }
path "cdp/metadata/*" { capabilities = ["read", "list", "delete"] }"#,
        ),
        (
            "cdp-read",
            r#"path "cdp/data/*" { capabilities = ["read"] }"#,
        ),
    ];
    for (name, policy) in policies {
        let (status, body) = bao(
            &vault,
            root,
            "PUT",
            &format!("sys/policies/acl/{name}"),
            Some(&json!({"policy": policy})),
        );
        assert!(status == 200 || status == 204, "{name}: {status} {body}");
    }
    let token = |policy: &str| {
        let (status, body) = bao(
            &vault,
            root,
            "POST",
            "auth/token/create",
            Some(&json!({"policies": [policy], "ttl": "1h"})),
        );
        assert_eq!(status, 200, "{body}");
        body["auth"]["client_token"].as_str().unwrap().to_owned()
    };
    let (write_token, read_token) = (token("cdp-api"), token("cdp-read"));

    let schema = format!("cdp_it_secrets_{}", std::process::id());
    let (mut server, a) = serve(&url, &schema, Some((&vault, &write_token)));

    // Write: the answer holds the reference, never the value.
    let (status, text) = call(
        &a,
        "PUT",
        "/v1/secrets/orders-db?workspace=acme",
        Some(&json!({"fields": {"url": VALUE, "note": "primary"}})),
    );
    assert_eq!(status, 200, "{text}");
    assert!(!text.contains("Zx9-not-a-real-secret"), "{text}");
    let answer: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(answer["version"], 1, "{text}");
    assert_eq!(
        answer["references"]["url"], "secret://vault/cdp/acme/orders-db#url",
        "{text}"
    );
    // A second write is a new version.
    let (status, text) = call(
        &a,
        "PUT",
        "/v1/secrets/orders-db?workspace=acme",
        Some(&json!({"fields": {"url": VALUE}})),
    );
    assert_eq!(status, 200, "{text}");
    assert!(text.contains(r#""version":2"#), "{text}");
    // Another customer's secret of the same name is separate.
    assert_eq!(
        call(
            &a,
            "PUT",
            "/v1/secrets/orders-db?workspace=other",
            Some(&json!({"value": "different"}))
        )
        .0,
        200
    );

    // List: names and versions only.
    let (status, text) = call(&a, "GET", "/v1/secrets?workspace=acme", None);
    assert_eq!(status, 200, "{text}");
    assert!(
        text.contains("orders-db") && text.contains(r#""version":2"#),
        "{text}"
    );
    assert!(
        !text.contains("Zx9-not-a-real-secret") && !text.contains("different"),
        "{text}"
    );

    // A pipeline reads it with the read token; the API's write token cannot read it back.
    let provider = VaultSecretProvider::new(
        &vault,
        SecretValue::resolved(read_token.clone()),
        None,
        None,
    )
    .unwrap();
    let reference = |key: &str| SecretReference {
        provider: "vault".into(),
        key: key.into(),
    };
    let value = provider
        .resolve(&reference("cdp/acme/orders-db#url"))
        .unwrap();
    assert_eq!(value.expose_for_connector(), VALUE);
    assert_eq!(
        provider
            .resolve(&reference("cdp/other/orders-db#value"))
            .unwrap()
            .expose_for_connector(),
        "different"
    );
    let (status, _) = bao(&vault, &write_token, "GET", "cdp/data/acme/orders-db", None);
    assert_eq!(status, 403, "the write token must not read a value");
    let (status, _) = bao(
        &vault,
        &read_token,
        "POST",
        "cdp/data/acme/new",
        Some(&json!({"data": {"a": "b"}})),
    );
    assert_eq!(status, 403, "the read token must not write");

    // Bad input is refused without reaching the store.
    assert_eq!(
        call(
            &a,
            "PUT",
            "/v1/secrets/Bad_Name?workspace=acme",
            Some(&json!({"value": "x"}))
        )
        .0,
        422
    );
    assert_eq!(
        call(
            &a,
            "PUT",
            "/v1/secrets/ok?workspace=acme",
            Some(&json!({"value": 5}))
        )
        .0,
        422
    );
    assert_eq!(
        call(&a, "PUT", "/v1/secrets/ok?workspace=acme", Some(&json!({}))).0,
        422
    );

    // Delete removes every version; the list no longer shows it.
    assert_eq!(
        call(&a, "DELETE", "/v1/secrets/orders-db?workspace=acme", None).0,
        200
    );
    let (_, text) = call(&a, "GET", "/v1/secrets?workspace=acme", None);
    assert!(!text.contains("orders-db"), "{text}");
    // A provider caches what it read (one per run); a fresh one, as the next run has, sees the delete.
    let fresh =
        VaultSecretProvider::new(&vault, SecretValue::resolved(read_token), None, None).unwrap();
    assert!(fresh.resolve(&reference("cdp/acme/orders-db#url")).is_err());
    // Every change is audited, without values.
    let (_, audit) = call(&a, "GET", "/v1/audit?limit=200", None);
    assert!(
        audit.contains("secret.put") && audit.contains("secret.delete"),
        "{audit}"
    );
    assert!(!audit.contains("Zx9-not-a-real-secret"), "{audit}");
    let _ = server.kill();
    let _ = server.wait();

    // Without a store configured the routes say so.
    let (mut bare, b) = serve(&url, &schema, None);
    assert_eq!(call(&b, "GET", "/v1/secrets", None).0, 501);
    assert_eq!(
        call(&b, "PUT", "/v1/secrets/x", Some(&json!({"value": "y"}))).0,
        501
    );
    let _ = bare.kill();
    let _ = bare.wait();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
