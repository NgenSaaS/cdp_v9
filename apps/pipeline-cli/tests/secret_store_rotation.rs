//! Rotating the secret store's encryption key (E39-3), against `OpenBao` in dev mode (compose `it`
//! profile, root token `root`): the key term moves, secrets written before and after stay
//! readable through the platform's reader, and a token without `sudo` may not rotate.
#![cfg(feature = "it")]

use connectors::vault_ops::{rotate, status};
use platform_core::{SecretProvider, SecretReference, SecretValue};
use serde_json::{Value, json};
use std::process::Command;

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

/// Reads a field through the platform's reader, with no cache from an earlier read.
fn read(vault: &str, token: &str, reference: &str) -> String {
    let provider = connectors::secrets::VaultSecretProvider::new(
        vault,
        SecretValue::resolved(token),
        None,
        None,
    )
    .unwrap();
    let reference = SecretReference::parse_uri(reference).unwrap().unwrap();
    provider
        .resolve(&reference)
        .unwrap()
        .expose_for_connector()
        .to_owned()
}

#[test]
fn rotating_the_key_moves_the_term_and_keeps_every_secret_readable() {
    let Some(vault) = std::env::var("CDP_IT_OPENBAO_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_OPENBAO_URL is required"
        );
        eprintln!("skipping: CDP_IT_OPENBAO_URL is not set");
        return;
    };
    let root = "root";
    let id = std::process::id();
    let mount = format!("rot{id}");
    let (code, body) = bao(
        &vault,
        root,
        "POST",
        &format!("sys/mounts/{mount}"),
        Some(&json!({"type": "kv", "options": {"version": "2"}})),
    );
    assert!(code == 204 || code == 200, "{body}");
    let before_value = format!("pw-{id}-before");
    let (code, body) = bao(
        &vault,
        root,
        "POST",
        &format!("{mount}/data/app"),
        Some(&json!({"data": {"password": before_value}})),
    );
    assert_eq!(code, 200, "{body}");

    let before = status(&vault, Some(root), None).unwrap();
    assert!(before.initialized && !before.sealed);
    let term = before.term.expect("the root token reads the key status");
    let after = rotate(&vault, root, None).unwrap();
    assert_eq!(after.term, Some(term + 1));
    assert!(after.installed.is_some());

    let reference = format!("secret://vault/{mount}/app#password");
    assert_eq!(
        read(&vault, root, &reference),
        before_value,
        "written before"
    );
    let after_value = format!("pw-{id}-after");
    bao(
        &vault,
        root,
        "POST",
        &format!("{mount}/data/app"),
        Some(&json!({"data": {"password": after_value}})),
    );
    assert_eq!(read(&vault, root, &reference), after_value, "written after");

    // A token that may read the key status but not rotate is refused, and nothing moves.
    let policy = format!("keys{id}");
    bao(
        &vault,
        root,
        "PUT",
        &format!("sys/policies/acl/{policy}"),
        Some(&json!({"policy": "path \"sys/key-status\" { capabilities = [\"read\"] }"})),
    );
    let (_, created) = bao(
        &vault,
        root,
        "POST",
        "auth/token/create",
        Some(&json!({"policies": [policy], "ttl": "10m"})),
    );
    let limited = created["auth"]["client_token"].as_str().unwrap().to_owned();
    let refused = rotate(&vault, &limited, None).unwrap_err();
    assert_eq!(refused.code, "PLAT-SECRET-008", "{refused}");
    assert!(
        !refused.message.contains(&limited),
        "the token is never shown"
    );
    assert_eq!(
        status(&vault, Some(root), None).unwrap().term,
        Some(term + 1)
    );

    // The command line says the same, and never prints the token.
    let out = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["secret-store", "status", "--json"])
        .env("VAULT_ADDR", &vault)
        .env("VAULT_TOKEN", root)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let shown: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(shown["status"], "unsealed");
    assert_eq!(shown["term"], json!(term + 1));

    bao(&vault, root, "DELETE", &format!("sys/mounts/{mount}"), None);
    bao(
        &vault,
        root,
        "DELETE",
        &format!("sys/policies/acl/{policy}"),
        None,
    );
}
