//! A client's own secret-store token (E37-10): with `CDP_VAULT_CLIENT_TOKEN_DIR`, a worker reads
//! a client's `secret://vault/...` references with that client's token, never the platform's,
//! and a client without a token is refused. A local KV v2 store records the token of each read.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::process::Command;
use std::sync::{Arc, Mutex};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

/// A KV v2 store on this machine: answers every read with `{"path": <csv>}` and records the token.
fn store(csv: String, seen: Arc<Mutex<Vec<(String, String)>>>) -> String {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            sender
                .send(format!("http://{}", listener.local_addr().unwrap()))
                .unwrap();
            let app = axum::Router::new().fallback(
                move |headers: axum::http::HeaderMap, uri: axum::http::Uri| {
                    let (csv, seen) = (csv.clone(), seen.clone());
                    async move {
                        let token = headers
                            .get("X-Vault-Token")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_owned();
                        seen.lock().unwrap().push((uri.path().to_owned(), token));
                        axum::Json(json!({ "data": { "data": { "path": csv } } }))
                    }
                },
            );
            axum::serve(listener, app).await.unwrap();
        });
    });
    receiver.recv().unwrap()
}

#[test]
#[allow(clippy::too_many_lines)] // one story: two clients, one token
fn a_clients_secrets_are_read_with_its_own_token() {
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
    let schema = format!("cdp_it_ctok_{id}");
    let dir = std::env::temp_dir().join(format!("cdp-ctok-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    let tokens = dir.join("tokens");
    std::fs::create_dir_all(&tokens).unwrap();
    let csv = dir.join("in.csv");
    std::fs::write(&csv, "id,amount\n1,10\n2,20\n").unwrap();
    // Made at run time: no fixed credential-like value in the source.
    let (platform_token, acme_token) = (format!("plat-{id}-t"), format!("acme-{id}-t"));
    std::fs::write(tokens.join("acme.token"), format!("{acme_token}\n")).unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let vault = store(csv.display().to_string(), seen.clone());

    let mut control = control::Control::connect(&url, &schema).unwrap();
    for client in ["acme", "globex"] {
        control.create_account(client, client, "test").unwrap();
        let yaml = format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: orders }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: 'secret://vault/cdp/{client}/paths#path' }} }}\n  sink: {{ connector: csv, config: {{ path: '{}' }} }}\n",
            dir.join(format!("{client}.out.csv")).display()
        );
        let pipeline = pipeline_cli::validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
        control
            .register_in(client, &pipeline, &yaml, chrono::Utc::now(), None)
            .unwrap();
        control
            .trigger(&control::pipeline_key(client, "orders"), chrono::Utc::now())
            .unwrap();
    }
    let worker = Command::new(CLI)
        .args(["worker", "--once"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env("VAULT_ADDR", &vault)
        .env("VAULT_TOKEN", &platform_token)
        .env("CDP_VAULT_CLIENT_TOKEN_DIR", &tokens)
        .env_remove("CDP_CUSTOMER_ACCOUNTS")
        .output()
        .unwrap();
    let logs = String::from_utf8_lossy(&worker.stderr).into_owned();

    // acme's run read its secret with acme's token, and wrote its output.
    let mut jobs = |client: &str| control.jobs_in(client, None, 10).unwrap();
    let acme = jobs("acme");
    assert_eq!(acme[0].state, "succeeded", "{:?} {logs}", acme[0].error);
    assert!(dir.join("acme.out.csv").exists());
    let reads = seen.lock().unwrap().clone();
    assert!(
        reads
            .iter()
            .any(|(path, token)| path.contains("/acme/") && *token == acme_token),
        "{reads:?}"
    );
    assert!(
        reads.iter().all(|(_, token)| *token != platform_token),
        "the platform's token is never used for a client: {reads:?}"
    );
    // globex has no token of its own: refused, and the store was never asked.
    let globex = jobs("globex");
    assert_ne!(globex[0].state, "succeeded");
    let error = globex[0].error.clone().unwrap_or_default();
    assert!(error.contains("PLAT-SECRET-021"), "{error}");
    assert!(
        reads.iter().all(|(path, _)| !path.contains("/globex/")),
        "{reads:?}"
    );

    // The policy for a client's token reads its own path only.
    let policy = Command::new(CLI)
        .args(["secret-policy", "--workspace", "acme", "--mount", "cdp"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&policy.stdout);
    assert!(text.contains("path \"cdp/data/acme/*\""), "{text}");
    assert!(
        text.contains("[\"read\"]") && !text.contains("globex"),
        "{text}"
    );
    let refused = Command::new(CLI)
        .args(["secret-policy", "--workspace", "../x"])
        .output()
        .unwrap();
    assert!(!refused.status.success());

    drop(control);
    let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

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

/// The same against a live `OpenBao` (compose `it` profile, dev mode, root token `root`): the
/// policy `secret-policy` prints lets a client's token read its own secrets, the store itself
/// refuses that token another client's, and a worker run reads with it.
#[test]
#[allow(clippy::too_many_lines)] // one story: provision, refuse, run
fn openbao_refuses_a_clients_token_another_clients_secret() {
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
    let id = std::process::id();
    let root = "root";
    let (acme, globex) = (format!("acme{id}"), format!("globex{id}"));
    let dir = std::env::temp_dir().join(format!("cdp-ctok-bao-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    let tokens = dir.join("tokens");
    std::fs::create_dir_all(&tokens).unwrap();
    let csv = dir.join("in.csv");
    std::fs::write(&csv, "id,amount\n1,10\n").unwrap();
    let _ = bao(
        &vault,
        root,
        "POST",
        "sys/mounts/cdp",
        Some(&json!({"type": "kv", "options": {"version": "2"}})),
    );
    for client in [&acme, &globex] {
        let (status, body) = bao(
            &vault,
            root,
            "POST",
            &format!("cdp/data/{client}/paths"),
            Some(&json!({"data": {"path": csv.display().to_string()}})),
        );
        assert_eq!(status, 200, "{body}");
    }
    let policy = Command::new(CLI)
        .args(["secret-policy", "--workspace", &acme, "--mount", "cdp"])
        .output()
        .unwrap();
    let (status, body) = bao(
        &vault,
        root,
        "PUT",
        &format!("sys/policies/acl/cdp-client-{acme}"),
        Some(&json!({"policy": String::from_utf8_lossy(&policy.stdout)})),
    );
    assert!(status == 200 || status == 204, "{status} {body}");
    let (status, body) = bao(
        &vault,
        root,
        "POST",
        "auth/token/create",
        Some(
            &json!({"policies": [format!("cdp-client-{acme}")], "ttl": "1h", "no_default_policy": true}),
        ),
    );
    assert_eq!(status, 200, "{body}");
    let token = body["auth"]["client_token"].as_str().unwrap().to_owned();
    std::fs::write(tokens.join(format!("{acme}.token")), &token).unwrap();

    // The store itself: acme's token reads acme's secret and not globex's.
    assert_eq!(
        bao(
            &vault,
            &token,
            "GET",
            &format!("cdp/data/{acme}/paths"),
            None
        )
        .0,
        200
    );
    assert_eq!(
        bao(
            &vault,
            &token,
            "GET",
            &format!("cdp/data/{globex}/paths"),
            None
        )
        .0,
        403,
        "the store refuses another client's secret"
    );

    // A worker run of acme reads through the store with that token.
    let schema = format!("cdp_it_ctokb_{id}");
    let mut control = control::Control::connect(&url, &schema).unwrap();
    control.create_account(&acme, &acme, "test").unwrap();
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: orders }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: 'secret://vault/cdp/{acme}/paths#path' }} }}\n  sink: {{ connector: csv, config: {{ path: '{}' }} }}\n",
        dir.join("acme.out.csv").display()
    );
    let pipeline = pipeline_cli::validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
    control
        .register_in(&acme, &pipeline, &yaml, chrono::Utc::now(), None)
        .unwrap();
    control
        .trigger(&control::pipeline_key(&acme, "orders"), chrono::Utc::now())
        .unwrap();
    let worker = Command::new(CLI)
        .args(["worker", "--once"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env("VAULT_ADDR", &vault)
        .env("VAULT_TOKEN", "not-a-token-the-store-knows")
        .env("CDP_VAULT_CLIENT_TOKEN_DIR", &tokens)
        .env_remove("CDP_CUSTOMER_ACCOUNTS")
        .output()
        .unwrap();
    let jobs = control.jobs_in(&acme, None, 10).unwrap();
    assert_eq!(
        jobs[0].state,
        "succeeded",
        "{:?} {}",
        jobs[0].error,
        String::from_utf8_lossy(&worker.stderr)
    );
    assert!(dir.join("acme.out.csv").exists());

    drop(control);
    let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
