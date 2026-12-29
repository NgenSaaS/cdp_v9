//! Customer API keys (E36-18): a key works inside its own customer's workspace with its own role,
//! and nowhere else.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env_remove("CDP_CUSTOMER_ACCOUNTS")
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
    let r = ureq::request(method, &format!("http://{a}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let result = match body {
        Some(b) => r.send_string(b),
        None => r.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

fn document(name: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '/nonexistent/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '/nonexistent/out.parquet' }} }}\n"
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one story: make, use, limit, suspend, revoke
fn a_customer_key_works_in_its_own_customer_only() {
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
    let schema = format!("cdp_it_ckeys_{}", std::process::id());
    let (mut server, a) = serve(&url, &schema);
    let admin = "t0ken";
    for id in ["acme", "globex"] {
        let (s, _) = call(
            &a,
            admin,
            "POST",
            "/v1/accounts",
            Some(&json!({"id": id, "name": id}).to_string()),
        );
        assert_eq!(s, 201, "account {id}");
    }
    // Each customer has a pipeline of its own.
    for ws in ["acme", "globex"] {
        let (s, r) = call(
            &a,
            admin,
            "POST",
            &format!("/v1/pipelines?workspace={ws}"),
            Some(&document(&format!("{ws}-orders"))),
        );
        assert!(s < 300, "{ws}: {r}");
    }

    // Admin makes keys; a bad role and an unknown customer are refused.
    let make = |customer: &str, role: &str| {
        call(
            &a,
            admin,
            "POST",
            &format!("/v1/accounts/{customer}/keys"),
            Some(&json!({"name": "ci", "role": role}).to_string()),
        )
    };
    assert_eq!(make("acme", "admin").0, 422, "admin is not a customer role");
    assert_eq!(make("nobody", "viewer").0, 422);
    let (s, viewer) = make("acme", "viewer");
    assert_eq!(s, 201, "{viewer}");
    let viewer_key = viewer["key"].as_str().unwrap().to_owned();
    assert!(viewer_key.starts_with("cdpk_"));
    let (_, engineer) = make("acme", "engineer");
    let engineer_key = engineer["key"].as_str().unwrap().to_owned();
    let engineer_id = engineer["id"].as_str().unwrap().to_owned();

    // The key is never listed, and the stored form is not the key.
    let (_, listed) = call(&a, admin, "GET", "/v1/accounts/acme/keys", None);
    assert_eq!(listed["keys"].as_array().unwrap().len(), 2);
    assert!(!listed.to_string().contains(&viewer_key));

    // With no workspace named, a key works in its own customer, not the default one.
    let (s, pipelines) = call(&a, &viewer_key, "GET", "/v1/pipelines", None);
    assert_eq!(s, 200, "{pipelines}");
    let names = pipelines.to_string();
    assert!(names.contains("acme-orders"), "{names}");
    assert!(!names.contains("globex-orders"), "{names}");
    // Naming another customer is refused.
    let (s, _) = call(
        &a,
        &viewer_key,
        "GET",
        "/v1/pipelines?workspace=globex",
        None,
    );
    assert_eq!(s, 403);
    // The role holds: a viewer cannot register, an engineer can.
    let (s, _) = call(
        &a,
        &viewer_key,
        "POST",
        "/v1/pipelines",
        Some(&document("viewer-made")),
    );
    assert_eq!(s, 403, "a viewer may not register");
    let (s, r) = call(
        &a,
        &engineer_key,
        "POST",
        "/v1/pipelines",
        Some(&document("by-key")),
    );
    assert!(s < 300, "{r}");
    let (_, acme) = call(&a, admin, "GET", "/v1/pipelines?workspace=acme", None);
    assert!(acme.to_string().contains("by-key"), "{acme}");
    let (_, default) = call(&a, admin, "GET", "/v1/pipelines", None);
    assert!(!default.to_string().contains("by-key"), "{default}");
    // Platform routes are never open to a customer key, whatever its role.
    assert_eq!(call(&a, &engineer_key, "GET", "/v1/accounts", None).0, 403);
    assert_eq!(
        call(
            &a,
            &engineer_key,
            "POST",
            "/v1/accounts/acme/keys",
            Some("{\"name\":\"x\",\"role\":\"viewer\"}")
        )
        .0,
        403
    );

    // A suspended customer's keys stop working, and work again when it resumes.
    call(&a, admin, "POST", "/v1/accounts/acme/suspend", None);
    assert_eq!(call(&a, &engineer_key, "GET", "/v1/pipelines", None).0, 401);
    call(&a, admin, "POST", "/v1/accounts/acme/resume", None);
    assert_eq!(call(&a, &engineer_key, "GET", "/v1/pipelines", None).0, 200);

    // Revoking stops one key and only that one; revoking again says so.
    let (s, _) = call(
        &a,
        admin,
        "DELETE",
        &format!("/v1/accounts/acme/keys/{engineer_id}"),
        None,
    );
    assert_eq!(s, 200);
    assert_eq!(call(&a, &engineer_key, "GET", "/v1/pipelines", None).0, 401);
    assert_eq!(call(&a, &viewer_key, "GET", "/v1/pipelines", None).0, 200);
    let (s, _) = call(
        &a,
        admin,
        "DELETE",
        &format!("/v1/accounts/acme/keys/{engineer_id}"),
        None,
    );
    assert_eq!(s, 422);

    // A key can expire: a day that is out of range is refused, and a key past its time is refused.
    let (s, _) = call(
        &a,
        admin,
        "POST",
        "/v1/accounts/acme/keys",
        Some(&json!({"name": "x", "role": "viewer", "expires_in_days": 0}).to_string()),
    );
    assert_eq!(s, 422, "zero days");
    let (s, timed) = call(
        &a,
        admin,
        "POST",
        "/v1/accounts/acme/keys",
        Some(&json!({"name": "temp", "role": "viewer", "expires_in_days": 30}).to_string()),
    );
    assert_eq!(s, 201, "{timed}");
    let timed_key = timed["key"].as_str().unwrap().to_owned();
    let timed_id = timed["id"].as_str().unwrap().to_owned();
    assert_eq!(call(&a, &timed_key, "GET", "/v1/pipelines", None).0, 200);
    let (_, listed) = call(&a, admin, "GET", "/v1/accounts/acme/keys", None);
    let row = listed["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["id"] == timed_id.as_str())
        .unwrap();
    assert!(row["expires_at"].is_string(), "{row}");
    // Expiry reminders in the activity feed (E39-5): none while the key is far from expiry,
    // a warning in its last two weeks, and a notice once it has expired.
    let key_items = |feed: &Value| -> Vec<Value> {
        feed["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| i["key"] == timed_id.as_str())
            .cloned()
            .collect()
    };
    let (_, feed) = call(&a, admin, "GET", "/v1/activity?workspace=acme", None);
    assert!(key_items(&feed).is_empty(), "30 days away: {feed}");
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.execute(&format!("UPDATE {schema}.customer_keys SET expires_at = now() + interval '3 days' + interval '1 hour' WHERE id = $1"), &[&timed_id]).unwrap();
    let (_, feed) = call(&a, admin, "GET", "/v1/activity?workspace=acme", None);
    let soon = key_items(&feed);
    assert_eq!(soon.len(), 1, "{feed}");
    assert_eq!(
        (soon[0]["kind"].as_str(), soon[0]["level"].as_str()),
        (Some("key_expiring"), Some("warning"))
    );
    assert!(
        soon[0]["text"].as_str().unwrap().contains("in 3 day(s)"),
        "{}",
        soon[0]
    );
    raw.execute(&format!("UPDATE {schema}.customer_keys SET expires_at = now() - interval '1 minute' WHERE id = $1"), &[&timed_id]).unwrap();
    let (_, feed) = call(&a, admin, "GET", "/v1/activity?workspace=acme", None);
    let gone = key_items(&feed);
    assert_eq!(gone.len(), 1, "{feed}");
    assert_eq!(gone[0]["kind"], "key_expired");
    assert_eq!(
        call(&a, &timed_key, "GET", "/v1/pipelines", None).0,
        401,
        "expired"
    );

    // The audit log names the key that acted.
    let (_, audit) = call(&a, admin, "GET", "/v1/audit?workspace=acme", None);
    assert!(audit.to_string().contains("customerkey:"), "{audit}");

    let _ = server.kill();
}
