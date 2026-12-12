//! Exports (E23-5): a background job builds the file, personal data stays
//! masked unless an administrator approves a clear export, and every step
//! is audited.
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

/// Returns the status, the Retry-After header and the body.
fn call(
    address: &str,
    token: &str,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> (u16, Option<String>, Value) {
    let request = ureq::request(method, &format!("http://{address}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let result = match body {
        Some(b) => request.send_string(&b.to_string()),
        None => request.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{method} {path}: {e}"),
    };
    let status = response.status();
    let retry = response.header("retry-after").map(str::to_owned);
    let text = response.into_string().unwrap();
    (
        status,
        retry,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

fn raw(address: &str, path: &str) -> (u16, String) {
    let r = ureq::get(&format!("http://{address}{path}")).set("Authorization", "Bearer t0ken");
    let response = match r.call() {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("GET {path}: {e}"),
    };
    (response.status(), response.into_string().unwrap())
}

#[test]
#[allow(clippy::too_many_lines, clippy::many_single_char_names)] // one story, top to bottom
fn exports_run_as_jobs_masked_by_default_and_clear_only_when_approved() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_REQUIRE_ALL requires CDP_IT_PG_URL"
        );
        return;
    };
    let schema = format!("cdp_it_exp_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&a, "t0ken", m, p, b);
    let (status, _, made) = admin(
        "POST",
        "/v1/customers/batch",
        Some(&json!({"profiles": [
            {"id": "c1", "attributes": {"email": "ada@example.test", "city": "=1+1"}},
            {"id": "c2", "attributes": {"email": "bo@example.test", "city": "Oslo, NO"}},
            {"id": "c3", "attributes": {"email": "cy@example.test", "city": "Rome"}},
        ]})),
    );
    assert_eq!(status, 200, "{made}");
    let wait = |id: i64| -> Value {
        for _ in 0..100 {
            let (_, _, e) = admin("GET", &format!("/v1/exports/{id}"), None);
            if matches!(e["status"].as_str(), Some("done" | "failed")) {
                return e;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        panic!("export {id} did not finish");
    };

    // Bad requests are refused before anything is queued.
    let ask = |b: Value| admin("POST", "/v1/exports", Some(&b));
    assert_eq!(ask(json!({"reason": "short"})).0, 422);
    assert_eq!(
        ask(json!({"reason": "a long enough reason", "columns": ["nope"]})).0,
        422
    );
    assert_eq!(
        ask(json!({"reason": "a long enough reason", "format": "xml"})).0,
        422
    );

    // A masked export runs by itself.
    let (status, _, e) = ask(json!({"reason": "monthly report", "columns": ["email", "city"]}));
    assert_eq!(status, 202, "{e}");
    assert_eq!(e["status"], "queued");
    let id = e["id"].as_i64().unwrap();
    let done = wait(id);
    assert_eq!(
        (done["status"].as_str(), done["rows"].as_i64()),
        (Some("done"), Some(3)),
        "{done}"
    );
    let (status, text) = raw(&a, &format!("/v1/exports/{id}/download"));
    assert_eq!(status, 200);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "id,email,city");
    assert_eq!(lines.len(), 4, "{text}");
    assert!(
        !text.contains("ada@example.test"),
        "personal data leaked: {text}"
    );
    assert!(
        text.contains("'=1+1"),
        "a formula must be neutralised: {text}"
    );
    assert!(text.contains("\"Oslo, NO\""), "{text}");

    // A filter narrows the file.
    let (_, _, e2) = ask(json!({
        "reason": "only Rome customers", "format": "jsonl", "columns": ["city"],
        "filter": {"field": "city", "op": "eq", "value": "Rome"}
    }));
    let id2 = e2["id"].as_i64().unwrap();
    assert_eq!(wait(id2)["rows"], 1);
    let (_, one) = raw(&a, &format!("/v1/exports/{id2}/download"));
    assert_eq!(
        serde_json::from_str::<Value>(one.trim()).unwrap(),
        json!({"id": "c3", "city": "Rome"})
    );

    // Clear personal data waits for approval and cannot be downloaded yet.
    let (_, _, p) =
        ask(json!({"reason": "migration to the CRM", "include_pii": true, "columns": ["email"]}));
    assert_eq!(p["status"], "awaiting_approval");
    let pid = p["id"].as_i64().unwrap();
    assert_eq!(raw(&a, &format!("/v1/exports/{pid}/download")).0, 422);
    let (status, _, d) = admin(
        "POST",
        &format!("/v1/exports/{pid}/decision"),
        Some(&json!({"approve": true})),
    );
    assert_eq!((status, d["approved_by"].is_string()), (200, true), "{d}");
    assert_eq!(wait(pid)["status"], "done");
    let (_, clear) = raw(&a, &format!("/v1/exports/{pid}/download"));
    assert!(clear.contains("ada@example.test"), "{clear}");
    // A decision is made once.
    assert_eq!(
        admin(
            "POST",
            &format!("/v1/exports/{pid}/decision"),
            Some(&json!({"approve": false}))
        )
        .0,
        422
    );
    // A rejected export never runs.
    let (_, _, r) = ask(json!({"reason": "not needed after all", "include_pii": true}));
    let rid = r["id"].as_i64().unwrap();
    admin(
        "POST",
        &format!("/v1/exports/{rid}/decision"),
        Some(&json!({"approve": false})),
    );
    let (_, _, rej) = admin("GET", &format!("/v1/exports/{rid}"), None);
    assert_eq!(rej["status"], "rejected");
    assert_eq!(raw(&a, &format!("/v1/exports/{rid}/download")).0, 422);
    assert_eq!(admin("GET", "/v1/exports/99999", None).0, 404);

    // The list and the audit log tell the story.
    let (_, _, list) = admin("GET", "/v1/exports", None);
    assert_eq!(list["exports"].as_array().unwrap().len(), 4);
    let (_, _, log) = admin("GET", "/v1/audit?limit=100", None);
    let actions: Vec<&str> = log
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["action"].as_str())
        .collect();
    for want in ["export.create", "export.decide", "export.download"] {
        assert!(actions.contains(&want), "{want} missing from {actions:?}");
    }
    assert!(log.as_array().unwrap().iter().any(|e| {
        e["action"] == "export.create"
            && e["detail"]
                .as_str()
                .is_some_and(|d| d.contains("with personal data"))
    }));

    child.kill().unwrap();
    let _ = child.wait();
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
