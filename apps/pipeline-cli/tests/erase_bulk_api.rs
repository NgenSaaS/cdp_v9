//! Bulk erasure over the API (E16-9): the caller confirms with the count, and the audit
//! entry holds counts, never ids.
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

fn call(address: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let request = ureq::request(method, &format!("http://{address}{path}"))
        .set("Authorization", "Bearer t0ken");
    let result = match body {
        Some(b) => request.send_string(&b.to_string()),
        None => request.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{method} {path}: {e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

#[test]
fn a_bulk_erasure_needs_the_count_and_is_audited_without_ids() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_erapi_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let (status, _) = call(
        &a,
        "POST",
        "/v1/customers/batch?workspace=acme",
        Some(&json!({"profiles": [
            {"id": "gone1", "attributes": {"city": "Pune"}},
            {"id": "gone2", "attributes": {"city": "Pune"}},
            {"id": "stays", "attributes": {"city": "Pune"}}]})),
    );
    assert_eq!(status, 200);
    let body = |confirm: &str| json!({"ids": ["gone1", "gone2", "nobody"], "reason": "data subject request 9", "confirm": confirm});
    // The wrong confirmation, or the id instead of the count, erases nothing.
    for wrong in ["", "erase 2 customers", "gone1"] {
        let (status, refused) = call(
            &a,
            "POST",
            "/v1/customers/erase-bulk?workspace=acme",
            Some(&body(wrong)),
        );
        assert_eq!(status, 422, "{refused}");
    }
    let (_, still) = call(&a, "GET", "/v1/customers/gone1?workspace=acme", None);
    assert_eq!(still["id"], "gone1", "{still}");
    let (status, done) = call(
        &a,
        "POST",
        "/v1/customers/erase-bulk?workspace=acme",
        Some(&body("erase 3 customers")),
    );
    assert_eq!(status, 200, "{done}");
    assert_eq!(done["erased"], 2, "{done}");
    assert_eq!(done["not_found"], json!(["nobody"]), "{done}");
    let (gone, _) = call(&a, "GET", "/v1/customers/gone1?workspace=acme", None);
    assert_eq!(gone, 404);
    let (kept, _) = call(&a, "GET", "/v1/customers/stays?workspace=acme", None);
    assert_eq!(kept, 200);
    let (_, log) = call(&a, "GET", "/v1/audit?limit=100", None);
    let text = log.to_string();
    assert!(text.contains("customer.erase_bulk"), "{text}");
    assert!(
        text.contains("2 erased, 1 not found, 0 failed"),
        "counts are audited: {text}"
    );
    assert!(
        !text.contains("gone1") && !text.contains("gone2"),
        "no ids in the audit log"
    );
    let _ = child.kill();
    let _ = child.wait();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
