//! Mapping history (E20-6): diff between versions, what a rollback would
//! change before it happens, and rollback as a new version.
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
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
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

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_mapping_can_be_diffed_previewed_and_rolled_back() {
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
    let schema = format!("cdp_it_maph_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&a, "t0ken", m, p, b);
    let (status, _, _) = admin(
        "PUT",
        "/v1/sources/crm",
        Some(
            &json!({"connector": "postgresql", "config": {"url": "secret://env/MAPH_URL", "table": "t"}}),
        ),
    );
    assert_eq!(status, 201);
    let put = |id: &str, map: &Value| {
        admin(
            "PUT",
            "/v1/sources/crm/mapping",
            Some(&json!({"id_column": id, "mapping": map})),
        )
    };
    assert_eq!(put("id", &json!({"email": "em"})).0, 201);
    assert_eq!(put("id", &json!({"email": "em", "phone": "ph"})).0, 201);
    assert_eq!(put("cid", &json!({"email": "mail"})).0, 201);

    // Diff 1 -> 3: email now reads another column, and the id column changed.
    let (status, _, d) = admin("GET", "/v1/sources/crm/mapping/diff?from=1&to=3", None);
    assert_eq!(status, 200, "{d}");
    assert_eq!(
        d["changed"],
        json!([{"attribute": "email", "from": "em", "to": "mail"}])
    );
    assert_eq!(d["id_column"], json!({"from": "id", "to": "cid"}));
    assert_eq!(d["identical"], false);
    // Diff 2 -> 3 also drops phone.
    let (_, _, d) = admin("GET", "/v1/sources/crm/mapping/diff?from=2&to=3", None);
    assert_eq!(
        d["removed"],
        json!([{"attribute": "phone", "column": "ph"}])
    );
    let (_, _, same) = admin("GET", "/v1/sources/crm/mapping/diff?from=2&to=2", None);
    assert_eq!(same["identical"], true);
    assert_eq!(
        admin("GET", "/v1/sources/crm/mapping/diff?from=2&to=9", None).0,
        404
    );
    assert_eq!(
        admin("GET", "/v1/sources/crm/mapping/diff?from=2", None).0,
        422
    );

    // The preview names what changes and the pipeline that reads it.
    let (status, _, im) = admin("GET", "/v1/sources/crm/mapping/impact?version=2", None);
    assert_eq!(status, 200, "{im}");
    assert_eq!(
        (
            im["latest_version"].as_i64(),
            im["creates_version"].as_i64()
        ),
        (Some(3), Some(4))
    );
    assert_eq!(
        im["change"]["added"],
        json!([{"attribute": "phone", "column": "ph"}])
    );
    assert_eq!(
        im["affected_pipelines"][0]["pipeline"],
        "ingest-default-crm"
    );
    // Nothing has changed yet.
    let (_, _, versions) = admin("GET", "/v1/sources/crm/mapping/versions", None);
    assert_eq!(versions.as_array().unwrap().len(), 3);

    // Rolling back adds version 4 with the content of version 2.
    let (status, _, back) = admin(
        "POST",
        "/v1/sources/crm/mapping/rollback",
        Some(&json!({"version": 2})),
    );
    assert_eq!(status, 200, "{back}");
    assert_eq!(
        (back["version"].as_i64(), back["created"].as_bool()),
        (Some(4), Some(true))
    );
    assert_eq!(back["mapping"], json!({"email": "em", "phone": "ph"}));
    let (_, _, d) = admin("GET", "/v1/sources/crm/mapping/diff?from=2&to=4", None);
    assert_eq!(d["identical"], true);
    // Rolling back again to the same content changes nothing.
    let (_, _, again) = admin(
        "POST",
        "/v1/sources/crm/mapping/rollback",
        Some(&json!({"version": 2})),
    );
    assert_eq!(
        (again["version"].as_i64(), again["created"].as_bool()),
        (Some(4), Some(false))
    );
    assert_eq!(
        admin(
            "POST",
            "/v1/sources/crm/mapping/rollback",
            Some(&json!({"version": 9}))
        )
        .0,
        404
    );
    let (_, _, log) = admin("GET", "/v1/audit?limit=50", None);
    assert!(
        log.as_array()
            .unwrap()
            .iter()
            .any(|e| e["action"] == "mapping.rollback"
                && e["detail"] == "default/crm: back to version 2")
    );

    child.kill().unwrap();
    let _ = child.wait();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
