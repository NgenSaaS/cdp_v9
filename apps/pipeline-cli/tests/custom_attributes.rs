//! Custom attributes (E20-7): defined per workspace, typed, classified by
//! name, and usable in the explorer, segments and exports.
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

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_workspace_can_add_typed_classified_attributes() {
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
    let schema = format!("cdp_it_cust_{}", std::process::id());
    let (mut child, addr) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&addr, "t0ken", m, p, b);
    let define = |name: &str, body: Value| {
        admin(
            "PUT",
            &format!("/v1/customers/model/attributes/{name}"),
            Some(&body),
        )
    };

    // Definitions: valid, repeated, retyped, and bad.
    let (status, _, d) = define(
        "x_shoe_size",
        json!({"type": "number", "description": "EU size"}),
    );
    assert_eq!(
        (status, d["classification"].as_str()),
        (201, Some("open")),
        "{d}"
    );
    assert_eq!(define("xp_passport", json!({"type": "text"})).0, 201);
    assert_eq!(
        define(
            "x_shoe_size",
            json!({"type": "number", "description": "EU shoe size"})
        )
        .0,
        200
    );
    assert_eq!(
        define("x_shoe_size", json!({"type": "text"})).0,
        422,
        "a type cannot change"
    );
    for (name, body) in [
        ("shoe_size", json!({"type": "number"})),
        ("x_Big", json!({"type": "number"})),
        ("x_a", json!({"type": "email"})),
        ("x_b", json!({})),
    ] {
        assert_eq!(define(name, body).0, 422, "{name}");
    }
    let (_, _, model) = admin("GET", "/v1/customer-model", None);
    let names: Vec<&str> = model["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["name"].as_str())
        .collect();
    assert!(
        names.contains(&"x_shoe_size") && names.contains(&"xp_passport") && names.contains(&"city")
    );
    let (_, _, other) = admin("GET", "/v1/customer-model?workspace=elsewhere", None);
    assert!(
        !other["attributes"].to_string().contains("x_shoe_size"),
        "definitions are per workspace"
    );

    // Writes: defined attributes are accepted and checked; undefined ones are not.
    let profiles = json!({"profiles": [
        {"id": "a", "attributes": {"city": "Pune", "x_shoe_size": 41, "xp_passport": "P1234567"}},
        {"id": "b", "attributes": {"city": "Pune", "x_shoe_size": 44}},
        {"id": "c", "attributes": {"city": "Oslo"}},
    ]});
    let (status, _, out) = admin("POST", "/v1/customers/batch", Some(&profiles));
    assert_eq!((status, out["created"].as_i64()), (200, Some(3)), "{out}");
    let (_, _, bad) = admin(
        "POST",
        "/v1/customers/batch",
        Some(&json!({"profiles": [
            {"id": "d", "attributes": {"x_undefined": 1}},
            {"id": "e", "attributes": {"x_shoe_size": "large"}},
        ]})),
    );
    assert_eq!(bad["created"], 0, "{bad}");
    assert_eq!(bad["errors"].as_array().unwrap().len(), 2, "{bad}");

    // Personal custom data is masked, ordinary custom data is not.
    let (_, _, a) = admin("GET", "/v1/customers/a", None);
    assert_eq!(a["attributes"]["x_shoe_size"], 41);
    let passport = a["attributes"]["xp_passport"].as_str().unwrap();
    assert!(passport != "P1234567" && passport.contains('*'), "{a}");

    // The explorer filters on them; personal ones only for being empty.
    let search = |f: Value| {
        admin(
            "POST",
            "/v1/customers/search",
            Some(&json!({"filter": f, "count": true})),
        )
    };
    let (status, _, r) = search(json!({"field": "x_shoe_size", "op": "gt", "value": 42}));
    assert_eq!((status, r["total"].as_i64()), (200, Some(1)), "{r}");
    assert_eq!(r["profiles"][0]["id"], "b");
    let (status, _, r) = search(json!({"field": "xp_passport", "op": "is_null", "value": false}));
    assert_eq!((status, r["total"].as_i64()), (200, Some(1)), "{r}");
    assert_eq!(
        search(json!({"field": "xp_passport", "op": "eq", "value": "P1234567"})).0,
        422
    );
    assert_eq!(
        search(json!({"field": "x_undefined", "op": "eq", "value": 1})).0,
        422
    );

    // A segment can use one, and evaluates.
    let (status, _, _) = admin(
        "PUT",
        "/v1/segments/big-feet",
        Some(
            &json!({"definition": {"filter": {"field": "x_shoe_size", "op": "gte", "value": 41}}}),
        ),
    );
    assert_eq!(status, 201);
    assert_eq!(
        admin("POST", "/v1/segments/big-feet/publish", Some(&json!({}))).0,
        200
    );
    let (_, _, ev) = admin("POST", "/v1/segments/big-feet/evaluate", Some(&json!({})));
    assert_eq!(ev["members"], 2, "{ev}");

    // The definition is audited.
    let (_, _, log) = admin("GET", "/v1/audit?limit=50", None);
    assert!(
        log.as_array()
            .unwrap()
            .iter()
            .any(|e| e["action"] == "model.attribute"
                && e["detail"] == "default/x_shoe_size: number")
    );
    child.kill().unwrap();
    let _ = child.wait();
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
