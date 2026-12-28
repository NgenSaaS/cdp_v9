//! What the Zorvek 1.0 console reads (E36-27): the pipeline list says what each pipeline reads,
//! writes and where it ran; quality results and set-aside rows stay with their client; the
//! platform administrator sees the fleet, every client's usage and the installation's settings;
//! discovery finds primary keys and the many-tables plan upserts on them; Kettle and Talend files
//! are converted without being registered.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");
const ALLOW: &str = "CDP_SECRET_*,CDP_IT_*";

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", ALLOW)
        .env_remove("VAULT_ADDR")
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

#[test]
#[allow(clippy::too_many_lines)] // one story: seed, run, then read every page's data
fn the_console_pages_read_what_they_show() {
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
    let schema = format!("cdp_it_console_{id}");
    let data = format!("cdp_it_console_data_{id}");
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    db.batch_execute(&format!(
        "DROP SCHEMA IF EXISTS {data} CASCADE; CREATE SCHEMA {data};
         CREATE TABLE {data}.orders (id int PRIMARY KEY, price numeric);
         INSERT INTO {data}.orders SELECT g, CASE WHEN g % 5 = 0 THEN -1 ELSE g END FROM generate_series(1, 20) g;
         CREATE TABLE {data}.notes (body text);
         CREATE TABLE {data}.copy (id int PRIMARY KEY, price double precision);"
    ))
    .unwrap();
    let (mut server, a) = serve(&url, &schema);
    let admin = "t0ken";
    for client in ["acme", "globex"] {
        let (s, _) = call(
            &a,
            admin,
            "POST",
            "/v1/accounts",
            Some(&json!({"id": client, "name": client}).to_string()),
        );
        assert_eq!(s, 201);
        for (name, table) in [("src", "orders"), ("dst", "copy")] {
            let (s, body) = call(
                &a,
                admin,
                "PUT",
                &format!("/v1/sources/{name}?workspace={client}"),
                Some(&json!({"connector": "postgresql", "config": {"url": "secret://env/CDP_IT_PG_URL", "table": format!("{data}.{table}")}}).to_string()),
            );
            assert_eq!(s, 201, "{body}");
        }
    }
    let document = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: copy }}\nspec:\n  lifecycle: one_time\n  transformations:\n    - {{ type: cast, field: price, to: float }}\n    - type: quality\n      rules:\n        - {{ name: price_positive, check: 'price >= 0', on_fail: quarantine }}\n  source: {{ ref: src, config: {{ table: {data}.orders }} }}\n  sink: {{ ref: dst, config: {{ table: {data}.copy, mode: upsert, keys: [id] }} }}\n"
    );
    let (s, body) = call(
        &a,
        admin,
        "POST",
        "/v1/pipelines?workspace=acme",
        Some(&document),
    );
    assert!(s == 200 || s == 201, "{body}");
    let (s, body) = call(
        &a,
        admin,
        "POST",
        "/v1/pipelines/copy/runs?workspace=acme",
        Some("{}"),
    );
    assert!((200..300).contains(&s), "{s} {body}");
    let out = Command::new(CLI)
        .args(["worker", "--once"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_CUSTOMER_ENV_ALLOW", ALLOW)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout).to_string();
    assert!(
        said.contains("succeeded=1"),
        "{said} {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // The run says where it ran; the list says what the pipeline reads, writes and how.
    let (_, runs) = call(&a, admin, "GET", "/v1/runs?workspace=acme", None);
    let ran_on = runs[0]["ran_on"].as_str().unwrap_or_default().to_owned();
    assert!(
        !ran_on.is_empty() && !ran_on.starts_with("agent:"),
        "{runs}"
    );
    let (_, list) = call(&a, admin, "GET", "/v1/pipelines?workspace=acme", None);
    let first = &list[0];
    assert_eq!(
        (
            first["from"]["ref"].as_str(),
            first["to"]["ref"].as_str(),
            first["mode"].as_str()
        ),
        (Some("src"), Some("dst"), Some("upsert")),
        "{first}"
    );
    assert_eq!(first["to"]["table"], format!("{data}.copy"));
    assert_eq!(first["runs_on"], Value::Null);
    assert_eq!(first["last_run"]["state"], "succeeded", "{first}");

    // Quality results and set-aside rows belong to acme alone.
    let (_, results) = call(&a, admin, "GET", "/v1/quality/results?workspace=acme", None);
    assert_eq!(results["runs"][0]["pipeline"], "copy", "{results}");
    assert_eq!(results["runs"][0]["rules"][0]["failed"], 4, "{results}");
    for other in ["globex", "default"] {
        let (_, results) = call(
            &a,
            admin,
            "GET",
            &format!("/v1/quality/results?workspace={other}"),
            None,
        );
        assert_eq!(
            results["runs"],
            json!([]),
            "{other} sees no other client's results: {results}"
        );
        let (_, failed) = call(
            &a,
            admin,
            "GET",
            &format!("/v1/quality/failed?workspace={other}"),
            None,
        );
        assert_eq!(
            failed["records"],
            json!([]),
            "{other} sees no other client's rows: {failed}"
        );
    }
    let (_, failed) = call(&a, admin, "GET", "/v1/quality/failed?workspace=acme", None);
    let rows = failed["records"].as_array().unwrap();
    assert_eq!(
        rows.len(),
        4,
        "the rows set aside are stored under acme: {failed}"
    );
    assert!(rows.iter().all(|r| r["source"] == "pipeline:copy"));

    // The platform administrator's pages.
    let (s, fleet) = call(&a, admin, "GET", "/v1/fleet", None);
    assert_eq!(s, 200);
    let worker = fleet["workers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["name"] == ran_on.as_str())
        .unwrap_or_else(|| panic!("{fleet}"));
    assert_eq!(worker["runs_24h"], 1);
    assert_eq!(fleet["queue"]["finished_24h"], 1, "{fleet}");
    let (_, accounts) = call(&a, admin, "GET", "/v1/accounts", None);
    let acme = accounts
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["id"] == "acme")
        .unwrap();
    assert_eq!(
        acme["usage"],
        json!({"pipelines": 1, "runs_24h": 1, "failed_24h": 0, "running": 0, "agents": 0,
               "queued": 0, "rows_24h": 16})
    );
    let (s, settings) = call(&a, admin, "GET", "/v1/platform/settings", None);
    assert_eq!(s, 200);
    assert_eq!(settings["secret_store"]["configured"], false);
    assert_eq!(settings["sign_in"]["api_token_set"], true);
    assert!(
        !settings.to_string().contains("t0ken"),
        "no secret is shown: {settings}"
    );
    let (_, key) = call(
        &a,
        admin,
        "POST",
        "/v1/accounts/acme/keys",
        Some(r#"{"name":"k","role":"engineer"}"#),
    );
    let key = key["key"].as_str().unwrap().to_owned();
    for path in ["/v1/fleet", "/v1/platform/settings"] {
        let (s, _) = call(&a, &key, "GET", path, None);
        assert_eq!(s, 403, "a client's key does not reach {path}");
    }

    // Discovery finds the primary key, and the many-tables plan upserts on it.
    let (_, found) = call(
        &a,
        admin,
        "GET",
        &format!("/v1/sources/src/schema?workspace=acme&schema={data}"),
        None,
    );
    let orders = found["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["table"] == "orders")
        .unwrap();
    assert_eq!(orders["primary_key"], json!(["id"]));
    let (s, plan) = call(
        &a,
        &key,
        "POST",
        "/v1/sources/src/migration?workspace=acme",
        Some(&json!({"target": "dst", "schema": data}).to_string()),
    );
    assert_eq!(s, 200, "{plan}");
    let by: std::collections::HashMap<String, (Value, Value)> = plan["pipelines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["table"].as_str().unwrap().to_owned(),
                (r["mode"].clone(), r["keys"].clone()),
            )
        })
        .collect();
    assert_eq!(by["orders"], (json!("upsert"), json!(["id"])), "{plan}");
    assert_eq!(by["notes"].0, json!("append"), "{plan}");
    let (_, plan) = call(
        &a,
        &key,
        "POST",
        "/v1/sources/src/migration?workspace=acme",
        Some(&json!({"target": "dst", "schema": data, "use_primary_keys": false}).to_string()),
    );
    assert!(
        plan["pipelines"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["mode"] == "append"),
        "{plan}"
    );

    // Kettle and Talend files become documents; nothing is registered.
    let ktr = include_str!("../../../crates/kettle/tests/fixtures/estate/customers.ktr");
    let (s, done) = call(
        &a,
        &key,
        "POST",
        "/v1/convert",
        Some(
            &json!({"kind": "kettle", "files": [{"name": "customers.ktr", "text": ktr}]})
                .to_string(),
        ),
    );
    assert_eq!(s, 200, "{done}");
    assert_ne!(done["pipelines"].as_array().unwrap().len(), 0, "{done}");
    assert!(
        done["pipelines"][0]["yaml"]
            .as_str()
            .unwrap()
            .contains("apiVersion")
    );
    let (_, list) = call(&a, admin, "GET", "/v1/pipelines?workspace=acme", None);
    assert_eq!(
        list.as_array().unwrap().len(),
        1,
        "converting registers nothing"
    );
    // A Kettle job (.kjb) becomes a job: stages in the order of its transformations, its
    // schedule, and pipelines without schedules of their own (E36-28).
    let estate = |n: &str| {
        std::fs::read_to_string(format!(
            "{}/../../crates/kettle/tests/fixtures/estate/{n}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap()
    };
    let files: Vec<Value> = [
        "nightly.kjb",
        "customers.ktr",
        "daily_sales.ktr",
        "load_orders.ktr",
        "legacy_scoring.ktr",
    ]
    .iter()
    .map(|n| json!({"name": n, "text": estate(n)}))
    .collect();
    let (s, done) = call(
        &a,
        &key,
        "POST",
        "/v1/convert",
        Some(&json!({"kind": "kettle", "files": files}).to_string()),
    );
    assert_eq!(s, 200, "{done}");
    assert_eq!(done["job"]["name"], "nightly", "{done}");
    assert_eq!(done["job"]["schedule"]["cron"], "30 2 * * *", "{done}");
    let stages = done["job"]["stages"].as_array().unwrap();
    assert!(stages.len() >= 2, "{done}");
    assert!(
        stages
            .last()
            .unwrap()
            .as_array()
            .unwrap()
            .contains(&json!("daily-sales")),
        "{done}"
    );
    for p in done["pipelines"].as_array().unwrap() {
        assert!(!p["yaml"].as_str().unwrap().contains("schedule:"), "{p}");
    }
    let (s, done) = call(
        &a,
        &key,
        "POST",
        "/v1/convert",
        Some(r#"{"kind":"talend","files":[{"name":"x.item","text":"not xml"}]}"#),
    );
    assert_eq!(s, 200);
    assert_eq!(done["pipelines"], json!([]));
    assert_eq!(done["notes"][0]["severity"], "manual", "{done}");
    let (s, _) = call(
        &a,
        &key,
        "POST",
        "/v1/convert",
        Some(r#"{"kind":"ssis","files":[{"name":"x","text":"y"}]}"#),
    );
    assert_eq!(s, 422);

    let _ = server.kill();
    let _ = server.wait();
    db.batch_execute(&format!(
        "DROP SCHEMA {data} CASCADE; DROP SCHEMA {schema} CASCADE"
    ))
    .unwrap();
}
