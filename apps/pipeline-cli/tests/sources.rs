//! Data sources (E18): registered with secret references only, tested step
//! by step, and read for their schema. The server runs as a process so the
//! secrets it resolves come from its own environment, as in deployment.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url
}

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_SECRET_CRM", url)
        .env("CDP_SECRET_DEAD", "postgres://nobody@127.0.0.1:1/none")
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

fn sql(url: &str, statements: &str) {
    let mut client = connectors::pg::connect(url, &Value::Null).unwrap().0;
    client.batch_execute(statements).unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story: register, test, read, refuse, remove
fn a_source_is_registered_tested_read_and_removed() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_src_{}", std::process::id());
    let table = format!("src_it_{}", std::process::id());
    sql(
        &url,
        &format!("CREATE TABLE public.{table} (id int NOT NULL, email text)"),
    );
    let (mut child, address) = serve(&url, &schema);
    let a = address.as_str();

    // Credentials are refused, references accepted.
    let (status, body) = call(
        a,
        "PUT",
        "/v1/sources/crm?workspace=acme",
        Some(&json!({ "connector": "postgresql", "config": { "url": "postgres://u:pw@db/x" } })),
    );
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-SECRET-001");
    let config = json!({ "url": "secret://crm", "table": format!("public.{table}") });
    let (status, body) = call(
        a,
        "PUT",
        "/v1/sources/crm?workspace=acme",
        Some(&json!({ "connector": "postgresql", "config": config, "owner": "data-team" })),
    );
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["config"]["url"], "secret://crm");

    // The test passes step by step and never shows what the secret holds.
    let (status, result) = call(a, "POST", "/v1/sources/crm/test?workspace=acme", None);
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["ok"], true, "{result}");
    let names: Vec<&str> = result["checks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["secrets", "connect", "read"]);
    assert!(!result.to_string().contains("platform:platform"));
    let (_, kept) = call(a, "GET", "/v1/sources/crm?workspace=acme", None);
    assert_eq!(kept["last_test"]["ok"], true, "the result is kept");

    // Schema discovery.
    let (status, found) = call(
        a,
        "GET",
        "/v1/sources/crm/schema?workspace=acme&schema=public",
        None,
    );
    assert_eq!(status, 200, "{found}");
    let tables = found["tables"].as_array().unwrap();
    let mine = tables.iter().find(|t| t["table"] == table).expect("table");
    assert_eq!(
        mine["columns"][0],
        json!({ "name": "id", "type": "integer", "nullable": false })
    );
    assert_eq!(mine["columns"][1]["name"], "email");
    assert_eq!(mine["columns"][1]["nullable"], true);

    // Failures say which step and what to do.
    let put = |name: &str, config: &Value| {
        let (s, _) = call(
            a,
            "PUT",
            &format!("/v1/sources/{name}?workspace=acme"),
            Some(&json!({ "connector": "postgresql", "config": config })),
        );
        assert_eq!(s, 201);
        call(
            a,
            "POST",
            &format!("/v1/sources/{name}/test?workspace=acme"),
            None,
        )
        .1
    };
    let missing = put("nosecret", &json!({ "url": "secret://not-set" }));
    assert_eq!(missing["ok"], false);
    assert_eq!(
        missing["checks"].as_array().unwrap().len(),
        1,
        "stops at the first failure"
    );
    assert_eq!(missing["checks"][0]["code"], "PLAT-DSRC-102");
    assert!(missing["checks"][0]["remediation"].is_string());
    let dead = put("dead", &json!({ "url": "secret://dead" }));
    assert_eq!(dead["ok"], false);
    assert_eq!(dead["checks"][1]["name"], "connect");
    assert_eq!(dead["checks"][1]["code"], "PLAT-PG-001");
    let denied = put(
        "notable",
        &json!({ "url": "secret://crm", "table": "public.no_such_table" }),
    );
    assert_eq!(denied["checks"][2]["code"], "PLAT-DSRC-103");
    let other = {
        let (s, _) = call(
            a,
            "PUT",
            "/v1/sources/kafka-feed?workspace=acme",
            Some(&json!({ "connector": "kafka", "config": {} })),
        );
        assert_eq!(s, 201);
        call(
            a,
            "POST",
            "/v1/sources/kafka-feed/test?workspace=acme",
            None,
        )
        .1
    };
    assert_eq!(other["checks"][1]["code"], "PLAT-DSRC-100");

    // Workspaces are separate; removal is final.
    let (_, list) = call(a, "GET", "/v1/sources?workspace=acme", None);
    assert_eq!(list.as_array().unwrap().len(), 5);
    let (_, list) = call(a, "GET", "/v1/sources?workspace=other", None);
    assert_eq!(list, json!([]));
    let (status, _) = call(a, "GET", "/v1/sources/crm", None);
    assert_eq!(status, 404, "crm is in acme, not default");
    let (status, _) = call(a, "DELETE", "/v1/sources/crm?workspace=acme", None);
    assert_eq!(status, 200);
    let (status, _) = call(a, "DELETE", "/v1/sources/crm?workspace=acme", None);
    assert_eq!(status, 404);

    // The audit log names the actions, never the configuration's values.
    let (_, log) = call(a, "GET", "/v1/audit?limit=100", None);
    let entries = log.as_array().unwrap();
    assert!(
        entries
            .iter()
            .any(|e| e["action"] == "source.test" && e["detail"] == "acme/crm: ok")
    );
    assert!(
        entries
            .iter()
            .any(|e| e["action"] == "source.test" && e["detail"] == "acme/dead: failed")
    );
    assert!(
        entries
            .iter()
            .any(|e| e["action"] == "source.delete" && e["outcome"] == "succeeded")
    );
    assert!(!log.to_string().contains("platform:platform"));

    child.kill().unwrap();
    let _ = child.wait();
    sql(
        &url,
        &format!("DROP TABLE public.{table}; DROP SCHEMA {schema} CASCADE"),
    );
}
