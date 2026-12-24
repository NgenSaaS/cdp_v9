//! Customer scope on the pipeline side (E36-2): a pipeline, its runs, logs and audit entries belong to
//! one customer's workspace and are invisible and untouchable from another's.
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

fn call(a: &str, method: &str, path: &str, body: Option<&str>) -> (u16, Value) {
    let r =
        ureq::request(method, &format!("http://{a}{path}")).set("Authorization", "Bearer t0ken");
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

fn document(name: &str, marker: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name}, labels: {{ owner: {marker} }} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '/nonexistent/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '/nonexistent/out.parquet' }} }}\n"
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one story: two customers, one pipeline name
fn a_customers_pipelines_are_its_own() {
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
    let schema = format!("cdp_it_pscope_{}", std::process::id());
    let (mut server, a) = serve(&url, &schema);

    // Both customers register a pipeline of the same name; they are two pipelines.
    let (s1, r1) = call(
        &a,
        "POST",
        "/v1/pipelines?workspace=acme",
        Some(&document("orders", "acme-version")),
    );
    let (s2, r2) = call(
        &a,
        "POST",
        "/v1/pipelines?workspace=globex",
        Some(&document("orders", "globex-version")),
    );
    assert_eq!((s1, s2), (201, 201), "{r1} {r2}");
    assert_eq!(
        (r1["version"].as_i64(), r2["version"].as_i64()),
        (Some(1), Some(1))
    );
    assert_eq!(r1["name"], "orders");

    // Each sees only its own, under its own name.
    for (ws, marker, other) in [
        ("acme", "acme-version", "globex-version"),
        ("globex", "globex-version", "acme-version"),
    ] {
        let (_, list) = call(&a, "GET", &format!("/v1/pipelines?workspace={ws}"), None);
        assert_eq!(list.as_array().map(Vec::len), Some(1), "{ws}: {list}");
        assert_eq!(list[0]["name"], "orders");
        let (status, version) = call(
            &a,
            "GET",
            &format!("/v1/pipelines/orders/versions/1?workspace={ws}"),
            None,
        );
        assert_eq!(status, 200);
        let yaml = version["yaml"].as_str().unwrap();
        assert!(
            yaml.contains(marker) && !yaml.contains(other),
            "{ws}: {yaml}"
        );
    }
    // The default workspace has neither.
    let (_, list) = call(&a, "GET", "/v1/pipelines", None);
    assert_eq!(list, json!([]));
    assert_eq!(call(&a, "GET", "/v1/pipelines/orders", None).0, 404);

    // A run belongs to the customer that queued it.
    let (status, queued) = call(&a, "POST", "/v1/pipelines/orders/runs?workspace=acme", None);
    assert_eq!(status, 202, "{queued}");
    let id = queued["id"].as_i64().unwrap();
    assert_eq!(queued["pipeline"], "orders");
    let (_, acme_runs) = call(&a, "GET", "/v1/runs?workspace=acme", None);
    assert_eq!(acme_runs.as_array().map(Vec::len), Some(1));
    let (_, globex_runs) = call(&a, "GET", "/v1/runs?workspace=globex", None);
    assert_eq!(globex_runs, json!([]));
    assert_eq!(
        call(&a, "GET", &format!("/v1/runs/{id}?workspace=acme"), None).0,
        200
    );
    for path in [
        format!("/v1/runs/{id}?workspace=globex"),
        format!("/v1/runs/{id}/logs?workspace=globex"),
    ] {
        let (status, body) = call(&a, "GET", &path, None);
        assert_eq!(status, 404, "{path}: {body}");
    }
    assert_eq!(
        call(
            &a,
            "POST",
            &format!("/v1/runs/{id}/cancel?workspace=globex"),
            None
        )
        .0,
        404
    );
    // Pausing acts on the caller's own "orders" only.
    let (status, paused) = call(
        &a,
        "POST",
        "/v1/pipelines/orders/pause?workspace=globex",
        None,
    );
    // It has no schedule to pause, but the attempt is on globex's log, not acme's.
    assert_eq!(status, 422, "{paused}");
    assert_eq!(
        call(&a, "GET", "/v1/pipelines/orders?workspace=acme", None).1["name"],
        "orders"
    );
    assert_eq!(
        call(&a, "POST", "/v1/pipelines/nope/runs?workspace=globex", None).0,
        404
    );

    // The audit log is kept per customer.
    let (_, acme_audit) = call(&a, "GET", "/v1/audit?workspace=acme&limit=100", None);
    let (_, globex_audit) = call(&a, "GET", "/v1/audit?workspace=globex&limit=100", None);
    let has = |log: &Value, action: &str| {
        log.as_array()
            .unwrap()
            .iter()
            .any(|e| e["action"] == action)
    };
    let queued_orders = |log: &Value| {
        log.as_array()
            .unwrap()
            .iter()
            .any(|e| e["resource"] == "/v1/pipelines/orders/runs")
    };
    assert!(queued_orders(&acme_audit), "{acme_audit}");
    assert!(!queued_orders(&globex_audit), "{globex_audit}");
    assert!(has(&globex_audit, "schedule.pause"), "{globex_audit}");
    assert!(!has(&acme_audit, "schedule.pause"), "{acme_audit}");

    // A customer's pipeline may use its own secrets only (E36-3).
    let with_secret = |name: &str, reference: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: '{reference}', table: t }} }}\n  sink: {{ connector: parquet, config: {{ path: '/nonexistent/out.parquet' }} }}\n"
        )
    };
    for (reference, expected) in [
        ("secret://vault/cdp/acme/db#url", 201),
        ("secret://vault/cdp/globex/db#url", 403),
        ("secret://env/DATABASE_URL", 403),
    ] {
        let (status, body) = call(
            &a,
            "POST",
            "/v1/pipelines?workspace=acme",
            Some(&with_secret("withsecret", reference)),
        );
        assert_eq!(status, expected, "{reference}: {body}");
        if expected == 403 {
            assert_eq!(body["diagnostics"][0]["code"], "PLAT-SECRET-020", "{body}");
        }
    }
    // The default workspace is the operator's own.
    let (status, body) = call(
        &a,
        "POST",
        "/v1/pipelines",
        Some(&with_secret("withsecret", "secret://env/DATABASE_URL")),
    );
    assert_eq!(status, 201, "{body}");

    let _ = server.kill();
    let _ = server.wait();
}

fn with_refs(name: &str, source: &str, config: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ ref: {source}, config: {config} }}\n  sink: {{ connector: parquet, config: {{ path: '/nonexistent/out.parquet' }} }}\n"
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one story: register a source, use it by name
fn a_pipeline_uses_the_customers_registered_source() {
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
    let schema = format!("cdp_it_pref_{}", std::process::id());
    let (mut server, a) = serve(&url, &schema);

    // acme registers a source; globex has none.
    let source = json!({
        "connector": "postgresql",
        "config": {"url": "secret://vault/cdp/acme/db#url"}
    })
    .to_string();
    let (status, body) = call(
        &a,
        "PUT",
        "/v1/sources/warehouse?workspace=acme",
        Some(&source),
    );
    assert!(status == 200 || status == 201, "{status} {body}");

    // The builder checks a document before it is registered: a ref reads the customer's sources.
    let doc = with_refs("orders", "warehouse", "{ table: orders }");
    let (status, body) = call(&a, "POST", "/v1/validate?workspace=acme", Some(&doc));
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["status"], "valid", "{body}");
    let (status, body) = call(&a, "POST", "/v1/validate?workspace=globex", Some(&doc));
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-DSRC-020", "{body}");
    let (status, body) = call(&a, "POST", "/v1/plan?workspace=acme", Some(&doc));
    assert_eq!(status, 200, "{body}");

    // A pipeline names it and adds its own table. It is stored as written, with the ref.
    let doc = with_refs("orders", "warehouse", "{ table: orders }");
    let (status, body) = call(&a, "POST", "/v1/pipelines?workspace=acme", Some(&doc));
    assert_eq!(status, 201, "{body}");
    let (_, version) = call(
        &a,
        "GET",
        "/v1/pipelines/orders/versions/1?workspace=acme",
        None,
    );
    let yaml = version["yaml"].as_str().unwrap();
    assert!(
        yaml.contains("ref: warehouse") && !yaml.contains("secret://"),
        "{yaml}"
    );
    // It can be queued (the document is read through the registry).
    let (status, queued) = call(
        &a,
        "POST",
        "/v1/pipelines/orders/runs?workspace=acme",
        Some(r#"{"parameters": {}}"#),
    );
    assert_eq!(status, 202, "{queued}");

    // Another customer cannot use it; an unknown name is refused the same way.
    for (ws, name) in [("globex", "warehouse"), ("acme", "nothere")] {
        let (status, body) = call(
            &a,
            "POST",
            &format!("/v1/pipelines?workspace={ws}"),
            Some(&with_refs("orders2", name, "{ table: t }")),
        );
        assert_eq!(status, 422, "{ws}/{name}: {body}");
        assert_eq!(body["diagnostics"][0]["code"], "PLAT-DSRC-020", "{body}");
    }
    // ref and connector together are refused.
    let both = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: both }\nspec:\n  lifecycle: one_time\n  source: { ref: warehouse, connector: csv }\n  sink: { connector: parquet, config: { path: '/x.parquet' } }\n";
    let (status, body) = call(&a, "POST", "/v1/pipelines?workspace=acme", Some(both));
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-DSRC-022", "{body}");

    // A registered source that holds another customer's secret is refused when used.
    let foreign = json!({
        "connector": "postgresql",
        "config": {"url": "secret://vault/cdp/globex/db#url"}
    })
    .to_string();
    let (status, body) = call(
        &a,
        "PUT",
        "/v1/sources/stolen?workspace=acme",
        Some(&foreign),
    );
    assert!(status == 200 || status == 201, "{status} {body}");
    let (status, body) = call(
        &a,
        "POST",
        "/v1/pipelines?workspace=acme",
        Some(&with_refs("orders3", "stolen", "{ table: t }")),
    );
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-SECRET-020", "{body}");
    // The same source is not read for a connection test or a schema either (E36-11).
    let (status, tested) = call(&a, "POST", "/v1/sources/stolen/test?workspace=acme", None);
    assert_eq!(status, 200, "{tested}");
    assert_eq!(tested["ok"], false, "{tested}");
    assert_eq!(tested["checks"][0]["code"], "PLAT-SECRET-020", "{tested}");
    let (status, body) = call(&a, "GET", "/v1/sources/stolen/schema?workspace=acme", None);
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-SECRET-020", "{body}");

    let _ = server.kill();
    let _ = server.wait();
}
