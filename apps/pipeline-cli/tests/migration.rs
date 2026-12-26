//! The many-tables migration job (E19-1 family): one request plans, registers and a worker runs a
//! pipeline for each table, from a registered `MySQL` source to a registered `MySQL` target.
#![cfg(feature = "it")]
use chrono::Utc;
use control::Control;
use control::sources::SourceInput;
use mysql::prelude::Queryable;
use pipeline_cli::validate_yaml;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn required(var: &str) -> Option<String> {
    let value = std::env::var(var).ok().filter(|u| !u.is_empty());
    if value.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{var} is required"
        );
        eprintln!("skipping: {var} is not set");
    }
    value
}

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
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    stderr.read_line(&mut line).unwrap();
    std::thread::spawn(move || {
        for line in stderr.lines().map_while(Result::ok) {
            eprintln!("server: {line}");
        }
    });
    let address = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    (child, address)
}

fn call(a: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let r =
        ureq::request(method, &format!("http://{a}{path}")).set("Authorization", "Bearer t0ken");
    let result = match body {
        Some(b) => r.send_string(&b.to_string()),
        None => r.call(),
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
#[allow(clippy::too_many_lines)]
fn many_tables_are_planned_registered_and_run_by_a_worker() {
    let (Some(my), Some(pg)) = (required("CDP_IT_MYSQL_URL"), required("CDP_IT_PG_URL")) else {
        return;
    };
    let id = std::process::id();
    let (a, b, c) = (
        format!("mg_a_{id}"),
        format!("mg_b_{id}"),
        format!("mg_c_{id}"),
    );
    let mut db = connectors::mysql_io::connect(&my, &Value::Null).unwrap();
    for t in [&a, &b, &c] {
        db.query_drop(format!(
            "CREATE TABLE {t} (id BIGINT PRIMARY KEY, name VARCHAR(40), amount DECIMAL(10,2))"
        ))
        .unwrap();
    }
    db.query_drop(format!(
        "INSERT INTO {a} VALUES (1, 'Ada', 1.50), (2, 'Bo', 2.00)"
    ))
    .unwrap();
    db.query_drop(format!("INSERT INTO {b} VALUES (7, 'Cy', NULL)"))
        .unwrap();
    // table c stays empty

    // Through the API: the plan comes back as documents; a bad request is refused.
    let schema = format!("cdp_it_migrate_{id}");
    let (mut child, addr) = serve(&pg, &schema);
    for (name, _) in [("shop", 0), ("warehouse", 0)] {
        let (status, body) = call(
            &addr,
            "PUT",
            &format!("/v1/sources/{name}?workspace=acme"),
            Some(
                &json!({ "connector": "mysql", "config": { "url": "secret://env/CDP_IT_MYSQL_URL" } }),
            ),
        );
        assert_eq!(status, 201, "{body}");
    }
    let (status, planned) = call(
        &addr,
        "POST",
        "/v1/sources/shop/migration?workspace=acme",
        Some(
            &json!({ "target": "warehouse", "tables": [a, b, c], "keys": { a.clone(): ["id"] }, "prefix": "m_", "create_table": true }),
        ),
    );
    assert_eq!(status, 200, "{planned}");
    assert_eq!(planned["count"], 3);
    // Every table has a primary key, so each is upserted on it, though the request named a key
    // for one table only: the platform read the others from the source (E36-27).
    for row in planned["pipelines"].as_array().unwrap() {
        assert_eq!(row["mode"], "upsert", "{row}");
        assert_eq!(row["keys"], json!(["id"]), "{row}");
    }
    let yaml = planned["pipelines"][0]["yaml"].as_str().unwrap();
    assert!(
        yaml.contains("ref: shop") && yaml.contains("ref: warehouse") && yaml.contains("upsert"),
        "{yaml}"
    );
    assert!(!yaml.contains("mysql://"), "{yaml}");
    let (status, refused) = call(
        &addr,
        "POST",
        "/v1/sources/shop/migration?workspace=acme",
        Some(&json!({ "target": "warehouse", "tables": ["x"], "mode": "update" })),
    );
    assert_eq!(status, 422, "{refused}");
    let (status, _) = call(
        &addr,
        "POST",
        "/v1/sources/shop/migration?workspace=acme",
        Some(&json!({ "target": "nowhere", "tables": ["x"] })),
    );
    assert_eq!(status, 404);
    // register: true puts the three in the registry.
    let (status, registered) = call(
        &addr,
        "POST",
        "/v1/sources/shop/migration?workspace=acme",
        Some(
            &json!({ "target": "warehouse", "tables": [a, b, c], "keys": { a.clone(): ["id"] }, "prefix": "m_", "create_table": true, "register": true }),
        ),
    );
    assert_eq!(status, 200, "{registered}");
    assert_eq!(registered["failed"], 0, "{registered}");
    let (_, listed) = call(&addr, "GET", "/v1/pipelines?workspace=acme", None);
    assert_eq!(listed.as_array().map_or(0, Vec::len), 3, "{listed}");
    let _ = child.kill();
    let _ = child.wait();

    // Through a worker: the same plan, registered in-process with the connection held in the
    // source, runs for every table.
    let mut ctl = Control::connect(&pg, &format!("{schema}_w")).unwrap();
    ctl.create_account("acme", "Acme", "test").unwrap();
    for name in ["shop", "warehouse"] {
        ctl.put_source(
            "acme",
            name,
            &SourceInput {
                connector: "mysql".into(),
                config: json!({ "url": "secret://env/CDP_IT_MYSQL_URL" }),
                description: None,
                owner: None,
            },
        )
        .unwrap();
    }
    let made = pipeline_cli::migration::pipelines(&pipeline_cli::migration::Request {
        source: "shop",
        target: "warehouse",
        target_connector: "mysql",
        tables: vec![a.clone(), b.clone(), c.clone()],
        keys: [(a.clone(), vec!["id".to_owned()])].into(),
        prefix: "m_",
        create_table: true,
        ..Default::default()
    })
    .unwrap();
    let now = Utc::now();
    for (_, name, doc) in &made {
        let yaml = serde_yaml_ng::to_string(doc).unwrap();
        let expanded = pipeline_cli::refs::expand(&mut ctl, "acme", &yaml).unwrap();
        let pipeline = validate_yaml(&expanded).unwrap_or_else(|e| panic!("{e:?}"));
        ctl.register_in("acme", &pipeline, &yaml, now, None)
            .unwrap();
        ctl.trigger(&control::pipeline_key("acme", name), now)
            .unwrap();
    }
    // A worker process, as deployed: the operator's allowance lets the customer use the variable.
    let output = Command::new(CLI)
        .args(["worker", "--once", "--concurrency", "2"])
        .env("CDP_CONTROL_URL", &pg)
        .env("CDP_CONTROL_SCHEMA", format!("{schema}_w"))
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stdout).to_string();
    let errors: Vec<_> = ctl
        .jobs_in("acme", None, 10)
        .unwrap()
        .iter()
        .map(|j| (j.pipeline.clone(), j.error.clone()))
        .collect();
    assert!(said.contains("succeeded=3 failed=0"), "{said} {errors:?}");
    let count = |db: &mut mysql::Conn, t: &str| -> i64 {
        db.query_first(format!("SELECT COUNT(*) FROM m_{t}"))
            .unwrap()
            .unwrap()
    };
    assert_eq!(count(&mut db, &a), 2);
    assert_eq!(count(&mut db, &b), 1);
    let made_c: Option<String> = db.query_first(format!("SHOW TABLES LIKE 'm_{c}'")).unwrap();
    assert!(
        made_c.is_none(),
        "an empty source makes no table: the columns are learned from the first rows"
    );
    let key: Option<String> = db
        .query_first(format!(
            "SELECT column_name FROM information_schema.key_column_usage WHERE table_schema = DATABASE() AND table_name = 'm_{a}' AND constraint_name = 'PRIMARY'"
        ))
        .unwrap();
    assert_eq!(
        key.as_deref(),
        Some("id"),
        "the keys became the primary key"
    );
}
