//! File sources in the ingestion generator (E19-1): a CSV file under the allowed directory is
//! planned, run and landed like a database table; a file outside it, a secret reference as the
//! path, and an incremental load of a file are refused.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str, root: &std::path::Path) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
        .env("CDP_SECRET_LANDING", url)
        .env("CDP_SOURCE_FILE_ROOT", root)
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
#[allow(clippy::too_many_lines)] // one scenario, read top to bottom
fn a_csv_source_is_planned_run_and_landed_and_the_limits_hold() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let pid = std::process::id();
    let schema = format!("cdp_it_file_{pid}");
    let root = std::env::temp_dir().join(format!("cdp-file-root-{pid}"));
    let outside = std::env::temp_dir().join(format!("cdp-file-outside-{pid}"));
    for d in [&root, &outside] {
        std::fs::create_dir_all(d).unwrap();
    }
    let root = std::fs::canonicalize(&root).unwrap();
    std::fs::write(
        root.join("people.csv"),
        "id,fn,city,email\n1,Ada,london,ada@example.test\n2,Bo,oslo,bo@example.test\n3,Cy,,cy@example.test\n",
    )
    .unwrap();
    std::fs::write(root.join("people.parquet"), b"").unwrap();
    std::fs::write(outside.join("secret.csv"), "id,fn\n1,x\n").unwrap();
    let (mut child, a) = serve(&url, &schema, &root);
    let put = |name: &str, connector: &str, config: Value| {
        let (status, body) = call(
            &a,
            "PUT",
            &format!("/v1/sources/{name}?workspace=acme"),
            Some(&json!({ "connector": connector, "config": config })),
        );
        assert_eq!(status, 201, "{body}");
    };
    put("people", "csv", json!({ "path": root.join("people.csv") }));
    put(
        "filed",
        "parquet",
        json!({ "path": root.join("people.parquet") }),
    );
    put(
        "escape",
        "csv",
        json!({ "path": outside.join("secret.csv") }),
    );
    put("hidden", "csv", json!({ "path": "secret://people-file" }));
    let mapping = json!({ "first_name": "fn", "city": "upper(city)", "email": "email" });
    let plan = |name: &str, extra: Value| {
        let mut body =
            json!({ "id_column": "id", "mapping": mapping, "landing_secret": "landing" });
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        call(
            &a,
            "POST",
            &format!("/v1/sources/{name}/ingestion/plan?workspace=acme"),
            Some(&body),
        )
    };

    let (status, planned) = plan("people", json!({ "register": true }));
    assert_eq!(status, 200, "{planned}");
    let yaml = planned["pipeline"].as_str().unwrap();
    assert!(
        yaml.contains("connector: csv") && yaml.contains("people.csv"),
        "{yaml}"
    );
    assert_eq!(planned["registered"]["name"], "ingest-acme-people");
    let dir = std::env::temp_dir().join(format!("cdp-file-run-{pid}"));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("ingest.yaml");
    std::fs::write(&file, yaml).unwrap();
    let run = Command::new(CLI)
        .arg("run")
        .arg(&file)
        .current_dir(&dir)
        .env("CDP_SECRET_LANDING", &url)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    let landed = db
        .query(
            &format!("SELECT profile_id, first_name, city FROM {schema}.customer_landing_acme_people ORDER BY profile_id"),
            &[],
        )
        .unwrap();
    let got: Vec<(String, Option<String>, Option<String>)> = landed
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    // An empty cell lands as empty text; promotion reads empty text as missing.
    assert_eq!(
        got,
        [
            ("1", Some("Ada"), Some("LONDON")),
            ("2", Some("Bo"), Some("OSLO")),
            ("3", Some("Cy"), Some("")),
        ]
        .map(|(a, b, c)| (a.to_owned(), b.map(str::to_owned), c.map(str::to_owned)))
    );

    // A Parquet source is planned the same way.
    let (status, planned) = plan("filed", json!({}));
    assert_eq!(status, 200, "{planned}");
    assert!(
        planned["pipeline"]
            .as_str()
            .unwrap()
            .contains("connector: parquet")
    );

    // The limits: a file outside the directory, a secret reference as the path, an incremental
    // load of a file.
    let (status, refused) = plan("escape", json!({}));
    assert_ne!(status, 200, "{refused}");
    assert!(
        refused
            .to_string()
            .contains("outside the allowed directory"),
        "{refused}"
    );
    let (status, refused) = plan("hidden", json!({}));
    assert_eq!(status, 422, "{refused}");
    assert!(
        refused.to_string().contains("not a secret reference"),
        "{refused}"
    );
    let (status, refused) = plan("people", json!({ "incremental": { "column": "id" } }));
    assert_eq!(status, 422, "{refused}");
    assert!(
        refused
            .to_string()
            .contains("need a PostgreSQL, MySQL or SQL Server source"),
        "{refused}"
    );

    let _ = child.kill();
    let _ = child.wait();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
    for d in [&root, &outside, &dir] {
        let _ = std::fs::remove_dir_all(d);
    }
}
