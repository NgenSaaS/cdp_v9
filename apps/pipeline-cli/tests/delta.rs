//! Delta Lake tables as a source (E19-1): only the files the log says are current are read,
//! the ingestion plan builds the pipeline for one, and a table this reader would misread is
//! refused with the reason.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str, root: &Path) -> (Child, String) {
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

/// A Parquet file with the rows of a CSV text, written by a pipeline run.
fn parquet_from_csv(dir: &Path, csv: &str, output: &Path) {
    let input = dir.join("input.csv");
    std::fs::write(&input, csv).unwrap();
    let yaml = format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: make-parquet }}
spec:
  lifecycle: one_time
  source:
    connector: csv
    config: {{ path: '{}' }}
  transformations:
    - {{ type: filter, expression: \"1 = 1\" }}
  sink:
    connector: parquet
    config: {{ path: '{}' }}
",
        input.display(),
        output.display()
    );
    let file = dir.join("make.yaml");
    std::fs::write(&file, yaml).unwrap();
    let run = Command::new(CLI)
        .arg("run")
        .arg(&file)
        .current_dir(dir)
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env("CDP_STATE_DIR", dir.join("state"))
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );
}

fn write_log(table: &Path, version: u32, lines: &[&str]) {
    let log = table.join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    std::fs::write(log.join(format!("{version:020}.json")), lines.join("\n")).unwrap();
}

fn add(name: &str) -> String {
    json!({ "add": { "path": name, "partitionValues": {}, "size": 1, "modificationTime": 0, "dataChange": true } }).to_string()
}

/// Three data files and a two-commit log: commit 1 replaces the second file, so the rows
/// of `part-1` (Cy) are not part of the table.
fn make_table(work: &Path, table: &Path) {
    parquet_from_csv(
        work,
        "id,fn,city\n1,Ada,london\n2,Bo,oslo\n",
        &table.join("part-0.parquet"),
    );
    parquet_from_csv(
        work,
        "id,fn,city\n3,Cy,rome\n",
        &table.join("part-1.parquet"),
    );
    parquet_from_csv(
        work,
        "id,fn,city\n4,Di,paris\n",
        &table.join("part-2.parquet"),
    );
    let meta = r#"{"metaData":{"id":"t","partitionColumns":[],"configuration":{}}}"#;
    write_log(
        table,
        0,
        &[meta, &add("part-0.parquet"), &add("part-1.parquet")],
    );
    // Commit 1 replaces the second file: Cy is no longer part of the table.
    write_log(
        table,
        1,
        &[
            r#"{"remove":{"path":"part-1.parquet","dataChange":true}}"#,
            &add("part-2.parquet"),
        ],
    );
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario, read top to bottom
fn a_delta_table_loads_only_its_current_files_and_refuses_what_it_would_misread() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let pid = std::process::id();
    let schema = format!("cdp_it_delta_{pid}");
    let root = std::fs::canonicalize({
        let r = std::env::temp_dir().join(format!("cdp-delta-root-{pid}"));
        std::fs::create_dir_all(&r).unwrap();
        r
    })
    .unwrap();
    let work = std::env::temp_dir().join(format!("cdp-delta-work-{pid}"));
    std::fs::create_dir_all(&work).unwrap();
    let table = root.join("people");
    std::fs::create_dir_all(&table).unwrap();
    make_table(&work, &table);
    // A partitioned table, which this reader refuses.
    let parted = root.join("parted");
    std::fs::create_dir_all(&parted).unwrap();
    write_log(
        &parted,
        0,
        &[r#"{"metaData":{"id":"p","partitionColumns":["day"],"configuration":{}}}"#],
    );

    let (mut child, a) = serve(&url, &schema, &root);
    for (name, path) in [("lake", &table), ("lakeparted", &parted)] {
        let (status, body) = call(
            &a,
            "PUT",
            &format!("/v1/sources/{name}?workspace=acme"),
            Some(&json!({ "connector": "delta", "config": { "path": path } })),
        );
        assert_eq!(status, 201, "{body}");
    }
    let plan = |name: &str| {
        call(
            &a,
            "POST",
            &format!("/v1/sources/{name}/ingestion/plan?workspace=acme"),
            Some(&json!({
                "id_column": "id",
                "mapping": { "first_name": "fn", "city": "upper(city)" },
                "landing_secret": "landing",
            })),
        )
    };
    let run = |yaml: &str| {
        let file = work.join(format!("ingest-{}.yaml", yaml.len()));
        std::fs::write(&file, yaml).unwrap();
        Command::new(CLI)
            .arg("run")
            .arg(&file)
            .current_dir(&work)
            .env("CDP_SECRET_LANDING", &url)
            .env("CDP_EVIDENCE_DIR", work.join("evidence"))
            .env("CDP_STATE_DIR", work.join("state"))
            .output()
            .unwrap()
    };

    let (status, planned) = plan("lake");
    assert_eq!(status, 200, "{planned}");
    let yaml = planned["pipeline"].as_str().unwrap();
    assert!(yaml.contains("connector: delta"), "{yaml}");
    let out = run(yaml);
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    let landed: Vec<(String, Option<String>, Option<String>)> = db
        .query(
            &format!("SELECT profile_id, first_name, city FROM {schema}.customer_landing_acme_lake ORDER BY profile_id"),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    let row = |id: &str, name: &str, city: &str| {
        (id.to_owned(), Some(name.to_owned()), Some(city.to_owned()))
    };
    assert_eq!(
        landed,
        [
            row("1", "Ada", "LONDON"),
            row("2", "Bo", "OSLO"),
            row("4", "Di", "PARIS")
        ],
        "the removed file's rows are not read, the added one's are"
    );

    // The partitioned table is refused, with the reason, when it is run.
    let (status, planned) = plan("lakeparted");
    assert_eq!(status, 200, "{planned}");
    let out = run(planned["pipeline"].as_str().unwrap());
    assert!(!out.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        text.contains("PLAT-DELTA-001") && text.contains("partitioned"),
        "{text}"
    );

    let _ = child.kill();
    let _ = child.wait();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
    for d in [&root, &work] {
        let _ = std::fs::remove_dir_all(d);
    }
}

fn endpoint() -> Option<String> {
    let url = std::env::var("CDP_IT_S3_ENDPOINT")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_S3_ENDPOINT is required"
        );
        eprintln!("skipping: CDP_IT_S3_ENDPOINT is not set");
    }
    url
}

fn create_bucket(endpoint: &str, bucket: &str) {
    use std::io::{Read, Write};
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut stream = std::net::TcpStream::connect(authority).unwrap();
    write!(
        stream,
        "PUT /{bucket} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(
        response.starts_with("HTTP/1.1 200") || response.contains("BucketAlreadyOwnedByYou"),
        "{response}"
    );
}

#[test]
fn a_delta_table_in_object_storage_is_read_through_its_log() {
    let (Some(url), Some(endpoint)) = (
        std::env::var("CDP_IT_PG_URL")
            .ok()
            .filter(|u| !u.is_empty()),
        endpoint(),
    ) else {
        return;
    };
    let pid = std::process::id();
    let schema = format!("cdp_it_deltas3_{pid}");
    let work = std::env::temp_dir().join(format!("cdp-delta-s3-{pid}"));
    let table = work.join("table");
    std::fs::create_dir_all(&table).unwrap();
    make_table(&work, &table);
    let bucket = format!("cdp-delta-{pid}");
    create_bucket(&endpoint, &bucket);
    let storage = json!({ "storage": { "aws_endpoint": endpoint, "aws_region": "us-east-1",
        "aws_access_key_id": "cdp", "aws_secret_access_key": "cdp-secret" } });
    for entry in [
        "part-0.parquet",
        "part-1.parquet",
        "part-2.parquet",
        "_delta_log/00000000000000000000.json",
        "_delta_log/00000000000000000001.json",
    ] {
        connectors::object_io::put(
            &format!("s3://{bucket}/people/{entry}"),
            &storage,
            std::fs::read(table.join(entry)).unwrap(),
        )
        .unwrap();
    }
    let root = std::env::temp_dir().join(format!("cdp-delta-s3-root-{pid}"));
    std::fs::create_dir_all(&root).unwrap();
    let (mut child, a) = serve(&url, &schema, &root);
    let (status, body) = call(
        &a,
        "PUT",
        "/v1/sources/lake3?workspace=acme",
        Some(&json!({ "connector": "delta", "config": {
            "path": format!("s3://{bucket}/people"),
            "storage": { "aws_endpoint": endpoint, "aws_region": "us-east-1",
                "aws_access_key_id": "secret://env/CDP_IT_S3_KEY",
                "aws_secret_access_key": "secret://env/CDP_IT_S3_SECRET" } } })),
    );
    assert_eq!(status, 201, "{body}");
    let (status, planned) = call(
        &a,
        "POST",
        "/v1/sources/lake3/ingestion/plan?workspace=acme",
        Some(
            &json!({ "id_column": "id", "mapping": { "first_name": "fn" },
                      "landing_secret": "landing" }),
        ),
    );
    assert_eq!(status, 200, "{planned}");
    let file = work.join("ingest.yaml");
    std::fs::write(&file, planned["pipeline"].as_str().unwrap()).unwrap();
    let out = Command::new(CLI)
        .arg("run")
        .arg(&file)
        .current_dir(&work)
        .env("CDP_SECRET_LANDING", &url)
        .env("CDP_IT_S3_KEY", "cdp")
        .env("CDP_IT_S3_SECRET", "cdp-secret")
        .env("CDP_EVIDENCE_DIR", work.join("evidence"))
        .env("CDP_STATE_DIR", work.join("state"))
        .env("CDP_OBJECT_STAGING", work.join("staging"))
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    let names: Vec<String> = db
        .query(
            &format!(
                "SELECT first_name FROM {schema}.customer_landing_acme_lake3 ORDER BY profile_id"
            ),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(names, ["Ada", "Bo", "Di"]);
    let _ = child.kill();
    let _ = child.wait();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(&work);
    let _ = std::fs::remove_dir_all(&root);
}
