//! `MySQL`, SQL Server and SFTP sources in the ingestion generator (E19-1): each is planned,
//! registered, run and landed like a `PostgreSQL` table, against the services of
//! `docker compose --profile it`. A source that is not readable is refused with what to do.
#![cfg(feature = "it")]
use mysql::prelude::Queryable;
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
        .env("CDP_SECRET_LANDING", url)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    stderr.read_line(&mut line).unwrap();
    // Keep reading, so the server never writes to a closed pipe and a failure shows its log.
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

/// Registers the source, plans (and registers) its ingestion, runs the pipeline with the
/// command line and returns the landed rows as `profile_id, first_name, city`.
fn plan_and_run(
    a: &str,
    pg: &str,
    schema: &str,
    name: &str,
    connector: &str,
    config: &Value,
    extra: &Value,
) -> Vec<(String, Option<String>, Option<String>)> {
    let (status, body) = call(
        a,
        "PUT",
        &format!("/v1/sources/{name}?workspace=acme"),
        Some(&json!({ "connector": connector, "config": config })),
    );
    assert_eq!(status, 201, "{body}");
    let mut body = json!({
        "id_column": "id",
        "mapping": { "first_name": "fn", "city": "upper(city)" },
        "landing_secret": "landing",
        "register": true,
    });
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    let (status, planned) = call(
        a,
        "POST",
        &format!("/v1/sources/{name}/ingestion/plan?workspace=acme"),
        Some(&body),
    );
    assert_eq!(status, 200, "{planned}");
    assert_eq!(planned["registered"]["name"], format!("ingest-acme-{name}"));
    let yaml = planned["pipeline"].as_str().unwrap();
    assert!(yaml.contains(&format!("connector: {connector}")), "{yaml}");
    assert!(!yaml.contains("platform:platform"), "{yaml}");
    let dir = std::env::temp_dir().join(format!("cdp-remote-run-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("ingest.yaml");
    std::fs::write(&file, yaml).unwrap();
    let run = Command::new(CLI)
        .arg("run")
        .arg(&file)
        .current_dir(&dir)
        .env("CDP_SECRET_LANDING", pg)
        .envs(std::env::vars().filter(|(k, _)| k.starts_with("CDP_IT_")))
        .env("CDP_IT_S3_KEY", "cdp")
        .env("CDP_IT_S3_SECRET", "cdp-secret")
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );
    let _ = std::fs::remove_dir_all(&dir);
    let mut db = connectors::pg::connect(pg, &Value::Null).unwrap().0;
    db.query(
        &format!("SELECT profile_id, first_name, city FROM {schema}.customer_landing_acme_{name} ORDER BY profile_id"),
        &[],
    )
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1), r.get(2)))
    .collect()
}

fn expected() -> Vec<(String, Option<String>, Option<String>)> {
    [("1", "Ada", "LONDON"), ("2", "Bo", "OSLO")]
        .map(|(a, b, c)| (a.to_owned(), Some(b.to_owned()), Some(c.to_owned())))
        .to_vec()
}

fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", std::process::id())
}

#[test]
fn a_mysql_table_is_planned_run_and_landed() {
    let (Some(url), Some(pg)) = (required("CDP_IT_MYSQL_URL"), required("CDP_IT_PG_URL")) else {
        return;
    };
    let table = unique("ing_my");
    let mut db = mysql::Conn::new(mysql::Opts::from_url(&url).unwrap()).unwrap();
    db.query_drop(format!(
        "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, fn VARCHAR(40), city VARCHAR(40), updated_at DATETIME NOT NULL)"
    ))
    .unwrap();
    db.query_drop(format!(
        "INSERT INTO {table} VALUES (1, 'Ada', 'london', '2026-01-01 00:00:00'), (2, 'Bo', 'oslo', '2026-01-02 00:00:00')"
    ))
    .unwrap();
    let schema = unique("cdp_it_ri_my");
    let (mut child, a) = serve(&pg, &schema);
    let source = "mysql_shop";
    let config = json!({ "url": "secret://env/CDP_IT_MYSQL_URL", "table": table });
    let got = plan_and_run(&a, &pg, &schema, source, "mysql", &config, &json!({}));
    assert_eq!(got, expected());
    // An incremental plan on the same kind of source is allowed, and upserts by profile id.
    let (status, planned) = call(
        &a,
        "POST",
        &format!("/v1/sources/{source}/ingestion/plan?workspace=acme"),
        Some(
            &json!({ "id_column": "id", "mapping": { "first_name": "fn" },
                      "incremental": { "column": "updated_at" } }),
        ),
    );
    assert_eq!(status, 200, "{planned}");
    let yaml = planned["pipeline"].as_str().unwrap();
    assert!(
        yaml.contains("updated_at") && yaml.contains("upsert"),
        "{yaml}"
    );
    // A source with no table cannot be loaded, and says so.
    call(
        &a,
        "PUT",
        "/v1/sources/notable?workspace=acme",
        Some(
            &json!({ "connector": "mysql", "config": { "url": "secret://env/CDP_IT_MYSQL_URL" } }),
        ),
    );
    let (status, refused) = call(
        &a,
        "POST",
        "/v1/sources/notable/ingestion/plan?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": { "first_name": "fn" } })),
    );
    assert_eq!(status, 422, "{refused}");
    assert!(
        refused.to_string().contains("configured table"),
        "{refused}"
    );
    let _ = child.kill();
    let _ = child.wait();
    db.query_drop(format!("DROP TABLE {table}")).unwrap();
    connectors::pg::connect(&pg, &Value::Null)
        .unwrap()
        .0
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn a_sql_server_table_is_planned_run_and_landed() {
    let (Some(url), Some(pg)) = (required("CDP_IT_MSSQL_URL"), required("CDP_IT_PG_URL")) else {
        return;
    };
    let table = unique("ing_ms");
    let mut db = connectors::sqlserver_io::connect(&url, &Value::Null).unwrap();
    db.execute(&format!(
        "CREATE TABLE dbo.{table} (id BIGINT NOT NULL PRIMARY KEY, fn NVARCHAR(40), city NVARCHAR(40), updated_at DATETIME2 NOT NULL)"
    ))
    .unwrap();
    db.execute(&format!(
        "INSERT INTO dbo.{table} VALUES (1, N'Ada', N'london', '2026-01-01'), (2, N'Bo', N'oslo', '2026-01-02')"
    ))
    .unwrap();
    let schema = unique("cdp_it_ri_ms");
    let (mut child, a) = serve(&pg, &schema);
    let source = "erp_orders";
    let config = json!({ "url": "secret://env/CDP_IT_MSSQL_URL", "table": format!("dbo.{table}") });
    let got = plan_and_run(&a, &pg, &schema, source, "sqlserver", &config, &json!({}));
    assert_eq!(got, expected());
    let (status, planned) = call(
        &a,
        "POST",
        &format!("/v1/sources/{source}/ingestion/plan?workspace=acme"),
        Some(
            &json!({ "id_column": "id", "mapping": { "first_name": "fn" },
                      "incremental": { "column": "updated_at" } }),
        ),
    );
    assert_eq!(status, 200, "{planned}");
    assert!(
        planned["pipeline"].as_str().unwrap().contains("upsert"),
        "{planned}"
    );
    let _ = child.kill();
    let _ = child.wait();
    db.execute(&format!("DROP TABLE dbo.{table}")).unwrap();
    connectors::pg::connect(&pg, &Value::Null)
        .unwrap()
        .0
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn an_sftp_file_is_planned_run_and_landed_and_is_loaded_in_full() {
    let (Some(url), Some(pg), Some(key_file), Some(root)) = (
        required("CDP_IT_SFTP_URL"),
        required("CDP_IT_PG_URL"),
        required("CDP_IT_SFTP_HOST_KEY_FILE"),
        required("CDP_IT_SFTP_ROOT"),
    ) else {
        return;
    };
    let path = if std::path::Path::new(&key_file).is_absolute() {
        std::path::PathBuf::from(&key_file)
    } else {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(&key_file)
    };
    let host_key = std::fs::read_to_string(path).unwrap().trim().to_owned();
    let directory = format!("{root}/{}", unique("ing_sftp"));
    let session = connectors::sftp_io::connect(&url, &json!({ "host_key": host_key })).unwrap();
    session.mkdir_all(&directory);
    session
        .put(
            &format!("{directory}/people.csv"),
            b"id,fn,city\n1,Ada,london\n2,Bo,oslo\n",
        )
        .unwrap();
    let schema = unique("cdp_it_ri_sftp");
    let (mut child, a) = serve(&pg, &schema);
    let config = json!({ "url": "secret://env/CDP_IT_SFTP_URL", "host_key": host_key,
                         "path": format!("{directory}/people.csv") });
    let got = plan_and_run(&a, &pg, &schema, "drop", "sftp", &config, &json!({}));
    assert_eq!(got, expected());
    // A file whose name does not say its format is refused until the source names one.
    call(
        &a,
        "PUT",
        "/v1/sources/odd?workspace=acme",
        Some(
            &json!({ "connector": "sftp", "config": { "url": "secret://env/CDP_IT_SFTP_URL",
                     "host_key": host_key, "path": format!("{directory}/people.dat") } }),
        ),
    );
    let (status, refused) = call(
        &a,
        "POST",
        "/v1/sources/odd/ingestion/plan?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": { "first_name": "fn" } })),
    );
    assert_eq!(status, 422, "{refused}");
    assert!(refused.to_string().contains("file format"), "{refused}");
    // A file is loaded in full.
    let (status, refused) = call(
        &a,
        "POST",
        "/v1/sources/drop/ingestion/plan?workspace=acme",
        Some(
            &json!({ "id_column": "id", "mapping": { "first_name": "fn" },
                      "incremental": { "column": "id" } }),
        ),
    );
    assert_eq!(status, 422, "{refused}");
    assert!(refused.to_string().contains("loaded in full"), "{refused}");
    let _ = child.kill();
    let _ = child.wait();
    connectors::pg::connect(&pg, &Value::Null)
        .unwrap()
        .0
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

/// Creates a bucket; the test stores accept anonymous bucket creation.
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

/// The S3-compatible stores the test runs against: the CI store, and `RustFS` when its
/// optional profile is up (`CDP_IT_RUSTFS_ENDPOINT`).
fn object_endpoints() -> Vec<(String, String)> {
    let mut found = Vec::new();
    for (label, var) in [
        ("s3", "CDP_IT_S3_ENDPOINT"),
        ("rustfs", "CDP_IT_RUSTFS_ENDPOINT"),
    ] {
        if let Some(endpoint) = std::env::var(var).ok().filter(|u| !u.is_empty()) {
            found.push((label.to_owned(), endpoint));
        }
    }
    found
}

#[test]
fn an_object_store_file_is_planned_run_and_landed_and_a_literal_key_is_refused() {
    let Some(pg) = required("CDP_IT_PG_URL") else {
        return;
    };
    let stores = object_endpoints();
    if stores.is_empty() {
        required("CDP_IT_S3_ENDPOINT");
        return;
    }
    for (label, endpoint) in stores {
        let id = std::process::id();
        let bucket = format!("cdp-ing-{label}-{id}");
        create_bucket(&endpoint, &bucket);
        let literal = json!({ "storage": { "aws_endpoint": endpoint, "aws_region": "us-east-1",
            "aws_access_key_id": "cdp", "aws_secret_access_key": "cdp-secret" } });
        connectors::object_io::put(
            &format!("s3://{bucket}/in/people.csv"),
            &literal,
            b"id,fn,city\n1,Ada,london\n2,Bo,oslo\n".to_vec(),
        )
        .unwrap();
        let schema = unique(&format!("cdp_it_ri_{label}"));
        let (mut child, a) = serve(&pg, &schema);
        let config = json!({ "path": format!("s3://{bucket}/in/people.csv"), "storage": {
            "aws_endpoint": endpoint, "aws_region": "us-east-1",
            "aws_access_key_id": "secret://env/CDP_IT_S3_KEY",
            "aws_secret_access_key": "secret://env/CDP_IT_S3_SECRET" } });
        let name = format!("lake_{label}");
        let got = plan_and_run(&a, &pg, &schema, &name, "csv", &config, &json!({}));
        assert_eq!(got, expected(), "{label}");
        // A key written into the source is refused, either when the source is saved or when
        // the plan would store and show it; the value is never echoed.
        let (saved, saved_body) = call(
            &a,
            "PUT",
            "/v1/sources/leaky?workspace=acme",
            Some(&json!({ "connector": "csv", "config": {
                "path": format!("s3://{bucket}/in/people.csv"), "storage": literal["storage"] } })),
        );
        let refused = if saved == 201 {
            let (status, refused) = call(
                &a,
                "POST",
                "/v1/sources/leaky/ingestion/plan?workspace=acme",
                Some(&json!({ "id_column": "id", "mapping": { "first_name": "fn" } })),
            );
            assert_eq!(status, 422, "{refused}");
            assert!(
                refused.to_string().contains("secret reference"),
                "{refused}"
            );
            refused
        } else {
            assert_eq!(saved, 422, "{saved_body}");
            saved_body
        };
        assert!(!refused.to_string().contains("cdp-secret"), "{refused}");
        let _ = child.kill();
        let _ = child.wait();
        connectors::pg::connect(&pg, &Value::Null)
            .unwrap()
            .0
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .unwrap();
    }
}
