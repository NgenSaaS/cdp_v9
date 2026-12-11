//! Integration tests against `docker compose --profile it` (E0-4).
//!
//! Run with:
//!   docker compose --profile it up -d --wait
//!   set -a; . infra/it.env; set +a
//!   cargo test -p pipeline-cli --features it
//!
//! A test whose service URL is unset is skipped, unless `CDP_IT_REQUIRE_ALL=1`
//! (as in CI), which turns a missing URL into a failure.
#![cfg(feature = "it")]

use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn service_url(var: &str) -> Option<String> {
    match std::env::var(var) {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
                "{var} is required when CDP_IT_REQUIRE_ALL=1"
            );
            eprintln!("skipping: {var} is not set");
            None
        }
    }
}

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    format!("{prefix}_{}_{nanos}", std::process::id())
}

struct Scratch(std::path::PathBuf);
impl Scratch {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(unique("cdp_it"));
        std::fs::create_dir_all(&dir).expect("scratch dir");
        Self(dir)
    }
    fn write(&self, name: &str, body: &str) -> String {
        let path = self.0.join(name);
        std::fs::write(&path, body).expect("write scratch file");
        path.display().to_string()
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn pipeline(csv: &str, table: &str, keys: &str) -> String {
    // Tests run in parallel and share a state directory: one lease per table.
    let name = table.replace('_', "-");
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: it-load-{name} }}\nspec:\n  solution: one-time-ingestion\n  source:\n    connector: csv\n    config: {{ path: '{csv}' }}\n  transformations:\n    - {{ type: filter, field: status, value: ACTIVE }}\n    - type: project\n      mapping: {{ id: id, name: name }}\n  sink:\n    connector: postgresql\n    config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {table}, mode: upsert, keys: [{keys}] }}\n"
    )
}

#[test]
fn postgres_load_is_idempotent_and_upserts() {
    let Some(url) = service_url("CDP_IT_PG_URL") else {
        return;
    };
    let (mut client, _) = connectors::pg::connect(&url, &serde_json::Value::Null).expect("connect");
    let table = unique("it_people");
    client
        .batch_execute(&format!(
            "CREATE TABLE {table} (id TEXT PRIMARY KEY, name TEXT NOT NULL)"
        ))
        .expect("create table");

    let scratch = Scratch::new();
    let csv = scratch.write(
        "people.csv",
        "id,name,status\n1,Ada,ACTIVE\n2,Bob,LEFT\n3,Cy,ACTIVE\n",
    );
    let yaml = pipeline(&csv, &table, "id");

    let first = pipeline_cli::run_yaml(&yaml).expect("first run");
    assert_eq!((first.rows_read, first.rows_written), (3, 2));
    let rerun = pipeline_cli::run_yaml(&yaml).expect("rerun");
    assert_eq!(rerun.rows_written, 2);
    let count: i64 = client
        .query_one(&format!("SELECT count(*) FROM {table}"), &[])
        .expect("count")
        .get(0);
    assert_eq!(count, 2, "a rerun must not duplicate rows");

    scratch.write("people.csv", "id,name,status\n1,Ada L.,ACTIVE\n");
    pipeline_cli::run_yaml(&yaml).expect("update run");
    let name: String = client
        .query_one(&format!("SELECT name FROM {table} WHERE id = '1'"), &[])
        .expect("select")
        .get(0);
    assert_eq!(name, "Ada L.", "upsert updates existing keys");

    client
        .batch_execute(&format!("DROP TABLE {table}"))
        .expect("drop table");
}

#[test]
fn postgres_sink_rejects_unknown_conflict_key_before_writing() {
    let Some(_) = service_url("CDP_IT_PG_URL") else {
        return;
    };
    let scratch = Scratch::new();
    let csv = scratch.write("people.csv", "id,name,status\n1,Ada,ACTIVE\n");
    let errors = pipeline_cli::run_yaml(&pipeline(&csv, &unique("it_never"), "missing_key"))
        .expect_err("unknown key must fail");
    assert_ne!(errors, Vec::<platform_core::Diagnostic>::new());
}

/// Every Compose service accepts TCP connections, so connector suites added in
/// R1 (`MySQL`, SQL Server, object storage, NATS) have their infrastructure.
#[test]
fn integration_services_are_reachable() {
    for var in [
        "CDP_IT_PG_URL",
        "CDP_IT_MYSQL_URL",
        "CDP_IT_MSSQL_URL",
        "CDP_IT_S3_ENDPOINT",
        "CDP_IT_NATS_URL",
    ] {
        let Some(url) = service_url(var) else {
            continue;
        };
        let address = host_port(&url).unwrap_or_else(|| panic!("{var} has no host:port"));
        let socket = address
            .to_socket_addrs()
            .ok()
            .and_then(|mut it| it.next())
            .unwrap_or_else(|| panic!("{var}: cannot resolve {address}"));
        TcpStream::connect_timeout(&socket, Duration::from_secs(5))
            .unwrap_or_else(|e| panic!("{var}: {address} unreachable: {e}"));
    }
}

/// Extracts `host:port` from a URL or an ADO-style `server=tcp:host,port` string.
fn host_port(url: &str) -> Option<String> {
    if let Some(rest) = url.split("server=tcp:").nth(1) {
        let server = rest.split(';').next()?;
        return Some(server.replacen(',', ":", 1));
    }
    let rest = url.split("://").nth(1)?;
    let authority = rest.split(['/', '?']).next()?;
    Some(authority.rsplit('@').next()?.to_owned())
}
