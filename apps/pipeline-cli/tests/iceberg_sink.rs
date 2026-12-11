//! The Iceberg sink (E12-2): the table is written through the platform and
//! read back with `PyIceberg`, an independent implementation of the format.
#![cfg(feature = "iceberg")]

use std::path::{Path, PathBuf};
use std::process::Command;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-iceberg-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("wh")).unwrap();
    std::fs::File::create(dir.join("catalog.db")).unwrap();
    dir
}

fn pipeline(dir: &Path) -> PathBuf {
    let path = dir.join("p.yaml");
    std::fs::write(
        &path,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: to-iceberg }}
spec:
  lifecycle: one_time
  source: {{ connector: csv, config: {{ path: '{d}/in.csv' }} }}
  sink:
    connector: iceberg
    config:
      url: 'sqlite:{d}/catalog.db'
      table: sales.orders
      catalog: {{ type: sql, name: lake, warehouse: 'file://{d}/wh' }}
",
            d = dir.display()
        ),
    )
    .unwrap();
    path
}

fn run(dir: &Path, file: &Path) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["run", file.to_str().unwrap()])
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap()
}

fn text(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// Reads the table with `PyIceberg`: (rows, column names, snapshot count), or
/// None when `PyIceberg` is not installed.
fn read_back(dir: &Path) -> Option<serde_json::Value> {
    let script = format!(
        "import json\nfrom pyiceberg.catalog.sql import SqlCatalog\nc = SqlCatalog('lake', uri='sqlite:///{d}/catalog.db', warehouse='file://{d}/wh')\nt = c.load_table('sales.orders')\nrows = t.scan().to_arrow().to_pylist()\nprint(json.dumps({{'rows': rows, 'columns': [f.name for f in t.schema().fields], 'snapshots': len(t.snapshots())}}))\n",
        d = dir.display()
    );
    let out = Command::new("python3")
        .args(["-c", &script])
        .output()
        .ok()?;
    if !out.status.success() {
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(
            error.contains("No module named"),
            "PyIceberg failed: {error}"
        );
        return None;
    }
    serde_json::from_slice(&out.stdout).ok()
}

#[test]
fn rows_arrive_in_one_snapshot_and_new_columns_are_added() {
    let dir = scratch("evolve");
    let file = pipeline(&dir);
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n3,edsger\n").unwrap();
    let first = run(&dir, &file);
    assert!(first.status.success(), "{}", text(&first));
    let Some(table) = read_back(&dir) else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "PyIceberg is required: pip install pyiceberg sqlalchemy pyarrow"
        );
        eprintln!("skipping the read-back: PyIceberg is not installed");
        return;
    };
    assert_eq!(table["rows"].as_array().unwrap().len(), 3, "{table}");
    assert_eq!(table["snapshots"], 1);
    assert_eq!(table["columns"], serde_json::json!(["id", "name"]));

    // A second run with an extra column: added as optional, old rows null.
    std::fs::write(
        dir.join("in.csv"),
        "id,name,team\n4,barbara,a\n5,donald,b\n",
    )
    .unwrap();
    let second = run(&dir, &file);
    assert!(second.status.success(), "{}", text(&second));
    let table = read_back(&dir).unwrap();
    assert_eq!(table["snapshots"], 2, "{table}");
    assert_eq!(table["columns"], serde_json::json!(["id", "name", "team"]));
    let rows = table["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 5, "{table}");
    let team_of = |id: &str| {
        rows.iter()
            .find(|r| r["id"] == id)
            .map(|r| r["team"].clone())
            .unwrap()
    };
    assert_eq!(team_of("1"), serde_json::Value::Null);
    assert_eq!(team_of("5"), serde_json::json!("b"));
}

#[test]
fn a_bad_configuration_is_refused_before_anything_is_written() {
    let dir = scratch("config");
    let file = pipeline(&dir);
    std::fs::write(dir.join("in.csv"), "id\n1\n").unwrap();
    let broken = std::fs::read_to_string(&file)
        .unwrap()
        .replace("table: sales.orders", "table: orders");
    std::fs::write(&file, broken).unwrap();
    let output = run(&dir, &file);
    assert!(!output.status.success());
    assert!(text(&output).contains("PLAT-ICE-001"), "{}", text(&output));
}

/// The same table with the catalog in `PostgreSQL` (the shared, production-shaped
/// catalog), when the integration database is available.
#[test]
fn a_postgresql_catalog_holds_the_table() {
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
    let dir = scratch("pgcatalog");
    let file = pipeline(&dir);
    let yaml = std::fs::read_to_string(&file)
        .unwrap()
        .replace(
            &format!("url: 'sqlite:{}/catalog.db'", dir.display()),
            "url: 'secret://env/CDP_IT_PG_URL'",
        )
        .replace(
            "table: sales.orders",
            &format!("table: ice{}.orders", std::process::id()),
        );
    std::fs::write(&file, yaml).unwrap();
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["run", file.to_str().unwrap()])
        .env("CDP_ALLOW_INSECURE_TLS", "1")
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", text(&output));
    let script = format!(
        "import json\nfrom pyiceberg.catalog.sql import SqlCatalog\nc = SqlCatalog('lake', uri='{}', warehouse='file://{}/wh')\nt = c.load_table('ice{}.orders')\nprint(json.dumps(len(t.scan().to_arrow().to_pylist())))\n",
        url.replacen("postgres://", "postgresql+psycopg2://", 1),
        dir.display(),
        std::process::id()
    );
    let read = Command::new("python3")
        .args(["-c", &script])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&read.stderr);
    if stderr.contains("No module named") {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{stderr}"
        );
        return;
    }
    assert!(read.status.success(), "{stderr}");
    assert_eq!(String::from_utf8_lossy(&read.stdout).trim(), "2");
}

/// A REST catalog (docker compose `iceberg-rest`), read back through the same
/// catalog by `PyIceberg`.
#[test]
fn a_rest_catalog_holds_the_table() {
    let (Some(rest), Some(warehouse)) = (
        std::env::var("CDP_IT_ICEBERG_REST_URL")
            .ok()
            .filter(|u| !u.is_empty()),
        std::env::var("CDP_IT_ICEBERG_WAREHOUSE")
            .ok()
            .filter(|u| !u.is_empty()),
    ) else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_ICEBERG_REST_URL is required"
        );
        return;
    };
    let dir = scratch("rest");
    let namespace = format!("rest{}", std::process::id());
    let file = dir.join("p.yaml");
    std::fs::write(
        &file,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: to-iceberg-rest }}
spec:
  lifecycle: one_time
  source: {{ connector: csv, config: {{ path: '{d}/in.csv' }} }}
  sink:
    connector: iceberg
    config:
      url: secret://env/CDP_IT_ICEBERG_REST_URL
      table: {namespace}.orders
      catalog: {{ type: rest, name: restlake, warehouse: 'file://{warehouse}' }}
",
            d = dir.display()
        ),
    )
    .unwrap();
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n3,edsger\n").unwrap();
    let output = run(&dir, &file);
    assert!(output.status.success(), "{}", text(&output));
    let script = format!(
        "import json\nfrom pyiceberg.catalog import load_catalog\nc = load_catalog('r', type='rest', uri='{rest}')\nt = c.load_table('{namespace}.orders')\nprint(len(t.scan().to_arrow().to_pylist()))\n"
    );
    let read = Command::new("python3")
        .args(["-c", &script])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&read.stderr);
    if stderr.contains("No module named") {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{stderr}"
        );
        return;
    }
    assert!(read.status.success(), "{stderr}");
    assert_eq!(String::from_utf8_lossy(&read.stdout).trim(), "3");
}
