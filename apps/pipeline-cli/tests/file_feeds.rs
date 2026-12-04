//! File feeds (E5-5): wildcard CSV feeds archived after a committed load,
//! Excel to Parquet, fixed-width to `PostgreSQL`.
#![cfg(feature = "it")]

use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}_{}_{nanos}", std::process::id())
}

fn workspace(name: &str) -> (PathBuf, RunOptions) {
    let dir = std::env::temp_dir().join(unique(name));
    std::fs::create_dir_all(dir.join("inbox")).expect("dir");
    let options = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    (dir, options)
}

fn yaml(name: &str, source: &str, sink: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 * * * *' }}\n  source: {source}\n  sink: {sink}\n"
    )
}

fn pg() -> Option<(String, postgres::Client)> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url.map(|url| {
        let (client, _) = connectors::pg::connect(&url, &serde_json::Value::Null).expect("connect");
        (url, client)
    })
}

#[test]
fn wildcard_csv_feed_loads_then_archives_and_mismatched_files_are_named() {
    let Some((_, mut db)) = pg() else { return };
    let (dir, options) = workspace("feed");
    let table = unique("feed_orders");
    db.batch_execute(&format!(
        "CREATE TABLE {table} (id int4 PRIMARY KEY, amount numeric(10,2))"
    ))
    .expect("table");
    for (day, rows) in [
        ("01", "1,10\n2,20\n"),
        ("02", "3,30\n"),
        ("03", "4,40\n5,50\n"),
    ] {
        std::fs::write(
            dir.join(format!("inbox/orders-2024-03-{day}.csv")),
            format!("id,amount\n{rows}"),
        )
        .expect("file");
    }
    let source = format!(
        "{{ connector: csv, config: {{ path: '{}/inbox/orders-*.csv', archive: {{ directory: '{}/archive' }} }} }}",
        dir.display(),
        dir.display()
    );
    let sink = format!(
        "{{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {table}, keys: [id] }} }}"
    );
    let report = run_yaml_with(&yaml("feed-orders", &source, &sink), &options).expect("run");
    assert_eq!((report.rows_read, report.rows_affected), (5, 5));
    let archived = std::fs::read_dir(dir.join("archive"))
        .expect("archive")
        .count();
    assert_eq!(archived, 3, "every loaded file is archived");
    assert_eq!(
        std::fs::read_dir(dir.join("inbox")).expect("inbox").count(),
        0
    );
    let evidence = std::fs::read_to_string(report.evidence.expect("bundle").join("evidence.json"))
        .expect("json");
    assert!(
        evidence.contains("orders-2024-03-02.csv"),
        "the bundle lists archived files"
    );

    let errors =
        run_yaml_with(&yaml("feed-orders", &source, &sink), &options).expect_err("nothing to load");
    assert_eq!(errors[0].code, "PLAT-SRC-005");

    std::fs::write(dir.join("inbox/orders-a.csv"), "id,amount\n6,60\n").expect("file");
    std::fs::write(dir.join("inbox/orders-b.csv"), "id,price\n7,70\n").expect("file");
    let errors =
        run_yaml_with(&yaml("feed-orders", &source, &sink), &options).expect_err("columns differ");
    assert!(
        errors[0].message.contains("orders-b.csv"),
        "{}",
        errors[0].message
    );
    assert_eq!(
        std::fs::read_dir(dir.join("inbox")).expect("inbox").count(),
        2,
        "a failed load archives nothing"
    );
    db.batch_execute(&format!("DROP TABLE {table}"))
        .expect("drop");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn excel_to_parquet_and_fixed_width_to_postgres() {
    let (dir, options) = workspace("formats");
    let workbook = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/connectors/tests/fixtures/orders.xlsx");
    let output = dir.join("out/orders-{run_id}.parquet");
    let source = format!(
        "{{ connector: excel, config: {{ path: '{}', sheet: Orders, skip_rows: 1 }} }}",
        workbook.display()
    );
    let sink = format!(
        "{{ connector: parquet, config: {{ path: '{}' }} }}",
        output.display()
    );
    let transformations = "\n  transformations:\n    - { type: derive, fields: { amount: \"cast(amount as decimal(10,2))\" } }";
    let pipeline = yaml("excel-to-parquet", &source, &sink)
        .replace("\n  sink:", &format!("{transformations}\n  sink:"));
    let report = run_yaml_with(&pipeline, &options).expect("excel run");
    assert_eq!(report.rows_written, 3);
    let written = dir.join(format!("out/orders-{}.parquet", report.run_id));
    let batches: Vec<_> =
        connectors::formats::ParquetReader::open(&written, &serde_json::Value::Null)
            .expect("parquet")
            .map(|b| b.expect("batch"))
            .collect();
    assert_eq!(
        batches[0]
            .schema()
            .field_with_name("amount")
            .expect("amount")
            .data_type()
            .to_string(),
        "Decimal128(10, 2)"
    );

    let Some((_, mut db)) = pg() else { return };
    let table = unique("fw_people");
    db.batch_execute(&format!(
        "CREATE TABLE {table} (id int4, name text, country text)"
    ))
    .expect("table");
    std::fs::write(
        dir.join("inbox/people.txt"),
        "0001Ada       IN\n0002Bob       LK\n",
    )
    .expect("file");
    let source = format!(
        "{{ connector: fixed_width, config: {{ path: '{}/inbox/people.txt', columns: [{{ name: id, width: 4 }}, {{ name: name, width: 10 }}, {{ name: country, width: 2 }}] }} }}",
        dir.display()
    );
    let sink = format!(
        "{{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {table} }} }}"
    );
    run_yaml_with(&yaml("fixed-width", &source, &sink), &options).expect("fixed-width run");
    let name: String = db
        .query_one(&format!("SELECT name FROM {table} WHERE id = 2"), &[])
        .expect("row")
        .get(0);
    assert_eq!(name, "Bob");
    db.batch_execute(&format!("DROP TABLE {table}"))
        .expect("drop");
    let _ = std::fs::remove_dir_all(dir);
}
