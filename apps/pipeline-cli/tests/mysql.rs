//! `MySQL` and `MariaDB` connector suite (E5-2) against `docker compose --profile it`
//! (`MySQL` 8.4 in CI).
#![cfg(feature = "it")]

use mysql::prelude::Queryable;
use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use std::time::{SystemTime, UNIX_EPOCH};

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}_{}_{}", std::process::id(), nanos % 1_000_000_000)
}

fn services() -> Option<(String, mysql::Conn)> {
    let url = std::env::var("CDP_IT_MYSQL_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_MYSQL_URL is required"
        );
        eprintln!("skipping: CDP_IT_MYSQL_URL is not set");
    }
    url.map(|url| {
        let conn = connectors::mysql_io::connect(&url, &serde_json::Value::Null).expect("connect");
        (url, conn)
    })
}

fn options() -> RunOptions {
    let dir = std::env::temp_dir().join(unique("my_it"));
    RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    }
}

#[test]
fn mysql_types_incremental_upsert_and_replace() {
    let Some((_, mut db)) = services() else {
        return;
    };
    let (source, target) = (unique("my_src"), unique("my_dst"));
    db.query_drop(format!(
        "CREATE TABLE {source} (id BIGINT PRIMARY KEY, name VARCHAR(40), amount DECIMAL(12,2), big BIGINT UNSIGNED,
            ratio DOUBLE, active TINYINT(1), born DATE, seen DATETIME(6), stamped TIMESTAMP(6) NULL, doc JSON, raw VARBINARY(8))"
    ))
    .expect("source");
    db.query_drop(format!("CREATE TABLE {target} LIKE {source}"))
        .expect("target");
    db.query_drop(format!(
        "INSERT INTO {source} VALUES
           (1, 'Ada', 1234.50, 18446744073709551615, 0.25, 1, '1815-12-10', '2024-03-01 10:00:00.123456', '2024-03-01 04:30:00', '{{\"a\": 1}}', x'00ff'),
           (2, NULL, NULL, NULL, NULL, NULL, NULL, '2024-03-01 11:00:00', NULL, NULL, NULL)"
    ))
    .expect("rows");
    let pipeline = |name: &str, source_cfg: &str, sink_cfg: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 * * * *' }}\n  source: {{ connector: mysql, config: {{ url: 'secret://env/CDP_IT_MYSQL_URL', {source_cfg} }} }}\n  sink: {{ connector: mysql, config: {{ url: 'secret://env/CDP_IT_MYSQL_URL', {sink_cfg} }} }}\n"
        )
    };
    let options = options();
    let yaml = pipeline(
        "my-copy",
        &format!("table: {source}, incremental: {{ column: seen }}"),
        &format!("table: {target}, keys: [id]"),
    );
    let first = run_yaml_with(&yaml, &options).expect("first run");
    assert_eq!((first.rows_read, first.rows_affected), (2, 2));
    assert_eq!(
        first.checkpoint.as_deref(),
        Some("2024-03-01 11:00:00.000000")
    );
    let copied: Vec<(String, String, String, String, String)> = db
        .query(format!("SELECT CAST(amount AS CHAR), CAST(big AS CHAR), CAST(seen AS CHAR), CAST(stamped AS CHAR), HEX(raw) FROM {target} WHERE id = 1"))
        .expect("copied");
    assert_eq!(
        copied[0],
        (
            "1234.50".into(),
            "18446744073709551615".into(),
            "2024-03-01 10:00:00.123456".into(),
            "2024-03-01 04:30:00.000000".into(),
            "00FF".into()
        ),
        "decimals, unsigned 64-bit, microseconds, UTC timestamps and bytes survive"
    );
    let again = run_yaml_with(&yaml, &options).expect("second run");
    assert_eq!(
        (again.rows_read, again.rows_affected),
        (0, 0),
        "incremental resumes after the cursor"
    );
    db.query_drop(format!(
        "INSERT INTO {source} (id, name, seen) VALUES (3, 'Cy', '2024-03-02 00:00:00')"
    ))
    .expect("new row");
    db.query_drop(format!(
        "UPDATE {source} SET name = 'Ada L.', seen = '2024-03-03 00:00:00' WHERE id = 1"
    ))
    .expect("update");
    let third = run_yaml_with(&yaml, &options).expect("third run");
    assert_eq!(
        (third.rows_read, third.rows_affected),
        (2, 2),
        "one insert, one update"
    );
    let name: Option<String> = db
        .query_first(format!("SELECT name FROM {target} WHERE id = 1"))
        .expect("name");
    assert_eq!(name.as_deref(), Some("Ada L."));

    let bad = pipeline(
        "my-bad",
        "query: \"SELECT 'x' AS id\"",
        &format!("table: {target}, keys: [id]"),
    );
    let errors = run_yaml_with(&bad, &options).expect_err("bad id");
    assert!(
        errors[0].message.contains("column id") || errors[0].message.contains("cannot be stored"),
        "{}",
        errors[0].message
    );
    assert!(
        !errors[0].message.contains("'x'"),
        "the value is never shown"
    );

    let replace = pipeline(
        "my-replace",
        &format!("query: \"SELECT id, name FROM {source} WHERE id = 3\""),
        &format!("table: {target}, mode: replace"),
    );
    run_yaml_with(&replace, &options).expect("replace");
    let count: Option<i64> = db
        .query_first(format!("SELECT COUNT(*) FROM {target}"))
        .expect("count");
    assert_eq!(count, Some(1), "replace leaves only the new rows");
    db.query_drop(format!("DROP TABLE {source}, {target}"))
        .expect("drop");
}

#[test]
fn mysql_update_mode_create_table_and_a_csv_file_writer() {
    let Some((_, mut db)) = services() else {
        return;
    };
    let (source, made, existing) = (unique("my_s"), unique("my_made"), unique("my_ex"));
    db.query_drop(format!(
        "CREATE TABLE {source} (id BIGINT PRIMARY KEY, name VARCHAR(40), amount DECIMAL(12,2), seen DATETIME(6))"
    ))
    .expect("source");
    db.query_drop(format!(
        "INSERT INTO {source} VALUES (1, 'Ada', 10.50, '2024-03-01 10:00:00'), (2, 'Bob', NULL, NULL), (3, 'Cy', 3.00, '2024-03-02 00:00:00')"
    ))
    .expect("rows");
    let pipeline = |name: &str, sink: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 * * * *' }}\n  source: {{ connector: mysql, config: {{ url: 'secret://env/CDP_IT_MYSQL_URL', table: {source} }} }}\n  sink: {sink}\n"
        )
    };
    let options = options();

    // create_table: the table is made from the columns, keys become the primary key.
    let create = pipeline(
        "my-create",
        &format!(
            "{{ connector: mysql, config: {{ url: 'secret://env/CDP_IT_MYSQL_URL', table: {made}, keys: [id], create_table: true }} }}"
        ),
    );
    let report = run_yaml_with(&create, &options).expect("create run");
    assert_eq!((report.rows_read, report.rows_affected), (3, 3));
    let key: Option<String> = db
        .query_first(format!(
            "SELECT column_name FROM information_schema.key_column_usage WHERE table_schema = DATABASE() AND table_name = '{made}' AND constraint_name = 'PRIMARY'"
        ))
        .expect("key");
    assert_eq!(key.as_deref(), Some("id"));
    run_yaml_with(&create, &options).expect("create again over the existing table");
    let count: Option<i64> = db
        .query_first(format!("SELECT COUNT(*) FROM {made}"))
        .expect("count");
    assert_eq!(count, Some(3), "a second run adds nothing");

    // update: only rows already there change; absent keys are not inserted.
    db.query_drop(format!("CREATE TABLE {existing} LIKE {source}"))
        .expect("existing");
    db.query_drop(format!(
        "INSERT INTO {existing} VALUES (1, 'old', 0.00, NULL), (9, 'keep', 1.00, NULL)"
    ))
    .expect("existing rows");
    let update = pipeline(
        "my-update",
        &format!(
            "{{ connector: mysql, config: {{ url: 'secret://env/CDP_IT_MYSQL_URL', table: {existing}, keys: [id], mode: update }} }}"
        ),
    );
    run_yaml_with(&update, &options).expect("update run");
    let rows: Vec<(i64, String)> = db
        .query(format!("SELECT id, name FROM {existing} ORDER BY id"))
        .expect("rows");
    assert_eq!(
        rows,
        vec![(1, "Ada".into()), (9, "keep".into())],
        "row 1 updated, row 9 untouched, rows 2 and 3 not inserted"
    );
    let no_keys = pipeline(
        "my-update-bad",
        &format!(
            "{{ connector: mysql, config: {{ url: 'secret://env/CDP_IT_MYSQL_URL', table: {existing}, mode: update }} }}"
        ),
    );
    assert!(
        run_yaml_with(&no_keys, &options).is_err(),
        "update needs keys"
    );

    // csv file writer
    let dir = std::env::temp_dir().join(unique("my_csv"));
    let csv = pipeline(
        "my-csv",
        &format!(
            "{{ connector: csv, config: {{ path: '{}/out-{{run_id}}.csv' }} }}",
            dir.display()
        ),
    );
    let report = run_yaml_with(&csv, &options).expect("csv run");
    assert_eq!(report.rows_affected, 3);
    let file = std::fs::read_dir(&dir)
        .expect("dir")
        .next()
        .expect("one file")
        .expect("entry")
        .path();
    let text = std::fs::read_to_string(file).expect("read");
    assert!(
        text.starts_with("id,name,amount,seen\n1,Ada,10.50,"),
        "{text}"
    );
    assert_eq!(text.lines().count(), 4);
}
