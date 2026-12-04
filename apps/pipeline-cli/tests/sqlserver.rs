//! `SQL Server` connector suite (E5-3) against `docker compose --profile it`
//! (`SQL Server` 2022 in CI).
#![cfg(feature = "it")]

use connectors::sqlserver_io::{Connection, connect};
use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use std::time::{SystemTime, UNIX_EPOCH};

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}_{}_{}", std::process::id(), nanos % 1_000_000_000)
}

fn services() -> Option<Connection> {
    let url = std::env::var("CDP_IT_MSSQL_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_MSSQL_URL is required"
        );
        eprintln!("skipping: CDP_IT_MSSQL_URL is not set");
    }
    url.map(|url| connect(&url, &serde_json::Value::Null).expect("connect"))
}

fn options() -> RunOptions {
    let dir = std::env::temp_dir().join(unique("ms_it"));
    RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    }
}

fn one(db: &mut Connection, sql: &str) -> Vec<Option<String>> {
    db.query_text(sql)
        .expect("query")
        .into_iter()
        .next()
        .expect("a row")
}

#[test]
#[allow(clippy::too_many_lines)] // one end-to-end scenario
fn sqlserver_types_incremental_upsert_and_replace() {
    let Some(mut db) = services() else {
        return;
    };
    let (source, target) = (unique("ms_src"), unique("ms_dst"));
    let columns = "id BIGINT PRIMARY KEY, name NVARCHAR(40), amount DECIMAL(12,2), price MONEY,
        ratio FLOAT, active BIT, born DATE, seen DATETIME2(6), stamped DATETIMEOFFSET(6),
        legacy DATETIME, raw VARBINARY(8), tag UNIQUEIDENTIFIER, at TIME(3)";
    db.execute(&format!("CREATE TABLE {source} ({columns})"))
        .expect("source");
    db.execute(&format!(
        "CREATE TABLE {target} ({})",
        columns.replace("id BIGINT PRIMARY KEY", "id BIGINT IDENTITY PRIMARY KEY")
    ))
    .expect("target");
    db.execute(&format!(
        "INSERT INTO {source} VALUES
           (1, N'Ada', 1234.50, 99.9999, 0.25, 1, '1815-12-10', '2024-03-01 10:00:00.123456',
            '2024-03-01 10:00:00 +05:30', '2024-03-01 10:00:00.003', 0x00ff,
            '6F9619FF-8B86-D011-B42D-00C04FC964FF', '13:45:30.250'),
           (2, NULL, NULL, NULL, NULL, NULL, NULL, '2024-03-01 11:00:00', NULL, NULL, NULL, NULL, NULL)"
    ))
    .expect("rows");
    let pipeline = |name: &str, source_cfg: &str, sink_cfg: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 * * * *' }}\n  source: {{ connector: sqlserver, config: {{ url: 'secret://env/CDP_IT_MSSQL_URL', {source_cfg} }} }}\n  sink: {{ connector: sqlserver, config: {{ url: 'secret://env/CDP_IT_MSSQL_URL', {sink_cfg} }} }}\n"
        )
    };
    let options = options();
    let yaml = pipeline(
        "ms-copy",
        &format!("table: {source}, incremental: {{ column: seen }}"),
        &format!("table: {target}, keys: [id]"),
    );
    // Explicit values for an IDENTITY key are refused (a documented limitation).
    let refused = run_yaml_with(&yaml, &options).expect_err("identity target");
    assert!(
        refused[0].message.contains("SQL Server error"),
        "{}",
        refused[0].message
    );
    db.execute(&format!("DROP TABLE {target}")).expect("drop");
    db.execute(&format!("CREATE TABLE {target} ({columns})"))
        .expect("target");

    let first = run_yaml_with(&yaml, &options).expect("first run");
    assert_eq!((first.rows_read, first.rows_affected), (2, 2));
    assert_eq!(
        first.checkpoint.as_deref(),
        Some("2024-03-01 11:00:00.000000")
    );
    let copied = one(
        &mut db,
        &format!(
            "SELECT CAST(amount AS varchar(20)), CONVERT(varchar(20), price, 2),
                CONVERT(varchar(30), seen, 121), CONVERT(varchar(19), stamped, 120) + ' ' + CAST(DATEPART(TZOFFSET, stamped) AS varchar(5)),
                CONVERT(varchar(30), legacy, 121), CONVERT(varchar(20), raw, 2),
                CAST(tag AS varchar(40)), CONVERT(varchar(20), at, 114), CAST(active AS varchar(1))
             FROM {target} WHERE id = 1"
        ),
    );
    assert_eq!(
        copied,
        [
            "1234.50",
            "99.9999",
            "2024-03-01 10:00:00.123456",
            "2024-03-01 04:30:00 0",
            "2024-03-01 10:00:00.003",
            "00FF",
            "6F9619FF-8B86-D011-B42D-00C04FC964FF",
            "13:45:30:250",
            "1",
        ]
        .map(|v| Some(v.to_owned())),
        "decimals, money, microseconds, offsets as UTC, legacy datetime, bytes, GUIDs and time survive"
    );
    let again = run_yaml_with(&yaml, &options).expect("second run");
    assert_eq!(
        (again.rows_read, again.rows_affected),
        (0, 0),
        "incremental resumes after the cursor"
    );
    db.execute(&format!(
        "INSERT INTO {source} (id, name, seen) VALUES (3, N'Cy', '2024-03-02 00:00:00')"
    ))
    .expect("new row");
    db.execute(&format!(
        "UPDATE {source} SET name = N'Ada L.', seen = '2024-03-03 00:00:00' WHERE id = 1"
    ))
    .expect("update");
    let third = run_yaml_with(&yaml, &options).expect("third run");
    assert_eq!(
        (third.rows_read, third.rows_affected),
        (2, 2),
        "one insert, one update"
    );
    assert_eq!(
        one(&mut db, &format!("SELECT name FROM {target} WHERE id = 1")),
        [Some("Ada L.".to_owned())]
    );

    let bad = pipeline(
        "ms-bad",
        "query: \"SELECT 'x' AS id\"",
        &format!("table: {target}, keys: [id]"),
    );
    let errors = run_yaml_with(&bad, &options).expect_err("bad id");
    assert!(
        errors[0].message.contains("cannot be stored"),
        "{}",
        errors[0].message
    );
    assert!(
        !errors[0].message.contains("'x'"),
        "the value is never shown"
    );

    let replace = pipeline(
        "ms-replace",
        &format!("query: \"SELECT id, name FROM {source} WHERE id = 3\""),
        &format!("table: {target}, mode: replace"),
    );
    run_yaml_with(&replace, &options).expect("replace");
    assert_eq!(
        one(&mut db, &format!("SELECT COUNT(*) FROM {target}")),
        [Some("1".to_owned())],
        "replace leaves only the new rows"
    );
    db.execute(&format!("DROP TABLE {source}; DROP TABLE {target}"))
        .expect("drop");
}
