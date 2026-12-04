//! ODBC connector suite (E5-4): the `PostgreSQL` service reached through the
//! psqlODBC driver (`odbc-postgresql`), with the native connector on the
//! other side. Oracle, Db2 and HANA type maps are unit-tested in
//! `connectors::odbc_io`; this suite proves the transport end to end.
#![cfg(feature = "it")]

use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use std::time::{SystemTime, UNIX_EPOCH};

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}_{}_{}", std::process::id(), nanos % 1_000_000_000)
}

fn services() -> Option<postgres::Client> {
    let present = |k: &str| std::env::var(k).ok().filter(|u| !u.is_empty());
    let (Some(_), Some(pg)) = (present("CDP_IT_ODBC_URL"), present("CDP_IT_PG_URL")) else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_ODBC_URL and CDP_IT_PG_URL are required"
        );
        eprintln!("skipping: CDP_IT_ODBC_URL or CDP_IT_PG_URL is not set");
        return None;
    };
    Some(
        connectors::pg::connect(&pg, &serde_json::Value::Null)
            .expect("connect")
            .0,
    )
}

fn options() -> RunOptions {
    let dir = std::env::temp_dir().join(unique("odbc_it"));
    RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    }
}

fn pipeline(name: &str, source: &str, sink: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 * * * *' }}\n  source: {source}\n  sink: {sink}\n"
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one end-to-end scenario
fn odbc_source_and_sink() {
    let Some(mut db) = services() else {
        return;
    };
    let (source, copy, target) = (unique("od_src"), unique("od_copy"), unique("od_dst"));
    db.batch_execute(&format!(
        "CREATE TABLE {source} (id bigint PRIMARY KEY, name text, amount numeric(12,2), ratio float8,
            active boolean, born date, seen timestamp(6), raw bytea, at time, big numeric);
         CREATE TABLE {copy} (LIKE {source} INCLUDING ALL);
         CREATE TABLE {target} (LIKE {source} INCLUDING ALL);
         -- The native COPY writer takes TIME as text.
         ALTER TABLE {copy} ALTER COLUMN at TYPE text;
         ALTER TABLE {target} ALTER COLUMN at TYPE text;
         INSERT INTO {source} VALUES
           (1, 'Ada', 1234.50, 0.25, true, '1815-12-10', '2024-03-01 10:00:00.123456', '\\x00ff', '13:45:30', 123456789012345678901234.5678),
           (2, NULL, NULL, NULL, NULL, NULL, '2024-03-01 11:00:00', NULL, NULL, NULL);"
    ))
    .expect("tables");
    let options = options();
    let odbc = |cfg: &str| {
        format!("{{ connector: odbc, config: {{ url: 'secret://env/CDP_IT_ODBC_URL', {cfg} }} }}")
    };
    let native = |cfg: &str| {
        format!(
            "{{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', {cfg} }} }}"
        )
    };

    // ODBC source: types, incremental cursor and lookback.
    let read = pipeline(
        "odbc-read",
        &odbc(&format!(
            "table: {source}, incremental: {{ column: seen, lookback: '30 minutes' }}, column_types: {{ big: text }}"
        )),
        &native(&format!("table: {copy}, keys: [id]")),
    );
    let first = run_yaml_with(&read, &options).expect("first read");
    assert_eq!((first.rows_read, first.rows_affected), (2, 2));
    assert_eq!(
        first.checkpoint.as_deref(),
        Some("2024-03-01 11:00:00.000000")
    );
    let row = db
        .query_one(
            &format!(
                "SELECT amount::text, ratio, active, born::text, seen::text, encode(raw, 'hex'), at::text, big::text
                 FROM {copy} WHERE id = 1"
            ),
            &[],
        )
        .expect("copied");
    assert_eq!(row.get::<_, Option<String>>(0).as_deref(), Some("1234.50"));
    assert_eq!(row.get::<_, Option<f64>>(1), Some(0.25));
    assert_eq!(row.get::<_, Option<bool>>(2), Some(true));
    assert_eq!(
        row.get::<_, Option<String>>(3).as_deref(),
        Some("1815-12-10")
    );
    assert_eq!(
        row.get::<_, Option<String>>(4).as_deref(),
        Some("2024-03-01 10:00:00.123456")
    );
    assert_eq!(row.get::<_, Option<String>>(5).as_deref(), Some("00ff"));
    assert_eq!(row.get::<_, Option<String>>(6).as_deref(), Some("13:45:30"));
    assert_eq!(
        row.get::<_, Option<String>>(7).as_deref(),
        Some("123456789012345678901234.5678"),
        "an unconstrained numeric read as text keeps every digit"
    );
    // The 30-minute lookback re-reads only the last row.
    let again = run_yaml_with(&read, &options).expect("second read");
    assert_eq!(again.rows_read, 1, "lookback re-reads the window");

    // ODBC sink: append, value-free errors, replace and refused upserts.
    let write = |name: &str, cfg: &str| {
        pipeline(
            name,
            &native(&format!("table: {source}")),
            &odbc(&format!("table: {target}{cfg}")),
        )
    };
    let appended = run_yaml_with(&write("odbc-append", ""), &options).expect("append");
    assert_eq!(appended.rows_affected, 2);
    let row = db
        .query_one(
            &format!("SELECT amount::text, seen::text, encode(raw, 'hex'), big::text FROM {target} WHERE id = 1"),
            &[],
        )
        .expect("written");
    assert_eq!(row.get::<_, Option<String>>(0).as_deref(), Some("1234.50"));
    assert_eq!(
        row.get::<_, Option<String>>(1).as_deref(),
        Some("2024-03-01 10:00:00.123456")
    );
    assert_eq!(row.get::<_, Option<String>>(2).as_deref(), Some("00ff"));

    let duplicate = run_yaml_with(&write("odbc-dup", ""), &options).expect_err("duplicate key");
    assert!(
        duplicate[0].message.contains("violates a constraint"),
        "{}",
        duplicate[0].message
    );
    let count = |db: &mut postgres::Client| -> i64 {
        db.query_one(&format!("SELECT count(*) FROM {target}"), &[])
            .expect("count")
            .get(0)
    };
    assert_eq!(count(&mut db), 2, "a failed load commits nothing");

    let bad = pipeline(
        "odbc-bad",
        &native("query: \"SELECT 'x' AS id\""),
        &odbc(&format!("table: {target}")),
    );
    let errors = run_yaml_with(&bad, &options).expect_err("bad id");
    assert!(
        errors[0].message.contains("cannot be stored"),
        "{}",
        errors[0].message
    );
    assert!(
        !errors[0].message.contains("\"x\""),
        "the value is never shown"
    );

    run_yaml_with(&write("odbc-replace", ", mode: replace"), &options).expect("replace");
    assert_eq!(
        count(&mut db),
        2,
        "replace swaps the rows in one transaction"
    );

    let upsert =
        run_yaml_with(&write("odbc-upsert", ", keys: [id]"), &options).expect_err("upsert refused");
    assert_eq!(upsert[0].code, "PLAT-ODBC-002");

    db.batch_execute(&format!("DROP TABLE {source}, {copy}, {target}"))
        .expect("drop");
}
