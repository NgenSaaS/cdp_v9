//! `MySQL` (binary log) and SQL Server (change tables) change data capture (E38-2), against
//! `docker compose --profile it`: `MySQL` runs with `binlog_row_metadata=FULL` and the test
//! account may read the log; SQL Server runs its Agent, which fills the change tables.
//! Changes are applied to a `PostgreSQL` table with the keyed sink, as with the `PostgreSQL`
//! source.
#![cfg(feature = "it")]

use mysql::prelude::Queryable;
use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn env(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
                "{name} is required"
            );
            eprintln!("skipping: {name} is not set");
            None
        }
    }
}

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos()
        % 1_000_000_000;
    format!("{prefix}_{}_{nanos}", std::process::id())
}

fn pg(url: &str) -> postgres::Client {
    connectors::pg::connect(url, &serde_json::Value::Null)
        .expect("connect")
        .0
}

fn target_rows(db: &mut postgres::Client, table: &str) -> Vec<(i64, String)> {
    db.query(&format!("SELECT id, note FROM {table} ORDER BY id"), &[])
        .expect("select")
        .iter()
        .map(|r| (i64::from(r.get::<_, i32>(0)), r.get(1)))
        .collect()
}

fn pipeline(name: &str, source: &str, target: &str) -> String {
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: {name} }}
spec:
  lifecycle: scheduled
  schedule: {{ cron: '*/15 * * * *' }}
  state: {{ checkpoint: true }}
  source:
{source}
  sink:
    connector: postgresql
    config:
      url: 'secret://env/CDP_IT_PG_URL'
      table: {target}
      keys: [id]
      deletes: {{ column: _op, value: delete }}
"
    )
}

/// Runs the same scenario on any source: changes, an idle run, a crash between the sink and
/// the checkpoint, and the catch-up. `change` applies statements to the source, `settle` waits
/// until the source has captured them, `source_rows` reads the source table.
fn scenario(
    yaml: &str,
    pg_db: &mut postgres::Client,
    target: &str,
    change: &mut dyn FnMut(&[&str]),
    settle: &mut dyn FnMut(),
    source_rows: &mut dyn FnMut() -> Vec<(i64, String)>,
) {
    let state = StateLocation::Directory(std::env::temp_dir().join(unique("cdc2-state")));
    let normal = RunOptions {
        state: state.clone(),
        ..RunOptions::default()
    };
    let crash = RunOptions {
        state,
        fail_after_sink: true,
        ..RunOptions::default()
    };
    let first = run_yaml_with(yaml, &normal).expect("first run");
    assert_eq!(first.rows_read, 0, "{first:?}");
    assert!(first.checkpoint.is_some() || yaml.contains("sqlserver_cdc"));

    // Insert, update, delete and a key change, each its own transaction.
    change(&[
        "INSERT INTO {t} VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        "UPDATE {t} SET note = 'b2' WHERE id = 2",
        "DELETE FROM {t} WHERE id = 3",
        "INSERT INTO {t} VALUES (4, 'd')",
        "UPDATE {t} SET id = 5 WHERE id = 4",
    ]);
    settle();
    let second = run_yaml_with(yaml, &normal).expect("replicate");
    assert!(second.rows_read >= 6, "{second:?}");
    assert_eq!(
        target_rows(pg_db, target),
        [(1, "a".into()), (2, "b2".into()), (5, "d".into())]
    );
    assert!(second.checkpoint.is_some());

    let idle = run_yaml_with(yaml, &normal).expect("idle");
    assert_eq!(idle.rows_read, 0, "{idle:?}");

    // A crash after the sink commit and before the checkpoint re-delivers the same changes.
    change(&[
        "INSERT INTO {t} VALUES (6, 'f')",
        "DELETE FROM {t} WHERE id = 1",
    ]);
    settle();
    let error = run_yaml_with(yaml, &crash).expect_err("simulated crash");
    assert_eq!(error[0].code, "PLAT-TEST-001");
    let retry = run_yaml_with(yaml, &normal).expect("redelivery");
    assert!(retry.rows_read >= 2, "{retry:?}");
    assert_eq!(
        target_rows(pg_db, target),
        [(2, "b2".into()), (5, "d".into()), (6, "f".into())]
    );
    assert_eq!(target_rows(pg_db, target), source_rows());
    let again = run_yaml_with(yaml, &normal).expect("caught up");
    assert_eq!(again.rows_read, 0, "{again:?}");
}

#[test]
fn mysql_changes_are_replicated_in_commit_order() {
    let (Some(pg_url), Some(my_url)) = (env("CDP_IT_PG_URL"), env("CDP_IT_MYSQL_URL")) else {
        return;
    };
    let mut my = connectors::mysql_io::connect(&my_url, &serde_json::Value::Null).expect("mysql");
    let metadata: Option<String> = my
        .query_first("SELECT @@binlog_row_metadata")
        .expect("setting");
    if metadata.as_deref() != Some("FULL") {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "MySQL must run with binlog_row_metadata=FULL"
        );
        eprintln!("skipping: binlog_row_metadata is {metadata:?}");
        return;
    }
    let database: String = my
        .query_first("SELECT DATABASE()")
        .expect("db")
        .expect("a database");
    let (source, target) = (unique("mycdc_src"), unique("mycdc_dst"));
    my.query_drop(format!(
        "CREATE TABLE {source} (id INT PRIMARY KEY, note VARCHAR(20) NOT NULL)"
    ))
    .expect("source table");
    let mut pg_db = pg(&pg_url);
    pg_db
        .batch_execute(&format!(
            "CREATE TABLE {target} (id int PRIMARY KEY, note text NOT NULL)"
        ))
        .expect("target table");
    let config = format!(
        "    connector: mysql_cdc\n    config: {{ url: 'secret://env/CDP_IT_MYSQL_URL', table: {database}.{source}}}"
    );
    let yaml = pipeline(&unique("mycdc").replace('_', "-"), &config, &target);
    let mut apply = |statements: &[&str]| {
        for statement in statements {
            my.query_drop(statement.replace("{t}", &source))
                .expect("change");
        }
    };
    let mut read = connectors::mysql_io::connect(&my_url, &serde_json::Value::Null).expect("mysql");
    let read_source = source.clone();
    let mut source_rows = move || {
        read.query_map(
            format!("SELECT id, note FROM {read_source} ORDER BY id"),
            |(id, note): (i64, String)| (id, note),
        )
        .expect("select")
    };
    scenario(
        &yaml,
        &mut pg_db,
        &target,
        &mut apply,
        &mut || {},
        &mut source_rows,
    );
    // max_changes: a run stops at the first commit past the limit; the next run goes on.
    let limited = yaml.replace(
        &format!("table: {database}.{source}"),
        &format!("table: {database}.{source}, max_changes: 1"),
    );
    let paced = RunOptions {
        state: StateLocation::Directory(std::env::temp_dir().join(unique("cdc2-paced"))),
        ..RunOptions::default()
    };
    assert_eq!(run_yaml_with(&limited, &paced).expect("start").rows_read, 0);
    let mut more = connectors::mysql_io::connect(&my_url, &serde_json::Value::Null).expect("mysql");
    for id in 7..10 {
        more.query_drop(format!("INSERT INTO {source} VALUES ({id}, 'x')"))
            .expect("insert");
    }
    let reads: Vec<usize> = (0..4)
        .map(|_| run_yaml_with(&limited, &paced).expect("paced").rows_read)
        .collect();
    assert_eq!(reads, [1, 1, 1, 0]);

    // A purged position is refused, not skipped.
    let gone = yaml.replace(
        &format!("table: {database}.{source}"),
        &format!("table: {database}.{source}, checkpoint: 'binlog.999999:4'"),
    );
    let fresh = RunOptions {
        state: StateLocation::Directory(std::env::temp_dir().join(unique("cdc2-gone"))),
        ..RunOptions::default()
    };
    let error = run_yaml_with(&gone, &fresh).expect_err("purged");
    assert_eq!(error[0].code, "PLAT-CDC-003", "{error:?}");
    let mut cleanup =
        connectors::mysql_io::connect(&my_url, &serde_json::Value::Null).expect("mysql");
    cleanup
        .query_drop(format!("DROP TABLE {source}"))
        .expect("drop");
    pg_db
        .batch_execute(&format!("DROP TABLE {target}"))
        .expect("drop");
}

#[test]
fn sqlserver_changes_are_replicated_in_commit_order() {
    let (Some(pg_url), Some(ms_url)) = (env("CDP_IT_PG_URL"), env("CDP_IT_MSSQL_URL")) else {
        return;
    };
    let null = serde_json::Value::Null;
    let database = unique("cdpcdc");
    let mut ms = connectors::sqlserver_io::connect(&ms_url, &null).expect("sql server");
    ms.query_text(&format!("CREATE DATABASE [{database}]"))
        .expect("database");
    ms.query_text(&format!("USE [{database}]")).expect("use");
    let source = "orders";
    ms.query_text("CREATE TABLE dbo.orders (id INT PRIMARY KEY, note NVARCHAR(20) NOT NULL)")
        .expect("source table");
    let target = unique("mscdc_dst");
    let mut pg_db = pg(&pg_url);
    pg_db
        .batch_execute(&format!(
            "CREATE TABLE {target} (id int PRIMARY KEY, note text NOT NULL)"
        ))
        .expect("target table");
    let config = format!(
        "    connector: sqlserver_cdc\n    config: {{ url: 'secret://env/CDP_IT_MSSQL_URL', database: {database}, table: dbo.{source}}}"
    );
    let yaml = pipeline(&unique("mscdc").replace('_', "-"), &config, &target);
    // The first run enables capture; the Agent's job then copies each change into the change
    // table, a few seconds later.
    let captured = std::cell::Cell::new(0_usize);
    let mut changes = connectors::sqlserver_io::connect(&ms_url, &null).expect("sql server");
    changes
        .query_text(&format!("USE [{database}]"))
        .expect("use");
    let mut apply = |statements: &[&str]| {
        for statement in statements {
            changes
                .query_text(&statement.replace("{t}", "dbo.orders"))
                .expect("change");
        }
    };
    let mut watch = connectors::sqlserver_io::connect(&ms_url, &null).expect("sql server");
    watch.query_text(&format!("USE [{database}]")).expect("use");
    let mut settle = || {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let count: usize = watch
                .query_text("SELECT COUNT(*) FROM cdc.dbo_orders_CT")
                .expect("change table")[0][0]
                .as_deref()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0);
            if count > captured.get() {
                // Let the job finish the batch it is on.
                std::thread::sleep(Duration::from_secs(6));
                let settled: usize = watch
                    .query_text("SELECT COUNT(*) FROM cdc.dbo_orders_CT")
                    .expect("change table")[0][0]
                    .as_deref()
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(0);
                captured.set(settled);
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the capture job did not run (is SQL Server Agent on?)"
            );
            std::thread::sleep(Duration::from_secs(1));
        }
    };
    let mut read = connectors::sqlserver_io::connect(&ms_url, &null).expect("sql server");
    read.query_text(&format!("USE [{database}]")).expect("use");
    let mut source_rows = move || {
        read.query_text("SELECT id, note FROM dbo.orders ORDER BY id")
            .expect("select")
            .into_iter()
            .map(|r| {
                (
                    r[0].as_deref().unwrap_or("0").parse().unwrap_or(0),
                    r[1].clone().unwrap_or_default(),
                )
            })
            .collect()
    };
    scenario(
        &yaml,
        &mut pg_db,
        &target,
        &mut apply,
        &mut settle,
        &mut source_rows,
    );
    pg_db
        .batch_execute(&format!("DROP TABLE {target}"))
        .expect("drop");
    let mut cleanup = connectors::sqlserver_io::connect(&ms_url, &null).expect("sql server");
    let _ = cleanup.query_text(&format!(
        "ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}]"
    ));
}
