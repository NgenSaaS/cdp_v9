//! Connector contract suite (E5-8): the same behaviours, asserted for every
//! database connector, against `docker compose --profile it`.
//!
//! For each connector:
//! 1. **Round trip.** A typed dataset (unicode and quotes, exact decimals,
//!    floats, booleans, dates, microsecond timestamps, nulls) is copied from
//!    a table to a table by the connector, then both tables are read back by
//!    the connector. The two reads must be identical.
//! 2. **Atomic failure.** A second copy hits the primary key and fails, and
//!    the target is unchanged.
//! 3. **Incremental resume.** A cursor read returns every row, then none.
//!    A backfill over a range of the cursor reads only that range, and the
//!    live cursor does not move (E6-5).
//! 4. **Replace with no rows** empties the target.
//! 5. **TLS.** Plaintext to a remote host is refused before connecting
//!    (`PLAT-TLS-001`).
//!
//! Each connector's `conformance_evidence` names its test here; a test in
//! `connectors` checks that every named test exists.
#![cfg(feature = "it")]

use connectors::formats::ParquetReader;
use data_batch::arrow::array::RecordBatch;
use pipeline_cli::{Backfill, RunOptions, StateLocation, run_yaml_with};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}_{}_{}", std::process::id(), nanos % 1_000_000_000)
}

fn present(var: &str) -> bool {
    let set = std::env::var(var).is_ok_and(|v| !v.is_empty());
    if !set {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{var} is required"
        );
        eprintln!("skipping: {var} is not set");
    }
    set
}

/// How a test talks to the database directly (setup and clean-up only).
trait Admin {
    fn exec(&mut self, sql: &str);
}

impl Admin for postgres::Client {
    fn exec(&mut self, sql: &str) {
        self.batch_execute(sql).expect("admin statement");
    }
}

impl Admin for mysql::Conn {
    fn exec(&mut self, sql: &str) {
        use mysql::prelude::Queryable;
        self.query_drop(sql).expect("admin statement");
    }
}

impl Admin for connectors::sqlserver_io::Connection {
    fn exec(&mut self, sql: &str) {
        self.execute(sql).expect("admin statement");
    }
}

/// One connector under test.
struct Case {
    connector: &'static str,
    url_env: &'static str,
    /// Column types: id, name, amount, ratio, active, born, seen.
    types: [&'static str; 7],
    /// The unicode text literal prefix (`N` for SQL Server).
    text: &'static str,
    truth: (&'static str, &'static str),
    /// A URL that asks for plaintext to a remote host.
    remote_plaintext: &'static str,
}

impl Case {
    fn create(&self, table: &str) -> String {
        let names = ["id", "name", "amount", "ratio", "active", "born", "seen"];
        let columns: Vec<String> = names
            .iter()
            .zip(self.types)
            .map(|(n, t)| format!("{n} {t}"))
            .collect();
        format!(
            "CREATE TABLE {table} ({}, PRIMARY KEY (id))",
            columns.join(", ")
        )
    }

    fn rows(&self, table: &str) -> String {
        let (t, f) = self.truth;
        let n = self.text;
        format!(
            "INSERT INTO {table} (id, name, amount, ratio, active, born, seen) VALUES
               (1, {n}'Zoë \"q\" ; it''s', 1234.50, 0.25, {t}, '1815-12-10', '2024-03-01 10:00:00.123456'),
               (2, NULL, NULL, NULL, NULL, NULL, '2024-03-01 11:00:00'),
               (3, {n}'', -0.01, -10000000000.5, {f}, '2000-02-29', '1970-01-01 00:00:00')"
        )
    }

    fn endpoint(&self, config: &str) -> String {
        format!(
            "{{ connector: {}, config: {{ url: 'secret://env/{}', {config} }} }}",
            self.connector, self.url_env
        )
    }
}

fn pipeline(name: &str, source: &str, sink: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 * * * *' }}\n  source: {source}\n  sink: {sink}\n"
    )
}

fn read_parquet(path: &Path) -> Vec<RecordBatch> {
    ParquetReader::open(path, &serde_json::Value::Null)
        .expect("parquet")
        .collect::<Result<Vec<_>, _>>()
        .expect("batches")
}

/// Reads a table through the connector, in id order, into Parquet.
fn export(case: &Case, table: &str, dir: &Path, options: &RunOptions) -> (usize, Vec<RecordBatch>) {
    let file = dir.join(format!("{}.parquet", unique("export")));
    let yaml = pipeline(
        &unique("export").replace('_', "-"),
        &case.endpoint(&format!("table: {table}, incremental: {{ column: id }}")),
        &format!(
            "{{ connector: parquet, config: {{ path: '{}' }} }}",
            file.display()
        ),
    );
    let report = run_yaml_with(&yaml, options).expect("export");
    let batches = if file.exists() {
        read_parquet(&file)
    } else {
        Vec::new()
    };
    (report.rows_read, batches)
}

/// 3b. A backfill reads `[from, to)` of the cursor and leaves the live
/// cursor where it was (E6-5).
fn check_backfill(
    case: &Case,
    dir: &Path,
    incremental: &str,
    checkpoint: Option<&String>,
    options: &RunOptions,
) {
    let backfill = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        backfill: Some(Backfill {
            from: "2024-03-01 00:00:00".into(),
            to: Some("2024-03-01 11:00:00".into()),
        }),
        ..RunOptions::default()
    };
    let range = run_yaml_with(incremental, &backfill)
        .unwrap_or_else(|e| panic!("{}: backfill: {e:?}", case.connector));
    assert_eq!(
        (range.rows_read, range.checkpoint.as_ref()),
        (1, checkpoint),
        "{}: the backfill reads [from, to) and leaves the live cursor",
        case.connector
    );
    let bundle = range
        .evidence
        .as_ref()
        .expect("evidence")
        .join("evidence.json");
    let bundle = std::fs::read_to_string(bundle).expect("evidence.json");
    assert!(
        bundle.contains("\"backfill\"") && bundle.contains("2024-03-01 11:00:00"),
        "{}: the evidence records the range",
        case.connector
    );
    let third = run_yaml_with(incremental, options).expect("incremental after backfill");
    assert_eq!(
        third.rows_read, 0,
        "{}: the live cursor resumes as before",
        case.connector
    );
}

fn run_contract(case: &Case, admin: &mut dyn Admin) {
    let dir: PathBuf = std::env::temp_dir().join(unique("contract"));
    std::fs::create_dir_all(&dir).expect("dir");
    let options = RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    let prefix = format!("ct_{}", case.connector);
    let (source, target) = (unique(&prefix), unique(&prefix));
    admin.exec(&case.create(&source));
    admin.exec(&case.create(&target));
    admin.exec(&case.rows(&source));
    let copy = |name: &str, source_cfg: &str, sink_cfg: &str| {
        pipeline(
            name,
            &case.endpoint(source_cfg),
            &case.endpoint(&format!("table: {target}{sink_cfg}")),
        )
    };

    // 1. Round trip.
    let copied = run_yaml_with(&copy("ct-copy", &format!("table: {source}"), ""), &options)
        .unwrap_or_else(|e| panic!("{}: copy: {e:?}", case.connector));
    assert_eq!(
        (copied.rows_read, copied.rows_affected),
        (3, 3),
        "{}",
        case.connector
    );
    let (read, expected) = export(case, &source, &dir, &options);
    assert_eq!(read, 3, "{}", case.connector);
    let (_, actual) = export(case, &target, &dir, &options);
    assert_eq!(
        actual, expected,
        "{}: the copy reads back identical to its source",
        case.connector
    );

    // 2. Atomic failure: the primary key refuses a second copy.
    let again = run_yaml_with(&copy("ct-again", &format!("table: {source}"), ""), &options);
    assert!(
        again.is_err(),
        "{}: duplicate keys are refused",
        case.connector
    );
    let (_, after) = export(case, &target, &dir, &options);
    assert_eq!(
        after, expected,
        "{}: a failed load changes nothing",
        case.connector
    );

    // 3. Incremental resume.
    let incremental = pipeline(
        "ct-incremental",
        &case.endpoint(&format!("table: {source}, incremental: {{ column: seen }}")),
        &format!(
            "{{ connector: parquet, config: {{ path: '{}' }} }}",
            dir.join("incremental.parquet").display()
        ),
    );
    let first = run_yaml_with(&incremental, &options).expect("incremental");
    let second = run_yaml_with(&incremental, &options).expect("incremental again");
    assert_eq!(
        (first.rows_read, second.rows_read),
        (3, 0),
        "{}: the cursor resumes",
        case.connector
    );

    check_backfill(
        case,
        &dir,
        &incremental,
        first.checkpoint.as_ref(),
        &options,
    );

    // 4. Replace with no rows empties the target.
    let empty = format!("query: \"SELECT * FROM {source} WHERE 1 = 0\"");
    run_yaml_with(&copy("ct-replace", &empty, ", mode: replace"), &options)
        .unwrap_or_else(|e| panic!("{}: replace: {e:?}", case.connector));
    let (left, _) = export(case, &target, &dir, &options);
    assert_eq!(
        left, 0,
        "{}: replace with no rows empties the target",
        case.connector
    );

    // 5. TLS: plaintext to a remote host is refused before connecting.
    let remote = pipeline(
        "ct-tls",
        &format!(
            "{{ connector: {}, config: {{ url: \"{}\", table: t }} }}",
            case.connector, case.remote_plaintext
        ),
        &format!(
            "{{ connector: parquet, config: {{ path: '{}' }} }}",
            dir.join("tls.parquet").display()
        ),
    );
    let refused = run_yaml_with(&remote, &options).expect_err("plaintext refused");
    assert_eq!(
        refused[0].code, "PLAT-TLS-001",
        "{}: {refused:?}",
        case.connector
    );

    admin.exec(&format!("DROP TABLE {source}"));
    admin.exec(&format!("DROP TABLE {target}"));
    let _ = std::fs::remove_dir_all(dir);
}

const POSTGRES_TYPES: [&str; 7] = [
    "bigint",
    "text",
    "numeric(12,2)",
    "double precision",
    "boolean",
    "date",
    "timestamp(6)",
];

fn postgres_admin() -> postgres::Client {
    let url = std::env::var("CDP_IT_PG_URL").expect("CDP_IT_PG_URL");
    connectors::pg::connect(&url, &serde_json::Value::Null)
        .expect("connect")
        .0
}

#[test]
fn contract_postgresql() {
    if !present("CDP_IT_PG_URL") {
        return;
    }
    let case = Case {
        connector: "postgresql",
        url_env: "CDP_IT_PG_URL",
        types: POSTGRES_TYPES,
        text: "",
        truth: ("true", "false"),
        remote_plaintext: "postgres://db.example.com/x?sslmode=disable",
    };
    run_contract(&case, &mut postgres_admin());
}

#[test]
fn contract_mysql() {
    if !present("CDP_IT_MYSQL_URL") {
        return;
    }
    let url = std::env::var("CDP_IT_MYSQL_URL").expect("url");
    let mut admin = connectors::mysql_io::connect(&url, &serde_json::Value::Null).expect("connect");
    let case = Case {
        connector: "mysql",
        url_env: "CDP_IT_MYSQL_URL",
        types: [
            "BIGINT",
            "VARCHAR(100)",
            "DECIMAL(12,2)",
            "DOUBLE",
            "BOOLEAN",
            "DATE",
            "DATETIME(6)",
        ],
        text: "",
        truth: ("TRUE", "FALSE"),
        remote_plaintext: "mysql://db.example.com/x?ssl-mode=DISABLED",
    };
    run_contract(&case, &mut admin);
}

#[test]
fn contract_sqlserver() {
    if !present("CDP_IT_MSSQL_URL") {
        return;
    }
    let url = std::env::var("CDP_IT_MSSQL_URL").expect("url");
    let mut admin =
        connectors::sqlserver_io::connect(&url, &serde_json::Value::Null).expect("connect");
    let case = Case {
        connector: "sqlserver",
        url_env: "CDP_IT_MSSQL_URL",
        types: [
            "BIGINT NOT NULL",
            "NVARCHAR(100)",
            "DECIMAL(12,2)",
            "FLOAT",
            "BIT",
            "DATE",
            "DATETIME2(6)",
        ],
        text: "N",
        truth: ("1", "0"),
        remote_plaintext: "server=tcp:db.example.com,1433;user=u;encrypt=false",
    };
    run_contract(&case, &mut admin);
}

#[test]
fn contract_odbc() {
    if !present("CDP_IT_ODBC_URL") || !present("CDP_IT_PG_URL") {
        return;
    }
    let case = Case {
        connector: "odbc",
        url_env: "CDP_IT_ODBC_URL",
        types: POSTGRES_TYPES,
        text: "",
        truth: ("true", "false"),
        remote_plaintext: "Driver={PostgreSQL Unicode};Server=db.example.com;sslmode=disable",
    };
    run_contract(&case, &mut postgres_admin());
}
