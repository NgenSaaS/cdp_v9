//! `PostgreSQL` connector suite (E5-1, E8-1) against `docker compose --profile it`.
//! See `integration.rs` for how to run it; unset service URLs skip unless
//! `CDP_IT_REQUIRE_ALL=1`.
#![cfg(feature = "it")]

use connectors::pg::PostgresReader;
use serde_json::json;
use std::time::{SystemTime, UNIX_EPOCH};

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
        .expect("clock")
        .as_nanos();
    format!("{prefix}_{}_{nanos}", std::process::id())
}

fn admin(url: &str) -> postgres::Client {
    connectors::pg::connect(url, &serde_json::Value::Null)
        .expect("connect")
        .0
}

fn scratch(name: &str, body: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(unique(name));
    std::fs::write(&path, body).expect("scratch file");
    path
}

#[test]
fn copy_sink_writes_every_supported_type_and_upserts_last_row_wins() {
    let Some(url) = service_url("CDP_IT_PG_URL") else {
        return;
    };
    let mut db = admin(&url);
    let table = unique("it_types");
    db.batch_execute(&format!(
        "CREATE TABLE {table} (
            id int4 PRIMARY KEY, name text, amount numeric(12,2), ratio float8, active bool,
            born date, seen timestamptz, tags jsonb, ref uuid, payload json, big int8)"
    ))
    .expect("create");
    let rows = [
        json!({"id": 1, "name": "Ada", "amount": "1234.5", "ratio": 0.25, "active": true, "born": "1815-12-10",
               "seen": "2024-03-01T10:00:00+05:30", "tags": "{\"a\": [1, 2]}", "ref": "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
               "payload": "{\"k\": \"v\"}", "big": 9_007_199_254_740_993_i64}),
        json!({"id": 2, "name": null, "amount": null, "ratio": null, "active": null, "born": null,
               "seen": null, "tags": null, "ref": null, "payload": null, "big": null}),
        json!({"id": 1, "name": "Ada Lovelace", "amount": "99999.999", "ratio": 1.5, "active": false, "born": "1815-12-10",
               "seen": "2024-03-01T04:30:00Z", "tags": "[]", "ref": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
               "payload": "{}", "big": -1}),
    ];
    let jsonl = rows
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let source = scratch("types.jsonl", &jsonl);
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: it-types }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: json, config: {{ path: '{}', batch_size: 2 }} }}\n  sink: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {table}, keys: [id] }} }}\n",
        source.display()
    );
    let report = pipeline_cli::run_yaml(&yaml).expect("run");
    assert_eq!(
        (report.rows_written, report.rows_affected),
        (3, 2),
        "the repeated key merges into one row"
    );
    let row = db
        .query_one(
            &format!("SELECT name, amount::text, ratio, active, born::text, (seen AT TIME ZONE 'UTC')::text, tags::text, ref::text, payload::text, big FROM {table} WHERE id = 1"),
            &[],
        )
        .expect("select");
    assert_eq!(
        row.get::<_, String>(0),
        "Ada Lovelace",
        "the last row for a key wins"
    );
    assert_eq!(
        row.get::<_, String>(1),
        "100000.00",
        "numeric(12,2) rounds 99999.999 like PostgreSQL"
    );
    assert!((row.get::<_, f64>(2) - 1.5).abs() < f64::EPSILON);
    assert!(!row.get::<_, bool>(3));
    assert_eq!(row.get::<_, String>(4), "1815-12-10");
    assert_eq!(row.get::<_, String>(5), "2024-03-01 04:30:00");
    assert_eq!(row.get::<_, String>(6), "[]");
    assert_eq!(
        row.get::<_, String>(7),
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
    );
    assert_eq!(row.get::<_, String>(8), "{}");
    assert_eq!(row.get::<_, i64>(9), -1);
    let nulls: i64 = db
        .query_one(&format!("SELECT count(*) FROM {table} WHERE id = 2 AND name IS NULL AND amount IS NULL AND born IS NULL AND tags IS NULL"), &[])
        .expect("nulls")
        .get(0);
    assert_eq!(nulls, 1, "JSON nulls arrive as SQL NULL");

    // A value that cannot convert fails the run, names the column, hides the value, and writes nothing.
    std::fs::write(&source, "{\"id\": 3, \"born\": \"not-a-date\"}").expect("rewrite");
    let errors = pipeline_cli::run_yaml(&yaml).expect_err("bad date");
    assert_eq!(errors[0].code, "PLAT-PG-004");
    assert!(!errors[0].message.contains("not-a-date"));
    let count: i64 = db
        .query_one(&format!("SELECT count(*) FROM {table}"), &[])
        .expect("count")
        .get(0);
    assert_eq!(count, 2);
    db.batch_execute(&format!("DROP TABLE {table}"))
        .expect("drop");
    std::fs::remove_file(source).expect("cleanup");
}

#[test]
fn postgres_source_reads_partitioned_and_incremental() {
    let Some(url) = service_url("CDP_IT_PG_URL") else {
        return;
    };
    let mut db = admin(&url);
    let (source, target) = (unique("it_src"), unique("it_dst"));
    db.batch_execute(&format!(
        "CREATE TABLE {source} (id int8 PRIMARY KEY, updated_at timestamptz NOT NULL, amount numeric(10,2), note text);
         INSERT INTO {source} SELECT g, timestamptz '2024-01-01' + g * interval '1 minute', (g % 1000) / 7.0, 'row ' || g
         FROM generate_series(1, 20000) g;
         CREATE TABLE {target} (id int8 PRIMARY KEY, updated_at timestamptz, amount numeric(10,2), note text);"
    ))
    .expect("setup");
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: it-copy }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {source}, batch_size: 1000, partition: {{ column: id, partitions: 4 }} }} }}\n  sink: {{ connector: postgresql, config: {{ url: 'secret://env/CDP_IT_PG_URL', table: {target}, keys: [id] }} }}\n"
    );
    let planned = pipeline_cli::plan_yaml(&yaml).expect("plan");
    assert_eq!(planned.plan.partitions, 4);
    let report = pipeline_cli::run_yaml(&yaml).expect("run");
    assert_eq!((report.rows_read, report.rows_affected), (20_000, 20_000));
    let same: bool = db
        .query_one(
            &format!("SELECT (SELECT sum(amount) FROM {source}) = (SELECT sum(amount) FROM {target}) AND (SELECT count(DISTINCT id) FROM {target}) = 20000"),
            &[],
        )
        .expect("compare")
        .get(0);
    assert!(same, "every row arrives exactly once with exact decimals");

    let config = json!({"table": source, "incremental": {"column": "updated_at"}});
    let mut reader = PostgresReader::open(url.clone(), &config).expect("open");
    let rows: usize = reader.by_ref().map(|b| b.expect("batch").num_rows()).sum();
    assert_eq!(rows, 20_000);
    let cursor = reader.cursor().expect("cursor");
    db.batch_execute(&format!(
        "INSERT INTO {source} SELECT g, timestamptz '2025-01-01' + g * interval '1 second', 1, 'new' FROM generate_series(20001, 20005) g"
    ))
    .expect("more rows");
    let config = json!({"table": source, "incremental": {"column": "updated_at", "after": cursor}});
    let mut reader = PostgresReader::open(url.clone(), &config).expect("reopen");
    let rows: usize = reader.by_ref().map(|b| b.expect("batch").num_rows()).sum();
    assert_eq!(rows, 5, "only rows after the cursor ({cursor})");

    let query = json!({"query": format!("SELECT id, amount * 2 AS doubled, now() AS at, '{{}}'::jsonb AS j, ARRAY[1] AS arr FROM {source} WHERE id <= 3")});
    let batches: Vec<_> = PostgresReader::open(url, &query)
        .expect("query")
        .map(|b| b.expect("batch"))
        .collect();
    let schema = batches[0].schema();
    assert_eq!(
        schema
            .field_with_name("doubled")
            .unwrap()
            .data_type()
            .to_string(),
        "Utf8",
        "numeric without precision reads exactly as text"
    );
    assert_eq!(
        schema
            .field_with_name("arr")
            .unwrap()
            .data_type()
            .to_string(),
        "Utf8",
        "unsupported types arrive as text"
    );
    db.batch_execute(&format!("DROP TABLE {source}; DROP TABLE {target}"))
        .expect("drop");
}

#[test]
fn tls_is_verified_for_remote_hosts() {
    let Some(url) = service_url("CDP_IT_PG_TLS_URL") else {
        return;
    };
    let ca = std::env::var("CDP_IT_PG_TLS_CA").expect("CDP_IT_PG_TLS_CA");
    let ca = if std::path::Path::new(&ca).is_absolute() {
        ca
    } else {
        format!("{}/../../{ca}", env!("CARGO_MANIFEST_DIR"))
    };
    let (mut client, tls) = connectors::pg::connect(&url, &json!({"tls_ca_file": ca}))
        .expect("verified TLS connection");
    assert_eq!(tls, connectors::pg::TlsUse::Verified);
    let encrypted: bool = client
        .query_one(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .expect("pg_stat_ssl")
        .get(0);
    assert!(encrypted);
    let untrusted = connectors::pg::connect(&url, &serde_json::Value::Null)
        .err()
        .expect("unknown CA is rejected");
    assert_eq!(untrusted.code, "PLAT-PG-001");
    let plaintext = connectors::pg::connect(
        &format!("{url}?sslmode=disable"),
        &json!({"tls_ca_file": ca}),
    )
    .err()
    .expect("plaintext to a remote host is refused");
    assert_eq!(plaintext.code, "PLAT-TLS-001");

    // The control database names no CA in a pipeline: CDP_PG_CA_FILE gives it.
    let jobs = |ca_file: Option<&str>| {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_pipeline-cli"));
        command
            .args([
                "jobs",
                "--json",
                "--schema",
                &format!("cdp_it_ca_{}", std::process::id()),
            ])
            .env("CDP_CONTROL_URL", &url)
            .env_remove("CDP_PG_CA_FILE");
        if let Some(path) = ca_file {
            command.env("CDP_PG_CA_FILE", path);
        }
        command.output().unwrap()
    };
    let trusted = jobs(Some(&ca));
    assert!(
        trusted.status.success(),
        "{}",
        String::from_utf8_lossy(&trusted.stdout)
    );
    let refused = jobs(None);
    assert_eq!(refused.status.code(), Some(pipeline_cli::exit::UNAVAILABLE));
    client
        .batch_execute(&format!(
            "DROP SCHEMA cdp_it_ca_{} CASCADE",
            std::process::id()
        ))
        .expect("drop schema");
}
