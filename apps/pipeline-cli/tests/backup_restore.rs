//! Backup and restore drill (E37-5): `scripts/backup.sh` dumps a control schema with a manifest,
//! and `scripts/restore-drill.sh` restores it into an empty database, checks that the platform
//! opens it and its audit chain verifies, and reports how long it took. A changed dump and a
//! database that already holds the platform are refused.
#![cfg(feature = "it")]
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn scripts() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts")
}

/// The same server, another database.
fn with_database(url: &str, database: &str) -> String {
    let (head, query) = url
        .split_once('?')
        .map_or((url, None), |(h, q)| (h, Some(q)));
    let base = head.rsplit_once('/').map_or(head, |(b, _)| b);
    query.map_or_else(
        || format!("{base}/{database}"),
        |q| format!("{base}/{database}?{q}"),
    )
}

fn sql(url: &str, statement: &str) {
    let mut client = connectors::pg::connect(url, &Value::Null).unwrap().0;
    client.batch_execute(statement).unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story: back up, restore, refuse
fn a_backup_restores_into_an_empty_database_and_is_checked() {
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
    let id = std::process::id();
    let schema = format!("cdp_it_backup_{id}");
    let drill_db = format!("cdp_drill_{id}");
    let dir = std::env::temp_dir().join(format!("cdp-backup-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // A control schema with a pipeline, a run and audit entries, made through the CLI.
    let document = dir.join("orders.yaml");
    std::fs::write(
        &document,
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: orders }}\nspec:\n  lifecycle: scheduled\n  schedule: {{ cron: '0 2 * * *' }}\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
            dir.join("in.csv").display(),
            dir.join("out.parquet").display()
        ),
    )
    .unwrap();
    let cli = |args: &[&str], control_url: &str| {
        let out = Command::new(CLI)
            .args(args)
            .env("CDP_CONTROL_URL", control_url)
            .env("CDP_CONTROL_SCHEMA", &schema)
            .env_remove("CDP_CUSTOMER_ACCOUNTS")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{args:?}: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    cli(&["register", &document.display().to_string()], &url);
    cli(&["trigger", "orders"], &url);

    // Back up just this schema.
    let backups = dir.join("backups");
    let backup = Command::new("bash")
        .arg(scripts().join("backup.sh"))
        .env("CDP_BACKUP_PG_URL", &url)
        .env("CDP_BACKUP_DIR", &backups)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_BACKUP_SCHEMAS", &schema)
        .output()
        .unwrap();
    assert!(
        backup.status.success(),
        "{}{}",
        String::from_utf8_lossy(&backup.stdout),
        String::from_utf8_lossy(&backup.stderr)
    );
    let mut dumps: Vec<PathBuf> = std::fs::read_dir(&backups)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "dump"))
        .collect();
    assert_eq!(dumps.len(), 1, "{dumps:?}");
    let dump = dumps.remove(0);
    let manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(dump.with_extension("json")).unwrap())
            .unwrap();
    assert_eq!(manifest["counts"]["pipelines"], 1, "{manifest}");
    assert_eq!(manifest["counts"]["jobs"], 1, "{manifest}");
    assert!(
        manifest["counts"]["audit_log"].as_i64().unwrap_or(0) >= 2,
        "{manifest}"
    );

    // Restore into an empty database.
    sql(&url, &format!("DROP DATABASE IF EXISTS {drill_db}"));
    sql(&url, &format!("CREATE DATABASE {drill_db}"));
    let drill_url = with_database(&url, &drill_db);
    let drill = |file: &Path| {
        Command::new("bash")
            .arg(scripts().join("restore-drill.sh"))
            .arg(file)
            .env("CDP_DRILL_PG_URL", &drill_url)
            .env("CDP_BIN", CLI)
            .env_remove("CDP_CONTROL_SCHEMA")
            .output()
            .unwrap()
    };
    let passed = drill(&dump);
    let stdout = String::from_utf8_lossy(&passed.stdout).into_owned();
    assert!(
        passed.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&passed.stderr)
    );
    let report: Value = serde_json::from_str(stdout.lines().last().unwrap_or("")).unwrap();
    assert_eq!(report["result"], "passed", "{report}");
    assert!(report["recovery_time_seconds"].is_number(), "{report}");
    assert!(
        report["backup_age_seconds"].as_i64().unwrap_or(-1) >= 0,
        "{report}"
    );
    assert!(
        report["audit_entries_verified"].as_i64().unwrap_or(0) >= 2,
        "{report}"
    );
    assert!(dump.with_extension("drill.json").exists());
    // The restored database is one the platform uses: the run is there.
    let jobs = cli(&["jobs", "--json"], &drill_url);
    assert!(jobs.contains("orders"), "{jobs}");

    // A database that already holds the platform is never restored over.
    let again = drill(&dump);
    assert!(!again.status.success());
    assert!(String::from_utf8_lossy(&again.stderr).contains("already has the schema"));

    // A changed dump is refused before anything is restored.
    let changed = dir.join("changed.dump");
    let mut bytes = std::fs::read(&dump).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&changed, bytes).unwrap();
    std::fs::copy(dump.with_extension("json"), changed.with_extension("json")).unwrap();
    let refused = drill(&changed);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("SHA-256"));

    sql(
        &url,
        &format!("DROP DATABASE IF EXISTS {drill_db} WITH (FORCE)"),
    );
    sql(&url, &format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
    let _ = std::fs::remove_dir_all(dir);
}
