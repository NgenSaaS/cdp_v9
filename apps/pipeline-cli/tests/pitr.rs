//! Point-in-time restore drill (E37-9): a scratch `PostgreSQL` archives its WAL, a base backup is
//! taken, the platform keeps working, and `scripts/pitr-drill.sh` restores to a moment between
//! two registrations: the restored control schema holds the first and not the second, and its
//! audit chain verifies.
//!
//! Needs the `PostgreSQL` server programs (`initdb`, `pg_ctl`, `pg_basebackup`), found in `PG_BIN` or the
//! newest `/usr/lib/postgresql/<n>/bin`; `initdb` refuses to run as root.
#![cfg(feature = "it")]
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn server_bin() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var("PG_BIN") {
        return Some(PathBuf::from(dir));
    }
    let mut found: Vec<PathBuf> = std::fs::read_dir("/usr/lib/postgresql")
        .ok()?
        .filter_map(Result::ok)
        .map(|e| e.path().join("bin"))
        .filter(|p| p.join("initdb").exists() && p.join("pg_basebackup").exists())
        .collect();
    found.sort_by_key(|p| {
        p.parent()
            .and_then(|v| v.file_name())
            .and_then(|v| v.to_str())
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(0)
    });
    found.pop()
}

fn run(program: &Path, args: &[&str]) {
    let out = Command::new(program).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{} {args:?}: {}{}",
        program.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[allow(clippy::too_many_lines)] // one story: archive, back up, change, restore to a moment
fn a_drill_restores_to_a_moment_between_two_changes() {
    let bin = server_bin();
    let is_root = Command::new("id")
        .arg("-u")
        .output()
        .is_ok_and(|o| String::from_utf8_lossy(&o.stdout).trim() == "0");
    let Some(bin) = bin.filter(|_| !is_root) else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "the PITR drill needs PostgreSQL's server programs and a user other than root"
        );
        eprintln!("skipping: no PostgreSQL server programs, or running as root");
        return;
    };
    let id = std::process::id();
    let dir = std::env::temp_dir().join(format!("cdp-pitr-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (primary, archive, base) = (dir.join("primary"), dir.join("wal"), dir.join("base"));
    std::fs::create_dir_all(&archive).unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();

    // A primary that archives every WAL segment.
    run(
        &bin.join("initdb"),
        &[
            "-D",
            &primary.display().to_string(),
            "-U",
            "cdp",
            "--auth=trust",
        ],
    );
    std::fs::write(
        primary.join("postgresql.auto.conf"),
        format!(
            "port = {port}\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = '{dir}'\nwal_level = replica\narchive_mode = on\narchive_command = 'test ! -f \"{wal}/%f\" && cp \"%p\" \"{wal}/%f\"'\narchive_timeout = 60\n",
            dir = dir.display(),
            wal = archive.display()
        ),
    )
    .unwrap();
    let primary_text = primary.display().to_string();
    let log = dir.join("primary.log").display().to_string();
    run(
        &bin.join("pg_ctl"),
        &["-D", &primary_text, "-l", &log, "-w", "start"],
    );
    let url = format!("postgres://cdp@127.0.0.1:{port}/postgres");
    let schema = "cdp_control";
    let cli = |args: &[&str]| {
        let out = Command::new(CLI)
            .args(args)
            .env("CDP_CONTROL_URL", &url)
            .env("CDP_CONTROL_SCHEMA", schema)
            .env_remove("CDP_CUSTOMER_ACCOUNTS")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{args:?}: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    };
    let register = |name: &str| {
        let file = dir.join(format!("{name}.yaml"));
        std::fs::write(
            &file,
            format!(
                "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '/tmp/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '/tmp/out.parquet' }} }}\n"
            ),
        )
        .unwrap();
        cli(&["register", &file.display().to_string()]);
    };
    register("before");

    // The base backup (scripts/base-backup.sh), then more work.
    let scripts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts");
    let base_backup = |keep: &str| {
        let out = Command::new("bash")
            .arg(scripts.join("base-backup.sh"))
            .env("CDP_BACKUP_PG_URL", &url)
            .env("CDP_BACKUP_DIR", &base)
            .env("CDP_WAL_ARCHIVE_DIR", &archive)
            .env("CDP_BASE_BACKUP_KEEP", keep)
            .env("PG_BIN", &bin)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    };
    let backups = || -> Vec<PathBuf> {
        let mut found: Vec<PathBuf> = std::fs::read_dir(&base)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.join("backup_label").exists())
            .collect();
        found.sort();
        found
    };
    base_backup("7");
    let first = backups().remove(0);
    register("kept");
    let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    std::thread::sleep(std::time::Duration::from_millis(1500));
    let target: String = client.query_one("SELECT now()::text", &[]).unwrap().get(0);
    std::thread::sleep(std::time::Duration::from_millis(1500));
    register("late");
    // Archive what was written: a commit after the target lets recovery find where to stop.
    client.batch_execute("SELECT pg_switch_wal()").unwrap();
    drop(client);
    run(&bin.join("pg_ctl"), &["-D", &primary_text, "-w", "stop"]);

    // Restore to the moment between "kept" and "late".
    let drill = Command::new("bash")
        .arg(scripts.join("pitr-drill.sh"))
        .args([
            &first.display().to_string(),
            &archive.display().to_string(),
            &target,
        ])
        .env("PG_BIN", &bin)
        .env("CDP_BIN", CLI)
        .env("CDP_DRILL_USER", "cdp")
        .env("CDP_CONTROL_SCHEMA", schema)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&drill.stdout).into_owned();
    assert!(
        drill.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&drill.stderr)
    );
    let report: Value = serde_json::from_str(stdout.lines().last().unwrap_or("")).unwrap();
    assert_eq!(report["result"], "passed", "{report}");
    assert_eq!(
        report["pipelines"], 2,
        "before and kept, not late: {report}"
    );
    assert!(
        report["audit_entries_verified"].as_i64().unwrap_or(0) >= 2,
        "{report}"
    );

    // A target before the base backup cannot be reached: the drill says so.
    let too_early = Command::new("bash")
        .arg(scripts.join("pitr-drill.sh"))
        .args([
            &first.display().to_string(),
            &archive.display().to_string(),
            "2000-01-01 00:00:00+00",
        ])
        .env("PG_BIN", &bin)
        .env("CDP_BIN", CLI)
        .env("CDP_DRILL_USER", "cdp")
        .output()
        .unwrap();
    assert!(!too_early.status.success());
    assert!(String::from_utf8_lossy(&too_early.stderr).contains("before the base backup"));

    // Keeping one base backup removes the older one and the WAL only it needed.
    let segments = || -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&archive)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.len() == 24)
            .collect();
        names.sort();
        names
    };
    let before = segments();
    run(
        &bin.join("pg_ctl"),
        &["-D", &primary_text, "-l", &log, "-w", "start"],
    );
    base_backup("1");
    run(&bin.join("pg_ctl"), &["-D", &primary_text, "-w", "stop"]);
    let kept = backups();
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_ne!(kept[0], first);
    let after = segments();
    assert!(
        after.first() > before.first(),
        "the oldest WAL is gone: {before:?} -> {after:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}
