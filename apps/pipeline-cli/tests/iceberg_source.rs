//! The Iceberg source and snapshot upkeep (E38-1): a table written by the platform's sink is
//! read back through an `iceberg` source pipeline, now and as it was, and old snapshots are
//! expired when the sink is asked to keep only the latest.
#![cfg(feature = "iceberg")]

use std::path::{Path, PathBuf};
use std::process::Command;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-icesrc-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("wh")).unwrap();
    dir
}

/// The integration database, which also holds the SQL catalog.
fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url
}

fn table(dir: &Path, ns: &str) -> String {
    format!(
        "url: secret://env/CDP_IT_PG_URL
      table: {ns}.orders
      catalog: {{ type: sql, name: lake, warehouse: 'file://{d}/wh' }}",
        d = dir.display()
    )
}

fn write_pipeline(dir: &Path, ns: &str, expire: &str) -> PathBuf {
    let path = dir.join("write.yaml");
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
      {t}
{expire}",
            d = dir.display(),
            t = table(dir, ns)
        ),
    )
    .unwrap();
    path
}

fn read_pipeline(dir: &Path, ns: &str, extra: &str, out: &str) -> PathBuf {
    let path = dir.join(format!("{out}.yaml"));
    std::fs::write(
        &path,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: from-iceberg-{out} }}
spec:
  lifecycle: one_time
  source:
    connector: iceberg
    config:
      {t}
{extra}
  sink: {{ connector: csv, config: {{ path: '{d}/{out}.csv' }} }}
",
            d = dir.display(),
            t = table(dir, ns)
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

fn ok(dir: &Path, file: &Path) {
    let out = run(dir, file);
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The ids in a CSV the read pipelines wrote, sorted.
fn ids(dir: &Path, out: &str) -> Vec<String> {
    let text = std::fs::read_to_string(dir.join(format!("{out}.csv"))).unwrap();
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().unwrap().split(',').collect();
    let at = header.iter().position(|h| *h == "id").unwrap();
    let mut ids: Vec<String> = lines
        .map(|l| l.split(',').nth(at).unwrap().to_owned())
        .collect();
    ids.sort();
    ids
}

/// The table's snapshot count, from its newest metadata file on disk.
fn snapshots(dir: &Path, ns: &str) -> usize {
    let meta = dir.join("wh").join(ns).join("orders").join("metadata");
    let newest = std::fs::read_dir(&meta)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .max_by_key(|p| std::fs::metadata(p).and_then(|m| m.modified()).unwrap())
        .unwrap();
    let doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(newest).unwrap()).unwrap();
    doc["snapshots"].as_array().map_or(0, Vec::len)
}

/// Now in RFC 3339, from the clock (UTC).
fn now_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let (days, rest) = (secs / 86_400, secs % 86_400);
    // Days since 1970-01-01 to a civil date (Howard Hinnant's algorithm).
    let z = i64::try_from(days).unwrap() + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60
    )
}

#[test]
fn a_table_is_read_now_and_as_it_was() {
    if database().is_none() {
        return;
    }
    let dir = scratch("travel");
    let ns = format!("travel{}", std::process::id());
    let write = write_pipeline(&dir, &ns, "");
    std::fs::write(dir.join("in.csv"), "id,name\n1,ada\n2,grace\n").unwrap();
    ok(&dir, &write);
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let between = now_rfc3339();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    std::fs::write(dir.join("in.csv"), "id,name\n3,edsger\n").unwrap();
    ok(&dir, &write);
    assert_eq!(snapshots(&dir, &ns), 2);

    ok(&dir, &read_pipeline(&dir, &ns, "", "now"));
    assert_eq!(ids(&dir, "now"), ["1", "2", "3"]);

    let then = format!("      as_of: '{between}'");
    ok(&dir, &read_pipeline(&dir, &ns, &then, "then"));
    assert_eq!(ids(&dir, "then"), ["1", "2"]);

    // Only some columns.
    let some = "      columns: [id]";
    ok(&dir, &read_pipeline(&dir, &ns, some, "some"));
    let header = std::fs::read_to_string(dir.join("some.csv")).unwrap();
    assert_eq!(header.lines().next(), Some("id"));

    // A time before the table existed, and an unknown snapshot, are refused.
    let early = read_pipeline(&dir, &ns, "      as_of: '2001-01-01T00:00:00Z'", "early");
    let out = run(&dir, &early);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("PLAT-ICE-006")
            || String::from_utf8_lossy(&out.stderr).contains("PLAT-ICE-006")
    );
    let unknown = read_pipeline(&dir, &ns, "      snapshot_id: 42", "unknown");
    let out = run(&dir, &unknown);
    assert!(!out.status.success());
}

#[test]
fn old_snapshots_are_expired_when_asked() {
    if database().is_none() {
        return;
    }
    let dir = scratch("expire");
    let ns = format!("expire{}", std::process::id());
    let write = write_pipeline(&dir, &ns, "      expire: { retain_last: 1 }\n");
    for (n, rows) in ["id\n1\n", "id\n2\n", "id\n3\n"].iter().enumerate() {
        std::fs::write(dir.join("in.csv"), rows).unwrap();
        ok(&dir, &write);
        assert_eq!(snapshots(&dir, &ns), 1, "after write {}", n + 1);
    }
    // Expiring history keeps the data: every row is still there.
    ok(&dir, &read_pipeline(&dir, &ns, "", "all"));
    assert_eq!(ids(&dir, "all"), ["1", "2", "3"]);
}
