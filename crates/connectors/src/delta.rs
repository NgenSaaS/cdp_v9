//! Delta Lake tables as a source (E19-1).
//!
//! A Delta table is Parquet files plus a transaction log, `_delta_log/<version>.json`. The
//! files a reader must use are the ones the log has added and not since removed. This reads
//! the log, works out those files and hands them to the Parquet reader; the table is not
//! changed and nothing is written.
//!
//! - **Where:** `path` is the table folder, local or an object URL (`s3://`, `gs://`, `az://`).
//! - **Version:** the latest commit. Time travel is not offered.
//! - **Log:** replayed from commit 0, so the log must still hold every commit. A table whose
//!   old commits were cleaned up behind a checkpoint is refused, with the reason.
//! - **Refused, with the reason:** partitioned tables (their partition values are not in the
//!   files), deletion vectors and column mapping. A reader that ignored them would return
//!   wrong rows, so this one does not read such a table.

use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::PathBuf;

fn refuse(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("spec.source.config.path", message).with_code("PLAT-DELTA-001")
}

/// The active files of a table at its latest version.
#[derive(Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// The latest commit read.
    pub version: i64,
    /// Data files, relative to the table folder, in path order.
    pub files: Vec<String>,
}

/// A path as the log writes it: URL-encoded.
fn decode(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Some(hex) = path.get(i + 1..i + 3)
            && let Ok(byte) = u8::from_str_radix(hex, 16)
        {
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Replays commits (version, text of the commit file) into the table's active files.
///
/// # Errors
/// `PLAT-DELTA-001` for a log that does not start at commit 0 or has a gap, a table this
/// reader cannot read correctly, or a line that is not JSON.
pub fn replay(commits: &[(i64, String)]) -> Result<Snapshot, Diagnostic> {
    let Some((first, _)) = commits.first() else {
        return Err(refuse("not a Delta table: _delta_log holds no commit"));
    };
    if *first != 0 {
        return Err(refuse(format!(
            "the log starts at commit {first}: older commits were cleaned up behind a checkpoint, which this reader does not read"
        )));
    }
    let mut active = BTreeSet::new();
    let mut previous = -1;
    for (version, text) in commits {
        if *version != previous + 1 {
            return Err(refuse(format!(
                "the log has no commit {} (it goes from {previous} to {version})",
                previous + 1
            )));
        }
        previous = *version;
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            let action: Value = serde_json::from_str(line)
                .map_err(|e| refuse(format!("commit {version} is not a Delta log: {e}")))?;
            apply(&action, &mut active)?;
        }
    }
    Ok(Snapshot {
        version: previous,
        files: active.into_iter().collect(),
    })
}

fn apply(action: &Value, active: &mut BTreeSet<String>) -> Result<(), Diagnostic> {
    if let Some(meta) = action.get("metaData") {
        if meta
            .get("partitionColumns")
            .and_then(Value::as_array)
            .is_some_and(|c| !c.is_empty())
        {
            return Err(refuse(
                "the table is partitioned: partition values are not in its files, so reading them would drop a column",
            ));
        }
        let mode = meta
            .pointer("/configuration/delta.columnMapping.mode")
            .and_then(Value::as_str);
        if matches!(mode, Some("name" | "id")) {
            return Err(refuse(
                "the table uses column mapping: its files name columns differently from the table",
            ));
        }
    }
    if let Some(protocol) = action.get("protocol") {
        let wants = |key: &str| {
            protocol
                .get(key)
                .and_then(Value::as_array)
                .is_some_and(|f| {
                    f.iter()
                        .any(|v| matches!(v.as_str(), Some("deletionVectors" | "columnMapping")))
                })
        };
        if wants("readerFeatures") {
            return Err(refuse(
                "the table needs deletion vectors or column mapping, which this reader does not apply",
            ));
        }
    }
    if let Some(add) = action.get("add") {
        if add.get("deletionVector").is_some_and(|d| !d.is_null()) {
            return Err(refuse(
                "a file has a deletion vector: rows deleted from it would still be read",
            ));
        }
        if let Some(path) = add.get("path").and_then(Value::as_str) {
            active.insert(decode(path));
        }
    }
    if let Some(path) = action.pointer("/remove/path").and_then(Value::as_str) {
        active.remove(&decode(path));
    }
    Ok(())
}

fn version_of(name: &str) -> Option<i64> {
    let stem = name.strip_suffix(".json")?;
    (stem.len() == 20 && stem.bytes().all(|b| b.is_ascii_digit())).then(|| stem.parse().ok())?
}

/// The table folder without a trailing slash.
fn root(path: &str) -> &str {
    path.trim_end_matches('/')
}

/// The commits of a table in object storage.
#[cfg(feature = "object-store")]
fn object_commits(table: &str, config: &Value) -> Result<Vec<(i64, String)>, Diagnostic> {
    let fetched =
        crate::object_io::fetch(&format!("{table}/_delta_log/*.json"), config).map_err(|e| {
            if e.code == "PLAT-SRC-005" {
                refuse("not a Delta table: no _delta_log/*.json commit at that path")
            } else {
                e
            }
        })?;
    let mut commits = Vec::new();
    for (url, file) in fetched.urls.iter().zip(&fetched.files) {
        let name = url.rsplit('/').next().unwrap_or_default();
        if let Some(version) = version_of(name) {
            commits.push((version, read(file)?));
        }
    }
    Ok(commits)
}

#[cfg(not(feature = "object-store"))]
fn object_commits(_table: &str, _config: &Value) -> Result<Vec<(i64, String)>, Diagnostic> {
    Err(refuse(
        "object storage needs a build with --features object-store (the container image has it)",
    ))
}

/// Reads the log of the table at `path` and returns its latest snapshot.
///
/// # Errors
/// `PLAT-DELTA-001` for a table this reader refuses; a listing or transfer diagnostic when
/// an object store cannot be read.
pub fn snapshot(path: &str, config: &Value) -> Result<Snapshot, Diagnostic> {
    let table = root(path);
    let mut commits: Vec<(i64, String)> = Vec::new();
    if crate::formats::is_object_url(table) {
        commits = object_commits(table, config)?;
    } else {
        let log = PathBuf::from(table).join("_delta_log");
        let entries = std::fs::read_dir(&log)
            .map_err(|_| refuse("not a Delta table: there is no _delta_log folder at that path"))?;
        for entry in entries.filter_map(Result::ok) {
            if let Some(version) = version_of(&entry.file_name().to_string_lossy()) {
                commits.push((version, read(&entry.path())?));
            }
        }
    }
    commits.sort_by_key(|(version, _)| *version);
    replay(&commits)
}

fn read(path: &std::path::Path) -> Result<String, Diagnostic> {
    std::fs::read_to_string(path).map_err(|e| refuse(format!("cannot read the log: {e}")))
}

/// The files of a snapshot as full paths or URLs.
#[must_use]
pub fn data_files(path: &str, snapshot: &Snapshot) -> Vec<String> {
    let table = root(path);
    snapshot
        .files
        .iter()
        .map(|f| format!("{table}/{f}"))
        .collect()
}

/// The connector descriptor; the reading is `snapshot` here and the Parquet reader.
pub struct DeltaConnector;

impl Connector for DeltaConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "delta".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "latest version only; partitioned tables, deletion vectors, column mapping and logs without commit 0 are refused".into(),
                    ],
                    evidence: vec!["delta tests".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: false,
                    parameters: vec![],
                    limitations: vec!["source only".into()],
                    evidence: vec![],
                },
            ],
        }
    }
    fn validate(&self) -> Result<(), Diagnostic> {
        Ok(())
    }
    fn contract(&self) -> ConnectorContract {
        ConnectorContract {
            version: "platform/v1".into(),
            config_schema: "delta/v1".into(),
            secret_reference_fields: vec![],
            lifecycle: vec!["validate".into(), "read".into(), "close".into()],
            schema_discovery: false,
            retry_policy: "caller-managed; a table is read from a snapshot of its log".into(),
            state_semantics: "none: a run reads the latest version".into(),
            telemetry_events: vec!["connector.read".into()],
            limitations: vec!["source only, latest version".into()],
            conformance_evidence: vec![
                "crates/connectors/src/delta.rs::the_active_files_are_the_added_ones_minus_the_removed".into(),
                "apps/pipeline-cli/tests/delta.rs::a_delta_table_loads_only_its_current_files_and_refuses_what_it_would_misread".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(lines: &[&str]) -> String {
        lines.join("\n")
    }

    #[test]
    fn the_active_files_are_the_added_ones_minus_the_removed() {
        let log = vec![
            (
                0,
                commit(&[
                    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
                    r#"{"metaData":{"partitionColumns":[],"configuration":{}}}"#,
                    r#"{"add":{"path":"a.parquet","partitionValues":{}}}"#,
                    r#"{"add":{"path":"b%20c.parquet","partitionValues":{}}}"#,
                ]),
            ),
            (
                1,
                commit(&[
                    r#"{"remove":{"path":"a.parquet"}}"#,
                    r#"{"add":{"path":"d.parquet"}}"#,
                ]),
            ),
        ];
        let snapshot = replay(&log).unwrap();
        assert_eq!(snapshot.version, 1);
        assert_eq!(snapshot.files, ["b c.parquet", "d.parquet"]);
        assert_eq!(
            data_files("s3://lake/t/", &snapshot),
            ["s3://lake/t/b c.parquet", "s3://lake/t/d.parquet"]
        );
    }

    #[test]
    fn what_this_reader_would_get_wrong_is_refused_with_the_reason() {
        let partitioned = vec![(0, r#"{"metaData":{"partitionColumns":["day"]}}"#.to_owned())];
        assert!(
            replay(&partitioned)
                .unwrap_err()
                .message
                .contains("partitioned")
        );
        let mapped = vec![(
            0,
            r#"{"metaData":{"partitionColumns":[],"configuration":{"delta.columnMapping.mode":"name"}}}"#.to_owned(),
        )];
        assert!(
            replay(&mapped)
                .unwrap_err()
                .message
                .contains("column mapping")
        );
        let vector = vec![(
            0,
            r#"{"add":{"path":"a.parquet","deletionVector":{"storageType":"u"}}}"#.to_owned(),
        )];
        assert!(
            replay(&vector)
                .unwrap_err()
                .message
                .contains("deletion vector")
        );
        let feature = vec![(
            0,
            r#"{"protocol":{"readerFeatures":["deletionVectors"]}}"#.to_owned(),
        )];
        assert!(replay(&feature).is_err());
    }

    #[test]
    fn a_log_that_does_not_start_at_zero_or_has_a_gap_is_refused() {
        let cleaned = vec![(11, r#"{"add":{"path":"a"}}"#.to_owned())];
        assert!(replay(&cleaned).unwrap_err().message.contains("checkpoint"));
        let gap = vec![
            (0, r#"{"add":{"path":"a"}}"#.to_owned()),
            (2, r#"{"add":{"path":"b"}}"#.to_owned()),
        ];
        assert!(replay(&gap).unwrap_err().message.contains("no commit 1"));
        assert!(
            replay(&[])
                .unwrap_err()
                .message
                .contains("not a Delta table")
        );
        assert!(replay(&[(0, "not json".to_owned())]).is_err());
    }

    #[test]
    fn only_commit_files_are_versions() {
        assert_eq!(version_of("00000000000000000007.json"), Some(7));
        assert_eq!(version_of("00000000000000000007.checkpoint.parquet"), None);
        assert_eq!(version_of("_last_checkpoint"), None);
        assert_eq!(version_of("7.json"), None);
    }
}
