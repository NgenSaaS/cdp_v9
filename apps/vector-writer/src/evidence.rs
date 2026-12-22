//! Evidence and dead letters (E29-16): a record of every run that did something, and a list of
//! what could not be copied and why.
//!
//! Both are JSON lines files, bounded, and neither holds a customer's values. A run record has
//! counts, where in the source the run started and ended, what it wrote to (database kind and
//! embedding model), and a checksum over the ids and text hashes it wrote and removed, so two
//! copies of the same data can be compared without the data. A dead letter points at the record
//! (its id and its place in the feed or topic) and says why; to look at the record, read it from
//! the source at that place.
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

/// One run.
#[derive(Clone, Debug, Serialize)]
pub struct RunRecord {
    pub run_id: String,
    /// `sync`, `backfill` or `dry_run`.
    pub kind: &'static str,
    /// `platform_feed` or `kafka`.
    pub source: &'static str,
    pub started_at: i64,
    pub finished_at: i64,
    /// `ok` or `failed`.
    pub outcome: &'static str,
    /// Why it failed (never a customer value).
    pub error: Option<String>,
    /// Counts. After a failure they cover what was done before it.
    pub counts: BTreeMap<&'static str, u64>,
    pub blocked_by_reason: BTreeMap<String, u64>,
    pub redactions: BTreeMap<String, u64>,
    /// Where the run began and where it got to: a feed position, or an offset per partition.
    pub from: Value,
    pub to: Value,
    pub target: String,
    pub embedding: String,
    /// SHA-256 over the sorted ids and text hashes written and the ids removed.
    pub checksum: String,
}

/// A record that was not copied.
#[derive(Clone, Debug, Serialize)]
pub struct DeadLetter {
    pub at: i64,
    pub run_id: String,
    /// The customer id; none for a message that had no readable id.
    pub id: Option<String>,
    pub reason: String,
    pub detail: String,
    /// The feed position (`seq`) or `partition:offset`, where the record can be read again.
    pub position: String,
}

/// A bounded JSON lines file.
pub struct Log {
    path: PathBuf,
    keep: usize,
    lines: usize,
}

impl Log {
    /// Opens (and counts) the file, which need not exist yet.
    ///
    /// # Errors
    /// When the folder cannot be made or the file cannot be read.
    pub fn open(path: &Path, keep: usize) -> Result<Self, String> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        }
        let lines = match std::fs::read_to_string(path) {
            Ok(t) => t.lines().count(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        Ok(Self {
            path: path.to_owned(),
            keep,
            lines,
        })
    }

    /// Adds one line; when the file has grown to twice `keep` lines, only the newest `keep` stay.
    ///
    /// # Errors
    /// When the file cannot be written.
    pub fn append<T: Serialize>(&mut self, item: &T) -> Result<(), String> {
        let line = serde_json::to_string(item).map_err(|e| e.to_string())?;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(|e| format!("{}: {e}", self.path.display()))?;
        writeln!(f, "{line}").map_err(|e| format!("{}: {e}", self.path.display()))?;
        self.lines += 1;
        if self.lines >= self.keep * 2 {
            self.trim()?;
        }
        Ok(())
    }

    fn trim(&mut self) -> Result<(), String> {
        let text = std::fs::read_to_string(&self.path)
            .map_err(|e| format!("{}: {e}", self.path.display()))?;
        let all: Vec<&str> = text.lines().collect();
        let kept = &all[all.len().saturating_sub(self.keep)..];
        let tmp = self.path.with_extension("tmp");
        std::fs::write(&tmp, kept.join("\n") + "\n")
            .and_then(|()| std::fs::rename(&tmp, &self.path))
            .map_err(|e| format!("{}: {e}", self.path.display()))?;
        self.lines = kept.len();
        Ok(())
    }
}

/// The checksum of a run: the ids and text hashes written, and the ids removed, in sorted order
/// so the order of paging does not matter.
#[must_use]
pub fn checksum(written: &[(String, String)], removed: &[String]) -> String {
    let mut lines: Vec<String> = written
        .iter()
        .map(|(id, h)| format!("+\t{id}\t{h}"))
        .chain(removed.iter().map(|id| format!("-\t{id}")))
        .collect();
    lines.sort();
    let mut d = Sha256::new();
    for l in &lines {
        d.update(l.as_bytes());
        d.update(b"\n");
    }
    d.finalize().iter().fold(String::new(), |mut s, b| {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// Seconds since 1970.
#[must_use]
pub fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_checksum_ignores_order_and_changes_with_content() {
        let a = vec![
            ("a".to_owned(), "h1".to_owned()),
            ("b".to_owned(), "h2".to_owned()),
        ];
        let mut b = a.clone();
        b.reverse();
        assert_eq!(
            checksum(&a, &["c".to_owned()]),
            checksum(&b, &["c".to_owned()])
        );
        assert_ne!(checksum(&a, &[]), checksum(&a, &["c".to_owned()]));
        let mut changed = a.clone();
        changed[0].1 = "h9".to_owned();
        assert_ne!(checksum(&a, &[]), checksum(&changed, &[]));
        assert_eq!(checksum(&[], &[]).len(), 64);
    }

    #[test]
    fn a_log_is_bounded_and_keeps_the_newest() {
        let dir = std::env::temp_dir().join(format!("vw-ev-{}", std::process::id()));
        let path = dir.join("log.jsonl");
        let mut log = Log::open(&path, 3).unwrap();
        for n in 0..10 {
            log.append(&serde_json::json!({"n": n})).unwrap();
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let ns: Vec<i64> = text
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l).unwrap()["n"]
                    .as_i64()
                    .unwrap()
            })
            .collect();
        assert!(
            ns.len() < 6 && ns.last() == Some(&9) && ns.len() >= 3,
            "{ns:?}"
        );
        // Reopening counts what is there.
        let again = Log::open(&path, 3).unwrap();
        assert_eq!(again.lines, ns.len());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
