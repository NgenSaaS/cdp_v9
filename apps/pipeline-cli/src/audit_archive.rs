//! An append-only copy of the audit log outside the control database (E39-2).
//!
//! The audit table refuses updates and deletes and chains every entry to the one before it, so
//! `audit --verify` finds a change made with the trigger turned off. A database superuser can
//! still rewrite the whole table and recompute the chain. Shipping each entry, soon after it is
//! written, to storage the database's owners cannot change closes that: the copy holds the
//! entries as they were, and `audit --check-copy` compares the table with it.
//!
//! * The archive is a folder (`file://` or a plain path, for a write-once mount) or an object
//!   store bucket prefix (`s3://`, `gs://`, `az://`). Make it write-once: S3 Object Lock or a
//!   GCS / Azure retention policy on the bucket, set as the bucket's default so every object
//!   gets it. The platform never overwrites or deletes an object there.
//! * Entries go in files `audit-<first id>-<last id>.jsonl` (ids zero-padded to 15 digits, so
//!   names sort in order), one JSON entry a line, at most `batch` entries a file.
//! * Before shipping, the first new entry must follow the last shipped one in the chain; if it
//!   does not, the log was changed after it was shipped and nothing more is shipped
//!   (`PLAT-AUDIT-002`).

use control::Control;
use control::audit::{AuditRecord, follows};
use platform_core::Diagnostic;
use std::path::PathBuf;

const TAMPERED: &str = "PLAT-AUDIT-002";
const SETTINGS: &str = "PLAT-AUDIT-003";

/// Where the copy is kept.
pub enum Archive {
    Folder(PathBuf),
    #[cfg(feature = "object-store")]
    Bucket(connectors::object_io::Bucket),
}

fn tampered(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("audit_log", message).with_code(TAMPERED)
}

fn storage(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("audit.archive", message).with_code(SETTINGS)
}

/// The file name for entries `first` to `last`.
#[must_use]
pub fn file_name(first: i64, last: i64) -> String {
    format!("audit-{first:015}-{last:015}.jsonl")
}

fn range_of(name: &str) -> Option<(i64, i64)> {
    let (first, last) = name
        .strip_prefix("audit-")?
        .strip_suffix(".jsonl")?
        .split_once('-')?;
    Some((first.parse().ok()?, last.parse().ok()?))
}

impl Archive {
    /// Opens the archive a URL names.
    ///
    /// # Errors
    /// `PLAT-AUDIT-003` for an address this build cannot use.
    pub fn open(url: &str) -> Result<Self, Diagnostic> {
        if let Some(path) = url.strip_prefix("file://") {
            return Ok(Self::Folder(PathBuf::from(path)));
        }
        if !url.contains("://") {
            return Ok(Self::Folder(PathBuf::from(url)));
        }
        #[cfg(feature = "object-store")]
        {
            connectors::object_io::Bucket::open(url, &serde_json::Value::Null).map(Self::Bucket)
        }
        #[cfg(not(feature = "object-store"))]
        {
            Err(storage(
                "this build has no object storage: build with --features object-store, or use a folder",
            ))
        }
    }

    /// The archive's files, in order.
    fn files(&self) -> Result<Vec<(String, i64, i64)>, Diagnostic> {
        let names: Vec<String> = match self {
            Self::Folder(dir) => match std::fs::read_dir(dir) {
                Ok(entries) => entries
                    .filter_map(Result::ok)
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(e) => return Err(storage(format!("cannot list {}: {e}", dir.display()))),
            },
            #[cfg(feature = "object-store")]
            Self::Bucket(bucket) => bucket.list("")?,
        };
        let mut files: Vec<(String, i64, i64)> = names
            .into_iter()
            .filter_map(|n| range_of(&n).map(|(a, b)| (n, a, b)))
            .collect();
        files.sort_by_key(|(_, first, _)| *first);
        Ok(files)
    }

    fn read(&self, name: &str) -> Result<Vec<AuditRecord>, Diagnostic> {
        let bytes = match self {
            Self::Folder(dir) => std::fs::read(dir.join(name))
                .map_err(|e| storage(format!("cannot read {name}: {e}")))?,
            #[cfg(feature = "object-store")]
            Self::Bucket(bucket) => bucket.get(name)?,
        };
        String::from_utf8_lossy(&bytes)
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                serde_json::from_str(l)
                    .map_err(|e| tampered(format!("{name} holds a line that is not an entry: {e}")))
            })
            .collect()
    }

    /// Writes a new file; refuses to replace one.
    fn write(&self, name: &str, bytes: Vec<u8>) -> Result<(), Diagnostic> {
        let written = match self {
            Self::Folder(dir) => {
                use std::io::Write;
                std::fs::create_dir_all(dir)
                    .map_err(|e| storage(format!("cannot create {}: {e}", dir.display())))?;
                match std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(dir.join(name))
                {
                    Ok(mut file) => {
                        file.write_all(&bytes)
                            .and_then(|()| file.sync_all())
                            .map_err(|e| storage(format!("cannot write {name}: {e}")))?;
                        true
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => false,
                    Err(e) => return Err(storage(format!("cannot write {name}: {e}"))),
                }
            }
            #[cfg(feature = "object-store")]
            Self::Bucket(bucket) => bucket.put_new(name, bytes)?,
        };
        if written {
            Ok(())
        } else {
            Err(storage(format!(
                "{name} is already in the archive; another shipper is running, or the archive is ahead of what was listed"
            )))
        }
    }

    /// The last entry the archive holds.
    fn last(&self) -> Result<Option<AuditRecord>, Diagnostic> {
        match self.files()?.last() {
            Some((name, _, _)) => Ok(self.read(name)?.pop()),
            None => Ok(None),
        }
    }
}

/// What a shipping pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Shipped {
    pub files: usize,
    pub entries: usize,
    /// The last entry now in the archive.
    pub last: i64,
}

/// Ships every entry the archive does not hold yet, `batch` entries a file.
///
/// # Errors
/// `PLAT-AUDIT-002` when the table no longer follows what was shipped, `PLAT-AUDIT-001` for a
/// broken chain among the new entries, `PLAT-AUDIT-003` for the archive.
pub fn ship(control: &mut Control, archive: &Archive, batch: i64) -> Result<Shipped, Diagnostic> {
    let last = archive.last()?;
    let mut previous = last.as_ref().map_or_else(String::new, |r| r.hash.clone());
    let mut after = last.as_ref().map_or(0, |r| r.id);
    let mut done = Shipped {
        last: after,
        ..Shipped::default()
    };
    loop {
        let entries = control.audit_after(after, batch.max(1))?;
        let (Some(first), Some(end)) = (entries.first(), entries.last()) else {
            break;
        };
        for entry in &entries {
            if !follows(&previous, entry) {
                return Err(if entry.id == first.id && after > 0 {
                    tampered(format!(
                        "entry {} does not follow entry {after}, the last one shipped: the log was changed after it was shipped",
                        entry.id
                    ))
                } else {
                    Diagnostic::invalid(
                        "audit_log",
                        format!("entry {} does not match the chain", entry.id),
                    )
                    .with_code("PLAT-AUDIT-001")
                });
            }
            previous.clone_from(&entry.hash);
        }
        let mut text = String::new();
        for entry in &entries {
            text.push_str(&serde_json::to_string(entry).unwrap_or_default());
            text.push('\n');
        }
        archive.write(&file_name(first.id, end.id), text.into_bytes())?;
        control.set_audit_shipped(end.id)?;
        done.files += 1;
        done.entries += entries.len();
        done.last = end.id;
        after = end.id;
    }
    Ok(done)
}

/// What a check found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Checked {
    /// Entries in the archive, each matching the table.
    pub archived: usize,
    /// Entries in the table after the last archived one.
    pub unshipped: usize,
}

/// Compares the table with the archive: every archived entry must be in the table unchanged,
/// nothing may have been added among them, and the archive's own chain must hold.
///
/// # Errors
/// `PLAT-AUDIT-002` naming the first entry removed, changed or added; `PLAT-AUDIT-003` for the
/// archive.
pub fn check(control: &mut Control, archive: &Archive) -> Result<Checked, Diagnostic> {
    let mut previous = String::new();
    let mut checked = Checked::default();
    let mut last_id = 0;
    for (name, first, last) in archive.files()? {
        let copy = archive.read(&name)?;
        if copy.first().map(|e| e.id) != Some(first) || copy.last().map(|e| e.id) != Some(last) {
            return Err(tampered(format!(
                "{name} does not hold the entries its name says"
            )));
        }
        for entry in &copy {
            if !follows(&previous, entry) {
                return Err(tampered(format!(
                    "the archive's entry {} does not follow the one before it: the archive is incomplete or was changed",
                    entry.id
                )));
            }
            previous.clone_from(&entry.hash);
        }
        let table = control.audit_between(first, last)?;
        let mut rows = table.iter().peekable();
        for entry in &copy {
            // Rows in the table between archived entries were added after shipping.
            if let Some(row) = rows.peek()
                && row.id < entry.id
            {
                return Err(tampered(format!(
                    "entry {} is in the table but not in the archive: it was added after shipping",
                    row.id
                )));
            }
            match rows.next() {
                Some(row) if row.id == entry.id && row == entry => {}
                Some(row) if row.id == entry.id => {
                    return Err(tampered(format!(
                        "entry {} differs from the archived copy: it was changed",
                        entry.id
                    )));
                }
                _ => {
                    return Err(tampered(format!(
                        "entry {} is in the archive but not in the table: it was removed",
                        entry.id
                    )));
                }
            }
        }
        if let Some(extra) = rows.next() {
            return Err(tampered(format!(
                "entry {} is in the table but not in the archive: it was added after shipping",
                extra.id
            )));
        }
        checked.archived += copy.len();
        last_id = last;
    }
    // A gap between archive files would show as a broken chain above; what follows is unshipped.
    let mut after = last_id;
    loop {
        let rest = control.audit_after(after, 10_000)?;
        let Some(end) = rest.last() else { break };
        after = end.id;
        checked.unshipped += rest.len();
    }
    Ok(checked)
}

/// Ships on a timer from the scheduler when `CDP_AUDIT_ARCHIVE_URL` is set: every
/// `CDP_AUDIT_ARCHIVE_SECONDS` (default 300). A failure is logged and tried again next time;
/// `cdp_audit_unshipped_age_seconds` and its alert show it.
pub fn ship_due(control: &mut Control) {
    static LAST: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let Some(url) = std::env::var("CDP_AUDIT_ARCHIVE_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let every = std::env::var("CDP_AUDIT_ARCHIVE_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300_u64)
        .max(10);
    let due = LAST.lock().is_ok_and(|mut last| {
        let due = last.is_none_or(|t| t.elapsed().as_secs() >= every);
        if due {
            *last = Some(std::time::Instant::now());
        }
        due
    });
    if !due {
        return;
    }
    match Archive::open(&url).and_then(|archive| ship(control, &archive, 10_000)) {
        Ok(Shipped { entries: 0, .. }) => {}
        Ok(done) => eprintln!(
            "audit: shipped {} entries in {} file(s), up to entry {}",
            done.entries, done.files, done.last
        ),
        Err(error) => eprintln!("warning: could not ship the audit log: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_sort_in_order_and_read_back() {
        assert_eq!(
            file_name(7, 42),
            "audit-000000000000007-000000000000042.jsonl"
        );
        assert_eq!(range_of(&file_name(7, 42)), Some((7, 42)));
        assert!(file_name(9, 9) < file_name(10, 10));
        assert_eq!(range_of("notes.txt"), None);
    }

    #[test]
    fn a_folder_archive_never_replaces_a_file() {
        let dir = std::env::temp_dir().join(format!("cdp-audit-arch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let archive = Archive::open(dir.to_str().unwrap()).unwrap();
        archive
            .write(
                "audit-000000000000001-000000000000001.jsonl",
                b"a\n".to_vec(),
            )
            .unwrap();
        let again = archive
            .write(
                "audit-000000000000001-000000000000001.jsonl",
                b"b\n".to_vec(),
            )
            .unwrap_err();
        assert_eq!(again.code, SETTINGS);
        assert_eq!(
            std::fs::read(dir.join("audit-000000000000001-000000000000001.jsonl")).unwrap(),
            b"a\n"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
