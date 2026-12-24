//! Durable pipeline state with exclusive ownership (E6-1).
//!
//! A run first takes the pipeline's lease; a second runner gets
//! `PLAT-STATE-001` until the first finishes or dies. Each lease carries a
//! fencing token that only grows, and a checkpoint is accepted only from the
//! current token's holder (`PLAT-STATE-002`), so a stale runner can never
//! overwrite newer progress.
//!
//! * [`FileStore`] (Lean, one machine): an OS file lock per pipeline, released
//!   by the operating system if the process dies; checkpoints are written to a
//!   temporary file, fsynced and renamed into place.
//! * [`PostgresStore`] (shared): a session advisory lock on a dedicated
//!   connection, released by the server if the runner disconnects; tokens and
//!   checkpoints live in the `cdp_state` schema.
use platform_core::Diagnostic;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};

pub const CHECKPOINT_VERSION: &str = "platform/v2";

/// Committed progress of a pipeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredCheckpoint {
    pub version: String,
    pub pipeline: String,
    /// The incremental cursor to resume after; `None` for full reloads.
    pub position: Option<String>,
    pub run_id: String,
    pub fencing_token: u64,
    pub rows: u64,
    /// RFC 3339 commit time.
    pub committed_at: String,
    /// The columns the run wrote, for schema drift detection (E7-6);
    /// absent in checkpoints from before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Vec<ColumnSchema>>,
}

/// A written column: its name and Arrow type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
}

/// Exclusive ownership of one pipeline's state for one run.
#[derive(Debug, PartialEq, Eq)]
pub struct Lease {
    pub pipeline: String,
    pub owner: String,
    pub fencing_token: u64,
}

pub trait DurableStore {
    /// Takes the pipeline's lease.
    ///
    /// # Errors
    /// `PLAT-STATE-001` when another runner holds it.
    fn acquire(&mut self, pipeline: &str, owner: &str) -> Result<Lease, Diagnostic>;
    /// The last committed checkpoint.
    ///
    /// # Errors
    /// Returns a diagnostic for unreadable or foreign state.
    fn load(&mut self, pipeline: &str) -> Result<Option<StoredCheckpoint>, Diagnostic>;
    /// Commits progress. Call only after the sink effect is durable.
    ///
    /// # Errors
    /// `PLAT-STATE-002` when the lease is no longer current.
    fn commit(&mut self, lease: &Lease, checkpoint: &StoredCheckpoint) -> Result<(), Diagnostic>;
    /// Gives the lease up.
    ///
    /// # Errors
    /// Returns a diagnostic when the store cannot be reached.
    fn release(&mut self, lease: Lease) -> Result<(), Diagnostic>;
}

fn state_error(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        kind: platform_core::DiagnosticKind::Execution,
        severity: platform_core::DiagnosticSeverity::Error,
        code: code.into(),
        message: message.into(),
        path: Some("state".into()),
        remediation: None,
    }
}

fn held(pipeline: &str) -> Diagnostic {
    state_error(
        "PLAT-STATE-001",
        format!("pipeline {pipeline} is already running elsewhere"),
    )
    .with_remediation(
        "wait for the other run to finish; a crashed run releases its lease automatically",
    )
}

fn fenced(pipeline: &str) -> Diagnostic {
    state_error(
        "PLAT-STATE-002",
        format!("this run no longer owns pipeline {pipeline}; its progress was not committed"),
    )
    .with_remediation("rerun the pipeline; idempotent sinks make the rerun safe")
}

fn safe_name(pipeline: &str) -> Result<&str, Diagnostic> {
    if !pipeline.is_empty()
        && pipeline
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '@'))
        && !pipeline.starts_with('.')
    {
        Ok(pipeline)
    } else {
        Err(state_error(
            "PLAT-STATE-003",
            "pipeline names in state must be letters, digits, '-', '_', '.' or '@' (a customer's pipeline is stored as customer@name)",
        ))
    }
}

/// Single-node store under a directory.
pub struct FileStore {
    directory: PathBuf,
    locks: Vec<(String, File)>,
}

impl FileStore {
    /// Opens (and creates) the state directory.
    ///
    /// # Errors
    /// Returns a diagnostic when the directory cannot be created.
    pub fn open(directory: impl Into<PathBuf>) -> Result<Self, Diagnostic> {
        let directory = directory.into();
        std::fs::create_dir_all(&directory).map_err(|e| {
            state_error(
                "PLAT-STATE-004",
                format!("cannot create state directory: {e}"),
            )
        })?;
        Ok(Self {
            directory,
            locks: Vec::new(),
        })
    }

    fn path(&self, pipeline: &str, suffix: &str) -> Result<PathBuf, Diagnostic> {
        Ok(self
            .directory
            .join(format!("{}.{suffix}", safe_name(pipeline)?)))
    }

    fn io(error: &std::io::Error) -> Diagnostic {
        state_error("PLAT-STATE-004", format!("state file error: {error}"))
    }

    /// Writes `bytes` so that a crash leaves either the old or the new file.
    fn replace(path: &Path, bytes: &[u8]) -> Result<(), Diagnostic> {
        let temporary = path.with_extension("tmp");
        let mut file = File::create(&temporary).map_err(|e| Self::io(&e))?;
        file.write_all(bytes).map_err(|e| Self::io(&e))?;
        file.sync_all().map_err(|e| Self::io(&e))?;
        std::fs::rename(&temporary, path).map_err(|e| Self::io(&e))?;
        if let Some(parent) = path.parent()
            && let Ok(directory) = File::open(parent)
        {
            // Persist the rename itself (not supported on every platform).
            let _ = directory.sync_all();
        }
        Ok(())
    }

    fn token(&self, pipeline: &str) -> Result<u64, Diagnostic> {
        match std::fs::read_to_string(self.path(pipeline, "token")?) {
            Ok(text) => text
                .trim()
                .parse()
                .map_err(|_| state_error("PLAT-STATE-004", "corrupt fencing token file")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(Self::io(&e)),
        }
    }
}

impl DurableStore for FileStore {
    fn acquire(&mut self, pipeline: &str, owner: &str) -> Result<Lease, Diagnostic> {
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.path(pipeline, "lock")?)
            .map_err(|e| Self::io(&e))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Err(held(pipeline)),
            Err(std::fs::TryLockError::Error(e)) => return Err(Self::io(&e)),
        }
        let token = self
            .token(pipeline)?
            .checked_add(1)
            .ok_or_else(|| state_error("PLAT-STATE-004", "fencing token overflow"))?;
        Self::replace(&self.path(pipeline, "token")?, token.to_string().as_bytes())?;
        self.locks.push((pipeline.to_owned(), lock));
        Ok(Lease {
            pipeline: pipeline.to_owned(),
            owner: owner.to_owned(),
            fencing_token: token,
        })
    }

    fn load(&mut self, pipeline: &str) -> Result<Option<StoredCheckpoint>, Diagnostic> {
        let bytes = match std::fs::read(self.path(pipeline, "checkpoint.json")?) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(Self::io(&e)),
        };
        let checkpoint: StoredCheckpoint = serde_json::from_slice(&bytes)
            .map_err(|e| state_error("PLAT-STATE-004", format!("corrupt checkpoint: {e}")))?;
        if checkpoint.pipeline != pipeline || checkpoint.version != CHECKPOINT_VERSION {
            return Err(state_error(
                "PLAT-STATE-004",
                "checkpoint belongs to another pipeline or version",
            ));
        }
        Ok(Some(checkpoint))
    }

    fn commit(&mut self, lease: &Lease, checkpoint: &StoredCheckpoint) -> Result<(), Diagnostic> {
        let holds_lock = self.locks.iter().any(|(p, _)| *p == lease.pipeline);
        if !holds_lock
            || self.token(&lease.pipeline)? != lease.fencing_token
            || checkpoint.fencing_token != lease.fencing_token
        {
            return Err(fenced(&lease.pipeline));
        }
        let bytes = serde_json::to_vec_pretty(checkpoint)
            .map_err(|e| state_error("PLAT-STATE-004", e.to_string()))?;
        Self::replace(&self.path(&lease.pipeline, "checkpoint.json")?, &bytes)
    }

    fn release(&mut self, lease: Lease) -> Result<(), Diagnostic> {
        // Dropping the file releases the OS lock.
        self.locks.retain(|(p, _)| *p != lease.pipeline);
        Ok(())
    }
}

/// Shared store in a `PostgreSQL` database (schema `cdp_state`).
pub struct PostgresStore {
    client: postgres::Client,
}

fn db(error: &postgres::Error) -> Diagnostic {
    let message = error
        .as_db_error()
        .map_or_else(|| error.to_string(), |db| db.message().to_owned());
    state_error("PLAT-STATE-004", format!("state database error: {message}"))
}

impl PostgresStore {
    /// Uses `client` (opened under the platform's TLS policy) and creates the
    /// schema if needed. The client must stay dedicated to this store: the
    /// lease lives as long as its session.
    ///
    /// # Errors
    /// Returns a diagnostic when the schema cannot be created.
    pub fn new(mut client: postgres::Client) -> Result<Self, Diagnostic> {
        let mut tx = client.transaction().map_err(|e| db(&e))?;
        tx.batch_execute(
            "SELECT pg_advisory_xact_lock(hashtextextended('cdp_state:schema', 0));
             CREATE SCHEMA IF NOT EXISTS cdp_state;
             CREATE TABLE IF NOT EXISTS cdp_state.leases (
                 pipeline text PRIMARY KEY, owner text NOT NULL, token bigint NOT NULL,
                 acquired_at timestamptz NOT NULL DEFAULT now());
             CREATE TABLE IF NOT EXISTS cdp_state.checkpoints (
                 pipeline text PRIMARY KEY, body jsonb NOT NULL, token bigint NOT NULL,
                 committed_at timestamptz NOT NULL DEFAULT now());",
        )
        .map_err(|e| db(&e))?;
        tx.commit().map_err(|e| db(&e))?;
        Ok(Self { client })
    }
}

fn lock_key(pipeline: &str) -> String {
    format!("cdp_state:pipeline:{pipeline}")
}

impl DurableStore for PostgresStore {
    fn acquire(&mut self, pipeline: &str, owner: &str) -> Result<Lease, Diagnostic> {
        let locked: bool = self
            .client
            .query_one(
                "SELECT pg_try_advisory_lock(hashtextextended($1, 0))",
                &[&lock_key(pipeline)],
            )
            .map_err(|e| db(&e))?
            .get(0);
        if !locked {
            return Err(held(pipeline));
        }
        let token: i64 = self
            .client
            .query_one(
                "INSERT INTO cdp_state.leases (pipeline, owner, token) VALUES ($1, $2, 1)
                 ON CONFLICT (pipeline) DO UPDATE SET owner = EXCLUDED.owner, token = cdp_state.leases.token + 1, acquired_at = now()
                 RETURNING token",
                &[&pipeline, &owner],
            )
            .map_err(|e| db(&e))?
            .get(0);
        Ok(Lease {
            pipeline: pipeline.to_owned(),
            owner: owner.to_owned(),
            fencing_token: u64::try_from(token)
                .map_err(|_| state_error("PLAT-STATE-004", "invalid fencing token"))?,
        })
    }

    fn load(&mut self, pipeline: &str) -> Result<Option<StoredCheckpoint>, Diagnostic> {
        let row = self
            .client
            .query_opt(
                "SELECT body::text FROM cdp_state.checkpoints WHERE pipeline = $1",
                &[&pipeline],
            )
            .map_err(|e| db(&e))?;
        row.map(|row| {
            let body: String = row.get(0);
            serde_json::from_str::<StoredCheckpoint>(&body)
                .map_err(|e| state_error("PLAT-STATE-004", format!("corrupt checkpoint: {e}")))
        })
        .transpose()
    }

    fn commit(&mut self, lease: &Lease, checkpoint: &StoredCheckpoint) -> Result<(), Diagnostic> {
        let token = i64::try_from(lease.fencing_token).map_err(|_| fenced(&lease.pipeline))?;
        if checkpoint.fencing_token != lease.fencing_token {
            return Err(fenced(&lease.pipeline));
        }
        let body = serde_json::to_string(checkpoint)
            .map_err(|e| state_error("PLAT-STATE-004", e.to_string()))?;
        let mut tx = self.client.transaction().map_err(|e| db(&e))?;
        let current: Option<i64> = tx
            .query_opt(
                "SELECT token FROM cdp_state.leases WHERE pipeline = $1 FOR UPDATE",
                &[&lease.pipeline],
            )
            .map_err(|e| db(&e))?
            .map(|row| row.get(0));
        if current != Some(token) {
            return Err(fenced(&lease.pipeline));
        }
        tx.execute(
            "INSERT INTO cdp_state.checkpoints (pipeline, body, token) VALUES ($1, $2::text::jsonb, $3)
             ON CONFLICT (pipeline) DO UPDATE SET body = EXCLUDED.body, token = EXCLUDED.token, committed_at = now()",
            &[&lease.pipeline, &body, &token],
        )
        .map_err(|e| db(&e))?;
        tx.commit().map_err(|e| db(&e))
    }

    fn release(&mut self, lease: Lease) -> Result<(), Diagnostic> {
        self.client
            .execute(
                "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
                &[&lock_key(&lease.pipeline)],
            )
            .map_err(|e| db(&e))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checkpoint(lease: &Lease, position: &str) -> StoredCheckpoint {
        StoredCheckpoint {
            version: CHECKPOINT_VERSION.into(),
            pipeline: lease.pipeline.clone(),
            position: Some(position.into()),
            run_id: "r".into(),
            fencing_token: lease.fencing_token,
            rows: 1,
            committed_at: "2024-01-01T00:00:00Z".into(),
            schema: None,
        }
    }

    #[test]
    fn file_store_leases_are_exclusive_and_fenced() {
        let directory = std::env::temp_dir().join(format!("cdp-state-{}", std::process::id()));
        let mut first = FileStore::open(&directory).unwrap();
        let mut second = FileStore::open(&directory).unwrap();
        let lease = first.acquire("orders", "runner-a").unwrap();
        assert_eq!(
            second.acquire("orders", "runner-b").unwrap_err().code,
            "PLAT-STATE-001"
        );
        first.commit(&lease, &checkpoint(&lease, "10")).unwrap();
        assert_eq!(
            second.load("orders").unwrap().unwrap().position.as_deref(),
            Some("10")
        );
        first.release(lease).unwrap();

        let newer = second.acquire("orders", "runner-b").unwrap();
        assert_eq!(newer.fencing_token, 2, "tokens only grow");
        let stale = Lease {
            pipeline: "orders".into(),
            owner: "runner-a".into(),
            fencing_token: 1,
        };
        assert_eq!(
            first
                .commit(&stale, &checkpoint(&stale, "99"))
                .unwrap_err()
                .code,
            "PLAT-STATE-002"
        );
        second.commit(&newer, &checkpoint(&newer, "20")).unwrap();
        assert_eq!(
            first.load("orders").unwrap().unwrap().position.as_deref(),
            Some("20")
        );
        second.release(newer).unwrap();

        // A customer's pipeline is kept as customer@name (E36-2).
        let customers = first.acquire("acme@orders", "x").unwrap();
        first.release(customers).unwrap();
        assert_eq!(
            first.acquire("../escape", "x").unwrap_err().code,
            "PLAT-STATE-003"
        );
        std::fs::write(directory.join("broken.checkpoint.json"), "{").unwrap();
        assert_eq!(first.load("broken").unwrap_err().code, "PLAT-STATE-004");
        std::fs::remove_dir_all(directory).unwrap();
    }
}
