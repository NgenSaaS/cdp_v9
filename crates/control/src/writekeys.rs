//! Write keys (E19-3): credentials that can only send events into one
//! workspace, so a website or a device never holds a token that can read or
//! change anything. Only a SHA-256 hash of the key is stored; the key itself
//! is shown once, when it is created.
//!
//! This table has no row-level security on purpose: a key is looked up by its
//! hash before anyone knows which workspace it belongs to. Everything that
//! lists or revokes keys is scoped to a workspace in code.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The most events a second one key may send.
pub const MAX_RATE: i32 = 100_000;

fn bad(message: &str) -> Diagnostic {
    Diagnostic::invalid("write_key", message.to_owned()).with_code("PLAT-EVT-001")
}

/// What a presented key resolves to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteKey {
    pub id: String,
    pub workspace: String,
    pub rate_per_sec: i32,
    /// The event types this key may send; empty means any.
    pub kinds: Vec<String>,
}

/// What a new key may do.
#[derive(Clone, Debug)]
pub struct KeyScope<'a> {
    pub name: &'a str,
    pub rate_per_sec: i32,
    /// Event types it may send; empty means any.
    pub kinds: &'a [String],
}

impl Control {
    /// Stores a new key by its hash.
    ///
    /// # Errors
    /// `PLAT-EVT-001` for a bad workspace, name or rate; a database diagnostic.
    pub fn create_write_key(
        &mut self,
        workspace: &str,
        id: &str,
        key_hash: &str,
        scope: &KeyScope<'_>,
        created_by: &str,
    ) -> Result<(), Diagnostic> {
        let (name, rate_per_sec) = (scope.name, scope.rate_per_sec);
        if scope.kinds.len() > 50 || scope.kinds.iter().any(|k| !crate::events::valid_kind(k)) {
            return Err(bad("kinds: up to 50 valid event types"));
        }
        if !valid_workspace(workspace) {
            return Err(bad("workspace: use lower-case letters, digits, '-' or '_'"));
        }
        if name.is_empty() || name.chars().count() > 64 || name.chars().any(char::is_control) {
            return Err(bad("name: 1-64 characters"));
        }
        if !(1..=MAX_RATE).contains(&rate_per_sec) {
            return Err(bad(&format!("rate_per_sec: 1-{MAX_RATE}")));
        }
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("INSERT INTO {s}.write_keys (id, workspace, key_hash, name, rate_per_sec, created_by, kinds) VALUES ($1, $2, $3, $4, $5, $6, $7)"),
                &[&id, &workspace, &key_hash, &name, &rate_per_sec, &created_by, &scope.kinds],
            )
            .map(|_| ())
            .map_err(|e| db_error("create write key", &e))
    }

    /// The live key with this hash, if there is one.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn write_key_by_hash(&mut self, key_hash: &str) -> Result<Option<WriteKey>, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!("SELECT id, workspace, rate_per_sec, kinds FROM {s}.write_keys WHERE key_hash = $1 AND revoked_at IS NULL"),
                &[&key_hash],
            )
            .map_err(|e| db_error("look up write key", &e))?;
        Ok(row.map(|r| WriteKey {
            id: r.get(0),
            workspace: r.get(1),
            rate_per_sec: r.get(2),
            kinds: r.get(3),
        }))
    }

    /// A workspace's keys (never the keys themselves), newest first.
    ///
    /// # Errors
    /// `PLAT-EVT-001` for a bad workspace; a database diagnostic.
    pub fn write_keys(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: use lower-case letters, digits, '-' or '_'"));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT id, name, rate_per_sec, created_at, created_by, revoked_at, kinds FROM {s}.write_keys WHERE workspace = $1 ORDER BY created_at DESC, id"),
                &[&workspace],
            )
            .map_err(|e| db_error("list write keys", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                json!({
                    "id": r.get::<_, String>(0),
                    "name": r.get::<_, String>(1),
                    "rate_per_sec": r.get::<_, i32>(2),
                    "created_at": r.get::<_, chrono::DateTime<chrono::Utc>>(3).to_rfc3339(),
                    "created_by": r.get::<_, String>(4),
                    "revoked_at": r.get::<_, Option<chrono::DateTime<chrono::Utc>>>(5).map(|t| t.to_rfc3339()),
                    "kinds": r.get::<_, Vec<String>>(6),
                })
            })
            .collect())
    }

    /// Revokes a key; true when a live key was revoked.
    ///
    /// # Errors
    /// `PLAT-EVT-001` for a bad workspace; a database diagnostic.
    pub fn revoke_write_key(&mut self, workspace: &str, id: &str) -> Result<bool, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: use lower-case letters, digits, '-' or '_'"));
        }
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("UPDATE {s}.write_keys SET revoked_at = now() WHERE workspace = $1 AND id = $2 AND revoked_at IS NULL"),
                &[&workspace, &id],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("revoke write key", &e))
    }
}

impl Control {
    /// Takes `cost` events from the key's bucket in the database, so every server process shares
    /// one budget per key: `rate` events a second, with a burst of two seconds. Returns how many
    /// seconds to wait when the bucket is short.
    ///
    /// # Errors
    /// A database diagnostic; the caller falls back to its own bucket.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // a small positive number of seconds
    pub fn take_rate(
        &mut self,
        key_id: &str,
        rate: f64,
        cost: f64,
    ) -> Result<Result<(), u64>, Diagnostic> {
        self.take_bucket(key_id, rate, rate * 2.0, cost)
    }

    /// Takes `cost` from the shared bucket `key` of `capacity`, refilled at `rate` a second
    /// (E19-3, and the API's per-caller limits, E37-8). Returns how many seconds to wait when the
    /// bucket is short.
    ///
    /// # Errors
    /// A database diagnostic; the caller falls back to its own bucket.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // a small positive number of seconds
    pub fn take_bucket(
        &mut self,
        key_id: &str,
        rate: f64,
        capacity: f64,
        cost: f64,
    ) -> Result<Result<(), u64>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("take from the rate bucket", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        tx.execute(
            &format!("INSERT INTO {s}.rate_buckets (key_id, tokens, updated_at) VALUES ($1, $2, now()) ON CONFLICT DO NOTHING"),
            &[&key_id, &capacity],
        )
        .map_err(db)?;
        // The row lock makes concurrent processes take turns.
        let row = tx
            .query_one(
                &format!("SELECT tokens, extract(epoch from clock_timestamp() - updated_at)::float8 FROM {s}.rate_buckets WHERE key_id = $1 FOR UPDATE"),
                &[&key_id],
            )
            .map_err(db)?;
        let (tokens, elapsed): (f64, f64) = (row.get(0), row.get::<_, f64>(1).max(0.0));
        let refilled = (tokens + elapsed * rate).min(capacity);
        // A batch larger than the burst can never fit; the batch size cap refuses it anyway.
        let need = cost.min(capacity);
        let (left, outcome) = if refilled >= need {
            (refilled - need, Ok(()))
        } else {
            let wait = ((need - refilled) / rate).ceil();
            (refilled, Err(if wait < 1.0 { 1 } else { wait as u64 }))
        };
        tx.execute(
            &format!("UPDATE {s}.rate_buckets SET tokens = $2, updated_at = clock_timestamp() WHERE key_id = $1"),
            &[&key_id, &left],
        )
        .map_err(db)?;
        tx.commit().map_err(db)?;
        Ok(outcome)
    }

    /// Forgets the buckets of keys that have not sent anything for a day.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn prune_rate_buckets(&mut self) -> Result<u64, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "DELETE FROM {s}.rate_buckets WHERE updated_at < now() - interval '1 day'"
                ),
                &[],
            )
            .map_err(|e| db_error("prune rate buckets", &e))
    }
}
