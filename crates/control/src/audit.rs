//! The append-only audit log (E8-5).
//!
//! Every privileged action (registering a pipeline, queueing, cancelling,
//! pausing or resuming runs, reading the audit log) and every refused
//! request is written here before and after it happens. The table rejects
//! `UPDATE`, `DELETE` and `TRUNCATE`, and each entry carries a SHA-256 hash
//! chained to the one before it, so [`Control::verify_audit`] detects an
//! entry changed or removed with the trigger disabled.
use crate::{Control, db_error};
use chrono::{DateTime, SubsecRound, Utc};
use platform_core::Diagnostic;
use sha2::{Digest, Sha256};

/// How an audited action ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditOutcome {
    /// Authorised; about to run.
    Allowed,
    /// Refused: not authenticated or not permitted.
    Denied,
    Succeeded,
    Failed,
}

impl AuditOutcome {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Allowed => "allowed",
            Self::Denied => "denied",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

/// An entry to append.
#[derive(Clone, Debug)]
pub struct AuditEntry {
    /// Who: an OIDC subject, `token`, or the operating-system user for the CLI.
    pub actor: String,
    pub role: Option<String>,
    /// What, for example `pipeline.register`.
    pub action: String,
    /// On what, for example `/v1/pipelines/orders/runs`.
    pub resource: String,
    pub outcome: AuditOutcome,
    pub detail: Option<String>,
    /// Where from: `api`, `cli` or `scheduler`.
    pub source: String,
}

/// An entry as stored.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AuditRecord {
    pub id: i64,
    pub at: DateTime<Utc>,
    pub actor: String,
    pub role: Option<String>,
    pub action: String,
    pub resource: String,
    pub outcome: String,
    pub detail: Option<String>,
    pub source: String,
    pub hash: String,
}

/// Filters for [`Control::audit_log`].
#[derive(Clone, Debug, Default)]
pub struct AuditQuery {
    pub actor: Option<String>,
    pub action: Option<String>,
    /// Only this customer's entries; `None` shows every customer's (a platform admin).
    pub workspace: Option<String>,
    pub limit: i64,
}

fn chain(previous: &str, at: DateTime<Utc>, fields: [&str; 7]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(previous.as_bytes());
    hasher.update(
        at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
            .as_bytes(),
    );
    for field in fields {
        // Length-prefixed, so no two different entries hash the same input.
        hasher.update(field.len().to_le_bytes());
        hasher.update(field.as_bytes());
    }
    hasher.finalize().iter().fold(String::new(), |mut out, b| {
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{b:02x}"));
        out
    })
}

fn fields(record: &AuditRecord) -> [&str; 7] {
    [
        &record.actor,
        record.role.as_deref().unwrap_or(""),
        &record.action,
        &record.resource,
        &record.outcome,
        record.detail.as_deref().unwrap_or(""),
        &record.source,
    ]
}

const COLUMNS: &str = "id, at, actor, role, action, resource, outcome, detail, source, hash";

fn record(row: &postgres::Row) -> AuditRecord {
    AuditRecord {
        id: row.get(0),
        at: row.get(1),
        actor: row.get(2),
        role: row.get(3),
        action: row.get(4),
        resource: row.get(5),
        outcome: row.get(6),
        detail: row.get(7),
        source: row.get(8),
        hash: row.get(9),
    }
}

impl Control {
    /// Appends an entry; returns its id.
    ///
    /// # Errors
    /// Returns a database diagnostic: the caller must not go ahead with an
    /// action it could not audit.
    pub fn audit(&mut self, entry: &AuditEntry) -> Result<i64, Diagnostic> {
        let workspace = self.audit_workspace.clone();
        self.audit_in(&workspace, entry)
    }

    /// [`Self::audit`] for an action in a customer's workspace (E36-2).
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn audit_in(&mut self, workspace: &str, entry: &AuditEntry) -> Result<i64, Diagnostic> {
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("audit", &e))?;
        // One writer at a time keeps the chain linear.
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            &[&format!("cdp-audit-{s}")],
        )
        .map_err(|e| db_error("audit", &e))?;
        let previous: String = tx
            .query_opt(
                &format!("SELECT hash FROM {s}.audit_log ORDER BY id DESC LIMIT 1"),
                &[],
            )
            .map_err(|e| db_error("audit", &e))?
            .map_or_else(String::new, |row| row.get(0));
        // Stored at microsecond precision; hash what is stored.
        let at = Utc::now().trunc_subsecs(6);
        let detail = entry.detail.as_deref().map(platform_core::redact);
        let hash = chain(
            &previous,
            at,
            [
                &entry.actor,
                entry.role.as_deref().unwrap_or(""),
                &entry.action,
                &entry.resource,
                entry.outcome.as_str(),
                detail.as_deref().unwrap_or(""),
                &entry.source,
            ],
        );
        let id: i64 = tx
            .query_one(
                &format!(
                    "INSERT INTO {s}.audit_log
                         (at, actor, role, action, resource, outcome, detail, source, hash, workspace)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING id"
                ),
                &[
                    &at,
                    &entry.actor,
                    &entry.role,
                    &entry.action,
                    &entry.resource,
                    &entry.outcome.as_str(),
                    &detail,
                    &entry.source,
                    &hash,
                    &workspace,
                ],
            )
            .map_err(|e| db_error("audit", &e))?
            .get(0);
        tx.commit().map_err(|e| db_error("audit", &e))?;
        Ok(id)
    }

    /// Recent entries, newest first.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn audit_log(&mut self, query: &AuditQuery) -> Result<Vec<AuditRecord>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.audit_log
                     WHERE ($1::text IS NULL OR actor = $1) AND ($2::text IS NULL OR action = $2)
                       AND ($4::text IS NULL OR workspace = $4)
                     ORDER BY id DESC LIMIT $3"
                ),
                &[
                    &query.actor,
                    &query.action,
                    &query.limit.max(1),
                    &query.workspace,
                ],
            )
            .map_err(|e| db_error("audit", &e))?;
        Ok(rows.iter().map(record).collect())
    }

    /// Recomputes the hash chain; returns the number of entries checked.
    ///
    /// # Errors
    /// Returns `PLAT-AUDIT-001` naming the first entry that does not match
    /// (changed, or following a removed one).
    pub fn verify_audit(&mut self) -> Result<u64, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT {COLUMNS} FROM {s}.audit_log ORDER BY id"),
                &[],
            )
            .map_err(|e| db_error("audit", &e))?;
        let mut previous = String::new();
        let mut checked = 0;
        for row in &rows {
            let entry = record(row);
            if chain(&previous, entry.at, fields(&entry)) != entry.hash {
                return Err(Diagnostic::invalid(
                    "audit_log",
                    format!(
                        "entry {} does not match the chain: it, or the entry before it, was changed or removed",
                        entry.id
                    ),
                )
                .with_code("PLAT-AUDIT-001"));
            }
            previous = entry.hash;
            checked += 1;
        }
        Ok(checked)
    }
}

/// True when `record` follows the entry whose hash is `previous` (the first entry follows "").
#[must_use]
pub fn follows(previous: &str, record: &AuditRecord) -> bool {
    chain(previous, record.at, fields(record)) == record.hash
}

impl Control {
    /// Entries after `after`, oldest first, at most `limit` (E39-2: shipping the log).
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn audit_after(&mut self, after: i64, limit: i64) -> Result<Vec<AuditRecord>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT {COLUMNS} FROM {s}.audit_log WHERE id > $1 ORDER BY id LIMIT $2"),
                &[&after, &limit.max(1)],
            )
            .map_err(|e| db_error("audit", &e))?;
        Ok(rows.iter().map(record).collect())
    }

    /// Entries with ids from `first` to `last`, oldest first.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn audit_between(&mut self, first: i64, last: i64) -> Result<Vec<AuditRecord>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.audit_log WHERE id BETWEEN $1 AND $2 ORDER BY id"
                ),
                &[&first, &last],
            )
            .map_err(|e| db_error("audit", &e))?;
        Ok(rows.iter().map(record).collect())
    }

    /// Records the last entry shipped to the archive, for the metrics (E39-2).
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn set_audit_shipped(&mut self, last: i64) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.counters (name, value) VALUES ('audit_shipped', $1)
                     ON CONFLICT (name) DO UPDATE SET value = greatest({s}.counters.value, EXCLUDED.value)"
                ),
                &[&last],
            )
            .map_err(|e| db_error("audit", &e))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_chain_covers_every_field_and_the_previous_hash() {
        let at = Utc::now().trunc_subsecs(6);
        let base = ["a", "admin", "x", "/r", "succeeded", "", "api"];
        let first = chain("", at, base);
        assert_eq!(first.len(), 64);
        assert_ne!(chain("other", at, base), first);
        for index in 0..base.len() {
            let mut changed = base;
            changed[index] = "z";
            assert_ne!(chain("", at, changed), first, "field {index}");
        }
        // Moving text between fields changes the hash too.
        let mut shifted = base;
        shifted[0] = "aadmin";
        shifted[1] = "";
        assert_ne!(chain("", at, shifted), first);
    }
}
