//! Consent and preferences (E24-4): what each customer has agreed to, per
//! purpose, with every change kept.
//!
//! The current state is one row per customer and purpose: `granted` or
//! `withdrawn`. Every change is also written to an append-only history with
//! who made it and why. No row means the customer was never asked, which is
//! not consent: a filter asking for `granted` matches only an explicit grant,
//! so a withdrawal (or silence) keeps a customer out of segments built on it.
//!
//! A purpose can name a channel after a colon (`marketing:email`, E30-6). Each is a purpose of its
//! own, and withdrawing the general one (`marketing`) withdraws every channel under it.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The most history entries one read returns.
const MAX_HISTORY: i64 = 200;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("consent", message).with_code("PLAT-CUST-001")
}

/// Whether `purpose` is usable: lower-case letters, digits and `_`, up to 40, and optionally one
/// channel after a colon (`marketing:email`, E30-6). A channel purpose is its own purpose: a
/// grant for `marketing` does not stand in for `marketing:email`, so a person who agreed to
/// marketing in general is not contacted on a channel until they say so for that channel.
#[must_use]
pub fn valid_purpose(purpose: &str) -> bool {
    let word = |w: &str| {
        !w.is_empty()
            && w.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    };
    purpose.len() <= 40
        && match purpose.split_once(':') {
            None => word(purpose),
            Some((base, channel)) => word(base) && word(channel),
        }
}

/// What an import did: rows changed, rows already so, and each refused row with its number.
pub type ImportOutcome = (usize, usize, Vec<(usize, String)>);

/// The most rows one consent import takes.
pub const MAX_IMPORT: usize = 1000;

impl Control {
    /// Sets one purpose for a customer. Returns whether anything changed: the
    /// same status again writes nothing, not even history.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for a bad workspace, purpose, status or reason, or no
    /// such customer; a database diagnostic.
    pub fn set_consent(
        &mut self,
        workspace: &str,
        profile_id: &str,
        purpose: &str,
        status: &str,
        actor: &str,
        reason: Option<&str>,
    ) -> Result<bool, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !valid_purpose(purpose) {
            return Err(bad("purpose: lower-case letters, digits and '_', up to 40"));
        }
        if !["granted", "withdrawn"].contains(&status) {
            return Err(bad("status: granted or withdrawn"));
        }
        if reason.is_some_and(|r| r.chars().count() > 500) {
            return Err(bad("reason: at most 500 characters"));
        }
        let Some(profile) = self.profile(workspace, profile_id)? else {
            return Err(bad(format!("no customer '{profile_id}'")));
        };
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("consent", &e))?;
        let before: Option<String> = tx
            .query_opt(
                &format!("SELECT status FROM {s}.consent_records WHERE workspace = $1 AND profile_id = $2 AND purpose = $3 FOR UPDATE"),
                &[&workspace, &profile.id, &purpose],
            )
            .map_err(|e| db_error("consent", &e))?
            .map(|r| r.get(0));
        if before.as_deref() == Some(status) {
            return Ok(false);
        }
        tx.execute(
            &format!(
                "INSERT INTO {s}.consent_records (workspace, profile_id, purpose, status) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (workspace, profile_id, purpose) DO UPDATE SET status = $4, changed_at = now()"
            ),
            &[&workspace, &profile.id, &purpose, &status],
        )
        .map_err(|e| db_error("consent", &e))?;
        tx.execute(
            &format!("INSERT INTO {s}.consent_history (workspace, profile_id, purpose, status, actor, reason) VALUES ($1, $2, $3, $4, $5, $6)"),
            &[&workspace, &profile.id, &purpose, &status, &actor, &reason],
        )
        .map_err(|e| db_error("consent", &e))?;
        // Withdrawing a purpose withdraws its channels too: nobody who said "no marketing" is
        // contacted by email because an earlier channel grant is still on file.
        if status == "withdrawn" && !purpose.contains(':') {
            let prefix = format!("{purpose}:");
            let channels: Vec<String> = tx
                .query(
                    &format!("SELECT purpose FROM {s}.consent_records WHERE workspace = $1 AND profile_id = $2 AND status = 'granted' AND left(purpose, $3) = $4 FOR UPDATE"),
                    &[&workspace, &profile.id, &i32::try_from(prefix.len()).unwrap_or(i32::MAX), &prefix],
                )
                .map_err(|e| db_error("consent", &e))?
                .iter()
                .map(|r| r.get(0))
                .collect();
            for channel in channels {
                tx.execute(
                    &format!("UPDATE {s}.consent_records SET status = 'withdrawn', changed_at = now() WHERE workspace = $1 AND profile_id = $2 AND purpose = $3"),
                    &[&workspace, &profile.id, &channel],
                )
                .map_err(|e| db_error("consent", &e))?;
                tx.execute(
                    &format!("INSERT INTO {s}.consent_history (workspace, profile_id, purpose, status, actor, reason) VALUES ($1, $2, $3, 'withdrawn', $4, $5)"),
                    &[&workspace, &profile.id, &channel, &actor, &format!("withdrawn with {purpose}")],
                )
                .map_err(|e| db_error("consent", &e))?;
            }
        }
        tx.commit().map_err(|e| db_error("consent", &e))?;
        Ok(true)
    }

    /// Applies consent decisions that came from another system, one by one, so a bad row never
    /// stops the others (E24-4). Each row is `(customer id, purpose, status)`; the reason kept
    /// with each change names the source. Returns `(changed, unchanged, errors)`, each error
    /// with its row number (from 1).
    ///
    /// # Errors
    /// `PLAT-CUST-001` for a bad workspace or source name, or more than 1,000 rows.
    pub fn import_consent(
        &mut self,
        workspace: &str,
        actor: &str,
        source: &str,
        rows: &[(String, String, String)],
    ) -> Result<ImportOutcome, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !crate::sources::valid_name(source) {
            return Err(bad("source: lower-case letters, digits, '-' or '_'"));
        }
        if rows.is_empty() || rows.len() > MAX_IMPORT {
            return Err(bad(format!("records: 1 to {MAX_IMPORT} rows")));
        }
        let reason = format!("imported from {source}");
        let (mut changed, mut unchanged, mut errors) = (0, 0, Vec::new());
        for (i, (id, purpose, status)) in rows.iter().enumerate() {
            match self.set_consent(workspace, id, purpose, status, actor, Some(&reason)) {
                Ok(true) => changed += 1,
                Ok(false) => unchanged += 1,
                Err(e) => errors.push((i + 1, e.message)),
            }
        }
        Ok((changed, unchanged, errors))
    }

    /// A customer's consent: the current state per purpose and the history,
    /// newest first.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for a bad workspace; a database diagnostic.
    pub fn consent_of(
        &mut self,
        workspace: &str,
        profile_id: &str,
    ) -> Result<Option<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        let Some(profile) = self.profile(workspace, profile_id)? else {
            return Ok(None);
        };
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("read consent", &e);
        let current = self
            .client
            .query(
                &format!("SELECT purpose, status, changed_at FROM {s}.consent_records WHERE workspace = $1 AND profile_id = $2 ORDER BY purpose"),
                &[&workspace, &profile.id],
            )
            .map_err(db)?;
        let history = self
            .client
            .query(
                &format!("SELECT purpose, status, at, actor, reason FROM {s}.consent_history WHERE workspace = $1 AND profile_id = $2 ORDER BY id DESC LIMIT $3"),
                &[&workspace, &profile.id, &MAX_HISTORY],
            )
            .map_err(db)?;
        let at = |t: DateTime<Utc>| t.to_rfc3339();
        Ok(Some(json!({
            "profile_id": profile.id,
            "purposes": current.iter().map(|r| json!({
                "purpose": r.get::<_, String>(0), "status": r.get::<_, String>(1),
                "changed_at": at(r.get(2)),
            })).collect::<Vec<_>>(),
            "history": history.iter().map(|r| json!({
                "purpose": r.get::<_, String>(0), "status": r.get::<_, String>(1),
                "at": at(r.get(2)), "actor": r.get::<_, String>(3),
                "reason": r.get::<_, Option<String>>(4),
            })).collect::<Vec<_>>(),
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn purposes_are_plain_names() {
        assert!(valid_purpose("marketing_email"));
        assert!(!valid_purpose(""));
        assert!(!valid_purpose("Marketing"));
        assert!(!valid_purpose("a b"));
        assert!(valid_purpose("marketing:email"));
        assert!(!valid_purpose("marketing:"));
        assert!(!valid_purpose(":email"));
        assert!(!valid_purpose("a:b:c"));
        assert!(!valid_purpose("Marketing:email"));
        assert!(!valid_purpose(&"a".repeat(41)));
    }
}
