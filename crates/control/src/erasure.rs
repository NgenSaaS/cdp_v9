//! Erasure (E16-9): the right to be forgotten, for one customer.
//!
//! [`Control::erase_customer`] removes a customer, and everyone merged into
//! them, from every store that holds their data, in one transaction:
//! the profile, the source records and their match keys, the events, consent
//! and its history, segment and audience membership, rows a failed ingestion
//! kept, rows still waiting in a landing table, and any stored export file
//! that names them. The decision log keeps its rows but loses the ids and
//! key fingerprints in them.
//!
//! What it leaves, on purpose or because it is outside the platform, is
//! returned with every answer (`not_covered`): the audit log, which is
//! append-only and hash-chained and names only opaque ids; and copies already
//! delivered to a destination. The erasure is recorded in `erasure_log` under
//! a hash of the id, so the record of the erasure holds no personal data.

use crate::customers::valid_workspace;
use crate::ingest::landing_table;
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("erasure", message).with_code("PLAT-ERA-001")
}

/// The hash the erasure log keeps instead of the id.
fn subject_hash(workspace: &str, id: &str) -> String {
    let mut h = Sha256::new();
    h.update(workspace.as_bytes());
    h.update([0]);
    h.update(id.as_bytes());
    let mut out = String::with_capacity(64);
    for b in h.finalize() {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// The most customers one bulk erasure takes.
pub const MAX_BULK: usize = 200;

impl Control {
    /// Erases up to [`MAX_BULK`] customers in one request, each in its own transaction (a
    /// failure never undoes the ones already erased). The answer says what was erased, which ids
    /// were not found and which failed and why.
    ///
    /// # Errors
    /// `PLAT-ERA-001` for a bad workspace, a reason under 8 characters or an empty or oversized
    /// list.
    pub fn erase_customers(
        &mut self,
        workspace: &str,
        ids: &[String],
        actor: &str,
        reason: &str,
    ) -> Result<Value, Diagnostic> {
        let mut unique: Vec<&String> = Vec::new();
        for id in ids {
            if !unique.contains(&id) {
                unique.push(id);
            }
        }
        if unique.is_empty() || unique.len() > MAX_BULK {
            return Err(bad(format!("ids: 1-{MAX_BULK} customers per request")));
        }
        let mut erasures = Vec::new();
        let mut not_found = Vec::new();
        let mut failed = Vec::new();
        for id in unique {
            match self.erase_customer(workspace, id, id, actor, reason) {
                Ok(done) => erasures.push(done["erasure_id"].clone()),
                Err(e) if e.code == "PLAT-CTL-003" => not_found.push(id.clone()),
                // A bad workspace or reason would fail every id the same way: say so once.
                Err(e) if e.code == "PLAT-ERA-001" && erasures.is_empty() => {
                    return Err(e);
                }
                Err(e) => failed.push(json!({"id": id, "error": e.message})),
            }
        }
        Ok(json!({
            "erased": erasures.len(),
            "erasure_ids": erasures,
            "not_found": not_found,
            "failed": failed,
        }))
    }

    /// Erases one customer (and every profile merged into it).
    ///
    /// # Errors
    /// `PLAT-ERA-001` for a bad workspace, a reason under 8 characters or a
    /// confirmation that is not the id; `PLAT-CTL-003` when there is no such
    /// customer.
    #[allow(clippy::too_many_lines)] // one transaction, one statement per store
    pub fn erase_customer(
        &mut self,
        workspace: &str,
        id: &str,
        confirm: &str,
        actor: &str,
        reason: &str,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if confirm != id {
            return Err(bad("confirm: repeat the customer id to confirm"));
        }
        if reason.trim().chars().count() < 8 {
            return Err(bad("reason: at least 8 characters"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let survivor = match self.resolve_alias(workspace, id)? {
            Some(p) => p,
            None => id.to_owned(),
        };
        let mut tx = self.client.transaction().map_err(db("begin erasure"))?;
        tx.execute("SELECT set_config('cdp.erasing', 'on', true)", &[])
            .map_err(db("allow erasure"))?;
        // Everyone in the cluster: the profile, the ids merged into it, the ids of its records.
        let mut ids: Vec<String> = vec![survivor.clone(), id.to_owned()];
        let rows = tx
            .query(
                &format!("SELECT alias_id FROM {s}.profile_aliases WHERE workspace = $1 AND profile_id = $2"),
                &[&workspace, &survivor],
            )
            .map_err(db("read aliases"))?;
        ids.extend(rows.iter().map(|r| r.get::<_, String>(0)));
        let rows = tx
            .query(
                &format!("SELECT absorbed FROM {s}.identity_merges WHERE workspace = $1 AND survivor = $2 AND absorbed IS NOT NULL"),
                &[&workspace, &survivor],
            )
            .map_err(db("read merges"))?;
        ids.extend(rows.iter().map(|r| r.get::<_, String>(0)));
        ids.sort();
        ids.dedup();
        let records: Vec<(String, String)> = tx
            .query(
                &format!("SELECT source, record_id FROM {s}.customer_records WHERE workspace = $1 AND profile_id = ANY($2)"),
                &[&workspace, &ids],
            )
            .map_err(db("read records"))?
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();

        let mut counts = serde_json::Map::new();
        let mut run = |name: &str,
                       sql: String,
                       args: &[&(dyn postgres::types::ToSql + Sync)]|
         -> Result<(), Diagnostic> {
            let n = tx.execute(&sql, args).map_err(|e| db_error("erase", &e))?;
            counts.insert(name.to_owned(), json!(n));
            Ok(())
        };
        let w: &(dyn postgres::types::ToSql + Sync) = &workspace;
        let i: &(dyn postgres::types::ToSql + Sync) = &ids;
        run(
            "profiles",
            format!(
                "DELETE FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        run(
            "source_profiles",
            format!(
                "DELETE FROM {s}.source_profiles WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        run(
            "profile_changes",
            format!(
                "DELETE FROM {s}.profile_changes WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        run(
            "events",
            format!(
                "DELETE FROM {s}.customer_events WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        run(
            "consent",
            format!(
                "DELETE FROM {s}.consent_records WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        run(
            "consent_history",
            format!(
                "DELETE FROM {s}.consent_history WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        run(
            "segment_members",
            format!(
                "DELETE FROM {s}.segment_members WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        // The member counts shown for segments no longer include the erased customers.
        run(
            "segment_counts",
            format!(
                "UPDATE {s}.segments g SET member_count = (SELECT count(*) FROM {s}.segment_members m WHERE m.workspace = g.workspace AND m.segment = g.name) WHERE g.workspace = $1 AND g.member_count IS NOT NULL AND $2::text[] IS NOT NULL"
            ),
            &[w, i],
        )?;
        run(
            "segment_history",
            format!(
                "DELETE FROM {s}.segment_history WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        // A push destination holds a copy of whoever was a member; it is told to remove them. The ids
        // wait in audience_removals only until that delivery is done.
        run(
            "audience_removals_queued",
            format!(
                "WITH gone AS (
                     SELECT a.audience, a.profile_id, d.destination, d.purpose
                     FROM {s}.audience_members a
                     JOIN {s}.audiences d ON d.workspace = a.workspace AND d.name = a.audience
                     WHERE a.workspace = $1 AND a.profile_id = ANY($2) AND d.destination ->> 'kind' <> 'pull'),
                 made AS (
                     INSERT INTO {s}.audience_deliveries (workspace, audience, reason, destination, purpose)
                     SELECT DISTINCT $1::text, audience, 'erasure', destination, purpose FROM gone
                     RETURNING id, audience)
                 INSERT INTO {s}.audience_removals (delivery_id, workspace, audience, profile_id)
                 SELECT made.id, $1::text, gone.audience, gone.profile_id FROM gone JOIN made ON made.audience = gone.audience"
            ),
            &[w, i],
        )?;
        run(
            "audience_members",
            format!(
                "DELETE FROM {s}.audience_members WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        run(
            "audience_changes",
            format!(
                "DELETE FROM {s}.audience_changes WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        run(
            "aliases",
            format!(
                "DELETE FROM {s}.profile_aliases WHERE workspace = $1 AND (profile_id = ANY($2) OR alias_id = ANY($2))"
            ),
            &[w, i],
        )?;
        run(
            "separations",
            format!(
                "DELETE FROM {s}.identity_separations WHERE workspace = $1 AND (a = ANY($2) OR b = ANY($2))"
            ),
            &[w, i],
        )?;
        run(
            "records",
            format!(
                "DELETE FROM {s}.customer_records WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[w, i],
        )?;
        // The decision log keeps its rows (it is append-only) but forgets who and which key.
        run(
            "decisions_redacted",
            format!(
                "UPDATE {s}.identity_merges SET survivor = '[erased]', absorbed = CASE WHEN absorbed IS NULL THEN NULL ELSE '[erased]' END, \
             key_hash = NULL, members = '[]' WHERE workspace = $1 AND (survivor = ANY($2) OR absorbed = ANY($2))"
            ),
            &[w, i],
        )?;
        let (mut keys, mut rejects, mut landed) = (0_u64, 0_u64, 0_u64);
        for (source, record_id) in &records {
            keys += tx
                .execute(&format!("DELETE FROM {s}.identity_keys WHERE workspace = $1 AND source = $2 AND record_id = $3"), &[&workspace, source, record_id])
                .map_err(db("erase keys"))?;
            rejects += tx
                .execute(&format!("DELETE FROM {s}.customer_rejects WHERE workspace = $1 AND source = $2 AND profile_id = $3"), &[&workspace, source, record_id])
                .map_err(db("erase rejects"))?;
            tx.execute(&format!("DELETE FROM {s}.customer_warnings WHERE workspace = $1 AND source = $2 AND profile_id = $3"), &[&workspace, source, record_id])
                .map_err(db("erase warnings"))?;
            let table = landing_table(workspace, source);
            let exists = tx
                .query_opt("SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2", &[&s, &table])
                .map_err(db("find landing"))?;
            if exists.is_some() {
                landed += tx
                    .execute(
                        &format!("DELETE FROM {s}.{table} WHERE profile_id = $1"),
                        &[record_id],
                    )
                    .map_err(db("erase landing"))?;
            }
        }
        // Rows a failed ingestion kept under the profile's own id (no record was made).
        rejects += tx
            .execute(
                &format!(
                    "DELETE FROM {s}.customer_rejects WHERE workspace = $1 AND profile_id = ANY($2)"
                ),
                &[&workspace, &ids],
            )
            .map_err(db("erase rejects"))?;
        tx.execute(
            &format!(
                "DELETE FROM {s}.customer_warnings WHERE workspace = $1 AND profile_id = ANY($2)"
            ),
            &[&workspace, &ids],
        )
        .map_err(db("erase warnings"))?;
        // A stored export file that names any of them is cleared; the record of the export stays.
        let mut exports = 0_u64;
        for who in &ids {
            exports += tx
                .execute(
                    &format!("UPDATE {s}.exports SET content = NULL, status = 'expired', expires_at = now() WHERE workspace = $1 AND content IS NOT NULL AND position($2 in content) > 0"),
                    &[&workspace, who],
                )
                .map_err(db("erase exports"))?;
        }
        // Archived events (E16-4): the files are rewritten before this commits, so an
        // archive that cannot be rewritten stops the erasure instead of keeping the data.
        let archived = crate::archive::erase_from_archives(&mut tx, &s, workspace, &ids)?;
        counts.insert("identity_keys".to_owned(), json!(keys));
        counts.insert("archived_events".to_owned(), json!(archived));
        counts.insert("rejected_rows".to_owned(), json!(rejects));
        counts.insert("landing_rows".to_owned(), json!(landed));
        counts.insert("exports_cleared".to_owned(), json!(exports));
        let erased: u64 = counts.get("profiles").and_then(Value::as_u64).unwrap_or(0)
            + counts.get("records").and_then(Value::as_u64).unwrap_or(0)
            + counts.get("events").and_then(Value::as_u64).unwrap_or(0)
            + archived
            + rejects
            + landed;
        if erased == 0 {
            return Err(Diagnostic::invalid("erasure", format!("no customer {id}"))
                .with_code("PLAT-CTL-003"));
        }
        let hash = subject_hash(workspace, id);
        let counts = Value::Object(counts);
        let row = tx
            .query_one(
                &format!("INSERT INTO {s}.erasure_log (workspace, subject_hash, actor, reason, counts) VALUES ($1, $2, $3, $4, $5) RETURNING id, at"),
                &[&workspace, &hash, &actor, &reason.trim(), &counts],
            )
            .map_err(db("record erasure"))?;
        tx.commit().map_err(db("commit erasure"))?;
        Ok(json!({
            "erasure_id": row.get::<_, i64>(0),
            "at": row.get::<_, chrono::DateTime<chrono::Utc>>(1).to_rfc3339(),
            "subject": hash, "profiles_covered": ids.len(), "erased": counts,
            "not_covered": [
                "audit log entries written before the erasure still name the opaque profile id (append-only by design; they hold no values)",
                "copies a pull destination already read from an audience (the destination must remove them); a push destination is sent a removal",
                "a source that still holds the record will land it again on the next load",
            ],
        }))
    }

    /// The erasures of a workspace, newest first; they hold a hash, never the id.
    ///
    /// # Errors
    /// Database failures.
    pub fn erasures(&mut self, workspace: &str, limit: i64) -> Result<Vec<Value>, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT id, at, subject_hash, actor, reason, counts FROM {s}.erasure_log WHERE workspace = $1 ORDER BY id DESC LIMIT $2"),
                &[&workspace, &limit.clamp(1, 200)],
            )
            .map_err(|e| db_error("list erasures", &e))?;
        Ok(rows
            .iter()
            .map(|r| json!({
                "id": r.get::<_, i64>(0), "at": r.get::<_, chrono::DateTime<chrono::Utc>>(1).to_rfc3339(),
                "subject": r.get::<_, String>(2), "actor": r.get::<_, String>(3),
                "reason": r.get::<_, String>(4), "erased": r.get::<_, Value>(5),
            }))
            .collect())
    }
}
