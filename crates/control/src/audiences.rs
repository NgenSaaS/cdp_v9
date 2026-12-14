//! Audiences (E26-1, E26-2, E26-4, E26-6): a segment sent to a destination,
//! for one consent purpose.
//!
//! An audience keeps what its destination holds now (`audience_members`).
//! A sync evaluates the segment, keeps only customers who have granted the
//! audience's purpose, and writes the differences: who to add and who to
//! remove. Someone who withdraws consent therefore turns into a removal, and
//! no one without a grant is ever added. Every sync reports how many were
//! left out for want of consent. A destination reads the changes and then
//! says how many it received, so the two counts can be compared.
//!
//! Only a pull destination exists so far: the changes are read through the
//! API. Pushing to files, databases, Kafka or REST is not built yet.

use crate::consent::valid_purpose;
use crate::customers::valid_workspace;
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

const MAX_AUDIENCES: i64 = 200;
const MAX_PAGE: i64 = 5000;

pub(crate) fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("audience", message).with_code("PLAT-QRY-001")
}

fn gone(name: &str) -> Diagnostic {
    Diagnostic::invalid("audience", format!("no audience '{name}'")).with_code("PLAT-CTL-003")
}

/// Checks a destination: `{"kind": "pull"}`, or one of the push kinds in
/// [`crate::audience_delivery::PUSH_KINDS`].
///
/// # Errors
/// `PLAT-QRY-001` for anything else.
pub fn clean_destination(destination: &Value) -> Result<Value, Diagnostic> {
    match destination.get("kind").and_then(Value::as_str) {
        Some("pull") if destination.as_object().is_some_and(|o| o.len() == 1) => {
            Ok(json!({ "kind": "pull" }))
        }
        Some("pull") => Err(bad("destination: a pull destination has no other settings")),
        Some(k) if crate::audience_delivery::PUSH_KINDS.contains(&k) => {
            crate::audience_delivery::clean_push_destination(destination)
        }
        Some(other) => Err(bad(format!(
            "destination kind '{other}' is not supported: use pull, file, sftp, postgresql, kafka or rest"
        ))),
        None => Err(bad("destination: needs a kind")),
    }
}

fn at(t: Option<DateTime<Utc>>) -> Option<String> {
    t.map(|t| t.to_rfc3339())
}

fn sync_view(r: &postgres::Row) -> Value {
    json!({
        "id": r.get::<_, i64>("id"), "version": r.get::<_, i32>("version"),
        "status": r.get::<_, String>("status"), "requested_by": r.get::<_, String>("requested_by"),
        "started_at": at(r.get("started_at")), "finished_at": at(r.get("finished_at")),
        "segment_evaluated_at": at(r.get("segment_evaluated_at")),
        "in_segment": r.get::<_, Option<i64>>("in_segment"),
        "eligible": r.get::<_, Option<i64>>("eligible"),
        "excluded_no_consent": r.get::<_, Option<i64>>("excluded_no_consent"),
        "added": r.get::<_, Option<i64>>("added"), "removed": r.get::<_, Option<i64>>("removed"),
        "held": r.get::<_, Option<i64>>("held"),
        "received": r.get::<_, Option<i64>>("received"), "reconciled": r.get::<_, Option<bool>>("reconciled"),
        "error": r.get::<_, Option<String>>("error"),
    })
}

const SYNC_COLUMNS: &str =
    "id, version, status, requested_by, started_at, finished_at, segment_evaluated_at,
    in_segment, eligible, excluded_no_consent, added, removed, held, received, reconciled, error";

impl Control {
    fn audience_scope(
        &mut self,
        workspace: &str,
        name: Option<&str>,
    ) -> Result<String, Diagnostic> {
        if !valid_workspace(workspace) || name.is_some_and(|n| !valid_name(n)) {
            return Err(bad(
                "workspace and name: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        Ok(self.s().to_owned())
    }

    /// Creates an audience or saves a new version of it.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name, purpose, destination or unknown segment.
    #[allow(clippy::too_many_arguments)] // the whole record, written once
    pub fn put_audience(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        description: Option<&str>,
        segment: &str,
        purpose: &str,
        destination: &Value,
    ) -> Result<(Value, bool), Diagnostic> {
        let s = self.audience_scope(workspace, Some(name))?;
        if !valid_name(segment) {
            return Err(bad("segment: a segment name"));
        }
        if !valid_purpose(purpose) {
            return Err(bad(
                "purpose: the consent purpose, lower-case letters, digits and '_'",
            ));
        }
        if description.is_some_and(|d| d.chars().count() > 512) {
            return Err(bad("description: at most 512 characters"));
        }
        let destination = clean_destination(destination)?;
        if self.segment(workspace, segment)?.is_none() {
            return Err(bad(format!("segment '{segment}': no such segment")));
        }
        let db = |e: postgres::Error| db_error("save audience", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        let current: Option<i32> = tx
            .query_opt(
                &format!("SELECT version FROM {s}.audiences WHERE workspace = $1 AND name = $2 FOR UPDATE"),
                &[&workspace, &name],
            )
            .map_err(db)?
            .map(|r| r.get(0));
        let created = current.is_none();
        if created {
            let n: i64 = tx
                .query_one(
                    &format!("SELECT count(*) FROM {s}.audiences WHERE workspace = $1"),
                    &[&workspace],
                )
                .map_err(db)?
                .get(0);
            if n >= MAX_AUDIENCES {
                return Err(bad(format!(
                    "a workspace holds at most {MAX_AUDIENCES} audiences"
                )));
            }
        }
        let version = current.unwrap_or(0) + 1;
        tx.execute(
            &format!(
                "INSERT INTO {s}.audiences (workspace, name, owner, description, segment, purpose, destination, version)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT (workspace, name) DO UPDATE
                   SET description = coalesce($4, {s}.audiences.description), segment = $5, purpose = $6,
                       destination = $7, version = $8, updated_at = now()"
            ),
            &[&workspace, &name, &actor, &description, &segment, &purpose, &destination, &version],
        )
        .map_err(db)?;
        tx.execute(
            &format!("INSERT INTO {s}.audience_versions (workspace, name, version, segment, purpose, destination, created_by) VALUES ($1, $2, $3, $4, $5, $6, $7)"),
            &[&workspace, &name, &version, &segment, &purpose, &destination, &actor],
        )
        .map_err(db)?;
        tx.commit().map_err(db)?;
        let found = self.audience(workspace, name)?.ok_or_else(|| gone(name))?;
        Ok((found, created))
    }

    /// Every audience, with its last sync.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace; a database diagnostic.
    pub fn audiences(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        let s = self.audience_scope(workspace, None)?;
        let db = |e: postgres::Error| db_error("list audiences", &e);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT a.name, a.description, a.owner, a.segment, a.purpose, a.destination, a.version, a.updated_at,
                            (SELECT count(*) FROM {s}.audience_members m WHERE m.workspace = a.workspace AND m.audience = a.name),
                            (SELECT status FROM {s}.audience_syncs y WHERE y.workspace = a.workspace AND y.audience = a.name ORDER BY id DESC LIMIT 1),
                            (SELECT finished_at FROM {s}.audience_syncs y WHERE y.workspace = a.workspace AND y.audience = a.name ORDER BY id DESC LIMIT 1)
                     FROM {s}.audiences a WHERE a.workspace = $1 ORDER BY a.name"
                ),
                &[&workspace],
            )
            .map_err(db)?;
        Ok(rows
            .iter()
            .map(|r| json!({
                "name": r.get::<_, String>(0), "description": r.get::<_, Option<String>>(1),
                "owner": r.get::<_, String>(2), "segment": r.get::<_, String>(3),
                "purpose": r.get::<_, String>(4), "destination": r.get::<_, Value>(5),
                "version": r.get::<_, i32>(6), "updated_at": r.get::<_, DateTime<Utc>>(7).to_rfc3339(),
                "held": r.get::<_, i64>(8), "last_sync": r.get::<_, Option<String>>(9),
                "last_sync_at": at(r.get(10)),
            }))
            .collect())
    }

    /// One audience with its versions and recent syncs.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name; a database diagnostic.
    pub fn audience(&mut self, workspace: &str, name: &str) -> Result<Option<Value>, Diagnostic> {
        let s = self.audience_scope(workspace, Some(name))?;
        let Some(mut out) = self
            .audiences(workspace)?
            .into_iter()
            .find(|a| a["name"] == name)
        else {
            return Ok(None);
        };
        let db = |e: postgres::Error| db_error("read audience", &e);
        let versions = self
            .client
            .query(
                &format!("SELECT version, segment, purpose, destination, created_by, created_at FROM {s}.audience_versions WHERE workspace = $1 AND name = $2 ORDER BY version DESC"),
                &[&workspace, &name],
            )
            .map_err(db)?;
        out["versions"] = Value::Array(versions.iter().map(|v| json!({
            "version": v.get::<_, i32>(0), "segment": v.get::<_, String>(1), "purpose": v.get::<_, String>(2),
            "destination": v.get::<_, Value>(3), "created_by": v.get::<_, String>(4),
            "created_at": v.get::<_, DateTime<Utc>>(5).to_rfc3339(),
        })).collect());
        out["syncs"] = Value::Array(
            self.audience_syncs(workspace, name, 10)?
                .unwrap_or_default(),
        );
        Ok(Some(out))
    }

    /// Recent syncs, newest first.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name; a database diagnostic.
    pub fn audience_syncs(
        &mut self,
        workspace: &str,
        name: &str,
        limit: i64,
    ) -> Result<Option<Vec<Value>>, Diagnostic> {
        let s = self.audience_scope(workspace, Some(name))?;
        let db = |e: postgres::Error| db_error("list syncs", &e);
        let exists = self
            .client
            .query_opt(
                &format!("SELECT 1 FROM {s}.audiences WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(db)?
            .is_some();
        if !exists {
            return Ok(None);
        }
        let rows = self
            .client
            .query(
                &format!("SELECT {SYNC_COLUMNS} FROM {s}.audience_syncs WHERE workspace = $1 AND audience = $2 ORDER BY id DESC LIMIT $3"),
                &[&workspace, &name, &limit.clamp(1, 200)],
            )
            .map_err(db)?;
        Ok(Some(rows.iter().map(sync_view).collect()))
    }

    /// Brings the destination's membership in line with the segment and the
    /// consent given, and records what changed. The same `key` again returns
    /// the first answer and changes nothing.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for an unknown audience; `PLAT-QRY-001` when the segment
    /// cannot be evaluated (a failed sync is recorded with the reason).
    pub fn sync_audience(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        key: Option<&str>,
    ) -> Result<Value, Diagnostic> {
        let s = self.audience_scope(workspace, Some(name))?;
        if key.is_some_and(|k| k.is_empty() || k.len() > 128) {
            return Err(bad("key: 1 to 128 characters"));
        }
        let db = |e: postgres::Error| db_error("sync audience", &e);
        if let Some(k) = key
            && let Some(done) = self
                .client
                .query_opt(
                    &format!("SELECT {SYNC_COLUMNS} FROM {s}.audience_syncs WHERE workspace = $1 AND audience = $2 AND idempotency_key = $3"),
                    &[&workspace, &name, &k],
                )
                .map_err(db)?
        {
            let mut v = sync_view(&done);
            v["replayed"] = Value::Bool(true);
            return Ok(v);
        }
        let head = self
            .client
            .query_opt(
                &format!("SELECT segment, purpose, version FROM {s}.audiences WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(db)?
            .ok_or_else(|| gone(name))?;
        let (segment, purpose, version): (String, String, i32) =
            (head.get(0), head.get(1), head.get(2));
        match self.sync_inner(workspace, name, actor, key, &segment, &purpose, version, &s) {
            Ok(done) => Ok(done),
            Err(e) => {
                let reason = format!("{e:?}");
                let reason: String = reason.chars().take(500).collect();
                // The failure is kept so the console can show why. A key that
                // already failed once can be retried under a new key.
                let _ = self.client.execute(
                    &format!("INSERT INTO {s}.audience_syncs (workspace, audience, version, requested_by, status, finished_at, error) VALUES ($1, $2, $3, $4, 'failed', now(), $5)"),
                    &[&workspace, &name, &version, &actor, &reason],
                );
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)] // one sync, in one transaction
    fn sync_inner(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        key: Option<&str>,
        segment: &str,
        purpose: &str,
        version: i32,
        s: &str,
    ) -> Result<Value, Diagnostic> {
        self.evaluate_segment(workspace, segment)?;
        let evaluated: Option<DateTime<Utc>> = self
            .segment(workspace, segment)?
            .and_then(|v| v["evaluated_at"].as_str().and_then(|t| t.parse().ok()));
        let db = |e: postgres::Error| db_error("sync audience", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        tx.execute(
            &format!("SELECT 1 FROM {s}.audiences WHERE workspace = $1 AND name = $2 FOR UPDATE"),
            &[&workspace, &name],
        )
        .map_err(db)?;
        let in_segment: i64 = tx
            .query_one(
                &format!(
                    "SELECT count(*) FROM {s}.segment_members WHERE workspace = $1 AND segment = $2"
                ),
                &[&workspace, &segment],
            )
            .map_err(db)?
            .get(0);
        let id: i64 = tx
            .query_one(
                &format!("INSERT INTO {s}.audience_syncs (workspace, audience, version, idempotency_key, requested_by, status, segment_evaluated_at) VALUES ($1, $2, $3, $4, $5, 'succeeded', $6) RETURNING id"),
                &[&workspace, &name, &version, &key, &actor, &evaluated],
            )
            .map_err(db)?
            .get(0);
        // Eligible: in the segment and a recorded grant for the purpose.
        let eligible_sql = format!(
            "SELECT m.profile_id FROM {s}.segment_members m
             JOIN {s}.consent_records c ON c.workspace = m.workspace AND c.profile_id = m.profile_id
               AND c.purpose = $3 AND c.status = 'granted'
             WHERE m.workspace = $1 AND m.segment = $2"
        );
        let eligible: i64 = tx
            .query_one(
                &format!("SELECT count(*) FROM ({eligible_sql}) e"),
                &[&workspace, &segment, &purpose],
            )
            .map_err(db)?
            .get(0);
        let added = tx
            .execute(
                &format!(
                    "INSERT INTO {s}.audience_changes (sync_id, workspace, audience, profile_id, change)
                     SELECT $4, $1, $5, e.profile_id, 'add' FROM ({eligible_sql}) e
                     WHERE NOT EXISTS (SELECT 1 FROM {s}.audience_members a WHERE a.workspace = $1 AND a.audience = $5 AND a.profile_id = e.profile_id)"
                ),
                &[&workspace, &segment, &purpose, &id, &name],
            )
            .map_err(db)?;
        let removed = tx
            .execute(
                &format!(
                    "INSERT INTO {s}.audience_changes (sync_id, workspace, audience, profile_id, change)
                     SELECT $4, $1, $5, a.profile_id, 'remove' FROM {s}.audience_members a
                     WHERE a.workspace = $1 AND a.audience = $5
                       AND NOT EXISTS (SELECT 1 FROM ({eligible_sql}) e WHERE e.profile_id = a.profile_id)"
                ),
                &[&workspace, &segment, &purpose, &id, &name],
            )
            .map_err(db)?;
        tx.execute(
            &format!("INSERT INTO {s}.audience_members (workspace, audience, profile_id) SELECT workspace, audience, profile_id FROM {s}.audience_changes WHERE sync_id = $1 AND change = 'add'"),
            &[&id],
        )
        .map_err(db)?;
        tx.execute(
            &format!("DELETE FROM {s}.audience_members a USING {s}.audience_changes c WHERE c.sync_id = $1 AND c.change = 'remove' AND a.workspace = c.workspace AND a.audience = c.audience AND a.profile_id = c.profile_id"),
            &[&id],
        )
        .map_err(db)?;
        let held: i64 = tx
            .query_one(&format!("SELECT count(*) FROM {s}.audience_members WHERE workspace = $1 AND audience = $2"), &[&workspace, &name])
            .map_err(db)?
            .get(0);
        let (added, removed) = (
            i64::try_from(added).unwrap_or(0),
            i64::try_from(removed).unwrap_or(0),
        );
        tx.execute(
            &format!("UPDATE {s}.audience_syncs SET finished_at = now(), in_segment = $2, eligible = $3, excluded_no_consent = $4, added = $5, removed = $6, held = $7 WHERE id = $1"),
            &[&id, &in_segment, &eligible, &(in_segment - eligible), &added, &removed, &held],
        )
        .map_err(db)?;
        crate::audience_delivery::queue(
            &mut tx,
            s,
            workspace,
            name,
            id,
            purpose,
            added + removed == 0,
        )
        .map_err(db)?;
        let row = tx
            .query_one(
                &format!("SELECT {SYNC_COLUMNS} FROM {s}.audience_syncs WHERE id = $1"),
                &[&id],
            )
            .map_err(db)?;
        let view = sync_view(&row);
        tx.commit().map_err(db)?;
        Ok(view)
    }

    /// The changes one sync made: who to add and who to remove.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name; a database diagnostic.
    pub fn sync_changes(
        &mut self,
        workspace: &str,
        name: &str,
        sync_id: i64,
        limit: i64,
        after: Option<&str>,
    ) -> Result<Option<Value>, Diagnostic> {
        let s = self.audience_scope(workspace, Some(name))?;
        let limit = limit.clamp(1, MAX_PAGE);
        let after = after.unwrap_or("");
        let db = |e: postgres::Error| db_error("read changes", &e);
        let known = self
            .client
            .query_opt(
                &format!("SELECT 1 FROM {s}.audience_syncs WHERE workspace = $1 AND audience = $2 AND id = $3"),
                &[&workspace, &name, &sync_id],
            )
            .map_err(db)?;
        if known.is_none() {
            return Ok(None);
        }
        let rows = self
            .client
            .query(
                &format!("SELECT profile_id, change FROM {s}.audience_changes WHERE sync_id = $1 AND workspace = $2 AND profile_id > $3 ORDER BY profile_id LIMIT $4"),
                &[&sync_id, &workspace, &after, &(limit + 1)],
            )
            .map_err(db)?;
        let more = i64::try_from(rows.len()).unwrap_or(0) > limit;
        let page: Vec<_> = rows
            .iter()
            .take(usize::try_from(limit).unwrap_or(0))
            .collect();
        Ok(Some(json!({
            "changes": page.iter().map(|r| json!({"id": r.get::<_, String>(0), "change": r.get::<_, String>(1)})).collect::<Vec<_>>(),
            "next": if more { page.last().map(|r| r.get::<_, String>(0)) } else { None },
        })))
    }

    /// The destination says how many members it holds after the sync. The
    /// report is kept with the run: a difference from what was sent is flagged.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for an unknown sync; `PLAT-QRY-001` for a negative count.
    pub fn acknowledge_sync(
        &mut self,
        workspace: &str,
        name: &str,
        sync_id: i64,
        received: i64,
    ) -> Result<Value, Diagnostic> {
        let s = self.audience_scope(workspace, Some(name))?;
        if received < 0 {
            return Err(bad("received: a count, 0 or more"));
        }
        let db = |e: postgres::Error| db_error("acknowledge sync", &e);
        let row = self
            .client
            .query_opt(
                &format!(
                    "UPDATE {s}.audience_syncs SET received = $4, reconciled = (held = $4)
                     WHERE workspace = $1 AND audience = $2 AND id = $3 AND status = 'succeeded' RETURNING {SYNC_COLUMNS}"
                ),
                &[&workspace, &name, &sync_id, &received],
            )
            .map_err(db)?
            .ok_or_else(|| gone(&format!("{name}' sync '{sync_id}")))?;
        Ok(sync_view(&row))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_destination_is_a_pull_or_one_of_the_push_kinds() {
        assert!(clean_destination(&json!({"kind": "pull"})).is_ok());
        assert!(clean_destination(&json!({"kind": "pull", "url": "x"})).is_err());
        assert!(clean_destination(&json!({"kind": "rest"})).is_err());
        assert!(clean_destination(&json!({"kind": "rest", "url": "secret://env/R"})).is_ok());
        assert!(clean_destination(&json!({"kind": "carrier-pigeon"})).is_err());
        assert!(clean_destination(&json!({})).is_err());
    }
}
