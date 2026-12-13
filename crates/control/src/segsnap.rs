//! Segment snapshots (E25-8): the size of a segment and a digest of who is in it, taken at a
//! moment, so what the entry and exit log says can be checked against what was true then.
//!
//! A snapshot keeps no customer ids: a count, a digest of the sorted member ids, and the id of
//! the last history row at that time. Reconciling replays the log from there: the snapshot's
//! count plus the entries minus the exits since must equal the members now. Erasing a customer
//! removes them from the members and the log without an entry, so a shortfall no larger than the
//! members erased since is reported as explained by erasure, not as drift.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The newest snapshots kept per segment.
pub const KEEP: i64 = 200;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("segment", message).with_code("PLAT-QRY-001")
}

impl Control {
    /// How many members two segments share, from their member lists as last evaluated.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace or an unknown segment; a database diagnostic.
    pub fn segment_overlap(
        &mut self,
        workspace: &str,
        a: &str,
        b: &str,
    ) -> Result<Option<Value>, Diagnostic> {
        if self.segment(workspace, a)?.is_none() || self.segment(workspace, b)?.is_none() {
            return Ok(None);
        }
        let s = self.s().to_owned();
        let r = self
            .client
            .query_one(
                &format!(
                    "SELECT count(*) FILTER (WHERE x.profile_id IS NOT NULL AND y.profile_id IS NULL)::bigint,
                            count(*) FILTER (WHERE x.profile_id IS NOT NULL AND y.profile_id IS NOT NULL)::bigint,
                            count(*) FILTER (WHERE x.profile_id IS NULL AND y.profile_id IS NOT NULL)::bigint
                     FROM (SELECT profile_id FROM {s}.segment_members WHERE workspace = $1 AND segment = $2) x
                     FULL JOIN (SELECT profile_id FROM {s}.segment_members WHERE workspace = $1 AND segment = $3) y
                       USING (profile_id)"
                ),
                &[&workspace, &a, &b],
            )
            .map_err(|e| db_error("segment overlap", &e))?;
        let (only_a, both, only_b): (i64, i64, i64) = (r.get(0), r.get(1), r.get(2));
        let either = only_a + both + only_b;
        #[allow(clippy::cast_precision_loss)] // counts far below 2^52
        let jaccard = if either == 0 {
            0.0
        } else {
            both as f64 / either as f64
        };
        Ok(Some(json!({
            "segment": a, "with": b, "only_a": only_a, "both": both, "only_b": only_b,
            "either": either, "jaccard": jaccard,
        })))
    }

    /// Records that `reviewer` has looked at a version (the newest when `version` is `None`).
    /// With `strict`, the person who wrote the version cannot review it.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for an unknown segment or version, or a strict review by the author;
    /// `PLAT-API-403` for the author's own version when `strict`.
    pub fn review_segment(
        &mut self,
        workspace: &str,
        name: &str,
        reviewer: &str,
        version: Option<i32>,
        note: Option<&str>,
        strict: bool,
    ) -> Result<Value, Diagnostic> {
        if note.is_some_and(|n| n.chars().count() > 512) {
            return Err(bad("note: at most 512 characters"));
        }
        let found = self
            .segment(workspace, name)?
            .ok_or_else(|| bad(format!("no segment '{name}'")))?;
        let head = found["version"].as_i64().unwrap_or(0);
        let target = version.map_or(head, i64::from);
        let author = found["versions"]
            .as_array()
            .and_then(|vs| vs.iter().find(|v| v["version"] == target))
            .and_then(|v| v["created_by"].as_str())
            .ok_or_else(|| bad(format!("version {target}: no such version")))?
            .to_owned();
        if strict && author == reviewer {
            return Err(Diagnostic::invalid(
                "segment",
                "a second person must review this version: the person who wrote it cannot (CDP_REQUIRE_SECOND_APPROVER)",
            )
            .with_code("PLAT-API-403"));
        }
        let s = self.s().to_owned();
        let target32 = i32::try_from(target).unwrap_or(0);
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.segment_reviews (workspace, segment, version, reviewer, note)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (workspace, segment, version, reviewer) DO UPDATE SET note = $5, reviewed_at = now()"
                ),
                &[&workspace, &name, &target32, &reviewer, &note],
            )
            .map_err(|e| db_error("review segment", &e))?;
        Ok(json!({"segment": name, "version": target, "reviewer": reviewer, "author": author}))
    }

    /// The reviews of a segment's versions, newest first, and whether the version that would be
    /// published (the newest when `version` is `None`) has one from someone other than its author.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for an unknown version; a database diagnostic.
    pub fn segment_reviews(
        &mut self,
        workspace: &str,
        name: &str,
        version: Option<i32>,
    ) -> Result<Option<Value>, Diagnostic> {
        let Some(found) = self.segment(workspace, name)? else {
            return Ok(None);
        };
        let target = version.map_or_else(|| found["version"].as_i64().unwrap_or(0), i64::from);
        let author = found["versions"]
            .as_array()
            .and_then(|vs| vs.iter().find(|v| v["version"] == target))
            .and_then(|v| v["created_by"].as_str())
            .ok_or_else(|| bad(format!("version {target}: no such version")))?
            .to_owned();
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT version, reviewer, note, reviewed_at FROM {s}.segment_reviews
                     WHERE workspace = $1 AND segment = $2 ORDER BY reviewed_at DESC LIMIT 50"
                ),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("read reviews", &e))?;
        let reviews: Vec<Value> = rows
            .iter()
            .map(|r| {
                json!({
                    "version": r.get::<_, i32>(0), "reviewer": r.get::<_, String>(1),
                    "note": r.get::<_, Option<String>>(2),
                    "at": r.get::<_, DateTime<Utc>>(3).to_rfc3339(),
                })
            })
            .collect();
        let reviewed = reviews
            .iter()
            .any(|r| r["version"] == target && r["reviewer"] != author.as_str());
        Ok(Some(json!({
            "version": target, "author": author, "reviewed": reviewed, "reviews": reviews,
        })))
    }

    /// Records the segment as it is now.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace or an unknown segment; a database diagnostic.
    pub fn snapshot_segment(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        let Some(found) = self.segment(workspace, name)? else {
            return Err(bad(format!("no segment '{name}'")));
        };
        let version = found["published_version"].as_i64().unwrap_or(0);
        let version = i32::try_from(version).unwrap_or(0);
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("snapshot segment", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        // The members and the log are read in one view, so they agree with each other.
        tx.batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .map_err(db)?;
        let row = tx
            .query_one(
                &format!(
                    "SELECT count(*)::bigint,
                            coalesce(md5(string_agg(profile_id, ',' ORDER BY profile_id)), md5('')),
                            coalesce((SELECT max(id) FROM {s}.segment_history WHERE workspace = $1 AND segment = $2), 0)
                     FROM {s}.segment_members WHERE workspace = $1 AND segment = $2"
                ),
                &[&workspace, &name],
            )
            .map_err(db)?;
        let (count, digest, history_id): (i64, String, i64) = (row.get(0), row.get(1), row.get(2));
        let saved = tx
            .query_one(
                &format!(
                    "INSERT INTO {s}.segment_snapshots (workspace, segment, version, member_count, digest, history_id, taken_by)
                     VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id, taken_at"
                ),
                &[&workspace, &name, &version, &count, &digest, &history_id, &actor],
            )
            .map_err(db)?;
        tx.execute(
            &format!(
                "DELETE FROM {s}.segment_snapshots WHERE workspace = $1 AND segment = $2
                 AND id NOT IN (SELECT id FROM {s}.segment_snapshots WHERE workspace = $1 AND segment = $2 ORDER BY id DESC LIMIT {KEEP})"
            ),
            &[&workspace, &name],
        )
        .map_err(db)?;
        tx.commit().map_err(db)?;
        Ok(json!({
            "id": saved.get::<_, i64>(0), "segment": name, "version": version,
            "member_count": count, "digest": digest, "history_id": history_id,
            "taken_by": actor, "taken_at": saved.get::<_, DateTime<Utc>>(1).to_rfc3339(),
        }))
    }

    /// The snapshots of a segment, newest first, and a reconciliation of the newest against the
    /// log and the members now.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace or an unknown segment; a database diagnostic.
    pub fn segment_snapshots(
        &mut self,
        workspace: &str,
        name: &str,
        limit: i64,
    ) -> Result<Option<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if self.segment(workspace, name)?.is_none() {
            return Ok(None);
        }
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("read snapshots", &e);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT id, version, member_count, digest, history_id, taken_by, taken_at
                     FROM {s}.segment_snapshots WHERE workspace = $1 AND segment = $2
                     ORDER BY id DESC LIMIT $3"
                ),
                &[&workspace, &name, &limit.clamp(1, KEEP)],
            )
            .map_err(db)?;
        let snapshots: Vec<Value> = rows
            .iter()
            .map(|r| {
                json!({
                    "id": r.get::<_, i64>(0), "version": r.get::<_, i32>(1),
                    "member_count": r.get::<_, i64>(2), "digest": r.get::<_, String>(3),
                    "history_id": r.get::<_, i64>(4), "taken_by": r.get::<_, String>(5),
                    "taken_at": r.get::<_, DateTime<Utc>>(6).to_rfc3339(),
                })
            })
            .collect();
        let reconciliation = match rows.first() {
            None => Value::Null,
            Some(latest) => {
                let (count, digest, after, taken): (i64, String, i64, DateTime<Utc>) =
                    (latest.get(2), latest.get(3), latest.get(4), latest.get(6));
                let log = self
                    .client
                    .query_one(
                        &format!(
                            "SELECT count(*) FILTER (WHERE change = 'entered')::bigint,
                                    count(*) FILTER (WHERE change = 'exited')::bigint
                             FROM {s}.segment_history WHERE workspace = $1 AND segment = $2 AND id > $3"
                        ),
                        &[&workspace, &name, &after],
                    )
                    .map_err(db)?;
                let (entered, exited): (i64, i64) = (log.get(0), log.get(1));
                let now = self
                    .client
                    .query_one(
                        &format!(
                            "SELECT count(*)::bigint,
                                    coalesce(md5(string_agg(profile_id, ',' ORDER BY profile_id)), md5(''))
                             FROM {s}.segment_members WHERE workspace = $1 AND segment = $2"
                        ),
                        &[&workspace, &name],
                    )
                    .map_err(db)?;
                let (actual, now_digest): (i64, String) = (now.get(0), now.get(1));
                let erased: i64 = self
                    .client
                    .query_one(
                        &format!(
                            "SELECT coalesce(sum((counts->>'segment_members')::bigint), 0)::bigint
                             FROM {s}.erasure_log WHERE workspace = $1 AND at > $2"
                        ),
                        &[&workspace, &taken],
                    )
                    .map_err(db)?
                    .get(0);
                let expected = count + entered - exited;
                let drift = actual - expected;
                let explained = drift < 0 && -drift <= erased;
                json!({
                    "snapshot_id": latest.get::<_, i64>(0),
                    "snapshot_count": count, "entered_since": entered, "exited_since": exited,
                    "expected": expected, "actual": actual, "drift": drift,
                    "erased_since": erased,
                    "consistent": drift == 0,
                    "explained_by_erasure": explained,
                    // With nothing changed since, the member list itself must match the digest.
                    "digest_checked": entered == 0 && exited == 0 && erased == 0,
                    "digest_matches": if entered == 0 && exited == 0 && erased == 0 {
                        json!(now_digest == digest)
                    } else { Value::Null },
                })
            }
        };
        Ok(Some(
            json!({ "snapshots": snapshots, "reconciliation": reconciliation }),
        ))
    }
}
