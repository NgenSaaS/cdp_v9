//! Segments (E25-1, E25-2, E25-7, E25-8): a named, versioned customer filter
//! whose members are kept in a table.
//!
//! Editing never changes what is live: it writes a new version. Publishing
//! picks the version that is evaluated, and rolling back publishes a copy of
//! an older one. Evaluating a segment compares its filter with the stored
//! members, so each entry and exit is logged once, with the version that
//! caused it. Versions and history are append-only.

use crate::customers::valid_workspace;
use crate::query::{Param, compile};
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The most segments one workspace can hold.
const MAX_SEGMENTS: i64 = 200;
/// The most rows one page of members or history returns.
const MAX_PAGE: i64 = 500;

/// Takes a profile out of every segment it is in (it was merged into another one), logging the
/// exit and keeping the member counts right, so an incremental evaluation need not look for
/// members whose profile is gone.
pub(crate) fn forget_memberships(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    workspace: &str,
    profile_id: &str,
) -> Result<(), postgres::Error> {
    tx.execute(
        &format!(
            "WITH del AS (DELETE FROM {s}.segment_members WHERE workspace = $1 AND profile_id = $2 RETURNING segment),
                  hist AS (INSERT INTO {s}.segment_history (workspace, segment, profile_id, change, version)
                           SELECT $1, d.segment, $2, 'exited', coalesce(g.published_version, 0)
                           FROM del d LEFT JOIN {s}.segments g ON g.workspace = $1 AND g.name = d.segment)
             UPDATE {s}.segments g SET member_count = greatest(g.member_count - 1, 0)
             WHERE g.workspace = $1 AND g.member_count IS NOT NULL AND g.name IN (SELECT segment FROM del)"
        ),
        &[&workspace, &profile_id],
    )?;
    Ok(())
}

/// Whether a filter reads anything but the profile's own attributes (events, consent).
fn depends_on_other_tables(filter: &Value) -> bool {
    match filter {
        Value::Object(map) => {
            map.contains_key("event")
                || map.contains_key("consent")
                || map.values().any(depends_on_other_tables)
        }
        Value::Array(items) => items.iter().any(depends_on_other_tables),
        _ => false,
    }
}

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("segment", message).with_code("PLAT-QRY-001")
}

fn gone(name: &str) -> Diagnostic {
    Diagnostic::invalid("segment", format!("no segment '{name}'")).with_code("PLAT-CTL-003")
}

/// Checks a definition (`{"filter": ...}`) and returns it in canonical form.
/// Personal fields stay untestable, as in searches.
///
/// # Errors
/// `PLAT-QRY-001` naming what is wrong.
pub fn clean(definition: &Value) -> Result<Value, Diagnostic> {
    let obj = definition
        .as_object()
        .ok_or_else(|| bad("definition: expected an object with a filter"))?;
    if let Some(extra) = obj.keys().find(|k| k.as_str() != "filter") {
        return Err(bad(format!("definition: unknown key '{extra}'")));
    }
    let filter = obj.get("filter").cloned().unwrap_or(Value::Null);
    if !filter.is_null() {
        compile(&filter, false, 4)?;
    }
    Ok(json!({ "filter": filter }))
}

fn view(r: &postgres::Row, definition: &Value) -> Value {
    let version: i32 = r.get("version");
    let published: Option<i32> = r.get("published_version");
    let state = match published {
        None => "draft",
        Some(p) if p == version => "live",
        Some(_) => "live_with_changes",
    };
    let at = |t: Option<DateTime<Utc>>| t.map(|t| t.to_rfc3339());
    json!({
        "name": r.get::<_, String>("name"), "description": r.get::<_, Option<String>>("description"),
        "owner": r.get::<_, String>("owner"), "state": state,
        "version": version, "published_version": published,
        "published_by": r.get::<_, Option<String>>("published_by"),
        "published_at": at(r.get("published_at")),
        "evaluated_at": at(r.get("evaluated_at")),
        "member_count": r.get::<_, Option<i64>>("member_count"),
        "definition": definition,
        "updated_at": r.get::<_, DateTime<Utc>>("updated_at").to_rfc3339(),
    })
}

const HEAD: &str =
    "SELECT s.name, s.description, s.owner, s.version, s.published_version, s.published_by,
        s.published_at, s.evaluated_at, s.member_count, s.updated_at, v.definition
     FROM {s}.segments s JOIN {s}.segment_versions v
       ON v.workspace = s.workspace AND v.name = s.name AND v.version = s.version";

impl Control {
    fn segment_scope(&mut self, workspace: &str, name: Option<&str>) -> Result<String, Diagnostic> {
        if !valid_workspace(workspace) || name.is_some_and(|n| !valid_name(n)) {
            return Err(bad(
                "workspace and name: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        Ok(self.s().to_owned())
    }

    /// Saves a definition as a new version (or creates the segment). A live
    /// segment keeps evaluating its published version until the new one is
    /// published.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name or definition, or too many segments;
    /// a database diagnostic.
    pub fn put_segment(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        description: Option<&str>,
        definition: &Value,
    ) -> Result<(Value, bool), Diagnostic> {
        let s = self.segment_scope(workspace, Some(name))?;
        if description.is_some_and(|d| d.chars().count() > 512) {
            return Err(bad("description: at most 512 characters"));
        }
        let definition = clean(definition)?;
        let db = |e: postgres::Error| db_error("save segment", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        let current: Option<i32> = tx
            .query_opt(
                &format!(
                    "SELECT version FROM {s}.segments WHERE workspace = $1 AND name = $2 FOR UPDATE"
                ),
                &[&workspace, &name],
            )
            .map_err(db)?
            .map(|r| r.get(0));
        let created = current.is_none();
        if created {
            let n: i64 = tx
                .query_one(
                    &format!("SELECT count(*) FROM {s}.segments WHERE workspace = $1"),
                    &[&workspace],
                )
                .map_err(db)?
                .get(0);
            if n >= MAX_SEGMENTS {
                return Err(bad(format!(
                    "a workspace holds at most {MAX_SEGMENTS} segments"
                )));
            }
        }
        let version = current.unwrap_or(0) + 1;
        if created {
            tx.execute(
                &format!("INSERT INTO {s}.segments (workspace, name, owner, version, description) VALUES ($1, $2, $3, $4, $5)"),
                &[&workspace, &name, &actor, &version, &description],
            )
            .map_err(db)?;
        } else {
            tx.execute(
                &format!("UPDATE {s}.segments SET version = $3, description = coalesce($4, description), updated_at = now() WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name, &version, &description],
            )
            .map_err(db)?;
        }
        tx.execute(
            &format!("INSERT INTO {s}.segment_versions (workspace, name, version, definition, created_by) VALUES ($1, $2, $3, $4, $5)"),
            &[&workspace, &name, &version, &definition, &actor],
        )
        .map_err(db)?;
        tx.commit().map_err(db)?;
        let found = self.segment(workspace, name)?.ok_or_else(|| gone(name))?;
        Ok((found, created))
    }

    /// Every segment in the workspace.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace; a database diagnostic.
    pub fn segments(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        let s = self.segment_scope(workspace, None)?;
        let sql = HEAD.replace("{s}", &s);
        self.client
            .query(
                &format!("{sql} WHERE s.workspace = $1 ORDER BY s.name"),
                &[&workspace],
            )
            .map(|rows| {
                rows.iter()
                    .map(|r| view(r, &r.get::<_, Value>("definition")))
                    .collect()
            })
            .map_err(|e| db_error("list segments", &e))
    }

    /// One segment with its versions, newest first.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name; a database diagnostic.
    pub fn segment(&mut self, workspace: &str, name: &str) -> Result<Option<Value>, Diagnostic> {
        let s = self.segment_scope(workspace, Some(name))?;
        let sql = HEAD.replace("{s}", &s);
        let db = |e: postgres::Error| db_error("read segment", &e);
        let Some(r) = self
            .client
            .query_opt(
                &format!("{sql} WHERE s.workspace = $1 AND s.name = $2"),
                &[&workspace, &name],
            )
            .map_err(db)?
        else {
            return Ok(None);
        };
        let mut out = view(&r, &r.get::<_, Value>("definition"));
        let versions = self
            .client
            .query(
                &format!("SELECT version, definition, created_by, note, created_at FROM {s}.segment_versions WHERE workspace = $1 AND name = $2 ORDER BY version DESC"),
                &[&workspace, &name],
            )
            .map_err(db)?;
        out["versions"] = Value::Array(
            versions
                .iter()
                .map(|v| {
                    json!({
                        "version": v.get::<_, i32>(0), "definition": v.get::<_, Value>(1),
                        "created_by": v.get::<_, String>(2), "note": v.get::<_, Option<String>>(3),
                        "created_at": v.get::<_, DateTime<Utc>>(4).to_rfc3339(),
                    })
                })
                .collect(),
        );
        Ok(Some(out))
    }

    /// Makes a version live (the latest by default). Returns the segment.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for an unknown segment; `PLAT-QRY-001` for an unknown version.
    pub fn publish_segment(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        version: Option<i32>,
    ) -> Result<Value, Diagnostic> {
        let s = self.segment_scope(workspace, Some(name))?;
        let db = |e: postgres::Error| db_error("publish segment", &e);
        let head: i32 = self
            .client
            .query_opt(
                &format!("SELECT version FROM {s}.segments WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(db)?
            .ok_or_else(|| gone(name))?
            .get(0);
        let target = version.unwrap_or(head);
        if target < 1 || target > head {
            return Err(bad(format!(
                "version {target}: this segment has versions 1 to {head}"
            )));
        }
        self.client
            .execute(
                &format!("UPDATE {s}.segments SET published_version = $3, published_by = $4, published_at = now() WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name, &target, &actor],
            )
            .map_err(db)?;
        self.segment(workspace, name)?.ok_or_else(|| gone(name))
    }

    /// Copies an older version as a new one and publishes it.
    ///
    /// # Errors
    /// As `publish_segment`.
    pub fn rollback_segment(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        to: i32,
    ) -> Result<Value, Diagnostic> {
        let found = self.segment(workspace, name)?.ok_or_else(|| gone(name))?;
        let old = found["versions"]
            .as_array()
            .and_then(|vs| vs.iter().find(|v| v["version"] == to))
            .ok_or_else(|| bad(format!("version {to}: no such version")))?
            .clone();
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("roll back segment", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        let head: i32 = tx
            .query_one(
                &format!(
                    "SELECT version FROM {s}.segments WHERE workspace = $1 AND name = $2 FOR UPDATE"
                ),
                &[&workspace, &name],
            )
            .map_err(db)?
            .get(0);
        let next = head + 1;
        let note = format!("rollback to version {to}");
        tx.execute(
            &format!("INSERT INTO {s}.segment_versions (workspace, name, version, definition, created_by, note) VALUES ($1, $2, $3, $4, $5, $6)"),
            &[&workspace, &name, &next, &old["definition"], &actor, &note],
        )
        .map_err(db)?;
        tx.execute(
            &format!("UPDATE {s}.segments SET version = $3, published_version = $3, published_by = $4, published_at = now(), updated_at = now() WHERE workspace = $1 AND name = $2"),
            &[&workspace, &name, &next, &actor],
        )
        .map_err(db)?;
        tx.commit().map_err(db)?;
        self.segment(workspace, name)?.ok_or_else(|| gone(name))
    }

    /// Brings the stored members in line with the published definition and
    /// logs who entered and who left. After a first evaluation of the same version, a
    /// definition that depends only on profile attributes looks only at the profiles written
    /// since (E25-2); anything else is evaluated in full.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for an unknown segment; `PLAT-QRY-001` when nothing is
    /// published; a database diagnostic.
    pub fn evaluate_segment(&mut self, workspace: &str, name: &str) -> Result<Value, Diagnostic> {
        self.evaluate_segment_mode(workspace, name, false)
    }

    /// As [`Control::evaluate_segment`]; `full` evaluates every profile even where an incremental
    /// pass would do.
    ///
    /// # Errors
    /// As [`Control::evaluate_segment`].
    #[allow(clippy::too_many_lines)] // the two statements read best side by side
    pub fn evaluate_segment_mode(
        &mut self,
        workspace: &str,
        name: &str,
        full: bool,
    ) -> Result<Value, Diagnostic> {
        let found = self.segment(workspace, name)?.ok_or_else(|| gone(name))?;
        let Some(version) = found["published_version"].as_i64() else {
            return Err(bad(
                "this segment is a draft: publish it before it is evaluated",
            ));
        };
        let version = i32::try_from(version).map_err(|_| bad("version out of range"))?;
        let definition = found["versions"]
            .as_array()
            .and_then(|vs| vs.iter().find(|v| v["version"] == version))
            .map_or(Value::Null, |v| v["definition"].clone());
        let filter = definition.get("filter").cloned().unwrap_or(Value::Null);
        let compiled = if filter.is_null() {
            None
        } else {
            Some(compile(&filter, false, 4)?)
        };
        let condition = compiled
            .as_ref()
            .map_or_else(|| "TRUE".to_owned(), |c| c.sql.replace("{s}", self.s()));
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("evaluate segment", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        // One evaluation at a time per segment.
        let state = tx
            .query_one(
                &format!("SELECT evaluated_version, evaluated_at, full_evaluated_at FROM {s}.segments WHERE workspace = $1 AND name = $2 FOR UPDATE"),
                &[&workspace, &name],
            )
            .map_err(db)?;
        let (last_version, last_at, last_full): (
            Option<i32>,
            Option<DateTime<Utc>>,
            Option<DateTime<Utc>>,
        ) = (state.get(0), state.get(1), state.get(2));
        // Behaviour and consent conditions change without the profile being written, so only an
        // attribute-only definition can be brought up to date from the profiles written since.
        // A minute of overlap covers a write that committed while the last pass was running.
        let since = match (last_version, last_at) {
            (Some(v), Some(at))
                if !full
                    && v == version
                    && !depends_on_other_tables(&filter)
                    && last_full.is_some_and(|f| Utc::now() - f < chrono::Duration::hours(24)) =>
            {
                Some(at - chrono::Duration::seconds(60))
            }
            _ => None,
        };
        let mut args: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&workspace, &name, &version];
        if let Some(c) = &compiled {
            args.extend(c.params.iter().map(Param::as_sql));
        }
        let since_no = args.len() + 1;
        if let Some(at) = &since {
            args.push(at);
        }
        let touched = if since.is_some() {
            format!(" AND customer_profiles.updated_at >= ${since_no}")
        } else {
            String::new()
        };
        let entered = tx
            .execute(
                &format!(
                    "WITH ins AS (
                       INSERT INTO {s}.segment_members (workspace, segment, profile_id)
                       SELECT customer_profiles.workspace, $2, customer_profiles.profile_id
                       FROM {s}.customer_profiles WHERE customer_profiles.workspace = $1 AND ({condition}){touched}
                       ON CONFLICT DO NOTHING RETURNING profile_id)
                     INSERT INTO {s}.segment_history (workspace, segment, profile_id, change, version)
                     SELECT $1, $2, profile_id, 'entered', $3 FROM ins"
                ),
                &args,
            )
            .map_err(db)?;
        let exited_sql = |leaving: &str| {
            format!(
                "WITH del AS (
                   DELETE FROM {s}.segment_members m WHERE m.workspace = $1 AND m.segment = $2
                     AND {leaving}
                   RETURNING m.profile_id)
                 INSERT INTO {s}.segment_history (workspace, segment, profile_id, change, version)
                 SELECT $1, $2, profile_id, 'exited', $3 FROM del"
            )
        };
        let exited = if since.is_some() {
            // Only the profiles written since can have stopped matching; members are not scanned
            // one by one (a merged-away profile is taken out of its segments when it is merged).
            // The profiles that no longer match are listed first, then removed in chunks.
            let stopped: Vec<String> = tx
                .query(
                    &format!(
                        "SELECT customer_profiles.profile_id FROM {s}.customer_profiles
                         WHERE customer_profiles.workspace = $1 AND customer_profiles.updated_at >= ${since_no}
                           AND $2::text IS NOT NULL AND $3::int IS NOT NULL
                           AND NOT COALESCE(({condition}), false)"
                    ),
                    &args,
                )
                .map_err(db)?
                .iter()
                .map(|r| r.get(0))
                .collect();
            let mut left = 0;
            for chunk in stopped.chunks(5_000) {
                let ids: Vec<&str> = chunk.iter().map(String::as_str).collect();
                left += tx
                    .execute(
                        &exited_sql("m.profile_id = ANY($4::text[])"),
                        &[&workspace, &name, &version, &ids],
                    )
                    .map_err(db)?;
            }
            left
        } else {
            tx.execute(
                &exited_sql(&format!(
                    "NOT EXISTS (SELECT 1 FROM {s}.customer_profiles
                       WHERE customer_profiles.workspace = $1 AND customer_profiles.profile_id = m.profile_id AND ({condition}))"
                )),
                &args,
            )
            .map_err(db)?
        };
        // An incremental pass knows the size from the last one and what changed; a full pass
        // (and the first) counts the members.
        let known: Option<i64> = found["member_count"].as_i64();
        let members: i64 = match (since.is_some(), known) {
            (true, Some(before)) => {
                i64::try_from(entered).unwrap_or(0) - i64::try_from(exited).unwrap_or(0) + before
            }
            _ => tx
                .query_one(
                    &format!(
                        "SELECT count(*) FROM {s}.segment_members WHERE workspace = $1 AND segment = $2"
                    ),
                    &[&workspace, &name],
                )
                .map_err(db)?
                .get(0),
        };
        tx.execute(
            &format!("UPDATE {s}.segments SET evaluated_at = now(), evaluated_version = $4, member_count = $3, full_evaluated_at = CASE WHEN $5 THEN now() ELSE full_evaluated_at END WHERE workspace = $1 AND name = $2"),
            &[&workspace, &name, &members, &version, &since.is_none()],
        )
        .map_err(db)?;
        tx.commit().map_err(db)?;
        Ok(json!({
            "version": version, "entered": entered, "exited": exited, "members": members,
            "mode": if since.is_some() { "incremental" } else { "full" },
        }))
    }

    /// The stored members, by profile id, after `after`.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name; a database diagnostic.
    pub fn segment_members(
        &mut self,
        workspace: &str,
        name: &str,
        limit: i64,
        after: Option<&str>,
    ) -> Result<Option<Value>, Diagnostic> {
        if self.segment(workspace, name)?.is_none() {
            return Ok(None);
        }
        let s = self.s().to_owned();
        let limit = limit.clamp(1, MAX_PAGE);
        let after = after.unwrap_or("");
        let rows = self
            .client
            .query(
                &format!("SELECT profile_id, entered_at FROM {s}.segment_members WHERE workspace = $1 AND segment = $2 AND profile_id > $3 ORDER BY profile_id LIMIT $4"),
                &[&workspace, &name, &after, &(limit + 1)],
            )
            .map_err(|e| db_error("list members", &e))?;
        let more = i64::try_from(rows.len()).unwrap_or(0) > limit;
        let page: Vec<_> = rows
            .iter()
            .take(usize::try_from(limit).unwrap_or(0))
            .collect();
        Ok(Some(json!({
            "members": page.iter().map(|r| json!({"id": r.get::<_, String>(0), "entered_at": r.get::<_, DateTime<Utc>>(1).to_rfc3339()})).collect::<Vec<_>>(),
            "next": if more { page.last().map(|r| r.get::<_, String>(0)) } else { None },
        })))
    }

    /// Entries and exits, newest first; `before` is the last `id` seen.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name; a database diagnostic.
    pub fn segment_history(
        &mut self,
        workspace: &str,
        name: &str,
        limit: i64,
        before: Option<i64>,
    ) -> Result<Option<Value>, Diagnostic> {
        if self.segment(workspace, name)?.is_none() {
            return Ok(None);
        }
        let s = self.s().to_owned();
        let limit = limit.clamp(1, MAX_PAGE);
        let before = before.unwrap_or(i64::MAX);
        let rows = self
            .client
            .query(
                &format!("SELECT id, profile_id, change, version, at FROM {s}.segment_history WHERE workspace = $1 AND segment = $2 AND id < $3 ORDER BY id DESC LIMIT $4"),
                &[&workspace, &name, &before, &(limit + 1)],
            )
            .map_err(|e| db_error("segment history", &e))?;
        let more = i64::try_from(rows.len()).unwrap_or(0) > limit;
        let page: Vec<_> = rows
            .iter()
            .take(usize::try_from(limit).unwrap_or(0))
            .collect();
        Ok(Some(json!({
            "changes": page.iter().map(|r| json!({
                "id": r.get::<_, i64>(0), "profile_id": r.get::<_, String>(1),
                "change": r.get::<_, String>(2), "version": r.get::<_, i32>(3),
                "at": r.get::<_, DateTime<Utc>>(4).to_rfc3339(),
            })).collect::<Vec<_>>(),
            "next": if more { page.last().map(|r| r.get::<_, i64>(0)) } else { None },
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_definition_holds_only_a_filter_that_compiles() {
        assert!(clean(&json!({})).is_ok());
        assert!(clean(&json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}})).is_ok());
        assert!(clean(&json!({"filter": {"field": "nope", "op": "eq", "value": 1}})).is_err());
        assert!(
            clean(&json!({"filter": {"field": "email", "op": "eq", "value": "a@b.c"}})).is_err()
        );
        assert!(clean(&json!({"sort": null})).is_err());
        assert!(clean(&json!([])).is_err());
    }
}
