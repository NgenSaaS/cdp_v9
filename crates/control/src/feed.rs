//! The change feed (E29-2): what a separate service reads to keep an outside copy of customer
//! data, such as vectors in a vector database, up to date.
//!
//! Two reads, both for one consent purpose:
//!
//! * [`Control::feed_profiles`] lists the profiles that changed after a place in the sequence. A
//!   profile whose customer has agreed to the purpose comes as an `upsert` with its attributes,
//!   personal values masked; one whose customer has not, or has withdrawn, comes as a `remove`
//!   with no attributes at all.
//! * [`Control::feed_ids`] lists the ids of every profile that is eligible now. A reader that
//!   compares it with the ids it holds finds the customers who were erased or merged away; the
//!   platform keeps no list of erased ids, so this is how an erasure reaches a copy.
//!
//! The feed holds back changes of the last two seconds, so a change committed late is not
//! skipped; a reader should treat every event as possibly repeated.
use crate::consent::valid_purpose;
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};

/// The most events or ids one call returns.
pub const MAX_PAGE: i64 = 500;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("feed", message).with_code("PLAT-FED-001")
}

/// Checks the attribute names a reader asks for.
fn clean_fields(fields: &[String]) -> Result<(), Diagnostic> {
    if fields.len() > 64
        || fields.iter().any(|f| {
            f.is_empty()
                || f.len() > 64
                || !f
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
    {
        return Err(bad("fields: up to 64 attribute names"));
    }
    Ok(())
}

impl Control {
    /// Profiles changed after `after` (0 for the beginning), at most `limit`, oldest first.
    ///
    /// `fields`, when not empty, keeps only those attributes. The answer holds `events`, `next`
    /// (the place to ask from next time) and `more`.
    ///
    /// # Errors
    /// `PLAT-FED-001` for a bad purpose or field list; a database diagnostic.
    pub fn feed_profiles(
        &mut self,
        workspace: &str,
        purpose: &str,
        after: i64,
        limit: i64,
        fields: &[String],
    ) -> Result<Value, Diagnostic> {
        if !valid_purpose(purpose) {
            return Err(bad(
                "purpose: the consent purpose, lower-case letters, digits and '_'",
            ));
        }
        clean_fields(fields)?;
        if after < 0 {
            return Err(bad("after: 0 or a place returned by an earlier call"));
        }
        let limit = limit.clamp(1, MAX_PAGE);
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT p.profile_id, p.attributes, p.version, p.synthetic, p.feed_seq,
                            EXISTS (SELECT 1 FROM {s}.consent_records k
                                    WHERE k.workspace = p.workspace AND k.profile_id = p.profile_id
                                      AND k.purpose = $2 AND k.status = 'granted')
                     FROM {s}.customer_profiles p
                     WHERE p.workspace = $1 AND p.feed_seq > $3
                       AND p.feed_at <= now() - interval '2 seconds'
                     ORDER BY p.feed_seq LIMIT $4"
                ),
                &[&workspace, &purpose, &after, &(limit + 1)],
            )
            .map_err(|e| db_error("read the feed", &e))?;
        let more = i64::try_from(rows.len()).unwrap_or(0) > limit;
        let mut events = Vec::new();
        let mut next = after;
        for r in rows.iter().take(usize::try_from(limit).unwrap_or(0)) {
            let id: String = r.get(0);
            let seq: i64 = r.get(4);
            next = seq;
            if r.get::<_, bool>(5) {
                let attributes: Map<String, Value> = match r.get::<_, Value>(1) {
                    Value::Object(m) => m,
                    _ => Map::new(),
                };
                let mut shown = crate::customers::mask_attributes(&attributes);
                if !fields.is_empty() {
                    shown.retain(|k, _| fields.contains(k));
                }
                events.push(json!({
                    "seq": seq, "type": "upsert", "id": id,
                    "version": r.get::<_, i32>(2), "synthetic": r.get::<_, bool>(3),
                    "attributes": shown,
                }));
            } else {
                events
                    .push(json!({"seq": seq, "type": "remove", "id": id, "reason": "no_consent"}));
            }
        }
        Ok(json!({"purpose": purpose, "events": events, "next": next, "more": more}))
    }

    /// The ids of the profiles eligible for the purpose now, after `after_id` in id order.
    ///
    /// # Errors
    /// `PLAT-FED-001` for a bad purpose; a database diagnostic.
    pub fn feed_ids(
        &mut self,
        workspace: &str,
        purpose: &str,
        after_id: &str,
        limit: i64,
    ) -> Result<Value, Diagnostic> {
        if !valid_purpose(purpose) {
            return Err(bad(
                "purpose: the consent purpose, lower-case letters, digits and '_'",
            ));
        }
        let limit = limit.clamp(1, MAX_PAGE);
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT p.profile_id FROM {s}.customer_profiles p
                     WHERE p.workspace = $1 AND p.profile_id > $3
                       AND EXISTS (SELECT 1 FROM {s}.consent_records k
                                   WHERE k.workspace = p.workspace AND k.profile_id = p.profile_id
                                     AND k.purpose = $2 AND k.status = 'granted')
                     ORDER BY p.profile_id LIMIT $4"
                ),
                &[&workspace, &purpose, &after_id, &(limit + 1)],
            )
            .map_err(|e| db_error("read the feed", &e))?;
        let more = i64::try_from(rows.len()).unwrap_or(0) > limit;
        let ids: Vec<String> = rows
            .iter()
            .take(usize::try_from(limit).unwrap_or(0))
            .map(|r| r.get(0))
            .collect();
        let next = if more { ids.last().cloned() } else { None };
        Ok(json!({"purpose": purpose, "ids": ids, "next": next}))
    }
}
