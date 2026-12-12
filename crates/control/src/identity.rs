//! Identity resolution (E21-3, ADR-0014): which source records are the same
//! person, decided by exact matches on normalised keys.
//!
//! A *record* is what one source said about one id. A record's keys are its
//! normalised email, its phone as E.164, and its external id within its own
//! source; each is stored as a hash, never in the clear. Records that share a
//! key belong to one *cluster*, and a cluster is one unified profile.
//!
//! Adding a record looks up its keys and touches only the clusters they
//! lead to. Three guards keep strangers apart:
//! - a key shared by more than [`MAX_KEY_SHARE`] records links nobody (a
//!   family mailbox, an office phone) and is listed as oversized;
//! - two clusters whose records give different birth dates are not joined;
//! - placeholder values are never keys (see `normalise`).
//!
//! When clusters join, the profile id of the oldest profile survives and the
//! others become aliases that still resolve. Every merge, every refusal and
//! every oversized key is written to the append-only `identity_merges`
//! table with the rule and the key hash, which is what explains a profile's
//! identity and what a later unmerge replays.
//!
//! A record whose keys change later does not split its cluster: splitting is
//! an explicit unmerge, never a side effect.
use crate::customers::{ATTRIBUTES, normalise, valid_workspace};
use crate::normalise;
use crate::sources::valid_name;
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as _;

/// A key shared by more records than this links none of them.
pub const MAX_KEY_SHARE: i64 = 5;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("identity", message).with_code("PLAT-ID-001")
}

fn hash(parts: &[&str]) -> String {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p.as_bytes());
        h.update([0]);
    }
    let mut out = String::with_capacity(64);
    for b in h.finalize() {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// The match keys of a record: `(kind, hash)`. Nothing here is a value.
#[must_use]
pub fn keys(source: &str, attributes: &Map<String, Value>) -> Vec<(&'static str, String)> {
    let text = |name: &str| attributes.get(name).and_then(Value::as_str);
    let mut out = Vec::new();
    if let Some(Ok(email)) = text("email").map(normalise::email) {
        out.push(("email", hash(&["email", &email])));
    }
    let region = text("country");
    if let Some(Ok(phone)) = text("phone").map(|p| normalise::phone(p, region)) {
        out.push(("phone", hash(&["phone", &phone])));
    }
    if let Some(id) = text("external_id")
        .map(|v| v.trim().to_lowercase())
        .filter(|v| !v.is_empty())
    {
        // An external id means something only inside the source that issued it.
        out.push(("external_id", hash(&["external_id", source, &id])));
    }
    out
}

/// The profile id a record gets when it joins no one.
fn first_profile_id(source: &str, record_id: &str) -> String {
    let id = format!("{source}:{record_id}");
    if id.len() <= 128 && !id.chars().any(char::is_control) {
        id
    } else {
        format!("h-{}", &hash(&[source, record_id])[..32])
    }
}

/// What happened to one record.
#[derive(Debug, PartialEq, Eq)]
pub struct Resolution {
    pub profile_id: String,
    /// The record was new.
    pub record_new: bool,
    /// The record's attributes differed from what was stored.
    pub record_changed: bool,
    /// Profile ids that were merged into `profile_id` by this record.
    pub merged: Vec<String>,
    /// Links refused, each with the rule that refused it.
    pub blocked: Vec<String>,
    /// Kinds of key found too widely shared to link anyone.
    pub oversized: Vec<String>,
}

/// Counts for the identity overview.
#[derive(Debug, PartialEq, Eq)]
pub struct Stats {
    pub records: i64,
    pub profiles: i64,
    pub clusters_with_many: i64,
    pub merges: i64,
    pub blocked: i64,
    pub oversized_keys: i64,
}

fn dates(rows: &[postgres::Row]) -> Vec<String> {
    rows.iter()
        .filter_map(|r| {
            let v: Value = r.get(0);
            v.get("birth_date")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect()
}

impl Control {
    /// Adds or updates one source record and resolves it into a cluster.
    ///
    /// # Errors
    /// `PLAT-CUST-001` if the attributes break the customer model;
    /// `PLAT-ID-001` for a bad workspace, source or record id; a database
    /// diagnostic.
    #[allow(clippy::too_many_lines)] // one transaction, read top to bottom
    pub fn resolve_record(
        &mut self,
        workspace: &str,
        source: &str,
        record_id: &str,
        attributes: &Map<String, Value>,
    ) -> Result<Resolution, Vec<Diagnostic>> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(vec![invalid(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            )]);
        }
        if record_id.is_empty() || record_id.len() > 128 || record_id.chars().any(char::is_control)
        {
            return Err(vec![invalid(
                "record id: 1-128 characters, no control characters",
            )]);
        }
        let clean = normalise(attributes)?;
        let record_keys = keys(source, &clean);
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| vec![db_error("set workspace", &e)])?;
        let s = self.s().to_owned();
        let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
        let mut tx = self.client.transaction().map_err(|e| fail("begin", &e))?;
        // One writer per workspace at a time: two records resolved together
        // could otherwise each miss the other's keys.
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            &[&format!("identity:{workspace}")],
        )
        .map_err(|e| fail("lock", &e))?;

        let attrs = Value::Object(clean.clone());
        let existing = tx
            .query_opt(
                &format!("SELECT profile_id, attributes FROM {s}.customer_records WHERE workspace = $1 AND source = $2 AND record_id = $3"),
                &[&workspace, &source, &record_id],
            )
            .map_err(|e| fail("read record", &e))?;
        let record_new = existing.is_none();
        let record_changed = existing
            .as_ref()
            .is_none_or(|r| r.get::<_, Value>(1) != attrs);
        let mine: String = existing
            .as_ref()
            .map_or_else(|| first_profile_id(source, record_id), |r| r.get(0));
        tx.execute(
            &format!(
                "INSERT INTO {s}.customer_records (workspace, source, record_id, profile_id, attributes)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (workspace, source, record_id) DO UPDATE
                   SET attributes = EXCLUDED.attributes,
                       updated_at = CASE WHEN {s}.customer_records.attributes IS DISTINCT FROM EXCLUDED.attributes
                                         THEN now() ELSE {s}.customer_records.updated_at END"
            ),
            &[&workspace, &source, &record_id, &mine, &attrs],
        )
        .map_err(|e| fail("write record", &e))?;
        tx.execute(
            &format!("DELETE FROM {s}.identity_keys WHERE workspace = $1 AND source = $2 AND record_id = $3"),
            &[&workspace, &source, &record_id],
        )
        .map_err(|e| fail("clear keys", &e))?;
        for (kind, key_hash) in &record_keys {
            tx.execute(
                &format!("INSERT INTO {s}.identity_keys (workspace, kind, key_hash, source, record_id) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING"),
                &[&workspace, kind, key_hash, &source, &record_id],
            )
            .map_err(|e| fail("write key", &e))?;
        }

        // Which clusters do the keys lead to?
        let mut via: BTreeMap<String, (&'static str, String)> = BTreeMap::new();
        let mut blocked = Vec::new();
        let mut oversized = Vec::new();
        let my_dates = dates(
            &tx.query(
                &format!("SELECT attributes FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2"),
                &[&workspace, &mine],
            )
            .map_err(|e| fail("read cluster", &e))?,
        );
        for (kind, key_hash) in &record_keys {
            let others = tx
                .query(
                    &format!(
                        "SELECT DISTINCT r.profile_id FROM {s}.identity_keys k
                         JOIN {s}.customer_records r
                           ON r.workspace = k.workspace AND r.source = k.source AND r.record_id = k.record_id
                         WHERE k.workspace = $1 AND k.kind = $2 AND k.key_hash = $3
                           AND NOT (k.source = $4 AND k.record_id = $5)"
                    ),
                    &[&workspace, kind, key_hash, &source, &record_id],
                )
                .map_err(|e| fail("find matches", &e))?;
            let sharing: i64 = tx
                .query_one(
                    &format!("SELECT count(*) FROM {s}.identity_keys WHERE workspace = $1 AND kind = $2 AND key_hash = $3"),
                    &[&workspace, kind, key_hash],
                )
                .map_err(|e| fail("count key", &e))?
                .get(0);
            if sharing > MAX_KEY_SHARE {
                tx.execute(
                        &format!(
                            "INSERT INTO {s}.identity_oversized (workspace, kind, key_hash, records) VALUES ($1, $2, $3, $4)
                             ON CONFLICT (workspace, kind, key_hash) DO UPDATE SET records = EXCLUDED.records"
                        ),
                        &[&workspace, kind, key_hash, &sharing],
                    )
                .map_err(|e| fail("note oversized", &e))?;
                oversized.push((*kind).to_owned());
                continue;
            }
            for row in &others {
                let other: String = row.get(0);
                if other == mine || via.contains_key(&other) {
                    continue;
                }
                let their_dates = dates(
                    &tx.query(
                        &format!("SELECT attributes FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2"),
                        &[&workspace, &other],
                    )
                    .map_err(|e| fail("read cluster", &e))?,
                );
                if !my_dates.is_empty()
                    && !their_dates.is_empty()
                    && !my_dates.iter().any(|d| their_dates.contains(d))
                {
                    tx.execute(
                        &format!("INSERT INTO {s}.identity_merges (workspace, action, rule, key_hash, survivor, absorbed) VALUES ($1, 'blocked', $2, $3, $4, $5)"),
                        &[&workspace, &format!("{kind}: birth_date differs"), key_hash, &mine, &other],
                    )
                    .map_err(|e| fail("log refusal", &e))?;
                    blocked.push(format!("{kind}: the birth dates differ"));
                    continue;
                }
                via.insert(other, (*kind, key_hash.clone()));
            }
        }

        // The oldest profile survives.
        let mut group: Vec<String> = via.keys().cloned().collect();
        group.push(mine.clone());
        let survivor: String = tx
            .query_opt(
                &format!("SELECT profile_id FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = ANY($2) ORDER BY created_at, profile_id LIMIT 1"),
                &[&workspace, &group],
            )
            .map_err(|e| fail("pick survivor", &e))?
            .map_or_else(|| mine.clone(), |r| r.get(0));
        let mut merged = Vec::new();
        for absorbed in group.iter().filter(|g| **g != survivor) {
            let members = tx
                .query(
                    &format!("SELECT source, record_id FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2 ORDER BY source, record_id"),
                    &[&workspace, absorbed],
                )
                .map_err(|e| fail("read members", &e))?;
            let members: Vec<Value> = members
                .iter()
                .map(|r| json!([r.get::<_, String>(0), r.get::<_, String>(1)]))
                .collect();
            tx.execute(
                &format!("UPDATE {s}.customer_records SET profile_id = $3 WHERE workspace = $1 AND profile_id = $2"),
                &[&workspace, absorbed, &survivor],
            )
            .map_err(|e| fail("move records", &e))?;
            let had_profile = tx
                .execute(
                    &format!(
                        "DELETE FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = $2"
                    ),
                    &[&workspace, absorbed],
                )
                .map_err(|e| fail("remove absorbed profile", &e))?;
            if had_profile > 0 {
                tx.execute(
                    &format!(
                        "INSERT INTO {s}.profile_aliases (workspace, alias_id, profile_id) VALUES ($1, $2, $3)
                         ON CONFLICT (workspace, alias_id) DO UPDATE SET profile_id = EXCLUDED.profile_id"
                    ),
                    &[&workspace, absorbed, &survivor],
                )
                .map_err(|e| fail("alias", &e))?;
                tx.execute(
                    &format!("UPDATE {s}.profile_aliases SET profile_id = $3 WHERE workspace = $1 AND profile_id = $2"),
                    &[&workspace, absorbed, &survivor],
                )
                .map_err(|e| fail("re-point aliases", &e))?;
            }
            let (rule, key_hash) = via
                .get(absorbed)
                .map_or(("record", None), |(k, h)| (*k, Some(h.clone())));
            tx.execute(
                &format!("INSERT INTO {s}.identity_merges (workspace, action, rule, key_hash, survivor, absorbed, members) VALUES ($1, 'merge', $2, $3, $4, $5, $6)"),
                &[&workspace, &rule, &key_hash, &survivor, absorbed, &Value::Array(members)],
            )
            .map_err(|e| fail("log merge", &e))?;
            if had_profile > 0 {
                merged.push(absorbed.clone());
            }
        }

        // The unified profile: the most recent record's value for each
        // attribute (E21-4 replaces this with per-attribute rules).
        let rows = tx
            .query(
                &format!("SELECT attributes FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2 ORDER BY updated_at, source, record_id"),
                &[&workspace, &survivor],
            )
            .map_err(|e| fail("read cluster", &e))?;
        let mut unified = Map::new();
        for row in &rows {
            let v: Value = row.get(0);
            if let Some(map) = v.as_object() {
                for (name, _, _) in ATTRIBUTES {
                    if let Some(value) = map.get(name) {
                        unified.insert(name.to_owned(), value.clone());
                    }
                }
            }
        }
        tx.execute(
            &format!(
                "INSERT INTO {s}.customer_profiles AS p (workspace, profile_id, attributes) VALUES ($1, $2, $3)
                 ON CONFLICT (workspace, profile_id) DO UPDATE
                   SET attributes = EXCLUDED.attributes, version = p.version + 1, updated_at = now()
                   WHERE p.attributes IS DISTINCT FROM EXCLUDED.attributes"
            ),
            &[&workspace, &survivor, &Value::Object(unified)],
        )
        .map_err(|e| fail("write profile", &e))?;
        tx.commit().map_err(|e| fail("commit", &e))?;
        Ok(Resolution {
            profile_id: survivor,
            record_new,
            record_changed,
            merged,
            blocked,
            oversized,
        })
    }

    /// The profile id an alias was merged into, if it is one.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn resolve_alias(
        &mut self,
        workspace: &str,
        id: &str,
    ) -> Result<Option<String>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid(
                "workspace: use lower-case letters, digits, '-' or '_'",
            ));
        }
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| db_error("set workspace", &e))?;
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!("SELECT profile_id FROM {s}.profile_aliases WHERE workspace = $1 AND alias_id = $2"),
                &[&workspace, &id],
            )
            .map(|r| r.map(|r| r.get(0)))
            .map_err(|e| db_error("resolve alias", &e))
    }

    /// Why a profile is one: its records, the decisions that joined them and
    /// the ids that were merged into it. Key hashes are shortened and no
    /// attribute value is returned.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn identity_of(
        &mut self,
        workspace: &str,
        profile_id: &str,
    ) -> Result<Option<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid(
                "workspace: use lower-case letters, digits, '-' or '_'",
            ));
        }
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| db_error("set workspace", &e))?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("read identity", &e);
        let records = self
            .client
            .query(
                &format!("SELECT source, record_id, updated_at FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2 ORDER BY source, record_id"),
                &[&workspace, &profile_id],
            )
            .map_err(db)?;
        if records.is_empty() {
            return Ok(None);
        }
        let merges = self
            .client
            .query(
                &format!("SELECT at, action, rule, key_hash, survivor, absorbed FROM {s}.identity_merges WHERE workspace = $1 AND survivor = $2 ORDER BY id"),
                &[&workspace, &profile_id],
            )
            .map_err(db)?;
        let aliases = self
            .client
            .query(
                &format!("SELECT alias_id FROM {s}.profile_aliases WHERE workspace = $1 AND profile_id = $2 ORDER BY alias_id"),
                &[&workspace, &profile_id],
            )
            .map_err(db)?;
        Ok(Some(json!({
            "profile_id": profile_id,
            "records": records.iter().map(|r| json!({
                "source": r.get::<_, String>(0), "record_id": r.get::<_, String>(1),
                "updated_at": r.get::<_, chrono::DateTime<chrono::Utc>>(2).to_rfc3339(),
            })).collect::<Vec<_>>(),
            "decisions": merges.iter().map(|r| json!({
                "at": r.get::<_, chrono::DateTime<chrono::Utc>>(0).to_rfc3339(),
                "action": r.get::<_, String>(1), "rule": r.get::<_, String>(2),
                "key": r.get::<_, Option<String>>(3).map(|h| h[..12.min(h.len())].to_owned()),
                "absorbed": r.get::<_, Option<String>>(5),
            })).collect::<Vec<_>>(),
            "aliases": aliases.iter().map(|r| r.get::<_, String>(0)).collect::<Vec<_>>(),
        })))
    }

    /// Counts for the identity overview.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn identity_stats(&mut self, workspace: &str) -> Result<Stats, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid(
                "workspace: use lower-case letters, digits, '-' or '_'",
            ));
        }
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| db_error("set workspace", &e))?;
        let s = self.s().to_owned();
        let row = self
            .client
            .query_one(
                &format!(
                    "SELECT
                       (SELECT count(*) FROM {s}.customer_records WHERE workspace = $1),
                       (SELECT count(DISTINCT profile_id) FROM {s}.customer_records WHERE workspace = $1),
                       (SELECT count(*) FROM (SELECT 1 FROM {s}.customer_records WHERE workspace = $1
                                              GROUP BY profile_id HAVING count(*) > 1) m),
                       (SELECT count(*) FROM {s}.identity_merges WHERE workspace = $1 AND action = 'merge'),
                       (SELECT count(*) FROM {s}.identity_merges WHERE workspace = $1 AND action = 'blocked'),
                       (SELECT count(*) FROM {s}.identity_oversized WHERE workspace = $1)"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("identity stats", &e))?;
        Ok(Stats {
            records: row.get(0),
            profiles: row.get(1),
            clusters_with_many: row.get(2),
            merges: row.get(3),
            blocked: row.get(4),
            oversized_keys: row.get(5),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attrs(pairs: &[(&str, &str)]) -> Map<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), json!(v)))
            .collect()
    }

    #[test]
    fn keys_are_hashes_of_normalised_values_and_scoped_for_external_ids() {
        let a = keys(
            "crm",
            &attrs(&[("email", "Ada@Example.test"), ("phone", "+44 20 7946 0958")]),
        );
        let b = keys(
            "shop",
            &attrs(&[
                ("email", " ada@example.test "),
                ("phone", "02079460958"),
                ("country", "GB"),
            ]),
        );
        assert_eq!(
            a.iter().map(|k| k.0).collect::<Vec<_>>(),
            ["email", "phone"]
        );
        assert_eq!(a, b, "the same person written two ways, same keys");
        assert!(a.iter().all(|(_, h)| h.len() == 64 && !h.contains("ada")));
        let x = keys("crm", &attrs(&[("external_id", "42")]));
        let y = keys("shop", &attrs(&[("external_id", "42")]));
        assert_ne!(x, y, "an external id is only meaningful inside its source");
        assert_eq!(x, keys("crm", &attrs(&[("external_id", " 42 ")])));
    }

    #[test]
    fn placeholders_and_unusable_values_are_not_keys() {
        let none: Vec<(&str, String)> = Vec::new();
        assert_eq!(
            keys(
                "crm",
                &attrs(&[("email", "noreply@shop.test"), ("phone", "12345")])
            ),
            none
        );
        assert_eq!(
            keys("crm", &attrs(&[("first_name", "Ada"), ("city", "London")])),
            none,
            "names never link"
        );
    }

    #[test]
    fn the_first_profile_id_is_stable_and_valid() {
        assert_eq!(first_profile_id("crm", "42"), "crm:42");
        let long = "x".repeat(200);
        let id = first_profile_id("crm", &long);
        assert!(id.len() <= 128 && id.starts_with("h-"));
        assert_eq!(id, first_profile_id("crm", &long));
    }
}
