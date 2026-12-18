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
use crate::customers::{ATTRIBUTES, normalise_in_scope, valid_workspace};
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

/// Recomputes a profile's unified attributes and provenance from the records
/// that belong to it: each attribute follows its survivorship rule (default:
/// the most recent record's value), and the winning record is kept as
/// provenance. The profile is created when it has none yet.
pub(crate) fn rebuild_profile(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    workspace: &str,
    profile: &str,
) -> Result<bool, Vec<Diagnostic>> {
    let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
    let survivor = profile;
    let rule_rows = tx
        .query(
            &format!("SELECT attribute, strategy, sources FROM {s}.survivorship_rules WHERE workspace = $1"),
            &[&workspace],
        )
        .map_err(|e| fail("read rules", &e))?;
    let rules: Vec<(String, String, Vec<String>)> = rule_rows
        .iter()
        .map(|r| {
            let sources: Value = r.get(2);
            (
                r.get::<_, String>(0),
                r.get::<_, String>(1),
                sources
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default(),
            )
        })
        .collect();
    let rows = tx
        .query(
            &format!("SELECT source, record_id, attributes FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2 ORDER BY updated_at DESC, source, record_id"),
            &[&workspace, &survivor],
        )
        .map_err(|e| fail("read cluster", &e))?;
    let records: Vec<(String, String, Value)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    let (unified, provenance) = survive(&records, &rules);
    let changed = tx
        .execute(
        &format!(
            "INSERT INTO {s}.customer_profiles AS p (workspace, profile_id, attributes, provenance) VALUES ($1, $2, $3, $4)
             ON CONFLICT (workspace, profile_id) DO UPDATE
               SET attributes = EXCLUDED.attributes, provenance = EXCLUDED.provenance,
                   version = CASE WHEN p.attributes IS DISTINCT FROM EXCLUDED.attributes THEN p.version + 1 ELSE p.version END,
                   updated_at = CASE WHEN p.attributes IS DISTINCT FROM EXCLUDED.attributes THEN now() ELSE p.updated_at END
               WHERE p.attributes IS DISTINCT FROM EXCLUDED.attributes OR p.provenance IS DISTINCT FROM EXCLUDED.provenance"
        ),
        &[&workspace, &survivor, &Value::Object(unified), &Value::Object(provenance)],
    )
    .map_err(|e| fail("write profile", &e))?;
    Ok(changed > 0)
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
        self.scope(workspace).map_err(|d| vec![d])?;
        let clean = normalise_in_scope(attributes)?;
        let record_keys = keys(source, &clean);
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
                let (lo, hi) = if mine < other {
                    (&mine, &other)
                } else {
                    (&other, &mine)
                };
                let separated = tx
                    .query_opt(
                        &format!("SELECT 1 FROM {s}.identity_separations WHERE workspace = $1 AND a = $2 AND b = $3"),
                        &[&workspace, lo, hi],
                    )
                    .map_err(|e| fail("read separations", &e))?
                    .is_some();
                if separated {
                    blocked.push(format!("{kind}: separated by an operator"));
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
            crate::segments::forget_memberships(&mut tx, &s, workspace, absorbed)
                .map_err(|e| fail("remove absorbed profile from segments", &e))?;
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

        rebuild_profile(&mut tx, &s, workspace, &survivor)?;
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

    /// Replaces the workspace's survivorship rules. `rules` maps an
    /// attribute to `("recent", [])` or `("trusted", [sources in order])`.
    /// Rules apply when a profile is next resolved.
    ///
    /// # Errors
    /// An unknown attribute or strategy, a trusted rule with no sources, a
    /// bad workspace; a database diagnostic.
    pub fn put_survivorship(
        &mut self,
        workspace: &str,
        rules: &[(String, String, Vec<String>)],
    ) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid(
                "workspace: use lower-case letters, digits, '-' or '_'",
            ));
        }
        let mut problems = Vec::new();
        for (attribute, strategy, sources) in rules {
            if !ATTRIBUTES.iter().any(|(n, _, _)| n == attribute) {
                problems.push(format!("'{attribute}' is not a customer attribute"));
            }
            match strategy.as_str() {
                "recent" | "complete" => {}
                "trusted" if sources.is_empty() => {
                    problems.push(format!(
                        "'{attribute}': a trusted rule needs sources, in order"
                    ));
                }
                "trusted" => {
                    if sources.iter().any(|x| !valid_name(x)) {
                        problems.push(format!("'{attribute}': a source name is not valid"));
                    }
                }
                other => problems.push(format!(
                    "'{attribute}': strategy '{other}' is not 'recent', 'trusted' or 'complete'"
                )),
            }
        }
        if let Some(first) = problems.first() {
            return Err(invalid(format!("rules: {first}")).with_code("PLAT-ID-001"));
        }
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("write rules", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        tx.execute(
            "SELECT set_config('cdp.workspace', $1, true)",
            &[&workspace],
        )
        .map_err(db)?;
        tx.execute(
            &format!("DELETE FROM {s}.survivorship_rules WHERE workspace = $1"),
            &[&workspace],
        )
        .map_err(db)?;
        for (attribute, strategy, sources) in rules {
            tx.execute(
                &format!("INSERT INTO {s}.survivorship_rules (workspace, attribute, strategy, sources) VALUES ($1, $2, $3, $4)"),
                &[&workspace, attribute, strategy, &json!(sources)],
            )
            .map_err(db)?;
        }
        tx.commit().map_err(db)
    }

    /// Rebuilds every profile that has source records from them by the current rules, so a
    /// changed rule reaches profiles that were resolved earlier (E21-4). It goes in batches of
    /// 500, each in its own transaction under the workspace's identity lock, so resolution
    /// carries on between batches. Profiles written directly (with no records) are left alone.
    /// Returns `(profiles looked at, profiles that changed)`.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn apply_survivorship(&mut self, workspace: &str) -> Result<(u64, u64), Vec<Diagnostic>> {
        if !valid_workspace(workspace) {
            return Err(vec![invalid(
                "workspace: use lower-case letters, digits, '-' or '_'",
            )]);
        }
        self.scope(workspace).map_err(|d| vec![d])?;
        let s = self.s().to_owned();
        let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
        let (mut seen, mut changed) = (0_u64, 0_u64);
        let mut after = String::new();
        loop {
            let mut tx = self.client.transaction().map_err(|e| fail("begin", &e))?;
            tx.execute(
                "SELECT set_config('cdp.workspace', $1, true)",
                &[&workspace],
            )
            .map_err(|e| fail("scope", &e))?;
            tx.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1))",
                &[&format!("identity:{workspace}")],
            )
            .map_err(|e| fail("lock", &e))?;
            let batch: Vec<String> = tx
                .query(
                    &format!(
                        "SELECT DISTINCT profile_id FROM {s}.customer_records
                         WHERE workspace = $1 AND profile_id > $2 ORDER BY profile_id LIMIT 500"
                    ),
                    &[&workspace, &after],
                )
                .map_err(|e| fail("list profiles", &e))?
                .iter()
                .map(|r| r.get(0))
                .collect();
            for id in &batch {
                if rebuild_profile(&mut tx, &s, workspace, id)? {
                    changed += 1;
                }
            }
            tx.commit().map_err(|e| fail("commit", &e))?;
            seen += batch.len() as u64;
            match batch.last() {
                Some(last) if batch.len() == 500 => last.clone_into(&mut after),
                _ => break,
            }
        }
        Ok((seen, changed))
    }

    /// The workspace's survivorship rules, as `{attribute: {strategy, sources}}`.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn survivorship(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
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
        let rows = self
            .client
            .query(
                &format!("SELECT attribute, strategy, sources FROM {s}.survivorship_rules WHERE workspace = $1 ORDER BY attribute"),
                &[&workspace],
            )
            .map_err(|e| db_error("read rules", &e))?;
        let mut out = Map::new();
        for r in &rows {
            out.insert(
                r.get::<_, String>(0),
                json!({"strategy": r.get::<_, String>(1), "sources": r.get::<_, Value>(2)}),
            );
        }
        Ok(Value::Object(out))
    }

    /// Where each attribute of a profile came from: `{attribute: {source, record_id, rule}}`.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn provenance(&mut self, workspace: &str, profile_id: &str) -> Result<Value, Diagnostic> {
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
            .query_opt(
                &format!("SELECT provenance FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = $2"),
                &[&workspace, &profile_id],
            )
            .map_err(|e| db_error("read provenance", &e))?;
        Ok(row.map_or_else(|| json!({}), |r| r.get(0)))
    }

    /// One customer as the 360 view needs it: every attribute of the model
    /// with its masked value, classification and where it came from.
    ///
    /// An attribute a source supplied names the source, the record and the
    /// survivorship rule that chose it; one written straight to the profile
    /// says so (`origin: "direct"`); one nobody supplied has no value.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn customer_aggregate(
        &mut self,
        workspace: &str,
        id: &str,
    ) -> Result<Option<Value>, Diagnostic> {
        let Some(profile) = self.profile(workspace, id)? else {
            return Ok(None);
        };
        let provenance = self.provenance(workspace, &profile.id)?;
        let runs = self.record_runs(workspace, &profile.id)?;
        let masked = profile.masked();
        let attributes: Vec<Value> = ATTRIBUTES
            .iter()
            .map(|(name, kind, class)| {
                let has = profile.attributes.contains_key(*name);
                let origin = match provenance.get(*name) {
                    Some(p) => json!({
                        "origin": "source", "source": p["source"], "record_id": p["record_id"], "rule": p["rule"],
                        "job_id": runs.get(&(p["source"].as_str().unwrap_or("").to_owned(), p["record_id"].as_str().unwrap_or("").to_owned())),
                    }),
                    None if has => json!({"origin": "direct"}),
                    None => Value::Null,
                };
                json!({
                    "name": name,
                    "type": format!("{kind:?}").to_lowercase(),
                    "classification": if *class == crate::customers::Class::Pii { "pii" } else { "open" },
                    "value": masked.get(*name).cloned().unwrap_or(Value::Null),
                    "provenance": origin,
                })
            })
            .collect();
        Ok(Some(json!({
            "id": profile.id,
            "version": profile.version,
            "updated_at": profile.updated_at.to_rfc3339(),
            "attributes": attributes,
        })))
    }

    /// What changed on a profile and when, newest first: an open attribute with its old and new
    /// value, a personal one only as changed (E24-1). Follows merged ids, so the history of a
    /// profile that was absorbed stays with the one that absorbed it.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn profile_changes(
        &mut self,
        workspace: &str,
        id: &str,
        limit: i64,
    ) -> Result<Option<Vec<Value>>, Diagnostic> {
        let Some(profile) = self.profile(workspace, id)? else {
            return Ok(None);
        };
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT id, profile_id, version, at, changes FROM {s}.profile_changes
                     WHERE workspace = $1
                       AND (profile_id = $2 OR profile_id IN (SELECT alias_id FROM {s}.profile_aliases WHERE workspace = $1 AND profile_id = $2))
                     ORDER BY at DESC, id DESC LIMIT $3"
                ),
                &[&workspace, &profile.id, &limit.clamp(1, 200)],
            )
            .map_err(|e| db_error("read profile changes", &e))?;
        Ok(Some(
            rows.iter()
                .map(|r| {
                    let at: chrono::DateTime<chrono::Utc> = r.get(3);
                    json!({
                        "profile_id": r.get::<_, String>(1),
                        "version": r.get::<_, i32>(2),
                        "at": at.to_rfc3339(),
                        "changes": r.get::<_, Value>(4),
                    })
                })
                .collect(),
        ))
    }

    /// The run that last loaded each of a profile's source records, where one is known.
    fn record_runs(
        &mut self,
        workspace: &str,
        profile_id: &str,
    ) -> Result<std::collections::HashMap<(String, String), i64>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT source, record_id, job_id FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2 AND job_id IS NOT NULL"),
                &[&workspace, &profile_id],
            )
            .map_err(|e| db_error("read record runs", &e))?;
        Ok(rows
            .iter()
            .map(|r| ((r.get(0), r.get(1)), r.get(2)))
            .collect())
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
                &format!("SELECT at, action, rule, key_hash, survivor, absorbed, id FROM {s}.identity_merges WHERE workspace = $1 AND survivor = $2 ORDER BY id"),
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
        let provenance = self.provenance(workspace, profile_id)?;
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
                "id": r.get::<_, i64>(6),
            })).collect::<Vec<_>>(),
            "aliases": aliases.iter().map(|r| r.get::<_, String>(0)).collect::<Vec<_>>(),
            "provenance": provenance,
        })))
    }

    /// The identity graph of one customer: the profile, the source records
    /// behind it and the profiles merged into it, with an edge and a plain
    /// explanation for each link.
    ///
    /// Every link comes from an exact key match (ADR-0014), so its confidence
    /// is 1.0; a probabilistic rule (E21-5) would lower it. A merge shows the
    /// rule and a short fingerprint of the key, never the key itself. Merges
    /// refused for conflicting birth dates are listed apart.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    #[allow(clippy::too_many_lines)] // one graph, built hop by hop
    pub fn identity_graph(
        &mut self,
        workspace: &str,
        id: &str,
        hops: u32,
    ) -> Result<Option<Value>, Diagnostic> {
        let Some(profile) = self.profile(workspace, id)? else {
            return Ok(None);
        };
        let Some(identity) = self.identity_of(workspace, &profile.id)? else {
            return Ok(None);
        };
        let me = format!("profile:{}", profile.id);
        let mut nodes = vec![json!({"id": me, "type": "profile", "label": profile.id})];
        let mut edges = Vec::new();
        for r in identity["records"].as_array().into_iter().flatten() {
            let node = format!(
                "record:{}/{}",
                r["source"].as_str().unwrap_or(""),
                r["record_id"].as_str().unwrap_or("")
            );
            nodes.push(json!({"id": node, "type": "record", "source": r["source"], "record_id": r["record_id"], "updated_at": r["updated_at"]}));
            edges.push(json!({
                "from": node, "to": me, "rule": "record", "confidence": 1.0,
                "explanation": format!("a record from {} is part of this profile", r["source"].as_str().unwrap_or("a source")),
            }));
        }
        let mut refused = Vec::new();
        let mut frontier: Vec<String> = Vec::new();
        // A merge that was undone is no longer part of the graph; the log keeps both lines.
        let undone: std::collections::BTreeSet<String> = identity["decisions"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|d| d["action"] == "unmerge")
            .filter_map(|d| d["rule"].as_str().map(str::to_owned))
            .collect();
        for d in identity["decisions"].as_array().into_iter().flatten() {
            let rule = d["rule"].as_str().unwrap_or("");
            match d["action"].as_str() {
                Some("merge") => {
                    if d["id"]
                        .as_i64()
                        .is_some_and(|id| undone.contains(&format!("merge:{id}")))
                    {
                        continue;
                    }
                    if let Some(old) = d["absorbed"].as_str() {
                        let node = format!("alias:{old}");
                        if !nodes.iter().any(|n| n["id"] == node) {
                            nodes.push(json!({"id": node, "type": "merged_profile", "label": old}));
                        }
                        frontier.push(old.to_owned());
                        let mut edge = self.merge_edge(workspace, &node, &me, old, d);
                        edge["hop"] = json!(1);
                        edges.push(edge);
                    }
                }
                Some("blocked") => {
                    refused.push(json!({"at": d["at"], "reason": rule, "other": d["absorbed"]}))
                }
                _ => {}
            }
        }
        // Further hops: merges that happened into the profiles that were merged in.
        let s = self.s().to_owned();
        for hop in 2..=hops.min(MAX_HOPS) {
            if frontier.is_empty() || nodes.len() >= MAX_GRAPH_NODES {
                break;
            }
            let rows = self
                .client
                .query(
                    &format!("SELECT at, action, rule, key_hash, survivor, absorbed, id FROM {s}.identity_merges m WHERE workspace = $1 AND action = 'merge' AND survivor = ANY($2) AND NOT EXISTS (SELECT 1 FROM {s}.identity_merges u WHERE u.workspace = m.workspace AND u.action = 'unmerge' AND u.rule = 'merge:' || m.id) ORDER BY id"),
                    &[&workspace, &frontier],
                )
                .map_err(|e| db_error("read earlier merges", &e))?;
            frontier = Vec::new();
            for r in &rows {
                let (survivor, old): (String, Option<String>) = (r.get(4), r.get(5));
                let Some(old) = old else { continue };
                let node = format!("alias:{old}");
                let to = format!("alias:{survivor}");
                if nodes.iter().any(|n| n["id"] == node) || nodes.len() >= MAX_GRAPH_NODES {
                    continue;
                }
                nodes.push(json!({"id": node, "type": "merged_profile", "label": old}));
                let at: chrono::DateTime<chrono::Utc> = r.get(0);
                let decision = json!({
                    "at": at.to_rfc3339(), "rule": r.get::<_, String>(2),
                    "key": r.get::<_, Option<String>>(3), "id": r.get::<_, i64>(6),
                });
                let mut edge = self.merge_edge(workspace, &node, &to, &old, &decision);
                edge["hop"] = json!(hop);
                edges.push(edge);
                frontier.push(old);
            }
        }
        Ok(Some(
            json!({"profile_id": profile.id, "nodes": nodes, "edges": edges, "refused_merges": refused}),
        ))
    }

    /// One merge as a graph edge. A scored merge carries the match score it was made at as its
    /// confidence (a person's approval of a queued pair, or an automatic merge); an exact-key
    /// merge is certain.
    fn merge_edge(&mut self, workspace: &str, from: &str, to: &str, old: &str, d: &Value) -> Value {
        let rule = d["rule"].as_str().unwrap_or("");
        let s = self.s().to_owned();
        let score: Option<f64> = if let Some(n) = rule.strip_prefix("score:") {
            n.parse().ok()
        } else if rule == "review" {
            d["id"].as_i64().and_then(|merge_id| {
                self.client
                    .query_opt(
                        &format!("SELECT score FROM {s}.match_candidates WHERE workspace = $1 AND merge_id = $2"),
                        &[&workspace, &merge_id],
                    )
                    .ok()
                    .flatten()
                    .map(|r| r.get(0))
            })
        } else {
            None
        };
        let explanation = match (rule, score) {
            ("record", _) => format!("{old} was merged in because one record linked both"),
            (_, Some(score)) => format!(
                "{old} was merged in as a look-alike (match score {score:.2}){}",
                if rule == "review" {
                    ", approved by a person"
                } else {
                    ", without review"
                }
            ),
            _ => format!("{old} was merged in because both had the same {rule}"),
        };
        json!({
            "from": from, "to": to, "rule": rule,
            "confidence": score.map_or(1.0, |s| (s * 1000.0).round() / 1000.0),
            "at": d["at"], "key_fingerprint": d["key"], "merge_id": d["id"],
            "explanation": explanation,
        })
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

/// The most hops the identity graph follows from the surviving profile.
const MAX_HOPS: u32 = 4;
/// The most nodes the graph returns.
const MAX_GRAPH_NODES: usize = 200;

/// How many attributes a record fills.
fn filled(rec: &(String, String, Value)) -> usize {
    rec.2
        .as_object()
        .map_or(0, |m| m.values().filter(|v| !v.is_null()).count())
}

/// Chooses each attribute's value from a cluster's records, newest first.
/// A `trusted` rule takes the value from the first listed source that has
/// one, falling back to the newest record; a `complete` rule takes it from
/// the record with the most attributes filled; the default is the newest.
fn survive(
    records: &[(String, String, Value)],
    rules: &[(String, String, Vec<String>)],
) -> (Map<String, Value>, Map<String, Value>) {
    let mut unified = Map::new();
    let mut provenance = Map::new();
    for (name, _, _) in ATTRIBUTES {
        let value_of = |rec: &(String, String, Value)| -> Option<Value> {
            rec.2
                .as_object()
                .and_then(|m| m.get(name))
                .filter(|v| !v.is_null())
                .cloned()
        };
        let rule = rules.iter().find(|(a, _, _)| a == name);
        let mut chosen = None;
        if let Some((_, strategy, _)) = rule
            && strategy == "complete"
        {
            // The record that fills the most attributes wins; the newest of equals (the records
            // arrive newest first, and `max_by_key` keeps the last of equals, so go in reverse).
            chosen = records
                .iter()
                .rev()
                .filter(|rec| value_of(rec).is_some())
                .max_by_key(|rec| filled(rec))
                .and_then(|rec| value_of(rec).map(|v| (rec, v, "complete")));
        }
        if let Some((_, strategy, sources)) = rule
            && strategy == "trusted"
            && chosen.is_none()
        {
            'sources: for wanted in sources {
                for rec in records.iter().filter(|r| &r.0 == wanted) {
                    if let Some(v) = value_of(rec) {
                        chosen = Some((rec, v, "trusted"));
                        break 'sources;
                    }
                }
            }
        }
        if chosen.is_none() {
            chosen = records
                .iter()
                .find_map(|rec| value_of(rec).map(|v| (rec, v, "recent")));
        }
        if let Some((rec, value, how)) = chosen {
            unified.insert((*name).to_owned(), value);
            provenance.insert(
                (*name).to_owned(),
                json!({"source": rec.0, "record_id": rec.1, "rule": how}),
            );
        }
    }
    (unified, provenance)
}

impl Control {
    /// Undoes one logged merge (E21-7): the records the absorbed profile
    /// held at the time go back to it under its old id, both profiles are
    /// rebuilt from their records, and the pair is never merged by matching
    /// again. The decision log gets an `unmerge` line naming the merge.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for a merge that does not exist; `PLAT-ID-001` when it
    /// was already undone, when the reason is shorter than 8 characters, or
    /// when its records no longer sit in one profile.
    #[allow(clippy::too_many_lines)] // one transaction, read top to bottom
    pub fn unmerge(
        &mut self,
        workspace: &str,
        merge_id: i64,
        actor: &str,
        reason: &str,
    ) -> Result<Value, Vec<Diagnostic>> {
        let s = self.begin_identity_change(workspace, reason)?;
        let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
        let mut tx = self.client.transaction().map_err(|e| fail("begin", &e))?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            &[&format!("identity:{workspace}")],
        )
        .map_err(|e| fail("lock", &e))?;
        let out = unmerge_in(&mut tx, &s, workspace, merge_id, actor, reason)?;
        tx.commit().map_err(|e| fail("commit", &e))?;
        Ok(out)
    }
}

impl Control {
    /// Checks a request to change identities and scopes the connection to the workspace.
    fn begin_identity_change(
        &mut self,
        workspace: &str,
        reason: &str,
    ) -> Result<String, Vec<Diagnostic>> {
        if !valid_workspace(workspace) {
            return Err(vec![invalid(
                "workspace: lower-case letters, digits, '-' or '_'",
            )]);
        }
        if reason.trim().chars().count() < 8 {
            return Err(vec![invalid("reason: at least 8 characters")]);
        }
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| vec![db_error("set workspace", &e)])?;
        Ok(self.s().to_owned())
    }
}

/// One merge undone inside the caller's transaction (which holds the identity lock).
#[allow(clippy::too_many_lines)] // one transaction, read top to bottom
fn unmerge_in(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    workspace: &str,
    merge_id: i64,
    actor: &str,
    reason: &str,
) -> Result<Value, Vec<Diagnostic>> {
    let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
    let merge = tx
            .query_opt(
                &format!("SELECT action, absorbed, members FROM {s}.identity_merges WHERE workspace = $1 AND id = $2"),
                &[&workspace, &merge_id],
            )
            .map_err(|e| fail("read merge", &e))?
            .filter(|r| r.get::<_, String>(0) == "merge" && r.get::<_, Option<String>>(1).is_some())
            .ok_or_else(|| {
                vec![Diagnostic::invalid("identity", format!("no merge {merge_id}")).with_code("PLAT-CTL-003")]
            })?;
    let absorbed: String = merge.get::<_, Option<String>>(1).unwrap_or_default();
    let members: Value = merge.get(2);
    let done = tx
            .query_opt(
                &format!("SELECT 1 FROM {s}.identity_merges WHERE workspace = $1 AND action = 'unmerge' AND rule = $2"),
                &[&workspace, &format!("merge:{merge_id}")],
            )
            .map_err(|e| fail("read log", &e))?;
    if done.is_some() {
        return Err(vec![invalid(format!(
            "merge {merge_id} was already undone"
        ))]);
    }
    let mut found: Vec<(String, String)> = Vec::new();
    let mut now_in = std::collections::BTreeSet::new();
    for m in members.as_array().into_iter().flatten() {
        let (Some(source), Some(record)) = (m[0].as_str(), m[1].as_str()) else {
            continue;
        };
        if let Some(r) = tx
                .query_opt(
                    &format!("SELECT profile_id FROM {s}.customer_records WHERE workspace = $1 AND source = $2 AND record_id = $3"),
                    &[&workspace, &source, &record],
                )
                .map_err(|e| fail("read record", &e))?
            {
                now_in.insert(r.get::<_, String>(0));
                found.push((source.to_owned(), record.to_owned()));
            }
    }
    if found.is_empty() {
        return Err(vec![invalid("the records of this merge no longer exist")]);
    }
    if now_in.len() != 1 {
        return Err(vec![invalid(
            "the records of this merge now sit in different profiles; undo the later merges first",
        )]);
    }
    let other = now_in.into_iter().next().unwrap_or_default();
    if other == absorbed {
        return Err(vec![invalid(format!(
            "merge {merge_id} was already undone"
        ))]);
    }
    for (source, record) in &found {
        tx.execute(
                &format!("UPDATE {s}.customer_records SET profile_id = $4 WHERE workspace = $1 AND source = $2 AND record_id = $3"),
                &[&workspace, source, record, &absorbed],
            )
            .map_err(|e| fail("move record", &e))?;
    }
    tx.execute(
        &format!("DELETE FROM {s}.profile_aliases WHERE workspace = $1 AND alias_id = $2"),
        &[&workspace, &absorbed],
    )
    .map_err(|e| fail("remove alias", &e))?;
    // Aliases the absorbed profile held before this merge were re-pointed to
    // the survivor; the earlier merges that made them say which ones, so they
    // go back (unless that earlier merge was itself undone).
    tx.execute(
        &format!(
            "UPDATE {s}.profile_aliases a SET profile_id = $3
                  WHERE a.workspace = $1 AND a.profile_id = $4
                    AND a.alias_id IN (
                      SELECT m.absorbed FROM {s}.identity_merges m
                       WHERE m.workspace = $1 AND m.action = 'merge' AND m.id < $2
                         AND m.survivor = $3 AND m.absorbed IS NOT NULL
                         AND NOT EXISTS (SELECT 1 FROM {s}.identity_merges u
                                          WHERE u.workspace = $1 AND u.action = 'unmerge'
                                            AND u.rule = 'merge:' || m.id::text))"
        ),
        &[&workspace, &merge_id, &absorbed, &other],
    )
    .map_err(|e| fail("split aliases", &e))?;
    let (lo, hi) = if absorbed < other {
        (&absorbed, &other)
    } else {
        (&other, &absorbed)
    };
    tx.execute(
            &format!("INSERT INTO {s}.identity_separations (workspace, a, b, actor, reason) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING"),
            &[&workspace, lo, hi, &actor, &reason.trim()],
        )
        .map_err(|e| fail("separate", &e))?;
    rebuild_profile(tx, s, workspace, &absorbed)?;
    rebuild_profile(tx, s, workspace, &other)?;
    let moved: Vec<Value> = found.iter().map(|(a, b)| json!([a, b])).collect();
    tx.execute(
            &format!("INSERT INTO {s}.identity_merges (workspace, action, rule, survivor, absorbed, members) VALUES ($1, 'unmerge', $2, $3, $4, $5)"),
            &[&workspace, &format!("merge:{merge_id}"), &other, &absorbed, &Value::Array(moved)],
        )
        .map_err(|e| fail("log unmerge", &e))?;
    Ok(json!({"merge": merge_id, "restored": absorbed, "from": other, "records": found.len()}))
}

impl Control {
    /// Undoes every merge that formed a profile, newest first, in one transaction (E21-7): the
    /// profiles that were merged into it, and the ones merged into those, all come back with
    /// their own records and values, each pair is kept apart for good, and the decision log
    /// names every merge undone. All or nothing: if one merge cannot be undone, none is.
    ///
    /// # Errors
    /// `PLAT-ID-001` for a bad workspace or a reason under 8 characters, a profile with no merge
    /// left to undo, or a merge whose records no longer sit together.
    pub fn unmerge_history(
        &mut self,
        workspace: &str,
        profile: &str,
        actor: &str,
        reason: &str,
    ) -> Result<Value, Vec<Diagnostic>> {
        let s = self.begin_identity_change(workspace, reason)?;
        let fail = |what: &str, e: &postgres::Error| vec![db_error(what, e)];
        let mut tx = self.client.transaction().map_err(|e| fail("begin", &e))?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            &[&format!("identity:{workspace}")],
        )
        .map_err(|e| fail("lock", &e))?;
        // A profile that was absorbed is read through its alias.
        let root = tx
            .query_opt(
                &format!("SELECT profile_id FROM {s}.profile_aliases WHERE workspace = $1 AND alias_id = $2"),
                &[&workspace, &profile],
            )
            .map_err(|e| fail("resolve alias", &e))?
            .map_or_else(|| profile.to_owned(), |r| r.get::<_, String>(0));
        let rows = tx
            .query(
                &format!("SELECT id, action, rule, survivor, absorbed FROM {s}.identity_merges WHERE workspace = $1 AND action IN ('merge', 'unmerge') ORDER BY id"),
                &[&workspace],
            )
            .map_err(|e| fail("read log", &e))?;
        let undone: std::collections::BTreeSet<String> = rows
            .iter()
            .filter(|r| r.get::<_, String>(1) == "unmerge")
            .map(|r| r.get::<_, String>(2))
            .collect();
        // Every merge still in force whose survivor is this profile, or a profile it absorbed.
        let active: Vec<(i64, String, String)> = rows
            .iter()
            .filter(|r| {
                r.get::<_, String>(1) == "merge"
                    && !undone.contains(&format!("merge:{}", r.get::<_, i64>(0)))
            })
            .filter_map(|r| {
                Some((
                    r.get::<_, i64>(0),
                    r.get::<_, String>(3),
                    r.get::<_, Option<String>>(4)?,
                ))
            })
            .collect();
        let mut tree = std::collections::BTreeSet::from([root.clone()]);
        let mut chosen: std::collections::BTreeSet<i64> = std::collections::BTreeSet::new();
        loop {
            let before = chosen.len();
            for (id, survivor, absorbed) in &active {
                if tree.contains(survivor) {
                    chosen.insert(*id);
                    tree.insert(absorbed.clone());
                }
            }
            if chosen.len() == before {
                break;
            }
        }
        if chosen.is_empty() {
            return Err(vec![invalid("this profile has no merge left to undo")]);
        }
        let mut merges = Vec::new();
        let mut restored = Vec::new();
        let mut records = 0;
        for id in chosen.iter().rev() {
            let out = unmerge_in(&mut tx, &s, workspace, *id, actor, reason)?;
            records += out["records"].as_u64().unwrap_or(0);
            restored.push(out["restored"].clone());
            merges.push(*id);
        }
        tx.commit().map_err(|e| fail("commit", &e))?;
        Ok(json!({"profile": root, "undone": merges, "restored": restored, "records": records}))
    }

    /// Replays the decision log from the beginning and compares where it puts every record it
    /// names with where the record is now (E21-7). The log is append-only and each merge and
    /// unmerge line names the records it moved, so the two agree unless something changed a
    /// record's profile without a log line. Read-only; it names profiles, never values.
    ///
    /// # Errors
    /// `PLAT-ID-001` for a bad workspace; a database diagnostic.
    pub fn replay_identity(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let log = self
            .client
            .query(
                &format!("SELECT action, survivor, absorbed, members FROM {s}.identity_merges WHERE workspace = $1 AND action IN ('merge', 'unmerge') ORDER BY id"),
                &[&workspace],
            )
            .map_err(db("read log"))?;
        // Where the log leaves each record it names.
        let mut holder: std::collections::BTreeMap<(String, String), String> =
            std::collections::BTreeMap::new();
        let (mut merges, mut unmerges) = (0_u64, 0_u64);
        for line in &log {
            let action: String = line.get(0);
            let (survivor, absorbed): (String, Option<String>) = (line.get(1), line.get(2));
            let target = if action == "merge" {
                merges += 1;
                survivor
            } else {
                unmerges += 1;
                absorbed.unwrap_or_default()
            };
            let members: Value = line.get(3);
            for m in members.as_array().into_iter().flatten() {
                if let (Some(source), Some(record)) = (m[0].as_str(), m[1].as_str()) {
                    holder.insert((source.to_owned(), record.to_owned()), target.clone());
                }
            }
        }
        let now: std::collections::BTreeMap<(String, String), String> = self
            .client
            .query(
                &format!("SELECT source, record_id, profile_id FROM {s}.customer_records WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(db("read records"))?
            .iter()
            .map(|r| ((r.get(0), r.get(1)), r.get(2)))
            .collect();
        let mut differences = Vec::new();
        let mut differing = 0_u64;
        let mut erased = 0_u64;
        for (key, expected) in &holder {
            match now.get(key) {
                Some(actual) if actual == expected => {}
                Some(actual) => {
                    differing += 1;
                    if differences.len() < 20 {
                        differences.push(json!({"source": key.0, "expected_profile": expected, "actual_profile": actual}));
                    }
                }
                None => erased += 1,
            }
        }
        let checked = u64::try_from(holder.len()).unwrap_or(u64::MAX);
        Ok(json!({
            "merges": merges, "unmerges": unmerges,
            "records_checked": checked,
            "records_no_longer_held": erased,
            "differences": differing,
            "first_differences": differences,
            "consistent": differing == 0,
            "note": "records erased since are not compared",
        }))
    }
}

impl Control {
    /// Whether this workspace resolves rows into identity clusters when a source is promoted.
    /// Off until someone turns it on.
    ///
    /// # Errors
    /// A bad workspace name; a database diagnostic.
    pub fn resolve_on_promote(&mut self, workspace: &str) -> Result<bool, Diagnostic> {
        if !crate::customers::valid_workspace(workspace) {
            return Err(
                Diagnostic::invalid("workspace", "lower-case letters, digits, '-' or '_'")
                    .with_code("PLAT-ID-001"),
            );
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!(
                    "SELECT resolve_on_promote FROM {s}.identity_settings WHERE workspace = $1"
                ),
                &[&workspace],
            )
            .map(|r| r.is_some_and(|r| r.get(0)))
            .map_err(|e| crate::db_error("read identity settings", &e))
    }

    /// Turns resolution on promotion on or off for the workspace.
    ///
    /// # Errors
    /// A bad workspace name; a database diagnostic.
    pub fn set_resolve_on_promote(
        &mut self,
        workspace: &str,
        actor: &str,
        on: bool,
    ) -> Result<(), Diagnostic> {
        self.resolve_on_promote(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.identity_settings (workspace, resolve_on_promote, updated_by)
                     VALUES ($1, $2, $3)
                     ON CONFLICT (workspace) DO UPDATE
                       SET resolve_on_promote = EXCLUDED.resolve_on_promote,
                           updated_by = EXCLUDED.updated_by, updated_at = now()"
                ),
                &[&workspace, &on, &actor],
            )
            .map(|_| ())
            .map_err(|e| crate::db_error("save identity settings", &e))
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
    fn survivorship_picks_by_rule_and_falls_back_to_the_newest() {
        let rec = |s: &str, id: &str, v: Value| (s.to_owned(), id.to_owned(), v);
        // Newest first, as the query returns them.
        let records = vec![
            rec("shop", "9", json!({"city": "Leeds", "first_name": null})),
            rec("crm", "1", json!({"city": "London", "first_name": "Ada"})),
        ];
        let (u, p) = survive(&records, &[]);
        assert_eq!(u["city"], "Leeds");
        assert_eq!(u["first_name"], "Ada", "a null never wins");
        assert_eq!(p["first_name"]["source"], "crm");
        let trusted = vec![(
            "city".to_owned(),
            "trusted".to_owned(),
            vec!["crm".to_owned()],
        )];
        let (u, p) = survive(&records, &trusted);
        assert_eq!(
            (u["city"].as_str(), p["city"]["rule"].as_str()),
            (Some("London"), Some("trusted"))
        );
        let ghost = vec![(
            "city".to_owned(),
            "trusted".to_owned(),
            vec!["ghost".to_owned()],
        )];
        let (u, p) = survive(&records, &ghost);
        assert_eq!(
            (u["city"].as_str(), p["city"]["rule"].as_str()),
            (Some("Leeds"), Some("recent"))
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
