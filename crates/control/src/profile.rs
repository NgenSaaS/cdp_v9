//! Profiling (E22-7): for each customer attribute of a workspace, how many
//! profiles have a value, how many different values there are, the most
//! common values, and the shape of numbers and dates.
//!
//! Memory is bounded by a sample, not by the table: at most `sample` profiles
//! are copied (with `TABLESAMPLE` once the table is larger than that) into a
//! temporary table and every figure is computed from it by the database.
//! A figure about a sample says so: `sampled` is true and the counts are the
//! sample's. Personal attributes get counts only; their values are never
//! listed.

use crate::customers::{ATTRIBUTES, Class, valid_workspace};
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};

pub const DEFAULT_SAMPLE: i64 = 100_000;
pub const MAX_SAMPLE: i64 = 1_000_000;
const TOP: i64 = 5;
const BUCKETS: i32 = 10;

impl Control {
    /// Profiles the workspace's customer attributes from a sample of at most
    /// `sample` profiles.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace or sample size.
    #[allow(clippy::too_many_lines, clippy::cast_precision_loss)] // one pass per attribute
    pub fn profile_attributes(
        &mut self,
        workspace: &str,
        sample: i64,
    ) -> Result<Value, Diagnostic> {
        let bad = |m: &str| Diagnostic::invalid("profile", m).with_code("PLAT-QRY-001");
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !(1..=MAX_SAMPLE).contains(&sample) {
            return Err(bad(&format!("sample: 1 to {MAX_SAMPLE}")));
        }
        let custom = self.custom_attributes(workspace)?;
        let mut attributes: Vec<(String, String, bool)> = ATTRIBUTES
            .iter()
            .map(|(n, k, c)| {
                (
                    (*n).to_owned(),
                    format!("{k:?}").to_lowercase(),
                    *c == Class::Pii,
                )
            })
            .collect();
        attributes.extend(custom.iter().filter_map(|a| {
            Some((
                a["name"].as_str()?.to_owned(),
                a["type"].as_str()?.to_owned(),
                a["classification"] == "pii",
            ))
        }));
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("profile", &e);
        // The planner's estimate of the whole table is enough to pick a rate.
        let estimate: f64 = self
            .client
            .query_one(
                "SELECT GREATEST(c.reltuples, 0)::float8 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = 'customer_profiles'",
                &[&s],
            )
            .map_err(db)?
            .get(0);
        let cap = sample as f64;
        let percent = if estimate > cap * 2.0 {
            (cap * 2.0 / estimate * 100.0).clamp(0.0001, 100.0)
        } else {
            100.0
        };
        let sampling = if percent < 100.0 {
            format!("TABLESAMPLE SYSTEM ({percent})")
        } else {
            String::new()
        };
        // The scope is session-wide, so the sample sees only this workspace.
        self.client
            .batch_execute("DROP TABLE IF EXISTS pg_temp.cdp_profile_sample")
            .map_err(db)?;
        self.client
            .execute(
                &format!(
                    "CREATE TEMP TABLE cdp_profile_sample AS SELECT attributes FROM {s}.customer_profiles {sampling} \
                     WHERE workspace = $1 LIMIT {sample}"
                ),
                &[&workspace],
            )
            .map_err(db)?;
        let taken: i64 = self
            .client
            .query_one("SELECT count(*) FROM pg_temp.cdp_profile_sample", &[])
            .map_err(db)?
            .get(0);
        let sampled = percent < 100.0 || taken >= sample;
        let mut out = Vec::new();
        for (name, kind, pii) in &attributes {
            let row = self
                .client
                .query_one(
                    "SELECT count(attributes ->> $1), count(DISTINCT attributes ->> $1) FROM pg_temp.cdp_profile_sample",
                    &[name],
                )
                .map_err(db)?;
            let (non_null, distinct): (i64, i64) = (row.get(0), row.get(1));
            let mut entry = json!({
                "name": name, "type": kind, "classification": if *pii { "pii" } else { "open" },
                "non_null": non_null, "null_rate": if taken > 0 { (taken - non_null) as f64 / taken as f64 } else { 0.0 },
                "distinct_in_sample": distinct,
            });
            if !pii && non_null > 0 {
                let top = self
                    .client
                    .query(
                        &format!(
                            "SELECT left(attributes ->> $1, 64), count(*) FROM pg_temp.cdp_profile_sample \
                             WHERE attributes ->> $1 IS NOT NULL GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT {TOP}"
                        ),
                        &[name],
                    )
                    .map_err(db)?;
                entry["top_values"] = top
                    .iter()
                    .map(|r| json!({"value": r.get::<_, String>(0), "count": r.get::<_, i64>(1)}))
                    .collect();
            }
            if kind == "number" && non_null > 0 {
                let r = self
                    .client
                    .query_one(
                        "SELECT min(v), max(v), avg(v)::float8 FROM \
                         (SELECT (attributes ->> $1)::float8 AS v FROM pg_temp.cdp_profile_sample \
                          WHERE jsonb_typeof(attributes -> $1) = 'number') t",
                        &[name],
                    )
                    .map_err(db)?;
                let (lo, hi, avg): (Option<f64>, Option<f64>, Option<f64>) =
                    (r.get(0), r.get(1), r.get(2));
                entry["min"] = json!(lo);
                entry["max"] = json!(hi);
                entry["mean"] = json!(avg);
                if let (Some(lo), Some(hi)) = (lo, hi) {
                    let mut counts = vec![0_i64; BUCKETS as usize];
                    if hi > lo {
                        let rows = self
                            .client
                            .query(
                                "SELECT LEAST(width_bucket((attributes ->> $1)::float8, $2, $3, $4), $4), count(*) \
                                 FROM pg_temp.cdp_profile_sample WHERE jsonb_typeof(attributes -> $1) = 'number' GROUP BY 1",
                                &[name, &lo, &(hi), &BUCKETS],
                            )
                            .map_err(db)?;
                        for r in &rows {
                            let b: i32 = r.get(0);
                            if (1..=BUCKETS).contains(&b) {
                                counts[usize::try_from(b - 1).unwrap_or(0)] = r.get(1);
                            }
                        }
                    } else {
                        counts[0] = non_null;
                    }
                    entry["histogram"] = json!({"from": lo, "to": hi, "buckets": counts});
                }
            }
            if kind == "date" && non_null > 0 {
                let r = self
                    .client
                    .query_one(
                        "SELECT min(attributes ->> $1), max(attributes ->> $1) FROM pg_temp.cdp_profile_sample",
                        &[name],
                    )
                    .map_err(db)?;
                // Dates of birth are personal; show the range only for open dates.
                if !pii {
                    entry["min"] = json!(r.get::<_, Option<String>>(0));
                    entry["max"] = json!(r.get::<_, Option<String>>(1));
                }
            }
            if kind == "bool" && non_null > 0 {
                let t: i64 = self
                    .client
                    .query_one(
                        "SELECT count(*) FROM pg_temp.cdp_profile_sample WHERE attributes -> $1 = 'true'::jsonb",
                        &[name],
                    )
                    .map_err(db)?
                    .get(0);
                entry["true_count"] = json!(t);
            }
            out.push(entry);
        }
        self.client
            .batch_execute("DROP TABLE IF EXISTS pg_temp.cdp_profile_sample")
            .map_err(db)?;
        Ok(json!({
            "workspace": workspace, "profiles_in_sample": taken, "sampled": sampled,
            "sample_percent": percent, "sample_limit": sample, "attributes": out,
        }))
    }
}

/// Snapshots kept per workspace; older ones are dropped.
const KEEP: i64 = 90;
/// The scheduler profiles a workspace this often.
const EVERY_HOURS: i64 = 24;
/// A fill rate that moved this much (5 points) between two snapshots is drift.
const DRIFT: f64 = 0.05;

impl Control {
    /// Profiles the workspace now and keeps the shape of it: per attribute the fill rate and
    /// the number of distinct values, never a value. The newest 90 are kept (E22-7).
    ///
    /// # Errors
    /// As [`Control::profile_attributes`].
    pub fn snapshot_profile(&mut self, workspace: &str, sample: i64) -> Result<Value, Diagnostic> {
        let p = self.profile_attributes(workspace, sample)?;
        let attributes: Vec<Value> = p["attributes"]
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|x| {
                        json!({
                            "name": x["name"], "type": x["type"],
                            "filled": 1.0 - x["null_rate"].as_f64().unwrap_or(0.0),
                            "distinct": x["distinct_in_sample"],
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let profiles = p["profiles_in_sample"].as_i64().unwrap_or(0);
        let sampled = p["sampled"].as_bool().unwrap_or(false);
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("keep profile snapshot", &e);
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.profile_history (workspace, profiles, sampled, attributes) VALUES ($1, $2, $3, $4)"
                ),
                &[&workspace, &profiles, &sampled, &Value::Array(attributes)],
            )
            .map_err(db)?;
        self.client
            .execute(
                &format!(
                    "DELETE FROM {s}.profile_history WHERE workspace = $1
                       AND id NOT IN (SELECT id FROM {s}.profile_history WHERE workspace = $1 ORDER BY id DESC LIMIT {KEEP})"
                ),
                &[&workspace],
            )
            .map_err(db)?;
        Ok(json!({"profiles": profiles, "sampled": sampled}))
    }

    /// Profiles every workspace that has a data source and no snapshot from the last day. Only
    /// the scheduler calls this. Returns the workspaces done; one that fails is tried next pass.
    ///
    /// # Errors
    /// A database diagnostic while listing the workspaces.
    pub fn snapshot_due_profiles(&mut self) -> Result<Vec<String>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("list workspaces to profile", &e);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let spaces = self.client.query(
            &format!("SELECT DISTINCT workspace FROM {s}.data_sources ORDER BY 1"),
            &[],
        );
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        let mut done = Vec::new();
        for r in spaces.map_err(db)? {
            let workspace: String = r.get(0);
            self.scope(&workspace)?;
            let recent: bool = self
                .client
                .query_one(
                    &format!(
                        "SELECT EXISTS (SELECT 1 FROM {s}.profile_history WHERE workspace = $1
                           AND taken_at > now() - make_interval(hours => {EVERY_HOURS}))"
                    ),
                    &[&workspace],
                )
                .map_err(db)?
                .get(0);
            if !recent && self.snapshot_profile(&workspace, DEFAULT_SAMPLE).is_ok() {
                done.push(workspace);
            }
        }
        Ok(done)
    }

    /// The kept snapshots, newest first, each with the attributes whose fill rate moved by 5
    /// points or more since the snapshot before it (`drift`).
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace; a database diagnostic.
    pub fn profile_history(
        &mut self,
        workspace: &str,
        limit: i64,
    ) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(Diagnostic::invalid(
                "profile",
                "workspace: lower-case letters, digits, '-' or '_'",
            )
            .with_code("PLAT-QRY-001"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let limit = limit.clamp(1, KEEP);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT taken_at, profiles, sampled, attributes FROM {s}.profile_history
                     WHERE workspace = $1 ORDER BY id DESC LIMIT $2"
                ),
                &[&workspace, &(limit + 1)],
            )
            .map_err(|e| db_error("read profile history", &e))?;
        let all: Vec<(chrono::DateTime<chrono::Utc>, i64, bool, Value)> = rows
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
            .collect();
        let fill = |attrs: &Value, name: &str| {
            attrs
                .as_array()
                .and_then(|a| a.iter().find(|x| x["name"] == name))
                .and_then(|x| x["filled"].as_f64())
        };
        let n = usize::try_from(limit).unwrap_or(1);
        Ok(all
            .iter()
            .take(n)
            .enumerate()
            .map(|(i, (at, profiles, sampled, attrs))| {
                let drift: Vec<Value> = all.get(i + 1).map_or_else(Vec::new, |before| {
                    attrs
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|a| {
                            let name = a["name"].as_str()?;
                            let (now, was) = (a["filled"].as_f64()?, fill(&before.3, name)?);
                            ((now - was).abs() >= DRIFT - 1e-9)
                                .then(|| json!({"attribute": name, "from": was, "to": now}))
                        })
                        .collect()
                });
                json!({"taken_at": at.to_rfc3339(), "profiles": profiles, "sampled": sampled,
                       "attributes": attrs, "drift": drift})
            })
            .collect())
    }
}
