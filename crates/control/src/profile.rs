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
