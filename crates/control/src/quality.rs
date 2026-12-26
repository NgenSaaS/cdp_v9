//! Quality scores for a customer source (E22-2).
//!
//! Five dimensions, each a number from 0 to 1 (1 is best) or `null` when
//! there is nothing to measure. They are computed from the records the source
//! has landed (resolved ones, and profiles written without resolution, which
//! are counted through `source_profiles`) and from its rejected rows, so a score can be reproduced by re-running the same queries.
//!
//! * **validity**: records / (records + distinct rejected rows not since fixed).
//! * **completeness**: the mean, over the attributes that appear in at least
//!   one record, of the share of records that carry that attribute.
//! * **uniqueness**: distinct e-mail and phone keys / all such keys, so a
//!   customer repeated inside one source lowers it.
//! * **consistency**: 1 − (profiles of this source that were involved in a
//!   blocked merge) / (profiles of this source).
//! * **freshness**: 1 when the newest record is at most 24 hours old, 0 at
//!   7 days or more, linear between.
//!
//! The overall score is the mean of the dimensions that could be measured.
//! No customer value appears in the result.

use crate::customers::valid_workspace;
use crate::sources::valid_name;
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};

fn round(x: f64) -> f64 {
    (x * 10_000.0).round() / 10_000.0
}

/// Freshness from the age of the newest record in hours: full marks up to a day, none after a week.
#[must_use]
pub fn freshness_score(age_hours: f64) -> f64 {
    freshness_between(age_hours, 24.0, 168.0)
}

/// Freshness with its own window: 1 up to `fresh` hours, 0 from `stale` hours, a straight line between.
#[must_use]
pub fn freshness_between(age_hours: f64, fresh: f64, stale: f64) -> f64 {
    if age_hours <= fresh {
        1.0
    } else if age_hours >= stale {
        0.0
    } else {
        1.0 - (age_hours - fresh) / (stale - fresh)
    }
}

/// The freshness window the deployment set (`CDP_FRESH_HOURS`, `CDP_STALE_HOURS`), else 24 h and 7 days.
/// A window that is not a positive pair with fresh below stale is ignored.
fn freshness_window() -> (f64, f64) {
    let read = |name: &str| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.trim().parse::<f64>().ok())
    };
    match (read("CDP_FRESH_HOURS"), read("CDP_STALE_HOURS")) {
        (Some(f), Some(st)) if f > 0.0 && st > f => (f, st),
        _ => (24.0, 168.0),
    }
}

impl Control {
    /// The quality scores of one source in a workspace.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name; a database diagnostic.
    #[allow(clippy::too_many_lines, clippy::cast_precision_loss)] // counts are far below 2^52
    pub fn quality(&mut self, workspace: &str, source: &str) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(Diagnostic::invalid(
                "source",
                "workspace and source: lower-case letters, digits, '-' or '_'",
            )
            .with_code("PLAT-DSRC-001"));
        }
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| db_error("set workspace", &e))?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("quality", &e);
        let row = self
            .client
            .query_one(
                &format!(
                    "SELECT
                       (SELECT count(*) FROM {s}.customer_records WHERE workspace = $1 AND source = $2),
                       (SELECT count(DISTINCT profile_id) FROM {s}.customer_rejects x
                          WHERE x.workspace = $1 AND x.source = $2
                            AND NOT EXISTS (SELECT 1 FROM {s}.customer_records r
                                            WHERE r.workspace = $1 AND r.source = $2 AND r.record_id = x.profile_id)),
                       (SELECT count(*) FROM {s}.identity_keys WHERE workspace = $1 AND source = $2 AND kind IN ('email','phone')),
                       (SELECT count(DISTINCT (kind, key_hash)) FROM {s}.identity_keys WHERE workspace = $1 AND source = $2 AND kind IN ('email','phone')),
                       (SELECT count(DISTINCT profile_id) FROM {s}.customer_records WHERE workspace = $1 AND source = $2),
                       (SELECT count(DISTINCT p) FROM (
                            SELECT m.survivor AS p FROM {s}.identity_merges m WHERE m.workspace = $1 AND m.action = 'blocked'
                            UNION SELECT m.absorbed FROM {s}.identity_merges m WHERE m.workspace = $1 AND m.action = 'blocked') b
                          WHERE p IN (SELECT profile_id FROM {s}.customer_records WHERE workspace = $1 AND source = $2)),
                       (SELECT (extract(epoch FROM now() - max(updated_at)) / 3600.0)::float8 FROM {s}.customer_records WHERE workspace = $1 AND source = $2)"
                ),
                &[&workspace, &source],
            )
            .map_err(db)?;
        // Profiles this source wrote without identity resolution (migration 54): they have no
        // customer record and no identity keys, so they are counted from the profile itself.
        let loose = self
            .client
            .query_one(
                &format!(
                    "SELECT count(*),
                            count(p.attributes->>'email') + count(p.attributes->>'phone'),
                            count(DISTINCT p.attributes->>'email') + count(DISTINCT p.attributes->>'phone'),
                            (extract(epoch FROM now() - max(sp.updated_at)) / 3600.0)::float8
                     FROM {s}.source_profiles sp
                     JOIN {s}.customer_profiles p ON p.workspace = sp.workspace AND p.profile_id = sp.profile_id
                     WHERE sp.workspace = $1 AND sp.source = $2"
                ),
                &[&workspace, &source],
            )
            .map_err(db)?;
        let (loose_n, loose_keys, loose_distinct): (i64, i64, i64) =
            (loose.get(0), loose.get(1), loose.get(2));
        let loose_age: Option<f64> = loose.get(3);
        let loose_fills = self
            .client
            .query(
                &format!(
                    "SELECT k, count(*) FROM {s}.source_profiles sp
                     JOIN {s}.customer_profiles p ON p.workspace = sp.workspace AND p.profile_id = sp.profile_id,
                          jsonb_object_keys(p.attributes) k
                     WHERE sp.workspace = $1 AND sp.source = $2 GROUP BY k"
                ),
                &[&workspace, &source],
            )
            .map_err(db)?;
        let resolved_records: i64 = row.get(0);
        let records = resolved_records + loose_n;
        let rejected: i64 = row.get(1);
        let key_rows: i64 = row.get::<_, i64>(2) + loose_keys;
        let key_distinct: i64 = row.get::<_, i64>(3) + loose_distinct;
        let resolved_profiles: i64 = row.get(4);
        let profiles = resolved_profiles + loose_n;
        let blocked: i64 = row.get(5);
        let age: Option<f64> = match (row.get::<_, Option<f64>>(6), loose_age) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };

        let fills = self
            .client
            .query(
                &format!("SELECT k, count(*) FROM {s}.customer_records r, jsonb_object_keys(r.attributes) k WHERE r.workspace = $1 AND r.source = $2 GROUP BY k ORDER BY k"),
                &[&workspace, &source],
            )
            .map_err(db)?;

        let mut merged_fills: std::collections::BTreeMap<String, i64> = fills
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1)))
            .collect();
        for r in &loose_fills {
            *merged_fills.entry(r.get::<_, String>(0)).or_default() += r.get::<_, i64>(1);
        }
        let validity =
            (records + rejected > 0).then(|| records as f64 / (records + rejected) as f64);
        let completeness = (records > 0 && !merged_fills.is_empty()).then(|| {
            merged_fills
                .values()
                .map(|n| *n as f64 / records as f64)
                .sum::<f64>()
                / merged_fills.len() as f64
        });
        let uniqueness = (key_rows > 0).then(|| key_distinct as f64 / key_rows as f64);
        let consistency = (profiles > 0).then(|| 1.0 - blocked as f64 / profiles as f64);
        let (fresh_h, stale_h) = freshness_window();
        let freshness = age.map(|a| freshness_between(a, fresh_h, stale_h));

        let scores = [validity, completeness, uniqueness, consistency, freshness];
        let measured: Vec<f64> = scores.iter().flatten().copied().collect();
        let overall =
            (!measured.is_empty()).then(|| measured.iter().sum::<f64>() / measured.len() as f64);
        let dim = |score: Option<f64>, detail: Value| json!({"score": score.map(round), "detail": detail});
        Ok(json!({
            "source": source,
            "records": records,
            "records_without_resolution": loose_n,
            "overall": overall.map(round),
            "dimensions": {
                "validity": dim(validity, json!({"records": records, "rejected_rows": rejected})),
                "completeness": dim(completeness, json!({
                    "attributes": merged_fills.iter().map(|(name, n)| json!({
                        "attribute": name,
                        "filled": n,
                    })).collect::<Vec<_>>(),
                })),
                "uniqueness": dim(uniqueness, json!({"keys": key_rows, "distinct_keys": key_distinct})),
                "consistency": dim(consistency, json!({"profiles": profiles, "profiles_in_blocked_merges": blocked})),
                "freshness": dim(freshness, json!({"newest_record_age_hours": age.map(round), "fresh_hours": fresh_h, "stale_hours": stale_h})),
            },
        }))
    }
}

/// A fall of this much (5 points) in a score between two snapshots raises an alert.
const DROP_ALERT: f64 = 0.05;

/// The dimensions whose score fell by `DROP_ALERT` or more from `before` to `now`.
fn score_drops(before: &Value, now: &Value) -> Vec<Value> {
    let mut out = Vec::new();
    let mut check = |name: &str, was: Option<f64>, is: Option<f64>| {
        if let (Some(a), Some(b)) = (was, is)
            && a - b >= DROP_ALERT - 1e-9
        {
            out.push(json!({"dimension": name, "from": round(a), "to": round(b)}));
        }
    };
    check(
        "overall",
        before["overall"].as_f64(),
        now["overall"].as_f64(),
    );
    for d in [
        "validity",
        "completeness",
        "uniqueness",
        "consistency",
        "freshness",
    ] {
        check(
            d,
            before["dimensions"][d]["score"].as_f64(),
            now["dimensions"][d]["score"].as_f64(),
        );
    }
    out
}

/// Snapshots kept per source; older ones are dropped.
const KEEP_SNAPSHOTS: i64 = 400;
/// The scheduler takes a snapshot of a source this often.
const SNAPSHOT_HOURS: i64 = 24;

impl Control {
    /// Stores the source's quality scores now, so a trend can be drawn (E22-2). The snapshot
    /// holds scores and counts only. It keeps the newest 400 per source.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name; a database diagnostic.
    pub fn snapshot_quality(&mut self, workspace: &str, source: &str) -> Result<Value, Diagnostic> {
        let mut scores = self.quality(workspace, source)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("keep quality snapshot", &e);
        // A score that fell by DROP_ALERT or more since the last snapshot is an alert: kept with
        // the snapshot, shown in the console, and written to the audit log (E22-2).
        let before: Option<Value> = self
            .client
            .query_opt(
                &format!(
                    "SELECT scores FROM {s}.quality_history WHERE workspace = $1 AND source = $2 ORDER BY id DESC LIMIT 1"
                ),
                &[&workspace, &source],
            )
            .map_err(db)?
            .map(|r| r.get(0));
        let alerts = before
            .as_ref()
            .map_or_else(Vec::new, |b| score_drops(b, &scores));
        scores["alerts"] = Value::Array(alerts.clone());
        if !alerts.is_empty() {
            let named = alerts
                .iter()
                .map(|a| {
                    format!(
                        "{} {:.0}% to {:.0}%",
                        a["dimension"].as_str().unwrap_or("?"),
                        a["from"].as_f64().unwrap_or(0.0) * 100.0,
                        a["to"].as_f64().unwrap_or(0.0) * 100.0
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            self.audit(&crate::audit::AuditEntry {
                actor: "quality-monitor".to_owned(),
                role: None,
                action: "quality.drop".to_owned(),
                resource: format!("/v1/sources/{source}/quality"),
                outcome: crate::audit::AuditOutcome::Succeeded,
                detail: Some(format!("workspace {workspace}: {named}")),
                source: "scheduler".to_owned(),
            })?;
        }
        let overall = scores["overall"].as_f64();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.quality_history (workspace, source, overall, scores) VALUES ($1, $2, $3, $4)"
                ),
                &[&workspace, &source, &overall, &scores],
            )
            .map_err(db)?;
        self.client
            .execute(
                &format!(
                    "DELETE FROM {s}.quality_history WHERE workspace = $1 AND source = $2
                       AND id NOT IN (SELECT id FROM {s}.quality_history WHERE workspace = $1 AND source = $2
                                      ORDER BY id DESC LIMIT {KEEP_SNAPSHOTS})"
                ),
                &[&workspace, &source],
            )
            .map_err(db)?;
        Ok(scores)
    }

    /// Snapshots every source that has none from the last day. Only the scheduler calls this,
    /// since it lists every workspace's sources. Returns the `(workspace, source)` pairs done;
    /// a source that fails is skipped and the next pass tries it again.
    ///
    /// # Errors
    /// A database diagnostic while listing the sources.
    pub fn snapshot_due_quality(&mut self) -> Result<Vec<(String, String)>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("list sources to snapshot", &e);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let due = self.client.query(
            &format!(
                "SELECT d.workspace, d.name FROM {s}.data_sources d
                 WHERE NOT EXISTS (SELECT 1 FROM {s}.quality_history h
                                   WHERE h.workspace = d.workspace AND h.source = d.name
                                     AND h.taken_at > now() - make_interval(hours => {SNAPSHOT_HOURS}))"
            ),
            &[],
        );
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        let mut done = Vec::new();
        for r in due.map_err(db)? {
            let (workspace, source): (String, String) = (r.get(0), r.get(1));
            if self.snapshot_quality(&workspace, &source).is_ok() {
                done.push((workspace, source));
            }
        }
        Ok(done)
    }

    /// The stored snapshots of a source, newest first: when, the overall score and each
    /// dimension's score. No counts of customers, no values.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name; a database diagnostic.
    pub fn quality_history(
        &mut self,
        workspace: &str,
        source: &str,
        limit: i64,
    ) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(Diagnostic::invalid(
                "source",
                "workspace and source: lower-case letters, digits, '-' or '_'",
            )
            .with_code("PLAT-DSRC-001"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let limit = limit.clamp(1, KEEP_SNAPSHOTS);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT taken_at, overall, scores FROM {s}.quality_history
                     WHERE workspace = $1 AND source = $2 ORDER BY id DESC LIMIT $3"
                ),
                &[&workspace, &source, &limit],
            )
            .map_err(|e| db_error("read quality history", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let taken: chrono::DateTime<chrono::Utc> = r.get(0);
                let scores: Value = r.get(2);
                let dim = |name: &str| scores["dimensions"][name]["score"].clone();
                json!({
                    "taken_at": taken.to_rfc3339(),
                    "overall": r.get::<_, Option<f64>>(1),
                    "validity": dim("validity"),
                    "completeness": dim("completeness"),
                    "uniqueness": dim("uniqueness"),
                    "consistency": dim("consistency"),
                    "freshness": dim("freshness"),
                    "alerts": scores["alerts"].clone(),
                })
            })
            .collect())
    }
}

/// The most runs one results call returns.
const MAX_RUNS: i64 = 100;

fn pass_rate(checked: u64, failed: u64) -> Option<f64> {
    #[allow(clippy::cast_precision_loss)] // counts far below 2^52
    (checked > 0).then(|| round(1.0 - failed.min(checked) as f64 / checked as f64))
}

impl Control {
    /// Rule outcomes per run, newest first, read from the evidence each run
    /// kept (E22-1), and the latest and previous pass rate of every rule.
    ///
    /// `source` narrows to a source's ingestion pipeline and `pipeline` to one
    /// pipeline; with neither, the workspace's ingestion pipelines and the
    /// pipelines that are not ingestion are shown. No row values appear: the
    /// evidence holds only counts.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace, source or pipeline name; a
    /// database diagnostic.
    #[allow(clippy::too_many_lines)] // one query, two lists, one trend: read top to bottom
    pub fn quality_results(
        &mut self,
        workspace: &str,
        source: Option<&str>,
        pipeline: Option<&str>,
        rule: Option<&str>,
        limit: i64,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace)
            || source.is_some_and(|x| !valid_name(x))
            || pipeline.is_some_and(|x| !valid_name(x))
            || rule.is_some_and(|x| !valid_name(x))
        {
            return Err(Diagnostic::invalid(
                "quality",
                "workspace, source and pipeline: lower-case letters, digits, '-' or '_'",
            )
            .with_code("PLAT-DSRC-001"));
        }
        let s = self.s().to_owned();
        let prefix = format!("ingest-{workspace}-");
        let wanted = match (source, pipeline) {
            (Some(src), _) => format!("{prefix}{src}"),
            (None, Some(p)) => crate::pipeline_key(workspace, p),
            (None, None) => String::new(),
        };
        let limit = limit.clamp(1, MAX_RUNS);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT j.id, j.pipeline, j.run_id, j.finished_at, a.content
                     FROM {s}.jobs j JOIN {s}.artifacts a ON a.job_id = j.id AND a.name = 'evidence.json'
                     WHERE j.state = 'succeeded'
                       AND ($1 = '' OR j.pipeline = $1)
                       AND ($1 <> '' OR j.pipeline NOT LIKE 'ingest-%' OR left(j.pipeline, length($2)) = $2)
                       AND (left(j.pipeline, length($2)) = $2
                            OR ($4 = 'default' AND position('/' in j.pipeline) = 0 AND j.pipeline NOT LIKE 'ingest-%')
                            OR left(j.pipeline, length($4) + 1) = $4 || '/')
                     ORDER BY j.finished_at DESC NULLS LAST, j.id DESC LIMIT $3"
                ),
                &[&wanted, &prefix, &limit, &workspace],
            )
            .map_err(|e| db_error("quality results", &e))?;
        let mut runs = Vec::new();
        let mut trend: std::collections::BTreeMap<(String, String), Vec<f64>> =
            std::collections::BTreeMap::new();
        for r in &rows {
            let (job, key, run_id): (i64, String, Option<String>) = (r.get(0), r.get(1), r.get(2));
            let name = crate::key_name(&key).to_owned();
            let finished: Option<chrono::DateTime<chrono::Utc>> = r.get(3);
            let content: String = r.get(4);
            let Ok(evidence) = serde_json::from_str::<Value>(&content) else {
                continue;
            };
            let rules: Vec<Value> = evidence["quality"]
                .as_array()
                .map(|a| a.iter().filter(|q| rule.is_none_or(|r| q["name"].as_str() == Some(r))).map(|q| {
                    let (checked, failed) = (q["checked"].as_u64().unwrap_or(0), q["failed"].as_u64().unwrap_or(0));
                    let rate = pass_rate(checked, failed);
                    if let (Some(rate), Some(rule_name)) = (rate, q["name"].as_str()) {
                        trend.entry((name.clone(), rule_name.to_owned())).or_default().push(rate);
                    }
                    json!({"name": q["name"], "on_fail": q["on_fail"], "checked": checked, "failed": failed, "pass_rate": rate})
                }).collect())
                .unwrap_or_default();
            runs.push(json!({
                "state": "succeeded",
                "job": job, "pipeline": name, "run_id": run_id,
                "finished_at": finished.map(|t| t.to_rfc3339()),
                "read": evidence["counts"]["read"], "written": evidence["counts"]["written"],
                "quarantined_by_rules": evidence["counts"]["quarantined_by_rules"],
                "rules": rules,
            }));
        }
        // Runs that failed kept no evidence, so they are listed with their error instead; a
        // rule filter hides them, since a failed run has no rule outcome to show.
        if rule.is_none() {
            let failed = self
                .client
                .query(
                    &format!(
                        "SELECT id, pipeline, run_id, finished_at, error FROM {s}.jobs
                         WHERE state = 'failed'
                           AND ($1 = '' OR pipeline = $1)
                           AND ($1 <> '' OR pipeline NOT LIKE 'ingest-%' OR left(pipeline, length($2)) = $2)
                       AND (left(pipeline, length($2)) = $2
                            OR ($4 = 'default' AND position('/' in pipeline) = 0 AND pipeline NOT LIKE 'ingest-%')
                            OR left(pipeline, length($4) + 1) = $4 || '/')
                         ORDER BY finished_at DESC NULLS LAST, id DESC LIMIT $3"
                    ),
                    &[&wanted, &prefix, &limit, &workspace],
                )
                .map_err(|e| db_error("failed runs", &e))?;
            for r in &failed {
                let at: Option<chrono::DateTime<chrono::Utc>> = r.get(3);
                let message: Option<String> = r.get(4);
                runs.push(json!({
                    "state": "failed", "job": r.get::<_, i64>(0), "pipeline": crate::key_name(&r.get::<_, String>(1)),
                    "run_id": r.get::<_, Option<String>>(2),
                    "finished_at": at.map(|t| t.to_rfc3339()),
                    "error": message.map(|m| m.chars().take(300).collect::<String>()),
                    "rules": [],
                }));
            }
            runs.sort_by(|a, b| b["finished_at"].as_str().cmp(&a["finished_at"].as_str()));
            runs.truncate(usize::try_from(limit).unwrap_or(20));
        }
        let trends: Vec<Value> = trend
            .into_iter()
            .map(|((pipeline, rule), rates)| {
                let (latest, previous) = (rates[0], rates.get(1).copied());
                let direction = match previous {
                    None => "new",
                    Some(p) if latest > p => "improving",
                    Some(p) if latest < p => "worsening",
                    Some(_) => "steady",
                };
                json!({"pipeline": pipeline, "rule": rule, "latest": latest, "previous": previous, "runs": rates.len(), "direction": direction})
            })
            .collect();
        Ok(json!({ "runs": runs, "rules": trends }))
    }
}

#[cfg(test)]
mod tests {
    use super::{freshness_between, freshness_score};

    #[test]
    fn freshness_is_full_then_linear_then_zero() {
        assert!((freshness_score(1.0) - 1.0).abs() < 1e-9);
        assert!((freshness_score(24.0) - 1.0).abs() < 1e-9);
        assert!((freshness_score(96.0) - 0.5).abs() < 1e-9);
        assert!(freshness_score(168.0).abs() < 1e-9);
        assert!(freshness_score(1000.0).abs() < 1e-9);
        // A deployment's own window: fresh for 1 hour, stale after 5.
        assert!((freshness_between(1.0, 1.0, 5.0) - 1.0).abs() < 1e-9);
        assert!((freshness_between(3.0, 1.0, 5.0) - 0.5).abs() < 1e-9);
        assert!(freshness_between(5.0, 1.0, 5.0).abs() < 1e-9);
    }
}
