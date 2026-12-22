//! The life of a source (E18-6, E18-7): how healthy it is, what depends on
//! it, and pausing, resuming and disconnecting it with the impact known first.
//!
//! A pipeline depends on a source when it is the pipeline the platform
//! generated for it (`ingest-<workspace>-<source>`) or when it uses a secret
//! reference the source uses, since both stop working if the connection goes.

use crate::customers::valid_workspace;
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// A source whose newest data is older than this is `stale`.
pub const STALE_AFTER_HOURS: i64 = 24;
/// The longest failure message kept in a health answer.
const MAX_ERROR: usize = 300;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("source", message).with_code("PLAT-DSRC-001")
}

fn missing(name: &str) -> Diagnostic {
    Diagnostic::invalid("source", format!("no source '{name}'")).with_code("PLAT-CTL-003")
}

/// Every `secret://` reference in a JSON document.
fn secret_refs(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(t) if t.starts_with("secret://") => out.push(t.clone()),
        Value::Array(items) => items.iter().for_each(|v| secret_refs(v, out)),
        Value::Object(map) => map.values().for_each(|v| secret_refs(v, out)),
        _ => {}
    }
}

/// The health state from the facts, in order of precedence.
#[must_use]
pub fn state(
    paused: bool,
    failing: bool,
    last_sync: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    sla_hours: i64,
) -> &'static str {
    if paused {
        "paused"
    } else if failing {
        "failing"
    } else if let Some(at) = last_sync {
        if now - at > Duration::hours(sla_hours) {
            "stale"
        } else {
            "healthy"
        }
    } else {
        "never_synced"
    }
}

/// A run below this percent of the recent average is flagged, unless the source sets its own.
pub const DEFAULT_VOLUME_FLOOR: i32 = 50;

impl Control {
    /// Sets how many hours a source may go without data before it counts as
    /// late, or clears it (the default is 24).
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name or a value outside 1 to 720 hours;
    /// `PLAT-CTL-003` for no such source.
    pub fn set_freshness_sla(
        &mut self,
        workspace: &str,
        name: &str,
        hours: Option<i32>,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(name) {
            return Err(bad(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        if hours.is_some_and(|h| !(1..=720).contains(&h)) {
            return Err(bad("hours: 1 to 720, or null for the default of 24"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let changed = self
            .client
            .execute(
                &format!("UPDATE {s}.data_sources SET freshness_sla_hours = $3, updated_at = now() WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name, &hours],
            )
            .map_err(|e| db_error("set freshness SLA", &e))?;
        if changed == 0 {
            return Err(missing(name));
        }
        Ok(
            json!({ "source": name, "freshness_sla_hours": hours.map_or(STALE_AFTER_HOURS, i64::from), "custom": hours.is_some() }),
        )
    }

    /// Sets the volume floor of a source: the percent of its recent average a run must land to
    /// count as normal (default 50), 0 to turn the check off, or null for the default.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name or a value outside 0 to 100; `PLAT-CTL-003` for no such source.
    pub fn set_volume_floor(
        &mut self,
        workspace: &str,
        name: &str,
        percent: Option<i32>,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(name) {
            return Err(bad(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        if percent.is_some_and(|p| !(0..=100).contains(&p)) {
            return Err(bad(
                "min_percent: 0 to 100 (0 turns the check off), or null for the default of 50",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let changed = self
            .client
            .execute(
                &format!("UPDATE {s}.data_sources SET volume_min_percent = $3, updated_at = now() WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name, &percent],
            )
            .map_err(|e| db_error("set volume floor", &e))?;
        if changed == 0 {
            return Err(missing(name));
        }
        Ok(
            json!({ "source": name, "volume_min_percent": percent.unwrap_or(DEFAULT_VOLUME_FLOOR), "custom": percent.is_some() }),
        )
    }

    /// The volume check of one source: the latest successful run against the average of the runs
    /// before it (up to seven, at least three).
    fn volume_of(&mut self, workspace: &str, name: &str) -> Result<Value, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("check volume", &e);
        let floor: Option<i32> = self
            .client
            .query_opt(
                &format!("SELECT volume_min_percent FROM {s}.data_sources WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(db)?
            .and_then(|r| r.get(0));
        let floor = floor.unwrap_or(DEFAULT_VOLUME_FLOOR);
        let rows: Vec<i64> = self
            .client
            .query(
                &format!("SELECT rows_written FROM {s}.jobs WHERE pipeline = $1 AND state = 'succeeded' AND rows_written IS NOT NULL ORDER BY finished_at DESC NULLS LAST LIMIT 8"),
                &[&format!("ingest-{workspace}-{name}")],
            )
            .map_err(db)?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let (Some(latest), prior) = (rows.first().copied(), rows.get(1..).unwrap_or(&[])) else {
            return Ok(json!({"checked": false, "floor_percent": floor}));
        };
        if prior.len() < 3 || floor == 0 {
            return Ok(json!({"checked": false, "floor_percent": floor, "latest": latest}));
        }
        #[allow(clippy::cast_precision_loss)]
        let average = prior.iter().sum::<i64>() as f64 / prior.len() as f64;
        if average <= 0.0 {
            return Ok(json!({"checked": false, "floor_percent": floor, "latest": latest}));
        }
        #[allow(clippy::cast_precision_loss)]
        let percent = latest as f64 * 100.0 / average;
        Ok(json!({
            "checked": true, "latest": latest, "average": average.round(), "percent": percent.round(),
            "floor_percent": floor, "breached": percent < f64::from(floor),
        }))
    }

    /// Refuses work on a paused source.
    ///
    /// # Errors
    /// `PLAT-DSRC-002` when the source is paused; `PLAT-DSRC-001` for bad names.
    pub fn ensure_source_active(&mut self, workspace: &str, name: &str) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(name) {
            return Err(bad(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let paused = self
            .client
            .query_opt(
                &format!("SELECT paused FROM {s}.data_sources WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("read source", &e))?
            .is_some_and(|r| r.get::<_, bool>(0));
        if paused {
            return Err(Diagnostic::invalid(
                "source",
                format!("source '{name}' is paused: resume it first"),
            )
            .with_code("PLAT-DSRC-002"));
        }
        Ok(())
    }

    /// What depends on a source: pipelines, their schedules and waiting jobs.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for bad names or no such source; a database diagnostic.
    pub fn source_dependents(
        &mut self,
        workspace: &str,
        name: &str,
    ) -> Result<Vec<Value>, Diagnostic> {
        let source = self.source(workspace, name)?.ok_or_else(|| missing(name))?;
        let mut refs = Vec::new();
        secret_refs(&source.config, &mut refs);
        let generated = format!("ingest-{workspace}-{name}");
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT p.name, v.yaml, sc.enabled, sc.cron,
                            (SELECT count(*) FROM {s}.jobs j WHERE j.pipeline = p.name AND j.state IN ('queued', 'running'))
                     FROM {s}.pipelines p
                     JOIN {s}.pipeline_versions v ON v.name = p.name AND v.version = p.version
                     LEFT JOIN {s}.schedules sc ON sc.pipeline = p.name
                     ORDER BY p.name"
                ),
                &[],
            )
            .map_err(|e| db_error("find dependents", &e))?;
        let mut out = Vec::new();
        for r in &rows {
            let pipeline: String = r.get(0);
            let yaml: String = r.get(1);
            let reason = if pipeline == generated {
                Some("the ingestion pipeline generated for this source".to_owned())
            } else {
                refs.iter()
                    .find(|x| yaml.contains(x.as_str()))
                    .map(|x| format!("uses {x}"))
            };
            if let Some(reason) = reason {
                out.push(json!({
                    "pipeline": pipeline,
                    "reason": reason,
                    "schedule": r.get::<_, Option<bool>>(2).map(|enabled| json!({
                        "enabled": enabled, "cron": r.get::<_, String>(3),
                    })),
                    "queued_or_running_jobs": r.get::<_, i64>(4),
                }));
            }
        }
        Ok(out)
    }

    /// Pauses or resumes a source. Pausing refuses new work on it and pauses
    /// the schedules of what depends on it; resuming restarts only the
    /// schedules pausing stopped. Jobs already queued or running are left alone.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for no such source; a database diagnostic.
    pub fn set_source_paused(
        &mut self,
        workspace: &str,
        name: &str,
        paused: bool,
        by: &str,
    ) -> Result<Value, Diagnostic> {
        let source = self.source(workspace, name)?.ok_or_else(|| missing(name))?;
        if source.paused == paused {
            return Ok(json!({"paused": paused, "changed": false, "schedules": []}));
        }
        let s = self.s().to_owned();
        let now = Utc::now();
        let mut touched: Vec<String> = Vec::new();
        if paused {
            for d in self.source_dependents(workspace, name)? {
                if d["schedule"]["enabled"] == true
                    && let Some(p) = d["pipeline"].as_str()
                {
                    self.set_enabled(p, false, now)?;
                    touched.push(p.to_owned());
                }
            }
        } else {
            let row = self
                .client
                .query_one(
                    &format!("SELECT paused_schedules FROM {s}.data_sources WHERE workspace = $1 AND name = $2"),
                    &[&workspace, &name],
                )
                .map_err(|e| db_error("read paused schedules", &e))?;
            let remembered: Value = row.get(0);
            for p in remembered
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                // A pipeline removed while paused has nothing to resume.
                if self.set_enabled(p, true, now).is_ok() {
                    touched.push(p.to_owned());
                }
            }
        }
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.data_sources SET paused = $3, paused_at = CASE WHEN $3 THEN now() END,
                         paused_by = CASE WHEN $3 THEN $4 END,
                         paused_schedules = CASE WHEN $3 THEN $5 ELSE '[]'::jsonb END, updated_at = now()
                     WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name, &paused, &by, &json!(touched)],
            )
            .map_err(|e| db_error("pause source", &e))?;
        Ok(json!({"paused": paused, "changed": true, "schedules": touched}))
    }

    /// Health of every source in a workspace, derived from its connection
    /// test, its ingestion runs and the data it landed.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace; a database diagnostic.
    pub fn source_health(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        let sources = self.sources(workspace)?;
        let s = self.s().to_owned();
        let now = Utc::now();
        let mut out = Vec::new();
        for src in sources {
            let db = |e: postgres::Error| db_error("read source health", &e);
            let pipeline = format!("ingest-{workspace}-{}", src.name);
            let job = |state: &str| -> String {
                format!(
                    "SELECT finished_at, error, run_id FROM {s}.jobs WHERE pipeline = $1 AND state = '{state}' ORDER BY finished_at DESC NULLS LAST LIMIT 1"
                )
            };
            let ok_job = self
                .client
                .query_opt(&job("succeeded"), &[&pipeline])
                .map_err(db)?;
            let bad_job = self
                .client
                .query_opt(&job("failed"), &[&pipeline])
                .map_err(db)?;
            let landed = self
                .client
                .query_one(
                    &format!(
                        "SELECT (SELECT max(updated_at) FROM {s}.customer_records WHERE workspace = $1 AND source = $2),
                                (SELECT max(at) FROM {s}.customer_rejects WHERE workspace = $1 AND source = $2),
                                (SELECT count(*) FROM {s}.customer_rejects WHERE workspace = $1 AND source = $2 AND status = 'open')"
                    ),
                    &[&workspace, &src.name],
                )
                .map_err(db)?;
            let run_ok: Option<DateTime<Utc>> = ok_job.as_ref().and_then(|r| r.get(0));
            let run_bad: Option<DateTime<Utc>> = bad_job.as_ref().and_then(|r| r.get(0));
            let records_at: Option<DateTime<Utc>> = landed.get(0);
            let rejects_at: Option<DateTime<Utc>> = landed.get(1);
            let open_rejects: i64 = landed.get(2);
            let last_sync = [run_ok, records_at, rejects_at].into_iter().flatten().max();
            let test_failed = src.last_test.as_ref().is_some_and(|t| t["ok"] == false);
            // A failure counts while nothing has succeeded since it.
            let run_failing = run_bad.is_some_and(|b| run_ok.is_none_or(|ok| b > ok));
            let failing = run_failing || test_failed;
            let reason = if run_failing {
                bad_job.as_ref().and_then(|r| r.get::<_, Option<String>>(1)).map(|e| {
                    let mut e = e;
                    e.truncate(MAX_ERROR);
                    json!({"source": "run", "at": run_bad.map(|t| t.to_rfc3339()), "message": e})
                })
            } else if test_failed {
                Some(
                    json!({"source": "connection test", "at": src.last_test.as_ref().and_then(|t| t["at"].as_str()), "message": "the last connection test failed"}),
                )
            } else {
                None
            };
            let sla: Option<i32> = self
                .client
                .query_opt(
                    &format!("SELECT freshness_sla_hours FROM {s}.data_sources WHERE workspace = $1 AND name = $2"),
                    &[&workspace, &src.name],
                )
                .map_err(db)?
                .and_then(|r| r.get(0));
            let sla_hours = sla.map_or(STALE_AFTER_HOURS, i64::from);
            let health = state(src.paused, failing, last_sync, now, sla_hours);
            let overdue_hours = last_sync
                .filter(|_| health == "stale")
                .map(|at| (now - at).num_hours() - sla_hours);
            out.push(json!({
                "name": src.name,
                "state": health,
                "freshness_sla_hours": sla_hours,
                "sla_custom": sla.is_some(),
                "sla_breached": health == "stale",
                "overdue_hours": overdue_hours,
                "paused": src.paused,
                "last_sync_at": last_sync.map(|t| t.to_rfc3339()),
                "last_run_ok_at": run_ok.map(|t| t.to_rfc3339()),
                "last_run_failed_at": run_bad.map(|t| t.to_rfc3339()),
                "failure": reason,
                "open_failed_records": open_rejects,
                "last_test": src.last_test.as_ref().map(|t| json!({"at": t["at"], "ok": t["ok"]})),
                "stale_after_hours": sla_hours,
                "volume": self.volume_of(workspace, &src.name)?,
            }));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_follows_its_order_of_precedence() {
        let now = Utc::now();
        let fresh = Some(now - Duration::hours(1));
        let old = Some(now - Duration::hours(30));
        assert_eq!(state(true, true, fresh, now, 24), "paused");
        assert_eq!(state(false, true, fresh, now, 24), "failing");
        assert_eq!(state(false, false, None, now, 24), "never_synced");
        assert_eq!(state(false, false, old, now, 24), "stale");
        assert_eq!(state(false, false, fresh, now, 24), "healthy");
        // The same age is late under a tight SLA and fine under a loose one.
        assert_eq!(state(false, false, old, now, 48), "healthy");
        assert_eq!(state(false, false, fresh, now, 1), "healthy");
        assert_eq!(
            state(false, false, Some(now - Duration::hours(3)), now, 2),
            "stale"
        );
    }

    #[test]
    fn secret_references_are_found_anywhere_in_a_config() {
        let config = json!({"url": "secret://env/A", "nested": {"list": ["x", "secret://env/B"]}, "table": "t"});
        let mut refs = Vec::new();
        secret_refs(&config, &mut refs);
        refs.sort();
        assert_eq!(refs, ["secret://env/A", "secret://env/B"]);
    }
}
