//! Retention policies per data class (E30-5): how long each kind of data is kept, a run that
//! removes what is older, and a report of what each run removed.
//!
//! A policy names a class and a number of days. A run deletes rows older than that for the
//! workspace and records the counts, never a value. Classes that are append-only records (audit
//! log, consent history, identity decisions, segment and audience versions) are not offered:
//! the platform does not delete them. Event files already archived to Parquet are not touched;
//! erasure rewrites those, retention does not.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// One workspace's scheduled retention run: rows removed, or why it failed.
pub type ScheduledRun = (String, Result<i64, String>);

/// The longest a policy may keep data, in days.
pub const MAX_DAYS: i64 = 3650;
/// A scheduled run for a class waits at least this long after the last scheduled run.
pub const MIN_HOURS_BETWEEN_SCHEDULED_RUNS: i64 = 23;

/// A class of data and the tables and columns it covers: (table, time column).
/// A class: its name, a label, and the (table, time column) pairs it covers.
type Class = (
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
);

const CLASSES: [Class; 4] = [
    ("events", "Customer events", &[("customer_events", "ts")]),
    (
        "failed_rows",
        "Rows that failed ingestion (kept masked) and rejected stream messages",
        &[("customer_rejects", "at"), ("event_stream_rejects", "at")],
    ),
    (
        "warnings",
        "Ingestion warnings kept with a profile",
        &[("customer_warnings", "at")],
    ),
    (
        "history",
        "Profile and quality snapshots",
        &[
            ("profile_history", "taken_at"),
            ("quality_history", "taken_at"),
        ],
    ),
];

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("retention", message).with_code("PLAT-RET-001")
}

fn class_tables(class: &str) -> Option<&'static [(&'static str, &'static str)]> {
    CLASSES.iter().find(|c| c.0 == class).map(|c| c.2)
}

impl Control {
    /// Sets how long a class is kept in a workspace.
    ///
    /// # Errors
    /// `PLAT-RET-001` for an unknown class or days outside 1-3650.
    pub fn set_retention(
        &mut self,
        workspace: &str,
        class: &str,
        days: i64,
        actor: &str,
        now: DateTime<Utc>,
    ) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if class_tables(class).is_none() {
            return Err(bad(format!(
                "class: one of {}",
                CLASSES.iter().map(|c| c.0).collect::<Vec<_>>().join(", ")
            )));
        }
        if !(1..=MAX_DAYS).contains(&days) {
            return Err(bad(format!("days: 1-{MAX_DAYS}")));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("INSERT INTO {s}.retention_policies (workspace, class, days, updated_by, updated_at) VALUES ($1, $2, $3, $4, $5)
                          ON CONFLICT (workspace, class) DO UPDATE SET days = $3, updated_by = $4, updated_at = $5"),
                &[&workspace, &class, &i32::try_from(days).unwrap_or(i32::MAX), &actor, &now],
            )
            .map_err(|e| db_error("set retention", &e))?;
        Ok(())
    }

    /// Removes a policy: the class is kept without limit again.
    ///
    /// # Errors
    /// `PLAT-RET-001` when there is no such policy.
    pub fn clear_retention(&mut self, workspace: &str, class: &str) -> Result<(), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let n = self
            .client
            .execute(
                &format!("DELETE FROM {s}.retention_policies WHERE workspace = $1 AND class = $2"),
                &[&workspace, &class],
            )
            .map_err(|e| db_error("clear retention", &e))?;
        if n == 0 {
            return Err(bad(format!("no policy for {class}")));
        }
        Ok(())
    }

    /// The classes with their policy and last run, and the newest runs.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn retention(&mut self, workspace: &str, limit: i64) -> Result<Value, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("read retention", &e);
        let policies = self
            .client
            .query(
                &format!("SELECT class, days, updated_by, updated_at FROM {s}.retention_policies WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(db)?;
        let runs = self
            .client
            .query(
                &format!("SELECT id, class, at, cutoff, removed, dry_run, trigger, actor FROM {s}.retention_runs WHERE workspace = $1 ORDER BY id DESC LIMIT $2"),
                &[&workspace, &limit.clamp(1, 200)],
            )
            .map_err(db)?;
        let run_view = |r: &postgres::Row| {
            json!({
                "id": r.get::<_, i64>(0), "class": r.get::<_, String>(1),
                "at": r.get::<_, DateTime<Utc>>(2).to_rfc3339(), "cutoff": r.get::<_, DateTime<Utc>>(3).to_rfc3339(),
                "removed": r.get::<_, i64>(4), "dry_run": r.get::<_, bool>(5),
                "trigger": r.get::<_, String>(6), "actor": r.get::<_, String>(7),
            })
        };
        let classes: Vec<Value> = CLASSES
            .iter()
            .map(|(name, label, _)| {
                let p = policies.iter().find(|p| p.get::<_, String>(0) == *name);
                let last = runs
                    .iter()
                    .find(|r| r.get::<_, String>(1) == *name && !r.get::<_, bool>(5));
                json!({
                    "class": name, "label": label,
                    "days": p.map(|p| p.get::<_, i32>(1)),
                    "updated_by": p.map(|p| p.get::<_, String>(2)),
                    "updated_at": p.map(|p| p.get::<_, DateTime<Utc>>(3).to_rfc3339()),
                    "last_run": last.map(run_view),
                })
            })
            .collect();
        Ok(json!({"classes": classes, "runs": runs.iter().map(run_view).collect::<Vec<_>>()}))
    }

    /// Runs every policy of a workspace now (or counts what it would remove), and records one
    /// line per class.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn run_retention(
        &mut self,
        workspace: &str,
        dry_run: bool,
        trigger: &str,
        actor: &str,
        now: DateTime<Utc>,
    ) -> Result<Vec<Value>, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let policies = self
            .client
            .query(
                &format!("SELECT class, days FROM {s}.retention_policies WHERE workspace = $1 ORDER BY class"),
                &[&workspace],
            )
            .map_err(db("read policies"))?;
        let mut report = Vec::new();
        for p in policies {
            let (class, days): (String, i32) = (p.get(0), p.get(1));
            let Some(tables) = class_tables(&class) else {
                continue;
            };
            let cutoff = now - Duration::days(i64::from(days));
            let mut removed = 0_i64;
            let mut detail = serde_json::Map::new();
            for (table, column) in tables {
                let sql = if dry_run {
                    format!(
                        "SELECT count(*) FROM {s}.{table} WHERE workspace = $1 AND {column} < $2"
                    )
                } else {
                    format!(
                        "WITH gone AS (DELETE FROM {s}.{table} WHERE workspace = $1 AND {column} < $2 RETURNING 1) SELECT count(*) FROM gone"
                    )
                };
                let n: i64 = self
                    .client
                    .query_one(&sql, &[&workspace, &cutoff])
                    .map_err(db("apply retention"))?
                    .get(0);
                removed += n;
                detail.insert((*table).to_owned(), json!(n));
            }
            self.client
                .execute(
                    &format!("INSERT INTO {s}.retention_runs (workspace, class, at, cutoff, removed, dry_run, trigger, actor) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"),
                    &[&workspace, &class, &now, &cutoff, &removed, &dry_run, &trigger, &actor],
                )
                .map_err(db("record retention run"))?;
            report.push(json!({
                "class": class, "days": days, "cutoff": cutoff.to_rfc3339(),
                "removed": removed, "tables": detail, "dry_run": dry_run,
            }));
        }
        Ok(report)
    }

    /// Runs the policies of every workspace that has not had a scheduled run lately. Only the
    /// scheduler calls this. A failure in one workspace is returned with the others' counts.
    ///
    /// # Errors
    /// A database diagnostic while finding the workspaces.
    pub fn run_scheduled_retention(
        &mut self,
        now: DateTime<Utc>,
    ) -> Result<Vec<ScheduledRun>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("find retention policies", &e);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let found = self.client.query(
            &format!("SELECT DISTINCT p.workspace FROM {s}.retention_policies p
                      WHERE NOT EXISTS (SELECT 1 FROM {s}.retention_runs r WHERE r.workspace = p.workspace AND r.trigger = 'schedule' AND NOT r.dry_run AND r.at > $1)
                      ORDER BY 1"),
            &[&(now - Duration::hours(MIN_HOURS_BETWEEN_SCHEDULED_RUNS))],
        );
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        let mut out = Vec::new();
        for row in found.map_err(db)? {
            let workspace: String = row.get(0);
            let result = self
                .run_retention(&workspace, false, "schedule", "scheduler", now)
                .map(|r| r.iter().filter_map(|x| x["removed"].as_i64()).sum::<i64>())
                .map_err(|e| e.message);
            out.push((workspace, result));
        }
        Ok(out)
    }
}
