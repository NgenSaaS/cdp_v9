//! Scheduled refresh of segments, audiences and traits (E18/E25/E27): a segment is
//! re-evaluated, a trait recomputed, or an audience synced, on a cron schedule, and what each run
//! did stays on the schedule row.
//!
//! The scheduler process calls [`Control::run_due_refreshes`]. A run is claimed
//! (its next fire time is moved on) before it starts, so two schedulers never
//! run the same refresh; if the process dies mid-run, that fire is lost and the
//! next one happens on time.

use crate::customers::valid_workspace;
use crate::schedule::next_fire;
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The shortest gap allowed between two fires. A refresh evaluates a whole
/// segment, so a schedule that fires every minute would only queue work.
const MIN_GAP_SECONDS: i64 = 300;
/// Minutes after which a claimed refresh that never finished is run again.
const STALE_MINUTES: i64 = 30;

/// Refreshes claimed by one pass.
const BATCH: i64 = 20;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("refresh", message).with_code("PLAT-SCH-001")
}

/// A due refresh taken by a pass: workspace, kind, name and the fire time it was for.
type Claim = (String, String, String, DateTime<Utc>);

/// One refresh that ran.
#[derive(Debug, PartialEq, Eq)]
pub struct RefreshRun {
    pub workspace: String,
    pub kind: String,
    pub name: String,
    pub error: Option<String>,
}

const COLUMNS: &str = "workspace, kind, name, cron, timezone, enabled, next_fire_at, last_run_at, last_status, last_error";

fn view(r: &postgres::Row) -> Value {
    let at = |i: usize| r.get::<_, Option<DateTime<Utc>>>(i).map(|t| t.to_rfc3339());
    json!({
        "kind": r.get::<_, String>(1), "name": r.get::<_, String>(2),
        "cron": r.get::<_, String>(3), "timezone": r.get::<_, String>(4),
        "enabled": r.get::<_, bool>(5), "next_fire_at": at(6),
        "last_run_at": at(7), "last_status": r.get::<_, Option<String>>(8),
        "last_error": r.get::<_, Option<String>>(9),
    })
}

impl Control {
    /// Sets or replaces the refresh schedule of a segment or audience.
    ///
    /// # Errors
    /// `PLAT-SCH-001` for a bad workspace, kind, name, cron expression, time
    /// zone or a schedule that fires more often than every five minutes;
    /// `PLAT-CTL-003` when the segment or audience does not exist.
    pub fn put_refresh_schedule(
        &mut self,
        workspace: &str,
        kind: &str,
        name: &str,
        cron: &str,
        timezone: &str,
        enabled: bool,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(name) {
            return Err(bad(
                "workspace and name: lower-case letters, digits, '-' or '_'",
            ));
        }
        let exists = match kind {
            "segment" => self.segment(workspace, name)?.is_some(),
            "audience" => self.audience(workspace, name)?.is_some(),
            "trait" => self.get_trait(workspace, name).is_ok(),
            _ => return Err(bad("kind: segment, audience or trait")),
        };
        if !exists {
            return Err(
                Diagnostic::invalid("refresh", format!("no {kind} named '{name}'"))
                    .with_code("PLAT-CTL-003"),
            );
        }
        let now = Utc::now();
        let first = next_fire(cron, timezone, now)?;
        let second = next_fire(cron, timezone, first)?;
        if second - first < Duration::seconds(MIN_GAP_SECONDS) {
            return Err(bad("a refresh may run at most every 5 minutes"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let row = self
            .client
            .query_one(
                &format!(
                    "INSERT INTO {s}.refresh_schedules (workspace, kind, name, cron, timezone, enabled, next_fire_at)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)
                     ON CONFLICT (workspace, kind, name) DO UPDATE
                       SET cron = $4, timezone = $5, enabled = $6, next_fire_at = $7
                     RETURNING {COLUMNS}"
                ),
                &[&workspace, &kind, &name, &cron, &timezone, &enabled, &first],
            )
            .map_err(|e| db_error("save refresh schedule", &e))?;
        Ok(view(&row))
    }

    /// Removes a refresh schedule; the segment or audience is untouched.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when there is no such schedule.
    pub fn delete_refresh_schedule(
        &mut self,
        workspace: &str,
        kind: &str,
        name: &str,
    ) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(name) {
            return Err(bad(
                "workspace and name: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let n = self
            .client
            .execute(
                &format!("DELETE FROM {s}.refresh_schedules WHERE workspace = $1 AND kind = $2 AND name = $3"),
                &[&workspace, &kind, &name],
            )
            .map_err(|e| db_error("delete refresh schedule", &e))?;
        if n == 0 {
            return Err(
                Diagnostic::invalid("refresh", format!("no schedule for {kind} '{name}'"))
                    .with_code("PLAT-CTL-003"),
            );
        }
        Ok(())
    }

    /// The refresh schedules of a workspace.
    ///
    /// # Errors
    /// `PLAT-SCH-001` for a bad workspace; a database diagnostic.
    pub fn refresh_schedules(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT {COLUMNS} FROM {s}.refresh_schedules WHERE workspace = $1 ORDER BY kind, name"),
                &[&workspace],
            )
            .map_err(|e| db_error("list refresh schedules", &e))?;
        Ok(rows.iter().map(view).collect())
    }

    /// Runs every refresh due by `now`. Only the scheduler calls this.
    ///
    /// # Errors
    /// A database diagnostic while claiming. A refresh that fails is recorded
    /// on its schedule and returned in the result, not raised.
    pub fn run_due_refreshes(&mut self, now: DateTime<Utc>) -> Result<Vec<RefreshRun>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("run refreshes", &e);
        // The scheduler is the one caller that reads every workspace's schedules.
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let claimed = self.claim_refreshes(&s, now);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        let mut runs = Vec::new();
        for (workspace, kind, name, fire) in claimed? {
            let mut evaluated: Option<Value> = None;
            let outcome = match kind.as_str() {
                "segment" => self.evaluate_segment(&workspace, &name).map(|result| {
                    evaluated = Some(result);
                }),
                "trait" => self.compute_trait(&workspace, &name).map(|_| ()),
                _ => self
                    .sync_audience(
                        &workspace,
                        &name,
                        "scheduler",
                        Some(&format!("schedule-{}", fire.timestamp())),
                    )
                    .map(|_| ()),
            };
            let error = outcome.err().map(|e| e.message);
            self.scope(&workspace)?;
            self.client
                .execute(
                    &format!(
                        "UPDATE {s}.refresh_schedules SET last_run_at = $4, last_status = $5, last_error = $6, running_since = NULL
                         WHERE workspace = $1 AND kind = $2 AND name = $3"
                    ),
                    &[
                        &workspace, &kind, &name, &now,
                        &if error.is_some() { "failed" } else { "succeeded" },
                        &error,
                    ],
                )
                .map_err(db)?;
            // A segment whose membership moved starts the audiences set to follow it.
            if let Some(result) = &evaluated {
                runs.extend(self.sync_following(
                    &workspace,
                    &name,
                    result,
                    "scheduler",
                    &format!("trigger-{name}-{}", fire.timestamp()),
                ));
            }
            runs.push(RefreshRun {
                workspace,
                kind,
                name,
                error,
            });
        }
        // Segments that follow events (E34-1) run in the same pass.
        runs.extend(self.run_event_refreshes(now)?);
        Ok(runs)
    }

    /// After a segment was evaluated: when members entered or left, syncs each audience of the
    /// segment that is set to follow it (E28-9). `key` makes a repeat of the same pass harmless.
    /// Returns the audiences that were synced, with the reason for any that failed.
    pub fn sync_following(
        &mut self,
        workspace: &str,
        segment: &str,
        evaluated: &Value,
        actor: &str,
        key: &str,
    ) -> Vec<RefreshRun> {
        let moved = ["entered", "exited"]
            .iter()
            .any(|k| evaluated[*k].as_i64().unwrap_or(0) > 0);
        if !moved {
            return Vec::new();
        }
        let audiences = self
            .audiences_following(workspace, segment)
            .unwrap_or_default();
        audiences
            .into_iter()
            .map(|audience| {
                let outcome = self.sync_audience(workspace, &audience, actor, Some(key));
                RefreshRun {
                    workspace: workspace.to_owned(),
                    kind: "audience".to_owned(),
                    name: audience,
                    error: outcome.err().map(|e| e.message),
                }
            })
            .collect()
    }

    /// The audiences of a segment that are set to be synced after the segment changes (E28-9).
    fn audiences_following(
        &mut self,
        workspace: &str,
        segment: &str,
    ) -> Result<Vec<String>, Diagnostic> {
        let s = self.s().to_owned();
        self.scope(workspace)?;
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT name FROM {s}.audiences
                     WHERE workspace = $1 AND segment = $2 AND destination @> '{{\"sync_after_segment\": true}}'
                     ORDER BY name"
                ),
                &[&workspace, &segment],
            )
            .map_err(|e| db_error("find following audiences", &e))?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// Takes the due schedules and moves each one's next fire time past `now`.
    fn claim_refreshes(&mut self, s: &str, now: DateTime<Utc>) -> Result<Vec<Claim>, Diagnostic> {
        let db = |e: postgres::Error| db_error("claim refreshes", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        let due = tx
            .query(
                &format!(
                    "SELECT workspace, kind, name, cron, timezone, LEAST(next_fire_at, running_since, $1) FROM {s}.refresh_schedules
                     WHERE enabled AND (next_fire_at <= $1 OR running_since <= $1 - interval '{STALE_MINUTES} minutes')
                     ORDER BY next_fire_at
                     LIMIT {BATCH} FOR UPDATE SKIP LOCKED"
                ),
                &[&now],
            )
            .map_err(db)?;
        let mut claimed = Vec::new();
        for r in due {
            let (workspace, kind, name): (String, String, String) = (r.get(0), r.get(1), r.get(2));
            let fire: DateTime<Utc> = r.get(5);
            // One run for however many fires were missed.
            let next = next_fire(r.get(3), r.get(4), now)?;
            tx.execute(
                &format!(
                    "UPDATE {s}.refresh_schedules SET next_fire_at = GREATEST(next_fire_at, $4), running_since = $5 WHERE workspace = $1 AND kind = $2 AND name = $3"
                ),
                &[&workspace, &kind, &name, &next, &now],
            )
            .map_err(db)?;
            claimed.push((workspace, kind, name, fire));
        }
        tx.commit().map_err(db)?;
        Ok(claimed)
    }
}
