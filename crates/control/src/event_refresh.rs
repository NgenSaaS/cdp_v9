//! Segments that follow events (E34-1).
//!
//! A segment with a behaviour condition (it counts events, or asks what someone did) changes
//! when events arrive, but is otherwise brought up to date only on its refresh schedule. A
//! workspace can ask for chosen segments to be re-evaluated soon after new events instead.
//!
//! This is a debounce, not a per-event evaluation. New events mark the workspace's chosen
//! segments dirty with one cheap statement. The scheduler pass evaluates a dirty segment when
//! at least `min_interval_seconds` (60 to 86,400) have passed since its last such evaluation, so
//! a burst of a million events costs one evaluation, and a segment is never evaluated more often
//! than that interval. An evaluation that moves members starts the audiences set to follow the
//! segment, as a scheduled one does.

use crate::customers::valid_workspace;
use crate::refresh::RefreshRun;
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("event refresh", message).with_code("PLAT-EVR-001")
}

impl Control {
    fn event_refresh_scope(
        &mut self,
        workspace: &str,
        segment: &str,
    ) -> Result<String, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(segment) {
            return Err(bad(
                "workspace and segment: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        Ok(self.s().to_owned())
    }

    /// Makes a segment follow events, at most once every `min_interval_seconds`.
    ///
    /// # Errors
    /// `PLAT-EVR-001` for a bad name, an interval outside 60 to 86,400 or an unknown segment.
    pub fn put_event_refresh(
        &mut self,
        workspace: &str,
        segment: &str,
        min_interval_seconds: i64,
        actor: &str,
    ) -> Result<(), Diagnostic> {
        let s = self.event_refresh_scope(workspace, segment)?;
        if !(60..=86_400).contains(&min_interval_seconds) {
            return Err(bad("min_interval_seconds: 60 to 86400"));
        }
        if self.segment(workspace, segment)?.is_none() {
            return Err(bad(format!("no segment '{segment}'")));
        }
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.event_refresh (workspace, segment, min_interval_seconds, updated_by)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (workspace, segment) DO UPDATE
                       SET min_interval_seconds = $3, updated_by = $4"
                ),
                &[&workspace, &segment, &i32::try_from(min_interval_seconds).unwrap_or(300), &actor],
            )
            .map_err(|e| db_error("save event refresh", &e))?;
        Ok(())
    }

    /// Stops a segment following events. Returns whether it did.
    ///
    /// # Errors
    /// `PLAT-EVR-001` for a bad name; a database diagnostic.
    pub fn remove_event_refresh(
        &mut self,
        workspace: &str,
        segment: &str,
    ) -> Result<bool, Diagnostic> {
        let s = self.event_refresh_scope(workspace, segment)?;
        let n = self
            .client
            .execute(
                &format!("DELETE FROM {s}.event_refresh WHERE workspace = $1 AND segment = $2"),
                &[&workspace, &segment],
            )
            .map_err(|e| db_error("remove event refresh", &e))?;
        Ok(n > 0)
    }

    /// The segments that follow events, with when each last ran.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn event_refreshes(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        let s = self.event_refresh_scope(workspace, "x")?;
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT segment, min_interval_seconds, dirty_since, last_run_at, last_status, last_error
                     FROM {s}.event_refresh WHERE workspace = $1 ORDER BY segment"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("list event refreshes", &e))?;
        let at = |r: &postgres::Row, i: usize| {
            r.get::<_, Option<DateTime<Utc>>>(i).map(|t| t.to_rfc3339())
        };
        Ok(rows
            .iter()
            .map(|r| {
                json!({
                    "segment": r.get::<_, String>(0), "min_interval_seconds": r.get::<_, i32>(1),
                    "waiting_since": at(r, 2), "last_run_at": at(r, 3),
                    "last_status": r.get::<_, Option<String>>(4), "last_error": r.get::<_, Option<String>>(5),
                })
            })
            .collect())
    }

    /// New events arrived in the workspace: marks its event-following segments dirty. Never
    /// fails the caller; the worst case is a refresh that waits for its next marking.
    pub(crate) fn mark_events_arrived(&mut self, workspace: &str) {
        let s = self.s().to_owned();
        let _ = self.client.execute(
            &format!(
                "UPDATE {s}.event_refresh SET dirty_since = now()
                 WHERE workspace = $1 AND dirty_since IS NULL"
            ),
            &[&workspace],
        );
    }

    /// Evaluates every dirty event-following segment whose interval has passed. Only the
    /// scheduler calls this.
    ///
    /// # Errors
    /// A database diagnostic while claiming. An evaluation that fails is recorded and returned
    /// in the result, not raised.
    pub fn run_event_refreshes(
        &mut self,
        now: DateTime<Utc>,
    ) -> Result<Vec<RefreshRun>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("run event refreshes", &e);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let claimed = self.client.query(
            &format!(
                "UPDATE {s}.event_refresh SET dirty_since = NULL, last_run_at = $1
                 WHERE dirty_since IS NOT NULL
                   AND (last_run_at IS NULL OR last_run_at + make_interval(secs => min_interval_seconds) <= $1)
                 RETURNING workspace, segment"
            ),
            &[&now],
        );
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        let claimed: Vec<(String, String)> = claimed
            .map_err(db)?
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        let mut runs = Vec::new();
        for (workspace, segment) in claimed {
            let outcome = self.evaluate_segment(&workspace, &segment);
            let error = outcome.as_ref().err().map(|e| e.message.clone());
            self.scope(&workspace)?;
            self.client
                .execute(
                    &format!(
                        "UPDATE {s}.event_refresh SET last_status = $3, last_error = $4
                         WHERE workspace = $1 AND segment = $2"
                    ),
                    &[
                        &workspace,
                        &segment,
                        &if error.is_some() {
                            "failed"
                        } else {
                            "succeeded"
                        },
                        &error,
                    ],
                )
                .map_err(db)?;
            if let Ok(result) = &outcome {
                runs.extend(self.sync_following(
                    &workspace,
                    &segment,
                    result,
                    "scheduler",
                    &format!("events-{segment}-{}", now.timestamp()),
                ));
            }
            runs.push(RefreshRun {
                workspace,
                kind: "segment".to_owned(),
                name: segment,
                error,
            });
        }
        Ok(runs)
    }
}
