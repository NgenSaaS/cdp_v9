//! The tracking plan (E31-3): the events the business expects and the fields each must carry,
//! checked when events arrive.
//!
//! Each workspace has a mode. `off` (the default) checks nothing. `warn` stores every event and
//! counts what breaks the plan. `enforce` refuses a batch that breaks it, with a line for each
//! event, and counts that too. A plan with no events plans nothing, so nothing is unplanned.
//! Counts hold event type and field names only, never a value.

use crate::customers::valid_workspace;
use crate::events::EventInput;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The most fields one event may require.
pub const MAX_REQUIRED: usize = 50;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("tracking plan", message).with_code("PLAT-TRK-001")
}

fn valid_field(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

/// What is wrong with one event against a plan: `unplanned`, or `missing:<field>` for each
/// required field that is absent or null. `plan` maps event type to required fields.
#[must_use]
pub fn problems(plan: &BTreeMap<String, Vec<String>>, event: &EventInput) -> Vec<String> {
    if plan.is_empty() {
        return Vec::new();
    }
    let Some(required) = plan.get(&event.kind) else {
        return vec!["unplanned".to_owned()];
    };
    required
        .iter()
        .filter(|f| event.properties.get(f.as_str()).is_none_or(Value::is_null))
        .map(|f| format!("missing:{f}"))
        .collect()
}

impl Control {
    /// Sets the mode of a workspace's tracking plan.
    ///
    /// # Errors
    /// `PLAT-TRK-001` for a bad mode.
    pub fn set_tracking_mode(
        &mut self,
        workspace: &str,
        mode: &str,
        actor: &str,
    ) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !["off", "warn", "enforce"].contains(&mode) {
            return Err(bad("mode: off, warn or enforce"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("INSERT INTO {s}.tracking_settings (workspace, mode, updated_by, updated_at) VALUES ($1, $2, $3, now())
                          ON CONFLICT (workspace) DO UPDATE SET mode = $2, updated_by = $3, updated_at = now()"),
                &[&workspace, &mode, &actor],
            )
            .map_err(|e| db_error("set tracking mode", &e))?;
        Ok(())
    }

    /// Plans one event type: the fields it must carry.
    ///
    /// # Errors
    /// `PLAT-TRK-001` for a bad event type or field.
    pub fn put_tracked_event(
        &mut self,
        workspace: &str,
        kind: &str,
        required: &[String],
        actor: &str,
    ) -> Result<(), Diagnostic> {
        if !crate::events::valid_kind(kind) {
            return Err(bad("event type: not a valid event type"));
        }
        if required.len() > MAX_REQUIRED || required.iter().any(|f| !valid_field(f)) {
            return Err(bad(format!(
                "required: up to {MAX_REQUIRED} field names of letters, digits, '_', '-' or '.'"
            )));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("INSERT INTO {s}.tracking_plan (workspace, kind, required, updated_by, updated_at) VALUES ($1, $2, $3, $4, now())
                          ON CONFLICT (workspace, kind) DO UPDATE SET required = $3, updated_by = $4, updated_at = now()"),
                &[&workspace, &kind, &required, &actor],
            )
            .map_err(|e| db_error("plan event", &e))?;
        Ok(())
    }

    /// Removes an event type from the plan.
    ///
    /// # Errors
    /// `PLAT-TRK-001` when it is not planned.
    pub fn remove_tracked_event(&mut self, workspace: &str, kind: &str) -> Result<(), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let n = self
            .client
            .execute(
                &format!("DELETE FROM {s}.tracking_plan WHERE workspace = $1 AND kind = $2"),
                &[&workspace, &kind],
            )
            .map_err(|e| db_error("remove planned event", &e))?;
        if n == 0 {
            return Err(bad(format!("{kind} is not in the plan")));
        }
        Ok(())
    }

    /// The mode, the planned events and the counts of what broke the plan.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn tracking_plan(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        let (mode, plan) = self.load_plan(workspace)?;
        let s = self.s().to_owned();
        let violations = self
            .client
            .query(
                &format!("SELECT kind, problem, seen, refused, first_at, last_at FROM {s}.tracking_violations WHERE workspace = $1 ORDER BY last_at DESC LIMIT 200"),
                &[&workspace],
            )
            .map_err(|e| db_error("read violations", &e))?
            .iter()
            .map(|r| {
                json!({
                    "event": r.get::<_, String>(0), "problem": r.get::<_, String>(1),
                    "seen": r.get::<_, i64>(2), "refused": r.get::<_, i64>(3),
                    "first_at": r.get::<_, DateTime<Utc>>(4).to_rfc3339(), "last_at": r.get::<_, DateTime<Utc>>(5).to_rfc3339(),
                })
            })
            .collect::<Vec<_>>();
        let events: Vec<Value> = plan
            .iter()
            .map(|(k, r)| json!({"event": k, "required": r}))
            .collect();
        Ok(json!({"mode": mode, "events": events, "violations": violations}))
    }

    fn load_plan(
        &mut self,
        workspace: &str,
    ) -> Result<(String, BTreeMap<String, Vec<String>>), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("read tracking plan", &e);
        let mode: String = self
            .client
            .query_opt(
                &format!("SELECT mode FROM {s}.tracking_settings WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(db)?
            .map_or_else(|| "off".to_owned(), |r| r.get(0));
        let plan = self
            .client
            .query(
                &format!("SELECT kind, required FROM {s}.tracking_plan WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(db)?
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, Vec<String>>(1)))
            .collect();
        Ok((mode, plan))
    }

    /// Checks a batch against the plan. In `warn` the counts are updated and nothing is refused;
    /// in `enforce` the same, and a line for each event that breaks the plan is returned.
    pub(crate) fn check_tracking(
        &mut self,
        workspace: &str,
        events: &[EventInput],
    ) -> Result<Vec<String>, Diagnostic> {
        let s = self.s().to_owned();
        let mode_row = self
            .client
            .query_opt(
                &format!("SELECT mode FROM {s}.tracking_settings WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(|e| db_error("read tracking mode", &e))?;
        let mode: String = mode_row.map_or_else(|| "off".to_owned(), |r| r.get(0));
        if mode == "off" {
            return Ok(Vec::new());
        }
        let (_, plan) = self.load_plan(workspace)?;
        let enforce = mode == "enforce";
        let mut counts: BTreeMap<(String, String), i64> = BTreeMap::new();
        let mut lines = Vec::new();
        for (i, e) in events.iter().enumerate() {
            let found = problems(&plan, e);
            if !found.is_empty() {
                lines.push(format!("events[{i}] {}: {}", e.kind, found.join(", ")));
            }
            for p in found {
                *counts.entry((e.kind.clone(), p)).or_insert(0) += 1;
            }
        }
        for ((kind, problem), n) in counts {
            let refused = if enforce { n } else { 0 };
            self.client
                .execute(
                    &format!("INSERT INTO {s}.tracking_violations (workspace, kind, problem, seen, refused) VALUES ($1, $2, $3, $4, $5)
                              ON CONFLICT (workspace, kind, problem) DO UPDATE SET seen = {s}.tracking_violations.seen + $4, refused = {s}.tracking_violations.refused + $5, last_at = now()"),
                    &[&workspace, &kind, &problem, &n, &refused],
                )
                .map_err(|e| db_error("count plan breaks", &e))?;
        }
        Ok(if enforce { lines } else { Vec::new() })
    }
}
