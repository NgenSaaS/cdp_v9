//! Scheduled erasure (E16-9): a request to erase a customer once a grace period has passed.
//!
//! An erasure is still a decision someone takes: the request is made by an admin who repeats the
//! id and gives a reason, and it can be cancelled until it runs. What the schedule adds is the
//! waiting period (a customer who asked to be forgotten and may change their mind, or a
//! retention rule that says "30 days after closing the account"). When the request falls due the
//! scheduler runs the same [`Control::erase_customer`] an admin would, as `scheduler:<requester>`.
//!
//! The request keeps the id only while it is pending; running or cancelling it clears the id, so
//! a finished request holds a hash, like the erasure log.

use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

/// The longest wait a request may ask for, in days.
pub const MAX_DAYS: i64 = 365;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("erasure request", message).with_code("PLAT-ERA-002")
}

fn hash(workspace: &str, id: &str) -> String {
    let mut h = Sha256::new();
    h.update(workspace.as_bytes());
    h.update([0]);
    h.update(id.as_bytes());
    let mut out = String::with_capacity(64);
    for b in h.finalize() {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// What the scheduler did with one request.
#[derive(Debug)]
pub struct DueErasure {
    pub workspace: String,
    pub request: i64,
    /// The erasure record, or why there is none.
    pub outcome: Result<i64, String>,
}

impl Control {
    /// Queues an erasure for `now + after_days`.
    ///
    /// # Errors
    /// `PLAT-ERA-002` for a bad workspace, a confirmation that is not the id, a reason under 8
    /// characters, a wait outside 1-365 days, or a customer already queued;
    /// `PLAT-CTL-003` when there is no such customer.
    #[allow(clippy::too_many_arguments)] // the same fields the erase call takes, plus the wait
    pub fn schedule_erasure(
        &mut self,
        workspace: &str,
        id: &str,
        confirm: &str,
        actor: &str,
        reason: &str,
        after_days: i64,
        now: DateTime<Utc>,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if confirm != id {
            return Err(bad("confirm: repeat the customer id to confirm"));
        }
        if reason.trim().chars().count() < 8 {
            return Err(bad("reason: at least 8 characters"));
        }
        if !(1..=MAX_DAYS).contains(&after_days) {
            return Err(bad(format!("after_days: 1-{MAX_DAYS}")));
        }
        self.scope(workspace)?;
        let survivor = self
            .resolve_alias(workspace, id)?
            .unwrap_or_else(|| id.to_owned());
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let exists = self
            .client
            .query_opt(
                &format!(
                    "SELECT 1 FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = $2"
                ),
                &[&workspace, &survivor],
            )
            .map_err(db("find customer"))?;
        if exists.is_none() {
            return Err(
                Diagnostic::invalid("erasure request", format!("no customer {id}"))
                    .with_code("PLAT-CTL-003"),
            );
        }
        let subject = hash(workspace, id);
        let queued = self
            .client
            .query_opt(
                &format!("SELECT id FROM {s}.erasure_requests WHERE workspace = $1 AND subject_hash = $2 AND state = 'pending'"),
                &[&workspace, &subject],
            )
            .map_err(db("find queued request"))?;
        if let Some(row) = queued {
            return Err(bad(format!(
                "request {} already queues this customer: cancel it first to change the date",
                row.get::<_, i64>(0)
            )));
        }
        let due = now + Duration::days(after_days);
        let row = self
            .client
            .query_one(
                &format!("INSERT INTO {s}.erasure_requests (workspace, subject_hash, customer_id, reason, requested_by, requested_at, due_at) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id"),
                &[&workspace, &subject, &id, &reason.trim(), &actor, &now, &due],
            )
            .map_err(db("queue erasure"))?;
        Ok(
            json!({"request_id": row.get::<_, i64>(0), "due_at": due.to_rfc3339(), "subject": subject}),
        )
    }

    /// The workspace's requests, newest first. The customer id is never returned.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn erasure_requests(
        &mut self,
        workspace: &str,
        limit: i64,
    ) -> Result<Vec<Value>, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT id, subject_hash, reason, requested_by, requested_at, due_at, state, erasure_id, note, finished_at FROM {s}.erasure_requests WHERE workspace = $1 ORDER BY id DESC LIMIT $2"),
                &[&workspace, &limit.clamp(1, 200)],
            )
            .map_err(|e| db_error("list erasure requests", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let at = |i: usize| r.get::<_, DateTime<Utc>>(i).to_rfc3339();
                json!({
                    "id": r.get::<_, i64>(0), "subject": r.get::<_, String>(1),
                    "reason": r.get::<_, String>(2), "requested_by": r.get::<_, String>(3),
                    "requested_at": at(4), "due_at": at(5), "state": r.get::<_, String>(6),
                    "erasure_id": r.get::<_, Option<i64>>(7), "note": r.get::<_, Option<String>>(8),
                    "finished_at": r.get::<_, Option<DateTime<Utc>>>(9).map(|t| t.to_rfc3339()),
                })
            })
            .collect())
    }

    /// Cancels a pending request and forgets the id it held.
    ///
    /// # Errors
    /// `PLAT-ERA-002` when the request is not pending (it ran, or was cancelled);
    /// `PLAT-CTL-003` when there is no such request.
    pub fn cancel_erasure_request(
        &mut self,
        workspace: &str,
        request: i64,
        actor: &str,
        now: DateTime<Utc>,
    ) -> Result<(), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let note = format!("cancelled by {actor}");
        let n = self
            .client
            .execute(
                &format!("UPDATE {s}.erasure_requests SET state = 'cancelled', customer_id = NULL, note = $3, finished_at = $4 WHERE workspace = $1 AND id = $2 AND state = 'pending'"),
                &[&workspace, &request, &note, &now],
            )
            .map_err(|e| db_error("cancel erasure request", &e))?;
        if n == 1 {
            return Ok(());
        }
        let known = self
            .client
            .query_opt(
                &format!("SELECT state FROM {s}.erasure_requests WHERE workspace = $1 AND id = $2"),
                &[&workspace, &request],
            )
            .map_err(|e| db_error("find erasure request", &e))?;
        Err(match known {
            None => Diagnostic::invalid("erasure request", format!("no request {request}"))
                .with_code("PLAT-CTL-003"),
            Some(r) => bad(format!(
                "request {request} is {}, not pending",
                r.get::<_, String>(0)
            )),
        })
    }

    /// Runs every request that has fallen due, in every workspace. Only the scheduler calls this.
    /// A customer already gone counts as done; any other failure leaves the request `failed`
    /// with the reason, so it is not retried silently.
    ///
    /// # Errors
    /// A database diagnostic while finding the requests.
    pub fn run_due_erasures(&mut self, now: DateTime<Utc>) -> Result<Vec<DueErasure>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("find due erasures", &e);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let due = self.client.query(
            &format!("SELECT workspace, id, customer_id, reason, requested_by FROM {s}.erasure_requests WHERE state = 'pending' AND due_at <= $1 ORDER BY due_at, id"),
            &[&now],
        );
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        let mut done = Vec::new();
        for r in due.map_err(db)? {
            let (workspace, request) = (r.get::<_, String>(0), r.get::<_, i64>(1));
            let id: String = r.get::<_, Option<String>>(2).unwrap_or_default();
            let by = r.get::<_, String>(4);
            let result = self.erase_customer(
                &workspace,
                &id,
                &id,
                &format!("scheduler:{by}"),
                &format!("scheduled erasure {request}: {}", r.get::<_, String>(3)),
            );
            let (state, erasure, note) = match &result {
                Ok(v) => ("done", v["erasure_id"].as_i64(), None),
                Err(e) if e.code == "PLAT-CTL-003" => (
                    "done",
                    None,
                    Some("the customer was already gone".to_owned()),
                ),
                Err(e) => ("failed", None, Some(e.message.clone())),
            };
            self.scope(&workspace)?;
            self.client
                .execute(
                    &format!("UPDATE {s}.erasure_requests SET state = $3, erasure_id = $4, note = $5, customer_id = NULL, finished_at = $6 WHERE workspace = $1 AND id = $2"),
                    &[&workspace, &request, &state, &erasure, &note, &now],
                )
                .map_err(|e| db_error("record scheduled erasure", &e))?;
            done.push(DueErasure {
                workspace,
                request,
                outcome: match result {
                    Ok(v) => v["erasure_id"]
                        .as_i64()
                        .ok_or_else(|| "no erasure record".to_owned()),
                    Err(e) => Err(e.message),
                },
            });
        }
        Ok(done)
    }
}
