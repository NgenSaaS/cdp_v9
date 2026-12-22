//! Data subject requests (E30-1 to E30-3): a person asks to see what is held about them, or to
//! be erased. A request is taken in, approved or rejected by a person, given a due date, and
//! finished with evidence.
//!
//! * `access`: once approved, [`Control::subject_access_file`] builds one document with everything
//!   held about the person and stores only its SHA-256 on the request, never the content.
//! * `erasure`: once approved, the request queues the existing scheduled erasure (E16-9), so the
//!   grace period, the cancel path and the erasure log all apply unchanged.
//!
//! The customer id is kept on a request only while it is open; finishing, rejecting or cancelling
//! it clears the id and leaves the hash, like the erasure log.

use crate::customers::valid_workspace;
use crate::events::EventQuery;
use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

/// The default time allowed to answer a request, in days.
pub const DEFAULT_DAYS: i64 = 30;
/// The longest time a request may be given, in days.
pub const MAX_DAYS: i64 = 90;
/// Events listed in an access file, newest first.
pub const EVENT_LIMIT: i64 = 1000;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("subject request", message).with_code("PLAT-SUBJ-001")
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn subject_hash(workspace: &str, id: &str) -> String {
    let mut h = Sha256::new();
    h.update(workspace.as_bytes());
    h.update([0]);
    h.update(id.as_bytes());
    hex(&h.finalize())
}

/// Whole days from `now` to `due`, negative once it has passed.
fn days_left(due: DateTime<Utc>, now: DateTime<Utc>) -> i64 {
    (due - now).num_seconds().div_euclid(86_400)
}

impl Control {
    /// Takes in a request.
    ///
    /// # Errors
    /// `PLAT-SUBJ-001` for a bad kind, reason or due time, or a second open request for the same
    /// person and kind; `PLAT-CTL-003` when there is no such customer.
    #[allow(clippy::too_many_arguments)]
    pub fn create_subject_request(
        &mut self,
        workspace: &str,
        kind: &str,
        id: &str,
        actor: &str,
        reason: &str,
        due_days: Option<i64>,
        now: DateTime<Utc>,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !matches!(kind, "access" | "erasure") {
            return Err(bad("kind: access or erasure"));
        }
        if reason.trim().chars().count() < 8 {
            return Err(bad(
                "reason: at least 8 characters (say how the request arrived)",
            ));
        }
        let days = due_days.unwrap_or(DEFAULT_DAYS);
        if !(1..=MAX_DAYS).contains(&days) {
            return Err(bad(format!("due_days: 1-{MAX_DAYS}")));
        }
        self.scope(workspace)?;
        let survivor = self
            .resolve_alias(workspace, id)?
            .unwrap_or_else(|| id.to_owned());
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        if self
            .client
            .query_opt(
                &format!(
                    "SELECT 1 FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = $2"
                ),
                &[&workspace, &survivor],
            )
            .map_err(db("find customer"))?
            .is_none()
        {
            return Err(
                Diagnostic::invalid("subject request", format!("no customer {id}"))
                    .with_code("PLAT-CTL-003"),
            );
        }
        let subject = subject_hash(workspace, id);
        if let Some(row) = self
            .client
            .query_opt(
                &format!("SELECT id FROM {s}.subject_requests WHERE workspace = $1 AND subject_hash = $2 AND kind = $3 AND state IN ('pending', 'approved')"),
                &[&workspace, &subject, &kind],
            )
            .map_err(db("find open request"))?
        {
            return Err(bad(format!(
                "request {} for this person is still open",
                row.get::<_, i64>(0)
            )));
        }
        let due = now + Duration::days(days);
        let row = self
            .client
            .query_one(
                &format!("INSERT INTO {s}.subject_requests (workspace, kind, subject_hash, customer_id, reason, requested_by, requested_at, due_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id"),
                &[&workspace, &kind, &subject, &id, &reason.trim(), &actor, &now, &due],
            )
            .map_err(db("take in request"))?;
        Ok(
            json!({"id": row.get::<_, i64>(0), "kind": kind, "due_at": due.to_rfc3339(), "subject": subject}),
        )
    }

    /// The workspace's requests, newest first, with the days left and whether each is overdue.
    /// The customer id is never returned.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn subject_requests(
        &mut self,
        workspace: &str,
        limit: i64,
        now: DateTime<Utc>,
    ) -> Result<Value, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT r.id, r.kind, r.subject_hash, r.reason, r.requested_by, r.requested_at, r.due_at, r.state, r.decided_by, r.decided_at, r.note, r.evidence_checksum, r.finished_at, e.state
                          FROM {s}.subject_requests r LEFT JOIN {s}.erasure_requests e ON e.id = r.erasure_request_id
                          WHERE r.workspace = $1 ORDER BY r.id DESC LIMIT $2"),
                &[&workspace, &limit.clamp(1, 200)],
            )
            .map_err(|e| db_error("list subject requests", &e))?;
        let mut overdue = 0_i64;
        let mut open = 0_i64;
        let list: Vec<Value> = rows
            .iter()
            .map(|r| {
                let at = |i: usize| r.get::<_, DateTime<Utc>>(i);
                let opt = |i: usize| r.get::<_, Option<DateTime<Utc>>>(i).map(|t| t.to_rfc3339());
                let state: String = r.get(7);
                let is_open = matches!(state.as_str(), "pending" | "approved");
                let left = days_left(at(6), now);
                let late = is_open && at(6) < now;
                open += i64::from(is_open);
                overdue += i64::from(late);
                json!({
                    "id": r.get::<_, i64>(0), "kind": r.get::<_, String>(1), "subject": r.get::<_, String>(2),
                    "reason": r.get::<_, String>(3), "requested_by": r.get::<_, String>(4),
                    "requested_at": at(5).to_rfc3339(), "due_at": at(6).to_rfc3339(), "state": state,
                    "days_left": if is_open { json!(left) } else { Value::Null }, "overdue": late,
                    "decided_by": r.get::<_, Option<String>>(8), "decided_at": opt(9),
                    "note": r.get::<_, Option<String>>(10), "evidence_checksum": r.get::<_, Option<String>>(11),
                    "finished_at": opt(12), "erasure_state": r.get::<_, Option<String>>(13),
                })
            })
            .collect();
        Ok(json!({"requests": list, "open": open, "overdue": overdue}))
    }

    /// Approves or rejects a pending request. Where `second_approver` is set, the person who took
    /// the request in cannot decide it. Approving an erasure queues it with a one-day wait.
    ///
    /// # Errors
    /// `PLAT-SUBJ-001` when the request is not pending or the same person tries to approve it;
    /// `PLAT-CTL-003` when there is no such request.
    #[allow(clippy::too_many_arguments)]
    pub fn decide_subject_request(
        &mut self,
        workspace: &str,
        request: i64,
        approve: bool,
        actor: &str,
        note: Option<&str>,
        second_approver: bool,
        now: DateTime<Utc>,
    ) -> Result<Value, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let row = self
            .client
            .query_opt(
                &format!("SELECT kind, state, requested_by, customer_id, reason FROM {s}.subject_requests WHERE workspace = $1 AND id = $2"),
                &[&workspace, &request],
            )
            .map_err(db("find request"))?
            .ok_or_else(|| {
                Diagnostic::invalid("subject request", format!("no request {request}"))
                    .with_code("PLAT-CTL-003")
            })?;
        let (kind, state, by): (String, String, String) = (row.get(0), row.get(1), row.get(2));
        let (customer, reason): (Option<String>, String) = (row.get(3), row.get(4));
        if state != "pending" {
            return Err(bad(format!("request {request} is {state}, not pending")));
        }
        if approve && second_approver && by == actor {
            return Err(bad(
                "a second person must approve this request: the person who took it in cannot (CDP_REQUIRE_SECOND_APPROVER)",
            ));
        }
        let note = note.map(str::trim).filter(|n| !n.is_empty());
        if !approve {
            self.client
                .execute(
                    &format!("UPDATE {s}.subject_requests SET state = 'rejected', customer_id = NULL, decided_by = $3, decided_at = $4, note = $5, finished_at = $4 WHERE workspace = $1 AND id = $2"),
                    &[&workspace, &request, &actor, &now, &note],
                )
                .map_err(db("reject request"))?;
            return Ok(json!({"id": request, "state": "rejected"}));
        }
        let mut erasure: Option<i64> = None;
        if kind == "erasure" {
            let id = customer.ok_or_else(|| bad("the request no longer holds a customer"))?;
            let queued = self.schedule_erasure(
                workspace,
                &id,
                &id,
                actor,
                &format!("request {request}: {reason}"),
                1,
                now,
            )?;
            erasure = queued["request_id"].as_i64();
        }
        self.client
            .execute(
                &format!("UPDATE {s}.subject_requests SET state = 'approved', decided_by = $3, decided_at = $4, note = $5, erasure_request_id = $6 WHERE workspace = $1 AND id = $2"),
                &[&workspace, &request, &actor, &now, &note, &erasure],
            )
            .map_err(db("approve request"))?;
        Ok(json!({"id": request, "state": "approved", "erasure_request_id": erasure}))
    }

    /// Cancels an open request and forgets the customer id it held.
    ///
    /// # Errors
    /// `PLAT-SUBJ-001` when the request is not open; `PLAT-CTL-003` when there is none.
    pub fn cancel_subject_request(
        &mut self,
        workspace: &str,
        request: i64,
        actor: &str,
        now: DateTime<Utc>,
    ) -> Result<(), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let row = self
            .client
            .query_opt(
                &format!("SELECT state, erasure_request_id FROM {s}.subject_requests WHERE workspace = $1 AND id = $2"),
                &[&workspace, &request],
            )
            .map_err(db("find request"))?
            .ok_or_else(|| {
                Diagnostic::invalid("subject request", format!("no request {request}"))
                    .with_code("PLAT-CTL-003")
            })?;
        let (state, erasure): (String, Option<i64>) = (row.get(0), row.get(1));
        if !matches!(state.as_str(), "pending" | "approved") {
            return Err(bad(format!("request {request} is {state}, not open")));
        }
        if let Some(e) = erasure {
            // The queued erasure goes with it; one that already ran cannot be called back.
            self.cancel_erasure_request(workspace, e, actor, now)?;
        }
        let note = format!("cancelled by {actor}");
        self.client
            .execute(
                &format!("UPDATE {s}.subject_requests SET state = 'cancelled', customer_id = NULL, note = $3, finished_at = $4 WHERE workspace = $1 AND id = $2"),
                &[&workspace, &request, &note, &now],
            )
            .map_err(db("cancel request"))?;
        Ok(())
    }

    /// Builds the access file for an approved access request, records its checksum and finishes
    /// the request. The file is returned once; only its checksum is kept.
    ///
    /// # Errors
    /// `PLAT-SUBJ-001` when the request is not an approved access request; a database diagnostic.
    pub fn subject_access_file(
        &mut self,
        workspace: &str,
        request: i64,
        actor: &str,
        now: DateTime<Utc>,
    ) -> Result<Value, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let row = self
            .client
            .query_opt(
                &format!("SELECT kind, state, customer_id, subject_hash FROM {s}.subject_requests WHERE workspace = $1 AND id = $2"),
                &[&workspace, &request],
            )
            .map_err(db("find request"))?
            .ok_or_else(|| {
                Diagnostic::invalid("subject request", format!("no request {request}"))
                    .with_code("PLAT-CTL-003")
            })?;
        let (kind, state): (String, String) = (row.get(0), row.get(1));
        let (customer, subject): (Option<String>, String) = (row.get(2), row.get(3));
        if kind != "access" || state != "approved" {
            return Err(bad(format!(
                "request {request} is a {kind} request in state {state}: only an approved access request has a file"
            )));
        }
        let id = customer.ok_or_else(|| bad("the request no longer holds a customer"))?;
        let file = self.collect_access(workspace, &id, request, &subject, now)?;
        let text = serde_json::to_string(&file).unwrap_or_default();
        let checksum = hex(&Sha256::digest(text.as_bytes()));
        let note = format!("access file built by {actor}");
        self.client
            .execute(
                &format!("UPDATE {s}.subject_requests SET state = 'done', customer_id = NULL, evidence_checksum = $3, evidence_at = $4, finished_at = $4, note = coalesce(note, $5) WHERE workspace = $1 AND id = $2"),
                &[&workspace, &request, &checksum, &now, &note],
            )
            .map_err(db("finish request"))?;
        Ok(json!({"checksum": checksum, "file": file}))
    }

    fn collect_access(
        &mut self,
        workspace: &str,
        id: &str,
        request: i64,
        subject: &str,
        now: DateTime<Utc>,
    ) -> Result<Value, Diagnostic> {
        let Some(profile) = self.profile(workspace, id)? else {
            return Err(bad("the customer is no longer held"));
        };
        let consent = self.consent_of(workspace, &profile.id)?;
        let identity = self.identity_of(workspace, &profile.id)?;
        let events: Vec<Value> = self
            .profile_events(
                workspace,
                &profile.id,
                &EventQuery {
                    before: None,
                    after: None,
                    kind: None,
                    source: None,
                    limit: EVENT_LIMIT,
                },
            )?
            .iter()
            .map(crate::events::Event::view)
            .collect();
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let names = |rows: Vec<postgres::Row>| -> Vec<String> {
            rows.iter().map(|r| r.get::<_, String>(0)).collect()
        };
        let segments = names(
            self.client
                .query(
                    &format!("SELECT segment FROM {s}.segment_members WHERE workspace = $1 AND profile_id = $2 ORDER BY segment"),
                    &[&workspace, &profile.id],
                )
                .map_err(db("read segments"))?,
        );
        let audiences = names(
            self.client
                .query(
                    &format!("SELECT audience FROM {s}.audience_members WHERE workspace = $1 AND profile_id = $2 ORDER BY audience"),
                    &[&workspace, &profile.id],
                )
                .map_err(db("read audiences"))?,
        );
        let records = self
            .client
            .query(
                &format!("SELECT source, record_id FROM {s}.customer_records WHERE workspace = $1 AND profile_id = $2 ORDER BY source, record_id"),
                &[&workspace, &profile.id],
            )
            .map_err(db("read records"))?
            .iter()
            .map(|r| json!({"source": r.get::<_, String>(0), "record_id": r.get::<_, String>(1)}))
            .collect::<Vec<_>>();
        Ok(json!({
            "request": request, "subject": subject, "generated_at": now.to_rfc3339(),
            "profile": profile.view_revealed(), "consent": consent, "identity": identity,
            "source_records": records, "segments": segments, "audiences": audiences,
            "events": {"newest_first": true, "limit": EVENT_LIMIT, "items": events},
        }))
    }
}
