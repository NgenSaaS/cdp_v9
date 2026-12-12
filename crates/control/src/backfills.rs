//! Backfill requests (E19-6): reloading a range of a pipeline's incremental
//! cursor is asked for with a reason and waits for an administrator before
//! the run is queued. The request, who asked, who decided and the job that
//! followed stay on record.

use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("backfill", message).with_code("PLAT-BKF-003")
}

const COLUMNS: &str = "id, pipeline, range_from, range_to, reason, requested_by, state, decided_by, decided_at, job_id, error, created_at";

fn view(r: &postgres::Row) -> Value {
    let at = |i: usize| r.get::<_, Option<DateTime<Utc>>>(i).map(|t| t.to_rfc3339());
    json!({
        "id": r.get::<_, i64>(0), "pipeline": r.get::<_, String>(1),
        "from": r.get::<_, String>(2), "to": r.get::<_, Option<String>>(3),
        "reason": r.get::<_, String>(4), "requested_by": r.get::<_, String>(5),
        "state": r.get::<_, String>(6), "decided_by": r.get::<_, Option<String>>(7),
        "decided_at": at(8), "job_id": r.get::<_, Option<i64>>(9),
        "error": r.get::<_, Option<String>>(10), "created_at": at(11),
    })
}

impl Control {
    /// Records a request for a backfill; it is `pending` until decided.
    ///
    /// # Errors
    /// `PLAT-BKF-003` for an empty range start or a reason under 8
    /// characters; the pipeline must exist.
    pub fn request_backfill(
        &mut self,
        pipeline: &str,
        from: &str,
        to: Option<&str>,
        reason: &str,
        actor: &str,
    ) -> Result<Value, Diagnostic> {
        if from.trim().is_empty() {
            return Err(bad("from: give the start of the range"));
        }
        if reason.trim().chars().count() < 8 {
            return Err(bad("reason: at least 8 characters"));
        }
        self.pipeline(pipeline)?;
        let sql = format!(
            "INSERT INTO {s}.backfill_requests (pipeline, range_from, range_to, reason, requested_by) \
             VALUES ($1, $2, $3, $4, $5) RETURNING {COLUMNS}",
            s = self.s()
        );
        let to = to.map(str::trim).filter(|t| !t.is_empty());
        let row = self
            .client
            .query_one(
                &sql,
                &[&pipeline, &from.trim(), &to, &reason.trim(), &actor],
            )
            .map_err(|e| db_error("request backfill", &e))?;
        Ok(view(&row))
    }

    /// The newest requests first.
    ///
    /// # Errors
    /// Database failures.
    pub fn backfill_requests(&mut self, limit: i64) -> Result<Vec<Value>, Diagnostic> {
        let sql = format!(
            "SELECT {COLUMNS} FROM {s}.backfill_requests ORDER BY id DESC LIMIT $1",
            s = self.s()
        );
        let rows = self
            .client
            .query(&sql, &[&limit.clamp(1, 200)])
            .map_err(|e| db_error("list backfills", &e))?;
        Ok(rows.iter().map(view).collect())
    }

    /// One request.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when there is none.
    pub fn backfill_request(&mut self, id: i64) -> Result<Value, Diagnostic> {
        let sql = format!(
            "SELECT {COLUMNS} FROM {s}.backfill_requests WHERE id = $1",
            s = self.s()
        );
        match self
            .client
            .query_opt(&sql, &[&id])
            .map_err(|e| db_error("read backfill", &e))?
        {
            Some(r) => Ok(view(&r)),
            None => Err(
                Diagnostic::invalid("backfill", format!("no backfill request {id}"))
                    .with_code("PLAT-CTL-003"),
            ),
        }
    }

    /// Approves or rejects a pending request. Deciding twice is refused.
    ///
    /// # Errors
    /// `PLAT-BKF-003` when the request was already decided.
    pub fn decide_backfill(
        &mut self,
        id: i64,
        actor: &str,
        approve: bool,
    ) -> Result<Value, Diagnostic> {
        self.backfill_request(id)?;
        let state = if approve { "approved" } else { "rejected" };
        let sql = format!(
            "UPDATE {s}.backfill_requests SET state = $2, decided_by = $3, decided_at = now() \
             WHERE id = $1 AND state = 'pending' RETURNING {COLUMNS}",
            s = self.s()
        );
        match self
            .client
            .query_opt(&sql, &[&id, &state, &actor])
            .map_err(|e| db_error("decide backfill", &e))?
        {
            Some(r) => Ok(view(&r)),
            None => Err(bad(format!("request {id} was already decided"))),
        }
    }

    /// Records the job an approved request started, or why none started.
    ///
    /// # Errors
    /// Database failures.
    pub fn backfill_outcome(
        &mut self,
        id: i64,
        job: Option<i64>,
        error: Option<&str>,
    ) -> Result<Value, Diagnostic> {
        let sql = format!(
            "UPDATE {s}.backfill_requests SET job_id = $2, error = $3, \
             state = CASE WHEN $3::text IS NULL THEN state ELSE 'failed' END \
             WHERE id = $1 RETURNING {COLUMNS}",
            s = self.s()
        );
        let row = self
            .client
            .query_one(&sql, &[&id, &job, &error])
            .map_err(|e| db_error("record backfill", &e))?;
        Ok(view(&row))
    }
}
