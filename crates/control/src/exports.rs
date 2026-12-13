//! Customer exports (E23-5): the customers a filter matches, written to a
//! CSV or JSON Lines file by a background job and kept for a day.
//!
//! * Personal fields are masked, as everywhere. A clear export has to be
//!   requested as such, and waits for an administrator to approve it before
//!   it runs. Downloading a clear export needs the administrator role too.
//! * The file is built from the same search the Customer Explorer uses, in
//!   pages, up to [`MAX_ROWS`] customers.
//! * A finished export expires after [`KEEP_HOURS`] hours; its content is
//!   cleared on the next read after that, and the row stays as a record.
//! * A text cell that starts with `=`, `+`, `-` or `@` gets a leading
//!   apostrophe so a spreadsheet does not run it as a formula.

use crate::customers::{ATTRIBUTES, field_of, valid_workspace};
use crate::query::Sort;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

pub const MAX_ROWS: usize = 100_000;
pub const KEEP_HOURS: i64 = 24;
const PAGE: i64 = 500;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("export", message).with_code("PLAT-QRY-001")
}

fn gone(id: i64) -> Diagnostic {
    Diagnostic::invalid("export", format!("no export {id}")).with_code("PLAT-CTL-003")
}

fn cell(value: &Value) -> String {
    let text = match value {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let text = if text.starts_with(['=', '+', '-', '@']) {
        format!("'{text}")
    } else {
        text
    };
    if text.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text
    }
}

fn view(r: &postgres::Row) -> Value {
    let at = |i: usize| r.get::<_, Option<DateTime<Utc>>>(i).map(|t| t.to_rfc3339());
    json!({
        "id": r.get::<_, i64>(0), "requested_by": r.get::<_, String>(1),
        "format": r.get::<_, String>(2), "include_pii": r.get::<_, bool>(3),
        "reason": r.get::<_, String>(4), "status": r.get::<_, String>(5),
        "approved_by": r.get::<_, Option<String>>(6), "rows": r.get::<_, Option<i64>>(7),
        "error": r.get::<_, Option<String>>(8), "columns": r.get::<_, Value>(9),
        "created_at": at(10), "finished_at": at(11), "expires_at": at(12),
    })
}

const COLUMNS: &str = "id, requested_by, format, include_pii, reason, status, approved_by, rows, error, columns, created_at, finished_at, expires_at";

/// A `running` export older than this was lost with its server.
const STUCK_MINUTES: i64 = 30;
/// A `queued` export older than this never got its thread.
const ORPHAN_MINUTES: i64 = 5;

impl Control {
    /// Asks for an export. One that includes personal data waits for approval
    /// (`awaiting_approval`); any other is `queued` and ready to run.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace, format, column or reason.
    #[allow(clippy::too_many_arguments)] // the request's own fields
    pub fn create_export(
        &mut self,
        workspace: &str,
        actor: &str,
        filter: &Value,
        columns: &[String],
        format: &str,
        include_pii: bool,
        reason: &str,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !matches!(format, "csv" | "jsonl") {
            return Err(bad("format: csv or jsonl"));
        }
        if reason.trim().chars().count() < 8 {
            return Err(bad("reason: at least 8 characters"));
        }
        self.scope(workspace)?;
        if let Some(c) = columns.iter().find(|c| field_of(c).is_none()) {
            return Err(bad(format!("columns: '{c}' is not in the customer model")));
        }
        // The filter must compile before a job is queued; none means everyone.
        if !filter.is_null() {
            self.count_customers(workspace, filter, false)?;
        }
        let columns: Vec<String> = if columns.is_empty() {
            ATTRIBUTES
                .iter()
                .map(|(n, _, _)| (*n).to_owned())
                .chain(
                    self.custom_attributes(workspace)?
                        .iter()
                        .filter_map(|a| a["name"].as_str().map(str::to_owned)),
                )
                .collect()
        } else {
            columns.to_vec()
        };
        let status = if include_pii {
            "awaiting_approval"
        } else {
            "queued"
        };
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let row = self
            .client
            .query_one(
                &format!(
                    "INSERT INTO {s}.exports (workspace, requested_by, filter, columns, format, include_pii, reason, status)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING {COLUMNS}"
                ),
                &[&workspace, &actor, filter, &json!(columns), &format, &include_pii, &reason.trim(), &status],
            )
            .map_err(|e| db_error("create export", &e))?;
        Ok(view(&row))
    }

    /// An administrator's decision on an export awaiting approval.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for an unknown export; `PLAT-QRY-001` when it is not
    /// waiting for a decision.
    pub fn decide_export(
        &mut self,
        workspace: &str,
        id: i64,
        approver: &str,
        approve: bool,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let status = if approve { "queued" } else { "rejected" };
        let row = self
            .client
            .query_opt(
                &format!(
                    "UPDATE {s}.exports SET status = $3, approved_by = $4
                     WHERE workspace = $1 AND id = $2 AND status = 'awaiting_approval' RETURNING {COLUMNS}"
                ),
                &[&workspace, &id, &status, &approver],
            )
            .map_err(|e| db_error("decide export", &e))?;
        if let Some(r) = row {
            return Ok(view(&r));
        }
        self.export_job(workspace, id)?;
        Err(bad(format!("export {id} is not waiting for approval")))
    }

    /// Everything waiting for an administrator in a workspace: exports that include personal
    /// data and backfill requests (which are not per workspace). Newest last, so the oldest
    /// wait is first.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace; database failures.
    pub fn pending_approvals(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        let exports: Vec<Value> = self
            .exports(workspace, 200)?
            .into_iter()
            .filter(|e| e["status"] == "awaiting_approval")
            .rev()
            .collect();
        let backfills: Vec<Value> = self
            .backfill_requests(200)?
            .into_iter()
            .filter(|b| b["state"] == "pending")
            .rev()
            .collect();
        Ok(json!({
            "exports": exports,
            "backfills": backfills,
            "total": exports.len() + backfills.len(),
        }))
    }

    /// Finds exports a restart left behind and runs them again: one `running` for over
    /// `STUCK_MINUTES`, or one still `queued` after `ORPHAN_MINUTES` (its thread died with the
    /// server). Only the scheduler calls this, since it reads every workspace's exports.
    /// Returns the exports it ran.
    ///
    /// # Errors
    /// A database diagnostic while finding them; an export that fails is recorded on itself.
    pub fn recover_exports(&mut self) -> Result<Vec<(String, i64)>, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("recover exports", &e);
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'on', false)", &[])
            .map_err(db)?;
        let found = self.client.query(
            &format!(
                "UPDATE {s}.exports SET status = 'queued', started_at = NULL
                 WHERE status = 'running' AND started_at <= now() - make_interval(mins => {STUCK_MINUTES})
                 RETURNING workspace, id"
            ),
            &[],
        );
        let orphaned = self.client.query(
            &format!(
                "SELECT workspace, id FROM {s}.exports
                 WHERE status = 'queued' AND created_at <= now() - make_interval(mins => {ORPHAN_MINUTES})"
            ),
            &[],
        );
        self.client
            .execute("SELECT set_config('cdp.scheduler', 'off', false)", &[])
            .map_err(db)?;
        let mut again: Vec<(String, i64)> = Vec::new();
        for r in found
            .map_err(db)?
            .iter()
            .chain(orphaned.map_err(db)?.iter())
        {
            let key = (r.get::<_, String>(0), r.get::<_, i64>(1));
            if !again.contains(&key) {
                again.push(key);
            }
        }
        for (workspace, id) in &again {
            self.run_export(workspace, *id)?;
        }
        Ok(again)
    }

    /// One export's record.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for an unknown export.
    pub fn export_job(&mut self, workspace: &str, id: i64) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!("SELECT {COLUMNS} FROM {s}.exports WHERE workspace = $1 AND id = $2"),
                &[&workspace, &id],
            )
            .map_err(|e| db_error("read export", &e))?
            .map(|r| view(&r))
            .ok_or_else(|| gone(id))
    }

    /// The workspace's exports, newest first.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn exports(&mut self, workspace: &str, limit: i64) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT {COLUMNS} FROM {s}.exports WHERE workspace = $1 ORDER BY id DESC LIMIT $2"),
                &[&workspace, &limit.clamp(1, 200)],
            )
            .map_err(|e| db_error("list exports", &e))?;
        Ok(rows.iter().map(view).collect())
    }

    /// Runs a queued export to the end and keeps the file. Does nothing when
    /// the export is not `queued` (another worker has it, or it was decided
    /// against). A failure is recorded on the export, not returned.
    ///
    /// # Errors
    /// A database diagnostic from claiming the export.
    pub fn run_export(&mut self, workspace: &str, id: i64) -> Result<(), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let Some(job) = self
            .client
            .query_opt(
                &format!(
                    "UPDATE {s}.exports SET status = 'running', started_at = now() WHERE workspace = $1 AND id = $2 AND status = 'queued'
                     RETURNING filter, columns, format, include_pii"
                ),
                &[&workspace, &id],
            )
            .map_err(|e| db_error("claim export", &e))?
        else {
            return Ok(());
        };
        let (filter, columns, format, pii): (Value, Value, String, bool) =
            (job.get(0), job.get(1), job.get(2), job.get(3));
        let columns: Vec<String> = columns
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        match self.build_export(workspace, &filter, &columns, &format, pii) {
            Ok((content, rows)) => {
                self.client
                    .execute(
                        &format!(
                            "UPDATE {s}.exports SET status = 'done', content = $3, rows = $4, finished_at = now(),
                                    expires_at = now() + make_interval(hours => $5)
                             WHERE workspace = $1 AND id = $2"
                        ),
                        &[&workspace, &id, &content, &i64::try_from(rows).unwrap_or(i64::MAX), &i32::try_from(KEEP_HOURS).unwrap_or(24)],
                    )
                    .map_err(|e| db_error("keep export", &e))?;
            }
            Err(e) => {
                self.client
                    .execute(
                        &format!("UPDATE {s}.exports SET status = 'failed', error = $3, finished_at = now() WHERE workspace = $1 AND id = $2"),
                        &[&workspace, &id, &e.message],
                    )
                    .map_err(|e| db_error("fail export", &e))?;
            }
        }
        Ok(())
    }

    fn build_export(
        &mut self,
        workspace: &str,
        filter: &Value,
        columns: &[String],
        format: &str,
        pii: bool,
    ) -> Result<(String, usize), Diagnostic> {
        let mut out = String::new();
        if format == "csv" {
            out.push_str("id");
            for c in columns {
                out.push(',');
                out.push_str(c);
            }
            out.push('\n');
        }
        let sort = Sort::by_id();
        let filter = (!filter.is_null()).then_some(filter);
        let (mut cursor, mut rows) = (None::<String>, 0_usize);
        loop {
            let page =
                self.search_customers(workspace, filter, &sort, PAGE, cursor.as_deref(), false)?;
            for p in &page.profiles {
                if rows == MAX_ROWS {
                    return Err(bad(format!(
                        "more than {MAX_ROWS} customers match; narrow the filter"
                    )));
                }
                rows += 1;
                let attributes = if pii {
                    p.attributes.clone()
                } else {
                    p.masked()
                };
                if format == "csv" {
                    out.push_str(&cell(&json!(p.id)));
                    for c in columns {
                        out.push(',');
                        out.push_str(&cell(attributes.get(c).unwrap_or(&Value::Null)));
                    }
                    out.push('\n');
                } else {
                    let mut line = serde_json::Map::new();
                    line.insert("id".to_owned(), json!(p.id));
                    for c in columns {
                        line.insert(c.clone(), attributes.get(c).cloned().unwrap_or(Value::Null));
                    }
                    out.push_str(&Value::Object(line).to_string());
                    out.push('\n');
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                return Ok((out, rows));
            }
        }
    }

    /// The finished file: its text, its format and whether it holds clear
    /// personal data.
    ///
    /// # Errors
    /// `PLAT-CTL-003` for an unknown export; `PLAT-QRY-001` while it is not
    /// done or after it has expired.
    pub fn export_file(
        &mut self,
        workspace: &str,
        id: i64,
    ) -> Result<(String, String, bool), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let r = self
            .client
            .query_opt(
                &format!("SELECT status, content, format, include_pii, expires_at FROM {s}.exports WHERE workspace = $1 AND id = $2"),
                &[&workspace, &id],
            )
            .map_err(|e| db_error("read export", &e))?
            .ok_or_else(|| gone(id))?;
        let status: String = r.get(0);
        let expires: Option<DateTime<Utc>> = r.get(4);
        if status != "done" {
            return Err(bad(format!("export {id} is {status}, not ready")));
        }
        let content: Option<String> = r.get(1);
        match (content, expires) {
            (Some(c), Some(t)) if t > Utc::now() => Ok((c, r.get(2), r.get(3))),
            _ => {
                self.client
                    .execute(
                        &format!("UPDATE {s}.exports SET content = NULL, status = 'expired' WHERE workspace = $1 AND id = $2"),
                        &[&workspace, &id],
                    )
                    .map_err(|e| db_error("expire export", &e))?;
                Err(bad(format!("export {id} has expired")))
            }
        }
    }
}
