//! The quarantine store (E22-4): records that failed validation, kept in the
//! database with the rule that failed, the value (masked) and the source.
//!
//! A record has one row: a new failure replaces the old one, a later good
//! promotion marks it `resolved`, and a person can `dismiss` it with a note.
//! Personal values are masked here, so no API caller sees them in clear.

use crate::customers::{mask_attributes, valid_workspace};
use crate::sources::valid_name;
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};

/// The most rows of one run kept in the database; the evidence bundle has them all.
pub const PIPELINE_REJECTS_PER_RUN: usize = 500;
/// The most open rows kept for one pipeline; the oldest are dropped first.
const PIPELINE_REJECTS_KEPT: i64 = 5000;

fn bad(message: &str) -> Diagnostic {
    Diagnostic::invalid("quarantine", message.to_owned()).with_code("PLAT-DSRC-001")
}

impl Control {
    pub(crate) fn close_reject(
        &mut self,
        workspace: &str,
        source: &str,
        id: &str,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("UPDATE {s}.customer_rejects SET status = 'resolved', closed_at = now() WHERE workspace = $1 AND source = $2 AND profile_id = $3 AND status = 'open'"),
                &[&workspace, &source, &id],
            )
            .map(|_| ())
            .map_err(|e| db_error("close rejected row", &e))
    }

    /// Keeps the rows a pipeline run quarantined (E22-4), masked, under the source
    /// `pipeline:<name>`, so they show in the failed-records view like a customer
    /// source's. A run keeps at most [`PIPELINE_REJECTS_PER_RUN`] rows here (the evidence
    /// bundle has the rest) and a pipeline at most [`PIPELINE_REJECTS_KEPT`] open rows,
    /// oldest dropped first. Personal values are masked before they are stored.
    ///
    /// # Errors
    /// A bad workspace or pipeline name; a database diagnostic.
    pub fn record_pipeline_rejects(
        &mut self,
        workspace: &str,
        pipeline: &str,
        run_id: &str,
        rows: &[(Vec<String>, Map<String, Value>)],
    ) -> Result<u64, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(pipeline) {
            return Err(bad(
                "workspace and pipeline: lower-case letters, digits, '-' or '_'",
            ));
        }
        if rows.is_empty() {
            return Ok(0);
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let source = format!("pipeline:{pipeline}");
        let db = |e: postgres::Error| db_error("record pipeline rejects", &e);
        let mut kept = 0_u64;
        for (n, (reasons, record)) in rows.iter().take(PIPELINE_REJECTS_PER_RUN).enumerate() {
            let id = format!("{run_id}:{}", n + 1);
            kept += self
                .client
                .execute(
                    &format!("INSERT INTO {s}.customer_rejects (workspace, source, profile_id, reasons, row_data, failed_values) VALUES ($1, $2, $3, $4, $5, '{{}}'::jsonb) ON CONFLICT (workspace, source, profile_id) WHERE profile_id <> '' DO NOTHING"),
                    &[&workspace, &source, &id, &json!(reasons), &Value::Object(mask_attributes(record))],
                )
                .map_err(db)?;
        }
        self.client
            .execute(
                &format!("DELETE FROM {s}.customer_rejects WHERE workspace = $1 AND source = $2 AND status = 'open' AND id NOT IN (SELECT id FROM {s}.customer_rejects WHERE workspace = $1 AND source = $2 AND status = 'open' ORDER BY id DESC LIMIT $3)"),
                &[&workspace, &source, &PIPELINE_REJECTS_KEPT],
            )
            .map_err(db)?;
        Ok(kept)
    }

    /// Failed records, newest first, with the counts by status.
    ///
    /// `status` is `open`, `dismissed` or `resolved`; `source` narrows to one source.
    ///
    /// # Errors
    /// A bad workspace, source or status; a database diagnostic.
    pub fn failed_records(
        &mut self,
        workspace: &str,
        source: Option<&str>,
        status: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Value, Diagnostic> {
        // A pipeline's rows are filed under `pipeline:<name>`.
        let valid_source =
            |x: &str| valid_name(x) || x.strip_prefix("pipeline:").is_some_and(valid_name);
        if !valid_workspace(workspace) || source.is_some_and(|x| !valid_source(x)) {
            return Err(bad(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        if !["open", "dismissed", "resolved"].contains(&status) {
            return Err(bad("status: open, dismissed or resolved"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("read failed records", &e);
        let source = source.unwrap_or("");
        let rows = self
            .client
            .query(
                &format!("SELECT id, source, profile_id, reasons, row_data, failed_values, at, status, note FROM {s}.customer_rejects WHERE workspace = $1 AND status = $2 AND ($3 = '' OR source = $3) ORDER BY id DESC LIMIT $4 OFFSET $5"),
                &[&workspace, &status, &source, &limit.clamp(1, 500), &offset.max(0)],
            )
            .map_err(db)?;
        let counts = self
            .client
            .query(
                &format!("SELECT status, count(*) FROM {s}.customer_rejects WHERE workspace = $1 AND ($2 = '' OR source = $2) GROUP BY status"),
                &[&workspace, &source],
            )
            .map_err(db)?;
        let mut by_status = Map::new();
        for r in &counts {
            by_status.insert(r.get::<_, String>(0), json!(r.get::<_, i64>(1)));
        }
        let records: Vec<Value> = rows
            .iter()
            .map(|r| {
                let reasons: Value = r.get(3);
                let row: Value = r.get(4);
                let failed: Value = r.get(5);
                json!({
                    "id": r.get::<_, i64>(0),
                    "source": r.get::<_, String>(1),
                    "record_id": r.get::<_, String>(2),
                    "rules": reasons.as_array().map(|a| a.iter().filter_map(Value::as_str).map(|t| {
                        let (attribute, message) = t.split_once(": ").unwrap_or(("", t));
                        json!({"attribute": attribute, "message": message})
                    }).collect::<Vec<_>>()).unwrap_or_default(),
                    "failed_values": failed,
                    "attributes": row.as_object().map(mask_attributes).unwrap_or_default(),
                    "at": r.get::<_, chrono::DateTime<chrono::Utc>>(6).to_rfc3339(),
                    "status": r.get::<_, String>(7),
                    "note": r.get::<_, Option<String>>(8),
                })
            })
            .collect();
        Ok(json!({"counts": by_status, "records": records}))
    }

    /// Dismisses an open failed record, with a note. Dismissing is final for
    /// that failure: a later failure of the same record reopens it.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when no open record has that id; a database diagnostic.
    pub fn dismiss_failed(
        &mut self,
        workspace: &str,
        id: i64,
        note: &str,
    ) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: use lower-case letters, digits, '-' or '_'"));
        }
        if note.chars().count() > 500 || note.chars().any(char::is_control) {
            return Err(bad("note: at most 500 characters, no control characters"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let n = self
            .client
            .execute(
                &format!("UPDATE {s}.customer_rejects SET status = 'dismissed', note = $3, closed_at = now() WHERE workspace = $1 AND id = $2 AND status = 'open'"),
                &[&workspace, &id, &note],
            )
            .map_err(|e| db_error("dismiss failed record", &e))?;
        if n == 0 {
            return Err(
                Diagnostic::invalid("id", format!("no open failed record {id}"))
                    .with_code("PLAT-CTL-003"),
            );
        }
        Ok(())
    }
}
