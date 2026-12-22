//! The privacy report (E30-7): consent by purpose and channel, withdrawals in a period, requests
//! by state, erasures and the latest retention runs. Counts only; no customer id, value or reason.

use crate::{Control, db_error};
use chrono::{DateTime, Duration, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The longest period a report may look back, in days.
pub const MAX_DAYS: i64 = 366;

impl Control {
    /// The report for a workspace over the last `days` days (1-366).
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn privacy_report(
        &mut self,
        workspace: &str,
        days: i64,
        now: DateTime<Utc>,
    ) -> Result<Value, Diagnostic> {
        let days = days.clamp(1, MAX_DAYS);
        let since = now - Duration::days(days);
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |what: &'static str| move |e: postgres::Error| db_error(what, &e);
        let consent = self
            .client
            .query(
                &format!("SELECT purpose, count(*) FILTER (WHERE status = 'granted')::bigint, count(*) FILTER (WHERE status = 'withdrawn')::bigint
                          FROM {s}.consent_records WHERE workspace = $1 GROUP BY purpose ORDER BY purpose"),
                &[&workspace],
            )
            .map_err(db("read consent"))?;
        let consent: Vec<Value> = consent
            .iter()
            .map(|r| {
                let purpose: String = r.get(0);
                let (base, channel) = purpose.split_once(':').map_or((purpose.as_str(), None), |(b, c)| (b, Some(c)));
                json!({"purpose": purpose, "base": base, "channel": channel, "granted": r.get::<_, i64>(1), "withdrawn": r.get::<_, i64>(2)})
            })
            .collect();
        let withdrawals = self
            .client
            .query(
                &format!("SELECT purpose, count(*)::bigint FROM {s}.consent_history WHERE workspace = $1 AND status = 'withdrawn' AND at >= $2 GROUP BY purpose ORDER BY purpose"),
                &[&workspace, &since],
            )
            .map_err(db("read withdrawals"))?
            .iter()
            .map(|r| json!({"purpose": r.get::<_, String>(0), "withdrawals": r.get::<_, i64>(1)}))
            .collect::<Vec<_>>();
        let requests = self
            .client
            .query(
                &format!("SELECT kind, state, count(*)::bigint, count(*) FILTER (WHERE state IN ('pending', 'approved') AND due_at < $2)::bigint
                          FROM {s}.subject_requests WHERE workspace = $1 AND (requested_at >= $3 OR state IN ('pending', 'approved')) GROUP BY kind, state ORDER BY kind, state"),
                &[&workspace, &now, &since],
            )
            .map_err(db("read requests"))?;
        let overdue: i64 = requests.iter().map(|r| r.get::<_, i64>(3)).sum();
        let requests: Vec<Value> = requests
            .iter()
            .map(|r| json!({"kind": r.get::<_, String>(0), "state": r.get::<_, String>(1), "count": r.get::<_, i64>(2)}))
            .collect();
        let erased: i64 = self
            .client
            .query_one(
                &format!(
                    "SELECT count(*)::bigint FROM {s}.erasure_log WHERE workspace = $1 AND at >= $2"
                ),
                &[&workspace, &since],
            )
            .map_err(db("read erasures"))?
            .get(0);
        let retention = self.retention(workspace, 20)?;
        Ok(json!({
            "workspace": workspace, "days": days, "since": since.to_rfc3339(),
            "consent": consent, "withdrawals": withdrawals,
            "requests": {"by_state": requests, "overdue": overdue},
            "erasures": erased,
            "retention": {"classes": retention["classes"], "runs": retention["runs"]},
        }))
    }

    /// Open and overdue subject requests, for the Overview page.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn open_requests(
        &mut self,
        workspace: &str,
        now: DateTime<Utc>,
    ) -> Result<(i64, i64), Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let row = self
            .client
            .query_one(
                &format!("SELECT count(*)::bigint, count(*) FILTER (WHERE due_at < $2)::bigint FROM {s}.subject_requests WHERE workspace = $1 AND state IN ('pending', 'approved')"),
                &[&workspace, &now],
            )
            .map_err(|e| db_error("count requests", &e))?;
        Ok((row.get(0), row.get(1)))
    }
}
