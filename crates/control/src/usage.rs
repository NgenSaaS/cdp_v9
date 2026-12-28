//! Usage metering per client (E38-4): one row per client and day with what its runs did, kept
//! after the runs themselves are pruned, for a usage page and a billing export.
//!
//! A day is a UTC calendar day. A run counts on the day it finished. The scheduler records today
//! and yesterday on every pass, so a day's row is complete once the next day has begun; running
//! it again changes nothing.
use crate::{Control, db_error};
use chrono::NaiveDate;
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// One client's usage on one day.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Day {
    pub workspace: String,
    pub day: NaiveDate,
    /// Runs that finished.
    pub runs: i64,
    /// Of those, the ones that failed.
    pub failed: i64,
    pub rows_read: i64,
    pub rows_written: i64,
    pub bytes_written: i64,
    /// Seconds of running, summed over the runs.
    pub run_seconds: i64,
}

impl Day {
    /// The API document.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "workspace": self.workspace,
            "day": self.day.to_string(),
            "runs": self.runs,
            "failed": self.failed,
            "rows_read": self.rows_read,
            "rows_written": self.rows_written,
            "bytes_written": self.bytes_written,
            "run_seconds": self.run_seconds,
        })
    }
}

impl Control {
    /// Records every client's usage on `day` from its runs, replacing what was recorded.
    /// Returns how many clients had runs that day.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn meter_usage(&mut self, day: NaiveDate) -> Result<u64, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.usage_daily
                         (workspace, day, runs, failed, rows_read, rows_written, bytes_written, run_seconds, metered_at)
                     SELECT p.workspace, $1::date, count(*),
                            count(*) FILTER (WHERE j.state = 'failed'),
                            coalesce(sum(j.rows_read), 0), coalesce(sum(j.rows_written), 0),
                            coalesce(sum(j.bytes_written), 0),
                            coalesce(sum(extract(epoch FROM j.finished_at - j.started_at))::bigint, 0),
                            now()
                     FROM {s}.jobs j JOIN {s}.pipelines p ON p.name = j.pipeline
                     WHERE j.finished_at >= $1::date AND j.finished_at < $1::date + 1
                       AND j.state IN ('succeeded', 'failed', 'cancelled')
                     GROUP BY p.workspace
                     ON CONFLICT (workspace, day) DO UPDATE SET runs = EXCLUDED.runs,
                         failed = EXCLUDED.failed, rows_read = EXCLUDED.rows_read,
                         rows_written = EXCLUDED.rows_written, bytes_written = EXCLUDED.bytes_written,
                         run_seconds = EXCLUDED.run_seconds, metered_at = now()"
                ),
                &[&day],
            )
            .map_err(|e| db_error("meter usage", &e))
    }

    /// Usage rows between two days (both included), for one client or, with `None`, every
    /// client; oldest first.
    ///
    /// # Errors
    /// `PLAT-USAGE-001` for a range of more than 400 days; a database diagnostic.
    pub fn usage(
        &mut self,
        workspace: Option<&str>,
        from: NaiveDate,
        to: NaiveDate,
    ) -> Result<Vec<Day>, Diagnostic> {
        if to < from || (to - from).num_days() > 400 {
            return Err(Diagnostic::invalid(
                "range",
                "from must not be after to, and the range is at most 400 days",
            )
            .with_code("PLAT-USAGE-001"));
        }
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT workspace, day, runs, failed, rows_read, rows_written, bytes_written, run_seconds
                     FROM {s}.usage_daily
                     WHERE day BETWEEN $1 AND $2 AND ($3::text IS NULL OR workspace = $3)
                     ORDER BY day, workspace"
                ),
                &[&from, &to, &workspace],
            )
            .map_err(|e| db_error("usage", &e))?;
        Ok(rows
            .iter()
            .map(|r| Day {
                workspace: r.get(0),
                day: r.get(1),
                runs: r.get(2),
                failed: r.get(3),
                rows_read: r.get(4),
                rows_written: r.get(5),
                bytes_written: r.get(6),
                run_seconds: r.get(7),
            })
            .collect())
    }
}

/// The billing export: one CSV line per client and day, with a header.
#[must_use]
pub fn csv(days: &[Day]) -> String {
    use std::fmt::Write as _;
    let mut out = String::from(
        "workspace,day,runs,failed,rows_read,rows_written,bytes_written,run_seconds\n",
    );
    for d in days {
        // Workspace names are letters, digits, - and _: nothing to quote.
        let _ = writeln!(
            out,
            "{},{},{},{},{},{},{},{}",
            d.workspace,
            d.day,
            d.runs,
            d.failed,
            d.rows_read,
            d.rows_written,
            d.bytes_written,
            d.run_seconds
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_export_has_a_header_and_a_line_per_day() {
        let day = Day {
            workspace: "acme".into(),
            day: NaiveDate::from_ymd_opt(2026, 12, 1).unwrap(),
            runs: 3,
            failed: 1,
            rows_read: 10,
            rows_written: 9,
            bytes_written: 100,
            run_seconds: 42,
        };
        let text = csv(&[day]);
        assert_eq!(
            text,
            "workspace,day,runs,failed,rows_read,rows_written,bytes_written,run_seconds\nacme,2026-12-01,3,1,10,9,100,42\n"
        );
    }
}
