//! Data-quality anomalies learned from each dataset's own history (E38-5).
//!
//! No rule is written by hand: when a run writes a dataset, its row count and the share of nulls
//! in each column are compared with the same dataset's last runs. A dataset that has not been
//! written for much longer than usual is reported as late. What is unusual is kept with the
//! range that was expected and the value that was seen.
//!
//! - **Volume:** rows written outside the median of the last 30 runs plus or minus four robust
//!   deviations (1.4826 times the median absolute deviation, and at least a tenth of the median).
//! - **Nulls:** a column whose share of nulls rose above its median plus four robust deviations,
//!   and by at least five percentage points. A fall is not reported.
//! - **Late:** no write for more than three times the median gap between writes, and at least
//!   an hour.
//!
//! Nothing is judged before a dataset has five earlier runs.
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// Earlier runs needed before a run is judged.
pub const MIN_HISTORY: usize = 5;
/// Earlier runs compared with.
const HISTORY: i64 = 30;

/// Something unusual a run or a dataset did.
#[derive(Clone, Debug, PartialEq)]
pub struct Anomaly {
    pub id: i64,
    pub workspace: String,
    pub dataset: String,
    pub pipeline: String,
    pub job_id: Option<i64>,
    /// `volume`, `nulls` or `late`.
    pub kind: String,
    pub column: Option<String>,
    pub value: f64,
    pub expected_low: f64,
    pub expected_high: f64,
    pub message: String,
    pub found_at: DateTime<Utc>,
    pub acknowledged_by: Option<String>,
}

impl Anomaly {
    /// The API document.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "id": self.id,
            "dataset": self.dataset,
            "pipeline": crate::key_name(&self.pipeline),
            "job_id": self.job_id,
            "kind": self.kind,
            "column": self.column,
            "value": self.value,
            "expected": [self.expected_low, self.expected_high],
            "message": self.message,
            "found_at": self.found_at,
            "acknowledged_by": self.acknowledged_by,
        })
    }
}

/// The median of a non-empty list.
fn median(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len().is_multiple_of(2) {
        f64::midpoint(values[mid - 1], values[mid])
    } else {
        values[mid]
    }
}

/// The median and a robust spread: 1.4826 times the median absolute deviation.
fn centre_and_spread(history: &[f64]) -> (f64, f64) {
    let mut values = history.to_vec();
    let centre = median(&mut values);
    let mut deviations: Vec<f64> = history.iter().map(|v| (v - centre).abs()).collect();
    (centre, 1.4826 * median(&mut deviations))
}

/// The range rows written are expected in, from earlier runs' counts.
#[must_use]
pub fn volume_range(history: &[f64]) -> (f64, f64) {
    let (centre, spread) = centre_and_spread(history);
    let width = 4.0 * spread.max(0.1 * centre);
    ((centre - width).max(0.0), centre + width)
}

/// The highest share of nulls expected, from earlier runs' shares.
#[must_use]
pub fn null_ceiling(history: &[f64]) -> f64 {
    let (centre, spread) = centre_and_spread(history);
    (centre + (4.0 * spread).max(0.05)).min(1.0)
}

#[allow(clippy::too_many_arguments)] // one row of the table
fn insert(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    dataset: i64,
    job: Option<i64>,
    pipeline: &str,
    kind: &str,
    column: Option<&str>,
    (value, low, high): (f64, f64, f64),
    message: &str,
) -> Result<u64, Diagnostic> {
    tx.execute(
        &format!(
            "INSERT INTO {s}.anomalies (workspace, dataset_id, job_id, pipeline, kind, column_name,
                 value, expected_low, expected_high, message)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT DO NOTHING"
        ),
        &[
            &crate::key_workspace(pipeline),
            &dataset,
            &job,
            &pipeline,
            &kind,
            &column,
            &value,
            &low,
            &high,
            &message,
        ],
    )
    .map_err(|e| db_error("anomalies", &e))
}

/// Compares what a job wrote with each output dataset's earlier runs, in the caller's
/// transaction. Returns how many anomalies it found.
pub(crate) fn check_job(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    job: i64,
    pipeline: &str,
) -> Result<u64, Diagnostic> {
    let db = |e: postgres::Error| db_error("anomalies", &e);
    let outputs = tx
        .query(
            &format!(
                "SELECT r.dataset_id, d.name, r.rows, r.nulls FROM {s}.dataset_runs r
                 JOIN {s}.datasets d ON d.id = r.dataset_id
                 WHERE r.job_id = $1 AND r.role = 'output' AND r.rows IS NOT NULL"
            ),
            &[&job],
        )
        .map_err(db)?;
    let mut found = 0;
    for output in outputs {
        let (dataset, name, rows, nulls): (i64, String, i64, Option<Value>) =
            (output.get(0), output.get(1), output.get(2), output.get(3));
        let earlier = tx
            .query(
                &format!(
                    "SELECT rows, nulls FROM {s}.dataset_runs
                     WHERE dataset_id = $1 AND role = 'output' AND job_id <> $2 AND rows IS NOT NULL
                     ORDER BY at DESC LIMIT {HISTORY}"
                ),
                &[&dataset, &job],
            )
            .map_err(db)?;
        if earlier.len() < MIN_HISTORY {
            continue;
        }
        #[allow(clippy::cast_precision_loss)] // row counts far below 2^52
        let counts: Vec<f64> = earlier.iter().map(|r| r.get::<_, i64>(0) as f64).collect();
        let (low, high) = volume_range(&counts);
        #[allow(clippy::cast_precision_loss)]
        let value = rows as f64;
        if value < low || value > high {
            let message = format!(
                "{name}: {rows} rows written, where the last {} runs suggest {:.0} to {:.0}",
                counts.len(),
                low,
                high
            );
            found += insert(
                tx,
                s,
                dataset,
                Some(job),
                pipeline,
                "volume",
                None,
                (value, low, high),
                &message,
            )?;
        }
        let (Some(Value::Object(nulls)), true) = (nulls, rows > 0) else {
            continue;
        };
        for (column, count) in &nulls {
            #[allow(clippy::cast_precision_loss)]
            let share = count.as_f64().unwrap_or(0.0) / rows as f64;
            #[allow(clippy::cast_precision_loss)]
            let shares: Vec<f64> = earlier
                .iter()
                .filter_map(|r| {
                    let rows: i64 = r.get(0);
                    let nulls: Option<Value> = r.get(1);
                    let n = nulls?.get(column)?.as_f64()?;
                    (rows > 0).then(|| n / rows as f64)
                })
                .collect();
            if shares.len() < MIN_HISTORY {
                continue;
            }
            let ceiling = null_ceiling(&shares);
            if share > ceiling {
                let message = format!(
                    "{name}.{column}: {:.1}% nulls, where the last {} runs suggest at most {:.1}%",
                    share * 100.0,
                    shares.len(),
                    ceiling * 100.0
                );
                found += insert(
                    tx,
                    s,
                    dataset,
                    Some(job),
                    pipeline,
                    "nulls",
                    Some(column),
                    (share, 0.0, ceiling),
                    &message,
                )?;
            }
        }
    }
    Ok(found)
}

impl Control {
    /// Reports datasets that have not been written for much longer than usual (late), once for
    /// each last write. Returns how many it reported.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn check_freshness(&mut self, now: DateTime<Utc>) -> Result<u64, Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("anomalies", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        let late = tx
            .query(
                &format!(
                    "WITH w AS (
                         SELECT dataset_id, pipeline, job_id, at,
                                extract(epoch FROM at - lag(at) OVER (PARTITION BY dataset_id ORDER BY at))::float8 AS gap,
                                row_number() OVER (PARTITION BY dataset_id ORDER BY at DESC) AS rn
                         FROM {s}.dataset_runs WHERE role = 'output'),
                     g AS (
                         SELECT dataset_id, percentile_cont(0.5) WITHIN GROUP (ORDER BY gap) AS usual,
                                count(gap) AS n, max(at) AS last
                         FROM w WHERE rn <= {HISTORY} + 1 GROUP BY dataset_id)
                     SELECT g.dataset_id, d.name, w.pipeline, w.job_id, g.usual,
                            extract(epoch FROM $1::timestamptz - g.last)::float8
                     FROM g JOIN w ON w.dataset_id = g.dataset_id AND w.rn = 1
                     JOIN {s}.datasets d ON d.id = g.dataset_id
                     WHERE g.n >= {MIN_HISTORY}
                       AND extract(epoch FROM $1::timestamptz - g.last)::float8 > greatest(3 * g.usual, 3600)"
                ),
                &[&now],
            )
            .map_err(db)?;
        let mut found = 0;
        for row in late {
            let (dataset, name, pipeline, job, usual, since): (i64, String, String, i64, f64, f64) = (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get::<_, f64>(5),
            );
            let hours = |seconds: f64| seconds / 3600.0;
            let message = format!(
                "{name}: not written for {:.1} h, where it is usually written every {:.1} h",
                hours(since),
                hours(usual)
            );
            found += insert(
                &mut tx,
                &s,
                dataset,
                Some(job),
                &pipeline,
                "late",
                None,
                (hours(since), 0.0, hours((3.0 * usual).max(3600.0))),
                &message,
            )?;
        }
        tx.commit().map_err(db)?;
        Ok(found)
    }

    /// A client's anomalies, newest first; with `open_only`, those not yet acknowledged.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn anomalies(
        &mut self,
        workspace: &str,
        open_only: bool,
        limit: i64,
    ) -> Result<Vec<Anomaly>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT a.id, a.workspace, d.name, a.pipeline, a.job_id, a.kind, a.column_name,
                            a.value, a.expected_low, a.expected_high, a.message, a.found_at,
                            a.acknowledged_by
                     FROM {s}.anomalies a JOIN {s}.datasets d ON d.id = a.dataset_id
                     WHERE a.workspace = $1 AND (NOT $2 OR a.acknowledged_at IS NULL)
                     ORDER BY a.found_at DESC, a.id DESC LIMIT $3"
                ),
                &[&workspace, &open_only, &limit.clamp(1, 500)],
            )
            .map_err(|e| db_error("anomalies", &e))?;
        Ok(rows
            .iter()
            .map(|r| Anomaly {
                id: r.get(0),
                workspace: r.get(1),
                dataset: r.get(2),
                pipeline: r.get(3),
                job_id: r.get(4),
                kind: r.get(5),
                column: r.get(6),
                value: r.get(7),
                expected_low: r.get(8),
                expected_high: r.get(9),
                message: r.get(10),
                found_at: r.get(11),
                acknowledged_by: r.get(12),
            })
            .collect())
    }

    /// Marks a client's anomaly as seen.
    ///
    /// # Errors
    /// `PLAT-ANOM-404` for an anomaly the client does not have.
    pub fn acknowledge_anomaly(
        &mut self,
        workspace: &str,
        id: i64,
        by: &str,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let changed = self
            .client
            .execute(
                &format!(
                    "UPDATE {s}.anomalies SET acknowledged_by = $3, acknowledged_at = now()
                     WHERE id = $1 AND workspace = $2"
                ),
                &[&id, &workspace, &by],
            )
            .map_err(|e| db_error("anomalies", &e))?;
        if changed == 0 {
            return Err(
                Diagnostic::invalid("anomaly", format!("no anomaly {id} here"))
                    .with_code("PLAT-ANOM-404"),
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_steady_volume_has_a_narrow_range_and_a_noisy_one_a_wide_one() {
        let steady = [1000.0, 1010.0, 990.0, 1005.0, 995.0, 1000.0];
        let (low, high) = volume_range(&steady);
        assert!(low > 500.0 && high < 1500.0, "{low} {high}");
        assert!(low <= 990.0 && high >= 1010.0);
        let noisy = [100.0, 1000.0, 400.0, 2000.0, 50.0];
        let (low, high) = volume_range(&noisy);
        assert!(low == 0.0 && high > 2000.0, "{low} {high}");
        // A flat history still allows a tenth either way.
        let flat = [500.0; 5];
        let (low, high) = volume_range(&flat);
        assert!(
            (low - 300.0).abs() < 1e-9 && (high - 700.0).abs() < 1e-9,
            "{low} {high}"
        );
    }

    #[test]
    fn a_column_that_starts_to_go_empty_is_seen_and_small_noise_is_not() {
        let history = [0.0, 0.0, 0.01, 0.0, 0.0];
        let ceiling = null_ceiling(&history);
        assert!((0.05..0.1).contains(&ceiling), "{ceiling}");
        assert!(0.3 > ceiling, "30% nulls is unusual");
        assert!(0.02 < ceiling, "2% is within the noise");
    }

    #[test]
    fn medians_of_odd_and_even_lists() {
        assert!((median(&mut [3.0, 1.0, 2.0]) - 2.0).abs() < 1e-9);
        assert!((median(&mut [4.0, 1.0, 2.0, 3.0]) - 2.5).abs() < 1e-9);
    }
}
