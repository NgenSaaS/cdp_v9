//! Source-to-target reconciliation (E7-3): row counts, column sums and an
//! order-independent row hash per key range, computed on both sides with the
//! same SQL. Results are counts, sums and hashes only, never rows.
use super::{connect, db_error, quote, source::base_query, table};
use platform_core::Diagnostic;
use serde_json::Value;

/// What to compare.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconcileSpec {
    pub keys: Vec<String>,
    pub sums: Vec<String>,
    /// Columns in the row hash (keys are always included).
    pub hash: Vec<String>,
    /// Key ranges for a single integer key; other keys use one range.
    pub ranges: usize,
}

impl ReconcileSpec {
    /// Reads `{keys, sums, hash, ranges}`.
    ///
    /// # Errors
    /// Returns a diagnostic for missing keys or bad values.
    pub fn from_config(config: &Value) -> Result<Self, Diagnostic> {
        let list = |name: &str| -> Result<Vec<String>, Diagnostic> {
            config.get(name).map_or(Ok(Vec::new()), |v| {
                v.as_array()
                    .and_then(|a| {
                        a.iter()
                            .map(|c| c.as_str().map(str::to_owned))
                            .collect::<Option<Vec<_>>>()
                    })
                    .ok_or_else(|| {
                        Diagnostic::invalid(
                            format!("reconcile.{name}"),
                            "must be a list of column names",
                        )
                    })
            })
        };
        let keys = list("keys")?;
        if keys.is_empty() {
            return Err(Diagnostic::invalid(
                "reconcile.keys",
                "give at least one key column",
            ));
        }
        let ranges = config
            .get("ranges")
            .map_or(Some(1), |v| {
                v.as_u64().and_then(|n| usize::try_from(n).ok())
            })
            .filter(|n| (1..=1000).contains(n))
            .ok_or_else(|| Diagnostic::invalid("reconcile.ranges", "must be 1..=1000"))?;
        Ok(Self {
            keys,
            sums: list("sums")?,
            hash: list("hash")?,
            ranges,
        })
    }
}

/// One side of one key range.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Side {
    pub rows: i64,
    pub sums: Vec<String>,
    pub hash: String,
}

/// One key range, both sides.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeResult {
    pub label: String,
    pub source: Side,
    pub target: Side,
}

impl RangeResult {
    #[must_use]
    pub fn matches(&self) -> bool {
        self.source == self.target
    }
}

fn aggregate_sql(base: &str, spec: &ReconcileSpec, bucket: &str) -> String {
    let mut hashed: Vec<String> = spec.keys.clone();
    hashed.extend(spec.hash.iter().filter(|c| !spec.keys.contains(c)).cloned());
    let row_text = hashed
        .iter()
        .map(|c| format!("coalesce({}::text, '\\N')", quote(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let sums = spec.sums.iter().fold(String::new(), |mut out, c| {
        use std::fmt::Write as _;
        let _ = write!(out, ", coalesce(sum({})::text, '0')", quote(c));
        out
    });
    format!(
        "SELECT {bucket} AS bucket, count(*){sums},
                coalesce(sum(('x' || substr(md5(concat_ws('|', {row_text})), 1, 15))::bit(60)::bigint), 0)::text
         FROM ({base}) AS cdp_side GROUP BY 1 ORDER BY 1"
    )
}

fn side(
    client: &mut postgres::Client,
    sql: &str,
    sums: usize,
) -> Result<Vec<(i64, Side)>, Diagnostic> {
    let remediation = "check the reconcile columns exist on both sides";
    client
        .batch_execute("SET TIME ZONE 'UTC'")
        .map_err(|e| db_error("PLAT-RECON-002", &e, remediation))?;
    Ok(client
        .query(sql, &[])
        .map_err(|e| db_error("PLAT-RECON-002", &e, remediation))?
        .iter()
        .map(|row| {
            let bucket: i64 = row.get(0);
            let side = Side {
                rows: row.get(1),
                sums: (0..sums).map(|i| row.get::<_, String>(2 + i)).collect(),
                hash: row.get(2 + sums),
            };
            (bucket, side)
        })
        .collect())
}

/// Compares a `PostgreSQL` source (its configured table or query) with the
/// target table.
///
/// # Errors
/// Returns connection or query diagnostics (`PLAT-RECON-002`).
pub fn reconcile(
    source: (&str, &Value),
    target: (&str, &Value),
    spec: &ReconcileSpec,
) -> Result<Vec<RangeResult>, Diagnostic> {
    let (mut source_db, _) = connect(source.0, source.1)?;
    let (mut target_db, _) = connect(target.0, target.1)?;
    let source_base = base_query(&mut source_db, source.1)?;
    let target_name = target
        .1
        .get("table")
        .and_then(Value::as_str)
        .ok_or_else(|| Diagnostic::invalid("spec.sink.config.table", "required"))?;
    let target_base = format!(
        "SELECT * FROM {}",
        table(&mut target_db, target_name)?.quoted
    );
    let key = quote(&spec.keys[0]);
    let mut bounds: Option<(i64, i64)> = None;
    if spec.keys.len() == 1 && spec.ranges > 1 {
        for (db, base) in [
            (&mut source_db, &source_base),
            (&mut target_db, &target_base),
        ] {
            let row = db
                .query_one(
                    &format!("SELECT min({key})::int8, max({key})::int8 FROM ({base}) AS cdp_side"),
                    &[],
                )
                .map_err(|e| {
                    db_error(
                        "PLAT-RECON-002",
                        &e,
                        "range reconciliation needs an integer key",
                    )
                })?;
            if let (Some(low), Some(high)) =
                (row.get::<_, Option<i64>>(0), row.get::<_, Option<i64>>(1))
            {
                bounds = Some(bounds.map_or((low, high), |(l, h)| (l.min(low), h.max(high))));
            }
        }
    }
    let (bucket, labels): (String, Vec<String>) = match bounds {
        Some((low, high)) => {
            let n = i64::try_from(spec.ranges).unwrap_or(1);
            let width = ((i128::from(high) - i128::from(low)) / i128::from(n) + 1).max(1);
            let width = i64::try_from(width).unwrap_or(i64::MAX);
            let labels = (0..n)
                .map(|i| {
                    let start = low.saturating_add(i.saturating_mul(width));
                    format!("{start}..{}", start.saturating_add(width - 1).min(high))
                })
                .collect();
            (format!("(({key}::int8 - {low}) / {width})::int8"), labels)
        }
        None => ("0::int8".into(), vec!["all rows".into()]),
    };
    let source_rows = side(
        &mut source_db,
        &aggregate_sql(&source_base, spec, &bucket),
        spec.sums.len(),
    )?;
    let target_rows = side(
        &mut target_db,
        &aggregate_sql(&target_base, spec, &bucket),
        spec.sums.len(),
    )?;
    let empty = Side {
        rows: 0,
        sums: vec!["0".into(); spec.sums.len()],
        hash: "0".into(),
    };
    Ok(labels
        .iter()
        .enumerate()
        .map(|(i, label)| {
            let index = i64::try_from(i).unwrap_or(i64::MAX);
            let find = |rows: &[(i64, Side)]| {
                rows.iter()
                    .find(|(b, _)| *b == index)
                    .map_or_else(|| empty.clone(), |(_, s)| s.clone())
            };
            RangeResult {
                label: label.clone(),
                source: find(&source_rows),
                target: find(&target_rows),
            }
        })
        .collect())
}
