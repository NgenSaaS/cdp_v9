//! Data quality rules as a plan operator (E7-2).
//!
//! ```yaml
//! - type: quality
//!   rules:
//!     - { name: email_valid, check: "email like '%@%'", on_fail: quarantine }
//!     - { name: one_row_per_id, unique: [id], on_fail: fail }
//!     - { name: amount_positive, check: "amount > 0", on_fail: warn }
//!   quarantine: { path: rejects/orders.jsonl }   # or { table: quality_rejects }
//! ```
//!
//! A `check` passes when the expression is true; false or null fails. A
//! `unique` rule fails every repeat of a key already seen in the run.
//! * `warn` keeps the row and counts it.
//! * `quarantine` removes the row and hands it to the runner with the names
//!   of every rule it broke (its reason codes).
//! * `fail` stops the run before anything is committed (`PLAT-QUAL-001`).
//!
//! Messages and reports carry rule names and counts, never values.
use crate::expr::Evaluator;
use data_batch::arrow::array::{Array, BooleanArray, RecordBatch};
use data_batch::arrow::compute::filter_record_batch;
use data_batch::arrow::row::{RowConverter, SortField};
use data_batch::arrow::util::display::ArrayFormatter;
use platform_core::Diagnostic;
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OnFail {
    Warn,
    Quarantine,
    Fail,
}

#[derive(Clone, Debug, PartialEq)]
enum Check {
    Expression(Evaluator),
    Unique(Vec<String>),
}

#[derive(Clone, Debug, PartialEq)]
struct Rule {
    name: String,
    check: Check,
    on_fail: OnFail,
}

/// Where quarantined rows go.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QuarantineTarget {
    /// The runner's default file for this run.
    Default,
    Path(String),
    Table(String),
}

/// One rule's totals for the run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RuleReport {
    pub name: String,
    pub on_fail: Option<OnFail>,
    pub checked: u64,
    pub failed: u64,
}

/// A row removed by a quarantine rule: its values as text and the rules it broke.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct QuarantinedRow {
    pub reasons: Vec<String>,
    pub record: Map<String, Value>,
}

#[derive(Default)]
struct State {
    reports: Vec<RuleReport>,
    seen: Vec<(Option<RowConverter>, HashSet<Vec<u8>>)>,
    quarantined: Vec<QuarantinedRow>,
}

/// The quality step. Clones share one state, so the runner can keep a handle.
#[derive(Clone)]
pub struct QualityStep {
    rules: Vec<Rule>,
    pub quarantine: QuarantineTarget,
    state: Arc<Mutex<State>>,
}

impl std::fmt::Debug for QualityStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QualityStep")
            .field("rules", &self.rules)
            .finish_non_exhaustive()
    }
}

impl PartialEq for QualityStep {
    fn eq(&self, other: &Self) -> bool {
        self.rules == other.rules && self.quarantine == other.quarantine
    }
}

fn invalid(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("quality.{path}"), message).with_code("PLAT-QUAL-002")
}

impl QualityStep {
    /// Parses the `rules` and `quarantine` arguments.
    ///
    /// # Errors
    /// Returns `PLAT-QUAL-002` for a malformed rule, or the parser's diagnostic.
    pub fn from_arguments(
        rules: Option<&Value>,
        quarantine: Option<&Value>,
    ) -> Result<Self, Diagnostic> {
        let list = rules
            .and_then(Value::as_array)
            .filter(|r| !r.is_empty())
            .ok_or_else(|| invalid("rules", "give at least one rule"))?;
        let mut parsed = Vec::with_capacity(list.len());
        let mut names = HashSet::new();
        for (index, rule) in list.iter().enumerate() {
            let at = format!("rules[{index}]");
            let name = rule
                .get("name")
                .and_then(Value::as_str)
                .filter(|n| !n.trim().is_empty())
                .ok_or_else(|| invalid(&at, "needs a name"))?;
            if !names.insert(name.to_owned()) {
                return Err(invalid(&at, format!("duplicate rule name '{name}'")));
            }
            let on_fail = match rule
                .get("on_fail")
                .and_then(Value::as_str)
                .unwrap_or("fail")
            {
                "warn" => OnFail::Warn,
                "quarantine" => OnFail::Quarantine,
                "fail" => OnFail::Fail,
                _ => return Err(invalid(&at, "on_fail must be warn, quarantine or fail")),
            };
            let check = match (
                rule.get("check").and_then(Value::as_str),
                rule.get("unique").and_then(Value::as_array),
            ) {
                (Some(text), None) => Check::Expression(
                    Evaluator::parse(text)
                        .map_err(|d| d.with_path(format!("quality.{at}.check")))?,
                ),
                (None, Some(columns)) => Check::Unique(
                    columns
                        .iter()
                        .map(|c| c.as_str().map(str::to_owned))
                        .collect::<Option<Vec<_>>>()
                        .filter(|c| !c.is_empty())
                        .ok_or_else(|| invalid(&at, "unique needs column names"))?,
                ),
                _ => return Err(invalid(&at, "give exactly one of check or unique")),
            };
            parsed.push(Rule {
                name: name.to_owned(),
                check,
                on_fail,
            });
        }
        let quarantine = match quarantine {
            None => QuarantineTarget::Default,
            Some(q) => match (
                q.get("path").and_then(Value::as_str),
                q.get("table").and_then(Value::as_str),
            ) {
                (Some(path), None) => QuarantineTarget::Path(path.to_owned()),
                (None, Some(table)) => QuarantineTarget::Table(table.to_owned()),
                _ => return Err(invalid("quarantine", "give path or table")),
            },
        };
        let state = State {
            reports: parsed
                .iter()
                .map(|r| RuleReport {
                    name: r.name.clone(),
                    on_fail: Some(r.on_fail),
                    ..RuleReport::default()
                })
                .collect(),
            seen: parsed.iter().map(|_| (None, HashSet::new())).collect(),
            quarantined: Vec::new(),
        };
        Ok(Self {
            rules: parsed,
            quarantine,
            state: Arc::new(Mutex::new(state)),
        })
    }

    /// Rule names, for explain.
    #[must_use]
    pub fn rule_names(&self) -> Vec<String> {
        self.rules.iter().map(|r| r.name.clone()).collect()
    }

    /// Type-checks expression rules against the input schema.
    ///
    /// # Errors
    /// Returns `PLAT-EXPR-002` for a non-boolean or ill-typed check.
    pub fn check_schema(
        &self,
        schema: &data_batch::arrow::datatypes::Schema,
    ) -> Result<(), Diagnostic> {
        for rule in &self.rules {
            match &rule.check {
                Check::Expression(evaluator) => {
                    let (_, data_type) = evaluator.resolve(schema)?;
                    if !matches!(
                        data_type,
                        transformation::ast::DataType::Boolean
                            | transformation::ast::DataType::Null
                    ) {
                        return Err(invalid(&rule.name, "check must be a true/false condition")
                            .with_code("PLAT-EXPR-002"));
                    }
                }
                Check::Unique(columns) => {
                    for column in columns {
                        schema.index_of(column).map_err(|_| {
                            invalid(&rule.name, format!("unknown column '{column}'"))
                        })?;
                    }
                }
            }
        }
        Ok(())
    }

    fn state(&self) -> Result<std::sync::MutexGuard<'_, State>, Diagnostic> {
        self.state
            .lock()
            .map_err(|_| Diagnostic::invalid("quality", "state poisoned"))
    }

    /// Per-rule totals so far.
    #[must_use]
    pub fn reports(&self) -> Vec<RuleReport> {
        self.state().map(|s| s.reports.clone()).unwrap_or_default()
    }

    /// Takes the rows quarantined since the last call.
    #[must_use]
    pub fn drain_quarantined(&self) -> Vec<QuarantinedRow> {
        self.state()
            .map(|mut s| std::mem::take(&mut s.quarantined))
            .unwrap_or_default()
    }

    fn unique_failures(
        columns: &[String],
        batch: &RecordBatch,
        slot: &mut (Option<RowConverter>, HashSet<Vec<u8>>),
    ) -> Result<Vec<bool>, Diagnostic> {
        let arrays = columns
            .iter()
            .map(|c| {
                batch
                    .schema()
                    .index_of(c)
                    .map(|i| batch.column(i).clone())
                    .map_err(|_| invalid("unique", format!("unknown column '{c}'")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let converter = match &mut slot.0 {
            Some(converter) => converter,
            empty @ None => empty.insert(
                RowConverter::new(
                    arrays
                        .iter()
                        .map(|a| SortField::new(a.data_type().clone()))
                        .collect(),
                )
                .map_err(|e| data_batch::arrow_error("quality", &e))?,
            ),
        };
        let rows = converter
            .convert_columns(&arrays)
            .map_err(|e| data_batch::arrow_error("quality", &e))?;
        Ok((0..rows.num_rows())
            .map(|i| !slot.1.insert(rows.row(i).as_ref().to_vec()))
            .collect())
    }

    /// Checks one batch and returns the rows to keep.
    ///
    /// # Errors
    /// `PLAT-QUAL-001` when a `fail` rule is broken; expression errors otherwise.
    pub fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let rows = batch.num_rows();
        let mut reasons: Vec<Vec<String>> = vec![Vec::new(); rows];
        let mut state = self.state()?;
        for (index, rule) in self.rules.iter().enumerate() {
            let failed: Vec<bool> = match &rule.check {
                Check::Expression(evaluator) => {
                    let mask = evaluator.evaluate(batch)?;
                    let mask = mask
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| invalid(&rule.name, "check must be true/false"))?;
                    (0..rows)
                        .map(|i| mask.is_null(i) || !mask.value(i))
                        .collect()
                }
                Check::Unique(columns) => {
                    Self::unique_failures(columns, batch, &mut state.seen[index])?
                }
            };
            let count = failed.iter().filter(|f| **f).count() as u64;
            let report = &mut state.reports[index];
            report.checked += rows as u64;
            report.failed += count;
            if count == 0 {
                continue;
            }
            match rule.on_fail {
                OnFail::Warn => {}
                OnFail::Fail => {
                    return Err(Diagnostic::invalid(
                        format!("quality rule {}", rule.name),
                        format!(
                            "{count} row(s) in this batch failed rule '{}'; nothing was committed",
                            rule.name
                        ),
                    )
                    .with_code("PLAT-QUAL-001")
                    .with_remediation(
                        "fix the source data, or change on_fail to quarantine or warn",
                    ));
                }
                OnFail::Quarantine => {
                    for (row, failed) in failed.iter().enumerate() {
                        if *failed {
                            reasons[row].push(rule.name.clone());
                        }
                    }
                }
            }
        }
        if reasons.iter().all(Vec::is_empty) {
            return Ok(batch.clone());
        }
        let formatters = batch
            .columns()
            .iter()
            .map(|c| {
                ArrayFormatter::try_new(c.as_ref(), &Default::default())
                    .map_err(|e| data_batch::arrow_error("quality", &e))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schema = batch.schema();
        for (row, why) in reasons
            .iter()
            .enumerate()
            .filter(|(_, why)| !why.is_empty())
        {
            let record = schema
                .fields()
                .iter()
                .zip(&formatters)
                .enumerate()
                .map(|(i, (field, formatter))| {
                    let value = if batch.column(i).is_null(row) {
                        Value::Null
                    } else {
                        Value::String(formatter.value(row).to_string())
                    };
                    (field.name().clone(), value)
                })
                .collect();
            state.quarantined.push(QuarantinedRow {
                reasons: why.clone(),
                record,
            });
        }
        let keep: BooleanArray = reasons.iter().map(|why| Some(why.is_empty())).collect();
        filter_record_batch(batch, &keep).map_err(|e| data_batch::arrow_error("quality", &e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_batch::rows::{Row, rows_to_batch};
    use serde_json::json;

    fn batch(values: Value) -> RecordBatch {
        let rows: Vec<Row> = serde_json::from_value(values).unwrap();
        rows_to_batch(&rows).unwrap()
    }

    fn step(rules: Value) -> QualityStep {
        QualityStep::from_arguments(Some(&rules), None).unwrap()
    }

    #[test]
    fn warn_quarantine_and_unique_across_batches() {
        let step = step(json!([
            {"name": "email_valid", "check": "email like '%@%'", "on_fail": "quarantine"},
            {"name": "one_per_id", "unique": ["id"], "on_fail": "quarantine"},
            {"name": "amount_positive", "check": "amount > 0", "on_fail": "warn"}
        ]));
        let first = step
            .apply(&batch(json!([
                {"id": 1, "email": "a@x", "amount": 5},
                {"id": 2, "email": "bad", "amount": -1},
                {"id": 3, "email": null, "amount": 1}
            ])))
            .unwrap();
        assert_eq!(first.num_rows(), 1);
        let second = step
            .apply(&batch(json!([
                {"id": 1, "email": "b@x", "amount": 0},
                {"id": 4, "email": "c@x", "amount": 2}
            ])))
            .unwrap();
        assert_eq!(
            second.num_rows(),
            1,
            "id 1 repeats a key from the first batch"
        );
        let quarantined = step.drain_quarantined();
        assert_eq!(quarantined.len(), 3);
        assert_eq!(quarantined[0].reasons, vec!["email_valid"]);
        assert_eq!(quarantined[0].record["email"], json!("bad"));
        assert_eq!(
            quarantined[1].reasons,
            vec!["email_valid"],
            "null fails a check"
        );
        assert_eq!(quarantined[2].reasons, vec!["one_per_id"]);
        assert_eq!(step.drain_quarantined(), Vec::new());
        let reports = step.reports();
        assert_eq!((reports[0].checked, reports[0].failed), (5, 2));
        assert_eq!((reports[1].checked, reports[1].failed), (5, 1));
        assert_eq!(reports[2].failed, 2, "warn counts but keeps rows");
    }

    #[test]
    fn fail_rule_stops_without_values_and_config_errors() {
        let step = step(json!([{"name": "id_present", "check": "id is not null"}]));
        let error = step
            .apply(&batch(
                json!([{"id": null, "secret": "s3cr3t"}, {"id": 2, "secret": "x"}]),
            ))
            .unwrap_err();
        assert_eq!(error.code, "PLAT-QUAL-001");
        assert!(error.message.contains("1 row(s)") && !error.message.contains("s3cr3t"));
        for bad in [
            json!([]),
            json!([{"name": "a"}]),
            json!([{"name": "a", "check": "x", "unique": ["x"]}]),
            json!([{"name": "a", "check": "x"}, {"name": "a", "check": "y"}]),
            json!([{"name": "a", "check": "x", "on_fail": "drop"}]),
        ] {
            assert_eq!(
                QualityStep::from_arguments(Some(&bad), None)
                    .unwrap_err()
                    .code,
                "PLAT-QUAL-002",
                "{bad}"
            );
        }
        assert_eq!(
            QualityStep::from_arguments(Some(&json!([{"name": "a", "check": "x >"}])), None)
                .unwrap_err()
                .code,
            "PLAT-EXPR-001"
        );
    }
}
