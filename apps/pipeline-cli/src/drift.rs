//! Schema drift (E7-6): the columns a run writes are compared with those the
//! last committed run wrote (kept in its checkpoint), and the sink's
//! `schema_drift` policy decides what happens, before any row is written.
//!
//! | Policy | New column | Removed column | Type change |
//! | --- | --- | --- | --- |
//! | `warn` (default) | written | not written | written |
//! | `fail` | run fails | run fails | run fails |
//! | `ignore_new` | dropped | not written | run fails |
//! | `evolve` | added to the target table, then written | not written | run fails |
//!
//! Every change is recorded in the evidence. A failing run fails with
//! `PLAT-DRIFT-001` before it writes anything.

use data_batch::arrow::array::RecordBatch;
use platform_core::Diagnostic;
use serde::Serialize;
use serde_json::Value;
use state::store::ColumnSchema;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Policy {
    Warn,
    Fail,
    IgnoreNew,
    Evolve,
}

/// One column that differs from the last committed run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SchemaChange {
    pub column: String,
    /// `added`, `removed` or `type_changed`.
    pub change: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    /// What the run did about it.
    pub action: String,
}

/// A database sink that `evolve` can add columns to.
pub(crate) struct Target {
    pub connector: String,
    pub url: String,
    pub config: Value,
}

pub(crate) struct Drift {
    policy: Policy,
    previous: Option<Vec<ColumnSchema>>,
    target: Option<Target>,
    keep: Option<Vec<usize>>,
    started: bool,
    pub changes: Vec<SchemaChange>,
    /// The columns this run wrote.
    pub written: Option<Vec<ColumnSchema>>,
}

fn columns(batch: &RecordBatch) -> Vec<ColumnSchema> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| ColumnSchema {
            name: f.name().clone(),
            data_type: f.data_type().to_string(),
        })
        .collect()
}

fn change(
    column: &str,
    kind: &str,
    from: Option<&str>,
    to: Option<&str>,
    action: &str,
) -> SchemaChange {
    SchemaChange {
        column: column.to_owned(),
        change: kind.to_owned(),
        from: from.map(str::to_owned),
        to: to.map(str::to_owned),
        action: action.to_owned(),
    }
}

impl Drift {
    pub fn new(
        sink: &Value,
        previous: Option<Vec<ColumnSchema>>,
        target: Option<Target>,
    ) -> Result<Self, Diagnostic> {
        let policy = match sink.get("schema_drift").and_then(Value::as_str) {
            None | Some("warn") => Policy::Warn,
            Some("fail") => Policy::Fail,
            Some("ignore_new") => Policy::IgnoreNew,
            Some("evolve") => Policy::Evolve,
            Some(_) => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.schema_drift",
                    "use warn, fail, ignore_new or evolve",
                )
                .with_code("PLAT-DRIFT-003"));
            }
        };
        Ok(Self {
            policy,
            previous,
            target,
            keep: None,
            started: false,
            changes: Vec::new(),
            written: None,
        })
    }

    /// Checks the first batch against the last committed schema and applies
    /// the policy; later batches only get the same projection.
    pub fn apply(&mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        if !self.started {
            self.started = true;
            self.first(batch)?;
        }
        match &self.keep {
            Some(indices) => batch.project(indices).map_err(|e| {
                Diagnostic::invalid("schema_drift", e.to_string()).with_code("PLAT-DRIFT-001")
            }),
            None => Ok(batch.clone()),
        }
    }

    fn first(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let current = columns(batch);
        let previous = self.previous.clone().unwrap_or_else(|| current.clone());
        let known = |name: &str| previous.iter().find(|c| c.name == name);
        let mut dropped = Vec::new();
        for column in &current {
            match known(&column.name) {
                None => {
                    let action = match self.policy {
                        Policy::IgnoreNew => {
                            dropped.push(column.name.clone());
                            "dropped"
                        }
                        Policy::Evolve if self.target.is_some() => "added to the target",
                        _ => "written",
                    };
                    self.changes.push(change(
                        &column.name,
                        "added",
                        None,
                        Some(&column.data_type),
                        action,
                    ));
                }
                Some(old) if old.data_type != column.data_type => {
                    self.changes.push(change(
                        &column.name,
                        "type_changed",
                        Some(&old.data_type),
                        Some(&column.data_type),
                        "written",
                    ));
                }
                Some(_) => {}
            }
        }
        for old in &previous {
            if !current.iter().any(|c| c.name == old.name) {
                self.changes.push(change(
                    &old.name,
                    "removed",
                    Some(&old.data_type),
                    None,
                    "not written",
                ));
            }
        }
        let refused: Vec<String> = self
            .changes
            .iter()
            .filter(|c| {
                self.policy == Policy::Fail
                    || (self.policy != Policy::Warn && c.change == "type_changed")
            })
            .map(|c| match (&c.from, &c.to) {
                (Some(from), Some(to)) => format!("{} {} ({from} → {to})", c.column, c.change),
                _ => format!("{} {}", c.column, c.change),
            })
            .collect();
        if !refused.is_empty() {
            for c in &mut self.changes {
                c.action = "run failed".into();
            }
            return Err(Diagnostic::invalid(
                "spec.sink.config.schema_drift",
                format!("the output schema changed since the last run: {}", refused.join(", ")),
            )
            .with_code("PLAT-DRIFT-001")
            .with_remediation(
                "map the change with a project or cast step, or set schema_drift to evolve or ignore_new",
            ));
        }
        if !dropped.is_empty() {
            self.keep = Some(
                current
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| !dropped.contains(&c.name))
                    .map(|(i, _)| i)
                    .collect(),
            );
        }
        self.written = Some(
            current
                .into_iter()
                .filter(|c| !dropped.contains(&c.name))
                .collect(),
        );
        if self.policy == Policy::Evolve {
            self.evolve(batch)?;
        }
        Ok(())
    }

    /// Adds the output columns the target lacks; on a first run that is
    /// every column missing from the table.
    fn evolve(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let Some(target) = &self.target else {
            return Ok(());
        };
        // ODBC targets cannot evolve: only a real new column is an error.
        if target.connector == "odbc" && !self.changes.iter().any(|c| c.change == "added") {
            return Ok(());
        }
        let fields: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect();
        let added = connectors::evolve::add_columns(
            &target.connector,
            &target.url,
            &target.config,
            &fields,
        )?;
        for name in added {
            if let Some(existing) = self.changes.iter_mut().find(|c| c.column == name) {
                existing.action = "added to the target".into();
            } else {
                let data_type = fields
                    .iter()
                    .find(|(n, _)| *n == name)
                    .map(|(_, t)| t.to_string());
                self.changes.push(change(
                    &name,
                    "added",
                    None,
                    data_type.as_deref(),
                    "added to the target",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_batch::arrow::array::{Int64Array, StringArray};
    use data_batch::arrow::datatypes::{DataType, Field, Schema};
    use serde_json::json;
    use std::sync::Arc;

    fn batch(extra: bool, id_type: DataType) -> RecordBatch {
        let mut fields = vec![Field::new("id", id_type.clone(), false)];
        let mut columns: Vec<Arc<dyn data_batch::arrow::array::Array>> = vec![match id_type {
            DataType::Utf8 => Arc::new(StringArray::from(vec!["1"])),
            _ => Arc::new(Int64Array::from(vec![1])),
        }];
        if extra {
            fields.push(Field::new("email", DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from(vec!["a@b"])));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    fn baseline() -> Vec<ColumnSchema> {
        columns(&batch(false, DataType::Int64))
    }

    fn drift(policy: &str) -> Drift {
        Drift::new(&json!({ "schema_drift": policy }), Some(baseline()), None).unwrap()
    }

    #[test]
    fn policies_for_a_new_column() {
        let mut warn = drift("warn");
        assert_eq!(
            warn.apply(&batch(true, DataType::Int64))
                .unwrap()
                .num_columns(),
            2
        );
        assert_eq!(warn.changes[0].change, "added");
        assert_eq!(warn.changes[0].action, "written");

        let mut ignore = drift("ignore_new");
        let out = ignore.apply(&batch(true, DataType::Int64)).unwrap();
        assert_eq!(out.num_columns(), 1);
        assert_eq!(
            ignore
                .apply(&batch(true, DataType::Int64))
                .unwrap()
                .num_columns(),
            1
        );
        assert_eq!(ignore.changes[0].action, "dropped");
        assert_eq!(
            ignore.written.as_ref().unwrap().len(),
            1,
            "the dropped column is not recorded as written"
        );

        let mut fail = drift("fail");
        let error = fail.apply(&batch(true, DataType::Int64)).unwrap_err();
        assert_eq!(error.code, "PLAT-DRIFT-001");
        assert!(error.message.contains("email added"));
    }

    #[test]
    fn type_changes_fail_unless_warned_and_first_runs_set_the_baseline() {
        let error = drift("evolve")
            .apply(&batch(false, DataType::Utf8))
            .unwrap_err();
        assert!(
            error.message.contains("id type_changed (Int64 → Utf8)"),
            "{}",
            error.message
        );
        let mut warn = drift("warn");
        warn.apply(&batch(false, DataType::Utf8)).unwrap();
        assert_eq!(warn.changes[0].change, "type_changed");
        let mut removed = drift("ignore_new");
        removed.apply(&batch(false, DataType::Int64)).unwrap();
        assert_eq!(removed.changes, Vec::<SchemaChange>::new());
        let mut first = Drift::new(&json!({ "schema_drift": "fail" }), None, None).unwrap();
        first.apply(&batch(true, DataType::Int64)).unwrap();
        assert!(
            first.changes.is_empty(),
            "nothing to compare on a first run"
        );
        assert!(Drift::new(&json!({ "schema_drift": "maybe" }), None, None).is_err());
    }
}
