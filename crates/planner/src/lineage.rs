//! Column lineage from the plan (E7-4): which input columns each output
//! column is computed from, and how.
//!
//! The steps are followed from the source to the sink. A column is
//! traced through `filter`, `sort`, `deduplicate`, `quality` and `cast`
//! unchanged (a cast is a transformation), through `project`/`derive`
//! mappings and expressions, `aggregate` measures and group keys, `window`
//! columns and `lookup` fields (from the reference dataset). After a `join`,
//! `normalize` or `denormalize` the column lineage is unknown, and only
//! dataset lineage is reported.
//!
//! Inputs are numbered: 0 is the source, then each `join` or `lookup`
//! reference in step order ([`Lineage::references`]).
use crate::PlannedOperator;
use crate::pushdown::reads;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use transformation::ir::Operator;

/// How an output column relates to its inputs, least to most derived.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Derivation {
    /// The same value.
    Identity,
    /// Computed row by row.
    Transformation,
    /// Computed over groups of rows (aggregate, window).
    Aggregation,
}

/// An input column: which input, and its name there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Origin {
    pub input: usize,
    pub column: String,
}

/// One output column's lineage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnLineage {
    pub column: String,
    pub origins: Vec<Origin>,
    pub derivation: Derivation,
}

#[derive(Clone, Debug)]
struct Traced {
    origins: BTreeSet<Origin>,
    derivation: Derivation,
}

/// What the plan says about lineage.
#[derive(Clone, Debug, Default)]
pub struct Lineage {
    /// The `with` endpoint of each `join` and `lookup`, inputs 1, 2, ….
    pub references: Vec<Value>,
    /// Columns defined so far; `None` once lineage is unknown.
    columns: Option<BTreeMap<String, Traced>>,
    /// Whether columns not in the map pass through from the source.
    open: bool,
}

fn identity(input: usize, column: &str) -> Traced {
    Traced {
        origins: BTreeSet::from([Origin {
            input,
            column: column.to_owned(),
        }]),
        derivation: Derivation::Identity,
    }
}

fn names(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::String(one)) => vec![one.clone()],
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|i| {
                i.as_str()
                    .or_else(|| i.get("field").and_then(Value::as_str))
                    .map(str::to_owned)
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// `{ out: source }`, `[name]` or `name` as `(output, source)` pairs.
fn pairs(value: Option<&Value>) -> Vec<(String, String)> {
    match value {
        Some(Value::Object(map)) => map
            .iter()
            .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
            .collect(),
        other => names(other).into_iter().map(|n| (n.clone(), n)).collect(),
    }
}

/// `{ name: {function, field} }` or `[{ name, function, field }]`.
fn measures(value: Option<&Value>) -> Vec<(String, Option<String>)> {
    let field = |v: &Value| v.get("field").and_then(Value::as_str).map(str::to_owned);
    match value {
        Some(Value::Object(map)) => map.iter().map(|(k, v)| (k.clone(), field(v))).collect(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|i| {
                i.get("name")
                    .and_then(Value::as_str)
                    .map(|n| (n.to_owned(), field(i)))
            })
            .collect(),
        _ => Vec::new(),
    }
}

impl Lineage {
    fn lookup(&self, column: &str) -> Traced {
        match self.columns.as_ref().and_then(|c| c.get(column)) {
            Some(traced) => traced.clone(),
            None if self.open => identity(0, column),
            None => Traced {
                origins: BTreeSet::new(),
                derivation: Derivation::Transformation,
            },
        }
    }

    /// The lineage of a value computed from `columns`.
    fn derive(&self, columns: &BTreeSet<String>, at_least: Derivation) -> Traced {
        let mut out = Traced {
            origins: BTreeSet::new(),
            derivation: at_least,
        };
        for column in columns {
            let traced = self.lookup(column);
            out.origins.extend(traced.origins);
            out.derivation = out.derivation.max(traced.derivation);
        }
        out
    }

    fn unknown(&mut self) {
        self.columns = None;
    }

    fn step(&mut self, op: &PlannedOperator) {
        let p = &op.properties;
        if matches!(op.operator, Operator::Join | Operator::Lookup)
            && let Some(with) = p.get("with")
        {
            self.references.push(with.clone());
        }
        if self.columns.is_none() {
            return;
        }
        match op.operator {
            Operator::Scan
            | Operator::Sink
            | Operator::Filter
            | Operator::Sort
            | Operator::Deduplicate
            | Operator::Quality => {}
            Operator::Cast => {
                for field in names(p.get("field")) {
                    let mut traced = self.lookup(&field);
                    traced.derivation = traced.derivation.max(Derivation::Transformation);
                    self.define(field, traced);
                }
            }
            Operator::Project => self.project(p),
            Operator::Aggregate => {
                let mut next = BTreeMap::new();
                for key in names(p.get("group_by")) {
                    next.insert(key.clone(), self.lookup(&key));
                }
                for (name, field) in measures(p.get("measures")) {
                    let columns = field.into_iter().collect();
                    next.insert(name, self.derive(&columns, Derivation::Aggregation));
                }
                self.columns = Some(next);
                self.open = false;
            }
            Operator::Window => {
                let mut context: BTreeSet<String> =
                    names(p.get("partition_by")).into_iter().collect();
                context.extend(names(p.get("order_by")));
                for (name, field) in measures(p.get("columns")) {
                    let mut columns = context.clone();
                    columns.extend(field);
                    let traced = self.derive(&columns, Derivation::Aggregation);
                    self.define(name, traced);
                }
            }
            Operator::Lookup => {
                let input = self.references.len();
                for (output, reference) in pairs(p.get("fields")) {
                    self.define(output, identity(input, &reference));
                }
            }
            Operator::Join | Operator::Normalize | Operator::Denormalize => self.unknown(),
        }
    }

    fn define(&mut self, column: String, traced: Traced) {
        if let Some(columns) = self.columns.as_mut() {
            columns.insert(column, traced);
        }
    }

    fn project(&mut self, p: &Value) {
        let Some(mapping) = p.get("mapping").and_then(Value::as_object) else {
            return self.unknown();
        };
        let keep_input = p.get("keep_input").and_then(Value::as_bool) == Some(true);
        let mut defined = BTreeMap::new();
        for (name, source) in mapping {
            let traced = match source {
                Value::String(column) => self.lookup(column),
                Value::Object(o) => match o.get("expression").and_then(reads) {
                    Some(columns) => self.derive(&columns, Derivation::Transformation),
                    None => return self.unknown(),
                },
                _ => return self.unknown(),
            };
            defined.insert(name.clone(), traced);
        }
        if keep_input {
            for (name, traced) in defined {
                self.define(name, traced);
            }
        } else {
            self.columns = Some(defined);
            self.open = false;
        }
    }

    /// The lineage of each output column, or `None` when a step makes it
    /// unknown.
    #[must_use]
    pub fn columns(&self, output: &[String]) -> Option<Vec<ColumnLineage>> {
        self.columns.as_ref()?;
        Some(
            output
                .iter()
                .map(|column| {
                    let traced = self.lookup(column);
                    ColumnLineage {
                        column: column.clone(),
                        origins: traced.origins.into_iter().collect(),
                        derivation: traced.derivation,
                    }
                })
                .collect(),
        )
    }
}

/// Follows the plan's steps.
#[must_use]
pub fn analyze(operators: &[PlannedOperator]) -> Lineage {
    let mut lineage = Lineage {
        references: Vec::new(),
        columns: Some(BTreeMap::new()),
        open: true,
    };
    for op in operators {
        lineage.step(op);
    }
    lineage
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn op(operator: Operator, properties: Value) -> PlannedOperator {
        PlannedOperator {
            node_id: "n".into(),
            operator,
            properties,
            provenance: vec![],
        }
    }

    fn origins(lineage: &ColumnLineage) -> Vec<(usize, &str)> {
        lineage
            .origins
            .iter()
            .map(|o| (o.input, o.column.as_str()))
            .collect()
    }

    #[test]
    fn mappings_expressions_casts_and_lookups() {
        let lineage = analyze(&[
            op(Operator::Filter, json!({ "expression": "amount > 0" })),
            op(
                Operator::Project,
                json!({ "mapping": { "total": { "expression": "amount * qty" }, "name": "customer" }, "keep_input": true }),
            ),
            op(Operator::Cast, json!({ "field": "qty", "to": "float64" })),
            op(
                Operator::Lookup,
                json!({ "with": { "connector": "parquet" }, "key": "region", "fields": { "region_name": "name" } }),
            ),
        ]);
        assert_eq!(lineage.references.len(), 1);
        let columns = lineage
            .columns(&[
                "id".into(),
                "total".into(),
                "name".into(),
                "qty".into(),
                "region_name".into(),
            ])
            .unwrap();
        assert_eq!(origins(&columns[0]), [(0, "id")]);
        assert_eq!(columns[0].derivation, Derivation::Identity);
        assert_eq!(origins(&columns[1]), [(0, "amount"), (0, "qty")]);
        assert_eq!(columns[1].derivation, Derivation::Transformation);
        assert_eq!(origins(&columns[2]), [(0, "customer")]);
        assert_eq!(columns[2].derivation, Derivation::Identity);
        assert_eq!(columns[3].derivation, Derivation::Transformation, "cast");
        assert_eq!(origins(&columns[4]), [(1, "name")]);
    }

    #[test]
    fn a_closed_projection_and_aggregates() {
        let lineage = analyze(&[
            op(
                Operator::Project,
                json!({ "mapping": { "dept": "department", "pay": "salary" } }),
            ),
            op(
                Operator::Aggregate,
                json!({ "group_by": ["dept"], "measures": [{ "name": "n", "function": "count" }, { "name": "avg_pay", "function": "avg", "field": "pay" }] }),
            ),
        ]);
        let columns = lineage
            .columns(&["dept".into(), "n".into(), "avg_pay".into(), "other".into()])
            .unwrap();
        assert_eq!(
            (origins(&columns[0]), columns[0].derivation),
            (vec![(0, "department")], Derivation::Identity)
        );
        assert_eq!(
            (origins(&columns[1]), columns[1].derivation),
            (vec![], Derivation::Aggregation)
        );
        assert_eq!(
            (origins(&columns[2]), columns[2].derivation),
            (vec![(0, "salary")], Derivation::Aggregation)
        );
        assert_eq!(origins(&columns[3]), [], "not produced by the steps");
    }

    #[test]
    fn windows_depend_on_partition_and_order() {
        let lineage = analyze(&[op(
            Operator::Window,
            json!({ "partition_by": ["customer"], "order_by": [{ "field": "at" }], "columns": { "running": { "function": "sum", "field": "amount" } } }),
        )]);
        let columns = lineage.columns(&["running".into()]).unwrap();
        assert_eq!(
            origins(&columns[0]),
            [(0, "amount"), (0, "at"), (0, "customer")]
        );
        assert_eq!(columns[0].derivation, Derivation::Aggregation);
    }

    #[test]
    fn joins_leave_column_lineage_unknown_but_count_the_input() {
        let lineage = analyze(&[op(
            Operator::Join,
            json!({ "with": { "connector": "postgresql" }, "on": ["id"] }),
        )]);
        assert_eq!(lineage.references.len(), 1);
        assert_eq!(lineage.columns(&["id".into()]), None);
    }
}
