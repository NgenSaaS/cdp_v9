//! Predicate and projection pushdown to SQL sources (E3-4).
//!
//! **Filters.** The leading `filter` steps become *candidates*: a list of
//! clauses, all of which must hold, each an OR of atoms (`column op
//! literal`, `IS [NOT] NULL`, `IN (...)`). A source applies a candidate
//! clause only when it can express every atom exactly for that column's
//! type, and skips it otherwise. The pipeline's own filter still runs.
//! - **Why it is safe:** a source may return extra rows, but never drops a
//!   row the filter would keep. Pushed and non-pushed runs therefore write
//!   the same rows.
//! - **What is never pushed:** NOT around a compound condition, functions,
//!   arithmetic, and comparisons between two columns.
//!
//! **Columns.** When the steps up to a `project` (without `keep_input`) or an
//! `aggregate` reference only known columns, the source reads just those.
//! Any step whose column use is unknown keeps every column. So does a
//! quality step, whose quarantine records hold whole rows.

use crate::PlannedOperator;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use transformation::ast::Expression;
use transformation::ir::Operator;

/// One comparison a source may evaluate.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Atom {
    pub column: String,
    /// `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `in`, `is_null` or `not_null`.
    pub op: String,
    /// The literal(s): one for comparisons, several for `in`, none for nulls.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<Value>,
}

/// What the plan offers the source.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Pushdown {
    /// Clauses that must all hold; each is an OR of atoms.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<Vec<Atom>>,
    /// The only source columns the pipeline uses, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,
}

impl Pushdown {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.filters.is_empty() && self.columns.is_none()
    }
}

fn literal(expression: &Expression) -> Option<Value> {
    match expression {
        Expression::Literal(value) if !value.is_null() => Some(value.clone()),
        Expression::Unary { op, expression } if op == "-" => match expression.as_ref() {
            Expression::Literal(Value::Number(n)) => n
                .as_f64()
                .and_then(|f| serde_json::Number::from_f64(-f))
                .map(|negative| {
                    n.as_i64()
                        .map_or(Value::Number(negative), |i| Value::from(-i))
                }),
            _ => None,
        },
        _ => None,
    }
}

fn comparison(op: &str, flipped: bool) -> Option<&'static str> {
    Some(match (op, flipped) {
        ("=", _) => "eq",
        ("<>" | "!=", _) => "ne",
        ("<", false) | (">", true) => "lt",
        ("<=", false) | (">=", true) => "le",
        (">", false) | ("<", true) => "gt",
        (">=", false) | ("<=", true) => "ge",
        _ => return None,
    })
}

/// One atom, if the expression is a simple column test.
fn atom(expression: &Expression) -> Option<Atom> {
    match expression {
        Expression::Binary { op, left, right } => {
            let (column, value, flipped) = match (left.as_ref(), right.as_ref()) {
                (Expression::FieldRef(c), other) => (c, literal(other)?, false),
                (other, Expression::FieldRef(c)) => (c, literal(other)?, true),
                _ => return None,
            };
            Some(Atom {
                column: column.clone(),
                op: comparison(op, flipped)?.into(),
                values: vec![value],
            })
        }
        Expression::NullPredicate {
            expression,
            negated,
        } => match expression.as_ref() {
            Expression::FieldRef(c) => Some(Atom {
                column: c.clone(),
                op: if *negated { "not_null" } else { "is_null" }.into(),
                values: Vec::new(),
            }),
            _ => None,
        },
        Expression::InList {
            expression,
            list,
            negated: false,
        } => match expression.as_ref() {
            Expression::FieldRef(c) => Some(Atom {
                column: c.clone(),
                op: "in".into(),
                values: list.iter().map(literal).collect::<Option<Vec<_>>>()?,
            }),
            _ => None,
        },
        _ => None,
    }
}

/// An OR of atoms, if every branch is one.
fn disjunction(expression: &Expression, out: &mut Vec<Atom>) -> bool {
    match expression {
        Expression::Binary { op, left, right } if op == "or" => {
            disjunction(left, out) && disjunction(right, out)
        }
        other => atom(other).is_some_and(|a| {
            out.push(a);
            true
        }),
    }
}

/// The clauses of an AND; clauses that are not simple are left out, which
/// only widens what the source returns.
fn clauses(expression: &Expression, out: &mut Vec<Vec<Atom>>) {
    match expression {
        Expression::Binary { op, left, right } if op == "and" => {
            clauses(left, out);
            clauses(right, out);
        }
        other => {
            let mut atoms = Vec::new();
            if disjunction(other, &mut atoms) {
                out.push(atoms);
            }
        }
    }
}

fn expression_of(properties: &Value) -> Option<Expression> {
    let text = properties.get("expression")?.as_str()?;
    transformation::parser::parse(text).ok()
}

pub(crate) fn references(expression: &Expression, out: &mut BTreeSet<String>) {
    match expression {
        Expression::Literal(_) => {}
        Expression::FieldRef(name) => {
            out.insert(name.clone());
        }
        Expression::Unary { expression, .. }
        | Expression::Cast { expression, .. }
        | Expression::NullPredicate { expression, .. } => references(expression, out),
        Expression::Binary { left, right, .. } => {
            references(left, out);
            references(right, out);
        }
        Expression::FunctionCall { arguments, .. } => {
            for argument in arguments {
                references(argument, out);
            }
        }
        Expression::Case {
            branches,
            otherwise,
        } => {
            for (when, then) in branches {
                references(when, out);
                references(then, out);
            }
            references(otherwise, out);
        }
        Expression::InList {
            expression, list, ..
        } => {
            references(expression, out);
            for item in list {
                references(item, out);
            }
        }
    }
}

/// Columns an expression in text reads; `None` if it does not parse.
pub(crate) fn reads(text: &Value) -> Option<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    references(
        &transformation::parser::parse(text.as_str()?).ok()?,
        &mut out,
    );
    Some(out)
}

fn names(value: Option<&Value>) -> Option<Vec<String>> {
    match value? {
        Value::Array(items) => items
            .iter()
            .map(|i| {
                i.as_str()
                    .map(str::to_owned)
                    .or_else(|| i.get("field").and_then(Value::as_str).map(str::to_owned))
            })
            .collect(),
        Value::String(s) => Some(vec![s.clone()]),
        _ => None,
    }
}

/// The source columns the steps read, if a projection or aggregate bounds
/// them.
fn needed_columns(operators: &[PlannedOperator]) -> Option<Vec<String>> {
    let mut needed = BTreeSet::new();
    let mut defined: BTreeSet<String> = BTreeSet::new();
    let mut add = |columns: BTreeSet<String>, defined: &BTreeSet<String>| {
        needed.extend(columns.into_iter().filter(|c| !defined.contains(c)));
    };
    for op in operators {
        let p = &op.properties;
        match op.operator {
            Operator::Filter => add(reads(p.get("expression")?)?, &defined),
            Operator::Cast | Operator::Sort | Operator::Deduplicate => {
                let mut columns: BTreeSet<String> = BTreeSet::new();
                for key in ["field", "by", "keys"] {
                    if let Some(list) = names(p.get(key)) {
                        columns.extend(list);
                    } else if p.get(key).is_some() {
                        return None;
                    }
                }
                add(columns, &defined);
            }
            Operator::Project => {
                // `derive` compiles to a project that keeps its input.
                let mapping = p.get("mapping")?.as_object()?;
                let keep_input = p.get("keep_input").and_then(Value::as_bool) == Some(true);
                let mut columns = BTreeSet::new();
                for source in mapping.values() {
                    match source {
                        Value::String(name) => {
                            columns.insert(name.clone());
                        }
                        Value::Object(o) => columns.extend(reads(o.get("expression")?)?),
                        _ => return None,
                    }
                }
                add(columns, &defined);
                if !keep_input {
                    return Some(needed.into_iter().collect());
                }
                defined.extend(mapping.keys().cloned());
            }
            Operator::Aggregate => {
                let mut columns: BTreeSet<String> = names(p.get("group_by"))
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                let measures: Vec<&Value> = match p.get("measures") {
                    Some(Value::Array(list)) => list.iter().collect(),
                    Some(Value::Object(map)) => map.values().collect(),
                    _ => return None,
                };
                for measure in measures {
                    if let Some(field) = measure.get("field") {
                        columns.insert(field.as_str()?.to_owned());
                    }
                }
                add(columns, &defined);
                return Some(needed.into_iter().collect());
            }
            Operator::Scan | Operator::Sink => {}
            _ => return None,
        }
    }
    None
}

/// What a plan's operators allow a SQL source to do for them.
#[must_use]
pub fn analyze(operators: &[PlannedOperator]) -> Pushdown {
    let mut filters = Vec::new();
    for op in operators {
        if op.operator != Operator::Filter {
            break;
        }
        match expression_of(&op.properties) {
            Some(expression) => clauses(&expression, &mut filters),
            None => break,
        }
    }
    Pushdown {
        filters,
        columns: needed_columns(operators),
    }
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
            provenance: Vec::new(),
        }
    }

    fn filter(text: &str) -> PlannedOperator {
        op(Operator::Filter, json!({ "expression": text }))
    }

    #[test]
    fn simple_clauses_are_offered_and_the_rest_are_left_out() {
        let p = analyze(&[filter(
            "amount >= 100 and (region = 'N' or region in ('S', 'E')) and upper(name) = 'X' and not (a = 1 or b = 2) and 5 < qty and deleted_at is null and -3 <> delta",
        )]);
        let ops: Vec<Vec<(&str, &str)>> = p
            .filters
            .iter()
            .map(|c| {
                c.iter()
                    .map(|a| (a.column.as_str(), a.op.as_str()))
                    .collect()
            })
            .collect();
        assert_eq!(
            ops,
            [
                vec![("amount", "ge")],
                vec![("region", "eq"), ("region", "in")],
                vec![("qty", "gt")],
                vec![("deleted_at", "is_null")],
                vec![("delta", "ne")],
            ]
        );
        assert_eq!(p.filters[4][0].values, [json!(-3)]);
    }

    #[test]
    fn only_leading_filters_are_pushed() {
        let p = analyze(&[
            filter("a > 1"),
            op(Operator::Deduplicate, json!({ "keys": ["id"] })),
            filter("b > 1"),
        ]);
        assert_eq!(p.filters.len(), 1);
    }

    #[test]
    fn projection_follows_a_terminal_project_or_aggregate() {
        let ops = [
            filter("status = 'OK'"),
            op(
                Operator::Project,
                json!({ "mapping": { "id": "order_id", "total": { "expression": "qty * price" } } }),
            ),
        ];
        assert_eq!(
            analyze(&ops).columns.unwrap(),
            ["order_id", "price", "qty", "status"]
        );
        let derived = [
            op(
                Operator::Project,
                json!({ "mapping": { "net": { "expression": "amount - fee" }, "amount": { "expression": "cast(amount as integer)" } }, "keep_input": true }),
            ),
            op(
                Operator::Project,
                json!({ "mapping": { "id": "id", "net": "net", "amount": "amount" } }),
            ),
        ];
        assert_eq!(
            analyze(&derived).columns.unwrap(),
            ["amount", "fee", "id"],
            "derived net is not a source column"
        );
        let aggregate = [op(
            Operator::Aggregate,
            json!({ "group_by": ["region"], "measures": [{ "name": "n", "function": "count" }, { "name": "s", "function": "sum", "field": "amount" }] }),
        )];
        assert_eq!(analyze(&aggregate).columns.unwrap(), ["amount", "region"]);
        let open = [filter("a > 1")];
        assert_eq!(
            analyze(&open).columns,
            None,
            "every column reaches the sink"
        );
        let quality = [
            op(Operator::Quality, json!({ "rules": [] })),
            op(Operator::Project, json!({ "mapping": { "a": "a" } })),
        ];
        assert_eq!(
            analyze(&quality).columns,
            None,
            "quarantine keeps whole rows"
        );
        let keep = [op(
            Operator::Project,
            json!({ "mapping": { "a": "a" }, "keep_input": true }),
        )];
        assert_eq!(
            analyze(&keep).columns,
            None,
            "keep_input without a final project"
        );
    }
}
