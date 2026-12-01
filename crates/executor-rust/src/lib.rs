use executor_api::{ExecutionReport, Executor};
use pipeline_model::{Pipeline, Transformation};
use planner::{ExecutorKind, PhysicalPlan};
use platform_core::{Diagnostic, DiagnosticKind, DiagnosticSeverity};
use serde_json::Value;
use std::collections::BTreeMap;

pub type Row = BTreeMap<String, Value>;
pub struct NativeExecutor;
impl Executor for NativeExecutor {
    fn name(&self) -> &'static str {
        "native-rust"
    }
    fn execute(&self, plan: &PhysicalPlan) -> Result<ExecutionReport, Diagnostic> {
        if plan.executor != ExecutorKind::NativeRust {
            return Err(Diagnostic {
                kind: DiagnosticKind::Execution,
                severity: DiagnosticSeverity::Error,
                code: "PLAT-EXEC-001".into(),
                message: "native executor received incompatible plan".into(),
                path: None,
                remediation: Some("select the native executor or re-plan the pipeline".into()),
            });
        }
        Ok(ExecutionReport {
            rows_read: 0,
            rows_written: 0,
            retries: 0,
        })
    }
}

/// Executes the Lean-profile row operators with deterministic, in-memory semantics.
pub fn transform_rows(mut rows: Vec<Row>, pipeline: &Pipeline) -> Result<Vec<Row>, Diagnostic> {
    for transformation in &pipeline.spec.transformations {
        rows = apply_transformation(rows, transformation)?;
    }
    Ok(rows)
}

fn argument<'a>(transformation: &'a Transformation, name: &str) -> Result<&'a Value, Diagnostic> {
    Pipeline::transformation_argument(transformation, name).ok_or_else(|| {
        Diagnostic::invalid(
            format!("{}.{}", transformation.kind, name),
            "required argument is missing",
        )
    })
}

fn apply_transformation(
    rows: Vec<Row>,
    transformation: &Transformation,
) -> Result<Vec<Row>, Diagnostic> {
    match transformation.kind.as_str() {
        "filter" => filter_rows(rows, transformation),
        "project" => project_rows(rows, transformation),
        "cast" => cast_rows(rows, transformation),
        "deduplicate" => deduplicate_rows(rows, transformation),
        "sort" => sort_rows(rows, transformation),
        other => Err(unsupported_transformation(other)),
    }
}

fn filter_rows(rows: Vec<Row>, transformation: &Transformation) -> Result<Vec<Row>, Diagnostic> {
    let predicate = Pipeline::transformation_argument(transformation, "predicate");
    let field = Pipeline::transformation_argument(transformation, "field")
        .or_else(|| predicate.and_then(|value| value.get("field")))
        .ok_or_else(|| Diagnostic::invalid("filter.field", "required argument is missing"))?
        .as_str()
        .ok_or_else(|| Diagnostic::invalid("filter.field", "must be a string"))?;
    let operator = Pipeline::transformation_argument(transformation, "operator")
        .or_else(|| predicate.and_then(|value| value.get("operator")))
        .and_then(Value::as_str)
        .unwrap_or("equals");
    let wanted = Pipeline::transformation_argument(transformation, "value")
        .or_else(|| predicate.and_then(|value| value.get("value")))
        .ok_or_else(|| Diagnostic::invalid("filter.value", "required argument is missing"))?;
    Ok(rows
        .into_iter()
        .filter(|row| match (operator, row.get(field)) {
            ("equals", Some(value)) => value == wanted,
            ("not_equals", Some(value)) => value != wanted,
            _ => false,
        })
        .collect())
}

fn project_rows(rows: Vec<Row>, transformation: &Transformation) -> Result<Vec<Row>, Diagnostic> {
    let mapping = argument(transformation, "mapping")?
        .as_object()
        .ok_or_else(|| Diagnostic::invalid("project.mapping", "must be an object"))?;
    Ok(rows
        .into_iter()
        .map(|row| {
            mapping
                .iter()
                .filter_map(|(target, source)| {
                    let source = source
                        .get("source")
                        .and_then(Value::as_str)
                        .or_else(|| source.as_str())?;
                    row.get(source)
                        .cloned()
                        .map(|value| (target.clone(), value))
                })
                .collect()
        })
        .collect())
}

fn cast_rows(rows: Vec<Row>, transformation: &Transformation) -> Result<Vec<Row>, Diagnostic> {
    let field = argument(transformation, "field")?
        .as_str()
        .ok_or_else(|| Diagnostic::invalid("cast.field", "must be a string"))?;
    let target = argument(transformation, "to")?
        .as_str()
        .ok_or_else(|| Diagnostic::invalid("cast.to", "must be a string"))?;
    rows.into_iter()
        .map(|mut row| {
            if let Some(value) = row.get(field).cloned() {
                row.insert(field.into(), cast(value, target)?);
            }
            Ok(row)
        })
        .collect()
}

fn deduplicate_rows(
    rows: Vec<Row>,
    transformation: &Transformation,
) -> Result<Vec<Row>, Diagnostic> {
    let keys = Pipeline::transformation_argument(transformation, "keys")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            Diagnostic::invalid("deduplicate.keys", "must be an array of field names")
        })?;
    let keys = keys
        .iter()
        .map(|key| {
            key.as_str()
                .ok_or_else(|| Diagnostic::invalid("deduplicate.keys", "each key must be a string"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if keys.is_empty() {
        return Err(Diagnostic::invalid(
            "deduplicate.keys",
            "must contain at least one field name",
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    Ok(rows
        .into_iter()
        .filter(|row| {
            let key = keys
                .iter()
                .map(|name| row.get(*name).map_or_else(|| "M".into(), value_key))
                .collect::<Vec<_>>()
                .join("\u{1f}");
            seen.insert(key)
        })
        .collect())
}

fn sort_rows(rows: Vec<Row>, transformation: &Transformation) -> Result<Vec<Row>, Diagnostic> {
    let field = argument(transformation, "field")?
        .as_str()
        .ok_or_else(|| Diagnostic::invalid("sort.field", "must be a string"))?;
    let order = Pipeline::transformation_argument(transformation, "order")
        .and_then(Value::as_str)
        .unwrap_or("asc");
    let descending = match order {
        value if value.eq_ignore_ascii_case("asc") => false,
        value if value.eq_ignore_ascii_case("desc") => true,
        _ => return Err(Diagnostic::invalid("sort.order", "must be 'asc' or 'desc'")),
    };
    let mut rows = rows;
    rows.sort_by(|left, right| {
        let ordering = value_text(left.get(field).unwrap_or(&Value::Null))
            .cmp(&value_text(right.get(field).unwrap_or(&Value::Null)));
        if descending {
            ordering.reverse()
        } else {
            ordering
        }
    });
    Ok(rows)
}

fn unsupported_transformation(kind: &str) -> Diagnostic {
    Diagnostic {
        kind: DiagnosticKind::Execution,
        severity: DiagnosticSeverity::Error,
        code: "PLAT-EXEC-002".into(),
        message: format!("unsupported native transformation '{kind}'"),
        path: None,
        remediation: Some(
            "use a supported Lean transformation or select a compatible executor".into(),
        ),
    }
}

fn cast(value: Value, target: &str) -> Result<Value, Diagnostic> {
    let text = value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned);
    match target {
        "string" => Ok(Value::String(text)),
        "integer" => text
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .map_err(|_| Diagnostic::invalid("cast", "cannot convert value to integer")),
        "float" => text
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .ok_or_else(|| Diagnostic::invalid("cast", "cannot convert value to float")),
        "boolean" => text
            .parse::<bool>()
            .map(Value::Bool)
            .map_err(|_| Diagnostic::invalid("cast", "cannot convert value to boolean")),
        _ => Err(Diagnostic::invalid(
            "cast.to",
            "supported targets: string, integer, float, boolean",
        )),
    }
}

fn value_text(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

fn value_key(value: &Value) -> String {
    let serialized = value.to_string();
    format!("V{}:{serialized}", serialized.len())
}

#[cfg(test)]
mod row_tests {
    use super::*;
    use pipeline_model::Pipeline;
    #[test]
    fn filters_projects_and_casts() {
        let p=Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec:\n  profile: lean\n  source: { connector: csv }\n  transformations:\n    - { type: filter, field: active, value: true }\n    - type: project\n      mapping: { years: age }\n    - { type: cast, field: years, to: integer }\n  sink: { connector: postgresql }").unwrap();
        let rows = vec![BTreeMap::from([
            ("active".into(), Value::Bool(true)),
            ("age".into(), Value::String("42".into())),
        ])];
        let got = transform_rows(rows, &p).unwrap();
        assert_eq!(got[0]["years"], 42);
    }
    #[test]
    fn deduplicates_then_sorts_stably() {
        let p=Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec:\n  profile: lean\n  source: { connector: csv }\n  transformations:\n    - { type: deduplicate, keys: [id] }\n    - { type: sort, field: name, order: asc }\n  sink: { connector: postgresql }").unwrap();
        let rows = vec![
            Row::from([("id".into(), 1.into()), ("name".into(), "z".into())]),
            Row::from([("id".into(), 1.into()), ("name".into(), "a".into())]),
            Row::from([("id".into(), 2.into()), ("name".into(), "b".into())]),
        ];
        let got = transform_rows(rows, &p).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0]["name"], "b");
    }

    #[test]
    fn rejects_invalid_deduplicate_and_sort_arguments() {
        let invalid_deduplicate = Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec:\n  profile: lean\n  source: { connector: csv }\n  transformations:\n    - { type: deduplicate, keys: [] }\n  sink: { connector: postgresql }").unwrap();
        let error = transform_rows(vec![], &invalid_deduplicate).unwrap_err();
        assert_eq!(error.path.as_deref(), Some("deduplicate.keys"));

        let invalid_sort = Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: p }\nspec:\n  profile: lean\n  source: { connector: csv }\n  transformations:\n    - { type: sort, field: id, order: sideways }\n  sink: { connector: postgresql }").unwrap();
        let error = transform_rows(vec![], &invalid_sort).unwrap_err();
        assert_eq!(error.path.as_deref(), Some("sort.order"));
    }
}
