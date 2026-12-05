//! The arguments of the relational transformations, parsed from the plan.
//!
//! ```yaml
//! - type: join          # inner (default), left, right, full, semi or anti
//!   with: { connector: postgresql, config: { url: secret://crm, table: customers } }
//!   on: [customer_id]   # or { customer_id: id } when the names differ
//!   how: left
//!   prefix: customer_   # for right columns whose names clash (default right_)
//! - type: lookup        # adds fields by a key that is unique in the reference
//!   with: { connector: parquet, config: { path: /ref/regions.parquet } }
//!   key: region_code    # or { region_code: code }
//!   fields: [region_name]   # or { region: region_name }
//!   on_missing: keep    # keep (nulls), drop or fail
//! - type: aggregate
//!   group_by: [department]
//!   measures:          # a map gives columns in name order; a list keeps its order
//!     - { name: employees, function: count }    # rows; with field: non-null values
//!     - { name: average_salary, function: avg, field: salary }
//! - type: window
//!   partition_by: [customer_id]
//!   order_by: [{ field: ordered_at }]          # or [ordered_at]; order: desc
//!   columns:
//!     n: { function: row_number }
//!     previous: { function: lag, field: amount, offset: 1, default: 0 }
//!     running_total: { function: sum, field: amount }
//! - type: normalize     # columns to rows
//!   columns: [q1, q2, q3, q4]
//!   name: quarter       # default name
//!   value: amount       # default value
//!   keep_nulls: false
//! - type: denormalize   # rows to columns
//!   group_by: [id]
//!   name: quarter
//!   value: amount
//!   columns: [q1, q2, q3, q4]
//!   function: first     # first (default), last, sum, avg, min, max or count
//! ```
//!
//! Window aggregates (`sum`, `avg`, `min`, `max`, `count`) run row by row
//! in the declared order, ties in input order, or over the whole partition
//! without an order; `first_value` and `last_value` see the whole partition.
//!
//! Orders: sort is stable (nulls last ascending, first descending);
//! deduplicate, lookup and window keep the input order; join keeps the left
//! order, then the right order, with right-only rows last; aggregate and
//! denormalize are ordered by their group keys (nulls last); normalize gives
//! each input row's columns in the listed order. Join keys never match nulls.
use datafusion::common::ScalarValue;
use executor_native::arrow_ops::LeanOperator;
use planner::PlannedOperator;
use platform_core::Diagnostic;
use serde_json::{Map, Value};
use transformation::ir::Operator;

/// One unit of execution.
pub enum Step {
    /// Consecutive row-level operators, run by the native operators.
    Native(Vec<LeanOperator>),
    /// `(column, descending)` keys.
    Sort(Vec<(String, bool)>),
    Deduplicate(Vec<String>),
    Join(JoinSpec),
    Lookup(LookupSpec),
    Aggregate(AggregateSpec),
    Window(WindowSpec),
    Normalize(NormalizeSpec),
    Denormalize(DenormalizeSpec),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinHow {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
}

pub struct JoinSpec {
    pub with: Value,
    /// `(left, right)` key pairs.
    pub on: Vec<(String, String)>,
    pub how: JoinHow,
    pub prefix: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Missing {
    Keep,
    Drop,
    Fail,
}

pub struct LookupSpec {
    pub with: Value,
    pub key: Vec<(String, String)>,
    /// `(output name, reference column)`.
    pub fields: Vec<(String, String)>,
    pub on_missing: Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Function {
    Count,
    CountDistinct,
    Sum,
    Avg,
    Min,
    Max,
    First,
    Last,
    RowNumber,
    Rank,
    DenseRank,
    Lag,
    Lead,
}

impl Function {
    fn parse(text: &str, path: &str) -> Result<Self, Diagnostic> {
        Ok(match text.to_ascii_lowercase().as_str() {
            "count" => Self::Count,
            "count_distinct" => Self::CountDistinct,
            "sum" => Self::Sum,
            "avg" | "mean" => Self::Avg,
            "min" => Self::Min,
            "max" => Self::Max,
            "first" | "first_value" => Self::First,
            "last" | "last_value" => Self::Last,
            "row_number" => Self::RowNumber,
            "rank" => Self::Rank,
            "dense_rank" => Self::DenseRank,
            "lag" => Self::Lag,
            "lead" => Self::Lead,
            other => {
                return Err(invalid(path, format!("unknown function '{other}'")));
            }
        })
    }
}

pub struct Measure {
    pub name: String,
    pub function: Function,
    pub field: Option<String>,
}

pub struct AggregateSpec {
    pub group_by: Vec<String>,
    pub measures: Vec<Measure>,
}

pub struct WindowColumn {
    pub name: String,
    pub function: Function,
    pub field: Option<String>,
    pub offset: i64,
    pub default: Option<ScalarValue>,
}

pub struct WindowSpec {
    pub partition_by: Vec<String>,
    pub order_by: Vec<(String, bool)>,
    pub columns: Vec<WindowColumn>,
}

pub struct NormalizeSpec {
    pub keep: Option<Vec<String>>,
    pub columns: Vec<String>,
    pub name: String,
    pub value: String,
    pub keep_nulls: bool,
}

pub struct DenormalizeSpec {
    pub group_by: Vec<String>,
    pub name: String,
    pub value: String,
    pub columns: Vec<String>,
    pub function: Function,
}

/// The argument is named in the message: the path becomes the transformation.
fn invalid(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(path, format!("{path}: {}", message.into())).with_code("PLAT-EXEC-002")
}

/// `{name: {..}}` (in name order) or `[{name, ..}]` (in list order).
fn named_entries(value: Option<&Value>, path: &str) -> Result<Vec<(String, Value)>, Diagnostic> {
    let entries: Vec<(String, Value)> = match value {
        Some(Value::Object(map)) => map.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.get("name")
                    .and_then(Value::as_str)
                    .map(|n| (n.to_owned(), item.clone()))
                    .ok_or_else(|| invalid(path, "each entry needs a name"))
            })
            .collect::<Result<_, _>>()?,
        _ => Vec::new(),
    };
    if entries.is_empty() {
        return Err(invalid(
            path,
            "map output names to { function, field }, or list { name, function, field }",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    if let Some((dup, _)) = entries.iter().find(|(n, _)| !seen.insert(n.clone())) {
        return Err(invalid(path, format!("'{dup}' is named twice")));
    }
    Ok(entries)
}

fn names(value: Option<&Value>, path: &str) -> Result<Vec<String>, Diagnostic> {
    match value {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(one)) => Ok(vec![one.clone()]),
        Some(Value::Array(items)) => items
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| invalid(path, "must be column names"))
            })
            .collect(),
        Some(_) => Err(invalid(path, "must be a column name or a list of them")),
    }
}

/// `[a, b]`, `a` or `{a: x, b: y}` as `(left, right)` pairs.
fn pairs(value: Option<&Value>, path: &str) -> Result<Vec<(String, String)>, Diagnostic> {
    let out = match value {
        Some(Value::Object(map)) => map
            .iter()
            .map(|(k, v)| {
                v.as_str()
                    .map(|r| (k.clone(), r.to_owned()))
                    .ok_or_else(|| invalid(path, "map each name to a column name"))
            })
            .collect::<Result<Vec<_>, _>>()?,
        other => names(other, path)?
            .into_iter()
            .map(|n| (n.clone(), n))
            .collect(),
    };
    if out.is_empty() {
        return Err(invalid(path, "required"));
    }
    Ok(out)
}

fn text(properties: &Map<String, Value>, key: &str, default: &str) -> Result<String, Diagnostic> {
    match properties.get(key) {
        None | Some(Value::Null) => Ok(default.to_owned()),
        Some(Value::String(s)) if !s.is_empty() => Ok(s.clone()),
        Some(_) => Err(invalid(key, "must be text")),
    }
}

fn endpoint(properties: &Map<String, Value>, path: &str) -> Result<Value, Diagnostic> {
    let with = properties
        .get("with")
        .filter(|w| w.get("connector").and_then(Value::as_str).is_some())
        .ok_or_else(|| {
            invalid(
                &format!("{path}.with"),
                "give { connector, config } for the other dataset",
            )
        })?;
    Ok(with.clone())
}

/// `[{field, order}]`, `[name]` or one name, as `(column, descending)`.
fn order(value: Option<&Value>, path: &str) -> Result<Vec<(String, bool)>, Diagnostic> {
    let items = match value {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(items)) => items.clone(),
        Some(other) => vec![other.clone()],
    };
    items
        .iter()
        .map(|item| {
            let (field, order) = match item {
                Value::String(name) => (name.clone(), "asc".to_owned()),
                Value::Object(o) => (
                    o.get("field")
                        .and_then(Value::as_str)
                        .ok_or_else(|| invalid(path, "each entry needs a field"))?
                        .to_owned(),
                    o.get("order")
                        .and_then(Value::as_str)
                        .unwrap_or("asc")
                        .to_owned(),
                ),
                _ => return Err(invalid(path, "use names or { field, order }")),
            };
            match order.to_ascii_lowercase().as_str() {
                "asc" => Ok((field, false)),
                "desc" => Ok((field, true)),
                _ => Err(invalid(path, "order must be asc or desc")),
            }
        })
        .collect()
}

fn scalar(value: &Value) -> Option<ScalarValue> {
    match value {
        Value::Bool(b) => Some(ScalarValue::Boolean(Some(*b))),
        Value::Number(n) => n
            .as_i64()
            .map(|i| ScalarValue::Int64(Some(i)))
            .or_else(|| n.as_f64().map(|f| ScalarValue::Float64(Some(f)))),
        Value::String(s) => Some(ScalarValue::Utf8(Some(s.clone()))),
        _ => None,
    }
}

fn aggregate(p: &Map<String, Value>) -> Result<AggregateSpec, Diagnostic> {
    let measures = named_entries(p.get("measures"), "aggregate.measures")?
        .into_iter()
        .map(|(name, m)| {
            let path = format!("aggregate.measures.{name}");
            let function = m
                .get("function")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid(&path, "needs a function"))?;
            Ok(Measure {
                name,
                function: Function::parse(function, &path)?,
                field: m.get("field").and_then(Value::as_str).map(str::to_owned),
            })
        })
        .collect::<Result<Vec<_>, Diagnostic>>()?;
    Ok(AggregateSpec {
        group_by: names(p.get("group_by"), "aggregate.group_by")?,
        measures,
    })
}

fn window(p: &Map<String, Value>) -> Result<WindowSpec, Diagnostic> {
    let columns = named_entries(p.get("columns"), "window.columns")?
        .into_iter()
        .map(|(name, c)| {
            let path = format!("window.columns.{name}");
            let function = c
                .get("function")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid(&path, "needs a function"))?;
            Ok(WindowColumn {
                name,
                function: Function::parse(function, &path)?,
                field: c.get("field").and_then(Value::as_str).map(str::to_owned),
                offset: c.get("offset").and_then(Value::as_i64).unwrap_or(1),
                default: c.get("default").and_then(scalar),
            })
        })
        .collect::<Result<Vec<_>, Diagnostic>>()?;
    Ok(WindowSpec {
        partition_by: names(p.get("partition_by"), "window.partition_by")?,
        order_by: order(p.get("order_by"), "window.order_by")?,
        columns,
    })
}

fn step(planned: &PlannedOperator) -> Result<Step, Diagnostic> {
    let empty = Map::new();
    let p = planned.properties.as_object().unwrap_or(&empty);
    Ok(match &planned.operator {
        Operator::Sort if p.contains_key("by") => Step::Sort(order(p.get("by"), "sort.by")?),
        Operator::Join => Step::Join(JoinSpec {
            with: endpoint(p, "join")?,
            on: pairs(p.get("on"), "join.on")?,
            how: match text(p, "how", "inner")?.to_ascii_lowercase().as_str() {
                "inner" => JoinHow::Inner,
                "left" => JoinHow::Left,
                "right" => JoinHow::Right,
                "full" | "outer" => JoinHow::Full,
                "semi" => JoinHow::Semi,
                "anti" => JoinHow::Anti,
                _ => {
                    return Err(invalid(
                        "join.how",
                        "use inner, left, right, full, semi or anti",
                    ));
                }
            },
            prefix: text(p, "prefix", "right_")?,
        }),
        Operator::Lookup => Step::Lookup(LookupSpec {
            with: endpoint(p, "lookup")?,
            key: pairs(p.get("key"), "lookup.key")?,
            fields: pairs(p.get("fields"), "lookup.fields")?,
            on_missing: match text(p, "on_missing", "keep")?.as_str() {
                "keep" => Missing::Keep,
                "drop" => Missing::Drop,
                "fail" => Missing::Fail,
                _ => return Err(invalid("lookup.on_missing", "use keep, drop or fail")),
            },
        }),
        Operator::Aggregate => Step::Aggregate(aggregate(p)?),
        Operator::Window => Step::Window(window(p)?),
        Operator::Normalize => Step::Normalize(NormalizeSpec {
            keep: p
                .get("keep")
                .map(|k| names(Some(k), "normalize.keep"))
                .transpose()?,
            columns: names(p.get("columns"), "normalize.columns")?,
            name: text(p, "name", "name")?,
            value: text(p, "value", "value")?,
            keep_nulls: p
                .get("keep_nulls")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }),
        Operator::Denormalize => {
            let columns = names(p.get("columns"), "denormalize.columns")?;
            let mut seen = std::collections::HashSet::new();
            if columns.is_empty() || !columns.iter().all(|c| seen.insert(c)) {
                return Err(invalid(
                    "denormalize.columns",
                    "list the distinct values that become columns",
                ));
            }
            Step::Denormalize(DenormalizeSpec {
                group_by: names(p.get("group_by"), "denormalize.group_by")?,
                name: text(p, "name", "name")?,
                value: text(p, "value", "value")?,
                columns,
                function: Function::parse(&text(p, "function", "first")?, "denormalize.function")?,
            })
        }
        operator => {
            let native = LeanOperator::from_transformation(&pipeline_model::Transformation {
                kind: format!("{operator:?}").to_lowercase(),
                arguments: p.clone().into_iter().collect(),
            })?;
            match native {
                LeanOperator::Sort { field, descending } => Step::Sort(vec![(field, descending)]),
                LeanOperator::Deduplicate { keys } => Step::Deduplicate(keys),
                row_level => Step::Native(vec![row_level]),
            }
        }
    })
}

/// The plan's operators as steps; consecutive row-level operators run together.
///
/// # Errors
/// Returns an argument diagnostic naming the transformation.
pub fn steps(operators: &[PlannedOperator]) -> Result<Vec<Step>, Diagnostic> {
    let mut out: Vec<Step> = Vec::new();
    for planned in operators {
        let next = step(planned).map_err(|mut d| {
            d.path = Some(planned.provenance.join(", "));
            d
        })?;
        match (out.last_mut(), next) {
            (Some(Step::Native(ops)), Step::Native(more)) => ops.extend(more),
            (_, next) => out.push(next),
        }
    }
    // No operators is a valid plan: the rows pass through unchanged (an
    // analytical-profile copy picks DataFusion before it has work to do).
    Ok(out)
}
