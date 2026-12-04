//! Lean native operators on Arrow record batches (E1-3, ADR-0009).
//!
//! Semantics, where they deliberately differ from the v9 row executor:
//! * **Filter** coerces the literal to the column's type; an impossible
//!   coercion is an error (`PLAT-EXEC-003`) instead of silently matching
//!   nothing. Nulls never match.
//! * **Project** fails when a source column does not exist.
//! * **Sort** orders by the column's type (numbers numerically, not as text),
//!   is stable, and places nulls last for `asc` and first for `desc`
//!   (`PostgreSQL` defaults).
//! * **Cast** fails the run on the first value that cannot convert.
//! * **Deduplicate** keeps the first occurrence across the whole stream.
use crate::expr::Evaluator;
use data_batch::arrow::array::{
    Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, new_null_array,
};
use data_batch::arrow::compute::kernels::cmp::{eq, neq};
use data_batch::arrow::compute::{
    CastOptions, SortColumn, SortOptions, cast_with_options, concat_batches, filter_record_batch,
    lexsort_to_indices, take_record_batch,
};
use data_batch::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use data_batch::arrow::row::{RowConverter, SortField};
use data_batch::{BatchStream, arrow_error};
use futures::StreamExt;
use pipeline_model::{Pipeline, Transformation};
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Comparison {
    Equals,
    NotEquals,
}

/// Where a projected column comes from.
#[derive(Clone, Debug, PartialEq)]
pub enum ProjectSource {
    Column(String),
    Expression(Evaluator),
}

#[derive(Clone, Debug, PartialEq)]
pub enum LeanOperator {
    Filter {
        field: String,
        comparison: Comparison,
        value: Value,
    },
    /// Keeps rows where a boolean expression is true (E1-4).
    Where(Evaluator),
    /// `(target, source)` pairs, in output order. With `keep_input`, input
    /// columns pass through and targets replace or append (`derive`).
    Project {
        mapping: Vec<(String, ProjectSource)>,
        keep_input: bool,
    },
    Cast {
        field: String,
        to: DataType,
    },
    Deduplicate {
        keys: Vec<String>,
    },
    Sort {
        field: String,
        descending: bool,
    },
    /// Data quality rules (E7-2).
    Quality(crate::quality::QualityStep),
}

fn invalid(path: &str, message: &str) -> Diagnostic {
    Diagnostic::invalid(path, message)
}

fn exec_error(message: String) -> Diagnostic {
    Diagnostic::invalid("execution", message).with_code("PLAT-EXEC-003")
}

fn str_arg<'a>(t: &'a Transformation, name: &str) -> Option<&'a str> {
    Pipeline::transformation_argument(t, name).and_then(Value::as_str)
}

impl LeanOperator {
    /// Parses a declarative transformation (same arguments as the v9 row executor).
    ///
    /// # Errors
    /// Returns a validation diagnostic for missing or malformed arguments.
    pub fn from_transformation(t: &Transformation) -> Result<Self, Diagnostic> {
        match t.kind.as_str() {
            "filter" => parse_filter(t),
            "project" => parse_project(t),
            "derive" => parse_derive(t),
            "quality" => crate::quality::QualityStep::from_arguments(
                Pipeline::transformation_argument(t, "rules"),
                Pipeline::transformation_argument(t, "quarantine"),
            )
            .map(LeanOperator::Quality),
            "cast" => parse_cast(t),
            "deduplicate" => parse_deduplicate(t),
            "sort" => parse_sort(t),
            other => Err(Diagnostic::invalid(
                "transformation",
                format!("unsupported native transformation '{other}'"),
            )
            .with_code("PLAT-EXEC-002")),
        }
    }

    /// Whether the operator needs the whole input before emitting output.
    #[must_use]
    pub fn is_blocking(&self) -> bool {
        matches!(self, Self::Sort { .. })
    }
}

fn expression_arg(t: &Transformation, path: &str) -> Result<Option<Evaluator>, Diagnostic> {
    let text = ["expression", "condition"]
        .iter()
        .find_map(|name| Pipeline::transformation_argument(t, name));
    text.map(|value| {
        let text = value
            .as_str()
            .ok_or_else(|| invalid(path, "expression must be a string"))?;
        Evaluator::parse(text).map_err(|mut d| {
            d.path = Some(path.into());
            d
        })
    })
    .transpose()
}

fn parse_filter(t: &Transformation) -> Result<LeanOperator, Diagnostic> {
    if let Some(evaluator) = expression_arg(t, "filter.expression")? {
        return Ok(LeanOperator::Where(evaluator));
    }
    let predicate = Pipeline::transformation_argument(t, "predicate");
    let pick = |name: &str| {
        Pipeline::transformation_argument(t, name).or_else(|| predicate.and_then(|p| p.get(name)))
    };
    let field = pick("field")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("filter.field", "must be a string"))?;
    let comparison = match pick("operator").and_then(Value::as_str).unwrap_or("equals") {
        "equals" => Comparison::Equals,
        "not_equals" => Comparison::NotEquals,
        _ => return Err(invalid("filter.operator", "supported: equals, not_equals")),
    };
    let value = pick("value")
        .cloned()
        .ok_or_else(|| invalid("filter.value", "required argument is missing"))?;
    Ok(LeanOperator::Filter {
        field: field.into(),
        comparison,
        value,
    })
}

fn project_source(target: &str, value: &Value) -> Result<ProjectSource, Diagnostic> {
    let path = format!("project.mapping.{target}");
    if let Some(column) = value
        .as_str()
        .or_else(|| value.get("source").and_then(Value::as_str))
    {
        return Ok(ProjectSource::Column(column.to_owned()));
    }
    let text = value
        .get("expression")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            invalid(
                &path,
                "each value must name a source column or give an expression",
            )
        })?;
    Evaluator::parse(text)
        .map(ProjectSource::Expression)
        .map_err(|mut d| {
            d.path = Some(path);
            d
        })
}

fn parse_project(t: &Transformation) -> Result<LeanOperator, Diagnostic> {
    let mapping = Pipeline::transformation_argument(t, "mapping")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("project.mapping", "must be an object"))?
        .iter()
        .map(|(target, value)| Ok((target.clone(), project_source(target, value)?)))
        .collect::<Result<_, Diagnostic>>()?;
    let keep_input = Pipeline::transformation_argument(t, "keep_input")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok(LeanOperator::Project {
        mapping,
        keep_input,
    })
}

/// `derive: { fields: { name: "expression" } }` adds or replaces columns.
fn parse_derive(t: &Transformation) -> Result<LeanOperator, Diagnostic> {
    let mapping = Pipeline::transformation_argument(t, "fields")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("derive.fields", "must map column names to expressions"))?
        .iter()
        .map(|(target, value)| {
            let text = value.as_str().ok_or_else(|| {
                invalid(
                    &format!("derive.fields.{target}"),
                    "must be an expression string",
                )
            })?;
            Ok((
                target.clone(),
                project_source(target, &serde_json::json!({ "expression": text }))?,
            ))
        })
        .collect::<Result<Vec<_>, Diagnostic>>()?;
    if mapping.is_empty() {
        return Err(invalid("derive.fields", "must contain at least one column"));
    }
    Ok(LeanOperator::Project {
        mapping,
        keep_input: true,
    })
}

fn parse_cast(t: &Transformation) -> Result<LeanOperator, Diagnostic> {
    let field = str_arg(t, "field").ok_or_else(|| invalid("cast.field", "must be a string"))?;
    let to = match str_arg(t, "to").ok_or_else(|| invalid("cast.to", "must be a string"))? {
        "string" => DataType::Utf8,
        "integer" => DataType::Int64,
        "float" => DataType::Float64,
        "boolean" => DataType::Boolean,
        "date" => DataType::Date32,
        _ => {
            return Err(invalid(
                "cast.to",
                "supported targets: string, integer, float, boolean, date",
            ));
        }
    };
    Ok(LeanOperator::Cast {
        field: field.into(),
        to,
    })
}

fn parse_deduplicate(t: &Transformation) -> Result<LeanOperator, Diagnostic> {
    let keys = Pipeline::transformation_argument(t, "keys")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("deduplicate.keys", "must be an array of field names"))?
        .iter()
        .map(|k| {
            k.as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid("deduplicate.keys", "each key must be a string"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if keys.is_empty() {
        return Err(invalid(
            "deduplicate.keys",
            "must contain at least one field name",
        ));
    }
    Ok(LeanOperator::Deduplicate { keys })
}

fn parse_sort(t: &Transformation) -> Result<LeanOperator, Diagnostic> {
    let field = str_arg(t, "field").ok_or_else(|| invalid("sort.field", "must be a string"))?;
    let order = str_arg(t, "order").unwrap_or("asc");
    let descending = if order.eq_ignore_ascii_case("asc") {
        false
    } else if order.eq_ignore_ascii_case("desc") {
        true
    } else {
        return Err(invalid("sort.order", "must be 'asc' or 'desc'"));
    };
    Ok(LeanOperator::Sort {
        field: field.into(),
        descending,
    })
}

/// Parses every transformation of a pipeline.
///
/// # Errors
/// Returns the first argument error.
pub fn operators(pipeline: &Pipeline) -> Result<Vec<LeanOperator>, Diagnostic> {
    pipeline
        .spec
        .transformations
        .iter()
        .map(LeanOperator::from_transformation)
        .collect()
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef, Diagnostic> {
    batch
        .schema()
        .index_of(name)
        .map(|i| batch.column(i))
        .map_err(|_| exec_error(format!("column '{name}' does not exist")))
}

/// A one-element array holding `value` converted to `data_type`.
fn scalar(value: &Value, data_type: &DataType, field: &str) -> Result<ArrayRef, Diagnostic> {
    let rows = vec![data_batch::rows::Row::from([(
        "v".to_owned(),
        value.clone(),
    )])];
    let literal = data_batch::rows::rows_to_batch(&rows)?;
    let literal = literal.column(0);
    if literal.data_type() == data_type {
        return Ok(literal.clone());
    }
    // Text columns compare against the literal's textual form.
    let source = if matches!(data_type, DataType::Utf8) && !matches!(value, Value::String(_)) {
        Arc::new(data_batch::arrow::array::StringArray::from(vec![
            value.to_string(),
        ])) as ArrayRef
    } else {
        literal.clone()
    };
    cast_with_options(
        &source,
        data_type,
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )
    .map_err(|_| {
        exec_error(format!(
            "filter value cannot be compared with column '{field}' of type {data_type}"
        ))
    })
}

fn filter(
    batch: &RecordBatch,
    field: &str,
    comparison: Comparison,
    value: &Value,
) -> Result<RecordBatch, Diagnostic> {
    let left = column(batch, field)?;
    if matches!(value, Value::Null) || left.data_type() == &DataType::Null {
        return Ok(batch.slice(0, 0));
    }
    let right = data_batch::arrow::array::Scalar::new(scalar(value, left.data_type(), field)?);
    let mask: BooleanArray = match comparison {
        Comparison::Equals => eq(left, &right),
        Comparison::NotEquals => neq(left, &right),
    }
    .map_err(|e| arrow_error("filter", &e))?;
    filter_record_batch(batch, &mask).map_err(|e| arrow_error("filter", &e))
}

fn where_filter(batch: &RecordBatch, evaluator: &Evaluator) -> Result<RecordBatch, Diagnostic> {
    let mask = evaluator.evaluate(batch)?;
    let mask = mask
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| exec_error("filter expression must be true or false".into()))?;
    // Null conditions drop the row, like SQL WHERE.
    filter_record_batch(batch, mask).map_err(|e| arrow_error("filter", &e))
}

fn project(
    batch: &RecordBatch,
    mapping: &[(String, ProjectSource)],
    keep_input: bool,
) -> Result<RecordBatch, Diagnostic> {
    let schema = batch.schema();
    let (mut fields, mut columns): (Vec<Field>, Vec<ArrayRef>) = if keep_input {
        (
            schema.fields().iter().map(|f| f.as_ref().clone()).collect(),
            batch.columns().to_vec(),
        )
    } else {
        (
            Vec::with_capacity(mapping.len()),
            Vec::with_capacity(mapping.len()),
        )
    };
    for (target, source) in mapping {
        let (field, column) = match source {
            ProjectSource::Column(name) => {
                let index = schema.index_of(name).map_err(|_| {
                    exec_error(format!("project source column '{name}' does not exist"))
                })?;
                let field = schema.field(index);
                (
                    Field::new(target, field.data_type().clone(), field.is_nullable())
                        .with_metadata(field.metadata().clone()),
                    batch.column(index).clone(),
                )
            }
            ProjectSource::Expression(evaluator) => {
                let column = evaluator.evaluate(batch).map_err(|mut d| {
                    d.path = Some(format!("column {target}"));
                    d
                })?;
                (Field::new(target, column.data_type().clone(), true), column)
            }
        };
        match fields.iter().position(|f| f.name() == target) {
            Some(i) if keep_input => {
                fields[i] = field;
                columns[i] = column;
            }
            _ => {
                fields.push(field);
                columns.push(column);
            }
        }
    }
    let options = data_batch::arrow::record_batch::RecordBatchOptions::new()
        .with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
        .map_err(|e| arrow_error("project", &e))
}

fn cast(batch: &RecordBatch, field: &str, to: &DataType) -> Result<RecordBatch, Diagnostic> {
    let schema = batch.schema();
    let index = schema
        .index_of(field)
        .map_err(|_| exec_error(format!("cast column '{field}' does not exist")))?;
    let source = batch.column(index);
    let converted = if source.data_type() == &DataType::Null {
        new_null_array(to, source.len())
    } else {
        cast_with_options(
            source,
            to,
            &CastOptions {
                safe: false,
                ..Default::default()
            },
        )
        .map_err(|_| exec_error(format!("cannot convert column '{field}' to {to}")))?
    };
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields[index] = Field::new(field, to.clone(), true);
    let mut columns = batch.columns().to_vec();
    columns[index] = converted;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| arrow_error("cast", &e))
}

/// Deduplication state shared across the batches of one stream.
pub struct Deduplicator {
    keys: Vec<String>,
    converter: Option<RowConverter>,
    seen: HashSet<Vec<u8>>,
}

impl Deduplicator {
    #[must_use]
    pub fn new(keys: Vec<String>) -> Self {
        Self {
            keys,
            converter: None,
            seen: HashSet::new(),
        }
    }

    /// Keeps rows whose key tuple has not been seen before.
    ///
    /// # Errors
    /// Returns an error when a key column is missing or changes type mid-stream.
    pub fn apply(&mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let columns = self
            .keys
            .iter()
            .map(|k| column(batch, k).cloned())
            .collect::<Result<Vec<_>, _>>()?;
        let converter = match &mut self.converter {
            Some(converter) => converter,
            slot @ None => {
                let fields = columns
                    .iter()
                    .map(|c| SortField::new(c.data_type().clone()))
                    .collect();
                slot.insert(RowConverter::new(fields).map_err(|e| arrow_error("deduplicate", &e))?)
            }
        };
        let rows = converter
            .convert_columns(&columns)
            .map_err(|e| arrow_error("deduplicate", &e))?;
        let mask: BooleanArray = (0..rows.num_rows())
            .map(|i| Some(self.seen.insert(rows.row(i).as_ref().to_vec())))
            .collect();
        filter_record_batch(batch, &mask).map_err(|e| arrow_error("deduplicate", &e))
    }
}

fn sort(
    batches: &[RecordBatch],
    schema: &SchemaRef,
    field: &str,
    descending: bool,
) -> Result<RecordBatch, Diagnostic> {
    let all = concat_batches(schema, batches).map_err(|e| arrow_error("sort", &e))?;
    if all.num_rows() == 0 {
        return Ok(all);
    }
    let key = column(&all, field)?.clone();
    let position = Arc::new(UInt32Array::from_iter_values(
        0..u32::try_from(all.num_rows())
            .map_err(|_| exec_error("sort input exceeds 4 billion rows".into()))?,
    )) as ArrayRef;
    let indices = lexsort_to_indices(
        &[
            SortColumn {
                values: key,
                options: Some(SortOptions {
                    descending,
                    nulls_first: descending,
                }),
            },
            // Tie-breaker on input position keeps the sort stable.
            SortColumn {
                values: position,
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: false,
                }),
            },
        ],
        None,
    )
    .map_err(|e| arrow_error("sort", &e))?;
    take_record_batch(&all, &indices).map_err(|e| arrow_error("sort", &e))
}

/// Applies streaming (non-blocking) operators to one batch.
fn apply_streaming(
    batch: RecordBatch,
    ops: &[LeanOperator],
    dedup: &mut [Deduplicator],
) -> Result<RecordBatch, Diagnostic> {
    let mut batch = batch;
    let mut dedup = dedup.iter_mut();
    for op in ops {
        batch = match op {
            LeanOperator::Filter {
                field,
                comparison,
                value,
            } => filter(&batch, field, *comparison, value)?,
            LeanOperator::Where(evaluator) => where_filter(&batch, evaluator)?,
            LeanOperator::Quality(step) => step.apply(&batch)?,
            LeanOperator::Project {
                mapping,
                keep_input,
            } => project(&batch, mapping, *keep_input)?,
            LeanOperator::Cast { field, to } => cast(&batch, field, to)?,
            LeanOperator::Deduplicate { .. } => dedup
                .next()
                .expect("one deduplicator per operator")
                .apply(&batch)?,
            LeanOperator::Sort { .. } => unreachable!("blocking operators are split out"),
        };
    }
    Ok(batch)
}

fn deduplicators(ops: &[LeanOperator]) -> Vec<Deduplicator> {
    ops.iter()
        .filter_map(|op| match op {
            LeanOperator::Deduplicate { keys } => Some(Deduplicator::new(keys.clone())),
            _ => None,
        })
        .collect()
}

/// Synchronous batch-at-a-time execution of the Lean operators.
///
/// Without a blocking operator every pushed batch is transformed and returned
/// immediately, with deduplication state kept across batches, so memory is
/// bounded by the batch size. With a sort, batches are buffered and released by
/// [`StreamingTransform::finish`].
pub struct StreamingTransform {
    ops: Vec<LeanOperator>,
    dedup: Vec<Deduplicator>,
    blocking: bool,
    buffered: Vec<RecordBatch>,
    schema: Option<SchemaRef>,
}

impl StreamingTransform {
    #[must_use]
    pub fn new(ops: Vec<LeanOperator>) -> Self {
        let blocking = ops.iter().any(LeanOperator::is_blocking);
        let dedup = if blocking {
            Vec::new()
        } else {
            deduplicators(&ops)
        };
        Self {
            ops,
            dedup,
            blocking,
            buffered: Vec::new(),
            schema: None,
        }
    }

    /// Handles to the plan's quality steps (results and quarantined rows).
    #[must_use]
    pub fn quality_steps(&self) -> Vec<crate::quality::QualityStep> {
        self.ops
            .iter()
            .filter_map(|op| match op {
                LeanOperator::Quality(step) => Some(step.clone()),
                _ => None,
            })
            .collect()
    }

    /// Whether output is held back until [`Self::finish`].
    #[must_use]
    pub fn is_blocking(&self) -> bool {
        self.blocking
    }

    /// Transforms one input batch; returns nothing while a sort buffers.
    ///
    /// # Errors
    /// Returns the first operator error.
    pub fn push(&mut self, batch: RecordBatch) -> Result<Option<RecordBatch>, Diagnostic> {
        if self.blocking {
            self.schema.get_or_insert_with(|| batch.schema());
            self.buffered.push(batch);
            return Ok(None);
        }
        apply_streaming(batch, &self.ops, &mut self.dedup).map(Some)
    }

    /// Releases buffered output (sort); empty for streaming pipelines.
    ///
    /// # Errors
    /// Returns the first operator error.
    pub fn finish(&mut self) -> Result<Vec<RecordBatch>, Diagnostic> {
        let Some(schema) = self.schema.take() else {
            return Ok(Vec::new());
        };
        let batches = std::mem::take(&mut self.buffered);
        apply_batches(&schema, batches, &self.ops).map(|(_, out)| out)
    }
}

/// Derives the output schema of `ops` applied to `input` without touching data.
///
/// # Errors
/// Returns an error when an operator references a missing column.
pub fn output_schema(input: &SchemaRef, ops: &[LeanOperator]) -> Result<SchemaRef, Diagnostic> {
    let mut schema = input.clone();
    for op in ops {
        let lookup = |name: &str| {
            schema
                .index_of(name)
                .map_err(|_| exec_error(format!("column '{name}' does not exist")))
        };
        schema = match op {
            LeanOperator::Filter { field, .. } | LeanOperator::Sort { field, .. } => {
                lookup(field)?;
                schema
            }
            LeanOperator::Deduplicate { keys } => {
                for key in keys {
                    lookup(key)?;
                }
                schema
            }
            LeanOperator::Quality(step) => {
                step.check_schema(&schema)?;
                schema
            }
            LeanOperator::Where(evaluator) => {
                let (_, data_type) = evaluator.resolve(&schema)?;
                if !matches!(
                    data_type,
                    transformation::ast::DataType::Boolean | transformation::ast::DataType::Null
                ) {
                    return Err(Diagnostic::invalid(
                        "filter.expression",
                        "must be a true/false condition",
                    )
                    .with_code("PLAT-EXPR-002"));
                }
                schema
            }
            LeanOperator::Project {
                mapping,
                keep_input,
            } => {
                let mut fields: Vec<Field> = if *keep_input {
                    schema.fields().iter().map(|f| f.as_ref().clone()).collect()
                } else {
                    Vec::new()
                };
                for (target, source) in mapping {
                    let field = match source {
                        ProjectSource::Column(name) => {
                            let field = schema.field(lookup(name)?);
                            Field::new(target, field.data_type().clone(), field.is_nullable())
                                .with_metadata(field.metadata().clone())
                        }
                        ProjectSource::Expression(evaluator) => {
                            Field::new(target, evaluator.output_type(&schema)?, true)
                        }
                    };
                    match fields.iter().position(|f| f.name() == target) {
                        Some(i) if *keep_input => fields[i] = field,
                        _ => fields.push(field),
                    }
                }
                Arc::new(Schema::new(fields))
            }
            LeanOperator::Cast { field, to } => {
                let index = lookup(field)?;
                let mut fields: Vec<Field> =
                    schema.fields().iter().map(|f| f.as_ref().clone()).collect();
                fields[index] = Field::new(field, to.clone(), true);
                Arc::new(Schema::new(fields))
            }
        };
    }
    Ok(schema)
}

/// Runs the operators over materialised batches.
///
/// # Errors
/// Returns the first operator error.
pub fn apply_batches(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    ops: &[LeanOperator],
) -> Result<(SchemaRef, Vec<RecordBatch>), Diagnostic> {
    let output = output_schema(schema, ops)?;
    let mut current = schema.clone();
    let mut batches = batches;
    for segment in ops.split_inclusive(LeanOperator::is_blocking) {
        let (streaming, blocking) = match segment.split_last() {
            Some((last, rest)) if last.is_blocking() => (rest, Some(last)),
            _ => (segment, None),
        };
        let mut dedup = deduplicators(streaming);
        batches = batches
            .into_iter()
            .map(|b| apply_streaming(b, streaming, &mut dedup))
            .collect::<Result<Vec<_>, _>>()?;
        current = output_schema(&current, streaming)?;
        if let Some(LeanOperator::Sort { field, descending }) = blocking {
            batches = vec![sort(&batches, &current, field, *descending)?];
        }
    }
    Ok((output, batches))
}

/// Runs the operators over a batch stream. Streaming operators process one
/// batch at a time; a sort materialises its input first.
///
/// # Errors
/// Returns an error when an operator references a column the input lacks.
pub fn transform_stream(
    input: BatchStream,
    ops: Vec<LeanOperator>,
) -> Result<BatchStream, Diagnostic> {
    let schema = input.schema();
    let output = output_schema(&schema, &ops)?;
    if !ops.iter().any(LeanOperator::is_blocking) {
        let state = Arc::new(Mutex::new(deduplicators(&ops)));
        let ops = Arc::new(ops);
        let out = input.into_inner().map(move |batch| {
            let mut dedup = state
                .lock()
                .map_err(|_| exec_error("deduplicate state poisoned".into()))?;
            apply_streaming(batch?, &ops, &mut dedup)
        });
        return Ok(BatchStream::new(output, out.boxed()));
    }
    let out = futures::stream::once(async move {
        let batches = input.collect().await?;
        let (_, batches) = apply_batches(&schema, batches, &ops)?;
        Ok::<_, Diagnostic>(futures::stream::iter(batches.into_iter().map(Ok)))
    })
    .map(|result| match result {
        Ok(stream) => stream.boxed(),
        Err(error) => futures::stream::iter(vec![Err(error)]).boxed(),
    })
    .flatten();
    Ok(BatchStream::new(output, out.boxed()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_batch::rows::{Row, batch_to_rows, rows_to_batch};
    use serde_json::json;

    fn rows(values: Value) -> Vec<Row> {
        values
            .as_array()
            .unwrap()
            .iter()
            .map(|v| data_batch::rows::row_from_object(v.as_object().unwrap().clone()))
            .collect()
    }

    fn pipeline(transformations: &str) -> Pipeline {
        Pipeline::parse_yaml(&format!("apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: p }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv }}\n  transformations:\n{transformations}\n  sink: {{ connector: postgresql }}")).unwrap()
    }

    fn run(input: Value, transformations: &str) -> Result<Vec<Row>, Diagnostic> {
        let batch = rows_to_batch(&rows(input))?;
        let ops = operators(&pipeline(transformations))?;
        let (_, out) = apply_batches(&batch.schema(), data_batch::rechunk(&batch, 2), &ops)?;
        Ok(out
            .iter()
            .map(batch_to_rows)
            .collect::<Result<Vec<_>, _>>()?
            .concat())
    }

    #[test]
    fn filter_project_cast_like_the_row_executor() {
        let out = run(
            json!([{"active": "true", "age": "41", "name": "Ada"}, {"active": "false", "age": "30", "name": "Bob"}]),
            "    - { type: filter, field: active, value: 'true' }\n    - type: project\n      mapping: { years: age, who: name }\n    - { type: cast, field: years, to: integer }",
        )
        .unwrap();
        assert_eq!(out, rows(json!([{"years": 41, "who": "Ada"}])));
    }

    #[test]
    fn predicate_form_and_not_equals() {
        let input = json!([{"status": "ACTIVE", "id": 1}, {"status": "LEFT", "id": 2}, {"id": 3}]);
        let eq = run(
            input.clone(),
            "    - { type: filter, predicate: { field: status, operator: equals, value: ACTIVE } }",
        )
        .unwrap();
        assert_eq!(eq.len(), 1);
        let ne = run(
            input,
            "    - { type: filter, field: status, operator: not_equals, value: ACTIVE }",
        )
        .unwrap();
        assert_eq!(
            ne.iter().map(|r| r["id"].clone()).collect::<Vec<_>>(),
            vec![json!(2)],
            "nulls never match"
        );
    }

    #[test]
    fn filter_coerces_literals_and_rejects_impossible_ones() {
        let out = run(
            json!([{"n": 5}, {"n": 6}]),
            "    - { type: filter, field: n, value: '5' }",
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        let error = run(
            json!([{"n": 5}]),
            "    - { type: filter, field: n, value: 'five' }",
        )
        .unwrap_err();
        assert_eq!(error.code, "PLAT-EXEC-003");
    }

    #[test]
    fn deduplicate_keeps_first_across_batches() {
        let out = run(
            json!([{"id": 1, "v": "a"}, {"id": 2, "v": "b"}, {"id": 1, "v": "c"}, {"id": 3, "v": "d"}, {"id": 2, "v": "e"}]),
            "    - { type: deduplicate, keys: [id] }",
        )
        .unwrap();
        assert_eq!(
            out.iter().map(|r| r["v"].clone()).collect::<Vec<_>>(),
            vec![json!("a"), json!("b"), json!("d")]
        );
    }

    #[test]
    fn sort_is_typed_stable_and_places_nulls_like_postgres() {
        let input =
            json!([{"n": 10, "t": "a"}, {"n": 9, "t": "b"}, {"t": "c"}, {"n": 9, "t": "d"}]);
        let asc = run(input.clone(), "    - { type: sort, field: n, order: asc }").unwrap();
        assert_eq!(
            asc.iter().map(|r| r["t"].clone()).collect::<Vec<_>>(),
            vec![json!("b"), json!("d"), json!("a"), json!("c")]
        );
        let desc = run(input, "    - { type: sort, field: n, order: DESC }").unwrap();
        assert_eq!(
            desc.iter().map(|r| r["t"].clone()).collect::<Vec<_>>(),
            vec![json!("c"), json!("a"), json!("b"), json!("d")]
        );
    }

    #[test]
    fn operators_after_a_sort_still_apply() {
        let out = run(
            json!([{"n": 2, "k": "x"}, {"n": 1, "k": "x"}, {"n": 3, "k": "y"}]),
            "    - { type: sort, field: n }\n    - { type: deduplicate, keys: [k] }",
        )
        .unwrap();
        assert_eq!(
            out.iter().map(|r| r["n"].clone()).collect::<Vec<_>>(),
            vec![json!(1), json!(3)]
        );
    }

    #[test]
    fn argument_errors_match_the_row_executor() {
        for bad in [
            "    - { type: deduplicate, keys: [] }",
            "    - { type: sort, field: id, order: sideways }",
            "    - { type: cast, field: id, to: money }",
            "    - { type: window }",
        ] {
            assert!(operators(&pipeline(bad)).is_err(), "{bad}");
        }
        assert!(
            run(
                json!([{"a": 1}]),
                "    - type: project\n      mapping: { b: missing }"
            )
            .is_err()
        );
        assert!(
            run(
                json!([{"a": "x"}]),
                "    - { type: cast, field: a, to: integer }"
            )
            .is_err()
        );
    }

    #[test]
    fn expression_filter_and_derive() {
        let input = json!([
            {"id": "1", "name": " ada ", "amount": "120.50", "country": "IN"},
            {"id": "2", "name": "bob", "amount": "80", "country": "LK"},
            {"id": "3", "name": null, "amount": "999", "country": "US"}
        ]);
        let out = run(
            input.clone(),
            "    - { type: filter, expression: \"country in ('IN', 'LK') and amount >= 50\" }\n    - type: derive\n      fields:\n        name: \"initcap(trim(coalesce(name, 'unknown')))\"\n        band: \"case when cast(amount as decimal(10,2)) > 100 then 'high' else 'low' end\"\n        id: \"cast(id as integer) * 10\"",
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0]["name"], json!("Ada"));
        assert_eq!(out[0]["band"], json!("high"));
        assert_eq!(out[1]["band"], json!("low"));
        assert_eq!(out[1]["id"], json!(20), "derive replaces a column in place");
        assert_eq!(
            out[0]["country"],
            json!("IN"),
            "derive keeps the input columns"
        );

        let projected = run(
            input,
            "    - type: project\n      mapping:\n        key: id\n        upper_name: { expression: \"upper(name)\" }",
        )
        .unwrap();
        assert_eq!(
            projected[0].keys().collect::<Vec<_>>(),
            vec!["key", "upper_name"]
        );
        assert_eq!(projected[2]["upper_name"], Value::Null);
    }

    #[test]
    fn expression_errors_surface_before_and_during_execution() {
        let syntax = operators(&pipeline(
            "    - { type: filter, expression: \"amount >\" }",
        ))
        .unwrap_err();
        assert_eq!(
            (syntax.code.as_str(), syntax.path.as_deref()),
            ("PLAT-EXPR-001", Some("filter.expression"))
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "amount",
            DataType::Utf8,
            true,
        )]));
        let not_boolean = output_schema(
            &schema,
            &operators(&pipeline(
                "    - { type: filter, expression: \"upper(amount)\" }",
            ))
            .unwrap(),
        )
        .unwrap_err();
        assert_eq!(not_boolean.code, "PLAT-EXPR-002");
        let bad_value = run(
            json!([{"amount": "abc"}]),
            "    - { type: derive, fields: { n: \"cast(amount as integer)\" } }",
        )
        .unwrap_err();
        assert_eq!(
            (bad_value.code.as_str(), bad_value.path.as_deref()),
            ("PLAT-EXEC-003", Some("column n"))
        );
        assert!(!bad_value.message.contains("abc"));
    }

    #[test]
    fn streaming_transform_matches_batch_path_and_keeps_dedup_state() {
        let input = rows(
            json!([{"id": 1, "s": "A"}, {"id": 2, "s": "B"}, {"id": 1, "s": "A"}, {"id": 3, "s": "A"}]),
        );
        let batch = rows_to_batch(&input).unwrap();
        for (transformations, blocking) in [
            (
                "    - { type: filter, field: s, value: A }\n    - { type: deduplicate, keys: [id] }",
                false,
            ),
            (
                "    - { type: sort, field: id, order: desc }\n    - { type: deduplicate, keys: [id] }",
                true,
            ),
        ] {
            let ops = operators(&pipeline(transformations)).unwrap();
            let (_, expected) = apply_batches(&batch.schema(), vec![batch.clone()], &ops).unwrap();
            let mut transform = StreamingTransform::new(ops);
            assert_eq!(transform.is_blocking(), blocking);
            let mut out = Vec::new();
            for slice in data_batch::rechunk(&batch, 1) {
                out.extend(transform.push(slice).unwrap());
            }
            out.extend(transform.finish().unwrap());
            let flatten = |b: &[RecordBatch]| {
                b.iter()
                    .map(|x| batch_to_rows(x).unwrap())
                    .collect::<Vec<_>>()
                    .concat()
            };
            assert_eq!(flatten(&out), flatten(&expected), "{transformations}");
        }
    }

    #[tokio::test]
    async fn stream_path_matches_batch_path() {
        let input = rows(
            json!([{"id": 2, "s": "A"}, {"id": 1, "s": "A"}, {"id": 2, "s": "B"}, {"id": 3, "s": "A"}]),
        );
        let batch = rows_to_batch(&input).unwrap();
        for transformations in [
            "    - { type: filter, field: s, value: A }\n    - { type: deduplicate, keys: [id] }",
            "    - { type: filter, field: s, value: A }\n    - { type: sort, field: id, order: desc }",
        ] {
            let ops = operators(&pipeline(transformations)).unwrap();
            let (_, expected) =
                apply_batches(&batch.schema(), data_batch::rechunk(&batch, 1), &ops).unwrap();
            let stream = BatchStream::from_batches(batch.schema(), data_batch::rechunk(&batch, 1));
            let actual = transform_stream(stream, ops)
                .unwrap()
                .collect()
                .await
                .unwrap();
            let flatten = |b: &[RecordBatch]| {
                b.iter()
                    .map(|x| batch_to_rows(x).unwrap())
                    .collect::<Vec<_>>()
                    .concat()
            };
            assert_eq!(flatten(&actual), flatten(&expected), "{transformations}");
        }
    }
}
