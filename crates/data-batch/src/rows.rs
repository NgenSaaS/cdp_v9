//! Conversion between JSON rows (the v9 connector format) and Arrow batches.
//!
//! Column types are inferred per column from the non-null values:
//! all booleans → Boolean; all integers → Int64; any other numbers → Float64;
//! all strings → Utf8; anything mixed or nested → Utf8 JSON text
//! (`cdp.semantic = json`). Column order follows first appearance. A missing
//! key is a null.
use crate::types::SEMANTIC_KEY;
use arrow::array::{
    Array, ArrayRef, BooleanArray, BooleanBuilder, Float64Array, Float64Builder, Int64Array,
    Int64Builder, StringArray, StringBuilder, new_null_array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use platform_core::Diagnostic;
use serde_json::{Map, Number, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// The legacy row representation.
pub type Row = BTreeMap<String, Value>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Null,
    Boolean,
    Integer,
    Float,
    String,
    Json,
}

fn kind(value: &Value) -> Kind {
    match value {
        Value::Null => Kind::Null,
        Value::Bool(_) => Kind::Boolean,
        Value::Number(n) if n.is_i64() => Kind::Integer,
        Value::Number(_) => Kind::Float,
        Value::String(_) => Kind::String,
        _ => Kind::Json,
    }
}

fn unify(a: Kind, b: Kind) -> Kind {
    match (a, b) {
        (Kind::Null, other) | (other, Kind::Null) => other,
        (x, y) if x == y => x,
        (Kind::Integer, Kind::Float) | (Kind::Float, Kind::Integer) => Kind::Float,
        _ => Kind::Json,
    }
}

/// Builds one batch from rows. An empty input yields an empty, zero-column batch.
///
/// # Errors
/// Returns `PLAT-DATA-001` if Arrow rejects the assembled columns.
pub fn rows_to_batch(rows: &[Row]) -> Result<RecordBatch, Diagnostic> {
    let mut order: Vec<String> = Vec::new();
    let mut kinds: HashMap<String, Kind> = HashMap::new();
    for row in rows {
        for (name, value) in row {
            let entry = kinds.entry(name.clone()).or_insert_with(|| {
                order.push(name.clone());
                Kind::Null
            });
            *entry = unify(*entry, kind(value));
        }
    }
    let mut fields = Vec::with_capacity(order.len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(order.len());
    for name in &order {
        let values = rows
            .iter()
            .map(|row| row.get(name).filter(|v| !v.is_null()));
        let (field, column): (Field, ArrayRef) = match kinds[name] {
            Kind::Null => (
                Field::new(name, DataType::Null, true),
                new_null_array(&DataType::Null, rows.len()),
            ),
            Kind::Boolean => {
                let mut b = BooleanBuilder::with_capacity(rows.len());
                values.for_each(|v| b.append_option(v.and_then(Value::as_bool)));
                (
                    Field::new(name, DataType::Boolean, true),
                    Arc::new(b.finish()),
                )
            }
            Kind::Integer => {
                let mut b = Int64Builder::with_capacity(rows.len());
                values.for_each(|v| b.append_option(v.and_then(Value::as_i64)));
                (
                    Field::new(name, DataType::Int64, true),
                    Arc::new(b.finish()),
                )
            }
            Kind::Float => {
                let mut b = Float64Builder::with_capacity(rows.len());
                values.for_each(|v| b.append_option(v.and_then(Value::as_f64)));
                (
                    Field::new(name, DataType::Float64, true),
                    Arc::new(b.finish()),
                )
            }
            Kind::String => {
                let mut b = StringBuilder::new();
                values.for_each(|v| b.append_option(v.and_then(Value::as_str)));
                (Field::new(name, DataType::Utf8, true), Arc::new(b.finish()))
            }
            Kind::Json => {
                let mut b = StringBuilder::new();
                values.for_each(|v| b.append_option(v.map(Value::to_string)));
                (
                    Field::new(name, DataType::Utf8, true)
                        .with_metadata(HashMap::from([(SEMANTIC_KEY.into(), "json".into())])),
                    Arc::new(b.finish()),
                )
            }
        };
        fields.push(field);
        columns.push(column);
    }
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let options = arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows.len()));
    RecordBatch::try_new_with_options(schema, columns, &options)
        .map_err(|e| crate::arrow_error("rows_to_batch", &e))
}

/// Converts a batch back into rows. Nulls become `Value::Null` so every row
/// carries every column (the shape the `PostgreSQL` sink validates).
///
/// # Errors
/// Returns `PLAT-TYPE-001` for column types the row format cannot carry.
pub fn batch_to_rows(batch: &RecordBatch) -> Result<Vec<Row>, Diagnostic> {
    let schema = batch.schema();
    let mut rows = vec![Row::new(); batch.num_rows()];
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let is_json = field
            .metadata()
            .get(SEMANTIC_KEY)
            .is_some_and(|v| v == "json");
        let value_at: Box<dyn Fn(usize) -> Value> = match column.data_type() {
            DataType::Null => Box::new(|_| Value::Null),
            DataType::Boolean => {
                let a = downcast::<BooleanArray>(column, field.name())?;
                Box::new(move |i| Value::Bool(a.value(i)))
            }
            DataType::Int64 => {
                let a = downcast::<Int64Array>(column, field.name())?;
                Box::new(move |i| Value::Number(a.value(i).into()))
            }
            DataType::Float64 => {
                let a = downcast::<Float64Array>(column, field.name())?;
                Box::new(move |i| Number::from_f64(a.value(i)).map_or(Value::Null, Value::Number))
            }
            DataType::Utf8 => {
                let a = downcast::<StringArray>(column, field.name())?;
                if is_json {
                    Box::new(move |i| {
                        serde_json::from_str(a.value(i))
                            .unwrap_or_else(|_| Value::String(a.value(i).to_owned()))
                    })
                } else {
                    Box::new(move |i| Value::String(a.value(i).to_owned()))
                }
            }
            other => {
                return Err(Diagnostic::invalid(
                    format!("column {}", field.name()),
                    format!("type {other} cannot be converted to rows yet"),
                )
                .with_code("PLAT-TYPE-001"));
            }
        };
        for (index, row) in rows.iter_mut().enumerate() {
            let value = if column.is_null(index) {
                Value::Null
            } else {
                value_at(index)
            };
            row.insert(field.name().clone(), value);
        }
    }
    Ok(rows)
}

fn downcast<'a, T: 'static>(column: &'a ArrayRef, name: &str) -> Result<&'a T, Diagnostic> {
    column.as_any().downcast_ref::<T>().ok_or_else(|| {
        Diagnostic::invalid(
            format!("column {name}"),
            "array does not match its declared type",
        )
        .with_code("PLAT-DATA-001")
    })
}

/// Converts a JSON object into a row (helper for tests and connectors).
#[must_use]
pub fn row_from_object(object: Map<String, Value>) -> Row {
    object.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn rows(values: Value) -> Vec<Row> {
        values
            .as_array()
            .unwrap()
            .iter()
            .map(|v| row_from_object(v.as_object().unwrap().clone()))
            .collect()
    }

    #[test]
    fn infers_column_types_and_round_trips() {
        let input = rows(json!([
            {"id": 1, "name": "Ada", "score": 1.5, "active": true, "tags": ["a"]},
            {"id": 2, "name": null, "score": 2, "active": false, "tags": {"k": 1}},
            {"id": 3, "score": null}
        ]));
        let batch = rows_to_batch(&input).unwrap();
        let types: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        assert_eq!(
            types,
            vec![
                DataType::Boolean,
                DataType::Int64,
                DataType::Utf8,
                DataType::Float64,
                DataType::Utf8
            ]
        );
        let output = batch_to_rows(&batch).unwrap();
        assert_eq!(output[0]["tags"], json!(["a"]));
        assert_eq!(output[1]["tags"], json!({"k": 1}));
        assert_eq!(output[1]["score"], json!(2.0));
        assert_eq!(output[2]["name"], Value::Null);
        assert_eq!(output[2]["active"], Value::Null);
        assert!(output.iter().all(|row| row.len() == 5));
    }

    #[test]
    fn mixed_string_and_number_becomes_json_text() {
        let batch = rows_to_batch(&rows(json!([{"v": "1"}, {"v": 2}]))).unwrap();
        assert_eq!(
            batch
                .schema()
                .field(0)
                .metadata()
                .get(SEMANTIC_KEY)
                .map(String::as_str),
            Some("json")
        );
        let back = batch_to_rows(&batch).unwrap();
        assert_eq!(back[0]["v"], json!("1"));
        assert_eq!(back[1]["v"], json!(2));
    }

    #[test]
    fn empty_input_is_an_empty_batch() {
        let batch = rows_to_batch(&[]).unwrap();
        assert_eq!((batch.num_rows(), batch.num_columns()), (0, 0));
        assert_eq!(batch_to_rows(&batch).unwrap(), Vec::<Row>::new());
    }
}
