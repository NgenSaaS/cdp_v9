//! File sources that produce Arrow record batches (E1-5, ADR-0009).
//!
//! Both readers stream: at most `batch_size` records are held at a time.
//! Malformed records follow the configured [`MalformedPolicy`]; record values
//! never appear in diagnostics, only line numbers and reasons.
use data_batch::arrow::array::{ArrayRef, StringBuilder};
use data_batch::arrow::compute::{CastOptions, cast_with_options};
use data_batch::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use data_batch::arrow::record_batch::RecordBatch;
use data_batch::rows::{Row, rows_to_batch};
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// What to do with a record that cannot be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MalformedPolicy {
    /// Stop the run (default).
    Fail,
    /// Drop the record and count it.
    Skip,
    /// Write the raw record with its line number and reason to a file, and count it.
    Quarantine(PathBuf),
}

impl MalformedPolicy {
    /// Reads `on_malformed` (`fail`, `skip`, `quarantine`) and `quarantine_path`.
    ///
    /// # Errors
    /// Returns a diagnostic for an unknown policy or a missing quarantine path.
    pub fn from_config(config: &Value) -> Result<Self, Diagnostic> {
        match config
            .get("on_malformed")
            .and_then(Value::as_str)
            .unwrap_or("fail")
        {
            "fail" => Ok(Self::Fail),
            "skip" => Ok(Self::Skip),
            "quarantine" => config
                .get("quarantine_path")
                .and_then(Value::as_str)
                .map(|p| Self::Quarantine(PathBuf::from(p)))
                .ok_or_else(|| {
                    Diagnostic::invalid(
                        "source.config.quarantine_path",
                        "required when on_malformed is quarantine",
                    )
                    .with_code("PLAT-SRC-001")
                }),
            _ => Err(Diagnostic::invalid(
                "source.config.on_malformed",
                "use fail, skip or quarantine",
            )
            .with_code("PLAT-SRC-001")),
        }
    }
}

/// Counters a reader exposes after (or during) a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadStats {
    pub records_read: u64,
    pub records_skipped: u64,
    pub records_quarantined: u64,
}

pub(crate) struct Quarantine {
    path: PathBuf,
    file: Option<std::io::BufWriter<File>>,
}

impl Quarantine {
    fn write(&mut self, line: u64, reason: &str, raw: &str) -> Result<(), Diagnostic> {
        let error = |e: std::io::Error| {
            Diagnostic::invalid("source.config.quarantine_path", e.to_string())
                .with_code("PLAT-SRC-003")
        };
        if self.file.is_none() {
            self.file = Some(std::io::BufWriter::new(
                File::create(&self.path).map_err(error)?,
            ));
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| error(std::io::Error::other("quarantine closed")))?;
        let record = serde_json::json!({ "line": line, "reason": reason, "raw": raw });
        writeln!(file, "{record}").map_err(error)
    }
    pub(crate) fn flush(&mut self) -> Result<(), Diagnostic> {
        if let Some(file) = self.file.as_mut() {
            file.flush().map_err(|e| {
                Diagnostic::invalid("source.config.quarantine_path", e.to_string())
                    .with_code("PLAT-SRC-003")
            })?;
        }
        Ok(())
    }
}

fn malformed(line: u64, reason: &str) -> Diagnostic {
    Diagnostic::invalid(format!("source line {line}"), reason.to_owned())
        .with_code("PLAT-SRC-002")
        .with_remediation("fix the record, or set on_malformed: skip or quarantine")
}

pub(crate) fn handle_malformed(
    policy: &MalformedPolicy,
    quarantine: &mut Option<Quarantine>,
    stats: &mut ReadStats,
    line: u64,
    reason: &str,
    raw: &str,
) -> Result<(), Diagnostic> {
    match policy {
        MalformedPolicy::Fail => Err(malformed(line, reason)),
        MalformedPolicy::Skip => {
            stats.records_skipped += 1;
            Ok(())
        }
        MalformedPolicy::Quarantine(_) => {
            stats.records_quarantined += 1;
            quarantine
                .as_mut()
                .map_or(Ok(()), |q| q.write(line, reason, raw))
        }
    }
}

pub(crate) fn quarantine_for(policy: &MalformedPolicy) -> Option<Quarantine> {
    match policy {
        MalformedPolicy::Quarantine(path) => Some(Quarantine {
            path: path.clone(),
            file: None,
        }),
        _ => None,
    }
}

/// Batches a database reader queues ahead of the pipeline (`in_flight`,
/// 1 to 64; default 2): the backpressure bound (E1-6).
#[must_use]
pub fn in_flight(config: &Value) -> usize {
    config
        .get("in_flight")
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .map_or(2, |n| n.clamp(1, 64))
}

pub(crate) fn batch_size(config: &Value) -> Result<usize, Diagnostic> {
    config
        .get("batch_size")
        .map_or(Ok(data_batch::DEFAULT_BATCH_SIZE), |v| {
            v.as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| (1..=1_000_000).contains(n))
                .ok_or_else(|| {
                    Diagnostic::invalid("source.config.batch_size", "must be 1..=1000000")
                        .with_code("PLAT-SRC-001")
                })
        })
}

/// Streams a CSV file as all-text (`Utf8`) columns. Typing is explicit via
/// `cast` transformations, so values such as `007` keep their leading zeros.
pub struct CsvBatchReader {
    reader: csv::Reader<Box<dyn Read + Send>>,
    schema: SchemaRef,
    batch_size: usize,
    policy: MalformedPolicy,
    quarantine: Option<Quarantine>,
    stats: ReadStats,
    pending: Option<csv::StringRecord>,
    done: bool,
}

impl CsvBatchReader {
    /// Opens a CSV file. Config: `delimiter`, `has_headers`, `batch_size`,
    /// `on_malformed`, `quarantine_path`.
    ///
    /// # Errors
    /// Returns a diagnostic for unreadable files, invalid options or duplicate headers.
    pub fn open(path: &Path, config: &Value) -> Result<Self, Diagnostic> {
        let file = File::open(path).map_err(|e| {
            Diagnostic::invalid("csv.path", e.to_string()).with_code("PLAT-SRC-003")
        })?;
        Self::from_reader(Box::new(file), config)
    }

    /// Like [`Self::open`] over any reader.
    ///
    /// # Errors
    /// See [`Self::open`].
    pub fn from_reader(input: Box<dyn Read + Send>, config: &Value) -> Result<Self, Diagnostic> {
        let has_headers = match config.get("has_headers") {
            Some(v) => v
                .as_bool()
                .ok_or_else(|| Diagnostic::invalid("csv.has_headers", "must be a boolean"))?,
            None => true,
        };
        let delimiter = match config.get("delimiter") {
            Some(v) => {
                let text = v
                    .as_str()
                    .filter(|t| t.len() == 1 && t.is_ascii())
                    .ok_or_else(|| {
                        Diagnostic::invalid("csv.delimiter", "must be one ASCII character")
                    })?;
                text.as_bytes()[0]
            }
            None => b',',
        };
        let policy = MalformedPolicy::from_config(config)?;
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(has_headers)
            .delimiter(delimiter)
            .flexible(true)
            .from_reader(input);
        let mut pending = None;
        let names: Vec<String> = if has_headers {
            let headers = reader
                .headers()
                .map_err(|e| Diagnostic::invalid("csv.headers", e.to_string()))?;
            let names: Vec<String> = headers.iter().map(str::to_owned).collect();
            if names.iter().collect::<BTreeSet<_>>().len() != names.len() {
                return Err(Diagnostic::invalid(
                    "csv.headers",
                    "header names must be unique",
                ));
            }
            names
        } else {
            // Headerless: the first record sets the width and is returned first.
            let mut first = csv::StringRecord::new();
            let width = if reader
                .read_record(&mut first)
                .map_err(|e| Diagnostic::invalid("csv.record", e.to_string()))?
            {
                let width = first.len();
                pending = Some(first);
                width
            } else {
                0
            };
            (1..=width).map(|i| format!("column_{i}")).collect()
        };
        let schema = Arc::new(Schema::new(
            names
                .iter()
                .map(|n| Field::new(n, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        ));
        Ok(Self {
            reader,
            schema,
            batch_size: batch_size(config)?,
            quarantine: quarantine_for(&policy),
            policy,
            stats: ReadStats::default(),
            pending,
            done: false,
        })
    }

    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    #[must_use]
    pub fn stats(&self) -> ReadStats {
        self.stats
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, Diagnostic> {
        let width = self.schema.fields().len();
        let mut builders: Vec<StringBuilder> = (0..width).map(|_| StringBuilder::new()).collect();
        let mut rows = 0;
        let mut record = csv::StringRecord::new();
        while rows < self.batch_size {
            let line = self.reader.position().line();
            let next = match self.pending.take() {
                Some(first) => {
                    record = first;
                    Ok(true)
                }
                None => self.reader.read_record(&mut record),
            };
            match next {
                Ok(false) => {
                    self.done = true;
                    break;
                }
                Ok(true) if record.len() == width => {
                    for (builder, value) in builders.iter_mut().zip(record.iter()) {
                        builder.append_value(value);
                    }
                    rows += 1;
                    self.stats.records_read += 1;
                }
                Ok(true) => {
                    let raw = record.iter().collect::<Vec<_>>().join(",");
                    let reason = format!("expected {width} fields, found {}", record.len());
                    handle_malformed(
                        &self.policy,
                        &mut self.quarantine,
                        &mut self.stats,
                        line,
                        &reason,
                        &raw,
                    )?;
                }
                Err(error) => {
                    let reason = format!("unreadable record: {}", error.kind_summary());
                    handle_malformed(
                        &self.policy,
                        &mut self.quarantine,
                        &mut self.stats,
                        line,
                        &reason,
                        "",
                    )?;
                }
            }
        }
        if let Some(q) = self.quarantine.as_mut() {
            q.flush()?;
        }
        if rows == 0 {
            return Ok(None);
        }
        let columns: Vec<ArrayRef> = builders
            .into_iter()
            .map(|mut b| Arc::new(b.finish()) as ArrayRef)
            .collect();
        let options =
            data_batch::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows));
        RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)
            .map(Some)
            .map_err(|e| data_batch::arrow_error("csv", &e))
    }
}

trait KindSummary {
    fn kind_summary(&self) -> &'static str;
}
impl KindSummary for csv::Error {
    fn kind_summary(&self) -> &'static str {
        match self.kind() {
            csv::ErrorKind::Utf8 { .. } => "invalid UTF-8",
            csv::ErrorKind::Io(_) => "I/O error",
            _ => "parse error",
        }
    }
}

impl Iterator for CsvBatchReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        self.next_batch().transpose()
    }
}

/// Streams JSON Lines, or a JSON array (read whole, bounded by `max_bytes`).
/// The first batch fixes the schema; later batches are aligned to it
/// (missing fields become nulls, compatible types are cast, new fields fail).
pub struct JsonBatchReader {
    lines: Option<std::io::Lines<BufReader<Box<dyn Read + Send>>>>,
    array: Option<std::vec::IntoIter<Value>>,
    fields: Option<Vec<String>>,
    batch_size: usize,
    policy: MalformedPolicy,
    quarantine: Option<Quarantine>,
    stats: ReadStats,
    schema: Option<SchemaRef>,
    line: u64,
}

impl JsonBatchReader {
    /// Opens a JSON or JSONL file. Config: `fields` (projection), `max_bytes`,
    /// `batch_size`, `on_malformed`, `quarantine_path`.
    ///
    /// # Errors
    /// Returns a diagnostic for unreadable files, invalid options or oversize arrays.
    pub fn open(path: &Path, config: &Value) -> Result<Self, Diagnostic> {
        let max_bytes = config
            .get("max_bytes")
            .map(|v| {
                v.as_u64().ok_or_else(|| {
                    Diagnostic::invalid("json.max_bytes", "must be an unsigned integer")
                })
            })
            .transpose()?;
        let io = |e: std::io::Error| {
            Diagnostic::invalid("json.path", e.to_string()).with_code("PLAT-SRC-003")
        };
        let size = std::fs::metadata(path).map_err(io)?.len();
        if let Some(limit) = max_bytes
            && size > limit
        {
            return Err(Diagnostic::invalid(
                "json.max_bytes",
                "input exceeds configured maximum size",
            ));
        }
        let mut reader =
            BufReader::new(Box::new(File::open(path).map_err(io)?) as Box<dyn Read + Send>);
        let first = loop {
            let buffer = reader.fill_buf().map_err(io)?;
            match buffer.iter().position(|b| !b.is_ascii_whitespace()) {
                Some(i) => break Some(buffer[i]),
                None if buffer.is_empty() => break None,
                None => {
                    let n = buffer.len();
                    reader.consume(n);
                }
            }
        };
        let fields = config
            .get("fields")
            .map(|v| {
                v.as_array()
                    .and_then(|a| {
                        a.iter()
                            .map(|f| f.as_str().map(str::to_owned))
                            .collect::<Option<Vec<_>>>()
                    })
                    .ok_or_else(|| {
                        Diagnostic::invalid("json.fields", "must be an array of strings")
                    })
            })
            .transpose()?;
        let policy = MalformedPolicy::from_config(config)?;
        let (lines, array) = if first == Some(b'[') {
            let mut text = String::new();
            reader.read_to_string(&mut text).map_err(io)?;
            let values: Vec<Value> = serde_json::from_str(&text).map_err(|e| {
                Diagnostic::invalid("json", e.to_string()).with_code("PLAT-SRC-002")
            })?;
            (None, Some(values.into_iter()))
        } else {
            (Some(reader.lines()), None)
        };
        Ok(Self {
            lines,
            array,
            fields,
            batch_size: batch_size(config)?,
            quarantine: quarantine_for(&policy),
            policy,
            stats: ReadStats::default(),
            schema: None,
            line: 0,
        })
    }

    #[must_use]
    pub fn stats(&self) -> ReadStats {
        self.stats
    }

    fn next_value(&mut self) -> Result<Option<(u64, Value, String)>, Diagnostic> {
        if let Some(array) = self.array.as_mut() {
            self.line += 1;
            return Ok(array.next().map(|v| (self.line, v, String::new())));
        }
        let Some(lines) = self.lines.as_mut() else {
            return Ok(None);
        };
        loop {
            let Some(line) = lines.next() else {
                return Ok(None);
            };
            self.line += 1;
            let line = line.map_err(|e| {
                Diagnostic::invalid("jsonl", e.to_string()).with_code("PLAT-SRC-003")
            })?;
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(value) = serde_json::from_str::<Value>(&line) {
                return Ok(Some((self.line, value, line)));
            }
            let current = self.line;
            handle_malformed(
                &self.policy,
                &mut self.quarantine,
                &mut self.stats,
                current,
                "invalid JSON",
                &line,
            )?;
        }
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, Diagnostic> {
        let mut rows: Vec<Row> = Vec::with_capacity(self.batch_size.min(65_536));
        while rows.len() < self.batch_size {
            let Some((line, value, raw)) = self.next_value()? else {
                break;
            };
            match value {
                Value::Object(object) => {
                    let row: Row = match &self.fields {
                        Some(fields) => fields
                            .iter()
                            .filter_map(|f| object.get(f).map(|v| (f.clone(), v.clone())))
                            .collect(),
                        None => object.into_iter().collect(),
                    };
                    rows.push(row);
                    self.stats.records_read += 1;
                }
                _ => handle_malformed(
                    &self.policy,
                    &mut self.quarantine,
                    &mut self.stats,
                    line,
                    "record is not an object",
                    &raw,
                )?,
            }
        }
        if let Some(q) = self.quarantine.as_mut() {
            q.flush()?;
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let batch = rows_to_batch(&rows)?;
        match &self.schema {
            None => {
                self.schema = Some(batch.schema());
                Ok(Some(batch))
            }
            Some(schema) => align(&batch, schema).map(Some),
        }
    }
}

/// Aligns a batch to an established schema: missing columns become nulls,
/// differing types are cast, unknown columns are rejected (`PLAT-SRC-004`).
///
/// # Errors
/// Returns `PLAT-SRC-004` on an unknown column or an impossible cast.
pub fn align(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, Diagnostic> {
    let drift = |message: String| {
        Diagnostic::invalid("source schema", message)
            .with_code("PLAT-SRC-004")
            .with_remediation("make records consistent, or list the expected keys in config.fields")
    };
    for field in batch.schema().fields() {
        if schema.index_of(field.name()).is_err() {
            return Err(drift(format!(
                "field '{}' appears after the first batch",
                field.name()
            )));
        }
    }
    let columns = schema
        .fields()
        .iter()
        .map(|field| match batch.schema().index_of(field.name()) {
            Ok(i) => {
                let column = batch.column(i);
                if column.data_type() == field.data_type() {
                    Ok(column.clone())
                } else {
                    cast_with_options(
                        column,
                        field.data_type(),
                        &CastOptions {
                            safe: false,
                            ..Default::default()
                        },
                    )
                    .map_err(|_| {
                        drift(format!(
                            "field '{}' changed type to {}",
                            field.name(),
                            column.data_type()
                        ))
                    })
                }
            }
            Err(_) => Ok(data_batch::arrow::array::new_null_array(
                field.data_type(),
                batch.num_rows(),
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let options = data_batch::arrow::record_batch::RecordBatchOptions::new()
        .with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), columns, &options)
        .map_err(|e| data_batch::arrow_error("json", &e))
}

impl Iterator for JsonBatchReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_batch().transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_batch::rows::batch_to_rows;
    use serde_json::json;

    fn scratch(name: &str, body: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("cdp-files-{}-{name}", std::process::id()));
        std::fs::write(&path, body).unwrap();
        path
    }

    fn collect<I: Iterator<Item = Result<RecordBatch, Diagnostic>>>(
        it: I,
    ) -> Result<(usize, Vec<Row>), Diagnostic> {
        let batches = it.collect::<Result<Vec<_>, _>>()?;
        let rows = batches
            .iter()
            .map(|b| batch_to_rows(b).unwrap())
            .collect::<Vec<_>>()
            .concat();
        Ok((batches.len(), rows))
    }

    #[test]
    fn csv_streams_text_columns_in_batches() {
        let path = scratch("a.csv", "id,name\n007,Ada\n8,Bob\n9,Cy\n");
        let reader = CsvBatchReader::open(&path, &json!({"batch_size": 2})).unwrap();
        assert_eq!(reader.schema().field(0).data_type(), &DataType::Utf8);
        let (batches, rows) = collect(reader).unwrap();
        assert_eq!(batches, 2);
        assert_eq!(rows[0]["id"], json!("007"), "leading zeros survive");
        assert_eq!(rows.len(), 3);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn csv_options_and_header_checks() {
        let path = scratch("b.csv", "1;Ada\n2;Bob\n");
        let (_, rows) = collect(
            CsvBatchReader::open(&path, &json!({"has_headers": false, "delimiter": ";"})).unwrap(),
        )
        .unwrap();
        assert_eq!(rows[1]["column_2"], json!("Bob"));
        assert_eq!(
            rows.len(),
            2,
            "headerless reading starts at the first record"
        );
        std::fs::write(&path, "a,a\n1,2\n").unwrap();
        assert!(CsvBatchReader::open(&path, &json!({})).is_err());
        assert!(CsvBatchReader::open(&path, &json!({"delimiter": "ab"})).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn csv_malformed_policies() {
        let path = scratch("c.csv", "id,name\n1,Ada\n2\n3,Cy,extra\n4,Di\n");
        let error = collect(CsvBatchReader::open(&path, &json!({})).unwrap()).unwrap_err();
        assert_eq!(error.code, "PLAT-SRC-002");
        assert!(
            !error.message.contains("Cy"),
            "values never appear in diagnostics"
        );

        let mut skip = CsvBatchReader::open(&path, &json!({"on_malformed": "skip"})).unwrap();
        let rows: usize = skip.by_ref().map(|b| b.unwrap().num_rows()).sum();
        assert_eq!((rows, skip.stats().records_skipped), (2, 2));

        let q = std::env::temp_dir().join(format!("cdp-q-{}.jsonl", std::process::id()));
        let mut quarantine = CsvBatchReader::open(
            &path,
            &json!({"on_malformed": "quarantine", "quarantine_path": q.display().to_string()}),
        )
        .unwrap();
        let rows: usize = quarantine.by_ref().map(|b| b.unwrap().num_rows()).sum();
        assert_eq!((rows, quarantine.stats().records_quarantined), (2, 2));
        let lines: Vec<Value> = std::fs::read_to_string(&q)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines[0]["line"], json!(3));
        assert_eq!(lines[1]["raw"], json!("3,Cy,extra"));
        assert!(CsvBatchReader::open(&path, &json!({"on_malformed": "quarantine"})).is_err());
        std::fs::remove_file(path).unwrap();
        std::fs::remove_file(q).unwrap();
    }

    #[test]
    fn jsonl_and_array_with_schema_alignment() {
        let path = scratch(
            "d.jsonl",
            "{\"id\": 1, \"v\": 1}\n\n{\"id\": 2}\nnot json\n{\"id\": 3, \"v\": 2.5}\n",
        );
        let error =
            collect(JsonBatchReader::open(&path, &json!({"batch_size": 1})).unwrap()).unwrap_err();
        assert_eq!(error.code, "PLAT-SRC-002");
        let mut reader =
            JsonBatchReader::open(&path, &json!({"batch_size": 1, "on_malformed": "skip"}))
                .unwrap();
        let (_, rows) = collect(reader.by_ref()).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1]["v"], Value::Null, "missing field aligned as null");
        assert_eq!(reader.stats().records_skipped, 1);

        std::fs::write(
            &path,
            "[{\"a\": 1, \"b\": \"x\"}, {\"a\": 2, \"b\": \"y\"}, 5]",
        )
        .unwrap();
        let (_, rows) = collect(
            JsonBatchReader::open(&path, &json!({"fields": ["a"], "on_malformed": "skip"}))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            rows,
            vec![
                Row::from([("a".into(), json!(1))]),
                Row::from([("a".into(), json!(2))])
            ]
        );

        std::fs::write(&path, "{\"a\": 1}\n{\"b\": 2}\n").unwrap();
        let error =
            collect(JsonBatchReader::open(&path, &json!({"batch_size": 1})).unwrap()).unwrap_err();
        assert_eq!(error.code, "PLAT-SRC-004");
        assert!(JsonBatchReader::open(&path, &json!({"max_bytes": 1})).is_err());
        std::fs::remove_file(path).unwrap();
    }
}

/// A backfill range on an incremental source (E6-5): `incremental.from`
/// (inclusive) and `incremental.to` (exclusive), as text the database
/// converts with the cursor column's type. A range replaces `after` and
/// `lookback`, which follow the live cursor.
///
/// # Errors
/// Returns a diagnostic when a range is combined with `after` or `lookback`.
pub fn range(incremental: &Value) -> Result<(Option<String>, Option<String>), Diagnostic> {
    let text = |key: &str| {
        incremental
            .get(key)
            .filter(|v| !v.is_null())
            .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
    };
    let (from, to) = (text("from"), text("to"));
    if (from.is_some() || to.is_some()) && (text("after").is_some() || text("lookback").is_some()) {
        return Err(Diagnostic::invalid(
            "incremental.from",
            "a range (from, to) replaces after and lookback; give one or the other",
        ));
    }
    Ok((from, to))
}

#[cfg(test)]
mod range_tests {
    use super::range;
    use serde_json::json;

    #[test]
    fn a_range_replaces_the_live_cursor() {
        assert_eq!(
            range(&json!({"column": "id", "from": 5, "to": "9"})).unwrap(),
            (Some("5".into()), Some("9".into()))
        );
        assert_eq!(
            range(&json!({"column": "id", "after": 3})).unwrap(),
            (None, None)
        );
        assert!(range(&json!({"column": "id", "from": 5, "after": 3})).is_err());
        assert!(range(&json!({"column": "t", "to": "x", "lookback": "1 hour"})).is_err());
    }
}

#[cfg(test)]
mod in_flight_tests {
    use super::in_flight;
    use serde_json::json;

    #[test]
    fn in_flight_is_bounded() {
        assert_eq!(in_flight(&json!({})), 2);
        assert_eq!(in_flight(&json!({ "in_flight": 8 })), 8);
        assert_eq!(in_flight(&json!({ "in_flight": 0 })), 1);
        assert_eq!(in_flight(&json!({ "in_flight": 500 })), 64);
    }
}
