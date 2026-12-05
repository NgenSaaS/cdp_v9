//! More file formats (E5-5): Excel, Parquet (read and write), fixed-width,
//! plus wildcard paths and archiving loaded files.
//!
//! Excel and fixed-width columns arrive as text, like CSV, so typing stays an
//! explicit `cast`; Parquet keeps its own types.
use crate::files::{
    MalformedPolicy, Quarantine, ReadStats, batch_size, handle_malformed, quarantine_for,
};
use data_batch::arrow::array::{ArrayRef, RecordBatch, StringBuilder};
use data_batch::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn source_error(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code(code)
}

fn io_error(path: &Path, error: impl std::fmt::Display) -> Diagnostic {
    source_error(
        "PLAT-SRC-003",
        "path",
        format!("{}: {error}", path.display()),
    )
}

/// Expands a path with `*`, `?` or `[...]` into the matching files, sorted;
/// a plain path is returned as is.
///
/// # Errors
/// `PLAT-SRC-005` when a pattern is invalid or matches nothing.
/// URL schemes of object storage (E5-6, the `object-store` feature).
pub const OBJECT_SCHEMES: [&str; 7] = ["s3", "s3a", "gs", "az", "azure", "abfs", "abfss"];

/// Whether a path names object storage rather than local disk.
#[must_use]
pub fn is_object_url(path: &str) -> bool {
    path.split_once("://")
        .is_some_and(|(scheme, _)| OBJECT_SCHEMES.contains(&scheme.to_ascii_lowercase().as_str()))
}

pub fn expand(path: &str) -> Result<Vec<PathBuf>, Diagnostic> {
    if !path.contains(['*', '?', '[']) {
        return Ok(vec![PathBuf::from(path)]);
    }
    let mut files: Vec<PathBuf> = glob::glob(path)
        .map_err(|e| source_error("PLAT-SRC-005", "path", format!("invalid pattern: {e}")))?
        .filter_map(Result::ok)
        .filter(|p| p.is_file())
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(
            source_error("PLAT-SRC-005", "path", format!("no files match {path}"))
                .with_remediation("check the pattern, or wait for the feed to arrive"),
        );
    }
    Ok(files)
}

/// Moves loaded files into `directory`, keeping their names; a name already
/// present gets the run id appended. Returns the new paths.
///
/// # Errors
/// Returns the first move that fails (files moved before it stay moved).
pub fn archive(
    files: &[PathBuf],
    directory: &Path,
    run_id: &str,
) -> Result<Vec<PathBuf>, Diagnostic> {
    std::fs::create_dir_all(directory)
        .map_err(|e| source_error("PLAT-SRC-006", "archive.directory", e.to_string()))?;
    files
        .iter()
        .map(|file| {
            let name = file
                .file_name()
                .ok_or_else(|| source_error("PLAT-SRC-006", "archive", "not a file"))?;
            let mut target = directory.join(name);
            if target.exists() {
                target = directory.join(format!("{}.{run_id}", name.to_string_lossy()));
            }
            std::fs::rename(file, &target)
                .or_else(|_| std::fs::copy(file, &target).and_then(|_| std::fs::remove_file(file)))
                .map_err(|e| {
                    source_error(
                        "PLAT-SRC-006",
                        "archive.directory",
                        format!("cannot move {}: {e}", file.display()),
                    )
                })?;
            Ok(target)
        })
        .collect()
}

fn text_batch(schema: &SchemaRef, columns: Vec<StringBuilder>) -> Result<RecordBatch, Diagnostic> {
    let arrays: Vec<ArrayRef> = columns
        .into_iter()
        .map(|mut b| Arc::new(b.finish()) as ArrayRef)
        .collect();
    RecordBatch::try_new(schema.clone(), arrays)
        .map_err(|e| data_batch::arrow_error("file source", &e))
}

fn text_schema(names: Vec<String>) -> Result<SchemaRef, Diagnostic> {
    if names.iter().collect::<BTreeSet<_>>().len() != names.len() {
        return Err(source_error(
            "PLAT-SRC-001",
            "headers",
            "column names must be unique",
        ));
    }
    Ok(Arc::new(Schema::new(
        names
            .into_iter()
            .map(|n| Field::new(n, DataType::Utf8, true))
            .collect::<Vec<_>>(),
    )))
}

/// Text for one spreadsheet cell; `None` for empty cells and cell errors.
fn cell_text(cell: &calamine::Data) -> Option<String> {
    use calamine::Data;
    Some(match cell {
        Data::Empty | Data::Error(_) => return None,
        Data::Int(i) => i.to_string(),
        #[allow(clippy::cast_possible_truncation)]
        Data::Float(f) if f.fract() == 0.0 && f.abs() < 1e15 => (*f as i64).to_string(),
        Data::Float(f) => f.to_string(),
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => s.clone(),
        Data::Bool(b) => b.to_string(),
        Data::DateTime(dt) => {
            let naive = dt.as_datetime()?;
            if naive.time() == chrono::NaiveTime::MIN {
                naive.format("%Y-%m-%d").to_string()
            } else {
                naive.format("%Y-%m-%d %H:%M:%S").to_string()
            }
        }
    })
}

/// Reads one worksheet (`.xlsx`, `.xlsm`, `.xls`, `.ods`) as text columns.
/// Config: `sheet` (name, or 1-based number; default the first),
/// `has_headers` (default true), `skip_rows` (before the header), `batch_size`.
pub struct ExcelReader {
    schema: SchemaRef,
    rows: std::vec::IntoIter<Vec<Option<String>>>,
    batch_size: usize,
    read: u64,
}

impl ExcelReader {
    /// Opens a workbook sheet.
    ///
    /// # Errors
    /// Returns diagnostics for unreadable files, unknown sheets or duplicate headers.
    pub fn open(path: &Path, config: &Value) -> Result<Self, Diagnostic> {
        use calamine::Reader as _;
        let mut workbook = calamine::open_workbook_auto(path).map_err(|e| io_error(path, e))?;
        let names = workbook.sheet_names();
        let sheet = match config.get("sheet") {
            None => names.first().cloned(),
            Some(Value::String(name)) => names.iter().find(|n| *n == name).cloned(),
            Some(v) => v
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .and_then(|n| n.checked_sub(1))
                .and_then(|i| names.get(i).cloned()),
        }
        .ok_or_else(|| {
            source_error(
                "PLAT-SRC-001",
                "sheet",
                format!("no such sheet; the workbook has {}", names.join(", ")),
            )
        })?;
        let range = workbook
            .worksheet_range(&sheet)
            .map_err(|e| io_error(path, e))?;
        let skip = config
            .get("skip_rows")
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(0);
        let has_headers = config
            .get("has_headers")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let mut grid = range
            .rows()
            .skip(skip)
            .map(|row| row.iter().map(cell_text).collect::<Vec<_>>());
        let width = range.width();
        let names: Vec<String> = if has_headers {
            let header = grid.next().unwrap_or_default();
            (0..width)
                .map(|i| {
                    header
                        .get(i)
                        .cloned()
                        .flatten()
                        .filter(|h| !h.trim().is_empty())
                        .map_or_else(|| format!("column_{}", i + 1), |h| h.trim().to_owned())
                })
                .collect()
        } else {
            (1..=width).map(|i| format!("column_{i}")).collect()
        };
        let rows: Vec<Vec<Option<String>>> =
            grid.filter(|row| row.iter().any(Option::is_some)).collect();
        Ok(Self {
            schema: text_schema(names)?,
            rows: rows.into_iter(),
            batch_size: batch_size(config)?,
            read: 0,
        })
    }

    #[must_use]
    pub fn stats(&self) -> ReadStats {
        ReadStats {
            records_read: self.read,
            ..ReadStats::default()
        }
    }

    /// Column names, in order.
    #[must_use]
    pub fn schema_names(&self) -> Vec<String> {
        self.schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }
}

impl Iterator for ExcelReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        let width = self.schema.fields().len();
        let mut columns: Vec<StringBuilder> = (0..width).map(|_| StringBuilder::new()).collect();
        let mut count: u64 = 0;
        for row in self.rows.by_ref().take(self.batch_size) {
            for (i, column) in columns.iter_mut().enumerate() {
                column.append_option(row.get(i).cloned().flatten());
            }
            count += 1;
        }
        if count == 0 {
            return None;
        }
        self.read += count;
        Some(text_batch(&self.schema, columns))
    }
}

#[derive(Clone, Debug)]
struct FixedColumn {
    name: String,
    start: usize,
    length: usize,
}

/// Reads fixed-width text. Config: `columns` as `[{name, start, length}]`
/// (`start` counts characters from 1) or `[{name, width}]` laid end to end;
/// `skip_lines`, `trim` (default true), `on_malformed`, `batch_size`.
/// A line too short for the last column is malformed.
pub struct FixedWidthReader {
    schema: SchemaRef,
    columns: Vec<FixedColumn>,
    lines: std::io::Lines<std::io::BufReader<std::fs::File>>,
    line: u64,
    trim: bool,
    batch_size: usize,
    policy: MalformedPolicy,
    quarantine: Option<Quarantine>,
    stats: ReadStats,
}

impl FixedWidthReader {
    /// Opens a fixed-width file.
    ///
    /// # Errors
    /// Returns diagnostics for a bad layout or an unreadable file.
    pub fn open(path: &Path, config: &Value) -> Result<Self, Diagnostic> {
        use std::io::BufRead as _;
        let layout = config
            .get("columns")
            .and_then(Value::as_array)
            .filter(|c| !c.is_empty())
            .ok_or_else(|| source_error("PLAT-SRC-001", "columns", "give the column layout"))?;
        let mut columns = Vec::with_capacity(layout.len());
        let mut next_start = 1;
        for (i, column) in layout.iter().enumerate() {
            let at = format!("columns[{i}]");
            let field = |k: &str| {
                column
                    .get(k)
                    .and_then(Value::as_u64)
                    .and_then(|n| usize::try_from(n).ok())
            };
            let name = column
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| source_error("PLAT-SRC-001", &at, "needs a name"))?;
            let (start, length) = match (field("start"), field("length"), field("width")) {
                (Some(start), Some(length), None) if start >= 1 && length >= 1 => (start, length),
                (None, None, Some(width)) if width >= 1 => (next_start, width),
                _ => {
                    return Err(source_error(
                        "PLAT-SRC-001",
                        &at,
                        "give start and length (from 1), or width",
                    ));
                }
            };
            next_start = start + length;
            columns.push(FixedColumn {
                name: name.to_owned(),
                start,
                length,
            });
        }
        let schema = text_schema(columns.iter().map(|c| c.name.clone()).collect())?;
        let file = std::fs::File::open(path).map_err(|e| io_error(path, e))?;
        let mut lines = std::io::BufReader::new(file).lines();
        let skip = config
            .get("skip_lines")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        for _ in 0..skip {
            lines.next();
        }
        let policy = MalformedPolicy::from_config(config)?;
        Ok(Self {
            schema,
            columns,
            lines,
            line: skip,
            trim: config.get("trim").and_then(Value::as_bool).unwrap_or(true),
            batch_size: batch_size(config)?,
            quarantine: quarantine_for(&policy),
            policy,
            stats: ReadStats::default(),
        })
    }

    #[must_use]
    pub fn stats(&self) -> ReadStats {
        self.stats
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, Diagnostic> {
        let mut builders: Vec<StringBuilder> =
            self.columns.iter().map(|_| StringBuilder::new()).collect();
        let needed = self
            .columns
            .iter()
            .map(|c| c.start - 1 + c.length)
            .max()
            .unwrap_or(0);
        let mut rows = 0;
        while rows < self.batch_size {
            let Some(line) = self.lines.next() else { break };
            self.line += 1;
            let line = line.map_err(|e| source_error("PLAT-SRC-003", "path", e.to_string()))?;
            let line = line.strip_suffix('\r').unwrap_or(&line);
            if line.trim().is_empty() {
                continue;
            }
            let chars: Vec<char> = line.chars().collect();
            if chars.len() < needed {
                let reason = format!(
                    "line has {} characters, the layout needs {needed}",
                    chars.len()
                );
                handle_malformed(
                    &self.policy,
                    &mut self.quarantine,
                    &mut self.stats,
                    self.line,
                    &reason,
                    line,
                )?;
                continue;
            }
            for (column, builder) in self.columns.iter().zip(builders.iter_mut()) {
                let value: String = chars[column.start - 1..column.start - 1 + column.length]
                    .iter()
                    .collect();
                let value = if self.trim {
                    value.trim().to_owned()
                } else {
                    value
                };
                builder.append_option((!value.is_empty()).then_some(value));
            }
            rows += 1;
            self.stats.records_read += 1;
        }
        if let Some(q) = self.quarantine.as_mut() {
            q.flush()?;
        }
        if rows == 0 {
            return Ok(None);
        }
        text_batch(&self.schema, builders).map(Some)
    }
}

impl Iterator for FixedWidthReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_batch().transpose()
    }
}

/// Reads Parquet with its own column types. Config: `columns` (projection), `batch_size`.
pub struct ParquetReader {
    inner: parquet::arrow::arrow_reader::ParquetRecordBatchReader,
    read: u64,
}

impl ParquetReader {
    /// Opens a Parquet file.
    ///
    /// # Errors
    /// Returns diagnostics for unreadable files or unknown columns.
    pub fn open(path: &Path, config: &Value) -> Result<Self, Diagnostic> {
        let file = std::fs::File::open(path).map_err(|e| io_error(path, e))?;
        let mut builder =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| io_error(path, e))?
                .with_batch_size(batch_size(config)?);
        if let Some(wanted) = config.get("columns").and_then(Value::as_array) {
            let schema = builder.schema().clone();
            let mut indices = Vec::new();
            for name in wanted {
                let name = name.as_str().ok_or_else(|| {
                    source_error("PLAT-SRC-001", "columns", "must be column names")
                })?;
                indices.push(schema.index_of(name).map_err(|_| {
                    source_error(
                        "PLAT-SRC-001",
                        "columns",
                        format!("unknown column '{name}'"),
                    )
                })?);
            }
            let mask = parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), indices);
            builder = builder.with_projection(mask);
        }
        Ok(Self {
            inner: builder.build().map_err(|e| io_error(path, e))?,
            read: 0,
        })
    }

    #[must_use]
    pub fn stats(&self) -> ReadStats {
        ReadStats {
            records_read: self.read,
            ..ReadStats::default()
        }
    }
}

impl Iterator for ParquetReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.inner.next()?;
        Some(
            batch
                .inspect(|b| self.read += b.num_rows() as u64)
                .map_err(|e| data_batch::arrow_error("parquet", &e)),
        )
    }
}

/// The sink's `compression`: `zstd` (default), `snappy`, `gzip` or `none`.
///
/// # Errors
/// Returns a diagnostic for an unknown compression.
pub fn compression(config: &Value) -> Result<parquet::basic::Compression, Diagnostic> {
    Ok(
        match config
            .get("compression")
            .and_then(Value::as_str)
            .unwrap_or("zstd")
        {
            "zstd" => parquet::basic::Compression::ZSTD(parquet::basic::ZstdLevel::default()),
            "snappy" => parquet::basic::Compression::SNAPPY,
            "gzip" => parquet::basic::Compression::GZIP(parquet::basic::GzipLevel::default()),
            "none" => parquet::basic::Compression::UNCOMPRESSED,
            other => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.compression",
                    format!("unknown compression '{other}'; use zstd, snappy, gzip or none"),
                ));
            }
        },
    )
}

/// Writes one Parquet file per run, atomically: rows go to a temporary file
/// that replaces `path` only on commit. Config: `path` (may contain
/// `{run_id}`), `compression` (`zstd` default, `snappy`, `gzip`, `none`).
pub struct ParquetSink {
    path: PathBuf,
    temporary: PathBuf,
    compression: parquet::basic::Compression,
    writer: Option<parquet::arrow::ArrowWriter<std::fs::File>>,
    rows: u64,
}

impl ParquetSink {
    /// Prepares the sink.
    ///
    /// # Errors
    /// Returns a diagnostic for a missing path or an unknown compression.
    pub fn new(config: &Value, run_id: &str) -> Result<Self, Diagnostic> {
        let path = config
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| Diagnostic::invalid("spec.sink.config.path", "required"))?
            .replace("{run_id}", run_id);
        let compression = compression(config)?;
        let path = PathBuf::from(path);
        let temporary = path.with_extension(format!("tmp-{run_id}"));
        Ok(Self {
            path,
            temporary,
            compression,
            writer: None,
            rows: 0,
        })
    }

    fn sink_error(&self, e: impl std::fmt::Display) -> Diagnostic {
        Diagnostic::invalid(
            "spec.sink.config.path",
            format!("{}: {e}", self.path.display()),
        )
        .with_code("PLAT-SINK-001")
    }

    /// Appends a batch.
    ///
    /// # Errors
    /// Returns a diagnostic when the file cannot be written or the schema changes.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        if self.writer.is_none() {
            if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent).map_err(|e| self.sink_error(e))?;
            }
            let file = std::fs::File::create(&self.temporary).map_err(|e| self.sink_error(e))?;
            let properties = parquet::file::properties::WriterProperties::builder()
                .set_compression(self.compression)
                .build();
            self.writer = Some(
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), Some(properties))
                    .map_err(|e| self.sink_error(e))?,
            );
        }
        let error = |e| {
            Diagnostic::invalid("spec.sink.config.path", format!("{e}")).with_code("PLAT-SINK-001")
        };
        if let Some(writer) = self.writer.as_mut() {
            writer.write(batch).map_err(error)?;
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    /// Finishes the file and moves it into place; returns the rows written.
    ///
    /// # Errors
    /// Returns a diagnostic when the file cannot be finished or renamed.
    pub fn commit(mut self) -> Result<u64, Diagnostic> {
        let Some(writer) = self.writer.take() else {
            return Ok(0);
        };
        writer.close().map_err(|e| self.sink_error(e))?;
        std::fs::rename(&self.temporary, &self.path).map_err(|e| self.sink_error(e))?;
        Ok(self.rows)
    }
}

impl Drop for ParquetSink {
    fn drop(&mut self) {
        if self.writer.is_some() {
            let _ = std::fs::remove_file(&self.temporary);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_batch::rows::batch_to_rows;
    use serde_json::json;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("cdp-formats-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn fixed_width_layouts_trim_and_malformed_lines() {
        let dir = scratch("fw");
        let path = dir.join("feed.txt");
        std::fs::write(
            &path,
            "HEADER\n0001Ada       IN\n0002Bob  LK\n0003Cy        US\n",
        )
        .unwrap();
        let layout = json!({"skip_lines": 1, "on_malformed": "skip", "columns": [{"name": "id", "width": 4}, {"name": "name", "width": 10}, {"name": "country", "start": 15, "length": 2}]});
        let mut reader = FixedWidthReader::open(&path, &layout).unwrap();
        let rows: Vec<_> = reader
            .by_ref()
            .map(|b| batch_to_rows(&b.unwrap()).unwrap())
            .collect::<Vec<_>>()
            .concat();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            (
                rows[0]["id"].clone(),
                rows[0]["name"].clone(),
                rows[0]["country"].clone()
            ),
            (json!("0001"), json!("Ada"), json!("IN"))
        );
        assert_eq!(reader.stats().records_skipped, 1, "the short line");
        assert!(FixedWidthReader::open(&path, &json!({"columns": [{"name": "a"}]})).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn parquet_round_trip_atomic_commit_glob_and_archive() {
        let dir = scratch("pq");
        let rows: Vec<data_batch::rows::Row> =
            serde_json::from_value(json!([{"id": 1, "v": "a"}, {"id": 2, "v": null}])).unwrap();
        let batch = data_batch::rows::rows_to_batch(&rows).unwrap();
        for name in ["a", "b"] {
            let mut sink = ParquetSink::new(&json!({"path": dir.join(format!("part-{name}-{{run_id}}.parquet")).display().to_string()}), "r1").unwrap();
            sink.write(&batch).unwrap();
            assert!(
                !dir.join(format!("part-{name}-r1.parquet")).exists(),
                "invisible before commit"
            );
            assert_eq!(sink.commit().unwrap(), 2);
        }
        let files = expand(&dir.join("part-*.parquet").display().to_string()).unwrap();
        assert_eq!(files.len(), 2);
        let read: Vec<_> = ParquetReader::open(&files[0], &json!({"columns": ["v"]}))
            .unwrap()
            .map(|b| b.unwrap())
            .collect();
        assert_eq!(read[0].num_columns(), 1);
        assert_eq!(
            batch_to_rows(&read[0]).unwrap()[1]["v"],
            serde_json::Value::Null
        );
        let archived = archive(&files, &dir.join("done"), "r1").unwrap();
        assert!(archived.iter().all(|p| p.exists()) && files.iter().all(|p| !p.exists()));
        assert_eq!(
            expand(&dir.join("part-*.parquet").display().to_string())
                .unwrap_err()
                .code,
            "PLAT-SRC-005"
        );
        assert!(ParquetSink::new(&json!({"path": "x", "compression": "lzma"}), "r").is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }
}
