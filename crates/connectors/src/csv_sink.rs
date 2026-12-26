//! A CSV file writer: one file per run, written to a temporary name and moved
//! into place only on commit, so a failed run leaves no half-written file.
use data_batch::arrow::util::display::array_value_to_string;
use platform_core::Diagnostic;
use serde_json::Value;
use std::fs::File;
use std::path::PathBuf;

/// Config: `path` (may contain `{run_id}`), `delimiter` (one character, default
/// `,`), `header` (default true). Text is quoted only when it has to be; a
/// null is an empty cell; other values are written the way Arrow prints them.
pub struct CsvSink {
    path: PathBuf,
    temporary: PathBuf,
    delimiter: u8,
    header: bool,
    writer: Option<csv::Writer<File>>,
    columns: Vec<String>,
    rows: u64,
}

impl CsvSink {
    /// Prepares the sink.
    ///
    /// # Errors
    /// Returns a diagnostic for a missing path or a delimiter that is not one ASCII character.
    pub fn new(config: &Value, run_id: &str) -> Result<Self, Diagnostic> {
        let path = config
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| Diagnostic::invalid("spec.sink.config.path", "required"))?
            .replace("{run_id}", run_id);
        let delimiter = match config.get("delimiter").and_then(Value::as_str) {
            None => b',',
            Some("\\t") => b'\t',
            Some(d) if d.len() == 1 && d.is_ascii() => d.as_bytes()[0],
            Some(_) => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.delimiter",
                    "use one ASCII character (or \\t for a tab)",
                ));
            }
        };
        let path = PathBuf::from(path);
        let temporary = path.with_extension(format!("tmp-{run_id}"));
        Ok(Self {
            path,
            temporary,
            delimiter,
            header: config
                .get("header")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            writer: None,
            columns: Vec::new(),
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
    /// Returns a diagnostic when the file cannot be written or the columns change.
    pub fn write(
        &mut self,
        batch: &data_batch::arrow::array::RecordBatch,
    ) -> Result<(), Diagnostic> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let names: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        if self.writer.is_none() {
            if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent).map_err(|e| self.sink_error(e))?;
            }
            let file = File::create(&self.temporary).map_err(|e| self.sink_error(e))?;
            let mut writer = csv::WriterBuilder::new()
                .delimiter(self.delimiter)
                .from_writer(file);
            if self.header {
                writer
                    .write_record(&names)
                    .map_err(|e| self.sink_error(e))?;
            }
            self.writer = Some(writer);
            self.columns.clone_from(&names);
        } else if names != self.columns {
            return Err(Diagnostic::invalid(
                "sink schema",
                "every batch must have the same columns",
            ));
        }
        let Some(writer) = self.writer.as_mut() else {
            return Ok(());
        };
        let error =
            |e: String| Diagnostic::invalid("spec.sink.config.path", e).with_code("PLAT-SINK-001");
        for row in 0..batch.num_rows() {
            let mut cells = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                cells.push(if column.is_null(row) {
                    String::new()
                } else {
                    array_value_to_string(column, row).map_err(|e| error(e.to_string()))?
                });
            }
            writer
                .write_record(&cells)
                .map_err(|e| error(e.to_string()))?;
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    /// Finishes the file and moves it into place; returns the rows written.
    ///
    /// # Errors
    /// Returns a diagnostic when the file cannot be finished or renamed.
    pub fn commit(mut self) -> Result<u64, Diagnostic> {
        let Some(mut writer) = self.writer.take() else {
            // No rows: an empty run still leaves a file with its header out of reach, so
            // nothing is written.
            return Ok(0);
        };
        writer.flush().map_err(|e| self.sink_error(e))?;
        drop(writer);
        std::fs::rename(&self.temporary, &self.path).map_err(|e| self.sink_error(e))?;
        Ok(self.rows)
    }
}

impl Drop for CsvSink {
    fn drop(&mut self) {
        if self.writer.is_some() {
            self.writer = None;
            let _ = std::fs::remove_file(&self.temporary);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_batch::arrow::array::{Int64Array, RecordBatch, StringArray};
    use data_batch::arrow::datatypes::{DataType, Field, Schema};
    use serde_json::json;
    use std::sync::Arc;

    fn batch(ids: &[i64], names: &[Option<&str>]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
            ],
        )
        .unwrap()
    }

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("cdp-csvsink-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn writes_quoted_text_and_empty_nulls_and_moves_into_place_on_commit() {
        let d = dir("ok");
        let path = d.join("out-{run_id}.csv");
        let mut sink = CsvSink::new(
            &json!({"path": path.display().to_string(), "delimiter": ";"}),
            "r1",
        )
        .unwrap();
        sink.write(&batch(&[1, 2], &[Some("a;b"), None])).unwrap();
        sink.write(&batch(&[3], &[Some("say \"hi\"")])).unwrap();
        assert!(
            !d.join("out-r1.csv").exists(),
            "nothing is in place before commit"
        );
        assert_eq!(sink.commit().unwrap(), 3);
        let text = std::fs::read_to_string(d.join("out-r1.csv")).unwrap();
        assert_eq!(text, "id;name\n1;\"a;b\"\n2;\n3;\"say \"\"hi\"\"\"\n");
    }

    #[test]
    fn a_dropped_sink_leaves_no_file_and_bad_settings_are_refused() {
        let d = dir("drop");
        let path = d.join("x.csv");
        let mut sink = CsvSink::new(&json!({"path": path.display().to_string()}), "r2").unwrap();
        sink.write(&batch(&[1], &[Some("a")])).unwrap();
        drop(sink);
        assert!(!path.exists());
        assert!(std::fs::read_dir(&d).unwrap().next().is_none());
        assert!(CsvSink::new(&json!({"path": "x", "delimiter": "ab"}), "r").is_err());
        assert!(CsvSink::new(&json!({}), "r").is_err());
    }
}
