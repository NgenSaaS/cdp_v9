//! Intermediate results on disk (Arrow IPC files), so a plan's memory is
//! bounded by `DataFusion`'s memory pool rather than by its input size.
//! Every spooled row carries an ordinal, which the operators use to restore
//! their documented order.
use crate::exec_error;
use data_batch::arrow::array::{ArrayRef, RecordBatch, UInt64Array};
use data_batch::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::FileReader;
use datafusion::arrow::ipc::writer::FileWriter;
use platform_core::Diagnostic;
use std::fs::File;
use std::io::{BufReader, BufWriter};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) const ORDINAL: &str = "__cdp_ordinal";

fn io_error(what: &str, error: impl std::fmt::Display) -> Diagnostic {
    exec_error(format!("{what}: {error}")).with_remediation(
        "check that CDP_SPILL_DIR (or the system temporary directory) is writable and has space",
    )
}

/// A private directory for one run's files, removed when the last handle goes.
pub(crate) struct SpoolDir {
    path: PathBuf,
    next: AtomicUsize,
}

impl SpoolDir {
    pub(crate) fn create() -> Result<Arc<Self>, Diagnostic> {
        static RUNS: AtomicUsize = AtomicUsize::new(0);
        let root =
            std::env::var("CDP_SPILL_DIR").map_or_else(|_| std::env::temp_dir(), PathBuf::from);
        let path = root.join(format!(
            "cdp-datafusion-{}-{}",
            std::process::id(),
            RUNS.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).map_err(|e| io_error("cannot create the spool", e))?;
        Ok(Arc::new(Self {
            path,
            next: AtomicUsize::new(0),
        }))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    fn file(&self) -> PathBuf {
        self.path.join(format!(
            "{}.arrow",
            self.next.fetch_add(1, Ordering::Relaxed)
        ))
    }
}

impl Drop for SpoolDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// The schema with the ordinal appended.
fn with_ordinal(schema: &Schema) -> Result<SchemaRef, Diagnostic> {
    if schema
        .fields()
        .iter()
        .any(|f| f.name().starts_with("__cdp_"))
    {
        return Err(exec_error("column names starting with __cdp_ are reserved"));
    }
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(ORDINAL, DataType::UInt64, false));
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// Writes batches to a new spool file, numbering the rows.
pub(crate) struct SpoolWriter {
    path: PathBuf,
    schema: SchemaRef,
    writer: FileWriter<BufWriter<File>>,
    next: u64,
}

impl SpoolWriter {
    pub(crate) fn create(dir: &SpoolDir, input: &Schema) -> Result<Self, Diagnostic> {
        let schema = with_ordinal(input)?;
        let path = dir.file();
        let file = File::create(&path).map_err(|e| io_error("cannot write the spool", e))?;
        let writer = FileWriter::try_new(BufWriter::new(file), &schema)
            .map_err(|e| io_error("cannot write the spool", e))?;
        Ok(Self {
            path,
            schema,
            writer,
            next: 0,
        })
    }

    pub(crate) fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let rows = batch.num_rows() as u64;
        if rows == 0 {
            return Ok(());
        }
        let mut columns = batch.columns().to_vec();
        columns
            .push(Arc::new(UInt64Array::from_iter_values(self.next..self.next + rows)) as ArrayRef);
        self.next += rows;
        let batch = RecordBatch::try_new(self.schema.clone(), columns)
            .map_err(|e| data_batch::arrow_error("spool", &e))?;
        self.writer
            .write(&batch)
            .map_err(|e| io_error("cannot write the spool", e))
    }

    /// Closes the file; returns its path.
    pub(crate) fn finish(mut self) -> Result<PathBuf, Diagnostic> {
        self.writer
            .finish()
            .map_err(|e| io_error("cannot write the spool", e))?;
        Ok(self.path)
    }
}

/// Reads a spool file back without its ordinal, batch by batch.
pub struct SpoolReader {
    reader: FileReader<BufReader<File>>,
    schema: SchemaRef,
    /// Keeps the files until the last batch is read.
    _dir: Arc<SpoolDir>,
}

impl SpoolReader {
    pub(crate) fn open(path: &Path, dir: Arc<SpoolDir>) -> Result<Self, Diagnostic> {
        let file = File::open(path).map_err(|e| io_error("cannot read the spool", e))?;
        let reader = FileReader::try_new(BufReader::new(file), None)
            .map_err(|e| io_error("cannot read the spool", e))?;
        let full = reader.schema();
        let fields: Vec<Field> = full
            .fields()
            .iter()
            .filter(|f| f.name() != ORDINAL)
            .map(|f| f.as_ref().clone())
            .collect();
        let schema = Arc::new(Schema::new_with_metadata(fields, full.metadata().clone()));
        Ok(Self {
            reader,
            schema,
            _dir: dir,
        })
    }

    /// The schema without the ordinal.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Iterator for SpoolReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        let batch = match self.reader.next()? {
            Ok(batch) => batch,
            Err(e) => return Some(Err(io_error("cannot read the spool", e))),
        };
        let columns = batch.columns()[..batch.num_columns() - 1].to_vec();
        Some(
            RecordBatch::try_new(self.schema.clone(), columns)
                .map_err(|e| data_batch::arrow_error("spool", &e)),
        )
    }
}
