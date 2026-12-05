//! Partitioned Parquet datasets (E12-1).
//!
//! A `parquet` sink with `partition_by` or a file-size limit writes a
//! dataset under the folder `path`, which may be local or an object URL:
//!
//! ```text
//! path/region=North/day=2026-12-05/part-<run>-00000.parquet
//! path/_manifests/<run>.json
//! ```
//!
//! - **Layout:** Hive-style `column=value` folders. Partition columns are
//!   stored in the path, not in the files, as Spark, Trino and `DataFusion`
//!   expect. Values are percent-encoded, and a null is
//!   `__HIVE_DEFAULT_PARTITION__`.
//! - **File size:** files roll over at `max_file_rows` (default 1,000,000)
//!   or `max_file_mb` (default 256). At most `max_open_files` (default 32)
//!   partitions are open at once; the least recently used one closes first.
//! - **Commit:** files are written under `_staging/<run>/`. Readers skip
//!   folders that start with `_`, so they never see a file being written.
//!   At commit each file moves into place whole, then the run's manifest is
//!   written. The manifest is the commit point: it lists every file of the
//!   run, so manifest readers see a run entirely or not at all.
//! - **Recovery:** a run that stopped before its manifest left
//!   `_staging/<run>/` behind. The next run deletes that run's files, from
//!   staging and from the partitions, before it writes. So directory readers
//!   see a crashed run's files only until the next run starts.
//! - **One writer:** a dataset has a single writing pipeline. Its lease
//!   keeps runs from overlapping.

use crate::pg::SinkReport;
use data_batch::arrow::array::{Array, ArrayRef, RecordBatch, StringArray, UInt32Array};
use data_batch::arrow::compute::{cast, take};
use data_batch::arrow::datatypes::{DataType, Schema, SchemaRef};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const NULL: &str = "__HIVE_DEFAULT_PARTITION__";

/// Whether a `parquet` sink's config asks for a dataset.
#[must_use]
pub fn is_dataset(config: &Value) -> bool {
    ["partition_by", "max_file_rows", "max_file_mb"]
        .iter()
        .any(|k| config.get(k).is_some())
}

fn sink_error(message: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::invalid("spec.sink.config.path", message.to_string()).with_code("PLAT-SINK-001")
}

/// Hive's escaping of a partition value.
fn escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        if c.is_control()
            || matches!(
                c,
                '"' | '#' | '%' | '\'' | '*' | '/' | ':' | '=' | '?' | '\\' | '{' | '[' | ']' | '^'
            )
        {
            let mut buffer = [0_u8; 4];
            for b in c.encode_utf8(&mut buffer).bytes() {
                let _ = std::fmt::Write::write_fmt(&mut out, format_args!("%{b:02X}"));
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// Where the dataset lives.
enum Target {
    Local(PathBuf),
    #[cfg(feature = "object-store")]
    Object(crate::object_io::Bucket),
}

impl Target {
    fn list(&self, prefix: &str) -> Result<Vec<String>, Diagnostic> {
        match self {
            Self::Local(root) => {
                let mut out = Vec::new();
                let start = root.join(prefix);
                if start.exists() {
                    walk(root, &start, &mut out)?;
                }
                out.sort();
                Ok(out)
            }
            #[cfg(feature = "object-store")]
            Self::Object(bucket) => bucket.list(prefix),
        }
    }

    fn delete(&self, relative: &str) -> Result<(), Diagnostic> {
        match self {
            Self::Local(root) => match std::fs::remove_file(root.join(relative)) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(sink_error(e)),
                _ => Ok(()),
            },
            #[cfg(feature = "object-store")]
            Self::Object(bucket) => bucket.delete(relative),
        }
    }

    /// Moves a staged file into place.
    fn publish(&self, staged: &Path, run: &str, relative: &str) -> Result<(), Diagnostic> {
        match self {
            Self::Local(root) => {
                let target = root.join(relative);
                if let Some(parent) = target.parent() {
                    std::fs::create_dir_all(parent).map_err(sink_error)?;
                }
                std::fs::rename(staged, target).map_err(sink_error)
            }
            #[cfg(feature = "object-store")]
            Self::Object(bucket) => {
                let staging = format!("_staging/{run}/{relative}");
                bucket.put_file(staged, &staging)?;
                bucket.rename(&staging, relative)
            }
        }
        .map(|()| {
            let _ = run;
        })
    }

    /// Removes a local run's staging folder, or the empty `_staging` folder
    /// for `""`. Object stores have no folders to remove.
    fn remove_staging(&self, run: &str) {
        match self {
            Self::Local(root) if run.is_empty() => {
                let _ = std::fs::remove_dir(root.join("_staging"));
            }
            Self::Local(root) => {
                let _ = std::fs::remove_dir_all(root.join("_staging").join(run));
            }
            #[cfg(feature = "object-store")]
            Self::Object(_) => {}
        }
    }

    fn write_manifest(&self, run: &str, text: &str) -> Result<String, Diagnostic> {
        let relative = format!("_manifests/{run}.json");
        match self {
            Self::Local(root) => {
                let path = root.join(&relative);
                std::fs::create_dir_all(root.join("_manifests")).map_err(sink_error)?;
                let partial = root.join(format!("_manifests/.{run}.json.tmp"));
                std::fs::write(&partial, text)
                    .and_then(|()| std::fs::rename(&partial, &path))
                    .map_err(sink_error)?;
                Ok(path.display().to_string())
            }
            #[cfg(feature = "object-store")]
            Self::Object(bucket) => {
                bucket.put(&relative, text.as_bytes().to_vec())?;
                Ok(relative)
            }
        }
    }
}

fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), Diagnostic> {
    for entry in std::fs::read_dir(dir).map_err(sink_error)? {
        let path = entry.map_err(sink_error)?.path();
        if path.is_dir() {
            walk(root, &path, out)?;
        } else if let Ok(relative) = path.strip_prefix(root) {
            out.push(relative.to_string_lossy().replace('\\', "/"));
        }
    }
    Ok(())
}

/// The run id in a staged or published file name, `part-<run>-<n>.parquet`.
fn run_of(file: &str) -> Option<&str> {
    let name = file.rsplit('/').next()?;
    let rest = name.strip_prefix("part-")?.strip_suffix(".parquet")?;
    rest.rsplit_once('-').map(|(run, _)| run)
}

/// Removes what earlier runs left without a manifest. Returns the number of
/// files removed.
fn recover(target: &Target, current: &str) -> Result<usize, Diagnostic> {
    let staged = target.list("_staging")?;
    let manifests = target.list("_manifests")?;
    let mut runs: Vec<String> = staged
        .iter()
        .filter_map(|f| f.strip_prefix("_staging/")?.split('/').next())
        .filter(|run| *run != current)
        .map(str::to_owned)
        .collect();
    runs.dedup();
    let mut removed = 0;
    for run in runs {
        let committed = manifests.contains(&format!("_manifests/{run}.json"));
        let files = if committed {
            Vec::new()
        } else {
            target.list("")?
        };
        for file in files
            .iter()
            .filter(|f| !f.starts_with('_') && run_of(f) == Some(run.as_str()))
        {
            target.delete(file)?;
            removed += 1;
        }
        for file in staged
            .iter()
            .filter(|f| f.starts_with(&format!("_staging/{run}/")))
        {
            target.delete(file)?;
            removed += usize::from(!committed);
        }
        target.remove_staging(&run);
    }
    Ok(removed)
}

struct Open {
    writer: parquet::arrow::ArrowWriter<std::fs::File>,
    relative: String,
    staged: PathBuf,
    partition: BTreeMap<String, Option<String>>,
    rows: usize,
}

struct Closed {
    relative: String,
    staged: PathBuf,
    partition: BTreeMap<String, Option<String>>,
    rows: usize,
    bytes: u64,
}

/// Writes a partitioned dataset; see the module documentation.
pub struct DatasetSink {
    target: Target,
    staging: PathBuf,
    run_id: String,
    partition_by: Vec<String>,
    max_rows: usize,
    max_bytes: usize,
    max_open: usize,
    compression: parquet::basic::Compression,
    open: HashMap<String, Open>,
    recent: Vec<String>,
    closed: Vec<Closed>,
    next_file: usize,
    schema: Option<(SchemaRef, Vec<usize>, Vec<usize>)>,
    /// Files of crashed runs removed before this run wrote.
    pub recovered: usize,
}

fn limit(config: &Value, key: &str, default: u64) -> Result<usize, Diagnostic> {
    match config.get(key) {
        None => Ok(usize::try_from(default).unwrap_or(usize::MAX)),
        Some(v) => v
            .as_u64()
            .filter(|n| *n > 0)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| {
                Diagnostic::invalid(
                    format!("spec.sink.config.{key}"),
                    "must be a positive number",
                )
            }),
    }
}

impl DatasetSink {
    /// Opens the dataset and removes what crashed runs left behind.
    ///
    /// # Errors
    /// Returns a diagnostic for an invalid configuration or an unreachable
    /// dataset.
    pub fn new(config: &Value, run_id: &str) -> Result<Self, Diagnostic> {
        let path = config
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| Diagnostic::invalid("spec.sink.config.path", "required"))?;
        if path.contains("{run_id}") || path.ends_with(".parquet") {
            return Err(Diagnostic::invalid(
                "spec.sink.config.path",
                "a partitioned dataset's path is its folder; file names are generated",
            ));
        }
        let partition_by = match config.get("partition_by") {
            None => Vec::new(),
            Some(Value::Array(items)) => items
                .iter()
                .map(|v| v.as_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| {
                    Diagnostic::invalid("spec.sink.config.partition_by", "list column names")
                })?,
            Some(_) => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.partition_by",
                    "list column names",
                ));
            }
        };
        let (target, staging) = if crate::formats::is_object_url(path) {
            #[cfg(feature = "object-store")]
            {
                let staging = crate::object_io::staging(path, config).join(run_id);
                (
                    Target::Object(crate::object_io::Bucket::open(path, config)?),
                    staging,
                )
            }
            #[cfg(not(feature = "object-store"))]
            {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.path",
                    "object storage needs a build with --features object-store",
                )
                .with_code("PLAT-OBJ-005"));
            }
        } else {
            let root = PathBuf::from(path);
            let staging = root.join("_staging").join(run_id);
            (Target::Local(root), staging)
        };
        let recovered = recover(&target, run_id)?;
        std::fs::create_dir_all(&staging).map_err(sink_error)?;
        Ok(Self {
            target,
            staging,
            run_id: run_id.to_owned(),
            partition_by,
            max_rows: limit(config, "max_file_rows", 1_000_000)?,
            max_bytes: limit(config, "max_file_mb", 256)?.saturating_mul(1024 * 1024),
            max_open: limit(config, "max_open_files", 32)?,
            compression: crate::formats::compression(config)?,
            open: HashMap::new(),
            recent: Vec::new(),
            closed: Vec::new(),
            next_file: 0,
            schema: None,
            recovered,
        })
    }

    /// The data schema (without partition columns) and the column indexes.
    fn layout(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(SchemaRef, Vec<usize>, Vec<usize>), Diagnostic> {
        if let Some(layout) = &self.schema {
            return Ok(layout.clone());
        }
        let schema = batch.schema();
        let keys = self
            .partition_by
            .iter()
            .map(|name| {
                schema.index_of(name).map_err(|_| {
                    Diagnostic::invalid(
                        "spec.sink.config.partition_by",
                        format!("'{name}' is not an output column"),
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let data: Vec<usize> = (0..schema.fields().len())
            .filter(|i| !keys.contains(i))
            .collect();
        if data.is_empty() {
            return Err(Diagnostic::invalid(
                "spec.sink.config.partition_by",
                "leave at least one column in the files",
            ));
        }
        let fields: Vec<_> = data.iter().map(|i| schema.field(*i).clone()).collect();
        let layout = (Arc::new(Schema::new(fields)), keys, data);
        self.schema = Some(layout.clone());
        Ok(layout)
    }

    /// Writes one batch, split by partition.
    ///
    /// # Errors
    /// Returns a diagnostic when a file cannot be written.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (schema, keys, data) = self.layout(batch)?;
        let texts: Vec<StringArray> = keys
            .iter()
            .map(|k| {
                let column = cast(batch.column(*k), &DataType::Utf8)
                    .map_err(|e| sink_error(format!("partition value: {e}")))?;
                Ok(column
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .cloned()
                    .unwrap_or_else(|| StringArray::from(Vec::<Option<&str>>::new())))
            })
            .collect::<Result<_, Diagnostic>>()?;
        let mut groups: Vec<(String, Vec<u32>)> = Vec::new();
        let mut index: HashMap<String, usize> = HashMap::new();
        for row in 0..batch.num_rows() {
            let folder = texts
                .iter()
                .zip(&self.partition_by)
                .map(|(values, name)| {
                    let value = if values.is_null(row) {
                        NULL.to_owned()
                    } else {
                        escape(values.value(row))
                    };
                    format!("{}={value}", escape(name))
                })
                .collect::<Vec<_>>()
                .join("/");
            let slot = *index.entry(folder.clone()).or_insert_with(|| {
                groups.push((folder, Vec::new()));
                groups.len() - 1
            });
            groups[slot].1.push(u32::try_from(row).unwrap_or(u32::MAX));
        }
        for (folder, rows) in groups {
            let indices = UInt32Array::from(rows);
            let columns = data
                .iter()
                .map(|i| take(batch.column(*i), &indices, None))
                .collect::<Result<Vec<ArrayRef>, _>>()
                .map_err(sink_error)?;
            let part = RecordBatch::try_new(schema.clone(), columns).map_err(sink_error)?;
            let partition = self
                .partition_by
                .iter()
                .zip(&texts)
                .map(|(name, values)| {
                    let row = indices.value(0) as usize;
                    (
                        name.clone(),
                        (!values.is_null(row)).then(|| values.value(row).to_owned()),
                    )
                })
                .collect();
            self.append(&folder, &part, partition, &schema)?;
        }
        Ok(())
    }

    fn append(
        &mut self,
        folder: &str,
        part: &RecordBatch,
        partition: BTreeMap<String, Option<String>>,
        schema: &SchemaRef,
    ) -> Result<(), Diagnostic> {
        let mut offset = 0;
        while offset < part.num_rows() {
            if !self.open.contains_key(folder) {
                if self.open.len() >= self.max_open
                    && let Some(oldest) = self.recent.first().cloned()
                {
                    self.close(&oldest)?;
                }
                self.start(folder, partition.clone(), schema)?;
            }
            self.recent.retain(|f| f != folder);
            self.recent.push(folder.to_owned());
            let open = self
                .open
                .get_mut(folder)
                .ok_or_else(|| sink_error("no open file"))?;
            let room = self.max_rows - open.rows;
            let take = room.min(part.num_rows() - offset);
            open.writer
                .write(&part.slice(offset, take))
                .map_err(sink_error)?;
            open.rows += take;
            offset += take;
            let size = open.writer.bytes_written() + open.writer.in_progress_size();
            if open.rows >= self.max_rows || size >= self.max_bytes {
                self.close(folder)?;
            }
        }
        Ok(())
    }

    fn start(
        &mut self,
        folder: &str,
        partition: BTreeMap<String, Option<String>>,
        schema: &SchemaRef,
    ) -> Result<(), Diagnostic> {
        let name = format!("part-{}-{:05}.parquet", self.run_id, self.next_file);
        self.next_file += 1;
        let relative = if folder.is_empty() {
            name
        } else {
            format!("{folder}/{name}")
        };
        let staged = self.staging.join(&relative);
        if let Some(parent) = staged.parent() {
            std::fs::create_dir_all(parent).map_err(sink_error)?;
        }
        let file = std::fs::File::create(&staged).map_err(sink_error)?;
        let properties = parquet::file::properties::WriterProperties::builder()
            .set_compression(self.compression)
            .build();
        let writer = parquet::arrow::ArrowWriter::try_new(file, schema.clone(), Some(properties))
            .map_err(sink_error)?;
        self.open.insert(
            folder.to_owned(),
            Open {
                writer,
                relative,
                staged,
                partition,
                rows: 0,
            },
        );
        Ok(())
    }

    fn close(&mut self, folder: &str) -> Result<(), Diagnostic> {
        self.recent.retain(|f| f != folder);
        if let Some(open) = self.open.remove(folder) {
            open.writer.close().map_err(sink_error)?;
            let bytes = std::fs::metadata(&open.staged).map_err(sink_error)?.len();
            self.closed.push(Closed {
                relative: open.relative,
                staged: open.staged,
                partition: open.partition,
                rows: open.rows,
                bytes,
            });
        }
        Ok(())
    }

    /// Moves every file into place and writes the run's manifest.
    ///
    /// # Errors
    /// Returns a diagnostic when a file cannot be moved or the manifest
    /// written; the run then has no manifest and the next run removes it.
    pub fn commit(mut self) -> Result<SinkReport, Diagnostic> {
        let folders: Vec<String> = self.open.keys().cloned().collect();
        for folder in folders {
            self.close(&folder)?;
        }
        let rows: usize = self.closed.iter().map(|f| f.rows).sum();
        let mut report = SinkReport {
            rows_copied: rows as u64,
            rows_affected: rows as u64,
            mode: "append".into(),
            tls: None,
        };
        if self.closed.is_empty() {
            report.mode = "none".into();
            let _ = std::fs::remove_dir_all(&self.staging);
            return Ok(report);
        }
        self.closed.sort_by(|a, b| a.relative.cmp(&b.relative));
        for file in &self.closed {
            self.target
                .publish(&file.staged, &self.run_id, &file.relative)?;
            platform_core::crash_point("dataset_publish");
        }
        let schema = self.schema.as_ref().map(|(s, ..)| s.clone());
        let manifest = json!({
            "version": "1",
            "run_id": self.run_id,
            "committed_at_unix": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            "partition_by": self.partition_by,
            "columns": schema.map(|s| s.fields().iter().map(|f| json!({
                "name": f.name(),
                "type": f.data_type().to_string(),
            })).collect::<Vec<_>>()),
            "rows": rows,
            "files": self.closed.iter().map(|f| json!({
                "path": f.relative,
                "rows": f.rows,
                "bytes": f.bytes,
                "partition": f.partition,
            })).collect::<Vec<_>>(),
        });
        let text = serde_json::to_string_pretty(&manifest).map_err(sink_error)?;
        self.target.write_manifest(&self.run_id, &text)?;
        let _ = std::fs::remove_dir_all(&self.staging);
        self.target.remove_staging("");
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_batch::arrow::array::{Int64Array, StringArray};
    use data_batch::arrow::datatypes::Field;

    fn batch(regions: &[Option<&str>]) -> RecordBatch {
        let ids: Vec<i64> = (0..i64::try_from(regions.len()).unwrap()).collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("region", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(regions.to_vec())),
            ],
        )
        .unwrap()
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("cdp-dataset-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn files(root: &Path) -> Vec<String> {
        Target::Local(root.to_owned()).list("").unwrap()
    }

    #[test]
    fn escapes_like_hive() {
        assert_eq!(escape("2026-12-05 10:00:00"), "2026-12-05 10%3A00%3A00");
        assert_eq!(escape("a/b=c"), "a%2Fb%3Dc");
        assert_eq!(run_of("x=1/part-abc-12-00003.parquet"), Some("abc-12"));
    }

    #[test]
    fn partitions_roll_files_and_commit_with_a_manifest() {
        let root = scratch("commit");
        let config = json!({"path": root.display().to_string(), "partition_by": ["region"], "max_file_rows": 2});
        let mut sink = DatasetSink::new(&config, "r1").unwrap();
        sink.write(&batch(&[Some("N"), Some("S"), Some("N"), None, Some("N")]))
            .unwrap();
        // Nothing is visible outside `_staging` before the commit.
        assert!(files(&root).iter().all(|f| f.starts_with("_staging/r1/")));
        let report = sink.commit().unwrap();
        assert_eq!(report.rows_copied, 5);
        assert_eq!(
            files(&root),
            [
                "_manifests/r1.json",
                "region=N/part-r1-00000.parquet",
                "region=N/part-r1-00001.parquet",
                "region=S/part-r1-00002.parquet",
                "region=__HIVE_DEFAULT_PARTITION__/part-r1-00003.parquet",
            ]
        );
        let manifest: Value = serde_json::from_str(
            &std::fs::read_to_string(root.join("_manifests/r1.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["rows"], 5);
        assert_eq!(manifest["files"].as_array().unwrap().len(), 4);
        assert_eq!(
            manifest["columns"][0]["name"], "id",
            "partition columns live in the path"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_crashed_run_is_removed_by_the_next() {
        let root = scratch("crash");
        let config = json!({"path": root.display().to_string(), "partition_by": ["region"]});
        // A run that moved one file into place and died before its manifest.
        std::fs::create_dir_all(root.join("_staging/dead/region=S")).unwrap();
        std::fs::create_dir_all(root.join("region=N")).unwrap();
        std::fs::write(
            root.join("_staging/dead/region=S/part-dead-00001.parquet"),
            b"x",
        )
        .unwrap();
        std::fs::write(root.join("region=N/part-dead-00000.parquet"), b"x").unwrap();
        std::fs::write(root.join("region=N/part-old-00000.parquet"), b"x").unwrap();
        let mut sink = DatasetSink::new(&config, "r2").unwrap();
        assert_eq!(sink.recovered, 2);
        sink.write(&batch(&[Some("N")])).unwrap();
        sink.commit().unwrap();
        assert_eq!(
            files(&root),
            [
                "_manifests/r2.json",
                "region=N/part-old-00000.parquet",
                "region=N/part-r2-00000.parquet",
            ]
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn misconfigurations_are_named() {
        let root = scratch("bad");
        let path = root.display().to_string();
        assert!(
            DatasetSink::new(
                &json!({"path": format!("{path}/x.parquet"), "max_file_rows": 5}),
                "r"
            )
            .is_err()
        );
        assert!(DatasetSink::new(&json!({"path": path, "max_file_rows": 0}), "r").is_err());
        let mut sink =
            DatasetSink::new(&json!({"path": path, "partition_by": ["nope"]}), "r").unwrap();
        assert!(
            sink.write(&batch(&[Some("N")]))
                .unwrap_err()
                .message
                .contains("nope")
        );
        let _ = std::fs::remove_dir_all(root);
    }
}
