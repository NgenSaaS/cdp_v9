use connectors::files::{CsvBatchReader, JsonBatchReader, ReadStats};
use data_batch::arrow::record_batch::RecordBatch;
use pipeline_model::Pipeline;
pub use pipeline_model::overlay::Overlay;
pub use pipeline_model::params::RunParameters;

/// Reads an environment overlay file (E9-6).
///
/// # Errors
/// Returns `PLAT-ENV-001` when the file cannot be read or is not an overlay.
pub fn load_overlay(path: &Path) -> Result<Overlay, Diagnostic> {
    let text = std::fs::read_to_string(path).map_err(|e| {
        Diagnostic::invalid("overlay", format!("cannot read {}: {e}", path.display()))
            .with_code(pipeline_model::overlay::INVALID)
    })?;
    Overlay::parse_yaml(&text)
}
use platform_core::Diagnostic;
use serde_json::Value;
use std::path::Path;
/// Parses (migrating older versions) and validates a pipeline. Warnings, such
/// as migration notes, are returned alongside a valid pipeline.
pub fn validate_yaml_with_warnings(
    input: &str,
) -> Result<(Pipeline, Vec<Diagnostic>), Vec<Diagnostic>> {
    validate_yaml_with_params(input, &RunParameters::default())
}

/// [`validate_yaml_with_warnings`], rendering `${...}` placeholders with the
/// run's parameters (E2-6).
pub fn validate_yaml_with_params(
    input: &str,
    parameters: &RunParameters,
) -> Result<(Pipeline, Vec<Diagnostic>), Vec<Diagnostic>> {
    let (p, mut notes) = Pipeline::load_yaml_with(input, parameters)?;
    notes.extend(pipeline_model::validation::validate_pipeline_with(
        &p,
        pipeline_model::validation::ValidationOptions::from_env(),
    ));
    if notes.iter().any(Diagnostic::is_error) {
        Err(notes)
    } else {
        Ok((p, notes))
    }
}

pub fn validate_yaml(input: &str) -> Result<Pipeline, Vec<Diagnostic>> {
    validate_yaml_with_warnings(input).map(|(pipeline, _)| pipeline)
}

/// Migrates a document of any supported version to `platform/v2` YAML.
pub fn migrate_yaml(input: &str) -> Result<(String, Vec<Diagnostic>), Vec<Diagnostic>> {
    let (pipeline, notes) = Pipeline::load_yaml(input)?;
    let yaml = pipeline.to_yaml().map_err(|d| vec![d])?;
    Ok((yaml, notes))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunReport {
    pub rows_read: usize,
    pub rows_written: usize,
    /// In-memory size of the batches written.
    pub bytes_written: u64,
    /// Rows inserted or updated in the target (repeated keys count once;
    /// unchanged rows are not counted).
    pub rows_affected: usize,
    /// The committed incremental cursor, if any.
    pub checkpoint: Option<String>,
    pub run_id: String,
    /// Rows removed by quality rules.
    pub quarantined: u64,
    /// The first rows removed by rules that use the default quarantine, with the rules they
    /// broke, for the database's failed-records store (E22-4); the files have them all.
    pub quarantined_rows: Vec<(Vec<String>, serde_json::Map<String, serde_json::Value>)>,
    /// The run's evidence bundle directory.
    pub evidence: Option<std::path::PathBuf>,
    pub ir_nodes: usize,
    /// The datasets read and written, for the catalog (E7-4, E7-5).
    pub lineage: Option<control::catalog::RunLineage>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DryRunReport {
    pub rows_read: usize,
    pub rows_after_transform: usize,
    pub ir_nodes: usize,
}

/// A validated pipeline with its canonical IR and the physical plan the
/// planner chose for it.
pub struct Planned {
    pub pipeline: Pipeline,
    pub ir: transformation::ir::CanonicalIr,
    pub plan: planner::PhysicalPlan,
}

/// Validates, compiles to the canonical IR and plans a pipeline (E3-1).
/// The returned plan is the only thing executors run.
pub fn plan_yaml(input: &str) -> Result<Planned, Vec<Diagnostic>> {
    plan_yaml_with(input, &RunParameters::default())
}

/// [`plan_yaml`] with run parameters.
pub fn plan_yaml_with(input: &str, parameters: &RunParameters) -> Result<Planned, Vec<Diagnostic>> {
    let pipeline = validate_yaml_with_params(input, parameters)?.0;
    let ir = transformation::ir::compile_pipeline(&pipeline)
        .map_err(|error| vec![Diagnostic::invalid("pipeline", error).with_code("PLAT-PLAN-001")])?;
    let registry = connectors::builtin_registry().map_err(|error| vec![error])?;
    let descriptor = |endpoint: &pipeline_model::Endpoint, path: &str| {
        registry.descriptor(&endpoint.connector).ok_or_else(|| {
            vec![
                Diagnostic::invalid(path, format!("unknown connector '{}'", endpoint.connector))
                    .with_code("PLAT-PLAN-003"),
            ]
        })
    };
    let source = descriptor(&pipeline.spec.source, "spec.source.connector")?;
    let sink = descriptor(&pipeline.spec.sink, "spec.sink.connector")?;
    let mut plan = planner::plan_pipeline(&planner::PlanRequest {
        ir: &ir,
        source: &source,
        sink: &sink,
        profile: pipeline.spec.profile,
        execution: planner::effective_execution(pipeline.spec.lifecycle, pipeline.spec.execution),
        override_executor: None,
        statistics: planner::PlanStatistics {
            // Parallel reads are opt-in: one partition unless the source asks for more.
            available_partitions: Some(requested_partitions(&pipeline).unwrap_or(1)),
            ..planner::PlanStatistics::default()
        },
        policy: policy_for(pipeline.spec.profile),
    })
    .map_err(|error| vec![error])?;
    plan.workload = planner::workload::classify(&planner::workload::WorkloadInput {
        lifecycle: pipeline.spec.lifecycle,
        execution: plan.execution,
        source: &source,
        source_config: &pipeline.spec.source.config,
        sink_config: &pipeline.spec.sink.config,
        operators: &plan.operators,
    });
    let opted_out = pipeline.spec.source.config.get("pushdown") == Some(&Value::Bool(false));
    if PUSHDOWN_SOURCES.contains(&pipeline.spec.source.connector.as_str()) && !opted_out {
        plan.pushdown = planner::pushdown::analyze(&plan.operators);
    }
    // True only when this plan offers the source something to push down.
    plan.pushed_down = !plan.pushdown.is_empty();
    Ok(Planned { pipeline, ir, plan })
}

pub mod agent;
pub mod api;
pub mod appearance;
pub mod audience_delivery;
pub mod audit_archive;
pub mod auth;
pub mod bundle;
pub mod continuous;
pub mod control_plane;
pub mod drift;
pub mod event_streams;
pub mod evidence;
pub mod exit;
pub mod explain;
pub mod kettle;
pub mod lineage;
pub mod login;
pub mod mapping;
pub mod metrics;
pub mod migration;
pub mod net;
pub mod notify;
pub mod openlineage;
pub mod product;
pub mod refs;
pub mod remote;
pub mod report;
mod run;
pub mod sealed;
pub mod sealer;
pub mod secret_scope;
pub mod sources;
pub mod stop;
pub mod streaming;
pub mod talend;
pub mod telemetry;
pub mod templates;
pub mod views;

/// Sources that evaluate pushed filters and read pushed columns (E3-4).
const PUSHDOWN_SOURCES: [&str; 1] = ["postgresql"];

/// Hands the plan's pushdown to the source config: the filters it may
/// apply, and the columns to read when the pipeline does not list them. The
/// cursor and partition columns are always read.
pub(crate) fn apply_pushdown(planned: &mut Planned) {
    let pushdown = planned.plan.pushdown.clone();
    if pushdown.is_empty() {
        return;
    }
    let config = &mut planned.pipeline.spec.source.config;
    let Some(object) = config.as_object_mut() else {
        return;
    };
    if let Some(columns) = &pushdown.columns
        && !object.contains_key("columns")
        && !object.contains_key("query")
    {
        let mut wanted: std::collections::BTreeSet<String> = columns.iter().cloned().collect();
        for path in [["incremental", "column"], ["partition", "column"]] {
            if let Some(name) = object
                .get(path[0])
                .and_then(|v| v.get(path[1]))
                .and_then(Value::as_str)
            {
                wanted.insert(name.to_owned());
            }
        }
        if !wanted.is_empty() {
            object.insert("columns".into(), serde_json::json!(wanted));
        }
    }
    if !pushdown.filters.is_empty() {
        object.insert(
            "pushdown".into(),
            serde_json::json!({ "filters": pushdown.filters }),
        );
    }
}

/// Partitions the source asks for (`partition.partitions`), if any.
fn requested_partitions(pipeline: &Pipeline) -> Option<u32> {
    pipeline
        .spec
        .source
        .config
        .get("partition")
        .and_then(|p| p.get("partitions"))
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
        .filter(|n| *n > 0)
}

/// The plan policy each profile runs under.
#[must_use]
pub fn policy_for(profile: pipeline_model::Profile) -> planner::PlanPolicy {
    use pipeline_model::Profile;
    planner::PlanPolicy {
        max_partitions: match profile {
            Profile::Lean => 4,
            Profile::Standard => 8,
            Profile::Analytical | Profile::Enterprise => 32,
        },
        // Lean stays on the native engine; the other profiles may use DataFusion.
        allowed_executors: match profile {
            Profile::Lean => vec![planner::ExecutorKind::NativeRust],
            _ => vec![
                planner::ExecutorKind::NativeRust,
                planner::ExecutorKind::DataFusion,
            ],
        },
        ..planner::PlanPolicy::default()
    }
}

/// Compiles and plans without contacting source or sink connectors, and
/// returns the explain document as JSON: pipeline, plan hash, IR and plan.
pub fn explain_yaml(input: &str) -> Result<String, Vec<Diagnostic>> {
    explain_yaml_with(input, &RunParameters::default())
}

/// [`explain_yaml`] with run parameters.
pub fn explain_yaml_with(
    input: &str,
    parameters: &RunParameters,
) -> Result<String, Vec<Diagnostic>> {
    let planned = plan_yaml_with(input, parameters)?;
    serde_json::to_string_pretty(&explain::explain_json(&planned))
        .map(|text| platform_core::redact(&text))
        .map_err(|error| vec![Diagnostic::invalid("explain", error.to_string())])
}

/// Like [`explain_yaml`], as readable text.
pub fn explain_text_yaml(input: &str) -> Result<String, Vec<Diagnostic>> {
    explain_text_yaml_with(input, &RunParameters::default())
}

/// [`explain_text_yaml`] with run parameters.
pub fn explain_text_yaml_with(
    input: &str,
    parameters: &RunParameters,
) -> Result<String, Vec<Diagnostic>> {
    plan_yaml_with(input, parameters)
        .map(|planned| platform_core::redact(&explain::explain_text(&planned)))
}

/// SHA-256 of a pipeline document as registered. It matches the registry's
/// hash, so a run's evidence names the exact version it executed.
#[must_use]
pub fn document_hash(input: &str) -> String {
    control::registry::document_hash(input)
}

/// Checks values given for a run (a trigger) against the document's
/// declared parameters, without running anything.
pub fn check_parameters(
    input: &str,
    values: &std::collections::BTreeMap<String, String>,
) -> Result<(), Vec<Diagnostic>> {
    let parameters = RunParameters {
        values: values.clone(),
        ..RunParameters::default()
    };
    // The worker's overlay can supply defaults this process does not see.
    let overlay_elsewhere = std::env::var_os("CDP_OVERLAY").is_some();
    validate_yaml_with_params(input, &parameters)
        .map(|_| ())
        .or_else(|diagnostics| {
            let only_missing = diagnostics
                .iter()
                .all(|d| d.code == pipeline_model::params::MISSING);
            if overlay_elsewhere && only_missing {
                Ok(())
            } else {
                Err(diagnostics)
            }
        })
}

/// Reads and transforms input according to the plan, without a sink effect.
/// Batches are counted and dropped, so memory stays bounded by the batch size.
pub fn dry_run_yaml(input: &str) -> Result<DryRunReport, Vec<Diagnostic>> {
    dry_run_yaml_with(input, &RunOptions::default())
}

/// Like [`dry_run_yaml`], resuming from the checkpoint in `options.state`
/// (read only: no lease is taken and nothing is committed).
pub fn dry_run_yaml_with(
    input: &str,
    options: &RunOptions,
) -> Result<DryRunReport, Vec<Diagnostic>> {
    let mut planned = plan_yaml_with(input, &options.parameters)?;
    apply_pushdown(&mut planned);
    let mut store = options.state.open().map_err(|error| vec![error])?;
    let previous = store
        .load(planned.pipeline.metadata.name.as_str())
        .map_err(|error| vec![error])?;
    resume(&mut planned.pipeline, previous.as_ref());
    let mut progress = run::Progress::default();
    run::execute(&planned, &mut progress, |_| Ok(()), &mut |_, _| Ok(()))
        .map_err(|error| vec![error])?;
    Ok(DryRunReport {
        rows_read: count(progress.stats.records_read),
        rows_after_transform: progress.rows_out,
        ir_nodes: planned.ir.nodes.len(),
    })
}

/// Where pipeline state (leases and checkpoints) is kept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StateLocation {
    /// A directory on this machine (Lean, single node).
    Directory(std::path::PathBuf),
    /// A `PostgreSQL` database shared by every runner (`cdp_state` schema).
    Postgres(String),
}

impl StateLocation {
    /// `CDP_STATE_URL` (a `PostgreSQL` URL) if set, else `CDP_STATE_DIR`, else `.cdp-state`.
    #[must_use]
    pub fn from_env() -> Self {
        match std::env::var("CDP_STATE_URL") {
            Ok(url) if !url.is_empty() => Self::Postgres(url),
            _ => Self::Directory(
                std::env::var("CDP_STATE_DIR").map_or_else(|_| ".cdp-state".into(), Into::into),
            ),
        }
    }

    /// Opens the store.
    ///
    /// # Errors
    /// Returns a diagnostic when the store cannot be opened.
    pub fn open(&self) -> Result<Box<dyn state::store::DurableStore>, Diagnostic> {
        Ok(match self {
            Self::Directory(path) => Box::new(state::store::FileStore::open(path)?),
            Self::Postgres(url) => {
                let (client, _) = connectors::pg::connect(url, &Value::Null)?;
                Box::new(state::store::PostgresStore::new(client)?)
            }
        })
    }
}

/// Receives a run's log lines as they happen: `(level, message)`. Messages
/// carry no secrets (they are built from names, counts and redacted
/// diagnostics).
#[derive(Clone)]
pub struct RunLog(pub std::sync::Arc<LogFn>);

/// `(level, message)`.
pub type LogFn = dyn Fn(&str, &str) + Send + Sync;

impl std::fmt::Debug for RunLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RunLog")
    }
}

/// How a run is carried out.
#[derive(Clone, Debug)]
pub struct RunOptions {
    pub state: StateLocation,
    /// Root of the evidence bundles: `CDP_EVIDENCE_DIR`, else `.cdp-evidence`.
    pub evidence_dir: std::path::PathBuf,
    /// Test hook: stop as if the process died right after the sink committed
    /// and before the checkpoint was saved.
    #[doc(hidden)]
    pub fail_after_sink: bool,
    /// Reload a range of an incremental source without touching its live
    /// cursor (E6-5).
    pub backfill: Option<Backfill>,
    /// The control-plane job this run belongs to, for correlation.
    pub job_id: Option<i64>,
    /// Values for the document's `${...}` placeholders, and their as-of time.
    pub parameters: RunParameters,
    /// Where the run writes its log lines (the worker keeps them with the job).
    pub log: Option<RunLog>,
    /// The customer's workspace, for a run the control plane owns (E36-2). Its checkpoint and lease
    /// are then kept under `<workspace>@<name>`, so two customers' pipelines of the same name never
    /// share state. `None` (the CLI `run` command) keeps the plain name.
    pub workspace: Option<String>,
    /// Asks the run to stop at its next batch, before its sink commits (E37-1).
    pub stop: Option<stop::StopSignal>,
}

/// A backfill range over the incremental cursor: `from` inclusive, `to`
/// exclusive (open-ended when absent).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Backfill {
    pub from: String,
    pub to: Option<String>,
}

/// Job parameter keys that carry a backfill range. The `@` keeps them apart
/// from pipeline parameters, whose names cannot contain it.
pub const BACKFILL_FROM: &str = "@backfill.from";
/// See [`BACKFILL_FROM`].
pub const BACKFILL_TO: &str = "@backfill.to";

impl Backfill {
    /// Moves a backfill range out of a job's parameter values.
    pub fn take_from(values: &mut std::collections::BTreeMap<String, String>) -> Option<Self> {
        let to = values.remove(BACKFILL_TO);
        values.remove(BACKFILL_FROM).map(|from| Self { from, to })
    }

    /// Stores the range in a job's parameter values.
    pub fn put_into(&self, values: &mut std::collections::BTreeMap<String, String>) {
        values.insert(BACKFILL_FROM.into(), self.from.clone());
        if let Some(to) = &self.to {
            values.insert(BACKFILL_TO.into(), to.clone());
        }
    }

    /// Points the source at the range instead of the live cursor.
    ///
    /// # Errors
    /// Returns a diagnostic when the source is not incremental, or when the
    /// sink would lose or duplicate rows already loaded.
    pub fn apply(&self, pipeline: &mut Pipeline) -> Result<(), Diagnostic> {
        let sink = &pipeline.spec.sink;
        let mode = sink.config.get("mode").and_then(Value::as_str);
        if mode == Some("replace") {
            return Err(Diagnostic::invalid(
                "spec.sink.config.mode",
                "a backfill into a replace sink would empty the table; use keys (upsert)",
            )
            .with_code("PLAT-BKF-002"));
        }
        let database =
            ["postgresql", "mysql", "sqlserver", "odbc"].contains(&sink.connector.as_str());
        if database && sink.config.get("keys").is_none() {
            return Err(Diagnostic::invalid(
                "spec.sink.config.keys",
                "a backfill appends rows that may already be loaded; give the sink keys so it upserts",
            )
            .with_code("PLAT-BKF-002"));
        }
        let incremental = pipeline
            .spec
            .source
            .config
            .get_mut("incremental")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                Diagnostic::invalid(
                    "spec.source.config.incremental",
                    "a backfill needs an incremental source: its range is over the cursor column",
                )
                .with_code("PLAT-BKF-001")
            })?;
        incremental.remove("after");
        incremental.remove("lookback");
        incremental.insert("from".into(), Value::String(self.from.clone()));
        match &self.to {
            Some(to) => incremental.insert("to".into(), Value::String(to.clone())),
            None => incremental.remove("to"),
        };
        Ok(())
    }
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            state: StateLocation::from_env(),
            evidence_dir: std::env::var("CDP_EVIDENCE_DIR")
                .map_or_else(|_| ".cdp-evidence".into(), Into::into),
            fail_after_sink: false,
            backfill: None,
            job_id: None,
            parameters: RunParameters::default(),
            log: None,
            workspace: None,
            stop: None,
        }
    }
}

/// An incremental source without an explicit `after` resumes from the
/// committed cursor.
pub(crate) fn resume(pipeline: &mut Pipeline, previous: Option<&state::store::StoredCheckpoint>) {
    let position = previous.and_then(|c| c.position.clone());
    if [
        "postgresql_cdc",
        "mysql_cdc",
        "sqlserver_cdc",
        "nats",
        "kafka",
    ]
    .contains(&pipeline.spec.source.connector.as_str())
        && let (Some(position), Some(config)) =
            (&position, pipeline.spec.source.config.as_object_mut())
    {
        // The checkpoint is the truth: the reader moves the slot, or the
        // consumer, up to it.
        config.insert("checkpoint".into(), Value::String(position.clone()));
    }
    if let (Some(position), Some(incremental)) = (
        position,
        pipeline
            .spec
            .source
            .config
            .get_mut("incremental")
            .and_then(Value::as_object_mut),
    ) && incremental.get("after").is_none_or(Value::is_null)
    {
        incremental.insert("after".into(), Value::String(position));
    }
}

pub(crate) fn run_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("{nanos:x}-{:x}", std::process::id())
}

pub(crate) fn now_rfc3339() -> String {
    let seconds = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let seconds = i64::try_from(seconds).unwrap_or(0);
    data_batch::arrow::temporal_conversions::timestamp_s_to_datetime(seconds)
        .map_or_else(String::new, |t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

/// Executes a planned pipeline into `PostgreSQL` (E1-5, E6).
pub fn run_yaml(input: &str) -> Result<RunReport, Vec<Diagnostic>> {
    run_yaml_with(input, &RunOptions::default())
}

pub use run::run_yaml_with;

pub(crate) fn count(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// One file of a feed.
enum FileReader {
    Csv(CsvBatchReader),
    Json(JsonBatchReader),
    Excel(connectors::formats::ExcelReader),
    Parquet(connectors::formats::ParquetReader),
    FixedWidth(connectors::formats::FixedWidthReader),
}

impl FileReader {
    fn open(connector: &str, path: &Path, config: &Value) -> Result<Self, Diagnostic> {
        match connector {
            "csv" => CsvBatchReader::open(path, config).map(Self::Csv),
            "json" => JsonBatchReader::open(path, config).map(Self::Json),
            "excel" => connectors::formats::ExcelReader::open(path, config).map(Self::Excel),
            "parquet" => connectors::formats::ParquetReader::open(path, config).map(Self::Parquet),
            "fixed_width" => {
                connectors::formats::FixedWidthReader::open(path, config).map(Self::FixedWidth)
            }
            other => Err(Diagnostic::invalid(
                "spec.source.connector",
                format!("unsupported source {other}"),
            )),
        }
    }

    fn stats(&self) -> ReadStats {
        match self {
            Self::Csv(r) => r.stats(),
            Self::Json(r) => r.stats(),
            Self::Excel(r) => r.stats(),
            Self::Parquet(r) => r.stats(),
            Self::FixedWidth(r) => r.stats(),
        }
    }

    fn next_batch(&mut self) -> Option<Result<RecordBatch, Diagnostic>> {
        match self {
            Self::Csv(r) => r.next(),
            Self::Json(r) => r.next(),
            Self::Excel(r) => r.next(),
            Self::Parquet(r) => r.next(),
            Self::FixedWidth(r) => r.next(),
        }
    }
}

/// The files matching a source `path` (wildcards allowed), read one after
/// another. The first file fixes the columns; later files are aligned to them.
pub struct FileFeed {
    connector: String,
    config: Value,
    files: Vec<std::path::PathBuf>,
    next_file: usize,
    current: Option<FileReader>,
    schema: Option<data_batch::arrow::datatypes::SchemaRef>,
    finished: ReadStats,
}

impl FileFeed {
    fn open(connector: &str, path: &str, config: &Value) -> Result<Self, Diagnostic> {
        Ok(Self::from_files(
            connector,
            connectors::formats::expand(path)?,
            config,
        ))
    }

    /// A feed over files already on local disk (SFTP downloads).
    fn from_files(connector: &str, files: Vec<std::path::PathBuf>, config: &Value) -> Self {
        Self {
            connector: connector.to_owned(),
            config: config.clone(),
            files,
            next_file: 0,
            current: None,
            schema: None,
            finished: ReadStats::default(),
        }
    }

    /// Every file of the feed.
    #[must_use]
    pub fn files(&self) -> &[std::path::PathBuf] {
        &self.files
    }

    fn stats(&self) -> ReadStats {
        let current = self
            .current
            .as_ref()
            .map(FileReader::stats)
            .unwrap_or_default();
        ReadStats {
            records_read: self.finished.records_read + current.records_read,
            records_skipped: self.finished.records_skipped + current.records_skipped,
            records_quarantined: self.finished.records_quarantined + current.records_quarantined,
        }
    }
}

impl Iterator for FileFeed {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.current.is_none() {
                let path = self.files.get(self.next_file)?.clone();
                self.next_file += 1;
                match FileReader::open(&self.connector, &path, &self.config) {
                    Ok(reader) => self.current = Some(reader),
                    Err(error) => return Some(Err(error)),
                }
            }
            let reader = self.current.as_mut()?;
            match reader.next_batch() {
                Some(Ok(batch)) => {
                    let Some(schema) = &self.schema else {
                        self.schema = Some(batch.schema());
                        return Some(Ok(batch));
                    };
                    let file = self.files[self.next_file - 1].display().to_string();
                    return Some(connectors::files::align(&batch, schema).map_err(|mut d| {
                        d.message = format!("{file}: {}", d.message);
                        d
                    }));
                }
                Some(Err(error)) => return Some(Err(error)),
                None => {
                    let done = reader.stats();
                    self.finished.records_read += done.records_read;
                    self.finished.records_skipped += done.records_skipped;
                    self.finished.records_quarantined += done.records_quarantined;
                    self.current = None;
                }
            }
        }
    }
}

/// Remote files read through SFTP: a feed over their staged copies.
pub struct SftpFeed {
    feed: FileFeed,
    fetched: SftpFiles,
}

/// What an SFTP run read, for archiving after the commit.
#[derive(Clone)]
pub struct SftpFiles {
    url: String,
    config: Value,
    files: Vec<(connectors::sftp_io::RemoteFile, std::path::PathBuf)>,
}

impl SftpFiles {
    /// Moves the remote files aside once the run has committed.
    ///
    /// # Errors
    /// Returns a diagnostic naming the file that could not be moved.
    pub fn archive(&self, directory: &str, run_id: &str) -> Result<Vec<String>, Diagnostic> {
        connectors::sftp_io::archive(&self.url, &self.config, &self.files, directory, run_id)
    }
}

impl SftpFeed {
    fn open(source: &pipeline_model::Endpoint) -> Result<Self, Diagnostic> {
        let url = config_string(source, "url")?;
        // Key material may be a secret reference: resolve it for the session.
        let mut config = source.config.clone();
        for key in ["private_key", "passphrase"] {
            if source.config.get(key).is_some() {
                let value = config_string(source, key)?;
                if let Some(object) = config.as_object_mut() {
                    object.insert(key.into(), Value::String(value));
                }
            }
        }
        let format = config
            .get("format")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Diagnostic::invalid(
                    "spec.source.config.format",
                    "name the file format: csv, json, excel, parquet or fixed_width",
                )
            })?
            .to_owned();
        let fetched = connectors::sftp_io::fetch(&url, &config)?.files;
        let local = fetched.iter().map(|(_, path)| path.clone()).collect();
        Ok(Self {
            feed: FileFeed::from_files(&format, local, &config),
            fetched: SftpFiles {
                url,
                config,
                files: fetched,
            },
        })
    }
}

/// A REST API source: the records of every page, staged on local disk.
pub struct ApiFeed {
    feed: FileFeed,
    staged: connectors::api_io::Staged,
}

impl Drop for ApiFeed {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.staged.path);
    }
}

/// Resolves every `secret://` reference anywhere inside an endpoint's config.
fn resolve_nested(
    endpoint: &pipeline_model::Endpoint,
    value: &Value,
    path: &str,
) -> Result<Value, Diagnostic> {
    Ok(match value {
        Value::String(text) if text.starts_with("secret://") => {
            let mut single = endpoint.clone();
            single.config = serde_json::json!({ "value": text });
            Value::String(config_string(&single, "value").map_err(|mut d| {
                d.path = Some(format!("spec.source.config.{path}"));
                d
            })?)
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| {
                    let here = if path.is_empty() {
                        k.clone()
                    } else {
                        format!("{path}.{k}")
                    };
                    resolve_nested(endpoint, v, &here).map(|v| (k.clone(), v))
                })
                .collect::<Result<_, _>>()?,
        ),
        other => other.clone(),
    })
}

/// Resolves the `secret://` references in a Kafka endpoint's `sasl` settings
/// (the user name and password), leaving the rest of `config` alone.
#[cfg(feature = "kafka")]
pub(crate) fn resolve_kafka_secrets(
    endpoint: &pipeline_model::Endpoint,
    config: &mut Value,
) -> Result<(), Diagnostic> {
    if let Some(sasl) = config.get("sasl").filter(|s| s.is_object()).cloned() {
        config["sasl"] = resolve_nested(endpoint, &sasl, "sasl")?;
    }
    Ok(())
}

impl ApiFeed {
    fn open(source: &pipeline_model::Endpoint) -> Result<Self, Diagnostic> {
        let config = resolve_nested(source, &source.config, "")?;
        let staged = connectors::api_io::fetch(&config)?;
        Ok(Self {
            feed: FileFeed::from_files("json", vec![staged.path.clone()], &config),
            staged,
        })
    }
}

/// An endpoint's config with the `secret://` references inside
/// `config.storage` (object storage credentials) resolved.
#[cfg(feature = "object-store")]
pub(crate) fn with_storage_secrets(
    endpoint: &pipeline_model::Endpoint,
) -> Result<Value, Diagnostic> {
    let mut config = endpoint.config.clone();
    let Some(storage) = endpoint.config.get("storage").and_then(Value::as_object) else {
        return Ok(config);
    };
    let mut inner = endpoint.clone();
    inner.config = Value::Object(storage.clone());
    let mut resolved = serde_json::Map::new();
    for (key, value) in storage {
        let value = match value.as_str() {
            Some(text) if text.starts_with("secret://") => {
                Value::String(config_string(&inner, key).map_err(|mut d| {
                    d.path = Some(format!("config.storage.{key}"));
                    d
                })?)
            }
            _ => value.clone(),
        };
        resolved.insert(key.clone(), value);
    }
    if let Some(object) = config.as_object_mut() {
        object.insert("storage".into(), Value::Object(resolved));
    }
    Ok(config)
}

/// A Delta Lake table as a source (E19-1): the log names the files, the Parquet reader reads
/// them. A table in object storage has its data files downloaded for the run.
/// Runs a Snowflake, Databricks or `BigQuery` query as the source (E38-3).
fn open_warehouse(source: &pipeline_model::Endpoint) -> Result<SourceReader, Diagnostic> {
    let config = resolved(source, &["url", "token"])?;
    let kind = connectors::warehouse_io::Kind::of(&source.connector)
        .ok_or_else(|| Diagnostic::invalid("spec.source.connector", "not a warehouse"))?;
    connectors::warehouse_io::WarehouseReader::open(kind, &config)
        .map(|reader| SourceReader::Warehouse(Box::new(reader)))
}

/// The endpoint's config with the named secret references read.
pub(crate) fn resolved(
    endpoint: &pipeline_model::Endpoint,
    keys: &[&str],
) -> Result<Value, Diagnostic> {
    let mut config = endpoint.config.clone();
    for key in keys {
        if endpoint.config.get(*key).is_some() {
            let value = config_string(endpoint, key)?;
            if let Some(object) = config.as_object_mut() {
                object.insert((*key).into(), Value::String(value));
            }
        }
    }
    Ok(config)
}

/// Opens a change-data-capture source: `PostgreSQL` (E11-2), `MySQL` or SQL Server (E38-2).
fn open_change_log(source: &pipeline_model::Endpoint) -> Result<SourceReader, Diagnostic> {
    let url = config_string(source, "url")?;
    let config = &source.config;
    match source.connector.as_str() {
        "mysql_cdc" => connectors::mysql_cdc::MySqlCdcReader::open(&url, config)
            .map(|reader| SourceReader::MySqlCdc(Box::new(reader))),
        "sqlserver_cdc" => connectors::sqlserver_cdc::SqlServerCdcReader::open(&url, config)
            .map(|reader| SourceReader::SqlServerCdc(Box::new(reader))),
        _ => connectors::pg::cdc::CdcReader::open(&url, config)
            .map(|reader| SourceReader::Cdc(Box::new(reader))),
    }
}

/// Reads an Iceberg table, at a snapshot or a time when asked (E38-1).
#[cfg(feature = "iceberg")]
fn open_iceberg(
    source: &pipeline_model::Endpoint,
    config: &Value,
) -> Result<SourceReader, Diagnostic> {
    let mut resolved = config.clone();
    for key in ["url", "token"] {
        if config.get(key).is_some() {
            let value = config_string(source, key)?;
            if let Some(object) = resolved.as_object_mut() {
                object.insert(key.into(), Value::String(value));
            }
        }
    }
    connectors::iceberg_io::read(&resolved).map(|reader| SourceReader::Iceberg(Box::new(reader)))
}

#[cfg(not(feature = "iceberg"))]
fn open_iceberg(
    _source: &pipeline_model::Endpoint,
    _config: &Value,
) -> Result<SourceReader, Diagnostic> {
    Err(
        Diagnostic::invalid("spec.source.connector", "this build has no Iceberg support")
            .with_code("PLAT-ICE-005")
            .with_remediation("build pipeline-cli with --features iceberg"),
    )
}

fn open_delta(
    source: &pipeline_model::Endpoint,
    config: &Value,
) -> Result<SourceReader, Diagnostic> {
    let path = config_string(source, "path")?;
    if connectors::formats::is_object_url(&path) {
        #[cfg(feature = "object-store")]
        {
            let config = with_storage_secrets(source)?;
            let snapshot = connectors::delta::snapshot(&path, &config)?;
            let urls = connectors::delta::data_files(&path, &snapshot);
            let fetched = connectors::object_io::fetch_urls(&urls, &config)?;
            return Ok(SourceReader::Objects(Box::new(ObjectFeed {
                feed: FileFeed::from_files("parquet", fetched.files.clone(), &config),
                fetched,
                config,
            })));
        }
        #[cfg(not(feature = "object-store"))]
        return Err(object_store_missing("spec.source.config.path"));
    }
    let snapshot = connectors::delta::snapshot(&path, config)?;
    let files = connectors::delta::data_files(&path, &snapshot)
        .into_iter()
        .map(std::path::PathBuf::from)
        .collect();
    Ok(SourceReader::Files(Box::new(FileFeed::from_files(
        "parquet", files, config,
    ))))
}

/// The diagnostic for an object-storage path in a build without it.
#[cfg(not(feature = "object-store"))]
pub(crate) fn object_store_missing(path: &str) -> Diagnostic {
    Diagnostic::invalid(
        path,
        "object storage needs a build with --features object-store (the container image has it)",
    )
    .with_code("PLAT-OBJ-005")
}

/// Objects read from object storage: a feed over their staged copies.
#[cfg(feature = "object-store")]
pub struct ObjectFeed {
    feed: FileFeed,
    fetched: connectors::object_io::Fetched,
    config: Value,
}

/// What an object-storage run read, for archiving after the commit.
#[derive(Clone)]
pub struct ObjectFiles {
    urls: Vec<String>,
    config: Value,
}

impl ObjectFiles {
    /// Moves the objects aside once the run has committed.
    ///
    /// # Errors
    /// Returns a diagnostic naming the object that could not be moved.
    pub fn archive(&self, directory: &str, run_id: &str) -> Result<Vec<String>, Diagnostic> {
        #[cfg(feature = "object-store")]
        {
            connectors::object_io::archive(&self.urls, &self.config, directory, run_id)
        }
        #[cfg(not(feature = "object-store"))]
        {
            let _ = (directory, run_id, &self.config, &self.urls);
            Err(object_store_missing("spec.source.config.archive"))
        }
    }
}

/// A source connector producing Arrow batches.
pub enum SourceReader {
    Files(Box<FileFeed>),
    #[cfg(feature = "object-store")]
    Objects(Box<ObjectFeed>),
    Sftp(Box<SftpFeed>),
    Api(Box<ApiFeed>),
    MySql(Box<connectors::mysql_io::MySqlReader>),
    SqlServer(Box<connectors::sqlserver_io::SqlServerReader>),
    #[cfg(feature = "odbc")]
    Odbc(Box<connectors::odbc_io::OdbcSource>),
    /// An Iceberg table scan, read back from its local Parquet spool (E38-1).
    #[cfg(feature = "iceberg")]
    Iceberg(Box<connectors::formats::ParquetReader>),
    Postgres(Box<connectors::pg::PostgresReader>),
    Cdc(Box<connectors::pg::cdc::CdcReader>),
    MySqlCdc(Box<connectors::mysql_cdc::MySqlCdcReader>),
    Warehouse(Box<connectors::warehouse_io::WarehouseReader>),
    SqlServerCdc(Box<connectors::sqlserver_cdc::SqlServerCdcReader>),
    #[cfg(feature = "nats")]
    Nats(Box<connectors::nats_io::NatsReader>),
    #[cfg(feature = "kafka")]
    Kafka(Box<connectors::kafka_io::KafkaReader>),
}

impl SourceReader {
    /// Opens the pipeline's source.
    ///
    /// # Errors
    /// Returns a diagnostic for an unsupported connector or unreadable input.
    pub fn open(pipeline: &Pipeline) -> Result<Self, Diagnostic> {
        Self::open_endpoint(&pipeline.spec.source)
    }

    /// Opens any endpoint as a source (the pipeline's, or a join or lookup
    /// reference).
    ///
    /// # Errors
    /// Returns a diagnostic for an unsupported connector or unreadable input.
    pub fn open_endpoint(source: &pipeline_model::Endpoint) -> Result<Self, Diagnostic> {
        let config = &source.config;
        match source.connector.as_str() {
            "postgresql" => {
                connectors::pg::PostgresReader::open(config_string(source, "url")?, config)
                    .map(|reader| Self::Postgres(Box::new(reader)))
            }
            "postgresql_cdc" | "mysql_cdc" | "sqlserver_cdc" => open_change_log(source),
            "snowflake" | "databricks" | "bigquery" => open_warehouse(source),
            "nats" => {
                #[cfg(feature = "nats")]
                {
                    let mut config = config.clone();
                    for key in ["url", "token"] {
                        if source.config.get(key).is_some() {
                            let value = config_string(source, key)?;
                            if let Some(object) = config.as_object_mut() {
                                object.insert(key.into(), Value::String(value));
                            }
                        }
                    }
                    connectors::nats_io::NatsReader::open(&config)
                        .map(|reader| Self::Nats(Box::new(reader)))
                }
                #[cfg(not(feature = "nats"))]
                {
                    Err(Diagnostic::invalid(
                        "spec.source.connector",
                        "this build has no NATS support",
                    )
                    .with_code("PLAT-NATS-006")
                    .with_remediation("build pipeline-cli with --features nats"))
                }
            }
            "kafka" => {
                #[cfg(feature = "kafka")]
                {
                    let mut config = config.clone();
                    if source.config.get("url").is_some()
                        && let Some(object) = config.as_object_mut()
                    {
                        object.insert("url".into(), Value::String(config_string(source, "url")?));
                    }
                    resolve_kafka_secrets(source, &mut config)?;
                    connectors::kafka_io::KafkaReader::open(&config)
                        .map(|reader| Self::Kafka(Box::new(reader)))
                }
                #[cfg(not(feature = "kafka"))]
                {
                    Err(Diagnostic::invalid(
                        "spec.source.connector",
                        "this build has no Kafka support",
                    )
                    .with_code("PLAT-KAFKA-006")
                    .with_remediation("build pipeline-cli with --features kafka"))
                }
            }
            "mysql" => {
                connectors::mysql_io::MySqlReader::open(&config_string(source, "url")?, config)
                    .map(|reader| Self::MySql(Box::new(reader)))
            }
            "sqlserver" => connectors::sqlserver_io::SqlServerReader::open(
                &config_string(source, "url")?,
                config,
            )
            .map(|reader| Self::SqlServer(Box::new(reader))),
            #[cfg(feature = "odbc")]
            "odbc" => connectors::odbc_io::OdbcSource::open(&config_string(source, "url")?, config)
                .map(|reader| Self::Odbc(Box::new(reader))),
            #[cfg(not(feature = "odbc"))]
            "odbc" => Err(odbc_missing("spec.source.connector")),
            "sftp" => SftpFeed::open(source).map(|feed| Self::Sftp(Box::new(feed))),
            "delta" => open_delta(source, config),
            "iceberg" => open_iceberg(source, config),
            "api" => ApiFeed::open(source).map(|feed| Self::Api(Box::new(feed))),
            connector if connectors::formats::is_object_url(&config_string(source, "path")?) => {
                #[cfg(feature = "object-store")]
                {
                    let config = with_storage_secrets(source)?;
                    let url = config_string(source, "path")?;
                    let fetched = connectors::object_io::fetch(&url, &config)?;
                    Ok(Self::Objects(Box::new(ObjectFeed {
                        feed: FileFeed::from_files(connector, fetched.files.clone(), &config),
                        fetched,
                        config,
                    })))
                }
                #[cfg(not(feature = "object-store"))]
                {
                    let _ = connector;
                    Err(object_store_missing("spec.source.config.path"))
                }
            }
            connector => FileFeed::open(connector, &config_string(source, "path")?, config)
                .map(|feed| Self::Files(Box::new(feed))),
        }
    }

    /// The largest incremental cursor value read, if the source tracks one.
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        match self {
            Self::Postgres(reader) => reader.cursor(),
            Self::MySql(reader) => reader.cursor(),
            Self::SqlServer(reader) => reader.cursor(),
            #[cfg(feature = "odbc")]
            Self::Odbc(reader) => reader.cursor(),
            Self::Api(feed) => feed.staged.cursor.clone(),
            Self::Cdc(reader) => reader.cursor(),
            Self::MySqlCdc(reader) => reader.cursor(),
            Self::Warehouse(_) => None,
            Self::SqlServerCdc(reader) => reader.cursor(),
            #[cfg(feature = "nats")]
            Self::Nats(reader) => reader.cursor(),
            #[cfg(feature = "kafka")]
            Self::Kafka(reader) => reader.cursor(),
            Self::Files(_) | Self::Sftp(_) => None,
            #[cfg(feature = "object-store")]
            Self::Objects(_) => None,
            #[cfg(feature = "iceberg")]
            Self::Iceberg(_) => None,
        }
    }

    /// The objects of an object-storage source, for archiving.
    #[must_use]
    pub fn object_files(&self) -> Option<ObjectFiles> {
        match self {
            #[cfg(feature = "object-store")]
            Self::Objects(objects) => Some(ObjectFiles {
                urls: objects.fetched.urls.clone(),
                config: objects.config.clone(),
            }),
            _ => None,
        }
    }

    /// What to acknowledge to the source once the run's output and checkpoint
    /// are durable (the replication slot of a CDC source).
    #[must_use]
    pub fn ack(&self) -> Option<connectors::pg::cdc::Ack> {
        match self {
            Self::Cdc(reader) => reader.ack(),
            _ => None,
        }
    }

    /// The remote files of an SFTP source, for archiving after the commit.
    #[must_use]
    pub fn sftp_files(&self) -> Option<SftpFiles> {
        match self {
            Self::Sftp(sftp) => Some(sftp.fetched.clone()),
            _ => None,
        }
    }

    /// The files read, for archiving.
    #[must_use]
    pub fn files(&self) -> Vec<std::path::PathBuf> {
        match self {
            Self::Files(feed) => feed.files().to_vec(),
            #[cfg(feature = "object-store")]
            Self::Objects(objects) => objects
                .fetched
                .urls
                .iter()
                .map(std::path::PathBuf::from)
                .collect(),
            Self::Sftp(sftp) => sftp
                .fetched
                .files
                .iter()
                .map(|(remote, _)| std::path::PathBuf::from(&remote.path))
                .collect(),
            _ => Vec::new(),
        }
    }

    #[must_use]
    pub fn stats(&self) -> ReadStats {
        match self {
            Self::Files(feed) => feed.stats(),
            #[cfg(feature = "object-store")]
            Self::Objects(objects) => objects.feed.stats(),
            Self::Sftp(sftp) => sftp.feed.stats(),
            Self::Api(api) => api.feed.stats(),
            Self::Postgres(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            Self::Cdc(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            Self::MySqlCdc(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            Self::Warehouse(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            Self::SqlServerCdc(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            #[cfg(feature = "nats")]
            Self::Nats(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            #[cfg(feature = "kafka")]
            Self::Kafka(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            Self::MySql(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            Self::SqlServer(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            #[cfg(feature = "odbc")]
            Self::Odbc(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
            #[cfg(feature = "iceberg")]
            Self::Iceberg(reader) => reader.stats(),
        }
    }
}

impl Iterator for SourceReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Files(feed) => feed.next(),
            #[cfg(feature = "object-store")]
            Self::Objects(objects) => objects.feed.next(),
            Self::Sftp(sftp) => sftp.feed.next(),
            Self::Api(api) => api.feed.next(),
            Self::Postgres(reader) => reader.next(),
            Self::Cdc(reader) => reader.next(),
            Self::MySqlCdc(reader) => reader.next(),
            Self::Warehouse(reader) => reader.next(),
            Self::SqlServerCdc(reader) => reader.next(),
            #[cfg(feature = "nats")]
            Self::Nats(reader) => reader.next(),
            #[cfg(feature = "kafka")]
            Self::Kafka(reader) => reader.next(),
            Self::MySql(reader) => reader.next(),
            Self::SqlServer(reader) => reader.next(),
            #[cfg(feature = "odbc")]
            Self::Odbc(reader) => reader.next(),
            #[cfg(feature = "iceberg")]
            Self::Iceberg(reader) => reader.next(),
        }
    }
}

/// The diagnostic for a pipeline that needs ODBC in a build without it.
#[cfg(not(feature = "odbc"))]
pub(crate) fn odbc_missing(path: &str) -> Diagnostic {
    Diagnostic::invalid(path, "this build has no ODBC support")
        .with_code("PLAT-ODBC-003")
        .with_remediation("build pipeline-cli with --features odbc (needs unixODBC)")
}

/// Reads a string config value, resolving `secret://` references through the
/// environment provider. The value is exposed only at the connector boundary.
pub(crate) fn config_string(
    endpoint: &pipeline_model::Endpoint,
    key: &str,
) -> Result<String, Diagnostic> {
    static SECRETS: std::sync::OnceLock<connectors::secrets::PlatformSecrets> =
        std::sync::OnceLock::new();
    // A customer's run resolves only that customer's secrets, as filled in at run time (E37-3).
    if let Some(raw) = endpoint.config.get(key).and_then(Value::as_str) {
        crate::secret_scope::check_resolving(raw)
            .map_err(|e| e.with_path(format!("connector.config.{key}")))?;
    }
    endpoint
        .config_value(
            key,
            SECRETS.get_or_init(connectors::secrets::PlatformSecrets::from_env),
        )
        .map(|value| value.expose_for_connector().to_owned())
}
/// A job name from a Kettle job file's name: lower case, other characters as `-`, at most 64.
#[must_use]
pub fn kettle_job_name(stem: &str) -> String {
    let mut name: String = stem
        .to_lowercase()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect();
    name = name.trim_matches('-').chars().take(64).collect();
    if name.is_empty() {
        "imported-job".into()
    } else {
        name
    }
}

#[cfg(test)]
mod tests {
    fn scratch_csv(name: &str, body: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("cdp-{name}-{}.csv", std::process::id()));
        std::fs::write(&path, body).unwrap();
        path
    }

    fn lean_yaml(path: &std::path::Path, transformations: &str) -> String {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: p }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations: {transformations}\n  sink: {{ connector: postgresql, config: {{ url: 'postgres://unused', table: people }} }}",
            path.display().to_string().replace('\\', "/")
        )
    }

    fn read_source(pipeline: &Pipeline) -> Result<Vec<executor_native::Row>, Diagnostic> {
        let mut rows = Vec::new();
        for batch in SourceReader::open(pipeline)? {
            rows.extend(data_batch::rows::batch_to_rows(&batch?)?);
        }
        Ok(rows)
    }

    #[test]
    fn execution_follows_the_physical_plan_not_the_spec() {
        let path = scratch_csv("plan", "name,active\nAda,true\nGrace,false\n");
        let planned = plan_yaml(&lean_yaml(
            &path,
            "[{ type: filter, field: active, value: 'true' }]",
        ))
        .unwrap();
        assert_eq!(planned.plan.operators.len(), 1);
        let rows = read_source(&planned.pipeline).unwrap();
        assert_eq!(
            executor_native::execute_plan_on_rows(rows.clone(), &planned.plan)
                .unwrap()
                .len(),
            1
        );

        // Changing the plan changes the result even though the spec is unchanged.
        let mut plan = planned.plan.clone();
        plan.operators.clear();
        assert_eq!(
            executor_native::execute_plan_on_rows(rows.clone(), &plan)
                .unwrap()
                .len(),
            2
        );
        plan.executor = planner::ExecutorKind::DataFusion;
        assert_eq!(
            executor_native::execute_plan_on_rows(rows, &plan)
                .unwrap_err()
                .code,
            "PLAT-EXEC-001"
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn each_run_keeps_the_plan_it_executed() {
        let path = scratch_csv("kept", "name,active\nAda,true\nGrace,false\n");
        let root = std::env::temp_dir().join(format!("cdp-kept-plan-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let out = root.join("out.parquet");
        let yaml = format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: kept }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations: [{{ type: filter, field: active, value: 'true' }}]\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}",
            path.display().to_string().replace('\\', "/"),
            out.display().to_string().replace('\\', "/")
        );
        let options = RunOptions {
            state: StateLocation::Directory(root.join("state")),
            evidence_dir: root.join("evidence"),
            ..RunOptions::default()
        };
        let report = run_yaml_with(&yaml, &options).unwrap();
        let bundle = report.evidence.unwrap();
        let read = |name: &str| -> serde_json::Value {
            serde_json::from_slice(&std::fs::read(bundle.join(name)).unwrap()).unwrap()
        };
        let (evidence, kept) = (read("evidence.json"), read("plan.json"));
        let plan: planner::PhysicalPlan = serde_json::from_value(kept["plan"].clone()).unwrap();
        assert_eq!(plan.hash(), evidence["plan_hash"].as_str().unwrap());
        assert_eq!(kept["plan_hash"], evidence["plan_hash"]);
        assert_eq!(plan.operators.len(), 1);
        // The plan a later `explain` gives for the same document is the same plan.
        assert_eq!(plan, plan_yaml(&yaml).unwrap().plan);
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn explain_shows_the_ir_and_the_physical_plan() {
        let path = scratch_csv("explain", "name,active\nAda,true\n");
        let explain: serde_json::Value = serde_json::from_str(
            &explain_yaml(&lean_yaml(
                &path,
                "[{ type: filter, field: active, value: 'true' }, { type: sort, field: name }]",
            ))
            .unwrap(),
        )
        .unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(explain["plan"]["executor"], "NativeRust");
        let operators: Vec<_> = explain["plan"]["operators"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["operator"].clone())
            .collect();
        assert_eq!(
            operators,
            vec![serde_json::json!("Filter"), serde_json::json!("Sort")]
        );
        assert!(
            explain["plan"]["explain"]
                .as_array()
                .unwrap()
                .iter()
                .any(|line| line == "operators: scan -> filter -> sort -> sink")
        );
        assert_eq!(explain["ir"]["nodes"].as_array().unwrap().len(), 4);
    }

    #[test]
    fn unknown_connector_is_a_planning_error() {
        let path = scratch_csv("unknown", "a\n1\n");
        let yaml =
            lean_yaml(&path, "[]").replace("connector: postgresql", "connector: postgresql_x");
        std::fs::remove_file(path).unwrap();
        // Validation rejects non-Lean sinks first; the planner would report PLAT-PLAN-003.
        assert!(plan_yaml(&yaml).is_err());
    }

    use super::*;
    #[test]
    fn explain_and_dry_run_do_not_create_sink_effects() {
        let path =
            std::env::temp_dir().join(format!("platform-dry-run-{}.csv", std::process::id()));
        std::fs::write(&path, "name,active\nAda,true\nGrace,false\n").unwrap();
        let input = format!(
            "apiVersion: platform/v1\nkind: Pipeline\nmetadata: {{ name: p }}\nspec:\n  profile: lean\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations: [{{ type: filter, field: active, value: 'true' }}]\n  sink: {{ connector: postgresql, config: {{ url: 'postgres://unused', table: people }} }}",
            path.display().to_string().replace('\\', "/")
        );
        let explain = explain_yaml(&input).unwrap();
        let report = dry_run_yaml(&input).unwrap();
        std::fs::remove_file(path).unwrap();
        assert!(explain.contains("Filter"));
        assert_eq!(report.rows_read, 2);
        assert_eq!(report.rows_after_transform, 1);
    }

    #[test]
    fn dry_run_streams_and_reports_quarantined_records() {
        let path = scratch_csv(
            "stream",
            "name,active\nAda,true\nbroken\nGrace,true\nAda,true\n",
        );
        let yaml = lean_yaml(&path, "[{ type: deduplicate, keys: [name] }]").replace(
            "config: { path:",
            "config: { on_malformed: skip, batch_size: 1, path:",
        );
        let report = dry_run_yaml(&yaml).unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(
            (report.rows_read, report.rows_after_transform),
            (3, 2),
            "dedup state spans batches"
        );
    }

    #[test]
    fn expressions_run_end_to_end_and_syntax_errors_stop_planning() {
        let path = scratch_csv(
            "expr",
            "name,amount,country\nAda,120.50,IN\nBob,80,LK\nCy,999,US\n",
        );
        let yaml = lean_yaml(
            &path,
            "\n    - { type: filter, expression: \"country in ('IN', 'LK') and amount >= 100\" }\n    - type: derive\n      fields: { tag: \"lower(name) || '-' || country\" }",
        );
        let planned = plan_yaml(&yaml).unwrap();
        assert_eq!(
            planned.plan.operators[1].properties["keep_input"], true,
            "derive plans as a projection"
        );
        let report = dry_run_yaml(&yaml).unwrap();
        assert_eq!((report.rows_read, report.rows_after_transform), (3, 1));

        let broken = lean_yaml(&path, "[{ type: filter, expression: \"amount >= \" }]");
        let errors = plan_yaml(&broken).err().unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(errors[0].code, "PLAT-PLAN-001");
        assert!(
            errors[0]
                .message
                .contains("spec.transformations[0].expression"),
            "{}",
            errors[0].message
        );
    }

    #[test]
    fn explain_shows_selection_policy_and_a_stable_hash() {
        let path = scratch_csv("explain-text", "name,amount\nAda,1\n");
        let yaml = lean_yaml(&path, "[{ type: filter, expression: \"amount > 0\" }]");
        let text = explain_text_yaml(&yaml).unwrap();
        let json: serde_json::Value = serde_json::from_str(&explain_yaml(&yaml).unwrap()).unwrap();
        let again: serde_json::Value = serde_json::from_str(&explain_yaml(&yaml).unwrap()).unwrap();
        for needle in [
            "Executor: NativeRust",
            "rejected DataFusion",
            "where amount > 0",
            "pass            allowed_executors",
            "postgresql table people",
        ] {
            assert!(text.contains(needle), "{needle}\n{text}");
        }
        assert!(
            !text.contains("postgres://"),
            "connection settings never appear"
        );
        assert_eq!(json["plan_hash"], again["plan_hash"]);
        assert_eq!(json["plan"]["selection"]["candidates"][0]["accepted"], true);
        assert_eq!(json["pipeline"]["execution"], "batch");

        let join = lean_yaml(&path, "[{ type: join, with: other }]");
        std::fs::remove_file(path).unwrap();
        // Lean validation rejects joins first; the planner would say PLAT-PLAN-004.
        assert!(plan_yaml(&join).is_err());
    }
}
