//! The run: lease, resume, stream with quality rules, commit, checkpoint,
//! reconcile, and an evidence bundle for every outcome (E6, E7).
use crate::evidence::{
    Counts, DiagnosticRecord, EVIDENCE_VERSION, Evidence, RangeCheck, Reconciliation,
};
use crate::{
    Planned, RunOptions, RunReport, SourceReader, config_string, count, now_rfc3339, resume, run_id,
};
use connectors::files::ReadStats;
use data_batch::arrow::record_batch::RecordBatch;
use executor_native::arrow_ops::StreamingTransform;
use executor_native::operators_for_plan;
use executor_native::quality::{QualityStep, QuarantineTarget, QuarantinedRow, RuleReport};
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::io::Write as _;
use std::path::PathBuf;
use std::time::Instant;

/// What a stream produced, filled in as it goes so a failed run still reports.
#[derive(Default)]
pub(crate) struct Progress {
    pub stats: ReadStats,
    pub rows_out: usize,
    pub bytes_out: u64,
    pub cursor: Option<String>,
    pub quality: Vec<RuleReport>,
    pub quarantined: u64,
    pub files: Vec<PathBuf>,
    pub sftp: Option<crate::SftpFiles>,
    pub objects: Option<crate::ObjectFiles>,
    pub ack: Option<connectors::pg::cdc::Ack>,
}

/// Where the rows go.
enum Sink {
    Postgres(Box<connectors::pg::PostgresSink>),
    Parquet(Box<connectors::formats::ParquetSink>),
    Csv(Box<connectors::csv_sink::CsvSink>),
    Sftp(Box<connectors::sftp_io::SftpSink>),
    #[cfg(feature = "object-store")]
    Object(Box<connectors::object_io::ObjectSink>),
    Dataset(Box<connectors::dataset::DatasetSink>),
    MySql(Box<connectors::mysql_io::MySqlSink>),
    #[cfg(feature = "iceberg")]
    Iceberg(Box<connectors::iceberg_io::IcebergSink>),
    Warehouse(Box<connectors::warehouse_io::WarehouseSink>),
    #[cfg(feature = "nats")]
    Nats(Box<connectors::nats_io::NatsSink>),
    #[cfg(feature = "kafka")]
    Kafka(Box<connectors::kafka_io::KafkaSink>),
    SqlServer(Box<connectors::sqlserver_io::SqlServerSink>),
    #[cfg(feature = "odbc")]
    Odbc(Box<connectors::odbc_io::OdbcSink>),
}

impl Sink {
    fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        match self {
            Self::Postgres(sink) => sink.write(batch),
            Self::Parquet(sink) => sink.write(batch),
            Self::Csv(sink) => sink.write(batch),
            Self::Sftp(sink) => sink.write(batch),
            #[cfg(feature = "object-store")]
            Self::Object(sink) => sink.write(batch),
            Self::Dataset(sink) => sink.write(batch),
            Self::MySql(sink) => sink.write(batch),
            #[cfg(feature = "iceberg")]
            Self::Iceberg(sink) => sink.write(batch),
            #[cfg(feature = "nats")]
            Self::Nats(sink) => sink.write(batch),
            #[cfg(feature = "kafka")]
            Self::Kafka(sink) => sink.write(batch),
            Self::SqlServer(sink) => sink.write(batch),
            Self::Warehouse(sink) => sink.write(batch),
            #[cfg(feature = "odbc")]
            Self::Odbc(sink) => sink.write(batch),
        }
    }

    fn commit(self) -> Result<connectors::pg::SinkReport, Diagnostic> {
        match self {
            Self::Postgres(sink) => sink.commit(),
            Self::MySql(sink) => sink.commit(),
            #[cfg(feature = "iceberg")]
            Self::Iceberg(sink) => sink.commit(),
            #[cfg(feature = "nats")]
            Self::Nats(sink) => sink.commit(),
            #[cfg(feature = "kafka")]
            Self::Kafka(sink) => sink.commit(),
            Self::SqlServer(sink) => sink.commit(),
            Self::Warehouse(sink) => sink.commit(),
            #[cfg(feature = "odbc")]
            Self::Odbc(sink) => sink.commit(),
            Self::Parquet(sink) => sink.commit().map(|rows| connectors::pg::SinkReport {
                rows_copied: rows,
                rows_affected: rows,
                mode: "replace".into(),
                tls: None,
            }),
            Self::Csv(sink) => sink.commit().map(|rows| connectors::pg::SinkReport {
                rows_copied: rows,
                rows_affected: rows,
                mode: "replace".into(),
                tls: None,
            }),
            Self::Sftp(sink) => sink.commit(),
            #[cfg(feature = "object-store")]
            Self::Object(sink) => sink.commit(),
            Self::Dataset(sink) => sink.commit(),
        }
    }
}

/// The executor the plan chose.
enum Engine {
    Native(StreamingTransform),
    #[cfg(feature = "datafusion")]
    DataFusion(Box<executor_datafusion::DataFusionTransform>),
}

impl Engine {
    fn for_plan(planned: &Planned) -> Result<Self, Diagnostic> {
        match &planned.plan.executor {
            planner::ExecutorKind::NativeRust => Ok(Self::Native(StreamingTransform::new(
                operators_for_plan(&planned.plan)?,
            ))),
            #[cfg(feature = "datafusion")]
            planner::ExecutorKind::DataFusion => executor_datafusion::DataFusionTransform::new(
                &planned.plan,
                std::sync::Arc::new(load_reference),
            )
            .map(|t| {
                let pool = planned
                    .pipeline
                    .spec
                    .profile
                    .memory_policy()
                    .datafusion_pool_mb;
                let bytes = usize::try_from(pool << 20).unwrap_or(usize::MAX);
                Self::DataFusion(Box::new(t.with_memory_limit(bytes)))
            }),
            other => Err(Diagnostic::invalid(
                "plan",
                format!("this build cannot run the {other:?} executor"),
            )
            .with_code("PLAT-EXEC-001")),
        }
    }

    fn quality_steps(&self) -> Vec<QualityStep> {
        match self {
            Self::Native(t) => t.quality_steps(),
            #[cfg(feature = "datafusion")]
            Self::DataFusion(t) => t.quality_steps(),
        }
    }

    fn push(&mut self, batch: RecordBatch) -> Result<Option<RecordBatch>, Diagnostic> {
        match self {
            Self::Native(t) => t.push(batch),
            #[cfg(feature = "datafusion")]
            Self::DataFusion(t) => t.push(&batch).map(|()| None),
        }
    }

    /// The remaining output; `DataFusion` streams it back from disk.
    fn finish(
        &mut self,
    ) -> Result<Box<dyn Iterator<Item = Result<RecordBatch, Diagnostic>> + Send>, Diagnostic> {
        match self {
            Self::Native(t) => Ok(Box::new(t.finish()?.into_iter().map(Ok))),
            #[cfg(feature = "datafusion")]
            Self::DataFusion(t) => t.finish(),
        }
    }
}

/// Connectors that read only the columns they are given (`columns`).
#[cfg(feature = "datafusion")]
const PROJECTING: [&str; 5] = ["postgresql", "mysql", "sqlserver", "odbc", "parquet"];

/// Reads a join or lookup reference through the platform's connectors,
/// pushing the needed columns down where the connector can project (E4-2).
#[cfg(feature = "datafusion")]
fn load_reference(
    with: &Value,
    columns: Option<&[String]>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let mut endpoint: pipeline_model::Endpoint = serde_json::from_value(with.clone())
        .map_err(|e| Diagnostic::invalid("with", format!("not a connector endpoint: {e}")))?;
    if let (Some(columns), Some(config)) = (columns, endpoint.config.as_object_mut())
        && PROJECTING.contains(&endpoint.connector.as_str())
        && !config.contains_key("columns")
    {
        config.insert("columns".into(), serde_json::json!(columns));
    }
    let mut source = SourceReader::open_endpoint(&endpoint)?;
    source.by_ref().collect()
}

pub(crate) type QuarantineFn<'a> =
    dyn FnMut(&QualityStep, Vec<QuarantinedRow>) -> Result<(), Diagnostic> + 'a;

/// Streams the source through the plan into `sink`, handing quarantined rows
/// to `quarantine` after every batch.
pub(crate) fn execute(
    planned: &Planned,
    progress: &mut Progress,
    mut sink: impl FnMut(&RecordBatch) -> Result<(), Diagnostic>,
    quarantine: &mut QuarantineFn<'_>,
) -> Result<(), Diagnostic> {
    let mut transform = Engine::for_plan(planned)?;
    let steps = transform.quality_steps();
    let mut source = SourceReader::open(&planned.pipeline)?;
    let result = (|| {
        // `None` only drains quarantined rows (a sort holds its output back).
        let mut emit =
            |batch: Option<RecordBatch>, progress: &mut Progress| -> Result<(), Diagnostic> {
                for step in &steps {
                    let rows = step.drain_quarantined();
                    if !rows.is_empty() {
                        progress.quarantined += rows.len() as u64;
                        quarantine(step, rows)?;
                    }
                }
                if let Some(batch) = batch.filter(|b| b.num_rows() > 0) {
                    progress.rows_out += batch.num_rows();
                    progress.bytes_out += batch.get_array_memory_size() as u64;
                    sink(&batch)?;
                }
                Ok(())
            };
        for batch in source.by_ref() {
            let out = transform.push(batch?)?;
            emit(out, progress)?;
        }
        for out in transform.finish()? {
            emit(Some(out?), progress)?;
        }
        Ok(())
    })();
    progress.stats = source.stats();
    progress.cursor = source.cursor();
    progress.files = source.files();
    progress.sftp = source.sftp_files();
    progress.objects = source.object_files();
    progress.ack = source.ack();
    progress.quality = steps.iter().flat_map(QualityStep::reports).collect();
    result
}

enum Writer {
    File(std::io::BufWriter<std::fs::File>),
    Table(Box<connectors::pg::QuarantineTable>),
}

/// Writes quarantined rows to each step's target, opening targets lazily.
pub(crate) struct Quarantine<'a> {
    run_id: &'a str,
    pipeline: &'a str,
    default_path: PathBuf,
    sink: Option<(String, Value)>,
    writers: HashMap<String, Writer>,
    pub targets: Vec<String>,
    /// The first rows that took the default target, for the failed-records store.
    pub kept: Vec<(Vec<String>, serde_json::Map<String, Value>)>,
}

impl<'a> Quarantine<'a> {
    pub(crate) fn new(
        run_id: &'a str,
        pipeline: &'a str,
        default_path: PathBuf,
        sink: Option<(String, Value)>,
    ) -> Self {
        Self {
            run_id,
            pipeline,
            default_path,
            sink,
            writers: HashMap::new(),
            targets: Vec::new(),
            kept: Vec::new(),
        }
    }

    pub(crate) fn write(
        &mut self,
        step: &QualityStep,
        rows: Vec<QuarantinedRow>,
    ) -> Result<(), Diagnostic> {
        let key = format!("{:?}", step.quarantine);
        if matches!(step.quarantine, QuarantineTarget::Default) {
            let room =
                control::quarantine::PIPELINE_REJECTS_PER_RUN.saturating_sub(self.kept.len());
            self.kept.extend(
                rows.iter()
                    .take(room)
                    .map(|r| (r.reasons.clone(), r.record.clone())),
            );
        }
        if !self.writers.contains_key(&key) {
            let (writer, label) = match &step.quarantine {
                QuarantineTarget::Default | QuarantineTarget::Path(_) => {
                    let path = match &step.quarantine {
                        QuarantineTarget::Path(p) => PathBuf::from(p),
                        _ => self.default_path.clone(),
                    };
                    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                        std::fs::create_dir_all(parent).map_err(|e| {
                            Diagnostic::invalid("quality.quarantine.path", e.to_string())
                                .with_code("PLAT-QUAL-003")
                        })?;
                    }
                    let file = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&path)
                        .map_err(|e| {
                            Diagnostic::invalid("quality.quarantine.path", e.to_string())
                                .with_code("PLAT-QUAL-003")
                        })?;
                    (
                        Writer::File(std::io::BufWriter::new(file)),
                        format!("file {}", path.display()),
                    )
                }
                QuarantineTarget::Table(table) => {
                    let (url, config) = self.sink.as_ref().ok_or_else(|| {
                        Diagnostic::invalid("quality.quarantine.table", "needs a PostgreSQL sink")
                    })?;
                    (
                        Writer::Table(Box::new(connectors::pg::QuarantineTable::open(
                            url, config, table,
                        )?)),
                        format!("table {table}"),
                    )
                }
            };
            self.targets.push(label);
            self.writers.insert(key.clone(), writer);
        }
        let Some(writer) = self.writers.get_mut(&key) else {
            return Ok(());
        };
        match writer {
            Writer::File(file) => {
                let io = |e: std::io::Error| {
                    Diagnostic::invalid("quality.quarantine.path", e.to_string())
                        .with_code("PLAT-QUAL-003")
                };
                for row in rows {
                    let line = serde_json::json!({"run_id": self.run_id, "pipeline": self.pipeline, "reasons": row.reasons, "record": row.record});
                    writeln!(file, "{line}").map_err(io)?;
                }
                file.flush().map_err(io)
            }
            Writer::Table(table) => {
                let rows: Vec<(Vec<String>, String)> = rows
                    .into_iter()
                    .map(|r| (r.reasons, Value::Object(r.record).to_string()))
                    .collect();
                table.write(self.run_id, self.pipeline, &rows)
            }
        }
    }
}

/// The document's name, read without validating it, so a run that fails
/// (say, for a missing parameter) still files its evidence under the name.
fn pipeline_name(input: &str) -> String {
    serde_yaml_ng::from_str::<Value>(input)
        .ok()
        .and_then(|doc| doc.pointer("/metadata/name")?.as_str().map(str::to_owned))
        .filter(|name| platform_core::Identifier::parse(name.as_str()).is_ok())
        .unwrap_or_else(|| "invalid-pipeline".into())
}

/// Runs a pipeline and writes its evidence bundle, whatever the outcome.
/// Fills the source's `batch_size` and `in_flight` from the profile's
/// memory policy where the pipeline does not set them (E1-6).
fn apply_memory_policy(config: &mut Value, policy: pipeline_model::MemoryPolicy) {
    if let Some(object) = config.as_object_mut() {
        object
            .entry("batch_size")
            .or_insert_with(|| Value::from(policy.batch_size));
        object
            .entry("in_flight")
            .or_insert_with(|| Value::from(policy.in_flight_batches));
    }
}

/// Sends an `OpenLineage` event when configured; a failure is a warning.
fn emit_lineage(
    evidence: &mut Evidence,
    kind: crate::openlineage::EventType,
    lineage: &control::catalog::RunLineage,
    error: Option<&str>,
) {
    let Some(emitter) = crate::openlineage::Emitter::from_env() else {
        return;
    };
    let event = emitter.event(kind, &evidence.run_id, &evidence.pipeline, lineage, error);
    if let Err(warning) = emitter.send(&event) {
        evidence.diagnostics.push(DiagnosticRecord::from(&warning));
    }
}

/// Tells the outside world how the run ended: the lineage event, the trace
/// and the log line.
fn announce(
    evidence: &mut Evidence,
    result: &Result<RunReport, Vec<Diagnostic>>,
    job_id: Option<i64>,
    start_ns: u64,
) {
    if let Some(lineage) = evidence.lineage.clone() {
        let (kind, error) = match result {
            Ok(_) => (crate::openlineage::EventType::Complete, None),
            Err(errors) => (
                crate::openlineage::EventType::Fail,
                errors
                    .iter()
                    .find(|d| d.is_error())
                    .map(ToString::to_string),
            ),
        };
        emit_lineage(evidence, kind, &lineage, error.as_deref());
    }
    export_trace(evidence, start_ns);
    match result {
        Ok(report) => tracing::info!(
            run_id = %evidence.run_id,
            pipeline = %evidence.pipeline,
            job_id = job_id,
            rows_read = report.rows_read,
            rows_written = report.rows_written,
            "run succeeded"
        ),
        Err(errors) => tracing::warn!(
            run_id = %evidence.run_id,
            pipeline = %evidence.pipeline,
            job_id = job_id,
            code = errors.first().map_or("", |d| d.code.as_str()),
            "run failed"
        ),
    }
}

/// Writes a finished run's stages, diagnostics and outcome to its log.
fn log_outcome(
    options: &RunOptions,
    evidence: &Evidence,
    result: &Result<RunReport, Vec<Diagnostic>>,
) {
    let Some(log) = &options.log else { return };
    let line = |level: &str, message: String| (log.0)(level, &message);
    for span in &evidence.spans {
        let ms = evidence.timings_ms.get(&span.stage).copied().unwrap_or(0);
        line("debug", format!("stage {} finished in {ms} ms", span.stage));
    }
    for d in &evidence.diagnostics {
        let level = if d.severity == "error" {
            "error"
        } else {
            "warn"
        };
        line(level, format!("{} {}", d.code, d.message));
    }
    match result {
        Ok(report) => line(
            "info",
            format!(
                "run succeeded: {} rows read, {} rows written",
                report.rows_read, report.rows_written
            ),
        ),
        Err(errors) => {
            for d in errors {
                line("error", d.to_string());
            }
            line("error", "run failed".into());
        }
    }
}

pub fn run_yaml_with(input: &str, options: &RunOptions) -> Result<RunReport, Vec<Diagnostic>> {
    // Every secret this run resolves on this thread is held to its customer (E37-3).
    let _scope = crate::secret_scope::enter(options.workspace.as_deref());
    // ...and read with the client's own secret-store token, when there is one (E37-10).
    let _client = connectors::secrets::client_scope(options.workspace.as_deref());
    // A source still waiting for its first rows stops too when the run does (E37-7).
    let _cancel = options
        .stop
        .as_ref()
        .map(|stop| platform_core::cancel::enter(stop.flag()));
    let run_id = run_id();
    let start_ns = crate::telemetry::now_ns();
    let mut evidence = Evidence {
        version: EVIDENCE_VERSION.into(),
        run_id: run_id.clone(),
        pipeline: pipeline_name(input),
        job_id: options.job_id,
        status: "failed".into(),
        started_at: now_rfc3339(),
        ..Evidence::default()
    };
    tracing::info!(run_id = %run_id, pipeline = %evidence.pipeline, job_id = options.job_id, "run started");
    let line = |level: &str, message: String| {
        if let Some(log) = &options.log {
            (log.0)(level, &message);
        }
    };
    line(
        "info",
        format!("run {run_id} of {} started", evidence.pipeline),
    );
    if let Some(range) = &options.backfill {
        line(
            "info",
            format!(
                "backfill from {} to {}",
                range.from,
                range.to.as_deref().unwrap_or("the end")
            ),
        );
    }
    let result = run_inner(input, options, &run_id, &mut evidence)
        .map_err(|errors| errors.iter().map(Diagnostic::redacted).collect::<Vec<_>>());
    log_outcome(options, &evidence, &result);
    evidence.finished_at = now_rfc3339();
    evidence.resources.peak_rss_bytes = crate::evidence::Resources::peak_rss_bytes();
    if let (Some(peak), Some(policy)) = (
        evidence.resources.peak_rss_bytes,
        evidence.resources.memory_policy,
    ) && peak > policy.memory_limit_mb << 20
    {
        let note = Diagnostic::invalid(
            "spec.profile",
            format!(
                "peak memory {} MiB exceeded the profile's {} MiB; lower batch_size or in_flight, or raise CDP_MEMORY_LIMIT_MB",
                peak >> 20,
                policy.memory_limit_mb
            ),
        )
        .with_code("PLAT-MEM-001");
        evidence
            .diagnostics
            .push(DiagnosticRecord::from(&note.warning()));
    }
    if let Some(ms) = evidence
        .timings_ms
        .get("read_transform_write")
        .filter(|ms| **ms > 0)
    {
        evidence.resources.rows_per_second = Some(evidence.counts.read.saturating_mul(1000) / ms);
    }
    let mut result = match result {
        Ok(report) => {
            evidence.status = "succeeded".into();
            Ok(report)
        }
        Err(errors) => {
            evidence
                .diagnostics
                .extend(errors.iter().map(DiagnosticRecord::from));
            Err(errors)
        }
    };
    announce(&mut evidence, &result, options.job_id, start_ns);
    match evidence.write(&options.evidence_dir) {
        Ok(directory) => {
            if let Ok(report) = &mut result {
                report.evidence = Some(directory);
            }
        }
        Err(error) => {
            let diagnostic = Diagnostic::invalid("evidence", format!("cannot write the evidence bundle: {error}"))
                .with_code("PLAT-EVID-001")
                .with_remediation("any data was already committed; fix the evidence directory and keep this message as the record");
            return Err(match result {
                Ok(_) => vec![diagnostic],
                Err(mut errors) => {
                    errors.push(diagnostic);
                    errors
                }
            });
        }
    }
    result
}

fn timed<T>(evidence: &mut Evidence, phase: &str, f: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let start_ns = crate::telemetry::now_ns();
    let out = f();
    let ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
    evidence.timings_ms.insert(phase.into(), ms);
    evidence.spans.push(crate::telemetry::StageSpan {
        stage: phase.into(),
        start_ns,
        end_ns: crate::telemetry::now_ns(),
    });
    tracing::debug!(run_id = %evidence.run_id, pipeline = %evidence.pipeline, stage = phase, ms, "stage finished");
    out
}

/// Sends the run's trace when an OTLP endpoint is configured; a failure is
/// a warning.
fn export_trace(evidence: &mut Evidence, start_ns: u64) {
    let exporter = match crate::telemetry::Exporter::from_env() {
        None => return,
        Some(Ok(exporter)) => exporter,
        Some(Err(warning)) => {
            evidence.diagnostics.push(DiagnosticRecord::from(&warning));
            return;
        }
    };
    let trace = exporter.trace(evidence, start_ns, crate::telemetry::now_ns());
    if let Err(warning) = exporter.send(&trace) {
        evidence.diagnostics.push(DiagnosticRecord::from(&warning));
    }
}

#[allow(clippy::too_many_lines)]
fn run_inner(
    input: &str,
    options: &RunOptions,
    run_id: &str,
    evidence: &mut Evidence,
) -> Result<RunReport, Vec<Diagnostic>> {
    let wrap = |error| vec![error];
    let mut planned = timed(evidence, "plan", || {
        crate::plan_yaml_with(input, &options.parameters)
    })?;
    evidence.parameters.clone_from(&planned.pipeline.parameters);
    if let Some((environment, hash)) = &planned.pipeline.overlay {
        evidence.environment = Some(environment.clone());
        evidence.overlay_hash = Some(hash.clone());
    }
    evidence.document_hash = Some(crate::document_hash(input));
    evidence.executor = format!("{:?}", planned.plan.executor);
    evidence.plan_hash = planned.plan.hash();
    // Kept as planned, before run-time settings touch the source config.
    evidence.plan = Some(crate::explain::explain_json(&planned));
    crate::apply_pushdown(&mut planned);
    let policy = planned.pipeline.spec.profile.memory_policy();
    apply_memory_policy(&mut planned.pipeline.spec.source.config, policy);
    evidence.resources.memory_policy = Some(policy);
    evidence.explain = crate::explain::explain_text(&planned);
    evidence.operators = planned
        .plan
        .operators
        .iter()
        .map(|op| {
            format!(
                "{} {:?} ({})",
                op.node_id,
                op.operator,
                op.provenance.join(", ")
            )
        })
        .collect();
    let lineage = crate::lineage::plan_lineage(&planned.pipeline, &planned.plan.operators);
    emit_lineage(
        evidence,
        crate::openlineage::EventType::Start,
        &lineage,
        None,
    );
    evidence.lineage = Some(lineage);
    let name = match options.workspace.as_deref() {
        Some(w) if w != "default" => format!("{w}@{}", planned.pipeline.metadata.name),
        _ => planned.pipeline.metadata.name.as_str().to_owned(),
    };
    let reconcile = planned
        .pipeline
        .spec
        .sink
        .config
        .get("reconcile")
        .map(|config| -> Result<_, Diagnostic> {
            if planned.pipeline.spec.source.connector != "postgresql" {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.reconcile",
                    "reconciliation needs a postgresql source",
                )
                .with_code("PLAT-RECON-002"));
            }
            let fail = match config
                .get("on_mismatch")
                .and_then(Value::as_str)
                .unwrap_or("warn")
            {
                "warn" => false,
                "fail" => true,
                _ => {
                    return Err(Diagnostic::invalid(
                        "spec.sink.config.reconcile.on_mismatch",
                        "use warn or fail",
                    ));
                }
            };
            Ok((
                connectors::pg::reconcile::ReconcileSpec::from_config(config)?,
                fail,
            ))
        })
        .transpose()
        .map_err(wrap)?;
    let mut store = options.state.open().map_err(wrap)?;
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into());
    // A backfill holds its own lease, so the live schedule keeps running,
    // and reads the live checkpoint only to report it.
    let lease_name = match &options.backfill {
        Some(range) => {
            range.apply(&mut planned.pipeline).map_err(wrap)?;
            evidence.backfill = Some(range.clone());
            format!("{name}.backfill")
        }
        None => name.clone(),
    };
    let lease = store
        .acquire(&lease_name, &format!("{host}:{}", std::process::id()))
        .map_err(wrap)?;
    let previous = store.load(&name).map_err(wrap)?;
    evidence.previous_checkpoint = previous.as_ref().and_then(|c| c.position.clone());
    if options.backfill.is_none() {
        resume(&mut planned.pipeline, previous.as_ref());
    }
    let sink_config = planned.pipeline.spec.sink.config.clone();
    let sink_kind = planned.pipeline.spec.sink.connector.clone();
    let postgres_sink = sink_kind == "postgresql";
    let url =
        if postgres_sink || ["mysql", "sqlserver", "odbc", "sftp"].contains(&sink_kind.as_str()) {
            config_string(&planned.pipeline.spec.sink, "url").map_err(wrap)?
        } else {
            String::new()
        };
    let mut sink = if sink_kind == "nats" {
        #[cfg(feature = "nats")]
        {
            let mut config = sink_config.clone();
            for key in ["url", "token"] {
                if sink_config.get(key).is_some() {
                    let value = config_string(&planned.pipeline.spec.sink, key).map_err(wrap)?;
                    if let Some(object) = config.as_object_mut() {
                        object.insert(key.into(), Value::String(value));
                    }
                }
            }
            Sink::Nats(Box::new(
                connectors::nats_io::NatsSink::new(&config, run_id).map_err(wrap)?,
            ))
        }
        #[cfg(not(feature = "nats"))]
        {
            return Err(wrap(
                Diagnostic::invalid("spec.sink.connector", "this build has no NATS support")
                    .with_code("PLAT-NATS-006")
                    .with_remediation("build pipeline-cli with --features nats"),
            ));
        }
    } else if sink_kind == "kafka" {
        #[cfg(feature = "kafka")]
        {
            let mut config = sink_config.clone();
            let value = config_string(&planned.pipeline.spec.sink, "url").map_err(wrap)?;
            if let Some(object) = config.as_object_mut() {
                object.insert("url".into(), Value::String(value));
            }
            crate::resolve_kafka_secrets(&planned.pipeline.spec.sink, &mut config).map_err(wrap)?;
            Sink::Kafka(Box::new(
                connectors::kafka_io::KafkaSink::new(&config).map_err(wrap)?,
            ))
        }
        #[cfg(not(feature = "kafka"))]
        {
            return Err(wrap(
                Diagnostic::invalid("spec.sink.connector", "this build has no Kafka support")
                    .with_code("PLAT-KAFKA-006")
                    .with_remediation("build pipeline-cli with --features kafka"),
            ));
        }
    } else if sink_kind == "iceberg" {
        #[cfg(feature = "iceberg")]
        {
            let mut config = sink_config.clone();
            for key in ["url", "token"] {
                if sink_config.get(key).is_some() {
                    let value = config_string(&planned.pipeline.spec.sink, key).map_err(wrap)?;
                    if let Some(object) = config.as_object_mut() {
                        object.insert(key.into(), Value::String(value));
                    }
                }
            }
            Sink::Iceberg(Box::new(
                connectors::iceberg_io::IcebergSink::new(&config, run_id).map_err(wrap)?,
            ))
        }
        #[cfg(not(feature = "iceberg"))]
        {
            return Err(wrap(
                Diagnostic::invalid("spec.sink.connector", "this build has no Iceberg support")
                    .with_code("PLAT-ICE-005")
                    .with_remediation("build pipeline-cli with --features iceberg"),
            ));
        }
    } else if let Some(kind) = connectors::warehouse_io::Kind::of(&sink_kind) {
        let config =
            crate::resolved(&planned.pipeline.spec.sink, &["url", "token"]).map_err(wrap)?;
        Sink::Warehouse(Box::new(
            connectors::warehouse_io::WarehouseSink::new(kind, &config, run_id).map_err(wrap)?,
        ))
    } else if sink_kind == "sftp" {
        let mut config = sink_config.clone();
        for key in ["private_key", "passphrase"] {
            if sink_config.get(key).is_some() {
                let value = config_string(&planned.pipeline.spec.sink, key).map_err(wrap)?;
                if let Some(object) = config.as_object_mut() {
                    object.insert(key.into(), Value::String(value));
                }
            }
        }
        Sink::Sftp(Box::new(
            connectors::sftp_io::SftpSink::new(url.clone(), &config, run_id).map_err(wrap)?,
        ))
    } else if sink_kind == "mysql" {
        Sink::MySql(Box::new(
            connectors::mysql_io::MySqlSink::new(url.clone(), &sink_config).map_err(wrap)?,
        ))
    } else if sink_kind == "odbc" {
        #[cfg(feature = "odbc")]
        {
            Sink::Odbc(Box::new(
                connectors::odbc_io::OdbcSink::new(url.clone(), &sink_config).map_err(wrap)?,
            ))
        }
        #[cfg(not(feature = "odbc"))]
        {
            return Err(wrap(crate::odbc_missing("spec.sink.connector")));
        }
    } else if sink_kind == "sqlserver" {
        Sink::SqlServer(Box::new(
            connectors::sqlserver_io::SqlServerSink::new(url.clone(), &sink_config)
                .map_err(wrap)?,
        ))
    } else if sink_kind == "csv" {
        Sink::Csv(Box::new(
            connectors::csv_sink::CsvSink::new(&sink_config, run_id).map_err(wrap)?,
        ))
    } else if sink_kind == "parquet" && connectors::dataset::is_dataset(&sink_config) {
        #[cfg(feature = "object-store")]
        let config = crate::with_storage_secrets(&planned.pipeline.spec.sink).map_err(wrap)?;
        #[cfg(not(feature = "object-store"))]
        let config = sink_config.clone();
        let dataset = connectors::dataset::DatasetSink::new(&config, run_id).map_err(wrap)?;
        if dataset.recovered > 0 {
            let note = Diagnostic::invalid(
                "spec.sink.config.path",
                format!(
                    "removed {} files of a run that stopped before its manifest",
                    dataset.recovered
                ),
            )
            .with_code("PLAT-SINK-002");
            evidence
                .diagnostics
                .push(DiagnosticRecord::from(&note.warning()));
        }
        Sink::Dataset(Box::new(dataset))
    } else if sink_config
        .get("path")
        .and_then(Value::as_str)
        .is_some_and(connectors::formats::is_object_url)
    {
        #[cfg(feature = "object-store")]
        {
            let config = crate::with_storage_secrets(&planned.pipeline.spec.sink).map_err(wrap)?;
            Sink::Object(Box::new(
                connectors::object_io::ObjectSink::new(&config, run_id).map_err(wrap)?,
            ))
        }
        #[cfg(not(feature = "object-store"))]
        {
            return Err(wrap(crate::object_store_missing("spec.sink.config.path")));
        }
    } else if postgres_sink {
        Sink::Postgres(Box::new(
            connectors::pg::PostgresSink::new(url.clone(), &sink_config).map_err(wrap)?,
        ))
    } else {
        Sink::Parquet(Box::new(
            connectors::formats::ParquetSink::new(&sink_config, run_id).map_err(wrap)?,
        ))
    };
    evidence.sink_mode = sink_config.get("mode").and_then(Value::as_str).map_or_else(
        || {
            if sink_config.get("keys").is_some() {
                "upsert".into()
            } else {
                "append".into()
            }
        },
        str::to_owned,
    );
    let default_quarantine = evidence
        .directory(&options.evidence_dir)
        .join("quarantine.jsonl");
    let mut quarantine = Quarantine::new(
        run_id,
        &name,
        default_quarantine,
        postgres_sink.then(|| (url.clone(), sink_config.clone())),
    );
    let previous_schema = previous.as_ref().and_then(|c| c.schema.clone());
    let target = ["postgresql", "mysql", "sqlserver", "odbc"]
        .contains(&sink_kind.as_str())
        .then(|| crate::drift::Target {
            connector: sink_kind.clone(),
            url: url.clone(),
            config: sink_config.clone(),
        });
    let mut drift =
        crate::drift::Drift::new(&sink_config, previous_schema.clone(), target).map_err(wrap)?;
    let mut progress = Progress::default();
    // Nulls written per column, for anomaly detection (E38-5).
    let mut nulls: BTreeMap<String, u64> = BTreeMap::new();
    let streamed = timed(evidence, "read_transform_write", || {
        execute(
            &planned,
            &mut progress,
            |batch| {
                if let Some(stop) = &options.stop {
                    stop.check()?;
                }
                let batch = drift.apply(batch)?;
                for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
                    *nulls.entry(field.name().clone()).or_default() += column.null_count() as u64;
                }
                sink.write(&batch)?;
                platform_core::crash_point("after_first_write");
                Ok(())
            },
            &mut |step, rows| quarantine.write(step, rows),
        )
    });
    evidence.schema_changes.clone_from(&drift.changes);
    if !drift.changes.is_empty() && streamed.is_ok() {
        let summary = drift
            .changes
            .iter()
            .map(|c| format!("{} {} ({})", c.column, c.change, c.action))
            .collect::<Vec<_>>()
            .join(", ");
        let note = Diagnostic::invalid(
            "spec.sink.config.schema_drift",
            format!("the output schema changed since the last run: {summary}"),
        )
        .with_code("PLAT-DRIFT-002");
        evidence
            .diagnostics
            .push(DiagnosticRecord::from(&note.warning()));
    }
    evidence.quarantine.clone_from(&quarantine.targets);
    evidence.quality.clone_from(&progress.quality);
    evidence.counts = Counts {
        read: progress.stats.records_read,
        skipped_by_reader: progress.stats.records_skipped,
        quarantined_by_reader: progress.stats.records_quarantined,
        quarantined_by_rules: progress.quarantined,
        written: progress.rows_out as u64,
        affected: 0,
    };
    if let Some(lineage) = evidence.lineage.as_mut() {
        crate::lineage::complete(
            lineage,
            &planned.plan.operators,
            drift.written.as_deref(),
            progress.stats.records_read,
            progress.rows_out as u64,
        );
        if let Some(output) = lineage.outputs.first_mut() {
            output.nulls = Some(nulls);
        }
    }
    streamed.map_err(wrap)?;
    // A run asked to stop while its last batches were written stops here: nothing commits.
    if let Some(stop) = &options.stop {
        stop.check().map_err(wrap)?;
    }
    platform_core::crash_point("before_sink_commit");
    let report = timed(evidence, "sink_commit", || sink.commit()).map_err(wrap)?;
    platform_core::crash_point("after_sink_commit");
    evidence.counts.affected = report.rows_affected;
    evidence.sink_mode.clone_from(&report.mode);
    evidence.sink_tls.clone_from(&report.tls);
    if options.fail_after_sink {
        return Err(vec![
            Diagnostic::invalid("run", "simulated crash after the sink commit")
                .with_code("PLAT-TEST-001"),
        ]);
    }
    let live = previous.and_then(|c| c.position);
    if options.backfill.is_some() {
        store.release(lease).map_err(wrap)?;
        evidence.committed_checkpoint.clone_from(&live);
        return Ok(RunReport {
            rows_read: count(progress.stats.records_read),
            rows_written: progress.rows_out,
            bytes_written: progress.bytes_out,
            rows_affected: usize::try_from(report.rows_affected).unwrap_or(usize::MAX),
            ir_nodes: planned.ir.nodes.len(),
            checkpoint: live,
            run_id: run_id.to_owned(),
            quarantined: progress.quarantined,
            quarantined_rows: std::mem::take(&mut quarantine.kept),
            evidence: None,
            lineage: evidence.lineage.clone(),
        });
    }
    let position = progress.cursor.clone().or(live);
    let checkpoint = state::store::StoredCheckpoint {
        version: state::store::CHECKPOINT_VERSION.into(),
        pipeline: name.clone(),
        position: position.clone(),
        run_id: run_id.to_owned(),
        fencing_token: lease.fencing_token,
        rows: report.rows_copied,
        committed_at: now_rfc3339(),
        schema: drift.written.clone().or(previous_schema),
    };
    timed(evidence, "checkpoint", || store.commit(&lease, &checkpoint)).map_err(wrap)?;
    platform_core::crash_point("after_checkpoint");
    // Free the source's retained log. If this fails the next run catches up
    // from the checkpoint, so it is not an error.
    if let Some(ack) = &progress.ack {
        let _ = ack.advance();
    }
    store.release(lease).map_err(wrap)?;
    evidence.committed_checkpoint.clone_from(&position);
    if let Some(directory) = planned
        .pipeline
        .spec
        .source
        .config
        .pointer("/archive/directory")
        .and_then(Value::as_str)
    {
        evidence.archived = match (&progress.sftp, &progress.objects) {
            (Some(remote), _) => {
                timed(evidence, "archive", || remote.archive(directory, run_id)).map_err(wrap)?
            }
            (None, Some(objects)) => {
                timed(evidence, "archive", || objects.archive(directory, run_id)).map_err(wrap)?
            }
            (None, None) => timed(evidence, "archive", || {
                connectors::formats::archive(
                    &progress.files,
                    std::path::Path::new(directory),
                    run_id,
                )
            })
            .map_err(wrap)?
            .iter()
            .map(|p| p.display().to_string())
            .collect(),
        };
    }
    if let Some((spec, fail)) = reconcile {
        let source_url = config_string(&planned.pipeline.spec.source, "url").map_err(wrap)?;
        let ranges = timed(evidence, "reconcile", || {
            connectors::pg::reconcile::reconcile(
                (&source_url, &planned.pipeline.spec.source.config),
                (&url, &sink_config),
                &spec,
            )
        })
        .map_err(wrap)?;
        let checks: Vec<RangeCheck> = ranges
            .iter()
            .map(|r| RangeCheck {
                range: r.label.clone(),
                source_rows: r.source.rows,
                target_rows: r.target.rows,
                sums: spec
                    .sums
                    .iter()
                    .zip(r.source.sums.iter().zip(&r.target.sums))
                    .map(|(c, (a, b))| (c.clone(), (a.clone(), b.clone())))
                    .collect(),
                source_hash: r.source.hash.clone(),
                target_hash: r.target.hash.clone(),
                matches: r.matches(),
            })
            .collect();
        let passed = checks.iter().all(|c| c.matches);
        evidence.reconciliation = Some(Reconciliation {
            keys: spec.keys.clone(),
            sums: spec.sums.clone(),
            hashed: spec.hash.clone(),
            ranges: checks,
            passed,
        });
        if !passed {
            let mismatched = ranges.iter().filter(|r| !r.matches()).count();
            let diagnostic = Diagnostic::invalid(
                "reconciliation",
                format!(
                    "{mismatched} of {} key range(s) differ between source and target",
                    ranges.len()
                ),
            )
            .with_code("PLAT-RECON-001")
            .with_remediation(
                "the data is committed; see the reconciliation table in the evidence bundle",
            );
            if fail {
                return Err(vec![diagnostic]);
            }
            evidence
                .diagnostics
                .push(DiagnosticRecord::from(&diagnostic.warning()));
        }
    }
    Ok(RunReport {
        rows_read: count(progress.stats.records_read),
        rows_written: progress.rows_out,
        bytes_written: progress.bytes_out,
        rows_affected: usize::try_from(report.rows_affected).unwrap_or(usize::MAX),
        ir_nodes: planned.ir.nodes.len(),
        checkpoint: position,
        run_id: run_id.to_owned(),
        quarantined: progress.quarantined,
        quarantined_rows: std::mem::take(&mut quarantine.kept),
        evidence: None,
        lineage: evidence.lineage.clone(),
    })
}

#[cfg(test)]
mod memory_policy_tests {
    use super::apply_memory_policy;
    use serde_json::json;

    #[test]
    fn the_policy_fills_only_what_the_source_leaves_out() {
        let policy = pipeline_model::Profile::Standard.memory_policy();
        let mut empty = json!({ "path": "x.csv" });
        apply_memory_policy(&mut empty, policy);
        assert_eq!(
            empty,
            json!({ "path": "x.csv", "batch_size": 8192, "in_flight": 4 })
        );
        let mut set = json!({ "batch_size": 100, "in_flight": 1 });
        apply_memory_policy(&mut set, policy);
        assert_eq!(set, json!({ "batch_size": 100, "in_flight": 1 }));
    }
}
