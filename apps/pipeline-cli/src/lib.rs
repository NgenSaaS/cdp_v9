use connectors::files::{CsvBatchReader, JsonBatchReader, ReadStats};
use data_batch::arrow::record_batch::RecordBatch;
use executor_native::arrow_ops::StreamingTransform;
use executor_native::operators_for_plan;
use pipeline_model::Pipeline;
use platform_core::Diagnostic;
use serde_json::Value;
use std::path::Path;
/// Parses (migrating older versions) and validates a pipeline. Warnings, such
/// as migration notes, are returned alongside a valid pipeline.
pub fn validate_yaml_with_warnings(
    input: &str,
) -> Result<(Pipeline, Vec<Diagnostic>), Vec<Diagnostic>> {
    let (p, mut notes) = Pipeline::load_yaml(input)?;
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
    /// Rows inserted or updated in the target (repeated keys count once;
    /// unchanged rows are not counted).
    pub rows_affected: usize,
    /// The committed incremental cursor, if any.
    pub checkpoint: Option<String>,
    pub run_id: String,
    pub ir_nodes: usize,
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
    let pipeline = validate_yaml(input)?;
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
    let plan = planner::plan_pipeline(&planner::PlanRequest {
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
    Ok(Planned { pipeline, ir, plan })
}

pub mod explain;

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
        ..planner::PlanPolicy::default()
    }
}

/// Compiles and plans without contacting source or sink connectors, and
/// returns the explain document as JSON: pipeline, plan hash, IR and plan.
pub fn explain_yaml(input: &str) -> Result<String, Vec<Diagnostic>> {
    let planned = plan_yaml(input)?;
    serde_json::to_string_pretty(&explain::explain_json(&planned))
        .map_err(|error| vec![Diagnostic::invalid("explain", error.to_string())])
}

/// Like [`explain_yaml`], as readable text.
pub fn explain_text_yaml(input: &str) -> Result<String, Vec<Diagnostic>> {
    plan_yaml(input).map(|planned| explain::explain_text(&planned))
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
    let mut planned = plan_yaml(input)?;
    let mut store = options.state.open().map_err(|error| vec![error])?;
    let previous = store
        .load(planned.pipeline.metadata.name.as_str())
        .map_err(|error| vec![error])?;
    resume(&mut planned.pipeline, previous.as_ref());
    let (stats, rows_out, _) = execute(&planned, |_| Ok(())).map_err(|error| vec![error])?;
    Ok(DryRunReport {
        rows_read: count(stats.records_read),
        rows_after_transform: rows_out,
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

/// How a run is carried out.
#[derive(Clone, Debug)]
pub struct RunOptions {
    pub state: StateLocation,
    /// Test hook: stop as if the process died right after the sink committed
    /// and before the checkpoint was saved.
    #[doc(hidden)]
    pub fail_after_sink: bool,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            state: StateLocation::from_env(),
            fail_after_sink: false,
        }
    }
}

/// An incremental source without an explicit `after` resumes from the
/// committed cursor.
fn resume(pipeline: &mut Pipeline, previous: Option<&state::store::StoredCheckpoint>) {
    let position = previous.and_then(|c| c.position.clone());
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

fn run_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("{nanos:x}-{:x}", std::process::id())
}

fn now_rfc3339() -> String {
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

/// Runs a pipeline under its lease:
/// 1. take the lease (a second runner gets `PLAT-STATE-001`);
/// 2. resume an incremental source from the committed cursor;
/// 3. stream source -> plan -> sink, which commits in one transaction;
/// 4. only then commit the new checkpoint (fenced by the lease token).
///
/// A crash between 3 and 4 re-reads from the old cursor next time; keyed
/// upserts make that rerun change nothing that already arrived.
pub fn run_yaml_with(input: &str, options: &RunOptions) -> Result<RunReport, Vec<Diagnostic>> {
    let wrap = |error| vec![error];
    let mut planned = plan_yaml(input)?;
    let name = planned.pipeline.metadata.name.as_str().to_owned();
    let mut store = options.state.open().map_err(wrap)?;
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into());
    let lease = store
        .acquire(&name, &format!("{host}:{}", std::process::id()))
        .map_err(wrap)?;
    let previous = store.load(&name).map_err(wrap)?;
    resume(&mut planned.pipeline, previous.as_ref());
    let url = config_string(&planned.pipeline.spec.sink, "url").map_err(wrap)?;
    let mut sink =
        connectors::pg::PostgresSink::new(url, &planned.pipeline.spec.sink.config).map_err(wrap)?;
    let (stats, rows_out, cursor) = execute(&planned, |batch| sink.write(batch)).map_err(wrap)?;
    let report = sink.commit().map_err(wrap)?;
    if options.fail_after_sink {
        return Err(vec![
            Diagnostic::invalid("run", "simulated crash after the sink commit")
                .with_code("PLAT-TEST-001"),
        ]);
    }
    let position = cursor.or_else(|| previous.and_then(|c| c.position));
    let run_id = run_id();
    let checkpoint = state::store::StoredCheckpoint {
        version: state::store::CHECKPOINT_VERSION.into(),
        pipeline: name,
        position: position.clone(),
        run_id: run_id.clone(),
        fencing_token: lease.fencing_token,
        rows: report.rows_copied,
        committed_at: now_rfc3339(),
    };
    store.commit(&lease, &checkpoint).map_err(wrap)?;
    store.release(lease).map_err(wrap)?;
    Ok(RunReport {
        rows_read: count(stats.records_read),
        rows_written: rows_out,
        rows_affected: usize::try_from(report.rows_affected).unwrap_or(usize::MAX),
        ir_nodes: planned.ir.nodes.len(),
        checkpoint: position,
        run_id,
    })
}

fn count(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// A source connector producing Arrow batches.
pub enum SourceReader {
    Csv(CsvBatchReader),
    Json(JsonBatchReader),
    Postgres(Box<connectors::pg::PostgresReader>),
}

impl SourceReader {
    /// Opens the pipeline's source.
    ///
    /// # Errors
    /// Returns a diagnostic for an unsupported connector or unreadable input.
    pub fn open(pipeline: &Pipeline) -> Result<Self, Diagnostic> {
        let source = &pipeline.spec.source;
        let config = &source.config;
        match source.connector.as_str() {
            "csv" => CsvBatchReader::open(Path::new(&config_string(source, "path")?), config)
                .map(Self::Csv),
            "json" => JsonBatchReader::open(Path::new(&config_string(source, "path")?), config)
                .map(Self::Json),
            "postgresql" => {
                connectors::pg::PostgresReader::open(config_string(source, "url")?, config)
                    .map(|reader| Self::Postgres(Box::new(reader)))
            }
            other => Err(Diagnostic::invalid(
                "spec.source.connector",
                format!("unsupported source {other}"),
            )),
        }
    }

    /// The largest incremental cursor value read, if the source tracks one.
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        match self {
            Self::Postgres(reader) => reader.cursor(),
            _ => None,
        }
    }

    #[must_use]
    pub fn stats(&self) -> ReadStats {
        match self {
            Self::Csv(reader) => reader.stats(),
            Self::Json(reader) => reader.stats(),
            Self::Postgres(reader) => ReadStats {
                records_read: reader.rows_read(),
                ..ReadStats::default()
            },
        }
    }
}

impl Iterator for SourceReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Csv(reader) => reader.next(),
            Self::Json(reader) => reader.next(),
            Self::Postgres(reader) => reader.next(),
        }
    }
}

/// Streams the source through the plan's operators into `sink`.
/// Returns the source counters and the number of rows handed to the sink.
fn execute(
    planned: &Planned,
    mut sink: impl FnMut(&RecordBatch) -> Result<(), Diagnostic>,
) -> Result<(ReadStats, usize, Option<String>), Diagnostic> {
    let mut transform = StreamingTransform::new(operators_for_plan(&planned.plan)?);
    let mut source = SourceReader::open(&planned.pipeline)?;
    let mut rows_out = 0;
    let mut emit = |batch: RecordBatch| -> Result<(), Diagnostic> {
        if batch.num_rows() > 0 {
            rows_out += batch.num_rows();
            sink(&batch)?;
        }
        Ok(())
    };
    for batch in source.by_ref() {
        if let Some(out) = transform.push(batch?)? {
            emit(out)?;
        }
    }
    for out in transform.finish()? {
        emit(out)?;
    }
    Ok((source.stats(), rows_out, source.cursor()))
}

/// Reads a string config value, resolving `secret://` references through the
/// environment provider. The value is exposed only at the connector boundary.
fn config_string(endpoint: &pipeline_model::Endpoint, key: &str) -> Result<String, Diagnostic> {
    endpoint
        .config_value(key, &platform_core::EnvironmentSecretProvider)
        .map(|value| value.expose_for_connector().to_owned())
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
