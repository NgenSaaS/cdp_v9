use connectors::files::{CsvBatchReader, JsonBatchReader, ReadStats};
use data_batch::arrow::record_batch::RecordBatch;
use executor_native::arrow_ops::StreamingTransform;
use executor_native::operators_for_plan;
use pipeline_model::Pipeline;
use platform_core::Diagnostic;
use postgres::{Client, NoTls};
use serde_json::Value;
use std::fmt::Write;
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
        statistics: planner::PlanStatistics::default(),
        policy: planner::PlanPolicy::default(),
    })
    .map_err(|error| vec![error])?;
    Ok(Planned { pipeline, ir, plan })
}

pub mod explain;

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
    let planned = plan_yaml(input)?;
    let (stats, rows_out) = execute(&planned, |_| Ok(())).map_err(|error| vec![error])?;
    Ok(DryRunReport {
        rows_read: count(stats.records_read),
        rows_after_transform: rows_out,
        ir_nodes: planned.ir.nodes.len(),
    })
}

/// Executes a planned Lean CSV/JSON pipeline and commits its rows to `PostgreSQL`
/// in one transaction, streaming batch by batch (E1-5).
pub fn run_yaml(input: &str) -> Result<RunReport, Vec<Diagnostic>> {
    let planned = plan_yaml(input)?;
    let mut sink = PostgresSink::new(&planned.pipeline).map_err(|error| vec![error])?;
    let (stats, rows_out) =
        execute(&planned, |batch| sink.write(batch)).map_err(|error| vec![error])?;
    sink.commit().map_err(|error| vec![error])?;
    Ok(RunReport {
        rows_read: count(stats.records_read),
        rows_written: rows_out,
        ir_nodes: planned.ir.nodes.len(),
    })
}

fn count(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// A source connector producing Arrow batches.
pub enum SourceReader {
    Csv(CsvBatchReader),
    Json(JsonBatchReader),
}

impl SourceReader {
    /// Opens the pipeline's source.
    ///
    /// # Errors
    /// Returns a diagnostic for an unsupported connector or unreadable input.
    pub fn open(pipeline: &Pipeline) -> Result<Self, Diagnostic> {
        let path = config_string(&pipeline.spec.source, "path")?;
        let config = &pipeline.spec.source.config;
        match pipeline.spec.source.connector.as_str() {
            "csv" => CsvBatchReader::open(Path::new(&path), config).map(Self::Csv),
            "json" => JsonBatchReader::open(Path::new(&path), config).map(Self::Json),
            other => Err(Diagnostic::invalid(
                "spec.source.connector",
                format!("unsupported source {other}"),
            )),
        }
    }

    #[must_use]
    pub fn stats(&self) -> ReadStats {
        match self {
            Self::Csv(reader) => reader.stats(),
            Self::Json(reader) => reader.stats(),
        }
    }
}

impl Iterator for SourceReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Csv(reader) => reader.next(),
            Self::Json(reader) => reader.next(),
        }
    }
}

/// Streams the source through the plan's operators into `sink`.
/// Returns the source counters and the number of rows handed to the sink.
fn execute(
    planned: &Planned,
    mut sink: impl FnMut(&RecordBatch) -> Result<(), Diagnostic>,
) -> Result<(ReadStats, usize), Diagnostic> {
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
    Ok((source.stats(), rows_out))
}

/// Reads a string config value, resolving `secret://` references through the
/// environment provider. The value is exposed only at the connector boundary.
fn config_string(endpoint: &pipeline_model::Endpoint, key: &str) -> Result<String, Diagnostic> {
    endpoint
        .config_value(key, &platform_core::EnvironmentSecretProvider)
        .map(|value| value.expose_for_connector().to_owned())
}
fn safe_sql_identifier(identifier: &str) -> Result<&str, Diagnostic> {
    if identifier
        .split('.')
        .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
    {
        Ok(identifier)
    } else {
        Err(Diagnostic::invalid(
            "postgresql identifier",
            "must contain only ASCII letters, digits, underscores, and optional schema separators",
        ))
    }
}

fn pg_error(code: &str, error: impl std::fmt::Display, remediation: &str) -> Diagnostic {
    Diagnostic {
        kind: platform_core::DiagnosticKind::Connector,
        severity: platform_core::DiagnosticSeverity::Error,
        code: code.into(),
        message: error.to_string(),
        path: None,
        remediation: Some(remediation.into()),
    }
}

/// Writes batches to `PostgreSQL` inside one transaction. The connection is
/// opened on the first non-empty batch; nothing is written when no rows arrive.
struct PostgresSink {
    table: String,
    url: String,
    keys: Vec<String>,
    state: Option<(Client, postgres::Statement, Vec<String>)>,
}

impl PostgresSink {
    fn new(pipeline: &Pipeline) -> Result<Self, Diagnostic> {
        let table = safe_sql_identifier(&config_string(&pipeline.spec.sink, "table")?)?.to_owned();
        let url = config_string(&pipeline.spec.sink, "url")?;
        let keys = pipeline
            .spec
            .sink
            .config
            .get("keys")
            .and_then(Value::as_array)
            .map_or_else(Vec::new, |keys| {
                keys.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            });
        Ok(Self {
            table,
            url,
            keys,
            state: None,
        })
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let columns: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        if self.state.is_none() {
            let keys: Vec<&str> = self.keys.iter().map(String::as_str).collect();
            validate_sink_columns(&columns, &keys)?;
            if columns.is_empty() {
                return Ok(());
            }
            let query = upsert_query(&self.table, &columns, &keys)?;
            let mut client = Client::connect(&self.url, NoTls).map_err(|error| Diagnostic {
                path: Some("spec.sink.config.url".into()),
                ..pg_error(
                    "PLAT-PG-001",
                    error,
                    "verify PostgreSQL is reachable and the connection URL is valid",
                )
            })?;
            let remediation = "verify the sink schema, credentials, and write permissions";
            client
                .batch_execute("BEGIN")
                .map_err(|e| pg_error("PLAT-PG-002", e, remediation))?;
            let statement = client
                .prepare(&query)
                .map_err(|e| pg_error("PLAT-PG-002", e, remediation))?;
            self.state = Some((client, statement, columns.clone()));
        }
        let Some((client, statement, expected)) = self.state.as_mut() else {
            return Ok(());
        };
        if *expected != columns {
            return Err(Diagnostic::invalid(
                "sink schema",
                "every batch must have the same columns before writing to PostgreSQL",
            ));
        }
        for row in data_batch::rows::batch_to_rows(batch)? {
            let values: Vec<Option<String>> = expected
                .iter()
                .map(|c| row.get(c).and_then(value_text))
                .collect();
            let params: Vec<&(dyn postgres::types::ToSql + Sync)> = values
                .iter()
                .map(|v| v as &(dyn postgres::types::ToSql + Sync))
                .collect();
            client.execute(statement, &params).map_err(|e| {
                pg_error(
                    "PLAT-PG-002",
                    e,
                    "verify the sink schema, credentials, and write permissions",
                )
            })?;
        }
        Ok(())
    }

    fn commit(self) -> Result<(), Diagnostic> {
        if let Some((mut client, _, _)) = self.state {
            client.batch_execute("COMMIT").map_err(|e| {
                pg_error(
                    "PLAT-PG-002",
                    e,
                    "the transaction was rolled back; rerun the pipeline",
                )
            })?;
        }
        Ok(())
    }
}

fn upsert_query(table: &str, columns: &[String], keys: &[&str]) -> Result<String, Diagnostic> {
    let marks = (1..=columns.len())
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut query = format!(
        "INSERT INTO {table} ({}) VALUES ({marks})",
        columns.join(", ")
    );
    if !keys.is_empty() {
        let updates = columns
            .iter()
            .filter(|column| !keys.contains(&column.as_str()))
            .map(|column| format!("{column} = EXCLUDED.{column}"))
            .collect::<Vec<_>>();
        write!(
            query,
            " ON CONFLICT ({}) DO {}",
            keys.join(", "),
            if updates.is_empty() {
                "NOTHING".into()
            } else {
                format!("UPDATE SET {}", updates.join(", "))
            }
        )
        .map_err(|error| Diagnostic::invalid("postgresql.query", error.to_string()))?;
    }
    Ok(query)
}

fn validate_sink_columns(columns: &[String], keys: &[&str]) -> Result<(), Diagnostic> {
    for column in columns {
        safe_sql_identifier(column)?;
    }
    for key in keys {
        safe_sql_identifier(key)?;
        if !columns.iter().any(|column| column == key) {
            return Err(Diagnostic::invalid(
                "spec.sink.config.keys",
                format!("key '{key}' is not present in the input schema"),
            ));
        }
    }
    Ok(())
}

/// Text parameter for a value; JSON null becomes SQL NULL.
fn value_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(value) => Some(value.clone()),
        other => Some(other.to_string()),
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
    fn protects_sql_identifiers() {
        assert!(safe_sql_identifier("people;drop table x").is_err());
        assert_eq!(
            safe_sql_identifier("public.people").unwrap(),
            "public.people"
        );
    }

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
    fn sink_checks_keys_and_maps_nulls() {
        let columns = vec!["id".into(), "name".into()];
        let error = validate_sink_columns(&columns, &["missing"]).unwrap_err();
        assert_eq!(error.path.as_deref(), Some("spec.sink.config.keys"));
        assert!(validate_sink_columns(&["bad;col".into()], &[]).is_err());
        assert_eq!(value_text(&Value::Null), None);
        assert_eq!(value_text(&serde_json::json!(7)).as_deref(), Some("7"));
        assert_eq!(
            upsert_query("people", &columns, &["id"]).unwrap(),
            "INSERT INTO people (id, name) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"
        );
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
