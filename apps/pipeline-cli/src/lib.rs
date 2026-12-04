use executor_native::{Row, execute_plan_on_rows};
use pipeline_model::Pipeline;
use platform_core::Diagnostic;
use postgres::{Client, NoTls};
use serde_json::Value;
use std::collections::BTreeSet;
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
        override_executor: None,
        statistics: planner::PlanStatistics::default(),
        policy: planner::PlanPolicy::default(),
    })
    .map_err(|error| vec![error])?;
    Ok(Planned { pipeline, ir, plan })
}

/// Compiles and plans without contacting source or sink connectors.
/// Prints the canonical IR and the physical plan as JSON.
pub fn explain_yaml(input: &str) -> Result<String, Vec<Diagnostic>> {
    let planned = plan_yaml(input)?;
    serde_json::to_string_pretty(&serde_json::json!({
        "ir": planned.ir,
        "plan": planned.plan,
    }))
    .map_err(|error| vec![Diagnostic::invalid("explain", error.to_string())])
}

/// Reads and transforms input according to the plan, without a sink effect.
pub fn dry_run_yaml(input: &str) -> Result<DryRunReport, Vec<Diagnostic>> {
    let planned = plan_yaml(input)?;
    let rows = read_source(&planned.pipeline).map_err(|error| vec![error])?;
    let rows_read = rows.len();
    let rows = execute_plan_on_rows(rows, &planned.plan).map_err(|error| vec![error])?;
    Ok(DryRunReport {
        rows_read,
        rows_after_transform: rows.len(),
        ir_nodes: planned.ir.nodes.len(),
    })
}

/// Executes a planned Lean CSV/JSON pipeline and commits its rows to `PostgreSQL`.
pub fn run_yaml(input: &str) -> Result<RunReport, Vec<Diagnostic>> {
    let planned = plan_yaml(input)?;
    let rows = read_source(&planned.pipeline).map_err(|error| vec![error])?;
    let rows_read = rows.len();
    let rows = execute_plan_on_rows(rows, &planned.plan).map_err(|error| vec![error])?;
    write_postgres(&planned.pipeline, &rows).map_err(|error| vec![error])?;
    Ok(RunReport {
        rows_read,
        rows_written: rows.len(),
        ir_nodes: planned.ir.nodes.len(),
    })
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

fn read_source(pipeline: &Pipeline) -> Result<Vec<Row>, Diagnostic> {
    let path = config_string(&pipeline.spec.source, "path")?;
    match pipeline.spec.source.connector.as_str() {
        "csv" => read_csv(Path::new(&path), &pipeline.spec.source.config),
        "json" => read_json(Path::new(&path), &pipeline.spec.source.config),
        other => Err(Diagnostic::invalid(
            "spec.source.connector",
            format!("unsupported source {other}"),
        )),
    }
}

fn read_csv(path: &Path, config: &Value) -> Result<Vec<Row>, Diagnostic> {
    let has_headers = match config.get("has_headers") {
        Some(value) => value
            .as_bool()
            .ok_or_else(|| Diagnostic::invalid("csv.has_headers", "must be a boolean"))?,
        None => true,
    };
    let delimiter = config
        .get("delimiter")
        .map(parse_delimiter)
        .transpose()?
        .unwrap_or(b',');
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(has_headers)
        .delimiter(delimiter)
        .from_path(path)
        .map_err(|error| Diagnostic::invalid("csv.path", error.to_string()))?;
    let headers = if has_headers {
        reader
            .headers()
            .map_err(|error| Diagnostic::invalid("csv.headers", error.to_string()))?
            .clone()
    } else {
        csv::StringRecord::new()
    };
    if has_headers && headers.iter().collect::<BTreeSet<_>>().len() != headers.len() {
        return Err(Diagnostic::invalid(
            "csv.headers",
            "header names must be unique",
        ));
    }
    reader
        .records()
        .map(|record| {
            let record =
                record.map_err(|error| Diagnostic::invalid("csv.record", error.to_string()))?;
            let keys: Vec<String> = if has_headers {
                headers.iter().map(str::to_owned).collect()
            } else {
                (1..=record.len())
                    .map(|index| format!("column_{index}"))
                    .collect()
            };
            Ok(keys
                .iter()
                .zip(record.iter())
                .map(|(key, value)| (key.clone(), Value::String(value.to_owned())))
                .collect())
        })
        .collect()
}

fn parse_delimiter(value: &Value) -> Result<u8, Diagnostic> {
    let text = value
        .as_str()
        .ok_or_else(|| Diagnostic::invalid("csv.delimiter", "must be one ASCII character"))?;
    if text.len() != 1 || !text.is_ascii() {
        return Err(Diagnostic::invalid(
            "csv.delimiter",
            "must be one ASCII character",
        ));
    }
    Ok(text.as_bytes()[0])
}

fn read_json(path: &Path, config: &Value) -> Result<Vec<Row>, Diagnostic> {
    let bytes =
        std::fs::read(path).map_err(|error| Diagnostic::invalid("json.path", error.to_string()))?;
    let max_bytes = config
        .get("max_bytes")
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| Diagnostic::invalid("json.max_bytes", "must be an unsigned integer"))
        })
        .transpose()?;
    if let Some(limit) = max_bytes
        && bytes.len() as u64 > limit
    {
        return Err(Diagnostic::invalid(
            "json.max_bytes",
            "input exceeds configured maximum size",
        ));
    }
    let input = String::from_utf8(bytes)
        .map_err(|error| Diagnostic::invalid("json.encoding", error.to_string()))?;
    let projection = json_projection(config)?;
    let values: Vec<Value> = if input.trim_start().starts_with('[') {
        serde_json::from_str(&input)
            .map_err(|error| Diagnostic::invalid("json", error.to_string()))?
    } else {
        input
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                serde_json::from_str(line)
                    .map_err(|error| Diagnostic::invalid("jsonl", error.to_string()))
            })
            .collect::<Result<_, _>>()?
    };
    values
        .into_iter()
        .map(|value| {
            value
                .as_object()
                .cloned()
                .map(|object| project_json_object(object, projection.as_deref()))
                .ok_or_else(|| Diagnostic::invalid("json", "each record must be an object"))
        })
        .collect()
}

fn json_projection(config: &Value) -> Result<Option<Vec<String>>, Diagnostic> {
    config
        .get("fields")
        .map(|value| {
            value
                .as_array()
                .ok_or_else(|| Diagnostic::invalid("json.fields", "must be an array of strings"))?
                .iter()
                .map(|field| {
                    field.as_str().map(str::to_owned).ok_or_else(|| {
                        Diagnostic::invalid("json.fields", "must be an array of strings")
                    })
                })
                .collect()
        })
        .transpose()
}

fn project_json_object(
    object: serde_json::Map<String, Value>,
    projection: Option<&[String]>,
) -> Row {
    match projection {
        Some(fields) => fields
            .iter()
            .filter_map(|field| {
                object
                    .get(field)
                    .cloned()
                    .map(|value| (field.clone(), value))
            })
            .collect(),
        None => object.into_iter().collect(),
    }
}

fn write_postgres(pipeline: &Pipeline, rows: &[Row]) -> Result<(), Diagnostic> {
    if rows.is_empty() {
        return Ok(());
    }
    let table = safe_sql_identifier(&config_string(&pipeline.spec.sink, "table")?)?.to_owned();
    let url = config_string(&pipeline.spec.sink, "url")?;
    let keys = pipeline
        .spec
        .sink
        .config
        .get("keys")
        .and_then(Value::as_array)
        .map_or_else(Vec::new, |keys| {
            keys.iter().filter_map(Value::as_str).collect::<Vec<_>>()
        });
    let columns = rows[0].keys().cloned().collect::<Vec<_>>();
    validate_sink_rows(rows, &columns, &keys)?;
    if columns.is_empty() {
        return Ok(());
    }
    let marks = (1..=columns.len())
        .map(|index| format!("${index}"))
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
    let mut client = Client::connect(&url, NoTls).map_err(|error| Diagnostic {
        kind: platform_core::DiagnosticKind::Connector,
        severity: platform_core::DiagnosticSeverity::Error,
        code: "PLAT-PG-001".into(),
        message: error.to_string(),
        path: Some("spec.sink.config.url".into()),
        remediation: Some("verify PostgreSQL is reachable and the connection URL is valid".into()),
    })?;
    let mut transaction = client
        .transaction()
        .map_err(|error| Diagnostic::invalid("postgresql.transaction", error.to_string()))?;
    for row in rows {
        let values = columns
            .iter()
            .map(|column| row.get(column).map_or_else(String::new, value_text))
            .collect::<Vec<_>>();
        let params = values
            .iter()
            .map(|value| value as &(dyn postgres::types::ToSql + Sync))
            .collect::<Vec<_>>();
        transaction
            .execute(&query, &params)
            .map_err(|error| Diagnostic {
                kind: platform_core::DiagnosticKind::Connector,
                severity: platform_core::DiagnosticSeverity::Error,
                code: "PLAT-PG-002".into(),
                message: error.to_string(),
                path: None,
                remediation: Some(
                    "verify the sink schema, credentials, and write permissions".into(),
                ),
            })?;
    }
    transaction
        .commit()
        .map_err(|error| Diagnostic::invalid("postgresql.commit", error.to_string()))?;
    Ok(())
}

fn validate_sink_rows(rows: &[Row], columns: &[String], keys: &[&str]) -> Result<(), Diagnostic> {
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
    for (index, row) in rows.iter().enumerate() {
        if row.len() != columns.len() || columns.iter().any(|column| !row.contains_key(column)) {
            return Err(Diagnostic::invalid(
                format!("sink.rows[{index}]"),
                "all rows must have the same fields before writing to PostgreSQL",
            ));
        }
    }
    Ok(())
}

fn value_text(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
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
            execute_plan_on_rows(rows.clone(), &planned.plan)
                .unwrap()
                .len(),
            1
        );

        // Changing the plan changes the result even though the spec is unchanged.
        let mut plan = planned.plan.clone();
        plan.operators.clear();
        assert_eq!(execute_plan_on_rows(rows.clone(), &plan).unwrap().len(), 2);
        plan.executor = planner::ExecutorKind::DataFusion;
        assert_eq!(
            execute_plan_on_rows(rows, &plan).unwrap_err().code,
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
    fn csv_options_support_delimiters_and_headerless_input() {
        let path = std::env::temp_dir().join(format!("platform-csv-{}.csv", std::process::id()));
        std::fs::write(&path, "ada;42\n").unwrap();
        let rows = read_csv(
            &path,
            &serde_json::json!({"delimiter": ";", "has_headers": false}),
        )
        .unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(rows[0]["column_1"], "ada");
        assert_eq!(rows[0]["column_2"], "42");
    }

    #[test]
    fn rejects_invalid_csv_delimiter() {
        let error = parse_delimiter(&Value::String("::".into())).unwrap_err();
        assert_eq!(error.path.as_deref(), Some("csv.delimiter"));
    }

    #[test]
    fn json_reader_enforces_size_and_projects_fields() {
        let path = std::env::temp_dir().join(format!("platform-json-{}.jsonl", std::process::id()));
        std::fs::write(&path, "{\"name\":\"Ada\",\"age\":42}\n").unwrap();
        let rows = read_json(
            &path,
            &serde_json::json!({"fields": ["name"], "max_bytes": 100}),
        )
        .unwrap();
        let error = read_json(&path, &serde_json::json!({"max_bytes": 1})).unwrap_err();
        std::fs::remove_file(path).unwrap();
        assert_eq!(rows[0].len(), 1);
        assert_eq!(rows[0]["name"], "Ada");
        assert_eq!(error.path.as_deref(), Some("json.max_bytes"));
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
    fn rejects_inconsistent_sink_batches_before_connecting() {
        let rows = vec![
            Row::from([("id".into(), 1.into()), ("name".into(), "Ada".into())]),
            Row::from([("id".into(), 2.into())]),
        ];
        let columns = vec!["id".into(), "name".into()];
        let error = validate_sink_rows(&rows, &columns, &["missing"]).unwrap_err();
        assert_eq!(error.path.as_deref(), Some("spec.sink.config.keys"));
        let error = validate_sink_rows(&rows, &columns, &["id"]).unwrap_err();
        assert_eq!(error.path.as_deref(), Some("sink.rows[1]"));
    }
}
