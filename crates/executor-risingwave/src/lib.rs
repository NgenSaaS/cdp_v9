//! `RisingWave` streaming executor (E11-5): a pipeline becomes a source, a
//! materialized view and optionally a sink in `RisingWave`, which keeps them
//! up to date as messages arrive.
//!
//! This executor does not run rows itself. [`compile`] turns the document
//! into SQL statements; [`Deployment`] runs them (deploy, update, pause,
//! resume, drop) and reports status, over `RisingWave`'s `PostgreSQL` protocol.
//!
//! Supported: a `kafka` source with its columns declared in
//! `source.config.columns`; the transformations `filter`, `project`,
//! `derive`, `cast` and `aggregate` (count, sum, avg, min, max); a `kafka`
//! sink or none (the view is then read with a query). Anything else is
//! refused with `PLAT-RW-002` before `RisingWave` is contacted.
use pipeline_model::{Endpoint, Pipeline, Transformation};
use platform_core::Diagnostic;
use serde::Serialize;
use serde_json::Value;

fn problem(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code(code)
}

/// Column types a source may declare.
const TYPES: [&str; 11] = [
    "varchar",
    "int",
    "bigint",
    "smallint",
    "real",
    "double precision",
    "boolean",
    "numeric",
    "date",
    "timestamp",
    "timestamptz",
];

/// The SQL of one deployed pipeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Plan {
    pub source: String,
    pub view: String,
    pub sink: Option<String>,
    /// In creation order.
    pub create: Vec<String>,
    /// In removal order.
    pub drop: Vec<String>,
    /// The source's name, for pause and resume.
    pub source_name: String,
    pub view_name: String,
    pub sink_name: Option<String>,
}

fn identifier(name: &str, path: &str) -> Result<String, Diagnostic> {
    let ok = !name.is_empty()
        && name.len() <= 63
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.starts_with(|c: char| c.is_ascii_digit());
    if ok {
        Ok(name.to_owned())
    } else {
        Err(problem(
            "PLAT-RW-001",
            path,
            format!("{name:?} is not a plain identifier (letters, digits and _ only)"),
        ))
    }
}

fn quote(name: &str) -> String {
    format!("\"{name}\"")
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn value_literal(value: &Value, path: &str) -> Result<String, Diagnostic> {
    match value {
        Value::String(text) => Ok(literal(text)),
        Value::Number(number) => Ok(number.to_string()),
        Value::Bool(flag) => Ok(flag.to_string()),
        Value::Null => Ok("NULL".into()),
        _ => Err(problem(
            "PLAT-RW-002",
            path,
            "a filter value must be a scalar",
        )),
    }
}

fn expression(text: &str, path: &str) -> Result<String, Diagnostic> {
    if text.contains([';', '`']) || text.contains("--") || text.contains("/*") {
        return Err(problem(
            "PLAT-RW-002",
            path,
            "an expression passed to RisingWave may not hold ;, comments or backticks",
        ));
    }
    Ok(text.trim().to_owned())
}

fn argument<'a>(t: &'a Transformation, name: &str) -> Option<&'a Value> {
    Pipeline::transformation_argument(t, name)
}

fn text_argument<'a>(t: &'a Transformation, name: &str, path: &str) -> Result<&'a str, Diagnostic> {
    argument(t, name)
        .and_then(Value::as_str)
        .ok_or_else(|| problem("PLAT-RW-002", path, format!("{name} must be a string")))
}

/// The columns and the query so far.
struct Query {
    columns: Vec<String>,
    sql: String,
    /// Whether the rows can change after they are emitted (an aggregate).
    updating: bool,
    group_by: Vec<String>,
    depth: usize,
}

impl Query {
    fn wrap(&mut self, select: &str, tail: &str) {
        self.depth += 1;
        self.sql = format!(
            "SELECT {select} FROM ({}) AS t{}{tail}",
            self.sql, self.depth
        );
    }
}

fn apply_filter(query: &mut Query, t: &Transformation, at: &str) -> Result<(), Diagnostic> {
    let at = at.to_owned();
    let condition = if let Some(value) = ["expression", "condition"]
        .iter()
        .find_map(|name| argument(t, name))
    {
        expression(
            value
                .as_str()
                .ok_or_else(|| problem("PLAT-RW-002", &at, "the expression must be a string"))?,
            &at,
        )?
    } else {
        let predicate = argument(t, "predicate");
        let pick = |name: &str| argument(t, name).or_else(|| predicate.and_then(|p| p.get(name)));
        let field = pick("field")
            .and_then(Value::as_str)
            .ok_or_else(|| problem("PLAT-RW-002", &at, "filter needs a field"))?;
        if !query.columns.iter().any(|c| c == field) {
            return Err(problem("PLAT-RW-002", &at, format!("no column {field}")));
        }
        let operator = match pick("operator").and_then(Value::as_str).unwrap_or("equals") {
            "equals" => "=",
            "not_equals" => "<>",
            _ => {
                return Err(problem(
                    "PLAT-RW-002",
                    &at,
                    "supported operators: equals, not_equals",
                ));
            }
        };
        let value =
            pick("value").ok_or_else(|| problem("PLAT-RW-002", &at, "filter needs a value"))?;
        format!("{} {operator} {}", quote(field), value_literal(value, &at)?)
    };
    query.wrap("*", &format!(" WHERE ({condition})"));
    Ok(())
}

fn apply_project(query: &mut Query, t: &Transformation, at: &str) -> Result<(), Diagnostic> {
    let at = at.to_owned();
    let mapping = argument(t, "mapping")
        .and_then(Value::as_object)
        .ok_or_else(|| problem("PLAT-RW-002", &at, "project needs a mapping"))?;
    let keep = argument(t, "keep_input")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut select = Vec::new();
    let mut columns = if keep {
        query.columns.clone()
    } else {
        Vec::new()
    };
    if keep {
        select.push("*".to_owned());
    }
    for (target, source) in mapping {
        identifier(target, &at)?;
        let value = if let Some(column) = source.as_str() {
            if !query.columns.iter().any(|c| c == column) {
                return Err(problem("PLAT-RW-002", &at, format!("no column {column}")));
            }
            quote(column)
        } else if let Some(text) = source.get("expression").and_then(Value::as_str) {
            expression(text, &at)?
        } else if let Some(column) = source.get("source").and_then(Value::as_str) {
            quote(column)
        } else {
            return Err(problem(
                "PLAT-RW-002",
                &at,
                "name a source column or an expression",
            ));
        };
        select.push(format!("{value} AS {}", quote(target)));
        columns.push(target.clone());
    }
    query.wrap(&select.join(", "), "");
    query.columns = columns;
    Ok(())
}

fn apply_derive(query: &mut Query, t: &Transformation, at: &str) -> Result<(), Diagnostic> {
    let at = at.to_owned();
    let fields = argument(t, "fields")
        .and_then(Value::as_object)
        .ok_or_else(|| problem("PLAT-RW-002", &at, "derive needs fields"))?;
    let mut select = vec!["*".to_owned()];
    for (name, text) in fields {
        identifier(name, &at)?;
        if query.columns.contains(name) {
            return Err(problem(
                "PLAT-RW-002",
                &at,
                format!("{name} already exists; derive adds new columns, use project to replace"),
            ));
        }
        let text = text
            .as_str()
            .ok_or_else(|| problem("PLAT-RW-002", &at, "each field is an expression string"))?;
        select.push(format!("{} AS {}", expression(text, &at)?, quote(name)));
    }
    let added: Vec<String> = fields.keys().cloned().collect();
    query.wrap(&select.join(", "), "");
    query.columns.extend(added);
    Ok(())
}

fn apply_cast(query: &mut Query, t: &Transformation, at: &str) -> Result<(), Diagnostic> {
    let at = at.to_owned();
    let field = text_argument(t, "field", &at)?;
    let to = match text_argument(t, "to", &at)? {
        "string" => "varchar",
        "integer" => "bigint",
        "float" => "double precision",
        "boolean" => "boolean",
        "date" => "date",
        _ => {
            return Err(problem(
                "PLAT-RW-002",
                &at,
                "supported: string, integer, float, boolean, date",
            ));
        }
    };
    if !query.columns.iter().any(|c| c == field) {
        return Err(problem("PLAT-RW-002", &at, format!("no column {field}")));
    }
    let select: Vec<String> = query
        .columns
        .iter()
        .map(|c| {
            if c == field {
                format!("CAST({} AS {to}) AS {}", quote(c), quote(c))
            } else {
                quote(c)
            }
        })
        .collect();
    query.wrap(&select.join(", "), "");
    Ok(())
}

fn apply_aggregate(query: &mut Query, t: &Transformation, at: &str) -> Result<(), Diagnostic> {
    let at = at.to_owned();
    let group_by: Vec<String> = argument(t, "group_by")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    for column in &group_by {
        if !query.columns.contains(column) {
            return Err(problem("PLAT-RW-002", &at, format!("no column {column}")));
        }
    }
    let measures: Vec<(String, Value)> = match argument(t, "measures") {
        Some(Value::Array(list)) => list
            .iter()
            .filter_map(|m| Some((m.get("name")?.as_str()?.to_owned(), m.clone())))
            .collect(),
        Some(Value::Object(map)) => map.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        _ => Vec::new(),
    };
    if measures.is_empty() {
        return Err(problem("PLAT-RW-002", &at, "aggregate needs measures"));
    }
    let mut select: Vec<String> = group_by.iter().map(|g| quote(g)).collect();
    let mut columns = group_by.clone();
    for (name, measure) in &measures {
        identifier(name, &at)?;
        let function = measure
            .get("function")
            .and_then(Value::as_str)
            .ok_or_else(|| problem("PLAT-RW-002", &at, "a measure needs a function"))?;
        let field = measure.get("field").and_then(Value::as_str);
        let call = match (function, field) {
            ("count", None) => "count(*)".to_owned(),
            ("count" | "sum" | "avg" | "min" | "max", Some(field)) => {
                if !query.columns.iter().any(|c| c == field) {
                    return Err(problem("PLAT-RW-002", &at, format!("no column {field}")));
                }
                format!("{function}({})", quote(field))
            }
            _ => {
                return Err(problem(
                    "PLAT-RW-002",
                    &at,
                    "measures: count, or sum, avg, min, max with a field",
                ));
            }
        };
        select.push(format!("{call} AS {}", quote(name)));
        columns.push(name.clone());
    }
    let tail = if group_by.is_empty() {
        String::new()
    } else {
        format!(
            " GROUP BY {}",
            group_by
                .iter()
                .map(|g| quote(g))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    query.wrap(&select.join(", "), &tail);
    query.columns = columns;
    query.updating = true;
    query.group_by = group_by;
    Ok(())
}

fn apply(query: &mut Query, t: &Transformation, index: usize) -> Result<(), Diagnostic> {
    let at = format!("spec.transformations[{index}]");
    match t.kind.as_str() {
        "filter" => apply_filter(query, t, &at),
        "project" => apply_project(query, t, &at),
        "derive" => apply_derive(query, t, &at),
        "cast" => apply_cast(query, t, &at),
        "aggregate" => apply_aggregate(query, t, &at),
        other => Err(problem(
            "PLAT-RW-002",
            &at,
            format!(
                "the `RisingWave` executor supports filter, project, derive, cast and aggregate; {other} runs on the batch executors"
            ),
        )),
    }
}

fn brokers(endpoint: &str) -> String {
    literal(endpoint.trim_start_matches("kafka://"))
}

/// The `CREATE SOURCE` statement and the columns it declares.
fn source_statement(
    pipeline: &Pipeline,
    source_name: &str,
    source_url: &str,
) -> Result<(String, Vec<String>), Diagnostic> {
    let config = &pipeline.spec.source.config;
    let topic = config
        .get("topic")
        .and_then(Value::as_str)
        .ok_or_else(|| problem("PLAT-RW-001", "spec.source.config.topic", "give the topic"))?;
    let declared = config
        .get("columns")
        .and_then(Value::as_object)
        .filter(|c| !c.is_empty())
        .ok_or_else(|| {
            problem(
                "PLAT-RW-001",
                "spec.source.config.columns",
                "declare the columns as { name: type } so RisingWave can read the JSON",
            )
        })?;
    let mut columns = Vec::new();
    let mut definitions = Vec::new();
    for (column, kind) in declared {
        identifier(column, "spec.source.config.columns")?;
        let kind = kind.as_str().unwrap_or_default().to_ascii_lowercase();
        if !TYPES.contains(&kind.as_str()) {
            return Err(problem(
                "PLAT-RW-001",
                "spec.source.config.columns",
                format!(
                    "type {kind:?} of {column} is not one of {}",
                    TYPES.join(", ")
                ),
            ));
        }
        definitions.push(format!("{} {kind}", quote(column)));
        columns.push(column.clone());
    }
    let start = match config
        .get("start")
        .and_then(Value::as_str)
        .unwrap_or("first")
    {
        "first" => "earliest",
        "new" => "latest",
        _ => {
            return Err(problem(
                "PLAT-RW-001",
                "spec.source.config.start",
                "use first or new",
            ));
        }
    };
    let source = format!(
        "CREATE SOURCE IF NOT EXISTS {source_name} ({}) WITH (connector = 'kafka', topic = {}, properties.bootstrap.server = {}, scan.startup.mode = '{start}') FORMAT PLAIN ENCODE JSON",
        definitions.join(", "),
        literal(topic),
        brokers(source_url)
    );
    Ok((source, columns))
}

/// Compiles the pipeline. `source_url` and `sink_url` are the brokers *as
/// `RisingWave` reaches them* (secrets already resolved by the caller).
///
/// # Errors
/// `PLAT-RW-001` for a name or type that cannot be used in SQL and
/// `PLAT-RW-002` for what this executor does not support.
pub fn compile(
    pipeline: &Pipeline,
    source_url: &str,
    sink_url: Option<&str>,
) -> Result<Plan, Diagnostic> {
    let name: String = pipeline
        .metadata
        .name
        .as_str()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    let source_name = format!("cdp_{name}_src");
    let view_name = format!("cdp_{name}_mv");
    let spec = &pipeline.spec;
    if spec.source.connector != "kafka" {
        return Err(problem(
            "PLAT-RW-002",
            "spec.source.connector",
            "the RisingWave executor reads a kafka source",
        ));
    }
    let (source, columns) = source_statement(pipeline, &source_name, source_url)?;
    let mut query = Query {
        sql: format!("SELECT * FROM {source_name}"),
        columns,
        updating: false,
        group_by: Vec::new(),
        depth: 0,
    };
    for (index, t) in spec.transformations.iter().enumerate() {
        apply(&mut query, t, index)?;
    }
    let view = format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {view_name} AS {}",
        query.sql
    );
    let mut create = vec![source.clone(), view.clone()];
    let mut drop = vec![
        format!("DROP MATERIALIZED VIEW IF EXISTS {view_name}"),
        format!("DROP SOURCE IF EXISTS {source_name}"),
    ];
    let (sink, sink_name) = sink_statement(&spec.sink, sink_url, &view_name, &name, &query)?;
    if let (Some(sink), Some(sink_name)) = (&sink, &sink_name) {
        create.push(sink.clone());
        drop.insert(0, format!("DROP SINK IF EXISTS {sink_name}"));
    }
    Ok(Plan {
        source,
        view,
        sink,
        create,
        drop,
        source_name,
        view_name,
        sink_name,
    })
}

fn sink_statement(
    endpoint: &Endpoint,
    url: Option<&str>,
    view: &str,
    name: &str,
    query: &Query,
) -> Result<(Option<String>, Option<String>), Diagnostic> {
    // A file sink cannot be fed by a stream: those pipelines have no sink in
    // RisingWave and the view is read with a query.
    if endpoint.connector == "parquet" || endpoint.connector == "none" {
        return Ok((None, None));
    }
    if endpoint.connector != "kafka" {
        return Err(problem(
            "PLAT-RW-002",
            "spec.sink.connector",
            "the RisingWave executor writes a kafka sink, or use a parquet sink to keep the view only",
        ));
    }
    let topic = endpoint
        .config
        .get("topic")
        .and_then(Value::as_str)
        .ok_or_else(|| problem("PLAT-RW-001", "spec.sink.config.topic", "give the topic"))?;
    let url =
        url.ok_or_else(|| problem("PLAT-RW-001", "spec.sink.config.url", "give the brokers"))?;
    let sink_name = format!("cdp_{name}_sink");
    let format = if query.updating {
        if query.group_by.is_empty() {
            return Err(problem(
                "PLAT-RW-002",
                "spec.sink",
                "an aggregate without group_by changes one row; give group_by to write it to Kafka",
            ));
        }
        format!(
            ", primary_key = {}) FORMAT UPSERT ENCODE JSON",
            literal(&query.group_by.join(","))
        )
    } else {
        ") FORMAT PLAIN ENCODE JSON (force_append_only = 'true')".to_owned()
    };
    let sql = format!(
        "CREATE SINK IF NOT EXISTS {sink_name} FROM {view} WITH (connector = 'kafka', topic = {}, properties.bootstrap.server = {}{format}",
        literal(topic),
        brokers(url)
    );
    Ok((Some(sql), Some(sink_name)))
}

/// Where a pipeline stands in `RisingWave`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Status {
    pub source: bool,
    pub view: bool,
    pub sink: Option<bool>,
    /// Rows in the view now.
    pub rows: Option<i64>,
    /// `absent`, `partial` (some objects are missing), or `deployed`.
    pub state: String,
}

/// A connection to `RisingWave`.
pub struct Deployment {
    client: postgres::Client,
}

fn rw(error: &postgres::Error) -> Diagnostic {
    let detail = error
        .as_db_error()
        .map_or_else(|| error.to_string(), |d| d.message().to_owned());
    problem("PLAT-RW-003", "risingwave", detail)
}

impl Deployment {
    /// # Errors
    /// `PLAT-TLS-001` for a remote host without TLS, `PLAT-PG-001` when `RisingWave` cannot be reached.
    pub fn connect(url: &str) -> Result<Self, Diagnostic> {
        // The same TLS policy as every other PostgreSQL-protocol connection.
        connectors::pg::connect(url, &Value::Null).map(|(client, _)| Self { client })
    }

    /// Creates what is missing, in order.
    ///
    /// # Errors
    /// `PLAT-RW-003` when `RisingWave` refuses a statement.
    pub fn deploy(&mut self, plan: &Plan) -> Result<(), Diagnostic> {
        for statement in &plan.create {
            self.client.batch_execute(statement).map_err(|e| rw(&e))?;
        }
        Ok(())
    }

    /// Removes the pipeline's objects (the sink first). Nothing is left
    /// behind and a second call does nothing.
    ///
    /// # Errors
    /// `PLAT-RW-003` when `RisingWave` refuses a statement.
    pub fn remove(&mut self, plan: &Plan) -> Result<(), Diagnostic> {
        for statement in &plan.drop {
            self.client.batch_execute(statement).map_err(|e| rw(&e))?;
        }
        Ok(())
    }

    /// Replaces the deployed pipeline with the new definition. The view's
    /// state is rebuilt from the source, so it is recomputed from the topic.
    ///
    /// # Errors
    /// `PLAT-RW-003` when `RisingWave` refuses a statement.
    pub fn update(&mut self, old: &Plan, new: &Plan) -> Result<(), Diagnostic> {
        self.remove(old)?;
        self.deploy(new)
    }

    /// Stops reading the topic; the view keeps what it has.
    ///
    /// # Errors
    /// `PLAT-RW-003` when `RisingWave` refuses the change.
    pub fn pause(&mut self, plan: &Plan) -> Result<(), Diagnostic> {
        self.client
            .batch_execute(&format!(
                "ALTER SOURCE {} SET SOURCE_RATE_LIMIT TO 0",
                plan.source_name
            ))
            .map_err(|e| rw(&e))
    }

    /// # Errors
    /// `PLAT-RW-003` when `RisingWave` refuses the change.
    pub fn resume(&mut self, plan: &Plan) -> Result<(), Diagnostic> {
        self.client
            .batch_execute(&format!(
                "ALTER SOURCE {} SET SOURCE_RATE_LIMIT TO DEFAULT",
                plan.source_name
            ))
            .map_err(|e| rw(&e))
    }

    fn exists(&mut self, catalog: &str, name: &str) -> Result<bool, Diagnostic> {
        self.client
            .query_one(
                &format!("SELECT count(*) FROM rw_catalog.{catalog} WHERE name = $1"),
                &[&name],
            )
            .map(|row| row.get::<_, i64>(0) > 0)
            .map_err(|e| rw(&e))
    }

    /// # Errors
    /// `PLAT-RW-003` when `RisingWave` cannot be queried.
    pub fn status(&mut self, plan: &Plan) -> Result<Status, Diagnostic> {
        let source = self.exists("rw_sources", &plan.source_name)?;
        let view = self.exists("rw_materialized_views", &plan.view_name)?;
        let sink = match &plan.sink_name {
            Some(name) => Some(self.exists("rw_sinks", name)?),
            None => None,
        };
        let rows = if view {
            self.client
                .query_one(&format!("SELECT count(*) FROM {}", plan.view_name), &[])
                .ok()
                .map(|row| row.get::<_, i64>(0))
        } else {
            None
        };
        let all = source && view && sink.unwrap_or(true);
        let none = !source && !view && !sink.unwrap_or(false);
        Ok(Status {
            source,
            view,
            sink,
            rows,
            state: if all {
                "deployed"
            } else if none {
                "absent"
            } else {
                "partial"
            }
            .into(),
        })
    }

    /// Runs a read-only query against the view and returns the rows as text
    /// (for tests and for `streaming query`).
    ///
    /// # Errors
    /// `PLAT-RW-003` when the query fails.
    pub fn query(&mut self, sql: &str) -> Result<Vec<Vec<String>>, Diagnostic> {
        let rows = self.client.simple_query(sql).map_err(|e| rw(&e))?;
        Ok(rows
            .into_iter()
            .filter_map(|message| match message {
                postgres::SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|i| row.get(i).unwrap_or("").to_owned())
                        .collect(),
                ),
                _ => None,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pipeline(extra: &str, sink: &str) -> Pipeline {
        let yaml = format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: Orders-Live }}
spec:
  lifecycle: continuous
  execution: streaming
  source:
    connector: kafka
    config:
      url: kafka:29092
      topic: orders
      columns: {{ id: bigint, status: varchar, amount: double precision }}
{extra}  sink: {sink}
"
        );
        Pipeline::parse_yaml(&yaml).expect("the test document is valid")
    }

    const KAFKA_SINK: &str = "{ connector: kafka, config: { url: 'kafka:29092', topic: out } }";

    #[test]
    fn a_filter_and_a_projection_become_a_view_over_a_source() {
        let p = pipeline(
            "  transformations:
    - { type: filter, predicate: { field: status, operator: equals, value: PAID } }
    - { type: project, mapping: { id: id, total: { expression: 'amount * 2' } } }
",
            KAFKA_SINK,
        );
        let plan = compile(&p, "kafka:29092", Some("kafka:29092")).unwrap();
        assert_eq!(plan.source_name, "cdp_orders_live_src");
        assert!(plan.source.contains("connector = 'kafka'"));
        assert!(plan.source.contains("\"amount\" double precision"));
        assert!(plan.view.contains("WHERE (\"status\" = 'PAID')"));
        assert!(plan.view.contains("amount * 2 AS \"total\""));
        let sink = plan.sink.unwrap();
        assert!(sink.contains("FORMAT PLAIN ENCODE JSON (force_append_only = 'true')"));
        assert_eq!(plan.create.len(), 3);
        assert!(plan.drop[0].starts_with("DROP SINK"));
        assert!(plan.drop[2].starts_with("DROP SOURCE"));
    }

    #[test]
    fn an_aggregate_writes_an_upsert_sink_keyed_by_its_groups() {
        let p = pipeline(
            "  transformations:
    - type: aggregate
      group_by: [status]
      measures:
        - { name: orders, function: count }
        - { name: revenue, function: sum, field: amount }
",
            KAFKA_SINK,
        );
        let plan = compile(&p, "kafka:29092", Some("kafka:29092")).unwrap();
        assert!(plan.view.contains("count(*) AS \"orders\""));
        assert!(plan.view.contains("sum(\"amount\") AS \"revenue\""));
        assert!(plan.view.contains("GROUP BY \"status\""));
        assert!(
            plan.sink
                .unwrap()
                .contains("primary_key = 'status') FORMAT UPSERT ENCODE JSON")
        );
    }

    #[test]
    fn what_cannot_run_in_risingwave_is_refused_before_it_is_contacted() {
        let join = pipeline(
            "  transformations:
    - { type: sort, by: [id] }
",
            KAFKA_SINK,
        );
        let error = compile(&join, "k:1", Some("k:1")).unwrap_err();
        assert_eq!(error.code.as_str(), "PLAT-RW-002");
        let no_columns = {
            let mut p = pipeline("", KAFKA_SINK);
            p.spec.source.config = serde_json::json!({ "topic": "t" });
            p
        };
        assert_eq!(
            compile(&no_columns, "k:1", Some("k:1"))
                .unwrap_err()
                .code
                .as_str(),
            "PLAT-RW-001"
        );
        let injection = pipeline(
            "  transformations:
    - { type: filter, expression: \"status = 'A'; DROP TABLE x\" }
",
            KAFKA_SINK,
        );
        assert_eq!(
            compile(&injection, "k:1", Some("k:1"))
                .unwrap_err()
                .code
                .as_str(),
            "PLAT-RW-002"
        );
        let bad_type = {
            let mut p = pipeline("", KAFKA_SINK);
            p.spec.source.config =
                serde_json::json!({ "topic": "t", "columns": { "a": "text); DROP" } });
            p
        };
        assert_eq!(
            compile(&bad_type, "k:1", Some("k:1"))
                .unwrap_err()
                .code
                .as_str(),
            "PLAT-RW-001"
        );
    }

    #[test]
    fn a_view_only_pipeline_has_no_sink() {
        let p = pipeline(
            "",
            "{ connector: parquet, config: { path: /tmp/x.parquet } }",
        );
        let plan = compile(&p, "kafka:29092", None).unwrap();
        assert!(plan.sink.is_none());
        assert_eq!(plan.create.len(), 2);
    }
}
