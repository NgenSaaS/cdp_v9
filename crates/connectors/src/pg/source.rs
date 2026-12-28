//! `PostgreSQL` source: cursor reads in batches, incremental and partitioned.
use super::codec::{Decoder, PgType, cursor_text};
use super::{connect, db_error, quote, table};
use data_batch::arrow::array::{ArrayRef, RecordBatch};
use data_batch::arrow::datatypes::{Field, Schema, SchemaRef};
use platform_core::Diagnostic;
use postgres::types::{FromSql, ToSql, Type};
use postgres::{Client, IsolationLevel};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// A raw binary value, decoded by [`Decoder`].
struct Raw<'a>(&'a [u8]);

impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw))
    }
    fn accepts(_: &Type) -> bool {
        true
    }
}

#[derive(Default)]
struct Shared {
    rows: u64,
    /// What each connection of the read is running, to cancel on the server when the run stops.
    cancels: Vec<postgres::CancelToken>,
    /// The last cursor value each reader saw (reads are ordered by the cursor).
    cursors: Vec<ArrayRef>,
}

/// One read: SQL, its text parameters, and the output layout.
#[derive(Clone)]
struct Query {
    sql: String,
    params: Vec<String>,
    types: Vec<PgType>,
    schema: SchemaRef,
    cursor_index: Option<usize>,
    batch_size: usize,
}

/// Streams a `PostgreSQL` table or query as record batches.
pub struct PostgresReader {
    /// Kept to cancel the read's queries on the server when the run stops (E37-7).
    url: String,
    config: Value,
    schema: SchemaRef,
    receiver: Receiver<Result<RecordBatch, Diagnostic>>,
    worker: Option<JoinHandle<()>>,
    shared: Arc<Mutex<Shared>>,
    partitions: usize,
}

fn invalid(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code("PLAT-SRC-001")
}

fn read_range(
    client: &mut Client,
    snapshot: Option<&str>,
    query: &Query,
    extra: &[String],
    sender: &SyncSender<Result<RecordBatch, Diagnostic>>,
    shared: &Mutex<Shared>,
) -> Result<(), Diagnostic> {
    let remediation = "check the source query and permissions";
    let mut tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
    if let Some(snapshot) = snapshot {
        tx.batch_execute(&format!(
            "SET TRANSACTION SNAPSHOT '{}'",
            snapshot.replace('\'', "''")
        ))
        .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
    }
    let values: Vec<&String> = query.params.iter().chain(extra).collect();
    let params: Vec<&(dyn ToSql + Sync)> =
        values.iter().map(|v| *v as &(dyn ToSql + Sync)).collect();
    let portal = tx
        .bind(query.sql.as_str(), &params)
        .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
    let fetch = i32::try_from(query.batch_size).unwrap_or(i32::MAX);
    let mut last_cursor: Option<ArrayRef> = None;
    loop {
        let rows = tx
            .query_portal(&portal, fetch)
            .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
        if rows.is_empty() {
            break;
        }
        let mut decoders = query
            .types
            .iter()
            .map(|t| Decoder::new(t, rows.len()))
            .collect::<Result<Vec<_>, _>>()?;
        for row in &rows {
            for (index, (decoder, pg)) in decoders.iter_mut().zip(&query.types).enumerate() {
                let raw: Option<Raw> = row
                    .try_get(index)
                    .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
                decoder.push(pg, raw.map(|r| r.0), query.schema.field(index).name())?;
            }
        }
        let columns: Vec<ArrayRef> = decoders.into_iter().map(Decoder::finish).collect();
        if let Some(index) = query.cursor_index {
            let column = &columns[index];
            last_cursor = Some(column.slice(column.len() - 1, 1));
        }
        let batch = RecordBatch::try_new(query.schema.clone(), columns)
            .map_err(|e| data_batch::arrow_error("postgresql source", &e))?;
        if let Ok(mut shared) = shared.lock() {
            shared.rows += batch.num_rows() as u64;
        }
        if sender.send(Ok(batch)).is_err() {
            return Ok(()); // the consumer stopped
        }
    }
    drop(portal);
    tx.commit()
        .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
    if let (Some(cursor), Ok(mut shared)) = (last_cursor, shared.lock()) {
        shared.cursors.push(cursor);
    }
    Ok(())
}

/// The source's columns as selected, typed and named.
struct Layout {
    /// `(name, server type name)` of every column the base query returns.
    available: Vec<(String, String)>,
    select: Vec<String>,
    fields: Vec<Field>,
    types: Vec<PgType>,
    chosen: Vec<String>,
}

impl Layout {
    fn new(statement: &postgres::Statement, config: &Value) -> Result<Self, Diagnostic> {
        let available: Vec<(String, String)> = statement
            .columns()
            .iter()
            .map(|c| (c.name().to_owned(), c.type_().name().to_owned()))
            .collect();
        let by_name: HashMap<&str, &postgres::Column> =
            statement.columns().iter().map(|c| (c.name(), c)).collect();
        if by_name.len() != statement.columns().len() {
            return Err(invalid("query", "column names must be unique"));
        }
        let wanted: Option<Vec<String>> = config
            .get("columns")
            .map(|v| {
                v.as_array()
                    .and_then(|a| {
                        a.iter()
                            .map(|c| c.as_str().map(str::to_owned))
                            .collect::<Option<Vec<_>>>()
                    })
                    .ok_or_else(|| invalid("columns", "must be an array of column names"))
            })
            .transpose()?;
        let chosen: Vec<&postgres::Column> = match &wanted {
            None => statement.columns().iter().collect(),
            Some(names) => names
                .iter()
                .map(|n| {
                    by_name
                        .get(n.as_str())
                        .copied()
                        .ok_or_else(|| invalid("columns", format!("unknown column '{n}'")))
                })
                .collect::<Result<_, _>>()?,
        };
        let mut layout = Self {
            available,
            select: Vec::new(),
            fields: Vec::new(),
            types: Vec::new(),
            chosen: Vec::new(),
        };
        for column in chosen {
            let ty = column.type_();
            let enum_like = matches!(ty.kind(), postgres::types::Kind::Enum(_)).then_some('e');
            let (expr, pg) =
                match PgType::from_catalog(ty.name(), enum_like, column.type_modifier()) {
                    Some(pg) => (quote(column.name()), pg),
                    None => (format!("{}::text", quote(column.name())), PgType::Text),
                };
            let field = Field::new(column.name(), pg.arrow(), true);
            layout.fields.push(if pg.is_json() {
                field.with_metadata(HashMap::from([(
                    "cdp.semantic".to_owned(),
                    "json".to_owned(),
                )]))
            } else {
                field
            });
            layout
                .select
                .push(format!("{expr} AS {}", quote(column.name())));
            layout.types.push(pg);
            layout.chosen.push(column.name().to_owned());
        }
        Ok(layout)
    }

    fn type_of(&self, column: &str, path: &str) -> Result<&str, Diagnostic> {
        self.available
            .iter()
            .find(|(name, _)| name == column)
            .map(|(_, ty)| ty.as_str())
            .ok_or_else(|| invalid(path, format!("unknown column '{column}'")))
    }
}

pub(crate) fn base_query(client: &mut Client, config: &Value) -> Result<String, Diagnostic> {
    match (
        config.get("table").and_then(Value::as_str),
        config.get("query").and_then(Value::as_str),
    ) {
        (Some(name), None) => Ok(format!("SELECT * FROM {}", table(client, name)?.quoted)),
        (None, Some(query)) => {
            let trimmed = query.trim().trim_end_matches(';');
            if trimmed.contains(';') {
                return Err(invalid("query", "must be a single statement"));
            }
            Ok(trimmed.to_owned())
        }
        _ => Err(invalid("table", "give exactly one of table or query")),
    }
}

fn bounded(
    config: &Value,
    key: &str,
    path: &str,
    range: std::ops::RangeInclusive<usize>,
    default: usize,
) -> Result<usize, Diagnostic> {
    match key.split('.').try_fold(config, |v, k| v.get(k)) {
        None => Ok(default),
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| range.contains(n))
            .ok_or_else(|| invalid(path, format!("must be {}..={}", range.start(), range.end()))),
    }
}

/// The filter clauses a plan offers (E3-4) that this source can evaluate
/// exactly, appended to `filters`; any other clause is skipped. The
/// pipeline's own filter still runs, so a skipped clause only means more
/// rows are read.
fn pushdown(config: &Value, layout: &Layout, filters: &mut Vec<String>, params: &mut Vec<String>) {
    let Some(clauses) = config
        .get("pushdown")
        .and_then(|p| p.get("filters"))
        .and_then(Value::as_array)
    else {
        return;
    };
    'clause: for clause in clauses {
        let Some(atoms) = clause.as_array().filter(|a| !a.is_empty()) else {
            continue;
        };
        let mut parts = Vec::new();
        let mut values = Vec::new();
        for atom in atoms {
            match pushed_atom(atom, layout, params.len() + values.len()) {
                Some((sql, more)) => {
                    parts.push(sql);
                    values.extend(more);
                }
                None => continue 'clause,
            }
        }
        params.extend(values);
        filters.push(format!("({})", parts.join(" OR ")));
    }
}

/// One atom as SQL with its text parameters, if it means exactly what the
/// pipeline's filter means for this column's type: numbers, booleans,
/// dates and timestamps without zone compare by value, and text only for
/// equality and IN (ordering depends on the collation).
fn pushed_atom(atom: &Value, layout: &Layout, offset: usize) -> Option<(String, Vec<String>)> {
    let column = atom.get("column")?.as_str()?;
    let op = atom.get("op")?.as_str()?;
    let type_name = layout.type_of(column, "pushdown").ok()?;
    let target = quote(column);
    if op == "is_null" || op == "not_null" {
        let not = if op == "not_null" { " NOT" } else { "" };
        return Some((format!("{target} IS{not} NULL"), Vec::new()));
    }
    let (cast, ops): (&str, &[&str]) = match type_name {
        "int2" | "int4" | "int8" | "numeric" | "float4" | "float8" => {
            ("numeric", &["eq", "ne", "lt", "le", "gt", "ge", "in"])
        }
        "bool" => ("boolean", &["eq", "ne"]),
        "text" | "varchar" => ("text", &["eq", "ne", "in"]),
        "date" => ("date", &["eq", "ne", "lt", "le", "gt", "ge", "in"]),
        "timestamp" => ("timestamp", &["eq", "ne", "lt", "le", "gt", "ge", "in"]),
        _ => return None,
    };
    if !ops.contains(&op) {
        return None;
    }
    let values = atom.get("values")?.as_array()?;
    let mut texts = Vec::with_capacity(values.len());
    for value in values {
        texts.push(match (cast, value) {
            ("numeric", Value::Number(n)) => n.to_string(),
            ("boolean", Value::Bool(b)) => b.to_string(),
            ("text" | "date" | "timestamp", Value::String(s)) => s.clone(),
            _ => return None,
        });
    }
    let placeholder = |i: usize| format!("(${}::text)::{cast}", offset + i + 1);
    let sql = match (op, texts.len()) {
        ("in", n) if n > 0 => format!(
            "{target} IN ({})",
            (0..n).map(placeholder).collect::<Vec<_>>().join(", ")
        ),
        ("eq", 1) => format!("{target} = {}", placeholder(0)),
        ("ne", 1) => format!("{target} <> {}", placeholder(0)),
        ("lt", 1) => format!("{target} < {}", placeholder(0)),
        ("le", 1) => format!("{target} <= {}", placeholder(0)),
        ("gt", 1) => format!("{target} > {}", placeholder(0)),
        ("ge", 1) => format!("{target} >= {}", placeholder(0)),
        _ => return None,
    };
    Some((sql, texts))
}

/// Filters, their text parameters, the ORDER BY clause and the cursor column index.
type IncrementalPlan = (Vec<String>, Vec<String>, String, Option<usize>);

/// The incremental filter, its parameter, ordering and cursor column index.
fn incremental(config: &Value, layout: &Layout) -> Result<IncrementalPlan, Diagnostic> {
    let Some(incremental) = config.get("incremental") else {
        return Ok((Vec::new(), Vec::new(), String::new(), None));
    };
    let column = incremental
        .get("column")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("incremental.column", "required"))?;
    let type_name = layout.type_of(column, "incremental.column")?;
    let index = layout
        .chosen
        .iter()
        .position(|c| c == column)
        .ok_or_else(|| invalid("incremental.column", "must be one of the selected columns"))?;
    let mut filters = Vec::new();
    let mut params = Vec::new();
    if let Some(after) = incremental.get("after").filter(|v| !v.is_null()) {
        params.push(
            after
                .as_str()
                .map_or_else(|| after.to_string(), str::to_owned),
        );
        // `lookback` re-reads a window before the cursor, so rows whose
        // transaction committed late with an earlier value are not missed;
        // keyed upserts skip the ones that already arrived.
        let lower = match incremental.get("lookback").filter(|v| !v.is_null()) {
            None => "($1::text)".to_owned(),
            Some(lookback) => {
                let window = lookback
                    .as_str()
                    .map_or_else(|| lookback.to_string(), str::to_owned);
                params.push(window);
                match type_name {
                    "timestamptz" | "timestamp" | "date" => {
                        "(($1::text)::{t} - ($2::text)::interval)".to_owned()
                    }
                    "int2" | "int4" | "int8" | "numeric" => {
                        "(($1::text)::{t} - ($2::text)::{t})".to_owned()
                    }
                    _ => {
                        return Err(invalid(
                            "incremental.lookback",
                            "applies to timestamp, date and numeric cursors",
                        ));
                    }
                }
            }
        };
        let lower = lower.replace("{t}", &quote(type_name));
        filters.push(if lower == "($1::text)" {
            format!("{} > ($1::text)::{}", quote(column), quote(type_name))
        } else {
            format!("{} > {lower}", quote(column))
        });
    }
    let (from, to) = crate::files::range(incremental)?;
    for (bound, operator) in [(from, ">="), (to, "<")] {
        if let Some(value) = bound {
            params.push(value);
            filters.push(format!(
                "{} {operator} (${}::text)::{}",
                quote(column),
                params.len(),
                quote(type_name)
            ));
        }
    }
    Ok((
        filters,
        params,
        format!(" ORDER BY {}", quote(column)),
        Some(index),
    ))
}

fn partition_column(
    config: &Value,
    layout: &Layout,
    partitions: usize,
) -> Result<Option<String>, Diagnostic> {
    if partitions <= 1 {
        return Ok(None);
    }
    let column = config
        .get("partition")
        .and_then(|p| p.get("column"))
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("partition.column", "required with partitions > 1"))?;
    if !matches!(
        layout.type_of(column, "partition.column")?,
        "int2" | "int4" | "int8"
    ) {
        return Err(invalid("partition.column", "must be an integer column"));
    }
    Ok(Some(quote(column)))
}

impl PostgresReader {
    /// Opens the source. Config: `table` or `query`, `columns`, `batch_size`,
    /// `incremental: {column, after}`, `partition: {column, partitions}`, TLS options.
    ///
    /// # Errors
    /// Returns configuration, connection or query diagnostics before any row is read.
    pub fn open(url: String, config: &Value) -> Result<Self, Diagnostic> {
        let (mut client, _) = connect(&url, config)?;
        let base = base_query(&mut client, config)?;
        let batch_size = bounded(
            config,
            "batch_size",
            "batch_size",
            1..=1_000_000,
            data_batch::DEFAULT_BATCH_SIZE,
        )?;
        let partitions = bounded(
            config,
            "partition.partitions",
            "partition.partitions",
            1..=64,
            1,
        )?;
        let statement = client
            .prepare(&format!("SELECT * FROM ({base}) AS cdp_source LIMIT 0"))
            .map_err(|e| db_error("PLAT-PG-005", &e, "check the source query and permissions"))?;
        let layout = Layout::new(&statement, config)?;
        let (mut filters, mut params, order, cursor_index) = incremental(config, &layout)?;
        pushdown(config, &layout, &mut filters, &mut params);
        let partition_column = partition_column(config, &layout, partitions)?;
        let where_clause = |extra: &[String]| {
            let all: Vec<&str> = filters.iter().chain(extra).map(String::as_str).collect();
            if all.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", all.join(" AND "))
            }
        };
        let next = params.len();
        let range: Vec<String> = partition_column
            .iter()
            .map(|c| {
                format!(
                    "{c} >= (${}::text)::int8 AND {c} <= (${}::text)::int8",
                    next + 1,
                    next + 2
                )
            })
            .collect();
        let query = Query {
            sql: format!(
                "SELECT {} FROM ({base}) AS cdp_source{}{order}",
                layout.select.join(", "),
                where_clause(&range)
            ),
            params,
            types: layout.types,
            schema: Arc::new(Schema::new(layout.fields)),
            cursor_index,
            batch_size,
        };
        let bounds_sql = partition_column.map(|c| {
            format!(
                "SELECT min({c})::int8, max({c})::int8 FROM ({base}) AS cdp_source{}",
                where_clause(&[])
            )
        });
        let (sender, receiver) = sync_channel(crate::files::in_flight(config) * partitions);
        let shared = Arc::new(Mutex::new(Shared::default()));
        if let Ok(mut s) = shared.lock() {
            s.cancels.push(client.cancel_token());
        }
        let reader_url = url.clone();
        let schema = query.schema.clone();
        let worker = {
            let shared = shared.clone();
            let config = config.clone();
            std::thread::spawn(move || {
                let result = match bounds_sql {
                    None => read_range(&mut client, None, &query, &[], &sender, &shared),
                    Some(bounds_sql) => read_partitions(
                        &mut client,
                        &url,
                        &config,
                        &bounds_sql,
                        &query,
                        partitions,
                        &sender,
                        &shared,
                    ),
                };
                if let Err(error) = result {
                    let _ = sender.send(Err(error));
                }
            })
        };
        Ok(Self {
            url: reader_url,
            config: config.clone(),
            schema,
            receiver,
            worker: Some(worker),
            shared,
            partitions,
        })
    }

    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.shared.lock().map_or(0, |s| s.rows)
    }

    #[must_use]
    pub fn partitions(&self) -> usize {
        self.partitions
    }

    /// The largest incremental cursor value read, as text for `incremental.after`.
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        let shared = self.shared.lock().ok()?;
        let refs: Vec<&dyn data_batch::arrow::array::Array> =
            shared.cursors.iter().map(AsRef::as_ref).collect();
        if refs.is_empty() {
            return None;
        }
        let all = data_batch::arrow::compute::concat(&refs).ok()?;
        let options = data_batch::arrow::compute::SortOptions {
            descending: true,
            nulls_first: false,
        };
        let top = data_batch::arrow::compute::sort_to_indices(&all, Some(options), Some(1)).ok()?;
        cursor_text(&all, usize::try_from(top.value(0)).ok()?)
    }
}

#[allow(clippy::too_many_arguments)]
fn read_partitions(
    client: &mut Client,
    url: &str,
    config: &Value,
    bounds_sql: &str,
    query: &Query,
    partitions: usize,
    sender: &SyncSender<Result<RecordBatch, Diagnostic>>,
    shared: &Arc<Mutex<Shared>>,
) -> Result<(), Diagnostic> {
    let remediation = "check the source query and permissions";
    let mut tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
    let snapshot: String = tx
        .query_one("SELECT pg_export_snapshot()", &[])
        .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?
        .get(0);
    let params: Vec<&(dyn ToSql + Sync)> = query
        .params
        .iter()
        .map(|v| v as &(dyn ToSql + Sync))
        .collect();
    let bounds = tx
        .query_one(bounds_sql, &params)
        .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
    let (Some(low), Some(high)): (Option<i64>, Option<i64>) = (bounds.get(0), bounds.get(1)) else {
        return Ok(());
    };
    let span = i128::from(high) - i128::from(low) + 1;
    let step = (span / i128::try_from(partitions).unwrap_or(1)).max(1);
    let mut ranges = Vec::new();
    let mut start = i128::from(low);
    while start <= i128::from(high) {
        let end = if ranges.len() + 1 == partitions {
            i128::from(high)
        } else {
            (start + step - 1).min(i128::from(high))
        };
        ranges.push((start.to_string(), end.to_string()));
        start = end + 1;
    }
    let workers: Vec<JoinHandle<Result<(), Diagnostic>>> = ranges
        .into_iter()
        .map(|(start, end)| {
            let (url, config, snapshot, query, sender, shared) = (
                url.to_owned(),
                config.clone(),
                snapshot.clone(),
                query.clone(),
                sender.clone(),
                shared.clone(),
            );
            std::thread::spawn(move || {
                let (mut client, _) = connect(&url, &config)?;
                if let Ok(mut s) = shared.lock() {
                    s.cancels.push(client.cancel_token());
                }
                read_range(
                    &mut client,
                    Some(&snapshot),
                    &query,
                    &[start, end],
                    &sender,
                    &shared,
                )
            })
        })
        .collect();
    let mut first_error = None;
    for worker in workers {
        let outcome = worker.join().unwrap_or_else(|_| {
            Err(Diagnostic::invalid(
                "postgresql source",
                "a partition reader stopped unexpectedly",
            ))
        });
        if let Err(error) = outcome {
            first_error.get_or_insert(error);
        }
    }
    tx.commit()
        .map_err(|e| db_error("PLAT-PG-005", &e, remediation))?;
    first_error.map_or(Ok(()), Err)
}

impl Iterator for PostgresReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        match platform_core::cancel::recv(&self.receiver) {
            Ok(item) => return Some(item),
            Err(platform_core::cancel::Waited::Stopped) => {
                // The run stopped: stop the work on the server as well (E37-7).
                let tokens = self
                    .shared
                    .lock()
                    .map(|s| s.cancels.clone())
                    .unwrap_or_default();
                for token in &tokens {
                    super::cancel(token, &self.url, &self.config);
                }
                self.worker = None;
                return Some(Err(platform_core::cancel::stopped("postgresql source")));
            }
            Err(platform_core::cancel::Waited::Done) => {}
        }
        let worker = self.worker.take()?;
        worker.join().err().map(|_| {
            Err(Diagnostic::invalid(
                "postgresql source",
                "the reader stopped unexpectedly",
            ))
        })
    }
}
