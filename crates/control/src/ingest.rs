//! Customer ingestion (E19-1, E19-2): a source's table becomes customer
//! profiles in two steps, and the first is an ordinary pipeline.
//!
//! 1. [`ingest_pipeline`] generates a `platform/v2` pipeline that reads the
//!    source table, projects its columns onto the customer model and writes
//!    them, as text, to a landing table ([`Control::ensure_landing`]). It
//!    runs like any pipeline: queue, plan, evidence, lineage, retries.
//! 2. [`Control::promote_landing`] validates each landing row against the
//!    model and writes the profile. Rows that fail go to `customer_rejects`
//!    with the reason; the landing table is emptied afterwards so personal
//!    data does not stay in it. Promotion is idempotent: unchanged profiles
//!    keep their version, and `read = written + unchanged + rejected`.
use crate::customers::{ATTRIBUTES, Kind, valid_workspace};
use crate::sources::{Source, valid_name};
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("ingestion", message).with_code("PLAT-ING-001")
}

fn identifier(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 63
        && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !text.starts_with(|c: char| c.is_ascii_digit())
}

/// The landing table for a workspace's source.
#[must_use]
pub fn landing_table(workspace: &str, source: &str) -> String {
    let clean = |s: &str| s.replace('-', "_");
    let mut name = format!("customer_landing_{}_{}", clean(workspace), clean(source));
    name.truncate(63);
    name
}

/// The type of a model attribute or of one of the workspace's custom ones.
fn kind_of(name: &str, custom: &[(String, Kind)]) -> Option<Kind> {
    ATTRIBUTES
        .iter()
        .find(|(n, _, _)| *n == name)
        .map(|(_, k, _)| *k)
        .or_else(|| custom.iter().find(|(n, _)| n == name).map(|(_, k)| *k))
}

/// Everything wrong with a mapping, before any data moves (E20-2): a profile
/// id that is not a column, nothing mapped, an attribute the customer model
/// does not have, or a source column that is not a plain column name.
#[must_use]
pub fn check_mapping(
    id_column: &str,
    mapping: &Map<String, Value>,
    custom: &[(String, Kind)],
) -> Vec<Diagnostic> {
    let mut problems = Vec::new();
    if !identifier(id_column) {
        problems.push(invalid("id_column: not a column name"));
    }
    if mapping.is_empty() {
        problems.push(invalid("mapping: map at least one attribute"));
    }
    for (attribute, column) in mapping {
        if kind_of(attribute, custom).is_none() {
            problems.push(invalid(format!(
                "mapping: '{attribute}' is not in the customer model v1 or this workspace's custom attributes"
            )));
        } else {
            // A column name, or a transform over columns (E20-2).
            match column.as_str().map(crate::transforms::parse) {
                Some(Ok(_)) => {}
                Some(Err(why)) => problems.push(invalid(format!("mapping.{attribute}: {why}"))),
                None => problems.push(invalid(format!(
                    "mapping.{attribute}: a column name or a transform, as text"
                ))),
            }
        }
    }
    problems
}

/// The pipeline document (as JSON; the caller writes YAML) that loads a
/// source table into the landing table. `mapping` maps a customer attribute
/// to the source column that holds it; `id_column` holds the profile id.
/// `landing_table_name` is the schema-qualified table [`Control::ensure_landing`]
/// made.
///
/// # Errors
/// `PLAT-ING-001` for anything that cannot be loaded: a source that is not a
/// `PostgreSQL`, `MySQL` or SQL Server table (or a CSV, Parquet or SFTP source without a path), an unknown attribute, a column name that is not an
/// identifier.
#[allow(clippy::too_many_arguments)] // one document, built from its parts
pub fn ingest_pipeline(
    workspace: &str,
    source_name: &str,
    source: &Source,
    id_column: &str,
    mapping: &Map<String, Value>,
    custom: &[(String, Kind)],
    landing_secret: &str,
    landing_table_name: &str,
    incremental: Option<&str>,
) -> Result<Value, Vec<Diagnostic>> {
    let mut problems = check_mapping(id_column, mapping, custom);
    let readable = match source.connector.as_str() {
        "postgresql" | "mysql" | "sqlserver" => source.config.get("table").is_some(),
        "csv" | "parquet" | "delta" | "sftp" => source
            .config
            .get("path")
            .and_then(Value::as_str)
            .is_some_and(|p| !p.is_empty() && !p.starts_with("secret://")),
        _ => false,
    };
    if !readable {
        problems.push(invalid(
            "only PostgreSQL, MySQL and SQL Server sources with a configured table, and CSV, Parquet or SFTP sources with a file path (not a secret reference), can be ingested so far",
        ));
    }
    problems.extend(storage_credentials(&source.config));
    if incremental.is_some()
        && !matches!(
            source.connector.as_str(),
            "postgresql" | "mysql" | "sqlserver"
        )
    {
        problems.push(invalid(
            "incremental loads need a PostgreSQL, MySQL or SQL Server source: a file source is loaded in full",
        ));
    }
    if !valid_name(landing_secret.replace('.', "-").as_str()) {
        problems.push(invalid("landing_secret: not a secret name"));
    }
    if let Some(column) = incremental
        && !identifier(column)
    {
        problems.push(invalid(
            "incremental.column: not a column name (letters, digits and '_')",
        ));
    }
    let mut columns = Map::new();
    columns.insert(
        "profile_id".to_owned(),
        json!({ "expression": format!("cast({id_column} as string)") }),
    );
    for (attribute, column) in mapping {
        // Unknown attributes and bad column names are already in `problems`.
        let Some(kind) = kind_of(attribute, custom) else {
            continue;
        };
        if let Some(Ok(entry)) = column.as_str().map(crate::transforms::parse) {
            let expression =
                if entry.is_column() && !matches!(kind, Kind::Number | Kind::Bool | Kind::Date) {
                    json!(entry.sql())
                } else {
                    json!({ "expression": format!("cast({} as string)", entry.sql()) })
                };
            columns.insert(attribute.clone(), expression);
        }
    }
    if !problems.is_empty() {
        return Err(problems);
    }
    // A full load replaces the landing table. An incremental one reads only rows after the
    // stored watermark (the engine keeps it with the pipeline's checkpoint) and merges them
    // by profile id, so a changed row replaces its earlier copy (E19-2).
    let mut source_config = source.config.clone();
    sftp_format(source, &mut source_config)?;
    let mut sink_config = json!({
        "url": format!("secret://{landing_secret}"),
        "table": landing_table_name,
        "mode": "replace",
    });
    if let Some(column) = incremental {
        source_config["incremental"] = json!({ "column": column });
        sink_config["mode"] = json!("upsert");
        sink_config["keys"] = json!(["profile_id"]);
    }
    Ok(json!({
        "apiVersion": "platform/v2",
        "kind": "Pipeline",
        "metadata": { "name": format!("ingest-{workspace}-{source_name}") },
        "spec": {
            "lifecycle": "one_time",
            "source": { "connector": source.connector, "config": source_config },
            "transformations": [{ "type": "project", "mapping": columns }],
            "sink": { "connector": "postgresql", "config": sink_config },
        },
    }))
}

/// Object-store credentials in a source's `storage` block must be secret references: a plan
/// copies the source's configuration into a pipeline that is stored and shown.
fn storage_credentials(config: &Value) -> Vec<Diagnostic> {
    const SECRET_KEYS: [&str; 7] = [
        "aws_secret_access_key",
        "aws_session_token",
        "azure_storage_account_key",
        "azure_storage_sas_key",
        "azure_storage_client_secret",
        "google_service_account_key",
        "google_application_credentials",
    ];
    let Some(storage) = config.get("storage").and_then(Value::as_object) else {
        return Vec::new();
    };
    SECRET_KEYS
        .iter()
        .filter(|key| {
            storage
                .get(**key)
                .and_then(Value::as_str)
                .is_some_and(|v| !v.starts_with("secret://"))
        })
        .map(|key| {
            invalid(format!(
                "storage.{key}: must be a secret reference (secret://...), never the value"
            ))
        })
        .collect()
}

/// An SFTP source reads files of one named format; the extension names it when the source
/// does not.
fn sftp_format(source: &Source, config: &mut Value) -> Result<(), Vec<Diagnostic>> {
    if source.connector != "sftp" || config.get("format").is_some() {
        return Ok(());
    }
    let path = config.get("path").and_then(Value::as_str).unwrap_or("");
    let format = match path
        .rsplit('.')
        .next()
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("csv") => "csv",
        Some("json" | "jsonl" | "ndjson") => "json",
        Some("parquet") => "parquet",
        Some("xlsx" | "xls") => "excel",
        _ => {
            return Err(vec![invalid(
                "format: name the file format (csv, json, excel, parquet or fixed_width) in the source's configuration; the file name does not say",
            )]);
        }
    };
    config["format"] = json!(format);
    Ok(())
}

/// What one promotion run holds constant for every row.
struct RowRun<'a> {
    workspace: &'a str,
    source: &'a str,
    resolve: bool,
    custom: &'a [(String, Kind)],
    rules: &'a [String],
    /// Rules in warn mode: a row that breaks one still lands (E22-3).
    warn: &'a [String],
    /// The workspace's own rules, written as expressions (E22-3).
    expressions: &'a std::collections::BTreeMap<String, Value>,
    today: chrono::NaiveDate,
}

/// The outcome of promoting a landing table.
#[derive(Debug, PartialEq, Eq)]
pub struct Promotion {
    pub read: u64,
    pub created: u64,
    pub replaced: u64,
    pub unchanged: u64,
    pub rejected: u64,
    /// Rows that landed but broke a rule in warn mode.
    pub warned: u64,
    /// With identity resolution: profiles merged into another by these rows.
    pub merged: u64,
    /// With identity resolution: links the guards refused.
    pub blocked: u64,
}

/// A landing value as the model's JSON type, or the reason it is not one.
fn typed(kind: Kind, text: &str) -> Result<Value, String> {
    match kind {
        Kind::Number => text
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .ok_or_else(|| "expected a number".to_owned()),
        Kind::Bool => match text.to_lowercase().as_str() {
            "true" | "t" | "1" | "yes" => Ok(Value::Bool(true)),
            "false" | "f" | "0" | "no" => Ok(Value::Bool(false)),
            _ => Err("expected true or false".to_owned()),
        },
        _ => Ok(Value::String(text.to_owned())),
    }
}

/// Types and checks one row's values, given as text by attribute name: the
/// typed attributes, and every reason the row cannot be a profile. Promotion
/// and the mapping preview both use this, so a preview shows what a run does.
pub fn check_row(
    custom: &[(String, Kind)],
    text: impl Fn(&str) -> Option<String>,
) -> (Map<String, Value>, Vec<String>) {
    let mut attributes = Map::new();
    let mut reasons = Vec::new();
    let names = ATTRIBUTES
        .iter()
        .map(|(n, k, _)| ((*n).to_owned(), *k))
        .chain(custom.iter().cloned());
    for (name, kind) in names {
        if let Some(value) = text(&name).filter(|t| !t.trim().is_empty()) {
            match typed(kind, &value) {
                Ok(v) => {
                    attributes.insert(name.clone(), v);
                }
                Err(why) => reasons.push(format!("{name}: {why}")),
            }
        }
    }
    if reasons.is_empty() {
        match crate::customers::normalise_with(&attributes, |n| kind_of(n, custom)) {
            Ok(clean) => attributes = clean,
            Err(diagnostics) => reasons.extend(diagnostics.into_iter().map(|d| d.message)),
        }
    }
    if reasons.is_empty() {
        canonical_phone(&mut attributes);
    }
    (attributes, reasons)
}

/// A phone that can be read with certainty is stored in E.164 so the same number written two
/// ways is one value (E21-2). One that cannot is left as given; the rule library decides
/// whether that is a failure.
fn canonical_phone(attributes: &mut Map<String, Value>) {
    let country = attributes
        .get("country")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(Ok(e164)) = attributes
        .get("phone")
        .and_then(Value::as_str)
        .map(|p| crate::normalise::phone(p, country.as_deref()))
    {
        attributes.insert("phone".to_owned(), Value::String(e164));
    }
}

impl Control {
    /// Creates the landing table (and the rejects table) for a source.
    ///
    /// # Errors
    /// `PLAT-ING-001` for an invalid workspace or source name; a database
    /// diagnostic.
    pub fn ensure_landing(&mut self, workspace: &str, source: &str) -> Result<String, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(invalid(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        let custom = self.custom_kinds(workspace)?;
        let s = self.s().to_owned();
        let table = landing_table(workspace, source);
        let columns = ATTRIBUTES
            .iter()
            .map(|(n, _, _)| format!(", {n} text"))
            .chain(custom.iter().map(|(n, _)| format!(", {n} text")))
            .collect::<Vec<_>>()
            .concat();
        self.client
            .batch_execute(&format!(
                "CREATE TABLE IF NOT EXISTS {s}.{table} (profile_id text{columns})"
            ))
            .map_err(|e| db_error("create landing table", &e))?;
        // A custom attribute defined after the table was made gets its column now.
        for (name, _) in &custom {
            self.client
                .batch_execute(&format!(
                    "ALTER TABLE {s}.{table} ADD COLUMN IF NOT EXISTS {name} text"
                ))
                .map_err(|e| db_error("add landing column", &e))?;
        }
        Ok(format!("{s}.{table}"))
    }

    /// Makes the landing table unique by profile id, which a merging (incremental) load needs.
    ///
    /// # Errors
    /// `PLAT-ING-001` naming the duplicated ids when the table already holds some; a database
    /// diagnostic.
    pub fn key_landing(&mut self, workspace: &str, source: &str) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let table = landing_table(workspace, source);
        let duplicates: Vec<String> = self
            .client
            .query(
                &format!(
                    "SELECT profile_id FROM {s}.{table} GROUP BY profile_id HAVING count(*) > 1 LIMIT 5"
                ),
                &[],
            )
            .map_err(|e| db_error("check landing ids", &e))?
            .iter()
            .map(|r| r.get::<_, Option<String>>(0).unwrap_or_default())
            .collect();
        if !duplicates.is_empty() {
            return Err(invalid(format!(
                "the landing table holds repeated profile ids ({}); run one full load first, \
                 or make the id column unique in the source",
                duplicates.join(", ")
            )));
        }
        self.client
            .batch_execute(&format!(
                "CREATE UNIQUE INDEX IF NOT EXISTS {table}_profile_id ON {s}.{table} (profile_id)"
            ))
            .map_err(|e| db_error("key landing table", &e))
    }

    /// Validates the landing rows and writes them as profiles, or, with
    /// `resolve`, as source records that join clusters (ADR-0014).
    ///
    /// # Errors
    /// `PLAT-ING-001` if there is no landing table; a database diagnostic.
    #[allow(clippy::too_many_lines)] // one pass over the landing rows, top to bottom
    pub fn promote_landing(
        &mut self,
        workspace: &str,
        source: &str,
        resolve: bool,
    ) -> Result<Promotion, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(invalid(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        let s = self.s().to_owned();
        let table = landing_table(workspace, source);
        let exists = self
            .client
            .query_opt(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2",
                &[&s, &table],
            )
            .map_err(|e| db_error("find landing table", &e))?;
        if exists.is_none() {
            return Err(invalid(
                "there is no landing table: plan the ingestion first",
            ));
        }
        let custom = self.custom_kinds(workspace)?;
        let rows = self
            .client
            .query(
                &format!("SELECT * FROM {s}.{table} ORDER BY profile_id"),
                &[],
            )
            .map_err(|e| db_error("read landing table", &e))?;
        let started = self.database_now()?;
        let rules = self.source_rules(workspace, source)?;
        let warn = self.source_warn_rules(workspace, source)?;
        let expressions = self.custom_rule_map(workspace)?;
        let today = chrono::Utc::now().date_naive();
        let mut out = Promotion {
            read: 0,
            created: 0,
            replaced: 0,
            unchanged: 0,
            rejected: 0,
            warned: 0,
            merged: 0,
            blocked: 0,
        };
        let run = RowRun {
            workspace,
            source,
            resolve,
            custom: &custom,
            rules: &rules,
            warn: &warn,
            expressions: &expressions,
            today,
        };
        for row in &rows {
            let id: Option<String> = row.get("profile_id");
            self.promote_row(
                &run,
                id,
                &|name| row.get::<_, Option<String>>(name),
                &mut out,
            )?;
        }
        self.client
            .batch_execute(&format!("TRUNCATE {s}.{table}"))
            .map_err(|e| db_error("empty landing table", &e))?;
        if resolve {
            self.link_records_to_run(workspace, source, started)?;
        }
        Ok(out)
    }

    /// Remembers that `source` wrote this profile without identity resolution, so its quality
    /// scores can cover it (E22-2).
    fn note_source_profile(
        &mut self,
        workspace: &str,
        source: &str,
        id: &str,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.source_profiles (workspace, source, profile_id) VALUES ($1, $2, $3)
                     ON CONFLICT (workspace, source, profile_id) DO UPDATE SET updated_at = now()"
                ),
                &[&workspace, &source, &id],
            )
            .map_err(|e| db_error("note source profile", &e))?;
        Ok(())
    }

    /// One row through the same checks, write and reject path, whether it came from a landing
    /// table or was read again from the source.
    fn promote_row(
        &mut self,
        run: &RowRun<'_>,
        id: Option<String>,
        text: &dyn Fn(&str) -> Option<String>,
        out: &mut Promotion,
    ) -> Result<(), Diagnostic> {
        let (workspace, source, custom) = (run.workspace, run.source, run.custom);
        out.read += 1;
        let (attributes, mut reasons) = check_row(custom, text);
        if reasons.is_empty() {
            reasons.extend(crate::rules::check_custom(
                run.rules,
                run.expressions,
                &attributes,
                run.today,
            ));
        }
        let Some(id) = id.filter(|i| !i.is_empty()) else {
            reasons.push("profile_id: missing".to_owned());
            let failed = failed_values(custom, text, &reasons);
            self.reject(workspace, source, "", &attributes, &reasons, &failed)?;
            out.rejected += 1;
            return Ok(());
        };
        if reasons.is_empty() && run.resolve {
            // Records, not profiles: each row joins a cluster (ADR-0014).
            match self.resolve_record(workspace, source, &id, &attributes) {
                Ok(r) => {
                    out.merged += u64::try_from(r.merged.len()).unwrap_or(0);
                    out.blocked += u64::try_from(r.blocked.len()).unwrap_or(0);
                    if r.record_new {
                        out.created += 1;
                    } else if r.record_changed {
                        out.replaced += 1;
                    } else {
                        out.unchanged += 1;
                    }
                }
                Err(diagnostics) => {
                    reasons.extend(diagnostics.into_iter().map(|d| d.message));
                }
            }
        } else if reasons.is_empty() {
            let before = self
                .profile(workspace, &id)?
                .map(|p| (p.version, p.attributes));
            let written = self.put_profile(workspace, &id, &attributes);
            if written.is_ok() {
                self.note_source_profile(workspace, source, &id)?;
            }
            match written {
                Ok((_, true)) => out.created += 1,
                Ok((profile, false)) => match before {
                    Some((v, _)) if v == profile.version => out.unchanged += 1,
                    _ => out.replaced += 1,
                },
                Err(diagnostics) => {
                    reasons.extend(diagnostics.into_iter().map(|d| d.message));
                }
            }
        }
        if reasons.is_empty() {
            self.close_reject(workspace, source, &id)?;
            let warnings =
                crate::rules::check_custom(run.warn, run.expressions, &attributes, run.today);
            self.note_warnings(workspace, source, &id, &warnings)?;
            out.warned += u64::from(!warnings.is_empty());
        } else {
            let failed = failed_values(custom, text, &reasons);
            self.reject(workspace, source, &id, &attributes, &reasons, &failed)?;
            out.rejected += 1;
        }
        Ok(())
    }

    /// Runs rows read again from the source through the checks a promotion applies (E22-6).
    /// A row that is now valid lands and its failed record is marked `resolved`; one that
    /// still fails stays open with its new reasons. No raw value was kept: the caller read
    /// these rows from the source just now, and nothing here stores them as given.
    ///
    /// # Errors
    /// A bad workspace or source name; a database diagnostic.
    pub fn reprocess_rows(
        &mut self,
        workspace: &str,
        source: &str,
        resolve: bool,
        rows: &[(String, Map<String, Value>)],
    ) -> Result<Promotion, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(invalid(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        let custom = self.custom_kinds(workspace)?;
        let rules = self.source_rules(workspace, source)?;
        let warn = self.source_warn_rules(workspace, source)?;
        let expressions = self.custom_rule_map(workspace)?;
        let run = RowRun {
            workspace,
            source,
            resolve,
            custom: &custom,
            rules: &rules,
            warn: &warn,
            expressions: &expressions,
            today: chrono::Utc::now().date_naive(),
        };
        let mut out = Promotion {
            read: 0,
            created: 0,
            replaced: 0,
            unchanged: 0,
            rejected: 0,
            warned: 0,
            merged: 0,
            blocked: 0,
        };
        for (id, values) in rows {
            let text = |name: &str| values.get(name).and_then(Value::as_str).map(str::to_owned);
            self.promote_row(&run, Some(id.clone()), &text, &mut out)?;
        }
        Ok(out)
    }

    /// The record ids of a source's open failed records that can be read again (those with an
    /// id), oldest first.
    ///
    /// # Errors
    /// A bad name; a database diagnostic.
    pub fn open_reject_ids(
        &mut self,
        workspace: &str,
        source: &str,
        limit: i64,
    ) -> Result<Vec<String>, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(invalid(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT profile_id FROM {s}.customer_rejects WHERE workspace = $1 AND source = $2 AND status = 'open' AND profile_id <> '' ORDER BY id LIMIT $3"),
                &[&workspace, &source, &limit.clamp(1, 1000)],
            )
            .map_err(|e| db_error("list open failed records", &e))?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    fn database_now(&mut self) -> Result<chrono::DateTime<chrono::Utc>, Diagnostic> {
        self.client
            .query_one("SELECT clock_timestamp()", &[])
            .map(|r| r.get(0))
            .map_err(|e| db_error("read the clock", &e))
    }

    /// The records a promotion created or changed came from the landing table the generated
    /// pipeline last filled: its newest succeeded run (E24-9).
    fn link_records_to_run(
        &mut self,
        workspace: &str,
        source: &str,
        since: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let pipeline = format!("ingest-{workspace}-{source}");
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.customer_records SET job_id =
                       (SELECT id FROM {s}.jobs WHERE pipeline = $3 AND state = 'succeeded' ORDER BY id DESC LIMIT 1)
                     WHERE workspace = $1 AND source = $2 AND updated_at >= $4"
                ),
                &[&workspace, &source, &pipeline, &since],
            )
            .map(|_| ())
            .map_err(|e| db_error("link records to their run", &e))
    }

    /// Keeps (or clears) the warnings of a row that landed: one per record, reasons only.
    fn note_warnings(
        &mut self,
        workspace: &str,
        source: &str,
        id: &str,
        warnings: &[String],
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("keep warnings", &e);
        if warnings.is_empty() {
            self.client
                .execute(
                    &format!("DELETE FROM {s}.customer_warnings WHERE workspace = $1 AND source = $2 AND profile_id = $3"),
                    &[&workspace, &source, &id],
                )
                .map_err(db)?;
        } else {
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {s}.customer_warnings (workspace, source, profile_id, reasons) VALUES ($1, $2, $3, $4)
                         ON CONFLICT (workspace, source, profile_id) DO UPDATE SET reasons = EXCLUDED.reasons, at = now()"
                    ),
                    &[&workspace, &source, &id, &json!(warnings)],
                )
                .map_err(db)?;
        }
        Ok(())
    }

    fn reject(
        &mut self,
        workspace: &str,
        source: &str,
        id: &str,
        attributes: &Map<String, Value>,
        reasons: &[String],
        failed_values: &Map<String, Value>,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        // The reasons name attributes, never values; the row itself is kept
        // in the isolated table so it can be corrected and reprocessed. The
        // values that failed are kept masked, for the failed-records view.
        // One open row per record: a new failure replaces the old one.
        let sql = format!(
            "INSERT INTO {s}.customer_rejects (workspace, source, profile_id, reasons, row_data, failed_values)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (workspace, source, profile_id) WHERE profile_id <> '' DO UPDATE
               SET reasons = EXCLUDED.reasons, row_data = EXCLUDED.row_data,
                   failed_values = EXCLUDED.failed_values, at = now(),
                   status = 'open', note = NULL, closed_at = NULL"
        );
        self.client
            .execute(
                &sql,
                &[
                    &workspace,
                    &source,
                    &id,
                    &json!(reasons),
                    &Value::Object(attributes.clone()),
                    &Value::Object(failed_values.clone()),
                ],
            )
            .map(|_| ())
            .map_err(|e| db_error("record rejected row", &e))
    }
}

/// The values that failed, masked, keyed by attribute: the reasons start
/// with the attribute name, so the raw text is looked up by it.
fn failed_values(
    custom: &[(String, Kind)],
    text: impl Fn(&str) -> Option<String>,
    reasons: &[String],
) -> Map<String, Value> {
    let mut raw = Map::new();
    for reason in reasons {
        if let Some((name, _)) = reason.split_once(": ")
            && kind_of(name, custom).is_some()
            && let Some(value) = text(name)
        {
            raw.insert(name.to_owned(), Value::String(value));
        }
    }
    crate::customers::mask_attributes(&raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source() -> Source {
        let now = chrono::Utc::now();
        Source {
            workspace: "acme".into(),
            name: "crm".into(),
            connector: "postgresql".into(),
            config: json!({ "url": "secret://crm", "table": "public.people" }),
            description: None,
            owner: None,
            paused: false,
            created_at: now,
            updated_at: now,
            last_test: None,
        }
    }

    #[test]
    fn the_pipeline_projects_columns_onto_the_model() {
        let mapping = json!({ "email": "em", "lifetime_value": "ltv", "city": "town" });
        let doc = ingest_pipeline(
            "acme",
            "crm",
            &source(),
            "id",
            mapping.as_object().unwrap(),
            &[],
            "cdp-control",
            "cdp_control.customer_landing_acme_crm",
            None,
        )
        .unwrap();
        let columns = &doc["spec"]["transformations"][0]["mapping"];
        assert_eq!(columns["email"], "em");
        assert_eq!(
            columns["lifetime_value"]["expression"],
            "cast(ltv as string)"
        );
        assert_eq!(columns["profile_id"]["expression"], "cast(id as string)");
        assert_eq!(
            doc["spec"]["sink"]["config"]["table"],
            "cdp_control.customer_landing_acme_crm"
        );
        assert_eq!(
            doc["spec"]["source"]["config"]["url"], "secret://crm",
            "references only"
        );
    }

    #[test]
    fn an_incremental_load_reads_past_the_watermark_and_merges_by_id() {
        let mapping = json!({ "email": "em" });
        let build = |column: Option<&str>| {
            ingest_pipeline(
                "acme",
                "crm",
                &source(),
                "id",
                mapping.as_object().unwrap(),
                &[],
                "cdp-control",
                "t.t",
                column,
            )
        };
        let full = build(None).unwrap();
        assert_eq!(full["spec"]["sink"]["config"]["mode"], "replace");
        assert!(
            full["spec"]["source"]["config"]
                .get("incremental")
                .is_none()
        );
        let doc = build(Some("updated_at")).unwrap();
        assert_eq!(
            doc["spec"]["source"]["config"]["incremental"],
            json!({ "column": "updated_at" })
        );
        assert_eq!(doc["spec"]["sink"]["config"]["mode"], "upsert");
        assert_eq!(doc["spec"]["sink"]["config"]["keys"], json!(["profile_id"]));
        assert!(build(Some("x; drop table y")).is_err());
    }

    #[test]
    fn what_cannot_be_loaded_is_refused_with_reasons() {
        let bad = json!({ "shoe_size": "x", "email": "e m; drop" });
        let errors = ingest_pipeline(
            "acme",
            "crm",
            &source(),
            "1bad",
            bad.as_object().unwrap(),
            &[],
            "cdp-control",
            "t.t",
            None,
        )
        .unwrap_err();
        assert_eq!(errors.len(), 3);
        let mut files = source();
        "csv".clone_into(&mut files.connector);
        assert!(
            ingest_pipeline(
                "acme",
                "crm",
                &files,
                "id",
                json!({"email":"e"}).as_object().unwrap(),
                &[],
                "cdp-control",
                "t.t",
                None
            )
            .is_err()
        );
    }

    #[test]
    fn landing_values_get_their_types_back() {
        assert_eq!(typed(Kind::Number, "12.50"), Ok(json!(12.5)));
        assert!(typed(Kind::Number, "x").is_err());
        assert_eq!(typed(Kind::Bool, "T"), Ok(json!(true)));
        assert!(typed(Kind::Bool, "maybe").is_err());
        assert_eq!(landing_table("a-b", "c-d"), "customer_landing_a_b_c_d");
    }
}

#[cfg(test)]
mod normalise_tests {
    use super::*;

    #[test]
    fn the_same_phone_written_two_ways_is_one_stored_value() {
        let row = |phone: &'static str| {
            check_row(&[], move |n| match n {
                "phone" => Some(phone.to_owned()),
                "country" => Some("GB".to_owned()),
                _ => None,
            })
            .0
        };
        let a = row("020 7946 0958");
        let b = row("+44 20 7946 0958");
        assert_eq!(a["phone"], b["phone"]);
        assert_eq!(a["phone"], "+442079460958");
        // A number that cannot be read is kept as given, not guessed.
        assert_eq!(row("12345")["phone"], "12345");
    }
}
