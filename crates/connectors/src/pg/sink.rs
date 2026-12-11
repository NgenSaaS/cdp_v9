//! `PostgreSQL` sink: binary COPY, upsert through a staging table, one transaction.
use super::codec::{Encoder, PgType};
use super::{TlsUse, connect, db_error, quote, table};
use data_batch::arrow::record_batch::RecordBatch;
use platform_core::Diagnostic;
use postgres::Client;
use serde_json::Value;
use std::fmt::Write as _;
use std::io::Write as _;

/// What the sink did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SinkReport {
    /// Rows copied to the server.
    pub rows_copied: u64,
    /// Rows inserted or updated in the target (after de-duplicating keys).
    pub rows_affected: u64,
    pub mode: String,
    pub tls: Option<String>,
}

struct Open {
    client: Client,
    /// Where COPY writes: the target, or the staging table for upserts.
    copy_into: String,
    /// `(batch column, quoted target column, type)` in COPY order.
    columns: Vec<(String, String, PgType)>,
    copy_sql: String,
}

/// Streams batches into a `PostgreSQL` table.
pub struct PostgresSink {
    url: String,
    config: Value,
    table: String,
    /// The resolved, quoted target name once connected.
    target: String,
    keys: Vec<String>,
    /// `deletes: { column, value }`: rows whose column holds the value delete their key.
    deletes: Option<(String, String)>,
    open: Option<Open>,
    report: SinkReport,
}

/// A deleted row carries only its key: the other staged columns may be null.
fn relax_stage(columns: &[(String, String, PgType)]) -> String {
    let mut sql = String::from("ALTER TABLE cdp_stage ADD COLUMN cdp_op text;");
    for column in columns.iter().filter(|c| c.1 != "cdp_op") {
        let _ = write!(
            sql,
            " ALTER TABLE cdp_stage ALTER COLUMN {} DROP NOT NULL;",
            column.1
        );
    }
    sql
}

const COPY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

impl PostgresSink {
    /// Reads `table`, `keys`, `mode` (`append` or `upsert`) and TLS options.
    /// The connection opens with the first non-empty batch.
    ///
    /// # Errors
    /// Returns a diagnostic for an invalid configuration.
    pub fn new(url: String, config: &Value) -> Result<Self, Diagnostic> {
        let table = config
            .get("table")
            .and_then(Value::as_str)
            .ok_or_else(|| Diagnostic::invalid("spec.sink.config.table", "required"))?
            .to_owned();
        let keys: Vec<String> = config
            .get("keys")
            .and_then(Value::as_array)
            .map(|keys| {
                keys.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let mode = match config.get("mode").and_then(Value::as_str) {
            None => {
                if keys.is_empty() {
                    "append"
                } else {
                    "upsert"
                }
            }
            Some("append") => "append",
            Some("replace") => "replace",
            Some("upsert") if !keys.is_empty() => "upsert",
            Some("upsert") => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.keys",
                    "upsert needs at least one key column",
                ));
            }
            Some(other) => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.mode",
                    format!("unsupported mode '{other}'; use append, upsert or replace"),
                ));
            }
        };
        if mode != "upsert" && !keys.is_empty() {
            return Err(Diagnostic::invalid(
                "spec.sink.config.keys",
                "keys apply only to mode upsert",
            ));
        }
        let deletes = match config.get("deletes").filter(|d| !d.is_null()) {
            None => None,
            Some(d) if mode == "upsert" => {
                let text = |k: &str| d.get(k).and_then(Value::as_str).map(str::to_owned);
                Some((
                    text("column").ok_or_else(|| {
                        Diagnostic::invalid("spec.sink.config.deletes.column", "required")
                    })?,
                    text("value").ok_or_else(|| {
                        Diagnostic::invalid("spec.sink.config.deletes.value", "required")
                    })?,
                ))
            }
            Some(_) => {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.deletes",
                    "deletes apply only to mode upsert",
                ));
            }
        };
        Ok(Self {
            url,
            config: config.clone(),
            table,
            target: String::new(),
            keys,
            deletes,
            open: None,
            report: SinkReport {
                mode: mode.into(),
                ..SinkReport::default()
            },
        })
    }

    fn start(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let (mut client, tls) = connect(&self.url, &self.config)?;
        self.report.tls = Some(match tls {
            TlsUse::Verified => "verified".into(),
            TlsUse::LocalPreferred => "local".into(),
            TlsUse::InsecureOverride => "insecure override".into(),
        });
        let target = table(&mut client, &self.table)?;
        let mut columns = Vec::new();
        for field in batch.schema().fields() {
            let name = field.name();
            if self
                .deletes
                .as_ref()
                .is_some_and(|(column, _)| column == name)
            {
                // The marker is staged beside the row, not written to the target.
                columns.push((name.clone(), "cdp_op".into(), PgType::Text));
                continue;
            }
            let exact = target.columns.iter().find(|c| c.0 == *name);
            let folded = || {
                let matches: Vec<_> = target
                    .columns
                    .iter()
                    .filter(|c| c.0.eq_ignore_ascii_case(name))
                    .collect();
                if matches.len() == 1 {
                    Some(matches[0])
                } else {
                    None
                }
            };
            let (attname, typname, typtype, typmod) = exact.or_else(folded).ok_or_else(|| {
                Diagnostic::invalid(
                    format!("column {name}"),
                    format!("the target table {} has no column {name}", target.quoted),
                )
                .with_code("PLAT-PG-003")
                .with_remediation(
                    "rename or drop the column with a project step, or add it to the table",
                )
            })?;
            let pg = PgType::from_catalog(typname, *typtype, *typmod).ok_or_else(|| {
                Diagnostic::invalid(
                    format!("column {name}"),
                    format!("target type {typname} is not supported by the COPY writer"),
                )
                .with_code("PLAT-PG-003")
                .with_remediation("use a supported type (bool, int, float, numeric, text, json, uuid, bytea, date, timestamp) or a text column")
            })?;
            columns.push((name.clone(), quote(attname), pg));
        }
        for key in &self.keys {
            if !columns
                .iter()
                .any(|(name, quoted, _)| name == key || quoted == &quote(key))
            {
                return Err(Diagnostic::invalid(
                    "spec.sink.config.keys",
                    format!("key '{key}' is not in the input"),
                ));
            }
        }
        let remediation = "verify the sink schema, credentials, and write permissions";
        client
            .batch_execute("BEGIN")
            .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
        let copy_into = if self.report.mode == "append" {
            target.quoted.clone()
        } else {
            client
                .batch_execute(&format!(
                    "CREATE TEMP TABLE cdp_stage (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP;
                     ALTER TABLE cdp_stage ADD COLUMN cdp_seq bigint GENERATED ALWAYS AS IDENTITY",
                    target.quoted
                ))
                .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
            if self.deletes.is_some() {
                client
                    .batch_execute(&relax_stage(&columns))
                    .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
            }
            "cdp_stage".into()
        };
        let list = columns
            .iter()
            .map(|c| c.1.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let copy_sql = format!("COPY {copy_into} ({list}) FROM STDIN (FORMAT binary)");
        self.open = Some(Open {
            client,
            copy_into,
            columns,
            copy_sql,
        });
        self.target = target.quoted;
        Ok(())
    }

    /// Copies one batch. Columns are matched to the target by name (exact,
    /// else a unique case-insensitive match).
    ///
    /// # Errors
    /// Returns schema, conversion or database diagnostics; nothing commits.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if self.open.is_none() {
            self.start(batch)?;
        }
        let Some(open) = self.open.as_mut() else {
            return Ok(());
        };
        if batch.num_columns() != open.columns.len()
            || batch
                .schema()
                .fields()
                .iter()
                .zip(&open.columns)
                .any(|(f, c)| *f.name() != c.0)
        {
            return Err(Diagnostic::invalid(
                "sink schema",
                "every batch must have the same columns",
            ));
        }
        let encoders = open
            .columns
            .iter()
            .zip(batch.columns())
            .map(|((name, _, pg), array)| Encoder::new(name, pg.clone(), array))
            .collect::<Result<Vec<_>, _>>()?;
        let width = i16::try_from(encoders.len())
            .map_err(|_| Diagnostic::invalid("sink schema", "too many columns"))?;
        let mut buffer =
            Vec::with_capacity(COPY_HEADER.len() + batch.num_rows() * (2 + encoders.len() * 12));
        buffer.extend_from_slice(COPY_HEADER);
        for row in 0..batch.num_rows() {
            buffer.extend_from_slice(&width.to_be_bytes());
            for encoder in &encoders {
                encoder.write(row, &mut buffer)?;
            }
        }
        buffer.extend_from_slice(&(-1_i16).to_be_bytes());
        let remediation = "verify the sink schema, credentials, and write permissions";
        let mut writer = open
            .client
            .copy_in(&open.copy_sql)
            .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
        writer.write_all(&buffer).map_err(|e| {
            Diagnostic::invalid("postgresql copy", e.to_string()).with_code("PLAT-PG-002")
        })?;
        self.report.rows_copied += writer
            .finish()
            .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
        Ok(())
    }

    /// Merges (upsert) or swaps in (replace) the staged rows and commits.
    /// Nothing is visible before this.
    ///
    /// # Errors
    /// Returns a database diagnostic; the transaction is then rolled back.
    pub fn commit(mut self) -> Result<SinkReport, Diagnostic> {
        let remediation = "the transaction was rolled back; fix the cause and rerun";
        let Some(mut open) = self.open.take() else {
            if self.report.mode == "replace" {
                // No input rows: replacing still means the target ends up empty.
                let (mut client, _) = connect(&self.url, &self.config)?;
                let target = table(&mut client, &self.table)?;
                client
                    .batch_execute(&format!("TRUNCATE {}", target.quoted))
                    .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
            }
            return Ok(self.report);
        };
        let list = open
            .columns
            .iter()
            .filter(|c| c.1 != "cdp_op")
            .map(|c| c.1.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        match self.report.mode.as_str() {
            "append" => self.report.rows_affected = self.report.rows_copied,
            "replace" => {
                open.client
                    .batch_execute(&format!("TRUNCATE {}", self.target))
                    .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
                self.report.rows_affected = open
                    .client
                    .execute(
                        &format!(
                            "INSERT INTO {} ({list}) SELECT {list} FROM {} ORDER BY cdp_seq",
                            self.target, open.copy_into
                        ),
                        &[],
                    )
                    .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
            }
            _ => self.report.rows_affected = self.merge(&mut open, &list)?,
        }
        open.client
            .batch_execute("COMMIT")
            .map_err(|e| db_error("PLAT-PG-002", &e, remediation))?;
        Ok(self.report)
    }

    /// Upserts staged rows. A key repeated in the input keeps its last row, and
    /// rows whose values are unchanged are skipped, so a rerun reports 0.
    fn merge(&self, open: &mut Open, list: &str) -> Result<u64, Diagnostic> {
        let quoted_keys: Vec<String> = self
            .keys
            .iter()
            .map(|key| {
                open.columns
                    .iter()
                    .find(|(name, quoted, _)| name == key || *quoted == quote(key))
                    .map_or_else(|| quote(key), |c| c.1.clone())
            })
            .collect();
        let keys = quoted_keys.join(", ");
        let others: Vec<(&String, &PgType)> = open
            .columns
            .iter()
            .map(|c| (&c.1, &c.2))
            .filter(|(c, _)| !quoted_keys.contains(c) && *c != "cdp_op")
            .collect();
        let action = if others.is_empty() {
            "NOTHING".to_owned()
        } else {
            let set = others
                .iter()
                .map(|(c, _)| format!("{c} = EXCLUDED.{c}"))
                .collect::<Vec<_>>()
                .join(", ");
            // json and xml have no equality operator; compare them as text.
            let comparable = |prefix: &str, (c, pg): &(&String, &PgType)| match pg {
                PgType::Json | PgType::Text => format!("{prefix}.{c}::text"),
                _ => format!("{prefix}.{c}"),
            };
            let current = others
                .iter()
                .map(|o| comparable("t", o))
                .collect::<Vec<_>>()
                .join(", ");
            let incoming = others
                .iter()
                .map(|o| comparable("EXCLUDED", o))
                .collect::<Vec<_>>()
                .join(", ");
            format!("UPDATE SET {set} WHERE ROW({current}) IS DISTINCT FROM ROW({incoming})")
        };
        let rolled_back = "the transaction was rolled back; fix the cause and rerun";
        let marker = if self.deletes.is_some() {
            "cdp_op"
        } else {
            "NULL::text"
        };
        let mut affected = 0;
        let mut live = String::new();
        if let Some((_, value)) = &self.deletes {
            // The last change of each key decides: a delete removes the row,
            // anything else upserts it.
            let on = quoted_keys
                .iter()
                .map(|k| format!("t.{k} = l.{k}"))
                .collect::<Vec<_>>()
                .join(" AND ");
            let delete = format!(
                "DELETE FROM {target} t USING (SELECT DISTINCT ON ({keys}) {keys}, cdp_op FROM {stage} ORDER BY {keys}, cdp_seq DESC) l
                 WHERE l.cdp_op = $1 AND {on}",
                target = self.target,
                stage = open.copy_into,
            );
            affected += open
                .client
                .execute(&delete, &[value])
                .map_err(|e| db_error("PLAT-PG-002", &e, rolled_back))?;
            live = format!(
                " WHERE cdp_op IS DISTINCT FROM '{}'",
                value.replace('\'', "''")
            );
        }
        let merge = format!(
            "INSERT INTO {target} AS t ({list})
             SELECT {list} FROM (SELECT DISTINCT ON ({keys}) {list}, {marker} AS cdp_op, cdp_seq FROM {stage} ORDER BY {keys}, cdp_seq DESC) staged{live}
             ON CONFLICT ({keys}) DO {action}",
            target = self.target,
            stage = open.copy_into,
        );
        affected += open
            .client
            .execute(&merge, &[])
            .map_err(|e| db_error("PLAT-PG-002", &e, rolled_back))?;
        Ok(affected)
    }
}
