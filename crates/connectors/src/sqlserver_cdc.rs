//! SQL Server change data capture from the database's change tables (E38-2).
//!
//! SQL Server's own capture (`sys.sp_cdc_enable_table`, run by the SQL Server Agent) copies each
//! change of a table into a change table. The source reads those changes in commit order from
//! the log sequence number (LSN) the last run committed, up to the newest one captured. The LSN
//! is the run's checkpoint, saved after the sink commits; nothing is held on the server. A crash
//! in between re-delivers the same transactions, which a keyed sink applies idempotently.
//!
//! * Only whole transactions are read (every change of a commit has the same start LSN), and a
//!   run stops at a commit once `max_changes` are read.
//! * Every change becomes a row of the captured columns plus `_op` (`insert`, `update` or
//!   `delete`; SQL Server records a key change as a delete and an insert).
//! * The first run reads everything the capture still holds. A checkpoint older than what the
//!   capture still holds (its cleanup job removed it) fails with `PLAT-CDC-003`.
//! * The captured column list is fixed when capture is enabled for the table: a column added
//!   later is not in the changes until a new capture instance is made.
//!
//! Settings: `url`, `database` (when the connection string names none), `table`
//! (`schema.table`, default schema `dbo`), `capture_instance`
//! (default `<schema>_<table>`), `create` (default true: enable capture for the database and the
//! table when it is off; needs `sysadmin` for the database and `db_owner` for the table),
//! `max_changes` (default 10,000), `batch_size`, `checkpoint` (set by the run).

use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use crate::change_rows::{Change, Kind, Shape, batches};
use crate::sqlserver_io::{Connection, connect, quote};
use data_batch::arrow::array::RecordBatch;
use platform_core::Diagnostic;
use serde_json::Value;

const SETTINGS: &str = "PLAT-CDC-001";
const UNSUPPORTED: &str = "PLAT-CDC-003";

fn invalid(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code(code)
}

/// A Unicode string literal.
fn literal(text: &str) -> String {
    format!("N'{}'", text.replace('\'', "''"))
}

/// An LSN as `CONVERT(..., 1)` prints it: `0x` and twenty upper-case hex digits. Fixed width,
/// so LSNs order as text.
fn lsn(text: &str, path: &str) -> Result<String, Diagnostic> {
    let digits = text
        .strip_prefix("0x")
        .or_else(|| text.strip_prefix("0X"))
        .unwrap_or(text);
    if digits.len() == 20 && digits.chars().all(|c| c.is_ascii_hexdigit()) {
        Ok(format!("0x{}", digits.to_ascii_uppercase()))
    } else {
        Err(invalid(
            SETTINGS,
            path,
            "a SQL Server LSN is 0x and 20 hex digits",
        ))
    }
}

fn binary(lsn: &str) -> String {
    format!("CONVERT(binary(10), '{lsn}', 1)")
}

fn kind_of(type_name: &str) -> Kind {
    match type_name.to_ascii_lowercase().as_str() {
        "tinyint" | "smallint" | "int" | "bigint" | "bit" => Kind::Int,
        "real" | "float" => Kind::Float,
        _ => Kind::Text,
    }
}

/// The text of the first cell of the first row, if any.
fn scalar(conn: &mut Connection, sql: &str) -> Result<Option<String>, Diagnostic> {
    Ok(conn
        .query_text(sql)?
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .flatten())
}

/// Turns capture on for the database and the table when it is off.
fn enable(
    conn: &mut Connection,
    schema: &str,
    table: &str,
    instance: &str,
) -> Result<(), Diagnostic> {
    let fix = "capture needs SQL Server Agent running, sysadmin to enable it for the database and db_owner for the table";
    let db_on = scalar(
        conn,
        "SELECT CAST(is_cdc_enabled AS int) FROM sys.databases WHERE name = DB_NAME()",
    )?;
    if db_on.as_deref() != Some("1") {
        conn.execute("EXEC sys.sp_cdc_enable_db").map_err(|e| {
            Diagnostic {
                code: SETTINGS.into(),
                ..e
            }
            .with_remediation(fix)
        })?;
    }
    let exists = scalar(
        conn,
        &format!(
            "SELECT 1 FROM cdc.change_tables WHERE capture_instance = {}",
            literal(instance)
        ),
    )?;
    if exists.is_none() {
        conn.execute(&format!(
            "EXEC sys.sp_cdc_enable_table @source_schema = {}, @source_name = {}, @role_name = NULL, @capture_instance = {}, @supports_net_changes = 0",
            literal(schema),
            literal(table),
            literal(instance)
        ))
        .map_err(|e| Diagnostic { code: SETTINGS.into(), ..e }.with_remediation(fix))?;
    }
    Ok(())
}

/// The captured columns, in order.
fn captured(conn: &mut Connection, instance: &str) -> Result<Shape, Diagnostic> {
    let rows = conn.query_text(&format!(
        "SELECT c.column_name, c.column_type FROM cdc.captured_columns c \
         JOIN cdc.change_tables t ON t.object_id = c.object_id \
         WHERE t.capture_instance = {} ORDER BY c.column_ordinal",
        literal(instance)
    ))?;
    if rows.is_empty() {
        return Err(invalid(
            SETTINGS,
            "capture_instance",
            "no such capture instance: enable capture for the table, or set create: true",
        ));
    }
    let mut names = Vec::new();
    let mut kinds = Vec::new();
    for row in rows {
        let mut cells = row.into_iter();
        let name = cells.next().flatten().unwrap_or_default();
        let kind = cells.next().flatten().unwrap_or_default();
        names.push(name);
        kinds.push(kind_of(&kind));
    }
    Ok(Shape { names, kinds })
}

/// The positions of the table's primary key columns among the captured ones.
fn primary_key(
    conn: &mut Connection,
    schema: &str,
    table: &str,
    shape: &Shape,
) -> Result<Vec<usize>, Diagnostic> {
    let rows = conn.query_text(&format!(
        "SELECT k.COLUMN_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS c \
         JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k ON k.CONSTRAINT_NAME = c.CONSTRAINT_NAME \
         AND k.TABLE_SCHEMA = c.TABLE_SCHEMA AND k.TABLE_NAME = c.TABLE_NAME \
         WHERE c.CONSTRAINT_TYPE = 'PRIMARY KEY' AND c.TABLE_SCHEMA = {} AND c.TABLE_NAME = {}",
        literal(schema),
        literal(table)
    ))?;
    Ok(rows
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .filter_map(|column| shape.names.iter().position(|n| *n == column))
        .collect())
}

/// Turns change-table rows (operation code, then the columns) into changes. An update comes as
/// its old row (3) then its new one (4); one that moved the key is a delete and an insert.
fn assemble(rows: Vec<Vec<Option<String>>>, keys: &[usize]) -> Vec<Change> {
    let mut out = Vec::new();
    let mut before: Option<Vec<Option<String>>> = None;
    for row in rows {
        let mut cells = row.into_iter();
        let code = cells.next().flatten();
        let values: Vec<Option<String>> = cells.collect();
        match code.as_deref() {
            Some("1") => out.push(Change {
                op: "delete",
                values,
            }),
            Some("2") => out.push(Change {
                op: "insert",
                values,
            }),
            Some("3") => before = Some(values),
            _ => match before.take() {
                Some(old)
                    if !keys.is_empty() && keys.iter().any(|&k| old.get(k) != values.get(k)) =>
                {
                    out.push(Change {
                        op: "delete",
                        values: old,
                    });
                    out.push(Change {
                        op: "insert",
                        values,
                    });
                }
                _ => out.push(Change {
                    op: "update",
                    values,
                }),
            },
        }
    }
    out
}

/// The source's settings.
struct Settings {
    schema: String,
    name: String,
    instance: String,
    create: bool,
    max: u64,
    size: u64,
    checkpoint: Option<String>,
}

impl Settings {
    fn parse(config: &Value) -> Result<Self, Diagnostic> {
        let table = config
            .get("table")
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| invalid(SETTINGS, "table", "required: schema.table"))?;
        let (schema, name) = table.split_once('.').unwrap_or(("dbo", table));
        let instance = match config.get("capture_instance").and_then(Value::as_str) {
            Some(i) => i.to_owned(),
            None => format!("{schema}_{name}"),
        };
        if instance.is_empty()
            || instance.len() > 100
            || !instance
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(invalid(
                SETTINGS,
                "capture_instance",
                "letters, digits and _ only (set capture_instance for other table names)",
            ));
        }
        Ok(Self {
            schema: schema.to_owned(),
            name: name.to_owned(),
            instance,
            create: config
                .get("create")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            max: config
                .get("max_changes")
                .and_then(Value::as_u64)
                .unwrap_or(10_000)
                .max(1),
            size: config
                .get("batch_size")
                .and_then(Value::as_u64)
                .unwrap_or(8192),
            checkpoint: config
                .get("checkpoint")
                .and_then(Value::as_str)
                .map(|c| lsn(c, "checkpoint"))
                .transpose()?,
        })
    }
}

/// An LSN a query returns, checked.
fn lsn_of(conn: &mut Connection, sql: &str) -> Result<Option<String>, Diagnostic> {
    scalar(conn, sql)?.map(|l| lsn(&l, "url")).transpose()
}

/// The LSNs to read between: after the checkpoint (or from the oldest the capture holds) up to
/// the newest captured. None when there is nothing to read.
fn range(
    conn: &mut Connection,
    instance: &str,
    checkpoint: Option<&str>,
) -> Result<Option<(String, String)>, Diagnostic> {
    let zero = "0x00000000000000000000";
    let min = lsn_of(
        conn,
        &format!(
            "SELECT CONVERT(varchar(22), sys.fn_cdc_get_min_lsn({}), 1)",
            literal(instance)
        ),
    )?
    .filter(|m| m != zero);
    let top = lsn_of(
        conn,
        "SELECT CONVERT(varchar(22), sys.fn_cdc_get_max_lsn(), 1)",
    )?
    .filter(|t| t != zero);
    let (Some(min), Some(top)) = (min, top) else {
        // Nothing captured yet (or the Agent has not run the capture job).
        return Ok(None);
    };
    let from = match checkpoint {
        Some(done) => {
            let next = lsn_of(
                conn,
                &format!(
                    "SELECT CONVERT(varchar(22), sys.fn_cdc_increment_lsn({}), 1)",
                    binary(done)
                ),
            )?
            .unwrap_or_else(|| done.to_owned());
            if next < min {
                return Err(invalid(
                    UNSUPPORTED,
                    "checkpoint",
                    "the changes after the checkpoint were cleaned up by the capture; copy the table again and clear the pipeline's checkpoint",
                ));
            }
            next
        }
        None => min,
    };
    Ok((from <= top).then_some((from, top)))
}

/// Reads the captured changes of one table since the checkpoint.
pub struct SqlServerCdcReader {
    batches: std::vec::IntoIter<RecordBatch>,
    rows: u64,
    position: Option<String>,
}

impl SqlServerCdcReader {
    /// Reads the changes past the checkpoint, whole transactions, up to `max_changes`.
    ///
    /// # Errors
    /// `PLAT-CDC-001` for settings or a database not set up, `-002` for a value that does not
    /// fit, `-003` when the checkpoint's changes were already cleaned up.
    pub fn open(url: &str, config: &Value) -> Result<Self, Diagnostic> {
        let Settings {
            schema,
            name,
            instance,
            create,
            max,
            size,
            checkpoint,
        } = Settings::parse(config)?;
        let mut conn = connect(url, config)?;
        if let Some(database) = config.get("database").and_then(Value::as_str) {
            // A plain batch, so the session stays in the database.
            conn.query_text(&format!("USE {}", quote(database)))?;
        }
        if create {
            enable(&mut conn, &schema, &name, &instance)?;
        }
        let shape = captured(&mut conn, &instance)?;
        let Some((from, top)) = range(&mut conn, &instance, checkpoint.as_deref())? else {
            return Ok(Self::empty(checkpoint));
        };
        let changes = format!(
            "cdc.{}({}, {}, N'all update old')",
            quote(&format!("fn_cdc_get_all_changes_{instance}")),
            binary(&from),
            binary(&top)
        );
        // The last commit to take: the first at which max_changes are reached, else the newest.
        let to = lsn_of(
            &mut conn,
            &format!(
                "SELECT CONVERT(varchar(22), MIN(lsn), 1) FROM (SELECT __$start_lsn AS lsn, \
                 SUM(COUNT(*)) OVER (ORDER BY __$start_lsn ROWS UNBOUNDED PRECEDING) AS running \
                 FROM {changes} GROUP BY __$start_lsn) t WHERE running >= {max}"
            ),
        )?;
        let last = lsn_of(
            &mut conn,
            &format!("SELECT CONVERT(varchar(22), MAX(__$start_lsn), 1) FROM {changes}"),
        )?;
        let cut = to.is_some();
        let Some(last) = to.or(last) else {
            // Nothing for this table in the range: the next run starts after it.
            return Ok(Self::empty(Some(top)));
        };
        let select = shape
            .names
            .iter()
            .map(|n| quote(n))
            .collect::<Vec<_>>()
            .join(", ");
        let keys = primary_key(&mut conn, &schema, &name, &shape)?;
        let rows = conn.query_text(&format!(
            "SELECT CAST(__$operation AS int), {select} \
             FROM {changes} WHERE __$start_lsn <= {} ORDER BY __$start_lsn, __$seqval, __$operation",
            binary(&last)
        ))?;
        let done = assemble(rows, &keys);
        // A whole range read ends at the newest LSN, so the next run does not read it again.
        let position = if cut { last } else { top };
        let built = batches(&shape, &done, usize::try_from(size).unwrap_or(8192))?;
        Ok(Self {
            batches: built.into_iter(),
            rows: done.len() as u64,
            position: Some(position),
        })
    }

    fn empty(position: Option<String>) -> Self {
        Self {
            batches: Vec::new().into_iter(),
            rows: 0,
            position,
        }
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows
    }

    /// The LSN of the last commit read: where the next run starts after.
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        self.position.clone()
    }
}

impl Iterator for SqlServerCdcReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}

/// The connector descriptor (E38-2).
pub struct SqlServerCdcConnector;
impl Connector for SqlServerCdcConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "sqlserver_cdc".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "one table per pipeline; inserts, updates and deletes as rows with _op; reads what the capture holds, no initial snapshot"
                            .into(),
                    ],
                    evidence: vec!["cdc suite".into()],
                },
                Capability {
                    name: "cdc".into(),
                    supported: true,
                    parameters: vec!["ordering=commit order".into()],
                    limitations: vec![
                        "reads SQL Server change tables (sys.sp_cdc_enable_table, run by SQL Server Agent); the captured column list is fixed when capture is enabled"
                            .into(),
                    ],
                    evidence: vec!["cdc suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: false,
                    parameters: vec![],
                    limitations: vec!["a source only".into()],
                    evidence: vec![],
                },
            ],
        }
    }
    fn validate(&self) -> Result<(), Diagnostic> {
        Ok(())
    }
    fn contract(&self) -> ConnectorContract {
        ConnectorContract {
            version: "platform/v1".into(),
            config_schema: "sqlserver_cdc/v1".into(),
            secret_reference_fields: vec!["url".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "commit".into(),
                "close".into(),
            ],
            schema_discovery: true,
            retry_policy: "caller-managed; a read whose checkpoint was not saved is delivered again".into(),
            state_semantics: "the LSN is the checkpoint, saved after the sink commit; a crash in between re-delivers, which a keyed sink applies idempotently".into(),
            telemetry_events: vec!["connector.connect".into(), "connector.read".into()],
            limitations: vec!["needs SQL Server Agent and capture enabled for the database and the table".into(), "changes removed by the capture cleanup before a run stop it (PLAT-CDC-003)".into()],
            conformance_evidence: vec!["apps/pipeline-cli/tests/cdc_mysql_sqlserver.rs::sqlserver_changes_are_replicated_in_commit_order".into(), "crates/connectors/src/change_rows.rs::transactions_stay_whole_and_stop_once_enough_is_read".into()],
        }
    }
}

#[cfg(test)]
mod descriptor_tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&SqlServerCdcConnector).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lsns_are_fixed_width_and_order_as_text() {
        assert_eq!(
            lsn("0x0000002a000001a80003", "c").unwrap(),
            "0x0000002A000001A80003"
        );
        assert!(lsn("0x12", "c").is_err());
        assert!(lsn("0x0000002A000001A8000G", "c").is_err());
        assert!(
            lsn("0x0000002A000001A80003", "c").unwrap()
                < lsn("0x0000002B000000000001", "c").unwrap()
        );
    }

    #[test]
    fn an_update_that_moves_the_key_is_a_delete_and_an_insert() {
        let row = |code: &str, id: &str, note: &str| {
            vec![Some(code.into()), Some(id.into()), Some(note.into())]
        };
        let rows = vec![
            row("2", "1", "a"),
            row("3", "1", "a"),
            row("4", "1", "b"),
            row("3", "1", "b"),
            row("4", "2", "b"),
            row("1", "2", "b"),
        ];
        let ops: Vec<(&str, Option<String>)> = assemble(rows, &[0])
            .into_iter()
            .map(|c| (c.op, c.values[0].clone()))
            .collect();
        assert_eq!(
            ops,
            [
                ("insert", Some("1".into())),
                ("update", Some("1".into())),
                ("delete", Some("1".into())),
                ("insert", Some("2".into())),
                ("delete", Some("2".into())),
            ]
        );
    }

    #[test]
    fn literals_and_kinds() {
        assert_eq!(literal("o'brien"), "N'o''brien'");
        assert_eq!(kind_of("BIGINT"), Kind::Int);
        assert_eq!(kind_of("float"), Kind::Float);
        assert_eq!(kind_of("decimal"), Kind::Text);
    }
}
