//! `MySQL` change data capture from the binary log (E38-2).
//!
//! The source reads the server's binary log the way a replica does (`COM_BINLOG_DUMP`, without
//! waiting at the end), from the position the last run committed. Nothing is held on the server:
//! the position is the run's checkpoint (`file:position`), saved after the sink commits. A crash
//! in between re-delivers the same transactions, which a keyed sink applies idempotently.
//!
//! * Only whole, committed transactions are read, in commit order; a run never ends inside one.
//! * Every change becomes a row of the table's columns plus `_op` (`insert`, `update` or
//!   `delete`). A delete carries the whole old row. An update that changes the primary key is a
//!   delete of the old key and an insert of the new one.
//! * Column names come from the log itself, so the server must log them
//!   (`binlog_row_metadata=FULL`; `binlog_format=ROW` and `binlog_row_image=FULL`, the
//!   defaults). If the column list changes mid-stream, the run stops before the transaction
//!   that has the new list, and the next run starts with it.
//! * The first run (no checkpoint) starts at the end of the log: take the initial copy with a
//!   `mysql` source first. A checkpoint whose log file was purged fails with `PLAT-CDC-003`.
//!
//! Settings: `url` (an account with `REPLICATION SLAVE` and `REPLICATION CLIENT`), `table`
//! (`database.table`), `server_id` (unique among the server's replicas; default derived from the
//! table), `max_changes` (default 10,000, checked at transaction boundaries), `batch_size`,
//! `checkpoint` (set by the run).

use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use crate::change_rows::{Change, Kind, Shape, Transactions, batches};
use data_batch::arrow::array::RecordBatch;
use mysql::binlog::events::{EventData, OptionalMetadataField, RowsEventData, TableMapEvent};
use mysql::binlog::row::BinlogRow;
use mysql::binlog::value::BinlogValue;
use mysql::consts::ColumnType;
use mysql::prelude::Queryable;
use platform_core::Diagnostic;
use serde_json::Value;

const SETTINGS: &str = "PLAT-CDC-001";
const UNSUPPORTED: &str = "PLAT-CDC-003";
const PROTOCOL: &str = "PLAT-CDC-004";

fn invalid(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code(code)
}

/// A position in the binary log, `file:position`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Position {
    pub file: String,
    pub pos: u64,
}

impl Position {
    /// Reads `file:position`.
    ///
    /// # Errors
    /// `PLAT-CDC-001` for anything else.
    pub fn parse(text: &str) -> Result<Self, Diagnostic> {
        text.rsplit_once(':')
            .and_then(|(file, pos)| {
                Some(Self {
                    file: file.to_owned(),
                    pos: pos.parse().ok()?,
                })
            })
            .filter(|p| !p.file.is_empty())
            .ok_or_else(|| {
                invalid(
                    SETTINGS,
                    "checkpoint",
                    "a MySQL checkpoint is binlog-file:position",
                )
            })
    }

    #[must_use]
    pub fn text(&self) -> String {
        format!("{}:{}", self.file, self.pos)
    }
}

/// A server id for the dump connection, stable for a table: 1,000,000 to 2,000,000,000.
#[must_use]
pub fn server_id_for(table: &str) -> u32 {
    // FNV-1a, so the id does not change between builds.
    let hash = table.bytes().fold(0x811c_9dc5_u32, |h, b| {
        (h ^ u32::from(b)).wrapping_mul(0x0100_0193)
    });
    1_000_000 + hash % 1_999_000_000
}

/// A log file name, without anything past its printable characters.
fn log_name(raw: &str) -> String {
    raw.chars().take_while(char::is_ascii_graphic).collect()
}

fn kind_of(column: ColumnType) -> Kind {
    use ColumnType::{
        MYSQL_TYPE_DOUBLE, MYSQL_TYPE_FLOAT, MYSQL_TYPE_INT24, MYSQL_TYPE_LONG,
        MYSQL_TYPE_LONGLONG, MYSQL_TYPE_SHORT, MYSQL_TYPE_TINY, MYSQL_TYPE_YEAR,
    };
    match column {
        MYSQL_TYPE_TINY | MYSQL_TYPE_SHORT | MYSQL_TYPE_INT24 | MYSQL_TYPE_LONG
        | MYSQL_TYPE_LONGLONG | MYSQL_TYPE_YEAR => Kind::Int,
        MYSQL_TYPE_FLOAT | MYSQL_TYPE_DOUBLE => Kind::Float,
        _ => Kind::Text,
    }
}

/// The table's columns and primary key as the log describes them.
fn shape_of(map: &TableMapEvent<'_>) -> Result<(Shape, Vec<usize>), Diagnostic> {
    let count = usize::try_from(map.columns_count()).unwrap_or(0);
    let mut names = Vec::new();
    let mut keys = Vec::new();
    for field in map.iter_optional_meta() {
        match field.map_err(|e| invalid(PROTOCOL, "table", e.to_string()))? {
            OptionalMetadataField::ColumnName(list) => {
                for name in list.iter_names() {
                    names.push(
                        name.map_err(|e| invalid(PROTOCOL, "table", e.to_string()))?
                            .name()
                            .into_owned(),
                    );
                }
            }
            OptionalMetadataField::SimplePrimaryKey(key) => {
                for index in key.iter_indexes() {
                    let index = index.map_err(|e| invalid(PROTOCOL, "table", e.to_string()))?;
                    keys.push(usize::try_from(index).unwrap_or(usize::MAX));
                }
            }
            _ => {}
        }
    }
    if names.len() != count {
        return Err(invalid(
            SETTINGS,
            "url",
            "the binary log does not carry column names: set binlog_row_metadata=FULL on the server",
        ));
    }
    let kinds = (0..count)
        .map(|i| {
            map.get_column_type(i)
                .ok()
                .flatten()
                .map_or(Kind::Text, kind_of)
        })
        .collect();
    Ok((Shape { names, kinds }, keys))
}

fn cell(value: Option<&BinlogValue<'_>>) -> Result<Option<String>, Diagnostic> {
    match value {
        None => Ok(None),
        Some(BinlogValue::Value(v)) => Ok(crate::mysql_io::text(v)),
        Some(BinlogValue::Jsonb(j)) => serde_json::Value::try_from(j.clone())
            .map(|v| Some(v.to_string()))
            .map_err(|e| invalid(PROTOCOL, "table", format!("a JSON value: {e}"))),
        Some(BinlogValue::JsonDiff(_)) => Err(invalid(
            UNSUPPORTED,
            "table",
            "partial JSON updates cannot be followed: set binlog_row_value_options to empty",
        )),
    }
}

fn values(row: &BinlogRow) -> Result<Vec<Option<String>>, Diagnostic> {
    (0..row.len()).map(|i| cell(row.as_ref(i))).collect()
}

/// The changes of one rows event.
fn changes(
    rows: &RowsEventData<'_>,
    map: &TableMapEvent<'_>,
    keys: &[usize],
) -> Result<Vec<Change>, Diagnostic> {
    let op = match rows {
        RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => "insert",
        RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => "delete",
        RowsEventData::UpdateRowsEvent(_) | RowsEventData::UpdateRowsEventV1(_) => "update",
        RowsEventData::PartialUpdateRowsEvent(_) => {
            return Err(invalid(
                UNSUPPORTED,
                "table",
                "partial JSON updates cannot be followed: set binlog_row_value_options to empty",
            ));
        }
    };
    let mut out = Vec::new();
    for pair in rows.rows(map) {
        let (before, after) = pair.map_err(|e| invalid(PROTOCOL, "table", e.to_string()))?;
        let before = before.as_ref().map(values).transpose()?;
        let after = after.as_ref().map(values).transpose()?;
        match (op, before, after) {
            ("update", Some(old), Some(new)) => {
                let moved = !keys.is_empty() && keys.iter().any(|&k| old.get(k) != new.get(k));
                if moved {
                    out.push(Change {
                        op: "delete",
                        values: old,
                    });
                    out.push(Change {
                        op: "insert",
                        values: new,
                    });
                } else {
                    out.push(Change {
                        op: "update",
                        values: new,
                    });
                }
            }
            ("delete", Some(old), _) => out.push(Change { op, values: old }),
            (_, _, Some(new)) => out.push(Change { op, values: new }),
            _ => {
                return Err(invalid(
                    UNSUPPORTED,
                    "table",
                    "a row image is missing: set binlog_row_image=FULL on the server",
                ));
            }
        }
    }
    Ok(out)
}

fn server_error(e: &mysql::Error) -> Diagnostic {
    match e {
        // ER_MASTER_FATAL_ERROR_READING_BINLOG: the file is gone or the position is wrong.
        mysql::Error::MySqlError(err) if err.code == 1236 => invalid(
            UNSUPPORTED,
            "checkpoint",
            "the binary log at the checkpoint is no longer on the server (purged); copy the table again and clear the pipeline's checkpoint",
        ),
        other => invalid(
            SETTINGS,
            "url",
            format!(
                "the binary log cannot be read: {}",
                platform_core::redact(&other.to_string())
            ),
        )
        .with_remediation("the account needs REPLICATION SLAVE and REPLICATION CLIENT"),
    }
}

/// The end of the log now.
fn log_end(url: &str, config: &Value) -> Result<Position, Diagnostic> {
    let mut conn = crate::mysql_io::connect(url, config)?;
    // SHOW BINARY LOG STATUS from MySQL 8.2; SHOW MASTER STATUS before it, and in MariaDB.
    let row: Option<mysql::Row> = conn
        .query_first("SHOW BINARY LOG STATUS")
        .or_else(|_| conn.query_first("SHOW MASTER STATUS"))
        .map_err(|e| server_error(&e))?;
    let row = row.ok_or_else(|| {
        invalid(
            SETTINGS,
            "url",
            "binary logging is off on the server (log_bin)",
        )
    })?;
    let file: Option<String> = row.get(0);
    let pos: Option<u64> = row.get(1);
    match (file, pos) {
        (Some(file), Some(pos)) => Ok(Position { file, pos }),
        _ => Err(invalid(
            SETTINGS,
            "url",
            "the server did not report its log position",
        )),
    }
}

/// Reads the committed changes of one table since the checkpoint.
pub struct MySqlCdcReader {
    batches: std::vec::IntoIter<RecordBatch>,
    rows: u64,
    position: String,
}

impl MySqlCdcReader {
    /// Reads what the log holds for the table past the checkpoint, up to `max_changes`.
    ///
    /// # Errors
    /// `PLAT-CDC-001` for settings or a server that is not set up, `-002` for a value that does
    /// not fit, `-003` for changes that cannot be followed, `-004` for an unreadable log.
    pub fn open(url: &str, config: &Value) -> Result<Self, Diagnostic> {
        let table = config
            .get("table")
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| invalid(SETTINGS, "table", "required: database.table"))?;
        let (database, name) = table
            .split_once('.')
            .ok_or_else(|| invalid(SETTINGS, "table", "write the table as database.table"))?;
        let server_id = match config.get("server_id").and_then(Value::as_u64) {
            Some(id) => u32::try_from(id)
                .ok()
                .filter(|id| *id > 0)
                .ok_or_else(|| invalid(SETTINGS, "server_id", "1 to 4294967295"))?,
            None => server_id_for(table),
        };
        let max = config
            .get("max_changes")
            .and_then(Value::as_u64)
            .unwrap_or(10_000);
        let size = config
            .get("batch_size")
            .and_then(Value::as_u64)
            .unwrap_or(8192);
        let start = match config.get("checkpoint").and_then(Value::as_str) {
            Some(text) => Position::parse(text)?,
            None => log_end(url, config)?,
        };
        let conn = crate::mysql_io::connect(url, config)?;
        let request = mysql::BinlogRequest::new(server_id)
            .with_filename(start.file.as_bytes().to_vec())
            .with_pos(start.pos)
            .with_flags(mysql::BinlogDumpFlags::BINLOG_DUMP_NON_BLOCK);
        let mut stream = conn
            .get_binlog_stream(request)
            .map_err(|e| server_error(&e))?;
        let mut taken = Transactions::new(usize::try_from(max).unwrap_or(usize::MAX));
        let mut file = start.file.clone();
        while let Some(event) = stream.next() {
            let event = event.map_err(|e| server_error(&e))?;
            let next = u64::from(event.header().log_pos());
            let data = event
                .read_data()
                .map_err(|e| invalid(PROTOCOL, "table", e.to_string()))?;
            let more = match data {
                Some(EventData::RotateEvent(rotate)) => {
                    // The first event names the file asked for (a "fake" rotate, sent before
                    // the checksum setting is known, so its name can carry the checksum).
                    if next != 0 && !rotate.is_fake() {
                        file = log_name(&rotate.name());
                    }
                    true
                }
                Some(EventData::RowsEvent(rows)) => {
                    if let Some(map) = stream.get_tme(rows.table_id())
                        && map.database_name() == database
                        && map.table_name() == name
                    {
                        let (shape, keys) = shape_of(map)?;
                        for change in changes(&rows, map, &keys)? {
                            taken.change(&shape, change);
                        }
                    }
                    true
                }
                Some(EventData::XidEvent(_)) => taken.commit(format!("{file}:{next}")),
                Some(EventData::QueryEvent(query)) if query.query() != "BEGIN" => {
                    // COMMIT of a non-transactional table, or a DDL statement.
                    taken.commit(format!("{file}:{next}"))
                }
                Some(EventData::TransactionPayloadEvent(_)) => {
                    return Err(invalid(
                        UNSUPPORTED,
                        "url",
                        "compressed transactions cannot be followed: set binlog_transaction_compression=OFF",
                    ));
                }
                _ => true,
            };
            if !more {
                break;
            }
        }
        let (shape, done, position) = taken.finish();
        let built = match &shape {
            Some(shape) if !done.is_empty() => {
                batches(shape, &done, usize::try_from(size).unwrap_or(8192))?
            }
            _ => Vec::new(),
        };
        Ok(Self {
            batches: built.into_iter(),
            rows: done.len() as u64,
            position: position.unwrap_or_else(|| start.text()),
        })
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows
    }

    /// Where the next run starts: the end of the last transaction taken, or where this one
    /// started when nothing was read (so the first run records the end of the log).
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        Some(self.position.clone())
    }
}

impl Iterator for MySqlCdcReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}

/// The connector descriptor (E38-2).
pub struct MySqlCdcConnector;
impl Connector for MySqlCdcConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: "mysql_cdc".into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "one table per pipeline; inserts, updates and deletes as rows with _op; starts at the end of the log, no initial snapshot"
                            .into(),
                    ],
                    evidence: vec!["cdc suite".into()],
                },
                Capability {
                    name: "cdc".into(),
                    supported: true,
                    parameters: vec!["ordering=commit order".into()],
                    limitations: vec![
                        "needs binlog_format=ROW, binlog_row_image=FULL and binlog_row_metadata=FULL; a changed column list ends the run before that transaction"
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
            config_schema: "mysql_cdc/v1".into(),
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
            state_semantics: "the log position is the checkpoint, saved after the sink commit; a crash in between re-delivers, which a keyed sink applies idempotently".into(),
            telemetry_events: vec!["connector.connect".into(), "connector.read".into()],
            limitations: vec!["an account with REPLICATION SLAVE and REPLICATION CLIENT".into(), "a purged log file at the checkpoint stops the run (PLAT-CDC-003)".into(), "compressed transactions and partial JSON updates are refused".into()],
            conformance_evidence: vec!["apps/pipeline-cli/tests/cdc_mysql_sqlserver.rs::mysql_changes_are_replicated_in_commit_order".into(), "crates/connectors/src/change_rows.rs::transactions_stay_whole_and_stop_once_enough_is_read".into()],
        }
    }
}

#[cfg(test)]
mod descriptor_tests {
    use super::*;
    #[test]
    fn declared_contract_passes_shared_verification() {
        crate::api::verify_connector(&MySqlCdcConnector).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_read_back() {
        let p = Position::parse("binlog.000003:1543").unwrap();
        assert_eq!(p.file, "binlog.000003");
        assert_eq!(p.pos, 1543);
        assert_eq!(p.text(), "binlog.000003:1543");
        assert_eq!(Position::parse("nope").unwrap_err().code, SETTINGS);
        assert_eq!(Position::parse(":12").unwrap_err().code, SETTINGS);
    }

    #[test]
    fn a_log_name_stops_at_unprintable_bytes() {
        assert_eq!(log_name("binlog.000002"), "binlog.000002");
        assert_eq!(log_name("binlog.000001\u{1f}-\u{fffd}o"), "binlog.000001");
    }

    #[test]
    fn a_server_id_is_stable_and_in_range() {
        let a = server_id_for("shop.orders");
        assert_eq!(a, server_id_for("shop.orders"));
        assert_ne!(a, server_id_for("shop.items"));
        assert!((1_000_000..2_000_000_000).contains(&a));
    }
}
