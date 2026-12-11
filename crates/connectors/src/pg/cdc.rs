//! `PostgreSQL` change data capture from logical replication (E11-2).
//!
//! The source reads the `pgoutput` stream of a logical slot through the
//! slot's SQL interface (`pg_logical_slot_peek_binary_changes`). Peeking does
//! not consume anything: the slot only moves forward (`pg_replication_slot_advance`)
//! after the sink has committed and the checkpoint has been saved. A crash in
//! between re-delivers the same transactions, which a keyed sink applies
//! idempotently.
//!
//! * Only whole, committed transactions are read, in commit order, and a run
//!   never ends inside one.
//! * Every change becomes a row of the table's columns plus `_op`
//!   (`insert`, `update` or `delete`). A delete carries the key columns (all
//!   columns with `REPLICA IDENTITY FULL`). An update that changes the key is
//!   a delete of the old key and an insert of the new one.
//! * The sink applies them with `mode: upsert`, `keys` and
//!   `deletes: { column: _op, value: delete }`; within a run the last change
//!   of each key wins.
//! * The column list is the table's at the time of the change. If it changes
//!   mid-stream, the run stops before the transaction that changed it, and
//!   the next run starts with the new columns.
//! * `TRUNCATE` and an unchanged oversized (`TOAST`) value (not sent by `PostgreSQL`
//!   unless the table has `REPLICA IDENTITY FULL`) fail the run: applying
//!   them silently would diverge the copy.
//!
//! Settings: `url`, `table` (`schema.name`, default schema `public`), `slot`,
//! `publication`, `create` (default true: create the slot and a publication
//! for the table when missing), `max_changes` (default 10,000, checked at
//! transaction boundaries), `batch_size`, `checkpoint` (set by the run).

use super::{connect, connector_error, db_error, quote};
use data_batch::arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, RecordBatch, StringBuilder,
};
use data_batch::arrow::datatypes::{DataType, Field, Schema};
use platform_core::Diagnostic;
use postgres::Client;
use serde_json::Value;
use std::sync::Arc;

const SETTINGS: &str = "PLAT-CDC-001";
const SCHEMA: &str = "PLAT-CDC-002";
const UNSUPPORTED: &str = "PLAT-CDC-003";
const PROTOCOL: &str = "PLAT-CDC-004";

fn invalid(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code(code)
}

/// One column of a relation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub oid: u32,
    pub key: bool,
}

/// A table as announced by a `Relation` message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Relation {
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
}

/// What a change did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Insert,
    Update,
    Delete,
}

impl Op {
    fn label(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

/// One decoded `pgoutput` message.
#[derive(Debug, PartialEq, Eq)]
pub enum Message {
    Begin,
    Commit {
        end_lsn: u64,
    },
    Relation {
        id: u32,
        relation: Relation,
    },
    Change {
        relation: u32,
        op: Op,
        old: Option<Tuple>,
        new: Option<Tuple>,
    },
    Truncate,
    Other,
}

/// A row of text values; `None` is null.
pub type Tuple = Vec<Cell>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cell {
    Null,
    /// An oversized (`TOAST`) value the server did not send.
    Unchanged,
    Text(String),
}

struct Bytes<'a>(&'a [u8]);

impl<'a> Bytes<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Diagnostic> {
        if self.0.len() < n {
            return Err(connector_error(
                PROTOCOL,
                "a replication message ended early",
                "report this with the server version",
            ));
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Ok(head)
    }
    fn u8(&mut self) -> Result<u8, Diagnostic> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, Diagnostic> {
        Ok(u16::from_be_bytes(
            self.take(2)?.try_into().unwrap_or_default(),
        ))
    }
    fn u32(&mut self) -> Result<u32, Diagnostic> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().unwrap_or_default(),
        ))
    }
    fn u64(&mut self) -> Result<u64, Diagnostic> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().unwrap_or_default(),
        ))
    }
    fn cstring(&mut self) -> Result<String, Diagnostic> {
        let end = self.0.iter().position(|b| *b == 0).ok_or_else(|| {
            connector_error(
                PROTOCOL,
                "a replication message ended early",
                "report this with the server version",
            )
        })?;
        let text = String::from_utf8_lossy(&self.0[..end]).into_owned();
        self.0 = &self.0[end + 1..];
        Ok(text)
    }
    fn tuple(&mut self) -> Result<Tuple, Diagnostic> {
        let count = self.u16()?;
        (0..count)
            .map(|_| match self.u8()? {
                b'n' => Ok(Cell::Null),
                b'u' => Ok(Cell::Unchanged),
                b't' => {
                    let len = self.u32()? as usize;
                    Ok(Cell::Text(
                        String::from_utf8_lossy(self.take(len)?).into_owned(),
                    ))
                }
                other => Err(connector_error(
                    PROTOCOL,
                    format!("unknown tuple column kind {other}"),
                    "only the text format is read",
                )),
            })
            .collect()
    }
}

/// Decodes one `pgoutput` (protocol version 1) message.
///
/// # Errors
/// `PLAT-CDC-004` for a message that is cut short or malformed.
pub fn decode(data: &[u8]) -> Result<Message, Diagnostic> {
    let mut b = Bytes(data);
    Ok(match b.u8()? {
        b'B' => Message::Begin,
        b'C' => {
            b.u8()?;
            b.u64()?;
            Message::Commit { end_lsn: b.u64()? }
        }
        b'R' => {
            let id = b.u32()?;
            let schema = b.cstring()?;
            let name = b.cstring()?;
            b.u8()?;
            let count = b.u16()?;
            let columns = (0..count)
                .map(|_| {
                    let flags = b.u8()?;
                    let name = b.cstring()?;
                    let oid = b.u32()?;
                    b.u32()?;
                    Ok(Column {
                        name,
                        oid,
                        key: flags & 1 == 1,
                    })
                })
                .collect::<Result<_, Diagnostic>>()?;
            Message::Relation {
                id,
                relation: Relation {
                    schema,
                    name,
                    columns,
                },
            }
        }
        b'I' => {
            let relation = b.u32()?;
            b.u8()?;
            Message::Change {
                relation,
                op: Op::Insert,
                old: None,
                new: Some(b.tuple()?),
            }
        }
        b'U' => {
            let relation = b.u32()?;
            let mut old = None;
            let mut kind = b.u8()?;
            if kind == b'K' || kind == b'O' {
                old = Some(b.tuple()?);
                kind = b.u8()?;
            }
            if kind != b'N' {
                return Err(connector_error(
                    PROTOCOL,
                    "an update has no new row",
                    "report this with the server version",
                ));
            }
            Message::Change {
                relation,
                op: Op::Update,
                old,
                new: Some(b.tuple()?),
            }
        }
        b'D' => {
            let relation = b.u32()?;
            b.u8()?;
            Message::Change {
                relation,
                op: Op::Delete,
                old: Some(b.tuple()?),
                new: None,
            }
        }
        b'T' => Message::Truncate,
        _ => Message::Other,
    })
}

/// One row to deliver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub op: Op,
    pub values: Vec<Option<String>>,
}

/// The result of reading a stretch of the stream.
#[derive(Debug, Default)]
pub struct Decoded {
    pub relation: Option<Relation>,
    pub changes: Vec<Change>,
    /// The end of the last transaction read, when there was one.
    pub end_lsn: Option<u64>,
}

/// Applies messages for one table, keeping whole transactions together.
pub struct Assembler {
    schema: String,
    table: String,
    max_changes: usize,
    ids: Vec<(u32, Relation)>,
    out: Decoded,
    pending: Vec<Change>,
    stopped: bool,
}

impl Assembler {
    #[must_use]
    pub fn new(schema: &str, table: &str, max_changes: usize) -> Self {
        Self {
            schema: schema.into(),
            table: table.into(),
            max_changes,
            ids: Vec::new(),
            out: Decoded::default(),
            pending: Vec::new(),
            stopped: false,
        }
    }

    fn ours(&self, id: u32) -> Option<&Relation> {
        self.ids
            .iter()
            .find(|(i, r)| *i == id && r.schema == self.schema && r.name == self.table)
            .map(|(_, r)| r)
    }

    /// Takes the next message; false once reading should stop.
    ///
    /// # Errors
    /// `PLAT-CDC-003` for a truncate or an unsent oversized (`TOAST`) value.
    pub fn push(&mut self, message: Message) -> Result<bool, Diagnostic> {
        if self.stopped {
            return Ok(false);
        }
        match message {
            Message::Relation { id, relation } => {
                if relation.schema == self.schema && relation.name == self.table {
                    match &self.out.relation {
                        Some(known) if known.columns != relation.columns => {
                            // The table changed shape: finish before this transaction.
                            self.pending.clear();
                            self.stopped = true;
                            return Ok(false);
                        }
                        _ => self.out.relation = Some(relation.clone()),
                    }
                }
                self.ids.retain(|(i, _)| *i != id);
                self.ids.push((id, relation));
            }
            Message::Change {
                relation,
                op,
                old,
                new,
            } => {
                if let Some(rel) = self.ours(relation).cloned() {
                    self.change(&rel, op, old, new)?;
                }
            }
            Message::Truncate => {
                return Err(invalid(
                    UNSUPPORTED,
                    "table",
                    "the source was truncated; a keyed copy cannot follow a TRUNCATE. Reload the target and recreate the slot",
                ));
            }
            Message::Commit { end_lsn } => {
                self.out.changes.append(&mut self.pending);
                self.out.end_lsn = Some(end_lsn);
                if self.out.changes.len() >= self.max_changes {
                    self.stopped = true;
                    return Ok(false);
                }
            }
            Message::Begin | Message::Other => {}
        }
        Ok(true)
    }

    fn change(
        &mut self,
        rel: &Relation,
        op: Op,
        old: Option<Tuple>,
        new: Option<Tuple>,
    ) -> Result<(), Diagnostic> {
        let width = rel.columns.len();
        let texts = |tuple: &Tuple, what: &str| -> Result<Vec<Option<String>>, Diagnostic> {
            tuple
                .iter()
                .map(|cell| match cell {
                    Cell::Null => Ok(None),
                    Cell::Text(t) => Ok(Some(t.clone())),
                    Cell::Unchanged => Err(invalid(
                        UNSUPPORTED,
                        "table",
                        format!(
                            "a {what} left a large (TOASTed) column unchanged, so its value was not sent. Run ALTER TABLE {}.{} REPLICA IDENTITY FULL",
                            rel.schema, rel.name
                        ),
                    )),
                })
                .collect()
        };
        if let (Op::Update, Some(old), Some(new)) = (op, &old, &new) {
            let key_moved = rel.columns.iter().enumerate().any(|(i, c)| {
                c.key
                    && old.get(i).is_some_and(|o| !matches!(o, Cell::Unchanged))
                    && old.get(i) != new.get(i)
            });
            if key_moved {
                let mut gone = texts(old, "key change")?;
                gone.resize(width, None);
                self.pending.push(Change {
                    op: Op::Delete,
                    values: gone,
                });
            }
        }
        let tuple = new.as_ref().or(old.as_ref()).ok_or_else(|| {
            connector_error(
                PROTOCOL,
                "a change has no row",
                "report this with the server version",
            )
        })?;
        let mut values = texts(tuple, op.label())?;
        values.resize(width, None);
        self.pending.push(Change { op, values });
        Ok(())
    }

    #[must_use]
    pub fn finish(self) -> Decoded {
        self.out
    }
}

fn arrow_type(oid: u32) -> DataType {
    match oid {
        16 => DataType::Boolean,
        20 | 21 | 23 => DataType::Int64,
        700 | 701 => DataType::Float64,
        _ => DataType::Utf8,
    }
}

/// The batch schema: the table's columns, then `_op`.
fn schema_of(relation: &Relation) -> Arc<Schema> {
    let mut fields: Vec<Field> = relation
        .columns
        .iter()
        .map(|c| Field::new(&c.name, arrow_type(c.oid), true))
        .collect();
    fields.push(Field::new("_op", DataType::Utf8, false));
    Arc::new(Schema::new(fields))
}

fn column_array(oid: u32, name: &str, values: &[&Option<String>]) -> Result<ArrayRef, Diagnostic> {
    let bad = |what: &str| {
        invalid(
            SCHEMA,
            "table",
            format!("column {name} holds a value that is not {what}"),
        )
    };
    Ok(match arrow_type(oid) {
        DataType::Boolean => {
            let mut b = BooleanBuilder::new();
            for v in values {
                match v.as_deref() {
                    None => b.append_null(),
                    Some("t") => b.append_value(true),
                    Some("f") => b.append_value(false),
                    Some(_) => return Err(bad("a boolean")),
                }
            }
            Arc::new(b.finish())
        }
        DataType::Int64 => {
            let mut b = Int64Builder::new();
            for v in values {
                match v.as_deref() {
                    None => b.append_null(),
                    Some(t) => b.append_value(t.parse().map_err(|_| bad("an integer"))?),
                }
            }
            Arc::new(b.finish())
        }
        DataType::Float64 => {
            let mut b = Float64Builder::new();
            for v in values {
                match v.as_deref() {
                    None => b.append_null(),
                    Some(t) => b.append_value(t.parse().map_err(|_| bad("a number"))?),
                }
            }
            Arc::new(b.finish())
        }
        _ => {
            let mut b = StringBuilder::new();
            for v in values {
                b.append_option(v.as_deref());
            }
            Arc::new(b.finish())
        }
    })
}

/// Builds batches of at most `size` changes.
///
/// # Errors
/// `PLAT-CDC-002` for a value that does not fit its column type.
pub fn batches(
    relation: &Relation,
    changes: &[Change],
    size: usize,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let schema = schema_of(relation);
    changes
        .chunks(size.max(1))
        .map(|chunk| {
            let mut arrays: Vec<ArrayRef> = Vec::new();
            for (i, column) in relation.columns.iter().enumerate() {
                let values: Vec<&Option<String>> = chunk.iter().map(|c| &c.values[i]).collect();
                arrays.push(column_array(column.oid, &column.name, &values)?);
            }
            let mut ops = StringBuilder::new();
            for c in chunk {
                ops.append_value(c.op.label());
            }
            arrays.push(Arc::new(ops.finish()));
            RecordBatch::try_new(schema.clone(), arrays)
                .map_err(|e| invalid(SCHEMA, "table", e.to_string()))
        })
        .collect()
}

/// Formats an LSN as `PostgreSQL` prints it: `16/B374D848`.
#[must_use]
pub fn lsn_text(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// What a run must acknowledge once its output is durable.
#[derive(Clone, Debug)]
pub struct Ack {
    pub url: String,
    pub config: Value,
    pub slot: String,
    pub lsn: String,
}

impl Ack {
    /// Moves the slot past what was delivered (idempotent).
    ///
    /// # Errors
    /// `PLAT-CDC-001` when the slot cannot be advanced.
    pub fn advance(&self) -> Result<(), Diagnostic> {
        let (mut client, _) = connect(&self.url, &self.config)?;
        advance(&mut client, &self.slot, &self.lsn)
    }
}

fn advance(client: &mut Client, slot: &str, lsn: &str) -> Result<(), Diagnostic> {
    client
        .execute(
            "SELECT pg_replication_slot_advance($1, $2::text::pg_lsn)
             WHERE $2::text::pg_lsn > (SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = $1)",
            &[&slot, &lsn],
        )
        .map(|_| ())
        .map_err(|e| db_error(SETTINGS, &e, "the replication slot could not be advanced; the next run will retry"))
}

fn setting(config: &Value, key: &str) -> Result<String, Diagnostic> {
    config
        .get(key)
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| invalid(SETTINGS, key, "required"))
}

/// Reads the pending changes of one table.
pub struct CdcReader {
    batches: std::vec::IntoIter<RecordBatch>,
    rows: u64,
    ack: Ack,
    lsn: Option<String>,
}

impl CdcReader {
    /// Connects, makes sure the slot and publication exist, catches the slot
    /// up to the committed checkpoint and reads what is pending.
    ///
    /// # Errors
    /// `PLAT-CDC-001` for settings or a server that is not ready,
    /// `-002` for a value that does not fit, `-003` for changes that cannot be
    /// followed and `-004` for an unreadable stream.
    pub fn open(url: &str, config: &Value) -> Result<Self, Diagnostic> {
        let table = setting(config, "table")?;
        let (schema, name) = table.split_once('.').unwrap_or(("public", table.as_str()));
        let slot = setting(config, "slot")?;
        let publication = setting(config, "publication")?;
        let create = config
            .get("create")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let max_changes = config
            .get("max_changes")
            .and_then(Value::as_u64)
            .unwrap_or(10_000);
        let size = config
            .get("batch_size")
            .and_then(Value::as_u64)
            .unwrap_or(8192);
        let (mut client, _) = connect(url, config)?;
        let fix = "needs wal_level=logical, a role with REPLICATION and a free replication slot";
        if create {
            client
                .execute(
                    "SELECT pg_create_logical_replication_slot($1, 'pgoutput')
                     WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
                    &[&slot],
                )
                .map_err(|e| db_error(SETTINGS, &e, fix))?;
            let exists = client
                .query_opt(
                    "SELECT 1 FROM pg_publication WHERE pubname = $1",
                    &[&publication],
                )
                .map_err(|e| db_error(SETTINGS, &e, fix))?;
            if exists.is_none() {
                client
                    .batch_execute(&format!(
                        "CREATE PUBLICATION {} FOR TABLE {}.{}",
                        quote(&publication),
                        quote(schema),
                        quote(name)
                    ))
                    .map_err(|e| {
                        db_error(SETTINGS, &e, "the role must own the table to publish it")
                    })?;
            }
        }
        if let Some(done) = config.get("checkpoint").and_then(Value::as_str) {
            advance(&mut client, &slot, done)?;
        }
        let rows = client
            .query(
                "SELECT data FROM pg_logical_slot_peek_binary_changes($1, NULL, NULL,
                    'proto_version', '1', 'publication_names', $2)",
                &[&slot, &publication],
            )
            .map_err(|e| {
                db_error(
                    SETTINGS,
                    &e,
                    "check that the slot and publication exist and the slot is not in use",
                )
            })?;
        let mut assembler = Assembler::new(
            schema,
            name,
            usize::try_from(max_changes).unwrap_or(usize::MAX),
        );
        for row in &rows {
            let data: Vec<u8> = row.get(0);
            if !assembler.push(decode(&data)?)? {
                break;
            }
        }
        let decoded = assembler.finish();
        let lsn = decoded.end_lsn.map(lsn_text);
        let (batches, count) = match &decoded.relation {
            Some(relation) if !decoded.changes.is_empty() => (
                batches(
                    relation,
                    &decoded.changes,
                    usize::try_from(size).unwrap_or(8192),
                )?,
                decoded.changes.len() as u64,
            ),
            _ => (Vec::new(), 0),
        };
        Ok(Self {
            batches: batches.into_iter(),
            rows: count,
            ack: Ack {
                url: url.to_owned(),
                config: config.clone(),
                slot,
                lsn: lsn.clone().unwrap_or_default(),
            },
            lsn: if count > 0 { lsn } else { None },
        })
    }

    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows
    }

    /// The end of the last transaction delivered; the run's checkpoint.
    #[must_use]
    pub fn cursor(&self) -> Option<String> {
        self.lsn.clone()
    }

    /// What to acknowledge after the checkpoint, when anything was read.
    #[must_use]
    pub fn ack(&self) -> Option<Ack> {
        self.lsn.as_ref().map(|_| self.ack.clone())
    }
}

impl Iterator for CdcReader {
    type Item = Result<RecordBatch, Diagnostic>;
    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next().map(Ok)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::cast_possible_truncation)]
    use super::*;

    fn relation(id: u32, columns: &[(&str, u32, bool)]) -> Vec<u8> {
        let mut m = vec![b'R'];
        m.extend(id.to_be_bytes());
        m.extend(b"public\0orders\0");
        m.push(b'd');
        m.extend((columns.len() as u16).to_be_bytes());
        for (name, oid, key) in columns {
            m.push(u8::from(*key));
            m.extend(name.as_bytes());
            m.push(0);
            m.extend(oid.to_be_bytes());
            m.extend((-1_i32).to_be_bytes());
        }
        m
    }

    fn tuple(cells: &[Option<&str>]) -> Vec<u8> {
        let mut m = (cells.len() as u16).to_be_bytes().to_vec();
        for cell in cells {
            match cell {
                None => m.push(b'n'),
                Some(t) => {
                    m.push(b't');
                    m.extend((t.len() as u32).to_be_bytes());
                    m.extend(t.as_bytes());
                }
            }
        }
        m
    }

    fn insert(id: u32, cells: &[Option<&str>]) -> Vec<u8> {
        let mut m = vec![b'I'];
        m.extend(id.to_be_bytes());
        m.push(b'N');
        m.extend(tuple(cells));
        m
    }

    fn commit(lsn: u64) -> Vec<u8> {
        let mut m = vec![b'C', 0];
        m.extend(0_u64.to_be_bytes());
        m.extend(lsn.to_be_bytes());
        m.extend(0_u64.to_be_bytes());
        m
    }

    fn run(messages: &[Vec<u8>], max: usize) -> Result<Decoded, Diagnostic> {
        let mut a = Assembler::new("public", "orders", max);
        for m in messages {
            if !a.push(decode(m)?)? {
                break;
            }
        }
        Ok(a.finish())
    }

    const COLUMNS: [(&str, u32, bool); 2] = [("id", 23, true), ("note", 25, false)];

    #[test]
    fn decodes_inserts_and_keeps_commits_whole() {
        let begin = vec![
            b'B', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
        ];
        let done = run(
            &[
                begin.clone(),
                relation(7, &COLUMNS),
                insert(7, &[Some("1"), Some("a")]),
                commit(100),
                begin,
                insert(7, &[Some("2"), None]),
            ],
            usize::MAX,
        )
        .unwrap();
        // The second transaction never committed, so it is not delivered.
        assert_eq!(done.changes.len(), 1);
        assert_eq!(done.changes[0].values, [Some("1".into()), Some("a".into())]);
        assert_eq!(done.end_lsn, Some(100));
    }

    #[test]
    fn a_key_change_is_a_delete_and_an_insert() {
        let mut update = vec![b'U'];
        update.extend(7_u32.to_be_bytes());
        update.push(b'K');
        update.extend(tuple(&[Some("1"), None]));
        update.push(b'N');
        update.extend(tuple(&[Some("2"), Some("moved")]));
        let done = run(&[relation(7, &COLUMNS), update, commit(5)], usize::MAX).unwrap();
        let ops: Vec<_> = done.changes.iter().map(|c| c.op).collect();
        assert_eq!(ops, [Op::Delete, Op::Update]);
        assert_eq!(done.changes[0].values[0].as_deref(), Some("1"));
    }

    #[test]
    fn stops_at_a_transaction_boundary_once_enough_is_read() {
        let msgs = [
            relation(7, &COLUMNS),
            insert(7, &[Some("1"), None]),
            insert(7, &[Some("2"), None]),
            commit(10),
            insert(7, &[Some("3"), None]),
            commit(20),
        ];
        let done = run(&msgs, 1).unwrap();
        assert_eq!(done.changes.len(), 2, "the whole first transaction");
        assert_eq!(done.end_lsn, Some(10));
    }

    #[test]
    fn a_changed_column_list_ends_the_read_before_that_transaction() {
        let wider = [("id", 23, true), ("note", 25, false), ("extra", 25, false)];
        let msgs = [
            relation(7, &COLUMNS),
            insert(7, &[Some("1"), None]),
            commit(10),
            relation(7, &wider),
            insert(7, &[Some("2"), None, None]),
            commit(20),
        ];
        let done = run(&msgs, usize::MAX).unwrap();
        assert_eq!(done.changes.len(), 1);
        assert_eq!(done.end_lsn, Some(10));
    }

    #[test]
    fn truncate_and_unsent_values_fail_loudly() {
        assert_eq!(
            run(&[vec![b'T', 0, 0, 0, 0, 0, 0, 0, 0, 0]], 1)
                .unwrap_err()
                .code,
            UNSUPPORTED
        );
        let mut toast = vec![b'I'];
        toast.extend(7_u32.to_be_bytes());
        toast.push(b'N');
        toast.extend([0, 2, b't', 0, 0, 0, 1, b'1', b'u']);
        let error = run(&[relation(7, &COLUMNS), toast, commit(1)], 1).unwrap_err();
        assert_eq!(error.code, UNSUPPORTED);
        assert!(error.message.contains("REPLICA IDENTITY FULL"));
    }

    #[test]
    fn rows_become_typed_batches_with_the_operation() {
        let rel = Relation {
            schema: "public".into(),
            name: "orders".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    oid: 23,
                    key: true,
                },
                Column {
                    name: "paid".into(),
                    oid: 16,
                    key: false,
                },
                Column {
                    name: "note".into(),
                    oid: 25,
                    key: false,
                },
            ],
        };
        let changes = [
            Change {
                op: Op::Insert,
                values: vec![Some("1".into()), Some("t".into()), Some("x".into())],
            },
            Change {
                op: Op::Delete,
                values: vec![Some("2".into()), None, None],
            },
        ];
        let out = batches(&rel, &changes, 10).unwrap();
        assert_eq!(out.len(), 1);
        let names: Vec<_> = out[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["id", "paid", "note", "_op"]);
        assert_eq!(out[0].num_rows(), 2);
        assert_eq!(lsn_text(0x16_B374_D848), "16/B374D848");
    }
}
