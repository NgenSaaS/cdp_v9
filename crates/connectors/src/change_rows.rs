//! Changes as rows, shared by the `MySQL` and SQL Server change-data-capture sources (E38-2).
//!
//! A change is one row of the table's columns, as text, plus its operation. The sources collect
//! whole transactions and stop at a transaction boundary once `max_changes` are read, like the
//! `PostgreSQL` source; this module turns what they collected into typed batches with `_op`.

use data_batch::arrow::array::{
    ArrayRef, Float64Builder, Int64Builder, RecordBatch, StringBuilder,
};
use data_batch::arrow::datatypes::{DataType, Field, Schema};
use platform_core::Diagnostic;
use std::sync::Arc;

/// How a column is typed in the batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Int,
    Float,
    Text,
}

impl Kind {
    fn arrow(self) -> DataType {
        match self {
            Self::Int => DataType::Int64,
            Self::Float => DataType::Float64,
            Self::Text => DataType::Utf8,
        }
    }
}

/// The columns of the followed table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shape {
    pub names: Vec<String>,
    pub kinds: Vec<Kind>,
}

/// One change: `insert`, `update` or `delete`, and the row's values as text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub op: &'static str,
    pub values: Vec<Option<String>>,
}

/// Builds batches of at most `size` changes: the table's columns, then `_op`.
///
/// # Errors
/// `PLAT-CDC-002` for a value that does not fit its column's type.
pub fn batches(
    shape: &Shape,
    changes: &[Change],
    size: usize,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let mut fields: Vec<Field> = shape
        .names
        .iter()
        .zip(&shape.kinds)
        .map(|(name, kind)| Field::new(name, kind.arrow(), true))
        .collect();
    fields.push(Field::new("_op", DataType::Utf8, false));
    let schema = Arc::new(Schema::new(fields));
    changes
        .chunks(size.max(1))
        .map(|chunk| {
            let mut arrays: Vec<ArrayRef> = Vec::new();
            for (i, (name, kind)) in shape.names.iter().zip(&shape.kinds).enumerate() {
                let values = chunk
                    .iter()
                    .map(|c| c.values.get(i).and_then(Option::as_deref));
                arrays.push(column(*kind, name, values)?);
            }
            let mut ops = StringBuilder::new();
            for c in chunk {
                ops.append_value(c.op);
            }
            arrays.push(Arc::new(ops.finish()));
            RecordBatch::try_new(schema.clone(), arrays).map_err(|e| {
                Diagnostic::invalid("spec.source.config.table", e.to_string())
                    .with_code("PLAT-CDC-002")
            })
        })
        .collect()
}

fn column<'a>(
    kind: Kind,
    name: &str,
    values: impl Iterator<Item = Option<&'a str>>,
) -> Result<ArrayRef, Diagnostic> {
    let bad = |what: &str| {
        Diagnostic::invalid(
            "spec.source.config.table",
            format!("column {name} holds a value that is not {what}"),
        )
        .with_code("PLAT-CDC-002")
    };
    Ok(match kind {
        Kind::Int => {
            let mut b = Int64Builder::new();
            for v in values {
                match v {
                    None => b.append_null(),
                    Some(t) => b.append_value(t.parse().map_err(|_| bad("a 64-bit integer"))?),
                }
            }
            Arc::new(b.finish())
        }
        Kind::Float => {
            let mut b = Float64Builder::new();
            for v in values {
                match v {
                    None => b.append_null(),
                    Some(t) => b.append_value(t.parse().map_err(|_| bad("a number"))?),
                }
            }
            Arc::new(b.finish())
        }
        Kind::Text => {
            let mut b = StringBuilder::new();
            for v in values {
                b.append_option(v);
            }
            Arc::new(b.finish())
        }
    })
}

/// Collects whole transactions until `max` changes are read.
#[derive(Debug)]
pub struct Transactions {
    max: usize,
    shape: Option<Shape>,
    open: Vec<Change>,
    open_shape: Option<Shape>,
    done: Vec<Change>,
    /// Where the last transaction taken ended (the source's own position).
    pub position: Option<String>,
    full: bool,
}

impl Transactions {
    #[must_use]
    pub fn new(max: usize) -> Self {
        Self {
            max: max.max(1),
            shape: None,
            open: Vec::new(),
            open_shape: None,
            done: Vec::new(),
            position: None,
            full: false,
        }
    }

    /// Adds a change to the open transaction, with the table's columns as the change saw them.
    pub fn change(&mut self, shape: &Shape, change: Change) {
        if self.open_shape.as_ref() != Some(shape) {
            // A transaction that saw two column lists ends the run before it.
            if self.open_shape.is_some() {
                self.full = true;
            }
            self.open_shape = Some(shape.clone());
        }
        self.open.push(change);
    }

    /// Closes the open transaction at `position`. Returns false once nothing more should be
    /// read: enough is collected, or the next transaction has other columns than this run's.
    pub fn commit(&mut self, position: String) -> bool {
        if self.full {
            return false;
        }
        if let Some(shape) = self.open_shape.take() {
            match &self.shape {
                Some(ours) if *ours != shape => {
                    // The column list changed: stop before this transaction; the next run
                    // starts here with the new columns.
                    self.open.clear();
                    self.full = true;
                    return false;
                }
                Some(_) => {}
                None => self.shape = Some(shape),
            }
        }
        self.done.append(&mut self.open);
        self.position = Some(position);
        if self.done.len() >= self.max {
            self.full = true;
        }
        !self.full
    }

    /// Ends the read: what was taken, and the columns it has.
    #[must_use]
    pub fn finish(self) -> (Option<Shape>, Vec<Change>, Option<String>) {
        (self.shape, self.done, self.position)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(names: &[&str]) -> Shape {
        Shape {
            names: names.iter().map(|n| (*n).to_owned()).collect(),
            kinds: names
                .iter()
                .map(|n| if *n == "id" { Kind::Int } else { Kind::Text })
                .collect(),
        }
    }

    fn row(op: &'static str, id: &str) -> Change {
        Change {
            op,
            values: vec![Some(id.into()), None],
        }
    }

    #[test]
    fn transactions_stay_whole_and_stop_once_enough_is_read() {
        let s = shape(&["id", "note"]);
        let mut t = Transactions::new(2);
        t.change(&s, row("insert", "1"));
        assert!(t.commit("a".into()));
        t.change(&s, row("insert", "2"));
        t.change(&s, row("update", "1"));
        assert!(!t.commit("b".into()), "three changes pass the limit of two");
        let (shape, done, position) = t.finish();
        assert_eq!(shape, Some(s));
        assert_eq!(done.len(), 3);
        assert_eq!(position.as_deref(), Some("b"));
    }

    #[test]
    fn a_changed_column_list_ends_the_read_before_that_transaction() {
        let mut t = Transactions::new(100);
        t.change(&shape(&["id", "note"]), row("insert", "1"));
        assert!(t.commit("a".into()));
        t.change(&shape(&["id", "note", "team"]), row("insert", "2"));
        assert!(!t.commit("b".into()));
        let (_, done, position) = t.finish();
        assert_eq!(done.len(), 1);
        assert_eq!(position.as_deref(), Some("a"));
    }

    #[test]
    fn an_open_transaction_is_not_taken() {
        let s = shape(&["id", "note"]);
        let mut t = Transactions::new(100);
        t.change(&s, row("insert", "1"));
        let (_, done, position) = t.finish();
        assert_eq!(done, Vec::<Change>::new());
        assert_eq!(position, None);
    }

    #[test]
    fn changes_become_typed_batches_with_the_operation() {
        let s = shape(&["id", "note"]);
        let changes = vec![row("insert", "1"), row("delete", "2"), row("insert", "3")];
        let out = batches(&s, &changes, 2).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(out[0].schema().field(2).name(), "_op");
        let bad = vec![row("insert", "x")];
        assert_eq!(batches(&s, &bad, 10).unwrap_err().code, "PLAT-CDC-002");
    }
}
