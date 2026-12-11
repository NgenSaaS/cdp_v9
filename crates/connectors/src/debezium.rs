//! Decoding of messages into rows: plain JSON objects, and Debezium change
//! events (E11-3). Both the `NATS` and the Kafka sources use it.
//!
//! A Debezium event becomes one row: the row's image after the change (the
//! image before it, for a delete), plus `__op` (`c` create, `u` update,
//! `d` delete, `r` snapshot read) and `__ts_ms` when the event carries one.
//! Both envelope shapes are accepted: with or without the `schema`/`payload`
//! wrapper. A sink with keys applies `c`, `u` and `r` as upserts. A delete
//! arrives as a row with `__op = 'd'`: the `PostgreSQL` sink applies it with
//! `deletes: { column: __op, value: d }`; other sinks write it as a row, so
//! filter on it or route it separately.
use data_batch::rows::{Row, row_from_object};
use platform_core::Diagnostic;
use serde_json::Value;

/// How a message becomes a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Json,
    Debezium,
}

impl Format {
    /// # Errors
    /// `PLAT-NATS-001`-style diagnostics are the caller's; this returns
    /// `None` for an unknown name.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "json" => Some(Self::Json),
            "debezium" => Some(Self::Debezium),
            _ => None,
        }
    }

    /// Decodes one message body. `Ok(None)` is a message that carries no row
    /// (a Kafka tombstone, or a Debezium truncate).
    ///
    /// # Errors
    /// `PLAT-DBZ-001` for a body that is not what the format needs.
    pub fn decode(self, body: &[u8], position: &str) -> Result<Option<Row>, Diagnostic> {
        let bad = |message: String| {
            Diagnostic::invalid("source", format!("message {position}: {message}"))
                .with_code("PLAT-DBZ-001")
        };
        if body.is_empty() {
            return Ok(None);
        }
        let value: Value =
            serde_json::from_slice(body).map_err(|e| bad(format!("not JSON: {e}")))?;
        match self {
            Self::Json => match value {
                Value::Object(object) => Ok(Some(row_from_object(object))),
                _ => Err(bad("not a JSON object".into())),
            },
            Self::Debezium => {
                let envelope = match value.get("payload") {
                    Some(payload) if payload.is_object() => payload,
                    _ => &value,
                };
                let op = envelope
                    .get("op")
                    .and_then(Value::as_str)
                    .ok_or_else(|| bad("not a Debezium change event (no op)".into()))?;
                let image = match op {
                    "c" | "u" | "r" => envelope.get("after"),
                    "d" => envelope.get("before"),
                    "t" => return Ok(None),
                    other => return Err(bad(format!("unknown op {other:?}"))),
                };
                let Some(Value::Object(image)) = image else {
                    return Err(bad(format!("op {op} carries no row image")));
                };
                let mut row = row_from_object(image.clone());
                row.insert("__op".into(), Value::String(op.to_owned()));
                if let Some(ts) = envelope
                    .get("ts_ms")
                    .or_else(|| envelope.get("source").and_then(|s| s.get("ts_ms")))
                    .filter(|t| t.is_number())
                {
                    row.insert("__ts_ms".into(), ts.clone());
                }
                Ok(Some(row))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(format: Format, body: &str) -> Result<Option<Row>, Diagnostic> {
        format.decode(body.as_bytes(), "7")
    }

    #[test]
    fn plain_json_is_one_row() {
        let row = decode(Format::Json, r#"{"id":1,"name":"ada"}"#)
            .unwrap()
            .unwrap();
        assert_eq!(row["id"], 1);
        assert!(decode(Format::Json, "[1]").is_err());
        assert!(decode(Format::Json, "nope").is_err());
        assert!(decode(Format::Json, "").unwrap().is_none());
    }

    #[test]
    fn create_update_and_snapshot_read_use_the_after_image() {
        for op in ["c", "u", "r"] {
            let body = format!(
                r#"{{"before":{{"id":1,"n":"old"}},"after":{{"id":1,"n":"new"}},"op":"{op}","ts_ms":1700}}"#
            );
            let row = decode(Format::Debezium, &body).unwrap().unwrap();
            assert_eq!(row["n"], "new");
            assert_eq!(row["__op"], op);
            assert_eq!(row["__ts_ms"], 1700);
        }
    }

    #[test]
    fn a_delete_uses_the_before_image() {
        let row = decode(
            Format::Debezium,
            r#"{"before":{"id":9},"after":null,"op":"d"}"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(row["id"], 9);
        assert_eq!(row["__op"], "d");
        assert!(!row.contains_key("__ts_ms"));
    }

    #[test]
    fn the_schema_payload_wrapper_and_source_timestamp_are_understood() {
        let row = decode(
            Format::Debezium,
            r#"{"schema":{"type":"struct"},"payload":{"after":{"id":2},"op":"c","source":{"ts_ms":55}}}"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(row["id"], 2);
        assert_eq!(row["__ts_ms"], 55);
    }

    #[test]
    fn truncates_and_tombstones_carry_no_row_and_other_bodies_are_refused() {
        assert!(decode(Format::Debezium, r#"{"op":"t"}"#).unwrap().is_none());
        assert!(decode(Format::Debezium, "").unwrap().is_none());
        for body in [r#"{"id":1}"#, r#"{"op":"c","after":null}"#, r#"{"op":"x"}"#] {
            let error = decode(Format::Debezium, body).unwrap_err();
            assert_eq!(error.code.as_str(), "PLAT-DBZ-001", "{body}");
        }
    }
}
