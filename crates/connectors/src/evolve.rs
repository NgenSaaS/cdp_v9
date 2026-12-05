//! Additive schema evolution of database targets (E7-6): output columns
//! missing from the target table are added as nullable columns, with a type
//! mapped from Arrow. Existing columns are never changed or dropped.

use data_batch::arrow::datatypes::{DataType, TimeUnit};
use platform_core::Diagnostic;
use serde_json::Value;

fn evolve_error(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("spec.sink.config.schema_drift", message).with_code("PLAT-DRIFT-004")
}

/// The column type to add, in a database's dialect.
#[must_use]
pub fn column_type(dialect: &str, data_type: &DataType) -> String {
    let (p, s) = match data_type {
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => (*p, *s),
        _ => (0, 0),
    };
    let zoned = matches!(data_type, DataType::Timestamp(_, Some(_)));
    let kind = match data_type {
        DataType::Boolean => "bool",
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => "small",
        DataType::Int32 | DataType::UInt16 => "int",
        DataType::Int64 | DataType::UInt32 => "big",
        DataType::Float16 | DataType::Float32 => "real",
        DataType::Float64 => "double",
        DataType::UInt64 => "u64",
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => "decimal",
        DataType::Date32 | DataType::Date64 => "date",
        DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond,
            _,
        ) => {
            if zoned {
                "timestamptz"
            } else {
                "timestamp"
            }
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "binary",
        _ => "text",
    };
    let decimal = format!(
        "{}({p},{s})",
        if dialect == "postgresql" {
            "numeric"
        } else {
            "DECIMAL"
        }
    );
    match (dialect, kind) {
        ("postgresql", "bool") => "boolean".into(),
        ("postgresql", "small") => "smallint".into(),
        ("postgresql", "int") => "integer".into(),
        ("postgresql", "big") => "bigint".into(),
        ("postgresql", "real") => "real".into(),
        ("postgresql", "double") => "double precision".into(),
        ("postgresql", "u64") => "numeric(20,0)".into(),
        ("postgresql", "date") => "date".into(),
        ("postgresql", "timestamp") => "timestamp".into(),
        ("postgresql", "timestamptz") => "timestamptz".into(),
        ("postgresql", "binary") => "bytea".into(),
        ("postgresql", "text") => "text".into(),
        ("mysql", "bool") => "BOOLEAN".into(),
        ("mysql", "real") => "FLOAT".into(),
        ("mysql", "double") => "DOUBLE".into(),
        ("mysql", "u64") => "BIGINT UNSIGNED".into(),
        ("mysql", "timestamp" | "timestamptz") => "DATETIME(6)".into(),
        ("mysql", "binary") => "LONGBLOB".into(),
        ("mysql", "text") => "LONGTEXT".into(),
        // SQL Server, and the types MySQL shares with it.
        (_, "bool") => "BIT".into(),
        (_, "small") => "SMALLINT".into(),
        (_, "int") => "INT".into(),
        (_, "big") => "BIGINT".into(),
        (_, "real") => "REAL".into(),
        (_, "double") => "FLOAT".into(),
        (_, "u64") => "DECIMAL(20,0)".into(),
        (_, "date") => "DATE".into(),
        (_, "timestamp") => "DATETIME2(6)".into(),
        (_, "timestamptz") => "DATETIMEOFFSET(6)".into(),
        (_, "binary") => "VARBINARY(MAX)".into(),
        (_, "decimal") => decimal,
        _ => "NVARCHAR(MAX)".into(),
    }
}

/// Adds the columns missing from the sink's table; returns their names.
///
/// # Errors
/// Returns a diagnostic for a connector that cannot evolve (ODBC) or a
/// failed statement; nothing is written to the table either way.
pub fn add_columns(
    connector: &str,
    url: &str,
    config: &Value,
    columns: &[(String, DataType)],
) -> Result<Vec<String>, Diagnostic> {
    let table = config
        .get("table")
        .and_then(Value::as_str)
        .ok_or_else(|| Diagnostic::invalid("spec.sink.config.table", "required"))?;
    match connector {
        "postgresql" => postgres(url, config, table, columns),
        "mysql" => mysql(url, config, table, columns),
        "sqlserver" => sqlserver(url, config, table, columns),
        other => Err(evolve_error(format!(
            "the {other} sink cannot add columns; add them to the table, or use ignore_new"
        ))),
    }
}

fn missing<'a>(
    existing: &[String],
    columns: &'a [(String, DataType)],
) -> Vec<&'a (String, DataType)> {
    columns
        .iter()
        .filter(|(name, _)| !existing.iter().any(|e| e.eq_ignore_ascii_case(name)))
        .collect()
}

fn postgres(
    url: &str,
    config: &Value,
    table: &str,
    columns: &[(String, DataType)],
) -> Result<Vec<String>, Diagnostic> {
    let mut client = crate::pg::connect(url, config)?.0;
    let failed = |e: postgres::Error| evolve_error(format!("cannot add columns to {table}: {e}"));
    let quoted: Option<String> = client
        .query_one("SELECT to_regclass($1)::text", &[&table])
        .map_err(failed)?
        .get(0);
    let quoted = quoted.ok_or_else(|| evolve_error(format!("table {table} does not exist")))?;
    let existing: Vec<String> = client
        .query(
            "SELECT attname::text FROM pg_attribute
             WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped",
            &[&table],
        )
        .map_err(failed)?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let mut added = Vec::new();
    for (name, data_type) in missing(&existing, columns) {
        client
            .batch_execute(&format!(
                "ALTER TABLE {quoted} ADD COLUMN IF NOT EXISTS \"{}\" {}",
                name.replace('"', "\"\""),
                column_type("postgresql", data_type)
            ))
            .map_err(failed)?;
        added.push(name.clone());
    }
    Ok(added)
}

fn mysql(
    url: &str,
    config: &Value,
    table: &str,
    columns: &[(String, DataType)],
) -> Result<Vec<String>, Diagnostic> {
    use mysql::prelude::Queryable;
    let mut conn = crate::mysql_io::connect(url, config)?;
    let failed = |e: mysql::Error| evolve_error(format!("cannot add columns to {table}: {e}"));
    let (schema, name) = table
        .split_once('.')
        .map_or((None, table), |(s, t)| (Some(s), t));
    let existing: Vec<String> = conn
        .exec(
            "SELECT column_name FROM information_schema.columns
             WHERE table_schema = COALESCE(?, DATABASE()) AND table_name = ?",
            (schema, name),
        )
        .map_err(failed)?;
    if existing.is_empty() {
        return Err(evolve_error(format!("table {table} does not exist")));
    }
    let quote = |s: &str| format!("`{}`", s.replace('`', "``"));
    let quoted = table.split('.').map(quote).collect::<Vec<_>>().join(".");
    let mut added = Vec::new();
    for (column, data_type) in missing(&existing, columns) {
        conn.query_drop(format!(
            "ALTER TABLE {quoted} ADD COLUMN {} {} NULL",
            quote(column),
            column_type("mysql", data_type)
        ))
        .map_err(failed)?;
        added.push(column.clone());
    }
    Ok(added)
}

fn sqlserver(
    url: &str,
    config: &Value,
    table: &str,
    columns: &[(String, DataType)],
) -> Result<Vec<String>, Diagnostic> {
    let mut conn = crate::sqlserver_io::connect(url, config)?;
    let literal = table.replace('\'', "''");
    let existing: Vec<String> = conn
        .query_text(&format!(
            "SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(N'{literal}')"
        ))?
        .into_iter()
        .filter_map(|row| row.into_iter().next().flatten())
        .collect();
    if existing.is_empty() {
        return Err(evolve_error(format!("table {table} does not exist")));
    }
    let quote = |s: &str| format!("[{}]", s.replace(']', "]]"));
    let quoted = table.split('.').map(quote).collect::<Vec<_>>().join(".");
    let mut added = Vec::new();
    for (column, data_type) in missing(&existing, columns) {
        conn.execute(&format!(
            "ALTER TABLE {quoted} ADD {} {} NULL",
            quote(column),
            column_type("sqlserver", data_type)
        ))?;
        added.push(column.clone());
    }
    Ok(added)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn types_map_per_dialect() {
        let decimal = DataType::Decimal128(12, 2);
        let zoned = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        assert_eq!(column_type("postgresql", &decimal), "numeric(12,2)");
        assert_eq!(column_type("mysql", &decimal), "DECIMAL(12,2)");
        assert_eq!(column_type("sqlserver", &zoned), "DATETIMEOFFSET(6)");
        assert_eq!(column_type("postgresql", &zoned), "timestamptz");
        assert_eq!(column_type("mysql", &DataType::Utf8), "LONGTEXT");
        assert_eq!(column_type("sqlserver", &DataType::Int64), "BIGINT");
    }
}
