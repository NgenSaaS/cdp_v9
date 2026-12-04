//! `PostgreSQL` binary wire values <-> Arrow (E5-1).
//!
//! The sink writes the binary `COPY` format and the source reads binary
//! results, both encoded here so every supported type has one definition.
use data_batch::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
    Float64Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
};
use data_batch::arrow::compute::{CastOptions, cast_with_options};
use data_batch::arrow::datatypes::{
    DataType as Arrow, Date32Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    TimeUnit, TimestampMicrosecondType,
};
use platform_core::Diagnostic;
use std::sync::Arc;

/// Days and microseconds between 1970-01-01 and `PostgreSQL`'s 2000-01-01 epoch.
const EPOCH_DAYS: i32 = 10_957;
const EPOCH_MICROS: i64 = 946_684_800_000_000;

/// A `PostgreSQL` column type the connector reads and writes in binary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PgType {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    /// `numeric(precision, scale)`; `None` when the column declares no precision.
    Numeric(Option<(u8, i8)>),
    /// text, varchar, bpchar, name, enum labels and other text-sent types.
    Text,
    Json,
    Jsonb,
    Uuid,
    Bytea,
    Date,
    Timestamp,
    Timestamptz,
}

impl PgType {
    /// Maps a catalog type. `typtype` 'e' (enum) is sent as text.
    #[must_use]
    pub fn from_catalog(name: &str, typtype: Option<char>, typmod: i32) -> Option<Self> {
        if typtype == Some('e') {
            return Some(Self::Text);
        }
        Some(match name {
            "bool" => Self::Bool,
            "int2" => Self::Int2,
            "int4" => Self::Int4,
            "int8" => Self::Int8,
            "float4" => Self::Float4,
            "float8" => Self::Float8,
            "numeric" => Self::Numeric(numeric_typmod(typmod)),
            "text" | "varchar" | "bpchar" | "name" | "citext" | "xml" => Self::Text,
            "json" => Self::Json,
            "jsonb" => Self::Jsonb,
            "uuid" => Self::Uuid,
            "bytea" => Self::Bytea,
            "date" => Self::Date,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::Timestamptz,
            _ => return None,
        })
    }

    /// The Arrow type a source column of this type produces.
    #[must_use]
    pub fn arrow(&self) -> Arrow {
        match self {
            Self::Bool => Arrow::Boolean,
            Self::Int2 | Self::Int4 | Self::Int8 => Arrow::Int64,
            Self::Float4 | Self::Float8 => Arrow::Float64,
            Self::Numeric(Some((p, s))) if *p <= 38 => Arrow::Decimal128(*p, *s),
            Self::Bytea => Arrow::Binary,
            Self::Date => Arrow::Date32,
            Self::Timestamp => Arrow::Timestamp(TimeUnit::Microsecond, None),
            Self::Timestamptz => {
                Arrow::Timestamp(TimeUnit::Microsecond, Some(platform_core::UTC_ZONE.into()))
            }
            _ => Arrow::Utf8,
        }
    }

    /// Whether the Arrow field should carry the JSON semantic marker.
    #[must_use]
    pub fn is_json(&self) -> bool {
        matches!(self, Self::Json | Self::Jsonb)
    }
}

/// Decodes `numeric(p, s)` from `atttypmod`.
#[must_use]
pub fn numeric_typmod(typmod: i32) -> Option<(u8, i8)> {
    if typmod < 4 {
        return None;
    }
    let value = typmod - 4;
    let precision = u8::try_from((value >> 16) & 0xffff).ok()?;
    let scale = i8::try_from(value & 0xffff).ok()?;
    Some((precision, scale))
}

fn conversion(column: &str, target: &str) -> Diagnostic {
    Diagnostic::invalid(
        format!("column {column}"),
        format!("a value cannot be converted to the target type {target}"),
    )
    .with_code("PLAT-PG-004")
    .with_remediation("clean or cast the column before the sink, or change the target column type")
}

fn cast(column: &str, target: &str, array: &ArrayRef, to: &Arrow) -> Result<ArrayRef, Diagnostic> {
    if array.data_type() == to {
        return Ok(array.clone());
    }
    // Arrow's messages quote the offending value, so they are replaced.
    cast_with_options(
        array,
        to,
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )
    .map_err(|_| conversion(column, target))
}

/// One column of a batch, prepared for binary COPY into a `PostgreSQL` type.
pub struct Encoder {
    pg: PgType,
    column: String,
    array: ArrayRef,
}

impl Encoder {
    /// Converts an Arrow column to the representation the target type needs.
    ///
    /// # Errors
    /// Returns `PLAT-PG-004` when a value cannot convert (the value is not shown).
    pub fn new(column: &str, pg: PgType, array: &ArrayRef) -> Result<Self, Diagnostic> {
        let target = format!("{pg:?}").to_lowercase();
        let to = match &pg {
            PgType::Bool => Arrow::Boolean,
            PgType::Int2 => Arrow::Int16,
            PgType::Int4 => Arrow::Int32,
            PgType::Int8 => Arrow::Int64,
            PgType::Float4 => Arrow::Float32,
            PgType::Float8 => Arrow::Float64,
            PgType::Bytea => Arrow::Binary,
            PgType::Date => Arrow::Date32,
            // Zoned input keeps its instant; text is parsed as UTC unless it
            // carries an offset.
            PgType::Timestamp | PgType::Timestamptz => match array.data_type() {
                Arrow::Timestamp(_, Some(zone)) => {
                    Arrow::Timestamp(TimeUnit::Microsecond, Some(zone.clone()))
                }
                Arrow::Utf8 | Arrow::LargeUtf8 | Arrow::Utf8View => {
                    Arrow::Timestamp(TimeUnit::Microsecond, Some(platform_core::UTC_ZONE.into()))
                }
                _ => Arrow::Timestamp(TimeUnit::Microsecond, None),
            },
            PgType::Numeric(_) | PgType::Text | PgType::Json | PgType::Jsonb | PgType::Uuid => {
                Arrow::Utf8
            }
        };
        let array = cast(column, &target, array, &to)?;
        Ok(Self {
            pg,
            column: column.to_owned(),
            array,
        })
    }

    /// Appends one field (length prefix and value) for `row`.
    ///
    /// # Errors
    /// Returns `PLAT-PG-004` for text that is not a valid number or UUID.
    pub fn write(&self, row: usize, out: &mut Vec<u8>) -> Result<(), Diagnostic> {
        if self.array.is_null(row) {
            out.extend_from_slice(&(-1_i32).to_be_bytes());
            return Ok(());
        }
        let start = out.len();
        out.extend_from_slice(&0_i32.to_be_bytes());
        let a = &self.array;
        match &self.pg {
            PgType::Bool => out.push(u8::from(a.as_boolean().value(row))),
            PgType::Int2 => {
                out.extend_from_slice(&a.as_primitive::<Int16Type>().value(row).to_be_bytes())
            }
            PgType::Int4 => {
                out.extend_from_slice(&a.as_primitive::<Int32Type>().value(row).to_be_bytes())
            }
            PgType::Int8 => {
                out.extend_from_slice(&a.as_primitive::<Int64Type>().value(row).to_be_bytes())
            }
            PgType::Float4 => {
                out.extend_from_slice(&a.as_primitive::<Float32Type>().value(row).to_be_bytes())
            }
            PgType::Float8 => {
                out.extend_from_slice(&a.as_primitive::<Float64Type>().value(row).to_be_bytes())
            }
            PgType::Bytea => out.extend_from_slice(a.as_binary::<i32>().value(row)),
            PgType::Date => {
                let days = a.as_primitive::<Date32Type>().value(row) - EPOCH_DAYS;
                out.extend_from_slice(&days.to_be_bytes());
            }
            PgType::Timestamp | PgType::Timestamptz => {
                let micros = a.as_primitive::<TimestampMicrosecondType>().value(row) - EPOCH_MICROS;
                out.extend_from_slice(&micros.to_be_bytes());
            }
            PgType::Text | PgType::Json => {
                out.extend_from_slice(a.as_string::<i32>().value(row).as_bytes())
            }
            PgType::Jsonb => {
                out.push(1);
                out.extend_from_slice(a.as_string::<i32>().value(row).as_bytes());
            }
            PgType::Uuid => {
                let bytes = parse_uuid(a.as_string::<i32>().value(row))
                    .ok_or_else(|| conversion(&self.column, "uuid"))?;
                out.extend_from_slice(&bytes);
            }
            PgType::Numeric(_) => {
                encode_numeric(a.as_string::<i32>().value(row), out)
                    .ok_or_else(|| conversion(&self.column, "numeric"))?;
            }
        }
        let length = i32::try_from(out.len() - start - 4)
            .map_err(|_| conversion(&self.column, "a value under 2 GiB"))?;
        out[start..start + 4].copy_from_slice(&length.to_be_bytes());
        Ok(())
    }
}

fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let hex: Vec<u8> = text
        .trim()
        .trim_matches(['{', '}'])
        .bytes()
        .filter(|b| *b != b'-')
        .collect();
    if hex.len() != 32 {
        return None;
    }
    let mut out = [0_u8; 16];
    for (i, pair) in hex.chunks(2).enumerate() {
        let text = std::str::from_utf8(pair).ok()?;
        out[i] = u8::from_str_radix(text, 16).ok()?;
    }
    Some(out)
}

fn format_uuid(bytes: &[u8]) -> Option<String> {
    if bytes.len() != 16 {
        return None;
    }
    let hex = bytes.iter().fold(String::with_capacity(32), |mut out, b| {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
        out
    });
    Some(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    ))
}

/// Splits decimal text (with an optional exponent) into sign, integer digits
/// and fraction digits.
fn decimal_parts(text: &str) -> Option<(bool, String, String)> {
    let text = text.trim();
    let (negative, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (mantissa, exponent) = match rest.find(['e', 'E']) {
        Some(i) => (&rest[..i], rest[i + 1..].parse::<i32>().ok()?),
        None => (rest, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (whole.is_empty() && fraction.is_empty())
        || !whole
            .chars()
            .chain(fraction.chars())
            .all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let point = i32::try_from(whole.len()).ok()?.checked_add(exponent)?;
    let length = i32::try_from(digits.len()).ok()?;
    if !(-100_000..=100_000).contains(&point) {
        return None;
    }
    let (int_part, frac_part) = if point <= 0 {
        (
            String::new(),
            format!("{}{digits}", "0".repeat(usize::try_from(-point).ok()?)),
        )
    } else if point >= length {
        (
            format!(
                "{digits}{}",
                "0".repeat(usize::try_from(point - length).ok()?)
            ),
            String::new(),
        )
    } else {
        let p = usize::try_from(point).ok()?;
        (digits[..p].to_owned(), digits[p..].to_owned())
    };
    Some((negative, int_part, frac_part))
}

/// Encodes decimal text as `PostgreSQL` binary `numeric`.
fn encode_numeric(text: &str, out: &mut Vec<u8>) -> Option<()> {
    if text.trim().eq_ignore_ascii_case("nan") {
        out.extend_from_slice(&[0, 0, 0, 0, 0xC0, 0, 0, 0]);
        return Some(());
    }
    let (negative, int_part, frac_part) = decimal_parts(text)?;
    let dscale = u16::try_from(frac_part.len()).ok()?;
    let int_pad = (4 - int_part.len() % 4) % 4;
    let frac_pad = (4 - frac_part.len() % 4) % 4;
    let int_digits = format!("{}{int_part}", "0".repeat(int_pad));
    let frac_digits = format!("{frac_part}{}", "0".repeat(frac_pad));
    let groups = |s: &str| -> Option<Vec<i16>> {
        s.as_bytes()
            .chunks(4)
            .map(|c| std::str::from_utf8(c).ok()?.parse::<i16>().ok())
            .collect()
    };
    let mut digits = groups(&int_digits)?;
    let mut weight = i16::try_from(digits.len()).ok()? - 1;
    digits.extend(groups(&frac_digits)?);
    while digits.first() == Some(&0) {
        digits.remove(0);
        weight -= 1;
    }
    while digits.last() == Some(&0) {
        digits.pop();
    }
    if digits.is_empty() {
        weight = 0;
    }
    let sign: u16 = if negative && !digits.is_empty() {
        0x4000
    } else {
        0
    };
    out.extend_from_slice(&i16::try_from(digits.len()).ok()?.to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&dscale.to_be_bytes());
    for digit in digits {
        out.extend_from_slice(&digit.to_be_bytes());
    }
    Some(())
}

fn be_i16(raw: &[u8], at: usize) -> Option<i16> {
    raw.get(at..at + 2)
        .map(|b| i16::from_be_bytes([b[0], b[1]]))
}

/// Decodes binary `numeric` to exact decimal text.
fn decode_numeric(raw: &[u8]) -> Option<String> {
    let count = usize::try_from(be_i16(raw, 0)?).ok()?;
    let weight = i32::from(be_i16(raw, 2)?);
    let sign = u16::from_be_bytes([*raw.get(4)?, *raw.get(5)?]);
    let dscale = usize::from(u16::from_be_bytes([*raw.get(6)?, *raw.get(7)?]));
    if sign == 0xC000 {
        return Some("NaN".into());
    }
    if sign != 0 && sign != 0x4000 {
        return None; // infinities
    }
    let digits: Vec<i16> = (0..count)
        .map(|i| be_i16(raw, 8 + i * 2))
        .collect::<Option<_>>()?;
    let mut int_part = String::new();
    let mut frac_part = String::new();
    for (i, digit) in digits.iter().enumerate() {
        let position = weight - i32::try_from(i).ok()?;
        let group = format!("{digit:04}");
        if position >= 0 {
            int_part.push_str(&group);
        } else {
            if frac_part.is_empty() && position < -1 {
                frac_part.push_str(&"0000".repeat(usize::try_from(-position - 1).ok()?));
            }
            frac_part.push_str(&group);
        }
    }
    if weight >= i32::try_from(count).ok()? {
        int_part.push_str(&"0000".repeat(usize::try_from(weight + 1).ok()? - count));
    }
    let int_part = int_part.trim_start_matches('0');
    let mut frac_part: String = frac_part.chars().take(dscale).collect();
    while frac_part.len() < dscale {
        frac_part.push('0');
    }
    let int_part = if int_part.is_empty() { "0" } else { int_part };
    let negative = sign == 0x4000 && (int_part != "0" || frac_part.chars().any(|c| c != '0'));
    Some(format!(
        "{}{int_part}{}{frac_part}",
        if negative { "-" } else { "" },
        if frac_part.is_empty() { "" } else { "." }
    ))
}

/// Parses exact decimal text at `scale` (half away from zero).
fn decimal_at_scale(text: &str, scale: i8) -> Option<i128> {
    let (negative, int_part, frac_part) = decimal_parts(text)?;
    let scale = usize::try_from(scale).ok()?;
    let mut fraction: String = frac_part.chars().take(scale).collect();
    while fraction.len() < scale {
        fraction.push('0');
    }
    let round_up = frac_part.chars().nth(scale).is_some_and(|c| c >= '5');
    let digits = format!("{int_part}{fraction}");
    let mut value: i128 = if digits.trim_start_matches('0').is_empty() {
        0
    } else {
        digits.trim_start_matches('0').parse().ok()?
    };
    if round_up {
        value = value.checked_add(1)?;
    }
    Some(if negative { -value } else { value })
}

/// Collects decoded source values into an Arrow column.
pub enum Decoder {
    Bool(BooleanBuilder),
    Int(Int64Builder),
    Float(Float64Builder),
    Decimal(Decimal128Builder, i8),
    Text(StringBuilder),
    Binary(BinaryBuilder),
    Date(Date32Builder),
    Ts(TimestampMicrosecondBuilder),
}

fn malformed(column: &str) -> Diagnostic {
    Diagnostic::invalid(
        format!("column {column}"),
        "the server sent a value this connector cannot decode",
    )
    .with_code("PLAT-PG-005")
    .with_remediation("cast the column to text in the source query")
}

impl Decoder {
    /// A builder for a source column of `pg` type.
    ///
    /// # Errors
    /// Returns an error for an invalid decimal precision.
    pub fn new(pg: &PgType, capacity: usize) -> Result<Self, Diagnostic> {
        Ok(match pg.arrow() {
            Arrow::Boolean => Self::Bool(BooleanBuilder::with_capacity(capacity)),
            Arrow::Int64 => Self::Int(Int64Builder::with_capacity(capacity)),
            Arrow::Float64 => Self::Float(Float64Builder::with_capacity(capacity)),
            Arrow::Decimal128(p, s) => Self::Decimal(
                Decimal128Builder::with_capacity(capacity)
                    .with_precision_and_scale(p, s)
                    .map_err(|e| data_batch::arrow_error("postgresql source", &e))?,
                s,
            ),
            Arrow::Binary => Self::Binary(BinaryBuilder::with_capacity(capacity, capacity * 16)),
            Arrow::Date32 => Self::Date(Date32Builder::with_capacity(capacity)),
            Arrow::Timestamp(_, tz) => {
                Self::Ts(TimestampMicrosecondBuilder::with_capacity(capacity).with_timezone_opt(tz))
            }
            _ => Self::Text(StringBuilder::with_capacity(capacity, capacity * 16)),
        })
    }

    /// Appends one raw binary value (`None` is SQL NULL).
    ///
    /// # Errors
    /// Returns `PLAT-PG-005` for a value that cannot decode (never shown).
    pub fn push(
        &mut self,
        pg: &PgType,
        raw: Option<&[u8]>,
        column: &str,
    ) -> Result<(), Diagnostic> {
        let Some(raw) = raw else {
            match self {
                Self::Bool(b) => b.append_null(),
                Self::Int(b) => b.append_null(),
                Self::Float(b) => b.append_null(),
                Self::Decimal(b, _) => b.append_null(),
                Self::Text(b) => b.append_null(),
                Self::Binary(b) => b.append_null(),
                Self::Date(b) => b.append_null(),
                Self::Ts(b) => b.append_null(),
            }
            return Ok(());
        };
        let bad = || malformed(column);
        let fixed = |n: usize| -> Result<&[u8], Diagnostic> {
            if raw.len() == n { Ok(raw) } else { Err(bad()) }
        };
        match (self, pg) {
            (Self::Bool(b), _) => b.append_value(fixed(1)?[0] != 0),
            (Self::Int(b), PgType::Int2) => b.append_value(i64::from(i16::from_be_bytes(
                fixed(2)?.try_into().map_err(|_| bad())?,
            ))),
            (Self::Int(b), PgType::Int4) => b.append_value(i64::from(i32::from_be_bytes(
                fixed(4)?.try_into().map_err(|_| bad())?,
            ))),
            (Self::Int(b), _) => {
                b.append_value(i64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?))
            }
            (Self::Float(b), PgType::Float4) => b.append_value(f64::from(f32::from_be_bytes(
                fixed(4)?.try_into().map_err(|_| bad())?,
            ))),
            (Self::Float(b), _) => {
                b.append_value(f64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?))
            }
            (Self::Decimal(b, scale), _) => {
                let text = decode_numeric(raw).ok_or_else(bad)?;
                b.append_value(decimal_at_scale(&text, *scale).ok_or_else(bad)?);
            }
            (Self::Binary(b), _) => b.append_value(raw),
            (Self::Date(b), _) => {
                let days = i32::from_be_bytes(fixed(4)?.try_into().map_err(|_| bad())?);
                if days == i32::MAX || days == i32::MIN {
                    return Err(bad());
                }
                b.append_value(days.checked_add(EPOCH_DAYS).ok_or_else(bad)?);
            }
            (Self::Ts(b), _) => {
                let micros = i64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?);
                if micros == i64::MAX || micros == i64::MIN {
                    return Err(bad());
                }
                b.append_value(micros.checked_add(EPOCH_MICROS).ok_or_else(bad)?);
            }
            (Self::Text(b), PgType::Numeric(_)) => {
                b.append_value(decode_numeric(raw).ok_or_else(bad)?)
            }
            (Self::Text(b), PgType::Jsonb) => {
                let (version, body) = raw.split_first().ok_or_else(bad)?;
                if *version != 1 {
                    return Err(bad());
                }
                b.append_value(std::str::from_utf8(body).map_err(|_| bad())?);
            }
            (Self::Text(b), PgType::Uuid) => b.append_value(format_uuid(raw).ok_or_else(bad)?),
            (Self::Text(b), _) => b.append_value(std::str::from_utf8(raw).map_err(|_| bad())?),
        }
        Ok(())
    }

    #[must_use]
    pub fn finish(self) -> ArrayRef {
        match self {
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::Int(mut b) => Arc::new(b.finish()),
            Self::Float(mut b) => Arc::new(b.finish()),
            Self::Decimal(mut b, _) => Arc::new(b.finish()),
            Self::Text(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Ts(mut b) => Arc::new(b.finish()),
        }
    }
}

/// Renders a decoded value as text a later run can send back as `$1::text`
/// (used for incremental cursors).
#[must_use]
pub fn cursor_text(array: &ArrayRef, row: usize) -> Option<String> {
    if array.is_null(row) {
        return None;
    }
    if let Arrow::Timestamp(TimeUnit::Microsecond, zone) = array.data_type() {
        let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
        let naive = data_batch::arrow::temporal_conversions::timestamp_us_to_datetime(micros)?;
        let text = naive.format("%Y-%m-%d %H:%M:%S%.6f").to_string();
        return Some(if zone.is_some() {
            format!("{text}+00")
        } else {
            text
        });
    }
    let formatter = data_batch::arrow::util::display::ArrayFormatter::try_new(
        array.as_ref(),
        &Default::default(),
    )
    .ok()?;
    Some(formatter.value(row).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numeric(text: &str) -> (Vec<i16>, i16, u16, u16) {
        let mut out = Vec::new();
        encode_numeric(text, &mut out).unwrap();
        let word = |i: usize| i16::from_be_bytes([out[i], out[i + 1]]);
        let count = usize::try_from(word(0)).unwrap();
        let digits = (0..count).map(|i| word(8 + i * 2)).collect();
        (
            digits,
            word(2),
            u16::from_be_bytes([out[4], out[5]]),
            u16::from_be_bytes([out[6], out[7]]),
        )
    }

    #[test]
    fn numeric_encoding_matches_postgres() {
        assert_eq!(numeric("12345.678"), (vec![1, 2345, 6780], 1, 0, 3));
        assert_eq!(numeric("0.0001"), (vec![1], -1, 0, 4));
        assert_eq!(numeric("1000000"), (vec![100], 1, 0, 0));
        assert_eq!(numeric("-1.5"), (vec![1, 5000], 0, 0x4000, 1));
        assert_eq!(numeric("0"), (vec![], 0, 0, 0));
        assert_eq!(numeric("-0.00"), (vec![], 0, 0, 2));
        assert_eq!(numeric("1.5e-7"), (vec![15], -2, 0, 8));
        assert_eq!(numeric("2E+3"), (vec![2000], 0, 0, 0));
        let mut out = Vec::new();
        assert!(encode_numeric("12a", &mut out).is_none());
        assert!(encode_numeric("1e999999", &mut out).is_none());
    }

    #[test]
    fn numeric_round_trips() {
        for text in [
            "12345.678",
            "0.0001",
            "1000000",
            "-1.5",
            "0",
            "0.00",
            "99999999999999999999.99",
            "-0.000012",
            "NaN",
        ] {
            let mut out = Vec::new();
            encode_numeric(text, &mut out).unwrap();
            assert_eq!(decode_numeric(&out).unwrap(), text, "{text}");
        }
        assert_eq!(decimal_at_scale("12.345", 2), Some(1235));
        assert_eq!(decimal_at_scale("-12.344", 2), Some(-1234));
        assert_eq!(decimal_at_scale("7", 3), Some(7000));
        assert_eq!(numeric_typmod((10 << 16 | 2) + 4), Some((10, 2)));
        assert_eq!(numeric_typmod(-1), None);
    }

    #[test]
    fn uuid_and_type_mapping() {
        let bytes = parse_uuid("{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}").unwrap();
        assert_eq!(
            format_uuid(&bytes).unwrap(),
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
        );
        assert!(parse_uuid("not-a-uuid").is_none());
        assert_eq!(
            PgType::from_catalog("mood", Some('e'), -1),
            Some(PgType::Text)
        );
        assert_eq!(PgType::from_catalog("int4[]", None, -1), None);
        assert_eq!(
            PgType::Numeric(Some((12, 2))).arrow(),
            Arrow::Decimal128(12, 2)
        );
        assert_eq!(PgType::Numeric(None).arrow(), Arrow::Utf8);
    }

    #[test]
    fn encoder_converts_text_columns_and_hides_values() {
        let text: ArrayRef = Arc::new(data_batch::arrow::array::StringArray::from(vec![
            Some("42"),
            None,
            Some("x9"),
        ]));
        let encoder = Encoder::new("age", PgType::Int4, &text);
        let error = encoder.err().unwrap();
        assert_eq!(error.code, "PLAT-PG-004");
        assert!(!error.message.contains("x9"));
        let stamps: ArrayRef = Arc::new(data_batch::arrow::array::StringArray::from(vec![
            "2024-03-01T10:00:00+05:30",
            "2000-01-01 00:00:01",
        ]));
        let encoder = Encoder::new("seen", PgType::Timestamptz, &stamps).unwrap();
        let mut out = Vec::new();
        encoder.write(0, &mut out).unwrap();
        encoder.write(1, &mut out).unwrap();
        let micros = |at: usize| i64::from_be_bytes(out[at..at + 8].try_into().unwrap());
        assert_eq!(
            micros(4),
            762_582_600_000_000,
            "04:30 UTC on 2024-03-01 (day 8826)"
        );
        assert_eq!(micros(16), 1_000_000, "text without an offset is UTC");
        let decoded: ArrayRef = Arc::new(
            data_batch::arrow::array::TimestampMicrosecondArray::from(vec![1_709_267_400_000_000])
                .with_timezone(platform_core::UTC_ZONE),
        );
        assert_eq!(
            cursor_text(&decoded, 0).unwrap(),
            "2024-03-01 04:30:00.000000+00"
        );
        let text: ArrayRef = Arc::new(data_batch::arrow::array::StringArray::from(vec![
            Some("2024-02-29"),
            None,
        ]));
        let encoder = Encoder::new("d", PgType::Date, &text).unwrap();
        let mut out = Vec::new();
        encoder.write(0, &mut out).unwrap();
        encoder.write(1, &mut out).unwrap();
        let days = i32::from_be_bytes(out[4..8].try_into().unwrap());
        assert_eq!(days, 8825, "2024-02-29 is day 8825 after 2000-01-01");
        assert_eq!(&out[8..], &(-1_i32).to_be_bytes());
    }
}
