//! Expression evaluation on Arrow record batches (E1-4).
//!
//! An [`Evaluator`] type-checks its expression against the batch schema with
//! [`transformation::ast::resolve`], then evaluates it row by row into a
//! typed Arrow column. Semantics:
//!
//! * Three-valued logic: `null and false` is false, `null or true` is true;
//!   comparisons with null are null, and a filter keeps only true rows.
//! * Integer overflow, division or modulo by zero, and impossible conversions
//!   fail the run (`PLAT-EXEC-003`); use `nullif(b, 0)` or `try_cast` to
//!   turn them into nulls instead. Messages name the row, never the value.
//! * `/` always returns a float; `div(a, b)` is integer division.
//! * Decimals stay exact for `+ - * %`, `round`, `trunc`, `abs`, `ceil`,
//!   `floor`; mixing with a float converts to float.
//! * A date or timestamp plus or minus an integer moves it by whole days.
//! * Zoned timestamps are instants; `hour`, `date_trunc`, `format_date` and
//!   friends work in the timestamp's own zone (bundled IANA database, via
//!   the maintained `jiff` crate).
use chrono::{
    DateTime, Datelike, Duration, FixedOffset, Months, NaiveDate, NaiveDateTime, Timelike, Utc,
};
use data_batch::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder,
    Int64Builder, RecordBatch, StringBuilder, TimestampMicrosecondBuilder, new_null_array,
};
use data_batch::arrow::datatypes::{
    DataType as Arrow, Date32Type, Date64Type, Decimal128Type, Float16Type, Float32Type,
    Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use platform_core::Diagnostic;
use regex::Regex;
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use transformation::ast::{DataType, Expression, parse_type_name, resolve};

const MICROS_PER_DAY: i64 = 86_400_000_000;
const MICROS_PER_SECOND: i64 = 1_000_000;

/// A single value during evaluation.
#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    /// Unscaled value and scale.
    Decimal(i128, i8),
    Str(String),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since the epoch (UTC for zoned values) and the zone name.
    Ts(i64, Option<Arc<str>>),
}

fn fail(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("expression", message.into()).with_code("PLAT-EXEC-003")
}

fn type_error(message: String) -> Diagnostic {
    Diagnostic::invalid("expression", message)
        .with_code("PLAT-EXPR-002")
        .with_remediation("fix the expression, or cast the column to the type you mean")
}

/// A time zone by IANA name (bundled tz database) or fixed offset such as `+05:30`.
fn zone(name: &str) -> Result<jiff::tz::TimeZone, Diagnostic> {
    if let Ok(tz) = jiff::tz::TimeZone::get(name) {
        return Ok(tz);
    }
    name.parse::<FixedOffset>()
        .ok()
        .and_then(|offset| jiff::tz::Offset::from_seconds(offset.local_minus_utc()).ok())
        .map(jiff::tz::TimeZone::fixed)
        .ok_or_else(|| fail(format!("unknown time zone '{name}'")))
}

fn to_civil(naive: NaiveDateTime) -> Result<jiff::civil::DateTime, Diagnostic> {
    let small = |v: u32| i8::try_from(v).map_err(|_| fail("date out of range"));
    jiff::civil::DateTime::new(
        i16::try_from(naive.year()).map_err(|_| fail("date out of range"))?,
        small(naive.month())?,
        small(naive.day())?,
        small(naive.hour())?,
        small(naive.minute())?,
        small(naive.second())?,
        i32::try_from(naive.nanosecond() % 1_000_000_000).unwrap_or(0),
    )
    .map_err(|_| fail("date out of range"))
}

fn from_civil(dt: jiff::civil::DateTime) -> Result<NaiveDateTime, Diagnostic> {
    let small = |v: i8| u32::try_from(v).unwrap_or(0);
    NaiveDate::from_ymd_opt(i32::from(dt.year()), small(dt.month()), small(dt.day()))
        .and_then(|d| {
            d.and_hms_nano_opt(
                small(dt.hour()),
                small(dt.minute()),
                small(dt.second()),
                u32::try_from(dt.subsec_nanosecond()).unwrap_or(0),
            )
        })
        .ok_or_else(|| fail("date out of range"))
}

fn utc_naive(micros: i64) -> Result<NaiveDateTime, Diagnostic> {
    DateTime::from_timestamp_micros(micros)
        .map(|dt| dt.naive_utc())
        .ok_or_else(|| fail("timestamp out of range"))
}

/// Local wall-clock time of a timestamp.
fn local(micros: i64, tz: Option<&str>) -> Result<NaiveDateTime, Diagnostic> {
    let Some(tz) = tz else {
        return utc_naive(micros);
    };
    let instant =
        jiff::Timestamp::from_microsecond(micros).map_err(|_| fail("timestamp out of range"))?;
    from_civil(instant.to_zoned(zone(tz)?).datetime())
}

/// The instant of a local wall-clock time (the earlier one when the clocks
/// went back); a time skipped when the clocks went forward is an error.
fn from_local(naive: NaiveDateTime, tz: Option<&str>) -> Result<i64, Diagnostic> {
    let Some(tz) = tz else {
        return Ok(naive.and_utc().timestamp_micros());
    };
    let ambiguous = zone(tz)?.to_ambiguous_timestamp(to_civil(naive)?);
    if matches!(ambiguous.offset(), jiff::tz::AmbiguousOffset::Gap { .. }) {
        return Err(fail("local time does not exist in this time zone"));
    }
    ambiguous
        .earlier()
        .map(jiff::Timestamp::as_microsecond)
        .map_err(|_| fail("timestamp out of range"))
}

fn epoch() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).unwrap_or(NaiveDate::MIN)
}

fn date_of(days: i32) -> Result<NaiveDate, Diagnostic> {
    epoch()
        .checked_add_signed(Duration::days(i64::from(days)))
        .ok_or_else(|| fail("date out of range"))
}

fn days_of(date: NaiveDate) -> Result<i32, Diagnostic> {
    i32::try_from((date - epoch()).num_days()).map_err(|_| fail("date out of range"))
}

fn pow10(exponent: u32) -> Result<i128, Diagnostic> {
    10_i128
        .checked_pow(exponent)
        .ok_or_else(|| fail("decimal overflow"))
}

fn rescale(value: i128, from: i8, to: i8) -> Result<i128, Diagnostic> {
    match to.cmp(&from) {
        Ordering::Equal => Ok(value),
        Ordering::Greater => value
            .checked_mul(pow10(u32::try_from(to - from).unwrap_or(0))?)
            .ok_or_else(|| fail("decimal overflow")),
        Ordering::Less => Ok(round_div(
            value,
            pow10(u32::try_from(from - to).unwrap_or(0))?,
        )),
    }
}

/// Division rounding half away from zero.
fn round_div(value: i128, divisor: i128) -> i128 {
    let quotient = value / divisor;
    let remainder = value % divisor;
    if remainder.abs() * 2 >= divisor.abs() {
        quotient + value.signum() * divisor.signum()
    } else {
        quotient
    }
}

fn decimal_to_f64(value: i128, scale: i8) -> f64 {
    #[allow(clippy::cast_precision_loss)]
    let v = value as f64;
    v / 10f64.powi(i32::from(scale))
}

fn decimal_text(value: i128, scale: i8) -> String {
    if scale <= 0 {
        return value.to_string();
    }
    let digits = value.unsigned_abs().to_string();
    let scale = usize::try_from(scale).unwrap_or(0);
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{}{whole}.{fraction}", if value < 0 { "-" } else { "" })
}

/// Parses decimal text exactly, rounding half away from zero to `scale`.
fn parse_decimal(text: &str, scale: i8) -> Option<i128> {
    let text = text.trim();
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if (whole.is_empty() && fraction.is_empty())
        || !whole
            .chars()
            .chain(fraction.chars())
            .all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let fraction_scale = i8::try_from(fraction.len()).ok()?;
    let unscaled: i128 = format!("{whole}{fraction}")
        .trim_start_matches('0')
        .parse()
        .or_else(|_| {
            if whole.chars().chain(fraction.chars()).all(|c| c == '0') {
                Ok(0)
            } else {
                Err(())
            }
        })
        .ok()?;
    let value = rescale(unscaled, fraction_scale, scale).ok()?;
    Some(if negative { -value } else { value })
}

fn text_of(value: &Scalar) -> Result<Option<String>, Diagnostic> {
    Ok(Some(match value {
        Scalar::Null => return Ok(None),
        Scalar::Bool(b) => b.to_string(),
        Scalar::Int(i) => i.to_string(),
        Scalar::Float(f) => f.to_string(),
        Scalar::Decimal(v, s) => decimal_text(*v, *s),
        Scalar::Str(s) => s.clone(),
        Scalar::Date(d) => date_of(*d)?.format("%Y-%m-%d").to_string(),
        Scalar::Ts(micros, None) => utc_naive(*micros)?
            .format("%Y-%m-%dT%H:%M:%S%.f")
            .to_string(),
        Scalar::Ts(micros, Some(tz)) => {
            let instant = jiff::Timestamp::from_microsecond(*micros)
                .map_err(|_| fail("timestamp out of range"))?;
            instant
                .to_zoned(zone(tz)?)
                .strftime("%Y-%m-%dT%H:%M:%S%.f%:z")
                .to_string()
        }
    }))
}

fn parse_timestamp(text: &str, format: Option<&str>) -> Option<i64> {
    let text = text.trim();
    if let Some(format) = format {
        if let Ok(dt) = DateTime::parse_from_str(text, format) {
            return Some(dt.timestamp_micros());
        }
        if let Ok(naive) = NaiveDateTime::parse_from_str(text, format) {
            return Some(naive.and_utc().timestamp_micros());
        }
        return NaiveDate::parse_from_str(text, format)
            .ok()
            .and_then(|d| d.and_hms_opt(0, 0, 0))
            .map(|n| n.and_utc().timestamp_micros());
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
        return Some(dt.timestamp_micros());
    }
    for format in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(text, format) {
            return Some(naive.and_utc().timestamp_micros());
        }
    }
    for format in [
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S%.f%#z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(text, format) {
            return Some(dt.timestamp_micros());
        }
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|n| n.and_utc().timestamp_micros())
}

fn parse_bool(text: &str) -> Option<bool> {
    match text.trim().to_ascii_lowercase().as_str() {
        "true" | "t" | "yes" | "y" | "1" => Some(true),
        "false" | "f" | "no" | "n" | "0" => Some(false),
        _ => None,
    }
}

fn float_to_int(value: f64) -> Option<i64> {
    let rounded = value.round();
    #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
    if rounded.is_finite() && rounded >= i64::MIN as f64 && rounded < i64::MAX as f64 {
        Some(rounded as i64)
    } else {
        None
    }
}

fn float_to_decimal(value: f64, scale: i8) -> Option<i128> {
    parse_decimal(
        &format!("{value:.*}", usize::try_from(scale.max(0)).unwrap_or(0) + 1),
        scale,
    )
    .filter(|_| value.is_finite())
}

/// Converts a value to a semantic type, or `None` when it cannot convert.
fn convert(value: Scalar, target: &DataType) -> Result<Option<Scalar>, Diagnostic> {
    use DataType as T;
    use Scalar as S;
    Ok(Some(match (value, target) {
        (S::Null, _) => S::Null,
        (v, T::Null) => v,
        (v, T::String | T::Json) => S::Str(text_of(&v)?.unwrap_or_default()),
        (S::Bool(b), T::Boolean) => S::Bool(b),
        (S::Str(s), T::Boolean) => match parse_bool(&s) {
            Some(b) => S::Bool(b),
            None => return Ok(None),
        },
        (S::Int(i), T::Boolean) => S::Bool(i != 0),
        (S::Int(i), T::Integer) => S::Int(i),
        (S::Bool(b), T::Integer) => S::Int(i64::from(b)),
        (S::Float(f), T::Integer) => match float_to_int(f) {
            Some(i) => S::Int(i),
            None => return Ok(None),
        },
        (S::Decimal(v, s), T::Integer) => match i64::try_from(rescale(v, s, 0)?) {
            Ok(i) => S::Int(i),
            Err(_) => return Ok(None),
        },
        (S::Str(s), T::Integer) => match s.trim().parse::<i64>() {
            Ok(i) => S::Int(i),
            Err(_) => return Ok(None),
        },
        (S::Int(i), T::Float) =>
        {
            #[allow(clippy::cast_precision_loss)]
            S::Float(i as f64)
        }
        (S::Float(f), T::Float) => S::Float(f),
        (S::Decimal(v, s), T::Float) => S::Float(decimal_to_f64(v, s)),
        (S::Str(s), T::Float) => match s.trim().parse::<f64>() {
            Ok(f) if f.is_finite() => S::Float(f),
            _ => return Ok(None),
        },
        (v, T::Decimal { precision, scale }) => {
            let unscaled = match v {
                S::Int(i) => rescale(i128::from(i), 0, *scale).ok(),
                S::Decimal(u, s) => rescale(u, s, *scale).ok(),
                S::Float(f) => float_to_decimal(f, *scale),
                S::Str(s) => parse_decimal(&s, *scale),
                _ => None,
            };
            match unscaled {
                Some(u) if u.unsigned_abs() < pow10(u32::from(*precision))?.unsigned_abs() => {
                    S::Decimal(u, *scale)
                }
                _ => return Ok(None),
            }
        }
        (S::Date(d), T::Date) => S::Date(d),
        (S::Ts(micros, tz), T::Date) => S::Date(days_of(local(micros, tz.as_deref())?.date())?),
        (S::Str(s), T::Date) => match NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d") {
            Ok(date) => S::Date(days_of(date)?),
            Err(_) => return Ok(None),
        },
        (S::Date(d), T::Timestamp { timezone }) => {
            let midnight = date_of(d)?
                .and_hms_opt(0, 0, 0)
                .ok_or_else(|| fail("date out of range"))?;
            S::Ts(
                from_local(midnight, timezone.as_deref())?,
                timezone.as_deref().map(Arc::from),
            )
        }
        (S::Ts(micros, _), T::Timestamp { timezone }) => {
            S::Ts(micros, timezone.as_deref().map(Arc::from))
        }
        (S::Str(s), T::Timestamp { timezone }) => match parse_timestamp(&s, None) {
            Some(micros) => S::Ts(micros, timezone.as_deref().map(Arc::from)),
            None => return Ok(None),
        },
        _ => return Ok(None),
    }))
}

fn json_scalar(value: &Value) -> Scalar {
    match value {
        Value::Null => Scalar::Null,
        Value::Bool(b) => Scalar::Bool(*b),
        Value::Number(n) => n.as_i64().map_or_else(
            || Scalar::Float(n.as_f64().unwrap_or(f64::NAN)),
            Scalar::Int,
        ),
        Value::String(s) => Scalar::Str(s.clone()),
        other => Scalar::Str(other.to_string()),
    }
}

/// Reads one cell.
fn read(array: &ArrayRef, row: usize) -> Result<Scalar, Diagnostic> {
    if array.is_null(row) {
        return Ok(Scalar::Null);
    }
    Ok(match array.data_type() {
        Arrow::Null => Scalar::Null,
        Arrow::Boolean => Scalar::Bool(array.as_boolean().value(row)),
        Arrow::Int8 => Scalar::Int(i64::from(array.as_primitive::<Int8Type>().value(row))),
        Arrow::Int16 => Scalar::Int(i64::from(array.as_primitive::<Int16Type>().value(row))),
        Arrow::Int32 => Scalar::Int(i64::from(array.as_primitive::<Int32Type>().value(row))),
        Arrow::Int64 => Scalar::Int(array.as_primitive::<Int64Type>().value(row)),
        Arrow::UInt8 => Scalar::Int(i64::from(array.as_primitive::<UInt8Type>().value(row))),
        Arrow::UInt16 => Scalar::Int(i64::from(array.as_primitive::<UInt16Type>().value(row))),
        Arrow::UInt32 => Scalar::Int(i64::from(array.as_primitive::<UInt32Type>().value(row))),
        Arrow::UInt64 => {
            Scalar::Decimal(i128::from(array.as_primitive::<UInt64Type>().value(row)), 0)
        }
        Arrow::Float16 => Scalar::Float(f64::from(array.as_primitive::<Float16Type>().value(row))),
        Arrow::Float32 => Scalar::Float(f64::from(array.as_primitive::<Float32Type>().value(row))),
        Arrow::Float64 => Scalar::Float(array.as_primitive::<Float64Type>().value(row)),
        Arrow::Utf8 => Scalar::Str(array.as_string::<i32>().value(row).to_owned()),
        Arrow::LargeUtf8 => Scalar::Str(array.as_string::<i64>().value(row).to_owned()),
        Arrow::Utf8View => Scalar::Str(array.as_string_view().value(row).to_owned()),
        Arrow::Decimal128(_, scale) => {
            Scalar::Decimal(array.as_primitive::<Decimal128Type>().value(row), *scale)
        }
        Arrow::Date32 => Scalar::Date(array.as_primitive::<Date32Type>().value(row)),
        Arrow::Date64 => {
            let millis = array.as_primitive::<Date64Type>().value(row);
            Scalar::Date(
                i32::try_from(millis.div_euclid(86_400_000))
                    .map_err(|_| fail("date out of range"))?,
            )
        }
        Arrow::Timestamp(unit, tz) => {
            let micros = match unit {
                TimeUnit::Second => array
                    .as_primitive::<TimestampSecondType>()
                    .value(row)
                    .checked_mul(MICROS_PER_SECOND),
                TimeUnit::Millisecond => array
                    .as_primitive::<TimestampMillisecondType>()
                    .value(row)
                    .checked_mul(1000),
                TimeUnit::Microsecond => {
                    Some(array.as_primitive::<TimestampMicrosecondType>().value(row))
                }
                TimeUnit::Nanosecond => Some(
                    array
                        .as_primitive::<TimestampNanosecondType>()
                        .value(row)
                        .div_euclid(1000),
                ),
            }
            .ok_or_else(|| fail("timestamp out of range"))?;
            Scalar::Ts(micros, tz.clone())
        }
        other => {
            return Err(fail(format!(
                "columns of type {other} cannot be used in expressions"
            )));
        }
    })
}

/// Total order used by comparisons, `greatest`, `least` and `in`.
fn compare(left: &Scalar, right: &Scalar) -> Result<Option<Ordering>, Diagnostic> {
    use Scalar as S;
    Ok(match (left, right) {
        (S::Null, _) | (_, S::Null) => None,
        (S::Int(a), S::Int(b)) | (S::Ts(a, _), S::Ts(b, _)) => Some(a.cmp(b)),
        (S::Decimal(..) | S::Int(_), S::Decimal(..) | S::Int(_)) => {
            let (a, sa) = as_decimal(left);
            let (b, sb) = as_decimal(right);
            let scale = sa.max(sb);
            Some(rescale(a, sa, scale)?.cmp(&rescale(b, sb, scale)?))
        }
        (S::Float(_) | S::Int(_) | S::Decimal(..), S::Float(_) | S::Int(_) | S::Decimal(..)) => {
            as_f64(left).partial_cmp(&as_f64(right))
        }
        (S::Str(a), S::Str(b)) => Some(a.cmp(b)),
        (S::Bool(a), S::Bool(b)) => Some(a.cmp(b)),
        (S::Date(a), S::Date(b)) => Some(a.cmp(b)),
        (S::Date(d), S::Ts(t, tz)) => {
            let midnight = from_local(
                date_of(*d)?
                    .and_hms_opt(0, 0, 0)
                    .ok_or_else(|| fail("date out of range"))?,
                tz.as_deref(),
            )?;
            Some(midnight.cmp(t))
        }
        (S::Ts(..), S::Date(_)) => compare(right, left)?.map(Ordering::reverse),
        _ => return Err(fail("values of different types cannot be compared")),
    })
}

fn as_decimal(value: &Scalar) -> (i128, i8) {
    match value {
        Scalar::Decimal(v, s) => (*v, *s),
        Scalar::Int(i) => (i128::from(*i), 0),
        _ => (0, 0),
    }
}

fn as_f64(value: &Scalar) -> f64 {
    match value {
        Scalar::Int(i) => {
            #[allow(clippy::cast_precision_loss)]
            let f = *i as f64;
            f
        }
        Scalar::Float(f) => *f,
        Scalar::Decimal(v, s) => decimal_to_f64(*v, *s),
        _ => f64::NAN,
    }
}

fn arithmetic(op: &str, left: &Scalar, right: &Scalar) -> Result<Scalar, Diagnostic> {
    use Scalar as S;
    let overflow = || fail(format!("integer overflow in '{op}'"));
    Ok(match (left, right) {
        (S::Null, _) | (_, S::Null) => S::Null,
        (S::Date(d), S::Int(n)) if matches!(op, "+" | "-") => {
            let n = i32::try_from(*n).map_err(|_| fail("date out of range"))?;
            S::Date(
                if op == "+" {
                    d.checked_add(n)
                } else {
                    d.checked_sub(n)
                }
                .ok_or_else(|| fail("date out of range"))?,
            )
        }
        (S::Ts(t, tz), S::Int(n)) if matches!(op, "+" | "-") => {
            let delta = n.checked_mul(MICROS_PER_DAY).ok_or_else(overflow)?;
            S::Ts(
                if op == "+" {
                    t.checked_add(delta)
                } else {
                    t.checked_sub(delta)
                }
                .ok_or_else(overflow)?,
                tz.clone(),
            )
        }
        _ if op == "/" => {
            let divisor = as_f64(right);
            if divisor == 0.0 {
                return Err(fail(
                    "division by zero; use nullif(divisor, 0) to get null instead",
                ));
            }
            S::Float(as_f64(left) / divisor)
        }
        (S::Int(a), S::Int(b)) => S::Int(
            match op {
                "+" => a.checked_add(*b),
                "-" => a.checked_sub(*b),
                "*" => a.checked_mul(*b),
                "%" if *b == 0 => return Err(fail("modulo by zero")),
                "%" => a.checked_rem(*b),
                _ => return Err(fail(format!("unknown operator '{op}'"))),
            }
            .ok_or_else(overflow)?,
        ),
        (S::Float(_), _) | (_, S::Float(_)) => {
            let (a, b) = (as_f64(left), as_f64(right));
            S::Float(match op {
                "+" => a + b,
                "-" => a - b,
                "*" => a * b,
                "%" if b == 0.0 => return Err(fail("modulo by zero")),
                "%" => a % b,
                _ => return Err(fail(format!("unknown operator '{op}'"))),
            })
        }
        (S::Int(_) | S::Decimal(..), S::Int(_) | S::Decimal(..)) => {
            let (a, sa) = as_decimal(left);
            let (b, sb) = as_decimal(right);
            let overflow = || fail(format!("decimal overflow in '{op}'"));
            if op == "*" {
                S::Decimal(
                    a.checked_mul(b).ok_or_else(overflow)?,
                    sa.saturating_add(sb),
                )
            } else {
                let scale = sa.max(sb);
                let (a, b) = (rescale(a, sa, scale)?, rescale(b, sb, scale)?);
                S::Decimal(
                    match op {
                        "+" => a.checked_add(b),
                        "-" => a.checked_sub(b),
                        "%" if b == 0 => return Err(fail("modulo by zero")),
                        "%" => a.checked_rem(b),
                        _ => return Err(fail(format!("unknown operator '{op}'"))),
                    }
                    .ok_or_else(overflow)?,
                    scale,
                )
            }
        }
        _ => return Err(fail(format!("'{op}' cannot combine these values"))),
    })
}

fn truthy(value: &Scalar) -> Option<bool> {
    match value {
        Scalar::Bool(b) => Some(*b),
        _ => None,
    }
}

fn like_regex(pattern: &str) -> Result<Regex, Diagnostic> {
    let mut source = String::from("(?s)^");
    let mut escaped = false;
    for c in pattern.chars() {
        match (escaped, c) {
            (false, '\\') => escaped = true,
            (false, '%') => source.push_str(".*"),
            (false, '_') => source.push('.'),
            (_, c) => {
                source.push_str(&regex::escape(&c.to_string()));
                escaped = false;
            }
        }
    }
    source.push('$');
    Regex::new(&source).map_err(|e| fail(format!("invalid like pattern: {e}")))
}

/// Evaluates one expression over batches. Cheap to clone; the regex cache is shared.
#[derive(Clone)]
pub struct Evaluator {
    expression: Expression,
    regexes: Arc<Mutex<HashMap<String, Regex>>>,
    now: i64,
}

impl std::fmt::Debug for Evaluator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Evaluator")
            .field("expression", &self.expression)
            .finish_non_exhaustive()
    }
}

impl PartialEq for Evaluator {
    fn eq(&self, other: &Self) -> bool {
        self.expression == other.expression
    }
}

struct Context<'a> {
    columns: HashMap<&'a str, &'a ArrayRef>,
}

impl Evaluator {
    #[must_use]
    pub fn new(expression: Expression) -> Self {
        Self {
            expression,
            regexes: Arc::default(),
            now: Utc::now().timestamp_micros(),
        }
    }

    /// Parses expression text.
    ///
    /// # Errors
    /// Returns the parser's `PLAT-EXPR-001` diagnostic.
    pub fn parse(text: &str) -> Result<Self, Diagnostic> {
        transformation::parser::parse(text).map(Self::new)
    }

    #[must_use]
    pub fn expression(&self) -> &Expression {
        &self.expression
    }

    /// Type-checks against an Arrow schema; returns the resolved expression and its type.
    ///
    /// # Errors
    /// Returns `PLAT-EXPR-002` for a type error.
    pub fn resolve(
        &self,
        schema: &data_batch::arrow::datatypes::Schema,
    ) -> Result<(Expression, DataType), Diagnostic> {
        let fields = data_batch::types::schema_from_arrow(schema)?;
        resolve(&self.expression, &fields).map_err(type_error)
    }

    /// The Arrow type of the result for an input schema.
    ///
    /// # Errors
    /// See [`Self::resolve`].
    pub fn output_type(
        &self,
        schema: &data_batch::arrow::datatypes::Schema,
    ) -> Result<Arrow, Diagnostic> {
        let (_, data_type) = self.resolve(schema)?;
        data_batch::types::to_arrow(&data_type)
    }

    /// Evaluates the expression for every row of `batch`.
    ///
    /// # Errors
    /// Returns a type error before any row is evaluated, or the first row error.
    pub fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef, Diagnostic> {
        let (resolved, data_type) = self.resolve(batch.schema().as_ref())?;
        let schema = batch.schema();
        let context = Context {
            columns: schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .zip(batch.columns())
                .collect(),
        };
        if let Expression::FieldRef(name) = &resolved
            && let Some(column) = context.columns.get(name.as_str())
        {
            return Ok((*column).clone());
        }
        let mut output = Output::new(&data_type, batch.num_rows())?;
        for row in 0..batch.num_rows() {
            let value = self
                .eval(&resolved, row, &context)
                .and_then(|value| {
                    convert(value, &data_type)?
                        .ok_or_else(|| fail("result does not fit the expression's type"))
                })
                .map_err(|mut d| {
                    d.message = format!("row {}: {}", row + 1, d.message);
                    d
                })?;
            output.push(value)?;
        }
        output.finish(&data_type, batch.num_rows())
    }

    fn regex(&self, pattern: &str, like: bool) -> Result<Regex, Diagnostic> {
        let key = format!("{}{pattern}", if like { "L" } else { "R" });
        let mut cache = self
            .regexes
            .lock()
            .map_err(|_| fail("regex cache poisoned"))?;
        if let Some(regex) = cache.get(&key) {
            return Ok(regex.clone());
        }
        let regex = if like {
            like_regex(pattern)?
        } else {
            Regex::new(pattern).map_err(|e| fail(format!("invalid regular expression: {e}")))?
        };
        if cache.len() < 1024 {
            cache.insert(key, regex.clone());
        }
        Ok(regex)
    }

    fn eval(
        &self,
        expression: &Expression,
        row: usize,
        context: &Context,
    ) -> Result<Scalar, Diagnostic> {
        use Expression as E;
        Ok(match expression {
            E::Literal(value) => json_scalar(value),
            E::FieldRef(name) => read(
                context
                    .columns
                    .get(name.as_str())
                    .ok_or_else(|| fail(format!("column '{name}' does not exist")))?,
                row,
            )?,
            E::Unary { op, expression } => {
                let value = self.eval(expression, row, context)?;
                match (op.as_str(), value) {
                    (_, Scalar::Null) => Scalar::Null,
                    ("not", Scalar::Bool(b)) => Scalar::Bool(!b),
                    ("-", Scalar::Int(i)) => Scalar::Int(
                        i.checked_neg()
                            .ok_or_else(|| fail("integer overflow in '-'"))?,
                    ),
                    ("-", Scalar::Float(f)) => Scalar::Float(-f),
                    ("-", Scalar::Decimal(v, s)) => Scalar::Decimal(-v, s),
                    _ => return Err(fail(format!("operator '{op}' cannot take this value"))),
                }
            }
            E::Binary { op, left, right } => self.binary(op, left, right, row, context)?,
            E::FunctionCall { name, arguments } => {
                let values = arguments
                    .iter()
                    .map(|a| self.eval(a, row, context))
                    .collect::<Result<Vec<_>, _>>()?;
                self.function(name, values)?
            }
            E::Case {
                branches,
                otherwise,
            } => {
                for (condition, value) in branches {
                    if truthy(&self.eval(condition, row, context)?) == Some(true) {
                        return self.eval(value, row, context);
                    }
                }
                self.eval(otherwise, row, context)?
            }
            E::Cast {
                expression,
                data_type,
                safe,
            } => {
                let target = parse_type_name(data_type).map_err(fail)?;
                match convert(self.eval(expression, row, context)?, &target)? {
                    Some(value) => value,
                    None if *safe => Scalar::Null,
                    None => {
                        return Err(fail(format!(
                            "value cannot be converted to {data_type}; use try_cast to get null instead"
                        )));
                    }
                }
            }
            E::NullPredicate {
                expression,
                negated,
            } => Scalar::Bool((self.eval(expression, row, context)? == Scalar::Null) != *negated),
            E::InList {
                expression,
                list,
                negated,
            } => {
                let subject = self.eval(expression, row, context)?;
                if subject == Scalar::Null {
                    return Ok(Scalar::Null);
                }
                let mut saw_null = false;
                for item in list {
                    match compare(&subject, &self.eval(item, row, context)?)? {
                        Some(Ordering::Equal) => return Ok(Scalar::Bool(!negated)),
                        None => saw_null = true,
                        Some(_) => {}
                    }
                }
                if saw_null {
                    Scalar::Null
                } else {
                    Scalar::Bool(*negated)
                }
            }
        })
    }

    fn binary(
        &self,
        op: &str,
        left: &Expression,
        right: &Expression,
        row: usize,
        context: &Context,
    ) -> Result<Scalar, Diagnostic> {
        if matches!(op, "and" | "or") {
            let short = op == "or";
            let l = truthy(&self.eval(left, row, context)?);
            if l == Some(short) {
                return Ok(Scalar::Bool(short));
            }
            let r = truthy(&self.eval(right, row, context)?);
            return Ok(match (l, r) {
                (_, Some(b)) if b == short => Scalar::Bool(short),
                (Some(_), Some(_)) => Scalar::Bool(!short),
                _ => Scalar::Null,
            });
        }
        let l = self.eval(left, row, context)?;
        let r = self.eval(right, row, context)?;
        Ok(match op {
            "=" | "!=" | "<" | "<=" | ">" | ">=" | "equals" | "not_equals" => {
                match compare(&l, &r)? {
                    None => Scalar::Null,
                    Some(ordering) => Scalar::Bool(match op {
                        "=" | "equals" => ordering == Ordering::Equal,
                        "!=" | "not_equals" => ordering != Ordering::Equal,
                        "<" => ordering == Ordering::Less,
                        "<=" => ordering != Ordering::Greater,
                        ">" => ordering == Ordering::Greater,
                        _ => ordering != Ordering::Less,
                    }),
                }
            }
            "like" => match (text_of(&l)?, text_of(&r)?) {
                (Some(text), Some(pattern)) => {
                    Scalar::Bool(self.regex(&pattern, true)?.is_match(&text))
                }
                _ => Scalar::Null,
            },
            "||" => match (text_of(&l)?, text_of(&r)?) {
                (Some(a), Some(b)) => Scalar::Str(a + &b),
                _ => Scalar::Null,
            },
            _ => arithmetic(op, &l, &r)?,
        })
    }

    fn function(&self, name: &str, args: Vec<Scalar>) -> Result<Scalar, Diagnostic> {
        let spec = transformation::functions::lookup(name)
            .ok_or_else(|| fail(format!("unknown function '{name}'")))?;
        if spec.null_handling == transformation::functions::NullHandling::Propagate
            && args.contains(&Scalar::Null)
        {
            return Ok(Scalar::Null);
        }
        functions::call(self, spec.name, args)
    }
}

/// Collects scalars into an Arrow array of the result type.
enum Output {
    Null,
    Bool(BooleanBuilder),
    Int(Int64Builder),
    Float(Float64Builder),
    Str(StringBuilder),
    Decimal(Decimal128Builder, i8),
    Date(Date32Builder),
    Ts(TimestampMicrosecondBuilder),
}

impl Output {
    fn new(data_type: &DataType, rows: usize) -> Result<Self, Diagnostic> {
        Ok(match data_type {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Bool(BooleanBuilder::with_capacity(rows)),
            DataType::Integer => Self::Int(Int64Builder::with_capacity(rows)),
            DataType::Float => Self::Float(Float64Builder::with_capacity(rows)),
            DataType::String | DataType::Json => {
                Self::Str(StringBuilder::with_capacity(rows, rows * 8))
            }
            DataType::Decimal { precision, scale }
                if *precision <= transformation::ast::MAX_DECIMAL_PRECISION =>
            {
                Self::Decimal(
                    Decimal128Builder::with_capacity(rows)
                        .with_precision_and_scale(*precision, *scale)
                        .map_err(|e| data_batch::arrow_error("expression", &e))?,
                    *scale,
                )
            }
            DataType::Date => Self::Date(Date32Builder::with_capacity(rows)),
            DataType::Timestamp { timezone } => Self::Ts(
                TimestampMicrosecondBuilder::with_capacity(rows)
                    .with_timezone_opt(timezone.as_deref().map(Arc::<str>::from)),
            ),
            other => return Err(fail(format!("expressions cannot produce {other:?} values"))),
        })
    }

    fn push(&mut self, value: Scalar) -> Result<(), Diagnostic> {
        match (self, value) {
            (Self::Null, _) => {}
            (Self::Bool(b), Scalar::Null) => b.append_null(),
            (Self::Int(b), Scalar::Null) => b.append_null(),
            (Self::Float(b), Scalar::Null) => b.append_null(),
            (Self::Str(b), Scalar::Null) => b.append_null(),
            (Self::Decimal(b, _), Scalar::Null) => b.append_null(),
            (Self::Date(b), Scalar::Null) => b.append_null(),
            (Self::Ts(b), Scalar::Null) => b.append_null(),
            (Self::Bool(b), Scalar::Bool(v)) => b.append_value(v),
            (Self::Int(b), Scalar::Int(v)) => b.append_value(v),
            (Self::Float(b), Scalar::Float(v)) => b.append_value(v),
            (Self::Str(b), Scalar::Str(v)) => b.append_value(v),
            (Self::Decimal(b, scale), Scalar::Decimal(v, s)) => {
                b.append_value(rescale(v, s, *scale)?)
            }
            (Self::Date(b), Scalar::Date(v)) => b.append_value(v),
            (Self::Ts(b), Scalar::Ts(v, _)) => b.append_value(v),
            _ => return Err(fail("internal: value does not match the result type")),
        }
        Ok(())
    }

    fn finish(self, data_type: &DataType, rows: usize) -> Result<ArrayRef, Diagnostic> {
        Ok(match self {
            Self::Null => new_null_array(&data_batch::types::to_arrow(data_type)?, rows),
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::Int(mut b) => Arc::new(b.finish()),
            Self::Float(mut b) => Arc::new(b.finish()),
            Self::Str(mut b) => Arc::new(b.finish()),
            Self::Decimal(mut b, _) => Arc::new(b.finish()),
            Self::Date(mut b) => Arc::new(b.finish()),
            Self::Ts(mut b) => Arc::new(b.finish()),
        })
    }
}

mod functions {
    use super::{
        Datelike, Duration, Evaluator, MICROS_PER_DAY, MICROS_PER_SECOND, Months, NaiveDate,
        NaiveDateTime, Ordering, Scalar, Timelike, as_f64, compare, date_of, days_of, fail,
        from_local, local, parse_timestamp, pow10, round_div, text_of, truthy,
    };
    use md5::Digest as _;
    use platform_core::Diagnostic;
    use std::fmt::Write as _;

    type R = Result<Scalar, Diagnostic>;

    fn text(value: &Scalar) -> Result<String, Diagnostic> {
        text_of(value)?.ok_or_else(|| fail("internal: unexpected null"))
    }

    fn int(value: &Scalar) -> Result<i64, Diagnostic> {
        match value {
            Scalar::Int(i) => Ok(*i),
            _ => Err(fail("internal: expected an integer")),
        }
    }

    fn count(n: i64) -> usize {
        usize::try_from(n.max(0)).unwrap_or(usize::MAX)
    }

    fn hex(bytes: &[u8]) -> String {
        bytes
            .iter()
            .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
                let _ = write!(s, "{b:02x}");
                s
            })
    }

    fn pad(args: &[Scalar], left: bool) -> R {
        let value: Vec<char> = text(&args[0])?.chars().collect();
        let width = count(int(&args[1])?);
        let fill: Vec<char> = args
            .get(2)
            .map(text)
            .transpose()?
            .unwrap_or_else(|| " ".into())
            .chars()
            .collect();
        if value.len() >= width || fill.is_empty() {
            return Ok(Scalar::Str(value.iter().take(width).collect()));
        }
        let padding: String = fill.iter().cycle().take(width - value.len()).collect();
        let value: String = value.into_iter().collect();
        Ok(Scalar::Str(if left {
            padding + &value
        } else {
            value + &padding
        }))
    }

    fn numeric_unary(value: &Scalar, float: fn(f64) -> f64, decimal: fn(i128, i128) -> i128) -> R {
        Ok(match value {
            Scalar::Int(i) => Scalar::Int(*i),
            Scalar::Float(f) => Scalar::Float(float(*f)),
            Scalar::Decimal(v, s) if *s > 0 => {
                let factor = pow10(u32::try_from(*s).unwrap_or(0))?;
                Scalar::Decimal(decimal(*v, factor) * factor, *s)
            }
            other => other.clone(),
        })
    }

    fn floor_div(v: i128, f: i128) -> i128 {
        v.div_euclid(f)
    }

    fn ceil_div(v: i128, f: i128) -> i128 {
        -(-v).div_euclid(f)
    }

    /// Rounds (`truncate` false, half away from zero) or truncates to `digits` places.
    fn round_to(value: &Scalar, digits: i64, truncate: bool) -> R {
        let digits = i32::try_from(digits.clamp(-30, 30)).unwrap_or(0);
        Ok(match value {
            Scalar::Float(f) => {
                let factor = 10f64.powi(digits);
                let scaled = f * factor;
                Scalar::Float(
                    if truncate {
                        scaled.trunc()
                    } else {
                        scaled.round()
                    } / factor,
                )
            }
            Scalar::Int(i) if digits < 0 => {
                let factor = pow10(digits.unsigned_abs())?;
                let v = i128::from(*i);
                let q = if truncate {
                    v / factor
                } else {
                    round_div(v, factor)
                };
                Scalar::Int(
                    i64::try_from(q * factor).map_err(|_| fail("integer overflow in round"))?,
                )
            }
            Scalar::Decimal(v, s) if i32::from(*s) > digits => {
                let factor = pow10(u32::try_from(i32::from(*s) - digits).unwrap_or(0))?;
                let q = if truncate {
                    v / factor
                } else {
                    round_div(*v, factor)
                };
                Scalar::Decimal(q * factor, *s)
            }
            other => other.clone(),
        })
    }

    fn checked_float(value: f64, what: &str) -> R {
        if value.is_finite() {
            Ok(Scalar::Float(value))
        } else {
            Err(fail(format!("{what} is undefined for this input")))
        }
    }

    fn extreme(args: Vec<Scalar>, want: Ordering) -> R {
        let mut best = Scalar::Null;
        for value in args {
            if value == Scalar::Null {
                continue;
            }
            if best == Scalar::Null || compare(&value, &best)? == Some(want) {
                best = value;
            }
        }
        Ok(best)
    }

    /// The local wall-clock time and zone of a date or timestamp.
    fn wall(
        value: &Scalar,
    ) -> Result<(NaiveDateTime, Option<std::sync::Arc<str>>, bool), Diagnostic> {
        match value {
            Scalar::Date(d) => Ok((
                date_of(*d)?
                    .and_hms_opt(0, 0, 0)
                    .ok_or_else(|| fail("date out of range"))?,
                None,
                true,
            )),
            Scalar::Ts(micros, tz) => Ok((local(*micros, tz.as_deref())?, tz.clone(), false)),
            _ => Err(fail("internal: expected a date or timestamp")),
        }
    }

    fn rebuild(naive: NaiveDateTime, tz: Option<std::sync::Arc<str>>, is_date: bool) -> R {
        if is_date {
            Ok(Scalar::Date(days_of(naive.date())?))
        } else {
            Ok(Scalar::Ts(from_local(naive, tz.as_deref())?, tz))
        }
    }

    fn unit(value: &Scalar) -> Result<String, Diagnostic> {
        Ok(text(value)?
            .trim()
            .to_ascii_lowercase()
            .trim_end_matches('s')
            .to_owned())
    }

    fn date_add(args: &[Scalar]) -> R {
        let (naive, tz, is_date) = wall(&args[0])?;
        let n = int(&args[1])?;
        let unit = args
            .get(2)
            .map(unit)
            .transpose()?
            .unwrap_or_else(|| "day".into());
        let out_of_range = || fail("date out of range");
        let months = |m: i64| -> Result<NaiveDateTime, Diagnostic> {
            let magnitude =
                Months::new(u32::try_from(m.unsigned_abs()).map_err(|_| out_of_range())?);
            if m >= 0 {
                naive.checked_add_months(magnitude)
            } else {
                naive.checked_sub_months(magnitude)
            }
            .ok_or_else(out_of_range)
        };
        let shifted = match unit.as_str() {
            "year" => months(n.checked_mul(12).ok_or_else(out_of_range)?)?,
            "month" => months(n)?,
            "week" => naive
                .checked_add_signed(Duration::try_weeks(n).ok_or_else(out_of_range)?)
                .ok_or_else(out_of_range)?,
            "day" => naive
                .checked_add_signed(Duration::try_days(n).ok_or_else(out_of_range)?)
                .ok_or_else(out_of_range)?,
            "hour" | "minute" | "second" if is_date => {
                return Err(fail(format!(
                    "date_add with '{unit}' needs a timestamp; cast the date first"
                )));
            }
            "hour" | "minute" | "second" => {
                let Scalar::Ts(micros, tz) = &args[0] else {
                    return Err(out_of_range());
                };
                let step = match unit.as_str() {
                    "hour" => 3600,
                    "minute" => 60,
                    _ => 1,
                } * MICROS_PER_SECOND;
                let delta = n.checked_mul(step).ok_or_else(out_of_range)?;
                return Ok(Scalar::Ts(
                    micros.checked_add(delta).ok_or_else(out_of_range)?,
                    tz.clone(),
                ));
            }
            other => return Err(fail(format!("unknown unit '{other}'"))),
        };
        rebuild(shifted, tz, is_date)
    }

    fn instant(value: &Scalar) -> Result<i64, Diagnostic> {
        match value {
            Scalar::Ts(micros, _) => Ok(*micros),
            Scalar::Date(d) => i64::from(*d)
                .checked_mul(MICROS_PER_DAY)
                .ok_or_else(|| fail("date out of range")),
            _ => Err(fail("internal: expected a date or timestamp")),
        }
    }

    fn date_diff(args: &[Scalar]) -> R {
        let unit = unit(&args[0])?;
        let (start, end) = (&args[1], &args[2]);
        let micros = instant(end)?
            .checked_sub(instant(start)?)
            .ok_or_else(|| fail("date out of range"))?;
        let whole = |size: i64| Scalar::Int(micros / size);
        Ok(match unit.as_str() {
            "week" => whole(7 * MICROS_PER_DAY),
            "day" => whole(MICROS_PER_DAY),
            "hour" => whole(3600 * MICROS_PER_SECOND),
            "minute" => whole(60 * MICROS_PER_SECOND),
            "second" => whole(MICROS_PER_SECOND),
            "month" | "year" => {
                let (a, ..) = wall(start)?;
                let (b, ..) = wall(end)?;
                let mut months = (i64::from(b.year()) - i64::from(a.year())) * 12
                    + i64::from(b.month())
                    - i64::from(a.month());
                let rest = |d: NaiveDateTime| (d.day(), d.time());
                if months > 0 && rest(b) < rest(a) {
                    months -= 1;
                } else if months < 0 && rest(b) > rest(a) {
                    months += 1;
                }
                Scalar::Int(if unit == "year" { months / 12 } else { months })
            }
            other => return Err(fail(format!("unknown unit '{other}'"))),
        })
    }

    fn date_trunc(args: &[Scalar]) -> R {
        let unit = unit(&args[0])?;
        let (naive, tz, is_date) = wall(&args[1])?;
        let date = naive.date();
        let start_of = |d: Option<NaiveDate>| -> Result<NaiveDateTime, Diagnostic> {
            d.and_then(|d| d.and_hms_opt(0, 0, 0))
                .ok_or_else(|| fail("date out of range"))
        };
        let truncated = match unit.as_str() {
            "year" => start_of(NaiveDate::from_ymd_opt(date.year(), 1, 1))?,
            "quarter" => start_of(NaiveDate::from_ymd_opt(
                date.year(),
                (date.month0() / 3) * 3 + 1,
                1,
            ))?,
            "month" => start_of(NaiveDate::from_ymd_opt(date.year(), date.month(), 1))?,
            "week" => start_of(date.checked_sub_signed(Duration::days(i64::from(
                date.weekday().num_days_from_monday(),
            ))))?,
            "day" => start_of(Some(date))?,
            "hour" => naive
                .with_minute(0)
                .and_then(|n| n.with_second(0))
                .and_then(|n| n.with_nanosecond(0))
                .ok_or_else(|| fail("bad time"))?,
            "minute" => naive
                .with_second(0)
                .and_then(|n| n.with_nanosecond(0))
                .ok_or_else(|| fail("bad time"))?,
            "second" => naive.with_nanosecond(0).ok_or_else(|| fail("bad time"))?,
            other => return Err(fail(format!("unknown unit '{other}'"))),
        };
        rebuild(truncated, tz, is_date)
    }

    fn format_date(args: &[Scalar]) -> R {
        let format = text(&args[1])?;
        let items: Vec<_> = chrono::format::StrftimeItems::new(&format).collect();
        if items
            .iter()
            .any(|i| matches!(i, chrono::format::Item::Error))
        {
            return Err(fail("invalid format_date pattern"));
        }
        let (naive, ..) = wall(&args[0])?;
        Ok(Scalar::Str(
            naive.format_with_items(items.into_iter()).to_string(),
        ))
    }

    fn split_part(args: &[Scalar]) -> R {
        let value = text(&args[0])?;
        let delimiter = text(&args[1])?;
        let n = int(&args[2])?;
        let parts: Vec<&str> = if delimiter.is_empty() {
            vec![value.as_str()]
        } else {
            value.split(delimiter.as_str()).collect()
        };
        let index = match n.cmp(&0) {
            Ordering::Equal => return Err(fail("split_part position must not be zero")),
            Ordering::Greater => usize::try_from(n - 1).ok(),
            Ordering::Less => parts
                .len()
                .checked_sub(usize::try_from(n.unsigned_abs()).unwrap_or(usize::MAX)),
        };
        Ok(Scalar::Str(
            index
                .and_then(|i| parts.get(i))
                .copied()
                .unwrap_or_default()
                .to_owned(),
        ))
    }

    fn substr(args: &[Scalar]) -> R {
        let chars: Vec<char> = text(&args[0])?.chars().collect();
        let start = int(&args[1])?;
        let end = match args.get(2) {
            Some(length) => {
                let length = int(length)?;
                if length < 0 {
                    return Err(fail("substr length must not be negative"));
                }
                start.saturating_add(length)
            }
            None => i64::MAX,
        };
        let from = count(start.max(1) - 1).min(chars.len());
        let to = count(end.saturating_sub(1)).min(chars.len()).max(from);
        Ok(Scalar::Str(chars[from..to].iter().collect()))
    }

    fn initcap(value: &str) -> String {
        let mut out = String::with_capacity(value.len());
        let mut start = true;
        for c in value.chars() {
            if c.is_alphanumeric() {
                if start {
                    out.extend(c.to_uppercase())
                } else {
                    out.extend(c.to_lowercase())
                }
                start = false;
            } else {
                out.push(c);
                start = true;
            }
        }
        out
    }

    fn take(chars: &[char], n: i64, from_left: bool) -> String {
        let keep = if n >= 0 {
            count(n).min(chars.len())
        } else {
            chars.len().saturating_sub(count(-n))
        };
        if from_left {
            chars[..keep].iter().collect()
        } else {
            chars[chars.len() - keep..].iter().collect()
        }
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn call(evaluator: &Evaluator, name: &str, args: Vec<Scalar>) -> R {
        let str_arg = |i: usize| text(&args[i]);
        Ok(match name {
            // String
            "concat" => Scalar::Str(
                args.iter()
                    .map(text_of)
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .flatten()
                    .collect(),
            ),
            "concat_ws" => match text_of(&args[0])? {
                None => Scalar::Null,
                Some(separator) => Scalar::Str(
                    args[1..]
                        .iter()
                        .map(text_of)
                        .collect::<Result<Vec<_>, _>>()?
                        .into_iter()
                        .flatten()
                        .collect::<Vec<_>>()
                        .join(&separator),
                ),
            },
            "contains" => Scalar::Bool(str_arg(0)?.contains(&str_arg(1)?)),
            "ends_with" => Scalar::Bool(str_arg(0)?.ends_with(&str_arg(1)?)),
            "starts_with" => Scalar::Bool(str_arg(0)?.starts_with(&str_arg(1)?)),
            "initcap" => Scalar::Str(initcap(&str_arg(0)?)),
            "left" | "right" => {
                let chars: Vec<char> = str_arg(0)?.chars().collect();
                Scalar::Str(take(&chars, int(&args[1])?, name == "left"))
            }
            "length" => Scalar::Int(i64::try_from(str_arg(0)?.chars().count()).unwrap_or(i64::MAX)),
            "lower" => Scalar::Str(str_arg(0)?.to_lowercase()),
            "upper" => Scalar::Str(str_arg(0)?.to_uppercase()),
            "lpad" => pad(&args, true)?,
            "rpad" => pad(&args, false)?,
            "ltrim" => Scalar::Str(str_arg(0)?.trim_start().to_owned()),
            "rtrim" => Scalar::Str(str_arg(0)?.trim_end().to_owned()),
            "trim" => Scalar::Str(str_arg(0)?.trim().to_owned()),
            "regexp_extract" => {
                let group = args.get(2).map(int).transpose()?.unwrap_or(0);
                let value = str_arg(0)?;
                evaluator
                    .regex(&str_arg(1)?, false)?
                    .captures(&value)
                    .and_then(|c| c.get(count(group)))
                    .map_or(Scalar::Null, |m| Scalar::Str(m.as_str().to_owned()))
            }
            "regexp_like" => {
                Scalar::Bool(evaluator.regex(&str_arg(1)?, false)?.is_match(&str_arg(0)?))
            }
            "regexp_replace" => Scalar::Str(
                evaluator
                    .regex(&str_arg(1)?, false)?
                    .replace_all(&str_arg(0)?, str_arg(2)?.as_str())
                    .into_owned(),
            ),
            "replace" => {
                let (value, from) = (str_arg(0)?, str_arg(1)?);
                Scalar::Str(if from.is_empty() {
                    value
                } else {
                    value.replace(&from, &str_arg(2)?)
                })
            }
            "reverse" => Scalar::Str(str_arg(0)?.chars().rev().collect()),
            "split_part" => split_part(&args)?,
            "substr" => substr(&args)?,
            // Numeric
            "abs" => match &args[0] {
                Scalar::Int(i) => Scalar::Int(
                    i.checked_abs()
                        .ok_or_else(|| fail("integer overflow in abs"))?,
                ),
                Scalar::Float(f) => Scalar::Float(f.abs()),
                Scalar::Decimal(v, s) => Scalar::Decimal(v.abs(), *s),
                other => other.clone(),
            },
            "ceil" => numeric_unary(&args[0], f64::ceil, ceil_div)?,
            "floor" => numeric_unary(&args[0], f64::floor, floor_div)?,
            "div" => {
                let (a, b) = (int(&args[0])?, int(&args[1])?);
                if b == 0 {
                    return Err(fail(
                        "division by zero; use nullif(divisor, 0) to get null instead",
                    ));
                }
                Scalar::Int(
                    a.checked_div(b)
                        .ok_or_else(|| fail("integer overflow in div"))?,
                )
            }
            "exp" => checked_float(as_f64(&args[0]).exp(), "exp")?,
            "ln" | "log10" => {
                let x = as_f64(&args[0]);
                if x <= 0.0 {
                    return Err(fail(format!("{name} needs a positive number")));
                }
                Scalar::Float(if name == "ln" { x.ln() } else { x.log10() })
            }
            "sqrt" => {
                let x = as_f64(&args[0]);
                if x < 0.0 {
                    return Err(fail("sqrt needs a non-negative number"));
                }
                Scalar::Float(x.sqrt())
            }
            "mod" => super::arithmetic("%", &args[0], &args[1])?,
            "power" => checked_float(as_f64(&args[0]).powf(as_f64(&args[1])), "power")?,
            "round" | "trunc" => round_to(
                &args[0],
                args.get(1).map(int).transpose()?.unwrap_or(0),
                name == "trunc",
            )?,
            "sign" => Scalar::Int(match compare(&args[0], &Scalar::Int(0))? {
                Some(Ordering::Less) => -1,
                Some(Ordering::Greater) => 1,
                _ => 0,
            }),
            // Conditional
            "coalesce" => args
                .into_iter()
                .find(|a| *a != Scalar::Null)
                .unwrap_or(Scalar::Null),
            "ifnull" => {
                let mut args = args.into_iter();
                let first = args.next().unwrap_or(Scalar::Null);
                if first == Scalar::Null {
                    args.next().unwrap_or(Scalar::Null)
                } else {
                    first
                }
            }
            "greatest" => extreme(args, Ordering::Greater)?,
            "least" => extreme(args, Ordering::Less)?,
            "if" => {
                let mut args = args.into_iter();
                let condition = args.next().unwrap_or(Scalar::Null);
                let (then, otherwise) = (
                    args.next().unwrap_or(Scalar::Null),
                    args.next().unwrap_or(Scalar::Null),
                );
                if truthy(&condition) == Some(true) {
                    then
                } else {
                    otherwise
                }
            }
            "nullif" => {
                let equal = compare(&args[0], &args[1])? == Some(Ordering::Equal);
                if equal {
                    Scalar::Null
                } else {
                    args.into_iter().next().unwrap_or(Scalar::Null)
                }
            }
            // Date and time
            "current_date" => Scalar::Date(
                i32::try_from(evaluator.now.div_euclid(MICROS_PER_DAY))
                    .map_err(|_| fail("date out of range"))?,
            ),
            "now" => Scalar::Ts(evaluator.now, Some(platform_core::UTC_ZONE.into())),
            "date_add" => date_add(&args)?,
            "date_diff" => date_diff(&args)?,
            "date_trunc" => date_trunc(&args)?,
            "day" | "day_of_week" | "hour" | "minute" | "month" | "second" | "year" => {
                let (naive, ..) = wall(&args[0])?;
                Scalar::Int(i64::from(match name {
                    "day" => naive.day(),
                    "day_of_week" => naive.weekday().number_from_monday(),
                    "hour" => naive.hour(),
                    "minute" => naive.minute(),
                    "month" => naive.month(),
                    "second" => naive.second(),
                    _ => return Ok(Scalar::Int(i64::from(naive.year()))),
                }))
            }
            "format_date" => format_date(&args)?,
            "to_date" => {
                let format = args
                    .get(1)
                    .map(text)
                    .transpose()?
                    .unwrap_or_else(|| "%Y-%m-%d".into());
                let date = NaiveDate::parse_from_str(str_arg(0)?.trim(), &format)
                    .map_err(|_| fail("text is not a date in the expected format"))?;
                Scalar::Date(days_of(date)?)
            }
            "to_timestamp" => {
                let format = args.get(1).map(text).transpose()?;
                let micros = parse_timestamp(&str_arg(0)?, format.as_deref())
                    .ok_or_else(|| fail("text is not a timestamp in the expected format"))?;
                Scalar::Ts(micros, Some(platform_core::UTC_ZONE.into()))
            }
            // Hash
            "md5" => Scalar::Str(hex(&md5::Md5::digest(str_arg(0)?.as_bytes()))),
            "sha256" => Scalar::Str(hex(&sha2::Sha256::digest(str_arg(0)?.as_bytes()))),
            other => {
                return Err(fail(format!(
                    "function '{other}' is not implemented by the native executor"
                )));
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_batch::rows::{Row, rows_to_batch};
    use serde_json::json;
    use transformation::functions::{FUNCTIONS, NullHandling, Param};

    fn batch() -> RecordBatch {
        let rows: Vec<Row> = serde_json::from_value(json!([
            {"name": " ada LOVELACE ", "age": 36, "score": 1.5, "code": "007", "born": "1815-12-10"},
            {"name": null, "age": null, "score": null, "code": "12", "born": null}
        ]))
        .unwrap();
        let batch = rows_to_batch(&rows).unwrap();
        let born = batch.schema().index_of("born").unwrap();
        let mut columns = batch.columns().to_vec();
        columns[born] = data_batch::arrow::compute::cast(&columns[born], &Arrow::Date32).unwrap();
        let mut fields: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields[born] = data_batch::arrow::datatypes::Field::new("born", Arrow::Date32, true);
        RecordBatch::try_new(
            Arc::new(data_batch::arrow::datatypes::Schema::new(fields)),
            columns,
        )
        .unwrap()
    }

    fn eval(text: &str) -> Vec<Value> {
        let batch = batch();
        let array = Evaluator::parse(text)
            .unwrap()
            .evaluate(&batch)
            .unwrap_or_else(|e| panic!("{text}: {e}"));
        (0..array.len())
            .map(|row| match read(&array, row).unwrap() {
                Scalar::Null => Value::Null,
                Scalar::Bool(b) => json!(b),
                Scalar::Int(i) => json!(i),
                Scalar::Float(f) => json!(f),
                other => json!(text_of(&other).unwrap().unwrap()),
            })
            .collect()
    }

    fn first(text: &str) -> Value {
        eval(text).remove(0)
    }

    fn error(text: &str) -> Diagnostic {
        Evaluator::parse(text)
            .unwrap()
            .evaluate(&batch())
            .unwrap_err()
    }

    #[test]
    fn string_functions() {
        for (text, expected) in [
            ("trim(name)", json!("ada LOVELACE")),
            ("initcap(trim(name))", json!("Ada Lovelace")),
            ("upper(ltrim(name))", json!("ADA LOVELACE ")),
            ("length(name)", json!(14)),
            ("substr(trim(name), 5)", json!("LOVELACE")),
            ("substr(trim(name), 0, 3)", json!("ad")),
            (
                "left(trim(name), 3) || right(trim(name), -9)",
                json!("adaACE"),
            ),
            ("lpad(code, 5, '0')", json!("00007")),
            ("rpad('ab', 1)", json!("a")),
            ("replace(code, '0', 'o')", json!("oo7")),
            ("split_part('a,b,c', ',', -1)", json!("c")),
            ("split_part('a,b,c', ',', 9)", json!("")),
            ("concat('a', null, 1)", json!("a1")),
            ("concat_ws('-', 'a', null, 'b')", json!("a-b")),
            ("regexp_replace('a1b22', '[0-9]+', '#')", json!("a#b#")),
            ("regexp_extract('id=42;', 'id=([0-9]+)', 1)", json!("42")),
            ("regexp_like(code, '^0')", json!(true)),
            ("reverse('abc')", json!("cba")),
            (
                "contains(name, 'LOVE') and starts_with(code, '00') and ends_with(code, '7')",
                json!(true),
            ),
            ("trim(name) like 'a%E'", json!(true)),
            ("'50%' like '50\\%'", json!(true)),
            (
                "sha256('abc')",
                json!("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
            ),
            ("md5('abc')", json!("900150983cd24fb0d6963f7d28e17f72")),
        ] {
            assert_eq!(first(text), expected, "{text}");
        }
    }

    #[test]
    fn numeric_functions_and_operators() {
        for (text, expected) in [
            ("age + 1", json!(37)),
            ("age / 8", json!(4.5)),
            ("div(age, 8)", json!(4)),
            ("mod(-7, 3)", json!(-1)),
            ("age % 5", json!(1)),
            ("code + 1", json!(8.0)),
            ("code >= 7 and code < 8", json!(true)),
            ("round(2.5) + round(-2.5)", json!(0.0)),
            ("round(1234, -2)", json!(1200)),
            ("trunc(-1.99, 1)", json!(-1.9)),
            (
                "cast(round(cast('2.345' as decimal(10,3)), 2) as string)",
                json!("2.350"),
            ),
            (
                "cast(cast('1.10' as decimal(10,2)) * 3 as string)",
                json!("3.30"),
            ),
            (
                "cast(cast('0.1' as decimal(5,1)) + cast('0.2' as decimal(5,1)) as string)",
                json!("0.3"),
            ),
            (
                "cast(floor(cast('-1.5' as decimal(4,1))) as string)",
                json!("-2.0"),
            ),
            (
                "cast(ceil(cast('-1.5' as decimal(4,1))) as string)",
                json!("-1.0"),
            ),
            ("abs(-3) + sign(-2) + sign(0)", json!(2)),
            ("power(2, 10)", json!(1024.0)),
            ("sqrt(16) + ln(1) + log10(100) + exp(0)", json!(7.0)),
            ("greatest(1, null, 3.5, 2)", json!(3.5)),
            ("least(score, 9)", json!(1.5)),
        ] {
            assert_eq!(first(text), expected, "{text}");
        }
    }

    #[test]
    fn conditional_logic_and_nulls() {
        assert_eq!(
            eval("coalesce(name, 'n/a') = 'n/a'"),
            vec![json!(false), json!(true)]
        );
        assert_eq!(eval("ifnull(age, -1)"), vec![json!(36), json!(-1)]);
        assert_eq!(eval("nullif(code, '12')"), vec![json!("007"), Value::Null]);
        assert_eq!(
            eval("if(age > 30, 'senior', 'other')"),
            vec![json!("senior"), json!("other")]
        );
        assert_eq!(
            eval("case when age > 40 then 'old' when age > 30 then 'mid' else 'unknown' end"),
            vec![json!("mid"), json!("unknown")]
        );
        assert_eq!(
            eval("case code when '007' then 1 end"),
            vec![json!(1), Value::Null]
        );
        assert_eq!(eval("age > 1 and false"), vec![json!(false), json!(false)]);
        assert_eq!(eval("age > 1 or true"), vec![json!(true), json!(true)]);
        assert_eq!(eval("age > 1 and true"), vec![json!(true), Value::Null]);
        assert_eq!(eval("not (age > 1)"), vec![json!(false), Value::Null]);
        assert_eq!(eval("age in (1, 36)"), vec![json!(true), Value::Null]);
        assert_eq!(eval("code in (1, null)"), vec![Value::Null, Value::Null]);
        assert_eq!(
            eval("code not in (12, 13)"),
            vec![json!(true), json!(false)]
        );
        assert_eq!(eval("name is null"), vec![json!(false), json!(true)]);
        assert_eq!(
            eval("age between 30 and 40"),
            vec![json!(true), Value::Null]
        );
        assert_eq!(
            eval("try_cast(name as integer)"),
            vec![Value::Null, Value::Null]
        );
    }

    #[test]
    fn date_functions() {
        for (text, expected) in [
            (
                "year(born) * 10000 + month(born) * 100 + day(born)",
                json!(18_151_210),
            ),
            ("day_of_week(born)", json!(7)),
            ("born + 22", json!("1816-01-01")),
            ("date_add(born, 1, 'month')", json!("1816-01-10")),
            (
                "date_add(to_date('2024-01-31'), 1, 'month')",
                json!("2024-02-29"),
            ),
            ("date_trunc('quarter', born)", json!("1815-10-01")),
            ("date_trunc('week', born)", json!("1815-12-04")),
            ("date_diff('day', born, to_date('1816-12-10'))", json!(366)),
            ("date_diff('year', born, to_date('1852-11-27'))", json!(36)),
            ("format_date(born, '%d/%m/%Y')", json!("10/12/1815")),
            ("to_date('10.12.1815', '%d.%m.%Y') = born", json!(true)),
            ("hour(to_timestamp('2024-03-01T23:30:00+05:30'))", json!(18)),
            (
                "format_date(cast(to_timestamp('2024-03-01 18:00:00') as timestamp), '%H:%M')",
                json!("18:00"),
            ),
            (
                "date_diff('minute', to_timestamp('2024-01-01 00:00'), to_timestamp('2024-01-01 01:30'))",
                json!(90),
            ),
            (
                "date_trunc('hour', date_add(to_timestamp('2024-01-01 10:45'), 30, 'minute'))",
                json!("2024-01-01T11:00:00+00:00"),
            ),
            ("born < '1900-01-01'", json!(true)),
            ("current_date() > born and now() > born", json!(true)),
        ] {
            assert_eq!(first(text), expected, "{text}");
        }
    }

    #[test]
    fn zoned_timestamps_use_their_zone() {
        let utc = DateTime::parse_from_rfc3339("2024-03-01T20:00:00Z")
            .unwrap()
            .timestamp_micros();
        let array = Arc::new(
            data_batch::arrow::array::TimestampMicrosecondArray::from(vec![utc])
                .with_timezone("Asia/Kolkata"),
        ) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("at", array)]).unwrap();
        let value = |text: &str| {
            let out = Evaluator::parse(text).unwrap().evaluate(&batch).unwrap();
            read(&out, 0).unwrap()
        };
        assert_eq!(value("hour(at)"), Scalar::Int(1), "01:30 IST next day");
        assert_eq!(value("day(at)"), Scalar::Int(2));
        assert_eq!(
            value("format_date(at, '%H:%M')"),
            Scalar::Str("01:30".into())
        );
        let Scalar::Ts(start, _) = value("date_trunc('day', at)") else {
            panic!()
        };
        assert_eq!(
            utc - start,
            (20 * 3600 - 18 * 3600 - 30 * 60) * MICROS_PER_SECOND,
            "IST midnight is 18:30 UTC"
        );
    }

    #[test]
    fn runtime_errors_name_the_row_not_the_value() {
        for (text, needle) in [
            ("age / (age - 36)", "row 1: division by zero"),
            ("cast(name as integer)", "row 1: value cannot be converted"),
            ("9223372036854775807 + age", "integer overflow"),
            ("to_date(name)", "not a date"),
            ("sqrt(-1 * age)", "non-negative"),
            ("regexp_like(code, '(')", "invalid regular expression"),
        ] {
            let error = error(text);
            assert_eq!(error.code, "PLAT-EXEC-003", "{text}: {}", error.message);
            assert!(error.message.contains(needle), "{text}: {}", error.message);
            assert!(!error.message.contains("LOVELACE"));
        }
        assert_eq!(error("age + born").code, "PLAT-EXPR-002");
        assert_eq!(
            error("age + name").code,
            "PLAT-EXEC-003",
            "text converts, then fails on row 1"
        );
    }

    /// Every propagating function returns null when any argument is null; every
    /// custom one is covered by an explicit case.
    #[test]
    fn null_semantics_for_every_function() {
        let sample = |param: Param| match param {
            Param::String => "'2024-01-02'",
            Param::Numeric | Param::Integer => "1",
            Param::Boolean => "true",
            Param::Temporal => "to_date('2024-01-02')",
            Param::Any => "'x'",
        };
        let mut propagating = 0;
        for spec in FUNCTIONS {
            if spec.null_handling != NullHandling::Propagate {
                continue;
            }
            for null_at in 0..spec.required {
                let args: Vec<String> = (0..spec.required)
                    .map(|i| {
                        if i == null_at {
                            "null".into()
                        } else {
                            sample(spec.params[i]).into()
                        }
                    })
                    .collect();
                let text = format!("{}({})", spec.name, args.join(", "));
                assert_eq!(first(&text), Value::Null, "{text}");
            }
            propagating += 1;
        }
        assert!(propagating >= 40, "{propagating}");
        for (text, expected) in [
            ("concat(null, null)", json!("")),
            ("concat_ws(null, 'a')", Value::Null),
            ("coalesce(null, null)", Value::Null),
            ("greatest(null, null)", Value::Null),
            ("least(null, 2)", json!(2)),
            ("if(null, 1, 2)", json!(2)),
            ("ifnull(null, null)", Value::Null),
            ("nullif(null, 1)", Value::Null),
            ("nullif(1, null)", json!(1)),
            ("current_date() is null or now() is null", json!(false)),
        ] {
            assert_eq!(first(text), expected, "{text}");
        }
        let custom: Vec<_> = FUNCTIONS
            .iter()
            .filter(|f| f.null_handling == NullHandling::Custom)
            .map(|f| f.name)
            .collect();
        assert_eq!(custom.len(), 10, "{custom:?}");
    }
}
