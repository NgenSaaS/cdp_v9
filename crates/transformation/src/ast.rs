use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataType {
    Null,
    Boolean,
    /// 64-bit signed integer.
    Integer,
    /// 64-bit IEEE float.
    Float,
    String,
    /// JSON text; carried as UTF-8 with `cdp.semantic = json` field metadata in Arrow.
    Json,
    /// Exact decimal; precision 1..=76, scale <= precision.
    Decimal {
        precision: u8,
        scale: i8,
    },
    /// Calendar date without time zone.
    Date,
    /// Microsecond timestamp; `timezone` is an IANA name, or `None` for local/naive.
    Timestamp {
        timezone: Option<String>,
    },
    Binary,
    List(Box<DataType>),
    Struct(Vec<Field>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

pub type Schema = Vec<Field>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Expression {
    Literal(serde_json::Value),
    FieldRef(String),
    Unary {
        op: String,
        expression: Box<Self>,
    },
    Binary {
        op: String,
        left: Box<Self>,
        right: Box<Self>,
    },
    FunctionCall {
        name: String,
        arguments: Vec<Self>,
    },
    Case {
        branches: Vec<(Self, Self)>,
        otherwise: Box<Self>,
    },
    Cast {
        expression: Box<Self>,
        data_type: String,
        /// `try_cast`: a value that cannot convert becomes null instead of failing the run.
        #[serde(default)]
        safe: bool,
    },
    NullPredicate {
        expression: Box<Self>,
        negated: bool,
    },
    InList {
        expression: Box<Self>,
        list: Vec<Self>,
        negated: bool,
    },
}

/// Largest decimal precision the executors evaluate (Arrow `Decimal128`).
pub const MAX_DECIMAL_PRECISION: u8 = 38;
const MAX_DECIMAL_SCALE: i8 = 38;

/// Parses a cast target: `string`, `integer`, `float`, `boolean`, `date`,
/// `timestamp` (no zone), `timestamptz` (UTC), `json`, `decimal(p[,s])`.
///
/// # Errors
/// Names the supported targets.
pub fn parse_type_name(name: &str) -> Result<DataType, String> {
    let name = name.trim().to_ascii_lowercase();
    Ok(match name.as_str() {
        "string" | "text" | "varchar" => DataType::String,
        "integer" | "int" | "bigint" | "long" => DataType::Integer,
        "float" | "double" | "real" => DataType::Float,
        "boolean" | "bool" => DataType::Boolean,
        "date" => DataType::Date,
        "timestamp" => DataType::Timestamp { timezone: None },
        "timestamptz" => DataType::Timestamp {
            timezone: Some(platform_core::UTC_ZONE.into()),
        },
        "json" => DataType::Json,
        other => {
            let inner = other
                .strip_prefix("decimal(")
                .or_else(|| other.strip_prefix("numeric("))
                .and_then(|rest| rest.strip_suffix(')'))
                .ok_or_else(|| {
                    format!(
                        "unsupported type '{other}'; use string, integer, float, boolean, date, timestamp, timestamptz, json or decimal(p,s)"
                    )
                })?;
            let mut parts = inner.split(',').map(|part| part.trim().parse::<u8>());
            let precision = parts.next().and_then(Result::ok);
            let scale = parts.next().map_or(Some(0), Result::ok);
            match (precision, scale, parts.next()) {
                (Some(p), Some(s), None) if (1..=MAX_DECIMAL_PRECISION).contains(&p) && s <= p => {
                    DataType::Decimal {
                        precision: p,
                        scale: i8::try_from(s)
                            .map_err(|_| "decimal scale is too large".to_owned())?,
                    }
                }
                _ => {
                    return Err(format!(
                        "decimal needs precision 1..=38 and scale <= precision, found '{other}'"
                    ));
                }
            }
        }
    })
}

/// The cast target name that [`parse_type_name`] reads back as `data_type`.
#[must_use]
pub fn type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Integer => "integer".into(),
        DataType::Float => "float".into(),
        DataType::Boolean => "boolean".into(),
        DataType::Date => "date".into(),
        DataType::Timestamp { timezone: None } => "timestamp".into(),
        DataType::Timestamp { .. } => "timestamptz".into(),
        DataType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        DataType::Json => "json".into(),
        _ => "string".into(),
    }
}

fn describe(data_type: &DataType) -> String {
    match data_type {
        DataType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        DataType::Timestamp {
            timezone: Some(zone),
        } => format!("timestamp({zone})"),
        DataType::Timestamp { timezone: None } => "timestamp".into(),
        DataType::List(_) => "list".into(),
        DataType::Struct(_) => "struct".into(),
        other => format!("{other:?}").to_lowercase(),
    }
}

fn decimal_parts(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Integer => Some((19, 0)),
        DataType::Decimal { precision, scale } => Some((*precision, *scale)),
        _ => None,
    }
}

fn clamp_precision(value: i32) -> u8 {
    u8::try_from(value.clamp(1, i32::from(MAX_DECIMAL_PRECISION))).unwrap_or(MAX_DECIMAL_PRECISION)
}

/// The type both values convert to, if any. Null joins anything.
#[must_use]
pub fn common_type(left: &DataType, right: &DataType) -> Option<DataType> {
    use DataType as T;
    match (left, right) {
        (a, b) if a == b => Some(a.clone()),
        (T::Null, other) | (other, T::Null) => Some(other.clone()),
        (T::Integer | T::Decimal { .. }, T::Float) | (T::Float, T::Integer | T::Decimal { .. }) => {
            Some(T::Float)
        }
        (T::Integer | T::Decimal { .. }, T::Integer | T::Decimal { .. }) => {
            let (p1, s1) = decimal_parts(left)?;
            let (p2, s2) = decimal_parts(right)?;
            let scale = s1.max(s2);
            let digits = (i32::from(p1) - i32::from(s1)).max(i32::from(p2) - i32::from(s2));
            Some(T::Decimal {
                precision: clamp_precision(digits + i32::from(scale)),
                scale,
            })
        }
        (T::Date, T::Timestamp { .. }) | (T::Timestamp { .. }, T::Date) => {
            Some(if let T::Timestamp { .. } = left {
                left.clone()
            } else {
                right.clone()
            })
        }
        (T::Timestamp { .. }, T::Timestamp { .. }) => Some(T::Timestamp {
            timezone: Some(platform_core::UTC_ZONE.into()),
        }),
        (T::String, T::Json) | (T::Json, T::String) => Some(T::String),
        _ => None,
    }
}

fn arithmetic_type(op: &str, left: &DataType, right: &DataType) -> Option<DataType> {
    use DataType as T;
    let numeric = |t: &T| crate::functions::is_numeric(t) || *t == T::Null;
    if !numeric(left) || !numeric(right) {
        return None;
    }
    if *left == T::Null && *right == T::Null {
        return Some(T::Null);
    }
    if op == "/" {
        return Some(T::Float);
    }
    if matches!(left, T::Float) || matches!(right, T::Float) {
        return Some(T::Float);
    }
    if matches!((left, right), (T::Integer | T::Null, T::Integer | T::Null)) {
        return Some(T::Integer);
    }
    let (p1, s1) = decimal_parts(left).or_else(|| decimal_parts(right))?;
    let (p2, s2) = decimal_parts(right).unwrap_or((p1, s1));
    Some(if op == "*" {
        let scale = s1.saturating_add(s2).min(MAX_DECIMAL_SCALE);
        T::Decimal {
            precision: clamp_precision(i32::from(p1) + i32::from(p2) + 1),
            scale,
        }
    } else {
        let scale = s1.max(s2);
        let digits = (i32::from(p1) - i32::from(s1)).max(i32::from(p2) - i32::from(s2));
        T::Decimal {
            precision: clamp_precision(digits + i32::from(scale) + 1),
            scale,
        }
    })
}

fn cast_to(expression: Expression, data_type: &DataType) -> Expression {
    Expression::Cast {
        expression: Box::new(expression),
        data_type: type_name(data_type),
        safe: false,
    }
}

fn is_text(data_type: &DataType) -> bool {
    matches!(data_type, DataType::String | DataType::Json)
}

/// The type text converts to when it meets `other`. Text meeting an integer
/// reads as a float, so `'120.50' >= 50` works; other types convert exactly.
fn text_target(other: &DataType) -> DataType {
    if *other == DataType::Integer {
        DataType::Float
    } else {
        other.clone()
    }
}

/// Text compared or combined with a typed value converts to that type, so a CSV
/// column compares numerically with `18` and chronologically with a date.
fn coerce_text(
    left: (Expression, DataType),
    right: (Expression, DataType),
) -> ((Expression, DataType), (Expression, DataType)) {
    let convertible = |t: &DataType| !is_text(t) && *t != DataType::Null;
    match (is_text(&left.1), is_text(&right.1)) {
        (true, false) if convertible(&right.1) => {
            let target = text_target(&right.1);
            ((cast_to(left.0, &target), target), right)
        }
        (false, true) if convertible(&left.1) => {
            let target = text_target(&left.1);
            (left, (cast_to(right.0, &target), target))
        }
        _ => (left, right),
    }
}

/// Type-checks an expression against a schema and returns it with implicit
/// conversions made explicit, plus its result type.
///
/// # Errors
/// Describes the first type error in words.
pub fn resolve(expression: &Expression, schema: &Schema) -> Result<(Expression, DataType), String> {
    let fields = schema
        .iter()
        .map(|field| (field.name.as_str(), &field.data_type))
        .collect::<BTreeMap<_, _>>();
    resolve_in(expression, &fields)
}

/// The result type of an expression.
///
/// # Errors
/// See [`resolve`].
pub fn infer_type(expression: &Expression, schema: &Schema) -> Result<DataType, String> {
    resolve(expression, schema).map(|(_, data_type)| data_type)
}

type Fields<'a> = BTreeMap<&'a str, &'a DataType>;

fn literal_type(value: &serde_json::Value) -> DataType {
    match value {
        serde_json::Value::Null => DataType::Null,
        serde_json::Value::Bool(_) => DataType::Boolean,
        serde_json::Value::Number(number) if number.is_i64() => DataType::Integer,
        serde_json::Value::Number(_) => DataType::Float,
        serde_json::Value::String(_) => DataType::String,
        _ => DataType::Json,
    }
}

fn expect_boolean(data_type: &DataType, what: &str) -> Result<(), String> {
    if matches!(data_type, DataType::Boolean | DataType::Null) {
        Ok(())
    } else {
        Err(format!(
            "{what} must be boolean, found {}",
            describe(data_type)
        ))
    }
}

fn resolve_in(expression: &Expression, fields: &Fields) -> Result<(Expression, DataType), String> {
    use Expression as E;
    match expression {
        E::Literal(value) => Ok((expression.clone(), literal_type(value))),
        E::FieldRef(name) => fields
            .get(name.as_str())
            .map(|data_type| (expression.clone(), (*data_type).clone()))
            .ok_or_else(|| {
                let known = fields.keys().copied().collect::<Vec<_>>().join(", ");
                format!("unknown column '{name}' (columns: {known})")
            }),
        E::Unary {
            op,
            expression: inner,
        } => {
            let (inner, data_type) = resolve_in(inner, fields)?;
            let result = match op.as_str() {
                "not" => {
                    expect_boolean(&data_type, "the operand of 'not'")?;
                    DataType::Boolean
                }
                "-" if crate::functions::is_numeric(&data_type) || data_type == DataType::Null => {
                    data_type
                }
                _ => {
                    return Err(format!(
                        "operator '{op}' cannot take {}",
                        describe(&data_type)
                    ));
                }
            };
            Ok((
                E::Unary {
                    op: op.clone(),
                    expression: Box::new(inner),
                },
                result,
            ))
        }
        E::Binary { op, left, right } => resolve_binary(op, left, right, fields),
        E::FunctionCall { name, arguments } => resolve_function(name, arguments, fields),
        E::Case {
            branches,
            otherwise,
        } => resolve_case(branches, otherwise, fields),
        E::Cast {
            expression: inner,
            data_type,
            safe,
        } => {
            let target = parse_type_name(data_type)?;
            let (inner, _) = resolve_in(inner, fields)?;
            Ok((
                E::Cast {
                    expression: Box::new(inner),
                    data_type: data_type.clone(),
                    safe: *safe,
                },
                target,
            ))
        }
        E::NullPredicate {
            expression: inner,
            negated,
        } => {
            let (inner, _) = resolve_in(inner, fields)?;
            Ok((
                E::NullPredicate {
                    expression: Box::new(inner),
                    negated: *negated,
                },
                DataType::Boolean,
            ))
        }
        E::InList {
            expression: inner,
            list,
            negated,
        } => resolve_in_list(inner, list, *negated, fields),
    }
}

fn resolve_case(
    branches: &[(Expression, Expression)],
    otherwise: &Expression,
    fields: &Fields,
) -> Result<(Expression, DataType), String> {
    use Expression as E;
    let (otherwise, mut result) = resolve_in(otherwise, fields)?;
    let mut resolved = Vec::with_capacity(branches.len());
    for (condition, value) in branches {
        let (condition, condition_type) = resolve_in(condition, fields)?;
        expect_boolean(&condition_type, "a 'when' condition")?;
        let (value, value_type) = resolve_in(value, fields)?;
        result = common_type(&result, &value_type).ok_or_else(|| {
            format!(
                "case results mix {} and {}; cast them to one type",
                describe(&result),
                describe(&value_type)
            )
        })?;
        resolved.push((condition, value));
    }
    Ok((
        E::Case {
            branches: resolved,
            otherwise: Box::new(otherwise),
        },
        result,
    ))
}

fn resolve_in_list(
    inner: &Expression,
    list: &[Expression],
    negated: bool,
    fields: &Fields,
) -> Result<(Expression, DataType), String> {
    use Expression as E;
    let mut subject = resolve_in(inner, fields)?;
    let items = list
        .iter()
        .map(|item| resolve_in(item, fields))
        .collect::<Result<Vec<_>, _>>()?;
    // A text subject converts once to the items' type when they all agree.
    if is_text(&subject.1) {
        let typed: Vec<&DataType> = items
            .iter()
            .map(|(_, t)| t)
            .filter(|t| !is_text(t) && **t != DataType::Null)
            .collect();
        if let Some(first) = typed.first()
            && typed.len() == items.iter().filter(|(_, t)| *t != DataType::Null).count()
            && typed.iter().all(|t| *t == *first)
        {
            let target = text_target(first);
            subject = (cast_to(subject.0, &target), target);
        }
    }
    let mut resolved = Vec::with_capacity(items.len());
    for item in items {
        let (_, item) = coerce_text(subject.clone(), item);
        comparable(&subject.1, &item.1, "in")?;
        resolved.push(item.0);
    }
    Ok((
        E::InList {
            expression: Box::new(subject.0),
            list: resolved,
            negated,
        },
        DataType::Boolean,
    ))
}

fn comparable(left: &DataType, right: &DataType, op: &str) -> Result<(), String> {
    if common_type(left, right).is_some() {
        Ok(())
    } else {
        Err(format!(
            "'{op}' cannot compare {} with {}",
            describe(left),
            describe(right)
        ))
    }
}

fn resolve_binary(
    op: &str,
    left: &Expression,
    right: &Expression,
    fields: &Fields,
) -> Result<(Expression, DataType), String> {
    let left = resolve_in(left, fields)?;
    let right = resolve_in(right, fields)?;
    let rebuild = |op: &str, l: Expression, r: Expression| Expression::Binary {
        op: op.into(),
        left: Box::new(l),
        right: Box::new(r),
    };
    match op {
        "and" | "or" => {
            expect_boolean(&left.1, &format!("the left side of '{op}'"))?;
            expect_boolean(&right.1, &format!("the right side of '{op}'"))?;
            Ok((rebuild(op, left.0, right.0), DataType::Boolean))
        }
        "=" | "!=" | "<" | "<=" | ">" | ">=" | "equals" | "not_equals" => {
            let op = match op {
                "equals" => "=",
                "not_equals" => "!=",
                other => other,
            };
            let (left, right) = coerce_text(left, right);
            comparable(&left.1, &right.1, op)?;
            Ok((rebuild(op, left.0, right.0), DataType::Boolean))
        }
        "like" => {
            for (side, t) in [("left", &left.1), ("right", &right.1)] {
                if !(is_text(t) || *t == DataType::Null) {
                    return Err(format!(
                        "the {side} side of 'like' must be text, found {}",
                        describe(t)
                    ));
                }
            }
            Ok((rebuild(op, left.0, right.0), DataType::Boolean))
        }
        "||" => Ok((rebuild(op, left.0, right.0), DataType::String)),
        "+" | "-" | "*" | "/" | "%" => {
            if matches!(op, "+" | "-")
                && matches!(left.1, DataType::Date | DataType::Timestamp { .. })
                && matches!(right.1, DataType::Integer | DataType::Null)
            {
                let result = left.1.clone();
                return Ok((rebuild(op, left.0, right.0), result));
            }
            let (left, right) = coerce_text(left, right);
            let result = arithmetic_type(op, &left.1, &right.1).ok_or_else(|| {
                format!(
                    "'{op}' needs numbers, found {} and {}; cast text with cast(x as integer|float|decimal(p,s))",
                    describe(&left.1),
                    describe(&right.1)
                )
            })?;
            Ok((rebuild(op, left.0, right.0), result))
        }
        other => Err(format!("unknown operator '{other}'")),
    }
}

fn resolve_function(
    name: &str,
    arguments: &[Expression],
    fields: &Fields,
) -> Result<(Expression, DataType), String> {
    use crate::functions::Returns;
    let spec =
        crate::functions::lookup(name).ok_or_else(|| format!("unknown function '{name}'"))?;
    spec.check_arity(arguments.len())?;
    let mut resolved = Vec::with_capacity(arguments.len());
    let mut types = Vec::with_capacity(arguments.len());
    for (index, argument) in arguments.iter().enumerate() {
        let (argument, data_type) = resolve_in(argument, fields)?;
        let param = spec
            .param(index)
            .ok_or_else(|| format!("function '{name}' has too many arguments"))?;
        if !param.accepts(&data_type) {
            let hint = if is_text(&data_type) {
                "; convert text first, e.g. cast(x as integer), cast(x as decimal(12,2)) or to_date(x)"
            } else {
                ""
            };
            return Err(format!(
                "argument {} of {name} must be {}, found {}{hint}",
                index + 1,
                format!("{param:?}").to_lowercase(),
                describe(&data_type)
            ));
        }
        resolved.push(argument);
        types.push(data_type);
    }
    let result = match spec.returns {
        Returns::Boolean => DataType::Boolean,
        Returns::Integer => DataType::Integer,
        Returns::Float => DataType::Float,
        Returns::String => DataType::String,
        Returns::Date => DataType::Date,
        Returns::Timestamp => DataType::Timestamp {
            timezone: Some(platform_core::UTC_ZONE.into()),
        },
        Returns::SameAs(index) => types[index].clone(),
        Returns::CommonFrom(index) => {
            types[index..].iter().try_fold(DataType::Null, |acc, t| {
                common_type(&acc, t).ok_or_else(|| {
                    format!(
                        "{name} mixes {} and {}; cast them to one type",
                        describe(&acc),
                        describe(t)
                    )
                })
            })?
        }
    };
    Ok((
        Expression::FunctionCall {
            name: spec.name.into(),
            arguments: resolved,
        },
        result,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;

    fn schema() -> Schema {
        [
            ("email", DataType::String),
            ("age", DataType::Integer),
            ("score", DataType::Float),
            (
                "price",
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            ("born", DataType::Date),
            ("active", DataType::Boolean),
        ]
        .into_iter()
        .map(|(name, data_type)| Field {
            name: name.into(),
            data_type,
            nullable: true,
        })
        .collect()
    }

    fn ty(input: &str) -> Result<DataType, String> {
        infer_type(&parse(input).unwrap(), &schema())
    }

    #[test]
    fn result_types() {
        use DataType as T;
        for (input, expected) in [
            ("lower(email)", T::String),
            ("age + 1", T::Integer),
            ("age / 2", T::Float),
            ("age * score", T::Float),
            (
                "price + 1",
                T::Decimal {
                    precision: 22,
                    scale: 2,
                },
            ),
            (
                "price * price",
                T::Decimal {
                    precision: 21,
                    scale: 4,
                },
            ),
            ("born + 30", T::Date),
            ("email || age", T::String),
            (
                "case when active then price else age end",
                T::Decimal {
                    precision: 21,
                    scale: 2,
                },
            ),
            ("coalesce(null, age, 2.5)", T::Float),
            (
                "round(price, 1)",
                T::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            (
                "cast(email as decimal(12, 3))",
                T::Decimal {
                    precision: 12,
                    scale: 3,
                },
            ),
            (
                "now()",
                T::Timestamp {
                    timezone: Some(platform_core::UTC_ZONE.into()),
                },
            ),
            ("email = 'x' and not active or age in (1, 2)", T::Boolean),
        ] {
            assert_eq!(ty(input).unwrap(), expected, "{input}");
        }
    }

    #[test]
    fn text_converts_to_the_other_side() {
        let (resolved, _) = resolve(&parse("email >= 18").unwrap(), &schema()).unwrap();
        assert_eq!(resolved, parse("cast(email as float) >= 18").unwrap());
        let (resolved, _) = resolve(&parse("email in (1, 2)").unwrap(), &schema()).unwrap();
        assert!(
            matches!(resolved, Expression::InList { ref expression, .. } if matches!(**expression, Expression::Cast { .. }))
        );
        let (resolved, _) = resolve(&parse("born < '2000-01-01'").unwrap(), &schema()).unwrap();
        assert_eq!(
            resolved,
            parse("born < cast('2000-01-01' as date)").unwrap()
        );
    }

    #[test]
    fn type_errors_are_explained() {
        for (input, needle) in [
            ("nosuch = 1", "unknown column 'nosuch'"),
            ("age and active", "left side of 'and' must be boolean"),
            ("born = active", "cannot compare date with boolean"),
            ("email + email", "needs numbers"),
            (
                "abs(email)",
                "argument 1 of abs must be numeric, found string",
            ),
            (
                "case when age then 1 end",
                "'when' condition must be boolean",
            ),
            ("case when active then 'a' else 1 end", "case results mix"),
            ("age like 'a%'", "left side of 'like' must be text"),
        ] {
            let message = ty(input).unwrap_err();
            assert!(message.contains(needle), "{input}: {message}");
        }
    }

    #[test]
    fn type_names_round_trip() {
        for t in [
            DataType::String,
            DataType::Integer,
            DataType::Float,
            DataType::Boolean,
            DataType::Date,
            DataType::Timestamp { timezone: None },
            DataType::Decimal {
                precision: 18,
                scale: 4,
            },
        ] {
            assert_eq!(parse_type_name(&type_name(&t)).unwrap(), t);
        }
        assert!(parse_type_name("decimal(39,2)").is_err());
        assert!(parse_type_name("decimal(5,6)").is_err());
    }
}
