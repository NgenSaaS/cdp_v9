//! Rules written as expressions (E22-3): a condition a customer row must meet, in the same JSON
//! as segment filters, evaluated in memory on the row's typed attributes.
//!
//! ```json
//! {"or": [{"field": "country", "op": "ne", "value": "IN"},
//!         {"field": "phone", "op": "starts_with", "value": "+91"}]}
//! ```
//!
//! reads "an Indian customer has an Indian phone number". The condition says what must be true.
//! A comparison on an attribute the row does not carry has nothing to judge, so it passes (as
//! the template rules do for a missing value); use `is_null` to demand or forbid presence.
//! Only attribute conditions are supported here: event and consent conditions need the customer's
//! history, which a row being landed does not have yet. Failures name the rule and the
//! attribute, never the value.

use crate::customers::{Kind, field_of};
use platform_core::Diagnostic;
use serde_json::{Map, Value};

/// How deep an expression nests.
pub const MAX_DEPTH: usize = 6;
/// How many conditions one expression holds.
pub const MAX_NODES: usize = 50;
/// How many values an `in` list holds.
pub const MAX_LIST: usize = 200;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("rule", message).with_code("PLAT-DSRC-001")
}

/// Checks the expression is well formed against the customer model (fields, operators, value types).
///
/// # Errors
/// `PLAT-DSRC-001` naming the problem.
pub fn validate(expr: &Value) -> Result<(), Diagnostic> {
    let mut nodes = 0;
    walk(expr, 0, &mut nodes)
}

fn walk(v: &Value, depth: usize, nodes: &mut usize) -> Result<(), Diagnostic> {
    if depth > MAX_DEPTH {
        return Err(invalid(format!(
            "an expression nests at most {MAX_DEPTH} levels"
        )));
    }
    *nodes += 1;
    if *nodes > MAX_NODES {
        return Err(invalid(format!(
            "an expression holds at most {MAX_NODES} conditions"
        )));
    }
    let obj = v
        .as_object()
        .ok_or_else(|| invalid("an expression is an object"))?;
    for group in ["and", "or"] {
        if let Some(items) = obj.get(group) {
            let list = items
                .as_array()
                .filter(|a| !a.is_empty() && obj.len() == 1)
                .ok_or_else(|| {
                    invalid(format!("'{group}' takes a non-empty list and nothing else"))
                })?;
            return list.iter().try_for_each(|i| walk(i, depth + 1, nodes));
        }
    }
    if let Some(inner) = obj.get("not") {
        if obj.len() != 1 {
            return Err(invalid("'not' takes one condition and nothing else"));
        }
        return walk(inner, depth + 1, nodes);
    }
    leaf_check(obj)
}

fn leaf_check(obj: &Map<String, Value>) -> Result<(), Diagnostic> {
    let name = obj.get("field").and_then(Value::as_str).ok_or_else(|| {
        invalid(
            "a condition needs a 'field' (event and consent conditions are not available in rules)",
        )
    })?;
    let op = obj
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("{name}: a condition needs an 'op'")))?;
    let (kind, _) = field_of(name)
        .ok_or_else(|| invalid(format!("field '{name}' is not in the customer model")))?;
    let value = obj.get("value");
    match op {
        "is_null" => value
            .and_then(Value::as_bool)
            .map(|_| ())
            .ok_or_else(|| invalid(format!("{name}: is_null takes true or false"))),
        "eq" | "ne" | "gt" | "gte" | "lt" | "lte" => {
            if matches!(op, "gt" | "gte" | "lt" | "lte")
                && !matches!(kind, Kind::Number | Kind::Date)
            {
                return Err(invalid(format!(
                    "{name}: '{op}' applies to numbers and dates"
                )));
            }
            operand(kind, name, value)?;
            Ok(())
        }
        "in" => {
            let items = value
                .and_then(Value::as_array)
                .filter(|a| !a.is_empty() && a.len() <= MAX_LIST)
                .ok_or_else(|| {
                    invalid(format!(
                        "{name}: 'in' takes a list of 1 to {MAX_LIST} values"
                    ))
                })?;
            items
                .iter()
                .try_for_each(|i| operand(kind, name, Some(i)).map(|_| ()))
        }
        "contains" | "starts_with" => {
            if !matches!(kind, Kind::Text | Kind::Email | Kind::Country) {
                return Err(invalid(format!("{name}: '{op}' applies to text")));
            }
            value
                .and_then(Value::as_str)
                .filter(|t| !t.is_empty() && t.chars().count() <= 256)
                .map(|_| ())
                .ok_or_else(|| invalid(format!("{name}: '{op}' takes text up to 256 characters")))
        }
        other => Err(invalid(format!("{name}: unknown operator '{other}'"))),
    }
}

/// A value of the field's kind, reduced to something comparable.
#[derive(Debug, PartialEq, PartialOrd)]
enum Cmp {
    Num(f64),
    Text(String),
    Flag(bool),
}

fn operand(kind: Kind, name: &str, v: Option<&Value>) -> Result<Cmp, Diagnostic> {
    let bad = |what: &str| invalid(format!("{name}: expected {what}"));
    let v = v.ok_or_else(|| invalid(format!("{name}: the condition needs a 'value'")))?;
    match kind {
        Kind::Number => v
            .as_f64()
            .filter(|n| n.is_finite())
            .map(Cmp::Num)
            .ok_or_else(|| bad("a number")),
        Kind::Bool => v
            .as_bool()
            .map(Cmp::Flag)
            .ok_or_else(|| bad("true or false")),
        Kind::Date => v
            .as_str()
            .filter(|t| chrono::NaiveDate::parse_from_str(t, "%Y-%m-%d").is_ok())
            .map(|t| Cmp::Text(t.to_owned()))
            .ok_or_else(|| bad("a date as YYYY-MM-DD")),
        Kind::Country => v
            .as_str()
            .filter(|t| t.len() == 2 && t.bytes().all(|b| b.is_ascii_uppercase()))
            .map(|t| Cmp::Text(t.to_owned()))
            .ok_or_else(|| bad("two upper-case letters")),
        Kind::Email => v
            .as_str()
            .filter(|t| !t.is_empty() && t.len() <= 256)
            .map(|t| Cmp::Text(t.to_lowercase()))
            .ok_or_else(|| bad("text up to 256 characters")),
        Kind::Text => v
            .as_str()
            .filter(|t| !t.is_empty() && t.chars().count() <= 256)
            .map(|t| Cmp::Text(t.to_owned()))
            .ok_or_else(|| bad("text up to 256 characters")),
    }
}

/// The row's value for a field, comparable with [`operand`]'s; `None` when the row has none.
fn present(kind: Kind, attributes: &Map<String, Value>, name: &str) -> Option<Cmp> {
    let v = attributes.get(name).filter(|v| !v.is_null())?;
    match kind {
        Kind::Number => v
            .as_f64()
            .or_else(|| v.as_str().and_then(|t| t.trim().parse().ok()))
            .map(Cmp::Num),
        Kind::Bool => v
            .as_bool()
            .or_else(|| match v.as_str() {
                Some("true") => Some(true),
                Some("false") => Some(false),
                _ => None,
            })
            .map(Cmp::Flag),
        Kind::Email => v.as_str().map(|t| Cmp::Text(t.to_lowercase())),
        Kind::Text | Kind::Date | Kind::Country => v.as_str().map(|t| Cmp::Text(t.to_owned())),
    }
}

/// Whether the row meets the expression. `Ok(None)` means nothing in it could be judged.
fn eval(v: &Value, attributes: &Map<String, Value>) -> Option<bool> {
    let obj = v.as_object()?;
    if let Some(items) = obj.get("and").and_then(Value::as_array) {
        let parts: Vec<Option<bool>> = items.iter().map(|i| eval(i, attributes)).collect();
        return if parts.contains(&Some(false)) {
            Some(false)
        } else if parts.iter().all(Option::is_none) {
            None
        } else {
            Some(true)
        };
    }
    if let Some(items) = obj.get("or").and_then(Value::as_array) {
        let parts: Vec<Option<bool>> = items.iter().map(|i| eval(i, attributes)).collect();
        return if parts.contains(&Some(true)) {
            Some(true)
        } else if parts.iter().all(Option::is_none) {
            None
        } else {
            Some(false)
        };
    }
    if let Some(inner) = obj.get("not") {
        return eval(inner, attributes).map(|b| !b);
    }
    let name = obj.get("field")?.as_str()?;
    let op = obj.get("op")?.as_str()?;
    let (kind, _) = field_of(name)?;
    let value = obj.get("value");
    let have = present(kind, attributes, name);
    if op == "is_null" {
        return Some(have.is_none() == value.and_then(Value::as_bool)?);
    }
    let have = have?;
    let order = |want: &Value| {
        operand(kind, name, Some(want))
            .ok()
            .and_then(|w| have.partial_cmp(&w))
    };
    Some(match op {
        "eq" => order(value?) == Some(std::cmp::Ordering::Equal),
        "ne" => order(value?) != Some(std::cmp::Ordering::Equal),
        "gt" => order(value?) == Some(std::cmp::Ordering::Greater),
        "gte" => matches!(
            order(value?),
            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
        ),
        "lt" => order(value?) == Some(std::cmp::Ordering::Less),
        "lte" => matches!(
            order(value?),
            Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
        ),
        "in" => value?
            .as_array()?
            .iter()
            .any(|w| order(w) == Some(std::cmp::Ordering::Equal)),
        "contains" | "starts_with" => {
            let Cmp::Text(t) = &have else {
                return Some(false);
            };
            let want = value?.as_str()?.to_lowercase();
            let t = t.to_lowercase();
            if op == "contains" {
                t.contains(&want)
            } else {
                t.starts_with(&want)
            }
        }
        _ => return None,
    })
}

/// Whether the row meets the expression. A row the expression cannot judge (every attribute it
/// reads is absent) meets it.
#[must_use]
pub fn holds(expr: &Value, attributes: &Map<String, Value>) -> bool {
    eval(expr, attributes).unwrap_or(true)
}

/// The attributes an expression reads, sorted: used to name the failing attribute.
#[must_use]
pub fn fields(expr: &Value) -> Vec<String> {
    fn go(v: &Value, out: &mut Vec<String>) {
        if let Some(o) = v.as_object() {
            if let Some(f) = o.get("field").and_then(Value::as_str) {
                out.push(f.to_owned());
            }
            for key in ["and", "or"] {
                if let Some(a) = o.get(key).and_then(Value::as_array) {
                    for i in a {
                        go(i, out);
                    }
                }
            }
            if let Some(n) = o.get("not") {
                go(n, out);
            }
        }
    }
    let mut out = Vec::new();
    go(expr, &mut out);
    out.sort();
    out.dedup();
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row(v: &Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn a_condition_is_judged_on_the_row() {
        let rule = json!({"or": [{"field": "country", "op": "ne", "value": "IN"},
                                 {"field": "phone", "op": "starts_with", "value": "+91"}]});
        validate(&rule).unwrap();
        assert!(holds(
            &rule,
            &row(&json!({"country": "IN", "phone": "+912012345678"}))
        ));
        assert!(!holds(
            &rule,
            &row(&json!({"country": "IN", "phone": "+442079460958"}))
        ));
        assert!(holds(
            &rule,
            &row(&json!({"country": "GB", "phone": "+442079460958"}))
        ));
        // Nothing to judge: passes.
        assert!(holds(&rule, &row(&json!({"city": "Pune"}))));
    }

    #[test]
    fn numbers_dates_lists_and_presence() {
        let spend = json!({"field": "lifetime_value", "op": "gte", "value": 10});
        validate(&spend).unwrap();
        assert!(holds(&spend, &row(&json!({"lifetime_value": 10}))));
        assert!(!holds(&spend, &row(&json!({"lifetime_value": 9.5}))));
        assert!(holds(&spend, &row(&json!({"lifetime_value": "12"}))));
        let born = json!({"field": "birth_date", "op": "lt", "value": "2010-01-01"});
        validate(&born).unwrap();
        assert!(holds(&born, &row(&json!({"birth_date": "1999-05-05"}))));
        assert!(!holds(&born, &row(&json!({"birth_date": "2015-05-05"}))));
        let tier = json!({"field": "loyalty_tier", "op": "in", "value": ["gold", "silver"]});
        validate(&tier).unwrap();
        assert!(holds(&tier, &row(&json!({"loyalty_tier": "gold"}))));
        assert!(!holds(&tier, &row(&json!({"loyalty_tier": "bronze"}))));
        let need = json!({"not": {"field": "email", "op": "is_null", "value": true}});
        validate(&need).unwrap();
        assert!(holds(&need, &row(&json!({"email": "a@b.org"}))));
        assert!(!holds(&need, &row(&json!({"city": "x"}))));
    }

    #[test]
    fn badly_formed_expressions_are_refused() {
        for bad in [
            json!({"field": "nope", "op": "eq", "value": 1}),
            json!({"field": "city", "op": "gt", "value": "a"}),
            json!({"field": "lifetime_value", "op": "eq", "value": "five"}),
            json!({"and": []}),
            json!({"event": {"type": "order"}}),
            json!({"field": "country", "op": "eq", "value": "in"}),
            json!({"field": "city", "op": "wat", "value": "x"}),
        ] {
            assert!(validate(&bad).is_err(), "{bad}");
        }
        let mut deep = json!({"field": "city", "op": "eq", "value": "x"});
        for _ in 0..=MAX_DEPTH {
            deep = json!({"not": deep});
        }
        assert!(validate(&deep).is_err());
        assert_eq!(
            fields(
                &json!({"and": [{"field": "city", "op": "eq", "value": "x"}, {"not": {"field": "country", "op": "eq", "value": "IN"}}]})
            ),
            ["city", "country"]
        );
    }
}
