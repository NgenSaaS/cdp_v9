//! Run parameters and templating (E2-6).
//!
//! A document declares typed parameters under `spec.parameters` and uses them
//! anywhere else in `spec` as `${name}`. Two built-ins are always available:
//! `${run.date}` (`YYYY-MM-DD`) and `${run.timestamp}` (`YYYY-MM-DD HH:MM:SS`),
//! both in UTC at the run's as-of time. A date or timestamp can be shifted:
//! `${run.date - 1d}`, `${window_end + 6h}` (units `d`, `h`, `m`; hours and
//! minutes on timestamps only). `$${` writes a literal `${`.
//!
//! A parameter's value comes from the run (`--param name=value`, or the job),
//! else the environment variable named by its `env`, else its `default`.
//! Values are checked against the declared type before they are substituted,
//! and string values may not contain quotes, semicolons, backslashes or line
//! breaks, so a value cannot change the structure of a SQL statement.
use chrono::{Duration, NaiveDate, NaiveDateTime, Utc};
use platform_core::Diagnostic;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// A value given for a parameter that the document does not declare.
pub const UNDECLARED: &str = "PLAT-PARAM-001";
/// A declared parameter with no value from the run, the environment or a default.
pub const MISSING: &str = "PLAT-PARAM-002";
/// A value that is not of the declared type.
pub const INVALID: &str = "PLAT-PARAM-003";
/// A placeholder that names nothing, or that cannot be read.
pub const UNKNOWN: &str = "PLAT-PARAM-004";

const DATE: &str = "%Y-%m-%d";
const TIMESTAMP: &str = "%Y-%m-%d %H:%M:%S";

/// The type of a parameter.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParameterType {
    #[default]
    String,
    Integer,
    Date,
    Timestamp,
}

/// A parameter a document declares.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParameterSpec {
    #[serde(default, rename = "type")]
    pub kind: ParameterType,
    /// Used when neither the run nor the environment gives a value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Value>,
    /// An environment variable to read the value from. Not for secrets: the
    /// value is recorded in the plan and the evidence. Use `secret://` instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// What a run supplies: values by name, and the as-of time of the built-ins.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunParameters {
    pub values: BTreeMap<String, String>,
    /// UTC; `None` means now. A scheduled job passes its fire time, so a retry
    /// renders the same values.
    pub as_of: Option<NaiveDateTime>,
    /// The environment's overlay, applied before the placeholders (E9-6).
    pub overlay: Option<crate::overlay::Overlay>,
}

impl RunParameters {
    /// Parses `name=value` pairs.
    ///
    /// # Errors
    /// Returns a diagnostic for a pair without `=` or with an empty name.
    pub fn from_pairs<'a>(
        pairs: impl IntoIterator<Item = &'a str>,
    ) -> Result<BTreeMap<String, String>, Diagnostic> {
        let mut values = BTreeMap::new();
        for pair in pairs {
            match pair.split_once('=') {
                Some((name, value)) if !name.trim().is_empty() => {
                    values.insert(name.trim().to_owned(), value.to_owned());
                }
                _ => {
                    return Err(Diagnostic::invalid(
                        "param",
                        format!("'{pair}' is not name=value"),
                    )
                    .with_code(INVALID));
                }
            }
        }
        Ok(values)
    }

    /// Parses an as-of time: a date (midnight) or a timestamp, in UTC.
    ///
    /// # Errors
    /// Returns a diagnostic when the text is neither.
    pub fn parse_as_of(text: &str) -> Result<NaiveDateTime, Diagnostic> {
        parse_timestamp(text)
            .or_else(|| parse_date(text).map(|d| d.and_time(chrono::NaiveTime::MIN)))
            .ok_or_else(|| {
                Diagnostic::invalid(
                    "as_of",
                    format!("'{text}' is not a date (YYYY-MM-DD) or timestamp"),
                )
                .with_code(INVALID)
            })
    }
}

/// The value of a parameter or built-in, ready to substitute.
#[derive(Clone, Debug)]
enum Resolved {
    Text(String),
    Integer(i64),
    Date(NaiveDate),
    Timestamp(NaiveDateTime),
}

impl Resolved {
    fn render(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Integer(n) => n.to_string(),
            Self::Date(d) => d.format(DATE).to_string(),
            Self::Timestamp(t) => t.format(TIMESTAMP).to_string(),
        }
    }
}

/// Substitutes the placeholders in `value["spec"]`. Returns the declared
/// parameters' values and those of the built-ins the document uses, for the
/// plan and the evidence.
///
/// # Errors
/// Returns every parameter diagnostic at once.
pub fn render(
    value: &mut Value,
    run: &RunParameters,
) -> Result<BTreeMap<String, String>, Vec<Diagnostic>> {
    let declared: BTreeMap<String, ParameterSpec> = match value.pointer("/spec/parameters") {
        None | Some(Value::Null) => BTreeMap::new(),
        Some(parameters) => serde_json::from_value(parameters.clone()).map_err(|e| {
            vec![Diagnostic::invalid("spec.parameters", e.to_string()).with_code("PLAT-CONFIG-002")]
        })?,
    };
    let mut errors = Vec::new();
    for name in run.values.keys() {
        if !declared.contains_key(name) {
            errors.push(
                Diagnostic::invalid(
                    format!("param.{name}"),
                    format!("the pipeline declares no parameter '{name}'"),
                )
                .with_code(UNDECLARED)
                .with_remediation("declare it under spec.parameters, or check the spelling"),
            );
        }
    }
    let as_of = run.as_of.unwrap_or_else(|| Utc::now().naive_utc());
    let mut scope = BTreeMap::from([
        ("run.date".to_owned(), Resolved::Date(as_of.date())),
        (
            "run.timestamp".to_owned(),
            Resolved::Timestamp(as_of.with_nanosecond_zero()),
        ),
    ]);
    for (name, spec) in &declared {
        match resolve(name, spec, run) {
            Ok(resolved) => {
                scope.insert(name.clone(), resolved);
            }
            Err(error) => errors.push(error),
        }
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    let mut used = BTreeSet::new();
    if let Some(Value::Object(spec)) = value.get_mut("spec") {
        for (key, child) in spec.iter_mut() {
            if key != "parameters" {
                let mut context = Context {
                    scope: &scope,
                    used: &mut used,
                    errors: &mut errors,
                };
                substitute(child, &format!("spec.{key}"), &mut context);
            }
        }
    }
    if errors.is_empty() {
        Ok(scope
            .iter()
            .filter(|(name, _)| declared.contains_key(*name) || used.contains(*name))
            .map(|(k, v)| (k.clone(), v.render()))
            .collect())
    } else {
        Err(errors)
    }
}

trait ZeroNanos {
    fn with_nanosecond_zero(self) -> Self;
}

impl ZeroNanos for NaiveDateTime {
    fn with_nanosecond_zero(self) -> Self {
        use chrono::Timelike as _;
        self.with_nanosecond(0).unwrap_or(self)
    }
}

fn resolve(name: &str, spec: &ParameterSpec, run: &RunParameters) -> Result<Resolved, Diagnostic> {
    let path = format!("spec.parameters.{name}");
    let from_env = spec
        .env
        .as_ref()
        .and_then(|var| std::env::var(var).ok())
        .filter(|v| !v.is_empty());
    let text = run
        .values
        .get(name)
        .cloned()
        .or(from_env)
        .or_else(|| {
            spec.default.as_ref().map(|d| match d {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
        })
        .ok_or_else(|| {
            Diagnostic::invalid(&path, format!("parameter '{name}' has no value"))
                .with_code(MISSING)
                .with_remediation(format!(
                    "pass --param {name}=<value>{}, or give it a default",
                    spec.env
                        .as_ref()
                        .map(|v| format!(", set {v}"))
                        .unwrap_or_default()
                ))
        })?;
    let invalid = |expected: &str| {
        Diagnostic::invalid(&path, format!("'{text}' is not {expected}")).with_code(INVALID)
    };
    match spec.kind {
        ParameterType::String => {
            if text
                .chars()
                .any(|c| matches!(c, '\'' | '"' | ';' | '\\' | '\n' | '\r' | '`'))
            {
                Err(invalid(
                    "a plain string: quotes, semicolons, backslashes and line breaks are not allowed",
                ))
            } else {
                Ok(Resolved::Text(text))
            }
        }
        ParameterType::Integer => text
            .trim()
            .parse()
            .map(Resolved::Integer)
            .map_err(|_| invalid("an integer")),
        ParameterType::Date => parse_date(&text)
            .map(Resolved::Date)
            .ok_or_else(|| invalid("a date (YYYY-MM-DD)")),
        ParameterType::Timestamp => parse_timestamp(&text)
            .map(Resolved::Timestamp)
            .ok_or_else(|| invalid("a timestamp (YYYY-MM-DD HH:MM:SS)")),
    }
}

fn parse_date(text: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(text.trim(), DATE).ok()
}

fn parse_timestamp(text: &str) -> Option<NaiveDateTime> {
    let text = text.trim().trim_end_matches('Z');
    [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
    ]
    .iter()
    .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())
}

struct Context<'a> {
    scope: &'a BTreeMap<String, Resolved>,
    used: &'a mut BTreeSet<String>,
    errors: &'a mut Vec<Diagnostic>,
}

fn substitute(value: &mut Value, path: &str, context: &mut Context<'_>) {
    match value {
        Value::String(text) if text.contains("${") => {
            // A whole-value integer placeholder becomes a number.
            if let Some(Ok(Resolved::Integer(n))) =
                whole(text).map(|e| evaluate(e, context.scope, context.used))
            {
                *value = Value::from(n);
                return;
            }
            match expand(text, context.scope, context.used) {
                Ok(expanded) => *text = expanded,
                Err(message) => context.errors.push(
                    Diagnostic::invalid(path, message)
                        .with_code(UNKNOWN)
                        .with_remediation(
                            "use ${name} for a declared parameter, ${run.date} or ${run.timestamp}, with an optional offset such as - 1d; write $${ for a literal ${",
                        ),
                ),
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                substitute(item, &format!("{path}[{index}]"), context);
            }
        }
        Value::Object(map) => {
            for (key, child) in map.iter_mut() {
                substitute(child, &format!("{path}.{key}"), context);
            }
        }
        _ => {}
    }
}

/// The expression when the whole text is one placeholder.
fn whole(text: &str) -> Option<&str> {
    let inner = text.strip_prefix("${")?.strip_suffix('}')?;
    (!inner.contains('}') && !inner.contains("${")).then_some(inner)
}

fn expand(
    text: &str,
    scope: &BTreeMap<String, Resolved>,
    used: &mut BTreeSet<String>,
) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('$') {
        out.push_str(&rest[..at]);
        let tail = &rest[at..];
        if let Some(after) = tail.strip_prefix("$${") {
            out.push_str("${");
            rest = after;
        } else if let Some(after) = tail.strip_prefix("${") {
            let end = after
                .find('}')
                .ok_or_else(|| format!("unclosed placeholder in '{text}'"))?;
            out.push_str(&evaluate(&after[..end], scope, used)?.render());
            rest = &after[end + 1..];
        } else {
            out.push('$');
            rest = &tail[1..];
        }
    }
    out.push_str(rest);
    Ok(out)
}

/// `name`, or `name + 3d` / `name - 6h`.
fn evaluate(
    expression: &str,
    scope: &BTreeMap<String, Resolved>,
    used: &mut BTreeSet<String>,
) -> Result<Resolved, String> {
    let expression = expression.trim();
    let (name, offset) = match expression.find(['+', '-']) {
        Some(at) => (expression[..at].trim(), Some(expression[at..].trim())),
        None => (expression, None),
    };
    let value = scope
        .get(name)
        .ok_or_else(|| format!("'${{{expression}}}' names no parameter '{name}'"))?;
    used.insert(name.to_owned());
    let Some(offset) = offset else {
        return Ok(value.clone());
    };
    let bad = || format!("'{offset}' in '${{{expression}}}' is not an offset such as + 1d or - 6h");
    let (sign, amount) = offset.split_at(1);
    let amount = amount.trim();
    let unit = amount.chars().last().ok_or_else(bad)?;
    let count: i64 = amount[..amount.len() - unit.len_utf8()]
        .trim()
        .parse()
        .map_err(|_| bad())?;
    let count = if sign == "-" { -count } else { count };
    let duration = match unit {
        'd' => Duration::days(count),
        'h' => Duration::hours(count),
        'm' => Duration::minutes(count),
        _ => return Err(bad()),
    };
    match value {
        Resolved::Date(d) if unit == 'd' => Ok(Resolved::Date(*d + duration)),
        Resolved::Date(_) => Err(format!(
            "'${{{expression}}}': a date moves in days; use a timestamp for hours or minutes"
        )),
        Resolved::Timestamp(t) => Ok(Resolved::Timestamp(*t + duration)),
        _ => Err(format!(
            "'${{{expression}}}': only dates and timestamps take an offset"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(values: &[(&str, &str)]) -> RunParameters {
        RunParameters {
            values: values
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            as_of: Some(RunParameters::parse_as_of("2026-12-11 05:43:21").unwrap()),
            overlay: None,
        }
    }

    fn doc(spec: Value) -> Value {
        json!({ "apiVersion": "platform/v2", "spec": spec })
    }

    #[test]
    fn substitutes_values_built_ins_and_offsets() {
        let mut value = doc(json!({
            "parameters": {
                "from": { "type": "date" },
                "region": { "default": "north" },
                "limit": { "type": "integer", "default": 500 },
            },
            "source": { "config": {
                "query": "SELECT * FROM t WHERE day >= '${from}' AND day < '${run.date - 1d}' AND region = '${region}'",
                "batch_size": "${limit}",
                "tag": "${run.timestamp + 2h} costs $5, literal $${x}",
            }},
        }));
        let values = render(&mut value, &run(&[("from", "2026-11-01")])).unwrap();
        let config = &value["spec"]["source"]["config"];
        assert_eq!(
            config["query"],
            "SELECT * FROM t WHERE day >= '2026-11-01' AND day < '2026-12-10' AND region = 'north'"
        );
        assert_eq!(config["batch_size"], 500);
        assert_eq!(config["tag"], "2026-12-11 07:43:21 costs $5, literal ${x}");
        assert_eq!(values["run.date"], "2026-12-11");
        assert_eq!(values["from"], "2026-11-01");
        assert!(values.contains_key("run.timestamp"));
        // The declarations themselves are left as written.
        assert_eq!(value["spec"]["parameters"]["limit"]["default"], 500);
    }

    #[test]
    fn reports_every_problem_at_once() {
        let mut value = doc(json!({
            "parameters": {
                "from": { "type": "date" },
                "n": { "type": "integer" },
                "who": {},
            },
            "source": { "config": { "a": "${from}" } },
        }));
        let errors = render(
            &mut value,
            &run(&[
                ("from", "yesterday"),
                ("who", "x'; DROP TABLE t; --"),
                ("typo", "1"),
            ]),
        )
        .unwrap_err();
        let codes: Vec<&str> = errors.iter().map(|d| d.code.as_str()).collect();
        assert_eq!(codes, [UNDECLARED, INVALID, MISSING, INVALID], "{errors:?}");
    }

    #[test]
    fn unknown_or_malformed_placeholders_are_errors() {
        for (text, message) in [
            ("${nope}", "names no parameter"),
            ("${run.date + 3h}", "moves in days"),
            ("${run.date + 3w}", "is not an offset"),
            ("${run.date", "unclosed"),
        ] {
            let mut value = doc(json!({ "source": { "config": { "a": text } } }));
            let errors = render(&mut value, &run(&[])).unwrap_err();
            assert_eq!(errors[0].code, UNKNOWN);
            assert!(errors[0].message.contains(message), "{text}: {errors:?}");
            assert_eq!(errors[0].path.as_deref(), Some("spec.source.config.a"));
        }
    }

    #[test]
    fn documents_without_placeholders_are_unchanged() {
        let original = doc(json!({ "source": { "config": { "price": "$5", "n": 3 } } }));
        let mut value = original.clone();
        let values = render(&mut value, &RunParameters::default()).unwrap();
        assert_eq!(value, original);
        assert_eq!(values, BTreeMap::new(), "unused built-ins are not recorded");
    }
}
