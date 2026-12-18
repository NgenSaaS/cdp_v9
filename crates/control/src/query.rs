//! The customer query model (E23-1): nested AND/OR filters, written as JSON,
//! compiled to one parameterised SQL condition over the profile table.
//!
//! ```json
//! {"and": [{"field": "country", "op": "eq", "value": "IN"},
//!          {"or": [{"field": "lifetime_value", "op": "gte", "value": 500},
//!                  {"field": "loyalty_tier", "op": "in", "value": ["gold", "platinum"]}]}]}
//! ```
//!
//! Safety rests on two rules. Field names come only from the customer model
//! ([`ATTRIBUTES`]) and are written into the SQL from that static list; every
//! value travels as a bound parameter and never appears in the SQL text.
//! Personal-data fields can be tested only for presence unless the caller may
//! reveal personal data, so a filter cannot be used to guess masked values.

use crate::customers::{COLUMNS, Class, Kind, MAX_PAGE, Profile, profile_row, valid_workspace};
use crate::{Control, db_error};
use chrono::NaiveDate;
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// How deep filters nest.
pub const MAX_DEPTH: usize = 6;
/// How many conditions one filter holds.
pub const MAX_NODES: usize = 100;
/// How many values an `in` list holds.
pub const MAX_LIST: usize = 500;
/// The longest text value.
const MAX_TEXT: usize = 256;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("filter", message).with_code("PLAT-QRY-001")
}

/// A bound value. The SQL casts each placeholder to the matching type.
#[derive(Clone, Debug, PartialEq)]
pub enum Param {
    Text(String),
    Number(f64),
    Bool(bool),
    Date(NaiveDate),
    Texts(Vec<String>),
    Numbers(Vec<f64>),
    Dates(Vec<NaiveDate>),
}

/// A compiled filter: a condition and the values it binds, `$1` first.
#[derive(Debug, PartialEq)]
pub struct Compiled {
    pub sql: String,
    pub params: Vec<Param>,
}

struct Ctx {
    reveal: bool,
    nodes: usize,
    params: Vec<Param>,
    first: usize,
}

impl Ctx {
    /// Binds a value and returns its placeholder with a type cast.
    fn bind(&mut self, p: Param, cast: &str) -> String {
        self.params.push(p);
        format!("${}::{cast}", self.first + self.params.len() - 1)
    }
}

fn field(name: &str) -> Result<(Kind, Class), Diagnostic> {
    crate::customers::field_of(name)
        .ok_or_else(|| invalid(format!("field '{name}' is not in the customer model")))
}

/// The SQL expression for a field, typed by its kind. The name is one of the
/// model's own and is checked by [`field`] before it gets here.
fn column(name: &str, kind: Kind) -> String {
    if crate::customers::is_indexed(name) {
        return format!("{INDEXED_PREFIX}{name}");
    }
    match kind {
        Kind::Number => format!("(attributes->>'{name}')::float8"),
        Kind::Bool => format!("(attributes->>'{name}')::boolean"),
        Kind::Date => format!("(attributes->>'{name}')::date"),
        Kind::Text | Kind::Email | Kind::Country => format!("(attributes->>'{name}')"),
    }
}

fn cast(kind: Kind) -> &'static str {
    match kind {
        Kind::Number => "float8",
        Kind::Bool => "boolean",
        Kind::Date => "date",
        Kind::Text | Kind::Email | Kind::Country => "text",
    }
}

fn one(kind: Kind, name: &str, v: &Value) -> Result<Param, Diagnostic> {
    let bad = |what: &str| invalid(format!("{name}: expected {what}"));
    match kind {
        Kind::Number => v
            .as_f64()
            .filter(|n| n.is_finite())
            .map(Param::Number)
            .ok_or_else(|| bad("a number")),
        Kind::Bool => v
            .as_bool()
            .map(Param::Bool)
            .ok_or_else(|| bad("true or false")),
        Kind::Date => v
            .as_str()
            .and_then(|t| NaiveDate::parse_from_str(t, "%Y-%m-%d").ok())
            .map(Param::Date)
            .ok_or_else(|| bad("a date as YYYY-MM-DD")),
        Kind::Country => v
            .as_str()
            .filter(|t| t.len() == 2 && t.bytes().all(|b| b.is_ascii_uppercase()))
            .map(|t| Param::Text(t.to_owned()))
            .ok_or_else(|| bad("two upper-case letters")),
        Kind::Email => v
            .as_str()
            .filter(|t| !t.is_empty() && t.len() <= MAX_TEXT)
            .map(|t| Param::Text(t.to_lowercase()))
            .ok_or_else(|| bad("text up to 256 characters")),
        Kind::Text => v
            .as_str()
            .filter(|t| !t.is_empty() && t.chars().count() <= MAX_TEXT)
            .map(|t| Param::Text(t.to_owned()))
            .ok_or_else(|| bad("text up to 256 characters")),
    }
}

fn list(kind: Kind, name: &str, v: &Value) -> Result<Param, Diagnostic> {
    let items = v
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= MAX_LIST)
        .ok_or_else(|| invalid(format!("{name}: expected a list of 1 to {MAX_LIST} values")))?;
    let params = items
        .iter()
        .map(|i| one(kind, name, i))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(match kind {
        Kind::Number => Param::Numbers(
            params
                .into_iter()
                .filter_map(|p| {
                    if let Param::Number(n) = p {
                        Some(n)
                    } else {
                        None
                    }
                })
                .collect(),
        ),
        Kind::Date => Param::Dates(
            params
                .into_iter()
                .filter_map(|p| {
                    if let Param::Date(d) = p {
                        Some(d)
                    } else {
                        None
                    }
                })
                .collect(),
        ),
        Kind::Bool => {
            return Err(invalid(format!(
                "{name}: 'in' does not apply to true/false; use eq"
            )));
        }
        _ => Param::Texts(
            params
                .into_iter()
                .filter_map(|p| {
                    if let Param::Text(t) = p {
                        Some(t)
                    } else {
                        None
                    }
                })
                .collect(),
        ),
    })
}

/// Escapes `%`, `_` and `\` so a value is matched literally by `ILIKE`.
fn like_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if matches!(c, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// `{"consent": {"purpose": "marketing_email", "status": "granted"}}`: the
/// customer's explicit consent state. `granted` needs a recorded grant, so a
/// withdrawal, or never having been asked, keeps a customer out.
fn consent_leaf(spec: &Value, ctx: &mut Ctx) -> Result<String, Diagnostic> {
    let purpose = spec
        .get("purpose")
        .and_then(Value::as_str)
        .filter(|p| crate::consent::valid_purpose(p))
        .ok_or_else(|| invalid("consent: needs a purpose (lower-case letters, digits, '_')"))?;
    let status = spec
        .get("status")
        .and_then(Value::as_str)
        .filter(|s| ["granted", "withdrawn"].contains(s))
        .ok_or_else(|| invalid("consent: status is granted or withdrawn"))?;
    let p = ctx.bind(Param::Text(purpose.to_owned()), "text");
    let st = ctx.bind(Param::Text(status.to_owned()), "text");
    Ok(format!(
        "EXISTS (SELECT 1 FROM {{s}}.consent_records c WHERE c.workspace = customer_profiles.workspace AND c.profile_id = customer_profiles.profile_id AND c.purpose = {p} AND c.status = {st})"
    ))
}

/// `{"event": {"type": "order", "within_days": 30, "count": {"op": "gte", "value": 2}}}`:
/// how many times the customer did something in the last N days. With no
/// `count` it means at least once; "did not" is `{"op": "eq", "value": 0}`.
fn event_leaf(spec: &Value, ctx: &mut Ctx) -> Result<String, Diagnostic> {
    let obj = spec
        .as_object()
        .ok_or_else(|| invalid("event: expected an object"))?;
    if let Some(k) = obj
        .keys()
        .find(|k| !["type", "within_days", "count"].contains(&k.as_str()))
    {
        return Err(invalid(format!("event: unknown key '{k}'")));
    }
    let kind = obj
        .get("type")
        .and_then(Value::as_str)
        .filter(|k| crate::events::valid_kind(k))
        .ok_or_else(|| invalid("event: type is 1-64 characters from a-z, 0-9, '_', '.', '-'"))?;
    let days = obj
        .get("within_days")
        .and_then(Value::as_i64)
        .filter(|d| (1..=365).contains(d))
        .ok_or_else(|| invalid("event: within_days is a whole number from 1 to 365"))?;
    let (op, wanted) = match obj.get("count") {
        None => (">=", 1_i64),
        Some(c) => {
            let operator = match c.get("op").and_then(Value::as_str) {
                Some("eq") => "=",
                Some("ne") => "<>",
                Some("gt") => ">",
                Some("gte") => ">=",
                Some("lt") => "<",
                Some("lte") => "<=",
                _ => return Err(invalid("event: count.op is eq, ne, gt, gte, lt or lte")),
            };
            let value = c
                .get("value")
                .and_then(Value::as_i64)
                .filter(|v| (0..=1_000_000).contains(v))
                .ok_or_else(|| invalid("event: count.value is a whole number from 0 to 1000000"))?;
            (operator, value)
        }
    };
    let k = ctx.bind(Param::Text(kind.to_owned()), "text");
    #[allow(clippy::cast_precision_loss)] // 1 to 365 is exact
    let d = ctx.bind(Param::Number(days as f64), "float8");
    #[allow(clippy::cast_precision_loss)] // 0 to 1,000,000 is exact
    let n = ctx.bind(Param::Number(wanted as f64), "float8");
    Ok(format!(
        "((SELECT count(*) FROM {{s}}.customer_events e WHERE e.workspace = customer_profiles.workspace AND e.profile_id = customer_profiles.profile_id AND e.kind = {k} AND e.ts >= now() - ({d} * interval '1 day')) {op} {n})"
    ))
}

fn leaf(obj: &serde_json::Map<String, Value>, ctx: &mut Ctx) -> Result<String, Diagnostic> {
    if let Some(spec) = obj.get("event") {
        return if obj.len() == 1 {
            event_leaf(spec, ctx)
        } else {
            Err(invalid("a behaviour condition has only an 'event' key"))
        };
    }
    if let Some(spec) = obj.get("id_starts_with") {
        // The start of a profile id (the jump palette): an id is not personal data.
        let prefix = spec
            .as_str()
            .filter(|t| !t.is_empty() && t.len() <= 128 && obj.len() == 1)
            .ok_or_else(|| invalid("id_starts_with takes a non-empty text and nothing else"))?;
        let p = ctx.bind(Param::Text(format!("{}%", like_escape(prefix))), "text");
        return Ok(format!("profile_id LIKE {p} ESCAPE '\\'"));
    }
    if let Some(spec) = obj.get("consent") {
        return if obj.len() == 1 {
            consent_leaf(spec, ctx)
        } else {
            Err(invalid("a consent condition has only a 'consent' key"))
        };
    }
    let name = obj
        .get("field")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("a condition needs a 'field'"))?;
    let op = obj
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("{name}: a condition needs an 'op'")))?;
    let (kind, class) = field(name)?;
    let col = column(name, kind);
    let presence = format!("attributes ? '{name}'");
    if op == "is_null" {
        return match obj.get("value").and_then(Value::as_bool) {
            Some(true) => Ok(format!("NOT ({presence})")),
            Some(false) => Ok(presence),
            None => Err(invalid(format!("{name}: is_null takes true or false"))),
        };
    }
    if class == Class::Pii && !ctx.reveal {
        return Err(invalid(format!(
            "{name} is personal data: it can only be tested with is_null unless you may reveal personal data"
        )));
    }
    let value = obj
        .get("value")
        .ok_or_else(|| invalid(format!("{name}: '{op}' needs a 'value'")))?;
    let text_kind = matches!(kind, Kind::Text | Kind::Email);
    match op {
        "eq" | "ne" | "gt" | "gte" | "lt" | "lte" => {
            let ordered = matches!(op, "gt" | "gte" | "lt" | "lte");
            if ordered && !matches!(kind, Kind::Number | Kind::Date) {
                return Err(invalid(format!(
                    "{name}: '{op}' applies to numbers and dates"
                )));
            }
            let p = ctx.bind(one(kind, name, value)?, cast(kind));
            Ok(match op {
                "eq" => format!("{col} = {p}"),
                "ne" => format!("{col} IS DISTINCT FROM {p}"),
                "gt" => format!("{col} > {p}"),
                "gte" => format!("{col} >= {p}"),
                "lt" => format!("{col} < {p}"),
                _ => format!("{col} <= {p}"),
            })
        }
        "in" => {
            let p = ctx.bind(list(kind, name, value)?, &format!("{}[]", cast(kind)));
            Ok(format!("{col} = ANY({p})"))
        }
        "contains" | "starts_with" => {
            if !text_kind && kind != Kind::Country {
                return Err(invalid(format!("{name}: '{op}' applies to text")));
            }
            let Param::Text(t) = one(Kind::Text, name, value)? else {
                unreachable!("text")
            };
            if op == "starts_with" && crate::customers::is_prefix_indexed(name) {
                return Ok(prefix_range(name, &t, ctx));
            }
            let escaped = like_escape(&t);
            let pattern = if op == "contains" {
                format!("%{escaped}%")
            } else {
                format!("{escaped}%")
            };
            let p = ctx.bind(Param::Text(pattern), "text");
            Ok(format!("{col} ILIKE {p} ESCAPE '\\'"))
        }
        other => Err(invalid(format!("{name}: unknown operator '{other}'"))),
    }
}

/// `starts_with` on an attribute with a lower-cased column: a range on that column, which
/// compares with leakproof operators and so can use its index under row-level security.
fn prefix_range(name: &str, prefix: &str, ctx: &mut Ctx) -> String {
    let col = format!("{PREFIX_COLUMN}{name}");
    let low = prefix.to_lowercase();
    if low.is_empty() {
        return format!("{col} IS NOT NULL");
    }
    let from = ctx.bind(Param::Text(low.clone()), "text");
    // The first string past every string that starts with the prefix: bump its last character.
    let mut chars: Vec<char> = low.chars().collect();
    while let Some(last) = chars.pop() {
        if let Some(next) = char::from_u32(last as u32 + 1) {
            chars.push(next);
            let to = ctx.bind(Param::Text(chars.into_iter().collect()), "text");
            return format!("({col} >= {from} AND {col} < {to})");
        }
    }
    format!("{col} >= {from}")
}

fn node(v: &Value, depth: usize, ctx: &mut Ctx) -> Result<String, Diagnostic> {
    if depth > MAX_DEPTH {
        return Err(invalid(format!("filters nest at most {MAX_DEPTH} levels")));
    }
    ctx.nodes += 1;
    if ctx.nodes > MAX_NODES {
        return Err(invalid(format!(
            "a filter holds at most {MAX_NODES} conditions"
        )));
    }
    let obj = v
        .as_object()
        .ok_or_else(|| invalid("a filter is an object"))?;
    let groups: Vec<&str> = ["and", "or", "not"]
        .into_iter()
        .filter(|k| obj.contains_key(*k))
        .collect();
    match groups.as_slice() {
        [] => leaf(obj, ctx),
        [g @ ("and" | "or")] if obj.len() == 1 => {
            let items = obj[*g]
                .as_array()
                .filter(|a| !a.is_empty())
                .ok_or_else(|| invalid(format!("'{g}' takes a non-empty list")))?;
            let parts = items
                .iter()
                .map(|i| node(i, depth + 1, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(format!(
                "({})",
                parts.join(if *g == "and" { " AND " } else { " OR " })
            ))
        }
        ["not"] if obj.len() == 1 => Ok(format!(
            "NOT COALESCE({}, false)",
            node(&obj["not"], depth + 1, ctx)?
        )),
        _ => Err(invalid("a group has exactly one of 'and', 'or' or 'not'")),
    }
}

/// Compiles a filter. `reveal` says whether the caller may reveal personal
/// data; `first` is the number of the first placeholder (so the condition can
/// follow other parameters).
///
/// # Errors
/// `PLAT-QRY-001` for an unknown field or operator, a value of the wrong type,
/// a filter that is too deep or large, or a personal-data test the caller may
/// not make.
pub fn compile(filter: &Value, reveal: bool, first: usize) -> Result<Compiled, Diagnostic> {
    let mut ctx = Ctx {
        reveal,
        nodes: 0,
        params: Vec::new(),
        first,
    };
    let sql = node(filter, 1, &mut ctx)?;
    Ok(Compiled {
        sql,
        params: ctx.params,
    })
}

impl Param {
    /// The value for display, with its type.
    #[must_use]
    pub fn describe(&self) -> Value {
        let (kind, value) = match self {
            Self::Text(v) => ("text", Value::from(v.as_str())),
            Self::Number(v) => ("number", Value::from(*v)),
            Self::Bool(v) => ("bool", Value::from(*v)),
            Self::Date(v) => ("date", Value::from(v.to_string())),
            Self::Texts(v) => ("text[]", Value::from(v.clone())),
            Self::Numbers(v) => ("number[]", Value::from(v.clone())),
            Self::Dates(v) => (
                "date[]",
                Value::from(v.iter().map(ToString::to_string).collect::<Vec<_>>()),
            ),
        };
        serde_json::json!({ "type": kind, "value": value })
    }

    pub(crate) fn as_sql(&self) -> &(dyn postgres::types::ToSql + Sync) {
        match self {
            Self::Text(v) => v,
            Self::Number(v) => v,
            Self::Bool(v) => v,
            Self::Date(v) => v,
            Self::Texts(v) => v,
            Self::Numbers(v) => v,
            Self::Dates(v) => v,
        }
    }
}

impl Control {
    /// [`explain`] for a workspace, so its custom attributes are known.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad filter or workspace.
    pub fn explain_in(
        &mut self,
        workspace: &str,
        filter: &Value,
    ) -> Result<(String, Vec<Value>), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        explain(filter)
    }

    /// How many profiles in a workspace match a filter.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad filter or workspace; a database diagnostic.
    pub fn count_customers(
        &mut self,
        workspace: &str,
        filter: &Value,
        reveal: bool,
    ) -> Result<i64, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let compiled = compile(filter, reveal, 2)?;
        let s = self.s().to_owned();
        let mut args: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&workspace];
        args.extend(compiled.params.iter().map(Param::as_sql));
        let sql = explain_text(&compiled.sql).replace("{s}", &s);
        self.client
            .query_one(&sql, &args)
            .map(|r| r.get(0))
            .map_err(|e| db_error("count customers", &e))
    }
}

/// The query a filter runs as (E25-6): the text `count_customers` executes,
/// with the table unqualified, and the values bound to `$2`, `$3`, ... in
/// order (`$1` is the workspace). Nothing is written into the text but
/// placeholders.
///
/// # Errors
/// `PLAT-QRY-001` for a bad filter.
pub fn explain(filter: &Value) -> Result<(String, Vec<Value>), Diagnostic> {
    // Custom attributes of the workspace the thread is scoped to are known here;
    // callers on a fresh thread use `Control::explain_in` instead.
    let compiled = if filter.is_null() {
        None
    } else {
        Some(compile(filter, false, 2)?)
    };
    let condition = compiled
        .as_ref()
        .map_or_else(|| "TRUE".to_owned(), |c| c.sql.clone());
    Ok((
        explain_text(&condition),
        compiled
            .iter()
            .flat_map(|c| c.params.iter().map(Param::describe))
            .collect(),
    ))
}

fn explain_text(condition: &str) -> String {
    format!("SELECT count(*) FROM {{s}}.customer_profiles WHERE workspace = $1 AND {condition}")
}

/// The most profiles an estimate reads.
const MAX_SAMPLE: i64 = 100_000;
/// The sample size used when none is asked for.
const DEFAULT_SAMPLE: i64 = 20_000;

/// An audience-size estimate (E25-3).
#[derive(Debug)]
pub struct Estimate {
    /// Profiles in the workspace.
    pub total: i64,
    /// Matches in the sample.
    pub matched: i64,
    /// Profiles read.
    pub sampled: i64,
    /// The estimated number of matching profiles.
    pub estimate: i64,
    /// The 95% interval around it.
    pub low: i64,
    pub high: i64,
    /// True when every profile was read, so the answer is the count.
    pub exact: bool,
}

/// The 95% Wilson interval for `matched` of `sampled`, as proportions.
#[must_use]
#[allow(clippy::cast_precision_loss)] // sample sizes are far below 2^52
pub fn wilson(matched: i64, sampled: i64) -> (f64, f64) {
    if sampled <= 0 {
        return (0.0, 1.0);
    }
    let z = 1.959_964_f64;
    let n = sampled as f64;
    let p = matched as f64 / n;
    let denom = 1.0 + z * z / n;
    let centre = (p + z * z / (2.0 * n)) / denom;
    let half = z * (p * (1.0 - p) / n + z * z / (4.0 * n * n)).sqrt() / denom;
    ((centre - half).max(0.0), (centre + half).min(1.0))
}

/// The most a precision-seeking estimate reads (E25-3).
const MAX_PRECISE_SAMPLE: i64 = 1_000_000;

/// How far an estimate's 95% interval reaches either side of it, relative to the estimate.
#[must_use]
#[allow(clippy::cast_precision_loss)] // counts are far below 2^52
pub fn relative_half_width(e: &Estimate) -> Option<f64> {
    (e.estimate > 0).then(|| (e.high - e.low) as f64 / 2.0 / e.estimate as f64)
}

impl Control {
    /// Estimates a count to within `precision` (for example 0.05 for 5%) at 95% confidence by
    /// reading bigger samples (4 times larger each round, from `start`) until the interval is
    /// narrow enough, the workspace is counted exactly, or `MAX_PRECISE_SAMPLE` rows have been
    /// read. The second value is false when the cap was reached first (a rare audience),
    /// so the caller can say the target was not met.
    ///
    /// # Errors
    /// As [`Control::estimate_customers`]; `PLAT-QRY-001` for a precision outside 0.5% to 50%.
    pub fn estimate_customers_to(
        &mut self,
        workspace: &str,
        filter: &Value,
        start: Option<i64>,
        seed: Option<i32>,
        precision: f64,
    ) -> Result<(Estimate, bool), Diagnostic> {
        if !(0.005..=0.5).contains(&precision) {
            return Err(invalid("precision: 0.005 to 0.5 (0.05 is 5%)"));
        }
        let mut wanted = start.unwrap_or(DEFAULT_SAMPLE);
        loop {
            let e = self.estimate_customers_sized(workspace, filter, wanted, seed)?;
            let met = e.exact || relative_half_width(&e).is_some_and(|w| w <= precision);
            if met {
                return Ok((e, true));
            }
            if wanted >= MAX_PRECISE_SAMPLE {
                return Ok((e, false));
            }
            wanted = (wanted * 4).min(MAX_PRECISE_SAMPLE);
        }
    }

    /// Estimates how many profiles match a filter by reading a random sample,
    /// with a 95% interval. A workspace no bigger than the sample is counted
    /// exactly. `seed` makes the sample repeatable (for tests).
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad filter, workspace or sample size; a database
    /// diagnostic.
    #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)] // bounded counts
    pub fn estimate_customers(
        &mut self,
        workspace: &str,
        filter: &Value,
        sample_size: Option<i64>,
        seed: Option<i32>,
    ) -> Result<Estimate, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid("workspace: lower-case letters, digits, '-' or '_'"));
        }
        let wanted = sample_size.unwrap_or(DEFAULT_SAMPLE);
        if !(100..=MAX_SAMPLE).contains(&wanted) {
            return Err(invalid(format!("sample_size: 100 to {MAX_SAMPLE}")));
        }
        self.estimate_customers_sized(workspace, filter, wanted, seed)
    }

    #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)] // bounded counts
    fn estimate_customers_sized(
        &mut self,
        workspace: &str,
        filter: &Value,
        wanted: i64,
        seed: Option<i32>,
    ) -> Result<Estimate, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let compiled = if filter.is_null() {
            None
        } else {
            Some(compile(filter, false, 2)?)
        };
        let s = self.s().to_owned();
        let total: i64 = self
            .client
            .query_one(
                &format!("SELECT count(*) FROM {s}.customer_profiles WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(|e| db_error("estimate", &e))?
            .get(0);
        let exact = total <= wanted;
        let condition = compiled
            .as_ref()
            .map_or_else(|| "TRUE".to_owned(), |c| c.sql.replace("{s}", &s));
        let sample = if exact {
            String::new()
        } else {
            let percent = (wanted as f64 / total as f64 * 100.0).clamp(0.0001, 100.0);
            let repeat = seed.map_or_else(String::new, |v| format!(" REPEATABLE ({v})"));
            format!(" TABLESAMPLE BERNOULLI ({percent:.6}){repeat}")
        };
        let mut args: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&workspace];
        if let Some(c) = &compiled {
            args.extend(c.params.iter().map(Param::as_sql));
        }
        let row = self
            .client
            .query_one(
                &format!(
                    "SELECT count(*), count(*) FILTER (WHERE {condition}) FROM {s}.customer_profiles{sample} WHERE workspace = $1"
                ),
                &args,
            )
            .map_err(|e| db_error("estimate", &e))?;
        let (sampled, matched): (i64, i64) = (row.get(0), row.get(1));
        if exact {
            return Ok(Estimate {
                total,
                matched,
                sampled,
                estimate: matched,
                low: matched,
                high: matched,
                exact: true,
            });
        }
        let (lo, hi) = wilson(matched, sampled);
        let scale = total as f64;
        let p = if sampled > 0 {
            matched as f64 / sampled as f64
        } else {
            0.0
        };
        Ok(Estimate {
            total,
            matched,
            sampled,
            estimate: (p * scale).round() as i64,
            low: (lo * scale).floor() as i64,
            high: (hi * scale).ceil() as i64,
            exact: false,
        })
    }
}

/// How a search counts its matches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Count {
    /// No total.
    None,
    /// The exact number: reads every match, so it is slow on a big table.
    Exact,
    /// The exact number while it is small, else the planner's estimate (E23-2).
    Estimate,
}

/// Up to this many matches an estimated count is still exact (it counts at most one more).
pub const EXACT_UP_TO: i64 = 10_000;

/// A page of search results.
#[derive(Debug)]
pub struct SearchPage {
    pub profiles: Vec<Profile>,
    /// Pass as `cursor` for the next page; `None` at the end.
    pub next: Option<String>,
    /// The number of matches, when asked for: exact unless `total_exact` is false.
    pub total: Option<i64>,
    /// False when `total` is the planner's estimate (only for [`Count::Estimate`], and only
    /// when more than [`EXACT_UP_TO`] profiles match).
    pub total_exact: bool,
    /// Attributes this search filters or sorts on that have no index, when the
    /// table is big enough for that to be slow ([`SLOW_ABOVE`] profiles).
    pub unindexed: Vec<String>,
}

/// Profiles in the table (all workspaces, from the planner's estimate) above
/// which a filter or sort on an unindexed attribute is worth a warning.
pub const SLOW_ABOVE: i64 = 100_000;

/// Rows an estimated count reads to size a big match set (E23-2).
const ESTIMATE_SAMPLE_ROWS: f64 = 20_000.0;

impl Control {
    /// The matches of `condition` in a workspace, estimated from a random sample of table pages:
    /// the share of sampled rows that match, times the workspace's size (the planner's figure
    /// for the workspace alone, which it does know). `None` when anything about it fails, and
    /// the caller falls back to the planner's estimate of the whole query.
    #[allow(clippy::cast_precision_loss)] // counts far below 2^52
    fn sampled_total(
        &mut self,
        s: &str,
        workspace: &str,
        condition: &str,
        count_args: &[&(dyn postgres::types::ToSql + Sync)],
    ) -> Option<f64> {
        let plan = self
            .client
            .query_one(
                &format!(
                    "EXPLAIN (FORMAT JSON) SELECT 1 FROM {s}.customer_profiles WHERE workspace = $1"
                ),
                &[&workspace],
            )
            .ok()?;
        let doc: Value = plan.get(0);
        let size = doc[0]["Plan"]["Plan Rows"].as_f64().filter(|n| *n >= 1.0)?;
        let percent = (ESTIMATE_SAMPLE_ROWS / size * 100.0).clamp(0.01, 100.0);
        let sql = format!(
            "SELECT count(*), count(*) FILTER (WHERE {condition}) FROM {s}.customer_profiles TABLESAMPLE SYSTEM ({percent:.4}) WHERE workspace = $1"
        );
        let row = self.client.query_one(&sql, count_args).ok()?;
        let (seen, matched): (i64, i64) = (row.get(0), row.get(1));
        (seen > 0).then(|| matched as f64 / seen as f64 * size)
    }
}

/// The attributes a filter names, in the order they appear, once each.
/// The attribute names a filter tests, for the audit log (never the values).
#[must_use]
pub fn filter_attribute_names(filter: &Value) -> Vec<String> {
    let mut names = Vec::new();
    filter_fields(filter, &mut names);
    names
}

fn filter_fields(filter: &Value, out: &mut Vec<String>) {
    match filter {
        Value::Object(map) => {
            if let Some(f) = map.get("field").and_then(Value::as_str)
                && !out.iter().any(|x| x == f)
            {
                out.push(f.to_owned());
            }
            for v in map.values() {
                filter_fields(v, out);
            }
        }
        Value::Array(items) => items.iter().for_each(|v| filter_fields(v, out)),
        _ => {}
    }
}

/// How a search is ordered. Ties always break on the profile id, so the
/// order is total and a page boundary never skips or repeats a profile.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sort {
    pub field: String,
    pub descending: bool,
}

impl Sort {
    /// The default order: by profile id.
    #[must_use]
    pub fn by_id() -> Self {
        Self {
            field: "profile_id".to_owned(),
            descending: false,
        }
    }

    /// Reads `{"field": .., "direction": "asc"|"desc"}`; `None` or null is the default.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad direction or a field that cannot be sorted on.
    pub fn parse(value: Option<&Value>) -> Result<Self, Diagnostic> {
        let Some(v) = value.filter(|v| !v.is_null()) else {
            return Ok(Self::by_id());
        };
        let descending = match v.get("direction").and_then(Value::as_str) {
            None | Some("asc") => false,
            Some("desc") => true,
            Some(_) => return Err(invalid("sort: direction is asc or desc")),
        };
        let field = v
            .get("field")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        sort_column(&field)?;
        Ok(Self { field, descending })
    }

    fn key(&self) -> String {
        format!(
            "{}:{}",
            self.field,
            if self.descending { "desc" } else { "asc" }
        )
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    (text.len().is_multiple_of(2) && text.is_ascii())
        .then(|| {
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
                .collect()
        })
        .flatten()
}

/// The sort field's kind and SQL expression. Personal-data fields cannot be
/// sorted on: the order would reveal what the mask hides.
fn sort_column(field: &str) -> Result<(Kind, String), Diagnostic> {
    if field == "profile_id" {
        return Ok((Kind::Text, "profile_id".to_owned()));
    }
    let (kind, class) = self::field(field)
        .map_err(|_| invalid(format!("sort: '{field}' is not in the customer model")))?;
    if class == Class::Pii {
        return Err(invalid(format!(
            "sort: {field} is personal data and cannot be sorted on"
        )));
    }
    Ok((kind, column(field, kind)))
}

/// The prefix of the stored columns [`Control::index_attribute`] adds.
const INDEXED_PREFIX: &str = "ix_";
/// The prefix of the lower-cased text column that serves prefix search.
const PREFIX_COLUMN: &str = "lc_";

impl Control {
    /// Gives one non-personal attribute a stored column and two b-tree indexes, so filters,
    /// counts and sorts on it stay fast on a large profile table (E23-7).
    ///
    /// Why a column: the table is under row-level security, and `PostgreSQL` will not use an index
    /// on `attributes ->> 'x'` there (that operator is not leakproof); a plain column compares
    /// with leakproof operators and can use one. The column is `GENERATED ... STORED`, so it
    /// follows the attribute with no change to how profiles are written. Adding it rewrites the
    /// table (a lock for the time that takes); the indexes are built `CONCURRENTLY`. Dates
    /// cannot be indexed (the text-to-date cast is not immutable). Repeating the call is harmless.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for an attribute that is not in the model, is personal data or is a date.
    pub fn index_attribute(&mut self, workspace: &str, name: &str) -> Result<Value, Diagnostic> {
        self.scope(workspace)?;
        let (kind, class) =
            field(name).map_err(|_| invalid(format!("{name} is not in the customer model")))?;
        if class == Class::Pii {
            return Err(invalid(format!(
                "{name} is personal data: its values are never indexed"
            )));
        }
        if kind == Kind::Date {
            return Err(invalid(format!(
                "{name} is a date: dates cannot be indexed"
            )));
        }
        let s = self.s().to_owned();
        let existed = self.indexed_attributes()?.iter().any(|i| i == name);
        let (col, ty) = (format!("{INDEXED_PREFIX}{name}"), cast(kind));
        // The expression is the plain one: the stored column must not refer to itself.
        let source = match kind {
            Kind::Number => format!("(attributes->>'{name}')::float8"),
            Kind::Bool => format!("(attributes->>'{name}')::boolean"),
            _ => format!("(attributes->>'{name}')"),
        };
        let db = |e: postgres::Error| db_error("index attribute", &e);
        self.client
            .batch_execute(&format!(
                "ALTER TABLE {s}.customer_profiles ADD COLUMN IF NOT EXISTS {col} {ty} GENERATED ALWAYS AS ({source}) STORED"
            ))
            .map_err(db)?;
        // One statement per call: CREATE INDEX CONCURRENTLY cannot run inside a transaction.
        self.client
            .batch_execute(&format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS cp_{col} ON {s}.customer_profiles (workspace, {col}, profile_id)"
            ))
            .map_err(db)?;
        self.client
            .batch_execute(&format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS cp_{col}_desc ON {s}.customer_profiles (workspace, {col} DESC NULLS LAST, profile_id)"
            ))
            .map_err(db)?;
        if matches!(kind, Kind::Text | Kind::Country) {
            // Bytewise ("C") order makes a prefix a contiguous range; lower-casing in the column
            // keeps the search case-insensitive like the ILIKE it replaces.
            let lc = format!("{PREFIX_COLUMN}{name}");
            self.client
                .batch_execute(&format!(
                    "ALTER TABLE {s}.customer_profiles ADD COLUMN IF NOT EXISTS {lc} text COLLATE \"C\" GENERATED ALWAYS AS (lower(attributes->>'{name}')) STORED"
                ))
                .map_err(db)?;
            self.client
                .batch_execute(&format!(
                    "CREATE INDEX CONCURRENTLY IF NOT EXISTS cp_{lc} ON {s}.customer_profiles (workspace, {lc}, profile_id)"
                ))
                .map_err(db)?;
        }
        // A new column has no statistics, and without them the planner guesses wrong (a prefix
        // with no match scanned the whole table, 0.56 s at 3M profiles).
        self.client
            .batch_execute(&format!("ANALYZE {s}.customer_profiles"))
            .map_err(db)?;
        self.scope(workspace)?;
        Ok(
            json!({ "attribute": name, "column": col, "created": !existed, "prefix_search": matches!(kind, Kind::Text | Kind::Country) }),
        )
    }

    /// The attributes that have a stored, indexed column.
    ///
    /// # Errors
    /// Database failures.
    pub fn indexed_attributes(&mut self) -> Result<Vec<String>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT attname::text FROM pg_attribute WHERE attrelid = '{s}.customer_profiles'::regclass \
                     AND attgenerated = 's' AND NOT attisdropped AND attname LIKE 'ix\\_%' ORDER BY 1"
                ),
                &[],
            )
            .map_err(|e| db_error("list indexed attributes", &e))?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                r.get::<_, String>(0)
                    .strip_prefix(INDEXED_PREFIX)
                    .map(str::to_owned)
            })
            .collect())
    }
}

impl Control {
    /// Attributes worth indexing: the ones saved searches and segments already filter or sort
    /// on, that have no index yet, most used first (E23-7). Personal data and dates cannot be
    /// indexed, so they are never suggested.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace; a database diagnostic.
    pub fn suggest_indexes(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let mut uses: std::collections::BTreeMap<String, (i64, Vec<String>)> =
            std::collections::BTreeMap::new();
        let mut note = |field: &str, from: String| {
            let e = uses.entry(field.to_owned()).or_default();
            e.0 += 1;
            if !e.1.contains(&from) {
                e.1.push(from);
            }
        };
        let searches = self
            .client
            .query(
                &format!("SELECT name, definition FROM {s}.saved_searches WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(|e| db_error("read searches", &e))?;
        for r in &searches {
            let name: String = r.get(0);
            let def: Value = r.get(1);
            let mut fields = Vec::new();
            if let Some(f) = def.get("filter") {
                filter_fields(f, &mut fields);
            }
            if let Some(sort) = def
                .get("sort")
                .and_then(|v| v.get("field"))
                .and_then(Value::as_str)
                && !fields.iter().any(|f| f == sort)
            {
                fields.push(sort.to_owned());
            }
            for f in fields {
                note(&f, format!("search {name}"));
            }
        }
        for seg in self.segments(workspace)? {
            let name = seg["name"].as_str().unwrap_or_default().to_owned();
            let mut fields = Vec::new();
            filter_fields(&seg["definition"], &mut fields);
            for f in fields {
                note(&f, format!("segment {name}"));
            }
        }
        let mut out: Vec<(i64, String, Vec<String>)> = uses
            .into_iter()
            .filter(|(n, _)| {
                n != "profile_id"
                    && !crate::customers::is_indexed(n)
                    && crate::customers::field_of(n)
                        .is_some_and(|(k, c)| c != Class::Pii && k != Kind::Date)
            })
            .map(|(n, (count, mut from))| {
                from.sort();
                (count, n, from)
            })
            .collect();
        out.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        Ok(out
            .into_iter()
            .map(|(count, n, from)| json!({"attribute": n, "used_by": from, "uses": count}))
            .collect())
    }

    /// The text attributes with a lower-cased column for prefix search.
    ///
    /// # Errors
    /// Database failures.
    pub fn prefix_indexed_attributes(&mut self) -> Result<Vec<String>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT attname::text FROM pg_attribute WHERE attrelid = '{s}.customer_profiles'::regclass \
                     AND attgenerated = 's' AND NOT attisdropped AND attname LIKE 'lc\\_%' ORDER BY 1"
                ),
                &[],
            )
            .map_err(|e| db_error("list prefix-indexed attributes", &e))?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                r.get::<_, String>(0)
                    .strip_prefix(PREFIX_COLUMN)
                    .map(str::to_owned)
            })
            .collect())
    }
}

impl Control {
    /// Profiles matching a filter, in a stable order, a page at a time.
    ///
    /// The cursor is opaque and tied to the sort it came from.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad filter, sort, cursor or workspace; a database diagnostic.
    pub fn search_customers(
        &mut self,
        workspace: &str,
        filter: Option<&Value>,
        sort: &Sort,
        limit: i64,
        cursor: Option<&str>,
        want_total: bool,
    ) -> Result<SearchPage, Diagnostic> {
        let count = if want_total {
            Count::Exact
        } else {
            Count::None
        };
        self.search_customers_counting(workspace, filter, sort, limit, cursor, count)
    }

    /// As [`Control::search_customers`], with a choice of how the total is counted.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad filter, sort, cursor or workspace; a database diagnostic.
    pub fn search_customers_counting(
        &mut self,
        workspace: &str,
        filter: Option<&Value>,
        sort: &Sort,
        limit: i64,
        cursor: Option<&str>,
        count: Count,
    ) -> Result<SearchPage, Diagnostic> {
        self.search_customers_as(workspace, filter, sort, limit, cursor, count, false)
    }

    /// As [`Control::search_customers_counting`], and with `reveal` the filter may test
    /// personal data (an e-mail address, say) for its value. The caller has checked that the
    /// person may reveal and has logged why: the profiles returned are still masked, and a sort
    /// on personal data is still refused.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad filter, sort, cursor or workspace; a database diagnostic.
    #[allow(clippy::too_many_arguments)] // one search: where, what, order, page, count, reveal
    #[allow(clippy::too_many_lines)] // the keyset condition reads best in one piece
    pub fn search_customers_as(
        &mut self,
        workspace: &str,
        filter: Option<&Value>,
        sort: &Sort,
        limit: i64,
        cursor: Option<&str>,
        count: Count,
        reveal: bool,
    ) -> Result<SearchPage, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let (kind, expr) = sort_column(&sort.field)?;
        let limit = limit.clamp(1, MAX_PAGE);
        let compiled = match filter {
            Some(f) => compile(f, reveal, 2)?,
            None => Compiled {
                sql: "TRUE".to_owned(),
                params: Vec::new(),
            },
        };
        let mut params: Vec<Param> = compiled.params.clone();
        let mut next_no = 2 + params.len();
        let mut condition = compiled.sql.replace("{s}", self.s());
        if let Some(text) = cursor {
            let bad = || invalid("cursor: not a cursor from this search");
            let doc: Value = unhex(text)
                .and_then(|b| serde_json::from_slice(&b).ok())
                .ok_or_else(bad)?;
            if doc["s"].as_str() != Some(&sort.key()) {
                return Err(invalid("cursor: it belongs to a different sort"));
            }
            let id = doc["id"].as_str().ok_or_else(bad)?.to_owned();
            params.push(Param::Text(id));
            let id_no = next_no;
            next_no += 1;
            let after = if doc["v"].is_null() {
                // Past the last non-null value: only nulls remain.
                format!("({expr} IS NULL AND profile_id > ${id_no}::text)")
            } else {
                params.push(one(kind, &sort.field, &doc["v"]).map_err(|_| bad())?);
                let v = format!("${next_no}::{}", cast(kind));
                next_no += 1;
                let cmp = if sort.descending { "<" } else { ">" };
                format!(
                    "({expr} {cmp} {v} OR ({expr} = {v} AND profile_id > ${id_no}::text) OR {expr} IS NULL)"
                )
            };
            condition = format!("({condition}) AND {after}");
        }
        let direction = if sort.descending { "DESC" } else { "ASC" };
        let order = format!("{expr} {direction} NULLS LAST, profile_id ASC");
        let s = self.s().to_owned();
        let sql = format!(
            "SELECT {COLUMNS} FROM {s}.customer_profiles WHERE workspace = $1 AND {condition} ORDER BY {order} LIMIT ${next_no}"
        );
        let limit_plus = limit + 1;
        let mut args: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&workspace];
        args.extend(params.iter().map(Param::as_sql));
        args.push(&limit_plus);
        let rows = self
            .client
            .query(&sql, &args)
            .map_err(|e| db_error("search customers", &e))?;
        let more = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
        let mut profiles: Vec<Profile> = rows.iter().map(profile_row).collect();
        if more {
            profiles.pop();
        }
        let next = if more {
            profiles.last().map(|p| {
                let v = if sort.field == "profile_id" {
                    Value::String(p.id.clone())
                } else {
                    p.attributes
                        .get(&sort.field)
                        .cloned()
                        .unwrap_or(Value::Null)
                };
                hex(json!({"s": sort.key(), "v": v, "id": p.id})
                    .to_string()
                    .as_bytes())
            })
        } else {
            None
        };
        let (total, total_exact) = if count == Count::None {
            (None, true)
        } else {
            let condition = compiled.sql.replace("{s}", &s);
            let mut count_args: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&workspace];
            count_args.extend(compiled.params.iter().map(Param::as_sql));
            let counted = |this: &mut Self, sql: String| -> Result<i64, Diagnostic> {
                this.client
                    .query_one(&sql, &count_args)
                    .map(|r| r.get(0))
                    .map_err(|e| db_error("count customers", &e))
            };
            if count == Count::Exact {
                let sql = format!(
                    "SELECT count(*) FROM {s}.customer_profiles WHERE workspace = $1 AND {condition}"
                );
                (Some(counted(self, sql)?), true)
            } else {
                // Small results are counted exactly (cheap: it stops one past the limit); a
                // big one takes the planner's row estimate instead of reading every match.
                let capped = counted(
                    self,
                    format!(
                        "SELECT count(*) FROM (SELECT 1 FROM {s}.customer_profiles WHERE workspace = $1 AND {condition} LIMIT {}) c",
                        EXACT_UP_TO + 1
                    ),
                )?;
                if capped <= EXACT_UP_TO {
                    (Some(capped), true)
                } else {
                    // The planner knows nothing about the inside of a JSON attribute (it assumes
                    // half a percent match), so a big match set is estimated from a random
                    // sample of pages instead; the planner's own figure is the fallback.
                    let sampled = self.sampled_total(&s, workspace, &condition, &count_args);
                    let rows = sampled.or_else(|| {
                        let plan = self.client.query_one(
                            &format!(
                                "EXPLAIN (FORMAT JSON) SELECT 1 FROM {s}.customer_profiles WHERE workspace = $1 AND {condition}"
                            ),
                            &count_args,
                        );
                        plan.ok().and_then(|r| {
                            let doc: Value = r.get(0);
                            doc[0]["Plan"]["Plan Rows"].as_f64()
                        })
                    });
                    if let Some(estimate) = rows {
                        #[allow(clippy::cast_possible_truncation)] // far below 2^63
                        let estimate = estimate as i64;
                        (Some(estimate.max(capped)), false)
                    } else {
                        let sql = format!(
                            "SELECT count(*) FROM {s}.customer_profiles WHERE workspace = $1 AND {condition}"
                        );
                        (Some(counted(self, sql)?), true)
                    }
                }
            }
        };
        let unindexed = self.unindexed_in(filter, sort)?;
        Ok(SearchPage {
            profiles,
            next,
            total,
            total_exact,
            unindexed,
        })
    }

    /// The attributes of a search that an index could speed up and has not
    /// been built for; empty while the table is small.
    fn unindexed_in(
        &mut self,
        filter: Option<&Value>,
        sort: &Sort,
    ) -> Result<Vec<String>, Diagnostic> {
        let mut names = Vec::new();
        if let Some(f) = filter {
            filter_fields(f, &mut names);
        }
        if sort.field != "profile_id" && !names.contains(&sort.field) {
            names.push(sort.field.clone());
        }
        names.retain(|n| {
            !crate::customers::is_indexed(n)
                && crate::customers::field_of(n)
                    .is_some_and(|(k, c)| c != Class::Pii && k != Kind::Date)
        });
        if names.is_empty() {
            return Ok(names);
        }
        let s = self.s().to_owned();
        let estimate: i64 = self
            .client
            .query_one(
                &format!("SELECT reltuples::bigint FROM pg_class WHERE oid = '{s}.customer_profiles'::regclass"),
                &[],
            )
            .map(|r| r.get(0))
            .map_err(|e| db_error("estimate profiles", &e))?;
        Ok(if estimate >= SLOW_ABOVE {
            names
        } else {
            Vec::new()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ok(f: &Value) -> Compiled {
        compile(f, false, 1).unwrap_or_else(|e| panic!("{e:?}"))
    }

    fn refused(f: &Value, reveal: bool) -> String {
        format!("{:?}", compile(f, reveal, 1).unwrap_err())
    }

    #[test]
    fn the_wilson_interval_brackets_the_sample_and_narrows_with_more_rows() {
        let (lo, hi) = wilson(500, 1000);
        assert!(lo < 0.5 && hi > 0.5 && (hi - lo) < 0.07, "{lo} {hi}");
        let (lo2, hi2) = wilson(5000, 10_000);
        assert!(hi2 - lo2 < hi - lo);
        let (zlo, zhi) = wilson(0, 1000);
        assert!(zlo < 1e-9 && zhi > 0.0 && zhi < 0.01, "{zlo} {zhi}");
        assert_eq!(wilson(0, 0), (0.0, 1.0));
    }

    #[test]
    fn behaviour_conditions_bind_every_value_and_refuse_bad_ones() {
        let c = ok(
            &json!({"event": {"type": "order", "within_days": 30, "count": {"op": "gte", "value": 2}}}),
        );
        assert!(c.sql.contains("customer_events") && c.sql.contains(">="));
        assert_eq!(c.params.len(), 3);
        assert!(
            !c.sql.contains("order"),
            "the event type is bound, not written into the SQL"
        );
        let never = ok(
            &json!({"event": {"type": "order", "within_days": 7, "count": {"op": "eq", "value": 0}}}),
        );
        assert!(never.sql.contains(" = $"));
        assert!(
            ok(&json!({"event": {"type": "login", "within_days": 1}}))
                .sql
                .contains(">=")
        );
        for bad in [
            json!({"event": {"type": "order"}}),
            json!({"event": {"type": "order", "within_days": 0}}),
            json!({"event": {"type": "order", "within_days": 366}}),
            json!({"event": {"type": "Order; DROP", "within_days": 3}}),
            json!({"event": {"type": "order", "within_days": 3, "count": {"op": "like", "value": 1}}}),
            json!({"event": {"type": "order", "within_days": 3, "count": {"op": "eq", "value": -1}}}),
            json!({"event": {"type": "order", "within_days": 3, "extra": 1}}),
            json!({"event": {"type": "order", "within_days": 3}, "field": "city"}),
        ] {
            assert!(compile(&bad, false, 1).is_err(), "{bad}");
        }
    }

    #[test]
    fn nested_filters_compile_to_one_parameterised_condition() {
        let c = ok(&json!({"and": [
            {"field": "country", "op": "eq", "value": "IN"},
            {"or": [{"field": "lifetime_value", "op": "gte", "value": 500},
                    {"field": "loyalty_tier", "op": "in", "value": ["gold", "platinum"]}]}]}));
        assert_eq!(
            c.sql,
            "((attributes->>'country') = $1::text AND ((attributes->>'lifetime_value')::float8 >= $2::float8 OR (attributes->>'loyalty_tier') = ANY($3::text[])))"
        );
        assert_eq!(c.params.len(), 3);
        assert_eq!(c.params[1], Param::Number(500.0));
    }

    #[test]
    fn values_never_reach_the_sql_text() {
        let c = ok(
            &json!({"field": "city", "op": "eq", "value": "x'; DROP TABLE customer_profiles; --"}),
        );
        assert!(!c.sql.contains("DROP") && !c.sql.contains("--"));
        assert_eq!(
            c.params,
            [Param::Text(
                "x'; DROP TABLE customer_profiles; --".to_owned()
            )]
        );
    }

    #[test]
    fn placeholders_start_where_asked() {
        let c = compile(
            &json!({"field": "city", "op": "eq", "value": "Pune"}),
            false,
            4,
        )
        .unwrap();
        assert!(c.sql.contains("$4::text"));
    }

    #[test]
    fn like_patterns_are_matched_literally() {
        let c = ok(&json!({"field": "city", "op": "contains", "value": "50%_off\\"}));
        assert_eq!(c.params, [Param::Text("%50\\%\\_off\\\\%".to_owned())]);
    }

    #[test]
    fn personal_data_is_testable_only_for_presence_without_reveal() {
        assert!(
            compile(
                &json!({"field": "email", "op": "is_null", "value": false}),
                false,
                1
            )
            .is_ok()
        );
        assert!(
            refused(
                &json!({"field": "email", "op": "eq", "value": "a@b.org"}),
                false
            )
            .contains("personal data")
        );
        assert!(
            refused(
                &json!({"field": "last_name", "op": "starts_with", "value": "S"}),
                false
            )
            .contains("personal data")
        );
        assert!(
            compile(
                &json!({"field": "email", "op": "eq", "value": "A@B.org"}),
                true,
                1
            )
            .is_ok()
        );
    }

    #[test]
    fn mistakes_are_refused_with_the_field_named() {
        for (f, needle) in [
            (
                json!({"field": "password", "op": "eq", "value": "x"}),
                "not in the customer model",
            ),
            (
                json!({"field": "city", "op": "regex", "value": "x"}),
                "unknown operator",
            ),
            (
                json!({"field": "lifetime_value", "op": "eq", "value": "5"}),
                "a number",
            ),
            (
                json!({"field": "birth_date", "op": "is_null", "value": "yes"}),
                "true or false",
            ),
            (
                json!({"field": "country", "op": "eq", "value": "in"}),
                "two upper-case",
            ),
            (
                json!({"field": "city", "op": "gt", "value": "a"}),
                "numbers and dates",
            ),
            (
                json!({"field": "email_verified", "op": "in", "value": [true]}),
                "use eq",
            ),
            (json!({"and": []}), "non-empty"),
            (json!({"and": [], "or": []}), "exactly one"),
            (
                json!({"and": [{"field": "city"}], "extra": 1}),
                "exactly one",
            ),
            (json!([1]), "an object"),
            (
                json!({"field": "city", "op": "in", "value": []}),
                "1 to 500",
            ),
        ] {
            let message = refused(&f, true);
            assert!(message.contains(needle), "{f}: {message}");
        }
    }

    #[test]
    fn size_and_depth_are_bounded() {
        let mut deep = json!({"field": "city", "op": "eq", "value": "x"});
        for _ in 0..MAX_DEPTH {
            deep = json!({"not": deep});
        }
        assert!(refused(&deep, false).contains("nest at most"));
        let wide = json!({"or": (0..=MAX_NODES).map(|_| json!({"field": "city", "op": "eq", "value": "x"})).collect::<Vec<_>>()});
        assert!(refused(&wide, false).contains("at most 100"));
    }

    /// A seeded fuzz: random filters, valid or not, never panic, never put a
    /// value in the SQL, and always bind exactly the placeholders they write.
    #[test]
    fn random_filters_are_safe() {
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                self.0
            }
            fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
                &items[usize::try_from(self.next() % items.len() as u64).unwrap()]
            }
        }
        fn value(r: &mut Rng) -> Value {
            let evil = [
                "'; DROP TABLE x; --",
                "%",
                "\\",
                "\u{0}",
                "é",
                "$1",
                "IN",
                "2026-02-30",
                "2026-12-01",
            ];
            match r.next() % 6 {
                0 => json!(f64::from(u32::try_from(r.next() % 1_000_000).unwrap()) / 7.0),
                1 => json!(r.next().is_multiple_of(2)),
                2 => json!(r.pick(&evil)),
                3 => json!([r.pick(&evil), r.pick(&evil)]),
                4 => Value::Null,
                _ => json!({"x": 1}),
            }
        }
        fn filter(r: &mut Rng, depth: usize) -> Value {
            let names: Vec<&str> = crate::customers::ATTRIBUTES
                .iter()
                .map(|a| a.0)
                .chain(["nope"])
                .collect();
            let ops = [
                "eq",
                "ne",
                "gt",
                "gte",
                "lt",
                "lte",
                "in",
                "contains",
                "starts_with",
                "is_null",
                "bogus",
            ];
            match if depth < 5 { r.next() % 4 } else { 3 } {
                0 => {
                    json!({"and": (0..=r.next() % 3).map(|_| filter(r, depth + 1)).collect::<Vec<_>>()})
                }
                1 => {
                    json!({"or": (0..=r.next() % 3).map(|_| filter(r, depth + 1)).collect::<Vec<_>>()})
                }
                2 => json!({"not": filter(r, depth + 1)}),
                _ => json!({"field": r.pick(&names), "op": r.pick(&ops), "value": value(r)}),
            }
        }
        let mut r = Rng(0x9E37_79B9_7F4A_7C15);
        let mut compiled = 0;
        for _ in 0..20_000 {
            let f = filter(&mut r, 0);
            for reveal in [false, true] {
                if let Ok(c) = compile(&f, reveal, 1) {
                    compiled += 1;
                    let marks = (1..=c.params.len())
                        .filter(|i| c.sql.contains(&format!("${i}::")))
                        .count();
                    assert_eq!(marks, c.params.len(), "{f}: {}", c.sql);
                    for bad in ["DROP", "--", "\u{0}"] {
                        assert!(!c.sql.contains(bad), "{f}: {}", c.sql);
                    }
                }
            }
        }
        assert!(
            compiled > 500,
            "the fuzz should reach valid filters too: {compiled}"
        );
    }
}
