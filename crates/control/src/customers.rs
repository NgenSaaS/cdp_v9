//! The customer profile store (E16-2, E16-3, E16-5, E16-7).
//!
//! A profile is a person: a workspace, an id and a set of typed attributes
//! from the canonical customer model v1 ([`ATTRIBUTES`]). Every attribute
//! carries a classification, and anything classified as personal data
//! ([`Class::Pii`]) is masked by [`Profile::masked`]: the API never returns
//! it in the clear. Unknown attributes are refused, so what is stored is
//! exactly what the model defines.
//!
//! Profiles are keyed by `(workspace, profile_id)`; every read and write
//! names its workspace. Writes replace the attributes; an unchanged write
//! keeps its version, so reapplying a load changes nothing.
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};

/// How an attribute is protected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// Personal data: masked unless the caller may reveal it.
    Pii,
    /// Not personal data on its own.
    Open,
}

/// The type an attribute holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Text,
    Email,
    /// `YYYY-MM-DD`.
    Date,
    /// Two letters, upper case.
    Country,
    Number,
    Bool,
}

/// The canonical customer model, version 1: name, type, classification.
pub const ATTRIBUTES: [(&str, Kind, Class); 17] = [
    ("email", Kind::Email, Class::Pii),
    ("phone", Kind::Text, Class::Pii),
    ("first_name", Kind::Text, Class::Pii),
    ("last_name", Kind::Text, Class::Pii),
    ("birth_date", Kind::Date, Class::Pii),
    ("address_line", Kind::Text, Class::Pii),
    ("postal_code", Kind::Text, Class::Pii),
    ("city", Kind::Text, Class::Open),
    ("region", Kind::Text, Class::Open),
    ("country", Kind::Country, Class::Open),
    ("language", Kind::Text, Class::Open),
    ("lifecycle_stage", Kind::Text, Class::Open),
    ("loyalty_tier", Kind::Text, Class::Open),
    ("acquisition_channel", Kind::Text, Class::Open),
    ("external_id", Kind::Text, Class::Open),
    ("lifetime_value", Kind::Number, Class::Open),
    ("email_verified", Kind::Bool, Class::Open),
];

/// The most characters a text attribute holds.
const MAX_TEXT: usize = 256;
/// The most profiles one listing returns.
pub const MAX_PAGE: i64 = 500;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("customer", message).with_code("PLAT-CUST-001")
}

thread_local! {
    /// The custom attributes of the workspace this thread last scoped to
    /// (E20-7). Set by [`Control::scope`], which every customer read and
    /// write calls first, so it never outlives the request it was loaded for.
    static CUSTOM: std::cell::RefCell<Vec<(String, Kind)>> = const { std::cell::RefCell::new(Vec::new()) };
}

thread_local! {
    /// The attributes that have a stored, indexed column (E23-7), loaded by [`Control::scope`].
    /// A comparison on a plain column can use an index under row-level security; one on
    /// `attributes ->> 'x'` cannot, because that operator is not leakproof.
    static INDEXED: std::cell::RefCell<std::collections::HashSet<String>> = std::cell::RefCell::new(std::collections::HashSet::new());
}

thread_local! {
    /// The text attributes that also have a lower-cased, bytewise-ordered column (E16-8), which
    /// is what makes `starts_with` an index range scan.
    static PREFIX_INDEXED: std::cell::RefCell<std::collections::HashSet<String>> = std::cell::RefCell::new(std::collections::HashSet::new());
}

/// Whether the attribute can answer a prefix search from an index.
pub(crate) fn is_prefix_indexed(name: &str) -> bool {
    PREFIX_INDEXED.with(|i| i.borrow().contains(name))
}

/// Whether the attribute has an indexed column.
pub(crate) fn is_indexed(name: &str) -> bool {
    INDEXED.with(|i| i.borrow().contains(name))
}

/// The custom attributes of the workspace this thread last scoped to.
pub(crate) fn custom_fields() -> Vec<(String, Kind)> {
    CUSTOM.with(|c| c.borrow().clone())
}

pub(crate) fn set_custom_fields(fields: Vec<(String, Kind)>) {
    CUSTOM.with(|c| *c.borrow_mut() = fields);
}

/// The class a name carries: the model's own, or for a custom attribute its
/// prefix (`xp_` personal, `x_` open). Anything else starting `xp_` is
/// treated as personal, so a value is never shown in the clear by mistake.
#[must_use]
pub fn class_of(name: &str) -> Class {
    if let Some((_, _, class)) = ATTRIBUTES.iter().find(|(n, _, _)| *n == name) {
        *class
    } else if name.starts_with("xp_") {
        Class::Pii
    } else {
        Class::Open
    }
}

/// The type and class of a model attribute, or of a custom one defined in
/// the workspace this thread is scoped to.
#[must_use]
pub fn field_of(name: &str) -> Option<(Kind, Class)> {
    ATTRIBUTES
        .iter()
        .find(|(n, _, _)| *n == name)
        .map(|(_, k, c)| (*k, *c))
        .or_else(|| {
            CUSTOM.with(|c| {
                c.borrow()
                    .iter()
                    .find(|(n, _)| n == name)
                    .map(|(_, k)| (*k, class_of(name)))
            })
        })
}

/// Whether `name` is a usable workspace name.
#[must_use]
pub fn valid_workspace(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

/// Checks `attributes` against the model and returns them normalised
/// (emails lower-cased, countries upper-cased, text trimmed).
///
/// # Errors
/// `PLAT-CUST-001` naming each unknown attribute, wrong type or bad value.
pub fn normalise(attributes: &Map<String, Value>) -> Result<Map<String, Value>, Vec<Diagnostic>> {
    normalise_with(attributes, |name| {
        ATTRIBUTES
            .iter()
            .find(|(n, _, _)| *n == name)
            .map(|(_, k, _)| *k)
    })
}

/// [`normalise`] that also accepts the custom attributes of the workspace
/// the connection is scoped to. Call it after [`Control::scope`].
///
/// # Errors
/// `PLAT-CUST-001` as [`normalise`].
pub fn normalise_in_scope(
    attributes: &Map<String, Value>,
) -> Result<Map<String, Value>, Vec<Diagnostic>> {
    normalise_with(attributes, |name| field_of(name).map(|(k, _)| k))
}

pub(crate) fn normalise_with(
    attributes: &Map<String, Value>,
    kind_of: impl Fn(&str) -> Option<Kind>,
) -> Result<Map<String, Value>, Vec<Diagnostic>> {
    let mut clean = Map::new();
    let mut problems = Vec::new();
    for (name, value) in attributes {
        let Some(kind) = kind_of(name) else {
            problems.push(invalid(format!("'{name}' is not in the customer model v1")));
            continue;
        };
        match normalise_value(kind, value) {
            Ok(Some(v)) => {
                clean.insert(name.clone(), v);
            }
            Ok(None) => {}
            Err(why) => problems.push(invalid(format!("{name}: {why}"))),
        }
    }
    if problems.is_empty() {
        Ok(clean)
    } else {
        Err(problems)
    }
}

fn normalise_value(kind: Kind, value: &Value) -> Result<Option<Value>, String> {
    if value.is_null() {
        return Ok(None);
    }
    match kind {
        Kind::Number => value
            .is_number()
            .then(|| Some(value.clone()))
            .ok_or_else(|| "expected a number".to_owned()),
        Kind::Bool => value
            .is_boolean()
            .then(|| Some(value.clone()))
            .ok_or_else(|| "expected true or false".to_owned()),
        _ => {
            let text = value.as_str().ok_or("expected text")?.trim();
            if text.is_empty() {
                return Ok(None);
            }
            if text.chars().count() > MAX_TEXT {
                return Err(format!("longer than {MAX_TEXT} characters"));
            }
            let text = match kind {
                Kind::Email => {
                    let lower = text.to_lowercase();
                    let ok = lower
                        .split_once('@')
                        .is_some_and(|(l, d)| !l.is_empty() && d.contains('.') && !d.contains('@'));
                    if !ok {
                        return Err("not an email address".to_owned());
                    }
                    lower
                }
                Kind::Date => {
                    chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
                        .map_err(|_| "expected a date as YYYY-MM-DD".to_owned())?;
                    text.to_owned()
                }
                Kind::Country => {
                    if text.len() != 2 || !text.bytes().all(|b| b.is_ascii_alphabetic()) {
                        return Err("expected a two-letter country code".to_owned());
                    }
                    text.to_uppercase()
                }
                _ => text.to_owned(),
            };
            Ok(Some(Value::String(text)))
        }
    }
}

/// A stored profile.
#[derive(Clone, Debug, PartialEq)]
pub struct Profile {
    pub workspace: String,
    pub id: String,
    pub attributes: Map<String, Value>,
    pub version: i32,
    pub synthetic: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Masks one personal value: enough to recognise, not enough to use.
#[must_use]
pub fn mask(name: &str, text: &str) -> String {
    let first: String = text.chars().take(1).collect();
    match name {
        "email" => match text.split_once('@') {
            Some((_, domain)) => {
                let d: String = domain.chars().take(1).collect();
                let tld = domain.rsplit_once('.').map_or("", |(_, t)| t);
                format!("{first}***@{d}***.{tld}")
            }
            None => format!("{first}***"),
        },
        "phone" => {
            let digits: Vec<char> = text.chars().filter(char::is_ascii_digit).collect();
            let tail: String = digits[digits.len().saturating_sub(4)..].iter().collect();
            format!("***{tail}")
        }
        "birth_date" => format!("{}-**-**", text.get(..4).unwrap_or("****")),
        _ => format!("{first}***"),
    }
}

/// The attributes with every personal value masked.
#[must_use]
pub fn mask_attributes(attributes: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    for (name, value) in attributes {
        let pii = class_of(name) == Class::Pii;
        let shown = match (pii, value.as_str()) {
            (true, Some(text)) => Value::String(mask(name, text)),
            (true, None) => Value::String("***".to_owned()),
            (false, _) => value.clone(),
        };
        out.insert(name.clone(), shown);
    }
    out
}

impl Profile {
    /// The attributes with every personal value masked.
    #[must_use]
    pub fn masked(&self) -> Map<String, Value> {
        mask_attributes(&self.attributes)
    }

    /// The document with the clear values, for a caller who may reveal them
    /// and whose reveal has been audited. Never cached.
    #[must_use]
    pub fn view_revealed(&self) -> Value {
        let mut v = self.view();
        v["attributes"] = Value::Object(self.attributes.clone());
        v["revealed"] = Value::Bool(true);
        v
    }

    /// The API document: masked attributes, never the clear values.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "workspace": self.workspace,
            "id": self.id,
            "attributes": self.masked(),
            "version": self.version,
            "synthetic": self.synthetic,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        })
    }
}

/// The model as JSON Schema (published as `schemas/customer-v1.schema.json`).
#[must_use]
pub fn json_schema() -> Value {
    let mut properties = Map::new();
    for (name, kind, class) in ATTRIBUTES {
        let mut p = match kind {
            Kind::Number => json!({ "type": "number" }),
            Kind::Bool => json!({ "type": "boolean" }),
            Kind::Email => json!({ "type": "string", "format": "email", "maxLength": MAX_TEXT }),
            Kind::Date => json!({ "type": "string", "format": "date" }),
            Kind::Country => json!({ "type": "string", "pattern": "^[A-Za-z]{2}$" }),
            Kind::Text => json!({ "type": "string", "maxLength": MAX_TEXT }),
        };
        p["x-classification"] = json!(if class == Class::Pii { "pii" } else { "open" });
        properties.insert(name.to_owned(), p);
    }
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://cdp.local/schemas/customer-v1.schema.json",
        "title": "Customer profile attributes, model v1",
        "description": "Attributes of a customer profile. Unknown attributes are refused. Attributes classified pii are masked in API responses.",
        "type": "object",
        "additionalProperties": false,
        "properties": properties,
    })
}

/// A page of profiles.
#[derive(Debug)]
pub struct Page {
    pub profiles: Vec<Profile>,
    /// Pass as `after` for the next page; `None` at the end.
    pub next: Option<String>,
}

pub(crate) const COLUMNS: &str =
    "workspace, profile_id, attributes, version, synthetic, created_at, updated_at";

pub(crate) fn profile_row(row: &postgres::Row) -> Profile {
    let attributes: Value = row.get(2);
    Profile {
        workspace: row.get(0),
        id: row.get(1),
        attributes: attributes.as_object().cloned().unwrap_or_default(),
        version: row.get(3),
        synthetic: row.get(4),
        created_at: row.get(5),
        updated_at: row.get(6),
    }
}

fn check_ids(workspace: &str, id: Option<&str>) -> Result<(), Diagnostic> {
    if !valid_workspace(workspace) {
        return Err(invalid(
            "workspace: use 1-64 lower-case letters, digits, '-' or '_'",
        ));
    }
    if let Some(id) = id
        && (id.is_empty() || id.len() > 128 || id.chars().any(char::is_control))
    {
        return Err(invalid("id: 1-128 characters, no control characters"));
    }
    Ok(())
}

impl Control {
    /// Sets the workspace this connection may see; the row-level security
    /// policy does the rest. Called before every customer query, and the
    /// setting lasts only until the next call, so a pooled connection never
    /// carries one workspace's access into another request.
    pub(crate) fn scope(&mut self, workspace: &str) -> Result<(), Diagnostic> {
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map_err(|e| db_error("set workspace", &e))?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT name, kind FROM {s}.custom_attributes WHERE workspace = $1 ORDER BY name"),
                &[&workspace],
            )
            .map_err(|e| db_error("read custom attributes", &e))?;
        set_custom_fields(
            rows.iter()
                .filter_map(|r| {
                    crate::customfields::kind_named(&r.get::<_, String>(1))
                        .map(|k| (r.get::<_, String>(0), k))
                })
                .collect(),
        );
        let indexed = self.indexed_attributes()?;
        INDEXED.with(|i| *i.borrow_mut() = indexed.into_iter().collect());
        let prefix = self.prefix_indexed_attributes()?;
        PREFIX_INDEXED.with(|i| *i.borrow_mut() = prefix.into_iter().collect());
        Ok(())
    }

    /// Whether the database enforces workspace isolation for this
    /// connection. A superuser or a role with `BYPASSRLS` ignores row-level
    /// security, so the platform must connect as an ordinary role for the
    /// isolation to hold; this is false when it does not.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn isolation_enforced(&mut self) -> Result<bool, Diagnostic> {
        self.client
            .query_one(
                "SELECT NOT (rolsuper OR rolbypassrls) FROM pg_roles WHERE rolname = current_user",
                &[],
            )
            .map(|r| r.get(0))
            .map_err(|e| db_error("check isolation", &e))
    }

    /// Creates or replaces a profile. Returns it and whether it is new.
    /// Rewriting identical attributes keeps the version.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for an invalid workspace, id or attribute; a database
    /// diagnostic otherwise.
    pub fn put_profile(
        &mut self,
        workspace: &str,
        id: &str,
        attributes: &Map<String, Value>,
    ) -> Result<(Profile, bool), Vec<Diagnostic>> {
        check_ids(workspace, Some(id)).map_err(|d| vec![d])?;
        self.scope(workspace).map_err(|d| vec![d])?;
        let clean = Value::Object(normalise_in_scope(attributes)?);
        let s = self.s().to_owned();
        let changed = self
            .client
            .query(
                &format!(
                    "INSERT INTO {s}.customer_profiles AS p (workspace, profile_id, attributes)
                     VALUES ($1, $2, $3)
                     ON CONFLICT (workspace, profile_id) DO UPDATE
                       SET attributes = EXCLUDED.attributes, version = p.version + 1, updated_at = now()
                       WHERE p.attributes IS DISTINCT FROM EXCLUDED.attributes
                     RETURNING {COLUMNS}, (xmax = 0) AS inserted"
                ),
                &[&workspace, &id, &clean],
            )
            .map_err(|e| vec![db_error("put profile", &e)])?;
        if let Some(row) = changed.first() {
            return Ok((profile_row(row), row.get(7)));
        }
        let existing = self.profile(workspace, id).map_err(|d| vec![d])?;
        existing.map(|p| (p, false)).ok_or_else(|| {
            vec![
                Diagnostic::invalid("customer", "the profile vanished while writing")
                    .with_code("PLAT-CTL-004"),
            ]
        })
    }

    /// One profile, if it exists.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for an invalid workspace or id; a database diagnostic.
    pub fn profile(&mut self, workspace: &str, id: &str) -> Result<Option<Profile>, Diagnostic> {
        check_ids(workspace, Some(id))?;
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let found = self
            .client
            .query_opt(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = $2"
                ),
                &[&workspace, &id],
            )
            .map(|r| r.as_ref().map(profile_row))
            .map_err(|e| db_error("read profile", &e))?;
        if found.is_some() {
            return Ok(found);
        }
        // An id that was merged into another profile still resolves.
        let survivor = self.resolve_alias(workspace, id)?;
        let Some(survivor) = survivor else {
            return Ok(None);
        };
        self.scope(workspace)?;
        self.client
            .query_opt(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.customer_profiles WHERE workspace = $1 AND profile_id = $2"
                ),
                &[&workspace, &survivor],
            )
            .map(|r| r.as_ref().map(profile_row))
            .map_err(|e| db_error("read profile", &e))
    }

    /// Profiles in id order, `limit` at a time, after the cursor.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for an invalid workspace; a database diagnostic.
    pub fn profiles(
        &mut self,
        workspace: &str,
        after: Option<&str>,
        limit: i64,
    ) -> Result<Page, Diagnostic> {
        check_ids(workspace, None)?;
        let limit = limit.clamp(1, MAX_PAGE);
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let after = after.unwrap_or("");
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.customer_profiles
                     WHERE workspace = $1 AND profile_id > $2
                     ORDER BY profile_id LIMIT $3"
                ),
                &[&workspace, &after, &(limit + 1)],
            )
            .map_err(|e| db_error("list profiles", &e))?;
        let more = i64::try_from(rows.len()).unwrap_or(i64::MAX) > limit;
        let mut profiles: Vec<Profile> = rows.iter().map(profile_row).collect();
        if more {
            profiles.pop();
        }
        let next = more
            .then(|| profiles.last().map(|p| p.id.clone()))
            .flatten();
        Ok(Page { profiles, next })
    }

    /// How many profiles a workspace holds.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for an invalid workspace; a database diagnostic.
    pub fn count_profiles(&mut self, workspace: &str) -> Result<i64, Diagnostic> {
        check_ids(workspace, None)?;
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query_one(
                &format!("SELECT count(*) FROM {s}.customer_profiles WHERE workspace = $1"),
                &[&workspace],
            )
            .map(|r| r.get(0))
            .map_err(|e| db_error("count profiles", &e))
    }

    /// Loads `count` synthetic profiles (ids `syn-<seed>-<n>`), labelled as
    /// mock data, in batches. The same seed always gives the same profiles;
    /// existing ones are left alone. Returns how many were inserted.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for an invalid workspace; a database diagnostic.
    pub fn seed_synthetic(
        &mut self,
        workspace: &str,
        seed: u64,
        count: u64,
    ) -> Result<u64, Diagnostic> {
        check_ids(workspace, None)?;
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let sql = format!(
            "INSERT INTO {s}.customer_profiles (workspace, profile_id, attributes, synthetic)
             SELECT $1, i, a, true FROM unnest($2::text[], $3::jsonb[]) AS t(i, a)
             ON CONFLICT DO NOTHING"
        );
        let mut inserted = 0;
        let mut n = 0;
        while n < count {
            let upto = (n + 2000).min(count);
            let (ids, docs): (Vec<String>, Vec<Value>) = (n..upto)
                .map(|k| (synthetic::id(seed, k), synthetic::attributes(seed, k)))
                .unzip();
            inserted += self
                .client
                .execute(&sql, &[&workspace, &ids, &docs])
                .map_err(|e| db_error("seed profiles", &e))?;
            n = upto;
        }
        Ok(inserted)
    }
}

/// Deterministic fake customers: the same `(seed, n)` is always the same
/// person. Emails use `example.test`, which cannot be delivered to.
pub mod synthetic {
    use serde_json::{Value, json};

    fn mix(seed: u64, n: u64, salt: u64) -> u64 {
        // splitmix64 over the three inputs.
        let mut z = seed
            .wrapping_add(n.wrapping_mul(0x9E37_79B9_7F4A_7C15))
            .wrapping_add(salt.wrapping_mul(0xBF58_476D_1CE4_E5B9))
            .wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn pick<'a>(seed: u64, n: u64, salt: u64, from: &[&'a str]) -> &'a str {
        let len = from.len() as u64;
        from[usize::try_from(mix(seed, n, salt) % len).unwrap_or(0)]
    }

    const FIRST: [&str; 12] = [
        "Asha", "Ravi", "Meera", "Kiran", "Lena", "Omar", "Sofia", "Chen", "Tariq", "Nora",
        "Diego", "Priya",
    ];
    const LAST: [&str; 12] = [
        "Nair", "Iyer", "Khan", "Okafor", "Silva", "Novak", "Tan", "Haddad", "Rossi", "Kim",
        "Mehta", "Lopez",
    ];
    const PLACES: [(&str, &str, &str); 8] = [
        ("Chennai", "Tamil Nadu", "IN"),
        ("Mumbai", "Maharashtra", "IN"),
        ("London", "England", "GB"),
        ("Berlin", "Berlin", "DE"),
        ("Lisbon", "Lisboa", "PT"),
        ("Austin", "Texas", "US"),
        ("Toronto", "Ontario", "CA"),
        ("Singapore", "Singapore", "SG"),
    ];
    const STAGES: [&str; 4] = ["lead", "active", "at_risk", "lapsed"];
    const TIERS: [&str; 4] = ["none", "silver", "gold", "platinum"];
    const CHANNELS: [&str; 5] = ["organic", "paid_search", "referral", "email", "partner"];

    /// The id of synthetic customer `n`.
    #[must_use]
    pub fn id(seed: u64, n: u64) -> String {
        format!("syn-{seed}-{n:010}")
    }

    /// The attributes of synthetic customer `n`.
    #[must_use]
    pub fn attributes(seed: u64, n: u64) -> Value {
        let first = pick(seed, n, 1, &FIRST);
        let last = pick(seed, n, 2, &LAST);
        let (city, region, country) = PLACES[usize::try_from(mix(seed, n, 3) % 8).unwrap_or(0)];
        let year = 1950 + mix(seed, n, 4) % 55;
        let month = 1 + mix(seed, n, 5) % 12;
        let day = 1 + mix(seed, n, 6) % 28;
        json!({
            "email": format!("{}.{}.{n}@example.test", first.to_lowercase(), last.to_lowercase()),
            "phone": format!("+1555{:07}", mix(seed, n, 7) % 10_000_000),
            "first_name": first,
            "last_name": last,
            "birth_date": format!("{year}-{month:02}-{day:02}"),
            "postal_code": format!("{:05}", mix(seed, n, 8) % 100_000),
            "city": city,
            "region": region,
            "country": country,
            "language": if country == "DE" { "de" } else { "en" },
            "lifecycle_stage": pick(seed, n, 9, &STAGES),
            "loyalty_tier": pick(seed, n, 10, &TIERS),
            "acquisition_channel": pick(seed, n, 11, &CHANNELS),
            "lifetime_value": f64::from(u32::try_from(mix(seed, n, 12) % 500_000).unwrap_or(0)) / 100.0,
            "email_verified": mix(seed, n, 13) % 10 < 8,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attrs(v: &Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn the_model_is_normalised_and_strict() {
        let clean = normalise(&attrs(&json!({
            "email": "  Asha.Nair@Example.TEST ", "country": "in", "city": "", "lifetime_value": 12.5
        })))
        .unwrap();
        assert_eq!(clean["email"], "asha.nair@example.test");
        assert_eq!(clean["country"], "IN");
        assert!(!clean.contains_key("city"), "empty text is no value");
        let errors = normalise(&attrs(&json!({
            "shoe_size": 9, "email": "nope", "birth_date": "1990-13-40", "lifetime_value": "x"
        })))
        .unwrap_err();
        assert_eq!(errors.len(), 4);
        assert!(errors.iter().all(|d| d.code == "PLAT-CUST-001"));
    }

    #[test]
    fn personal_values_are_masked_and_open_ones_are_not() {
        let now = Utc::now();
        let p = Profile {
            workspace: "w".into(),
            id: "p1".into(),
            attributes: attrs(&json!({
                "email": "asha.nair@example.test", "phone": "+15551234567",
                "first_name": "Asha", "birth_date": "1990-05-17", "postal_code": "60601",
                "city": "Chennai", "lifetime_value": 10.0
            })),
            version: 1,
            synthetic: false,
            created_at: now,
            updated_at: now,
        };
        let m = p.masked();
        assert_eq!(m["email"], "a***@e***.test");
        assert_eq!(m["phone"], "***4567");
        assert_eq!(m["first_name"], "A***");
        assert_eq!(m["birth_date"], "1990-**-**");
        assert_eq!(m["postal_code"], "6***");
        assert_eq!(m["city"], "Chennai");
        let shown = p.view().to_string();
        assert!(
            !shown.contains("asha.nair") && !shown.contains("+1555") && !shown.contains("1990-05")
        );
    }

    #[test]
    fn every_attribute_is_classified_in_the_published_schema() {
        let schema = json_schema();
        assert_eq!(
            schema["properties"].as_object().unwrap().len(),
            ATTRIBUTES.len()
        );
        let on_disk: Value = serde_json::from_str(
            &std::fs::read_to_string(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../schemas/customer-v1.schema.json"),
            )
            .expect("schemas/customer-v1.schema.json"),
        )
        .unwrap();
        assert_eq!(
            on_disk, schema,
            "regenerate: cargo test -p control --lib -- --ignored write_schema"
        );
    }

    #[test]
    #[ignore = "writes schemas/customer-v1.schema.json"]
    fn write_schema() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../schemas/customer-v1.schema.json");
        std::fs::write(
            path,
            serde_json::to_string_pretty(&json_schema()).unwrap() + "\n",
        )
        .unwrap();
    }

    #[test]
    fn synthetic_customers_repeat_and_validate() {
        assert_eq!(synthetic::attributes(7, 42), synthetic::attributes(7, 42));
        assert_ne!(synthetic::attributes(7, 42), synthetic::attributes(8, 42));
        assert_eq!(synthetic::id(7, 42), "syn-7-0000000042");
        for n in 0..500 {
            assert!(
                normalise(&attrs(&synthetic::attributes(1, n))).is_ok(),
                "{n}"
            );
        }
    }

    #[test]
    fn workspace_names_are_checked() {
        assert!(valid_workspace("default"));
        assert!(valid_workspace("acme_eu-1"));
        assert!(!valid_workspace(""));
        assert!(!valid_workspace("Acme"));
        assert!(!valid_workspace("a b"));
        assert!(!valid_workspace(&"a".repeat(65)));
    }
}
