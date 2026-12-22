//! Computed traits (E27): a value for each profile, worked out from its events.
//!
//! A trait is defined once ("total spend over 30 days") and its values are stored on the
//! profile as a custom attribute of the same name, so the Explorer, saved searches, segments and
//! audiences use it with no further work. The definition is checked when it is saved: the event
//! kind and the property are plain names, the aggregate is one of a fixed list, and every value
//! reaches the database as a bound parameter, never as SQL text.
//!
//! Aggregates over a number (`sum`, `min`, `max`) read only properties that look like numbers;
//! anything else is skipped, not guessed. A trait that counts or sums is 0 for a profile with no
//! matching events; the others are removed for such a profile, so "no value" stays distinguishable
//! from zero.
//!
//! Values are worked out when asked (`compute`), over all events in the window. A trait whose
//! window moves, or whose events keep arriving, is recomputed by calling `compute` again; a
//! timed recompute is a later step (E27-3).

use crate::customers::valid_workspace;
use crate::customfields::valid_custom_name;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// At most this many traits per workspace.
pub const MAX_TRAITS: i64 = 20;
const AGGREGATES: [&str; 7] = [
    "count",
    "sum",
    "min",
    "max",
    "distinct_count",
    "first",
    "last",
];
const KEYS: [&str; 7] = [
    "live",
    "event_kind",
    "aggregate",
    "field",
    "window_days",
    "type",
    "description",
];
/// A property that reads as a number: an optional sign, digits, an optional fraction.
const NUMBER_PATTERN: &str = r"^-?[0-9]{1,15}(\.[0-9]{1,9})?$";

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("trait", message).with_code("PLAT-TRAIT-001")
}

fn plain_name(text: &str, longest: usize) -> bool {
    !text.is_empty()
        && text.len() <= longest
        && text.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
}

/// A checked trait definition.
#[derive(Clone, Debug, PartialEq)]
pub struct Definition {
    pub event_kind: String,
    pub aggregate: String,
    pub field: Option<String>,
    pub window_days: Option<i32>,
    /// `number` or `text`: the type of the attribute that holds the value.
    pub value_type: &'static str,
    pub description: Option<String>,
    /// Update the value for a profile as its events arrive (E27-3), as well as on a schedule.
    pub live: bool,
}

impl Definition {
    /// Checks a definition document.
    ///
    /// # Errors
    /// `PLAT-TRAIT-001` naming what is wrong.
    pub fn parse(document: &Value) -> Result<Self, Diagnostic> {
        let object = document
            .as_object()
            .ok_or_else(|| bad("definition: expected an object"))?;
        if let Some(extra) = object.keys().find(|k| !KEYS.contains(&k.as_str())) {
            return Err(bad(format!("definition: unknown key '{extra}'")));
        }
        let text = |key: &str| object.get(key).and_then(Value::as_str);
        let event_kind = text("event_kind")
            .filter(|k| plain_name(k, 64))
            .ok_or_else(|| {
                bad("event_kind: lower-case letters, digits, '_', '.' or '-', at most 64 characters")
            })?
            .to_owned();
        let aggregate = text("aggregate")
            .filter(|a| AGGREGATES.contains(a))
            .ok_or_else(|| bad(format!("aggregate: one of {}", AGGREGATES.join(", "))))?
            .to_owned();
        let field = match object.get("field").filter(|f| !f.is_null()) {
            None => None,
            Some(f) => Some(
                f.as_str()
                    .filter(|f| plain_name(f, 48))
                    .ok_or_else(|| {
                        bad("field: an event property name of lower-case letters, digits, '_', '.' or '-'")
                    })?
                    .to_owned(),
            ),
        };
        match (aggregate.as_str(), &field) {
            ("count", Some(_)) => return Err(bad("count takes no field")),
            ("count", None) => {}
            (_, None) => return Err(bad(format!("{aggregate} needs a field"))),
            _ => {}
        }
        let window_days = match object.get("window_days").filter(|w| !w.is_null()) {
            None => None,
            Some(w) => Some(
                w.as_i64()
                    .filter(|d| (1..=3650).contains(d))
                    .and_then(|d| i32::try_from(d).ok())
                    .ok_or_else(|| bad("window_days: a whole number from 1 to 3650"))?,
            ),
        };
        let value_type = match aggregate.as_str() {
            "first" | "last" => match text("type").unwrap_or("text") {
                "number" => "number",
                "text" => "text",
                _ => return Err(bad("type: number or text")),
            },
            _ => {
                if object.get("type").is_some_and(|t| t != "number") {
                    return Err(bad(format!("{aggregate} always gives a number")));
                }
                "number"
            }
        };
        let description = match object.get("description").filter(|d| !d.is_null()) {
            None => None,
            Some(d) => Some(
                d.as_str()
                    .filter(|d| d.chars().count() <= 256)
                    .ok_or_else(|| bad("description: text of at most 256 characters"))?
                    .to_owned(),
            ),
        };
        let live = match object.get("live").filter(|l| !l.is_null()) {
            None => false,
            Some(l) => l.as_bool().ok_or_else(|| bad("live: true or false"))?,
        };
        Ok(Self {
            event_kind,
            aggregate,
            field,
            window_days,
            value_type,
            description,
            live,
        })
    }

    /// Whether a profile with no matching event has 0 (true) or no value (false).
    #[must_use]
    pub fn zero_when_empty(&self) -> bool {
        matches!(self.aggregate.as_str(), "count" | "sum" | "distinct_count")
    }

    /// The JSON stored and shown.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "event_kind": self.event_kind, "aggregate": self.aggregate, "field": self.field,
            "window_days": self.window_days, "type": self.value_type, "description": self.description,
            "live": self.live,
        })
    }

    /// The SQL that gives `(profile_id, value)` for this trait. `$1` workspace, `$2` event kind,
    /// `$3` the property name, `$4` the window in days (null for all time), `$5` a number pattern.
    fn select(&self, only_profiles: &str) -> String {
        let window = "($3::text IS NOT NULL AND $5::text IS NOT NULL AND ($4::int IS NULL OR e.ts >= now() - make_interval(days => $4::int)))";
        let number = "CASE WHEN e.properties ->> $3 ~ $5 THEN (e.properties ->> $3)::numeric END";
        let base = "FROM {s}.customer_events e WHERE e.workspace = $1 AND e.kind = $2";
        match self.aggregate.as_str() {
            "count" => format!(
                "SELECT e.profile_id, to_jsonb(count(*)::numeric) AS v {base} AND {window} {only_profiles} GROUP BY e.profile_id"
            ),
            "sum" => format!(
                "SELECT e.profile_id, to_jsonb(coalesce(sum({number}), 0)) AS v {base} AND {window} {only_profiles} GROUP BY e.profile_id"
            ),
            "min" | "max" => format!(
                "SELECT e.profile_id, to_jsonb({}({number})) AS v {base} AND {window} {only_profiles} GROUP BY e.profile_id HAVING {}({number}) IS NOT NULL",
                self.aggregate, self.aggregate
            ),
            "distinct_count" => format!(
                "SELECT e.profile_id, to_jsonb(count(DISTINCT e.properties ->> $3)::numeric) AS v {base} AND {window} {only_profiles} AND e.properties ->> $3 IS NOT NULL GROUP BY e.profile_id"
            ),
            first_or_last => {
                let order = if first_or_last == "first" {
                    "ASC"
                } else {
                    "DESC"
                };
                let value = if self.value_type == "number" {
                    format!("to_jsonb({number})")
                } else {
                    "to_jsonb(e.properties ->> $3)".to_owned()
                };
                format!(
                    "SELECT DISTINCT ON (e.profile_id) e.profile_id, {value} AS v {base} AND {window} {only_profiles} AND e.properties ->> $3 IS NOT NULL {}ORDER BY e.profile_id, e.ts {order}, e.event_id",
                    if self.value_type == "number" {
                        "AND e.properties ->> $3 ~ $5 "
                    } else {
                        ""
                    }
                )
            }
        }
    }
}

/// A stored trait as the API shows it.
fn view(r: &postgres::Row) -> Value {
    let created: DateTime<Utc> = r.get(5);
    let updated: DateTime<Utc> = r.get(6);
    let computed: Option<DateTime<Utc>> = r.get(7);
    json!({
        "name": r.get::<_, String>(0),
        "definition": r.get::<_, Value>(1),
        "version": r.get::<_, i32>(2),
        "created_by": r.get::<_, String>(4),
        "created_at": created.to_rfc3339(),
        "updated_at": updated.to_rfc3339(),
        "last_computed_at": computed.map(|t| t.to_rfc3339()),
        "last_profiles": r.get::<_, Option<i64>>(8),
        "last_error": r.get::<_, Option<String>>(9),
    })
}

const COLUMNS: &str = "name, definition, version, workspace, created_by, created_at, updated_at, last_computed_at, last_profiles, last_error";

impl Control {
    /// Saves a trait and the custom attribute that holds its values. Changing the definition of
    /// an existing trait raises its version; its stored values stay until the next compute.
    ///
    /// # Errors
    /// `PLAT-TRAIT-001` for a bad name or definition, a changed value type, or too many traits.
    pub fn put_trait(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        document: &Value,
    ) -> Result<(Value, bool), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !valid_custom_name(name) || name.starts_with("xp_") {
            return Err(bad(
                "name: x_ then lower-case letters, digits or _, at most 48 characters (a trait is never personal data)",
            ));
        }
        let definition = Definition::parse(document)?;
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("save trait", &e);
        let existing = self
            .client
            .query_opt(
                &format!(
                    "SELECT definition FROM {s}.customer_traits WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name],
            )
            .map_err(db)?;
        if let Some(r) = &existing {
            let before = Definition::parse(&r.get::<_, Value>(0))?;
            if before.value_type != definition.value_type {
                return Err(bad(format!(
                    "{name} holds {} values; its type cannot change",
                    before.value_type
                )));
            }
        } else {
            let count: i64 = self
                .client
                .query_one(
                    &format!("SELECT count(*) FROM {s}.customer_traits WHERE workspace = $1"),
                    &[&workspace],
                )
                .map_err(db)?
                .get(0);
            if count >= MAX_TRAITS {
                return Err(bad(format!("at most {MAX_TRAITS} traits per workspace")));
            }
        }
        // The attribute that holds the value. A name already used by something that is not a
        // trait of the same type is refused by the attribute rules.
        self.define_custom_attribute(
            workspace,
            actor,
            name,
            definition.value_type,
            definition.description.as_deref(),
        )?;
        let stored = definition.view();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.customer_traits (workspace, name, definition, created_by)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (workspace, name) DO UPDATE
                       SET definition = $3, version = {s}.customer_traits.version + 1, updated_at = now()"
                ),
                &[&workspace, &name, &stored, &actor],
            )
            .map_err(db)?;
        let saved = self.get_trait(workspace, name)?;
        Ok((saved, existing.is_none()))
    }

    /// One trait.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when it is not defined.
    pub fn get_trait(&mut self, workspace: &str, name: &str) -> Result<Value, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.customer_traits WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("read trait", &e))?
            .map(|r| view(&r))
            .ok_or_else(|| {
                Diagnostic::invalid("trait", format!("{name} is not defined in {workspace}"))
                    .with_code("PLAT-CTL-003")
            })
    }

    /// All traits of a workspace.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn list_traits(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        self.scope(workspace)?;
        let s = self.s().to_owned();
        Ok(self
            .client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.customer_traits WHERE workspace = $1 ORDER BY name"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("list traits", &e))?
            .iter()
            .map(view)
            .collect())
    }

    fn stored_definition(&mut self, workspace: &str, name: &str) -> Result<Definition, Diagnostic> {
        let value = self.get_trait(workspace, name)?;
        Definition::parse(&value["definition"])
    }

    /// The values the trait would have for up to `limit` profiles, without storing anything.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when it is not defined; a database diagnostic.
    pub fn preview_trait(
        &mut self,
        workspace: &str,
        name: &str,
        limit: i64,
    ) -> Result<Value, Diagnostic> {
        let definition = self.stored_definition(workspace, name)?;
        let limit = limit.clamp(1, 50);
        let s = self.s().to_owned();
        let sql = format!(
            "SELECT profile_id, v FROM ({}) t ORDER BY profile_id LIMIT {limit}",
            definition.select("").replace("{s}", &s)
        );
        let rows = self
            .client
            .query(
                &sql,
                &[
                    &workspace,
                    &definition.event_kind,
                    &definition.field.clone().unwrap_or_default(),
                    &definition.window_days,
                    &NUMBER_PATTERN,
                ],
            )
            .map_err(|e| db_error("preview trait", &e))?;
        let sample: Vec<Value> = rows
            .iter()
            .map(|r| json!({ "profile_id": r.get::<_, String>(0), "value": r.get::<_, Value>(1) }))
            .collect();
        Ok(json!({ "name": name, "sample": sample, "stored": false }))
    }

    /// Works out the trait for every profile and stores it. A profile that has the attribute but
    /// no longer has a matching event gets 0 (count, sum, distinct count) or loses the value.
    /// Returns the number of profiles that hold a value afterwards and the number whose value
    /// changed.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when it is not defined; a database diagnostic (also kept as the trait's
    /// `last_error`).
    pub fn compute_trait(&mut self, workspace: &str, name: &str) -> Result<Value, Diagnostic> {
        let definition = self.stored_definition(workspace, name)?;
        let s = self.s().to_owned();
        let field = definition.field.clone().unwrap_or_default();
        let params: [&(dyn postgres::types::ToSql + Sync); 5] = [
            &workspace,
            &definition.event_kind,
            &field,
            &definition.window_days,
            &NUMBER_PATTERN,
        ];
        let select = definition.select("").replace("{s}", &s);
        let outcome = (|| -> Result<(i64, i64), postgres::Error> {
            let mut tx = self.client.transaction()?;
            let set = tx.execute(
                &format!(
                    "WITH agg AS ({select})
                     UPDATE {s}.customer_profiles p
                        SET attributes = jsonb_set(p.attributes, ARRAY['{name}'], agg.v),
                            version = p.version + 1, updated_at = now()
                       FROM agg
                      WHERE p.workspace = $1 AND p.profile_id = agg.profile_id
                        AND p.attributes -> '{name}' IS DISTINCT FROM agg.v"
                ),
                &params,
            )?;
            // Profiles that hold a value but no longer have a matching event.
            let rest = if definition.zero_when_empty() {
                "SET attributes = jsonb_set(p.attributes, ARRAY['{name}'], '0'::jsonb)"
            } else {
                "SET attributes = p.attributes - '{name}'"
            }
            .replace("{name}", name);
            let cleared = tx.execute(
                &format!(
                    "WITH agg AS ({select})
                     UPDATE {s}.customer_profiles p {rest}, version = p.version + 1, updated_at = now()
                      WHERE p.workspace = $1 AND jsonb_exists(p.attributes, '{name}')
                        {zero_guard}
                        AND NOT EXISTS (SELECT 1 FROM agg WHERE agg.profile_id = p.profile_id)",
                    zero_guard = if definition.zero_when_empty() {
                        format!("AND p.attributes -> '{name}' IS DISTINCT FROM '0'::jsonb")
                    } else {
                        String::new()
                    }
                ),
                &params,
            )?;
            tx.commit()?;
            Ok((
                i64::try_from(set).unwrap_or(i64::MAX),
                i64::try_from(cleared).unwrap_or(i64::MAX),
            ))
        })();
        match outcome {
            Ok((changed, cleared)) => {
                let holding: i64 = self
                    .client
                    .query_one(
                        &format!("SELECT count(*) FROM {s}.customer_profiles WHERE workspace = $1 AND jsonb_exists(attributes, $2)"),
                        &[&workspace, &name],
                    )
                    .map_err(|e| db_error("count trait", &e))?
                    .get(0);
                self.client
                    .execute(
                        &format!("UPDATE {s}.customer_traits SET last_computed_at = now(), last_profiles = $3, last_error = NULL WHERE workspace = $1 AND name = $2"),
                        &[&workspace, &name, &holding],
                    )
                    .map_err(|e| db_error("save trait run", &e))?;
                Ok(
                    json!({ "name": name, "profiles_with_value": holding, "changed": changed + cleared }),
                )
            }
            Err(error) => {
                let diagnostic = db_error("compute trait", &error);
                let _ = self.scope(workspace);
                let _ = self.client.execute(
                    &format!("UPDATE {s}.customer_traits SET last_error = $3 WHERE workspace = $1 AND name = $2"),
                    &[&workspace, &name, &diagnostic.message],
                );
                Err(diagnostic)
            }
        }
    }

    /// Brings the `live` traits up to date for the profiles that just received events of the
    /// given kinds (E27-3). Only those profiles are read. A trait that fails keeps the reason in
    /// `last_error` and the others still run; the events are already stored, so a failure here
    /// never loses one. Returns how many profile values changed.
    ///
    /// A window that moves with the clock is not handled here (nothing arrives when an event
    /// ages out); the scheduled refresh does that.
    pub fn refresh_live_traits(
        &mut self,
        workspace: &str,
        profile_ids: &[&str],
        kinds: &[&str],
    ) -> u64 {
        let Ok(all) = self.list_traits(workspace) else {
            return 0;
        };
        let s = self.s().to_owned();
        let ids: Vec<String> = profile_ids.iter().map(|p| (*p).to_owned()).collect();
        let mut changed = 0u64;
        for t in all {
            let (Some(name), Ok(definition)) = (
                t["name"].as_str().map(str::to_owned),
                Definition::parse(&t["definition"]),
            ) else {
                continue;
            };
            if !definition.live || !kinds.contains(&definition.event_kind.as_str()) {
                continue;
            }
            let field = definition.field.clone().unwrap_or_default();
            let select = definition
                .select("AND e.profile_id = ANY($6::text[])")
                .replace("{s}", &s);
            let result = self.client.execute(
                &format!(
                    "WITH agg AS ({select})
                     UPDATE {s}.customer_profiles p
                        SET attributes = jsonb_set(p.attributes, ARRAY['{name}'], agg.v),
                            version = p.version + 1, updated_at = now()
                       FROM agg
                      WHERE p.workspace = $1 AND p.profile_id = agg.profile_id
                        AND p.attributes -> '{name}' IS DISTINCT FROM agg.v"
                ),
                &[
                    &workspace,
                    &definition.event_kind,
                    &field,
                    &definition.window_days,
                    &NUMBER_PATTERN,
                    &ids,
                ],
            );
            match result {
                Ok(n) => changed += n,
                Err(e) => {
                    let diagnostic = db_error("update live trait", &e);
                    let _ = self.client.execute(
                        &format!("UPDATE {s}.customer_traits SET last_error = $3 WHERE workspace = $1 AND name = $2"),
                        &[&workspace, &name, &diagnostic.message],
                    );
                }
            }
        }
        changed
    }

    /// Removes the definition: the value stops being recomputed. The attribute and the values on
    /// profiles stay (remove the attribute separately once nothing uses it).
    ///
    /// # Errors
    /// `PLAT-CTL-003` when it is not defined.
    pub fn delete_trait(&mut self, workspace: &str, name: &str) -> Result<(), Diagnostic> {
        self.get_trait(workspace, name)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("DELETE FROM {s}.customer_traits WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("delete trait", &e))?;
        Ok(())
    }
}
