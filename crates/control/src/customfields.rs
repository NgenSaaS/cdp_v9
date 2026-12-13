//! Custom customer attributes (E20-7): a workspace adds its own typed,
//! classified attributes to the customer model.
//!
//! * A name is `x_` + lower-case letters, digits or `_` for an ordinary
//!   attribute, or `xp_` + the same for **personal data**. The class is part
//!   of the name, so every place that masks or restricts personal data (the
//!   API, exports, the explorer, segment filters) treats it correctly without
//!   looking anything up, and a custom attribute can never be silently
//!   downgraded.
//! * The type is `text`, `number`, `bool` or `date`, and cannot change once
//!   defined, so stored values stay valid. Redefining with the same type only
//!   changes the description.
//! * Definitions can be added but not removed here: removing one would leave
//!   values nobody can read or validate. At most [`MAX_CUSTOM`] per workspace.
//! * The built-in model and its published schema are unchanged. Custom
//!   attributes can be written through the profile API, shown and filtered in
//!   the explorer and used in segments; they cannot yet be mapped from a data
//!   source (a mapping accepts only the built-in model).

use crate::customers::{Class, Kind, class_of, valid_workspace};
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};

pub const MAX_CUSTOM: i64 = 50;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("customer", message).with_code("PLAT-CUST-001")
}

/// The kind a stored type name stands for.
#[must_use]
pub fn kind_named(name: &str) -> Option<Kind> {
    match name {
        "text" => Some(Kind::Text),
        "number" => Some(Kind::Number),
        "bool" => Some(Kind::Bool),
        "date" => Some(Kind::Date),
        _ => None,
    }
}

/// Whether `name` is a usable custom attribute name.
#[must_use]
pub fn valid_custom_name(name: &str) -> bool {
    let rest = name
        .strip_prefix("xp_")
        .or_else(|| name.strip_prefix("x_"))
        .unwrap_or("");
    !rest.is_empty()
        && name.len() <= 48
        && rest
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

impl Control {
    /// Defines a custom attribute, or updates the description of one that
    /// has the same type. Returns the definition and whether it is new.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for a bad name or type, a changed type, or too many
    /// attributes.
    pub fn define_custom_attribute(
        &mut self,
        workspace: &str,
        actor: &str,
        name: &str,
        kind: &str,
        description: Option<&str>,
    ) -> Result<(Value, bool), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !valid_custom_name(name) {
            return Err(bad(
                "name: x_ (or xp_ for personal data) then lower-case letters, digits or _, at most 48 characters",
            ));
        }
        if kind_named(kind).is_none() {
            return Err(bad("type: text, number, bool or date"));
        }
        if description.is_some_and(|d| d.chars().count() > 256) {
            return Err(bad("description: at most 256 characters"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("define custom attribute", &e);
        let existing = self
            .client
            .query_opt(
                &format!(
                    "SELECT kind FROM {s}.custom_attributes WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name],
            )
            .map_err(db)?;
        if let Some(r) = &existing {
            let was: String = r.get(0);
            if was != kind {
                return Err(bad(format!(
                    "{name} is already defined as {was}; a type cannot change once values may be stored"
                )));
            }
        } else {
            let count: i64 = self
                .client
                .query_one(
                    &format!("SELECT count(*) FROM {s}.custom_attributes WHERE workspace = $1"),
                    &[&workspace],
                )
                .map_err(db)?
                .get(0);
            if count >= MAX_CUSTOM {
                return Err(bad(format!(
                    "at most {MAX_CUSTOM} custom attributes per workspace"
                )));
            }
        }
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.custom_attributes (workspace, name, kind, description, created_by)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (workspace, name) DO UPDATE SET description = EXCLUDED.description"
                ),
                &[&workspace, &name, &kind, &description, &actor],
            )
            .map_err(db)?;
        self.scope(workspace)?;
        Ok((view(name, kind, description), existing.is_none()))
    }

    /// Removes a custom attribute, only when nothing uses it: no profile or source record
    /// holds a value, no segment, saved search, mapping or survivorship or source rule names
    /// it, and it has no index. There is no rename (decision 9): define a new attribute,
    /// move the data, then remove the old one.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when it is not defined; `PLAT-CUST-002` listing what still uses it.
    pub fn remove_custom_attribute(
        &mut self,
        workspace: &str,
        name: &str,
    ) -> Result<(), Vec<Diagnostic>> {
        let fail = |d: Diagnostic| vec![d];
        if !valid_workspace(workspace) || !valid_custom_name(name) {
            return Err(fail(bad("workspace or attribute name is not valid")));
        }
        self.scope(workspace).map_err(fail)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| vec![db_error("remove custom attribute", &e)];
        let defined = self
            .client
            .query_opt(
                &format!("SELECT 1 FROM {s}.custom_attributes WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(db)?;
        if defined.is_none() {
            return Err(fail(
                Diagnostic::invalid("attribute", format!("{name} is not defined in {workspace}"))
                    .with_code("PLAT-CTL-003"),
            ));
        }
        let quoted = format!("\"{name}\"");
        let mut users: Vec<String> = Vec::new();
        for (table, what) in [
            ("customer_profiles", "profiles that hold a value"),
            ("customer_records", "source records that hold a value"),
        ] {
            let n: i64 = self
                .client
                .query_one(
                    &format!("SELECT count(*) FROM {s}.{table} WHERE workspace = $1 AND jsonb_exists(attributes, $2)"),
                    &[&workspace, &name],
                )
                .map_err(db)?
                .get(0);
            if n > 0 {
                users.push(format!("{n} {what}"));
            }
        }
        for (table, what) in [
            ("segment_versions", "segment versions"),
            ("saved_searches", "saved searches"),
            ("customer_mappings", "source mappings"),
            ("survivorship_rules", "survivorship rules"),
            ("source_rules", "source rules"),
        ] {
            let n: i64 = self
                .client
                .query_one(
                    &format!("SELECT count(*) FROM {s}.{table} t WHERE t.workspace = $1 AND position($2 in to_jsonb(t)::text) > 0"),
                    &[&workspace, &quoted],
                )
                .map_err(db)?
                .get(0);
            if n > 0 {
                users.push(format!("{n} {what}"));
            }
        }
        if crate::customers::is_indexed(name) {
            users.push("an index".to_owned());
        }
        if !users.is_empty() {
            return Err(fail(
                Diagnostic::invalid(
                    "attribute",
                    format!("{name} is still used by {}", users.join(", ")),
                )
                .with_code("PLAT-CUST-002"),
            ));
        }
        self.client
            .execute(
                &format!("DELETE FROM {s}.custom_attributes WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(db)?;
        self.scope(workspace).map_err(fail)?;
        Ok(())
    }

    /// The names and types of the workspace's custom attributes, for checking
    /// a mapping or a row against the workspace's own model.
    ///
    /// # Errors
    /// A bad workspace name; a database diagnostic.
    pub fn custom_kinds(&mut self, workspace: &str) -> Result<Vec<(String, Kind)>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        Ok(crate::customers::custom_fields())
    }

    /// The workspace's custom attributes.
    ///
    /// # Errors
    /// A bad workspace name; a database diagnostic.
    pub fn custom_attributes(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT name, kind, description FROM {s}.custom_attributes WHERE workspace = $1 ORDER BY name"),
                &[&workspace],
            )
            .map_err(|e| db_error("list custom attributes", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                view(
                    &r.get::<_, String>(0),
                    &r.get::<_, String>(1),
                    r.get::<_, Option<String>>(2).as_deref(),
                )
            })
            .collect())
    }
}

fn view(name: &str, kind: &str, description: Option<&str>) -> Value {
    json!({
        "name": name, "type": kind, "custom": true, "description": description,
        "classification": if class_of(name) == Class::Pii { "pii" } else { "open" },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_carry_their_class_and_stay_plain() {
        assert!(valid_custom_name("x_shoe_size"));
        assert!(valid_custom_name("xp_passport"));
        for bad in [
            "shoe",
            "x_",
            "xp_",
            "x_Big",
            "x_a-b",
            "x_a'b",
            "x_é",
            &format!("x_{}", "a".repeat(48)),
        ] {
            assert!(!valid_custom_name(bad), "{bad}");
        }
        assert_eq!(class_of("xp_passport"), Class::Pii);
        assert_eq!(class_of("x_shoe_size"), Class::Open);
        assert_eq!(class_of("email"), Class::Pii);
    }
}
