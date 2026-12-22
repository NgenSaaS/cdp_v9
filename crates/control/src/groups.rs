//! Groups above the person (E33-1): accounts (the contacts of one company) and households.
//!
//! A workspace names, for each kind, the profile attribute that says which group a person
//! belongs to (for an account, a custom attribute such as `x_company_id`). Groups are then read
//! straight from the profiles: nothing is copied, so a person who moves company moves group at
//! once. The attribute must be an open one: a group key is shown in the API and the console, so a
//! personal attribute (email, address, an `xp_` attribute) is refused.

use crate::customers::{Class, field_of, valid_workspace};
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The kinds of group a workspace can define.
pub const KINDS: [&str; 2] = ["account", "household"];

/// The most groups or members one call returns.
pub const MAX_PAGE: i64 = 500;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("group", message).with_code("PLAT-GRP-001")
}

fn check_kind(kind: &str) -> Result<(), Diagnostic> {
    if KINDS.contains(&kind) {
        Ok(())
    } else {
        Err(bad(format!("kind: one of {}", KINDS.join(", "))))
    }
}

impl Control {
    fn group_scope(&mut self, workspace: &str) -> Result<String, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        Ok(self.s().to_owned())
    }

    /// Sets the attribute that groups people into `kind`.
    ///
    /// # Errors
    /// `PLAT-GRP-001` for an unknown kind, an unknown attribute or a personal one.
    pub fn put_group_kind(
        &mut self,
        workspace: &str,
        kind: &str,
        attribute: &str,
        actor: &str,
    ) -> Result<(), Diagnostic> {
        check_kind(kind)?;
        let s = self.group_scope(workspace)?;
        match field_of(attribute) {
            None => {
                return Err(bad(format!(
                    "attribute '{attribute}': not an attribute of this workspace"
                )));
            }
            Some((_, Class::Pii)) => {
                return Err(bad(format!(
                    "attribute '{attribute}': personal data cannot be a group key; use an open attribute"
                )));
            }
            Some(_) => {}
        }
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.group_kinds (workspace, kind, attribute, updated_by)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (workspace, kind) DO UPDATE
                       SET attribute = $3, updated_by = $4, updated_at = now()"
                ),
                &[&workspace, &kind, &attribute, &actor],
            )
            .map_err(|e| db_error("save group kind", &e))?;
        Ok(())
    }

    /// Stops grouping by `kind`. Returns whether it was set.
    ///
    /// # Errors
    /// `PLAT-GRP-001` for an unknown kind; a database diagnostic.
    pub fn remove_group_kind(&mut self, workspace: &str, kind: &str) -> Result<bool, Diagnostic> {
        check_kind(kind)?;
        let s = self.group_scope(workspace)?;
        let n = self
            .client
            .execute(
                &format!("DELETE FROM {s}.group_kinds WHERE workspace = $1 AND kind = $2"),
                &[&workspace, &kind],
            )
            .map_err(|e| db_error("remove group kind", &e))?;
        Ok(n > 0)
    }

    fn group_attribute(
        &mut self,
        s: &str,
        workspace: &str,
        kind: &str,
    ) -> Result<String, Diagnostic> {
        self.client
            .query_opt(
                &format!(
                    "SELECT attribute FROM {s}.group_kinds WHERE workspace = $1 AND kind = $2"
                ),
                &[&workspace, &kind],
            )
            .map_err(|e| db_error("read group kind", &e))?
            .map(|r| r.get(0))
            .ok_or_else(|| bad(format!("no attribute is set for '{kind}'")))
    }

    /// The kinds that are set, with how many groups and grouped people each has.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn group_kinds(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        let s = self.group_scope(workspace)?;
        let rows = self
            .client
            .query(
                &format!("SELECT kind, attribute, updated_by, updated_at FROM {s}.group_kinds WHERE workspace = $1 ORDER BY kind"),
                &[&workspace],
            )
            .map_err(|e| db_error("list group kinds", &e))?;
        let mut out = Vec::new();
        for r in rows {
            let (kind, attribute): (String, String) = (r.get(0), r.get(1));
            let at: DateTime<Utc> = r.get(3);
            let c = self
                .client
                .query_one(
                    &format!(
                        "SELECT count(DISTINCT attributes ->> $2), count(*) FROM {s}.customer_profiles
                         WHERE workspace = $1 AND attributes ->> $2 IS NOT NULL AND attributes ->> $2 <> ''"
                    ),
                    &[&workspace, &attribute],
                )
                .map_err(|e| db_error("count groups", &e))?;
            out.push(json!({
                "kind": kind, "attribute": attribute, "updated_by": r.get::<_, String>(2),
                "updated_at": at.to_rfc3339(),
                "groups": c.get::<_, i64>(0), "people": c.get::<_, i64>(1),
            }));
        }
        Ok(out)
    }

    /// The largest groups of a kind: key and size.
    ///
    /// # Errors
    /// `PLAT-GRP-001` when the kind is not set; a database diagnostic.
    pub fn groups(
        &mut self,
        workspace: &str,
        kind: &str,
        limit: i64,
    ) -> Result<Vec<Value>, Diagnostic> {
        check_kind(kind)?;
        let s = self.group_scope(workspace)?;
        let attribute = self.group_attribute(&s, workspace, kind)?;
        let limit = limit.clamp(1, MAX_PAGE);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT attributes ->> $2 AS k, count(*) FROM {s}.customer_profiles
                     WHERE workspace = $1 AND attributes ->> $2 IS NOT NULL AND attributes ->> $2 <> ''
                     GROUP BY k ORDER BY count(*) DESC, k LIMIT $3"
                ),
                &[&workspace, &attribute, &limit],
            )
            .map_err(|e| db_error("list groups", &e))?;
        Ok(rows
            .iter()
            .map(|r| json!({ "key": r.get::<_, String>(0), "size": r.get::<_, i64>(1) }))
            .collect())
    }

    /// The people in one group, by profile id (never their attributes).
    ///
    /// # Errors
    /// `PLAT-GRP-001` when the kind is not set; a database diagnostic.
    pub fn group_members(
        &mut self,
        workspace: &str,
        kind: &str,
        key: &str,
        limit: i64,
    ) -> Result<Vec<String>, Diagnostic> {
        check_kind(kind)?;
        let s = self.group_scope(workspace)?;
        let attribute = self.group_attribute(&s, workspace, kind)?;
        let limit = limit.clamp(1, MAX_PAGE);
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT profile_id FROM {s}.customer_profiles
                     WHERE workspace = $1 AND attributes ->> $2 = $3 ORDER BY profile_id LIMIT $4"
                ),
                &[&workspace, &attribute, &key, &limit],
            )
            .map_err(|e| db_error("list group members", &e))?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// The groups one person belongs to, with each group's size.
    ///
    /// # Errors
    /// A bad workspace; a database diagnostic.
    pub fn groups_of(
        &mut self,
        workspace: &str,
        profile_id: &str,
    ) -> Result<Vec<Value>, Diagnostic> {
        let s = self.group_scope(workspace)?;
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT g.kind, g.attribute, p.attributes ->> g.attribute,
                            (SELECT count(*) FROM {s}.customer_profiles q
                              WHERE q.workspace = g.workspace AND q.attributes ->> g.attribute = p.attributes ->> g.attribute)
                     FROM {s}.group_kinds g JOIN {s}.customer_profiles p
                       ON p.workspace = g.workspace AND p.profile_id = $2
                     WHERE g.workspace = $1 AND coalesce(p.attributes ->> g.attribute, '') <> ''
                     ORDER BY g.kind"
                ),
                &[&workspace, &profile_id],
            )
            .map_err(|e| db_error("groups of a person", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                json!({ "kind": r.get::<_, String>(0), "attribute": r.get::<_, String>(1),
                "key": r.get::<_, String>(2), "size": r.get::<_, i64>(3) })
            })
            .collect())
    }
}
