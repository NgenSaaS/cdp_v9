//! A client's people and groups, as its identity provider provisions them over SCIM 2.0 (E39-6).
//!
//! Once a client has a SCIM token, its directory decides who may sign in: a token from the
//! client's provider is refused unless its person is provisioned and active, and the person's
//! SCIM groups, mapped through the client's role map, give the role. Without a SCIM token the
//! client's sign-in works from the token alone, as before.

use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("scim", message).with_code("PLAT-SCIM-400")
}

/// A provisioned person.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScimUser {
    pub id: String,
    pub user_name: String,
    pub external_id: Option<String>,
    pub display_name: Option<String>,
    pub active: bool,
    pub emails: Value,
    pub groups: Vec<(String, String)>,
    pub created: DateTime<Utc>,
    pub modified: DateTime<Utc>,
}

/// A provisioned group, with its members' ids and user names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScimGroup {
    pub id: String,
    pub display_name: String,
    pub external_id: Option<String>,
    pub members: Vec<(String, String)>,
    pub created: DateTime<Utc>,
    pub modified: DateTime<Utc>,
}

/// What a person may do, by the directory: `None` when the client has no SCIM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Standing {
    NotProvisioned,
    Inactive,
    Active { groups: Vec<String> },
}

fn text(v: &Value) -> Option<String> {
    v.as_str()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
}

/// The fields of a User document that the directory keeps.
#[derive(Clone, Debug, Default)]
pub struct UserFields {
    pub user_name: String,
    pub external_id: Option<String>,
    pub display_name: Option<String>,
    pub active: bool,
    pub emails: Value,
}

impl UserFields {
    /// Reads a SCIM User document (create or replace).
    ///
    /// # Errors
    /// `PLAT-SCIM-400` without a `userName`.
    pub fn parse(document: &Value) -> Result<Self, Diagnostic> {
        let user_name =
            text(&document["userName"]).ok_or_else(|| invalid("userName is required"))?;
        if user_name.chars().count() > 256 {
            return Err(invalid("userName: at most 256 characters"));
        }
        let display_name = text(&document["displayName"]).or_else(|| {
            let name = &document["name"];
            text(&name["formatted"]).or_else(|| {
                let parts: Vec<String> = [&name["givenName"], &name["familyName"]]
                    .into_iter()
                    .filter_map(text)
                    .collect();
                (!parts.is_empty()).then(|| parts.join(" "))
            })
        });
        Ok(Self {
            user_name,
            external_id: text(&document["externalId"]),
            display_name,
            active: flag(&document["active"]).unwrap_or(true),
            emails: document
                .get("emails")
                .cloned()
                .filter(Value::is_array)
                .unwrap_or(json!([])),
        })
    }
}

/// A boolean as providers send it: `true`, or the text `"True"` (Entra ID).
#[must_use]
pub fn flag(v: &Value) -> Option<bool> {
    match v {
        Value::Bool(b) => Some(*b),
        Value::String(s) if s.eq_ignore_ascii_case("true") => Some(true),
        Value::String(s) if s.eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    }
}

impl Control {
    /// Sets the client's SCIM token (its hash), turning provisioning on.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn set_scim_token(
        &mut self,
        workspace: &str,
        hash: &str,
        by: &str,
    ) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.scim_tokens (workspace, token_hash, created_by) VALUES ($1, $2, $3)
                     ON CONFLICT (workspace) DO UPDATE SET token_hash = EXCLUDED.token_hash,
                         created_by = EXCLUDED.created_by, created_at = now()"
                ),
                &[&workspace, &hash, &by],
            )
            .map_err(|e| db_error("scim", &e))?;
        Ok(())
    }

    /// Removes the client's SCIM token: sign-in works from tokens alone again. The directory is
    /// kept, for a token set later.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn delete_scim_token(&mut self, workspace: &str) -> Result<bool, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("DELETE FROM {s}.scim_tokens WHERE workspace = $1"),
                &[&workspace],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("scim", &e))
    }

    /// The active client whose SCIM token has this hash.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn scim_workspace(&mut self, hash: &str) -> Result<Option<String>, Diagnostic> {
        let s = self.s().to_owned();
        Ok(self
            .client
            .query_opt(
                &format!(
                    "SELECT t.workspace FROM {s}.scim_tokens t JOIN {s}.customer_accounts a ON a.id = t.workspace
                     WHERE t.token_hash = $1 AND a.status = 'active'"
                ),
                &[&hash],
            )
            .map_err(|e| db_error("scim", &e))?
            .map(|r| r.get(0)))
    }

    /// Whether `user_name` may sign in to `workspace` by its directory; `None` without SCIM.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn scim_standing(
        &mut self,
        workspace: &str,
        user_name: &str,
    ) -> Result<Option<Standing>, Diagnostic> {
        let s = self.s().to_owned();
        let on = self
            .client
            .query_opt(
                &format!("SELECT 1 FROM {s}.scim_tokens WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(|e| db_error("scim", &e))?
            .is_some();
        if !on {
            return Ok(None);
        }
        let Some(user) = self.scim_user_named(workspace, user_name)? else {
            return Ok(Some(Standing::NotProvisioned));
        };
        Ok(Some(if user.active {
            Standing::Active {
                groups: user.groups.into_iter().map(|(_, name)| name).collect(),
            }
        } else {
            Standing::Inactive
        }))
    }

    fn scim_user_named(
        &mut self,
        workspace: &str,
        user_name: &str,
    ) -> Result<Option<ScimUser>, Diagnostic> {
        let s = self.s().to_owned();
        let id: Option<String> = self
            .client
            .query_opt(
                &format!("SELECT id FROM {s}.scim_users WHERE workspace = $1 AND lower(user_name) = lower($2)"),
                &[&workspace, &user_name],
            )
            .map_err(|e| db_error("scim", &e))?
            .map(|r| r.get(0));
        match id {
            Some(id) => self.scim_user(workspace, &id),
            None => Ok(None),
        }
    }

    /// One person.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn scim_user(&mut self, workspace: &str, id: &str) -> Result<Option<ScimUser>, Diagnostic> {
        let s = self.s().to_owned();
        let Some(r) = self
            .client
            .query_opt(
                &format!(
                    "SELECT id, user_name, external_id, display_name, active, emails, created_at, updated_at
                     FROM {s}.scim_users WHERE workspace = $1 AND id = $2"
                ),
                &[&workspace, &id],
            )
            .map_err(|e| db_error("scim", &e))?
        else {
            return Ok(None);
        };
        let groups = self
            .client
            .query(
                &format!(
                    "SELECT g.id, g.display_name FROM {s}.scim_members m JOIN {s}.scim_groups g
                       ON g.workspace = m.workspace AND g.id = m.group_id
                     WHERE m.workspace = $1 AND m.user_id = $2 ORDER BY g.display_name"
                ),
                &[&workspace, &id],
            )
            .map_err(|e| db_error("scim", &e))?
            .iter()
            .map(|g| (g.get(0), g.get(1)))
            .collect();
        Ok(Some(ScimUser {
            id: r.get(0),
            user_name: r.get(1),
            external_id: r.get(2),
            display_name: r.get(3),
            active: r.get(4),
            emails: r.get(5),
            groups,
            created: r.get(6),
            modified: r.get(7),
        }))
    }

    /// People, oldest first, optionally only `field eq value` (`userName` or `externalId`);
    /// returns the total and one page (`start` from 1).
    ///
    /// # Errors
    /// `PLAT-SCIM-400` for another filter; a database diagnostic.
    pub fn scim_users(
        &mut self,
        workspace: &str,
        filter: Option<(&str, &str)>,
        start: i64,
        count: i64,
    ) -> Result<(i64, Vec<ScimUser>), Diagnostic> {
        let s = self.s().to_owned();
        let condition = match filter.map(|(f, _)| f.to_ascii_lowercase()) {
            None => "TRUE",
            Some(f) if f == "username" => "lower(user_name) = lower($2)",
            Some(f) if f == "externalid" => "external_id = $2",
            Some(f) => return Err(invalid(format!("filtering Users on {f} is not supported"))),
        };
        let value = filter.map_or("", |(_, v)| v).to_owned();
        let ids: Vec<String> = self
            .client
            .query(
                &format!(
                    "SELECT id FROM {s}.scim_users WHERE workspace = $1 AND ($2 = $2) AND {condition} -- $2 is always bound
                     ORDER BY created_at, id"
                ),
                &[&workspace, &value],
            )
            .map_err(|e| db_error("scim", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let total = i64::try_from(ids.len()).unwrap_or(i64::MAX);
        let mut page = Vec::new();
        for id in ids
            .iter()
            .skip(usize::try_from(start.max(1) - 1).unwrap_or(0))
            .take(usize::try_from(count.clamp(0, 1000)).unwrap_or(100))
        {
            if let Some(user) = self.scim_user(workspace, id)? {
                page.push(user);
            }
        }
        Ok((total, page))
    }

    /// Adds a person; `None` when the user name is taken.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn create_scim_user(
        &mut self,
        workspace: &str,
        fields: &UserFields,
    ) -> Result<Option<ScimUser>, Diagnostic> {
        let s = self.s().to_owned();
        let added = self
            .client
            .query_opt(
                &format!(
                    "INSERT INTO {s}.scim_users (workspace, id, user_name, external_id, display_name, active, emails)
                     VALUES ($1, replace(gen_random_uuid()::text, '-', ''), $2, $3, $4, $5, $6)
                     ON CONFLICT DO NOTHING RETURNING id"
                ),
                &[&workspace, &fields.user_name, &fields.external_id, &fields.display_name, &fields.active, &fields.emails],
            )
            .map_err(|e| db_error("scim", &e))?;
        match added {
            Some(row) => self.scim_user(workspace, &row.get::<_, String>(0)),
            None => Ok(None),
        }
    }

    /// Replaces a person's fields; `Ok(None)` when there is no such person, `Err` PLAT-SCIM-409
    /// when the new user name is another person's.
    ///
    /// # Errors
    /// `PLAT-SCIM-409`; a database diagnostic.
    pub fn replace_scim_user(
        &mut self,
        workspace: &str,
        id: &str,
        fields: &UserFields,
    ) -> Result<Option<ScimUser>, Diagnostic> {
        let s = self.s().to_owned();
        let changed = self
            .client
            .execute(
                &format!(
                    "UPDATE {s}.scim_users SET user_name = $3, external_id = $4, display_name = $5, active = $6,
                         emails = $7, updated_at = now()
                     WHERE workspace = $1 AND id = $2"
                ),
                &[&workspace, &id, &fields.user_name, &fields.external_id, &fields.display_name, &fields.active, &fields.emails],
            )
            .map_err(|e| {
                if e.code() == Some(&postgres::error::SqlState::UNIQUE_VIOLATION) {
                    Diagnostic::invalid("scim", "another person has that userName").with_code("PLAT-SCIM-409")
                } else {
                    db_error("scim", &e)
                }
            })?;
        if changed == 0 {
            return Ok(None);
        }
        self.scim_user(workspace, id)
    }

    /// Removes a person (and their group memberships).
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn delete_scim_user(&mut self, workspace: &str, id: &str) -> Result<bool, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("DELETE FROM {s}.scim_users WHERE workspace = $1 AND id = $2"),
                &[&workspace, &id],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("scim", &e))
    }

    /// One group.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn scim_group(
        &mut self,
        workspace: &str,
        id: &str,
    ) -> Result<Option<ScimGroup>, Diagnostic> {
        let s = self.s().to_owned();
        let Some(r) = self
            .client
            .query_opt(
                &format!(
                    "SELECT id, display_name, external_id, created_at, updated_at FROM {s}.scim_groups
                     WHERE workspace = $1 AND id = $2"
                ),
                &[&workspace, &id],
            )
            .map_err(|e| db_error("scim", &e))?
        else {
            return Ok(None);
        };
        let members = self
            .client
            .query(
                &format!(
                    "SELECT u.id, u.user_name FROM {s}.scim_members m JOIN {s}.scim_users u
                       ON u.workspace = m.workspace AND u.id = m.user_id
                     WHERE m.workspace = $1 AND m.group_id = $2 ORDER BY u.user_name"
                ),
                &[&workspace, &id],
            )
            .map_err(|e| db_error("scim", &e))?
            .iter()
            .map(|m| (m.get(0), m.get(1)))
            .collect();
        Ok(Some(ScimGroup {
            id: r.get(0),
            display_name: r.get(1),
            external_id: r.get(2),
            members,
            created: r.get(3),
            modified: r.get(4),
        }))
    }

    /// Groups, oldest first, optionally only `displayName eq value` or `externalId eq value`.
    ///
    /// # Errors
    /// `PLAT-SCIM-400` for another filter; a database diagnostic.
    pub fn scim_groups(
        &mut self,
        workspace: &str,
        filter: Option<(&str, &str)>,
        start: i64,
        count: i64,
    ) -> Result<(i64, Vec<ScimGroup>), Diagnostic> {
        let s = self.s().to_owned();
        let condition = match filter.map(|(f, _)| f.to_ascii_lowercase()) {
            None => "TRUE",
            Some(f) if f == "displayname" => "display_name = $2",
            Some(f) if f == "externalid" => "external_id = $2",
            Some(f) => return Err(invalid(format!("filtering Groups on {f} is not supported"))),
        };
        let value = filter.map_or("", |(_, v)| v).to_owned();
        let ids: Vec<String> = self
            .client
            .query(
                &format!(
                    "SELECT id FROM {s}.scim_groups WHERE workspace = $1 AND ($2 = $2) AND {condition} -- $2 is always bound
                     ORDER BY created_at, id"
                ),
                &[&workspace, &value],
            )
            .map_err(|e| db_error("scim", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let total = i64::try_from(ids.len()).unwrap_or(i64::MAX);
        let mut page = Vec::new();
        for id in ids
            .iter()
            .skip(usize::try_from(start.max(1) - 1).unwrap_or(0))
            .take(usize::try_from(count.clamp(0, 1000)).unwrap_or(100))
        {
            if let Some(group) = self.scim_group(workspace, id)? {
                page.push(group);
            }
        }
        Ok((total, page))
    }

    /// Adds a group with members; `None` when the display name is taken.
    ///
    /// # Errors
    /// `PLAT-SCIM-400` for a member that is not a person of this client; a database diagnostic.
    pub fn create_scim_group(
        &mut self,
        workspace: &str,
        display_name: &str,
        external_id: Option<&str>,
        members: &[String],
    ) -> Result<Option<ScimGroup>, Diagnostic> {
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("scim", &e))?;
        let Some(row) = tx
            .query_opt(
                &format!(
                    "INSERT INTO {s}.scim_groups (workspace, id, display_name, external_id)
                     VALUES ($1, replace(gen_random_uuid()::text, '-', ''), $2, $3)
                     ON CONFLICT DO NOTHING RETURNING id"
                ),
                &[&workspace, &display_name, &external_id],
            )
            .map_err(|e| db_error("scim", &e))?
        else {
            return Ok(None);
        };
        let id: String = row.get(0);
        set_members(&mut tx, &s, workspace, &id, members, true)?;
        tx.commit().map_err(|e| db_error("scim", &e))?;
        self.scim_group(workspace, &id)
    }

    /// Changes a group: a new display name, members to add, members to remove, or a whole new
    /// member list. `Ok(None)` when there is no such group.
    ///
    /// # Errors
    /// `PLAT-SCIM-400` for an unknown member, `PLAT-SCIM-409` for a taken name; a database
    /// diagnostic.
    pub fn change_scim_group(
        &mut self,
        workspace: &str,
        id: &str,
        change: &GroupChange,
    ) -> Result<Option<ScimGroup>, Diagnostic> {
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("scim", &e))?;
        let found = tx
            .execute(
                &format!(
                    "UPDATE {s}.scim_groups SET display_name = coalesce($3, display_name),
                         external_id = coalesce($4, external_id), updated_at = now()
                     WHERE workspace = $1 AND id = $2"
                ),
                &[&workspace, &id, &change.display_name, &change.external_id],
            )
            .map_err(|e| {
                if e.code() == Some(&postgres::error::SqlState::UNIQUE_VIOLATION) {
                    Diagnostic::invalid("scim", "another group has that displayName")
                        .with_code("PLAT-SCIM-409")
                } else {
                    db_error("scim", &e)
                }
            })?;
        if found == 0 {
            return Ok(None);
        }
        if let Some(all) = &change.replace {
            tx.execute(
                &format!("DELETE FROM {s}.scim_members WHERE workspace = $1 AND group_id = $2"),
                &[&workspace, &id],
            )
            .map_err(|e| db_error("scim", &e))?;
            set_members(&mut tx, &s, workspace, id, all, true)?;
        }
        set_members(&mut tx, &s, workspace, id, &change.add, true)?;
        set_members(&mut tx, &s, workspace, id, &change.remove, false)?;
        tx.commit().map_err(|e| db_error("scim", &e))?;
        self.scim_group(workspace, id)
    }

    /// Removes a group.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn delete_scim_group(&mut self, workspace: &str, id: &str) -> Result<bool, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("DELETE FROM {s}.scim_groups WHERE workspace = $1 AND id = $2"),
                &[&workspace, &id],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("scim", &e))
    }
}

/// A change to a group (PATCH or PUT).
#[derive(Clone, Debug, Default)]
pub struct GroupChange {
    pub display_name: Option<String>,
    pub external_id: Option<String>,
    pub replace: Option<Vec<String>>,
    pub add: Vec<String>,
    pub remove: Vec<String>,
}

fn set_members(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    workspace: &str,
    group: &str,
    members: &[String],
    add: bool,
) -> Result<(), Diagnostic> {
    for member in members {
        if add {
            let n = tx
                .execute(
                    &format!(
                        "INSERT INTO {s}.scim_members (workspace, group_id, user_id)
                         SELECT $1, $2, id FROM {s}.scim_users WHERE workspace = $1 AND id = $3
                         ON CONFLICT DO NOTHING"
                    ),
                    &[&workspace, &group, member],
                )
                .map_err(|e| db_error("scim", &e))?;
            if n == 0 {
                let exists = tx
                    .query_opt(
                        &format!("SELECT 1 FROM {s}.scim_users WHERE workspace = $1 AND id = $2"),
                        &[&workspace, member],
                    )
                    .map_err(|e| db_error("scim", &e))?
                    .is_some();
                if !exists {
                    return Err(invalid(format!(
                        "member {member} is not a User of this client"
                    )));
                }
            }
        } else {
            tx.execute(
                &format!("DELETE FROM {s}.scim_members WHERE workspace = $1 AND group_id = $2 AND user_id = $3"),
                &[&workspace, &group, member],
            )
            .map_err(|e| db_error("scim", &e))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_user_document_is_read_as_providers_send_it() {
        let okta = UserFields::parse(&json!({
            "userName": "ada@acme.example",
            "name": {"givenName": "Ada", "familyName": "Lovelace"},
            "emails": [{"value": "ada@acme.example", "primary": true}],
            "active": true,
        }))
        .unwrap();
        assert_eq!(okta.display_name.as_deref(), Some("Ada Lovelace"));
        assert!(okta.active);
        let entra =
            UserFields::parse(&json!({"userName": "b@acme.example", "active": "False"})).unwrap();
        assert!(!entra.active);
        assert!(UserFields::parse(&json!({"displayName": "no user name"})).is_err());
        assert_eq!(flag(&json!("True")), Some(true));
        assert_eq!(flag(&json!(1)), None);
    }
}
