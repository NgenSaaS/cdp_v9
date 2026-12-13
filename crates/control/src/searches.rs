//! Saved searches (E23-3): a customer filter and sort kept under a name.
//!
//! A search is private to its owner until the owner shares it with the
//! workspace. Anyone who can see a search can run it; only its owner (or an
//! admin) can change or remove it. The definition is checked when it is
//! saved, so a stored search always compiles.

use crate::customers::valid_workspace;
use crate::query::{Sort, compile};
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("search", message).with_code("PLAT-QRY-001")
}

/// A stored search.
#[derive(Clone, Debug)]
pub struct SavedSearch {
    pub workspace: String,
    pub name: String,
    pub owner: String,
    pub shared: bool,
    pub description: Option<String>,
    pub definition: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl SavedSearch {
    /// The JSON the API returns.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "name": self.name, "owner": self.owner, "shared": self.shared,
            "description": self.description, "definition": self.definition,
            "folder": self.folder(), "tags": self.tags(),
            "created_at": self.created_at.to_rfc3339(), "updated_at": self.updated_at.to_rfc3339(),
        })
    }

    /// The folder it is filed under, if any (E23-3).
    #[must_use]
    pub fn folder(&self) -> Option<String> {
        self.definition
            .get("folder")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    /// Its tags, in the order given.
    #[must_use]
    pub fn tags(&self) -> Vec<String> {
        self.definition
            .get("tags")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The filter and sort to run.
    ///
    /// # Errors
    /// `PLAT-QRY-001` if the stored sort no longer parses.
    pub fn plan(&self) -> Result<(Option<Value>, Sort), Diagnostic> {
        let filter = self
            .definition
            .get("filter")
            .filter(|f| !f.is_null())
            .cloned();
        Ok((filter, Sort::parse(self.definition.get("sort"))?))
    }
}

const COLUMNS: &str =
    "workspace, name, owner, shared, description, definition, created_at, updated_at";

fn row(r: &postgres::Row) -> SavedSearch {
    SavedSearch {
        workspace: r.get(0),
        name: r.get(1),
        owner: r.get(2),
        shared: r.get(3),
        description: r.get(4),
        definition: r.get(5),
        created_at: r.get(6),
        updated_at: r.get(7),
    }
}

fn label_ok(s: &str) -> bool {
    let n = s.chars().count();
    (1..=64).contains(&n) && !s.chars().any(char::is_control) && s.trim() == s
}

/// Keeps only the parts of a definition a search uses, after checking them.
fn clean(definition: &Value) -> Result<Value, Diagnostic> {
    let obj = definition
        .as_object()
        .ok_or_else(|| bad("definition: expected an object with a filter and a sort"))?;
    if let Some(extra) = obj
        .keys()
        .find(|k| !["filter", "sort", "folder", "tags"].contains(&k.as_str()))
    {
        return Err(bad(format!("definition: unknown key '{extra}'")));
    }
    if let Some(f) = obj.get("folder").filter(|f| !f.is_null()) {
        let ok = f.as_str().is_some_and(label_ok);
        if !ok {
            return Err(bad("folder: 1 to 64 characters, no control characters"));
        }
    }
    if let Some(tags) = obj.get("tags").filter(|f| !f.is_null()) {
        let list = tags
            .as_array()
            .filter(|a| a.len() <= 10 && a.iter().all(|x| x.as_str().is_some_and(label_ok)))
            .ok_or_else(|| bad("tags: a list of at most 10 labels of 1 to 64 characters"))?;
        let mut seen: Vec<&str> = list.iter().filter_map(Value::as_str).collect();
        seen.sort_unstable();
        seen.dedup();
        if seen.len() != list.len() {
            return Err(bad("tags: each tag once"));
        }
    }
    if let Some(f) = obj.get("filter").filter(|f| !f.is_null()) {
        compile(f, false, 2)?;
    }
    Sort::parse(obj.get("sort"))?;
    Ok(definition.clone())
}

impl Control {
    /// Creates or replaces a search. Replacing one needs to be its owner or an admin.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad name, definition or description; `PLAT-API-403`
    /// when the search belongs to someone else; a database diagnostic.
    #[allow(clippy::too_many_arguments)] // the whole record, written once
    pub fn put_search(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        is_admin: bool,
        shared: bool,
        description: Option<&str>,
        definition: &Value,
    ) -> Result<(SavedSearch, bool), Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(name) {
            return Err(bad(
                "workspace and name: lower-case letters, digits, '-' or '_'",
            ));
        }
        if description.is_some_and(|d| d.chars().count() > 512) {
            return Err(bad("description: at most 512 characters"));
        }
        self.scope(workspace)?;
        let definition = clean(definition)?;
        let s = self.s().to_owned();
        let existing = self
            .client
            .query_opt(
                &format!("SELECT owner FROM {s}.saved_searches WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("read search", &e))?;
        let created = existing.is_none();
        if let Some(r) = &existing
            && r.get::<_, String>(0) != actor
            && !is_admin
        {
            return Err(
                Diagnostic::invalid("search", "this search belongs to someone else")
                    .with_code("PLAT-API-403"),
            );
        }
        let owner = existing.map_or_else(|| actor.to_owned(), |r| r.get(0));
        let saved = self
            .client
            .query_one(
                &format!(
                    "INSERT INTO {s}.saved_searches (workspace, name, owner, shared, description, definition)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (workspace, name) DO UPDATE
                       SET shared = $4, description = $5, definition = $6, updated_at = now()
                     RETURNING {COLUMNS}"
                ),
                &[&workspace, &name, &owner, &shared, &description, &definition],
            )
            .map_err(|e| db_error("save search", &e))?;
        Ok((row(&saved), created))
    }

    /// The searches a viewer can see: their own and the shared ones.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace; a database diagnostic.
    pub fn searches(
        &mut self,
        workspace: &str,
        viewer: &str,
    ) -> Result<Vec<SavedSearch>, Diagnostic> {
        self.searches_in(workspace, viewer, None, None)
    }

    /// As [`Control::searches`], narrowed to one folder and/or one tag.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace; a database diagnostic.
    pub fn searches_in(
        &mut self,
        workspace: &str,
        viewer: &str,
        folder: Option<&str>,
        tag: Option<&str>,
    ) -> Result<Vec<SavedSearch>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.saved_searches
                     WHERE workspace = $1 AND (shared OR owner = $2) ORDER BY name"
                ),
                &[&workspace, &viewer],
            )
            .map_err(|e| db_error("list searches", &e))?;
        Ok(rows
            .iter()
            .map(row)
            .filter(|f| folder.is_none_or(|x| f.folder().as_deref() == Some(x)))
            .filter(|f| tag.is_none_or(|x| f.tags().iter().any(|t| t == x)))
            .collect())
    }

    /// One search, if the viewer may see it.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad workspace or name; a database diagnostic.
    pub fn search(
        &mut self,
        workspace: &str,
        name: &str,
        viewer: &str,
    ) -> Result<Option<SavedSearch>, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(name) {
            return Err(bad(
                "workspace and name: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.saved_searches
                     WHERE workspace = $1 AND name = $2 AND (shared OR owner = $3)"
                ),
                &[&workspace, &name, &viewer],
            )
            .map(|r| r.as_ref().map(row))
            .map_err(|e| db_error("read search", &e))
    }

    /// Removes a search the actor owns (or any, for an admin); false if there was none to remove.
    ///
    /// # Errors
    /// `PLAT-API-403` when it belongs to someone else; a database diagnostic.
    pub fn delete_search(
        &mut self,
        workspace: &str,
        name: &str,
        actor: &str,
        is_admin: bool,
    ) -> Result<bool, Diagnostic> {
        let Some(found) = self.search(workspace, name, actor)? else {
            return Ok(false);
        };
        if found.owner != actor && !is_admin {
            return Err(
                Diagnostic::invalid("search", "this search belongs to someone else")
                    .with_code("PLAT-API-403"),
            );
        }
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("DELETE FROM {s}.saved_searches WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("delete search", &e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_definition_is_checked_before_it_is_kept() {
        assert!(clean(&json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}, "sort": {"field": "city"}})).is_ok());
        assert!(clean(&json!({})).is_ok());
        for bad in [
            json!([]),
            json!({"filter": {"field": "email", "op": "eq", "value": "x@y.org"}}),
            json!({"filter": {"field": "nope", "op": "eq", "value": "x"}}),
            json!({"sort": {"field": "email"}}),
            json!({"extra": 1}),
        ] {
            assert!(clean(&bad).is_err(), "{bad}");
        }
    }
}
