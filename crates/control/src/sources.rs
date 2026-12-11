//! The data-source registry (E18-1).
//!
//! A source is a named connector configuration in a workspace: where
//! customer data comes from. Its configuration holds `secret://` references
//! and never a credential; [`validate`] refuses inline passwords and
//! malformed references, with the same diagnostics as pipeline validation.
//! The result of the last connection test is kept with the source.
use crate::customers::valid_workspace;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// A registered source.
#[derive(Clone, Debug, PartialEq)]
pub struct Source {
    pub workspace: String,
    pub name: String,
    pub connector: String,
    pub config: Value,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub paused: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// The last connection test: `{at, ok, checks}`.
    pub last_test: Option<Value>,
}

impl Source {
    /// The API document.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "workspace": self.workspace,
            "name": self.name,
            "connector": self.connector,
            "config": self.config,
            "description": self.description,
            "owner": self.owner,
            "paused": self.paused,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "last_test": self.last_test,
        })
    }
}

/// What a source is created or replaced with.
#[derive(Clone, Debug)]
pub struct SourceInput {
    pub connector: String,
    pub config: Value,
    pub description: Option<String>,
    pub owner: Option<String>,
}

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("source", message).with_code("PLAT-DSRC-001")
}

/// Whether `name` is a usable source name (letters, digits, `-`, `_`).
#[must_use]
pub fn valid_name(name: &str) -> bool {
    valid_workspace(name)
}

/// Checks a source before it is stored.
///
/// # Errors
/// `PLAT-DSRC-001` for a bad name or an unknown connector, an object-less
/// configuration or oversized text; the `PLAT-SECRET-` diagnostics for an
/// inline credential or a malformed reference.
pub fn validate(name: &str, input: &SourceInput) -> Result<(), Vec<Diagnostic>> {
    let mut problems = Vec::new();
    if !valid_name(name) {
        problems.push(invalid(
            "name: use 1-64 lower-case letters, digits, '-' or '_'",
        ));
    }
    match connectors::builtin_registry() {
        Ok(registry) if registry.descriptor(&input.connector).is_some() => {}
        _ => problems.push(invalid(format!(
            "connector '{}' is not a built-in connector",
            input.connector
        ))),
    }
    if !input.config.is_object() {
        problems.push(invalid("config: expected an object"));
    }
    for text in [&input.description, &input.owner].into_iter().flatten() {
        if text.chars().count() > 512 {
            problems.push(invalid("description and owner: at most 512 characters"));
        }
    }
    problems.extend(pipeline_model::validation::validate_config_secrets(
        &input.config,
        "config",
    ));
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems)
    }
}

const COLUMNS: &str = "workspace, name, connector, config, description, owner, paused, created_at, updated_at, last_test";

fn row(r: &postgres::Row) -> Source {
    Source {
        workspace: r.get(0),
        name: r.get(1),
        connector: r.get(2),
        config: r.get(3),
        description: r.get(4),
        owner: r.get(5),
        paused: r.get(6),
        created_at: r.get(7),
        updated_at: r.get(8),
        last_test: r.get(9),
    }
}

impl Control {
    fn scope_sources(&mut self, workspace: &str) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(invalid(
                "workspace: use 1-64 lower-case letters, digits, '-' or '_'",
            ));
        }
        self.client
            .execute(
                "SELECT set_config('cdp.workspace', $1, false)",
                &[&workspace],
            )
            .map(|_| ())
            .map_err(|e| db_error("set workspace", &e))
    }

    /// Creates or replaces a source (keeping its pause state and last test
    /// unless the connection settings changed, which clears the test).
    /// Returns it and whether it is new.
    ///
    /// # Errors
    /// The diagnostics of [`validate`]; a database diagnostic.
    pub fn put_source(
        &mut self,
        workspace: &str,
        name: &str,
        input: &SourceInput,
    ) -> Result<(Source, bool), Vec<Diagnostic>> {
        validate(name, input)?;
        self.scope_sources(workspace).map_err(|d| vec![d])?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "INSERT INTO {s}.data_sources AS d (workspace, name, connector, config, description, owner)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (workspace, name) DO UPDATE SET
                        connector = EXCLUDED.connector, config = EXCLUDED.config,
                        description = EXCLUDED.description, owner = EXCLUDED.owner,
                        updated_at = now(),
                        last_test = CASE WHEN d.connector = EXCLUDED.connector AND d.config = EXCLUDED.config
                                         THEN d.last_test ELSE NULL END
                     RETURNING {COLUMNS}, (xmax = 0)"
                ),
                &[
                    &workspace,
                    &name,
                    &input.connector,
                    &input.config,
                    &input.description,
                    &input.owner,
                ],
            )
            .map_err(|e| vec![db_error("put source", &e)])?;
        let r = &rows[0];
        Ok((row(r), r.get(10)))
    }

    /// One source.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace; a database diagnostic.
    pub fn source(&mut self, workspace: &str, name: &str) -> Result<Option<Source>, Diagnostic> {
        self.scope_sources(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.data_sources WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name],
            )
            .map(|r| r.as_ref().map(row))
            .map_err(|e| db_error("read source", &e))
    }

    /// A workspace's sources by name.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace; a database diagnostic.
    pub fn sources(&mut self, workspace: &str) -> Result<Vec<Source>, Diagnostic> {
        self.scope_sources(workspace)?;
        let s = self.s().to_owned();
        self.client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.data_sources WHERE workspace = $1 ORDER BY name"
                ),
                &[&workspace],
            )
            .map(|rows| rows.iter().map(row).collect())
            .map_err(|e| db_error("list sources", &e))
    }

    /// Removes a source; false if there was none.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace; a database diagnostic.
    pub fn delete_source(&mut self, workspace: &str, name: &str) -> Result<bool, Diagnostic> {
        self.scope_sources(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!("DELETE FROM {s}.data_sources WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map(|n| n > 0)
            .map_err(|e| db_error("delete source", &e))
    }

    /// Keeps the result of a connection test with the source.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace; a database diagnostic.
    pub fn record_source_test(
        &mut self,
        workspace: &str,
        name: &str,
        result: &Value,
    ) -> Result<(), Diagnostic> {
        self.scope_sources(workspace)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.data_sources SET last_test = $3 WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name, result],
            )
            .map(|_| ())
            .map_err(|e| db_error("record source test", &e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(config: &Value) -> SourceInput {
        SourceInput {
            connector: "postgresql".to_owned(),
            config: config.clone(),
            description: None,
            owner: None,
        }
    }

    #[test]
    fn sources_hold_references_not_credentials() {
        assert!(
            validate(
                "crm",
                &input(&json!({ "url": "secret://crm-url", "table": "t" }))
            )
            .is_ok()
        );
        let codes = |name: &str, i: &SourceInput| -> Vec<String> {
            validate(name, i)
                .unwrap_err()
                .into_iter()
                .map(|d| d.code)
                .collect()
        };
        assert_eq!(
            codes("crm", &input(&json!({ "url": "postgres://u:pw@db/x" }))),
            ["PLAT-SECRET-001"]
        );
        assert_eq!(
            codes(
                "crm",
                &input(&json!({ "url": "secret://ok", "password": "hunter22" }))
            ),
            ["PLAT-SECRET-002"]
        );
        assert_eq!(codes("Bad Name", &input(&json!({}))), ["PLAT-DSRC-001"]);
        let mut unknown = input(&json!({}));
        "nosuch".clone_into(&mut unknown.connector);
        assert_eq!(codes("crm", &unknown), ["PLAT-DSRC-001"]);
        assert_eq!(codes("crm", &input(&json!([]))), ["PLAT-DSRC-001"]);
    }
}
