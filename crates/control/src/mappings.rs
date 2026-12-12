//! Customer mappings (E20-1, E20-2): which source column feeds which customer
//! attribute, kept per source as numbered versions.
//!
//! A version is never changed once written, so a run that used version 3 can
//! always be explained by version 3. Saving a mapping that equals the latest
//! one changes nothing; saving a different one adds the next version. A
//! mapping is checked against the customer model before it is stored, so a
//! bad one fails before any data moves.
use crate::customers::valid_workspace;
use crate::ingest::check_mapping;
use crate::sources::valid_name;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("mapping", message).with_code("PLAT-MAP-001")
}

/// One stored version of a source's mapping.
#[derive(Clone, Debug, PartialEq)]
pub struct Mapping {
    pub workspace: String,
    pub source: String,
    pub version: i32,
    pub id_column: String,
    /// Customer attribute to source column.
    pub mapping: Map<String, Value>,
    pub created_at: DateTime<Utc>,
    /// When a plan first used this version; `None` until then.
    pub used_at: Option<DateTime<Utc>>,
}

impl Mapping {
    /// The API shape.
    #[must_use]
    pub fn view(&self) -> Value {
        json!({
            "source": self.source, "version": self.version,
            "id_column": self.id_column, "mapping": self.mapping,
            "created_at": self.created_at.to_rfc3339(),
            "used_at": self.used_at.map(|t| t.to_rfc3339()),
        })
    }
}

const COLUMNS: &str = "workspace, source, version, id_column, mapping, created_at, used_at";

fn row(r: &postgres::Row) -> Mapping {
    let mapping: Value = r.get(4);
    Mapping {
        workspace: r.get(0),
        source: r.get(1),
        version: r.get(2),
        id_column: r.get(3),
        mapping: mapping.as_object().cloned().unwrap_or_default(),
        created_at: r.get(5),
        used_at: r.get(6),
    }
}

impl Control {
    fn scope_mappings(&mut self, workspace: &str, source: &str) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(invalid(
                "workspace and source: lower-case letters, digits, '-' or '_'",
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

    /// Saves a mapping for a source: the next version, or the latest one
    /// unchanged when nothing differs. The bool is true for a new version.
    ///
    /// # Errors
    /// `PLAT-MAP-001` for each thing wrong with the mapping; a database diagnostic.
    pub fn put_mapping(
        &mut self,
        workspace: &str,
        source: &str,
        id_column: &str,
        mapping: &Map<String, Value>,
    ) -> Result<(Mapping, bool), Vec<Diagnostic>> {
        self.scope_mappings(workspace, source)
            .map_err(|d| vec![d])?;
        let problems: Vec<Diagnostic> = check_mapping(id_column, mapping)
            .into_iter()
            .map(|d| invalid(d.message))
            .collect();
        if !problems.is_empty() {
            return Err(problems);
        }
        if self
            .source(workspace, source)
            .map_err(|d| vec![d])?
            .is_none()
        {
            return Err(vec![invalid(format!("no source '{source}'"))]);
        }
        let s = self.s().to_owned();
        let latest = self.mapping(workspace, source, None).map_err(|d| vec![d])?;
        let same = latest
            .as_ref()
            .filter(|l| l.id_column == id_column && &l.mapping == mapping);
        if let Some(l) = same {
            return Ok((l.clone(), false));
        }
        let next = latest.map_or(1, |l| l.version + 1);
        let rows = self
            .client
            .query(
                &format!(
                    "INSERT INTO {s}.customer_mappings (workspace, source, version, id_column, mapping)
                     VALUES ($1, $2, $3, $4, $5) RETURNING {COLUMNS}"
                ),
                &[
                    &workspace,
                    &source,
                    &next,
                    &id_column,
                    &Value::Object(mapping.clone()),
                ],
            )
            .map_err(|e| vec![db_error("save mapping", &e)])?;
        Ok((row(&rows[0]), true))
    }

    /// One version of a source's mapping, or the latest when `version` is `None`.
    ///
    /// # Errors
    /// A bad workspace or source name; a database diagnostic.
    pub fn mapping(
        &mut self,
        workspace: &str,
        source: &str,
        version: Option<i32>,
    ) -> Result<Option<Mapping>, Diagnostic> {
        self.scope_mappings(workspace, source)?;
        let s = self.s().to_owned();
        let found = match version {
            Some(v) => self.client.query_opt(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.customer_mappings
                     WHERE workspace = $1 AND source = $2 AND version = $3"
                ),
                &[&workspace, &source, &v],
            ),
            None => self.client.query_opt(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.customer_mappings
                     WHERE workspace = $1 AND source = $2 ORDER BY version DESC LIMIT 1"
                ),
                &[&workspace, &source],
            ),
        }
        .map_err(|e| db_error("read mapping", &e))?;
        Ok(found.as_ref().map(row))
    }

    /// Every version of a source's mapping, newest first.
    ///
    /// # Errors
    /// A bad workspace or source name; a database diagnostic.
    pub fn mapping_versions(
        &mut self,
        workspace: &str,
        source: &str,
    ) -> Result<Vec<Mapping>, Diagnostic> {
        self.scope_mappings(workspace, source)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {COLUMNS} FROM {s}.customer_mappings
                     WHERE workspace = $1 AND source = $2 ORDER BY version DESC"
                ),
                &[&workspace, &source],
            )
            .map_err(|e| db_error("list mappings", &e))?;
        Ok(rows.iter().map(row).collect())
    }

    /// Records that a plan used this version. Only the first use is kept.
    ///
    /// # Errors
    /// A bad workspace or source name; a database diagnostic.
    pub fn mark_mapping_used(
        &mut self,
        workspace: &str,
        source: &str,
        version: i32,
    ) -> Result<(), Diagnostic> {
        self.scope_mappings(workspace, source)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.customer_mappings SET used_at = now()
                     WHERE workspace = $1 AND source = $2 AND version = $3 AND used_at IS NULL"
                ),
                &[&workspace, &source, &version],
            )
            .map(|_| ())
            .map_err(|e| db_error("mark mapping used", &e))
    }
}
