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
    pub(crate) fn scope_mappings(
        &mut self,
        workspace: &str,
        source: &str,
    ) -> Result<(), Diagnostic> {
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
        let custom = self.custom_kinds(workspace).map_err(|d| vec![d])?;
        self.scope_mappings(workspace, source)
            .map_err(|d| vec![d])?;
        let problems: Vec<Diagnostic> = check_mapping(id_column, mapping, &custom)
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
        // How the last suggestion fared is recorded; failing to record never fails a save.
        let _ = self.record_suggestion_outcome(workspace, source, mapping);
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

/// What differs between two versions of a mapping: customer attributes
/// added, removed or pointed at another column, and a changed id column.
#[must_use]
pub fn diff(from: &Mapping, to: &Mapping) -> Value {
    let mut added = Vec::new();
    let mut changed = Vec::new();
    for (attribute, column) in &to.mapping {
        match from.mapping.get(attribute) {
            None => added.push(json!({"attribute": attribute, "column": column})),
            Some(before) if before != column => {
                changed.push(json!({"attribute": attribute, "from": before, "to": column}))
            }
            Some(_) => {}
        }
    }
    let removed: Vec<Value> = from
        .mapping
        .iter()
        .filter(|(attribute, _)| !to.mapping.contains_key(*attribute))
        .map(|(attribute, column)| json!({"attribute": attribute, "column": column}))
        .collect();
    let id_changed = from.id_column != to.id_column;
    json!({
        "from": from.version, "to": to.version,
        "id_column": if id_changed { json!({"from": from.id_column, "to": to.id_column}) } else { Value::Null },
        "added": added, "removed": removed, "changed": changed,
        "identical": added.is_empty() && removed.is_empty() && changed.is_empty() && !id_changed,
    })
}

fn no_version(source: &str, version: i32) -> Diagnostic {
    Diagnostic::invalid(
        "mapping",
        format!("source '{source}' has no mapping version {version}"),
    )
    .with_code("PLAT-CTL-003")
}

impl Control {
    /// The difference between two stored versions.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when a version does not exist; a database diagnostic.
    pub fn mapping_diff(
        &mut self,
        workspace: &str,
        source: &str,
        from: i32,
        to: i32,
    ) -> Result<Value, Diagnostic> {
        let a = self
            .mapping(workspace, source, Some(from))?
            .ok_or_else(|| no_version(source, from))?;
        let b = self
            .mapping(workspace, source, Some(to))?
            .ok_or_else(|| no_version(source, to))?;
        Ok(diff(&a, &b))
    }

    /// What going back to `version` would change, before anything is
    /// changed (E20-6): the difference from the latest version, and the
    /// pipelines that read this mapping with their last successful run.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when the source has no such version; a database diagnostic.
    pub fn mapping_impact(
        &mut self,
        workspace: &str,
        source: &str,
        version: i32,
    ) -> Result<Value, Diagnostic> {
        let target = self
            .mapping(workspace, source, Some(version))?
            .ok_or_else(|| no_version(source, version))?;
        let latest = self
            .mapping(workspace, source, None)?
            .ok_or_else(|| no_version(source, version))?;
        let s = self.s().to_owned();
        let pipeline = format!("ingest-{workspace}-{source}");
        let registered = self
            .client
            .query_opt(
                &format!("SELECT 1 FROM {s}.pipelines WHERE name = $1"),
                &[&pipeline],
            )
            .map_err(|e| db_error("mapping impact", &e))?
            .is_some();
        let last: Option<DateTime<Utc>> = self
            .client
            .query_opt(
                &format!(
                    "SELECT max(finished_at) FROM {s}.jobs WHERE pipeline = $1 AND state = 'succeeded'"
                ),
                &[&pipeline],
            )
            .map_err(|e| db_error("mapping impact", &e))?
            .and_then(|r| r.get(0));
        Ok(json!({
            "source": source, "target_version": version, "latest_version": latest.version,
            "change": diff(&latest, &target),
            "creates_version": latest.version + 1,
            "affected_pipelines": [{
                "pipeline": pipeline, "registered": registered,
                "last_success": last.map(|t| t.to_rfc3339()),
            }],
        }))
    }

    /// Goes back to an earlier mapping by saving its content as the next
    /// version; the history is kept. The bool is false when the latest
    /// version already has that content.
    ///
    /// # Errors
    /// `PLAT-CTL-003` when the source has no such version; `PLAT-MAP-001`
    /// when the stored content no longer passes the checks.
    pub fn rollback_mapping(
        &mut self,
        workspace: &str,
        source: &str,
        version: i32,
    ) -> Result<(Mapping, bool), Vec<Diagnostic>> {
        let target = self
            .mapping(workspace, source, Some(version))
            .map_err(|d| vec![d])?
            .ok_or_else(|| vec![no_version(source, version)])?;
        self.put_mapping(workspace, source, &target.id_column, &target.mapping)
    }
}
