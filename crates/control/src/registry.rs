//! Pipeline registry: versions and their schedules.
use crate::schedule::next_fire;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use pipeline_model::{Lifecycle, Misfire, Pipeline};
use platform_core::Diagnostic;
use sha2::{Digest, Sha256};

/// Attempts when a schedule sets no `retries`: the first and two retries.
pub const DEFAULT_ATTEMPTS: i32 = 3;

/// SHA-256 of a pipeline document as registered, in lower-case hex. The same
/// document has the same hash in every environment it is promoted to.
#[must_use]
pub fn document_hash(yaml: &str) -> String {
    Sha256::digest(yaml.as_bytes())
        .iter()
        .fold(String::new(), |mut out, b| {
            let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{b:02x}"));
            out
        })
}

/// The outcome of a registration.
#[derive(Debug, PartialEq, Eq)]
pub struct Registered {
    pub name: String,
    pub version: i32,
    pub hash: String,
    /// False when the same document was already the current version.
    pub changed: bool,
    pub next_fire_at: Option<DateTime<Utc>>,
}

/// A registered pipeline version.
#[derive(Debug)]
pub struct Version {
    pub name: String,
    pub version: i32,
    pub yaml: String,
}

/// The bundle format this release reads and writes.
pub const BUNDLE_FORMAT: &str = "cdp-promotion/v1";

/// A pipeline version packed to move between environments.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Bundle {
    pub format: String,
    pub pipeline: String,
    /// The version number in the environment it came from.
    pub version: i32,
    /// SHA-256 of `yaml`; checked on import.
    pub hash: String,
    pub yaml: String,
    /// The environment it was exported from.
    pub environment: String,
    /// Where that environment itself got it from, when it was promoted too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promoted_from: Option<String>,
    pub exported_at: DateTime<Utc>,
}

impl Bundle {
    /// Checks the format and that the document is the one the hash names.
    ///
    /// # Errors
    /// Returns `PLAT-ENV-002` for a bundle of another format or one whose
    /// document does not match its hash (altered or damaged).
    pub fn verify(&self) -> Result<(), Diagnostic> {
        if self.format != BUNDLE_FORMAT {
            return Err(Diagnostic::invalid(
                "bundle",
                format!("format '{}' is not {BUNDLE_FORMAT}", self.format),
            )
            .with_code("PLAT-ENV-002"));
        }
        if document_hash(&self.yaml) != self.hash {
            return Err(Diagnostic::invalid(
                "bundle",
                "the document does not match the bundle's hash: it was changed after export",
            )
            .with_code("PLAT-ENV-002")
            .with_remediation("export it again from the source environment"));
        }
        Ok(())
    }

    /// What an import records as the version's origin.
    #[must_use]
    pub fn origin(&self) -> String {
        format!(
            "{} v{} {}",
            if self.environment.is_empty() {
                "unnamed"
            } else {
                &self.environment
            },
            self.version,
            &self.hash[..12.min(self.hash.len())]
        )
    }
}

fn misfire_text(misfire: Misfire) -> &'static str {
    match misfire {
        Misfire::RunOnce => "run_once",
        Misfire::CatchUp => "catch_up",
        Misfire::Skip => "skip",
    }
}

impl Control {
    /// Registers a validated pipeline document. A changed document becomes
    /// a new version; its schedule follows it (a schedule whose cron and
    /// time zone are unchanged keeps its next fire time).
    ///
    /// # Errors
    /// Returns a database diagnostic, or a schedule diagnostic for a cron
    /// expression the scheduler cannot evaluate.
    pub fn register(
        &mut self,
        pipeline: &Pipeline,
        yaml: &str,
        now: DateTime<Utc>,
    ) -> Result<Registered, Diagnostic> {
        self.register_from(pipeline, yaml, now, None)
    }

    /// [`Self::register`], recording where a promoted document came from
    /// (E9-6). A document already current here is left as it is.
    ///
    /// # Errors
    /// As [`Self::register`].
    pub fn register_from(
        &mut self,
        pipeline: &Pipeline,
        yaml: &str,
        now: DateTime<Utc>,
        promoted_from: Option<&str>,
    ) -> Result<Registered, Diagnostic> {
        self.register_in("default", pipeline, yaml, now, promoted_from)
    }

    /// [`Self::register_from`] for a customer's workspace (E36-2). The pipeline is stored under
    /// `<workspace>/<name>` (the plain name for `default`), with its schedule and dependencies.
    ///
    /// # Errors
    /// As [`Self::register`].
    pub fn register_in(
        &mut self,
        workspace: &str,
        pipeline: &Pipeline,
        yaml: &str,
        now: DateTime<Utc>,
        promoted_from: Option<&str>,
    ) -> Result<Registered, Diagnostic> {
        let s = self.s().to_owned();
        let plain = pipeline.metadata.name.as_str().to_owned();
        let name = crate::pipeline_key(workspace, &plain);
        let hash = document_hash(yaml);
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("register", &e))?;
        let current = tx
            .query_opt(
                &format!("SELECT version, hash FROM {s}.pipelines WHERE name = $1 FOR UPDATE"),
                &[&name],
            )
            .map_err(|e| db_error("register", &e))?
            .map(|row| (row.get::<_, i32>(0), row.get::<_, String>(1)));
        let (version, changed) = match current {
            Some((version, existing)) if existing == hash => (version, false),
            Some((version, _)) => (version + 1, true),
            None => (1, true),
        };
        if changed {
            tx.execute(
                &format!(
                    "INSERT INTO {s}.pipelines (name, version, hash, workspace) VALUES ($1, $2, $3, $4)
                     ON CONFLICT (name) DO UPDATE SET version = $2, hash = $3, registered_at = now()"
                ),
                &[&name, &version, &hash, &workspace],
            )
            .map_err(|e| db_error("register", &e))?;
            tx.execute(
                &format!(
                    "INSERT INTO {s}.pipeline_versions (name, version, yaml, hash, promoted_from)
                     VALUES ($1, $2, $3, $4, $5)"
                ),
                &[&name, &version, &yaml, &hash, &promoted_from],
            )
            .map_err(|e| db_error("register", &e))?;
        }
        let next_fire_at = if let (Lifecycle::Scheduled, Some(schedule)) =
            (&pipeline.spec.lifecycle, &pipeline.spec.schedule)
        {
            Some(upsert_schedule(
                &mut tx, &s, workspace, &name, schedule, now,
            )?)
        } else {
            tx.execute(
                &format!("DELETE FROM {s}.schedules WHERE pipeline = $1"),
                &[&name],
            )
            .map_err(|e| db_error("register", &e))?;
            None
        };
        tx.commit().map_err(|e| db_error("register", &e))?;
        Ok(Registered {
            name: plain,
            version,
            hash,
            changed,
            next_fire_at,
        })
    }

    /// A promotion bundle for a registered version (the current one when
    /// `version` is `None`), to import into another environment.
    ///
    /// # Errors
    /// Returns a diagnostic when the pipeline or version is not registered.
    pub fn export(
        &mut self,
        name: &str,
        version: Option<i32>,
        environment: &str,
        now: DateTime<Utc>,
    ) -> Result<Bundle, Diagnostic> {
        let s = self.s().to_owned();
        let version = match version {
            Some(version) => version,
            None => self
                .client
                .query_opt(
                    &format!("SELECT version FROM {s}.pipelines WHERE name = $1"),
                    &[&name],
                )
                .map_err(|e| db_error("export", &e))?
                .map(|row| row.get::<_, i32>(0))
                .ok_or_else(|| {
                    Diagnostic::invalid("pipeline", format!("{name} is not registered"))
                        .with_code("PLAT-CTL-003")
                })?,
        };
        let row = self
            .client
            .query_opt(
                &format!(
                    "SELECT yaml, hash, promoted_from FROM {s}.pipeline_versions
                     WHERE name = $1 AND version = $2"
                ),
                &[&name, &version],
            )
            .map_err(|e| db_error("export", &e))?
            .ok_or_else(|| {
                Diagnostic::invalid("pipeline", format!("{name} v{version} is not registered"))
                    .with_code("PLAT-CTL-003")
            })?;
        Ok(Bundle {
            format: BUNDLE_FORMAT.to_owned(),
            pipeline: name.to_owned(),
            version,
            hash: row.get(1),
            yaml: row.get(0),
            environment: environment.to_owned(),
            promoted_from: row.get(2),
            exported_at: now,
        })
    }

    /// A registered version's document.
    ///
    /// # Errors
    /// Returns a diagnostic when the version does not exist.
    pub fn version(&mut self, name: &str, version: i32) -> Result<Version, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!("SELECT yaml FROM {s}.pipeline_versions WHERE name = $1 AND version = $2"),
                &[&name, &version],
            )
            .map_err(|e| db_error("registry", &e))?
            .ok_or_else(|| {
                Diagnostic::invalid("pipeline", format!("{name} v{version} is not registered"))
                    .with_code("PLAT-CTL-003")
            })?;
        Ok(Version {
            name: name.to_owned(),
            version,
            yaml: row.get(0),
        })
    }
}

/// Writes a pipeline's schedule row and returns its next fire time.
fn upsert_schedule(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    workspace: &str,
    name: &str,
    schedule: &pipeline_model::Schedule,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, Diagnostic> {
    let existing = tx
        .query_opt(
            &format!("SELECT cron, timezone, next_fire_at FROM {s}.schedules WHERE pipeline = $1"),
            &[&name],
        )
        .map_err(|e| db_error("register", &e))?;
    let next = match existing {
        Some(row)
            if row.get::<_, String>(0) == schedule.cron
                && row.get::<_, String>(1) == schedule.timezone =>
        {
            row.get::<_, DateTime<Utc>>(2)
        }
        _ => next_fire(&schedule.cron, &schedule.timezone, now)?,
    };
    // A dependency names a pipeline of the same customer.
    let depends_on: Vec<String> = schedule
        .depends_on
        .iter()
        .map(|d| crate::pipeline_key(workspace, d))
        .collect();
    let attempts = schedule
        .retries
        .map_or(DEFAULT_ATTEMPTS, |r| i32::try_from(r).unwrap_or(10) + 1);
    tx.execute(
        &format!(
            "INSERT INTO {s}.schedules
                 (pipeline, cron, timezone, misfire, depends_on, max_attempts, next_fire_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (pipeline) DO UPDATE SET cron = $2, timezone = $3,
                 misfire = $4, depends_on = $5, max_attempts = $6, next_fire_at = $7"
        ),
        &[
            &name,
            &schedule.cron,
            &schedule.timezone,
            &misfire_text(schedule.misfire),
            &depends_on,
            &attempts,
            &next,
        ],
    )
    .map_err(|e| db_error("register", &e))?;
    Ok(next)
}
