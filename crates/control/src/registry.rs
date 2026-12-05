//! Pipeline registry: versions and their schedules.
use crate::schedule::next_fire;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use pipeline_model::{Lifecycle, Misfire, Pipeline};
use platform_core::Diagnostic;
use sha2::{Digest, Sha256};

/// Attempts when a schedule sets no `retries`: the first and two retries.
pub const DEFAULT_ATTEMPTS: i32 = 3;

/// The outcome of a registration.
#[derive(Debug, PartialEq, Eq)]
pub struct Registered {
    pub name: String,
    pub version: i32,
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
        let s = self.s().to_owned();
        let name = pipeline.metadata.name.as_str().to_owned();
        let hash: String =
            Sha256::digest(yaml.as_bytes())
                .iter()
                .fold(String::new(), |mut out, b| {
                    let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{b:02x}"));
                    out
                });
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
                    "INSERT INTO {s}.pipelines (name, version, hash) VALUES ($1, $2, $3)
                     ON CONFLICT (name) DO UPDATE SET version = $2, hash = $3, registered_at = now()"
                ),
                &[&name, &version, &hash],
            )
            .map_err(|e| db_error("register", &e))?;
            tx.execute(
                &format!(
                    "INSERT INTO {s}.pipeline_versions (name, version, yaml, hash) VALUES ($1, $2, $3, $4)"
                ),
                &[&name, &version, &yaml, &hash],
            )
            .map_err(|e| db_error("register", &e))?;
        }
        let next_fire_at = if let (Lifecycle::Scheduled, Some(schedule)) =
            (&pipeline.spec.lifecycle, &pipeline.spec.schedule)
        {
            Some(upsert_schedule(&mut tx, &s, &name, schedule, now)?)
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
            name,
            version,
            changed,
            next_fire_at,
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
            &schedule.depends_on,
            &attempts,
            &next,
        ],
    )
    .map_err(|e| db_error("register", &e))?;
    Ok(next)
}
