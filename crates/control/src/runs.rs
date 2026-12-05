//! Runs and their artifacts (E9-1), and the registry's listings.
use crate::queue::{Artifact, JOB_COLUMNS, JobRow, job_row};
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;

/// A registered pipeline, with its schedule if it has one.
#[derive(Clone, Debug)]
pub struct PipelineRow {
    pub name: String,
    pub version: i32,
    pub hash: String,
    pub registered_at: DateTime<Utc>,
    pub schedule: Option<ScheduleRow>,
}

/// A pipeline's schedule.
#[derive(Clone, Debug)]
pub struct ScheduleRow {
    pub cron: String,
    pub timezone: String,
    pub misfire: String,
    pub depends_on: Vec<String>,
    pub enabled: bool,
    pub next_fire_at: DateTime<Utc>,
}

/// One version of a pipeline, without its document.
#[derive(Clone, Debug)]
pub struct VersionRow {
    pub version: i32,
    pub hash: String,
    pub registered_at: DateTime<Utc>,
}

/// An artifact without its content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactRow {
    pub name: String,
    pub media_type: String,
    pub bytes: i64,
}

fn not_found(path: &str, message: String) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code("PLAT-CTL-005")
}

const PIPELINE_SELECT: &str = "SELECT p.name, p.version, p.hash, p.registered_at,
        sc.cron, sc.timezone, sc.misfire, sc.depends_on, sc.enabled, sc.next_fire_at
    FROM {s}.pipelines p LEFT JOIN {s}.schedules sc ON sc.pipeline = p.name";

fn pipeline_row(row: &postgres::Row) -> PipelineRow {
    PipelineRow {
        name: row.get(0),
        version: row.get(1),
        hash: row.get(2),
        registered_at: row.get(3),
        schedule: row.get::<_, Option<String>>(4).map(|cron| ScheduleRow {
            cron,
            timezone: row.get(5),
            misfire: row.get(6),
            depends_on: row.get(7),
            enabled: row.get(8),
            next_fire_at: row.get(9),
        }),
    }
}

impl Control {
    /// Checks the connection.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn ping(&mut self) -> Result<(), Diagnostic> {
        self.client
            .simple_query("SELECT 1")
            .map(|_| ())
            .map_err(|e| db_error("ping", &e))
    }

    /// Every registered pipeline, by name.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn pipelines(&mut self) -> Result<Vec<PipelineRow>, Diagnostic> {
        let sql = format!("{PIPELINE_SELECT} ORDER BY p.name").replace("{s}", self.s());
        let rows = self
            .client
            .query(&sql, &[])
            .map_err(|e| db_error("pipelines", &e))?;
        Ok(rows.iter().map(pipeline_row).collect())
    }

    /// One registered pipeline.
    ///
    /// # Errors
    /// Returns `PLAT-CTL-003` when it is not registered.
    pub fn pipeline(&mut self, name: &str) -> Result<PipelineRow, Diagnostic> {
        let sql = format!("{PIPELINE_SELECT} WHERE p.name = $1").replace("{s}", self.s());
        let row = self
            .client
            .query_opt(&sql, &[&name])
            .map_err(|e| db_error("pipelines", &e))?
            .ok_or_else(|| {
                Diagnostic::invalid("pipeline", format!("{name} is not registered"))
                    .with_code("PLAT-CTL-003")
            })?;
        Ok(pipeline_row(&row))
    }

    /// A pipeline's versions, newest first.
    ///
    /// # Errors
    /// Returns `PLAT-CTL-003` when it is not registered.
    pub fn versions(&mut self, name: &str) -> Result<Vec<VersionRow>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT version, hash, registered_at FROM {s}.pipeline_versions
                     WHERE name = $1 ORDER BY version DESC"
                ),
                &[&name],
            )
            .map_err(|e| db_error("versions", &e))?;
        if rows.is_empty() {
            return Err(
                Diagnostic::invalid("pipeline", format!("{name} is not registered"))
                    .with_code("PLAT-CTL-003"),
            );
        }
        Ok(rows
            .iter()
            .map(|row| VersionRow {
                version: row.get(0),
                hash: row.get(1),
                registered_at: row.get(2),
            })
            .collect())
    }

    /// One job.
    ///
    /// # Errors
    /// Returns `PLAT-CTL-005` when there is no such job.
    pub fn job(&mut self, id: i64) -> Result<JobRow, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!("SELECT {JOB_COLUMNS} FROM {s}.jobs WHERE id = $1"),
                &[&id],
            )
            .map_err(|e| db_error("job", &e))?
            .map(|row| job_row(&row))
            .ok_or_else(|| not_found("job", format!("there is no job {id}")))
    }

    /// The artifacts a job kept, by name.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn artifacts(&mut self, job: i64) -> Result<Vec<ArtifactRow>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT name, media_type, octet_length(content)::int8 FROM {s}.artifacts
                     WHERE job_id = $1 ORDER BY name"
                ),
                &[&job],
            )
            .map_err(|e| db_error("artifacts", &e))?;
        Ok(rows
            .iter()
            .map(|row| ArtifactRow {
                name: row.get(0),
                media_type: row.get(1),
                bytes: row.get(2),
            })
            .collect())
    }

    /// One artifact with its content.
    ///
    /// # Errors
    /// Returns `PLAT-CTL-005` when the job kept no artifact of that name.
    pub fn artifact(&mut self, job: i64, name: &str) -> Result<Artifact, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!(
                    "SELECT name, media_type, content FROM {s}.artifacts
                     WHERE job_id = $1 AND name = $2"
                ),
                &[&job, &name],
            )
            .map_err(|e| db_error("artifact", &e))?
            .map(|row| Artifact {
                name: row.get(0),
                media_type: row.get(1),
                content: row.get(2),
            })
            .ok_or_else(|| not_found("artifact", format!("job {job} kept no artifact {name}")))
    }
}
