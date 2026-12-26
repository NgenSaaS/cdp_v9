//! Runs and their artifacts (E9-1), and the registry's listings.
use crate::queue::{Artifact, JOB_COLUMNS, JobRow, job_row};
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;

/// A registered pipeline, with its schedule if it has one.
#[derive(Clone, Debug)]
pub struct PipelineRow {
    /// The customer's workspace.
    pub workspace: String,
    /// The name the customer gave it (without the workspace).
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

/// What the pipeline list shows beside each pipeline (E36-27): its current document, where it
/// runs and its latest run.
#[derive(Clone, Debug)]
pub struct PipelineSummary {
    /// The name the customer gave it.
    pub name: String,
    /// The current version's YAML.
    pub yaml: String,
    /// The client agent it is set to run on, `None` for the platform's workers.
    pub agent: Option<String>,
    /// The latest run: job id, state, when it ended (or was created), rows written.
    pub last_run: Option<(i64, String, DateTime<Utc>, Option<i64>)>,
}

fn not_found(path: &str, message: String) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code("PLAT-CTL-005")
}

const PIPELINE_SELECT: &str = "SELECT p.name, p.version, p.hash, p.registered_at,
        sc.cron, sc.timezone, sc.misfire, sc.depends_on, sc.enabled, sc.next_fire_at
    FROM {s}.pipelines p LEFT JOIN {s}.schedules sc ON sc.pipeline = p.name";

fn pipeline_row(row: &postgres::Row) -> PipelineRow {
    let key: String = row.get(0);
    PipelineRow {
        workspace: crate::key_workspace(&key).to_owned(),
        name: crate::key_name(&key).to_owned(),
        version: row.get(1),
        hash: row.get(2),
        registered_at: row.get(3),
        schedule: row.get::<_, Option<String>>(4).map(|cron| ScheduleRow {
            cron,
            timezone: row.get(5),
            misfire: row.get(6),
            depends_on: row
                .get::<_, Vec<String>>(7)
                .iter()
                .map(|d| crate::key_name(d).to_owned())
                .collect(),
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
        self.pipelines_in("default")
    }

    /// The pipelines of one customer's workspace, by name.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn pipelines_in(&mut self, workspace: &str) -> Result<Vec<PipelineRow>, Diagnostic> {
        let sql = format!("{PIPELINE_SELECT} WHERE p.workspace = $1 ORDER BY p.name")
            .replace("{s}", self.s());
        let rows = self
            .client
            .query(&sql, &[&workspace])
            .map_err(|e| db_error("pipelines", &e))?;
        Ok(rows.iter().map(pipeline_row).collect())
    }

    /// The current document, agent and latest run of every pipeline of `workspace`.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn pipeline_summaries(
        &mut self,
        workspace: &str,
    ) -> Result<Vec<PipelineSummary>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT p.name, v.yaml, g.name, j.id, j.state, coalesce(j.finished_at, j.created_at), j.rows_written
                     FROM {s}.pipelines p
                     JOIN {s}.pipeline_versions v ON v.name = p.name AND v.version = p.version
                     LEFT JOIN {s}.agents g ON g.id = p.agent_id
                     LEFT JOIN LATERAL (SELECT id, state, finished_at, created_at, rows_written FROM {s}.jobs
                                        WHERE pipeline = p.name ORDER BY id DESC LIMIT 1) j ON true
                     WHERE p.workspace = $1 ORDER BY p.name"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("pipeline summaries", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let key: String = r.get(0);
                PipelineSummary {
                    name: crate::key_name(&key).to_owned(),
                    yaml: r.get(1),
                    agent: r.get(2),
                    last_run: r
                        .get::<_, Option<i64>>(3)
                        .map(|id| (id, r.get(4), r.get(5), r.get(6))),
                }
            })
            .collect())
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

    /// One job of a customer's workspace.
    ///
    /// # Errors
    /// Returns `PLAT-CTL-005` when there is no such job in the workspace.
    pub fn job_in(&mut self, workspace: &str, id: i64) -> Result<JobRow, Diagnostic> {
        let job = self.job(id)?;
        if job.workspace == workspace {
            Ok(job)
        } else {
            // Another customer's run looks the same as one that does not exist.
            Err(not_found("job", format!("there is no job {id}")))
        }
    }

    /// One job, whatever its customer. The API uses [`Self::job_in`].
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

    /// Appends one line to a job's log. A job keeps at most [`MAX_LOG_LINES`]
    /// lines and each is cut at [`MAX_LOG_BYTES`]; past the limit lines are
    /// dropped (the last kept line says so).
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn append_log(&mut self, job: i64, level: &str, message: &str) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let mut end = message.len().min(MAX_LOG_BYTES);
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        let message = &message[..end];
        let count: i64 = self
            .client
            .query_one(
                &format!("SELECT count(*) FROM {s}.job_logs WHERE job_id = $1"),
                &[&job],
            )
            .map_err(|e| db_error("append_log", &e))?
            .get(0);
        let (level, message) = match count {
            n if n < MAX_LOG_LINES => (level, message),
            n if n == MAX_LOG_LINES => ("warn", "log limit reached: later lines are not kept"),
            _ => return Ok(()),
        };
        self.client
            .execute(
                &format!("INSERT INTO {s}.job_logs (job_id, level, message) VALUES ($1, $2, $3)"),
                &[&job, &level, &message],
            )
            .map_err(|e| db_error("append_log", &e))?;
        Ok(())
    }

    /// A job's log lines after `after` (a line id; 0 for the start), oldest
    /// first, at most `limit`.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn logs(&mut self, job: i64, after: i64, limit: i64) -> Result<Vec<LogRow>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT id, at, level, message FROM {s}.job_logs
                     WHERE job_id = $1 AND id > $2 ORDER BY id LIMIT $3"
                ),
                &[&job, &after, &limit.clamp(1, 1000)],
            )
            .map_err(|e| db_error("logs", &e))?;
        Ok(rows
            .iter()
            .map(|row| LogRow {
                id: row.get(0),
                at: row.get(1),
                level: row.get(2),
                message: row.get(3),
            })
            .collect())
    }
}

/// Lines a job may keep in its log.
pub const MAX_LOG_LINES: i64 = 5000;
/// Longest kept line, in bytes.
pub const MAX_LOG_BYTES: usize = 4000;

/// One line of a job's log.
#[derive(Clone, Debug)]
pub struct LogRow {
    pub id: i64,
    pub at: chrono::DateTime<chrono::Utc>,
    pub level: String,
    pub message: String,
}
