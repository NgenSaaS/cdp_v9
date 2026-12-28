//! Jobs (E36-28): a named, ordered list of a client's pipelines that runs as one unit.
//!
//! A job is a list of stages; each stage is one or more pipelines that may run side by side. A
//! job run queues the pipelines of its first stage, and each time a stage's runs have all
//! succeeded it queues the next; the first failed or cancelled run ends the job run as failed,
//! and the stage's runs still waiting are cancelled. A failed run can be started again from the
//! stage that failed. A job may have a schedule of its own; its pipelines' own schedules are not
//! touched.
//!
//! The queue rows a job run makes carry `job_run_id` and `job_stage`, so a stage is advanced
//! when one of its runs completes (on a worker or through an agent's report) and again by the
//! scheduler's tick, whichever comes first. Advancing locks the job run's row, so two workers
//! finishing at once cannot queue a stage twice.
use crate::{Control, db_error, pipeline_key};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The most pipelines a job may hold.
pub const MAX_PIPELINES: usize = 50;
/// The most stages a job may have.
pub const MAX_STAGES: usize = 20;
/// The attempts each pipeline run of a job gets (the first and one retry).
const ATTEMPTS: i32 = 2;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("job", message).with_code("PLAT-JOB-001")
}

fn not_found(name: &str) -> Diagnostic {
    Diagnostic::invalid("job", format!("there is no job called {name}")).with_code("PLAT-JOB-404")
}

/// What a job is: its stages and, optionally, its schedule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobSpec {
    /// What it is for.
    pub description: Option<String>,
    /// Stages in order; each holds the pipelines that may run side by side.
    pub stages: Vec<Vec<String>>,
    /// A cron expression, or none for a job started by hand.
    pub cron: Option<String>,
    /// The schedule's time zone.
    pub timezone: String,
}

impl JobSpec {
    /// Reads `{description, stages: [[...]], schedule: {cron, timezone}}`.
    ///
    /// # Errors
    /// `PLAT-JOB-001` for a document without stages or with a wrong shape.
    pub fn parse(document: &Value) -> Result<Self, Diagnostic> {
        let stages = document["stages"]
            .as_array()
            .ok_or_else(|| bad("give stages: a list of lists of pipeline names"))?
            .iter()
            .map(|stage| match stage {
                Value::String(one) => Ok(vec![one.clone()]),
                Value::Array(many) => many
                    .iter()
                    .map(|p| {
                        p.as_str()
                            .map(str::to_owned)
                            .ok_or_else(|| bad("a stage lists pipeline names"))
                    })
                    .collect(),
                _ => Err(bad("a stage is a pipeline name or a list of them")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schedule = &document["schedule"];
        Ok(Self {
            description: document["description"]
                .as_str()
                .map(str::trim)
                .filter(|d| !d.is_empty())
                .map(str::to_owned),
            stages,
            cron: schedule["cron"]
                .as_str()
                .map(str::trim)
                .filter(|c| !c.is_empty())
                .map(str::to_owned),
            timezone: schedule["timezone"].as_str().unwrap_or("UTC").to_owned(),
        })
    }

    fn check(&self) -> Result<(), Diagnostic> {
        if self.stages.is_empty() || self.stages.iter().any(Vec::is_empty) {
            return Err(bad("every stage needs at least one pipeline"));
        }
        if self.stages.len() > MAX_STAGES {
            return Err(bad(format!("a job has at most {MAX_STAGES} stages")));
        }
        let all: Vec<&String> = self.stages.iter().flatten().collect();
        if all.len() > MAX_PIPELINES {
            return Err(bad(format!(
                "a job holds at most {MAX_PIPELINES} pipelines"
            )));
        }
        let mut seen = std::collections::BTreeSet::new();
        for p in &all {
            if !crate::sources::valid_name(p) {
                return Err(bad(format!("{p} is not a pipeline name")));
            }
            if !seen.insert(p.as_str()) {
                return Err(bad(format!("{p} is in the job twice")));
            }
        }
        if self
            .description
            .as_ref()
            .is_some_and(|d| d.chars().count() > 512)
        {
            return Err(bad("the description is at most 512 characters"));
        }
        Ok(())
    }
}

fn stages_of(value: &Value) -> Vec<Vec<String>> {
    serde_json::from_value(value.clone()).unwrap_or_default()
}

impl Control {
    /// Creates or replaces a job of `workspace`. Every pipeline must be registered there.
    ///
    /// # Errors
    /// `PLAT-JOB-001` for a bad name, shape, missing pipeline or schedule.
    pub fn save_job(
        &mut self,
        workspace: &str,
        name: &str,
        spec: &JobSpec,
        actor: &str,
    ) -> Result<Value, Diagnostic> {
        if !crate::sources::valid_name(name) {
            return Err(bad(
                "a job name is 1 to 64 lower-case letters, digits, - or _",
            ));
        }
        spec.check()?;
        let s = self.s().to_owned();
        let keys: Vec<String> = spec
            .stages
            .iter()
            .flatten()
            .map(|p| pipeline_key(workspace, p))
            .collect();
        let found: Vec<String> = self
            .client
            .query(
                &format!("SELECT name FROM {s}.pipelines WHERE name = ANY($1) AND workspace = $2"),
                &[&keys, &workspace],
            )
            .map_err(|e| db_error("job", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        if let Some(missing) = spec
            .stages
            .iter()
            .flatten()
            .find(|p| !found.contains(&pipeline_key(workspace, p)))
        {
            return Err(bad(format!("{missing} is not a pipeline of this client")));
        }
        let next = match &spec.cron {
            Some(cron) => Some(crate::schedule::next_fire(
                cron,
                &spec.timezone,
                Utc::now(),
            )?),
            None => None,
        };
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.job_definitions (workspace, name, description, stages, cron, timezone, next_fire_at, updated_by)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                     ON CONFLICT (workspace, name) DO UPDATE SET description = $3, stages = $4, cron = $5,
                         timezone = $6, next_fire_at = $7, updated_by = $8, updated_at = now()"
                ),
                &[
                    &workspace,
                    &name,
                    &spec.description,
                    &json!(spec.stages),
                    &spec.cron,
                    &spec.timezone,
                    &next,
                    &actor,
                ],
            )
            .map_err(|e| db_error("job", &e))?;
        self.job_def(workspace, name)
    }

    /// One job with its latest run.
    ///
    /// # Errors
    /// `PLAT-JOB-404` when there is none.
    pub fn job_def(&mut self, workspace: &str, name: &str) -> Result<Value, Diagnostic> {
        self.job_defs_where(workspace, Some(name))?
            .into_iter()
            .next()
            .ok_or_else(|| not_found(name))
    }

    /// Every job of `workspace`, each with its latest run.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn job_defs(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        self.job_defs_where(workspace, None)
    }

    fn job_defs_where(
        &mut self,
        workspace: &str,
        name: Option<&str>,
    ) -> Result<Vec<Value>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT d.name, d.description, d.stages, d.cron, d.timezone, d.enabled, d.next_fire_at,
                            d.updated_at, d.updated_by, r.id, r.state, r.created_at, r.finished_at
                     FROM {s}.job_definitions d
                     LEFT JOIN LATERAL (SELECT id, state, created_at, finished_at FROM {s}.job_runs
                                        WHERE workspace = d.workspace AND job = d.name ORDER BY id DESC LIMIT 1) r ON true
                     WHERE d.workspace = $1 AND ($2::text IS NULL OR d.name = $2) ORDER BY d.name"
                ),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("jobs", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let at = |i: usize| r.get::<_, Option<DateTime<Utc>>>(i).map(|t| t.to_rfc3339());
                let cron: Option<String> = r.get(3);
                json!({
                    "name": r.get::<_, String>(0),
                    "description": r.get::<_, Option<String>>(1),
                    "stages": r.get::<_, Value>(2),
                    "schedule": cron.map(|c| json!({
                        "cron": c, "timezone": r.get::<_, String>(4), "enabled": r.get::<_, bool>(5),
                        "next_fire_at": at(6),
                    })),
                    "updated_at": at(7),
                    "updated_by": r.get::<_, Option<String>>(8),
                    "last_run": r.get::<_, Option<i64>>(9).map(|id| json!({
                        "id": id, "state": r.get::<_, String>(10), "started_at": at(11), "finished_at": at(12),
                    })),
                })
            })
            .collect())
    }

    /// Deletes a job; its past runs are kept. A job that is running cannot be deleted.
    ///
    /// # Errors
    /// `PLAT-JOB-404`, or `PLAT-JOB-002` while it runs.
    pub fn delete_job(&mut self, workspace: &str, name: &str) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let running = self
            .client
            .query_opt(
                &format!("SELECT id FROM {s}.job_runs WHERE workspace = $1 AND job = $2 AND state = 'running'"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("job", &e))?;
        if let Some(r) = running {
            return Err(Diagnostic::invalid(
                "job",
                format!(
                    "{name} is running (job run {}); cancel it first",
                    r.get::<_, i64>(0)
                ),
            )
            .with_code("PLAT-JOB-002"));
        }
        let n = self
            .client
            .execute(
                &format!("DELETE FROM {s}.job_definitions WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("job", &e))?;
        if n == 0 {
            return Err(not_found(name));
        }
        Ok(())
    }

    /// Pauses or resumes a job's schedule.
    ///
    /// # Errors
    /// `PLAT-JOB-404`, or `PLAT-JOB-001` for a job without a schedule.
    pub fn set_job_enabled(
        &mut self,
        workspace: &str,
        name: &str,
        enabled: bool,
    ) -> Result<Value, Diagnostic> {
        let job = self.job_def(workspace, name)?;
        let Some(schedule) = job["schedule"].as_object() else {
            return Err(bad(format!("{name} has no schedule")));
        };
        let next = if enabled {
            Some(crate::schedule::next_fire(
                schedule["cron"].as_str().unwrap_or_default(),
                schedule["timezone"].as_str().unwrap_or("UTC"),
                Utc::now(),
            )?)
        } else {
            None
        };
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.job_definitions SET enabled = $3, next_fire_at = coalesce($4, next_fire_at)
                     WHERE workspace = $1 AND name = $2"
                ),
                &[&workspace, &name, &enabled, &next],
            )
            .map_err(|e| db_error("job", &e))?;
        self.job_def(workspace, name)
    }

    /// Starts a run of a job from `from_stage` (0 for the beginning) and queues that stage.
    ///
    /// # Errors
    /// `PLAT-JOB-404`; `PLAT-JOB-002` when a run of the job is already going; `PLAT-JOB-001` for
    /// a stage past the end.
    pub fn start_job(
        &mut self,
        workspace: &str,
        name: &str,
        from_stage: usize,
        reason: &str,
        actor: &str,
    ) -> Result<Value, Diagnostic> {
        let job = self.job_def(workspace, name)?;
        // A job run asked for by hand counts against the client's quota as a run does (E37-2).
        if reason != "schedule" {
            self.check_quota(workspace)?;
        }
        let stages = stages_of(&job["stages"]);
        if from_stage >= stages.len() {
            return Err(bad(format!(
                "{name} has {} stages; there is no stage {}",
                stages.len(),
                from_stage + 1
            )));
        }
        let s = self.s().to_owned();
        let stage = i32::try_from(from_stage).unwrap_or(0);
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("job run", &e))?;
        let row = tx
            .query_one(
                &format!(
                    "INSERT INTO {s}.job_runs (workspace, job, stages, state, reason, stage, from_stage, requested_by)
                     VALUES ($1, $2, $3, 'running', $4, $5, $5, $6) RETURNING id"
                ),
                &[&workspace, &name, &job["stages"], &reason, &stage, &actor],
            )
            .map_err(|e| {
                if e.code() == Some(&postgres::error::SqlState::UNIQUE_VIOLATION) {
                    Diagnostic::invalid("job", format!("{name} is already running"))
                        .with_code("PLAT-JOB-002")
                } else {
                    db_error("job run", &e)
                }
            })?;
        let id: i64 = row.get(0);
        queue_stage(&mut tx, &s, workspace, id, stage, &stages[from_stage])?;
        tx.commit().map_err(|e| db_error("job run", &e))?;
        self.job_run(workspace, id)
    }

    /// Starts a failed or cancelled run again from the stage it stopped at.
    ///
    /// # Errors
    /// `PLAT-JOB-404` for a run of another client; `PLAT-JOB-001` for a run that did not fail.
    pub fn resume_job_run(
        &mut self,
        workspace: &str,
        id: i64,
        actor: &str,
    ) -> Result<Value, Diagnostic> {
        let run = self.job_run(workspace, id)?;
        if !matches!(run["state"].as_str(), Some("failed" | "cancelled")) {
            return Err(bad(format!(
                "job run {id} did not fail; only a failed or cancelled run is resumed"
            )));
        }
        let stage = usize::try_from(run["stage"].as_i64().unwrap_or(0)).unwrap_or(0);
        self.start_job(
            workspace,
            run["job"].as_str().unwrap_or_default(),
            stage,
            "resume",
            actor,
        )
    }

    /// Cancels a running job run: its waiting pipeline runs are cancelled, runs already going
    /// are asked to stop at their next batch (E37-1), and no further stage is queued.
    ///
    /// # Errors
    /// `PLAT-JOB-404`, or `PLAT-JOB-001` for a run that is not running.
    pub fn cancel_job_run(&mut self, workspace: &str, id: i64) -> Result<Value, Diagnostic> {
        let s = self.s().to_owned();
        let n = self
            .client
            .execute(
                &format!(
                    "UPDATE {s}.job_runs SET state = 'cancelled', finished_at = now(), error = 'cancelled'
                     WHERE id = $1 AND workspace = $2 AND state = 'running'"
                ),
                &[&id, &workspace],
            )
            .map_err(|e| db_error("job run", &e))?;
        if n == 0 {
            self.job_run(workspace, id)?;
            return Err(bad(format!("job run {id} is not running")));
        }
        self.client
            .execute(
                &format!("UPDATE {s}.jobs SET state = 'cancelled', finished_at = now() WHERE job_run_id = $1 AND state = 'queued'"),
                &[&id],
            )
            .map_err(|e| db_error("job run", &e))?;
        self.client
            .execute(
                &format!(
                    "UPDATE {s}.jobs SET stop_requested_at = coalesce(stop_requested_at, now())
                     WHERE job_run_id = $1 AND state = 'running'"
                ),
                &[&id],
            )
            .map_err(|e| db_error("job run", &e))?;
        self.job_run(workspace, id)
    }

    /// One run of a job: each stage and, for each pipeline, its run.
    ///
    /// # Errors
    /// `PLAT-JOB-404` when there is no such run for this client.
    pub fn job_run(&mut self, workspace: &str, id: i64) -> Result<Value, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!(
                    "SELECT id, job, stages, state, reason, stage, from_stage, requested_by, error, created_at, finished_at
                     FROM {s}.job_runs WHERE id = $1 AND workspace = $2"
                ),
                &[&id, &workspace],
            )
            .map_err(|e| db_error("job run", &e))?
            .ok_or_else(|| {
                Diagnostic::invalid("job run", format!("there is no job run {id}")).with_code("PLAT-JOB-404")
            })?;
        let runs = self
            .client
            .query(
                &format!(
                    "SELECT pipeline, job_stage, id, state, rows_written, started_at, finished_at, error, ran_on
                     FROM {s}.jobs WHERE job_run_id = $1 ORDER BY id"
                ),
                &[&id],
            )
            .map_err(|e| db_error("job run", &e))?;
        let at = |t: Option<DateTime<Utc>>| t.map(|t| t.to_rfc3339());
        let stages = stages_of(&row.get::<_, Value>(2));
        let current: i32 = row.get(5);
        let from: i32 = row.get(6);
        let view: Vec<Value> = stages
            .iter()
            .enumerate()
            .map(|(i, pipelines)| {
                let i32_index = i32::try_from(i).unwrap_or(i32::MAX);
                json!({
                    "stage": i,
                    "pipelines": pipelines.iter().map(|p| {
                        let key = pipeline_key(workspace, p);
                        let mine = runs.iter().rev().find(|r| r.get::<_, String>(0) == key && r.get::<_, Option<i32>>(1) == Some(i32_index));
                        let skipped = i32_index < from;
                        json!({
                            "pipeline": p,
                            "run": mine.map(|r| json!({
                                "id": r.get::<_, i64>(2), "state": r.get::<_, String>(3), "rows_written": r.get::<_, Option<i64>>(4),
                                "started_at": at(r.get(5)), "finished_at": at(r.get(6)), "error": r.get::<_, Option<String>>(7),
                                "ran_on": r.get::<_, Option<String>>(8),
                            })),
                            "state": mine.map_or(if skipped { "skipped" } else { "waiting" }.to_owned(), |r| r.get::<_, String>(3)),
                        })
                    }).collect::<Vec<_>>(),
                })
            })
            .collect();
        Ok(json!({
            "id": row.get::<_, i64>(0), "job": row.get::<_, String>(1), "state": row.get::<_, String>(3),
            "reason": row.get::<_, String>(4), "stage": current, "from_stage": from,
            "requested_by": row.get::<_, Option<String>>(7), "error": row.get::<_, Option<String>>(8),
            "started_at": at(row.get(9)), "finished_at": at(row.get(10)), "stages": view,
        }))
    }

    /// The latest runs of a job, newest first.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn job_runs(
        &mut self,
        workspace: &str,
        name: &str,
        limit: i64,
    ) -> Result<Vec<Value>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT id, state, reason, stage, created_at, finished_at, error, requested_by,
                            jsonb_array_length(stages)
                     FROM {s}.job_runs WHERE workspace = $1 AND job = $2 ORDER BY id DESC LIMIT $3"
                ),
                &[&workspace, &name, &limit.clamp(1, 200)],
            )
            .map_err(|e| db_error("job runs", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let at = |i: usize| r.get::<_, Option<DateTime<Utc>>>(i).map(|t| t.to_rfc3339());
                json!({
                    "id": r.get::<_, i64>(0), "state": r.get::<_, String>(1), "reason": r.get::<_, String>(2),
                    "stage": r.get::<_, i32>(3), "stages": r.get::<_, i32>(8), "started_at": at(4), "finished_at": at(5),
                    "error": r.get::<_, Option<String>>(6), "requested_by": r.get::<_, Option<String>>(7),
                })
            })
            .collect())
    }

    /// Moves every running job run on as far as its pipeline runs allow. Returns how many
    /// changed (a stage queued, or the run ended).
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn advance_jobs(&mut self) -> Result<usize, Diagnostic> {
        let s = self.s().to_owned();
        let ids: Vec<i64> = self
            .client
            .query(
                &format!("SELECT id FROM {s}.job_runs WHERE state = 'running' ORDER BY id"),
                &[],
            )
            .map_err(|e| db_error("advance jobs", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let mut changed = 0;
        for id in ids {
            if self.advance_job_run(id)? {
                changed += 1;
            }
        }
        Ok(changed)
    }

    /// Moves one job run on: when its stage's runs all succeeded the next stage is queued (or
    /// the run succeeds after the last); when one failed or was cancelled the run fails.
    /// Returns whether anything changed.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn advance_job_run(&mut self, id: i64) -> Result<bool, Diagnostic> {
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("advance job", &e))?;
        let Some(run) = tx
            .query_opt(
                &format!("SELECT workspace, stages, stage FROM {s}.job_runs WHERE id = $1 AND state = 'running' FOR UPDATE"),
                &[&id],
            )
            .map_err(|e| db_error("advance job", &e))?
        else {
            return Ok(false);
        };
        let (workspace, stages, stage): (String, Value, i32) = (run.get(0), run.get(1), run.get(2));
        let stages = stages_of(&stages);
        let outcomes = tx
            .query(
                &format!("SELECT pipeline, state, id FROM {s}.jobs WHERE job_run_id = $1 AND job_stage = $2"),
                &[&id, &stage],
            )
            .map_err(|e| db_error("advance job", &e))?;
        if let Some(bad_run) = outcomes
            .iter()
            .find(|r| matches!(r.get::<_, &str>(1), "failed" | "cancelled"))
        {
            let message = format!(
                "{} {} (run #{})",
                crate::key_name(bad_run.get::<_, &str>(0)),
                if bad_run.get::<_, &str>(1) == "failed" {
                    "failed"
                } else {
                    "was cancelled"
                },
                bad_run.get::<_, i64>(2)
            );
            tx.execute(
                &format!("UPDATE {s}.jobs SET state = 'cancelled', finished_at = now() WHERE job_run_id = $1 AND state = 'queued'"),
                &[&id],
            )
            .map_err(|e| db_error("advance job", &e))?;
            tx.execute(
                &format!("UPDATE {s}.job_runs SET state = 'failed', finished_at = now(), error = $2 WHERE id = $1"),
                &[&id, &message],
            )
            .map_err(|e| db_error("advance job", &e))?;
            tx.commit().map_err(|e| db_error("advance job", &e))?;
            return Ok(true);
        }
        if outcomes.is_empty() || !outcomes.iter().all(|r| r.get::<_, &str>(1) == "succeeded") {
            return Ok(false);
        }
        let next = usize::try_from(stage)
            .unwrap_or(usize::MAX)
            .saturating_add(1);
        if next >= stages.len() {
            tx.execute(
                &format!(
                    "UPDATE {s}.job_runs SET state = 'succeeded', finished_at = now() WHERE id = $1"
                ),
                &[&id],
            )
            .map_err(|e| db_error("advance job", &e))?;
        } else {
            let next_i32 = i32::try_from(next).unwrap_or(i32::MAX);
            queue_stage(&mut tx, &s, &workspace, id, next_i32, &stages[next])?;
            tx.execute(
                &format!("UPDATE {s}.job_runs SET stage = $2 WHERE id = $1"),
                &[&id, &next_i32],
            )
            .map_err(|e| db_error("advance job", &e))?;
        }
        tx.commit().map_err(|e| db_error("advance job", &e))?;
        Ok(true)
    }

    /// Starts the jobs whose schedule is due, once each; a job still running from its last
    /// fire time is not started again (the fire time is skipped). Returns `(workspace, job,
    /// run or none)` for each due job.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn fire_due_jobs(
        &mut self,
        now: DateTime<Utc>,
    ) -> Result<Vec<(String, String, Option<i64>)>, Diagnostic> {
        let s = self.s().to_owned();
        let due: Vec<(String, String, String, String)> = self
            .client
            .query(
                &format!(
                    "SELECT workspace, name, cron, timezone FROM {s}.job_definitions
                     WHERE enabled AND cron IS NOT NULL AND next_fire_at <= $1 ORDER BY next_fire_at"
                ),
                &[&now],
            )
            .map_err(|e| db_error("due jobs", &e))?
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
            .collect();
        let mut fired = Vec::new();
        for (workspace, name, cron, timezone) in due {
            let next = crate::schedule::next_fire(&cron, &timezone, now).ok();
            self.client
                .execute(
                    &format!("UPDATE {s}.job_definitions SET next_fire_at = $3 WHERE workspace = $1 AND name = $2"),
                    &[&workspace, &name, &next],
                )
                .map_err(|e| db_error("due jobs", &e))?;
            let run = self
                .start_job(&workspace, &name, 0, "schedule", "scheduler")
                .ok()
                .and_then(|r| r["id"].as_i64());
            fired.push((workspace, name, run));
        }
        Ok(fired)
    }

    /// The job run a queued pipeline run belongs to, if any.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn job_run_of(&mut self, run: i64) -> Result<Option<i64>, Diagnostic> {
        let s = self.s().to_owned();
        Ok(self
            .client
            .query_opt(
                &format!("SELECT job_run_id FROM {s}.jobs WHERE id = $1"),
                &[&run],
            )
            .map_err(|e| db_error("job run", &e))?
            .and_then(|r| r.get(0)))
    }
}

/// Queues the pipelines of one stage of a job run, each with its current version.
fn queue_stage(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    workspace: &str,
    run: i64,
    stage: i32,
    pipelines: &[String],
) -> Result<(), Diagnostic> {
    for p in pipelines {
        let key = pipeline_key(workspace, p);
        let n = tx
            .execute(
                &format!(
                    "INSERT INTO {s}.jobs (pipeline, version, scheduled_for, reason, depends_on, max_attempts, parameters, job_run_id, job_stage)
                     SELECT p.name, p.version, now(), 'job', '{{}}', $2, '{{}}'::jsonb, $3, $4
                     FROM {s}.pipelines p WHERE p.name = $1"
                ),
                &[&key, &ATTEMPTS, &run, &stage],
            )
            .map_err(|e| db_error("job run", &e))?;
        if n == 0 {
            return Err(bad(format!("{p} is no longer registered")));
        }
    }
    Ok(())
}
