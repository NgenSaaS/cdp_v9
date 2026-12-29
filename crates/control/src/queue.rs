//! The job queue: triggers, claims under leases, heartbeats, retries.
use crate::registry::DEFAULT_ATTEMPTS;
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use std::collections::BTreeMap;

/// A claimed job.
#[derive(Clone, Debug)]
pub struct Job {
    pub id: i64,
    pub pipeline: String,
    pub version: i32,
    pub scheduled_for: DateTime<Utc>,
    /// This attempt's number, from 1.
    pub attempt: i32,
    pub max_attempts: i32,
    /// Run parameter values the job was triggered with (E2-6).
    pub parameters: BTreeMap<String, String>,
}

/// A job as listed.
#[derive(Clone, Debug)]
pub struct JobRow {
    pub id: i64,
    /// The customer's workspace.
    pub workspace: String,
    /// The pipeline's name as the customer gave it (without the workspace).
    pub pipeline: String,
    pub version: i32,
    pub scheduled_for: DateTime<Utc>,
    pub reason: String,
    pub state: String,
    pub attempts: i32,
    pub max_attempts: i32,
    pub run_id: Option<String>,
    pub rows_read: Option<i64>,
    pub rows_written: Option<i64>,
    pub bytes_written: Option<i64>,
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub parameters: BTreeMap<String, String>,
    /// The worker that took the run, or `agent:<name>` for a client agent; `None` before it starts.
    pub ran_on: Option<String>,
    /// When someone asked a running job to stop (E37-1); it stops at its next batch.
    pub stop_requested_at: Option<DateTime<Utc>>,
    /// Who asked it to stop.
    pub stop_requested_by: Option<String>,
}

/// The columns [`job_row`] reads, in order.
pub(crate) const JOB_COLUMNS: &str =
    "id, pipeline, version, scheduled_for, reason, state, attempts,
    max_attempts, run_id, rows_read, rows_written, error, created_at, started_at, finished_at,
    bytes_written, parameters, ran_on, stop_requested_at, stop_requested_by";

pub(crate) fn job_row(row: &postgres::Row) -> JobRow {
    let key: String = row.get(1);
    JobRow {
        id: row.get(0),
        workspace: crate::key_workspace(&key).to_owned(),
        pipeline: crate::key_name(&key).to_owned(),
        version: row.get(2),
        scheduled_for: row.get(3),
        reason: row.get(4),
        state: row.get(5),
        attempts: row.get(6),
        max_attempts: row.get(7),
        run_id: row.get(8),
        rows_read: row.get(9),
        rows_written: row.get(10),
        error: row.get(11),
        created_at: row.get(12),
        started_at: row.get(13),
        finished_at: row.get(14),
        bytes_written: row.get(15),
        parameters: parameters(row.get(16)),
        ran_on: row.get(17),
        stop_requested_at: row.get(18),
        stop_requested_by: row.get(19),
    }
}

/// Values stored as a JSON object of strings.
pub(crate) fn parameters(value: serde_json::Value) -> BTreeMap<String, String> {
    serde_json::from_value(value).unwrap_or_default()
}

/// A file a run produced, kept with its job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Artifact {
    pub name: String,
    pub media_type: String,
    pub content: String,
}

/// What a heartbeat found (E37-1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lease {
    /// The lease was renewed; carry on.
    Held,
    /// The lease was renewed, and someone asked the run to stop.
    Stop {
        /// Who asked.
        by: String,
    },
    /// The job is no longer this worker's (the lease ran out and it was taken back).
    Lost,
}

/// How a run ended.
pub enum Outcome {
    Succeeded {
        run_id: String,
        rows_read: u64,
        rows_written: u64,
        /// In-memory size of the batches written.
        bytes_written: u64,
        /// The run's evidence bundle, stored with the job.
        artifacts: Vec<Artifact>,
        /// The datasets it read and wrote, for the catalog.
        lineage: Option<crate::catalog::RunLineage>,
    },
    Failed {
        error: String,
    },
}

/// The wait before retry `attempt` (1-based): 30 s doubling, at most an hour.
#[must_use]
pub fn backoff_seconds(attempt: i32) -> i64 {
    let exponent = u32::try_from(attempt.saturating_sub(1)).unwrap_or(0).min(7);
    (30_i64 << exponent).min(3600)
}

impl Control {
    /// Queues a run now, outside the schedule. Its dependencies are the
    /// schedule's, if it has one.
    ///
    /// # Errors
    /// Returns a diagnostic when the pipeline is not registered.
    pub fn trigger(&mut self, pipeline: &str, now: DateTime<Utc>) -> Result<i64, Diagnostic> {
        self.trigger_with(pipeline, now, &BTreeMap::new())
    }

    /// [`Self::trigger`] with run parameter values, kept with the job and
    /// applied by the worker. The caller checks them against the pipeline.
    ///
    /// # Errors
    /// Returns a diagnostic when the pipeline is not registered.
    pub fn trigger_with(
        &mut self,
        pipeline: &str,
        now: DateTime<Utc>,
        parameters: &BTreeMap<String, String>,
    ) -> Result<i64, Diagnostic> {
        // A run asked for by hand counts against its client's quota (E37-2); the scheduler's
        // fire times do not, so a schedule is never lost to a busy hour.
        self.check_quota(crate::key_workspace(pipeline))?;
        let s = self.s().to_owned();
        let parameters = serde_json::to_value(parameters).unwrap_or_default();
        let row = self
            .client
            .query_opt(
                &format!(
                    "INSERT INTO {s}.jobs (pipeline, version, scheduled_for, reason, depends_on, max_attempts, parameters)
                     SELECT p.name, p.version, $2, 'trigger',
                            coalesce(sc.depends_on, '{{}}'), coalesce(sc.max_attempts, $3), $4
                     FROM {s}.pipelines p LEFT JOIN {s}.schedules sc ON sc.pipeline = p.name
                     WHERE p.name = $1
                     RETURNING id"
                ),
                &[&pipeline, &now, &DEFAULT_ATTEMPTS, &parameters],
            )
            .map_err(|e| db_error("trigger", &e))?
            .ok_or_else(|| {
                Diagnostic::invalid("pipeline", format!("{pipeline} is not registered"))
                    .with_code("PLAT-CTL-003")
            })?;
        Ok(row.get(0))
    }

    /// Claims the next runnable job: queued, due, no run of the same
    /// pipeline in progress, and every dependency succeeded for the same
    /// fire time or a later one. Among the runnable jobs, a customer with fewer
    /// runs going right now goes first, so one customer with many queued runs
    /// cannot take every worker; within a customer the oldest fire time goes first.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn claim(&mut self, worker: &str, lease_seconds: i32) -> Result<Option<Job>, Diagnostic> {
        self.claim_for(worker, lease_seconds, None)
    }

    /// As [`Control::claim`], for the jobs of pipelines that run on this client agent (E36-24).
    /// A cloud worker never takes those, and an agent takes nothing else.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn claim_for_agent(
        &mut self,
        agent_id: &str,
        worker: &str,
        lease_seconds: i32,
    ) -> Result<Option<Job>, Diagnostic> {
        self.claim_for(worker, lease_seconds, Some(agent_id))
    }

    #[allow(clippy::too_many_lines)] // the one claim query, shared by workers and agents
    fn claim_for(
        &mut self,
        worker: &str,
        lease_seconds: i32,
        agent: Option<&str>,
    ) -> Result<Option<Job>, Diagnostic> {
        let s = self.s().to_owned();
        let owner = if agent.is_some() {
            "EXISTS (SELECT 1 FROM {s}.pipelines pg WHERE pg.name = q.pipeline AND pg.agent_id = $3)"
        } else {
            "NOT EXISTS (SELECT 1 FROM {s}.pipelines pg WHERE pg.name = q.pipeline AND pg.agent_id IS NOT NULL)"
        }
        .replace("{s}", &s);
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("claim", &e))?;
        // Claims are short; serialising them keeps "one run per pipeline" exact.
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            &[&format!("cdp-claim-{s}")],
        )
        .map_err(|e| db_error("claim", &e))?;
        let lease = f64::from(lease_seconds);
        let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&worker, &lease];
        if let Some(agent) = &agent {
            params.push(agent);
        }
        let row = tx
            .query_opt(
                &format!(
                    "UPDATE {s}.jobs j SET state = 'running', lease_owner = $1,
                         ran_on = CASE WHEN $1 LIKE 'agent:%'
                             THEN 'agent:' || coalesce((SELECT g.name FROM {s}.agents g WHERE 'agent:' || g.id = $1), substr($1, 7))
                             ELSE $1 END,
                         lease_until = now() + make_interval(secs => $2),
                         heartbeat_at = now(), started_at = now(), attempts = attempts + 1,
                         error = NULL
                     WHERE j.id = (
                         SELECT q.id FROM {s}.jobs q
                         WHERE q.state = 'queued' AND q.run_after <= now()
                           AND {owner}
                           AND NOT EXISTS (SELECT 1 FROM {s}.jobs r
                                           WHERE r.pipeline = q.pipeline AND r.state = 'running')
                           AND NOT EXISTS (
                               SELECT 1 FROM {s}.pipelines pp
                               JOIN {s}.customer_accounts a ON a.id = pp.workspace
                               WHERE pp.name = q.pipeline
                                 AND (a.status <> 'active'
                                      OR (a.max_concurrent_runs IS NOT NULL AND (
                                          SELECT count(*) FROM {s}.jobs r2
                                          JOIN {s}.pipelines p2 ON p2.name = r2.pipeline
                                          WHERE r2.state = 'running' AND p2.workspace = pp.workspace
                                         ) >= a.max_concurrent_runs)
                                      OR (a.max_rows_per_day IS NOT NULL AND (
                                          SELECT coalesce(sum(r4.rows_written), 0) FROM {s}.jobs r4
                                          JOIN {s}.pipelines p4 ON p4.name = r4.pipeline
                                          WHERE p4.workspace = pp.workspace
                                            AND r4.finished_at > now() - interval '24 hours'
                                         ) >= a.max_rows_per_day)))
                           AND NOT EXISTS (
                               SELECT 1 FROM unnest(q.depends_on) AS d(name)
                               WHERE NOT EXISTS (
                                   SELECT 1 FROM {s}.jobs u
                                   WHERE u.pipeline = d.name AND u.state = 'succeeded'
                                     AND u.scheduled_for >= q.scheduled_for))
                         ORDER BY (SELECT count(*) FROM {s}.jobs r3
                                   JOIN {s}.pipelines p3 ON p3.name = r3.pipeline
                                   JOIN {s}.pipelines pq ON pq.name = q.pipeline
                                   WHERE r3.state = 'running' AND p3.workspace = pq.workspace),
                                  q.scheduled_for, q.id
                         FOR UPDATE SKIP LOCKED
                         LIMIT 1)
                     RETURNING j.id, j.pipeline, j.version, j.scheduled_for, j.attempts, j.max_attempts,
                               j.parameters"
                ),
                &params,
            )
            .map_err(|e| db_error("claim", &e))?;
        tx.commit().map_err(|e| db_error("claim", &e))?;
        Ok(row.map(|row| Job {
            id: row.get(0),
            pipeline: row.get(1),
            version: row.get(2),
            scheduled_for: row.get(3),
            attempt: row.get(4),
            max_attempts: row.get(5),
            parameters: parameters(row.get(6)),
        }))
    }

    /// Extends a lease; false when the worker no longer holds it.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn heartbeat(
        &mut self,
        job: i64,
        worker: &str,
        lease_seconds: i32,
    ) -> Result<bool, Diagnostic> {
        self.heartbeat_lease(job, worker, lease_seconds)
            .map(|lease| lease != Lease::Lost)
    }

    /// Keeps a running job's lease and says whether someone asked it to stop (E37-1).
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn heartbeat_lease(
        &mut self,
        job: i64,
        worker: &str,
        lease_seconds: i32,
    ) -> Result<Lease, Diagnostic> {
        let s = self.s().to_owned();
        let row = self
            .client
            .query_opt(
                &format!(
                    "UPDATE {s}.jobs SET lease_until = now() + make_interval(secs => $3),
                         heartbeat_at = now()
                     WHERE id = $1 AND lease_owner = $2 AND state = 'running'
                     RETURNING stop_requested_at IS NOT NULL, coalesce(stop_requested_by, '')"
                ),
                &[&job, &worker, &f64::from(lease_seconds)],
            )
            .map_err(|e| db_error("heartbeat", &e))?;
        Ok(match row {
            None => Lease::Lost,
            Some(row) if row.get::<_, bool>(0) => Lease::Stop { by: row.get(1) },
            Some(_) => Lease::Held,
        })
    }

    /// Records how a run ended. A failure with attempts left is queued again
    /// after [`backoff_seconds`]. Returns false when the worker had lost its
    /// lease (the job was already reclaimed), in which case nothing changes.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn complete(
        &mut self,
        job: &Job,
        worker: &str,
        outcome: &Outcome,
    ) -> Result<bool, Diagnostic> {
        let s = self.s().to_owned();
        let mut tx = self
            .client
            .transaction()
            .map_err(|e| db_error("complete", &e))?;
        let changed = match outcome {
            Outcome::Succeeded {
                run_id,
                rows_read,
                rows_written,
                bytes_written,
                artifacts,
                lineage,
            } => {
                let changed = tx
                    .execute(
                        &format!(
                            "UPDATE {s}.jobs SET state = 'succeeded', run_id = $3, rows_read = $4,
                                 rows_written = $5, bytes_written = $6, finished_at = now(),
                                 lease_owner = NULL, lease_until = NULL
                             WHERE id = $1 AND lease_owner = $2 AND state = 'running'"
                        ),
                        &[
                            &job.id,
                            &worker,
                            run_id,
                            &i64::try_from(*rows_read).unwrap_or(i64::MAX),
                            &i64::try_from(*rows_written).unwrap_or(i64::MAX),
                            &i64::try_from(*bytes_written).unwrap_or(i64::MAX),
                        ],
                    )
                    .map_err(|e| db_error("complete", &e))?;
                if changed == 1 {
                    for artifact in artifacts {
                        tx.execute(
                            &format!(
                                "INSERT INTO {s}.artifacts (job_id, name, media_type, content)
                                 VALUES ($1, $2, $3, $4)
                                 ON CONFLICT (job_id, name) DO UPDATE SET media_type = $3,
                                     content = $4, created_at = now()"
                            ),
                            &[
                                &job.id,
                                &artifact.name,
                                &artifact.media_type,
                                // Defence in depth (E8-3): no registered secret is stored.
                                &platform_core::redact(&artifact.content),
                            ],
                        )
                        .map_err(|e| db_error("complete", &e))?;
                    }
                    if let Some(lineage) = lineage {
                        crate::catalog::record(&mut tx, &s, job.id, &job.pipeline, lineage)?;
                        // What the run wrote, against each dataset's history (E38-5).
                        crate::anomalies::check_job(&mut tx, &s, job.id, &job.pipeline)?;
                    }
                }
                changed
            }
            Outcome::Failed { error } => tx
                .execute(
                    &format!(
                        "UPDATE {s}.jobs SET
                             state = CASE WHEN stop_requested_at IS NOT NULL THEN 'cancelled'
                                          WHEN attempts < max_attempts THEN 'queued' ELSE 'failed' END,
                             run_after = now() + make_interval(secs => $4),
                             finished_at = CASE WHEN stop_requested_at IS NULL AND attempts < max_attempts
                                                THEN NULL ELSE now() END,
                             error = $3, lease_owner = NULL, lease_until = NULL
                         WHERE id = $1 AND lease_owner = $2 AND state = 'running'"
                    ),
                    &[
                        &job.id,
                        &worker,
                        &platform_core::redact(error),
                        #[allow(clippy::cast_precision_loss)]
                        &(backoff_seconds(job.attempt) as f64),
                    ],
                )
                .map_err(|e| db_error("complete", &e))?,
        };
        tx.commit().map_err(|e| db_error("complete", &e))?;
        // A run that belongs to a job moves the job on at once (E36-28). If that fails, the
        // scheduler's next tick does it, so the run's own outcome stands either way.
        if changed == 1
            && let Ok(Some(run)) = self.job_run_of(job.id)
        {
            let _ = self.advance_job_run(run);
        }
        Ok(changed == 1)
    }

    /// Requeues jobs whose worker stopped heartbeating; a job out of attempts
    /// fails instead. Returns how many were reclaimed.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn reap(&mut self) -> Result<u64, Diagnostic> {
        let s = self.s().to_owned();
        // Each job reclaimed adds to the lease_reaps counter (E39-1), in the same statement.
        let row = self
            .client
            .query_one(
                &format!(
                    "WITH reaped AS (UPDATE {s}.jobs SET
                         state = CASE WHEN stop_requested_at IS NOT NULL THEN 'cancelled'
                                      WHEN attempts < max_attempts THEN 'queued' ELSE 'failed' END,
                         finished_at = CASE WHEN stop_requested_at IS NULL AND attempts < max_attempts
                                            THEN NULL ELSE now() END,
                         error = 'the worker stopped responding (lease ' || lease_owner || ' expired)',
                         lease_owner = NULL, lease_until = NULL, run_after = now()
                     WHERE state = 'running' AND lease_until < now()
                     RETURNING 1),
                     n AS (SELECT count(*) AS c FROM reaped),
                     bump AS (INSERT INTO {s}.counters (name, value)
                              SELECT 'lease_reaps', c FROM n WHERE c > 0
                              ON CONFLICT (name) DO UPDATE SET value = {s}.counters.value + EXCLUDED.value)
                     SELECT c FROM n"
                ),
                &[],
            )
            .map_err(|e| db_error("reap", &e))?;
        Ok(u64::try_from(row.get::<_, i64>(0)).unwrap_or(0))
    }

    /// Records a run that happened outside the platform (E39-8): a portable or sealed file run
    /// on a machine of the client's own, reported afterwards. It becomes a finished job like any
    /// other (`reason` `external`, `ran_on` `own:<host>`), through the same completion: its
    /// evidence, catalog lineage, anomaly checks and usage. A failed report is not retried.
    /// `version` of `None` is the pipeline's current version.
    ///
    /// # Errors
    /// `PLAT-CTL-404` for an unknown pipeline or version; a database diagnostic.
    pub fn record_external_run(
        &mut self,
        pipeline: &str,
        version: Option<i32>,
        started_at: DateTime<Utc>,
        host: &str,
        outcome: &Outcome,
    ) -> Result<i64, Diagnostic> {
        let s = self.s().to_owned();
        let owner = format!("own:{host}");
        let row = self
            .client
            .query_opt(
                &format!(
                    "INSERT INTO {s}.jobs (pipeline, version, scheduled_for, reason, max_attempts, attempts,
                         state, lease_owner, lease_until, ran_on, started_at, heartbeat_at)
                     SELECT p.name, coalesce($2, p.version), $3, 'external', 1, 1,
                            'running', $4, now() + interval '1 minute', $4, $3, now()
                     FROM {s}.pipelines p
                     WHERE p.name = $1
                       AND ($2::int IS NULL OR EXISTS (SELECT 1 FROM {s}.pipeline_versions v
                                                       WHERE v.name = p.name AND v.version = $2))
                     ON CONFLICT (pipeline, scheduled_for) DO NOTHING
                     RETURNING id, version, scheduled_for"
                ),
                &[&pipeline, &version, &started_at, &owner],
            )
            .map_err(|e| db_error("record_external_run", &e))?
            .ok_or_else(|| {
                Diagnostic::invalid(
                    "pipeline",
                    format!("no pipeline {pipeline} with that version, or this run was reported already"),
                )
                .with_code("PLAT-CTL-003")
            })?;
        let job = Job {
            id: row.get(0),
            pipeline: pipeline.to_owned(),
            version: row.get(1),
            scheduled_for: row.get(2),
            attempt: 1,
            max_attempts: 1,
            parameters: BTreeMap::new(),
        };
        self.complete(&job, &owner, outcome)?;
        Ok(job.id)
    }

    /// Records that a worker slot is alive and polling for work (E39-1). The metrics count a
    /// slot seen in the last two minutes, or one holding a running job's lease.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn worker_seen(&mut self, slot: &str) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .batch_execute(&format!(
                "DELETE FROM {s}.worker_slots WHERE seen_at < now() - interval '1 day'"
            ))
            .map_err(|e| db_error("worker_seen", &e))?;
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.worker_slots (slot) VALUES ($1)
                     ON CONFLICT (slot) DO UPDATE SET seen_at = now()"
                ),
                &[&slot],
            )
            .map_err(|e| db_error("worker_seen", &e))?;
        Ok(())
    }

    /// Cancels a queued job at once, or asks a running one to stop (E37-1). A running job stops
    /// at its next batch, before its sink commits, and then ends as `cancelled` with no retry.
    ///
    /// # Errors
    /// Returns a diagnostic when the job has already finished.
    pub fn cancel(&mut self, job: i64) -> Result<(), Diagnostic> {
        self.cancel_by(job, "").map(|_| ())
    }

    /// [`Control::cancel`], recording who asked. True when the job was running and was asked
    /// to stop; false when it was queued and is cancelled already.
    ///
    /// # Errors
    /// Returns a diagnostic when the job has already finished.
    pub fn cancel_by(&mut self, job: i64, by: &str) -> Result<bool, Diagnostic> {
        let s = self.s().to_owned();
        let queued = self
            .client
            .execute(
                &format!(
                    "UPDATE {s}.jobs SET state = 'cancelled', finished_at = now(),
                         stop_requested_at = now(), stop_requested_by = nullif($2, '')
                     WHERE id = $1 AND state = 'queued'"
                ),
                &[&job, &by],
            )
            .map_err(|e| db_error("cancel", &e))?;
        if queued == 1 {
            return Ok(false);
        }
        let running = self
            .client
            .execute(
                &format!(
                    "UPDATE {s}.jobs SET stop_requested_at = coalesce(stop_requested_at, now()),
                         stop_requested_by = coalesce(stop_requested_by, nullif($2, ''))
                     WHERE id = $1 AND state = 'running'"
                ),
                &[&job, &by],
            )
            .map_err(|e| db_error("cancel", &e))?;
        if running == 1 {
            return Ok(true);
        }
        let row = self.job(job)?;
        Err(Diagnostic::invalid(
            "job",
            format!("job {job} has already finished ({})", row.state),
        )
        .with_code("PLAT-CTL-004"))
    }

    /// The most recent jobs, newest first, optionally for one pipeline.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn jobs(&mut self, pipeline: Option<&str>, limit: i64) -> Result<Vec<JobRow>, Diagnostic> {
        self.jobs_in("default", pipeline, limit)
    }

    /// The most recent jobs of one customer's workspace, optionally for one pipeline (by the
    /// customer's name for it).
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn jobs_in(
        &mut self,
        workspace: &str,
        pipeline: Option<&str>,
        limit: i64,
    ) -> Result<Vec<JobRow>, Diagnostic> {
        let key = pipeline.map(|p| crate::pipeline_key(workspace, p));
        let pipeline = key.as_deref();
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {JOB_COLUMNS}
                     FROM {s}.jobs
                     WHERE ($1::text IS NULL OR pipeline = $1)
                       AND pipeline IN (SELECT name FROM {s}.pipelines WHERE workspace = $3)
                     ORDER BY id DESC LIMIT $2"
                ),
                &[&pipeline, &limit, &workspace],
            )
            .map_err(|e| db_error("jobs", &e))?;
        Ok(rows.iter().map(job_row).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_up_to_an_hour() {
        assert_eq!(
            (1..=9).map(backoff_seconds).collect::<Vec<_>>(),
            [30, 60, 120, 240, 480, 960, 1920, 3600, 3600]
        );
    }
}
