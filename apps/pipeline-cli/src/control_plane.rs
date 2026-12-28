//! Scheduler and worker processes over the control database (E9-3, E9-4).
//!
//! `pipeline scheduler` queues due fire times; `pipeline worker` claims jobs
//! and runs them in-process under a heartbeated lease. Both are safe to run
//! as several replicas: one scheduler acts at a time, and a claimed job
//! belongs to one worker until its lease lapses.
use crate::{RunOptions, run_yaml_with};
use chrono::Utc;
use control::Control;
use control::audit::{AuditEntry, AuditOutcome};
use control::queue::{Artifact, Job, Outcome};
use platform_core::Diagnostic;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Where the control tables live.
#[derive(Clone, Debug)]
pub struct ControlDb {
    pub url: String,
    pub schema: String,
}

impl ControlDb {
    /// Connects and migrates.
    ///
    /// # Errors
    /// Returns a connection or migration diagnostic.
    pub fn connect(&self) -> Result<Control, Diagnostic> {
        Control::connect(&self.url, &self.schema)
    }
}

/// The user the CLI acts for in the audit log: `CDP_ACTOR`, else the
/// operating-system user.
#[must_use]
pub fn cli_actor() -> String {
    ["CDP_ACTOR", "USER", "USERNAME"]
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|v| !v.trim().is_empty()))
        .unwrap_or_else(|| "unknown".to_owned())
}

/// Runs a privileged control action between two audit entries (E8-5): one
/// before (the action does not run if it cannot be written) and one with
/// the outcome.
///
/// # Errors
/// Returns the audit write's or the action's diagnostic.
pub fn audited<T>(
    control: &mut Control,
    actor: &str,
    action: &str,
    resource: &str,
    run: impl FnOnce(&mut Control) -> Result<T, Diagnostic>,
    detail: impl FnOnce(&T) -> String,
) -> Result<T, Diagnostic> {
    let entry = |outcome, detail| AuditEntry {
        actor: actor.to_owned(),
        role: None,
        action: action.to_owned(),
        resource: resource.to_owned(),
        outcome,
        detail,
        source: "cli".to_owned(),
    };
    control.audit(&entry(AuditOutcome::Allowed, None))?;
    let result = run(control);
    let outcome = match &result {
        Ok(value) => entry(AuditOutcome::Succeeded, Some(detail(value))),
        Err(error) => entry(AuditOutcome::Failed, Some(error.code.clone())),
    };
    if let Err(error) = control.audit(&outcome) {
        eprintln!("warning: {action} on {resource} ran but its outcome was not audited: {error}");
    }
    result
}

/// Worker settings.
#[derive(Clone, Debug)]
pub struct WorkerOptions {
    pub id: String,
    pub concurrency: usize,
    pub lease_seconds: i32,
    pub poll: Duration,
    /// Stop when nothing is runnable instead of waiting for work.
    pub once: bool,
    pub run: RunOptions,
    /// Set to stop claiming: runs in progress finish, then the worker
    /// returns (`pipeline worker` sets it on SIGTERM and Ctrl-C).
    pub stop: Arc<AtomicBool>,
    /// The longest a run may take, and the default for pipelines with no `spec.timeout`
    /// (`CDP_MAX_RUN_SECONDS`, default a day); `None` sets no default (E37-1).
    pub max_run: Option<Duration>,
}

impl WorkerOptions {
    /// Defaults: one slot, a 60-second lease heartbeated every 20 seconds.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            concurrency: 1,
            lease_seconds: 60,
            poll: Duration::from_secs(2),
            once: false,
            run: RunOptions::default(),
            stop: Arc::new(AtomicBool::new(false)),
            max_run: crate::stop::ceiling(),
        }
    }
}

/// What a worker did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WorkerReport {
    pub succeeded: usize,
    pub failed: usize,
}

/// Runs `concurrency` worker slots until stopped (or, with `once`, until no
/// job is runnable).
///
/// # Errors
/// Returns the first control-database error a slot cannot continue past.
pub fn run_worker(db: &ControlDb, options: &WorkerOptions) -> Result<WorkerReport, Diagnostic> {
    let slots: Vec<_> = (0..options.concurrency.max(1))
        .map(|slot| {
            let db = db.clone();
            let mut options = options.clone();
            options.id = format!("{}/{slot}", options.id);
            std::thread::spawn(move || run_slot(&db, &options))
        })
        .collect();
    let mut total = WorkerReport::default();
    for slot in slots {
        let report = slot
            .join()
            .map_err(|_| Diagnostic::invalid("worker", "a worker slot stopped unexpectedly"))??;
        total.succeeded += report.succeeded;
        total.failed += report.failed;
    }
    Ok(total)
}

fn run_slot(db: &ControlDb, options: &WorkerOptions) -> Result<WorkerReport, Diagnostic> {
    let mut control = db.connect()?;
    let mut report = WorkerReport::default();
    let mut seen: Option<std::time::Instant> = None;
    loop {
        if options.stop.load(Ordering::Relaxed) {
            tracing::info!(worker = %options.id, "stopping: no new jobs are claimed");
            return Ok(report);
        }
        // The slot counts as alive in the metrics (E39-1); at most twice a minute.
        if seen.is_none_or(|at| at.elapsed() >= Duration::from_secs(30)) {
            control.worker_seen(&options.id)?;
            seen = Some(std::time::Instant::now());
        }
        control.reap()?;
        let Some(job) = control.claim(&options.id, options.lease_seconds)? else {
            if options.once {
                return Ok(report);
            }
            // Wait in short steps so a stop request is seen promptly.
            let started = std::time::Instant::now();
            while started.elapsed() < options.poll && !options.stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
            }
            continue;
        };
        let outcome = run_job(db, &mut control, &job, options);
        match &outcome {
            Outcome::Succeeded { .. } => report.succeeded += 1,
            Outcome::Failed { .. } => report.failed += 1,
        }
        control.complete(&job, &options.id, &outcome)?;
    }
}

/// Rows the quality rules quarantined go to the failed-records store as well as the files
/// (E22-4). A failure to store them is logged on the job, not a reason to fail a run that
/// has already committed its output.
fn keep_quarantined_rows(
    control: &mut Control,
    job: &Job,
    report: &crate::RunReport,
    log: Option<&crate::RunLog>,
) {
    // The job carries the pipeline's key: `name` in the default workspace, `workspace/name` elsewhere.
    let stored = control.record_pipeline_rejects(
        control::key_workspace(&job.pipeline),
        control::key_name(&job.pipeline),
        &report.run_id,
        &report.quarantined_rows,
    );
    if let (Err(error), Some(log)) = (stored, log) {
        (log.0)(
            "warn",
            &format!("could not store quarantined rows: {error}"),
        );
    }
}

/// Runs one job with a heartbeat thread keeping its lease.
#[allow(clippy::too_many_lines)] // claim, run, heartbeat and report in one place
fn run_job(db: &ControlDb, control: &mut Control, job: &Job, options: &WorkerOptions) -> Outcome {
    let version = match control.version(&job.pipeline, job.version) {
        Ok(version) => version,
        Err(error) => {
            return Outcome::Failed {
                error: error.to_string(),
            };
        }
    };
    // The registered sources a pipeline names are read now, so a changed source applies to the next run.
    let yaml = match crate::refs::expand(
        control,
        control::key_workspace(&job.pipeline),
        &version.yaml,
    ) {
        Ok(yaml) => yaml,
        Err(diagnostics) => {
            return Outcome::Failed {
                error: diagnostics
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; "),
            };
        }
    };
    // A customer's job may only use that customer's secrets, whatever was registered.
    if let Err(error) = crate::secret_scope::check(
        control::key_workspace(&job.pipeline),
        &yaml,
        &job.parameters,
    ) {
        return Outcome::Failed {
            error: error.to_string(),
        };
    }
    let done = Arc::new(AtomicBool::new(false));
    // The run stops at its next batch when its job is cancelled or it passes its time limit
    // (E37-1); the heartbeat thread watches for both.
    let stop = crate::stop::StopSignal::default();
    let limit = crate::stop::time_limit(&yaml, options.max_run);
    let heartbeat = {
        let (db, done, id, job_id, lease, stop) = (
            db.clone(),
            done.clone(),
            options.id.clone(),
            job.id,
            options.lease_seconds,
            stop.clone(),
        );
        std::thread::spawn(move || {
            let Ok(mut control) = db.connect() else {
                return;
            };
            let began = std::time::Instant::now();
            let every = Duration::from_secs(u64::try_from(lease / 3).unwrap_or(1).max(1));
            while !done.load(Ordering::Relaxed) {
                // Sleep in short steps so the thread stops promptly.
                let started = std::time::Instant::now();
                while started.elapsed() < every && !done.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(100));
                    crate::stop::enforce(&stop, began, limit);
                }
                if done.load(Ordering::Relaxed) {
                    break;
                }
                match control.heartbeat_lease(job_id, &id, lease) {
                    Ok(control::queue::Lease::Held) => {}
                    Ok(control::queue::Lease::Stop { by }) => stop.stop(
                        crate::stop::STOPPED,
                        if by.is_empty() {
                            "the job was cancelled and the run stopped before its sink committed"
                                .to_owned()
                        } else {
                            format!(
                                "the job was cancelled by {by} and the run stopped before its sink committed"
                            )
                        },
                    ),
                    Ok(control::queue::Lease::Lost) | Err(_) => break,
                }
            }
        })
    };
    let mut values = job.parameters.clone();
    let backfill = crate::Backfill::take_from(&mut values);
    // The run's lines go to the job's log as they happen, on their own
    // connection so a slow write never blocks the heartbeat.
    let log = db.connect().ok().map(|connection| {
        let connection = std::sync::Mutex::new(connection);
        let job_id = job.id;
        crate::RunLog(Arc::new(move |level, message| {
            if let Ok(mut c) = connection.lock() {
                let _ = c.append_log(job_id, level, message);
            }
        }))
    });
    if let Some(log) = &log {
        (log.0)(
            "info",
            &format!(
                "job {} claimed by {} (attempt {} of {})",
                job.id, options.id, job.attempt, job.max_attempts
            ),
        );
    }
    let run = RunOptions {
        job_id: Some(job.id),
        backfill,
        log,
        workspace: Some(control::key_workspace(&job.pipeline).to_owned()),
        // The fire time, not the clock: a retry renders the same values.
        parameters: crate::RunParameters {
            values,
            as_of: Some(job.scheduled_for.naive_utc()),
            // This worker's environment.
            overlay: options.run.parameters.overlay.clone(),
        },
        stop: Some(stop),
        ..options.run.clone()
    };
    tracing::info!(job_id = job.id, pipeline = %job.pipeline, attempt = job.attempt, worker = %options.id, "job claimed");
    let result = run_yaml_with(&yaml, &run);
    done.store(true, Ordering::Relaxed);
    let _ = heartbeat.join();
    if let Ok(report) = &result {
        keep_quarantined_rows(control, job, report, run.log.as_ref());
    }
    match result {
        Ok(report) => Outcome::Succeeded {
            artifacts: report
                .evidence
                .as_deref()
                .map(evidence_artifacts)
                .unwrap_or_default(),
            lineage: report.lineage,
            run_id: report.run_id,
            rows_read: report.rows_read as u64,
            rows_written: report.rows_written as u64,
            bytes_written: report.bytes_written,
        },
        Err(errors) => Outcome::Failed {
            error: errors
                .iter()
                .map(|d| d.redacted().to_string())
                .collect::<Vec<_>>()
                .join("; "),
        },
    }
}

/// Checks a trigger's parameter values against the pipeline's current
/// version, so a bad value is refused now rather than failing on a worker.
///
/// # Errors
/// Returns the parameter diagnostics, or why the pipeline cannot be read.
pub fn check_trigger(
    control: &mut Control,
    pipeline: &str,
    values: &std::collections::BTreeMap<String, String>,
) -> Result<(), Vec<platform_core::Diagnostic>> {
    if values.is_empty() {
        return Ok(());
    }
    let mut values = values.clone();
    let backfill = crate::Backfill::take_from(&mut values);
    let current = control.pipeline(pipeline).map_err(|e| vec![e])?;
    let version = control
        .version(pipeline, current.version)
        .map_err(|e| vec![e])?;
    let yaml = crate::refs::expand(control, control::key_workspace(pipeline), &version.yaml)?;
    crate::check_parameters(&yaml, &values)?;
    if let Some(range) = backfill {
        // The range must be valid for this pipeline now, not fail on a worker.
        let (mut document, _) = crate::validate_yaml_with_params(
            &yaml,
            &crate::RunParameters {
                values,
                ..crate::RunParameters::default()
            },
        )?;
        range.apply(&mut document).map_err(|d| vec![d])?;
    }
    Ok(())
}

/// The evidence bundle's files, to keep with the job. A file that cannot be
/// read is reported and left out: the run itself succeeded.
pub(crate) fn evidence_artifacts(directory: &std::path::Path) -> Vec<Artifact> {
    [
        ("evidence.json", "application/json"),
        ("evidence.html", "text/html; charset=utf-8"),
        ("plan.json", "application/json"),
    ]
    .into_iter()
    .filter_map(
        |(name, media_type)| match std::fs::read_to_string(directory.join(name)) {
            Ok(content) => Some(Artifact {
                name: name.to_owned(),
                media_type: media_type.to_owned(),
                content,
            }),
            Err(error) => {
                eprintln!("warning: {name} not kept with the job: {error}");
                None
            }
        },
    )
    .collect()
}

/// Records today's and yesterday's usage per client (E38-4), at most once a minute: a day is
/// complete once the next has begun, and recording it again changes nothing.
fn meter_usage(control: &mut control::Control) {
    static LAST: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let due = LAST.lock().is_ok_and(|mut last| {
        let due = last.is_none_or(|t| t.elapsed() >= Duration::from_secs(60));
        if due {
            *last = Some(std::time::Instant::now());
        }
        due
    });
    if !due {
        return;
    }
    let today = Utc::now().date_naive();
    for day in [today.pred_opt().unwrap_or(today), today] {
        if let Err(error) = control.meter_usage(day) {
            eprintln!("warning: could not record usage for {day}: {error}");
        }
    }
    // Datasets written much less often than usual (E38-5).
    match control.check_freshness(Utc::now()) {
        Ok(0) => {}
        Ok(n) => eprintln!("anomalies: {n} dataset(s) are late"),
        Err(error) => eprintln!("warning: could not check how fresh datasets are: {error}"),
    }
}

/// Sends the activity digests that are due (E17-7). A digest counts as delivered only when the
/// channel took it, so a failed send is tried again on the next pass.
fn deliver_activity(control: &mut control::Control) {
    use crate::notify;
    let every = chrono::Duration::minutes(notify::activity_every_minutes());
    for channel in notify::activity_channels() {
        let digests = match control.due_activity_digests(
            channel,
            Utc::now(),
            every,
            notify::activity_level(),
        ) {
            Ok(d) => d,
            Err(error) => {
                eprintln!("warning: could not prepare activity digests: {error}");
                continue;
            }
        };
        for digest in digests {
            let sent = if channel == notify::CHANNEL_EMAIL {
                notify::send_activity_email(&digest.workspace, &digest.items)
            } else {
                notify::send_activity_webhook(&digest.workspace, &digest.items)
            };
            match sent {
                Ok(()) => {
                    eprintln!(
                        "activity digest: {} item(s) of {} sent by {channel}",
                        digest.items.len(),
                        digest.workspace
                    );
                    if let Err(error) = control.activity_delivered(
                        &digest.workspace,
                        channel,
                        digest.newest,
                        Utc::now(),
                    ) {
                        eprintln!("warning: could not record the digest as sent: {error}");
                    }
                }
                Err(reason) => eprintln!(
                    "warning: activity digest of {} by {channel} not sent: {reason}",
                    digest.workspace
                ),
            }
        }
    }
}

/// Scheduled erasures (E16-9) that have fallen due run here, each recorded in the audit log.
fn run_due_erasures(control: &mut control::Control) {
    let due = match control.run_due_erasures(Utc::now()) {
        Ok(due) => due,
        Err(error) => {
            eprintln!("warning: could not run scheduled erasures: {error}");
            return;
        }
    };
    for run in due {
        let resource = format!("{}/erasure-request/{}", run.workspace, run.request);
        let (outcome, detail) = match run.outcome {
            Ok(record) => (AuditOutcome::Succeeded, format!("erasure {record}")),
            Err(reason) => (AuditOutcome::Failed, reason),
        };
        eprintln!("scheduled erasure {resource}: {detail}");
        let entry = AuditEntry {
            actor: "scheduler".to_owned(),
            role: None,
            action: "customer.erase_scheduled".to_owned(),
            resource: resource.clone(),
            outcome,
            detail: Some(detail),
            source: "scheduler".to_owned(),
        };
        if let Err(error) = control.audit(&entry) {
            eprintln!("warning: {resource} was not audited: {error}");
        }
    }
}

/// Retention policies (E30-5): each workspace's policies run about once a day, with the counts
/// recorded and the run audited.
fn run_retention_policies(control: &mut control::Control) {
    let runs = match control.run_scheduled_retention(Utc::now()) {
        Ok(runs) => runs,
        Err(error) => {
            eprintln!("warning: could not run retention policies: {error}");
            return;
        }
    };
    for (workspace, result) in runs {
        let resource = format!("{workspace}/retention");
        let (outcome, detail) = match result {
            Ok(n) => (AuditOutcome::Succeeded, format!("removed {n}")),
            Err(reason) => (AuditOutcome::Failed, reason),
        };
        eprintln!("retention {resource}: {detail}");
        let entry = AuditEntry {
            actor: "scheduler".to_owned(),
            role: None,
            action: "retention.run_scheduled".to_owned(),
            resource: resource.clone(),
            outcome,
            detail: Some(detail),
            source: "scheduler".to_owned(),
        };
        if let Err(error) = control.audit(&entry) {
            eprintln!("warning: {resource} was not audited: {error}");
        }
    }
}

/// Erasures that have fallen due, then retention policies.
fn run_privacy_jobs(control: &mut control::Control) {
    run_due_erasures(control);
    run_retention_policies(control);
}

/// Archive policy (E16-4): with `CDP_ARCHIVE_DIR` and `CDP_ARCHIVE_AFTER_DAYS` set, whole days
/// older than that move to Parquet files, for every workspace.
fn archive_by_policy(control: &mut control::Control) {
    let (Some(dir), Some(after)) = (
        std::env::var("CDP_ARCHIVE_DIR")
            .ok()
            .filter(|d| !d.is_empty()),
        std::env::var("CDP_ARCHIVE_AFTER_DAYS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|d| *d >= 1),
    ) else {
        return;
    };
    let cutoff = (chrono::Utc::now() - chrono::Duration::days(after)).date_naive();
    let workspaces = match control.event_workspaces() {
        Ok(w) => w,
        Err(error) => {
            eprintln!("warning: could not list workspaces to archive: {error}");
            return;
        }
    };
    for workspace in workspaces {
        match control.archive_events(&workspace, std::path::Path::new(&dir), cutoff) {
            Ok(days) if days.is_empty() => {}
            Ok(days) => eprintln!(
                "event archive: {} day(s) of {workspace} moved to Parquet",
                days.len()
            ),
            Err(error) => eprintln!("warning: could not archive events of {workspace}: {error}"),
        }
    }
    // What every workspace has archived leaves empty day partitions; drop them.
    match control.drop_empty_event_partitions_before(cutoff) {
        Ok(days) if days.is_empty() => {}
        Ok(days) => eprintln!(
            "event archive: dropped {} empty day partition(s)",
            days.len()
        ),
        Err(error) => eprintln!("warning: could not drop empty event partitions: {error}"),
    }
}

/// Event streams (E19-4) are polled on their own short beat, apart from the schedule's.
fn start_stream_poller(db: &ControlDb) {
    let db = db.clone();
    std::thread::spawn(move || run_stream_poller(&db));
}

/// Polls the event streams and sends the audience deliveries that are due, for as long as the
/// process lives, on its own database connection; a lost connection is made again on the next beat.
fn run_stream_poller(db: &ControlDb) {
    let secrets = connectors::secrets::PlatformSecrets::from_env();
    let mut control = None;
    loop {
        if control.is_none() {
            control = db.connect().ok();
        }
        if let Some(c) = control.as_mut() {
            crate::event_streams::poll_all(c, &secrets);
            crate::audience_delivery::deliver_all(c, &secrets);
            if c.ping().is_err() {
                control = None;
            }
        }
        std::thread::sleep(crate::event_streams::poll_interval());
    }
}

/// Ticks the scheduler every `interval` (once with `once`); returns the
/// number of jobs queued.
///
/// # Errors
/// Returns a control-database or schedule diagnostic.
#[allow(clippy::too_many_lines)] // one loop: every periodic duty of the scheduler, in turn
pub fn run_scheduler(db: &ControlDb, interval: Duration, once: bool) -> Result<usize, Diagnostic> {
    let mut control = db.connect()?;
    let mut queued = 0;
    if !once {
        start_stream_poller(db);
    }
    loop {
        let tick = control.tick(Utc::now())?;
        for (pipeline, at) in &tick.queued {
            eprintln!("queued {pipeline} for {}", at.to_rfc3339());
            let entry = AuditEntry {
                actor: "scheduler".to_owned(),
                role: None,
                action: "run.schedule".to_owned(),
                resource: pipeline.clone(),
                outcome: AuditOutcome::Succeeded,
                detail: Some(at.to_rfc3339()),
                source: "scheduler".to_owned(),
            };
            if let Err(error) = control.audit(&entry) {
                eprintln!("warning: queueing {pipeline} was not audited: {error}");
            }
        }
        queued += tick.queued.len();
        // Jobs (E36-28): start the ones whose schedule is due, and move running ones on.
        match control.fire_due_jobs(Utc::now()) {
            Ok(fired) => {
                for (workspace, job, run) in fired {
                    match run {
                        Some(run) => eprintln!("started job {workspace}/{job} (job run {run})"),
                        None => eprintln!(
                            "job {workspace}/{job} was due but is still running; this fire time is skipped"
                        ),
                    }
                }
            }
            Err(error) => eprintln!("warning: could not start due jobs: {error}"),
        }
        if let Err(error) = control.advance_jobs() {
            eprintln!("warning: could not move jobs on: {error}");
        }
        match control.snapshot_due_quality() {
            Ok(done) => {
                for (workspace, source) in done {
                    eprintln!("quality snapshot kept for {workspace}/{source}");
                }
            }
            Err(error) => eprintln!("warning: could not snapshot quality: {error}"),
        }
        match control.snapshot_due_profiles() {
            Ok(done) => {
                for workspace in done {
                    eprintln!("attribute profile kept for {workspace}");
                }
            }
            Err(error) => eprintln!("warning: could not profile attributes: {error}"),
        }
        let keep_days = std::env::var("CDP_INGEST_STATS_DAYS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|d| *d >= 1)
            .unwrap_or(30);
        match control.prune_ingest_stats(keep_days) {
            Ok(0) => {}
            Ok(n) => {
                eprintln!("ingestion stats: folded {n} minute rows older than {keep_days} days")
            }
            Err(error) => eprintln!("warning: could not prune ingestion stats: {error}"),
        }
        archive_by_policy(&mut control);
        if let Err(error) = control.prune_rate_buckets() {
            eprintln!("warning: could not prune rate buckets: {error}");
        }
        meter_usage(&mut control);
        crate::audit_archive::ship_due(&mut control);
        run_privacy_jobs(&mut control);
        deliver_activity(&mut control);
        match control.recover_exports() {
            Ok(again) => {
                for (workspace, id) in again {
                    eprintln!("export {id} in {workspace} was interrupted and has been run again");
                }
            }
            Err(error) => eprintln!("warning: could not recover exports: {error}"),
        }
        match control.run_due_refreshes(Utc::now()) {
            Ok(runs) => {
                for run in runs {
                    let resource = format!("{}/{}/{}", run.workspace, run.kind, run.name);
                    eprintln!(
                        "refreshed {resource}{}",
                        run.error
                            .as_deref()
                            .map_or(String::new(), |e| format!(": failed: {e}"))
                    );
                    let entry = AuditEntry {
                        actor: "scheduler".to_owned(),
                        role: None,
                        action: "refresh.run".to_owned(),
                        resource: resource.clone(),
                        outcome: if run.error.is_some() {
                            AuditOutcome::Failed
                        } else {
                            AuditOutcome::Succeeded
                        },
                        detail: run.error,
                        source: "scheduler".to_owned(),
                    };
                    if let Err(error) = control.audit(&entry) {
                        eprintln!("warning: refreshing {resource} was not audited: {error}");
                    }
                }
            }
            Err(error) => eprintln!("warning: scheduled refreshes did not run: {error}"),
        }
        if once {
            return Ok(queued);
        }
        std::thread::sleep(interval);
    }
}
