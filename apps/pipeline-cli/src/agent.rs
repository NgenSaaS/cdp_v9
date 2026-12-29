//! The client agent (E36-24): `pipeline-cli agent`, a program that runs in a customer's own
//! network. It asks the platform for that customer's jobs over HTTP, runs each one here, with
//! the secrets read from this machine's own environment, and reports how it ended.
//!
//! Only the agent calls out; the platform never connects in. What goes to the platform is the
//! job's status, its log lines, and the counts of rows read and written. The data itself, and
//! the rows that failed a quality rule, stay here, and so do the checkpoints of incremental
//! sources (in this machine's state location, as for `pipeline-cli run`).
//!
//! A finished run also sends its evidence bundle (the plan, the evidence file and its page) and
//! its lineage (the datasets read and written, with columns), which the platform keeps as it does
//! for its own workers; neither holds rows.
//!
//! The agent can be handed an enrolment token instead of a long-lived token ([`enrol`]), rotates
//! its own token on a schedule ([`rotate_token`]), re-reads its token file when the platform
//! refuses the token it has (so a token replaced by hand is picked up), and tells the platform
//! its version and host about every half minute so the console can show how it is doing.
use crate::control_plane::evidence_artifacts;
use crate::{RunLog, RunOptions, RunParameters, run_yaml_with};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Agent settings.
#[derive(Clone, Debug)]
pub struct AgentOptions {
    /// The platform's address, e.g. `https://zorvek.example.com`. Plain `http` is accepted only
    /// for this machine (a test or a local platform): the token travels in every request.
    pub server: String,
    /// The agent's token, from the file it was handed over in.
    pub token: String,
    pub concurrency: usize,
    pub lease_seconds: i32,
    pub poll: Duration,
    /// Stop when nothing is runnable instead of waiting for work.
    pub once: bool,
    pub run: RunOptions,
    /// Set to stop claiming: runs in progress finish, then the agent returns.
    pub stop: Arc<AtomicBool>,
    /// The file the token came from. When the platform refuses the agent's token and this file
    /// holds another one, the agent takes that one; a rotated token is written back to it.
    pub token_file: Option<std::path::PathBuf>,
    /// Rotate the token this often (`None`: never). The old token stays valid for ten minutes.
    pub rotate_every: Option<Duration>,
    /// Where a finished run's report waits until the platform has taken it. A report that cannot
    /// be delivered stays here and is sent again, also after the agent is restarted. `None`:
    /// reports are only retried while the agent runs.
    pub spool_dir: Option<std::path::PathBuf>,
    /// The longest a run may take, and the default for pipelines with no `spec.timeout`
    /// (`CDP_MAX_RUN_SECONDS`, default a day); `None` sets no default (E37-1).
    pub max_run: Option<Duration>,
}

impl AgentOptions {
    #[must_use]
    pub fn new(server: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            server: server.into().trim_end_matches('/').to_owned(),
            token: token.into(),
            concurrency: 1,
            lease_seconds: 60,
            poll: Duration::from_secs(2),
            once: false,
            run: RunOptions::default(),
            stop: Arc::new(AtomicBool::new(false)),
            token_file: None,
            rotate_every: None,
            spool_dir: None,
            max_run: crate::stop::ceiling(),
        }
    }
}

/// What an agent did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AgentReport {
    pub succeeded: usize,
    pub failed: usize,
}

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("agent", message.into()).with_code("PLAT-AGENT-002")
}

/// Refuses an address that would send the token in the clear to another machine.
///
/// # Errors
/// `PLAT-AGENT-002` for an address that is not `https`, or `http` to this machine.
pub fn check_server(server: &str) -> Result<(), Diagnostic> {
    let parsed =
        url::Url::parse(server).map_err(|e| bad(format!("server: not an address: {e}")))?;
    match parsed.scheme() {
        "https" => Ok(()),
        "http"
            if matches!(
                parsed.host_str(),
                Some("localhost" | "127.0.0.1" | "[::1]" | "::1")
            ) =>
        {
            Ok(())
        }
        _ => Err(bad(
            "server: use an https address (http only for this machine)",
        )),
    }
}

/// Reads the token from a file: the first line, without spaces around it.
///
/// # Errors
/// `PLAT-AGENT-002` when the file cannot be read or is empty.
pub fn read_token(path: &std::path::Path) -> Result<String, Diagnostic> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| bad(format!("token file {}: {e}", path.display())))?;
    let token = text.lines().next().unwrap_or_default().trim().to_owned();
    if token.is_empty() {
        return Err(bad(format!("token file {} is empty", path.display())));
    }
    Ok(token)
}

#[derive(Clone)]
struct Client {
    agent: ureq::Agent,
    server: String,
    /// Shared by every slot, so a rotated or re-read token reaches all of them.
    token: Arc<Mutex<String>>,
}

impl Client {
    /// Through the client's proxy, if the environment names one (E39-9).
    fn new(options: &AgentOptions, token: &Arc<Mutex<String>>) -> Result<Self, Diagnostic> {
        Ok(Self {
            agent: crate::net::agent(&options.server, Duration::from_secs(60))?.build(),
            server: options.server.clone(),
            token: token.clone(),
        })
    }

    fn token(&self) -> String {
        self.token.lock().map(|t| t.clone()).unwrap_or_default()
    }

    /// One call. The error text never holds the token.
    fn post(&self, path: &str, body: &Value) -> Result<Value, String> {
        post_with(&self.agent, &self.server, &self.token(), path, body)
    }
}

/// One call with a given token. The error text never holds the token.
fn post_with(
    agent: &ureq::Agent,
    server: &str,
    token: &str,
    path: &str,
    body: &Value,
) -> Result<Value, String> {
    let url = format!("{server}{path}");
    let response = agent
        .post(&url)
        .set("authorization", &format!("Bearer {token}"))
        .set("content-type", "application/json")
        .send_string(&body.to_string());
    match response {
        Ok(r) => {
            let text = r.into_string().map_err(|e| format!("{path}: {e}"))?;
            serde_json::from_str(&text).map_err(|e| format!("{path}: not JSON: {e}"))
        }
        Err(ureq::Error::Status(code, _)) => Err(format!("{path}: the platform answered {code}")),
        Err(ureq::Error::Transport(t)) => Err(format!("{path}: {}", t.kind())),
    }
}

/// What this agent tells the platform about itself, about every half minute.
fn facts(options: &AgentOptions, started: &str) -> Value {
    let host = std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "unknown".to_owned());
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "host": host,
        "os": format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
        "concurrency": options.concurrency.max(1),
        "started_at": started,
    })
}

/// Runs `concurrency` slots until stopped (or, with `once`, until no job is runnable).
///
/// # Errors
/// The first error a slot cannot continue past: a refused token, or (with `once`) a platform
/// that cannot be reached.
pub fn run_agent(options: &AgentOptions) -> Result<AgentReport, Diagnostic> {
    check_server(&options.server)?;
    let token = Arc::new(Mutex::new(options.token.clone()));
    let started = chrono::Utc::now().to_rfc3339();
    // Say who this is before asking for work, so a first look at the console shows it.
    let hello = Client::new(options, &token)?;
    let _ = hello.post("/v1/agent/ping", &facts(options, &started));
    let done = Arc::new(AtomicBool::new(false));
    let background = if options.once {
        Vec::new()
    } else {
        let mut threads = Vec::new();
        {
            let (options, token, started, done) = (
                options.clone(),
                token.clone(),
                started.clone(),
                done.clone(),
            );
            threads.push(std::thread::spawn(move || {
                // Made once already above, with the same settings.
                let Ok(client) = Client::new(&options, &token) else {
                    return;
                };
                while !sleep_unless(&options, &done, Duration::from_secs(30)) {
                    let _ = client.post("/v1/agent/ping", &facts(&options, &started));
                }
            }));
        }
        if let Some(every) = options.rotate_every {
            let (options, token, done) = (options.clone(), token.clone(), done.clone());
            threads.push(std::thread::spawn(move || {
                while !sleep_unless(&options, &done, every) {
                    match rotate_with(&options, &token) {
                        Ok(_) => tracing::info!("the agent's token was rotated"),
                        Err(error) => tracing::warn!(%error, "the token could not be rotated"),
                    }
                }
            }));
        }
        threads
    };
    let slots: Vec<_> = (0..options.concurrency.max(1))
        .map(|_| {
            let (options, token) = (options.clone(), token.clone());
            std::thread::spawn(move || run_slot(&options, &token))
        })
        .collect();
    let mut total = AgentReport::default();
    let mut failure = None;
    for slot in slots {
        match slot
            .join()
            .map_err(|_| bad("an agent slot stopped unexpectedly"))
            .and_then(|r| r)
        {
            Ok(report) => {
                total.succeeded += report.succeeded;
                total.failed += report.failed;
            }
            Err(error) => failure = failure.or(Some(error)),
        }
    }
    done.store(true, Ordering::Relaxed);
    for thread in background {
        let _ = thread.join();
    }
    failure.map_or(Ok(total), Err)
}

/// Sleeps up to `total`, in short steps; true when told to stop (by `stop` or `done`) meanwhile.
fn sleep_unless(options: &AgentOptions, done: &AtomicBool, total: Duration) -> bool {
    let started = std::time::Instant::now();
    while started.elapsed() < total {
        if options.stop.load(Ordering::Relaxed) || done.load(Ordering::Relaxed) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    options.stop.load(Ordering::Relaxed) || done.load(Ordering::Relaxed)
}

/// Takes the token in the token file if it differs from the one in use; true when it did.
fn reread_token(options: &AgentOptions, token: &Mutex<String>) -> bool {
    let Some(path) = &options.token_file else {
        return false;
    };
    let Ok(fresh) = read_token(path) else {
        return false;
    };
    let Ok(mut current) = token.lock() else {
        return false;
    };
    if *current == fresh {
        return false;
    }
    *current = fresh;
    true
}

/// Writes a token file: to a new file beside it, then over it, so a stop in between leaves the
/// old one whole. Readable by this account only.
fn write_token_file(path: &std::path::Path, token: &str) -> Result<(), Diagnostic> {
    let mut temp = path.as_os_str().to_owned();
    temp.push(".new");
    let temp = std::path::PathBuf::from(temp);
    let write = || -> std::io::Result<()> {
        use std::io::Write as _;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        file.write_all(format!("{token}\n").as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temp, path)
    };
    write().map_err(|e| bad(format!("token file {}: {e}", path.display())))
}

fn rotate_with(options: &AgentOptions, token: &Arc<Mutex<String>>) -> Result<String, Diagnostic> {
    let client = Client::new(options, token)?;
    let answer = client
        .post("/v1/agent/rotate", &json!({ "grace_minutes": 10 }))
        .map_err(bad)?;
    let fresh = answer
        .get("token")
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| bad("the platform sent no new token"))?
        .to_owned();
    // Use it at once, then keep it: the old token still works for a while, so a failed write
    // is reported but does not stop the agent.
    if let Ok(mut current) = token.lock() {
        current.clone_from(&fresh);
    }
    if let Some(path) = &options.token_file {
        write_token_file(path, &fresh).map_err(|e| {
            bad(format!(
                "the token was rotated but could not be saved ({e}); the old token works for ten minutes more"
            ))
        })?;
    }
    Ok(fresh)
}

/// Asks the platform for a new token for this agent, uses it from now on, and saves it to the
/// token file. The old token works for ten minutes more.
///
/// # Errors
/// `PLAT-AGENT-002` when the platform refuses or cannot be reached, or the file cannot be written.
pub fn rotate_token(options: &AgentOptions) -> Result<String, Diagnostic> {
    check_server(&options.server)?;
    rotate_with(options, &Arc::new(Mutex::new(options.token.clone())))
}

/// Trades a one-time enrolment token for this agent's own token and writes it to `token_file`
/// (which must not exist yet, so a working token is never overwritten). Returns the agent's name.
///
/// # Errors
/// `PLAT-AGENT-002` when the file exists, the platform refuses the enrolment (used, expired,
/// withdrawn) or cannot be reached, or the file cannot be written.
pub fn enrol(
    server: &str,
    enrol_token: &str,
    token_file: &std::path::Path,
) -> Result<String, Diagnostic> {
    let server = server.trim_end_matches('/');
    check_server(server)?;
    if token_file.exists() {
        return Err(bad(format!(
            "token file {} already exists; it is not overwritten",
            token_file.display()
        )));
    }
    let probe = AgentOptions::new(server, "");
    let agent = crate::net::agent(server, Duration::from_secs(60))?.build();
    let answer = post_with(
        &agent,
        server,
        enrol_token,
        "/v1/agent/enrol",
        &facts(&probe, &chrono::Utc::now().to_rfc3339()),
    )
    .map_err(|e| {
        bad(if e.ends_with("answered 401") {
            "the platform refused this enrolment: it was used, has expired or was withdrawn"
                .to_owned()
        } else {
            e
        })
    })?;
    let token = answer
        .get("token")
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| bad("the platform sent no agent token"))?;
    write_token_file(token_file, token)?;
    Ok(answer
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned())
}

fn wait(options: &AgentOptions) {
    let started = std::time::Instant::now();
    while started.elapsed() < options.poll && !options.stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn run_slot(options: &AgentOptions, token: &Arc<Mutex<String>>) -> Result<AgentReport, Diagnostic> {
    let client = Client::new(options, token)?;
    let mut report = AgentReport::default();
    flush_spool(&client, options);
    loop {
        if options.stop.load(Ordering::Relaxed) {
            return Ok(report);
        }
        let used = client.token();
        let claimed = client.post(
            "/v1/agent/claim",
            &json!({ "lease_seconds": options.lease_seconds }),
        );
        let answer = match claimed {
            Ok(answer) => answer,
            Err(error) => {
                // A refused token will not get better by waiting; a platform that is briefly away will.
                if error.ends_with("answered 401") || error.ends_with("answered 403") {
                    // A token replaced by hand (or rotated by another slot) is in the file or
                    // already shared: try again with it before giving up.
                    if reread_token(options, token) || client.token() != used {
                        continue;
                    }
                    return Err(bad(format!(
                        "the platform refused this agent ({error}); it may be revoked"
                    )));
                }
                if options.once {
                    return Err(bad(error));
                }
                tracing::warn!(%error, "the platform could not be reached; trying again");
                wait(options);
                flush_spool(&client, options);
                continue;
            }
        };
        let Some(job) = answer.get("job").filter(|j| !j.is_null()) else {
            if options.once {
                return Ok(report);
            }
            wait(options);
            flush_spool(&client, options);
            continue;
        };
        if run_job(&client, job, options) {
            report.succeeded += 1;
        } else {
            report.failed += 1;
        }
    }
}

/// Adds the run's evidence files and lineage to the completion report, within what one request
/// may carry (the platform accepts 2 MiB); what does not fit is left out and said so in the log.
fn attach_evidence(body: &mut Value, report: &crate::RunReport, note: &dyn Fn(&str, &str)) {
    const EVIDENCE_BUDGET: usize = 1_500_000;
    const LINEAGE_BUDGET: usize = 400_000;
    let mut used = 0;
    let mut artifacts = Vec::new();
    for artifact in report
        .evidence
        .as_deref()
        .map(evidence_artifacts)
        .unwrap_or_default()
    {
        if used + artifact.content.len() > EVIDENCE_BUDGET {
            note(
                "warn",
                &format!("{} was not sent: it is too large", artifact.name),
            );
            continue;
        }
        used += artifact.content.len();
        artifacts.push(json!({
            "name": artifact.name,
            "media_type": artifact.media_type,
            "content": artifact.content,
        }));
    }
    body["artifacts"] = Value::Array(artifacts);
    if let Some(lineage) = &report.lineage
        && let Ok(value) = serde_json::to_value(lineage)
    {
        if value.to_string().len() <= LINEAGE_BUDGET {
            body["lineage"] = value;
        } else {
            note("warn", "the lineage was not sent: it is too large");
        }
    }
}

/// Runs one claimed job with a heartbeat thread keeping its lease; true when it succeeded.
#[allow(clippy::too_many_lines)] // claim, run, heartbeat and report in one place, as for a worker
fn run_job(client: &Client, job: &Value, options: &AgentOptions) -> bool {
    let id = job.get("id").and_then(Value::as_i64).unwrap_or_default();
    let text = |field: &str| job.get(field).and_then(Value::as_str).unwrap_or_default();
    let (yaml, workspace) = (text("yaml").to_owned(), text("workspace").to_owned());
    let lease = options.lease_seconds;
    let done = Arc::new(AtomicBool::new(false));
    // Cancelled on the platform, or past its time limit: the run stops at its next batch (E37-1).
    let stop = crate::stop::StopSignal::default();
    let limit = crate::stop::time_limit(&yaml, options.max_run);
    let heartbeat = {
        let (client, done, stop) = (client.clone(), done.clone(), stop.clone());
        std::thread::spawn(move || {
            let began = std::time::Instant::now();
            let every = Duration::from_secs(u64::try_from(lease / 3).unwrap_or(1).max(1));
            while !done.load(Ordering::Relaxed) {
                let started = std::time::Instant::now();
                while started.elapsed() < every && !done.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(100));
                    crate::stop::enforce(&stop, began, limit);
                }
                if done.load(Ordering::Relaxed) {
                    break;
                }
                let answer = client
                    .post(
                        &format!("/v1/agent/jobs/{id}/heartbeat"),
                        &json!({ "lease_seconds": lease }),
                    )
                    .ok();
                if let Some(by) = answer
                    .as_ref()
                    .and_then(|a| a.get("stop"))
                    .and_then(Value::as_str)
                {
                    stop.stop(
                        crate::stop::STOPPED,
                        if by.is_empty() {
                            "the job was cancelled and the run stopped before its sink committed"
                                .to_owned()
                        } else {
                            format!(
                                "the job was cancelled by {by} and the run stopped before its sink committed"
                            )
                        },
                    );
                }
                let held = answer.and_then(|a| a.get("held").and_then(Value::as_bool));
                if held == Some(false) {
                    // Taken back by the platform: whatever the run does now cannot be reported.
                    stop.stop(
                        crate::stop::STOPPED,
                        "the platform took the job back and the run stopped before its sink committed",
                    );
                    break;
                }
            }
        })
    };
    let log = {
        let client = client.clone();
        RunLog(Arc::new(move |level, message| {
            let _ = client.post(
                &format!("/v1/agent/jobs/{id}/log"),
                &json!({ "level": level, "message": message }),
            );
        }))
    };
    let note = log.0.clone();
    (log.0)(
        "info",
        &format!(
            "job {id} claimed by an agent (attempt {} of {})",
            job.get("attempt").and_then(Value::as_i64).unwrap_or(1),
            job.get("max_attempts").and_then(Value::as_i64).unwrap_or(1)
        ),
    );
    let mut values: std::collections::BTreeMap<String, String> = job
        .get("parameters")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    let backfill = crate::Backfill::take_from(&mut values);
    let as_of = chrono::DateTime::parse_from_rfc3339(text("scheduled_for"))
        .ok()
        .map(|t| t.naive_utc());
    let run = RunOptions {
        job_id: Some(id),
        backfill,
        log: Some(log),
        workspace: (!workspace.is_empty()).then_some(workspace),
        parameters: RunParameters {
            values,
            as_of,
            overlay: options.run.parameters.overlay.clone(),
        },
        stop: Some(stop),
        ..options.run.clone()
    };
    let result = run_yaml_with(&yaml, &run);
    done.store(true, Ordering::Relaxed);
    let _ = heartbeat.join();
    let (body, ok) = match result {
        Ok(report) => {
            let mut body = json!({
                "state": "succeeded", "run_id": report.run_id,
                "rows_read": report.rows_read as u64, "rows_written": report.rows_written as u64,
                "bytes_written": report.bytes_written,
            });
            attach_evidence(&mut body, &report, &*note);
            (body, true)
        }
        Err(errors) => (
            json!({
                "state": "failed",
                "error": errors.iter().map(|d| d.redacted().to_string()).collect::<Vec<_>>().join("; "),
            }),
            false,
        ),
    };
    // The result matters more than the run's speed. It is written down first, so a platform
    // that is away, or an agent that is stopped meanwhile, loses nothing: the report is sent
    // again by `flush_spool`.
    let kept = options
        .spool_dir
        .as_deref()
        .and_then(|dir| match spool_write(dir, id, &body) {
            Ok(path) => Some(path),
            Err(error) => {
                tracing::warn!(job = id, %error, "the report could not be written to the spool");
                None
            }
        });
    for attempt in 0..4 {
        match client.post(&format!("/v1/agent/jobs/{id}/complete"), &body) {
            Ok(_) => {
                if let Some(path) = &kept {
                    let _ = std::fs::remove_file(path);
                }
                return ok;
            }
            Err(error) => {
                tracing::warn!(job = id, %error, "could not report the result");
                if attempt < 3 {
                    std::thread::sleep(Duration::from_secs(2));
                }
            }
        }
    }
    if kept.is_some() {
        tracing::warn!(job = id, "the report is kept and will be sent again");
    }
    ok
}

/// Writes a report to the spool: to a new file beside it, then over it. Private to this account.
fn spool_write(
    dir: &std::path::Path,
    job: i64,
    body: &Value,
) -> std::io::Result<std::path::PathBuf> {
    use std::io::Write as _;
    std::fs::create_dir_all(dir)?;
    let path = dir.join(format!("{job}.json"));
    let temp = dir.join(format!("{job}.json.new"));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut file = options.open(&temp)?;
    file.write_all(body.to_string().as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&temp, &path)?;
    Ok(path)
}

/// One flush at a time per agent process.
static FLUSHING: Mutex<()> = Mutex::new(());

/// Sends the reports waiting in the spool, oldest job first. A report the platform took, or
/// refused for good (it no longer holds that job, or the report is not acceptable), is
/// removed; one that could not be delivered because the platform is away, or refused this
/// agent's token, stays. Returns how many were taken.
fn flush_spool(client: &Client, options: &AgentOptions) -> usize {
    let Some(dir) = options.spool_dir.as_deref() else {
        return 0;
    };
    let Ok(_only_one) = FLUSHING.try_lock() else {
        return 0;
    };
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut waiting: Vec<(i64, std::path::PathBuf)> = entries
        .filter_map(Result::ok)
        .filter_map(|e| {
            let path = e.path();
            let id = path
                .file_name()?
                .to_str()?
                .strip_suffix(".json")?
                .parse()
                .ok()?;
            Some((id, path))
        })
        .collect();
    waiting.sort();
    let mut sent = 0;
    for (id, path) in waiting {
        let Some(body) = std::fs::read_to_string(&path)
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
        else {
            tracing::warn!(
                job = id,
                "a spooled report could not be read and was removed"
            );
            let _ = std::fs::remove_file(&path);
            continue;
        };
        match client.post(&format!("/v1/agent/jobs/{id}/complete"), &body) {
            Ok(answer) => {
                if answer.get("accepted") == Some(&Value::Bool(false)) {
                    tracing::warn!(
                        job = id,
                        "the platform no longer holds this job for this agent; its report was dropped"
                    );
                } else {
                    sent += 1;
                    tracing::info!(job = id, "a spooled report was delivered");
                }
                let _ = std::fs::remove_file(&path);
            }
            Err(error) => {
                let code = error
                    .rsplit("answered ")
                    .next()
                    .and_then(|c| c.parse::<u16>().ok());
                match code {
                    // Not acceptable and never will be: say so and let it go.
                    Some(c) if (400..500).contains(&c) && !matches!(c, 401 | 403 | 408 | 429) => {
                        tracing::warn!(job = id, %error, "a spooled report was refused and removed");
                        let _ = std::fs::remove_file(&path);
                    }
                    // The platform is away or the token is not taken: try again later.
                    _ => {
                        tracing::warn!(job = id, %error, "a spooled report could not be delivered yet");
                        break;
                    }
                }
            }
        }
    }
    sent
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_token_never_travels_in_the_clear_to_another_machine() {
        assert!(check_server("https://zorvek.example.com").is_ok());
        assert!(check_server("http://127.0.0.1:8080").is_ok());
        assert!(check_server("http://localhost:8080").is_ok());
        assert!(check_server("http://zorvek.example.com").is_err());
        assert!(check_server("ftp://zorvek.example.com").is_err());
        assert!(check_server("not an address").is_err());
    }

    #[test]
    fn a_token_replaced_in_the_file_is_taken_up_and_a_written_one_is_private() {
        let dir = std::env::temp_dir().join(format!("agent-reread-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("token");
        write_token_file(&path, "first").unwrap();
        let mut options = AgentOptions::new("http://127.0.0.1:1", "first");
        options.token_file = Some(path.clone());
        let shared = Mutex::new("first".to_owned());
        assert!(
            !reread_token(&options, &shared),
            "the same token is not news"
        );
        write_token_file(&path, "second").unwrap();
        assert!(reread_token(&options, &shared));
        assert_eq!(*shared.lock().unwrap(), "second");
        assert!(!dir.join("token.new").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        options.token_file = Some(dir.join("missing"));
        assert!(!reread_token(&options, &shared), "no file, no change");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A server that answers each request with the next scripted status line and body.
    fn scripted(
        answers: Vec<(u16, &'static str)>,
    ) -> (String, std::thread::JoinHandle<Vec<String>>) {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let mut paths = Vec::new();
            for (status, body) in answers {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buffer = vec![0_u8; 65536];
                let n = stream.read(&mut buffer).unwrap();
                let head = String::from_utf8_lossy(&buffer[..n]).to_string();
                paths.push(head.lines().next().unwrap_or_default().to_owned());
                let reply = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(reply.as_bytes()).unwrap();
            }
            paths
        });
        (address, handle)
    }

    #[test]
    fn a_spooled_report_is_kept_until_the_platform_takes_it() {
        let dir = std::env::temp_dir().join(format!("agent-spool-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        for job in [11, 12, 13, 14] {
            spool_write(&dir, job, &json!({ "state": "succeeded", "job": job })).unwrap();
        }
        // 11: the platform is away (503): kept, and the rest wait for the next pass.
        let (server, handle) = scripted(vec![(503, "{}")]);
        let mut options = AgentOptions::new(server, "t");
        options.spool_dir = Some(dir.clone());
        let client = Client::new(&options, &Arc::new(Mutex::new("t".into()))).unwrap();
        assert_eq!(flush_spool(&client, &options), 0);
        assert_eq!(
            handle.join().unwrap().len(),
            1,
            "it stops at the first one that cannot be sent"
        );
        assert!(dir.join("11.json").exists() && dir.join("14.json").exists());
        // Next pass: 11 taken, 12 no longer held by this agent (dropped), 13 not acceptable
        // (422, dropped), 14 taken.
        let (server, handle) = scripted(vec![
            (200, r#"{"accepted":true}"#),
            (200, r#"{"accepted":false}"#),
            (422, "{}"),
            (200, r#"{"accepted":true}"#),
        ]);
        options.server = server;
        let client = Client::new(&options, &Arc::new(Mutex::new("t".into()))).unwrap();
        assert_eq!(flush_spool(&client, &options), 2);
        let paths = handle.join().unwrap();
        assert!(paths[0].contains("/v1/agent/jobs/11/complete"), "{paths:?}");
        assert!(paths[3].contains("/v1/agent/jobs/14/complete"), "{paths:?}");
        assert_eq!(
            std::fs::read_dir(&dir).unwrap().count(),
            0,
            "nothing is left in the spool"
        );
        // A refused token is not a reason to drop a report.
        spool_write(&dir, 15, &json!({ "state": "failed" })).unwrap();
        let (server, handle) = scripted(vec![(401, "{}")]);
        options.server = server;
        let client = Client::new(&options, &Arc::new(Mutex::new("t".into()))).unwrap();
        assert_eq!(flush_spool(&client, &options), 0);
        handle.join().unwrap();
        assert!(dir.join("15.json").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(dir.join("15.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_token_comes_from_the_first_line_of_a_file() {
        let dir = std::env::temp_dir().join(format!("agent-token-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("token");
        std::fs::write(&path, "  tok-value  \nsecond line\n").unwrap();
        assert_eq!(read_token(&path).unwrap(), "tok-value");
        std::fs::write(&path, "\n").unwrap();
        assert!(read_token(&path).is_err());
        assert!(read_token(&dir.join("missing")).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
