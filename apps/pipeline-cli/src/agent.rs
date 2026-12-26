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
    fn new(options: &AgentOptions, token: &Arc<Mutex<String>>) -> Self {
        Self {
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .build(),
            server: options.server.clone(),
            token: token.clone(),
        }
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
    let hello = Client::new(options, &token);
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
                let client = Client::new(&options, &token);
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
    let client = Client::new(options, token);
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
    let agent = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(60))
        .build();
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
    let client = Client::new(options, token);
    let mut report = AgentReport::default();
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
                continue;
            }
        };
        let Some(job) = answer.get("job").filter(|j| !j.is_null()) else {
            if options.once {
                return Ok(report);
            }
            wait(options);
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
    let heartbeat = {
        let (client, done) = (client.clone(), done.clone());
        std::thread::spawn(move || {
            let every = Duration::from_secs(u64::try_from(lease / 3).unwrap_or(1).max(1));
            while !done.load(Ordering::Relaxed) {
                let started = std::time::Instant::now();
                while started.elapsed() < every && !done.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(100));
                }
                if done.load(Ordering::Relaxed) {
                    break;
                }
                let held = client
                    .post(
                        &format!("/v1/agent/jobs/{id}/heartbeat"),
                        &json!({ "lease_seconds": lease }),
                    )
                    .ok()
                    .and_then(|a| a.get("held").and_then(Value::as_bool));
                if held == Some(false) {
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
    // The result matters more than the run's speed: try again a few times before giving up.
    for attempt in 0..4 {
        match client.post(&format!("/v1/agent/jobs/{id}/complete"), &body) {
            Ok(_) => break,
            Err(error) => {
                tracing::warn!(job = id, %error, "could not report the result");
                if attempt < 3 {
                    std::thread::sleep(Duration::from_secs(2));
                }
            }
        }
    }
    ok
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
