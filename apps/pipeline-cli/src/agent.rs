//! The client agent (E36-24): `pipeline-cli agent`, a program that runs in a customer's own
//! network. It asks the platform for that customer's jobs over HTTP, runs each one here, with
//! the secrets read from this machine's own environment, and reports how it ended.
//!
//! Only the agent calls out; the platform never connects in. What goes to the platform is the
//! job's status, its log lines, and the counts of rows read and written. The data itself, and
//! the rows that failed a quality rule, stay here, and so do the checkpoints of incremental
//! sources (in this machine's state location, as for `pipeline-cli run`).
//!
//! Not done yet: the run's evidence files and its lineage are not sent to the platform.
use crate::{RunLog, RunOptions, RunParameters, run_yaml_with};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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
    token: String,
}

impl Client {
    fn new(options: &AgentOptions) -> Self {
        Self {
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .build(),
            server: options.server.clone(),
            token: options.token.clone(),
        }
    }

    /// One call. The error text never holds the token.
    fn post(&self, path: &str, body: &Value) -> Result<Value, String> {
        let url = format!("{}{path}", self.server);
        let response = self
            .agent
            .post(&url)
            .set("authorization", &format!("Bearer {}", self.token))
            .set("content-type", "application/json")
            .send_string(&body.to_string());
        match response {
            Ok(r) => {
                let text = r.into_string().map_err(|e| format!("{path}: {e}"))?;
                serde_json::from_str(&text).map_err(|e| format!("{path}: not JSON: {e}"))
            }
            Err(ureq::Error::Status(code, _)) => {
                Err(format!("{path}: the platform answered {code}"))
            }
            Err(ureq::Error::Transport(t)) => Err(format!("{path}: {}", t.kind())),
        }
    }
}

/// Runs `concurrency` slots until stopped (or, with `once`, until no job is runnable).
///
/// # Errors
/// The first error a slot cannot continue past: a refused token, or (with `once`) a platform
/// that cannot be reached.
pub fn run_agent(options: &AgentOptions) -> Result<AgentReport, Diagnostic> {
    check_server(&options.server)?;
    let slots: Vec<_> = (0..options.concurrency.max(1))
        .map(|_| {
            let options = options.clone();
            std::thread::spawn(move || run_slot(&options))
        })
        .collect();
    let mut total = AgentReport::default();
    for slot in slots {
        let report = slot
            .join()
            .map_err(|_| bad("an agent slot stopped unexpectedly"))??;
        total.succeeded += report.succeeded;
        total.failed += report.failed;
    }
    Ok(total)
}

fn wait(options: &AgentOptions) {
    let started = std::time::Instant::now();
    while started.elapsed() < options.poll && !options.stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn run_slot(options: &AgentOptions) -> Result<AgentReport, Diagnostic> {
    let client = Client::new(options);
    let mut report = AgentReport::default();
    loop {
        if options.stop.load(Ordering::Relaxed) {
            return Ok(report);
        }
        let claimed = client.post(
            "/v1/agent/claim",
            &json!({ "lease_seconds": options.lease_seconds }),
        );
        let answer = match claimed {
            Ok(answer) => answer,
            Err(error) => {
                // A refused token will not get better by waiting; a platform that is briefly away will.
                if error.ends_with("answered 401") || error.ends_with("answered 403") {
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
        Ok(report) => (
            json!({
                "state": "succeeded", "run_id": report.run_id,
                "rows_read": report.rows_read as u64, "rows_written": report.rows_written as u64,
                "bytes_written": report.bytes_written,
            }),
            true,
        ),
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
