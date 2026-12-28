//! Client agents (E36-24): an agent made for one customer takes the jobs of the pipelines set to
//! run on it, runs them where it is, and reports; cloud workers leave those jobs alone; the agent
//! token opens nothing else.
#![cfg(feature = "it")]
use control::Control;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env_remove("CDP_CUSTOMER_ACCOUNTS")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let address = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    (child, address)
}

fn call(a: &str, token: &str, method: &str, path: &str, body: Option<&str>) -> (u16, Value) {
    let r = ureq::request(method, &format!("http://{a}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let result = match body {
        Some(b) => r.send_string(b),
        None => r.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

#[test]
#[allow(clippy::too_many_lines)] // one story: make, assign, run elsewhere, refuse, revoke
fn an_agent_runs_the_jobs_of_its_pipelines_and_nothing_else() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let id = std::process::id();
    let schema = format!("cdp_it_agent_{id}");
    let dir = std::env::temp_dir().join(format!("cdp-agent-{id}"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("in.csv"), "id,name\n1,Ada\n2,Bo\n").unwrap();
    let (mut server, a) = serve(&url, &schema);
    let admin = "t0ken";
    let (s, _) = call(
        &a,
        admin,
        "POST",
        "/v1/accounts",
        Some(&json!({"id": "acme", "name": "acme"}).to_string()),
    );
    assert_eq!(s, 201);
    let document = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: copy }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {{ connector: csv, config: {{ path: '{}' }} }}\n",
        dir.join("in.csv").display(),
        dir.join("out-{run_id}.csv").display()
    );
    let (s, r) = call(
        &a,
        admin,
        "POST",
        "/v1/pipelines?workspace=acme",
        Some(&document),
    );
    assert!(s < 300, "{r}");

    // Making an agent: a good name gives a token once; a bad or repeated name is refused.
    let make = |name: &str| {
        call(
            &a,
            admin,
            "POST",
            "/v1/agents?workspace=acme",
            Some(&json!({ "name": name }).to_string()),
        )
    };
    assert_eq!(make("Bad Name").0, 422);
    let (s, created) = make("dc1");
    assert_eq!(s, 201, "{created}");
    let token = created["token"].as_str().unwrap().to_owned();
    assert!(token.starts_with("cdpa_"));
    assert_eq!(make("dc1").0, 422, "a live agent's name is not reused");
    let (_, listed) = call(&a, admin, "GET", "/v1/agents?workspace=acme", None);
    assert_eq!(listed["agents"][0]["name"], "dc1");
    assert!(
        !listed.to_string().contains(&token),
        "a token is never listed"
    );

    // An agent token opens the agent routes and nothing else; an administrator's does not take jobs.
    assert_eq!(
        call(&a, &token, "GET", "/v1/pipelines?workspace=acme", None).0,
        403
    );
    assert_eq!(
        call(&a, &token, "GET", "/v1/agents?workspace=acme", None).0,
        403
    );
    assert_eq!(
        call(&a, admin, "POST", "/v1/agent/claim", Some("{}")).0,
        403
    );
    assert_eq!(
        call(&a, "cdpa_nope_nope", "POST", "/v1/agent/claim", Some("{}")).0,
        401
    );

    // Nothing is set to run on the agent yet: it gets no job even though one is queued.
    let (s, queued) = call(
        &a,
        admin,
        "POST",
        "/v1/pipelines/copy/runs?workspace=acme",
        None,
    );
    assert!(s < 300, "{queued}");
    let (s, nothing) = call(&a, &token, "POST", "/v1/agent/claim", Some("{}"));
    assert_eq!(s, 200);
    assert!(nothing["job"].is_null(), "{nothing}");
    // The queued job belongs to the cloud workers: take it (and finish it as a worker would).
    let mut control = Control::connect(&url, &schema).unwrap();
    let job = control
        .claim("cloud-worker", 60)
        .unwrap()
        .expect("a cloud worker takes it");
    control
        .complete(
            &job,
            "cloud-worker",
            &control::queue::Outcome::Failed {
                error: "test".into(),
            },
        )
        .unwrap();

    // Set the pipeline to run on the agent; an unknown agent is refused.
    let runs_on = |agent: Value| {
        call(
            &a,
            admin,
            "PUT",
            "/v1/pipelines/copy/runs-on?workspace=acme",
            Some(&json!({ "agent": agent }).to_string()),
        )
    };
    assert_eq!(runs_on(json!("nobody")).0, 422);
    assert_eq!(runs_on(json!("dc1")).0, 200);
    assert_eq!(
        call(&a, admin, "DELETE", "/v1/agents/dc1?workspace=acme", None).0,
        422,
        "an agent with pipelines cannot be revoked"
    );
    let (s, queued) = call(
        &a,
        admin,
        "POST",
        "/v1/pipelines/copy/runs?workspace=acme",
        None,
    );
    assert!(s < 300, "{queued}");
    assert!(
        control.claim("cloud-worker", 60).unwrap().is_none(),
        "a cloud worker leaves a pipeline that runs on an agent"
    );

    // A cancelled run is told to stop through the agent's heartbeat, and ends cancelled (E37-1).
    let (s, claimed) = call(&a, &token, "POST", "/v1/agent/claim", Some("{}"));
    assert_eq!(s, 200, "{claimed}");
    let job_id = claimed["job"]["id"]
        .as_i64()
        .expect("the agent takes the job");
    let beat = |token: &str| {
        call(
            &a,
            token,
            "POST",
            &format!("/v1/agent/jobs/{job_id}/heartbeat"),
            Some(r#"{"lease_seconds": 60}"#),
        )
    };
    let (s, held) = beat(&token);
    assert_eq!((s, held["held"].as_bool()), (200, Some(true)), "{held}");
    assert!(held.get("stop").is_none(), "{held}");
    let (s, cancelling) = call(
        &a,
        admin,
        "POST",
        &format!("/v1/runs/{job_id}/cancel?workspace=acme"),
        None,
    );
    assert_eq!(s, 200, "{cancelling}");
    assert_eq!(cancelling["state"], "running", "it stops at its next batch");
    assert!(cancelling["stop_requested_at"].is_string(), "{cancelling}");
    let (_, told) = beat(&token);
    assert_eq!(told["held"].as_bool(), Some(true), "{told}");
    assert!(told["stop"].is_string(), "{told}");
    let (s, _) = call(
        &a,
        &token,
        "POST",
        &format!("/v1/agent/jobs/{job_id}/complete"),
        Some(r#"{"state": "failed", "error": "stopped"}"#),
    );
    assert!(s < 300);
    let (_, ended) = call(
        &a,
        admin,
        "GET",
        &format!("/v1/runs/{job_id}?workspace=acme"),
        None,
    );
    assert_eq!(ended["state"], "cancelled", "{ended}");
    let (s, queued) = call(
        &a,
        admin,
        "POST",
        "/v1/pipelines/copy/runs?workspace=acme",
        None,
    );
    assert!(s < 300, "{queued}");

    // The agent program takes the job, runs it here and reports.
    let token_file = dir.join("token");
    std::fs::write(&token_file, format!("{token}\n")).unwrap();
    let output = Command::new(CLI)
        .current_dir(&dir)
        .args([
            "agent",
            "--server",
            &format!("http://{a}"),
            "--token-file",
            &token_file.display().to_string(),
            "--once",
        ])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(
        text.contains("agent succeeded=1 failed=0"),
        "{text}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let written: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("out-"))
        .collect();
    assert_eq!(
        written.len(),
        1,
        "the file was written on the agent's machine"
    );
    let rows = control.jobs_in("acme", Some("copy"), 10).unwrap();
    let done = rows
        .iter()
        .find(|j| j.state == "succeeded")
        .expect("reported as succeeded");
    assert_eq!((done.rows_read, done.rows_written), (Some(2), Some(2)));
    assert_eq!(
        done.ran_on.as_deref(),
        Some("agent:dc1"),
        "the run keeps the agent that took it (E36-27)"
    );
    let logs = control.logs(done.id, 0, 50).unwrap();
    assert!(
        logs.iter()
            .any(|l| l.message.contains("claimed by an agent")),
        "the run's log lines reached the platform"
    );

    // The run's evidence files and lineage came with the report, as for a worker's run.
    let names: Vec<String> = control
        .artifacts(done.id)
        .unwrap()
        .into_iter()
        .map(|a| a.name)
        .collect();
    assert!(
        names.iter().any(|n| n == "evidence.json") && names.iter().any(|n| n == "plan.json"),
        "evidence kept with the job: {names:?}"
    );
    let (_, datasets) = call(&a, admin, "GET", "/v1/datasets?workspace=acme", None);
    let first = datasets
        .as_array()
        .and_then(|d| d.first())
        .unwrap_or_else(|| panic!("the run's lineage reached the catalog: {datasets}"))
        .clone();

    // Another customer's agent may not rewrite a dataset this customer's runs catalogued.
    let lineage = control::catalog::RunLineage {
        inputs: vec![control::catalog::DatasetFacts {
            namespace: first["namespace"].as_str().unwrap().to_owned(),
            name: first["name"].as_str().unwrap().to_owned(),
            connector: "csv".into(),
            ..Default::default()
        }],
        outputs: Vec::new(),
    };
    assert!(
        control
            .lineage_conflicts("acme", &lineage)
            .unwrap()
            .is_empty(),
        "a customer may describe its own datasets"
    );
    assert_eq!(
        control.lineage_conflicts("beta", &lineage).unwrap().len(),
        1,
        "but not another customer's"
    );

    // A suspended customer's agent is refused until the customer is resumed.
    assert_eq!(
        call(&a, admin, "POST", "/v1/accounts/acme/suspend", Some("{}")).0,
        200
    );
    assert_eq!(
        call(&a, &token, "POST", "/v1/agent/claim", Some("{}")).0,
        401
    );
    assert_eq!(
        call(&a, admin, "POST", "/v1/accounts/acme/resume", Some("{}")).0,
        200
    );
    assert_eq!(
        call(&a, &token, "POST", "/v1/agent/claim", Some("{}")).0,
        200
    );

    // Back to the cloud, then revoke: the token stops working.
    assert_eq!(runs_on(Value::Null).0, 200);
    assert_eq!(
        call(&a, admin, "DELETE", "/v1/agents/dc1?workspace=acme", None).0,
        200
    );
    assert_eq!(
        call(&a, &token, "POST", "/v1/agent/claim", Some("{}")).0,
        401
    );

    let _ = server.kill();
    let _ = server.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

fn make_copy_pipeline(a: &str, dir: &std::path::Path) {
    let document = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: copy }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {{ connector: csv, config: {{ path: '{}' }} }}\n",
        dir.join("in.csv").display(),
        dir.join("out-{run_id}.csv").display()
    );
    let (s, r) = call(
        a,
        "t0ken",
        "POST",
        "/v1/pipelines?workspace=acme",
        Some(&document),
    );
    assert!(s < 300, "{r}");
}

fn run_agent_once(a: &str, dir: &std::path::Path, extra: &[&str]) -> std::process::Output {
    Command::new(CLI)
        .current_dir(dir)
        .args(["agent", "--server", &format!("http://{a}"), "--once"])
        .args(extra)
        .output()
        .unwrap()
}

#[test]
#[allow(clippy::too_many_lines)] // one story: enrol, run, fail, rotate, go quiet, withdraw
fn an_agent_is_enrolled_rotated_and_watched() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let id = std::process::id();
    let schema = format!("cdp_it_agent_health_{id}");
    let dir = std::env::temp_dir().join(format!("cdp-agent-health-{id}"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("in.csv"), "id,name\n1,Ada\n2,Bo\n").unwrap();
    let (mut server, a) = serve(&url, &schema);
    let admin = "t0ken";
    let (s, _) = call(
        &a,
        admin,
        "POST",
        "/v1/accounts",
        Some(&json!({"id": "acme", "name": "acme"}).to_string()),
    );
    assert_eq!(s, 201);
    make_copy_pipeline(&a, &dir);
    let mut control = Control::connect(&url, &schema).unwrap();
    let mut raw = connectors::pg::connect(&url, &Value::Null).unwrap().0;

    // An enrolment: one-time, named, expiring; refused for a bad lifetime or name or a repeat.
    let enrol = |name: &str, minutes: i64| {
        call(
            &a,
            admin,
            "POST",
            "/v1/agents/enrolments?workspace=acme",
            Some(&json!({ "name": name, "expires_minutes": minutes }).to_string()),
        )
    };
    assert_eq!(enrol("dc2", 1).0, 422, "too short a life");
    assert_eq!(enrol("Bad Name", 60).0, 422);
    let (s, made) = enrol("dc2", 60);
    assert_eq!(s, 201, "{made}");
    let enrol_token = made["enrol_token"].as_str().unwrap().to_owned();
    assert!(enrol_token.starts_with("cdpe_"));
    assert_eq!(
        enrol("dc2", 60).0,
        422,
        "a pending enrolment holds the name"
    );
    let (_, listed) = call(
        &a,
        admin,
        "GET",
        "/v1/agents/enrolments?workspace=acme",
        None,
    );
    assert_eq!(listed["enrolments"][0]["state"], "pending");
    assert!(!listed.to_string().contains(&enrol_token));
    // An enrolment token is not an API token, and a wrong one enrols nothing.
    assert_eq!(
        call(&a, &enrol_token, "GET", "/v1/agents?workspace=acme", None).0,
        401
    );
    assert_eq!(
        call(&a, &enrol_token, "POST", "/v1/agent/claim", Some("{}")).0,
        401
    );
    assert_eq!(
        call(&a, "cdpe_nope_nope", "POST", "/v1/agent/enrol", Some("{}")).0,
        401
    );
    assert_eq!(
        call(&a, admin, "POST", "/v1/agent/enrol", Some("{}")).0,
        401
    );
    // One that has expired enrols nothing.
    let (_, old) = enrol("late", 60);
    raw.batch_execute(&format!(
        "UPDATE {schema}.agent_enrolments SET expires_at = now() - interval '1 minute' WHERE name = 'late'"
    ))
    .unwrap();
    let late = old["enrol_token"].as_str().unwrap();
    assert_eq!(call(&a, late, "POST", "/v1/agent/enrol", Some("{}")).0, 401);

    // The agent program trades the enrolment for its own token and writes it, for this account only.
    let enrol_file = dir.join("enrol-token");
    let token_file = dir.join("agent-token");
    std::fs::write(&enrol_file, format!("{enrol_token}\n")).unwrap();
    let args = [
        "--enrol-token-file",
        &enrol_file.display().to_string(),
        "--token-file",
        &token_file.display().to_string(),
    ];
    let output = run_agent_once(&a, &dir, &args);
    let text = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(
        text.contains("agent dc2 enrolled"),
        "{text}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let token = std::fs::read_to_string(&token_file)
        .unwrap()
        .trim()
        .to_owned();
    assert!(token.starts_with("cdpa_"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let permissions = std::fs::metadata(&token_file).unwrap().permissions().mode() & 0o777;
        assert_eq!(permissions, 0o600, "the token file is private");
    }
    // The enrolment is spent. Starting again with the same files uses the token already there.
    let output = run_agent_once(&a, &dir, &args);
    assert!(String::from_utf8_lossy(&output.stdout).contains("agent succeeded=0 failed=0"));
    let other = dir.join("agent-token-2");
    let output = run_agent_once(
        &a,
        &dir,
        &[
            "--enrol-token-file",
            &enrol_file.display().to_string(),
            "--token-file",
            &other.display().to_string(),
        ],
    );
    assert!(!output.status.success(), "a used enrolment is refused");
    assert!(!other.exists());
    let (_, listed) = call(
        &a,
        admin,
        "GET",
        "/v1/agents/enrolments?workspace=acme",
        None,
    );
    assert!(
        listed["enrolments"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["name"] == "dc2" && e["state"] == "used")
    );

    // Who joined and who made the enrolment are both in the audit log; no token is.
    let (_, audit) = call(&a, admin, "GET", "/v1/audit?workspace=acme&limit=200", None);
    let audit_text = audit.to_string();
    assert!(
        audit_text.contains("agent.enrolled"),
        "redeeming is logged: {audit_text}"
    );
    assert!(audit_text.contains("agent.enrol"), "making one is logged");
    assert!(!audit_text.contains(&token) && !audit_text.contains(&enrol_token));

    // Health: it said who it is and the platform has heard from it.
    let agent_row = |a: &str| {
        let (_, l) = call(a, admin, "GET", "/v1/agents?workspace=acme", None);
        l["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["name"] == "dc2")
            .unwrap_or_else(|| panic!("{l}"))
            .clone()
    };
    let row = agent_row(&a);
    assert_eq!(row["health"], "online", "{row}");
    assert!(
        !row["version"].as_str().unwrap().is_empty() && !row["host"].as_str().unwrap().is_empty()
    );
    assert_eq!(
        (row["runs_ok"].as_i64(), row["runs_failed"].as_i64()),
        (Some(0), Some(0))
    );

    // A successful run is counted; its evidence and lineage are kept.
    assert_eq!(
        call(
            &a,
            admin,
            "PUT",
            "/v1/pipelines/copy/runs-on?workspace=acme",
            Some(&json!({"agent": "dc2"}).to_string())
        )
        .0,
        200
    );
    let queue = || {
        call(
            &a,
            admin,
            "POST",
            "/v1/pipelines/copy/runs?workspace=acme",
            None,
        )
        .0
    };
    assert!(queue() < 300);
    let output = run_agent_once(
        &a,
        &dir,
        &["--token-file", &token_file.display().to_string()],
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("agent succeeded=1 failed=0"));
    let row = agent_row(&a);
    assert_eq!(row["runs_ok"], 1);
    assert!(row["last_error"].is_null());
    let job = control
        .jobs_in("acme", Some("copy"), 10)
        .unwrap()
        .into_iter()
        .find(|j| j.state == "succeeded")
        .unwrap();
    assert!(
        control
            .artifacts(job.id)
            .unwrap()
            .iter()
            .any(|x| x.name == "evidence.json")
    );
    let (_, datasets) = call(&a, admin, "GET", "/v1/datasets?workspace=acme", None);
    assert!(!datasets.as_array().unwrap().is_empty(), "{datasets}");

    // A failed run is counted and its error kept; the next good run clears it.
    std::fs::rename(dir.join("in.csv"), dir.join("in.csv.away")).unwrap();
    assert!(queue() < 300);
    let output = run_agent_once(
        &a,
        &dir,
        &["--token-file", &token_file.display().to_string()],
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("failed=1"));
    let row = agent_row(&a);
    assert_eq!(row["runs_failed"], 1);
    assert_ne!(row["last_error"].as_str().unwrap(), "");
    assert_eq!(row["health"], "degraded", "{row}");
    std::fs::rename(dir.join("in.csv.away"), dir.join("in.csv")).unwrap();
    // The failed job waits for its retry; a new run is claimed first.
    raw.batch_execute(&format!(
        "UPDATE {schema}.jobs SET run_after = now() WHERE state = 'queued'"
    ))
    .unwrap();
    let output = run_agent_once(
        &a,
        &dir,
        &["--token-file", &token_file.display().to_string()],
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("succeeded=1"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let row = agent_row(&a);
    assert!(row["last_error"].is_null(), "{row}");
    assert_eq!(row["health"], "online");

    // A finished run whose report never arrived: a run is claimed by the agent, the report is
    // written to its spool as if the platform had been away, and the next start delivers it.
    assert!(queue() < 300);
    let (_, claimed) = call(
        &a,
        &token,
        "POST",
        "/v1/agent/claim",
        Some(r#"{"lease_seconds":600}"#),
    );
    let stuck = claimed["job"]["id"]
        .as_i64()
        .unwrap_or_else(|| panic!("{claimed}"));
    let spool = dir.join("spool");
    std::fs::create_dir_all(&spool).unwrap();
    std::fs::write(
        spool.join(format!("{stuck}.json")),
        json!({"state": "succeeded", "run_id": "spooled-1", "rows_read": 2, "rows_written": 2, "bytes_written": 9, "artifacts": [], "lineage": null}).to_string(),
    )
    .unwrap();
    assert!(
        control
            .jobs_in("acme", Some("copy"), 20)
            .unwrap()
            .iter()
            .any(|j| j.id == stuck && j.state == "running"),
        "the job is still running as far as the platform knows"
    );
    let output = run_agent_once(
        &a,
        &dir,
        &[
            "--token-file",
            &token_file.display().to_string(),
            "--spool-dir",
            &spool.display().to_string(),
        ],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        control
            .jobs_in("acme", Some("copy"), 20)
            .unwrap()
            .iter()
            .any(|j| j.id == stuck && j.state == "succeeded"),
        "the spooled report was delivered at start"
    );
    assert_eq!(
        std::fs::read_dir(&spool).unwrap().count(),
        0,
        "and removed from the spool"
    );

    // Rotation by an administrator: the old token works for the grace period, then not.
    let rotate = |grace: i64| {
        call(
            &a,
            admin,
            "POST",
            "/v1/agents/dc2/rotate?workspace=acme",
            Some(&json!({"grace_minutes": grace}).to_string()),
        )
    };
    assert_eq!(rotate(2000).0, 422);
    assert_eq!(
        call(
            &a,
            admin,
            "POST",
            "/v1/agents/nobody/rotate?workspace=acme",
            Some("{}")
        )
        .0,
        422
    );
    let (s, first) = rotate(30);
    assert_eq!(s, 200, "{first}");
    let second = first["token"].as_str().unwrap().to_owned();
    assert_ne!(second, token);
    let ping = |t: &str| call(&a, t, "POST", "/v1/agent/ping", Some("{}")).0;
    assert_eq!(
        ping(&token),
        200,
        "the old token still works in its grace period"
    );
    assert_eq!(ping(&second), 200);
    assert!(!agent_row(&a)["previous_token_valid_until"].is_null());
    let (_, third) = rotate(0);
    let third = third["token"].as_str().unwrap().to_owned();
    assert_eq!(ping(&second), 401, "no grace, no old token");
    assert_eq!(ping(&token), 401, "a token two generations back is gone");
    assert_eq!(ping(&third), 200);

    // The agent rotates its own token and keeps the new one in its file.
    std::fs::write(&token_file, format!("{third}\n")).unwrap();
    let mut options = pipeline_cli::agent::AgentOptions::new(format!("http://{a}"), third.clone());
    options.token_file = Some(token_file.clone());
    let fresh = pipeline_cli::agent::rotate_token(&options).unwrap();
    assert_ne!(fresh, third);
    assert_eq!(std::fs::read_to_string(&token_file).unwrap().trim(), fresh);
    assert_eq!(ping(&fresh), 200);
    assert_eq!(
        ping(&third),
        200,
        "the token it rotated away from works for ten minutes"
    );
    assert!(
        !dir.join("agent-token.new").exists(),
        "no temporary file is left"
    );

    // Going quiet: stale after two minutes, offline after ten; jobs waiting for it are counted.
    let mut exec = |sql: String| raw.batch_execute(&sql).unwrap();
    let silence = |minutes: i64| {
        format!(
            "UPDATE {schema}.agents SET last_seen_at = now() - interval '{minutes} minutes', reported_at = now() - interval '{minutes} minutes' WHERE name = 'dc2'"
        )
    };
    exec(silence(5));
    assert_eq!(agent_row(&a)["health"], "stale");
    exec(silence(20));
    assert!(queue() < 300);
    let row = agent_row(&a);
    assert_eq!(row["health"], "offline", "{row}");
    assert_eq!(row["jobs_waiting"], 1);
    assert!(!row["waiting_since"].is_null());

    // Offline with work waiting is an error in the activity feed, once the work has waited ten
    // minutes; it goes when the agent is heard from again.
    let alerts = || {
        let (_, feed) = call(&a, admin, "GET", "/v1/activity?workspace=acme", None);
        feed["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| i["kind"] == "agent_offline")
            .cloned()
            .collect::<Vec<_>>()
    };
    assert!(
        alerts().is_empty(),
        "work that has only just been queued is not yet an alert"
    );
    exec(format!(
        "UPDATE {schema}.jobs SET created_at = now() - interval '30 minutes' WHERE state = 'queued'"
    ));
    let found = alerts();
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0]["level"], "error");
    assert_eq!(found[0]["agent"], "dc2");
    assert!(found[0]["text"].as_str().unwrap().contains("offline"));
    exec(silence(0));
    assert!(alerts().is_empty(), "heard from again, so no alert");
    exec(silence(20));
    assert_eq!(alerts().len(), 1);

    // A withdrawn enrolment cannot be used; a used or unknown one cannot be withdrawn.
    let (_, w) = enrol("dc4", 60);
    let (wid, wtoken) = (
        w["id"].as_str().unwrap().to_owned(),
        w["enrol_token"].as_str().unwrap().to_owned(),
    );
    let withdraw = |i: &str| {
        call(
            &a,
            admin,
            "DELETE",
            &format!("/v1/agents/enrolments/{i}?workspace=acme"),
            None,
        )
        .0
    };
    assert_eq!(withdraw(&wid), 200);
    assert_eq!(withdraw(&wid), 422);
    assert_eq!(
        call(&a, &wtoken, "POST", "/v1/agent/enrol", Some("{}")).0,
        401
    );

    // Revoked: the listing says so.
    assert_eq!(
        call(
            &a,
            admin,
            "PUT",
            "/v1/pipelines/copy/runs-on?workspace=acme",
            Some(&json!({"agent": null}).to_string())
        )
        .0,
        200
    );
    assert_eq!(
        call(&a, admin, "DELETE", "/v1/agents/dc2?workspace=acme", None).0,
        200
    );
    assert_eq!(agent_row(&a)["health"], "revoked");
    assert_eq!(ping(&fresh), 401);

    let _ = server.kill();
    let _ = server.wait();
    drop(control);
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
