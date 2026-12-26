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
    let logs = control.logs(done.id, 0, 50).unwrap();
    assert!(
        logs.iter()
            .any(|l| l.message.contains("claimed by an agent")),
        "the run's log lines reached the platform"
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
