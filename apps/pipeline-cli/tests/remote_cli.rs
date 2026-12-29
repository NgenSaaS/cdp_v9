//! `pipeline-cli remote` (E36-29): a client works from a terminal through the API with its own
//! key, against a real server, worker and `PostgreSQL`; the key reaches only its own client and is
//! never sent in the clear.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Output, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");
const ALLOW: &str = "CDP_SECRET_*,CDP_IT_*";

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", ALLOW)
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

fn call(a: &str, token: &str, method: &str, path: &str, body: &str) -> (u16, Value) {
    let r = ureq::request(method, &format!("http://{a}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let response = match r.send_string(body) {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    (
        status,
        serde_json::from_str(&response.into_string().unwrap_or_default()).unwrap_or(Value::Null),
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one story, command by command
fn a_client_works_from_a_terminal_with_its_own_key() {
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
    let schema = format!("cdp_it_remote_{id}");
    let data = format!("cdp_it_remote_data_{id}");
    let dir = std::env::temp_dir().join(format!("cdp-remote-{id}"));
    std::fs::create_dir_all(&dir).unwrap();
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    db.batch_execute(&format!(
        "DROP SCHEMA IF EXISTS {data} CASCADE; CREATE SCHEMA {data};
         CREATE TABLE {data}.src (id int PRIMARY KEY, v text);
         INSERT INTO {data}.src SELECT g, 'v' || g FROM generate_series(1, 7) g;
         CREATE TABLE {data}.dst (id int PRIMARY KEY, v text);"
    ))
    .unwrap();
    let (mut server, a) = serve(&url, &schema);
    for client in ["acme", "globex"] {
        assert_eq!(
            call(
                &a,
                "t0ken",
                "POST",
                "/v1/accounts",
                &json!({"id": client, "name": client}).to_string()
            )
            .0,
            201
        );
        let (s, body) = call(
            &a,
            "t0ken",
            "PUT",
            &format!("/v1/sources/db?workspace={client}"),
            &json!({"connector": "postgresql", "config": {"url": "secret://env/CDP_IT_PG_URL"}})
                .to_string(),
        );
        assert_eq!(s, 201, "{body}");
    }
    let (_, key) = call(
        &a,
        "t0ken",
        "POST",
        "/v1/accounts/acme/keys",
        r#"{"name":"terminal","role":"engineer"}"#,
    );
    let key = key["key"].as_str().unwrap().to_owned();
    let key_file = dir.join("key");
    std::fs::write(&key_file, format!("{key}\n")).unwrap();
    let document = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: copy }}\nspec:\n  lifecycle: one_time\n  source: {{ ref: db, config: {{ table: {data}.src }} }}\n  sink: {{ ref: db, config: {{ table: {data}.dst, mode: upsert, keys: [id] }} }}\n"
    );
    let file = dir.join("copy-source.yaml");
    std::fs::write(&file, &document).unwrap();
    let theirs = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: theirs }}\nspec:\n  lifecycle: one_time\n  source: {{ ref: db, config: {{ table: {data}.src }} }}\n  sink: {{ ref: db, config: {{ table: {data}.dst, mode: upsert, keys: [id] }} }}\n"
    );
    assert!(
        (200..300).contains(
            &call(
                &a,
                "t0ken",
                "POST",
                "/v1/pipelines?workspace=globex",
                &theirs
            )
            .0
        )
    );
    let mut worker = Command::new(CLI)
        .args(["worker", "--concurrency", "2"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_CUSTOMER_ENV_ALLOW", ALLOW)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let remote = |args: &[&str]| -> Output {
        Command::new(CLI)
            .arg("remote")
            .args(args)
            .env("CDP_URL", format!("http://{a}"))
            .env("CDP_API_KEY_FILE", &key_file)
            .env_remove("CDP_API_KEY")
            .env_remove("CDP_WORKSPACE")
            .output()
            .unwrap()
    };
    let says = |o: &Output| {
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        )
    };

    let o = remote(&["whoami"]);
    assert!(
        o.status.success() && says(&o).contains("(engineer) in acme"),
        "{}",
        says(&o)
    );
    let o = remote(&["connections"]);
    assert!(
        says(&o).contains("db") && says(&o).contains("postgresql"),
        "{}",
        says(&o)
    );
    let o = remote(&["validate", file.to_str().unwrap()]);
    assert!(
        o.status.success() && says(&o).starts_with("valid"),
        "{}",
        says(&o)
    );
    let broken = dir.join("broken.yaml");
    std::fs::write(&broken, document.replace("ref: db", "ref: nowhere")).unwrap();
    let o = remote(&["validate", broken.to_str().unwrap()]);
    assert!(
        !o.status.success() && says(&o).contains("nowhere"),
        "{}",
        says(&o)
    );
    let o = remote(&["register", file.to_str().unwrap()]);
    assert!(
        o.status.success() && says(&o).contains("registered copy v1"),
        "{}",
        says(&o)
    );
    let o = remote(&["pipelines"]);
    assert!(
        says(&o).contains("copy") && !says(&o).contains("theirs"),
        "only acme's pipelines: {}",
        says(&o)
    );
    let o = remote(&["run", "copy", "--wait"]);
    assert!(
        o.status.success() && says(&o).contains("succeeded") && says(&o).contains("7 rows written"),
        "{}",
        says(&o)
    );
    let o = remote(&["runs", "--pipeline", "copy"]);
    assert!(
        says(&o).contains("succeeded") && says(&o).contains("RAN ON"),
        "{}",
        says(&o)
    );
    let run: i64 = String::from_utf8_lossy(&remote(&["--json", "runs"]).stdout)
        .parse::<Value>()
        .unwrap()[0]["id"]
        .as_i64()
        .unwrap();
    let o = remote(&["logs", &run.to_string()]);
    assert!(o.status.success() && !o.stdout.is_empty(), "{}", says(&o));
    let o = remote(&["run", "theirs"]);
    assert!(
        !o.status.success(),
        "another client's pipeline is out of reach: {}",
        says(&o)
    );

    // A job, run and followed stage by stage.
    let (s, body) = call(
        &a,
        &key,
        "PUT",
        "/v1/jobs/nightly",
        r#"{"stages": [["copy"]]}"#,
    );
    assert_eq!(s, 200, "{body}");
    let o = remote(&["jobs"]);
    assert!(says(&o).contains("nightly"), "{}", says(&o));
    let o = remote(&["run-job", "nightly", "--wait"]);
    assert!(
        o.status.success() && says(&o).contains("job run") && says(&o).contains("succeeded"),
        "{}",
        says(&o)
    );

    // Portable downloads run on a machine of the client's own, with no platform involved: the
    // connections are filled in, the secrets are references read from this machine (E36-30).
    let offline = |args: &[&str]| -> Output {
        Command::new(CLI)
            .args(args)
            .current_dir(&dir)
            .env("CDP_IT_PG_URL", &url)
            .env("CDP_STATE_DIR", dir.join("state"))
            .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
            .env_remove("CDP_CONTROL_URL")
            .output()
            .unwrap()
    };
    let o = Command::new(CLI)
        .current_dir(&dir)
        .args(["remote", "download", "copy"])
        .env("CDP_URL", format!("http://{a}"))
        .env("CDP_API_KEY_FILE", &key_file)
        .output()
        .unwrap();
    assert!(
        o.status.success() && says(&o).contains("secret://env/CDP_IT_PG_URL"),
        "{}",
        says(&o)
    );
    let saved = std::fs::read_to_string(dir.join("copy.yaml")).unwrap();
    assert!(
        !saved.contains("ref:") && saved.contains("connector: postgresql"),
        "connections filled in: {saved}"
    );
    assert!(!saved.contains(&url), "no secret value in the file");
    let o = Command::new(CLI)
        .current_dir(&dir)
        .args(["remote", "download", "copy"])
        .env("CDP_URL", format!("http://{a}"))
        .env("CDP_API_KEY_FILE", &key_file)
        .output()
        .unwrap();
    assert!(
        !o.status.success(),
        "an existing file is not replaced: {}",
        says(&o)
    );
    db.execute(&format!("DELETE FROM {data}.dst"), &[]).unwrap();
    let o = offline(&["run", "copy.yaml"]);
    assert!(
        o.status.success() && says(&o).contains("rows_written=7"),
        "{}",
        says(&o)
    );

    // With --report the run on this machine tells the platform how it went (E39-8): it shows in
    // the client's run history as run on its own machine, with its evidence; so does a failure.
    let reporting = |args: &[&str]| -> Output {
        Command::new(CLI)
            .args(args)
            .current_dir(&dir)
            .env("CDP_IT_PG_URL", &url)
            .env("CDP_STATE_DIR", dir.join("state"))
            .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
            .env("CDP_URL", format!("http://{a}"))
            .env("CDP_API_KEY_FILE", &key_file)
            .env("CDP_HOST_NAME", "edge-1")
            .env_remove("CDP_CONTROL_URL")
            .output()
            .unwrap()
    };
    let run_number = |o: &Output| -> i64 {
        says(o)
            .split("reported to the platform as run ")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no report: {}", says(o)))
    };
    let o = reporting(&["run", "copy.yaml", "--report"]);
    assert!(o.status.success(), "{}", says(&o));
    let reported = run_number(&o);
    let (s, run) = call(&a, &key, "GET", &format!("/v1/runs/{reported}"), "");
    assert_eq!(s, 200, "{run}");
    assert_eq!(
        (
            run["reason"].as_str(),
            run["ran_on"].as_str(),
            run["state"].as_str(),
            run["rows_written"].as_i64()
        ),
        (
            Some("external"),
            Some("own:edge-1"),
            Some("succeeded"),
            Some(7)
        ),
        "{run}"
    );
    assert!(
        run["artifacts"]
            .as_array()
            .is_some_and(|a| a.iter().any(|x| x["name"] == "evidence.json")),
        "{run}"
    );
    std::fs::write(dir.join("copy-bad.yaml"), saved.replace(".src", ".missing")).unwrap();
    let o = reporting(&["run", "copy-bad.yaml", "--report"]);
    assert!(!o.status.success(), "{}", says(&o));
    let failed = run_number(&o);
    let (_, run) = call(&a, &key, "GET", &format!("/v1/runs/{failed}"), "");
    assert_eq!(
        (run["state"].as_str(), run["reason"].as_str()),
        (Some("failed"), Some("external")),
        "{run}"
    );
    assert!(
        run["error"].as_str().is_some_and(|e| e.contains("missing")),
        "{run}"
    );
    // Another client's run cannot be reported with acme's key.
    let (s, refused) = call(
        &a,
        &key,
        "POST",
        "/v1/pipelines/theirs/reports",
        &json!({"outcome": "succeeded", "run_id": "r1", "rows_read": 1, "rows_written": 1, "started_at": chrono::Utc::now().to_rfc3339(), "host": "x"}).to_string(),
    );
    assert_eq!(s, 404, "acme's key sees only acme's pipelines: {refused}");
    let broken_doc = document
        .replace("name: copy", "name: broken")
        .replace(".src }", ".missing }");
    let (s, body) = call(&a, &key, "POST", "/v1/pipelines", &broken_doc);
    assert!((200..300).contains(&s), "{body}");
    let (s, body) = call(
        &a,
        &key,
        "PUT",
        "/v1/jobs/fragile",
        r#"{"stages": [["copy"], ["broken"]]}"#,
    );
    assert_eq!(s, 200, "{body}");
    for job in ["nightly", "fragile"] {
        let o = Command::new(CLI)
            .current_dir(&dir)
            .args(["remote", "download-job", job])
            .env("CDP_URL", format!("http://{a}"))
            .env("CDP_API_KEY_FILE", &key_file)
            .output()
            .unwrap();
        assert!(o.status.success(), "{}", says(&o));
    }
    let o = offline(&["validate", "nightly.job.yaml"]);
    assert!(
        o.status.success() && says(&o).contains("valid job=nightly stages=1"),
        "{}",
        says(&o)
    );
    let o = offline(&["run", "nightly.job.yaml"]);
    assert!(
        o.status.success()
            && says(&o).contains("stage 1 copy: completed")
            && says(&o).contains("job nightly succeeded"),
        "{}",
        says(&o)
    );
    let o = offline(&["run", "fragile.job.yaml"]);
    assert!(
        !o.status.success()
            && says(&o).contains("stage 2 broken: failed")
            && says(&o).contains("--from-stage 2"),
        "{}",
        says(&o)
    );
    let o = offline(&["run", "fragile.job.yaml", "--from-stage", "2"]);
    assert!(
        !o.status.success() && !says(&o).contains("stage 1 copy"),
        "stage 1 is not run again: {}",
        says(&o)
    );
    let o = offline(&["run", "fragile.job.yaml", "--from-stage", "3"]);
    assert!(
        !o.status.success() && says(&o).contains("no stage 3"),
        "{}",
        says(&o)
    );
    let (s, _) = call(&a, &key, "GET", "/v1/pipelines/theirs/portable", "");
    assert_eq!(s, 404, "another client's pipeline cannot be downloaded");

    // A key is not sent in the clear to another machine.
    let o = Command::new(CLI)
        .args([
            "remote",
            "whoami",
            "--server",
            "http://platform.example.com",
        ])
        .env("CDP_API_KEY", &key)
        .output()
        .unwrap();
    assert!(
        !o.status.success() && says(&o).contains("https"),
        "{}",
        says(&o)
    );

    let _ = worker.kill();
    let _ = worker.wait();
    let _ = server.kill();
    let _ = server.wait();
    let _ = std::fs::remove_dir_all(&dir);
    db.batch_execute(&format!(
        "DROP SCHEMA {data} CASCADE; DROP SCHEMA {schema} CASCADE"
    ))
    .unwrap();
}
