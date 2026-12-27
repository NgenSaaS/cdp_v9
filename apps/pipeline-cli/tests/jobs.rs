//! Jobs (E36-28): a client's pipelines in stages, run as one unit by real workers against
//! `PostgreSQL`. A stage starts when the one before has succeeded; the first failure stops the
//! job and the later stages never run; a failed run resumes from the stage that failed; a job
//! is the client's own; a schedule starts it.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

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

fn call(a: &str, method: &str, path: &str, body: Option<&str>) -> (u16, Value) {
    let r =
        ureq::request(method, &format!("http://{a}{path}")).set("Authorization", "Bearer t0ken");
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

fn work(url: &str, schema: &str) -> String {
    let out = Command::new(CLI)
        .args(["worker", "--once"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_CUSTOMER_ENV_ALLOW", ALLOW)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).to_string()
}

#[test]
#[allow(clippy::too_many_lines)] // one story: build, run, fail, resume, schedule
fn a_job_runs_its_pipelines_in_stages() {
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
    let schema = format!("cdp_it_jobs_{id}");
    let data = format!("cdp_it_jobs_data_{id}");
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    db.batch_execute(&format!(
        "DROP SCHEMA IF EXISTS {data} CASCADE; CREATE SCHEMA {data};
         CREATE TABLE {data}.src (id int PRIMARY KEY, v text);
         INSERT INTO {data}.src SELECT g, 'v' || g FROM generate_series(1, 5) g;
         CREATE TABLE {data}.a (id int PRIMARY KEY, v text);
         CREATE TABLE {data}.b (id int PRIMARY KEY, v text);
         CREATE TABLE {data}.c (id int PRIMARY KEY, v text);"
    ))
    .unwrap();
    let (mut server, a) = serve(&url, &schema);
    for client in ["acme", "globex"] {
        assert_eq!(
            call(
                &a,
                "POST",
                "/v1/accounts",
                Some(&json!({"id": client, "name": client}).to_string())
            )
            .0,
            201
        );
        let (s, body) = call(
            &a,
            "PUT",
            &format!("/v1/sources/db?workspace={client}"),
            Some(&json!({"connector": "postgresql", "config": {"url": "secret://env/CDP_IT_PG_URL"}}).to_string()),
        );
        assert_eq!(s, 201, "{body}");
    }
    let pipeline = |name: &str, from: &str, to: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ ref: db, config: {{ table: {data}.{from} }} }}\n  sink: {{ ref: db, config: {{ table: {data}.{to}, mode: upsert, keys: [id] }} }}\n"
        )
    };
    for (name, from, to) in [
        ("load-a", "src", "a"),
        ("load-b", "a", "b"),
        ("load-c", "a", "c"),
        ("broken", "missing", "c"),
    ] {
        let (s, body) = call(
            &a,
            "POST",
            "/v1/pipelines?workspace=acme",
            Some(&pipeline(name, from, to)),
        );
        assert!((200..300).contains(&s), "{body}");
    }
    let (s, _) = call(
        &a,
        "POST",
        "/v1/pipelines?workspace=globex",
        Some(&pipeline("theirs", "src", "a")),
    );
    assert!((200..300).contains(&s));

    // A job is checked against the client's own pipelines.
    let save = |client: &str, name: &str, body: Value| {
        call(
            &a,
            "PUT",
            &format!("/v1/jobs/{name}?workspace={client}"),
            Some(&body.to_string()),
        )
    };
    assert_eq!(
        save("acme", "bad", json!({"stages": [["theirs"]]})).0,
        422,
        "another client's pipeline"
    );
    assert_eq!(
        save("acme", "bad", json!({"stages": [["load-a"], ["load-a"]]})).0,
        422,
        "twice"
    );
    assert_eq!(
        save("acme", "bad", json!({"stages": []})).0,
        422,
        "no stages"
    );
    let (s, job) = save(
        "acme",
        "nightly",
        json!({"description": "a then b and c", "stages": [["load-a"], ["load-b", "load-c"]]}),
    );
    assert_eq!(s, 200, "{job}");
    assert_eq!(job["stages"], json!([["load-a"], ["load-b", "load-c"]]));
    assert_eq!(
        call(&a, "GET", "/v1/jobs/nightly?workspace=globex", None).0,
        404,
        "the job is acme's"
    );

    // Stage by stage, to the end.
    let (s, run) = call(
        &a,
        "POST",
        "/v1/jobs/nightly/runs?workspace=acme",
        Some("{}"),
    );
    assert_eq!(s, 200, "{run}");
    let run_id = run["id"].as_i64().unwrap();
    assert_eq!(
        call(
            &a,
            "POST",
            "/v1/jobs/nightly/runs?workspace=acme",
            Some("{}")
        )
        .0,
        409,
        "one run at a time"
    );
    assert_eq!(
        run["stages"][1]["pipelines"][0]["state"], "waiting",
        "{run}"
    );
    let said = work(&url, &schema);
    assert!(said.contains("succeeded="), "{said}");
    let mut seen = Value::Null;
    for _ in 0..3 {
        seen = call(
            &a,
            "GET",
            &format!("/v1/job-runs/{run_id}?workspace=acme"),
            None,
        )
        .1;
        if seen["state"] == "succeeded" {
            break;
        }
        work(&url, &schema);
    }
    assert_eq!(seen["state"], "succeeded", "{seen}");
    for stage in seen["stages"].as_array().unwrap() {
        for p in stage["pipelines"].as_array().unwrap() {
            assert_eq!(p["run"]["state"], "succeeded", "{seen}");
        }
    }
    let count: i64 = db
        .query_one(&format!("SELECT count(*) FROM {data}.c"), &[])
        .unwrap()
        .get(0);
    assert_eq!(count, 5, "stage 2 read what stage 1 wrote");
    assert_eq!(
        call(
            &a,
            "GET",
            &format!("/v1/job-runs/{run_id}?workspace=globex"),
            None
        )
        .0,
        404
    );

    // The first failure stops the job; the stage after it never runs; resume starts there.
    let (s, _) = save(
        "acme",
        "fragile",
        json!({"stages": [["load-a"], ["broken"], ["load-b"]]}),
    );
    assert_eq!(s, 200);
    let run = call(
        &a,
        "POST",
        "/v1/jobs/fragile/runs?workspace=acme",
        Some("{}"),
    )
    .1;
    let fragile = run["id"].as_i64().unwrap();
    for _ in 0..4 {
        work(&url, &schema);
        // A failed attempt is retried after a back-off; bring the retry forward.
        db.execute(
            &format!("UPDATE {schema}.jobs SET run_after = now() WHERE state = 'queued'"),
            &[],
        )
        .unwrap();
    }
    let seen = call(
        &a,
        "GET",
        &format!("/v1/job-runs/{fragile}?workspace=acme"),
        None,
    )
    .1;
    assert_eq!(seen["state"], "failed", "{seen}");
    assert_eq!(seen["stage"], 1);
    assert!(
        seen["error"].as_str().unwrap().starts_with("broken failed"),
        "{seen}"
    );
    assert_eq!(
        seen["stages"][2]["pipelines"][0]["state"], "waiting",
        "stage 3 never ran: {seen}"
    );
    let (s, again) = call(
        &a,
        "POST",
        &format!("/v1/job-runs/{fragile}/resume?workspace=acme"),
        None,
    );
    assert_eq!(s, 200, "{again}");
    assert_eq!(
        (
            again["from_stage"].as_i64(),
            again["stages"][0]["pipelines"][0]["state"].as_str()
        ),
        (Some(1), Some("skipped")),
        "{again}"
    );
    let again_id = again["id"].as_i64().unwrap();
    let (s, cancelled) = call(
        &a,
        "POST",
        &format!("/v1/job-runs/{again_id}/cancel?workspace=acme"),
        None,
    );
    assert_eq!(
        (s, cancelled["state"].as_str()),
        (200, Some("cancelled")),
        "{cancelled}"
    );
    assert_eq!(
        cancelled["stages"][1]["pipelines"][0]["run"]["state"], "cancelled",
        "the waiting run was cancelled: {cancelled}"
    );

    // A schedule starts the whole job.
    let (s, _) = save(
        "acme",
        "timed",
        json!({"stages": [["load-a"]], "schedule": {"cron": "0 3 * * *", "timezone": "Asia/Kolkata"}}),
    );
    assert_eq!(s, 200);
    db.execute(&format!("UPDATE {schema}.job_definitions SET next_fire_at = now() - interval '1 minute' WHERE name = 'timed'"), &[]).unwrap();
    let out = Command::new(CLI)
        .args(["scheduler", "--once"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("started job acme/timed"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let runs = call(&a, "GET", "/v1/jobs/timed/runs?workspace=acme", None).1;
    assert_eq!(runs[0]["reason"], "schedule", "{runs}");
    let job = call(&a, "GET", "/v1/jobs/timed?workspace=acme", None).1;
    assert!(
        job["schedule"]["next_fire_at"].as_str().unwrap() > "2000",
        "the next fire time moved on: {job}"
    );
    let (s, paused) = call(&a, "POST", "/v1/jobs/timed/pause?workspace=acme", None);
    assert_eq!(
        (s, paused["schedule"]["enabled"].as_bool()),
        (200, Some(false))
    );
    assert_eq!(
        call(&a, "DELETE", "/v1/jobs/timed?workspace=acme", None).0,
        409,
        "running jobs are not deleted"
    );

    let _ = server.kill();
    let _ = server.wait();
    db.batch_execute(&format!(
        "DROP SCHEMA {data} CASCADE; DROP SCHEMA {schema} CASCADE"
    ))
    .unwrap();
}
