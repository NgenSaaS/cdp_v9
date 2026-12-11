//! REST API (E9-2): the API and the CLI give identical answers, and the
//! runs it queues keep their evidence (E9-1).
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use pipeline_cli::api::{ApiOptions, router};
use pipeline_cli::control_plane::ControlDb;
use serde_json::Value;
use std::path::Path;
use std::process::Command;
use tower::ServiceExt;

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn app(url: &str, schema: &str, token: Option<&str>) -> Router {
    router(&ApiOptions {
        db: ControlDb {
            url: url.to_owned(),
            schema: schema.to_owned(),
        },
        token: token.map(str::to_owned),
        metrics_token: None,
        oidc: None,
    })
}

/// Calls the API; returns the status and the body (JSON when it parses).
async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<&str>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let request = request
        .body(body.map_or_else(Body::empty, |b| Body::from(b.to_owned())))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

/// Runs the CLI; returns its exit code and stdout as JSON.
fn cli(args: &[&str], env: &[(&str, &str)]) -> (i32, Value) {
    let output = Command::new(CLI)
        .args(args)
        .envs(env.iter().copied())
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let value = serde_json::from_str(&stdout).unwrap_or_else(|e| {
        panic!(
            "{args:?}: {e}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    (output.status.code().unwrap(), value)
}

fn csv_pipeline(dir: &Path, name: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - {{ type: filter, expression: \"amount > 10\" }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
        dir.join("orders.csv").display(),
        dir.join(format!("{name}.parquet")).display()
    )
}

fn scratch(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-api-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("orders.csv"), "id,amount\n1,10\n2,20\n3,30\n").unwrap();
    dir
}

#[tokio::test]
async fn validate_and_plan_match_the_cli() {
    let dir = scratch("plan");
    // Neither call touches the control database.
    let app = app("postgres://nobody@127.0.0.1:1/none", "cdp_control", None);
    let good = csv_pipeline(&dir, "orders");
    let file = dir.join("orders.yaml");
    std::fs::write(&file, &good).unwrap();
    let path = file.to_str().unwrap();

    let (status, body) = call(&app, "POST", "/v1/validate", Some(&good), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "valid");
    assert_eq!((0, body), cli(&["validate", "--json", path], &[]));

    let (status, body) = call(&app, "POST", "/v1/plan", Some(&good), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((0, body), cli(&["explain", "--json", path], &[]));

    let unplannable = good.replace("amount > 10", "amount >");
    let (status, body) = call(&app, "POST", "/v1/plan", Some(&unplannable), None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    std::fs::write(&file, &unplannable).unwrap();
    assert_eq!(
        (pipeline_cli::exit::INVALID, body),
        cli(&["explain", "--json", path], &[])
    );

    let bad = good.replace("lifecycle: one_time", "lifecycle: sometimes");
    std::fs::write(&file, &bad).unwrap();
    let (status, body) = call(&app, "POST", "/v1/validate", Some(&bad), None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["status"], "failed");
    let (code, cli_body) = cli(&["validate", "--json", path], &[]);
    assert_eq!(body, cli_body);
    assert_eq!(body["exit_code"], code);
    assert_eq!(code, pipeline_cli::exit::INVALID);

    let (status, body) = call(&app, "GET", "/v1/nowhere", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-API-404");
    let (status, body) = call(&app, "GET", "/v1/openapi.json", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["openapi"], "3.1.0");
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_token_guards_every_v1_route() {
    let app = app(
        "postgres://nobody@127.0.0.1:1/none",
        "cdp_control",
        Some("s3cret"),
    );
    let (status, body) = call(&app, "GET", "/healthz", None, None).await;
    assert_eq!((status, &body["status"]), (StatusCode::OK, &"ok".into()));
    for pipeline_cli::api::Route { method, path, .. } in pipeline_cli::api::ROUTES {
        if !path.starts_with("/v1") {
            continue;
        }
        let uri = path
            .replace("{name}", "p")
            .replace("{version}", "1")
            .replace("{id}", "1")
            .replace("{artifact}", "evidence.json");
        let method = method.to_uppercase();
        for token in [None, Some("wrong")] {
            let (status, body) = call(&app, &method, &uri, Some(""), token).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri} {token:?}");
            assert_eq!(body["diagnostics"][0]["code"], "PLAT-API-401");
        }
    }
    let (status, _) = call(&app, "GET", "/v1/openapi.json", None, Some("s3cret")).await;
    assert_eq!(status, StatusCode::OK);
}

#[test]
fn serve_refuses_a_public_address_without_a_token() {
    let output = Command::new(CLI)
        .args([
            "serve",
            "--listen",
            "0.0.0.0:0",
            "--database",
            "postgres://x@127.0.0.1:1/x",
        ])
        .env_remove("CDP_API_TOKEN")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(pipeline_cli::exit::INVALID));
    assert!(String::from_utf8_lossy(&output.stderr).contains("PLAT-API-001"));
}

#[cfg(feature = "it")]
mod database {
    use super::*;

    fn database() -> Option<String> {
        let url = std::env::var("CDP_IT_PG_URL")
            .ok()
            .filter(|u| !u.is_empty());
        if url.is_none() {
            assert!(
                std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
                "CDP_IT_PG_URL is required"
            );
        }
        url
    }

    fn drop_schema(url: &str, schema: &str) {
        let (url, sql) = (
            url.to_owned(),
            format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
        );
        std::thread::spawn(move || {
            let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
            client.batch_execute(&sql).unwrap();
        })
        .join()
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::too_many_lines)] // one end-to-end story, step by step
    async fn register_run_and_read_evidence_as_the_cli_does() {
        let Some(url) = database() else {
            return;
        };
        let schema = format!("cdp_it_api_{}", std::process::id());
        let dir = scratch("runs");
        let app = app(&url, &schema, None);
        let env = [
            ("CDP_CONTROL_URL", url.as_str()),
            ("CDP_CONTROL_SCHEMA", schema.as_str()),
        ];
        let yaml = csv_pipeline(&dir, "orders");
        let file = dir.join("orders.yaml");
        std::fs::write(&file, &yaml).unwrap();
        let path = file.to_str().unwrap();

        // Register through the API; the CLI sees the same, unchanged version.
        let (status, body) = call(&app, "POST", "/v1/pipelines", Some(&yaml), None).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        assert_eq!(
            (body["version"].clone(), body["changed"].clone()),
            (1.into(), true.into())
        );
        let (status, again) = call(&app, "POST", "/v1/pipelines", Some(&yaml), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!((0, again), cli(&["register", "--json", path], &env));

        let (status, list) = call(&app, "GET", "/v1/pipelines", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list[0]["name"], "orders");
        let (_, one) = call(&app, "GET", "/v1/pipelines/orders", None, None).await;
        assert_eq!(one["versions"][0]["version"], 1);
        let (_, version) = call(&app, "GET", "/v1/pipelines/orders/versions/1", None, None).await;
        assert_eq!(version["yaml"], yaml.as_str());
        let (status, missing) = call(&app, "GET", "/v1/pipelines/nobody", None, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
        let (status, _) = call(&app, "POST", "/v1/pipelines/orders/pause", None, None).await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "no schedule to pause"
        );

        // Parameter values are checked before anything is queued (E2-6).
        for (body, code) in [
            (
                r#"{"parameters": {"from": "2026-11-01"}}"#,
                "PLAT-PARAM-001",
            ),
            (r#"{"params": {}}"#, "PLAT-PARAM-003"),
        ] {
            let (status, refused) =
                call(&app, "POST", "/v1/pipelines/orders/runs", Some(body), None).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");
            assert_eq!(refused["diagnostics"][0]["code"], code, "{refused}");
        }

        // A backfill range is checked against the pipeline before it is queued.
        for (body, code) in [
            (
                r#"{"backfill": {"from": "2026-11-01"}}"#,
                "PLAT-BKF-001", // orders reads a CSV file: nothing to range over
            ),
            (r#"{"backfill": {"from": " "}}"#, "PLAT-BKF-003"),
            (r#"{"backfill": {"to": "2026-12-01"}}"#, "PLAT-PARAM-003"),
        ] {
            let (status, refused) =
                call(&app, "POST", "/v1/pipelines/orders/runs", Some(body), None).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");
            assert_eq!(refused["diagnostics"][0]["code"], code, "{refused}");
        }
        let incremental = format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: ledger }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: 'postgres://u@localhost/db', table: ledger, incremental: {{ column: updated_at }} }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}/ledger.parquet' }} }}\n",
            dir.display()
        );
        let (status, body) = call(&app, "POST", "/v1/pipelines", Some(&incremental), None).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let (status, queued) = call(
            &app,
            "POST",
            "/v1/pipelines/ledger/runs",
            Some(r#"{"backfill": {"from": "2026-11-01", "to": "2026-12-01"}}"#),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        assert_eq!(
            queued["backfill"],
            serde_json::json!({"from": "2026-11-01", "to": "2026-12-01"})
        );
        assert!(
            queued.get("parameters").is_none(),
            "the range is not shown as a parameter: {queued}"
        );

        // Queue a run, and list runs as the CLI does.
        let (status, queued) = call(&app, "POST", "/v1/pipelines/orders/runs", None, None).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        assert_eq!(queued["state"], "queued");
        let id = queued["id"].as_i64().unwrap();
        let (_, runs) = call(&app, "GET", "/v1/runs?pipeline=orders", None, None).await;
        assert_eq!(
            (0, runs),
            cli(&["jobs", "--json", "--pipeline", "orders"], &env)
        );

        // A worker runs it; the run keeps its evidence.
        let mut options = pipeline_cli::control_plane::WorkerOptions::new("api-it");
        options.once = true;
        options.run = pipeline_cli::RunOptions {
            state: pipeline_cli::StateLocation::Directory(dir.join("state")),
            evidence_dir: dir.join("evidence"),
            ..pipeline_cli::RunOptions::default()
        };
        let db = ControlDb {
            url: url.clone(),
            schema: schema.clone(),
        };
        // The synchronous clients run on plain threads, outside the runtime.
        let done =
            std::thread::spawn(move || pipeline_cli::control_plane::run_worker(&db, &options))
                .join()
                .unwrap()
                .unwrap();
        assert_eq!(done.succeeded, 1);
        // The worker kept the run's log with the job, readable in pages.
        let (status, log) = call(&app, "GET", &format!("/v1/runs/{id}/logs"), None, None).await;
        assert_eq!(status, StatusCode::OK, "{log}");
        let text: Vec<String> = log["lines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l["message"].as_str().unwrap().to_owned())
            .collect();
        assert!(
            text.iter().any(|l| l.contains("claimed by api-it")),
            "{text:?}"
        );
        assert!(text.iter().any(|l| l.contains("run succeeded")), "{text:?}");
        assert_eq!(log["done"], true, "all lines returned: {log}");
        let first = log["lines"][0]["id"].as_i64().unwrap();
        let (_, rest) = call(
            &app,
            "GET",
            &format!("/v1/runs/{id}/logs?after={first}"),
            None,
            None,
        )
        .await;
        assert_eq!(rest["lines"].as_array().unwrap().len(), text.len() - 1);
        let (status, _) = call(&app, "GET", "/v1/runs/999999/logs", None, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, run) = call(&app, "GET", &format!("/v1/runs/{id}"), None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(run["state"], "succeeded", "{run}");
        let names: Vec<&str> = run["artifacts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["evidence.html", "evidence.json", "plan.json"]);

        // The same document run in-process by the CLI reads and writes the same rows.
        let (code, direct) = cli(&["run", "--json", path], &[]);
        assert_eq!(code, 0, "{direct}");
        assert_eq!(run["rows_read"], direct["rows_read"]);
        assert_eq!(run["rows_written"], direct["rows_written"]);
        assert_eq!(run["rows_written"], 2);

        let (status, evidence) = call(
            &app,
            "GET",
            &format!("/v1/runs/{id}/artifacts/evidence.json"),
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(evidence["run_id"], run["run_id"]);
        let (status, _) = call(
            &app,
            "GET",
            &format!("/v1/runs/{id}/artifacts/nothing"),
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Cancel: a queued run once, then a conflict; an unknown run is 404.
        let (_, queued) = call(&app, "POST", "/v1/pipelines/orders/runs", None, None).await;
        let second = queued["id"].as_i64().unwrap();
        let (status, cancelled) = call(
            &app,
            "POST",
            &format!("/v1/runs/{second}/cancel"),
            None,
            None,
        )
        .await;
        assert_eq!(
            (status, &cancelled["state"]),
            (StatusCode::OK, &"cancelled".into())
        );
        let (status, conflict) = call(
            &app,
            "POST",
            &format!("/v1/runs/{second}/cancel"),
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        let (code, cli_conflict) = cli(&["cancel", "--json", &second.to_string()], &env);
        assert_eq!(conflict, cli_conflict);
        assert_eq!(conflict["exit_code"], code);
        let (status, _) = call(&app, "POST", "/v1/runs/999999/cancel", None, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = call(&app, "GET", "/v1/runs/999999", None, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, ready) = call(&app, "GET", "/readyz", None, None).await;
        assert_eq!(status, StatusCode::OK, "{ready}");
        drop(app);
        drop_schema(&url, &schema);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn serve_answers_over_http() {
        use std::io::{BufRead, BufReader, Read, Write};
        let Some(url) = database() else {
            return;
        };
        let schema = format!("cdp_it_serve_{}", std::process::id());
        let mut child = Command::new(CLI)
            .args(["serve", "--listen", "127.0.0.1:0"])
            .env("CDP_CONTROL_URL", &url)
            .env("CDP_CONTROL_SCHEMA", &schema)
            .env("CDP_API_TOKEN", "t0ken")
            .stderr(std::process::Stdio::piped())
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
        let get = |path: &str, token: &str| {
            let mut stream = std::net::TcpStream::connect(&address).unwrap();
            write!(
                stream,
                "GET {path} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            response
        };
        assert!(get("/readyz", "").starts_with("HTTP/1.1 200"));
        assert!(get("/v1/pipelines", "nope").starts_with("HTTP/1.1 401"));
        let listed = get("/v1/pipelines", "t0ken");
        assert!(listed.starts_with("HTTP/1.1 200"), "{listed}");
        assert!(listed.ends_with("[]"), "{listed}");
        child.kill().unwrap();
        let _ = child.wait();
        drop_schema(&url, &schema);
    }

    fn sql(url: &str, statements: &str) {
        let (url, statements) = (url.to_owned(), statements.to_owned());
        std::thread::spawn(move || {
            let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
            client.batch_execute(&statements).unwrap();
        })
        .join()
        .unwrap();
    }

    fn column_text(url: &str, query: &str) -> Vec<String> {
        let (url, query) = (url.to_owned(), query.to_owned());
        std::thread::spawn(move || {
            let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
            client
                .query(&query, &[])
                .unwrap()
                .iter()
                .map(|r| r.get::<_, String>(0))
                .collect()
        })
        .join()
        .unwrap()
    }

    fn work_once(url: &str, schema: &str, dir: &std::path::Path, id: &str) {
        let mut options = pipeline_cli::control_plane::WorkerOptions::new(id);
        options.once = true;
        options.run = pipeline_cli::RunOptions {
            state: pipeline_cli::StateLocation::Directory(dir.join("state")),
            evidence_dir: dir.join("evidence"),
            ..pipeline_cli::RunOptions::default()
        };
        let db = ControlDb {
            url: url.to_owned(),
            schema: schema.to_owned(),
        };
        let done =
            std::thread::spawn(move || pipeline_cli::control_plane::run_worker(&db, &options))
                .join()
                .unwrap()
                .unwrap();
        assert_eq!(done.succeeded, 1);
    }

    /// A backfill queued through the API is run by a worker over its range,
    /// repairs rows already loaded, and leaves the live cursor alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_backfill_runs_through_the_queue_and_leaves_the_live_cursor() {
        let Some(url) = database() else {
            return;
        };
        let schema = format!("cdp_it_bkf_{}", std::process::id());
        let data = format!("cdp_it_bkf_data_{}", std::process::id());
        let dir = scratch("backfill-queue");
        sql(
            &url,
            &format!(
                "CREATE SCHEMA {data};
                 CREATE TABLE {data}.src (id int PRIMARY KEY, v text);
                 CREATE TABLE {data}.dst (id int PRIMARY KEY, v text);
                 INSERT INTO {data}.src SELECT g, 'old' FROM generate_series(1, 6) g;"
            ),
        );
        let yaml = format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: ledger-bkf }}
spec:
  lifecycle: one_time
  source:
    connector: postgresql
    config: {{ url: secret://env/CDP_IT_PG_URL, table: {data}.src, incremental: {{ column: id }} }}
  sink:
    connector: postgresql
    config: {{ url: secret://env/CDP_IT_PG_URL, table: {data}.dst, keys: [id], mode: upsert }}
"
        );
        let app = app(&url, &schema, None);
        let (status, body) = call(&app, "POST", "/v1/pipelines", Some(&yaml), None).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");

        // The live run loads all six rows and moves the cursor to 6.
        let (status, queued) =
            call(&app, "POST", "/v1/pipelines/ledger-bkf/runs", None, None).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        work_once(&url, &schema, &dir, "bkf-live");
        let loaded = || column_text(&url, &format!("SELECT v FROM {data}.dst ORDER BY id"));
        assert_eq!(loaded(), ["old"; 6]);

        // Rows 3 and 4 change at the source after they were loaded.
        sql(
            &url,
            &format!("UPDATE {data}.src SET v = 'fixed' WHERE id IN (3, 4, 6);"),
        );
        let (status, queued) = call(
            &app,
            "POST",
            "/v1/pipelines/ledger-bkf/runs",
            Some(r#"{"backfill": {"from": "3", "to": "5"}}"#),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{queued}");
        let id = queued["id"].as_i64().unwrap();
        work_once(&url, &schema, &dir, "bkf-range");
        // [3, 5) repaired; 6 is outside the range and still old.
        assert_eq!(
            loaded(),
            ["old", "old", "fixed", "fixed", "old", "old"],
            "only the range is reloaded"
        );
        let (_, run) = call(&app, "GET", &format!("/v1/runs/{id}"), None, None).await;
        assert_eq!(run["state"], "succeeded", "{run}");
        assert_eq!(run["backfill"], serde_json::json!({"from": "3", "to": "5"}));
        assert_eq!(run["rows_read"], 2, "{run}");
        let (_, log) = call(&app, "GET", &format!("/v1/runs/{id}/logs"), None, None).await;
        assert!(
            log["lines"].as_array().unwrap().iter().any(|l| l["message"]
                .as_str()
                .unwrap()
                .contains("backfill from 3 to 5")),
            "{log}"
        );

        // The live cursor stayed at 6: the next live run sees only newer rows.
        sql(&url, &format!("INSERT INTO {data}.src VALUES (7, 'new');"));
        let (_, queued) = call(&app, "POST", "/v1/pipelines/ledger-bkf/runs", None, None).await;
        work_once(&url, &schema, &dir, "bkf-after");
        let (_, run) = call(
            &app,
            "GET",
            &format!("/v1/runs/{}", queued["id"].as_i64().unwrap()),
            None,
            None,
        )
        .await;
        assert_eq!(
            run["rows_read"], 1,
            "the live cursor was not moved back: {run}"
        );
        // Row 6 was never part of a live run after its change, by design: the
        // incremental source does not revisit it. That is what a backfill is for.
        assert_eq!(loaded().last().map(String::as_str), Some("new"));

        drop_schema(&url, &schema);
        drop_schema(&url, &data);
    }
}

#[tokio::test]
async fn the_console_is_served_without_a_token_and_never_builds_html_from_data() {
    // Even with a token configured, the page that asks for it must load.
    let app = app(
        "postgres://nobody@127.0.0.1:1/none",
        "cdp_control",
        Some("s3cret"),
    );
    for (path, media_type) in [
        ("/console", "text/html"),
        ("/console/app.js", "text/javascript"),
        ("/console/app.css", "text/css"),
    ] {
        let request = Request::builder().uri(path).body(Body::empty()).unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        let headers = response.headers();
        assert!(
            headers["content-type"]
                .to_str()
                .unwrap()
                .starts_with(media_type),
            "{path}"
        );
        let csp = headers["content-security-policy"].to_str().unwrap();
        assert!(csp.contains("script-src 'self'"), "{csp}");
        assert!(!csp.contains("script-src 'self' 'unsafe"), "{csp}");
        assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
        assert_eq!(headers["x-content-type-options"], "nosniff");
    }
    // The data it shows is never parsed as markup: no innerHTML, no inline
    // script, no eval.
    let js = include_str!("../src/console/app.js");
    for forbidden in [
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
        "new Function",
    ] {
        assert!(!js.contains(forbidden), "the console uses {forbidden}");
    }
    assert!(!include_str!("../src/console/index.html").contains("<script>"));
    // The API itself still needs the token.
    let (status, _) = call(&app, "GET", "/v1/runs", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}
