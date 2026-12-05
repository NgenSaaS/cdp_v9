//! Operations (E10-1, E10-2, E10-3): one trace per run over OTLP, metrics
//! for Prometheus, and alert rules and dashboards that use only real
//! metrics and link to runbooks that exist.
use serde_json::Value;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The requests a collector received: path and JSON body.
type Received = Arc<Mutex<Vec<(String, Value)>>>;

/// A local HTTP endpoint that keeps each request's path and JSON body.
fn collector() -> (String, Received) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let kept = Arc::new(Mutex::new(Vec::new()));
    let sink = kept.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            let path = request_line
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .to_owned();
            let mut length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            sink.lock()
                .unwrap()
                .push((path, serde_json::from_slice(&body).unwrap_or(Value::Null)));
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
        }
    });
    (base, kept)
}

fn pipeline(dir: &Path, source: &str) -> PathBuf {
    std::fs::write(dir.join("orders.csv"), "id,amount\n1,10\n2,20\n").unwrap();
    let file = dir.join("orders.yaml");
    std::fs::write(
        &file,
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: orders }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - {{ type: filter, expression: \"id <> ''\" }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
            dir.join(source).display(),
            dir.join("orders.parquet").display()
        ),
    )
    .unwrap();
    file
}

fn attribute<'a>(span: &'a Value, key: &str) -> &'a Value {
    span["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["key"] == key)
        .map_or(&Value::Null, |a| &a["value"])
}

#[test]
#[allow(clippy::too_many_lines)] // a successful run's trace, then a failed one's
fn each_run_sends_one_trace_with_stage_spans() {
    let dir = std::env::temp_dir().join(format!("cdp-trace-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (base, requests) = collector();
    let run = |source: &str, lineage: bool| {
        let file = pipeline(&dir, source);
        let mut command = Command::new(CLI);
        command
            .args(["run", "--json"])
            .arg(&file)
            .env("CDP_STATE_DIR", dir.join("state"))
            .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
            .env("OTEL_EXPORTER_OTLP_ENDPOINT", &base)
            .env("OTEL_EXPORTER_OTLP_HEADERS", "x-tenant=pilot")
            .env("OTEL_SERVICE_NAME", "cdp-test")
            .env("CDP_LOG", "info")
            .env("CDP_LOG_FORMAT", "json");
        if lineage {
            command.env("CDP_OPENLINEAGE_URL", format!("{base}/api/v1/lineage"));
        }
        command.output().unwrap()
    };
    let output = run("orders.csv", true);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    // Logs: JSON lines with the run's correlation fields.
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let logs: Vec<Value> = String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert!(
        logs.iter().any(|l| l["message"] == "run succeeded"
            && l["run_id"] == report["run_id"]
            && l["pipeline"] == "orders"),
        "{logs:?}"
    );

    let sent = requests.lock().unwrap().clone();
    let traces: Vec<&Value> = sent
        .iter()
        .filter(|(path, _)| path == "/v1/traces")
        .map(|(_, body)| body)
        .collect();
    assert_eq!(traces.len(), 1, "one trace per run");
    let resource = &traces[0]["resourceSpans"][0];
    let service = resource["resource"]["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["key"] == "service.name")
        .unwrap();
    assert_eq!(service["value"]["stringValue"], "cdp-test");
    let spans = resource["scopeSpans"][0]["spans"].as_array().unwrap();
    let names: BTreeSet<&str> = spans.iter().map(|s| s["name"].as_str().unwrap()).collect();
    for stage in [
        "pipeline.run",
        "plan",
        "read_transform_write",
        "sink_commit",
        "checkpoint",
    ] {
        assert!(names.contains(stage), "{stage} in {names:?}");
    }
    let root = spans.iter().find(|s| s["name"] == "pipeline.run").unwrap();
    assert_eq!(
        attribute(root, "cdp.run_id")["stringValue"],
        report["run_id"]
    );
    assert_eq!(attribute(root, "cdp.rows_written")["intValue"], "2");
    assert_eq!(root["status"]["code"], 1);
    let trace_id = root["traceId"].as_str().unwrap();
    assert!(spans.iter().all(|s| s["traceId"] == trace_id));
    assert!(
        spans
            .iter()
            .filter(|s| s["name"] != "pipeline.run")
            .all(|s| s["parentSpanId"] == root["spanId"])
    );
    let start = |s: &Value| {
        s["startTimeUnixNano"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    let end = |s: &Value| {
        s["endTimeUnixNano"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    assert!(
        spans
            .iter()
            .all(|s| start(root) <= start(s) && end(s) <= end(root) && start(s) <= end(s))
    );
    let stage = spans
        .iter()
        .find(|s| s["name"] == "read_transform_write")
        .unwrap();
    assert!(
        attribute(stage, "cdp.operators")["stringValue"]
            .as_str()
            .unwrap()
            .contains("spec.transformations[0]")
    );
    // The trace id is the run's OpenLineage run id.
    let lineage = sent
        .iter()
        .find(|(path, _)| path == "/api/v1/lineage")
        .unwrap();
    assert_eq!(
        lineage.1["run"]["runId"].as_str().unwrap().replace('-', ""),
        trace_id
    );

    // A failed run's trace is an error, with the diagnostic as an event.
    requests.lock().unwrap().clear();
    let output = run("missing.csv", false);
    assert!(!output.status.success());
    let sent = requests.lock().unwrap().clone();
    let spans = sent[0].1["resourceSpans"][0]["scopeSpans"][0]["spans"]
        .as_array()
        .unwrap()
        .clone();
    let root = spans.iter().find(|s| s["name"] == "pipeline.run").unwrap();
    assert_eq!(root["status"]["code"], 2);
    assert!(
        root["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["name"] == "diagnostic")
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Metric names an expression uses.
fn metric_names(expression: &str) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let mut word = String::new();
    for c in expression.chars().chain(std::iter::once(' ')) {
        if c.is_ascii_alphanumeric() || c == '_' {
            word.push(c);
        } else {
            if word.starts_with("cdp_") {
                let base = ["_bucket", "_sum", "_count"]
                    .iter()
                    .find_map(|s| word.strip_suffix(s))
                    .unwrap_or(&word)
                    .to_owned();
                names.insert(base);
            }
            word.clear();
        }
    }
    names
}

/// GitHub's heading anchors.
fn anchors(markdown: &str) -> BTreeSet<String> {
    markdown
        .lines()
        .filter_map(|l| l.strip_prefix('#'))
        .map(|h| {
            h.trim_start_matches('#')
                .trim()
                .to_lowercase()
                .chars()
                .filter_map(|c| match c {
                    ' ' => Some('-'),
                    c if c.is_alphanumeric() || c == '-' || c == '_' => Some(c),
                    _ => None,
                })
                .collect()
        })
        .collect()
}

#[test]
fn alerts_use_real_metrics_and_link_to_runbooks_that_exist() {
    let exported: BTreeSet<String> = pipeline_cli::metrics::NAMES
        .iter()
        .map(|n| (*n).to_owned())
        .collect();
    let rules: Value = serde_yaml_ng::from_str(
        &std::fs::read_to_string(repo().join("deploy/monitoring/alerts.yaml")).unwrap(),
    )
    .unwrap();
    let on_call = std::fs::read_to_string(repo().join("docs/runbooks/ON_CALL.md")).unwrap();
    let mut alerts = 0;
    for rule in rules["groups"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|g| g["rules"].as_array().unwrap())
    {
        let name = rule["alert"].as_str().unwrap();
        alerts += 1;
        let expression = rule["expr"].as_str().unwrap();
        let unknown: Vec<_> = metric_names(expression)
            .difference(&exported)
            .cloned()
            .collect();
        assert!(unknown.is_empty(), "{name} uses {unknown:?}");
        assert!(["critical", "warning"].contains(&rule["labels"]["severity"].as_str().unwrap()));
        let url = rule["annotations"]["runbook_url"].as_str().unwrap();
        let path = url
            .strip_prefix("https://github.com/NgenSaaS/cdp_v9/blob/main/")
            .unwrap_or_else(|| panic!("{name}: {url}"));
        let (file, anchor) = path.split_once('#').unwrap();
        let text =
            std::fs::read_to_string(repo().join(file)).unwrap_or_else(|_| panic!("{name}: {file}"));
        assert!(
            anchors(&text).contains(anchor),
            "{name}: #{anchor} in {file}"
        );
        assert!(
            on_call.contains(&format!("`{name}`")),
            "{name} is in the on-call guide"
        );
    }
    assert!(alerts >= 9);

    let dashboard: Value = serde_json::from_str(
        &std::fs::read_to_string(repo().join("deploy/monitoring/grafana/cdp-pipelines.json"))
            .unwrap(),
    )
    .unwrap();
    let mut used = BTreeSet::new();
    for panel in dashboard["panels"].as_array().unwrap() {
        for target in panel["targets"].as_array().unwrap() {
            used.extend(metric_names(target["expr"].as_str().unwrap()));
        }
    }
    let unknown: Vec<_> = used.difference(&exported).collect();
    assert!(unknown.is_empty(), "the dashboard uses {unknown:?}");
    assert!(used.len() >= 10, "{used:?}");

    // Links between runbooks resolve too.
    for entry in std::fs::read_dir(repo().join("docs/runbooks")).unwrap() {
        let path = entry.unwrap().path();
        let text = std::fs::read_to_string(&path).unwrap();
        for link in text
            .split("](")
            .skip(1)
            .filter_map(|rest| rest.split(')').next())
        {
            if link.starts_with("http") {
                continue;
            }
            let (file, anchor) = link.split_once('#').unwrap_or((link, ""));
            let target = if file.is_empty() {
                path.clone()
            } else {
                path.parent().unwrap().join(file)
            };
            let body = std::fs::read_to_string(&target)
                .unwrap_or_else(|_| panic!("{} links to {link}", path.display()));
            assert!(
                anchor.is_empty() || anchors(&body).contains(anchor),
                "{} links to {link}",
                path.display()
            );
        }
    }
}

#[cfg(feature = "it")]
mod metrics_endpoint {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use pipeline_cli::api::{ApiOptions, router};
    use pipeline_cli::control_plane::{ControlDb, WorkerOptions, run_worker};
    use tower::ServiceExt;

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::too_many_lines)] // set up a run, then read every family
    async fn metrics_come_from_the_control_database() {
        let Ok(url) = std::env::var("CDP_IT_PG_URL") else {
            assert_ne!(std::env::var("CDP_IT_REQUIRE_ALL").as_deref(), Ok("1"));
            return;
        };
        let schema = format!("cdp_it_metrics_{}", std::process::id());
        let dir = std::env::temp_dir().join(format!("cdp-metrics-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = ControlDb {
            url: url.clone(),
            schema: schema.clone(),
        };
        let file = pipeline(&dir, "orders.csv");
        let env = [
            ("CDP_CONTROL_URL", url.as_str()),
            ("CDP_CONTROL_SCHEMA", schema.as_str()),
        ];
        for args in [
            vec!["register", file.to_str().unwrap()],
            vec!["trigger", "orders"],
        ] {
            assert!(
                Command::new(CLI)
                    .args(&args)
                    .envs(env)
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let mut options = WorkerOptions::new("metrics-it");
        options.once = true;
        options.run.state = pipeline_cli::StateLocation::Directory(dir.join("state"));
        options.run.evidence_dir = dir.join("evidence");
        let worker_db = db.clone();
        std::thread::spawn(move || run_worker(&worker_db, &options).unwrap())
            .join()
            .unwrap();
        assert!(
            Command::new(CLI)
                .args(["trigger", "orders"])
                .envs(env)
                .status()
                .unwrap()
                .success()
        );

        let app = router(&ApiOptions {
            db,
            token: Some("admin-token".into()),
            metrics_token: Some("scrape".into()),
            oidc: None,
        });
        let get = |path: &str, token: &str| {
            let request = Request::builder()
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap();
            let app = app.clone();
            async move {
                let response = app.oneshot(request).await.unwrap();
                let status = response.status();
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (status, String::from_utf8(body.to_vec()).unwrap())
            }
        };
        let (status, text) = get("/metrics", "scrape").await;
        assert_eq!(status, StatusCode::OK);
        for line in [
            "cdp_up 1",
            "cdp_runs_total{pipeline=\"orders\",outcome=\"succeeded\"} 1",
            "cdp_runs_total{pipeline=\"orders\",outcome=\"failed\"} 0",
            "cdp_rows_read_total{pipeline=\"orders\"} 2",
            "cdp_rows_written_total{pipeline=\"orders\"} 2",
            "cdp_run_duration_seconds_count{pipeline=\"orders\"} 1",
            "cdp_run_duration_seconds_bucket{pipeline=\"orders\",le=\"+Inf\"} 1",
            "cdp_jobs{state=\"queued\"} 1",
        ] {
            assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
        }
        let bytes = text
            .lines()
            .find_map(|l| l.strip_prefix("cdp_bytes_written_total{pipeline=\"orders\"} "))
            .unwrap();
        assert!(bytes.parse::<u64>().unwrap() > 0);
        assert!(
            text.lines()
                .any(|l| l.starts_with("cdp_freshness_lag_seconds{pipeline=\"orders\"} "))
        );
        assert!(
            text.lines()
                .any(|l| l.starts_with("cdp_queue_lag_seconds "))
        );
        // The scrape token reads metrics and nothing else; no token reads nothing.
        assert_eq!(
            get("/v1/pipelines", "scrape").await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(get("/metrics", "").await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(get("/metrics", "admin-token").await.0, StatusCode::OK);

        drop(app);
        let (url, schema) = (url.clone(), schema.clone());
        std::thread::spawn(move || {
            let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
            client
                .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
                .unwrap();
        })
        .join()
        .unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
