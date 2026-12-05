//! Lineage (E7-4) and the catalog (E7-5): `OpenLineage` events from runs, and
//! the catalog the control database builds from worker runs.
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

/// A local `OpenLineage` endpoint that keeps every event posted to it.
fn collector() -> (String, Arc<Mutex<Vec<Value>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/api/v1/lineage", listener.local_addr().unwrap());
    let events = Arc::new(Mutex::new(Vec::new()));
    let kept = events.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            kept.lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            let _ = stream.write_all(
                b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    (url, events)
}

fn scratch(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-lineage-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("orders.csv"),
        "id,email,amount,qty,region\n1,a@x,10,2,N\n2,b@x,20,1,S\n3,c@x,5,4,N\n",
    )
    .unwrap();
    dir
}

/// csv → parquet with casts, a filter, a mapping and an expression.
fn orders_pipeline(dir: &Path, name: &str, source: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - {{ type: cast, field: amount, to: integer }}\n    - {{ type: cast, field: qty, to: integer }}\n    - {{ type: filter, expression: \"amount > 1\" }}\n    - {{ type: project, mapping: {{ id: id, contact: email, region: region, total: {{ expression: \"amount * qty\" }} }} }}\n  sink:\n    connector: parquet\n    config: {{ path: '{}' }}\n    catalog: {{ owner: sales-data, description: Orders with totals, tags: [gold], classification: {{ contact: [pii] }} }}\n",
        dir.join(source).display(),
        dir.join(format!("{name}.parquet")).display()
    )
}

fn run(yaml_path: &Path, env: &[(&str, &str)]) -> (i32, Value) {
    let output = Command::new(CLI)
        .args(["run", "--json"])
        .arg(yaml_path)
        .env("CDP_STATE_DIR", yaml_path.parent().unwrap().join("state"))
        .env(
            "CDP_EVIDENCE_DIR",
            yaml_path.parent().unwrap().join("evidence"),
        )
        .envs(env.iter().copied())
        .output()
        .unwrap();
    (
        output.status.code().unwrap(),
        serde_json::from_slice(&output.stdout).unwrap_or(Value::Null),
    )
}

#[test]
fn runs_send_openlineage_events_with_schema_and_column_lineage() {
    let dir = scratch("events");
    let (url, events) = collector();
    let env = [
        ("CDP_OPENLINEAGE_URL", url.as_str()),
        ("CDP_OPENLINEAGE_NAMESPACE", "pilot"),
    ];
    let file = dir.join("orders.yaml");
    std::fs::write(&file, orders_pipeline(&dir, "orders", "orders.csv")).unwrap();
    let (code, report) = run(&file, &env);
    assert_eq!(code, 0, "{report}");

    let sent = events.lock().unwrap().clone();
    assert_eq!(
        sent.iter()
            .map(|e| e["eventType"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["START", "COMPLETE"]
    );
    let complete = &sent[1];
    assert_eq!(complete["run"]["runId"], sent[0]["run"]["runId"]);
    assert_eq!(complete["job"]["namespace"], "pilot");
    assert_eq!(complete["job"]["name"], "orders");
    assert_eq!(complete["inputs"][0]["namespace"], "file");
    assert_eq!(
        complete["inputs"][0]["name"],
        dir.join("orders.csv").display().to_string()
    );
    let output = &complete["outputs"][0];
    assert_eq!(output["outputFacets"]["outputStatistics"]["rowCount"], 3);
    let fields: Vec<&str> = output["facets"]["schema"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    // A mapping writes its columns in name order.
    assert_eq!(fields, ["contact", "id", "region", "total"]);
    let columns = &output["facets"]["columnLineage"]["fields"];
    let inputs = |column: &str| -> Vec<(String, String)> {
        columns[column]["inputFields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                (
                    f["field"].as_str().unwrap().to_owned(),
                    f["transformations"][0]["subtype"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                )
            })
            .collect()
    };
    assert_eq!(
        inputs("contact"),
        [("email".to_owned(), "IDENTITY".to_owned())]
    );
    assert_eq!(
        inputs("total"),
        [
            ("amount".to_owned(), "TRANSFORMATION".to_owned()),
            ("qty".to_owned(), "TRANSFORMATION".to_owned())
        ]
    );
    // The evidence keeps the same lineage.
    let evidence: Value = serde_json::from_slice(
        &std::fs::read(Path::new(report["evidence"].as_str().unwrap()).join("evidence.json"))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(evidence["lineage"]["outputs"][0]["owner"], "sales-data");
    assert_eq!(
        evidence["lineage"]["outputs"][0]["classification"],
        json!({ "contact": ["pii"] })
    );

    // A failed run ends with FAIL and its error.
    events.lock().unwrap().clear();
    std::fs::write(&file, orders_pipeline(&dir, "orders", "missing.csv")).unwrap();
    let (code, _) = run(&file, &env);
    assert_ne!(code, 0);
    let sent = events.lock().unwrap().clone();
    assert_eq!(sent.last().unwrap()["eventType"], "FAIL");
    assert!(
        sent.last().unwrap()["run"]["facets"]["errorMessage"]["message"]
            .as_str()
            .unwrap()
            .starts_with("PLAT-"),
        "{sent:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_unreachable_lineage_backend_does_not_fail_the_run() {
    let dir = scratch("down");
    let file = dir.join("orders.yaml");
    std::fs::write(&file, orders_pipeline(&dir, "orders", "orders.csv")).unwrap();
    let (code, report) = run(
        &file,
        &[("CDP_OPENLINEAGE_URL", "http://127.0.0.1:9/api/v1/lineage")],
    );
    assert_eq!(code, 0, "{report}");
    let evidence: Value = serde_json::from_slice(
        &std::fs::read(Path::new(report["evidence"].as_str().unwrap()).join("evidence.json"))
            .unwrap(),
    )
    .unwrap();
    let codes: Vec<&str> = evidence["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["code"].as_str().unwrap())
        .collect();
    assert_eq!(
        codes,
        ["PLAT-LINEAGE-001", "PLAT-LINEAGE-001"],
        "START and COMPLETE"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(feature = "it")]
mod catalog {
    use super::*;
    use pipeline_cli::control_plane::{ControlDb, WorkerOptions, run_worker};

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

    fn cli(args: &[&str], env: &[(&str, &str)]) -> Value {
        let output = Command::new(CLI)
            .args(args)
            .envs(env.iter().copied())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    #[test]
    #[allow(clippy::too_many_lines)] // one chain, then every question asked of it
    fn the_catalog_answers_what_where_who_and_from_what() {
        let Some(url) = database() else {
            return;
        };
        let schema = format!("cdp_it_catalog_{}", std::process::id());
        let dir = scratch("catalog");
        let env = [
            ("CDP_CONTROL_URL", url.as_str()),
            ("CDP_CONTROL_SCHEMA", schema.as_str()),
        ];
        // orders.csv → orders.parquet → by_region.parquet
        let first = dir.join("orders.yaml");
        std::fs::write(&first, orders_pipeline(&dir, "orders", "orders.csv")).unwrap();
        let second = dir.join("by_region.yaml");
        std::fs::write(
            &second,
            format!(
                "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: by-region }}\nspec:\n  profile: standard\n  lifecycle: one_time\n  source: {{ connector: parquet, config: {{ path: '{}' }} }}\n  transformations:\n    - {{ type: aggregate, group_by: [region], measures: [{{ name: revenue, function: sum, field: total }}] }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }}, catalog: {{ owner: finance }} }}\n",
                dir.join("orders.parquet").display(),
                dir.join("by_region.parquet").display()
            ),
        )
        .unwrap();
        for (file, pipeline) in [(&first, "orders"), (&second, "by-region")] {
            cli(&["register", "--json", file.to_str().unwrap()], &env);
            cli(&["trigger", "--json", pipeline], &env);
            let mut options = WorkerOptions::new("catalog-it");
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
            let done = run_worker(&db, &options).unwrap();
            assert_eq!(done.succeeded, 1, "{pipeline}");
        }

        let all = cli(&["catalog", "--json"], &env);
        let named = |name: &str| -> Value {
            all.as_array()
                .unwrap()
                .iter()
                .find(|d| d["name"].as_str().unwrap().ends_with(name))
                .unwrap_or_else(|| panic!("{name} in {all}"))
                .clone()
        };
        assert_eq!(all.as_array().unwrap().len(), 3, "{all}");
        let csv = named("orders.csv");
        let orders = named("orders.parquet");
        let by_region = named("by_region.parquet");
        assert_eq!(orders["owner"], "sales-data");
        assert_eq!(orders["tags"], json!(["gold"]));
        assert_eq!(by_region["owner"], "finance");
        assert_eq!(csv["connector"], "csv");

        // Filters.
        let pii = cli(&["catalog", "--json", "--classification", "pii"], &env);
        assert_eq!(pii.as_array().unwrap().len(), 1);
        assert_eq!(pii[0]["id"], orders["id"]);
        let finance = cli(&["catalog", "--json", "--owner", "finance"], &env);
        assert_eq!(finance[0]["id"], by_region["id"]);
        let search = cli(&["catalog", "--json", "--search", "WITH TOTALS"], &env);
        assert_eq!(search[0]["id"], orders["id"], "description, any case");

        // One dataset: neighbours, runs, schema and column lineage.
        let id = orders["id"].to_string();
        let detail = cli(&["catalog", "--json", "--dataset", &id], &env);
        assert_eq!(detail["upstream"][0]["id"], csv["id"]);
        assert_eq!(detail["upstream"][0]["pipeline"], "orders");
        assert_eq!(detail["downstream"][0]["id"], by_region["id"]);
        let roles: Vec<(&str, &str)> = detail["runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| (r["pipeline"].as_str().unwrap(), r["role"].as_str().unwrap()))
            .collect();
        assert_eq!(roles, [("by-region", "input"), ("orders", "output")]);
        assert_eq!(detail["runs"][1]["rows"], 3);
        assert_eq!(detail["runs"][1]["state"], "succeeded");
        let schema_names: Vec<&str> = detail["schema"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        assert_eq!(schema_names, ["contact", "id", "region", "total"]);
        let column_edges: Vec<(&str, &str, &str)> = detail["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| {
                (
                    c["column"].as_str().unwrap(),
                    c["input_column"].as_str().unwrap(),
                    c["derivation"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            column_edges,
            [
                ("contact", "email", "identity"),
                ("id", "id", "identity"),
                ("region", "region", "identity"),
                ("total", "amount", "transformation"),
                ("total", "qty", "transformation"),
            ]
        );
        let revenue = cli(
            &[
                "catalog",
                "--json",
                "--dataset",
                &by_region["id"].to_string(),
            ],
            &env,
        );
        assert!(
            revenue["columns"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["column"] == "revenue"
                    && c["input_column"] == "total"
                    && c["derivation"] == "aggregation"),
            "{revenue}"
        );

        // The graph two hops up from the last dataset reaches the file.
        let graph = cli(
            &[
                "catalog",
                "--json",
                "--dataset",
                &by_region["id"].to_string(),
                "--depth",
                "2",
            ],
            &env,
        );
        assert_eq!(graph["datasets"].as_array().unwrap().len(), 3);
        assert_eq!(graph["edges"].as_array().unwrap().len(), 2);
        let one_hop = cli(
            &[
                "catalog",
                "--json",
                "--dataset",
                &by_region["id"].to_string(),
                "--depth",
                "1",
            ],
            &env,
        );
        assert_eq!(one_hop["edges"].as_array().unwrap().len(), 1);

        // A second run of the same pipeline updates rather than duplicates.
        cli(&["trigger", "--json", "orders"], &env);
        let mut options = WorkerOptions::new("catalog-it");
        options.once = true;
        options.run = pipeline_cli::RunOptions {
            state: pipeline_cli::StateLocation::Directory(dir.join("state")),
            evidence_dir: dir.join("evidence"),
            ..pipeline_cli::RunOptions::default()
        };
        run_worker(
            &ControlDb {
                url: url.clone(),
                schema: schema.clone(),
            },
            &options,
        )
        .unwrap();
        assert_eq!(
            cli(&["catalog", "--json"], &env).as_array().unwrap().len(),
            3
        );
        let detail = cli(&["catalog", "--json", "--dataset", &id], &env);
        assert_eq!(detail["columns"].as_array().unwrap().len(), 5);
        assert_eq!(detail["runs"].as_array().unwrap().len(), 3);

        let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
        client
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
