//! The pipeline catalog (E13-2): a pipeline's versions can be compared, and
//! its own lineage lists the datasets it reads and writes.
#![cfg(feature = "it")]
use control::Control;
use serde_json::Value;

fn yaml(extra: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: catalog-demo }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: in.csv }} }}\n  transformations:\n    - {{ type: project, mapping: {{ id: id{extra} }} }}\n  sink: {{ connector: parquet, config: {{ path: out.parquet }} }}\n"
    )
}

#[test]
fn versions_are_compared_and_lineage_is_the_pipelines_own() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_cat_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let now = chrono::Utc::now();
    for body in [yaml(""), yaml(", email: email")] {
        let pipeline = pipeline_model::Pipeline::parse_yaml(&body).unwrap();
        c.register(&pipeline, &body, now).unwrap();
    }
    let v1 = c.version("catalog-demo", 1).unwrap();
    let v2 = c.version("catalog-demo", 2).unwrap();
    assert_ne!(v1.yaml, v2.yaml);

    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!(
        "INSERT INTO {schema}.datasets (id, namespace, name) VALUES (1, 'file', 'in.csv'), (2, 'file', 'out.csv'), (3, 'file', 'other.csv'), (4, 'file', 'other-out.csv');
         INSERT INTO {schema}.dataset_lineage (input_id, output_id, pipeline) VALUES (1, 2, 'catalog-demo'), (3, 4, 'someone-else')"
    ))
    .unwrap();
    let graph = c.pipeline_lineage("catalog-demo").unwrap();
    let names: Vec<&str> = graph.datasets.iter().map(|d| d.name.as_str()).collect();
    assert_eq!(
        names,
        ["in.csv", "out.csv"],
        "only this pipeline's datasets"
    );
    assert_eq!(graph.edges.len(), 1);
    let none = c.pipeline_lineage("never-ran").unwrap();
    assert_eq!(none.edges.len(), 0);

    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

#[test]
fn the_diff_route_shows_what_changed_between_two_versions() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let schema = format!("cdp_it_catapi_{}", std::process::id());
    let mut child = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_API_TOKEN", "t0ken")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let a = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    let call = |method: &str, path: &str, body: Option<&str>| -> (u16, Value) {
        let r = ureq::request(method, &format!("http://{a}{path}"))
            .set("Authorization", "Bearer t0ken");
        let result = match body {
            Some(b) => r.send_string(b),
            None => r.call(),
        };
        let response = match result {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r,
            Err(e) => panic!("{method} {path}: {e}"),
        };
        let status = response.status();
        let text = response.into_string().unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    };
    let first = call("POST", "/v1/pipelines", Some(&yaml("")));
    assert_eq!(first.0, 201, "{}", first.1);
    assert_eq!(
        call("POST", "/v1/pipelines", Some(&yaml(", email: email"))).0,
        201
    );
    let (status, d) = call("GET", "/v1/pipelines/catalog-demo/diff?from=1&to=2", None);
    assert_eq!(status, 200, "{d}");
    assert_eq!(
        (d["added"].as_i64(), d["removed"].as_i64()),
        (Some(1), Some(1)),
        "{d}"
    );
    let changed: Vec<String> = d["changes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["op"] != " ")
        .map(|c| {
            format!(
                "{}{}",
                c["op"].as_str().unwrap(),
                c["line"].as_str().unwrap().trim()
            )
        })
        .collect();
    assert!(
        changed[0].starts_with('-') && changed[1].contains("email: email"),
        "{changed:?}"
    );
    let (_, same) = call("GET", "/v1/pipelines/catalog-demo/diff?from=2&to=2", None);
    assert_eq!(same["added"], 0, "{same}");
    assert_eq!(
        call("GET", "/v1/pipelines/catalog-demo/diff?from=1&to=9", None).0,
        404
    );
    let (status, graph) = call("GET", "/v1/pipelines/catalog-demo/lineage", None);
    assert_eq!(status, 200, "{graph}");
    assert_eq!(graph["edges"].as_array().unwrap().len(), 0);
    let _ = child.kill();
    let _ = child.wait();
    let (mut db, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
