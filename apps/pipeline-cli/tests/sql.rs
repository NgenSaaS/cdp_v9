//! SQL authoring (E4-4): a `type: sql` step runs exactly like the YAML steps
//! it stands for, down to the plan hash in the evidence.

use std::path::Path;
use std::process::Command;

const PEOPLE: &str =
    "id,name,pay,active\n1,asha,40,true\n2,bala,5,true\n3,chitra,70,false\n4,deva,25,true\n";

fn document(dir: &Path, name: &str, steps: &str) -> String {
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: {name} }}
spec:
  lifecycle: one_time
  source: {{ connector: csv, config: {{ path: '{dir}/people.csv' }} }}
  transformations:
{steps}
  sink: {{ connector: parquet, config: {{ path: '{dir}/{name}.parquet' }} }}
",
        dir = dir.display()
    )
}

fn cli(dir: &Path, args: &[&str]) -> (i32, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(args)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap();
    let json = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
        serde_json::Value::String(String::from_utf8_lossy(&output.stdout).into_owned())
    });
    (output.status.code().unwrap_or(-1), json)
}

fn run(dir: &Path, name: &str, steps: &str) -> (serde_json::Value, serde_json::Value) {
    let file = dir.join(format!("{name}.yaml"));
    std::fs::write(&file, document(dir, name, steps)).unwrap();
    let (code, report) = cli(dir, &["run", "--json", file.to_str().unwrap()]);
    assert_eq!(code, 0, "{report}");
    let path = Path::new(report["evidence"].as_str().unwrap()).join("evidence.json");
    let evidence = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    (report, evidence)
}

#[test]
fn a_sql_step_runs_like_the_yaml_it_stands_for() {
    let dir = std::env::temp_dir().join(format!("cdp-sql-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("people.csv"), PEOPLE).unwrap();

    let (sql, sql_evidence) = run(
        &dir,
        "bysql",
        "    - type: sql
      query: \"SELECT id, name, CASE WHEN pay >= 25 THEN 'senior' ELSE 'junior' END AS band FROM input WHERE active = 'true' ORDER BY pay DESC\"",
    );
    let (yaml, yaml_evidence) = run(
        &dir,
        "byyaml",
        "    - { type: filter, expression: \"active = 'true'\" }
    - { type: sort, field: pay, order: desc }
    - type: project
      mapping:
        id: id
        name: name
        band: { expression: \"CASE WHEN pay >= 25 THEN 'senior' ELSE 'junior' END\" }",
    );

    assert_eq!(sql["rows_written"], 3, "{sql}");
    assert_eq!(yaml["rows_written"], 3, "{yaml}");
    assert!(sql_evidence["plan_hash"].is_string(), "{sql_evidence}");
    assert_eq!(
        sql_evidence["plan_hash"], yaml_evidence["plan_hash"],
        "the SQL and YAML versions plan identically"
    );
}

#[test]
fn unsupported_sql_is_a_configuration_error() {
    let dir = std::env::temp_dir().join(format!("cdp-sql-bad-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("bad.yaml");
    std::fs::write(
        &file,
        document(
            &dir,
            "bad",
            "    - { type: sql, query: 'SELECT * FROM input LIMIT 3' }",
        ),
    )
    .unwrap();
    let (code, report) = cli(&dir, &["validate", "--json", file.to_str().unwrap()]);
    assert_eq!(code, 3, "{report}");
    assert!(report.to_string().contains("PLAT-SQL-001"), "{report}");
}
