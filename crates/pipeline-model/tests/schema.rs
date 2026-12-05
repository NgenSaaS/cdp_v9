//! The JSON Schema (E2-5): the committed copy is current, real documents
//! validate, and the mistakes an editor should catch are caught.

use pipeline_model::schema::json_schema;
use serde_json::Value;
use std::path::Path;

fn committed() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/platform-v2.schema.json")
}

#[test]
fn the_committed_schema_is_current() {
    let generated = serde_json::to_string_pretty(&json_schema()).unwrap() + "\n";
    if std::env::var("CDP_WRITE_SCHEMA").as_deref() == Ok("1") {
        std::fs::write(committed(), &generated).unwrap();
    }
    let on_disk = std::fs::read_to_string(committed()).unwrap_or_default();
    assert!(
        on_disk == generated,
        "schemas/platform-v2.schema.json is stale: run CDP_WRITE_SCHEMA=1 cargo test -p pipeline-model --test schema"
    );
}

fn errors(yaml: &str) -> Vec<String> {
    let document: Value = serde_yaml_ng::from_str(yaml).unwrap();
    let validator = jsonschema::draft7::new(&json_schema()).unwrap();
    validator
        .iter_errors(&document)
        .map(|e| format!("{} at {}", e, e.instance_path()))
        .collect()
}

const VALID: &str = r#"
apiVersion: platform/v2
kind: Pipeline
metadata: { name: orders-daily, labels: { team: finance } }
spec:
  profile: standard
  lifecycle: scheduled
  schedule: { cron: '0 2 * * *', timezone: Asia/Kolkata, misfire: catch_up, depends_on: [extract], retries: 3 }
  source:
    connector: postgresql
    config:
      url: secret://crm
      table: sales.orders
      incremental: { column: updated_at, lookback: '10 minutes' }
      partition: { column: id, partitions: 4 }
  transformations:
    - { type: filter, expression: "status = 'ACTIVE'" }
    - { type: derive, fields: { total: 'qty * price' } }
    - type: lookup
      with: { connector: parquet, config: { path: s3://ref/regions.parquet } }
      key: { region_code: code }
      fields: [region_name]
    - type: aggregate
      group_by: [region_name]
      measures: [{ name: revenue, function: sum, field: total }]
    - { type: sort, field: revenue, order: desc }
  sink:
    connector: parquet
    config: { path: s3://lake/revenue, partition_by: [region_name], schema_drift: evolve, storage: { aws_region: ap-south-1 } }
"#;

#[test]
fn real_documents_validate() {
    assert_eq!(errors(VALID), Vec::<String>::new());
    let configs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs");
    for entry in std::fs::read_dir(configs).unwrap() {
        let path = entry.unwrap().path();
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(errors(&text), Vec::<String>::new(), "{}", path.display());
    }
}

#[test]
fn editor_mistakes_are_caught() {
    for (mistake, yaml) in [
        (
            "a misspelled spec key",
            VALID.replace("  lifecycle: scheduled", "  lifecycel: scheduled"),
        ),
        (
            "an unknown lifecycle",
            VALID.replace("lifecycle: scheduled", "lifecycle: hourly"),
        ),
        (
            "an unknown connector",
            VALID.replace("connector: postgresql", "connector: postgres"),
        ),
        (
            "an unknown transformation",
            VALID.replace("type: sort", "type: order"),
        ),
        (
            "too many retries",
            VALID.replace("retries: 3", "retries: 11"),
        ),
        (
            "a bad sink mode",
            VALID.replace("schema_drift: evolve", "schema_drift: sometimes"),
        ),
        (
            "an unknown aggregate",
            VALID.replace("function: sum", "function: median"),
        ),
        (
            "the wrong version",
            VALID.replace("platform/v2", "platform/v3"),
        ),
    ] {
        assert!(!errors(&yaml).is_empty(), "{mistake} should be reported");
    }
}
