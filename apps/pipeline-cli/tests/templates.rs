//! Solution templates (E2-3): each one validates, plans and dry-runs.
//!
//! The dry run reads sample orders instead of the template's real source:
//! a CSV file, or a typed Parquet file for the Parquet source, with a cast
//! step standing in for a database's typed columns. That checks every
//! transformation and the plan against real rows, without the template's
//! databases or SFTP server.

use pipeline_cli::templates::{TEMPLATES, render};
use pipeline_cli::{RunOptions, StateLocation, dry_run_yaml_with, explain_yaml, validate_yaml};
use serde_yaml_ng::Value;
use std::path::Path;

const ORDERS: &str = "order_id,customer_id,region,amount,status,updated_at
1,10,North,120.50,COMPLETED,2026-12-01 09:00:00
2,10,North,80.00,COMPLETED,2026-12-02 10:30:00
3,11,South,45.25,CANCELLED,2026-12-02 11:00:00
4,12,South,300.00,COMPLETED,2026-12-03 08:15:00
";

fn yaml(text: &str) -> Value {
    serde_yaml_ng::from_str(text).unwrap()
}

/// Typed Parquet orders, as the AI/ML template reads them.
fn parquet_orders(dir: &Path) -> std::path::PathBuf {
    let csv = dir.join("orders.csv");
    let out = dir.join("orders.parquet");
    let pipeline = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: fixture }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - {{ type: derive, fields: {{ order_id: 'cast(order_id as integer)', customer_id: 'cast(customer_id as integer)', amount: 'cast(amount as decimal(12,2))', updated_at: 'cast(updated_at as timestamp)' }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
        csv.display(),
        out.display()
    );
    let options = RunOptions {
        state: StateLocation::Directory(dir.join("fixture-state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    pipeline_cli::run_yaml_with(&pipeline, &options).unwrap();
    out
}

/// The template with its source replaced by the sample orders.
fn with_sample_source(template: &str, dir: &Path, parquet: &Path) -> String {
    let mut document = yaml(template);
    let spec = document.get_mut("spec").unwrap().as_mapping_mut().unwrap();
    let connector = spec["source"]["connector"].as_str().unwrap().to_owned();
    let source = if connector == "parquet" {
        yaml(&format!(
            "{{ connector: parquet, config: {{ path: '{}' }} }}",
            parquet.display()
        ))
    } else {
        yaml(&format!(
            "{{ connector: csv, config: {{ path: '{}' }} }}",
            dir.join("orders.csv").display()
        ))
    };
    spec.insert("source".into(), source);
    if ["postgresql", "mysql", "sqlserver", "odbc"].contains(&connector.as_str()) {
        let typed = yaml(
            "{ type: derive, fields: { order_id: 'cast(order_id as integer)', customer_id: 'cast(customer_id as integer)', amount: 'cast(amount as decimal(12,2))', updated_at: 'cast(updated_at as timestamp)' } }",
        );
        let steps = spec
            .entry("transformations".into())
            .or_insert_with(|| Value::Sequence(Vec::new()))
            .as_sequence_mut()
            .unwrap();
        steps.insert(0, typed);
    }
    serde_yaml_ng::to_string(&document).unwrap()
}

#[test]
fn every_template_validates_plans_and_dry_runs() {
    let dir = std::env::temp_dir().join(format!("cdp-templates-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("orders.csv"), ORDERS).unwrap();
    let parquet = parquet_orders(&dir);
    let validator = jsonschema::draft7::new(&pipeline_model::schema::json_schema()).unwrap();
    for (solution, _) in TEMPLATES {
        let text = render(solution, &format!("example-{solution}")).unwrap();
        validate_yaml(&text).unwrap_or_else(|e| panic!("{solution}: {e:?}"));
        let document: serde_json::Value = serde_yaml_ng::from_str(&text).unwrap();
        assert!(
            validator.is_valid(&document),
            "{solution}: matches the editor schema"
        );
        let relational = text.contains("type: aggregate") || text.contains("type: window");
        if relational && !cfg!(feature = "datafusion") {
            continue; // planned and run in the build with the DataFusion executor
        }
        explain_yaml(&text).unwrap_or_else(|e| panic!("{solution}: {e:?}"));
        let sample = with_sample_source(&text, &dir, &parquet);
        let options = RunOptions {
            state: StateLocation::Directory(dir.join(format!("state-{solution}"))),
            evidence_dir: dir.join("evidence"),
            ..RunOptions::default()
        };
        let report =
            dry_run_yaml_with(&sample, &options).unwrap_or_else(|e| panic!("{solution}: {e:?}"));
        assert_eq!(report.rows_read, 4, "{solution}");
        assert!(
            report.rows_after_transform > 0,
            "{solution}: rows survive the template's steps"
        );
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn init_names_the_pipeline_and_refuses_unknown_solutions() {
    assert!(
        render("scheduled-elt", "orders-nightly")
            .unwrap()
            .contains("name: orders-nightly")
    );
    assert!(
        render("streaming", "x")
            .unwrap_err()
            .message
            .contains("scheduled-elt")
    );
    assert!(render("scheduled-elt", "bad name").is_err());
}
