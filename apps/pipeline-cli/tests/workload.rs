//! The workload class (E3-2) is recorded in explain output and in the plan
//! that run evidence stores.

use pipeline_cli::explain::explain_text;
use pipeline_cli::templates::render;
use pipeline_cli::{explain_yaml, plan_yaml};

#[test]
fn explain_records_each_templates_workload() {
    let expected = [
        ("one-time-ingestion", "bulk_load"),
        ("scheduled-elt", "incremental_sync"),
        ("cdc-realtime", "replication"),
        ("data-marketplace", "file_feed"),
        ("bi-data-product", "analytical"),
        ("aiml-data-product", "analytical"),
    ];
    for (solution, class) in expected {
        let yaml = render(solution, "w").unwrap();
        let relational = class == "analytical";
        if relational && !cfg!(feature = "datafusion") {
            continue;
        }
        let planned = plan_yaml(&yaml).unwrap_or_else(|e| panic!("{solution}: {e:?}"));
        let json = serde_json::to_value(&planned.plan.workload).unwrap();
        assert_eq!(json["class"], class, "{solution}");
        assert!(!planned.plan.workload.reasons.is_empty(), "{solution}");
        let text = explain_text(&planned);
        assert!(
            text.contains(&format!("Workload: {class} (")),
            "{solution}: {text}"
        );
        let json: serde_json::Value = serde_json::from_str(&explain_yaml(&yaml).unwrap()).unwrap();
        assert_eq!(json["pipeline"]["workload"]["class"], class, "{solution}");
    }
}
