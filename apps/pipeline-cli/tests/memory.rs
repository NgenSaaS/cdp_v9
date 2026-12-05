//! Memory policy per profile (E1-6): the run applies the profile's batch
//! size and in-flight bound, records the policy, and flags a run whose peak
//! memory exceeded the budget.

use std::path::Path;
use std::process::Command;

fn run(dir: &Path, profile: &str, source_extra: &str, limit_mb: Option<&str>) -> serde_json::Value {
    let csv = dir.join("in.csv");
    let rows: String = std::iter::once("id,name\n".to_owned())
        .chain((0..5_000).map(|i| format!("{i},name-{i}\n")))
        .collect();
    std::fs::write(&csv, rows).unwrap();
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: memory-{profile} }}\nspec:\n  profile: {profile}\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}'{source_extra} }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}/out-{profile}.parquet' }} }}\n",
        csv.display(),
        dir.display()
    );
    let file = dir.join(format!("{profile}.yaml"));
    std::fs::write(&file, yaml).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"));
    command
        .args(["run", "--json"])
        .arg(&file)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env_remove("CDP_MEMORY_LIMIT_MB")
        .env_remove("CDP_DATAFUSION_MEMORY_MB");
    if let Some(limit) = limit_mb {
        command.env("CDP_MEMORY_LIMIT_MB", limit);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let evidence = Path::new(report["evidence"].as_str().unwrap()).join("evidence.json");
    serde_json::from_str(&std::fs::read_to_string(evidence).unwrap()).unwrap()
}

#[test]
fn the_profile_policy_is_applied_recorded_and_enforced() {
    let dir = std::env::temp_dir().join(format!("cdp-memory-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let lean = run(&dir, "lean", "", None);
    let policy = &lean["resources"]["memory_policy"];
    assert_eq!(policy["batch_size"], 8192);
    assert_eq!(policy["in_flight_batches"], 2);
    assert_eq!(policy["memory_limit_mb"], 512);
    let codes = |e: &serde_json::Value| -> Vec<String> {
        e["diagnostics"]
            .as_array()
            .map(|d| {
                d.iter()
                    .map(|d| d["code"].as_str().unwrap_or("").to_owned())
                    .collect()
            })
            .unwrap_or_default()
    };
    assert!(
        !codes(&lean).contains(&"PLAT-MEM-001".to_owned()),
        "inside the budget"
    );

    let analytical = run(&dir, "analytical", "", None);
    assert_eq!(
        analytical["resources"]["memory_policy"]["batch_size"],
        32768
    );
    assert_eq!(
        analytical["resources"]["memory_policy"]["datafusion_pool_mb"],
        4096
    );

    let explicit = run(&dir, "lean", ", batch_size: 1000", None);
    assert_eq!(
        explicit["counts"]["read"], 5000,
        "a source's own batch_size still runs"
    );

    // A deployment budget the run cannot meet is flagged, not silently passed.
    let tight = run(&dir, "lean", "", Some("1"));
    assert!(
        codes(&tight).contains(&"PLAT-MEM-001".to_owned()),
        "{}",
        tight["diagnostics"]
    );
    assert_eq!(tight["resources"]["memory_policy"]["memory_limit_mb"], 1);
    let _ = std::fs::remove_dir_all(dir);
}
