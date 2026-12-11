//! Mapping workbook → pipelines (E14-2): analyst-maintained mappings become
//! validated pipelines, and a bad row does not stop the others.

use std::path::Path;
use std::process::Command;

fn workbook() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mapping.xlsx")
}

#[test]
fn a_workbook_becomes_validated_pipelines() {
    let dir = std::env::temp_dir().join(format!("cdp-mapping-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["generate-from-mapping"])
        .arg(workbook())
        .arg("--out")
        .arg(&dir)
        .output()
        .unwrap();
    let stdout = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.status.code(), Some(3), "{stdout}");
    assert!(stdout.contains("2 of 3 pipelines written"), "{stdout}");

    // The generated pipelines validate and plan through the normal commands.
    for name in ["customers-load", "orders-sync"] {
        let file = dir.join(format!("{name}.yaml"));
        let check = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
            .arg("validate")
            .arg(&file)
            .output()
            .unwrap();
        assert!(
            check.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&check.stdout)
        );
    }
    let customers = std::fs::read_to_string(dir.join("customers-load.yaml")).unwrap();
    assert!(customers.contains("status = 'active'"), "{customers}");
    assert!(
        customers.contains("cast(`CUST_ID` as integer)"),
        "{customers}"
    );
    assert!(customers.contains("keys:"), "{customers}");
    let orders = std::fs::read_to_string(dir.join("orders-sync.yaml")).unwrap();
    assert!(orders.contains("incremental:"), "{orders}");
    assert!(
        orders.contains("cast((price * quantity) as decimal(12,2))"),
        "{orders}"
    );

    // The broken row is reported and writes nothing.
    assert!(!dir.join("broken-feed.yaml").exists());
    let report = std::fs::read_to_string(dir.join("mapping-report.md")).unwrap();
    assert!(report.contains("not both"), "{report}");
    assert!(report.contains("sink_url"), "{report}");
}

#[test]
fn a_workbook_without_the_sheets_is_refused() {
    let plain = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/connectors/tests/fixtures/orders.xlsx");
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["generate-from-mapping"])
        .arg(plain)
        .arg("--out")
        .arg(std::env::temp_dir().join("cdp-mapping-none"))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    let shown = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(shown.contains("PLAT-MAP-001"), "{shown}");
}
