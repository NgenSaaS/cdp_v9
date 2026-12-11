//! Data-product manifests (E12-3), through the real binary.
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-product-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("in.csv"), "id,amount\n1,10\n2,20\n3,30\n4,40\n").unwrap();
    dir
}

fn pipeline(dir: &Path, sink: &str, rules: &str) -> PathBuf {
    let path = dir.join("p.yaml");
    std::fs::write(
        &path,
        format!(
            "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: orders-gold }}
spec:
  lifecycle: one_time
  source: {{ connector: csv, config: {{ path: '{d}/in.csv' }} }}
  transformations:
    - type: derive
      fields:
        double: 'amount * 2'
{rules}  sink: {{ connector: {sink}, config: {{ path: '{d}/out.{sink}' }} }}
",
            d = dir.display()
        ),
    )
    .unwrap();
    path
}

fn cli(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(args)
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .output()
        .unwrap()
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn a_published_dataset_regenerates_identically_and_input_changes_are_caught() {
    {
        let sink = "parquet";
        let dir = scratch(sink);
        let file = pipeline(&dir, sink, "");
        let manifest = dir.join("product.json");
        let published = cli(
            &dir,
            &[
                "publish-product",
                file.to_str().unwrap(),
                "--out",
                manifest.to_str().unwrap(),
            ],
        );
        assert!(published.status.success(), "{sink}: {}", text(&published));
        let doc: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&manifest).unwrap()).unwrap();
        assert_eq!(doc["output"]["rows"], 4);
        assert_eq!(doc["inputs"].as_array().unwrap().len(), 1);
        assert_eq!(doc["product"], "orders-gold");

        let verified = cli(&dir, &["verify-product", manifest.to_str().unwrap()]);
        assert!(verified.status.success(), "{sink}: {}", text(&verified));
        assert!(
            text(&verified).contains("4 rows regenerate"),
            "{}",
            text(&verified)
        );

        // The published file is not touched by the check.
        let before = std::fs::read(dir.join(format!("out.{sink}"))).unwrap();
        cli(&dir, &["verify-product", manifest.to_str().unwrap()]);
        assert_eq!(
            before,
            std::fs::read(dir.join(format!("out.{sink}"))).unwrap()
        );

        // A changed input is refused before anything runs.
        std::fs::write(dir.join("in.csv"), "id,amount\n1,10\n2,21\n3,30\n4,40\n").unwrap();
        let changed = cli(&dir, &["verify-product", manifest.to_str().unwrap()]);
        assert_eq!(changed.status.code(), Some(3), "{}", text(&changed));
        assert!(
            text(&changed).contains("PLAT-PRODUCT-010"),
            "{}",
            text(&changed)
        );
    }
}

#[test]
fn a_manifest_that_was_edited_is_refused() {
    let dir = scratch("edited");
    let file = pipeline(&dir, "parquet", "");
    let manifest = dir.join("product.json");
    assert!(
        cli(
            &dir,
            &[
                "publish-product",
                file.to_str().unwrap(),
                "--out",
                manifest.to_str().unwrap()
            ]
        )
        .status
        .success()
    );
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&manifest).unwrap()).unwrap();
    doc["document"] = serde_json::Value::String(
        doc["document"]
            .as_str()
            .unwrap()
            .replace("amount * 2", "amount * 3"),
    );
    std::fs::write(&manifest, doc.to_string()).unwrap();
    let result = cli(&dir, &["verify-product", manifest.to_str().unwrap()]);
    assert_eq!(result.status.code(), Some(3));
    assert!(
        text(&result).contains("PLAT-PRODUCT-006"),
        "{}",
        text(&result)
    );

    // A tampered output digest is a dataset that does not regenerate.
    doc["document"] = serde_json::Value::String(
        doc["document"]
            .as_str()
            .unwrap()
            .replace("amount * 3", "amount * 2"),
    );
    doc["output"]["sha256"] = "0".repeat(64).into();
    std::fs::write(&manifest, doc.to_string()).unwrap();
    let result = cli(&dir, &["verify-product", manifest.to_str().unwrap()]);
    assert!(!result.status.success());
    assert!(
        text(&result).contains("PLAT-PRODUCT-006") || text(&result).contains("PLAT-PRODUCT-011")
    );
}

#[test]
fn a_run_that_breaks_a_quality_rule_publishes_nothing() {
    let dir = scratch("gate");
    std::fs::write(dir.join("in.csv"), "id,amount\n1,10\n2,-5\n3,30\n").unwrap();
    let rules = "    - type: quality
      rules:
        - { name: positive, check: 'amount > 0', on_fail: warn }
";
    let file = pipeline(&dir, "parquet", rules);
    let manifest = dir.join("product.json");
    let result = cli(
        &dir,
        &[
            "publish-product",
            file.to_str().unwrap(),
            "--out",
            manifest.to_str().unwrap(),
        ],
    );
    assert!(!result.status.success(), "{}", text(&result));
    assert!(
        text(&result).contains("PLAT-PRODUCT-001"),
        "{}",
        text(&result)
    );
    assert!(!manifest.exists());
}

#[test]
fn an_input_that_cannot_be_pinned_is_refused() {
    let dir = scratch("unpinned");
    let file = dir.join("db.yaml");
    std::fs::write(
        &file,
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: from-db }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: postgresql, config: {{ url: 'secret://env/NOPE', table: public.t }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}/o.parquet' }} }}\n",
            dir.display()
        ),
    )
    .unwrap();
    let result = cli(
        &dir,
        &[
            "publish-product",
            file.to_str().unwrap(),
            "--out",
            dir.join("m.json").to_str().unwrap(),
        ],
    );
    assert_eq!(result.status.code(), Some(3), "{}", text(&result));
    assert!(
        text(&result).contains("PLAT-PRODUCT-002"),
        "{}",
        text(&result)
    );
}
