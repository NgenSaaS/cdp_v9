//! Deployment files stay in step (E10-4): versions, images and the copies
//! the Helm chart carries. The installs themselves run in the Deployment
//! workflow (`.github/workflows/deploy.yml`).
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(path: &str) -> String {
    std::fs::read_to_string(repo().join(path)).unwrap_or_else(|e| panic!("{path}: {e}"))
}

fn yaml(path: &str) -> Value {
    serde_yaml_ng::from_str(&read(path)).unwrap_or_else(|e| panic!("{path}: {e}"))
}

/// The default of `${NAME:-default}`, or the text itself.
fn default_of(text: &str) -> String {
    text.split_once(":-")
        .map_or(text, |(_, rest)| rest.trim_end_matches('}'))
        .to_owned()
}

#[test]
fn the_chart_carries_the_monitoring_files_unchanged() {
    assert_eq!(
        read("deploy/helm/cdp/files/alerts.yaml"),
        read("deploy/monitoring/alerts.yaml"),
        "copy deploy/monitoring/alerts.yaml into the chart"
    );
    assert_eq!(
        read("deploy/helm/cdp/files/cdp-pipelines.json"),
        read("deploy/monitoring/grafana/cdp-pipelines.json"),
        "copy the dashboard into the chart"
    );
}

#[test]
fn versions_follow_the_release() {
    let version = env!("CARGO_PKG_VERSION");
    let chart = yaml("deploy/helm/cdp/Chart.yaml");
    assert_eq!(chart["version"], version);
    assert_eq!(chart["appVersion"], version);
    let compose = yaml("deploy/compose/docker-compose.yml");
    assert_eq!(
        default_of(compose["x-platform"]["image"].as_str().unwrap()),
        format!("ghcr.io/ngensaas/cdp:{version}")
    );
}

#[test]
fn the_offline_bundle_holds_every_image_compose_uses() {
    let compose = yaml("deploy/compose/docker-compose.yml");
    let mut used: BTreeSet<String> = compose["services"]
        .as_object()
        .unwrap()
        .values()
        .filter_map(|s| s["image"].as_str())
        .map(default_of)
        .collect();
    used.insert(default_of(compose["x-platform"]["image"].as_str().unwrap()));
    let script = read("scripts/airgap-bundle.sh");
    let listed = script
        .split("images=(")
        .nth(1)
        .and_then(|rest| rest.split(')').next())
        .unwrap();
    let mut bundled: BTreeSet<String> = listed
        .lines()
        .map(|l| l.trim().trim_matches('"'))
        .filter(|l| !l.is_empty())
        .map(|l| {
            l.replace(
                "${CDP_IMAGE:-ghcr.io/ngensaas/cdp:${version}}",
                "ghcr.io/ngensaas/cdp:VERSION",
            )
        })
        .collect();
    bundled = bundled
        .into_iter()
        .map(|i| i.replace("VERSION", env!("CARGO_PKG_VERSION")))
        .collect();
    assert_eq!(bundled, used);
}

#[test]
fn chart_values_are_secure_by_default() {
    let values = yaml("deploy/helm/cdp/values.yaml");
    assert_eq!(values["podSecurityContext"]["runAsNonRoot"], true);
    assert_eq!(values["securityContext"]["readOnlyRootFilesystem"], true);
    assert_eq!(values["securityContext"]["allowPrivilegeEscalation"], false);
    assert_eq!(values["securityContext"]["capabilities"]["drop"][0], "ALL");
    // Nothing secret is set in values: secrets come from existing Secrets.
    let text = read("deploy/helm/cdp/values.yaml");
    for word in ["password:", "token:"] {
        assert!(!text.contains(word), "{word} in values.yaml");
    }
    let env = read("deploy/compose/.env.example");
    assert!(
        env.lines()
            .filter(|l| !l.starts_with('#') && l.contains('='))
            .all(|l| l.ends_with("CHANGE-ME")),
        "every required compose secret is a placeholder"
    );
}
