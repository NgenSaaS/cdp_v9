//! `pipeline-cli run <file> --report` (E39-8): a portable or sealed run on a machine of the
//! client's own tells the platform how it went, so it appears in run history, usage, the
//! catalog's lineage and anomaly checks. It uses the same address and credentials as `remote`
//! (`--server`/`CDP_URL`, then `--key-file`, `CDP_API_KEY` or a saved sign-in), and needs the
//! operator role.

use crate::RunReport;
use crate::remote::{Remote, enc};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// The pipeline's name and the version the file was downloaded at, from the file.
#[must_use]
pub fn identity(yaml: &str) -> (Option<String>, Option<i64>) {
    // Portable files start "# A Zorvek pipeline, version N: ...".
    let version = yaml.lines().take(3).find_map(|line| {
        line.strip_prefix("# A Zorvek pipeline, version ")
            .and_then(|rest| rest.split(':').next())
            .and_then(|n| n.trim().parse().ok())
    });
    let name = serde_yaml_ng::from_str::<Value>(yaml)
        .ok()
        .and_then(|doc| doc["metadata"]["name"].as_str().map(str::to_owned));
    (name, version)
}

fn host() -> String {
    std::env::var("CDP_HOST_NAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .ok()
        .filter(|h| !h.trim().is_empty())
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|h| h.trim().to_owned())
                .filter(|h| !h.is_empty())
        })
        .unwrap_or_else(|| "unknown".to_owned())
}

/// The report's body.
#[must_use]
pub fn body(
    version: Option<i64>,
    started: DateTime<Utc>,
    result: &Result<RunReport, Vec<Diagnostic>>,
) -> Value {
    let mut body = json!({
        "started_at": started.to_rfc3339(),
        "host": host(),
        "version": version,
    });
    match result {
        Ok(report) => {
            body["outcome"] = json!("succeeded");
            body["run_id"] = json!(report.run_id);
            body["rows_read"] = json!(report.rows_read);
            body["rows_written"] = json!(report.rows_written);
            body["bytes_written"] = json!(report.bytes_written);
            body["lineage"] = serde_json::to_value(&report.lineage).unwrap_or(Value::Null);
            if let Some(dir) = &report.evidence
                && let Ok(text) = std::fs::read_to_string(dir.join("evidence.json"))
            {
                body["evidence"] = json!(text);
            }
        }
        Err(errors) => {
            body["outcome"] = json!("failed");
            body["error"] = json!(
                errors
                    .iter()
                    .map(|d| d.redacted().to_string())
                    .collect::<Vec<_>>()
                    .join("; ")
            );
        }
    }
    body
}

/// Sends the report; returns the platform's run id.
///
/// # Errors
/// `PLAT-REPORT-001` when the file names no pipeline; the platform's answer otherwise.
pub fn send(
    server: Option<&str>,
    key_file: Option<&std::path::Path>,
    yaml: &str,
    started: DateTime<Utc>,
    result: &Result<RunReport, Vec<Diagnostic>>,
) -> Result<i64, Vec<Diagnostic>> {
    let (name, version) = identity(yaml);
    let name = name.ok_or_else(|| {
        vec![
            Diagnostic::invalid("report", "the file names no pipeline (metadata.name)")
                .with_code("PLAT-REPORT-001"),
        ]
    })?;
    let remote = Remote::new(server, key_file, None).map_err(|e| vec![e])?;
    let answer = remote.json(
        "POST",
        &format!("/v1/pipelines/{}/reports", enc(&name)),
        Some(&body(version, started, result).to_string()),
    )?;
    Ok(answer["id"].as_i64().unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_file_names_its_pipeline_and_version() {
        let file = "# A Zorvek pipeline, version 7: run it with `pipeline-cli run orders.yaml`.\n# Secrets are references, read on the machine that runs it: none.\napiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: orders }\n";
        assert_eq!(identity(file), (Some("orders".into()), Some(7)));
        assert_eq!(
            identity("metadata: { name: x }\n"),
            (Some("x".into()), None)
        );
    }
}
