use platform_core::{Identifier, RunId};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub pipeline: Identifier,
    pub run: RunId,
    pub stage: String,
    pub name: String,
    pub rows: u64,
    pub retries: u32,
}
impl Event {
    pub fn validate(&self) -> Result<(), String> {
        if self.stage.trim().is_empty() || self.name.trim().is_empty() {
            return Err("telemetry stage and name are required".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TelemetryRecord {
    version: String,
    event: Event,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunReport {
    pub version: String,
    pub pipeline: Identifier,
    pub run: RunId,
    pub event_count: usize,
    pub rows: u64,
    pub retries: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationalSnapshot {
    pub version: String,
    pub run: RunReport,
    pub throughput_rows_per_event: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AlertRule {
    MaxRetries { limit: u32 },
    MinRows { minimum: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Alert {
    pub rule: AlertRule,
    pub message: String,
}

pub fn snapshot(report: RunReport) -> OperationalSnapshot {
    OperationalSnapshot {
        version: "platform/v1".into(),
        throughput_rows_per_event: report.rows / u64::try_from(report.event_count).unwrap_or(1),
        run: report,
    }
}

#[must_use]
pub fn evaluate_alerts(snapshot: &OperationalSnapshot, rules: &[AlertRule]) -> Vec<Alert> {
    rules
        .iter()
        .filter_map(|rule| match rule {
            AlertRule::MaxRetries { limit } if snapshot.run.retries > *limit => Some(Alert {
                rule: rule.clone(),
                message: format!("retries {} exceed limit {limit}", snapshot.run.retries),
            }),
            AlertRule::MinRows { minimum } if snapshot.run.rows < *minimum => Some(Alert {
                rule: rule.clone(),
                message: format!("rows {} below minimum {minimum}", snapshot.run.rows),
            }),
            _ => None,
        })
        .collect()
}

pub fn summarize_run(events: &[Event]) -> Result<Option<RunReport>, String> {
    let Some(first) = events.first() else {
        return Ok(None);
    };
    for event in events {
        event.validate()?;
        if event.pipeline != first.pipeline || event.run != first.run {
            return Err("run report events must share pipeline and run identity".into());
        }
    }
    Ok(Some(RunReport {
        version: "platform/v1".into(),
        pipeline: first.pipeline.clone(),
        run: first.run.clone(),
        event_count: events.len(),
        rows: events.iter().map(|event| event.rows).sum(),
        retries: events.iter().map(|event| event.retries).sum(),
    }))
}

/// Durable structured-event exporter for local, single-writer deployments.
pub struct JsonLinesExporter {
    path: PathBuf,
}
impl JsonLinesExporter {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, String> {
        let path = path.into();
        std::fs::create_dir_all(path.parent().unwrap_or_else(|| Path::new(".")))
            .map_err(|error| error.to_string())?;
        if !path.exists() {
            std::fs::File::create(&path).map_err(|error| error.to_string())?;
        }
        Ok(Self { path })
    }
    pub fn export(&self, event: &Event) -> Result<(), String> {
        event.validate()?;
        let record = TelemetryRecord {
            version: "platform/v1".into(),
            event: event.clone(),
        };
        let encoded = serde_json::to_vec(&record).map_err(|error| error.to_string())?;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.path)
            .map_err(|error| error.to_string())?;
        file.write_all(&encoded)
            .map_err(|error| error.to_string())?;
        file.write_all(b"\n").map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())
    }
    pub fn read_all(&self) -> Result<Vec<Event>, String> {
        std::fs::read_to_string(&self.path)
            .map_err(|error| error.to_string())?
            .lines()
            .enumerate()
            .filter(|(_, line)| !line.trim().is_empty())
            .map(|(index, line)| {
                let record: TelemetryRecord = serde_json::from_str(line).map_err(|error| {
                    format!("invalid telemetry record at line {}: {error}", index + 1)
                })?;
                if record.version != "platform/v1" {
                    return Err(format!(
                        "unsupported telemetry version '{}'",
                        record.version
                    ));
                }
                record.event.validate()?;
                Ok(record.event)
            })
            .collect()
    }
}
pub fn redact(value: &str) -> String {
    let normalized = value.to_ascii_lowercase();
    if normalized.contains("password")
        || normalized.contains("secret")
        || normalized.contains("token")
        || (value.contains("://") && value.contains('@'))
    {
        "[REDACTED]".into()
    } else {
        value.into()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn redacts_secret_markers() {
        assert_eq!(redact("secret=x"), "[REDACTED]")
    }
    #[test]
    fn redacts_case_insensitive_tokens_and_credential_urls() {
        assert_eq!(redact("TOKEN=abc"), "[REDACTED]");
        assert_eq!(
            redact("postgres://platform:platform@localhost/platform"),
            "[REDACTED]"
        );
        assert_eq!(redact("stage=transform"), "stage=transform");
    }
    fn event(name: &str) -> Event {
        let pipeline = Identifier::parse("telemetry").unwrap();
        Event {
            run: RunId::deterministic(&pipeline, "v1"),
            pipeline,
            stage: "write".into(),
            name: name.into(),
            rows: 2,
            retries: 1,
        }
    }
    #[test]
    fn durable_export_round_trips_and_builds_a_run_report() {
        let path = std::env::temp_dir().join(format!("telemetry-{}.jsonl", std::process::id()));
        let exporter = JsonLinesExporter::open(&path).unwrap();
        exporter.export(&event("sink.commit")).unwrap();
        let events = exporter.read_all().unwrap();
        let report = summarize_run(&events).unwrap().unwrap();
        assert_eq!(report.rows, 2);
        assert_eq!(report.retries, 1);
        std::fs::remove_file(&path).unwrap();
    }
    #[test]
    fn rejects_invalid_event_and_corrupt_record() {
        let invalid = Event {
            stage: String::new(),
            ..event("x")
        };
        assert!(invalid.validate().is_err());
        let path =
            std::env::temp_dir().join(format!("telemetry-invalid-{}.jsonl", std::process::id()));
        let exporter = JsonLinesExporter::open(&path).unwrap();
        std::fs::write(&path, "not-json\n").unwrap();
        assert!(exporter.read_all().is_err());
        std::fs::remove_file(&path).unwrap();
    }
    #[test]
    fn dashboard_snapshot_and_alerts_are_deterministic() {
        let report = summarize_run(&[event("read"), event("write")])
            .unwrap()
            .unwrap();
        let view = snapshot(report);
        assert_eq!(view.throughput_rows_per_event, 2);
        let alerts = evaluate_alerts(
            &view,
            &[
                AlertRule::MaxRetries { limit: 1 },
                AlertRule::MinRows { minimum: 10 },
            ],
        );
        assert_eq!(alerts.len(), 2);
        assert!(alerts[0].message.contains("retries"));
    }
}
