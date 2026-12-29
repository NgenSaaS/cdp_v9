//! Logs and traces (E10-1).
//!
//! **Logs.** Structured events on standard error through `tracing`:
//! `CDP_LOG` sets the filter (default `info` for `serve`, `worker` and
//! `scheduler`, `warn` otherwise) and `CDP_LOG_FORMAT=json` writes one JSON
//! object per line. Run events carry `run_id`, `pipeline` and, under a
//! worker, `job_id`.
//!
//! **Traces.** With `OTEL_EXPORTER_OTLP_ENDPOINT` (or
//! `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`) set, each run sends one trace over
//! OTLP/HTTP in its JSON encoding:
//! - a root span `pipeline.run` with the run id, pipeline, job, executor,
//!   plan hash, row counts and outcome;
//! - a child span per stage (`plan`, `read_transform_write`, `sink_commit`,
//!   `checkpoint`, …) with its real start and end; the
//!   `read_transform_write` span lists the plan's operators
//!   (`cdp.operators`);
//! - span events for each diagnostic (code, severity, path — the path
//!   names the step, e.g. `spec.transformations[2]`) and quality rule.
//!
//! The trace id is the run's `OpenLineage` run id, so a trace, its lineage
//! events and its evidence bundle share one identifier. `OTEL_SERVICE_NAME`
//! (default `cdp-pipeline`), `OTEL_RESOURCE_ATTRIBUTES` and
//! `OTEL_EXPORTER_OTLP_HEADERS` are honoured. A trace that cannot be sent is
//! a `PLAT-OTEL-001` warning in the evidence; the run is not affected.
use crate::evidence::Evidence;
use platform_core::Diagnostic;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// One timed stage of a run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StageSpan {
    pub stage: String,
    pub start_ns: u64,
    pub end_ns: u64,
}

/// Nanoseconds since the Unix epoch.
#[must_use]
pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Sets up logging; `long_running` commands log `info` by default.
pub fn init_logging(long_running: bool) {
    use tracing_subscriber::EnvFilter;
    let default = if long_running { "info" } else { "warn" };
    let filter = EnvFilter::try_from_env("CDP_LOG").unwrap_or_else(|_| EnvFilter::new(default));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_target(false);
    let installed = if std::env::var("CDP_LOG_FORMAT").as_deref() == Ok("json") {
        builder
            .json()
            .flatten_event(true)
            .with_current_span(false)
            .try_init()
    } else {
        builder.try_init()
    };
    // Already installed (tests, embedding): keep the existing subscriber.
    drop(installed);
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{b:02x}"));
        out
    })
}

fn span_id(run_id: &str, name: &str) -> String {
    hex(&Sha256::digest(format!("{run_id}/{name}").as_bytes())[..8])
}

fn attribute(key: &str, value: &Value) -> Value {
    let value = match value {
        Value::Bool(b) => json!({ "boolValue": b }),
        Value::Number(n) if n.is_i64() || n.is_u64() => json!({ "intValue": n.to_string() }),
        Value::Number(n) => json!({ "doubleValue": n.as_f64() }),
        Value::String(s) => json!({ "stringValue": s }),
        other => json!({ "stringValue": other.to_string() }),
    };
    json!({ "key": key, "value": value })
}

fn attributes(pairs: &[(&str, Value)]) -> Vec<Value> {
    pairs
        .iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(k, v)| attribute(k, v))
        .collect()
}

/// `key=value,key=value`, values percent-decoded.
fn pairs(text: &str) -> Vec<(String, String)> {
    text.split(',')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| {
            (
                k.trim().to_owned(),
                url::form_urlencoded::parse(format!("v={}", v.trim()).as_bytes())
                    .next()
                    .map(|(_, v)| v.into_owned())
                    .unwrap_or_default(),
            )
        })
        .filter(|(k, _)| !k.is_empty())
        .collect()
}

/// Where traces go.
pub struct Exporter {
    url: String,
    headers: Vec<(String, String)>,
    resource: Vec<(String, String)>,
    agent: ureq::Agent,
}

impl Exporter {
    /// From the standard `OTEL_*` variables; `None` when no endpoint is set.
    ///
    /// # Errors
    /// Returns `PLAT-OTEL-002` for a protocol other than OTLP/HTTP.
    pub fn from_env() -> Option<Result<Self, Diagnostic>> {
        let env = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        let url = env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").or_else(|| {
            env("OTEL_EXPORTER_OTLP_ENDPOINT")
                .map(|base| format!("{}/v1/traces", base.trim_end_matches('/')))
        })?;
        let protocol = env("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL")
            .or_else(|| env("OTEL_EXPORTER_OTLP_PROTOCOL"))
            .unwrap_or_default();
        if protocol == "grpc" {
            return Some(Err(Diagnostic::invalid(
                "OTEL_EXPORTER_OTLP_PROTOCOL",
                "traces are sent over OTLP/HTTP; point the endpoint at the collector's HTTP port (4318)",
            )
            .with_code("PLAT-OTEL-002")
            .warning()));
        }
        let mut resource = vec![(
            "service.name".to_owned(),
            env("OTEL_SERVICE_NAME").unwrap_or_else(|| "cdp-pipeline".into()),
        )];
        resource.push((
            "service.version".to_owned(),
            env!("CARGO_PKG_VERSION").to_owned(),
        ));
        resource.extend(
            env("OTEL_RESOURCE_ATTRIBUTES")
                .map(|t| pairs(&t))
                .unwrap_or_default(),
        );
        Some(Ok(Self {
            url,
            headers: env("OTEL_EXPORTER_OTLP_HEADERS")
                .map(|t| pairs(&t))
                .unwrap_or_default(),
            resource,
            agent: connectors::cloud_secrets::agent(Duration::from_secs(5)),
        }))
    }

    /// The OTLP JSON document for one run.
    #[must_use]
    pub fn trace(&self, evidence: &Evidence, start_ns: u64, end_ns: u64) -> Value {
        let trace_id = crate::openlineage::run_uuid(&evidence.run_id).replace('-', "");
        let root = span_id(&evidence.run_id, "pipeline.run");
        let ok = evidence.status == "succeeded";
        let events: Vec<Value> = evidence
            .diagnostics
            .iter()
            .map(|d| {
                json!({
                    "timeUnixNano": end_ns.to_string(),
                    "name": "diagnostic",
                    "attributes": attributes(&[
                        ("cdp.code", json!(d.code)),
                        ("cdp.severity", json!(d.severity)),
                        ("cdp.path", json!(d.path)),
                        ("cdp.message", json!(d.message)),
                    ]),
                })
            })
            .chain(evidence.quality.iter().map(|rule| {
                json!({
                    "timeUnixNano": end_ns.to_string(),
                    "name": "quality.rule",
                    "attributes": attributes(&[
                        ("cdp.rule", json!(rule.name)),
                        ("cdp.checked", json!(rule.checked)),
                        ("cdp.failed", json!(rule.failed)),
                    ]),
                })
            }))
            .collect();
        let common = [
            ("cdp.run_id", json!(evidence.run_id)),
            ("cdp.pipeline", json!(evidence.pipeline)),
            ("cdp.job_id", json!(evidence.job_id)),
        ];
        let mut root_attributes = common.to_vec();
        root_attributes.extend([
            ("cdp.status", json!(evidence.status)),
            ("cdp.executor", json!(evidence.executor)),
            ("cdp.plan_hash", json!(evidence.plan_hash)),
            ("cdp.rows_read", json!(evidence.counts.read)),
            ("cdp.rows_written", json!(evidence.counts.written)),
            (
                "cdp.quarantined",
                json!(evidence.counts.quarantined_by_rules),
            ),
        ]);
        let first_error = evidence
            .diagnostics
            .iter()
            .find(|d| d.severity == "error")
            .map(|d| format!("{}: {}", d.code, d.message));
        let mut spans = vec![json!({
            "traceId": trace_id,
            "spanId": root,
            "name": "pipeline.run",
            "kind": 1,
            "startTimeUnixNano": start_ns.to_string(),
            "endTimeUnixNano": end_ns.max(start_ns).to_string(),
            "attributes": attributes(&root_attributes),
            "events": events,
            "status": if ok { json!({ "code": 1 }) } else { json!({ "code": 2, "message": first_error }) },
        })];
        for stage in &evidence.spans {
            let mut stage_attributes = common.to_vec();
            stage_attributes.push(("cdp.stage", json!(stage.stage)));
            if stage.stage == "read_transform_write" {
                stage_attributes.push(("cdp.operators", json!(evidence.operators.join(", "))));
            }
            spans.push(json!({
                "traceId": trace_id,
                "spanId": span_id(&evidence.run_id, &stage.stage),
                "parentSpanId": root,
                "name": stage.stage,
                "kind": 1,
                "startTimeUnixNano": stage.start_ns.to_string(),
                "endTimeUnixNano": stage.end_ns.to_string(),
                "attributes": attributes(&stage_attributes),
            }));
        }
        let resource: Vec<Value> = self
            .resource
            .iter()
            .map(|(k, v)| attribute(k, &json!(v)))
            .collect();
        json!({
            "resourceSpans": [{
                "resource": { "attributes": resource },
                "scopeSpans": [{
                    "scope": { "name": "cdp", "version": env!("CARGO_PKG_VERSION") },
                    "spans": spans,
                }],
            }],
        })
    }

    /// Sends a trace.
    ///
    /// # Errors
    /// Returns a `PLAT-OTEL-001` warning when the collector cannot be
    /// reached or refuses the trace.
    pub fn send(&self, trace: &Value) -> Result<(), Diagnostic> {
        let mut request = self
            .agent
            .post(&self.url)
            .set("Content-Type", "application/json");
        for (name, value) in &self.headers {
            request = request.set(name, value);
        }
        request
            .send_string(&trace.to_string())
            .map(|_| ())
            .map_err(|e| {
                let message = match e {
                    ureq::Error::Status(status, _) => {
                        format!("{} refused the trace: HTTP {status}", self.url)
                    }
                    ureq::Error::Transport(t) => format!("cannot reach {}: {}", self.url, t.kind()),
                };
                Diagnostic::invalid("opentelemetry", message)
                    .with_code("PLAT-OTEL-001")
                    .with_remediation(
                        "check OTEL_EXPORTER_OTLP_ENDPOINT; the run itself is not affected",
                    )
                    .warning()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn otel_lists_parse_and_decode() {
        assert_eq!(
            pairs("api-key=a%20b, x-tenant = pilot ,broken"),
            [
                ("api-key".to_owned(), "a b".to_owned()),
                ("x-tenant".to_owned(), "pilot".to_owned())
            ]
        );
    }

    #[test]
    fn a_trace_has_a_root_and_one_span_per_stage() {
        let exporter = Exporter {
            url: String::new(),
            headers: vec![],
            resource: vec![("service.name".into(), "cdp-pipeline".into())],
            agent: connectors::http::builder().build(),
        };
        let evidence = Evidence {
            run_id: "r1".into(),
            pipeline: "orders".into(),
            status: "failed".into(),
            job_id: Some(7),
            spans: vec![
                StageSpan {
                    stage: "plan".into(),
                    start_ns: 10,
                    end_ns: 20,
                },
                StageSpan {
                    stage: "read_transform_write".into(),
                    start_ns: 20,
                    end_ns: 90,
                },
            ],
            operators: vec!["op-0000 filter".into()],
            diagnostics: vec![crate::evidence::DiagnosticRecord {
                code: "PLAT-SRC-001".into(),
                severity: "error".into(),
                path: Some("spec.source".into()),
                message: "gone".into(),
            }],
            ..Evidence::default()
        };
        let trace = exporter.trace(&evidence, 5, 100);
        let spans = trace["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .unwrap();
        assert_eq!(spans.len(), 3);
        let root = &spans[0];
        assert_eq!(root["traceId"].as_str().unwrap().len(), 32);
        assert_eq!(
            root["traceId"],
            crate::openlineage::run_uuid("r1").replace('-', "")
        );
        assert_eq!(root["status"]["code"], 2);
        assert_eq!(root["events"][0]["name"], "diagnostic");
        assert!(
            spans[1..]
                .iter()
                .all(|s| s["parentSpanId"] == root["spanId"])
        );
        assert_eq!(spans[2]["startTimeUnixNano"], "20");
        let job = root["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["key"] == "cdp.job_id")
            .unwrap();
        assert_eq!(job["value"]["intValue"], "7");
        let operators = spans[2]["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["key"] == "cdp.operators")
            .unwrap();
        assert_eq!(operators["value"]["stringValue"], "op-0000 filter");
    }
}
