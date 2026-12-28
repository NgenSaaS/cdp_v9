//! Pre-execution validation of `platform/v2` pipelines.
//!
//! Every rule emits a stable diagnostic code (see [`codes`]) so operators,
//! tests and documentation can refer to it.
use crate::{ExecutionMode, Lifecycle, Pipeline};
use platform_core::{Diagnostic, DiagnosticKind, DiagnosticSeverity, SecretReference};
use serde_json::Value;

/// Stable diagnostic codes emitted by this crate.
pub mod codes {
    pub const VERSION: &str = "PLAT-CONFIG-001";
    pub const SCHEDULE_REQUIRED: &str = "PLAT-CONFIG-020";
    pub const SCHEDULE_NOT_ALLOWED: &str = "PLAT-CONFIG-021";
    pub const ONE_TIME_STREAMING: &str = "PLAT-CONFIG-022";
    pub const POLL_INTERVAL_REQUIRED: &str = "PLAT-CONFIG-023";
    pub const POLL_INTERVAL_NOT_ALLOWED: &str = "PLAT-CONFIG-024";
    pub const STATE_REQUIRED: &str = "PLAT-CONFIG-025";
    pub const INVALID_CRON: &str = "PLAT-CONFIG-026";
    pub const INVALID_DURATION: &str = "PLAT-CONFIG-027";
    pub const SCHEDULED_STREAMING: &str = "PLAT-CONFIG-028";
    pub const INVALID_TIMEZONE: &str = "PLAT-CONFIG-029";
    pub const INLINE_CREDENTIAL_URL: &str = "PLAT-SECRET-001";
    pub const INLINE_SENSITIVE_VALUE: &str = "PLAT-SECRET-002";
    pub const MALFORMED_SECRET: &str = "PLAT-SECRET-003";
    pub const LEAN_RUNTIME: &str = "PLAT-VALIDATION-001";
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ValidationOptions {
    /// Development only: report inline credentials as warnings instead of errors.
    pub allow_inline_secrets: bool,
}

impl ValidationOptions {
    /// Reads `CDP_ALLOW_INLINE_SECRETS=1` from the environment (development only).
    #[must_use]
    pub fn from_env() -> Self {
        Self {
            allow_inline_secrets: std::env::var("CDP_ALLOW_INLINE_SECRETS").is_ok_and(|v| v == "1"),
        }
    }
}

/// Validates with strict defaults (inline credentials are errors).
#[must_use]
pub fn validate_pipeline(p: &Pipeline) -> Vec<Diagnostic> {
    validate_pipeline_with(p, ValidationOptions::default())
}

/// Checks a connector configuration for inline credentials and malformed
/// `secret://` references, as pipeline validation does. `path` prefixes the
/// diagnostics' paths.
#[must_use]
pub fn validate_config_secrets(config: &Value, path: &str) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    validate_secrets(config, path, ValidationOptions::default(), &mut out);
    out
}

#[must_use]
pub fn validate_pipeline_with(p: &Pipeline, options: ValidationOptions) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    if !p.is_current() {
        out.push(Diagnostic {
            kind: DiagnosticKind::Configuration,
            severity: DiagnosticSeverity::Error,
            code: codes::VERSION.into(),
            message: "expected apiVersion platform/v2 and kind Pipeline".into(),
            path: None,
            remediation: Some("set apiVersion to platform/v2 and kind to Pipeline".into()),
        });
    }
    validate_lifecycle(p, &mut out);
    for (path, endpoint) in [("spec.source", &p.spec.source), ("spec.sink", &p.spec.sink)] {
        if endpoint.connector.trim().is_empty() {
            out.push(
                Diagnostic::invalid(format!("{path}.connector"), "connector is required")
                    .with_remediation("choose a supported connector and provide its configuration"),
            );
        }
        validate_secrets(
            &endpoint.config,
            &format!("{path}.config"),
            options,
            &mut out,
        );
    }
    validate_lean_runtime(p, options, &mut out);
    out
}

fn rule(code: &str, path: &str, message: &str, remediation: &str) -> Diagnostic {
    Diagnostic::invalid(path, message)
        .with_code(code)
        .with_remediation(remediation)
}

/// ADR-0010 validation matrix.
/// Dependencies and retries of a schedule (E9-4).
fn validate_orchestration(name: &str, schedule: &crate::Schedule, out: &mut Vec<Diagnostic>) {
    for (index, upstream) in schedule.depends_on.iter().enumerate() {
        if upstream == name || platform_core::Identifier::parse(upstream.as_str()).is_err() {
            out.push(Diagnostic::invalid(
                format!("spec.schedule.depends_on[{index}]"),
                "name another pipeline",
            ));
        }
    }
    if schedule.retries.is_some_and(|r| r > 10) {
        out.push(Diagnostic::invalid(
            "spec.schedule.retries",
            "at most 10 retries; fix the cause instead",
        ));
    }
}

/// `spec.timeout`, the longest one run may take (E37-1).
fn validate_timeout(timeout: Option<&str>, out: &mut Vec<Diagnostic>) {
    if let Some(timeout) = timeout
        && parse_duration_seconds(timeout).is_none()
    {
        out.push(rule(
            codes::INVALID_DURATION,
            "spec.timeout",
            "timeout must be a positive number followed by s, m or h",
            "use a value such as '30m' or '6h'",
        ));
    }
}

fn validate_lifecycle(p: &Pipeline, out: &mut Vec<Diagnostic>) {
    let spec = &p.spec;
    let execution = spec.execution;
    match (spec.lifecycle, &spec.schedule) {
        (Lifecycle::Scheduled, None) => out.push(rule(
            codes::SCHEDULE_REQUIRED,
            "spec.schedule",
            "lifecycle 'scheduled' requires a schedule",
            "add spec.schedule.cron, e.g. '0 2 * * *'",
        )),
        (Lifecycle::Scheduled, Some(schedule)) => {
            if let Err(message) = validate_cron(&schedule.cron) {
                out.push(rule(
                    codes::INVALID_CRON,
                    "spec.schedule.cron",
                    &message,
                    "use five fields: minute hour day-of-month month day-of-week",
                ));
            }
            validate_orchestration(p.metadata.name.as_str(), schedule, out);
            if !valid_timezone(&schedule.timezone) {
                out.push(rule(
                    codes::INVALID_TIMEZONE,
                    "spec.schedule.timezone",
                    "timezone must be UTC or an IANA name such as Asia/Kolkata",
                    "set spec.schedule.timezone to an IANA timezone name",
                ));
            }
        }
        (_, Some(_)) => out.push(rule(
            codes::SCHEDULE_NOT_ALLOWED,
            "spec.schedule",
            "schedule is only valid with lifecycle 'scheduled'",
            "remove spec.schedule or set lifecycle to 'scheduled'",
        )),
        (_, None) => {}
    }
    if spec.lifecycle == Lifecycle::OneTime && execution == Some(ExecutionMode::Streaming) {
        out.push(rule(
            codes::ONE_TIME_STREAMING,
            "spec.execution",
            "a one_time pipeline cannot use streaming execution",
            "use lifecycle 'continuous' for streaming, or execution 'batch'",
        ));
    }
    if spec.lifecycle == Lifecycle::Scheduled && execution == Some(ExecutionMode::Streaming) {
        out.push(rule(
            codes::SCHEDULED_STREAMING,
            "spec.execution",
            "a scheduled pipeline cannot use streaming execution",
            "use lifecycle 'continuous' for streaming, or execution 'incremental'",
        ));
    }
    let polling =
        spec.lifecycle == Lifecycle::Continuous && execution == Some(ExecutionMode::Batch);
    match (&spec.poll_interval, polling) {
        (None, true) => out.push(rule(
            codes::POLL_INTERVAL_REQUIRED,
            "spec.poll_interval",
            "continuous batch execution polls and requires poll_interval",
            "add spec.poll_interval, e.g. '30s' or '5m'",
        )),
        (Some(interval), true) => {
            if parse_duration_seconds(interval).is_none() {
                out.push(rule(
                    codes::INVALID_DURATION,
                    "spec.poll_interval",
                    "poll_interval must be a positive number followed by s, m or h",
                    "use a value such as '30s', '5m' or '1h'",
                ));
            }
        }
        (Some(_), false) => out.push(rule(
            codes::POLL_INTERVAL_NOT_ALLOWED,
            "spec.poll_interval",
            "poll_interval is only valid for continuous batch execution",
            "remove spec.poll_interval",
        )),
        (None, false) => {}
    }
    validate_timeout(spec.timeout.as_deref(), out);
    if matches!(
        execution,
        Some(ExecutionMode::Incremental | ExecutionMode::Streaming)
    ) && !spec.state.as_ref().is_some_and(|s| s.checkpoint)
    {
        out.push(rule(
            codes::STATE_REQUIRED,
            "spec.state",
            "incremental and streaming execution require a durable checkpoint",
            "add spec.state.checkpoint: true",
        ));
    }
}

/// Validates a five-field cron expression (minute hour day-of-month month day-of-week).
///
/// # Errors
/// Returns a message describing the first invalid field.
pub fn validate_cron(expression: &str) -> Result<(), String> {
    const FIELDS: [(&str, u32, u32); 5] = [
        ("minute", 0, 59),
        ("hour", 0, 23),
        ("day-of-month", 1, 31),
        ("month", 1, 12),
        ("day-of-week", 0, 7),
    ];
    const MONTHS: [&str; 12] = [
        "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
    ];
    const DAYS: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];
    let parts: Vec<&str> = expression.split_whitespace().collect();
    if parts.len() != 5 {
        return Err(format!("cron must have 5 fields, found {}", parts.len()));
    }
    for (part, (name, min, max)) in parts.iter().zip(FIELDS) {
        let names: &[&str] = match name {
            "month" => &MONTHS,
            "day-of-week" => &DAYS,
            _ => &[],
        };
        let value = |token: &str| -> Option<u32> {
            token.parse::<u32>().ok().or_else(|| {
                names
                    .iter()
                    .position(|n| n.eq_ignore_ascii_case(token))
                    .and_then(|i| u32::try_from(i).ok())
                    .map(|i| if name == "month" { i + 1 } else { i })
            })
        };
        for item in part.split(',') {
            let (range, step) = match item.split_once('/') {
                Some((range, step)) => (range, Some(step)),
                None => (item, None),
            };
            if let Some(step) = step
                && step.parse::<u32>().map_or(true, |s| s == 0)
            {
                return Err(format!("invalid step in {name} field '{item}'"));
            }
            if range == "*" {
                continue;
            }
            let (low, high) = match range.split_once('-') {
                Some((low, high)) => (value(low), value(high)),
                None => (value(range), value(range)),
            };
            match (low, high) {
                (Some(low), Some(high)) if low >= min && high <= max && low <= high => {}
                _ => {
                    return Err(format!(
                        "invalid {name} field '{item}' (allowed {min}-{max})"
                    ));
                }
            }
        }
    }
    Ok(())
}

fn valid_timezone(timezone: &str) -> bool {
    timezone == "UTC"
        || (timezone.contains('/')
            && timezone.split('/').all(|part| {
                !part.is_empty()
                    && part
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '+'))
            }))
}

/// Parses `<n>s`, `<n>m` or `<n>h` into seconds; `None` when invalid or zero.
#[must_use]
pub fn parse_duration_seconds(value: &str) -> Option<u64> {
    let value = value.trim();
    let split = value.len().checked_sub(1)?;
    let (number, unit) = value.split_at(split);
    let number: u64 = number.parse().ok().filter(|n| *n > 0)?;
    let multiplier = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        _ => return None,
    };
    number.checked_mul(multiplier)
}

const SENSITIVE_KEYS: [&str; 11] = [
    "passphrase",
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "private_key",
    "access_key",
    // Object storage (E5-6): Azure account keys and SAS, GCS service accounts.
    "account_key",
    "sas_",
];

/// Rejects credentials written inline instead of `secret://` references.
fn validate_secrets(
    config: &Value,
    path: &str,
    options: ValidationOptions,
    out: &mut Vec<Diagnostic>,
) {
    let report = |out: &mut Vec<Diagnostic>, diagnostic: Diagnostic| {
        out.push(if options.allow_inline_secrets {
            diagnostic.warning()
        } else {
            diagnostic
        });
    };
    match config {
        Value::Object(map) => {
            for (key, value) in map {
                let child = format!("{path}.{key}");
                if let Value::String(text) = value {
                    if let Some(Err(error)) = SecretReference::parse_uri(text) {
                        out.push(Diagnostic {
                            path: Some(child.clone()),
                            ..error
                        });
                        continue;
                    }
                    let is_reference = text.starts_with(platform_core::SECRET_URI_PREFIX);
                    let lower = key.to_ascii_lowercase();
                    if !is_reference
                        && !text.is_empty()
                        && SENSITIVE_KEYS.iter().any(|k| lower.contains(k))
                    {
                        report(
                            out,
                            rule(
                                codes::INLINE_SENSITIVE_VALUE,
                                &child,
                                "sensitive value is written inline",
                                "replace it with a secret:// reference",
                            ),
                        );
                    }
                    if !is_reference && url_has_password(text) {
                        report(
                            out,
                            rule(
                                codes::INLINE_CREDENTIAL_URL,
                                &child,
                                "URL contains an inline password",
                                "store the URL as a secret and reference it, e.g. url: secret://warehouse-url",
                            ),
                        );
                    }
                } else {
                    validate_secrets(value, &child, options, out);
                }
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                validate_secrets(item, &format!("{path}[{index}]"), options, out);
            }
        }
        _ => {}
    }
}

fn url_has_password(text: &str) -> bool {
    let Some((_, rest)) = text.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    authority.rsplit_once('@').is_some_and(|(userinfo, _)| {
        userinfo
            .split_once(':')
            .is_some_and(|(_, pw)| !pw.is_empty())
    })
}

/// Sources the current Lean runtime reads.
const LEAN_SOURCES: &[&str] = &[
    "csv",
    "json",
    "postgresql",
    "mysql",
    "sqlserver",
    "odbc",
    "sftp",
    "api",
    "postgresql_cdc",
    "mysql_cdc",
    "sqlserver_cdc",
    "snowflake",
    "databricks",
    "bigquery",
    "nats",
    "kafka",
    "excel",
    "parquet",
    "delta",
    "iceberg",
    "fixed_width",
];

/// Sinks the current Lean runtime writes.
const LEAN_SINKS: &[&str] = &[
    "postgresql",
    "mysql",
    "sqlserver",
    "odbc",
    "sftp",
    "parquet",
    "csv",
    "iceberg",
    "nats",
    "kafka",
    "snowflake",
    "databricks",
    "bigquery",
];

/// Capability checks for the current Lean runtime; these move into connector
/// and executor capability declarations when the planner drives execution (E3).
fn validate_lean_runtime(p: &Pipeline, options: ValidationOptions, out: &mut Vec<Diagnostic>) {
    if !LEAN_SOURCES.contains(&p.spec.source.connector.as_str()) {
        out.push(Diagnostic::invalid(
            "spec.source.connector",
            "lean runtime supports csv, json, excel, parquet, delta, iceberg, fixed_width, postgresql, mysql, sqlserver, odbc, sftp, api, nats, kafka, postgresql_cdc, mysql_cdc, sqlserver_cdc, snowflake, databricks or bigquery sources",
        ));
    }
    if !LEAN_SINKS.contains(&p.spec.sink.connector.as_str()) {
        out.push(Diagnostic::invalid(
            "spec.sink.connector",
            "lean runtime supports postgresql, mysql, sqlserver, odbc, sftp, iceberg, nats, kafka, snowflake, databricks, bigquery, csv and parquet sinks",
        ));
    }
    for (index, transformation) in p.spec.transformations.iter().enumerate() {
        if !matches!(
            transformation.kind.as_str(),
            "filter"
                | "project"
                | "derive"
                | "cast"
                | "deduplicate"
                | "sort"
                | "quality"
                | "join"
                | "lookup"
                | "aggregate"
                | "window"
                | "normalize"
                | "denormalize"
        ) {
            out.push(Diagnostic::invalid(
                format!("spec.transformations[{index}].type"),
                "use filter, project, derive, cast, deduplicate, sort, quality, join, lookup, aggregate, window, normalize or denormalize",
            ));
        }
        // A join or lookup reads another dataset: its settings follow the
        // same secret rules as the source and sink.
        if let Some(with) = Pipeline::transformation_argument(transformation, "with") {
            if with.get("connector").and_then(Value::as_str).is_none() {
                out.push(Diagnostic::invalid(
                    format!("spec.transformations[{index}].with.connector"),
                    "give the connector of the other dataset",
                ));
            }
            if let Some(config) = with.get("config") {
                validate_secrets(
                    config,
                    &format!("spec.transformations[{index}].with.config"),
                    options,
                    out,
                );
            }
        }
        let predicate_field = Pipeline::transformation_argument(transformation, "predicate")
            .and_then(|value| value.get("field"));
        let has_expression = ["expression", "condition"]
            .iter()
            .any(|key| Pipeline::transformation_argument(transformation, key).is_some());
        if transformation.kind == "filter"
            && !has_expression
            && Pipeline::transformation_argument(transformation, "field")
                .or(predicate_field)
                .is_none()
        {
            out.push(Diagnostic::invalid(
                format!("spec.transformations[{index}].field"),
                "filter requires field or expression",
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pipeline(spec_extra: &str) -> Pipeline {
        Pipeline::parse_yaml(&format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: p }}\nspec:\n{spec_extra}\n  source: {{ connector: csv }}\n  sink: {{ connector: postgresql, config: {{ table: t }} }}"
        ))
        .unwrap()
    }

    fn codes_of(p: &Pipeline) -> Vec<String> {
        validate_pipeline(p)
            .into_iter()
            .filter(Diagnostic::is_error)
            .map(|d| d.code)
            .collect()
    }

    #[test]
    fn valid_one_time_batch_has_no_errors() {
        assert_eq!(
            codes_of(&pipeline("  lifecycle: one_time\n  execution: batch")),
            Vec::<String>::new()
        );
    }

    #[test]
    fn reports_version_error() {
        let mut p = pipeline("  lifecycle: one_time");
        p.api_version = "platform/v0".into();
        assert_eq!(codes_of(&p), vec![codes::VERSION]);
    }

    #[test]
    fn enforces_the_adr_0010_matrix() {
        let cases: [(&str, &str); 11] = [
            ("  lifecycle: scheduled", codes::SCHEDULE_REQUIRED),
            (
                "  lifecycle: one_time\n  schedule: { cron: '0 2 * * *' }",
                codes::SCHEDULE_NOT_ALLOWED,
            ),
            (
                "  lifecycle: one_time\n  execution: streaming\n  state: { checkpoint: true }",
                codes::ONE_TIME_STREAMING,
            ),
            (
                "  lifecycle: scheduled\n  schedule: { cron: '0 2 * * *' }\n  execution: streaming\n  state: { checkpoint: true }",
                codes::SCHEDULED_STREAMING,
            ),
            (
                "  lifecycle: continuous\n  execution: batch",
                codes::POLL_INTERVAL_REQUIRED,
            ),
            (
                "  lifecycle: one_time\n  poll_interval: 30s",
                codes::POLL_INTERVAL_NOT_ALLOWED,
            ),
            (
                "  lifecycle: continuous\n  execution: batch\n  poll_interval: 30x",
                codes::INVALID_DURATION,
            ),
            (
                "  lifecycle: one_time\n  timeout: soon",
                codes::INVALID_DURATION,
            ),
            (
                "  lifecycle: continuous\n  execution: streaming",
                codes::STATE_REQUIRED,
            ),
            (
                "  lifecycle: scheduled\n  schedule: { cron: '61 2 * * *' }",
                codes::INVALID_CRON,
            ),
            (
                "  lifecycle: scheduled\n  schedule: { cron: '0 2 * * *', timezone: 'not a zone' }",
                codes::INVALID_TIMEZONE,
            ),
        ];
        for (spec, expected) in cases {
            assert_eq!(codes_of(&pipeline(spec)), vec![expected], "{spec}");
        }
    }

    #[test]
    fn accepts_valid_lifecycle_combinations() {
        for spec in [
            "  lifecycle: scheduled\n  schedule: { cron: '*/15 1-5 * JAN-MAR mon-fri', timezone: Asia/Kolkata }\n  execution: incremental\n  state: { checkpoint: true }",
            "  lifecycle: continuous\n  execution: batch\n  poll_interval: 5m",
            "  lifecycle: one_time\n  timeout: 6h",
            "  lifecycle: continuous\n  execution: streaming\n  state: { checkpoint: true }",
            "  solution: cdc-realtime",
        ] {
            assert_eq!(codes_of(&pipeline(spec)), Vec::<String>::new(), "{spec}");
        }
    }

    #[test]
    fn cron_parser_edge_cases() {
        assert!(validate_cron("0 0 1 1 0").is_ok());
        assert!(validate_cron("0 0 * * 7").is_ok());
        assert!(validate_cron("0 0 * *").is_err());
        assert!(validate_cron("*/0 * * * *").is_err());
        assert!(validate_cron("0 0 0 * *").is_err());
        assert!(validate_cron("0 0 * 13 *").is_err());
        assert!(validate_cron("5-1 * * * *").is_err());
    }

    #[test]
    fn duration_parser() {
        assert_eq!(parse_duration_seconds("30s"), Some(30));
        assert_eq!(parse_duration_seconds("5m"), Some(300));
        assert_eq!(parse_duration_seconds("2h"), Some(7200));
        for bad in ["0s", "s", "", "10d", "-1m"] {
            assert_eq!(parse_duration_seconds(bad), None, "{bad}");
        }
    }

    #[test]
    fn rejects_inline_credentials_and_accepts_references() {
        let p = |config: &str| {
            Pipeline::parse_yaml(&format!(
                "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: p }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv }}\n  sink: {{ connector: postgresql, config: {config} }}"
            ))
            .unwrap()
        };
        assert_eq!(
            codes_of(&p("{ url: 'postgres://u:pw@db/x', table: t }")),
            vec![codes::INLINE_CREDENTIAL_URL]
        );
        assert_eq!(
            codes_of(&p(
                "{ url: 'postgres://db/x', auth: { password: hunter2 } }"
            )),
            vec![codes::INLINE_SENSITIVE_VALUE]
        );
        assert_eq!(
            codes_of(&p("{ url: 'secret://bad name' }")),
            vec![codes::MALFORMED_SECRET]
        );
        assert_eq!(
            codes_of(&p(
                "{ url: 'secret://lean-pg-url', password: 'secret://env/PGPASS' }"
            )),
            Vec::<String>::new()
        );
        assert_eq!(
            codes_of(&p("{ url: 'postgres://user@db/x' }")),
            Vec::<String>::new()
        );
    }

    #[test]
    fn development_override_downgrades_inline_secrets_to_warnings() {
        let p = Pipeline::parse_yaml("apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: p }\nspec:\n  lifecycle: one_time\n  source: { connector: csv }\n  sink: { connector: postgresql, config: { url: 'postgres://u:pw@db/x' } }").unwrap();
        let diagnostics = validate_pipeline_with(
            &p,
            ValidationOptions {
                allow_inline_secrets: true,
            },
        );
        assert_eq!(diagnostics.len(), 1);
        assert!(!diagnostics[0].is_error());
        assert!(!diagnostics[0].message.contains("pw"));
    }
}
