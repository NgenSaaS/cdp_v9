//! Versioned declarative pipeline contract. It deliberately contains no executor details.
//!
//! The current contract is `platform/v2` (ADR-0010): capability `profile`, run
//! `lifecycle` and data-movement `execution` are separate settings, and an
//! optional `solution` template pre-fills them. `platform/v1` and `platform/v0`
//! documents are migrated on load with a warning diagnostic per rewritten field.
pub mod overlay;
pub mod params;
pub mod schema;
pub mod sql;
pub mod validation;
use platform_core::{
    API_VERSION_CURRENT, API_VERSION_V1, API_VERSION_V2, Diagnostic, Identifier, SecretProvider,
    SecretReference, SecretValue,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Capability set and resource class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    #[default]
    Lean,
    Standard,
    Analytical,
    Enterprise,
}

/// How much memory a profile's runs may use, and how (E1-6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryPolicy {
    /// Rows per batch when the source does not set `batch_size`.
    pub batch_size: usize,
    /// Batches a source reader may queue ahead of the pipeline (per
    /// partition) before it waits: the backpressure bound.
    pub in_flight_batches: usize,
    /// The process's peak resident memory budget; a run above it is
    /// flagged in its evidence (`PLAT-MEM-001`).
    pub memory_limit_mb: u64,
    /// `DataFusion`'s memory pool; sorts, joins and aggregates spill beyond it.
    pub datafusion_pool_mb: u64,
}

impl Profile {
    /// The profile's memory policy. `CDP_MEMORY_LIMIT_MB` and
    /// `CDP_DATAFUSION_MEMORY_MB` override the two limits for a deployment.
    #[must_use]
    pub fn memory_policy(self) -> MemoryPolicy {
        let (batch_size, in_flight_batches, memory_limit_mb, datafusion_pool_mb) = match self {
            Self::Lean => (8_192, 2, 512, 256),
            Self::Standard => (8_192, 4, 2_048, 1_024),
            Self::Analytical | Self::Enterprise => (32_768, 8, 8_192, 4_096),
        };
        let env = |name: &str, default: u64| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(default)
        };
        MemoryPolicy {
            batch_size,
            in_flight_batches,
            memory_limit_mb: env("CDP_MEMORY_LIMIT_MB", memory_limit_mb),
            datafusion_pool_mb: env("CDP_DATAFUSION_MEMORY_MB", datafusion_pool_mb),
        }
    }
}

/// When a pipeline runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lifecycle {
    OneTime,
    Scheduled,
    Continuous,
}

/// How a pipeline moves data. When absent, the planner infers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Batch,
    Incremental,
    Streaming,
    Hybrid,
}

/// Named templates that pre-fill profile, lifecycle, execution and policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Solution {
    OneTimeIngestion,
    ScheduledElt,
    BiDataProduct,
    CdcRealtime,
    AimlDataProduct,
    DataMarketplace,
}

impl Solution {
    pub const ALL: [Self; 6] = [
        Self::OneTimeIngestion,
        Self::ScheduledElt,
        Self::BiDataProduct,
        Self::CdcRealtime,
        Self::AimlDataProduct,
        Self::DataMarketplace,
    ];

    /// Default `spec` fields contributed by the template. Explicit fields in the
    /// document always win.
    #[must_use]
    pub fn defaults(self) -> Value {
        match self {
            Self::OneTimeIngestion => json!({
                "lifecycle": "one_time", "execution": "batch",
                "quality": { "level": "standard" }
            }),
            Self::ScheduledElt => json!({
                "lifecycle": "scheduled", "execution": "incremental",
                "state": { "checkpoint": true }
            }),
            Self::BiDataProduct => json!({
                "lifecycle": "scheduled", "execution": "incremental",
                "state": { "checkpoint": true }, "quality": { "level": "high" }
            }),
            Self::CdcRealtime => json!({
                "lifecycle": "continuous", "execution": "streaming",
                "state": { "checkpoint": true }
            }),
            Self::AimlDataProduct => json!({
                "profile": "analytical", "lifecycle": "scheduled", "execution": "hybrid",
                "state": { "checkpoint": true }
            }),
            Self::DataMarketplace => json!({
                "lifecycle": "continuous", "execution": "batch", "poll_interval": "15m",
                "quality": { "level": "high" }
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    /// Five-field cron expression: minute hour day-of-month month day-of-week.
    pub cron: String,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    /// What the scheduler does with fire times it missed (scheduler down,
    /// or a run still going): `run_once` (default), `catch_up` or `skip`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub misfire: Misfire,
    /// Pipelines whose run for the same fire time must succeed first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    /// Attempts after the first one, with exponential backoff (default 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retries: Option<u32>,
}
fn default_timezone() -> String {
    "UTC".into()
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

/// The scheduler's policy for missed fire times.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Misfire {
    /// One run for the most recent missed fire time.
    #[default]
    RunOnce,
    /// One run for every missed fire time, oldest first (at most 100).
    CatchUp,
    /// No runs for missed fire times; wait for the next one.
    Skip,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateSpec {
    #[serde(default)]
    pub checkpoint: bool,
    /// Checkpoint store reference, e.g. `file:///var/lib/cdp` or `postgresql`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QualityLevel {
    #[default]
    Standard,
    High,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualitySpec {
    #[serde(default)]
    pub level: QualityLevel,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metadata {
    pub name: Identifier,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub connector: String,
    #[serde(default)]
    pub config: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<SecretReference>,
    /// How the dataset appears in the catalog and in lineage (E7-5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<CatalogInfo>,
}

/// Catalog metadata for the dataset an endpoint reads or writes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogInfo {
    /// Overrides the derived namespace, e.g. `postgres://warehouse:5432`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// Overrides the derived name, e.g. `sales.public.orders`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Column → classifications, e.g. `email: [pii]`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub classification: BTreeMap<String, Vec<String>>,
}
impl Endpoint {
    /// Resolves only at the connector boundary; the pipeline document retains
    /// a reference and never contains the plaintext value.
    pub fn resolve_secret(
        &self,
        provider: &dyn SecretProvider,
    ) -> Result<Option<SecretValue>, Diagnostic> {
        self.secret
            .as_ref()
            .map(|reference| provider.resolve(reference))
            .transpose()
    }

    /// Reads a string config value, resolving a `secret://` reference through
    /// `provider`. Plain values are returned as-is.
    ///
    /// # Errors
    /// Returns a diagnostic when the key is missing, not a string, or the
    /// reference cannot be resolved.
    pub fn config_value(
        &self,
        key: &str,
        provider: &dyn SecretProvider,
    ) -> Result<SecretValue, Diagnostic> {
        let raw = self
            .config
            .get(key)
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Diagnostic::invalid(
                    format!("connector.config.{key}"),
                    "a non-empty string is required",
                )
            })?;
        match SecretReference::parse_uri(raw) {
            Some(reference) => provider.resolve(&reference?),
            None => Ok(SecretValue::from_config(raw)),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Transformation {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, flatten)]
    pub arguments: BTreeMap<String, Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub solution: Option<Solution>,
    /// Typed run parameters, used elsewhere in `spec` as `${name}` (E2-6).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parameters: BTreeMap<String, params::ParameterSpec>,
    #[serde(default)]
    pub profile: Profile,
    pub lifecycle: Lifecycle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<ExecutionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<Schedule>,
    /// Polling interval for `continuous` + `batch`, e.g. `30s`, `5m`, `1h`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_interval: Option<String>,
    /// The longest one run may take, e.g. `30m` or `6h` (E37-1). A run past it is stopped at
    /// its next batch, before its sink commits. The worker's `CDP_MAX_RUN_SECONDS` is the
    /// default and the ceiling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<StateSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality: Option<QualitySpec>,
    pub source: Endpoint,
    #[serde(default)]
    pub transformations: Vec<Transformation>,
    pub sink: Endpoint,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    pub kind: String,
    pub metadata: Metadata,
    pub spec: PipelineSpec,
    /// The values the placeholders were rendered with, built-ins included.
    #[serde(skip)]
    pub parameters: BTreeMap<String, String>,
    /// The environment overlay applied to this run, as (name, hash) (E9-6).
    #[serde(skip)]
    pub overlay: Option<(String, String)>,
}

/// Code of the warning emitted for every field rewritten by a migration.
pub const MIGRATION_CODE: &str = "PLAT-CONFIG-010";

impl Pipeline {
    /// Parses YAML of any supported version, migrating older documents.
    ///
    /// # Errors
    /// Returns diagnostics when the document is malformed or its version unsupported.
    pub fn parse_yaml(input: &str) -> Result<Self, Vec<Diagnostic>> {
        Self::load_yaml(input).map(|(pipeline, _)| pipeline)
    }

    /// Parses JSON of any supported version, migrating older documents.
    ///
    /// # Errors
    /// Returns diagnostics when the document is malformed or its version unsupported.
    pub fn parse_json(input: &str) -> Result<Self, Vec<Diagnostic>> {
        let value: Value = serde_json::from_str(input).map_err(|e| vec![parse_error(&e)])?;
        Self::from_value(value).map(|(pipeline, _)| pipeline)
    }

    /// Parses YAML and also returns migration notes (warnings).
    ///
    /// # Errors
    /// Returns diagnostics when the document is malformed or its version unsupported.
    pub fn load_yaml(input: &str) -> Result<(Self, Vec<Diagnostic>), Vec<Diagnostic>> {
        Self::load_yaml_with(input, &params::RunParameters::default())
    }

    /// Parses YAML, rendering its `${...}` placeholders with the run's
    /// parameters, and also returns migration notes (warnings).
    ///
    /// # Errors
    /// Returns diagnostics when the document is malformed, its version
    /// unsupported or a parameter missing or invalid.
    pub fn load_yaml_with(
        input: &str,
        run: &params::RunParameters,
    ) -> Result<(Self, Vec<Diagnostic>), Vec<Diagnostic>> {
        let value: Value = serde_yaml_ng::from_str(input).map_err(|e| vec![parse_error(&e)])?;
        Self::from_value_with(value, run)
    }

    /// Converts a document of any supported version into the current contract,
    /// applying any `solution` template, and returns migration notes.
    ///
    /// # Errors
    /// Returns diagnostics when the version is unsupported or the shape is invalid.
    pub fn from_value(value: Value) -> Result<(Self, Vec<Diagnostic>), Vec<Diagnostic>> {
        Self::from_value_with(value, &params::RunParameters::default())
    }

    /// [`Self::from_value`], rendering placeholders with the run's parameters.
    ///
    /// # Errors
    /// Returns diagnostics when the version is unsupported, the shape is
    /// invalid or a parameter missing or invalid.
    pub fn from_value_with(
        mut value: Value,
        run: &params::RunParameters,
    ) -> Result<(Self, Vec<Diagnostic>), Vec<Diagnostic>> {
        let version = value
            .get("apiVersion")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                vec![
                    Diagnostic::invalid("apiVersion", "apiVersion is required")
                        .with_code("PLAT-CONFIG-001"),
                ]
            })?
            .to_owned();
        let mut notes = Vec::new();
        match version.as_str() {
            API_VERSION_V2 => {}
            "platform/v0" | API_VERSION_V1 => migrate_v1_to_v2(&mut value, &version, &mut notes)?,
            other => {
                return Err(vec![
                    Diagnostic::invalid(
                        "apiVersion",
                        format!("unsupported pipeline apiVersion '{other}'"),
                    )
                    .with_code("PLAT-CONFIG-001")
                    .with_remediation("use platform/v2"),
                ]);
            }
        }
        apply_solution_template(&mut value)?;
        if let Some(overlay) = &run.overlay {
            overlay.apply(&mut value).map_err(|d| vec![d])?;
        }
        let parameters = params::render(&mut value, run)?;
        sql::expand(&mut value).map_err(|d| vec![d])?;
        let mut pipeline: Self =
            serde_json::from_value(value).map_err(|e| vec![parse_error(&e)])?;
        pipeline.parameters = parameters;
        pipeline.overlay = run
            .overlay
            .as_ref()
            .map(|o| (o.environment().to_owned(), o.hash()));
        Ok((pipeline, notes))
    }

    /// Kept for callers of the v9 API; migrates any supported version to the current contract.
    ///
    /// # Errors
    /// Returns a message when the document cannot be migrated.
    pub fn migrate_to_current(value: Value) -> Result<Self, String> {
        Self::from_value(value).map(|(p, _)| p).map_err(|d| {
            d.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        })
    }

    #[must_use]
    pub fn is_current(&self) -> bool {
        self.api_version == API_VERSION_CURRENT && self.kind == "Pipeline"
    }

    /// Serialises the pipeline as `platform/v2` YAML.
    ///
    /// # Errors
    /// Returns a diagnostic if serialisation fails.
    pub fn to_yaml(&self) -> Result<String, Diagnostic> {
        serde_yaml_ng::to_string(self).map_err(|e| {
            Diagnostic::invalid("pipeline", e.to_string()).with_code("PLAT-CONFIG-002")
        })
    }

    #[must_use]
    pub fn transformation_argument<'a>(
        transformation: &'a Transformation,
        name: &str,
    ) -> Option<&'a Value> {
        transformation.arguments.get(name).or_else(|| {
            transformation
                .arguments
                .get("arguments")
                .and_then(|v| v.get(name))
        })
    }
}

fn parse_error(error: &dyn std::fmt::Display) -> Diagnostic {
    Diagnostic::invalid("pipeline", error.to_string())
        .with_code("PLAT-CONFIG-002")
        .with_remediation("fix the document so it matches the platform/v2 schema")
}

/// ADR-0010 mapping table for `platform/v0` and `platform/v1` documents.
fn migrate_v1_to_v2(
    value: &mut Value,
    from: &str,
    notes: &mut Vec<Diagnostic>,
) -> Result<(), Vec<Diagnostic>> {
    let note = |path: &str, message: String| {
        Diagnostic::invalid(path, message)
            .with_code(MIGRATION_CODE)
            .warning()
    };
    notes.push(note(
        "apiVersion",
        format!("migrated {from} to {API_VERSION_V2}"),
    ));
    value["apiVersion"] = Value::String(API_VERSION_V2.into());
    let spec = value
        .get_mut("spec")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| {
            vec![Diagnostic::invalid("spec", "spec is required").with_code("PLAT-CONFIG-002")]
        })?;
    let legacy = spec
        .get("profile")
        .and_then(Value::as_str)
        .unwrap_or("lean")
        .to_owned();
    let (profile, lifecycle, execution) = match legacy.as_str() {
        "lean" => ("lean", "one_time", "batch"),
        "standard" => ("standard", "one_time", "batch"),
        "analytical" => ("analytical", "one_time", "batch"),
        "cdc" => ("lean", "continuous", "streaming"),
        "realtime" => ("standard", "continuous", "streaming"),
        "ai_ml" => ("analytical", "scheduled", "hybrid"),
        "enterprise" => ("enterprise", "one_time", "batch"),
        other => {
            return Err(vec![
                Diagnostic::invalid("spec.profile", format!("unknown {from} profile '{other}'"))
                    .with_code("PLAT-CONFIG-002"),
            ]);
        }
    };
    spec.insert("profile".into(), Value::String(profile.into()));
    spec.insert("lifecycle".into(), Value::String(lifecycle.into()));
    spec.insert("execution".into(), Value::String(execution.into()));
    notes.push(note(
        "spec.profile",
        format!(
            "v1 profile '{legacy}' became profile={profile}, lifecycle={lifecycle}, execution={execution}"
        ),
    ));
    if execution == "streaming" && !spec.contains_key("state") {
        spec.insert("state".into(), json!({ "checkpoint": true }));
        notes.push(note(
            "spec.state",
            "streaming execution requires durable state; added state.checkpoint=true".into(),
        ));
    }
    if legacy == "ai_ml" && !spec.contains_key("schedule") {
        notes.push(note(
            "spec.schedule",
            "ai_ml became a scheduled pipeline; add spec.schedule before running it".into(),
        ));
    }
    Ok(())
}

/// Fills fields absent from `spec` with the template's defaults.
fn apply_solution_template(value: &mut Value) -> Result<(), Vec<Diagnostic>> {
    let Some(spec) = value.get_mut("spec").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    let Some(name) = spec.get("solution").cloned() else {
        return Ok(());
    };
    let solution: Solution = serde_json::from_value(name).map_err(|_| {
        vec![
            Diagnostic::invalid("spec.solution", "unknown solution template")
                .with_code("PLAT-CONFIG-002")
                .with_remediation(
                    "use one-time-ingestion, scheduled-elt, bi-data-product, cdc-realtime, aiml-data-product or data-marketplace",
                ),
        ]
    })?;
    if let Value::Object(defaults) = solution.defaults() {
        for (key, default) in defaults {
            spec.entry(key).or_insert(default);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const V2: &str = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: people }\nspec:\n  profile: lean\n  lifecycle: one_time\n  source: { connector: csv }\n  sink: { connector: postgresql }";

    #[test]
    fn round_trip_v2() {
        let p = Pipeline::parse_yaml(V2).unwrap();
        assert!(p.is_current());
        assert_eq!(p.spec.lifecycle, Lifecycle::OneTime);
        assert_eq!(p.spec.execution, None);
        let again = Pipeline::parse_yaml(&p.to_yaml().unwrap()).unwrap();
        assert_eq!(p, again);
    }

    #[test]
    fn v2_requires_lifecycle_without_a_template() {
        let doc = V2.replace("  lifecycle: one_time\n", "");
        assert!(Pipeline::parse_yaml(&doc).is_err());
    }

    #[test]
    fn supports_direct_operator_arguments() {
        let p = Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: people }\nspec:\n  profile: lean\n  source: { connector: csv }\n  transformations: [{ type: filter, field: active, operator: equals, value: true }]\n  sink: { connector: postgresql }").unwrap();
        assert_eq!(
            Pipeline::transformation_argument(&p.spec.transformations[0], "field").unwrap(),
            "active"
        );
    }

    #[test]
    fn rejects_unknown_top_level_field() {
        assert!(Pipeline::parse_yaml("apiVersion: platform/v2\nkind: Pipeline\nunknown: no\nmetadata: { name: people }\nspec: { lifecycle: one_time, source: { connector: csv }, sink: { connector: postgresql } }").is_err());
    }

    #[test]
    fn rejects_unsupported_versions() {
        let errors = Pipeline::parse_yaml(&V2.replace("platform/v2", "platform/v9")).unwrap_err();
        assert_eq!(errors[0].code, "PLAT-CONFIG-001");
    }

    #[test]
    fn migrates_every_v1_profile_per_adr_0010() {
        let cases = [
            (
                "lean",
                Profile::Lean,
                Lifecycle::OneTime,
                ExecutionMode::Batch,
            ),
            (
                "standard",
                Profile::Standard,
                Lifecycle::OneTime,
                ExecutionMode::Batch,
            ),
            (
                "analytical",
                Profile::Analytical,
                Lifecycle::OneTime,
                ExecutionMode::Batch,
            ),
            (
                "cdc",
                Profile::Lean,
                Lifecycle::Continuous,
                ExecutionMode::Streaming,
            ),
            (
                "realtime",
                Profile::Standard,
                Lifecycle::Continuous,
                ExecutionMode::Streaming,
            ),
            (
                "ai_ml",
                Profile::Analytical,
                Lifecycle::Scheduled,
                ExecutionMode::Hybrid,
            ),
            (
                "enterprise",
                Profile::Enterprise,
                Lifecycle::OneTime,
                ExecutionMode::Batch,
            ),
        ];
        for (legacy, profile, lifecycle, execution) in cases {
            let doc = format!(
                "apiVersion: platform/v1\nkind: Pipeline\nmetadata: {{ name: p }}\nspec: {{ profile: {legacy}, source: {{ connector: csv }}, sink: {{ connector: postgresql }} }}"
            );
            let (p, notes) = Pipeline::load_yaml(&doc).unwrap();
            assert!(p.is_current(), "{legacy}");
            assert_eq!(
                (p.spec.profile, p.spec.lifecycle, p.spec.execution),
                (profile, lifecycle, Some(execution)),
                "{legacy}"
            );
            assert!(
                notes
                    .iter()
                    .all(|n| n.code == MIGRATION_CODE && !n.is_error())
            );
            if execution == ExecutionMode::Streaming {
                assert!(p.spec.state.unwrap().checkpoint, "{legacy}");
            }
        }
    }

    #[test]
    fn migrates_v0_when_the_shape_is_compatible() {
        let pipeline = Pipeline::migrate_to_current(json!({"apiVersion":"platform/v0","kind":"Pipeline","metadata":{"name":"people"},"spec":{"profile":"lean","source":{"connector":"csv"},"sink":{"connector":"postgresql"}}})).unwrap();
        assert!(pipeline.is_current());
    }

    #[test]
    fn solution_template_fills_only_missing_fields() {
        let doc = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: orders }\nspec:\n  solution: cdc-realtime\n  source: { connector: postgresql }\n  sink: { connector: postgresql }";
        let p = Pipeline::parse_yaml(doc).unwrap();
        assert_eq!(p.spec.lifecycle, Lifecycle::Continuous);
        assert_eq!(p.spec.execution, Some(ExecutionMode::Streaming));
        assert!(p.spec.state.as_ref().unwrap().checkpoint);

        let overridden = doc.replace(
            "solution: cdc-realtime",
            "solution: cdc-realtime\n  execution: batch\n  poll_interval: 30s",
        );
        let p = Pipeline::parse_yaml(&overridden).unwrap();
        assert_eq!(p.spec.execution, Some(ExecutionMode::Batch));
    }

    #[test]
    fn every_solution_template_produces_a_valid_shape() {
        for solution in Solution::ALL {
            let name = serde_json::to_value(solution).unwrap();
            let doc = json!({"apiVersion":"platform/v2","kind":"Pipeline","metadata":{"name":"t"},
                "spec":{"solution":name,"source":{"connector":"csv"},"sink":{"connector":"postgresql"}}});
            assert!(Pipeline::from_value(doc).is_ok(), "{solution:?}");
        }
    }

    #[test]
    fn unknown_solution_is_rejected() {
        let doc = V2.replace("profile: lean", "solution: nope");
        assert!(Pipeline::parse_yaml(&doc).is_err());
    }

    #[test]
    fn endpoint_resolves_only_a_secret_reference() {
        let endpoint = Endpoint {
            connector: "postgresql".into(),
            config: Value::Null,
            secret: Some(SecretReference {
                provider: "memory".into(),
                key: "db".into(),
            }),
            catalog: None,
        };
        let mut provider = platform_core::MemorySecretProvider::default();
        provider.insert("memory", "db", "not-for-logs");
        assert_eq!(
            endpoint
                .resolve_secret(&provider)
                .unwrap()
                .unwrap()
                .to_string(),
            "[REDACTED]"
        );
    }

    #[test]
    fn config_value_resolves_secret_uris_and_passes_plain_values() {
        let endpoint = Endpoint {
            connector: "postgresql".into(),
            config: json!({"url": "secret://memory/pg", "table": "people"}),
            secret: None,
            catalog: None,
        };
        let mut provider = platform_core::MemorySecretProvider::default();
        provider.insert("memory", "pg", "postgres://u:p@h/db");
        assert_eq!(
            endpoint
                .config_value("url", &provider)
                .unwrap()
                .expose_for_connector(),
            "postgres://u:p@h/db"
        );
        assert_eq!(
            endpoint
                .config_value("table", &provider)
                .unwrap()
                .expose_for_connector(),
            "people"
        );
        assert!(endpoint.config_value("missing", &provider).is_err());
    }
}
