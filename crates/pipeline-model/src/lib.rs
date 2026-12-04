//! Versioned declarative pipeline contract. It deliberately contains no executor details.
use platform_core::{API_VERSION_V1, Identifier, SecretProvider, SecretReference, SecretValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    Lean,
    Standard,
    Analytical,
    Cdc,
    Realtime,
    AiMl,
    Enterprise,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Metadata {
    pub name: Identifier,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub connector: String,
    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default)]
    pub secret: Option<SecretReference>,
}
impl Endpoint {
    /// Resolves only at the connector boundary; the pipeline document retains
    /// a reference and never contains the plaintext value.
    pub fn resolve_secret(
        &self,
        provider: &dyn SecretProvider,
    ) -> Result<Option<SecretValue>, platform_core::Diagnostic> {
        self.secret
            .as_ref()
            .map(|reference| provider.resolve(reference))
            .transpose()
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Transformation {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, flatten)]
    pub arguments: BTreeMap<String, serde_json::Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineSpec {
    pub profile: Profile,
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
}
impl Pipeline {
    pub fn parse_yaml(input: &str) -> Result<Self, serde_yaml_ng::Error> {
        serde_yaml_ng::from_str(input)
    }
    pub fn parse_json(input: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(input)
    }

    /// Converts an explicitly supported legacy document to the current contract.
    /// The migration is intentionally narrow: any semantic change needs its own migration.
    pub fn migrate_to_v1(mut value: serde_json::Value) -> Result<Self, String> {
        let version = value
            .get("apiVersion")
            .and_then(serde_json::Value::as_str)
            .ok_or("missing apiVersion")?;
        match version {
            API_VERSION_V1 => serde_json::from_value(value).map_err(|error| error.to_string()),
            "platform/v0" => {
                value["apiVersion"] = serde_json::Value::String(API_VERSION_V1.into());
                serde_json::from_value(value).map_err(|error| error.to_string())
            }
            other => Err(format!("unsupported pipeline apiVersion '{other}'")),
        }
    }
    pub fn is_v1(&self) -> bool {
        self.api_version == API_VERSION_V1 && self.kind == "Pipeline"
    }
    #[must_use]
    pub fn transformation_argument<'a>(
        transformation: &'a Transformation,
        name: &str,
    ) -> Option<&'a serde_json::Value> {
        transformation.arguments.get(name).or_else(|| {
            transformation
                .arguments
                .get("arguments")
                .and_then(|v| v.get(name))
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn round_trip_v1() {
        let input = "apiVersion: platform/v1\nkind: Pipeline\nmetadata: { name: people }\nspec:\n  profile: lean\n  source: { connector: csv }\n  sink: { connector: postgresql }";
        let p = Pipeline::parse_yaml(input).unwrap();
        assert!(p.is_v1());
        assert_eq!(p.metadata.name.as_str(), "people");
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
        assert!(Pipeline::parse_yaml("apiVersion: platform/v1\nkind: Pipeline\nunknown: no\nmetadata: { name: people }\nspec: { profile: lean, source: { connector: csv }, sink: { connector: postgresql } }").is_err());
    }
    #[test]
    fn migrates_v0_only_when_the_shape_is_compatible() {
        let pipeline = Pipeline::migrate_to_v1(serde_json::json!({"apiVersion":"platform/v0","kind":"Pipeline","metadata":{"name":"people"},"spec":{"profile":"lean","source":{"connector":"csv"},"sink":{"connector":"postgresql"}}})).unwrap();
        assert!(pipeline.is_v1());
    }
    #[test]
    fn endpoint_resolves_only_a_secret_reference() {
        let endpoint = Endpoint {
            connector: "postgresql".into(),
            config: serde_json::Value::Null,
            secret: Some(SecretReference {
                provider: "memory".into(),
                key: "db".into(),
            }),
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
}
