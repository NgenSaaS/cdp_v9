//! Environment overlays (E9-6).
//!
//! A pipeline is registered once and promoted dev → test → prod as the same
//! document. What differs between environments (a path, a table, a
//! non-secret endpoint, a parameter default) lives in an overlay that the
//! environment applies when it runs the pipeline:
//!
//! ```yaml
//! apiVersion: platform/v2
//! kind: Overlay
//! metadata: { name: prod }
//! spec:
//!   parameters: { region: south }          # defaults for declared parameters
//!   defaults:                              # patched into every pipeline
//!     sink: { config: { schema: prod } }
//!   pipelines:
//!     orders-daily:
//!       source: { config: { path: /data/prod/orders.csv } }
//! ```
//!
//! An overlay can only patch `source.config` and `sink.config` (JSON merge
//! patch: an object merges, `null` removes) and the defaults of declared
//! parameters. It cannot change transformations, lifecycle, schedule or
//! connectors, so the logic that was tested is the logic that runs. Secrets
//! stay `secret://` references, resolved by each environment's provider.
use platform_core::Diagnostic;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// A malformed overlay, or one that patches something it may not.
pub const INVALID: &str = "PLAT-ENV-001";

/// A patch of one endpoint's `config`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointPatch {
    pub config: Map<String, Value>,
}

/// What an overlay changes in one pipeline.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Patch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<EndpointPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink: Option<EndpointPatch>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    #[serde(default)]
    parameters: BTreeMap<String, Value>,
    #[serde(default)]
    defaults: Patch,
    #[serde(default)]
    pipelines: BTreeMap<String, Patch>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    name: String,
}

/// An environment's overlay.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Overlay {
    #[serde(rename = "apiVersion")]
    api_version: String,
    kind: String,
    metadata: Metadata,
    #[serde(default)]
    spec: Spec,
}

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("overlay", message).with_code(INVALID)
}

impl Overlay {
    /// Parses and checks an overlay document.
    ///
    /// # Errors
    /// Returns [`INVALID`] for a malformed document or an unknown field.
    pub fn parse_yaml(input: &str) -> Result<Self, Diagnostic> {
        let overlay: Self = serde_yaml_ng::from_str(input).map_err(|e| invalid(e.to_string()))?;
        if overlay.api_version != crate::API_VERSION_V2 || overlay.kind != "Overlay" {
            return Err(invalid(
                "expected apiVersion: platform/v2 and kind: Overlay",
            ));
        }
        if platform_core::Identifier::parse(overlay.metadata.name.as_str()).is_err() {
            return Err(invalid(
                "metadata.name must be an identifier: lower-case letters, digits and hyphens",
            ));
        }
        Ok(overlay)
    }

    /// The environment's name.
    #[must_use]
    pub fn environment(&self) -> &str {
        &self.metadata.name
    }

    /// SHA-256 of the overlay's canonical JSON, recorded in run evidence.
    #[must_use]
    pub fn hash(&self) -> String {
        let json = serde_json::to_vec(self).unwrap_or_default();
        Sha256::digest(&json)
            .iter()
            .fold(String::with_capacity(64), |mut out, byte| {
                use std::fmt::Write as _;
                let _ = write!(out, "{byte:02x}");
                out
            })
    }

    /// Applies the overlay to a pipeline document: the defaults, then the
    /// pipeline's own patch, then parameter defaults.
    ///
    /// # Errors
    /// Returns [`INVALID`] when the document is not a pipeline with the
    /// endpoints being patched.
    pub fn apply(&self, document: &mut Value) -> Result<(), Diagnostic> {
        let name = document
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let own = self.spec.pipelines.get(&name);
        for patch in std::iter::once(&self.spec.defaults).chain(own) {
            for (endpoint, change) in [("source", &patch.source), ("sink", &patch.sink)] {
                if let Some(change) = change {
                    let config = document
                        .pointer_mut(&format!("/spec/{endpoint}"))
                        .and_then(Value::as_object_mut)
                        .ok_or_else(|| {
                            invalid(format!("pipeline '{name}' has no spec.{endpoint} to patch"))
                        })?
                        .entry("config")
                        .or_insert_with(|| Value::Object(Map::new()));
                    merge(config, &Value::Object(change.config.clone()));
                }
            }
        }
        // A parameter the pipeline declares takes the environment's value as
        // its default; one it does not declare is not this pipeline's.
        if let Some(declared) = document
            .pointer_mut("/spec/parameters")
            .and_then(Value::as_object_mut)
        {
            for (parameter, value) in &self.spec.parameters {
                if let Some(Value::Object(spec)) = declared.get_mut(parameter) {
                    spec.insert("default".into(), value.clone());
                }
            }
        }
        Ok(())
    }
}

/// RFC 7386 merge patch: objects merge, `null` removes, anything else replaces.
fn merge(target: &mut Value, patch: &Value) {
    let Value::Object(changes) = patch else {
        *target = patch.clone();
        return;
    };
    if !target.is_object() {
        *target = Value::Object(Map::new());
    }
    let Some(map) = target.as_object_mut() else {
        return;
    };
    for (key, change) in changes {
        if change.is_null() {
            map.remove(key);
        } else {
            merge(map.entry(key.clone()).or_insert(Value::Null), change);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const PROD: &str = "apiVersion: platform/v2
kind: Overlay
metadata: { name: prod }
spec:
  parameters: { region: south, other: x }
  defaults:
    sink: { config: { schema: prod } }
  pipelines:
    orders:
      source: { config: { path: /data/prod/orders.csv, delimiter: null } }
      sink: { config: { table: orders_prod } }
";

    fn orders() -> Value {
        json!({
            "apiVersion": "platform/v2", "kind": "Pipeline",
            "metadata": { "name": "orders" },
            "spec": {
                "parameters": { "region": { "default": "north" } },
                "source": { "connector": "csv", "config": { "path": "/data/dev/orders.csv", "delimiter": ";" } },
                "sink": { "connector": "postgresql", "config": { "url": "secret://db", "table": "orders", "schema": "dev" } }
            }
        })
    }

    #[test]
    fn patches_config_and_parameter_defaults_only() {
        let overlay = Overlay::parse_yaml(PROD).unwrap();
        assert_eq!(overlay.environment(), "prod");
        let mut document = orders();
        overlay.apply(&mut document).unwrap();
        let spec = &document["spec"];
        assert_eq!(spec["source"]["config"]["path"], "/data/prod/orders.csv");
        assert!(
            spec["source"]["config"].get("delimiter").is_none(),
            "null removes"
        );
        assert_eq!(spec["sink"]["config"]["table"], "orders_prod");
        assert_eq!(
            spec["sink"]["config"]["schema"], "prod",
            "defaults apply, own patch on top"
        );
        assert_eq!(
            spec["sink"]["config"]["url"], "secret://db",
            "untouched keys stay"
        );
        assert_eq!(spec["parameters"]["region"]["default"], "south");
        assert!(
            spec["parameters"].get("other").is_none(),
            "undeclared parameters are not added"
        );
        assert_eq!(spec["source"]["connector"], "csv");
    }

    #[test]
    fn another_pipeline_gets_only_the_defaults() {
        let overlay = Overlay::parse_yaml(PROD).unwrap();
        let mut document = orders();
        document["metadata"]["name"] = json!("customers");
        overlay.apply(&mut document).unwrap();
        assert_eq!(document["spec"]["sink"]["config"]["schema"], "prod");
        assert_eq!(document["spec"]["sink"]["config"]["table"], "orders");
        assert_eq!(
            document["spec"]["source"]["config"]["path"],
            "/data/dev/orders.csv"
        );
    }

    #[test]
    fn logic_cannot_be_patched_and_mistakes_are_refused() {
        for (text, reason) in [
            (
                "apiVersion: platform/v2\nkind: Overlay\nmetadata: { name: prod }\nspec:\n  defaults: { transformations: [] }\n",
                "unknown field",
            ),
            (
                "apiVersion: platform/v2\nkind: Overlay\nmetadata: { name: prod }\nspec:\n  pipelines: { a: { source: { connector: x } } }\n",
                "unknown field",
            ),
            (
                "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: prod }\n",
                "kind: Overlay",
            ),
            (
                "apiVersion: platform/v2\nkind: Overlay\nmetadata: { name: Prod Env }\n",
                "identifier",
            ),
        ] {
            let error = Overlay::parse_yaml(text).unwrap_err();
            assert_eq!(error.code, INVALID, "{text}");
            assert!(error.message.contains(reason), "{error}");
        }
    }

    #[test]
    fn the_hash_follows_the_content() {
        let a = Overlay::parse_yaml(PROD).unwrap();
        let b = Overlay::parse_yaml(&PROD.replace("south", "east")).unwrap();
        assert_eq!(a.hash(), Overlay::parse_yaml(PROD).unwrap().hash());
        assert_ne!(a.hash(), b.hash());
        assert_eq!(a.hash().len(), 64);
    }
}
