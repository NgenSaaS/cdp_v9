use platform_core::Diagnostic;
use serde::{Deserialize, Serialize};

/// Versioned vocabulary for behavior the planner may rely on. Extensions must
/// be vendor-namespaced (`x-...`) so they cannot silently acquire core meaning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapabilitySchema {
    pub name: &'static str,
    pub parameters: &'static [&'static str],
    pub caveat: &'static str,
}

pub const CAPABILITY_VOCABULARY: &[CapabilitySchema] = &[
    CapabilitySchema {
        name: "read",
        parameters: &[],
        caveat: "read semantics and schema discovery are connector-specific",
    },
    CapabilitySchema {
        name: "write",
        parameters: &[],
        caveat: "write durability is defined by the connector contract",
    },
    CapabilitySchema {
        name: "predicate_pushdown",
        parameters: &["operators"],
        caveat: "only declared predicate operators may be pushed down",
    },
    CapabilitySchema {
        name: "projection_pushdown",
        parameters: &[],
        caveat: "projection must preserve canonical field semantics",
    },
    CapabilitySchema {
        name: "partitioned_read",
        parameters: &["max_partitions", "partition_key"],
        caveat: "partition ordering and skew remain connector-specific",
    },
    CapabilitySchema {
        name: "transactions",
        parameters: &["isolation"],
        caveat: "transaction scope is connector-specific",
    },
    CapabilitySchema {
        name: "bulk_write",
        parameters: &["max_batch_rows", "max_batch_bytes"],
        caveat: "bulk failure atomicity must be declared by the connector",
    },
    CapabilitySchema {
        name: "upsert",
        parameters: &["key_columns"],
        caveat: "conflict resolution must preserve configured delivery semantics",
    },
    CapabilitySchema {
        name: "incremental_read",
        parameters: &["cursor", "watermark"],
        caveat: "source position commits only after durable sink effect",
    },
    CapabilitySchema {
        name: "cdc",
        parameters: &["position", "ordering"],
        caveat: "CDC ordering and schema-change handling are connector-specific",
    },
    CapabilitySchema {
        name: "replay",
        parameters: &["retention"],
        caveat: "replay horizon is connector-specific",
    },
    CapabilitySchema {
        name: "streaming",
        parameters: &["acknowledgement", "watermark"],
        caveat: "backpressure and offset semantics are connector-specific",
    },
    CapabilitySchema {
        name: "object_storage",
        parameters: &["consistency"],
        caveat: "listing and overwrite consistency are provider-specific",
    },
    CapabilitySchema {
        name: "storage_format",
        parameters: &["format", "version"],
        caveat: "format evolution is connector-specific",
    },
];

#[must_use]
pub fn capability_schema(name: &str) -> Option<&'static CapabilitySchema> {
    CAPABILITY_VOCABULARY
        .iter()
        .find(|schema| schema.name == name)
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capability {
    pub name: String,
    pub supported: bool,
    #[serde(default)]
    pub parameters: Vec<String>,
    #[serde(default)]
    pub limitations: Vec<String>,
    #[serde(default)]
    pub evidence: Vec<String>,
}
impl Capability {
    pub fn validate(&self) -> Result<(), Diagnostic> {
        if self.name.trim().is_empty() {
            return Err(Diagnostic::invalid(
                "connector.capabilities",
                "capability name is required",
            ));
        }
        let Some(schema) = capability_schema(&self.name) else {
            if self.name.starts_with("x-") {
                return Ok(());
            }
            return Err(Diagnostic::invalid(
                "connector.capabilities",
                "unknown capability; use a core vocabulary name or an x- extension",
            ));
        };
        for parameter in &self.parameters {
            let (name, value) = parameter.split_once('=').ok_or_else(|| {
                Diagnostic::invalid(
                    "connector.capabilities.parameters",
                    "parameters must use name=value form",
                )
            })?;
            if name.trim().is_empty()
                || value.trim().is_empty()
                || !schema.parameters.contains(&name)
            {
                return Err(Diagnostic::invalid(
                    "connector.capabilities.parameters",
                    format!(
                        "invalid parameter '{parameter}' for capability '{}'",
                        self.name
                    ),
                ));
            }
        }
        if !self.supported && self.limitations.is_empty() {
            return Err(Diagnostic::invalid(
                "connector.capabilities.limitations",
                "unsupported capabilities must declare a limitation",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorDescriptor {
    pub identity: String,
    pub version: String,
    pub capabilities: Vec<Capability>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorContract {
    pub version: String,
    pub config_schema: String,
    pub secret_reference_fields: Vec<String>,
    pub lifecycle: Vec<String>,
    pub schema_discovery: bool,
    pub retry_policy: String,
    pub state_semantics: String,
    pub telemetry_events: Vec<String>,
    pub limitations: Vec<String>,
    pub conformance_evidence: Vec<String>,
}
impl ConnectorContract {
    #[must_use]
    pub fn minimal() -> Self {
        Self {
            version: "platform/v1".into(),
            config_schema: "unspecified".into(),
            secret_reference_fields: vec![],
            lifecycle: vec!["validate".into()],
            schema_discovery: false,
            retry_policy: "unspecified".into(),
            state_semantics: "stateless".into(),
            telemetry_events: vec![],
            limitations: vec!["contract details not declared".into()],
            conformance_evidence: vec![],
        }
    }
    pub fn validate(&self) -> Result<(), Diagnostic> {
        if self.version != "platform/v1" {
            return Err(Diagnostic::invalid(
                "connector.contract.version",
                "expected platform/v1",
            ));
        }
        if self.config_schema.trim().is_empty()
            || self.retry_policy.trim().is_empty()
            || self.state_semantics.trim().is_empty()
        {
            return Err(Diagnostic::invalid(
                "connector.contract",
                "schema, retry policy, and state semantics are required",
            ));
        }
        if self.lifecycle.is_empty() {
            return Err(Diagnostic::invalid(
                "connector.contract.lifecycle",
                "must declare at least one lifecycle operation",
            ));
        }
        Ok(())
    }
}
pub trait Connector: Send + Sync {
    fn descriptor(&self) -> ConnectorDescriptor;
    fn validate(&self) -> Result<(), Diagnostic>;
    fn contract(&self) -> ConnectorContract {
        ConnectorContract::minimal()
    }
}
pub fn capability<'a>(descriptor: &'a ConnectorDescriptor, name: &str) -> Option<&'a Capability> {
    descriptor
        .capabilities
        .iter()
        .find(|item| item.name == name)
}
pub fn required_capability(descriptor: &ConnectorDescriptor, name: &str) -> Result<(), Diagnostic> {
    match descriptor
        .capabilities
        .iter()
        .find(|c| c.name == name && c.supported)
    {
        Some(_) => Ok(()),
        None => Err(Diagnostic::capability(format!(
            "connector '{}' does not support {name}",
            descriptor.identity
        ))),
    }
}

/// Shared production connector contract: identity/version, declared behavior,
/// and a validation implementation must all be present before registration.
pub fn validate_descriptor(descriptor: &ConnectorDescriptor) -> Result<(), Diagnostic> {
    if descriptor.identity.trim().is_empty() || descriptor.version.trim().is_empty() {
        return Err(Diagnostic::invalid(
            "connector",
            "identity and version are required",
        ));
    }
    for capability in &descriptor.capabilities {
        capability.validate()?;
    }
    let distinct = descriptor
        .capabilities
        .iter()
        .map(|item| item.name.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if distinct.len() != descriptor.capabilities.len() {
        return Err(Diagnostic::invalid(
            "connector.capabilities",
            "capability names must be unique",
        ));
    }
    Ok(())
}

/// Runs the connector-boundary checks shared by registry and adapter conformance suites.
pub fn verify_connector(connector: &dyn Connector) -> Result<(), Diagnostic> {
    connector.validate()?;
    validate_descriptor(&connector.descriptor())?;
    connector.contract().validate()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn capability_requires_declaration() {
        let d = ConnectorDescriptor {
            identity: "x".into(),
            version: "1".into(),
            capabilities: vec![],
        };
        assert!(required_capability(&d, "write").is_err());
        assert!(validate_descriptor(&d).is_ok());
    }
    #[test]
    fn connector_contract_requires_versioned_operational_metadata() {
        let contract = ConnectorContract::minimal();
        assert!(contract.validate().is_ok());
        let invalid = ConnectorContract {
            lifecycle: vec![],
            ..contract
        };
        assert!(invalid.validate().is_err());
    }
    #[test]
    fn rejects_duplicate_capability_declarations() {
        let d = ConnectorDescriptor {
            identity: "x".into(),
            version: "1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![],
                    evidence: vec![],
                },
                Capability {
                    name: "read".into(),
                    supported: false,
                    parameters: vec![],
                    limitations: vec![],
                    evidence: vec![],
                },
            ],
        };
        assert!(validate_descriptor(&d).is_err());
    }
    #[test]
    fn vocabulary_rejects_untyped_parameters_and_accepts_declared_ones() {
        let valid = Capability {
            name: "partitioned_read".into(),
            supported: true,
            parameters: vec!["max_partitions=8".into(), "partition_key=id".into()],
            limitations: vec![],
            evidence: vec![],
        };
        assert!(valid.validate().is_ok());
        let invalid = Capability {
            parameters: vec!["unsafe=1".into()],
            ..valid
        };
        assert!(invalid.validate().is_err());
    }
    #[test]
    fn unsupported_and_extension_capabilities_are_explicit() {
        let unsupported = Capability {
            name: "cdc".into(),
            supported: false,
            parameters: vec![],
            limitations: vec![],
            evidence: vec![],
        };
        assert!(unsupported.validate().is_err());
        let extension = Capability {
            name: "x-acme-fast-copy".into(),
            supported: true,
            parameters: vec!["anything=allowed".into()],
            limitations: vec![],
            evidence: vec![],
        };
        assert!(extension.validate().is_ok());
    }
}
