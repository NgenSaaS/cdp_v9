//! Stable, vendor-neutral primitives shared by every platform boundary.
use serde::{Deserialize, Serialize};
use std::fmt;
use uuid::Uuid;

pub const API_VERSION_V1: &str = "platform/v1";

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Identifier(String);

impl Identifier {
    /// Parses a safe platform identifier.
    ///
    /// # Errors
    /// Returns a validation diagnostic when the value is empty or contains unsupported characters.
    pub fn parse(value: impl Into<String>) -> Result<Self, Diagnostic> {
        let value = value.into();
        if value.is_empty()
            || !value
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err(Diagnostic::invalid(
                "identifier",
                "must contain only ASCII letters, digits, '-', '_' or '.'",
            ));
        }
        Ok(Self(value))
    }
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Identifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretReference {
    pub provider: String,
    pub key: String,
}
impl SecretReference {
    pub fn validate(&self) -> Result<(), Diagnostic> {
        if self.provider.trim().is_empty() || self.key.trim().is_empty() {
            return Err(Diagnostic::invalid(
                "secret_reference",
                "provider and key are required",
            ));
        }
        if self.provider.contains(char::is_whitespace) || self.key.contains(char::is_control) {
            return Err(Diagnostic::invalid(
                "secret_reference",
                "provider must not contain whitespace and key must not contain control characters",
            ));
        }
        Ok(())
    }
}

/// An opaque secret value that deliberately never renders its contents.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretValue(String);
impl SecretValue {
    #[must_use]
    pub fn expose_for_connector(&self) -> &str {
        &self.0
    }
}
impl fmt::Debug for SecretValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretValue([REDACTED])")
    }
}
impl fmt::Display for SecretValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

pub trait SecretProvider {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic>;
}

/// Local deterministic provider intended for tests and dependency injection.
#[derive(Default)]
pub struct MemorySecretProvider {
    secrets: std::collections::BTreeMap<(String, String), SecretValue>,
}
impl MemorySecretProvider {
    pub fn insert(
        &mut self,
        provider: impl Into<String>,
        key: impl Into<String>,
        value: impl Into<String>,
    ) {
        self.secrets
            .insert((provider.into(), key.into()), SecretValue(value.into()));
    }
}
impl SecretProvider for MemorySecretProvider {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        reference.validate()?;
        self.secrets
            .get(&(reference.provider.clone(), reference.key.clone()))
            .cloned()
            .ok_or_else(|| {
                Diagnostic::invalid("secret", "referenced secret is unavailable")
                    .with_remediation("configure the selected secret provider and reference key")
            })
    }
}

/// Resolves only references whose provider is `env`; the key is an environment-variable name.
pub struct EnvironmentSecretProvider;
impl SecretProvider for EnvironmentSecretProvider {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        reference.validate()?;
        if reference.provider != "env" {
            return Err(Diagnostic::invalid(
                "secret.provider",
                "expected provider 'env'",
            ));
        }
        std::env::var(&reference.key).map(SecretValue).map_err(|_| {
            Diagnostic::invalid(
                "secret.key",
                "referenced environment variable is unavailable",
            )
            .with_remediation("set the environment variable before starting the platform")
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiagnosticKind {
    Configuration,
    Validation,
    Capability,
    Planning,
    Connector,
    Execution,
    State,
    Governance,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticSeverity {
    Error,
    Warning,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub kind: DiagnosticKind,
    pub severity: DiagnosticSeverity,
    pub code: String,
    pub message: String,
    pub path: Option<String>,
    pub remediation: Option<String>,
}
impl Diagnostic {
    pub fn invalid(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            kind: DiagnosticKind::Validation,
            severity: DiagnosticSeverity::Error,
            code: "PLAT-VALIDATION-001".into(),
            message: message.into(),
            path: Some(path.into()),
            remediation: None,
        }
    }
    pub fn capability(message: impl Into<String>) -> Self {
        Self {
            kind: DiagnosticKind::Capability,
            severity: DiagnosticSeverity::Error,
            code: "PLAT-CAPABILITY-001".into(),
            message: message.into(),
            path: None,
            remediation: None,
        }
    }
    #[must_use]
    pub fn with_remediation(mut self, remediation: impl Into<String>) -> Self {
        self.remediation = Some(remediation.into());
        self
    }
}
impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)?;
        if let Some(remediation) = &self.remediation {
            write!(f, " (remediation: {remediation})")?;
        }
        Ok(())
    }
}
impl std::error::Error for Diagnostic {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunId(Uuid);
impl RunId {
    #[must_use]
    pub fn deterministic(pipeline: &Identifier, revision: &str) -> Self {
        Self(Uuid::new_v5(
            &Uuid::NAMESPACE_URL,
            format!("platform/{pipeline}/{revision}").as_bytes(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn identifier_rejects_unsafe_characters() {
        assert!(Identifier::parse("x/y").is_err());
    }
    #[test]
    fn run_ids_are_deterministic() {
        let id = Identifier::parse("load").unwrap();
        assert_eq!(
            RunId::deterministic(&id, "1"),
            RunId::deterministic(&id, "1")
        );
    }
    #[test]
    fn diagnostics_include_stable_context() {
        let diagnostic = Diagnostic::invalid("spec.source", "connector is required")
            .with_remediation("set spec.source.connector");
        assert_eq!(diagnostic.severity, DiagnosticSeverity::Error);
        assert_eq!(diagnostic.path.as_deref(), Some("spec.source"));
        assert!(diagnostic.to_string().contains("remediation"));
    }
    #[test]
    fn secret_values_are_redacted_and_reference_resolution_is_explicit() {
        let mut provider = MemorySecretProvider::default();
        provider.insert("memory", "pg-password", "not-for-logs");
        let secret = provider
            .resolve(&SecretReference {
                provider: "memory".into(),
                key: "pg-password".into(),
            })
            .unwrap();
        assert_eq!(secret.expose_for_connector(), "not-for-logs");
        assert_eq!(secret.to_string(), "[REDACTED]");
        assert!(format!("{secret:?}").contains("REDACTED"));
        assert!(
            provider
                .resolve(&SecretReference {
                    provider: "memory".into(),
                    key: "missing".into()
                })
                .is_err()
        );
    }
    #[test]
    fn secret_references_reject_empty_or_unsafe_fields() {
        assert!(
            SecretReference {
                provider: String::new(),
                key: "x".into()
            }
            .validate()
            .is_err()
        );
        assert!(
            SecretReference {
                provider: "memory provider".into(),
                key: "x".into()
            }
            .validate()
            .is_err()
        );
        assert!(
            SecretReference {
                provider: "memory".into(),
                key: "x".into()
            }
            .validate()
            .is_ok()
        );
    }
}
