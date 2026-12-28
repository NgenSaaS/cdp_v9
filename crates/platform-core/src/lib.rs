//! Stable, vendor-neutral primitives shared by every platform boundary.
pub mod cancel;

use serde::{Deserialize, Serialize};
use std::fmt;
use uuid::Uuid;

pub const API_VERSION_V1: &str = "platform/v1";
pub const API_VERSION_V2: &str = "platform/v2";
/// Current pipeline contract version (ADR-0010).
pub const API_VERSION_CURRENT: &str = API_VERSION_V2;
/// Prefix of a secret reference inside configuration values.
/// How the platform labels UTC timestamps in Arrow. An offset rather than
/// the name "UTC", because Arrow parses and formats named zones only with
/// its chrono-tz feature, which the platform does not use.
pub const UTC_ZONE: &str = "+00:00";

pub const SECRET_URI_PREFIX: &str = "secret://";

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
    /// Parses a `secret://` reference found in a configuration value.
    ///
    /// * `secret://<name>` uses the default `env` provider and the environment
    ///   variable `CDP_SECRET_<NAME>` (upper-cased, `-` and `.` become `_`).
    /// * `secret://<provider>/<key>` names the provider explicitly.
    ///
    /// Returns `None` when the value is not a secret reference.
    ///
    /// # Errors
    /// Returns a diagnostic (`PLAT-SECRET-003`) when the reference is malformed.
    #[must_use]
    pub fn parse_uri(value: &str) -> Option<Result<Self, Diagnostic>> {
        let rest = value.strip_prefix(SECRET_URI_PREFIX)?;
        let malformed = || {
            Diagnostic::invalid("secret", "malformed secret reference")
                .with_code("PLAT-SECRET-003")
                .with_remediation("use secret://<name> or secret://<provider>/<key>")
        };
        let valid_name = |part: &str| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        };
        let reference = match rest.split_once('/') {
            None if valid_name(rest) => Self {
                provider: "env".into(),
                key: format!(
                    "CDP_SECRET_{}",
                    rest.to_ascii_uppercase().replace(['-', '.'], "_")
                ),
            },
            Some((provider, key))
                if valid_name(provider) && !key.is_empty() && !key.contains(char::is_control) =>
            {
                Self {
                    provider: provider.into(),
                    key: key.into(),
                }
            }
            _ => return Some(Err(malformed())),
        };
        Some(Ok(reference))
    }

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
    /// Wraps a configuration value so plain and secret values share one redacting type.
    #[must_use]
    pub fn from_config(value: impl Into<String>) -> Self {
        Self(value.into())
    }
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
            .map(|v| SecretValue::resolved(v.0.clone()))
            .ok_or_else(|| {
                Diagnostic::invalid("secret", "referenced secret is unavailable")
                    .with_remediation("configure the selected secret provider and reference key")
            })
    }
}

/// Known secret values, scrubbed from anything the platform prints or stores (E8-3).
static REDACTIONS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Registers a resolved secret for redaction. A connection URL's password is
/// registered on its own too. Values shorter than 4 characters are ignored,
/// since scrubbing them would mangle ordinary text.
pub fn register_secret(value: &str) {
    let mut values = vec![value.to_owned()];
    if let Some((_, rest)) = value.split_once("://")
        && let Some((userinfo, _)) = rest.split_once('@')
        && let Some((_, password)) = userinfo.split_once(':')
    {
        values.push(password.to_owned());
    }
    if let Ok(mut known) = REDACTIONS.lock() {
        for value in values {
            if value.chars().count() >= 4 && !known.contains(&value) {
                known.push(value);
            }
        }
        // Longest first, so a URL is replaced before the password inside it.
        known.sort_by_key(|v| std::cmp::Reverse(v.len()));
    }
}

/// Crash points for the recovery suite (E6-4): when `CDP_TEST_CRASH_AT`
/// names this phase, the process aborts on the spot, as a kill would stop
/// it, without unwinding, flushing or releasing anything itself.
pub fn crash_point(phase: &str) {
    if std::env::var("CDP_TEST_CRASH_AT").is_ok_and(|p| p == phase) {
        eprintln!("crash point {phase}: aborting");
        std::process::abort();
    }
}

/// Replaces every registered secret in `text` with `[REDACTED]`.
#[must_use]
pub fn redact(text: &str) -> String {
    let Ok(known) = REDACTIONS.lock() else {
        return "[REDACTED: redaction state unavailable]".into();
    };
    known.iter().fold(text.to_owned(), |out, secret| {
        out.replace(secret.as_str(), "[REDACTED]")
    })
}

impl Diagnostic {
    /// The diagnostic with registered secrets removed from every text field.
    #[must_use]
    pub fn redacted(&self) -> Self {
        Self {
            message: redact(&self.message),
            path: self.path.as_deref().map(redact),
            remediation: self.remediation.as_deref().map(redact),
            ..self.clone()
        }
    }
}

impl SecretValue {
    /// Wraps a value obtained from a secret provider and registers it for redaction.
    #[must_use]
    pub fn resolved(value: impl Into<String>) -> Self {
        let value = value.into();
        register_secret(&value);
        Self(value)
    }
}

/// Reads `secret://file/<name>` from `CDP_SECRET_DIR` (default `/run/secrets`),
/// the layout Docker and Kubernetes use for mounted secrets. One trailing
/// newline is removed.
pub struct FileSecretProvider {
    pub directory: std::path::PathBuf,
}

impl FileSecretProvider {
    /// A provider reading the files of `directory`.
    #[must_use]
    pub fn in_directory(directory: impl Into<std::path::PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    #[must_use]
    pub fn from_env() -> Self {
        Self {
            directory: std::env::var("CDP_SECRET_DIR")
                .map_or_else(|_| "/run/secrets".into(), Into::into),
        }
    }
}

impl SecretProvider for FileSecretProvider {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        reference.validate()?;
        let name = &reference.key;
        if name.is_empty()
            || name.starts_with('.')
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err(Diagnostic::invalid(
                "secret.key",
                "file secret names are letters, digits, '-', '_' and '.' (no paths)",
            )
            .with_code("PLAT-SECRET-003"));
        }
        let path = self.directory.join(name);
        let text = std::fs::read_to_string(&path).map_err(|e| {
            Diagnostic::invalid(
                "secret.key",
                format!("cannot read secret file {name}: {}", e.kind()),
            )
            .with_code("PLAT-SECRET-004")
            .with_remediation("mount the secret into CDP_SECRET_DIR")
        })?;
        let value = text.strip_suffix('\n').unwrap_or(&text);
        let value = value.strip_suffix('\r').unwrap_or(value);
        Ok(SecretValue::resolved(value))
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
        std::env::var(&reference.key)
            .map(SecretValue::resolved)
            .map_err(|_| {
                Diagnostic::invalid(
                    "secret.key",
                    format!(
                        "environment variable {} for a secret reference is not set",
                        reference.key
                    ),
                )
                .with_code("PLAT-SECRET-004")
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
    pub fn with_path(mut self, path: impl Into<String>) -> Self {
        self.path = Some(path.into());
        self
    }

    #[must_use]
    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = code.into();
        self
    }
    #[must_use]
    pub fn warning(mut self) -> Self {
        self.severity = DiagnosticSeverity::Warning;
        self
    }
    #[must_use]
    pub fn is_error(&self) -> bool {
        self.severity == DiagnosticSeverity::Error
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
    #[test]
    fn parses_default_and_explicit_secret_uris() {
        let default = SecretReference::parse_uri("secret://lean-pg.url")
            .unwrap()
            .unwrap();
        assert_eq!(default.provider, "env");
        assert_eq!(default.key, "CDP_SECRET_LEAN_PG_URL");
        let explicit = SecretReference::parse_uri("secret://vault/kv/data/pg")
            .unwrap()
            .unwrap();
        assert_eq!(explicit.provider, "vault");
        assert_eq!(explicit.key, "kv/data/pg");
        assert!(SecretReference::parse_uri("postgres://host/db").is_none());
        for bad in ["secret://", "secret://bad name", "secret://vault/"] {
            let error = SecretReference::parse_uri(bad).unwrap().unwrap_err();
            assert_eq!(error.code, "PLAT-SECRET-003");
        }
    }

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

    #[test]
    fn file_secrets_and_redaction() {
        let directory = std::env::temp_dir().join(format!("cdp-secrets-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("pg-url"), "postgres://app:Hunter2-Zq@db/x\n").unwrap();
        let provider = FileSecretProvider {
            directory: directory.clone(),
        };
        let reference = |key: &str| SecretReference {
            provider: "file".into(),
            key: key.into(),
        };
        let value = provider.resolve(&reference("pg-url")).unwrap();
        assert_eq!(
            value.expose_for_connector(),
            "postgres://app:Hunter2-Zq@db/x"
        );
        assert_eq!(
            redact("connect postgres://app:Hunter2-Zq@db/x failed; password Hunter2-Zq"),
            "connect [REDACTED] failed; password [REDACTED]"
        );
        let diagnostic = Diagnostic::invalid("x", "saw Hunter2-Zq").redacted();
        assert_eq!(diagnostic.message, "saw [REDACTED]");
        for bad in ["../etc/passwd", ".hidden", "a/b"] {
            assert_eq!(
                provider.resolve(&reference(bad)).unwrap_err().code,
                "PLAT-SECRET-003",
                "{bad}"
            );
        }
        assert_eq!(
            provider.resolve(&reference("missing")).unwrap_err().code,
            "PLAT-SECRET-004"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
}
