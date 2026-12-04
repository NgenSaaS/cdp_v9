//! Secret providers available to pipelines (E8-2):
//! `secret://<name>` / `secret://env/<VAR>` (environment), `secret://file/<name>`
//! (mounted files in `CDP_SECRET_DIR`), and `secret://vault/<mount>/<path>#<field>`
//! (`HashiCorp` Vault or `OpenBao` KV v2 at `VAULT_ADDR`, token from `VAULT_TOKEN`
//! or `VAULT_TOKEN_FILE`, optional `VAULT_NAMESPACE` and `VAULT_CACERT`).
//! Every resolved value is registered for redaction.
use platform_core::{
    Diagnostic, EnvironmentSecretProvider, FileSecretProvider, SecretProvider, SecretReference,
    SecretValue,
};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

fn secret_error(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("secret", message).with_code(code)
}

/// Vault / `OpenBao` KV version 2.
pub struct VaultSecretProvider {
    address: String,
    token: SecretValue,
    namespace: Option<String>,
    agent: ureq::Agent,
    cache: Mutex<HashMap<String, Value>>,
}

impl VaultSecretProvider {
    /// Configures the provider from `VAULT_*` variables; `None` when `VAULT_ADDR` is unset.
    ///
    /// # Errors
    /// Returns a diagnostic for a missing token, an unreadable CA file, or
    /// plaintext HTTP to a remote address.
    pub fn from_env() -> Option<Result<Self, Diagnostic>> {
        let address = std::env::var("VAULT_ADDR").ok().filter(|a| !a.is_empty())?;
        let token = std::env::var("VAULT_TOKEN")
            .ok()
            .filter(|t| !t.is_empty())
            .or_else(|| {
                std::env::var("VAULT_TOKEN_FILE")
                    .ok()
                    .and_then(|p| std::fs::read_to_string(p).ok())
                    .map(|t| t.trim().to_owned())
            });
        Some(token.map_or_else(
            || {
                Err(secret_error(
                    "PLAT-SECRET-004",
                    "VAULT_ADDR is set but neither VAULT_TOKEN nor VAULT_TOKEN_FILE is",
                ))
            },
            |token| {
                Self::new(
                    &address,
                    SecretValue::resolved(token),
                    std::env::var("VAULT_NAMESPACE").ok(),
                    std::env::var("VAULT_CACERT").ok(),
                )
            },
        ))
    }

    /// A provider for `address` with `token`.
    ///
    /// # Errors
    /// See [`Self::from_env`].
    pub fn new(
        address: &str,
        token: SecretValue,
        namespace: Option<String>,
        ca_file: Option<String>,
    ) -> Result<Self, Diagnostic> {
        let address = address.trim_end_matches('/').to_owned();
        let host = address
            .split("://")
            .nth(1)
            .unwrap_or_default()
            .split(['/', ':'])
            .next()
            .unwrap_or_default();
        let local = matches!(host, "localhost" | "127.0.0.1" | "[::1]");
        if address.starts_with("http://")
            && !local
            && std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() != Ok("1")
        {
            return Err(secret_error(
                "PLAT-TLS-001",
                "VAULT_ADDR must use https for a remote host",
            ));
        }
        let mut tls = native_tls::TlsConnector::builder();
        if let Some(path) = ca_file {
            let pem = std::fs::read(&path).map_err(|e| {
                secret_error("PLAT-TLS-002", format!("cannot read VAULT_CACERT: {e}"))
            })?;
            tls.add_root_certificate(native_tls::Certificate::from_pem(&pem).map_err(|e| {
                secret_error("PLAT-TLS-002", format!("VAULT_CACERT is not PEM: {e}"))
            })?);
        }
        let tls = tls
            .build()
            .map_err(|e| secret_error("PLAT-TLS-002", format!("cannot initialise TLS: {e}")))?;
        let agent = ureq::AgentBuilder::new()
            .tls_connector(std::sync::Arc::new(tls))
            .timeout(Duration::from_secs(15))
            .build();
        Ok(Self {
            address,
            token,
            namespace,
            agent,
            cache: Mutex::new(HashMap::new()),
        })
    }

    fn read(&self, mount: &str, path: &str) -> Result<Value, Diagnostic> {
        let url = format!("{}/v1/{mount}/data/{path}", self.address);
        if let Some(cached) = self.cache.lock().ok().and_then(|c| c.get(&url).cloned()) {
            return Ok(cached);
        }
        let mut request = self
            .agent
            .get(&url)
            .set("X-Vault-Token", self.token.expose_for_connector());
        if let Some(namespace) = &self.namespace {
            request = request.set("X-Vault-Namespace", namespace);
        }
        let response = request.call().map_err(|e| match e {
            ureq::Error::Status(status, _) => secret_error(
                "PLAT-SECRET-004",
                format!("vault returned HTTP {status} for {mount}/{path}"),
            )
            .with_remediation("check the path, the KV v2 mount and the token's policy"),
            ureq::Error::Transport(t) => secret_error(
                "PLAT-SECRET-004",
                format!("cannot reach vault: {}", t.kind()),
            ),
        })?;
        let body: Value = response
            .into_string()
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .ok_or_else(|| {
                secret_error("PLAT-SECRET-004", "vault returned an unreadable response")
            })?;
        let data = body.pointer("/data/data").cloned().ok_or_else(|| {
            secret_error(
                "PLAT-SECRET-004",
                "vault response has no data (is the mount KV v2?)",
            )
        })?;
        if let Ok(mut cache) = self.cache.lock() {
            cache.insert(url, data.clone());
        }
        Ok(data)
    }
}

impl SecretProvider for VaultSecretProvider {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        let (location, field) = reference.key.rsplit_once('#').ok_or_else(|| {
            secret_error(
                "PLAT-SECRET-003",
                "vault references are secret://vault/<mount>/<path>#<field>",
            )
        })?;
        let (mount, path) = location
            .split_once('/')
            .filter(|(m, p)| !m.is_empty() && !p.is_empty() && !p.contains(".."))
            .ok_or_else(|| {
                secret_error(
                    "PLAT-SECRET-003",
                    "vault references are secret://vault/<mount>/<path>#<field>",
                )
            })?;
        let data = self.read(mount, path)?;
        let value = data.get(field).and_then(Value::as_str).ok_or_else(|| {
            secret_error(
                "PLAT-SECRET-004",
                format!("vault secret {mount}/{path} has no text field '{field}'"),
            )
        })?;
        Ok(SecretValue::resolved(value))
    }
}

/// Routes a reference to the provider it names.
pub struct PlatformSecrets {
    file: FileSecretProvider,
    vault: Option<Result<VaultSecretProvider, Diagnostic>>,
}

impl PlatformSecrets {
    #[must_use]
    pub fn from_env() -> Self {
        Self {
            file: FileSecretProvider::from_env(),
            vault: VaultSecretProvider::from_env(),
        }
    }
}

impl SecretProvider for PlatformSecrets {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        match reference.provider.as_str() {
            "env" => EnvironmentSecretProvider.resolve(reference),
            "file" => self.file.resolve(reference),
            "vault" => match &self.vault {
                Some(Ok(vault)) => vault.resolve(reference),
                Some(Err(error)) => Err(error.clone()),
                None => Err(secret_error(
                    "PLAT-SECRET-004",
                    "secret://vault/... needs VAULT_ADDR and a token",
                )),
            },
            other => Err(secret_error(
                "PLAT-SECRET-005",
                format!("unknown secret provider '{other}'; use env, file or vault"),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    /// A one-shot KV v2 server that records the token it was sent.
    fn mock_vault(status: u16, body: &'static str) -> (String, std::thread::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let handle = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request = String::new();
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() <= 2 {
                    break;
                }
                request.push_str(&line);
            }
            let mut stream = stream;
            write!(stream, "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            request
        });
        (address, handle)
    }

    fn reference(key: &str) -> SecretReference {
        SecretReference {
            provider: "vault".into(),
            key: key.into(),
        }
    }

    #[test]
    fn vault_kv2_reads_a_field_and_never_shows_the_token() {
        let (address, server) = mock_vault(
            200,
            r#"{"data":{"data":{"url":"postgres://u:Vault-Pass-9@db/x"},"metadata":{}}}"#,
        );
        let vault = VaultSecretProvider::new(
            &address,
            SecretValue::resolved("root-token-77"),
            Some("team".into()),
            None,
        )
        .unwrap();
        let value = vault.resolve(&reference("secret/cdp/pg#url")).unwrap();
        assert_eq!(
            value.expose_for_connector(),
            "postgres://u:Vault-Pass-9@db/x"
        );
        let request = server.join().unwrap();
        assert!(
            request.starts_with("GET /v1/secret/data/cdp/pg "),
            "{request}"
        );
        assert!(
            request.contains("x-vault-token: root-token-77")
                || request.contains("X-Vault-Token: root-token-77")
        );
        assert!(
            request
                .to_ascii_lowercase()
                .contains("x-vault-namespace: team")
        );
        assert_eq!(
            platform_core::redact("password Vault-Pass-9"),
            "password [REDACTED]"
        );

        let (address, server) = mock_vault(403, r#"{"errors":["permission denied"]}"#);
        let vault =
            VaultSecretProvider::new(&address, SecretValue::resolved("root-token-77"), None, None)
                .unwrap();
        let error = vault.resolve(&reference("secret/cdp/pg#url")).unwrap_err();
        server.join().unwrap();
        assert_eq!(error.code, "PLAT-SECRET-004");
        assert!(error.message.contains("HTTP 403") && !error.message.contains("root-token-77"));
        assert_eq!(
            vault.resolve(&reference("no-field")).unwrap_err().code,
            "PLAT-SECRET-003"
        );
        assert_eq!(
            VaultSecretProvider::new(
                "http://vault.example.com",
                SecretValue::resolved("t-1234"),
                None,
                None
            )
            .err()
            .unwrap()
            .code,
            "PLAT-TLS-001"
        );
        assert_eq!(
            PlatformSecrets {
                file: FileSecretProvider {
                    directory: "/nonexistent".into()
                },
                vault: None
            }
            .resolve(&SecretReference {
                provider: "aws".into(),
                key: "x".into()
            })
            .unwrap_err()
            .code,
            "PLAT-SECRET-005"
        );
    }
}
