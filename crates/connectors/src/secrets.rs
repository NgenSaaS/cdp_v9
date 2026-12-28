//! Secret providers available to pipelines (E8-2):
//! `secret://<name>` / `secret://env/<VAR>` (environment), `secret://file/<name>`
//! (mounted files in `CDP_SECRET_DIR`), and `secret://vault/<mount>/<path>#<field>`
//! (`HashiCorp` Vault or `OpenBao` KV v2 at `VAULT_ADDR`, token from `VAULT_TOKEN`
//! or `VAULT_TOKEN_FILE`, optional `VAULT_NAMESPACE` and `VAULT_CACERT`).
//! Cloud secret managers: `secret://aws/..`, `secret://azure/..` and
//! `secret://gcp/..` (see [`crate::cloud_secrets`]).
//!
//! `CDP_SECRET_PROVIDERS` (for example `aws,file`) limits a deployment to the
//! providers its organisation uses; a reference to any other is refused.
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

/// A path that names exactly what it says once it is put in a URL: no `.` or `..` segment, no
/// empty segment, and no `%`, `?` or `\\`, which a URL parser could turn into another path
/// (`a/%2e%2e/b` is `b`).
#[must_use]
pub fn plain_path(path: &str) -> bool {
    !path.is_empty()
        && !path.contains(['%', '?', '\\'])
        && path
            .split('/')
            .all(|segment| !matches!(segment, "" | "." | ".."))
}

/// The HTTPS agent for a Vault or `OpenBao` address: remote hosts must use https, an optional CA file
/// is trusted. Shared by the reading provider and the write-only secret store.
pub(crate) fn vault_agent(
    address: &str,
    ca_file: Option<String>,
) -> Result<(String, ureq::Agent), Diagnostic> {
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
        && std::env::var("VAULT_ALLOW_HTTP").as_deref() != Ok("1")
    {
        return Err(secret_error(
            "PLAT-TLS-001",
            "VAULT_ADDR must use https for a remote host (VAULT_ALLOW_HTTP=1 allows plain http to the secret store only)",
        ));
    }
    let mut tls = native_tls::TlsConnector::builder();
    if let Some(path) = ca_file {
        let pem = std::fs::read(&path)
            .map_err(|e| secret_error("PLAT-TLS-002", format!("cannot read VAULT_CACERT: {e}")))?;
        tls.add_root_certificate(
            native_tls::Certificate::from_pem(&pem).map_err(|e| {
                secret_error("PLAT-TLS-002", format!("VAULT_CACERT is not PEM: {e}"))
            })?,
        );
    }
    let tls = tls
        .build()
        .map_err(|e| secret_error("PLAT-TLS-002", format!("cannot initialise TLS: {e}")))?;
    let agent = ureq::AgentBuilder::new()
        .tls_connector(std::sync::Arc::new(tls))
        .timeout(Duration::from_secs(15))
        .build();
    Ok((address, agent))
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
        let (address, agent) = vault_agent(address, ca_file)?;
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
            ureq::Error::Status(503, response) => crate::vault_ops::unavailable(response),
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
            .filter(|(m, p)| plain_path(m) && plain_path(p))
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
    aws: crate::cloud_secrets::AwsSecretsManager,
    azure: crate::cloud_secrets::AzureKeyVault,
    gcp: crate::cloud_secrets::GcpSecretManager,
    /// The providers this deployment may use; `None` allows every one.
    allowed: Option<Vec<String>>,
}

impl PlatformSecrets {
    /// The environment's providers, with `secret://file/<name>` reading from `directory`
    /// instead of `CDP_SECRET_DIR` (for tests, which cannot set the environment).
    #[must_use]
    pub fn with_file_directory(directory: impl Into<std::path::PathBuf>) -> Self {
        Self {
            file: FileSecretProvider::in_directory(directory),
            ..Self::from_env()
        }
    }

    #[must_use]
    pub fn from_env() -> Self {
        Self {
            file: FileSecretProvider::from_env(),
            vault: VaultSecretProvider::from_env(),
            aws: crate::cloud_secrets::AwsSecretsManager::from_env(),
            azure: crate::cloud_secrets::AzureKeyVault::from_env(),
            gcp: crate::cloud_secrets::GcpSecretManager::from_env(),
            allowed: std::env::var("CDP_SECRET_PROVIDERS")
                .ok()
                .map(|list| allowed(&list)),
        }
    }
}

/// The provider names of a `CDP_SECRET_PROVIDERS` list.
fn allowed(list: &str) -> Vec<String> {
    list.split(',')
        .map(|p| p.trim().to_ascii_lowercase())
        .filter(|p| !p.is_empty())
        .collect()
}

thread_local! {
    /// The client whose secrets this thread reads, while it does (E37-10).
    static CLIENT: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Marks this thread as reading `workspace`'s secrets until the guard is dropped (E37-10). With
/// `CDP_VAULT_CLIENT_TOKEN_DIR` set, a `secret://vault/...` reference is then read with that
/// client's own token (`<dir>/<workspace>.token`), whose policy allows only the client's path,
/// so the store itself refuses another client's secret. `None` or `default` is the operator's
/// own and keeps the platform's token.
#[must_use]
pub fn client_scope(workspace: Option<&str>) -> ClientScope {
    let client = workspace.filter(|w| *w != "default").map(str::to_owned);
    ClientScope {
        previous: CLIENT.with(|c| c.replace(client)),
    }
}

/// Puts back the thread's previous client when dropped.
pub struct ClientScope {
    previous: Option<String>,
}

impl Drop for ClientScope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CLIENT.with(|c| *c.borrow_mut() = previous);
    }
}

fn current_client() -> Option<String> {
    CLIENT.with(|c| c.borrow().clone())
}

fn client_tokens() -> Option<std::path::PathBuf> {
    std::env::var("CDP_VAULT_CLIENT_TOKEN_DIR")
        .ok()
        .filter(|d| !d.is_empty())
        .map(Into::into)
}

/// A client's token and the reader made with it.
type ClientReader = (String, std::sync::Arc<VaultSecretProvider>);

/// A client's own reader of the store, made once per client and token.
fn client_vault(workspace: &str) -> Result<std::sync::Arc<VaultSecretProvider>, Diagnostic> {
    static READERS: std::sync::OnceLock<Mutex<HashMap<String, ClientReader>>> =
        std::sync::OnceLock::new();
    let dir = client_tokens()
        .ok_or_else(|| secret_error("PLAT-SECRET-021", "CDP_VAULT_CLIENT_TOKEN_DIR is not set"))?;
    if workspace.is_empty()
        || !workspace
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
    {
        return Err(secret_error("PLAT-SECRET-021", "not a client name"));
    }
    let token = std::fs::read_to_string(dir.join(format!("{workspace}.token")))
        .map(|t| t.trim().to_owned())
        .ok()
        .filter(|t| !t.is_empty())
        .ok_or_else(|| {
            secret_error(
                "PLAT-SECRET-021",
                format!(
                    "the secret store has no token for the client {workspace} (CDP_VAULT_CLIENT_TOKEN_DIR/{workspace}.token); the platform's own token is never used for a client"
                ),
            )
        })?;
    let readers = READERS.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some((known, reader)) = readers.lock().ok().and_then(|r| r.get(workspace).cloned())
        && known == token
    {
        return Ok(reader);
    }
    let address = std::env::var("VAULT_ADDR")
        .ok()
        .filter(|a| !a.is_empty())
        .ok_or_else(|| secret_error("PLAT-SECRET-004", "secret://vault/... needs VAULT_ADDR"))?;
    let reader = std::sync::Arc::new(VaultSecretProvider::new(
        &address,
        SecretValue::resolved(token.clone()),
        std::env::var("VAULT_NAMESPACE").ok(),
        std::env::var("VAULT_CACERT").ok(),
    )?);
    if let Ok(mut r) = readers.lock() {
        r.insert(workspace.to_owned(), (token, reader.clone()));
    }
    Ok(reader)
}

/// The store policy for one client's reader (E37-10): read the values under its own path, and
/// nothing else. Write it with `bao policy write cdp-client-<client> -` and make the client's
/// token with that policy alone.
#[must_use]
pub fn client_policy(mount: &str, workspace: &str) -> String {
    format!(
        "# The secrets of the client {workspace}, read by its runs (E37-10).\n\
         path \"{mount}/data/{workspace}/*\" {{\n  capabilities = [\"read\"]\n}}\n"
    )
}

/// Values opened from a sealed download (E36-31), by `provider/key`; set once, by the process that
/// runs the sealed file, and kept in memory only.
static SEALED: std::sync::OnceLock<std::collections::BTreeMap<String, String>> =
    std::sync::OnceLock::new();

/// Makes every [`PlatformSecrets`] in this process resolve these references (`provider/key`) to
/// these values before asking any provider. It can be set once; a second call is ignored and
/// returns false.
pub fn use_sealed_values(values: std::collections::BTreeMap<String, String>) -> bool {
    for value in values.values() {
        platform_core::register_secret(value);
    }
    SEALED.set(values).is_ok()
}

impl SecretProvider for PlatformSecrets {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        if let Some(value) = SEALED
            .get()
            .and_then(|m| m.get(&format!("{}/{}", reference.provider, reference.key)))
        {
            return Ok(SecretValue::resolved(value.clone()));
        }
        if let Some(allowed) = &self.allowed
            && !allowed.contains(&reference.provider)
        {
            return Err(secret_error(
                "PLAT-SECRET-006",
                format!(
                    "secret provider '{}' is not enabled for this deployment (CDP_SECRET_PROVIDERS={})",
                    reference.provider,
                    allowed.join(",")
                ),
            ));
        }
        let value = match reference.provider.as_str() {
            "env" => EnvironmentSecretProvider.resolve(reference),
            "file" => self.file.resolve(reference),
            "vault" if client_tokens().is_some() && current_client().is_some() => {
                client_vault(&current_client().unwrap_or_default())
                    .and_then(|vault| vault.resolve(reference))
            }
            "vault" => match &self.vault {
                Some(Ok(vault)) => vault.resolve(reference),
                Some(Err(error)) => Err(error.clone()),
                None => Err(secret_error(
                    "PLAT-SECRET-004",
                    "secret://vault/... needs VAULT_ADDR and a token",
                )),
            },
            "aws" => self.aws.resolve(reference),
            "azure" => self.azure.resolve(reference),
            "gcp" => self.gcp.resolve(reference),
            other => Err(secret_error(
                "PLAT-SECRET-005",
                format!(
                    "unknown secret provider '{other}'; use env, file, vault, aws, azure or gcp"
                ),
            )),
        }?;
        platform_core::register_secret(value.expose_for_connector());
        Ok(value)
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

    fn platform(allowed: Option<Vec<String>>) -> PlatformSecrets {
        use crate::cloud_secrets::{
            AwsCredentialSource, AwsSecretsManager, AzureKeyVault, AzureTokenSource,
            GcpSecretManager, GcpTokenSource,
        };
        PlatformSecrets {
            file: FileSecretProvider {
                directory: "/nonexistent".into(),
            },
            vault: None,
            aws: AwsSecretsManager::new(None, None, AwsCredentialSource::Chain),
            azure: AzureKeyVault::new(None, AzureTokenSource::Chain),
            gcp: GcpSecretManager::new(None, GcpTokenSource::Chain),
            allowed,
        }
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
            platform(None)
                .resolve(&SecretReference {
                    provider: "keychain".into(),
                    key: "x".into()
                })
                .unwrap_err()
                .code,
            "PLAT-SECRET-005"
        );
        // A deployment limited to its organisation's cloud refuses the others.
        let aws_only = platform(Some(allowed("aws, file")));
        let refused = aws_only
            .resolve(&SecretReference {
                provider: "gcp".into(),
                key: "p/s".into(),
            })
            .unwrap_err();
        assert_eq!(refused.code, "PLAT-SECRET-006");
        assert!(refused.message.contains("aws,file"));
    }

    #[test]
    fn a_vault_path_cannot_climb_out_of_where_it_points() {
        for path in ["cdp/acme/db", "kv/acme/orders-db"] {
            assert!(plain_path(path), "{path}");
        }
        for path in [
            "cdp/acme/../globex/db",
            "cdp/acme/%2e%2e/globex/db",
            "cdp/acme/%2E%2E/globex/db",
            "cdp/acme/./db",
            "cdp//db",
            "cdp/acme/db?x=1",
            "cdp\\acme",
            "",
        ] {
            assert!(!plain_path(path), "{path}");
        }
        let provider = VaultSecretProvider::new(
            "http://127.0.0.1:9",
            SecretValue::resolved("unused"),
            None,
            None,
        )
        .unwrap();
        let error = provider
            .resolve(
                &SecretReference::parse_uri("secret://vault/cdp/acme/%2e%2e/globex/db#url")
                    .unwrap()
                    .unwrap(),
            )
            .unwrap_err();
        assert_eq!(error.code, "PLAT-SECRET-003", "refused before any request");
    }

    #[test]
    fn a_clients_policy_reads_its_own_path_only() {
        let policy = client_policy("cdp", "acme");
        assert!(policy.contains("path \"cdp/data/acme/*\""), "{policy}");
        assert!(policy.contains("capabilities = [\"read\"]"));
        assert!(!policy.contains("list") && !policy.contains("create"));
    }

    #[test]
    fn a_client_scope_belongs_to_its_thread_and_nests() {
        assert_eq!(current_client(), None);
        {
            let _acme = client_scope(Some("acme"));
            assert_eq!(current_client().as_deref(), Some("acme"));
            {
                let _operator = client_scope(Some("default"));
                assert_eq!(current_client(), None, "the operator's own");
            }
            assert_eq!(current_client().as_deref(), Some("acme"));
            assert!(std::thread::spawn(current_client).join().unwrap().is_none());
        }
        assert_eq!(current_client(), None);
    }
}
