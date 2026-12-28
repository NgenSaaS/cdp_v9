//! Operating the secret store: whether `OpenBao` (or Vault) is sealed, and rotating its encryption
//! key (E39-3).
//!
//! The platform holds no master key of its own: secrets live in `OpenBao`, which encrypts them
//! with a keyring protected by its root key, itself unsealed by unseal keys or a cloud KMS. So
//! "rotating the master key" means asking the store to do it:
//!
//! * `rotate` adds a new encryption key to the keyring (`PUT /v1/sys/rotate`). New writes use it;
//!   existing values stay readable and are re-encrypted as they are written again. It needs a
//!   token with `sudo` on `sys/rotate` and `read` on `sys/key-status`.
//! * `status` reads `sys/seal-status` (no token needed) and, given a token, `sys/key-status`:
//!   the keyring's term and when it was installed, which is what an auditor asks for.
//!
//! Rotating the root key or the unseal keys (`bao operator rotate-keys`, or a KMS key) needs
//! the unseal key holders or the KMS, and stays an operator step (SECRETS.md).

use crate::secrets::vault_agent;
use platform_core::Diagnostic;
use serde_json::Value;

fn ops_error(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("secret_store", message).with_code(code)
}

/// The diagnostic for a 503 from the store: sealed, or not able to answer.
pub(crate) fn unavailable(response: ureq::Response) -> Diagnostic {
    let said = response
        .into_string()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if said.contains("sealed") {
        ops_error(
            "PLAT-SECRET-007",
            "the secret store is sealed: no secret can be read until it is unsealed",
        )
        .with_remediation(
            "unseal it (bao operator unseal, or check its KMS auto-unseal); runs that failed on this retry or can be replayed",
        )
    } else {
        ops_error(
            "PLAT-SECRET-004",
            "the secret store answered 503: it is starting, in standby, or overloaded",
        )
    }
}

/// What the store says about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreStatus {
    pub initialized: bool,
    pub sealed: bool,
    pub version: String,
    /// The encryption keyring's term (1 for a store never rotated) and when that key was
    /// installed; `None` without a token allowed to read `sys/key-status`.
    pub term: Option<u64>,
    pub installed: Option<String>,
}

fn call(
    agent: &ureq::Agent,
    method: &str,
    url: &str,
    token: Option<&str>,
) -> Result<Value, Diagnostic> {
    let mut request = agent.request(method, url);
    if let Some(token) = token {
        request = request.set("X-Vault-Token", token);
    }
    let response = request.call().map_err(|e| match e {
        ureq::Error::Status(503, r) => unavailable(r),
        ureq::Error::Status(403, _) => ops_error(
            "PLAT-SECRET-008",
            format!("the secret store refused the token for {}", path_of(url)),
        )
        .with_remediation("rotation needs sudo on sys/rotate and read on sys/key-status"),
        ureq::Error::Status(status, _) => ops_error(
            "PLAT-SECRET-004",
            format!("the secret store answered {status} for {}", path_of(url)),
        ),
        ureq::Error::Transport(t) => ops_error(
            "PLAT-SECRET-004",
            format!("cannot reach the secret store: {}", t.kind()),
        ),
    })?;
    let text = response.into_string().unwrap_or_default();
    if text.trim().is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_str(&text).map_err(|_| {
        ops_error(
            "PLAT-SECRET-004",
            "the secret store sent an unreadable answer",
        )
    })
}

fn path_of(url: &str) -> &str {
    url.find("/v1/").map_or(url, |at| &url[at..])
}

/// The store's seal state, and its key term when the token may read it.
///
/// # Errors
/// `PLAT-SECRET-004` when the store cannot be reached, `PLAT-TLS-*` for the address.
pub fn status(
    address: &str,
    token: Option<&str>,
    ca_file: Option<String>,
) -> Result<StoreStatus, Diagnostic> {
    let (address, agent) = vault_agent(address, ca_file)?;
    let seal = call(
        &agent,
        "GET",
        &format!("{address}/v1/sys/seal-status"),
        None,
    )?;
    let mut status = StoreStatus {
        initialized: seal["initialized"].as_bool().unwrap_or(false),
        sealed: seal["sealed"].as_bool().unwrap_or(true),
        version: seal["version"].as_str().unwrap_or_default().to_owned(),
        term: None,
        installed: None,
    };
    if let (Some(token), false) = (token, status.sealed) {
        let keys = call(
            &agent,
            "GET",
            &format!("{address}/v1/sys/key-status"),
            Some(token),
        )?;
        // Some versions wrap the answer in "data".
        let keys = if keys.get("term").is_some() {
            keys
        } else {
            keys["data"].clone()
        };
        status.term = keys["term"].as_u64();
        status.installed = keys["install_time"].as_str().map(str::to_owned);
    }
    Ok(status)
}

/// Adds a new key to the store's encryption keyring; returns the status after.
///
/// # Errors
/// `PLAT-SECRET-007` when sealed, `PLAT-SECRET-008` when the token may not rotate,
/// `PLAT-SECRET-009` when the term did not move.
pub fn rotate(
    address: &str,
    token: &str,
    ca_file: Option<String>,
) -> Result<StoreStatus, Diagnostic> {
    let before = status(address, Some(token), ca_file.clone())?;
    if before.sealed {
        return Err(ops_error(
            "PLAT-SECRET-007",
            "the secret store is sealed: unseal it first",
        ));
    }
    let (base, agent) = vault_agent(address, ca_file.clone())?;
    call(&agent, "PUT", &format!("{base}/v1/sys/rotate"), Some(token))?;
    let after = status(address, Some(token), ca_file)?;
    match (before.term, after.term) {
        (Some(old), Some(new)) if new > old => Ok(after),
        _ => Err(ops_error(
            "PLAT-SECRET-009",
            "the store accepted the rotation but its key term did not move",
        )),
    }
}

/// Whether the store at `VAULT_ADDR` is sealed, for `/metrics`: `None` without `VAULT_ADDR` or
/// when it cannot be asked. Asked at most every 30 seconds.
#[must_use]
pub fn sealed_now() -> Option<bool> {
    static LAST: std::sync::Mutex<Option<(std::time::Instant, Option<bool>)>> =
        std::sync::Mutex::new(None);
    let address = std::env::var("VAULT_ADDR").ok().filter(|a| !a.is_empty())?;
    if let Ok(last) = LAST.lock()
        && let Some((at, value)) = *last
        && at.elapsed() < std::time::Duration::from_secs(30)
    {
        return value;
    }
    let value = status(&address, None, std::env::var("VAULT_CACERT").ok())
        .ok()
        .map(|s| s.sealed);
    if let Ok(mut last) = LAST.lock() {
        *last = Some((std::time::Instant::now(), value));
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    /// A store that answers every request with `status` and `body`.
    fn store(status: u16, body: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming().take(4) {
                let Ok(mut stream) = stream else { continue };
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        address
    }

    #[test]
    fn a_sealed_store_is_named_as_such() {
        let address = store(503, r#"{"errors":["Vault is sealed"]}"#);
        let provider = crate::secrets::VaultSecretProvider::new(
            &address,
            platform_core::SecretValue::resolved("t"),
            None,
            None,
        )
        .unwrap();
        let reference = platform_core::SecretReference::parse_uri("secret://vault/kv/app#password")
            .unwrap()
            .unwrap();
        let error = platform_core::SecretProvider::resolve(&provider, &reference).unwrap_err();
        assert_eq!(error.code, "PLAT-SECRET-007");
        let busy = store(503, r#"{"errors":["standby"]}"#);
        assert_eq!(
            status(&busy, None, None).unwrap_err().code,
            "PLAT-SECRET-004"
        );
    }

    #[test]
    fn status_reads_the_seal_state() {
        let address = store(
            200,
            r#"{"initialized":true,"sealed":true,"version":"2.6.6"}"#,
        );
        let found = status(&address, Some("t"), None).unwrap();
        assert!(found.sealed && found.initialized);
        assert_eq!(
            (found.term, found.version.as_str()),
            (None, "2.6.6"),
            "sealed: no key status"
        );
        assert_eq!(
            rotate(&address, "t", None).unwrap_err().code,
            "PLAT-SECRET-007"
        );
    }
}
