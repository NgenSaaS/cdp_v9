//! The platform's write path to a customer's secrets in `OpenBao` or `HashiCorp` Vault (KV v2).
//!
//! A customer's secrets live under `<mount>/<customer>/<name>`; the customer is the account's
//! workspace. The console and API write through this store with a token whose policy may create,
//! update, delete and list, but not read a value: the API process cannot read a secret back, even
//! if it is compromised. Pipelines read them through `secret://vault/<mount>/<customer>/<name>#<field>`
//! (see [`crate::secrets`]) with a different, read-only token.
//!
//! Error messages carry the path and the HTTP status, never a value.
use crate::secrets::vault_agent;
use platform_core::{Diagnostic, SecretValue};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const MAX_FIELDS: usize = 20;
const MAX_VALUE_BYTES: usize = 64 * 1024;
const MAX_LISTED: usize = 200;

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("secret", message).with_code("PLAT-SECRET-010")
}

fn store_error(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("secret", message).with_code("PLAT-SECRET-012")
}

/// A secret's name: lower-case letters, digits, `-`, `_` and `.`, starting with a letter or digit.
#[must_use]
pub fn valid_secret_name(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= 64
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        && chars
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_' | '.'))
        && !name.contains("..")
}

fn valid_field(field: &str) -> bool {
    !field.is_empty()
        && field.len() <= 64
        && field.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// What the store knows about one secret: never its value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredSecret {
    pub name: String,
    pub version: u64,
    pub updated_at: Option<String>,
}

/// The write-only side of a customer's secrets.
pub struct SecretStore {
    address: String,
    token: SecretValue,
    namespace: Option<String>,
    mount: String,
    agent: ureq::Agent,
}

impl SecretStore {
    /// Configures the store from `VAULT_ADDR`, the write token (`CDP_SECRETS_WRITE_TOKEN` or
    /// `CDP_SECRETS_WRITE_TOKEN_FILE`), and optionally `CDP_SECRETS_MOUNT` (default `cdp`),
    /// `VAULT_NAMESPACE` and `VAULT_CACERT`. `None` when `VAULT_ADDR` is unset.
    ///
    /// # Errors
    /// A diagnostic for a missing write token, an unreadable CA file or plain HTTP to a remote host.
    pub fn from_env() -> Option<Result<Self, Diagnostic>> {
        let address = std::env::var("VAULT_ADDR").ok().filter(|a| !a.is_empty())?;
        let token = std::env::var("CDP_SECRETS_WRITE_TOKEN")
            .ok()
            .filter(|t| !t.is_empty())
            .or_else(|| {
                std::env::var("CDP_SECRETS_WRITE_TOKEN_FILE")
                    .ok()
                    .and_then(|p| std::fs::read_to_string(p).ok())
                    .map(|t| t.trim().to_owned())
                    .filter(|t| !t.is_empty())
            });
        let mount = std::env::var("CDP_SECRETS_MOUNT")
            .ok()
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| "cdp".to_owned());
        Some(token.map_or_else(
            || {
                Err(store_error(
                    "VAULT_ADDR is set but neither CDP_SECRETS_WRITE_TOKEN nor CDP_SECRETS_WRITE_TOKEN_FILE is",
                ))
            },
            |token| {
                Self::new(
                    &address,
                    SecretValue::resolved(token),
                    std::env::var("VAULT_NAMESPACE").ok(),
                    std::env::var("VAULT_CACERT").ok(),
                    &mount,
                )
            },
        ))
    }

    /// A store at `address` writing with `token` under `mount`.
    ///
    /// # Errors
    /// See [`Self::from_env`].
    pub fn new(
        address: &str,
        token: SecretValue,
        namespace: Option<String>,
        ca_file: Option<String>,
        mount: &str,
    ) -> Result<Self, Diagnostic> {
        if mount.is_empty() || mount.contains("..") || mount.starts_with('/') {
            return Err(invalid("CDP_SECRETS_MOUNT is not a valid mount path"));
        }
        let (address, agent) = vault_agent(address, ca_file)?;
        Ok(Self {
            address,
            token,
            namespace,
            mount: mount.trim_end_matches('/').to_owned(),
            agent,
        })
    }

    /// The reference a pipeline or source uses to read `field` of the secret.
    #[must_use]
    pub fn reference(&self, customer: &str, name: &str, field: &str) -> String {
        format!("secret://vault/{}/{customer}/{name}#{field}", self.mount)
    }

    fn call(
        &self,
        method: &str,
        url: &str,
        body: Option<&Value>,
        what: &str,
    ) -> Result<Option<Value>, Diagnostic> {
        let mut request = self
            .agent
            .request(method, url)
            .set("X-Vault-Token", self.token.expose_for_connector());
        if let Some(namespace) = &self.namespace {
            request = request.set("X-Vault-Namespace", namespace);
        }
        let result = match body {
            Some(b) => request.send_string(&b.to_string()),
            None => request.call(),
        };
        match result {
            Ok(response) => Ok(response
                .into_string()
                .ok()
                .and_then(|t| serde_json::from_str(&t).ok())),
            Err(ureq::Error::Status(404, _)) => Ok(None),
            Err(ureq::Error::Status(status, _)) => Err(store_error(format!(
                "the secret store returned HTTP {status} for {what}"
            ))
            .with_remediation("check the write token's policy and that the mount is KV v2")),
            Err(ureq::Error::Transport(t)) => Err(store_error(format!(
                "cannot reach the secret store: {}",
                t.kind()
            ))),
        }
    }

    fn check_customer(customer: &str) -> Result<(), Diagnostic> {
        if customer.is_empty()
            || customer.len() > 64
            || !customer
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'))
        {
            return Err(invalid("the customer is not a valid workspace name"));
        }
        Ok(())
    }

    /// Writes a new version of the secret and returns its version number.
    ///
    /// # Errors
    /// `PLAT-SECRET-010` for a bad name, field or size; `PLAT-SECRET-012` when the store refuses.
    pub fn put(
        &self,
        customer: &str,
        name: &str,
        fields: &BTreeMap<String, String>,
    ) -> Result<u64, Diagnostic> {
        Self::check_customer(customer)?;
        if !valid_secret_name(name) {
            return Err(invalid(
                "name: use 1-64 lower-case letters, digits, '-', '_' or '.'",
            ));
        }
        if fields.is_empty() || fields.len() > MAX_FIELDS {
            return Err(invalid(format!("give 1 to {MAX_FIELDS} fields")));
        }
        if let Some(bad) = fields.keys().find(|f| !valid_field(f)) {
            return Err(invalid(format!(
                "field name '{bad}': use letters, digits and '_' (at most 64)"
            )));
        }
        if fields
            .values()
            .any(|v| v.is_empty() || v.len() > MAX_VALUE_BYTES)
        {
            return Err(invalid(format!(
                "each value must be 1 to {MAX_VALUE_BYTES} bytes"
            )));
        }
        let url = format!("{}/v1/{}/data/{customer}/{name}", self.address, self.mount);
        let answer = self.call("POST", &url, Some(&json!({ "data": fields })), name)?;
        answer
            .and_then(|a| a.pointer("/data/version").and_then(Value::as_u64))
            .ok_or_else(|| store_error("the secret store answered without a version"))
    }

    /// Deletes the secret and every version of it.
    ///
    /// # Errors
    /// `PLAT-SECRET-010` for a bad name; `PLAT-SECRET-012` when the store refuses.
    pub fn delete(&self, customer: &str, name: &str) -> Result<(), Diagnostic> {
        Self::check_customer(customer)?;
        if !valid_secret_name(name) {
            return Err(invalid("name is not valid"));
        }
        let url = format!(
            "{}/v1/{}/metadata/{customer}/{name}",
            self.address, self.mount
        );
        self.call("DELETE", &url, None, name).map(|_| ())
    }

    /// The customer's secrets by name, with version and time, never a value.
    ///
    /// # Errors
    /// `PLAT-SECRET-012` when the store refuses.
    pub fn list(&self, customer: &str) -> Result<Vec<StoredSecret>, Diagnostic> {
        Self::check_customer(customer)?;
        let url = format!(
            "{}/v1/{}/metadata/{customer}/?list=true",
            self.address, self.mount
        );
        let keys: Vec<String> = self
            .call("GET", &url, None, "the list")?
            .and_then(|a| a.pointer("/data/keys").cloned())
            .and_then(|k| serde_json::from_value(k).ok())
            .unwrap_or_default();
        let mut found = Vec::new();
        for key in keys
            .into_iter()
            .filter(|k| !k.ends_with('/'))
            .take(MAX_LISTED)
        {
            let url = format!(
                "{}/v1/{}/metadata/{customer}/{key}",
                self.address, self.mount
            );
            let Some(meta) = self.call("GET", &url, None, &key)? else {
                continue;
            };
            found.push(StoredSecret {
                version: meta
                    .pointer("/data/current_version")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                updated_at: meta
                    .pointer("/data/updated_time")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                name: key,
            });
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    /// Answers each request in turn with the next `(status, body)`; returns what it was sent.
    fn mock(answers: Vec<(u16, &'static str)>) -> (String, std::thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let handle = std::thread::spawn(move || {
            let mut seen = Vec::new();
            for (status, body) in answers {
                let (stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut head = String::new();
                let mut length = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap() <= 2 {
                        break;
                    }
                    if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = v.trim().parse().unwrap();
                    }
                    head.push_str(&line);
                }
                let mut payload = vec![0u8; length];
                reader.read_exact(&mut payload).unwrap();
                head.push_str(&String::from_utf8(payload).unwrap());
                seen.push(head);
                let mut stream = stream;
                write!(stream, "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
            seen
        });
        (address, handle)
    }

    fn store(address: &str) -> SecretStore {
        SecretStore::new(
            address,
            SecretValue::resolved("write-token-1"),
            Some("team".to_owned()),
            None,
            "cdp",
        )
        .unwrap()
    }

    fn fields(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn put_writes_a_version_under_the_customer_and_never_echoes_the_value() {
        let (address, server) = mock(vec![(
            200,
            r#"{"data":{"version":3,"created_time":"2026-12-24T00:00:00Z"}}"#,
        )]);
        let version = store(&address)
            .put("acme", "orders-db", &fields(&[("url", "mysql://u:p@h/db")]))
            .unwrap();
        assert_eq!(version, 3);
        let request = &server.join().unwrap()[0];
        assert!(
            request.starts_with("POST /v1/cdp/data/acme/orders-db "),
            "{request}"
        );
        assert!(
            request.contains("X-Vault-Token: write-token-1"),
            "{request}"
        );
        assert!(request.contains("X-Vault-Namespace: team"), "{request}");
        assert!(request.contains(r#"{"data":{"url":"mysql://u:p@h/db"}}"#));
    }

    #[test]
    fn a_refusal_names_the_status_and_not_the_value() {
        let (address, server) = mock(vec![(403, r#"{"errors":["permission denied"]}"#)]);
        let error = store(&address)
            .put(
                "acme",
                "orders-db",
                &fields(&[("url", "super-secret-value")]),
            )
            .unwrap_err();
        server.join().unwrap();
        assert_eq!(error.code, "PLAT-SECRET-012");
        assert!(error.message.contains("HTTP 403"), "{}", error.message);
        assert!(!format!("{error:?}").contains("super-secret-value"));
    }

    #[test]
    fn list_reads_names_and_versions_from_metadata() {
        let (address, server) = mock(vec![
            (
                200,
                r#"{"data":{"keys":["orders-db","kafka/","crm-token"]}}"#,
            ),
            (
                200,
                r#"{"data":{"current_version":2,"updated_time":"2026-12-24T01:00:00Z"}}"#,
            ),
            (
                200,
                r#"{"data":{"current_version":1,"updated_time":"2026-12-24T02:00:00Z"}}"#,
            ),
        ]);
        let found = store(&address).list("acme").unwrap();
        let seen = server.join().unwrap();
        assert!(
            seen[0].starts_with("GET /v1/cdp/metadata/acme/?list=true "),
            "{}",
            seen[0]
        );
        assert_eq!(
            found,
            vec![
                StoredSecret {
                    name: "orders-db".into(),
                    version: 2,
                    updated_at: Some("2026-12-24T01:00:00Z".into())
                },
                StoredSecret {
                    name: "crm-token".into(),
                    version: 1,
                    updated_at: Some("2026-12-24T02:00:00Z".into())
                },
            ]
        );
    }

    #[test]
    fn an_empty_customer_lists_nothing_and_delete_removes_the_metadata() {
        let (address, server) = mock(vec![(404, r#"{"errors":[]}"#), (204, "")]);
        let s = store(&address);
        assert_eq!(s.list("acme").unwrap(), Vec::<StoredSecret>::new());
        s.delete("acme", "orders-db").unwrap();
        let seen = server.join().unwrap();
        assert!(
            seen[1].starts_with("DELETE /v1/cdp/metadata/acme/orders-db "),
            "{}",
            seen[1]
        );
    }

    #[test]
    fn bad_names_fields_and_sizes_are_refused_before_any_request() {
        let s = store("http://127.0.0.1:9");
        let ok = fields(&[("value", "x")]);
        for name in ["", "Orders", "a/b", "..", "a..b", "-x", &"n".repeat(65)] {
            assert_eq!(
                s.put("acme", name, &ok).unwrap_err().code,
                "PLAT-SECRET-010",
                "{name}"
            );
        }
        assert!(s.put("../x", "n", &ok).is_err());
        assert!(s.put("acme", "n", &BTreeMap::new()).is_err());
        assert!(s.put("acme", "n", &fields(&[("bad field", "x")])).is_err());
        assert!(s.put("acme", "n", &fields(&[("value", "")])).is_err());
        assert!(
            s.put(
                "acme",
                "n",
                &fields(&[("value", &"x".repeat(MAX_VALUE_BYTES + 1))])
            )
            .is_err()
        );
        assert!(valid_secret_name("orders-db.v2_x"));
    }

    #[test]
    fn the_reference_points_a_pipeline_at_the_customers_path() {
        let s = store("http://127.0.0.1:9");
        assert_eq!(
            s.reference("acme", "orders-db", "url"),
            "secret://vault/cdp/acme/orders-db#url"
        );
    }
}
