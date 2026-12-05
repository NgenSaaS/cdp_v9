//! Cloud secret managers (E8-2): AWS Secrets Manager, Azure Key Vault and
//! Google Cloud Secret Manager, called over HTTPS with the cloud's own
//! workload identity, so pipelines hold references and never secrets.
//!
//! | Reference | Credentials, in order |
//! |---|---|
//! | `secret://aws/<secret-id or ARN>[#field]` | `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`[/`AWS_SESSION_TOKEN`]; EKS web identity (`AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`); ECS container credentials; EC2 instance metadata (`IMDSv2`) |
//! | `secret://azure/<vault>/<name>[/<version>][#field]` | `AZURE_CLIENT_SECRET`; AKS workload identity (`AZURE_FEDERATED_TOKEN_FILE`); App Service or Container Apps managed identity; VM managed identity |
//! | `secret://gcp/<project>/<secret>[/<version>][#field]` | `GOOGLE_OAUTH_ACCESS_TOKEN`; application default credentials of a user (`gcloud auth application-default login`); the metadata server (GKE workload identity, GCE, Cloud Run) |
//!
//! `#field` reads one field of a JSON secret. Service-account key files are
//! refused: use workload identity. Tokens and resolved values are
//! registered for redaction, and every call is HTTPS unless it goes to the
//! local metadata endpoint or to localhost.
use base64::Engine as _;
use hmac::{Hmac, KeyInit, Mac};
use platform_core::{Diagnostic, SecretProvider, SecretReference, SecretValue};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::sync::Mutex;
use std::time::{Duration, Instant};

fn secret_error(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("secret", message).with_code(code)
}

fn unavailable(message: impl Into<String>) -> Diagnostic {
    secret_error("PLAT-SECRET-004", message)
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

/// An HTTP client that verifies TLS with the operating system's trust
/// store. ureq never picks native-tls by default: without the connector,
/// every `https://` call would fail.
#[must_use]
pub fn agent(timeout: Duration) -> ureq::Agent {
    let builder = ureq::AgentBuilder::new().timeout(timeout);
    match ureq::native_tls::TlsConnector::new() {
        Ok(tls) => builder.tls_connector(std::sync::Arc::new(tls)),
        // No usable trust store: HTTPS calls then fail with a clear transport error.
        Err(_) => builder,
    }
    .build()
}

fn check_https(url: &str) -> Result<(), Diagnostic> {
    let host = url
        .split("://")
        .nth(1)
        .unwrap_or_default()
        .split(['/', ':', '?'])
        .next()
        .unwrap_or_default();
    let allowed = url.starts_with("https://")
        || matches!(
            host,
            "localhost"
                | "127.0.0.1"
                | "169.254.169.254"
                | "169.254.170.2"
                | "metadata.google.internal"
        )
        || std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() == Ok("1");
    if allowed {
        Ok(())
    } else {
        Err(secret_error(
            "PLAT-TLS-001",
            format!("secret endpoints must use https: {host}"),
        ))
    }
}

/// A call's outcome as text, with the status of a refusal but no body (a
/// cloud error body can echo the request).
fn call(request: ureq::Request, body: Option<&str>, what: &str) -> Result<String, Diagnostic> {
    check_https(request.url())?;
    let response = match body {
        Some(body) => request.send_string(body),
        None => request.call(),
    };
    response
        .map_err(|e| match e {
            ureq::Error::Status(status, _) => unavailable(format!("{what} returned HTTP {status}"))
                .with_remediation("check the secret name and the identity's access to it"),
            ureq::Error::Transport(t) => unavailable(format!("cannot reach {what}: {}", t.kind())),
        })?
        .into_string()
        .map_err(|_| unavailable(format!("{what} returned an unreadable response")))
}

fn json(text: &str, what: &str) -> Result<Value, Diagnostic> {
    serde_json::from_str(text).map_err(|_| unavailable(format!("{what} returned invalid JSON")))
}

/// The secret, or one field of a JSON secret.
fn pick(secret: String, field: Option<&str>, name: &str) -> Result<SecretValue, Diagnostic> {
    let Some(field) = field else {
        return Ok(SecretValue::resolved(secret));
    };
    platform_core::register_secret(&secret);
    let object: Value = serde_json::from_str(&secret).map_err(|_| {
        secret_error(
            "PLAT-SECRET-003",
            format!("secret {name} is not JSON, so it has no field '{field}'"),
        )
    })?;
    match object.get(field) {
        Some(Value::String(text)) => Ok(SecretValue::resolved(text.clone())),
        Some(other) if !other.is_null() && !other.is_object() && !other.is_array() => {
            Ok(SecretValue::resolved(other.to_string()))
        }
        _ => Err(secret_error(
            "PLAT-SECRET-004",
            format!("secret {name} has no text field '{field}'"),
        )),
    }
}

/// A token, or credentials, valid until a moment.
struct Cached<T> {
    value: Mutex<Option<(T, Instant)>>,
}

impl<T: Clone> Cached<T> {
    fn new() -> Self {
        Self {
            value: Mutex::new(None),
        }
    }

    /// The cached value while it has more than five minutes left.
    fn get_or(
        &self,
        fetch: impl FnOnce() -> Result<(T, Duration), Diagnostic>,
    ) -> Result<T, Diagnostic> {
        if let Ok(guard) = self.value.lock()
            && let Some((value, until)) = guard.as_ref()
            && *until > Instant::now() + Duration::from_secs(300)
        {
            return Ok(value.clone());
        }
        let (value, lifetime) = fetch()?;
        if let Ok(mut guard) = self.value.lock() {
            *guard = Some((value.clone(), Instant::now() + lifetime));
        }
        Ok(value)
    }
}

fn form(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", encode(k), encode(v)))
        .collect::<Vec<_>>()
        .join("&")
}

/// RFC 3986 percent-encoding of everything but unreserved characters.
fn encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// The lifetime an OAuth token response grants (`expires_in`, as a number or text).
fn lifetime(token: &Value) -> Duration {
    let seconds = match token.get("expires_in") {
        Some(Value::Number(n)) => n.as_u64(),
        Some(Value::String(s)) => s.parse().ok(),
        _ => None,
    };
    Duration::from_secs(seconds.unwrap_or(3600))
}

fn bearer(token: &Value, what: &str) -> Result<SecretValue, Diagnostic> {
    let text = token
        .get("access_token")
        .and_then(Value::as_str)
        .ok_or_else(|| unavailable(format!("{what} returned no access token")))?;
    Ok(SecretValue::resolved(text))
}

// ---------------------------------------------------------------- AWS

/// AWS credentials for Signature Version 4.
#[derive(Clone)]
pub struct AwsCredentials {
    pub access_key: String,
    pub secret_key: SecretValue,
    pub session_token: Option<SecretValue>,
}

/// Where AWS credentials come from.
pub enum AwsCredentialSource {
    /// Fixed credentials (tests, or keys the runtime injects).
    Static(AwsCredentials),
    /// The SDK chain: environment keys, web identity, container, instance.
    Chain,
}

/// AWS Secrets Manager.
pub struct AwsSecretsManager {
    region: Option<String>,
    endpoint: Option<String>,
    source: AwsCredentialSource,
    credentials: Cached<AwsCredentials>,
    agent: ureq::Agent,
}

type HmacSha256 = Hmac<Sha256>;

fn hmac(key: &[u8], data: &str) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

/// The `SigV4` signing key for a day, region and service.
fn signing_key(secret: &str, date: &str, region: &str, service: &str) -> Vec<u8> {
    let k_date = hmac(format!("AWS4{secret}").as_bytes(), date);
    let k_region = hmac(&k_date, region);
    let k_service = hmac(&k_region, service);
    hmac(&k_service, "aws4_request")
}

/// A request to sign: headers are lower-case names with trimmed values.
struct SignRequest<'a> {
    method: &'a str,
    path: &'a str,
    query: &'a str,
    headers: Vec<(String, String)>,
    payload: &'a [u8],
}

/// The `Authorization` header of a `SigV4`-signed request.
fn sign_v4(
    request: &SignRequest<'_>,
    credentials: &AwsCredentials,
    amz_date: &str,
    region: &str,
    service: &str,
) -> String {
    let mut headers = request.headers.clone();
    headers.sort();
    let canonical_headers = headers.iter().fold(String::new(), |mut out, (k, v)| {
        let _ = writeln!(out, "{k}:{v}");
        out
    });
    let signed: Vec<&str> = headers.iter().map(|(k, _)| k.as_str()).collect();
    let signed = signed.join(";");
    let canonical = format!(
        "{}\n{}\n{}\n{canonical_headers}\n{signed}\n{}",
        request.method,
        request.path,
        request.query,
        sha256_hex(request.payload)
    );
    let date = &amz_date[..8];
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let key = signing_key(
        credentials.secret_key.expose_for_connector(),
        date,
        region,
        service,
    );
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={}",
        credentials.access_key,
        hex(&hmac(&key, &to_sign))
    )
}

fn xml_tag<'a>(text: &'a str, tag: &str) -> Option<&'a str> {
    text.split(&format!("<{tag}>"))
        .nth(1)?
        .split(&format!("</{tag}>"))
        .next()
}

fn until(expiration: Option<&str>) -> Duration {
    expiration
        .and_then(|e| chrono::DateTime::parse_from_rfc3339(e).ok())
        .and_then(|e| {
            (e.with_timezone(&chrono::Utc) - chrono::Utc::now())
                .to_std()
                .ok()
        })
        .unwrap_or(Duration::from_secs(900))
}

impl AwsSecretsManager {
    /// The provider for this process: region from `AWS_REGION` or
    /// `AWS_DEFAULT_REGION` (an ARN carries its own), endpoint from
    /// `AWS_ENDPOINT_URL_SECRETS_MANAGER` or `AWS_ENDPOINT_URL`.
    #[must_use]
    pub fn from_env() -> Self {
        Self::new(
            env("AWS_REGION").or_else(|| env("AWS_DEFAULT_REGION")),
            env("AWS_ENDPOINT_URL_SECRETS_MANAGER").or_else(|| env("AWS_ENDPOINT_URL")),
            AwsCredentialSource::Chain,
        )
    }

    #[must_use]
    pub fn new(
        region: Option<String>,
        endpoint: Option<String>,
        source: AwsCredentialSource,
    ) -> Self {
        Self {
            region,
            endpoint,
            source,
            credentials: Cached::new(),
            agent: agent(Duration::from_secs(15)),
        }
    }

    fn credentials(&self) -> Result<AwsCredentials, Diagnostic> {
        match &self.source {
            AwsCredentialSource::Static(c) => Ok(c.clone()),
            AwsCredentialSource::Chain => self.credentials.get_or(|| self.chain()),
        }
    }

    fn chain(&self) -> Result<(AwsCredentials, Duration), Diagnostic> {
        if let (Some(access_key), Some(secret)) =
            (env("AWS_ACCESS_KEY_ID"), env("AWS_SECRET_ACCESS_KEY"))
        {
            let credentials = AwsCredentials {
                access_key,
                secret_key: SecretValue::resolved(secret),
                session_token: env("AWS_SESSION_TOKEN").map(SecretValue::resolved),
            };
            return Ok((credentials, Duration::from_secs(3600)));
        }
        if let (Some(file), Some(role)) = (env("AWS_WEB_IDENTITY_TOKEN_FILE"), env("AWS_ROLE_ARN"))
        {
            return self.web_identity(&file, &role);
        }
        if env("AWS_CONTAINER_CREDENTIALS_FULL_URI").is_some()
            || env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").is_some()
        {
            return self.container();
        }
        if env("AWS_EC2_METADATA_DISABLED").as_deref() != Some("true") {
            return Self::instance();
        }
        Err(unavailable("no AWS credentials were found").with_remediation(
            "run with an IAM role (EKS, ECS or EC2) or set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY",
        ))
    }

    fn web_identity(
        &self,
        file: &str,
        role: &str,
    ) -> Result<(AwsCredentials, Duration), Diagnostic> {
        let token = std::fs::read_to_string(file)
            .map_err(|_| unavailable("cannot read AWS_WEB_IDENTITY_TOKEN_FILE"))?;
        let region = self.region.clone().unwrap_or_else(|| "us-east-1".into());
        let query = form(&[
            ("Action", "AssumeRoleWithWebIdentity"),
            ("RoleArn", role),
            ("RoleSessionName", "cdp-pipeline"),
            ("Version", "2011-06-15"),
            ("WebIdentityToken", token.trim()),
        ]);
        let text = call(
            self.agent
                .get(&format!("https://sts.{region}.amazonaws.com/?{query}")),
            None,
            "AWS STS",
        )?;
        let field = |tag| {
            xml_tag(&text, tag)
                .map(str::to_owned)
                .ok_or_else(|| unavailable("AWS STS returned no credentials"))
        };
        let credentials = AwsCredentials {
            access_key: field("AccessKeyId")?,
            secret_key: SecretValue::resolved(field("SecretAccessKey")?),
            session_token: Some(SecretValue::resolved(field("SessionToken")?)),
        };
        Ok((credentials, until(xml_tag(&text, "Expiration"))))
    }

    fn from_json(value: &Value, what: &str) -> Result<(AwsCredentials, Duration), Diagnostic> {
        let field = |name: &str| {
            value
                .get(name)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| unavailable(format!("{what} returned no credentials")))
        };
        let credentials = AwsCredentials {
            access_key: field("AccessKeyId")?,
            secret_key: SecretValue::resolved(field("SecretAccessKey")?),
            session_token: Some(SecretValue::resolved(field("Token")?)),
        };
        Ok((
            credentials,
            until(value.get("Expiration").and_then(Value::as_str)),
        ))
    }

    fn container(&self) -> Result<(AwsCredentials, Duration), Diagnostic> {
        let url = env("AWS_CONTAINER_CREDENTIALS_FULL_URI").unwrap_or_else(|| {
            format!(
                "http://169.254.170.2{}",
                env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").unwrap_or_default()
            )
        });
        let mut request = self.agent.get(&url);
        let token = env("AWS_CONTAINER_AUTHORIZATION_TOKEN").or_else(|| {
            env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")
                .and_then(|f| std::fs::read_to_string(f).ok())
                .map(|t| t.trim().to_owned())
        });
        if let Some(token) = token {
            request = request.set("Authorization", &token);
        }
        let text = call(request, None, "the ECS credential endpoint")?;
        Self::from_json(
            &json(&text, "the ECS credential endpoint")?,
            "the ECS credential endpoint",
        )
    }

    fn instance() -> Result<(AwsCredentials, Duration), Diagnostic> {
        let quick = agent(Duration::from_secs(2));
        let base = "http://169.254.169.254/latest";
        let what = "EC2 instance metadata";
        let token = call(
            quick
                .put(&format!("{base}/api/token"))
                .set("X-aws-ec2-metadata-token-ttl-seconds", "21600"),
            Some(""),
            what,
        )?;
        let path = format!("{base}/meta-data/iam/security-credentials/");
        let role = call(
            quick.get(&path).set("X-aws-ec2-metadata-token", &token),
            None,
            what,
        )?;
        let role = role.lines().next().unwrap_or_default().trim().to_owned();
        let text = call(
            quick
                .get(&format!("{path}{role}"))
                .set("X-aws-ec2-metadata-token", &token),
            None,
            what,
        )?;
        Self::from_json(&json(&text, what)?, what)
    }

    fn get(&self, id: &str) -> Result<String, Diagnostic> {
        let region = id
            .strip_prefix("arn:")
            .and_then(|arn| arn.split(':').nth(2))
            .map(str::to_owned)
            .or_else(|| self.region.clone())
            .ok_or_else(|| unavailable("set AWS_REGION, or reference the secret by its ARN"))?;
        let endpoint = self
            .endpoint
            .clone()
            .unwrap_or_else(|| format!("https://secretsmanager.{region}.amazonaws.com"));
        let host = endpoint
            .split("://")
            .nth(1)
            .unwrap_or_default()
            .trim_end_matches('/')
            .to_owned();
        let credentials = self.credentials()?;
        let body = serde_json::json!({ "SecretId": id }).to_string();
        let amz_date = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let target = "secretsmanager.GetSecretValue";
        let mut headers = vec![
            (
                "content-type".to_owned(),
                "application/x-amz-json-1.1".to_owned(),
            ),
            ("host".to_owned(), host),
            ("x-amz-date".to_owned(), amz_date.clone()),
            ("x-amz-target".to_owned(), target.to_owned()),
        ];
        if let Some(token) = &credentials.session_token {
            headers.push((
                "x-amz-security-token".to_owned(),
                token.expose_for_connector().to_owned(),
            ));
        }
        let authorization = sign_v4(
            &SignRequest {
                method: "POST",
                path: "/",
                query: "",
                headers: headers.clone(),
                payload: body.as_bytes(),
            },
            &credentials,
            &amz_date,
            &region,
            "secretsmanager",
        );
        let mut request = self
            .agent
            .post(&format!("{}/", endpoint.trim_end_matches('/')))
            .set("Authorization", &authorization);
        for (name, value) in headers.iter().filter(|(n, _)| n != "host") {
            request = request.set(name, value);
        }
        let text = call(request, Some(&body), "AWS Secrets Manager")?;
        let response = json(&text, "AWS Secrets Manager")?;
        if let Some(secret) = response.get("SecretString").and_then(Value::as_str) {
            return Ok(secret.to_owned());
        }
        let binary = response
            .get("SecretBinary")
            .and_then(Value::as_str)
            .ok_or_else(|| unavailable(format!("AWS secret {id} has no value")))?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(binary)
            .map_err(|_| unavailable(format!("AWS secret {id} is not valid base64")))?;
        String::from_utf8(bytes).map_err(|_| unavailable(format!("AWS secret {id} is not text")))
    }
}

fn split_field(key: &str) -> (&str, Option<&str>) {
    match key.rsplit_once('#') {
        Some((location, field)) if !field.is_empty() => (location, Some(field)),
        _ => (key, None),
    }
}

impl SecretProvider for AwsSecretsManager {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        let (id, field) = split_field(&reference.key);
        if id.is_empty() {
            return Err(secret_error(
                "PLAT-SECRET-003",
                "AWS references are secret://aws/<secret-id or ARN>[#field]",
            ));
        }
        pick(self.get(id)?, field, id)
    }
}

// -------------------------------------------------------------- Azure

/// Where Azure access tokens come from.
pub enum AzureTokenSource {
    Static(SecretValue),
    /// Client secret, workload identity, App Service identity, VM identity.
    Chain,
}

/// Azure Key Vault.
pub struct AzureKeyVault {
    /// `https://{vault}.vault.azure.net` unless the vault names its own host.
    vault_url: Option<String>,
    source: AzureTokenSource,
    token: Cached<SecretValue>,
    agent: ureq::Agent,
}

const KEY_VAULT: &str = "https://vault.azure.net";

impl AzureKeyVault {
    #[must_use]
    pub fn from_env() -> Self {
        Self::new(None, AzureTokenSource::Chain)
    }

    /// `vault_url` replaces `https://{vault}.vault.azure.net` (tests).
    #[must_use]
    pub fn new(vault_url: Option<String>, source: AzureTokenSource) -> Self {
        Self {
            vault_url,
            source,
            token: Cached::new(),
            agent: agent(Duration::from_secs(15)),
        }
    }

    fn token(&self) -> Result<SecretValue, Diagnostic> {
        match &self.source {
            AzureTokenSource::Static(token) => Ok(token.clone()),
            AzureTokenSource::Chain => self.token.get_or(|| self.chain()),
        }
    }

    fn chain(&self) -> Result<(SecretValue, Duration), Diagnostic> {
        let authority = env("AZURE_AUTHORITY_HOST")
            .unwrap_or_else(|| "https://login.microsoftonline.com".into());
        let tenant = env("AZURE_TENANT_ID");
        let client = env("AZURE_CLIENT_ID");
        let scope = format!("{KEY_VAULT}/.default");
        let what = "Microsoft Entra ID";
        let assertion = env("AZURE_FEDERATED_TOKEN_FILE")
            .map(|f| {
                std::fs::read_to_string(f)
                    .map(|t| t.trim().to_owned())
                    .map_err(|_| unavailable("cannot read AZURE_FEDERATED_TOKEN_FILE"))
            })
            .transpose()?;
        let secret = env("AZURE_CLIENT_SECRET");
        if let (Some(tenant), Some(client)) = (&tenant, &client)
            && (secret.is_some() || assertion.is_some())
        {
            let mut pairs = vec![
                ("grant_type", "client_credentials"),
                ("client_id", client.as_str()),
                ("scope", scope.as_str()),
            ];
            match (&secret, &assertion) {
                (Some(secret), _) => pairs.push(("client_secret", secret.as_str())),
                (None, Some(assertion)) => {
                    pairs.push((
                        "client_assertion_type",
                        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
                    ));
                    pairs.push(("client_assertion", assertion.as_str()));
                }
                (None, None) => {}
            }
            let text = call(
                self.agent
                    .post(&format!(
                        "{}/{tenant}/oauth2/v2.0/token",
                        authority.trim_end_matches('/')
                    ))
                    .set("Content-Type", "application/x-www-form-urlencoded"),
                Some(&form(&pairs)),
                what,
            )?;
            let token = json(&text, what)?;
            return Ok((bearer(&token, what)?, lifetime(&token)));
        }
        // App Service, Container Apps and Functions managed identity.
        if let (Some(endpoint), Some(header)) = (env("IDENTITY_ENDPOINT"), env("IDENTITY_HEADER")) {
            let mut query = vec![("api-version", "2019-08-01"), ("resource", KEY_VAULT)];
            if let Some(client) = &client {
                query.push(("client_id", client.as_str()));
            }
            let what = "the managed identity endpoint";
            let text = call(
                self.agent
                    .get(&format!("{endpoint}?{}", form(&query)))
                    .set("X-IDENTITY-HEADER", &header),
                None,
                what,
            )?;
            let token = json(&text, what)?;
            return Ok((bearer(&token, what)?, lifetime(&token)));
        }
        // VM and AKS node managed identity.
        let mut query = vec![("api-version", "2018-02-01"), ("resource", KEY_VAULT)];
        if let Some(client) = &client {
            query.push(("client_id", client.as_str()));
        }
        let what = "Azure instance metadata";
        let text = call(
            agent(Duration::from_secs(2))
                .get(&format!(
                    "http://169.254.169.254/metadata/identity/oauth2/token?{}",
                    form(&query)
                ))
                .set("Metadata", "true"),
            None,
            what,
        )
        .map_err(|e| {
            e.with_remediation(
                "use a managed identity or workload identity, or set AZURE_TENANT_ID, AZURE_CLIENT_ID and AZURE_CLIENT_SECRET",
            )
        })?;
        let token = json(&text, what)?;
        Ok((bearer(&token, what)?, lifetime(&token)))
    }
}

impl SecretProvider for AzureKeyVault {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        let (location, field) = split_field(&reference.key);
        let parts: Vec<&str> = location.split('/').collect();
        let (vault, name, version) = match parts.as_slice() {
            [vault, name] => (*vault, *name, ""),
            [vault, name, version] => (*vault, *name, *version),
            _ => (".", "", ""),
        };
        let valid =
            |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
        if !valid(name)
            || !(version.is_empty() || valid(version))
            || vault.is_empty()
            || vault == "."
        {
            return Err(secret_error(
                "PLAT-SECRET-003",
                "Azure references are secret://azure/<vault>/<name>[/<version>][#field]",
            ));
        }
        let base = self.vault_url.clone().unwrap_or_else(|| {
            if vault.contains('.') {
                format!("https://{vault}")
            } else {
                format!("https://{vault}.vault.azure.net")
            }
        });
        let token = self.token()?;
        let what = "Azure Key Vault";
        let text = call(
            self.agent
                .get(&format!(
                    "{}/secrets/{name}/{version}?api-version=7.4",
                    base.trim_end_matches('/')
                ))
                .set(
                    "Authorization",
                    &format!("Bearer {}", token.expose_for_connector()),
                ),
            None,
            what,
        )?;
        let secret = json(&text, what)?
            .get("value")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| unavailable(format!("Azure secret {vault}/{name} has no value")))?;
        pick(secret, field, &format!("{vault}/{name}"))
    }
}

// ---------------------------------------------------------------- GCP

/// Where Google access tokens come from.
pub enum GcpTokenSource {
    Static(SecretValue),
    /// Access token, user application default credentials, metadata server.
    Chain,
}

/// Google Cloud Secret Manager.
pub struct GcpSecretManager {
    endpoint: String,
    source: GcpTokenSource,
    token: Cached<SecretValue>,
    agent: ureq::Agent,
}

impl GcpSecretManager {
    #[must_use]
    pub fn from_env() -> Self {
        Self::new(None, GcpTokenSource::Chain)
    }

    /// `endpoint` replaces `https://secretmanager.googleapis.com` (tests).
    #[must_use]
    pub fn new(endpoint: Option<String>, source: GcpTokenSource) -> Self {
        Self {
            endpoint: endpoint.unwrap_or_else(|| "https://secretmanager.googleapis.com".into()),
            source,
            token: Cached::new(),
            agent: agent(Duration::from_secs(15)),
        }
    }

    fn token(&self) -> Result<SecretValue, Diagnostic> {
        match &self.source {
            GcpTokenSource::Static(token) => Ok(token.clone()),
            GcpTokenSource::Chain => self.token.get_or(|| self.chain()),
        }
    }

    fn chain(&self) -> Result<(SecretValue, Duration), Diagnostic> {
        if let Some(token) = env("GOOGLE_OAUTH_ACCESS_TOKEN") {
            return Ok((SecretValue::resolved(token), Duration::from_secs(3000)));
        }
        let adc = env("GOOGLE_APPLICATION_CREDENTIALS").or_else(|| {
            env("HOME").map(|h| format!("{h}/.config/gcloud/application_default_credentials.json"))
        });
        if let Some(text) = adc.and_then(|path| std::fs::read_to_string(path).ok()) {
            let credentials = json(&text, "the application default credentials")?;
            match credentials.get("type").and_then(Value::as_str) {
                Some("authorized_user") => {
                    let field = |name: &str| {
                        credentials
                            .get(name)
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                unavailable(format!("the user credentials have no {name}"))
                            })
                    };
                    let what = "Google OAuth";
                    let text = call(
                        self.agent
                            .post("https://oauth2.googleapis.com/token")
                            .set("Content-Type", "application/x-www-form-urlencoded"),
                        Some(&form(&[
                            ("grant_type", "refresh_token"),
                            ("client_id", field("client_id")?),
                            ("client_secret", field("client_secret")?),
                            ("refresh_token", field("refresh_token")?),
                        ])),
                        what,
                    )?;
                    let token = json(&text, what)?;
                    return Ok((bearer(&token, what)?, lifetime(&token)));
                }
                Some(kind) => {
                    return Err(secret_error(
                        "PLAT-SECRET-004",
                        format!("'{kind}' credential files are not supported"),
                    )
                    .with_remediation(
                        "use workload identity (the metadata server), user credentials, or GOOGLE_OAUTH_ACCESS_TOKEN",
                    ));
                }
                None => return Err(unavailable("the credential file has no type")),
            }
        }
        let host = env("GCE_METADATA_HOST").unwrap_or_else(|| "metadata.google.internal".into());
        let what = "the Google metadata server";
        let text = call(
            agent(Duration::from_secs(2))
                .get(&format!(
                    "http://{host}/computeMetadata/v1/instance/service-accounts/default/token"
                ))
                .set("Metadata-Flavor", "Google"),
            None,
            what,
        )
        .map_err(|e| {
            e.with_remediation(
                "run with workload identity, or log in with gcloud auth application-default login",
            )
        })?;
        let token = json(&text, what)?;
        Ok((bearer(&token, what)?, lifetime(&token)))
    }
}

impl SecretProvider for GcpSecretManager {
    fn resolve(&self, reference: &SecretReference) -> Result<SecretValue, Diagnostic> {
        let (location, field) = split_field(&reference.key);
        let parts: Vec<&str> = location.split('/').collect();
        let (project, secret, version) = match parts.as_slice() {
            [project, secret] => (*project, *secret, "latest"),
            [project, secret, version] => (*project, *secret, *version),
            _ => ("", "", ""),
        };
        let valid = |s: &str| {
            !s.is_empty()
                && s.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        };
        if !valid(project) || !valid(secret) || !valid(version) {
            return Err(secret_error(
                "PLAT-SECRET-003",
                "GCP references are secret://gcp/<project>/<secret>[/<version>][#field]",
            ));
        }
        let token = self.token()?;
        let what = "Google Secret Manager";
        let text = call(
            self.agent
                .get(&format!(
                    "{}/v1/projects/{project}/secrets/{secret}/versions/{version}:access",
                    self.endpoint.trim_end_matches('/')
                ))
                .set(
                    "Authorization",
                    &format!("Bearer {}", token.expose_for_connector()),
                ),
            None,
            what,
        )?;
        let data = json(&text, what)?
            .pointer("/payload/data")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| unavailable(format!("GCP secret {project}/{secret} has no payload")))?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(data)
            .map_err(|_| {
                unavailable(format!("GCP secret {project}/{secret} is not valid base64"))
            })?;
        let secret_text = String::from_utf8(bytes)
            .map_err(|_| unavailable(format!("GCP secret {project}/{secret} is not text")))?;
        pick(secret_text, field, &format!("{project}/{secret}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_agent_speaks_tls() {
        // A server that accepts and hangs up: with a TLS backend the call
        // fails in the handshake, without one it never tries.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || drop(listener.accept()));
        let error = agent(Duration::from_secs(5))
            .get(&format!("https://127.0.0.1:{port}/"))
            .call()
            .unwrap_err();
        let _ = server.join();
        let ureq::Error::Transport(transport) = error else {
            panic!("expected a transport error");
        };
        assert_ne!(
            transport.kind(),
            ureq::ErrorKind::UnknownScheme,
            "{transport}"
        );
    }
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    /// A local server answering each request in turn; returns what it was sent.
    fn mock(responses: Vec<(u16, String)>) -> (String, std::thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let handle = std::thread::spawn(move || {
            let mut seen = Vec::new();
            for (status, body) in responses {
                let (stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request = String::new();
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap() <= 2 {
                        break;
                    }
                    if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = v.trim().parse().unwrap_or(0);
                    }
                    request.push_str(&line);
                }
                let mut content = vec![0; length];
                reader.read_exact(&mut content).unwrap();
                request.push_str(&String::from_utf8_lossy(&content));
                let mut stream = stream;
                write!(stream, "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                seen.push(request);
            }
            seen
        });
        (address, handle)
    }

    fn reference(provider: &str, key: &str) -> SecretReference {
        SecretReference {
            provider: provider.into(),
            key: key.into(),
        }
    }

    #[test]
    fn sigv4_matches_the_aws_documentation_example() {
        // The IAM ListUsers example of the AWS Signature Version 4 documentation.
        let key = signing_key(
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            "20150830",
            "us-east-1",
            "iam",
        );
        assert_eq!(
            hex(&key),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
        let authorization = sign_v4(
            &SignRequest {
                method: "GET",
                path: "/",
                query: "Action=ListUsers&Version=2010-05-08",
                headers: vec![
                    (
                        "content-type".into(),
                        "application/x-www-form-urlencoded; charset=utf-8".into(),
                    ),
                    ("host".into(), "iam.amazonaws.com".into()),
                    ("x-amz-date".into(), "20150830T123600Z".into()),
                ],
                payload: b"",
            },
            &AwsCredentials {
                access_key: "AKIDEXAMPLE".into(),
                secret_key: SecretValue::resolved("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"),
                session_token: None,
            },
            "20150830T123600Z",
            "us-east-1",
            "iam",
        );
        assert_eq!(
            authorization,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, \
             SignedHeaders=content-type;host;x-amz-date, \
             Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
        );
    }

    #[test]
    fn aws_reads_a_signed_secret_and_a_field() {
        let (address, server) = mock(vec![(
            200,
            r#"{"Name":"cdp/pg","SecretString":"{\"url\":\"postgres://u:Aws-Pass-1@db/x\",\"port\":5432}"}"#.into(),
        )]);
        let aws = AwsSecretsManager::new(
            Some("eu-west-1".into()),
            Some(address),
            AwsCredentialSource::Static(AwsCredentials {
                access_key: "AKIDTEST".into(),
                secret_key: SecretValue::resolved("aws-secret-key-55"),
                session_token: Some(SecretValue::resolved("aws-session-66")),
            }),
        );
        let value = aws.resolve(&reference("aws", "cdp/pg#url")).unwrap();
        assert_eq!(value.expose_for_connector(), "postgres://u:Aws-Pass-1@db/x");
        let request = server.join().unwrap().remove(0);
        let lower = request.to_ascii_lowercase();
        assert!(request.starts_with("POST / "), "{request}");
        assert!(lower.contains("x-amz-target: secretsmanager.getsecretvalue"));
        assert!(
            lower.contains("credential=akidtest/")
                && lower.contains("/eu-west-1/secretsmanager/aws4_request")
        );
        assert!(lower.contains("x-amz-security-token: aws-session-66"));
        assert!(request.contains(r#"{"SecretId":"cdp/pg"}"#));
        assert!(
            !request.contains("aws-secret-key-55"),
            "the secret key never leaves"
        );
        assert_eq!(
            platform_core::redact("dsn postgres://u:Aws-Pass-1@db/x"),
            "dsn [REDACTED]"
        );
        assert_eq!(platform_core::redact("pass Aws-Pass-1"), "pass [REDACTED]");
    }

    #[test]
    fn aws_errors_name_the_status_not_the_body() {
        let (address, server) = mock(vec![(400, r#"{"__type":"ResourceNotFoundException","message":"Secrets Manager can't find cdp/x"}"#.into())]);
        let aws = AwsSecretsManager::new(
            None,
            Some(address),
            AwsCredentialSource::Static(AwsCredentials {
                access_key: "AKIDTEST".into(),
                secret_key: SecretValue::resolved("k"),
                session_token: None,
            }),
        );
        // The ARN carries the region.
        let error = aws
            .resolve(&reference(
                "aws",
                "arn:aws:secretsmanager:ap-south-1:123456789012:secret:cdp/x",
            ))
            .unwrap_err();
        server.join().unwrap();
        assert_eq!(error.code, "PLAT-SECRET-004");
        assert!(error.message.contains("HTTP 400"), "{}", error.message);
        let no_region = AwsSecretsManager::new(None, None, AwsCredentialSource::Chain);
        assert!(
            no_region
                .resolve(&reference("aws", "cdp/x"))
                .unwrap_err()
                .message
                .contains("AWS_REGION")
        );
    }

    #[test]
    fn azure_key_vault_reads_a_version_with_a_bearer_token() {
        let (address, server) = mock(vec![(200, r#"{"value":"Azure-Pass-2","id":"x"}"#.into())]);
        let vault = AzureKeyVault::new(
            Some(address),
            AzureTokenSource::Static(SecretValue::resolved("azure-token-77")),
        );
        let value = vault
            .resolve(&reference("azure", "org-vault/pg-password/abc123"))
            .unwrap();
        assert_eq!(value.expose_for_connector(), "Azure-Pass-2");
        let request = server.join().unwrap().remove(0);
        assert!(
            request.starts_with("GET /secrets/pg-password/abc123?api-version=7.4 "),
            "{request}"
        );
        assert!(request.contains("Bearer azure-token-77"));
        assert_eq!(
            vault
                .resolve(&reference("azure", "only-a-vault"))
                .unwrap_err()
                .code,
            "PLAT-SECRET-003"
        );
        assert_eq!(
            vault
                .resolve(&reference("azure", "v/../etc"))
                .unwrap_err()
                .code,
            "PLAT-SECRET-003"
        );
    }

    #[test]
    fn gcp_secret_manager_decodes_the_payload() {
        let payload = base64::engine::general_purpose::STANDARD
            .encode(r#"{"user":"cdp","password":"Gcp-Pass-3"}"#);
        let body = format!(r#"{{"name":"x","payload":{{"data":"{payload}"}}}}"#);
        let (address, server) = mock(vec![(200, body.clone()), (200, body)]);
        let gcp = GcpSecretManager::new(
            Some(address),
            GcpTokenSource::Static(SecretValue::resolved("gcp-token-88")),
        );
        let value = gcp
            .resolve(&reference("gcp", "pilot-org/pg#password"))
            .unwrap();
        assert_eq!(value.expose_for_connector(), "Gcp-Pass-3");
        let missing = gcp
            .resolve(&reference("gcp", "pilot-org/pg#missing"))
            .unwrap_err();
        assert!(
            missing.message.contains("no text field"),
            "{}",
            missing.message
        );
        let request = server.join().unwrap().remove(0);
        assert!(
            request.starts_with("GET /v1/projects/pilot-org/secrets/pg/versions/latest:access "),
            "{request}"
        );
        assert!(request.contains("Bearer gcp-token-88"));
    }

    #[test]
    fn remote_plain_http_is_refused() {
        assert_eq!(
            check_https("http://vault.example.com/x").unwrap_err().code,
            "PLAT-TLS-001"
        );
        assert!(check_https("http://169.254.169.254/latest").is_ok());
        assert!(check_https("https://secretmanager.googleapis.com").is_ok());
        assert_eq!(encode("a b/c+d"), "a%20b%2Fc%2Bd");
    }
}
