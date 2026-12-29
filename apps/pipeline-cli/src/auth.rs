//! Who may call the API (E8-4): OIDC access tokens, roles and permissions.
//!
//! | Role | May |
//! | --- | --- |
//! | scraper | read `/metrics` only (Prometheus) |
//! | viewer | read pipelines, runs and evidence; validate and plan documents |
//! | operator | as viewer, and queue, cancel, pause and resume runs |
//! | engineer | as operator, and register pipeline versions write customer profiles and manage data sources |
//! | admin | as engineer, read the audit log and reveal personal data |
//!
//! A caller's role comes from a claim of their access token (`roles` by
//! default; a dotted path such as `realm_access.roles` for Keycloak),
//! either named after the roles or mapped from the identity provider's
//! groups. The highest role wins. A shared `CDP_API_TOKEN`, if set, acts
//! as admin, for break-glass and automation without an identity provider.
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use platform_core::Diagnostic;
use serde_json::Value;
use std::sync::RwLock;
use std::time::{Duration, Instant};

/// A role, in increasing order of power.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    /// Event collection only: a write key (E19-3). Never granted by a token
    /// or an OIDC claim, so it is not in [`Role::ALL`].
    Collector,
    /// A client agent (E36-24): claims and reports the jobs of its own customer, nothing else.
    /// Never granted by a token or an OIDC claim, so it is not in [`Role::ALL`].
    Agent,
    /// Metrics only, for Prometheus (`CDP_METRICS_TOKEN`).
    Scraper,
    Viewer,
    Operator,
    Engineer,
    Admin,
}

impl Role {
    pub const ALL: [Self; 5] = [
        Self::Scraper,
        Self::Viewer,
        Self::Operator,
        Self::Engineer,
        Self::Admin,
    ];

    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|r| r.as_str() == text)
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Collector => "collector",
            Self::Agent => "agent",
            Self::Scraper => "scraper",
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Engineer => "engineer",
            Self::Admin => "admin",
        }
    }

    /// Whether this role holds `permission`.
    #[must_use]
    pub fn allows(self, permission: Permission) -> bool {
        match permission {
            // A write key, or anyone who may write customer data.
            Permission::Collect => self == Self::Collector || self >= Self::Engineer,
            // Only an agent's own token, never a person's role: an administrator does not take jobs.
            Permission::AgentWork => self == Self::Agent,
            _ => permission.least_role().is_none_or(|least| self >= least),
        }
    }
}

/// What a route needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permission {
    /// No authentication (health checks).
    Public,
    /// Read metrics.
    Metrics,
    /// Send events: a write key, or a role that writes customer data.
    Collect,
    /// Read, validate and plan.
    Read,
    /// Queue, cancel, pause and resume runs.
    Operate,
    /// Register pipeline versions.
    Register,
    /// Read the audit log.
    Audit,
    /// Create and change customer profiles.
    CustomerWrite,
    /// Register, change, test and read the schema of data sources (they
    /// connect out from the server).
    SourceManage,
    /// See personal data unmasked (`pii.reveal`); every reveal is audited.
    RevealPii,
    /// Publish a segment so audiences and other modules can use it
    /// (`segment.publish`). Used by the segment routes (E25).
    SegmentPublish,
    /// Take customer data out of the platform as a file (`export`), masked
    /// unless the caller also holds `pii.reveal`. Used by exports (E23-5).
    Export,
    /// Approve a backfill before it runs (`backfill.decide`).
    Approve,
    /// Erase a customer from every store (`customer.erase`, E16-9).
    Erase,
    /// Tune the customer store: build indexes (`customer.index`, E23-7).
    Tune,
    /// Create, list, suspend, resume and archive customer accounts (E36-1). Platform level.
    Accounts,
    /// Set, list and delete a customer's secrets in the secret store; a value is never read back.
    Secrets,
    /// Make, list and revoke a customer's client agents (E36-24).
    AgentManage,
    /// What a client agent does with its own token: claim a job, keep its lease, log, report.
    AgentWork,
}

impl Permission {
    /// The least role that holds it; `None` for public routes.
    #[must_use]
    pub fn least_role(self) -> Option<Role> {
        match self {
            Self::Public => None,
            Self::Collect => Some(Role::Collector),
            Self::AgentWork => Some(Role::Agent),
            Self::Metrics => Some(Role::Scraper),
            Self::Read => Some(Role::Viewer),
            Self::Operate => Some(Role::Operator),
            Self::Register
            | Self::CustomerWrite
            | Self::SourceManage
            | Self::SegmentPublish
            | Self::Secrets => Some(Role::Engineer),
            Self::Audit
            | Self::RevealPii
            | Self::Export
            | Self::Approve
            | Self::Erase
            | Self::Tune
            | Self::AgentManage
            | Self::Accounts => Some(Role::Admin),
        }
    }
}

/// An authenticated caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub subject: String,
    pub role: Role,
    /// Set for a write key: the only workspace it may write to.
    pub workspace: Option<String>,
    /// Set for a write key limited to some event types; empty means any.
    pub kinds: Vec<String>,
    /// The customers this caller may work in (E36-5); `None` means every customer (a platform
    /// admin, or a deployment that does not limit users by customer).
    pub customers: Option<Vec<String>>,
}

impl Principal {
    /// Whether the caller may work in this customer's workspace.
    #[must_use]
    pub fn may_use(&self, workspace: &str) -> bool {
        if let Some(own) = &self.workspace
            && own != workspace
        {
            return false;
        }
        self.customers
            .as_ref()
            .is_none_or(|list| list.iter().any(|c| c == workspace))
    }
}

/// The customers a token's claim grants: `*` (or no setting) is every customer.
fn customers_from(claims: &Value, name: Option<&str>) -> Option<Vec<String>> {
    let name = name.filter(|n| !n.is_empty())?;
    let claim = name
        .split('.')
        .try_fold(claims, |value, key| value.get(key));
    let values: Vec<String> = match claim {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        Some(Value::String(text)) => text.split_whitespace().map(str::to_owned).collect(),
        _ => Vec::new(),
    };
    if values.iter().any(|v| v == "*") {
        None
    } else {
        Some(values)
    }
}

/// How OIDC access tokens are checked.
#[derive(Clone, Debug)]
pub struct OidcConfig {
    /// The issuer URL; its discovery document names the signing keys.
    pub issuer: String,
    /// The audience tokens must be issued for.
    pub audience: String,
    /// The claim holding roles or groups; dots descend into objects.
    pub roles_claim: String,
    /// Claim value → role. Empty: claim values are role names.
    pub role_map: Vec<(String, Role)>,
}

/// Parses `admin=cdp-admins,engineer=cdp-engineers`.
///
/// # Errors
/// Returns `PLAT-CONFIG-` diagnostic for an entry that is not `role=value`.
pub fn parse_role_map(text: &str) -> Result<Vec<(String, Role)>, Diagnostic> {
    text.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let (role, value) = entry.split_once('=').unwrap_or((entry, ""));
            match (Role::parse(role.trim()), value.trim()) {
                (Some(role), value) if !value.is_empty() => Ok((value.to_owned(), role)),
                _ => Err(Diagnostic::invalid(
                    "oidc.role_map",
                    format!("'{entry}' is not role=value with a role of viewer, operator, engineer or admin"),
                )
                .with_code("PLAT-CONFIG-030")),
            }
        })
        .collect()
}

/// Signing algorithms accepted: asymmetric only, never `none` or HMAC.
const ALGORITHMS: [Algorithm; 7] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];
/// Keys are refetched at most this often for an unknown key id (rotation).
const REFRESH_AT_MOST_EVERY: Duration = Duration::from_secs(30);
/// Clock skew tolerated on `exp` and `nbf`.
const LEEWAY_SECONDS: u64 = 60;

fn unauthorized(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("authorization", message).with_code("PLAT-API-401")
}

fn unavailable(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("oidc", message).with_code("PLAT-API-503")
}

/// A browser sign-in for the console: the authorization-code flow with PKCE,
/// as a client registered at the identity provider.
#[derive(Clone)]
pub struct LoginClient {
    pub client_id: String,
    /// For a confidential client; the server keeps it and the browser never
    /// sees it. A public client leaves it empty.
    pub client_secret: Option<String>,
    /// Requested scopes, space separated.
    pub scope: String,
}

impl std::fmt::Debug for LoginClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoginClient")
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret.as_ref().map(|_| "***"))
            .field("scope", &self.scope)
            .finish()
    }
}

/// Verifies access tokens against an issuer's published keys.
pub struct Oidc {
    config: OidcConfig,
    login: Option<LoginClient>,
    authorization_endpoint: Option<String>,
    token_endpoint: Option<String>,
    /// For signing in from a terminal (RFC 8628), when the provider offers it (E39-7).
    device_authorization_endpoint: Option<String>,
    jwks_uri: String,
    agent: ureq::Agent,
    keys: RwLock<(Instant, JwkSet)>,
    refresh_every: Duration,
}

fn get_json(agent: &ureq::Agent, url: &str) -> Result<Value, Diagnostic> {
    let response = agent
        .get(url)
        .call()
        .map_err(|e| unavailable(format!("cannot fetch {url}: {e}")))?;
    let text = response
        .into_string()
        .map_err(|e| unavailable(format!("cannot read {url}: {e}")))?;
    serde_json::from_str(&text).map_err(|e| unavailable(format!("{url} is not JSON: {e}")))
}

/// The `iss` a token claims, read without checking it: only to choose which provider checks it
/// (E37-4). Nothing is trusted until that provider has verified the signature.
#[must_use]
pub fn claimed_issuer(token: &str) -> Option<String> {
    use base64::Engine as _;
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    serde_json::from_slice::<Value>(&bytes)
        .ok()?
        .get("iss")?
        .as_str()
        .map(str::to_owned)
}

impl OidcConfig {
    /// The configuration for a client's own provider (E37-4).
    #[must_use]
    pub fn for_client(identity: &control::client_identity::ClientIdentity) -> Self {
        Self {
            issuer: identity.issuer.clone(),
            audience: identity.audience.clone(),
            roles_claim: identity.roles_claim.clone(),
            role_map: identity
                .role_map
                .iter()
                .filter_map(|(from, role)| Some((from.clone(), Role::parse(role)?)))
                .collect(),
        }
    }
}

/// HTTPS, except to this machine (a local identity provider in tests).
fn check_url(url: &str) -> Result<(), Diagnostic> {
    let local = ["http://localhost", "http://127.0.0.1", "http://[::1]"]
        .iter()
        .any(|prefix| {
            url.strip_prefix(prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with([':', '/']))
        });
    if url.starts_with("https://") || local {
        Ok(())
    } else {
        Err(
            Diagnostic::invalid("oidc.issuer", format!("{url} must use https"))
                .with_code("PLAT-TLS-001"),
        )
    }
}

impl Oidc {
    /// Reads the issuer's discovery document and its keys.
    ///
    /// # Errors
    /// Returns a diagnostic when the issuer cannot be reached or does not
    /// describe itself as `config.issuer`.
    pub fn discover(config: OidcConfig) -> Result<Self, Diagnostic> {
        check_url(&config.issuer)?;
        let agent = connectors::cloud_secrets::agent(Duration::from_secs(10));
        let discovery = get_json(
            &agent,
            &format!(
                "{}/.well-known/openid-configuration",
                config.issuer.trim_end_matches('/')
            ),
        )?;
        if discovery["issuer"].as_str() != Some(config.issuer.as_str()) {
            return Err(unavailable(format!(
                "the discovery document names issuer {}, not {}",
                discovery["issuer"], config.issuer
            )));
        }
        let jwks_uri = discovery["jwks_uri"]
            .as_str()
            .ok_or_else(|| unavailable("the discovery document has no jwks_uri"))?
            .to_owned();
        check_url(&jwks_uri)?;
        let endpoint = |name: &str| discovery[name].as_str().map(str::to_owned);
        let (authorization_endpoint, token_endpoint) = (
            endpoint("authorization_endpoint"),
            endpoint("token_endpoint"),
        );
        let device_authorization_endpoint = endpoint("device_authorization_endpoint");
        for url in authorization_endpoint
            .iter()
            .chain(&token_endpoint)
            .chain(&device_authorization_endpoint)
        {
            check_url(url)?;
        }
        let keys = Self::fetch_keys(&agent, &jwks_uri)?;
        Ok(Self {
            config,
            login: None,
            authorization_endpoint,
            token_endpoint,
            device_authorization_endpoint,
            jwks_uri,
            agent,
            keys: RwLock::new((Instant::now(), keys)),
            refresh_every: REFRESH_AT_MOST_EVERY,
        })
    }

    /// Enables the console's browser sign-in.
    ///
    /// # Errors
    /// Returns a diagnostic when the issuer's discovery document has no
    /// authorization or token endpoint.
    pub fn with_login(mut self, login: LoginClient) -> Result<Self, Diagnostic> {
        if self.authorization_endpoint.is_none() || self.token_endpoint.is_none() {
            return Err(Diagnostic::invalid(
                "oidc.issuer",
                "the discovery document has no authorization_endpoint and token_endpoint, so there is no browser sign-in",
            )
            .with_code("PLAT-API-503"));
        }
        self.login = Some(login);
        Ok(self)
    }

    /// What the browser needs to start a sign-in: the authorization endpoint,
    /// the client id and the scope. `None` when sign-in is not configured.
    #[must_use]
    pub fn login_start(&self) -> Option<(String, String, String)> {
        let login = self.login.as_ref()?;
        Some((
            self.authorization_endpoint.clone()?,
            login.client_id.clone(),
            login.scope.clone(),
        ))
    }

    /// What a terminal needs to sign in with the device flow (E39-7): the device authorization
    /// endpoint, the token endpoint and the client id. `None` when sign-in is not configured
    /// or the provider has no device flow.
    #[must_use]
    pub fn device_start(&self) -> Option<(String, String, String)> {
        let login = self.login.as_ref()?;
        Some((
            self.device_authorization_endpoint.clone()?,
            self.token_endpoint.clone()?,
            login.client_id.clone(),
        ))
    }

    /// Trades an authorization code for an access token at the token
    /// endpoint. The browser's PKCE verifier proves it started the sign-in.
    ///
    /// # Errors
    /// Returns `PLAT-API-401` when the provider refuses the code and
    /// `PLAT-API-503` when it cannot be reached or answers without a token.
    pub fn exchange(
        &self,
        code: &str,
        verifier: &str,
        redirect_uri: &str,
    ) -> Result<(String, Option<u64>), Diagnostic> {
        let (Some(login), Some(endpoint)) = (&self.login, &self.token_endpoint) else {
            return Err(unavailable("browser sign-in is not configured"));
        };
        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("code_verifier", verifier),
            ("redirect_uri", redirect_uri),
            ("client_id", login.client_id.as_str()),
        ];
        if let Some(secret) = &login.client_secret {
            form.push(("client_secret", secret.as_str()));
        }
        let response = match self.agent.post(endpoint).send_form(&form) {
            Ok(response) => response,
            Err(ureq::Error::Status(status, _)) if (400..500).contains(&status) => {
                return Err(unauthorized(
                    "the identity provider refused the sign-in; start again",
                ));
            }
            Err(e) => return Err(unavailable(format!("cannot reach the token endpoint: {e}"))),
        };
        let body: Value = serde_json::from_str(
            &response
                .into_string()
                .map_err(|e| unavailable(format!("cannot read the token response: {e}")))?,
        )
        .map_err(|e| unavailable(format!("the token response is not JSON: {e}")))?;
        let token = body["access_token"]
            .as_str()
            .ok_or_else(|| unavailable("the token response has no access_token"))?;
        Ok((token.to_owned(), body["expires_in"].as_u64()))
    }

    /// Sets how often an unknown key id may trigger a refetch (default 30 s).
    #[must_use]
    pub fn with_refresh_interval(mut self, every: Duration) -> Self {
        self.refresh_every = every;
        self
    }

    fn fetch_keys(agent: &ureq::Agent, uri: &str) -> Result<JwkSet, Diagnostic> {
        serde_json::from_value(get_json(agent, uri)?)
            .map_err(|e| unavailable(format!("{uri} is not a key set: {e}")))
    }

    fn key(&self, kid: &str) -> Result<DecodingKey, Diagnostic> {
        let find = |set: &JwkSet| set.find(kid).map(DecodingKey::from_jwk);
        let refresh_due = {
            let keys = self
                .keys
                .read()
                .map_err(|_| unavailable("key cache poisoned"))?;
            if let Some(key) = find(&keys.1) {
                return key.map_err(|e| unauthorized(format!("unusable key {kid}: {e}")));
            }
            keys.0.elapsed() >= self.refresh_every
        };
        if !refresh_due {
            return Err(unauthorized(format!("no signing key {kid}")));
        }
        // The issuer may have rotated its keys.
        let fresh = Self::fetch_keys(&self.agent, &self.jwks_uri)?;
        let key = find(&fresh);
        if let Ok(mut keys) = self.keys.write() {
            *keys = (Instant::now(), fresh);
        }
        key.ok_or_else(|| unauthorized(format!("no signing key {kid}")))?
            .map_err(|e| unauthorized(format!("unusable key {kid}: {e}")))
    }

    /// Checks a token's signature, issuer, audience and lifetime, and maps
    /// its claims to a principal. Blocks when the keys need refetching.
    ///
    /// # Errors
    /// Returns `PLAT-API-401` for a token that does not verify, and
    /// `PLAT-API-403` for one that carries no role.
    pub fn verify(&self, token: &str) -> Result<Principal, Diagnostic> {
        let claims = self.verified_claims(token)?;
        let subject = claims["sub"].as_str().unwrap_or_default().to_owned();
        let role = self.role(&claims).ok_or_else(|| {
            Diagnostic::invalid(
                "authorization",
                format!("{subject} has no role in claim {}", self.config.roles_claim),
            )
            .with_code("PLAT-API-403")
        })?;
        Ok(Principal {
            subject,
            role,
            workspace: None,
            kinds: Vec::new(),
            customers: customers_from(
                &claims,
                std::env::var("CDP_OIDC_CUSTOMERS_CLAIM").ok().as_deref(),
            ),
        })
    }

    /// Checks a token from a client's own provider (E37-4) and maps it to a person of that
    /// client: named by `name_claim` (else `sub`) as `<client>:<name>`, working only in the
    /// client's workspace, with at most the engineer role.
    ///
    /// # Errors
    /// As [`Oidc::verify`].
    pub fn verify_for_client(
        &self,
        token: &str,
        workspace: &str,
        name_claim: &str,
    ) -> Result<Principal, Diagnostic> {
        let (name, role) = self.verify_person(token, name_claim)?;
        client_principal(workspace, &name, role, &self.config.roles_claim)
    }

    /// The person a client's token names, and the role its claim gives (engineer at most), if
    /// any; the caller decides what a token without a role may do (E39-6: the directory).
    ///
    /// # Errors
    /// `PLAT-API-401` for a token that does not verify.
    pub fn verify_person(
        &self,
        token: &str,
        name_claim: &str,
    ) -> Result<(String, Option<Role>), Diagnostic> {
        let claims = self.verified_claims(token)?;
        let name = name_claim
            .split('.')
            .try_fold(&claims, |value, key| value.get(key))
            .and_then(Value::as_str)
            .or_else(|| claims["sub"].as_str())
            .unwrap_or_default()
            .to_owned();
        let role = self
            .role(&claims)
            .map(|role| role.min(Role::Engineer))
            .filter(|role| *role >= Role::Viewer);
        Ok((name, role))
    }

    /// The claim a client's provider puts roles or groups in.
    #[must_use]
    pub fn roles_claim(&self) -> &str {
        &self.config.roles_claim
    }
}

/// A client's person in their workspace with the role given, or 403 naming the claim.
///
/// # Errors
/// `PLAT-API-403` without a role.
pub fn client_principal(
    workspace: &str,
    name: &str,
    role: Option<Role>,
    roles_claim: &str,
) -> Result<Principal, Diagnostic> {
    {
        let role = role.ok_or_else(|| {
            Diagnostic::invalid(
                "authorization",
                format!("{name} has no role for {workspace} in claim {roles_claim}"),
            )
            .with_code("PLAT-API-403")
        })?;
        Ok(Principal {
            subject: format!("{workspace}:{name}"),
            role,
            workspace: Some(workspace.to_owned()),
            kinds: Vec::new(),
            customers: Some(vec![workspace.to_owned()]),
        })
    }
}

impl Oidc {
    /// The issuer this provider checks tokens for.
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.config.issuer
    }

    fn verified_claims(&self, token: &str) -> Result<Value, Diagnostic> {
        let header = jsonwebtoken::decode_header(token)
            .map_err(|e| unauthorized(format!("not a signed token: {e}")))?;
        if !ALGORITHMS.contains(&header.alg) {
            return Err(unauthorized(format!(
                "algorithm {:?} is not accepted",
                header.alg
            )));
        }
        let kid = header
            .kid
            .ok_or_else(|| unauthorized("the token names no signing key (kid)"))?;
        let key = self.key(&kid)?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&self.config.issuer]);
        validation.set_audience(&[&self.config.audience]);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        validation.leeway = LEEWAY_SECONDS;
        validation.validate_nbf = true;
        jsonwebtoken::decode::<Value>(token, &key, &validation)
            .map(|data| data.claims)
            .map_err(|e| unauthorized(format!("the token does not verify: {e}")))
    }

    /// The highest role the token's roles claim grants.
    fn role(&self, claims: &Value) -> Option<Role> {
        let claim = self
            .config
            .roles_claim
            .split('.')
            .try_fold(claims, |value, key| value.get(key))?;
        let values: Vec<&str> = match claim {
            Value::Array(items) => items.iter().filter_map(Value::as_str).collect(),
            Value::String(text) => text.split_whitespace().collect(),
            _ => Vec::new(),
        };
        values
            .into_iter()
            .filter_map(|value| {
                if self.config.role_map.is_empty() {
                    Role::parse(value)
                } else {
                    self.config
                        .role_map
                        .iter()
                        .find(|(from, _)| from == value)
                        .map(|(_, role)| *role)
                }
            })
            .max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roles_are_ordered_and_permissions_follow() {
        // The customer-data matrix (E17-3): who may do what.
        for (permission, least) in [
            (Permission::CustomerWrite, Role::Engineer),
            (Permission::Secrets, Role::Engineer),
            (Permission::SegmentPublish, Role::Engineer),
            (Permission::RevealPii, Role::Admin),
            (Permission::Export, Role::Admin),
            (Permission::Approve, Role::Admin),
            (Permission::Erase, Role::Admin),
            (Permission::Tune, Role::Admin),
            (Permission::Accounts, Role::Admin),
            (Permission::AgentManage, Role::Admin),
        ] {
            for role in Role::ALL {
                assert_eq!(
                    role.allows(permission),
                    role >= least,
                    "{role:?} {permission:?}"
                );
            }
            assert!(
                !Role::Collector.allows(permission),
                "a write key holds none of them"
            );
        }
        // An agent holds its own permission and no other; nobody else holds that one.
        assert!(Role::Agent.allows(Permission::AgentWork));
        for role in Role::ALL {
            assert!(!role.allows(Permission::AgentWork), "{role:?}");
        }
        assert!(!Role::Collector.allows(Permission::AgentWork));
        for permission in [
            Permission::Read,
            Permission::Operate,
            Permission::Collect,
            Permission::Metrics,
        ] {
            assert!(!Role::Agent.allows(permission), "{permission:?}");
        }
        assert!(Role::Admin.allows(Permission::Audit));
        assert!(!Role::Engineer.allows(Permission::Audit));
        assert!(Role::Engineer.allows(Permission::Register));
        assert!(!Role::Operator.allows(Permission::Register));
        assert!(Role::Operator.allows(Permission::Operate));
        assert!(!Role::Viewer.allows(Permission::Operate));
        assert!(Role::Viewer.allows(Permission::Read));
        assert!(Role::Viewer.allows(Permission::Public));
        assert!(Role::Scraper.allows(Permission::Metrics));
        assert!(!Role::Scraper.allows(Permission::Read));
        assert!(Role::Viewer.allows(Permission::Metrics));
    }

    #[test]
    fn role_maps_parse_and_reject_unknown_roles() {
        assert_eq!(
            parse_role_map(" admin=cdp-admins, viewer = everyone ,").unwrap(),
            [
                ("cdp-admins".to_owned(), Role::Admin),
                ("everyone".to_owned(), Role::Viewer)
            ]
        );
        assert_eq!(parse_role_map("").unwrap(), []);
        assert!(parse_role_map("root=x").is_err());
        assert!(parse_role_map("admin").is_err());
    }

    fn oidc(roles_claim: &str, role_map: Vec<(String, Role)>) -> Oidc {
        Oidc {
            login: None,
            authorization_endpoint: None,
            token_endpoint: None,
            device_authorization_endpoint: None,
            config: OidcConfig {
                issuer: "https://idp".into(),
                audience: "cdp".into(),
                roles_claim: roles_claim.into(),
                role_map,
            },
            jwks_uri: String::new(),
            agent: connectors::http::builder().build(),
            keys: RwLock::new((Instant::now(), JwkSet { keys: vec![] })),
            refresh_every: REFRESH_AT_MOST_EVERY,
        }
    }

    #[test]
    fn the_highest_role_in_the_claim_wins() {
        let claims = serde_json::json!({
            "roles": ["viewer", "engineer", "unknown"],
            "scope": "operator viewer",
            "realm_access": { "roles": ["cdp-admins"] },
        });
        assert_eq!(oidc("roles", vec![]).role(&claims), Some(Role::Engineer));
        assert_eq!(oidc("scope", vec![]).role(&claims), Some(Role::Operator));
        let mapped = oidc(
            "realm_access.roles",
            vec![("cdp-admins".into(), Role::Admin)],
        );
        assert_eq!(mapped.role(&claims), Some(Role::Admin));
        assert_eq!(oidc("groups", vec![]).role(&claims), None);
    }

    #[test]
    fn issuers_use_https_except_on_this_machine() {
        assert!(check_url("https://login.example.com/realm").is_ok());
        assert!(check_url("http://127.0.0.1:8080").is_ok());
        assert!(check_url("http://localhost/realms/x").is_ok());
        assert!(check_url("http://localhost.evil.com").is_err());
        assert!(check_url("http://idp.example.com").is_err());
    }
}

#[cfg(test)]
mod customer_tests {
    use super::*;
    use serde_json::json;

    fn caller(workspace: Option<&str>, customers: Option<&[&str]>) -> Principal {
        Principal {
            subject: "u".into(),
            role: Role::Engineer,
            workspace: workspace.map(str::to_owned),
            kinds: Vec::new(),
            customers: customers.map(|c| c.iter().map(|s| (*s).to_owned()).collect()),
        }
    }

    #[test]
    fn a_caller_works_only_in_its_customers() {
        assert!(caller(None, None).may_use("anything"));
        assert!(caller(None, Some(&["acme", "globex"])).may_use("acme"));
        assert!(!caller(None, Some(&["acme"])).may_use("globex"));
        assert!(!caller(None, Some(&[])).may_use("default"));
        // A write key's own workspace is the only one it may name.
        assert!(caller(Some("acme"), None).may_use("acme"));
        assert!(!caller(Some("acme"), None).may_use("globex"));
    }

    #[test]
    fn the_customers_claim_is_read_as_a_list_or_a_string() {
        let claims = json!({"cdp": {"customers": ["acme", "globex"]}, "one": "acme", "all": ["*"]});
        let get = |name| customers_from(&claims, Some(name));
        assert_eq!(
            get("cdp.customers"),
            Some(vec!["acme".into(), "globex".into()])
        );
        assert_eq!(get("one"), Some(vec!["acme".into()]));
        assert_eq!(get("all"), None);
        // A claim that is missing grants nothing; no setting does not limit.
        assert_eq!(get("missing"), Some(Vec::<String>::new()));
        assert_eq!(customers_from(&claims, None), None);
    }
}
