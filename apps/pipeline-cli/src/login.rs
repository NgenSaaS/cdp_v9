//! `pipeline-cli remote login` (E39-7): a person signs in from a terminal through the identity
//! provider (the platform's, or a client's own), with the OAuth device flow (RFC 8628). The
//! terminal shows a code and an address; the person approves in a browser; the terminal gets a
//! token for that person. `remote` commands then act, and are audited, under their name.
//!
//! The token is kept in `CDP_LOGIN_FILE`, or `login.json` in the user's configuration folder
//! (`$XDG_CONFIG_HOME/cdp`, `~/.config/cdp`, or `%APPDATA%\cdp`), readable by its owner only on
//! Unix. With a refresh token it is renewed when it has expired. `remote logout` removes it.
//! A key (`--key-file`, `CDP_API_KEY`) still wins over a saved sign-in.

use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::io::Write as _;
use std::path::PathBuf;
use std::time::{Duration, Instant};

const DEVICE_GRANT: &str = "urn:ietf:params:oauth:grant-type:device_code";

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("login", message.into()).with_code("PLAT-LOGIN-001")
}

/// Where the sign-in is kept.
///
/// # Errors
/// `PLAT-LOGIN-001` when there is no configuration folder to keep it in.
pub fn path() -> Result<PathBuf, Diagnostic> {
    if let Some(file) = std::env::var_os("CDP_LOGIN_FILE").filter(|f| !f.is_empty()) {
        return Ok(PathBuf::from(file));
    }
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("APPDATA")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".config"))
        })
        .ok_or_else(|| bad("no configuration folder: set CDP_LOGIN_FILE"))?;
    Ok(base.join("cdp").join("login.json"))
}

fn agent() -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(30))
        .redirects(0)
        .build()
}

/// An address the token may travel to: https, or http on this machine.
fn check(url: &str) -> Result<(), Diagnostic> {
    crate::agent::check_server(url).map_err(|e| bad(format!("{url}: {}", e.message)))
}

fn form(
    agent: &ureq::Agent,
    url: &str,
    fields: &[(&str, &str)],
) -> Result<(u16, Value), Diagnostic> {
    let response = match agent.post(url).send_form(fields) {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => {
            return Err(bad(format!(
                "cannot reach the identity provider: {}",
                e.kind()
            )));
        }
    };
    let status = response.status();
    let body =
        serde_json::from_str(&response.into_string().unwrap_or_default()).unwrap_or(Value::Null);
    Ok((status, body))
}

/// The saved sign-in.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct Saved {
    pub server: String,
    pub client: Option<String>,
    pub access_token: String,
    pub refresh_token: Option<String>,
    /// Seconds since 1970; `None` when the provider gave no lifetime.
    pub expires_at: Option<u64>,
    pub token_endpoint: String,
    pub client_id: String,
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn save(saved: &Saved) -> Result<PathBuf, Diagnostic> {
    let file = path()?;
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir)
            .map_err(|e| bad(format!("cannot create {}: {e}", dir.display())))?;
    }
    let text = serde_json::to_string_pretty(saved).unwrap_or_default();
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(&file)
        .and_then(|mut f| f.write_all(text.as_bytes()))
        .map_err(|e| bad(format!("cannot write {}: {e}", file.display())))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // An existing file keeps its mode on open: make it the owner's only.
        let _ = std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600));
    }
    Ok(file)
}

fn expiry(body: &Value) -> Option<u64> {
    body["expires_in"].as_u64().map(|s| now() + s)
}

/// Signs in with the device flow: asks the platform which provider and client to use, shows
/// the person a code, and waits (up to the provider's limit) for them to approve.
///
/// # Errors
/// `PLAT-LOGIN-001` when the platform has no terminal sign-in, the person refused, or the code
/// expired.
pub fn login(
    server: &str,
    client: Option<&str>,
    tell: &mut dyn FnMut(&str),
) -> Result<(Saved, PathBuf), Diagnostic> {
    check(server)?;
    let server = server.trim_end_matches('/');
    let agent = agent();
    let mut url = format!("{server}/console/oidc");
    if let Some(client) = client {
        url.push_str("?client=");
        url.push_str(client);
    }
    let config: Value = agent
        .get(&url)
        .call()
        .map_err(|e| bad(format!("cannot ask {server} how to sign in: {}", e.kind())))?
        .into_string()
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .ok_or_else(|| bad("the platform's sign-in settings are not readable"))?;
    let (Some(device), Some(token), Some(client_id)) = (
        config["device_authorization_endpoint"].as_str(),
        config["token_endpoint"].as_str(),
        config["client_id"].as_str(),
    ) else {
        return Err(bad(if config["enabled"] == true {
            "the identity provider has no device flow (device_authorization_endpoint), so a terminal cannot sign in; use a key"
        } else {
            "sign-in through a provider is not set up for this platform or client; use a key"
        }));
    };
    check(device)?;
    check(token)?;
    let scope = config["scope"].as_str().unwrap_or("openid profile email");
    let scope = if scope.split_whitespace().any(|s| s == "offline_access") {
        scope.to_owned()
    } else {
        format!("{scope} offline_access")
    };
    let (status, started) = form(
        &agent,
        device,
        &[("client_id", client_id), ("scope", &scope)],
    )?;
    if status != 200 {
        return Err(bad(format!(
            "the identity provider would not start a sign-in ({status}){}",
            started["error"]
                .as_str()
                .map(|e| format!(": {e}"))
                .unwrap_or_default()
        )));
    }
    let (Some(code), Some(user_code)) = (
        started["device_code"].as_str(),
        started["user_code"].as_str(),
    ) else {
        return Err(bad("the identity provider sent no device code"));
    };
    let address = started["verification_uri_complete"]
        .as_str()
        .or_else(|| started["verification_uri"].as_str())
        .unwrap_or_default();
    tell(&format!(
        "To sign in, open {address}\nand check that it shows the code {user_code}"
    ));
    let found = poll(&agent, token, client_id, code, &started)?;
    let saved = Saved {
        server: server.to_owned(),
        client: client.map(str::to_owned),
        access_token: found.0,
        refresh_token: found.1,
        expires_at: found.2,
        token_endpoint: token.to_owned(),
        client_id: client_id.to_owned(),
    };
    let file = save(&saved)?;
    Ok((saved, file))
}

/// Polls the token endpoint until the person approves: the access token, the refresh token
/// and when the access token expires.
fn poll(
    agent: &ureq::Agent,
    token: &str,
    client_id: &str,
    code: &str,
    started: &Value,
) -> Result<(String, Option<String>, Option<u64>), Diagnostic> {
    let mut interval = started["interval"].as_u64().unwrap_or(5).max(1);
    let deadline = Instant::now()
        + Duration::from_secs(started["expires_in"].as_u64().unwrap_or(600).min(1800));
    loop {
        std::thread::sleep(Duration::from_secs(interval));
        if Instant::now() > deadline {
            return Err(bad(
                "the code expired before it was approved; run login again",
            ));
        }
        let (status, body) = form(
            agent,
            token,
            &[
                ("grant_type", DEVICE_GRANT),
                ("device_code", code),
                ("client_id", client_id),
            ],
        )?;
        if status == 200 {
            let access = body["access_token"]
                .as_str()
                .ok_or_else(|| bad("the identity provider sent no access token"))?;
            return Ok((
                access.to_owned(),
                body["refresh_token"].as_str().map(str::to_owned),
                expiry(&body),
            ));
        }
        match body["error"].as_str() {
            Some("authorization_pending") => {}
            Some("slow_down") => interval += 5,
            Some("access_denied") => {
                return Err(bad("the sign-in was refused at the identity provider"));
            }
            Some("expired_token") => {
                return Err(bad(
                    "the code expired before it was approved; run login again",
                ));
            }
            other => {
                return Err(bad(format!(
                    "the identity provider answered {status}{}",
                    other.map(|e| format!(": {e}")).unwrap_or_default()
                )));
            }
        }
    }
}

/// The saved sign-in's token for `server`, renewed first when it has expired and can be.
/// `Ok(None)` when there is no sign-in for this server.
///
/// # Errors
/// `PLAT-LOGIN-001` when the sign-in has expired and cannot be renewed.
pub fn token_for(server: &str) -> Result<Option<String>, Diagnostic> {
    let file = path()?;
    let Ok(text) = std::fs::read_to_string(&file) else {
        return Ok(None);
    };
    let mut saved: Saved = serde_json::from_str(&text).map_err(|_| {
        bad(format!(
            "{} is not a sign-in; run login again",
            file.display()
        ))
    })?;
    if saved.server.trim_end_matches('/') != server.trim_end_matches('/') {
        return Ok(None);
    }
    // A minute's margin, so the token does not expire on the way.
    if saved.expires_at.is_none_or(|at| at > now() + 60) {
        return Ok(Some(saved.access_token));
    }
    let Some(refresh) = saved.refresh_token.clone() else {
        return Err(bad(
            "the sign-in has expired; run pipeline-cli remote login again",
        ));
    };
    check(&saved.token_endpoint)?;
    let (status, body) = form(
        &agent(),
        &saved.token_endpoint,
        &[
            ("grant_type", "refresh_token"),
            ("refresh_token", &refresh),
            ("client_id", &saved.client_id),
        ],
    )?;
    let Some(access) = body["access_token"].as_str().filter(|_| status == 200) else {
        return Err(bad(
            "the sign-in has expired and could not be renewed; run pipeline-cli remote login again",
        ));
    };
    access.clone_into(&mut saved.access_token);
    if let Some(next) = body["refresh_token"].as_str() {
        saved.refresh_token = Some(next.to_owned());
    }
    saved.expires_at = expiry(&body);
    save(&saved)?;
    Ok(Some(saved.access_token))
}

/// Forgets the saved sign-in; `false` when there was none.
///
/// # Errors
/// `PLAT-LOGIN-001` when the file cannot be removed.
pub fn logout() -> Result<bool, Diagnostic> {
    let file = path()?;
    match std::fs::remove_file(&file) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(bad(format!("cannot remove {}: {e}", file.display()))),
    }
}

/// What `login` reports, without the token.
#[must_use]
pub fn summary(saved: &Saved, file: &std::path::Path) -> Value {
    json!({
        "status": "signed_in",
        "server": saved.server,
        "client": saved.client,
        "expires_at": saved.expires_at,
        "renewable": saved.refresh_token.is_some(),
        "file": file.display().to_string(),
    })
}
