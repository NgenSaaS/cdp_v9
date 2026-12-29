//! Optional notice to an approver channel (decision 9). The console always lists what is
//! waiting (`GET /v1/approvals`); this adds a push when `CDP_APPROVAL_WEBHOOK` names a URL,
//! either plain or a `secret://` reference. The message names the kind, workspace, id and
//! requester only: no filter, reason, column or customer value leaves the platform. A
//! failed delivery is logged without the URL and never fails the request.
use connectors::secrets::PlatformSecrets;
use platform_core::{SecretReference, SecretValue};
use serde_json::{Value, json};
use std::fmt::Write as _;
use std::time::Duration;

/// The environment variable that turns the webhook on.
pub const WEBHOOK_ENV: &str = "CDP_APPROVAL_WEBHOOK";

/// What goes in the message. Pure, so a test can check it holds nothing sensitive.
#[must_use]
pub fn message(kind: &str, workspace: &str, id: i64, requested_by: &str) -> Value {
    json!({
        "event": "approval_requested",
        "kind": kind,
        "workspace": workspace,
        "id": id,
        "requested_by": requested_by,
        "where": "Open the console and choose Approvals.",
    })
}

/// The value of an environment variable, resolved when it is a `secret://` reference.
fn resolved(name: &str) -> Option<String> {
    let raw = std::env::var(name).ok()?;
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let value: SecretValue = match SecretReference::parse_uri(raw) {
        Some(Ok(reference)) => {
            use platform_core::SecretProvider;
            let Ok(v) = PlatformSecrets::from_env().resolve(&reference) else {
                eprintln!("{name}: the secret reference could not be resolved");
                return None;
            };
            v
        }
        Some(Err(_)) => {
            eprintln!("{name}: malformed secret reference");
            return None;
        }
        None => SecretValue::from_config(raw),
    };
    Some(value.expose_for_connector().to_owned())
}

fn target() -> Option<String> {
    web_address(WEBHOOK_ENV)
}

fn web_address(name: &str) -> Option<String> {
    let url = resolved(name)?;
    if url.starts_with("https://") || url.starts_with("http://") {
        Some(url)
    } else {
        eprintln!("{name}: the address must start with https:// or http://");
        None
    }
}

/// Sends the notice in the background when a webhook is configured.
pub fn approval_requested(kind: &str, workspace: &str, id: i64, requested_by: &str) {
    let Some(url) = target() else { return };
    let body = message(kind, workspace, id, requested_by);
    std::thread::spawn(move || {
        let agent = connectors::http::builder()
            .timeout(Duration::from_secs(5))
            .build();
        if let Err(e) = agent
            .post(&url)
            .set("Content-Type", "application/json")
            .send_string(&body.to_string())
        {
            let why = match e {
                ureq::Error::Status(code, _) => format!("answered {code}"),
                ureq::Error::Transport(t) => format!("could not be reached ({:?})", t.kind()),
            };
            eprintln!("approval webhook: the channel {why}");
        }
    });
}

// ---- The activity feed (E17-7) -------------------------------------------------------------

/// Where digests go. Webhook: `CDP_ACTIVITY_WEBHOOK` (a URL or `secret://`). Email:
/// `CDP_SMTP_URL` (`smtps://user:pass@host`, or `smtp://` with STARTTLS; plain `smtp://` only
/// to a loopback relay; a URL or `secret://`), `CDP_ACTIVITY_EMAIL_FROM` and
/// `CDP_ACTIVITY_EMAIL_TO` (comma-separated). `CDP_ACTIVITY_NOTIFY_MINUTES` (default 5) is the
/// shortest time between digests for a workspace; `CDP_ACTIVITY_NOTIFY_LEVEL` is `error`, or
/// `warning` (default) to include warnings too.
pub const ACTIVITY_WEBHOOK_ENV: &str = "CDP_ACTIVITY_WEBHOOK";
const SMTP_ENV: &str = "CDP_SMTP_URL";
const EMAIL_FROM_ENV: &str = "CDP_ACTIVITY_EMAIL_FROM";
const EMAIL_TO_ENV: &str = "CDP_ACTIVITY_EMAIL_TO";

/// The channel names kept in the delivery table.
pub const CHANNEL_WEBHOOK: &str = "webhook";
pub const CHANNEL_EMAIL: &str = "email";

fn set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| !v.trim().is_empty())
}

/// The channels the environment turns on (by presence only: nothing is resolved or contacted).
#[must_use]
pub fn activity_channels() -> Vec<&'static str> {
    let mut on = Vec::new();
    if set(ACTIVITY_WEBHOOK_ENV) {
        on.push(CHANNEL_WEBHOOK);
    }
    if set(SMTP_ENV) && set(EMAIL_FROM_ENV) && set(EMAIL_TO_ENV) {
        on.push(CHANNEL_EMAIL);
    }
    on
}

/// Minutes between digests.
#[must_use]
pub fn activity_every_minutes() -> i64 {
    std::env::var("CDP_ACTIVITY_NOTIFY_MINUTES")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|m| *m >= 1)
        .unwrap_or(5)
}

/// The lowest level that is sent.
#[must_use]
pub fn activity_level() -> &'static str {
    match std::env::var("CDP_ACTIVITY_NOTIFY_LEVEL").as_deref() {
        Ok("error") => "error",
        _ => "warning",
    }
}

/// The webhook body for one digest. Pure, so a test can check what leaves.
#[must_use]
pub fn activity_message(workspace: &str, items: &[Value]) -> Value {
    json!({
        "event": "activity_digest",
        "workspace": workspace,
        "count": items.len(),
        "items": items,
        "where": "Open the console and choose Overview.",
    })
}

/// The subject and plain-text body of the email for one digest.
#[must_use]
pub fn activity_email(workspace: &str, items: &[Value]) -> (String, String) {
    let worst = if items.iter().any(|i| i["level"] == "error") {
        "error"
    } else {
        "warning"
    };
    let subject = format!(
        "[{workspace}] {} new platform alert{} ({worst})",
        items.len(),
        if items.len() == 1 { "" } else { "s" }
    );
    let mut body = format!("New activity in workspace {workspace}:\r\n\r\n");
    for i in items {
        let _ = write!(
            body,
            "- {} {}: {}\r\n",
            i["at"].as_str().unwrap_or(""),
            i["level"].as_str().unwrap_or(""),
            i["text"].as_str().unwrap_or("")
        );
    }
    body.push_str("\r\nOpen the console and choose Overview for the details.\r\n");
    (subject, body)
}

fn why(e: ureq::Error) -> String {
    match e {
        ureq::Error::Status(code, _) => format!("the channel answered {code}"),
        ureq::Error::Transport(t) => format!("the channel could not be reached ({:?})", t.kind()),
    }
}

/// Posts a digest to the activity webhook. The error never names the URL.
///
/// # Errors
/// Why it was not delivered.
pub fn send_activity_webhook(workspace: &str, items: &[Value]) -> Result<(), String> {
    let url = web_address(ACTIVITY_WEBHOOK_ENV).ok_or("the webhook address is not usable")?;
    connectors::http::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .post(&url)
        .set("Content-Type", "application/json")
        .send_string(&activity_message(workspace, items).to_string())
        .map(|_| ())
        .map_err(why)
}

fn loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .trim_matches(|c| c == '[' || c == ']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// The mail transport for a relay address. TLS is required unless the relay is on this machine.
///
/// # Errors
/// A reason, never including the credentials.
pub fn smtp_transport(raw: &str) -> Result<lettre::SmtpTransport, String> {
    use lettre::SmtpTransport;
    use lettre::transport::smtp::authentication::Credentials;
    let url = url::Url::parse(raw).map_err(|_| "the SMTP address is not a URL".to_owned())?;
    let host = url
        .host_str()
        .ok_or("the SMTP address has no host")?
        .to_owned();
    let builder = match url.scheme() {
        "smtps" => SmtpTransport::relay(&host)
            .map_err(|_| "could not set up TLS to the relay".to_owned())?
            .port(url.port().unwrap_or(465)),
        "smtp" if loopback(&host) => {
            SmtpTransport::builder_dangerous(&host).port(url.port().unwrap_or(25))
        }
        "smtp" => SmtpTransport::starttls_relay(&host)
            .map_err(|_| "could not set up STARTTLS to the relay".to_owned())?
            .port(url.port().unwrap_or(587)),
        _ => return Err("the SMTP address must start with smtps:// or smtp://".to_owned()),
    };
    let builder = if url.username().is_empty() {
        builder
    } else {
        let decode = |v: &str| percent_decode(v);
        builder.credentials(Credentials::new(
            decode(url.username()),
            decode(url.password().unwrap_or("")),
        ))
    };
    Ok(builder.timeout(Some(Duration::from_secs(15))).build())
}

fn percent_decode(v: &str) -> String {
    url::form_urlencoded::parse(format!("k={}", v.replace('+', "%2B")).as_bytes())
        .next()
        .map(|(_, value)| value.into_owned())
        .unwrap_or_default()
}

/// Emails a digest to every recipient in one message.
///
/// # Errors
/// Why it was not delivered; never the credentials or the addresses.
pub fn send_activity_email(workspace: &str, items: &[Value]) -> Result<(), String> {
    use lettre::message::Mailbox;
    use lettre::{Message, Transport};
    let relay = resolved(SMTP_ENV).ok_or("the SMTP address is not usable")?;
    let transport = smtp_transport(&relay)?;
    let from: Mailbox = std::env::var(EMAIL_FROM_ENV)
        .unwrap_or_default()
        .trim()
        .parse()
        .map_err(|_| format!("{EMAIL_FROM_ENV} is not an address"))?;
    let (subject, body) = activity_email(workspace, items);
    let mut message = Message::builder().from(from).subject(subject);
    let mut any = false;
    for to in std::env::var(EMAIL_TO_ENV).unwrap_or_default().split(',') {
        if to.trim().is_empty() {
            continue;
        }
        message = message.to(to
            .trim()
            .parse::<Mailbox>()
            .map_err(|_| format!("{EMAIL_TO_ENV} holds an address that is not valid"))?);
        any = true;
    }
    if !any {
        return Err(format!("{EMAIL_TO_ENV} names no one"));
    }
    let message = message
        .body(body)
        .map_err(|_| "the message could not be built".to_owned())?;
    transport
        .send(&message)
        .map(|_| ())
        .map_err(|_| "the relay refused or could not be reached".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_digest_holds_the_feed_text_and_nothing_else() {
        let items = vec![
            json!({"kind": "sync_failed", "level": "error", "at": "2026-12-14T08:00:00Z", "text": "Sync of crm failed"}),
        ];
        let m = activity_message("acme", &items);
        let keys: Vec<&str> = m.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys, vec!["count", "event", "items", "where", "workspace"]);
        let (subject, body) = activity_email("acme", &items);
        assert_eq!(subject, "[acme] 1 new platform alert (error)");
        assert!(body.contains("Sync of crm failed"));
    }

    #[test]
    fn a_relay_address_must_be_smtp_and_its_errors_never_hold_the_password() {
        for bad in ["ftp://u:hunter2@relay.example", "not a url", "smtp:///"] {
            let e = smtp_transport(bad).err().unwrap();
            assert!(!e.contains("hunter2"), "{e}");
        }
        assert!(smtp_transport("smtp://u:p%40ss@127.0.0.1:2525").is_ok());
        assert!(smtp_transport("smtps://u:p@relay.example").is_ok());
        assert!(
            smtp_transport("smtp://relay.example").is_ok(),
            "STARTTLS is required, not refused"
        );
        assert_eq!(percent_decode("p%40ss+x"), "p@ss+x");
    }

    #[test]
    fn the_message_names_the_request_and_nothing_else() {
        let m = message("export", "acme", 7, "ana");
        let keys: Vec<&str> = m.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(
            keys,
            vec!["event", "id", "kind", "requested_by", "where", "workspace"]
        );
        assert_eq!(m["id"], 7);
    }
}
