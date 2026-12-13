//! Optional notice to an approver channel (decision 9). The console always lists what is
//! waiting (`GET /v1/approvals`); this adds a push when `CDP_APPROVAL_WEBHOOK` names a URL,
//! either plain or a `secret://` reference. The message names the kind, workspace, id and
//! requester only: no filter, reason, column or customer value leaves the platform. A
//! failed delivery is logged without the URL and never fails the request.
use connectors::secrets::PlatformSecrets;
use platform_core::{SecretReference, SecretValue};
use serde_json::{Value, json};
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

fn target() -> Option<String> {
    let raw = std::env::var(WEBHOOK_ENV).ok()?;
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let value: SecretValue = match SecretReference::parse_uri(raw) {
        Some(Ok(reference)) => {
            use platform_core::SecretProvider;
            let Ok(v) = PlatformSecrets::from_env().resolve(&reference) else {
                eprintln!("approval webhook: the secret reference could not be resolved");
                return None;
            };
            v
        }
        Some(Err(_)) => {
            eprintln!("approval webhook: malformed secret reference");
            return None;
        }
        None => SecretValue::from_config(raw),
    };
    let url = value.expose_for_connector().to_owned();
    if url.starts_with("https://") || url.starts_with("http://") {
        Some(url)
    } else {
        eprintln!("approval webhook: the address must start with https:// or http://");
        None
    }
}

/// Sends the notice in the background when a webhook is configured.
pub fn approval_requested(kind: &str, workspace: &str, id: i64, requested_by: &str) {
    let Some(url) = target() else { return };
    let body = message(kind, workspace, id, requested_by);
    std::thread::spawn(move || {
        let agent = ureq::AgentBuilder::new()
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

#[cfg(test)]
mod tests {
    use super::*;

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
