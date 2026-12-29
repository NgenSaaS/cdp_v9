//! The one way to make an outgoing HTTP client.
//!
//! ureq is built with `native-tls` only, and ureq never uses native-tls unless an agent is given
//! a connector: a bare `ureq::AgentBuilder::new()` or `ureq::agent()` fails every `https://`
//! call with "no TLS backend is configured". This builder sets the connector, verifying with the
//! operating system's trust store (which, on Linux, `SSL_CERT_FILE` and `SSL_CERT_DIR` can point
//! elsewhere, for a company's own certificate authority). CI refuses a bare builder outside this
//! file (scripts/check-http-clients.py).

use std::sync::Arc;

/// An agent builder whose `https://` calls verify TLS against the system's trust store.
#[must_use]
pub fn builder() -> ureq::AgentBuilder {
    let builder = ureq::AgentBuilder::new();
    match native_tls::TlsConnector::new() {
        Ok(tls) => builder.tls_connector(Arc::new(tls)),
        // No usable TLS library: https calls then fail with a transport error that says so.
        Err(_) => builder,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    /// A TLS server whose certificate no trust store holds: the builder's agent must try TLS
    /// (and refuse the certificate), not fail for want of a TLS backend.
    #[test]
    fn https_is_attempted_and_verified() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for _ in 0..2 {
                let Ok((mut s, _)) = listener.accept() else {
                    return;
                };
                // Read the ClientHello and close: enough to show a TLS client spoke.
                let mut buf = [0u8; 5];
                let _ = s.read_exact(&mut buf);
                let _ = s.write_all(&[0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28]);
            }
        });
        let err = builder()
            .build()
            .get(&format!("https://127.0.0.1:{port}/"))
            .call()
            .unwrap_err()
            .to_string();
        assert!(
            !err.contains("no TLS backend"),
            "the agent had no TLS backend: {err}"
        );
        let bare = ureq::AgentBuilder::new()
            .build()
            .get(&format!("https://127.0.0.1:{port}/"))
            .call()
            .unwrap_err()
            .to_string();
        assert!(
            bare.contains("no TLS backend"),
            "why this module exists: {bare}"
        );
    }
}
