//! The `MongoDB` Atlas writer (E29-15): Atlas Vector Search (and Atlas Local, the same engine in a
//! container).
//!
//! Each customer is one document: `_id` is the customer id, `embedding` the vector, `cdp_hash`
//! the text hash and `metadata` the stored fields. The vector search index is made on first use
//! and waited for. Atlas builds that index in the background, so a search can trail a write by
//! seconds (`search_lag`). The connection string holds the credentials, so it is a `secret://`
//! reference; a remote server must be reached over TLS.
//!
//! The driver is behind the `mongodb` cargo feature, which is off by default: the driver's BSON
//! library switches on `serde_json`'s `preserve_order` for every crate built in the same
//! invocation, which changes the platform's own output (column order). The service's container
//! image is built with the feature; a build without it says so when `kind: mongodb` is used.
use crate::ConfigError;
use crate::target::Distance;
use serde::Deserialize;

fn default_index() -> String {
    "cdp_vector".to_owned()
}

/// The settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MongoConfig {
    /// A `secret://` reference to the connection string (`mongodb+srv://user:pass@host/...`).
    pub uri: String,
    pub database: String,
    pub collection: String,
    /// The name of the vector search index.
    #[serde(default = "default_index")]
    pub index: String,
    #[serde(default)]
    pub distance: Distance,
}

fn name_ok(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

impl MongoConfig {
    /// Checks the settings.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        if !self.uri.starts_with("secret://") {
            return Err(ConfigError(
                "target.uri: must be a secret:// reference, since the connection string holds the password"
                    .to_owned(),
            ));
        }
        for (field, v) in [
            ("database", &self.database),
            ("collection", &self.collection),
            ("index", &self.index),
        ] {
            if !name_ok(v) {
                return Err(ConfigError(format!(
                    "target.{field}: letters, digits, '_' or '-', up to 64"
                )));
            }
        }
        Ok(())
    }

    #[cfg(feature = "mongodb")]
    pub(crate) fn similarity(&self) -> &'static str {
        match self.distance {
            Distance::Cosine => "cosine",
            Distance::L2 => "euclidean",
            Distance::InnerProduct => "dotProduct",
        }
    }
}

/// Whether a connection string is acceptable: `mongodb+srv://` always uses TLS; a plain
/// `mongodb://` must name TLS unless every host is this machine. Says nothing of the string.
#[cfg(any(feature = "mongodb", test))]
pub(crate) fn uri_problem(uri: &str) -> Option<&'static str> {
    let lower = uri.to_ascii_lowercase();
    let (srv, rest) = if let Some(r) = lower.strip_prefix("mongodb+srv://") {
        (true, r)
    } else if let Some(r) = lower.strip_prefix("mongodb://") {
        (false, r)
    } else {
        return Some("the connection string must start with mongodb:// or mongodb+srv://");
    };
    let tls_off = lower.contains("tls=false") || lower.contains("ssl=false");
    let tls_on = lower.contains("tls=true") || lower.contains("ssl=true");
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    let hosts = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let local = hosts.split(',').all(|h| {
        let host = h.rsplit_once(':').map_or(h, |(n, _)| n);
        host == "localhost" || host == "127.0.0.1"
    });
    if local {
        return None;
    }
    if tls_off || (!srv && !tls_on) {
        return Some("a server that is not this machine must be reached over TLS (tls=true)");
    }
    None
}

#[cfg(feature = "mongodb")]
mod driver;
#[cfg(feature = "mongodb")]
pub use driver::Mongo;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_remote_server_must_be_reached_over_tls() {
        assert_eq!(uri_problem("mongodb+srv://u:p@c.mongodb.net/db"), None);
        assert_eq!(
            uri_problem("mongodb://localhost:27017/?directConnection=true"),
            None
        );
        assert_eq!(
            uri_problem("mongodb://u:p@127.0.0.1:27017,127.0.0.1:27018/"),
            None
        );
        assert!(uri_problem("mongodb://u:p@db.internal:27017/").is_some());
        assert_eq!(
            uri_problem("mongodb://u:p@db.internal:27017/?tls=true"),
            None
        );
        assert!(uri_problem("mongodb+srv://u:p@c.mongodb.net/db?tls=false").is_some());
        assert!(uri_problem("http://x").is_some());
    }

    #[test]
    fn the_settings_are_checked_and_the_string_is_only_a_reference() {
        let bad = |y: &str| match serde_yaml_ng::from_str::<MongoConfig>(y) {
            Err(e) => e.to_string(),
            Ok(c) => c.check().err().map(|e| e.0).unwrap_or_default(),
        };
        assert!(bad("uri: 'mongodb://u:p@h/'\ndatabase: d\ncollection: c").contains("secret://"));
        assert!(bad("uri: secret://env/M\ndatabase: 'a b'\ncollection: c").contains("database"));
        assert!(
            bad("uri: secret://env/M\ndatabase: d\ncollection: c\ncolour: red").contains("colour")
        );
        assert_eq!(bad("uri: secret://env/M\ndatabase: d\ncollection: c"), "");
    }
}
