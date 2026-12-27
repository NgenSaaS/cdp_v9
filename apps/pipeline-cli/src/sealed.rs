//! Sealed downloads (E36-31): a pipeline or a job, with its secret values, that only one of the
//! client's registered machines can open, until it expires.
//!
//! A machine makes a key pair with `pipeline-cli machine init`; the private key stays in a file on
//! that machine and the public key is added to the platform by an admin of the client. To seal, a
//! separate seal service (which alone can read the client's secrets) resolves the document's
//! `secret://` references and encrypts the document and the values to the machine's public key:
//! an ephemeral X25519 key agreement, HKDF-SHA256 for the key, AES-256-GCM for the payload. The
//! header (format, machine, key fingerprint, what it holds, expiry) is bound to the ciphertext as
//! associated data, so changing it makes the file fail to open. `pipeline-cli run <file>.sealed`
//! opens it in memory, refuses it after it expires, and resolves each reference from the values
//! inside before any other provider. Nothing decrypted is written to disk.
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use zeroize::Zeroizing;

/// The file format's name, in every sealed file and in the key derivation.
pub const FORMAT: &str = "zorvek-sealed-1";
/// How a public key is written: this prefix and the key in unpadded URL-safe base64.
pub const PUBLIC_PREFIX: &str = "zvk1:";
/// The first line of a machine's private key file.
const KEY_FILE_HEADER: &str = "zorvek-machine-key-1";
/// Days a sealed download lasts unless the request says otherwise.
pub const DEFAULT_DAYS: i64 = 7;
/// The longest a sealed download may last.
pub const MAX_DAYS: i64 = 90;

fn err(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("sealed", message).with_code(code)
}

fn random(bytes: &mut [u8]) -> Result<(), Diagnostic> {
    SystemRandom::new()
        .fill(bytes)
        .map_err(|_| err("PLAT-SEAL-010", "the system's random source failed"))
}

/// A machine's private key. It is only ever in memory or in the machine's own key file.
pub struct MachineKey {
    secret: x25519_dalek::StaticSecret,
}

impl MachineKey {
    /// A new random key.
    ///
    /// # Errors
    /// `PLAT-SEAL-010` when the system's random source fails.
    pub fn generate() -> Result<Self, Diagnostic> {
        let mut bytes = Zeroizing::new([0u8; 32]);
        random(bytes.as_mut())?;
        Ok(Self {
            secret: x25519_dalek::StaticSecret::from(*bytes),
        })
    }

    /// The public half, as it is added to the platform.
    #[must_use]
    pub fn public_text(&self) -> String {
        public_text(&x25519_dalek::PublicKey::from(&self.secret).to_bytes())
    }

    /// The key file's text.
    #[must_use]
    pub fn file_text(&self) -> Zeroizing<String> {
        Zeroizing::new(format!(
            "{KEY_FILE_HEADER}\n{}\n",
            B64.encode(self.secret.to_bytes())
        ))
    }

    /// Reads a key file.
    ///
    /// # Errors
    /// `PLAT-SEAL-001` when the text is not a machine key file.
    pub fn parse(text: &str) -> Result<Self, Diagnostic> {
        let bad = || {
            err(
                "PLAT-SEAL-001",
                "this is not a machine key file: make one with `pipeline-cli machine init`",
            )
        };
        let mut lines = text.lines().map(str::trim).filter(|l| !l.is_empty());
        if lines.next() != Some(KEY_FILE_HEADER) {
            return Err(bad());
        }
        let decoded = Zeroizing::new(
            B64.decode(lines.next().ok_or_else(bad)?)
                .map_err(|_| bad())?,
        );
        let bytes: [u8; 32] = decoded.as_slice().try_into().map_err(|_| bad())?;
        let bytes = Zeroizing::new(bytes);
        Ok(Self {
            secret: x25519_dalek::StaticSecret::from(*bytes),
        })
    }
}

/// A public key as text.
#[must_use]
pub fn public_text(public: &[u8; 32]) -> String {
    format!("{PUBLIC_PREFIX}{}", B64.encode(public))
}

/// Reads a public key written by `pipeline-cli machine init`.
///
/// # Errors
/// `PLAT-SEAL-002` when the text is not such a key.
pub fn parse_public(text: &str) -> Result<[u8; 32], Diagnostic> {
    let bad = || {
        err(
            "PLAT-SEAL-002",
            "a machine's public key looks like zvk1:... (print it with `pipeline-cli machine init` or `pipeline-cli machine public-key`)",
        )
    };
    let rest = text.trim().strip_prefix(PUBLIC_PREFIX).ok_or_else(bad)?;
    let bytes = B64.decode(rest).map_err(|_| bad())?;
    let key: [u8; 32] = bytes.as_slice().try_into().map_err(|_| bad())?;
    // The all-zero point and other small-order keys would make every shared secret the same.
    if key == [0u8; 32] {
        return Err(bad());
    }
    Ok(key)
}

/// A short fingerprint of a public key: the first 16 hex digits of its SHA-256.
#[must_use]
pub fn fingerprint(public: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut text = String::with_capacity(16);
    for b in ring::digest::digest(&ring::digest::SHA256, public)
        .as_ref()
        .iter()
        .take(8)
    {
        let _ = write!(text, "{b:02x}");
    }
    text
}

/// What a sealed file holds.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Payload {
    /// `pipeline` or `job`.
    pub kind: String,
    pub name: String,
    pub workspace: String,
    /// The pipeline's version, for a pipeline.
    #[serde(default)]
    pub version: Option<i64>,
    /// The pipeline's content hash, for a pipeline.
    #[serde(default)]
    pub hash: Option<String>,
    pub sealed_by: String,
    pub sealed_at: String,
    pub expires_at: String,
    /// The portable document: a pipeline, or a job file.
    pub document: String,
    /// Each reference (`provider/key`, as [`platform_core::SecretReference`] reads it) and its value.
    pub secrets: BTreeMap<String, String>,
}

impl std::fmt::Debug for Payload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Payload")
            .field("kind", &self.kind)
            .field("name", &self.name)
            .field("workspace", &self.workspace)
            .field("version", &self.version)
            .field("expires_at", &self.expires_at)
            .field("secrets", &self.secrets.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// The file as written: a readable header and the ciphertext.
#[derive(Serialize, Deserialize)]
struct Envelope {
    format: String,
    machine: String,
    fingerprint: String,
    kind: String,
    name: String,
    expires_at: String,
    ephemeral: String,
    nonce: String,
    ciphertext: String,
}

impl Envelope {
    fn aad(&self) -> Vec<u8> {
        serde_json::to_vec(&[
            &self.format,
            &self.machine,
            &self.fingerprint,
            &self.kind,
            &self.name,
            &self.expires_at,
            &self.ephemeral,
        ])
        .unwrap_or_default()
    }
}

fn key_for(
    shared: &[u8; 32],
    ephemeral: &[u8; 32],
    machine: &[u8; 32],
) -> Result<LessSafeKey, Diagnostic> {
    let mut salt = Vec::with_capacity(64);
    salt.extend_from_slice(ephemeral);
    salt.extend_from_slice(machine);
    let prk = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, &salt).extract(shared);
    let info = [FORMAT.as_bytes()];
    let okm = prk
        .expand(&info, &AES_256_GCM)
        .map_err(|_| err("PLAT-SEAL-010", "key derivation failed"))?;
    Ok(LessSafeKey::new(UnboundKey::from(okm)))
}

/// Encrypts a payload to one machine's public key; the text of a `.sealed` file.
///
/// # Errors
/// `PLAT-SEAL-010` when the random source or the cipher fails.
pub fn seal(payload: &Payload, machine: &str, public: &[u8; 32]) -> Result<String, Diagnostic> {
    let mut seed = Zeroizing::new([0u8; 32]);
    random(seed.as_mut())?;
    let ephemeral = x25519_dalek::StaticSecret::from(*seed);
    let ephemeral_public = x25519_dalek::PublicKey::from(&ephemeral).to_bytes();
    let shared = ephemeral.diffie_hellman(&x25519_dalek::PublicKey::from(*public));
    if !shared.was_contributory() {
        return Err(err(
            "PLAT-SEAL-002",
            "that machine's public key cannot be used",
        ));
    }
    let key = key_for(shared.as_bytes(), &ephemeral_public, public)?;
    let mut nonce = [0u8; NONCE_LEN];
    random(&mut nonce)?;
    let mut envelope = Envelope {
        format: FORMAT.to_owned(),
        machine: machine.to_owned(),
        fingerprint: fingerprint(public),
        kind: payload.kind.clone(),
        name: payload.name.clone(),
        expires_at: payload.expires_at.clone(),
        ephemeral: B64.encode(ephemeral_public),
        nonce: B64.encode(nonce),
        ciphertext: String::new(),
    };
    let mut data = Zeroizing::new(
        serde_json::to_vec(payload).map_err(|e| err("PLAT-SEAL-010", e.to_string()))?,
    );
    key.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(nonce),
        Aad::from(envelope.aad()),
        &mut *data,
    )
    .map_err(|_| err("PLAT-SEAL-010", "encryption failed"))?;
    envelope.ciphertext = B64.encode(&*data);
    let body =
        serde_json::to_string_pretty(&envelope).map_err(|e| err("PLAT-SEAL-010", e.to_string()))?;
    Ok(format!(
        "# A sealed Zorvek {kind} ({name}) with its secrets, for machine {machine} only, until {until}.\n# Run it there with `pipeline-cli run <this file> --machine-key <its key file>`. Do not edit it.\n{body}\n",
        kind = payload.kind,
        name = payload.name,
        until = payload.expires_at,
    ))
}

/// Whether a file's text is a sealed file.
#[must_use]
pub fn is_sealed(text: &str) -> bool {
    json_part(text).is_some_and(|j| j.contains(&format!("\"format\": \"{FORMAT}\"")))
}

fn json_part(text: &str) -> Option<&str> {
    let start = text.find('{')?;
    Some(&text[start..])
}

/// Opens a sealed file with this machine's key, in memory, refusing it after it expires.
///
/// # Errors
/// `PLAT-SEAL-001` for a file that is not sealed, `PLAT-SEAL-003` for another machine's file or
/// one that was changed, `PLAT-SEAL-004` once it has expired.
pub fn open(text: &str, key: &MachineKey, now: DateTime<Utc>) -> Result<Payload, Diagnostic> {
    let bad = || err("PLAT-SEAL-001", "this is not a sealed Zorvek file");
    let envelope: Envelope =
        serde_json::from_str(json_part(text).ok_or_else(bad)?).map_err(|_| bad())?;
    if envelope.format != FORMAT {
        return Err(bad());
    }
    let mine = x25519_dalek::PublicKey::from(&key.secret).to_bytes();
    if envelope.fingerprint != fingerprint(&mine) {
        return Err(err(
            "PLAT-SEAL-003",
            format!(
                "this file was sealed for machine {} (key {}), and this machine's key is {}",
                envelope.machine,
                envelope.fingerprint,
                fingerprint(&mine)
            ),
        ));
    }
    let changed = || {
        err(
            "PLAT-SEAL-003",
            "the file cannot be opened: it was changed, or it is not for this machine's key",
        )
    };
    let ephemeral: [u8; 32] = B64
        .decode(&envelope.ephemeral)
        .map_err(|_| changed())?
        .as_slice()
        .try_into()
        .map_err(|_| changed())?;
    let nonce: [u8; NONCE_LEN] = B64
        .decode(&envelope.nonce)
        .map_err(|_| changed())?
        .as_slice()
        .try_into()
        .map_err(|_| changed())?;
    let shared = key
        .secret
        .diffie_hellman(&x25519_dalek::PublicKey::from(ephemeral));
    let cipher = key_for(shared.as_bytes(), &ephemeral, &mine)?;
    let mut data = Zeroizing::new(B64.decode(&envelope.ciphertext).map_err(|_| changed())?);
    let plain = cipher
        .open_in_place(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(envelope.aad()),
            &mut data,
        )
        .map_err(|_| changed())?;
    let payload: Payload = serde_json::from_slice(plain).map_err(|_| changed())?;
    let expires = DateTime::parse_from_rfc3339(&payload.expires_at)
        .map_err(|_| changed())?
        .with_timezone(&Utc);
    if now >= expires {
        return Err(err(
            "PLAT-SEAL-004",
            format!(
                "this sealed {} expired at {}: download a new one",
                payload.kind, payload.expires_at
            ),
        ));
    }
    Ok(payload)
}

/// The secret references of a document, as `provider/key`, each once.
///
/// # Errors
/// `PLAT-SECRET-003` for a malformed reference.
pub fn reference_keys(document: &str) -> Result<Vec<String>, Diagnostic> {
    let mut keys = Vec::new();
    for text in crate::bundle::secret_references(document) {
        if let Some(reference) = platform_core::SecretReference::parse_uri(&text) {
            let reference = reference?;
            let key = format!("{}/{}", reference.provider, reference.key);
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(expires: &str) -> Payload {
        Payload {
            kind: "pipeline".into(),
            name: "orders".into(),
            workspace: "acme".into(),
            version: Some(3),
            hash: Some("abc".into()),
            sealed_by: "admin".into(),
            sealed_at: "2026-12-27T00:00:00Z".into(),
            expires_at: expires.into(),
            document: "kind: Pipeline\n".into(),
            secrets: BTreeMap::from([("env/X".to_owned(), "value-1".to_owned())]),
        }
    }

    #[test]
    fn a_machine_opens_its_own_file_and_nobody_else_can() {
        let key = MachineKey::generate().unwrap();
        let public = parse_public(&key.public_text()).unwrap();
        let again = MachineKey::parse(&key.file_text()).unwrap();
        assert_eq!(again.public_text(), key.public_text());
        let text = seal(&payload("2027-01-03T00:00:00Z"), "laptop", &public).unwrap();
        assert!(is_sealed(&text));
        assert!(!text.contains("value-1"), "the value is not in the clear");
        let now = DateTime::parse_from_rfc3339("2026-12-28T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            open(&text, &key, now).unwrap(),
            payload("2027-01-03T00:00:00Z")
        );

        let other = MachineKey::generate().unwrap();
        assert_eq!(open(&text, &other, now).unwrap_err().code, "PLAT-SEAL-003");

        // Moving the expiry in the header breaks the seal.
        let moved = text.replace("2027-01-03T00:00:00Z", "2030-01-03T00:00:00Z");
        assert_eq!(open(&moved, &key, now).unwrap_err().code, "PLAT-SEAL-003");

        let late = DateTime::parse_from_rfc3339("2027-01-03T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(open(&text, &key, late).unwrap_err().code, "PLAT-SEAL-004");
    }

    #[test]
    fn public_keys_are_checked() {
        assert!(parse_public("zvk1:short").is_err());
        assert!(parse_public(&public_text(&[0u8; 32])).is_err());
        assert!(MachineKey::parse("nope\nAAAA\n").is_err());
        assert_eq!(fingerprint(&[1u8; 32]).len(), 16);
    }
}
