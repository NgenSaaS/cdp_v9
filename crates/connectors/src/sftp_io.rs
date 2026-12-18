//! SFTP source and sink (E5-7), over libssh2.
//!
//! * **Host keys are always verified.** Pin the server's key with
//!   `host_key` (an OpenSSH public-key line, which also fixes the algorithm,
//!   or a `SHA256:` fingerprint; a list is allowed for key rotation), or name
//!   an OpenSSH `known_hosts` file. A connection with neither is refused
//!   (`PLAT-TLS-002`), and a mismatch names the key the server presented.
//! * **Authentication:** a private key (`private_key`, the key's text as a
//!   `secret://` reference, with an optional `passphrase`), or the password
//!   in the `url` secret.
//! * **Source:** `path` is a remote file or a glob in one directory
//!   (`/outgoing/sales_*.csv`); `format` names the file reader (`csv`,
//!   `json`, `excel`, `parquet`, `fixed_width`) and its options sit beside
//!   it. Files are downloaded to a staging directory and **resumed** from
//!   where a broken transfer stopped, here or in a later run, as long as the
//!   remote file's size and time are unchanged. After the run commits,
//!   `archive.directory` moves the remote files aside.
//! * **Sink:** writes Parquet locally, then uploads it to `path` as
//!   `<path>.part`, resuming after a dropped connection, and renames it into
//!   place, so readers never see a partial file.
use crate::pg::SinkReport;
use base64::Engine as _;
use platform_core::Diagnostic;
use serde_json::Value;
use sha2::{Digest, Sha256};
use ssh2::{
    CheckResult, FileStat, KnownHostFileKind, MethodType, OpenFlags, OpenType, RenameFlags,
    Session, Sftp,
};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::time::Duration;

const ATTEMPTS: usize = 3;
const BUFFER: usize = 256 * 1024;

fn sftp_error(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        kind: platform_core::DiagnosticKind::Connector,
        severity: platform_core::DiagnosticSeverity::Error,
        code: code.into(),
        message: message.into(),
        path: None,
        remediation: None,
    }
}

fn transfer_error(what: &str, error: &impl std::fmt::Display) -> Diagnostic {
    sftp_error(
        "PLAT-SFTP-003",
        platform_core::redact(&format!("{what}: {error}")),
    )
}

/// The OpenSSH `SHA256:` fingerprint of a public-key blob.
#[must_use]
pub fn fingerprint(key: &[u8]) -> String {
    format!(
        "SHA256:{}",
        base64::engine::general_purpose::STANDARD_NO_PAD.encode(Sha256::digest(key))
    )
}

/// The fingerprint of an OpenSSH public-key line (`ssh-ed25519 AAAA... comment`).
///
/// # Errors
/// Returns a diagnostic when the line is not a public key.
pub fn fingerprint_of_line(line: &str) -> Result<String, Diagnostic> {
    key_line(line).map(|(_, blob)| fingerprint(&blob))
}

fn key_line(line: &str) -> Result<(String, Vec<u8>), Diagnostic> {
    let mut parts = line.split_whitespace();
    let (Some(algorithm), Some(encoded)) = (parts.next(), parts.next()) else {
        return Err(Diagnostic::invalid(
            "config.host_key",
            "use an OpenSSH public-key line or a SHA256: fingerprint",
        ));
    };
    let blob = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|_| Diagnostic::invalid("config.host_key", "the public key is not base64"))?;
    Ok((algorithm.to_owned(), blob))
}

/// The pinned keys: `(algorithm, blob)` lines and `SHA256:` fingerprints.
struct Pins {
    keys: Vec<(String, Vec<u8>)>,
    fingerprints: Vec<String>,
    known_hosts: Option<String>,
}

impl Pins {
    fn from_config(config: &Value) -> Result<Self, Diagnostic> {
        let entries: Vec<&str> = match config.get("host_key") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::String(one)) => vec![one.as_str()],
            Some(Value::Array(many)) => many.iter().filter_map(Value::as_str).collect(),
            Some(_) => {
                return Err(Diagnostic::invalid(
                    "config.host_key",
                    "a key line, a fingerprint, or a list of them",
                ));
            }
        };
        let mut pins = Self {
            keys: Vec::new(),
            fingerprints: Vec::new(),
            known_hosts: config
                .get("known_hosts")
                .and_then(Value::as_str)
                .map(str::to_owned),
        };
        for entry in entries {
            if entry.starts_with("SHA256:") {
                pins.fingerprints.push(entry.trim().to_owned());
            } else {
                pins.keys.push(key_line(entry)?);
            }
        }
        if pins.keys.is_empty() && pins.fingerprints.is_empty() && pins.known_hosts.is_none() {
            return Err(sftp_error(
                "PLAT-TLS-002",
                "the SFTP server's host key must be pinned",
            )
            .with_path("config.host_key")
            .with_remediation(
                "set host_key to the server's public-key line (ssh-keyscan) or SHA256 fingerprint, or known_hosts to a file",
            ));
        }
        Ok(pins)
    }
}

/// `sftp://user[:password]@host[:port]`.
struct Address {
    user: String,
    password: Option<String>,
    host: String,
    port: u16,
}

fn decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| char::from(b).to_digit(16);
        if bytes[i] == b'%'
            && let (Some(h), Some(l)) = (
                bytes.get(i + 1).and_then(|b| hex(*b)),
                bytes.get(i + 2).and_then(|b| hex(*b)),
            )
        {
            out.push(u8::try_from(h * 16 + l).unwrap_or(b'?'));
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn address(url: &str) -> Result<Address, Diagnostic> {
    let bad = || {
        Diagnostic::invalid("config.url", "use sftp://user@host[:port]").with_code("PLAT-SFTP-001")
    };
    let rest = url.strip_prefix("sftp://").ok_or_else(bad)?;
    let authority = rest.split('/').next().unwrap_or_default();
    let (credentials, hostport) = authority.rsplit_once('@').ok_or_else(bad)?;
    let (user, password) = match credentials.split_once(':') {
        Some((u, p)) => (decode(u), Some(decode(p))),
        None => (decode(credentials), None),
    };
    let (host, port) = if let Some(bracketed) = hostport.strip_prefix('[') {
        // [IPv6] or [IPv6]:port
        match bracketed.split_once(']') {
            Some((h, "")) => (h, 22),
            Some((h, rest)) => (
                h,
                rest.strip_prefix(':')
                    .and_then(|p| p.parse::<u16>().ok())
                    .ok_or_else(bad)?,
            ),
            None => return Err(bad()),
        }
    } else {
        match hostport.rsplit_once(':') {
            Some((h, p)) => (h, p.parse::<u16>().map_err(|_| bad())?),
            None => (hostport, 22),
        }
    };
    if user.is_empty() || host.is_empty() {
        return Err(bad());
    }
    if let Some(password) = &password {
        platform_core::register_secret(password);
    }
    Ok(Address {
        user,
        password,
        host: host.to_owned(),
        port,
    })
}

/// An authenticated SFTP session.
pub struct Connection {
    _session: Session,
    sftp: Sftp,
}

/// Connects, verifies the host key and authenticates.
///
/// # Errors
/// `PLAT-TLS-002` for an unpinned or mismatched host key, `PLAT-SFTP-001`
/// when the server cannot be reached or refuses the credentials.
pub fn connect(url: &str, config: &Value) -> Result<Connection, Diagnostic> {
    let address = address(url)?;
    let pins = Pins::from_config(config)?;
    let unreachable = |e: &dyn std::fmt::Display| {
        sftp_error(
            "PLAT-SFTP-001",
            format!("cannot reach {}:{}: {e}", address.host, address.port),
        )
        .with_path("config.url")
    };
    let socket = (address.host.as_str(), address.port)
        .to_socket_addrs()
        .map_err(|e| unreachable(&e))?
        .next()
        .ok_or_else(|| unreachable(&"no address"))?;
    let tcp = TcpStream::connect_timeout(&socket, Duration::from_secs(15))
        .map_err(|e| unreachable(&e))?;
    let mut session = Session::new().map_err(|e| unreachable(&e))?;
    session.set_timeout(120_000);
    if !pins.keys.is_empty() {
        let algorithms: Vec<&str> = pins.keys.iter().map(|(a, _)| a.as_str()).collect();
        session
            .method_pref(MethodType::HostKey, &algorithms.join(","))
            .map_err(|e| unreachable(&e))?;
    }
    session.set_tcp_stream(tcp);
    session.handshake().map_err(|e| unreachable(&e))?;
    let (key, _) = session
        .host_key()
        .ok_or_else(|| sftp_error("PLAT-TLS-002", "the server sent no host key"))?;
    let presented = fingerprint(key);
    let pinned = pins.keys.iter().any(|(_, blob)| blob == key)
        || pins.fingerprints.contains(&presented)
        || match &pins.known_hosts {
            Some(file) => {
                let mut known = session.known_hosts().map_err(|e| unreachable(&e))?;
                known
                    .read_file(Path::new(file), KnownHostFileKind::OpenSSH)
                    .map_err(|e| {
                        Diagnostic::invalid(
                            "config.known_hosts",
                            format!("cannot read {file}: {e}"),
                        )
                    })?;
                matches!(
                    known.check_port(&address.host, address.port, key),
                    CheckResult::Match
                )
            }
            None => false,
        };
    if !pinned {
        return Err(sftp_error(
            "PLAT-TLS-002",
            format!(
                "the host key of {}:{} is not the pinned one (the server presented {presented})",
                address.host, address.port
            ),
        )
        .with_path("config.host_key")
        .with_remediation("confirm the new key with the server's owner before changing the pin"));
    }
    let refused = |e: &dyn std::fmt::Display| {
        sftp_error(
            "PLAT-SFTP-001",
            format!("{} could not sign in: {e}", address.user),
        )
        .with_path("config.url")
    };
    if let Some(private_key) = config.get("private_key").and_then(Value::as_str) {
        platform_core::register_secret(private_key);
        let passphrase = config.get("passphrase").and_then(Value::as_str);
        if let Some(p) = passphrase {
            platform_core::register_secret(p);
        }
        sign_in_with_key(&session, &address.user, private_key, passphrase)
            .map_err(|e| refused(&e))?;
    } else {
        let password = address
            .password
            .as_deref()
            .ok_or_else(|| refused(&"give private_key, or a password in the url secret"))?;
        session
            .userauth_password(&address.user, password)
            .map_err(|e| refused(&e))?;
    }
    if !session.authenticated() {
        return Err(refused(&"the server did not accept the credentials"));
    }
    let sftp = session.sftp().map_err(|e| refused(&e))?;
    Ok(Connection {
        _session: session,
        sftp,
    })
}

/// Key sign-in from memory. ssh2 offers it only where it is built on OpenSSL,
/// which is every Unix build (the container image included) but not a plain
/// Windows one; there a password in the url secret still works.
#[cfg(unix)]
fn sign_in_with_key(
    session: &Session,
    user: &str,
    private_key: &str,
    passphrase: Option<&str>,
) -> Result<(), String> {
    session
        .userauth_pubkey_memory(user, None, private_key, passphrase)
        .map_err(|e| e.to_string())
}

#[cfg(not(unix))]
fn sign_in_with_key(
    session: &Session,
    user: &str,
    private_key: &str,
    passphrase: Option<&str>,
) -> Result<(), String> {
    let _ = (session, user, private_key, passphrase);
    Err("private_key sign-in needs a Linux or macOS build; on this build use a password in the url secret".to_owned())
}

/// A remote file and the size and time that identify its contents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteFile {
    pub path: String,
    pub size: u64,
    pub mtime: u64,
}

fn identity(stat: &FileStat) -> (u64, u64) {
    (stat.size.unwrap_or(0), stat.mtime.unwrap_or(0))
}

impl Connection {
    /// The files a path or glob names, in name order.
    ///
    /// # Errors
    /// `PLAT-SRC-005` when nothing matches.
    pub fn list(&self, pattern: &str) -> Result<Vec<RemoteFile>, Diagnostic> {
        let path = Path::new(pattern);
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let mut files = Vec::new();
        if name.contains(['*', '?', '[']) {
            let matcher = glob::Pattern::new(&name)
                .map_err(|e| Diagnostic::invalid("config.path", format!("invalid pattern: {e}")))?;
            let directory = path.parent().unwrap_or_else(|| Path::new("."));
            let entries = self
                .sftp
                .readdir(directory)
                .map_err(|e| transfer_error(&format!("cannot list {}", directory.display()), &e))?;
            for (entry, stat) in entries {
                let wanted = entry
                    .file_name()
                    .is_some_and(|n| matcher.matches(&n.to_string_lossy()));
                if wanted && stat.is_file() {
                    let (size, mtime) = identity(&stat);
                    files.push(RemoteFile {
                        path: entry.to_string_lossy().into_owned(),
                        size,
                        mtime,
                    });
                }
            }
        } else if let Ok(stat) = self.sftp.stat(path) {
            let (size, mtime) = identity(&stat);
            files.push(RemoteFile {
                path: pattern.to_owned(),
                size,
                mtime,
            });
        }
        files.sort_by(|a, b| a.path.cmp(&b.path));
        if files.is_empty() {
            return Err(
                Diagnostic::invalid("config.path", format!("no files match {pattern}"))
                    .with_code("PLAT-SRC-005"),
            );
        }
        Ok(files)
    }

    /// Creates a directory and its parents; existing ones are fine.
    pub fn mkdir_all(&self, directory: &str) {
        let mut path = PathBuf::new();
        for part in Path::new(directory).components() {
            path.push(part);
            let _ = self.sftp.mkdir(&path, 0o750);
        }
    }

    /// Writes a whole file (tests and tooling).
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn put(&self, remote: &str, bytes: &[u8]) -> Result<(), Diagnostic> {
        let mut file = self
            .sftp
            .create(Path::new(remote))
            .map_err(|e| transfer_error(remote, &e))?;
        file.write_all(bytes)
            .map_err(|e| transfer_error(remote, &e))
    }

    /// Uploads a local file under a temporary name and renames it into place, so a reader never
    /// sees half a file and an upload sent again replaces the first.
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn put_file(&self, remote: &str, local: &Path) -> Result<(), Diagnostic> {
        let temporary = format!("{remote}.part");
        let mut source = std::fs::File::open(local).map_err(|e| transfer_error(remote, &e))?;
        {
            let mut target = self
                .sftp
                .create(Path::new(&temporary))
                .map_err(|e| transfer_error(&temporary, &e))?;
            std::io::copy(&mut source, &mut target).map_err(|e| transfer_error(remote, &e))?;
        }
        self.sftp
            .rename(
                Path::new(&temporary),
                Path::new(remote),
                Some(ssh2::RenameFlags::OVERWRITE | ssh2::RenameFlags::ATOMIC),
            )
            .map_err(|e| transfer_error(remote, &e))
    }

    /// Reads a whole file (tests and tooling).
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn get(&self, remote: &str) -> Result<Vec<u8>, Diagnostic> {
        let mut file = self
            .sftp
            .open(Path::new(remote))
            .map_err(|e| transfer_error(remote, &e))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|e| transfer_error(remote, &e))?;
        Ok(bytes)
    }

    /// The first `max` bytes of a file, for reading a header; `truncated` says there was more.
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn head(&self, remote: &str, max: usize) -> Result<(Vec<u8>, bool), Diagnostic> {
        let file = self
            .sftp
            .open(Path::new(remote))
            .map_err(|e| transfer_error(remote, &e))?;
        let mut bytes = Vec::new();
        file.take(max as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| transfer_error(remote, &e))?;
        let truncated = bytes.len() > max;
        bytes.truncate(max);
        Ok((bytes, truncated))
    }

    /// Whether a remote path exists.
    #[must_use]
    pub fn exists(&self, remote: &str) -> bool {
        self.sftp.stat(Path::new(remote)).is_ok()
    }

    /// Downloads into `local`, continuing a `.part` left by an earlier try.
    fn download(&self, remote: &RemoteFile, local: &Path) -> Result<(), Diagnostic> {
        let part = with_suffix(local, ".part");
        let meta = with_suffix(local, ".meta");
        let tag = format!("{} {}", remote.size, remote.mtime);
        let resumable = std::fs::read_to_string(&meta).is_ok_and(|m| m == tag);
        if resumable && local.exists() {
            return Ok(());
        }
        let _ = std::fs::remove_file(local);
        let offset = if resumable {
            std::fs::metadata(&part).map_or(0, |m| m.len().min(remote.size))
        } else {
            let _ = std::fs::remove_file(&part);
            0
        };
        std::fs::write(&meta, &tag).map_err(|e| transfer_error("cannot stage", &e))?;
        let mut source = self
            .sftp
            .open(Path::new(&remote.path))
            .map_err(|e| transfer_error(&format!("cannot open {}", remote.path), &e))?;
        source
            .seek(SeekFrom::Start(offset))
            .map_err(|e| transfer_error("cannot resume", &e))?;
        let mut target = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&part)
            .map_err(|e| transfer_error("cannot stage", &e))?;
        target
            .set_len(offset)
            .map_err(|e| transfer_error("cannot stage", &e))?;
        copy(&mut source, &mut target).map_err(|e| transfer_error(&remote.path, &e))?;
        let received = std::fs::metadata(&part).map_or(0, |m| m.len());
        if received != remote.size {
            return Err(transfer_error(
                &remote.path,
                &format!("received {received} of {} bytes", remote.size),
            ));
        }
        std::fs::rename(&part, local).map_err(|e| transfer_error("cannot stage", &e))
    }

    /// Uploads `local` to `remote` through `<remote>.part`, resuming from
    /// whatever an earlier try left, then renames it into place.
    fn upload(&self, local: &Path, remote: &str) -> Result<(), Diagnostic> {
        let size = std::fs::metadata(local)
            .map_err(|e| transfer_error("cannot read the output", &e))?
            .len();
        if let Some(parent) = Path::new(remote).parent() {
            self.mkdir_all(&parent.to_string_lossy());
        }
        let part = format!("{remote}.part");
        let existing = self
            .sftp
            .stat(Path::new(&part))
            .map_or(0, |s| s.size.unwrap_or(0));
        let offset = if existing <= size { existing } else { 0 };
        let mut flags = OpenFlags::WRITE | OpenFlags::CREATE;
        if offset == 0 {
            flags |= OpenFlags::TRUNCATE;
        }
        let mut target = self
            .sftp
            .open_mode(Path::new(&part), flags, 0o640, OpenType::File)
            .map_err(|e| transfer_error(&format!("cannot write {part}"), &e))?;
        target
            .seek(SeekFrom::Start(offset))
            .map_err(|e| transfer_error("cannot resume", &e))?;
        let mut source =
            std::fs::File::open(local).map_err(|e| transfer_error("cannot read the output", &e))?;
        source
            .seek(SeekFrom::Start(offset))
            .map_err(|e| transfer_error("cannot read the output", &e))?;
        copy(&mut source, &mut target).map_err(|e| transfer_error(&part, &e))?;
        // Not every server offers fsync; the size check below still holds.
        let _ = target.fsync();
        drop(target);
        let written = self
            .sftp
            .stat(Path::new(&part))
            .map(|s| s.size.unwrap_or(0))
            .map_err(|e| transfer_error(&part, &e))?;
        if written != size {
            return Err(transfer_error(
                &part,
                &format!("wrote {written} of {size} bytes"),
            ));
        }
        self.replace(&part, remote)
    }

    /// Renames, replacing the target where the server allows it.
    fn replace(&self, from: &str, to: &str) -> Result<(), Diagnostic> {
        let flags = Some(RenameFlags::OVERWRITE | RenameFlags::ATOMIC | RenameFlags::NATIVE);
        if self
            .sftp
            .rename(Path::new(from), Path::new(to), flags)
            .is_ok()
        {
            return Ok(());
        }
        // SFTP v3 servers refuse to rename over a file: remove it first.
        let _ = self.sftp.unlink(Path::new(to));
        self.sftp
            .rename(Path::new(from), Path::new(to), None)
            .map_err(|e| transfer_error(&format!("cannot rename {from} to {to}"), &e))
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn copy(source: &mut impl Read, target: &mut impl Write) -> std::io::Result<u64> {
    let mut buffer = vec![0; BUFFER];
    let mut total = 0;
    loop {
        let read = source.read(&mut buffer)?;
        if read == 0 {
            target.flush()?;
            return Ok(total);
        }
        target.write_all(&buffer[..read])?;
        total += read as u64;
    }
}

/// Runs `op` on a connection, reconnecting after a failed transfer.
fn with_retries<T>(
    url: &str,
    config: &Value,
    connection: &mut Option<Connection>,
    mut op: impl FnMut(&Connection) -> Result<T, Diagnostic>,
) -> Result<T, Diagnostic> {
    let mut last = None;
    for attempt in 0..ATTEMPTS {
        if connection.is_none() {
            *connection = Some(connect(url, config)?);
        }
        let Some(current) = connection.as_ref() else {
            continue;
        };
        match op(current) {
            Ok(value) => return Ok(value),
            // Only transfer failures are worth another connection.
            Err(error) if error.code == "PLAT-SFTP-003" => {
                *connection = None;
                last = Some(error);
                std::thread::sleep(Duration::from_millis(500 * (attempt as u64 + 1)));
            }
            Err(error) => return Err(error),
        }
    }
    Err(last.unwrap_or_else(|| sftp_error("PLAT-SFTP-003", "the transfer failed")))
}

/// The local staging directory for one SFTP source or sink: under
/// `config.staging`, `CDP_SFTP_STAGING` or the system temporary directory.
#[must_use]
pub fn staging(url: &str, pattern: &str, config: &Value) -> PathBuf {
    let root = config
        .get("staging")
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .or_else(|| std::env::var("CDP_SFTP_STAGING").ok().map(PathBuf::from))
        .unwrap_or_else(|| std::env::temp_dir().join("cdp-sftp"));
    let digest = Sha256::digest(format!("{url}\n{pattern}").as_bytes());
    let tag = digest[..8].iter().fold(String::new(), |mut out, b| {
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{b:02x}"));
        out
    });
    root.join(tag)
}

/// Remote files fetched for a run: `(remote, local copy)`.
pub struct Fetched {
    pub files: Vec<(RemoteFile, PathBuf)>,
}

/// Downloads every file `config.path` names, resuming earlier transfers.
///
/// # Errors
/// Returns connection, listing or transfer diagnostics.
pub fn fetch(url: &str, config: &Value) -> Result<Fetched, Diagnostic> {
    let pattern = config
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| Diagnostic::invalid("spec.source.config.path", "required"))?;
    let directory = staging(url, pattern, config);
    std::fs::create_dir_all(&directory).map_err(|e| transfer_error("cannot stage", &e))?;
    let mut connection = None;
    let remote = with_retries(url, config, &mut connection, |c| c.list(pattern))?;
    let mut files = Vec::with_capacity(remote.len());
    for file in remote {
        let name = Path::new(&file.path)
            .file_name()
            .map_or_else(|| "file".into(), |n| n.to_string_lossy().into_owned());
        let local = directory.join(name);
        with_retries(url, config, &mut connection, |c| c.download(&file, &local))?;
        files.push((file, local));
    }
    Ok(Fetched { files })
}

/// After a committed run: moves the remote files into `directory` (keeping
/// an existing name by adding the run id) and removes the staged copies.
///
/// # Errors
/// Returns a diagnostic naming the file that could not be moved.
pub fn archive(
    url: &str,
    config: &Value,
    fetched: &[(RemoteFile, PathBuf)],
    directory: &str,
    run_id: &str,
) -> Result<Vec<String>, Diagnostic> {
    let connection = connect(url, config)?;
    let _ = connection.sftp.mkdir(Path::new(directory), 0o750);
    let mut moved = Vec::with_capacity(fetched.len());
    for (remote, local) in fetched {
        let name = Path::new(&remote.path)
            .file_name()
            .map_or_else(String::new, |n| n.to_string_lossy().into_owned());
        let mut target = format!("{}/{name}", directory.trim_end_matches('/'));
        if connection.sftp.stat(Path::new(&target)).is_ok() {
            target = format!("{target}.{run_id}");
        }
        connection
            .sftp
            .rename(Path::new(&remote.path), Path::new(&target), None)
            .map_err(|e| {
                sftp_error(
                    "PLAT-SRC-006",
                    format!("cannot move {} to {target}: {e}", remote.path),
                )
            })?;
        for staged in [local.clone(), with_suffix(local, ".meta")] {
            let _ = std::fs::remove_file(staged);
        }
        moved.push(target);
    }
    Ok(moved)
}

/// Writes Parquet locally, then uploads it atomically at commit.
pub struct SftpSink {
    url: String,
    config: Value,
    remote: String,
    local: PathBuf,
    parquet: crate::formats::ParquetSink,
}

impl SftpSink {
    /// Config: `path` (remote, `{run_id}` allowed), `format: parquet`,
    /// `compression`, and the connection settings.
    ///
    /// # Errors
    /// Returns a diagnostic for an invalid configuration.
    pub fn new(url: String, config: &Value, run_id: &str) -> Result<Self, Diagnostic> {
        if !matches!(
            config.get("format").and_then(Value::as_str),
            None | Some("parquet")
        ) {
            return Err(Diagnostic::invalid(
                "spec.sink.config.format",
                "the SFTP sink writes parquet",
            ));
        }
        Pins::from_config(config)?;
        address(&url)?;
        let remote = config
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| Diagnostic::invalid("spec.sink.config.path", "required"))?
            .replace("{run_id}", run_id);
        let local = staging(&url, &remote, config).join(format!("upload-{run_id}.parquet"));
        let mut local_config = config.clone();
        if let Some(object) = local_config.as_object_mut() {
            object.insert(
                "path".into(),
                Value::String(local.to_string_lossy().into_owned()),
            );
        }
        Ok(Self {
            parquet: crate::formats::ParquetSink::new(&local_config, run_id)?,
            url,
            config: config.clone(),
            remote,
            local,
        })
    }

    /// Writes one batch to the local file.
    ///
    /// # Errors
    /// Returns a diagnostic when the file cannot be written.
    pub fn write(
        &mut self,
        batch: &data_batch::arrow::array::RecordBatch,
    ) -> Result<(), Diagnostic> {
        self.parquet.write(batch)
    }

    /// Finishes the file and uploads it; returns what was written.
    ///
    /// # Errors
    /// Returns a transfer diagnostic; the remote path is untouched until
    /// the upload is complete.
    pub fn commit(self) -> Result<SinkReport, Diagnostic> {
        let rows = self.parquet.commit()?;
        let mut report = SinkReport {
            rows_copied: rows,
            rows_affected: rows,
            mode: "replace".into(),
            tls: Some("ssh".into()),
        };
        if rows == 0 {
            report.mode = "none".into();
            return Ok(report);
        }
        let mut connection = None;
        with_retries(&self.url, &self.config, &mut connection, |c| {
            c.upload(&self.local, &self.remote)
        })?;
        let _ = std::fs::remove_file(&self.local);
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn fingerprints_match_openssh() {
        // ssh-keygen -lf of this key prints this fingerprint.
        let line =
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIHldI51d1n9sR8PhsmNnR7wA8jIs43a6eRC0v+VjX+Kg test";
        assert_eq!(
            fingerprint_of_line(line).unwrap(),
            "SHA256:QfGynHbl9LTeKhX0TtPJOzWRHCmioHiyWvL6/froFSY"
        );
    }

    #[test]
    fn host_keys_must_be_pinned() {
        let error = Pins::from_config(&json!({})).err().unwrap();
        assert_eq!(error.code, "PLAT-TLS-002");
        let pins =
            Pins::from_config(&json!({ "host_key": ["SHA256:abc", "ssh-ed25519 AAAA"] })).unwrap();
        assert_eq!(pins.fingerprints, ["SHA256:abc"]);
        assert_eq!(pins.keys[0].0, "ssh-ed25519");
    }

    #[test]
    fn addresses_and_secrets() {
        let a = address("sftp://partner:p%40ss@files.example.com:2222/ignored").unwrap();
        assert_eq!(
            (a.user.as_str(), a.host.as_str(), a.port),
            ("partner", "files.example.com", 2222)
        );
        assert_eq!(a.password.as_deref(), Some("p@ss"));
        assert_eq!(platform_core::redact("pw p@ss"), "pw [REDACTED]");
        assert_eq!(address("sftp://h").err().unwrap().code, "PLAT-SFTP-001");
        assert_eq!(address("sftp://u@[::1]").unwrap().port, 22);
    }
}
