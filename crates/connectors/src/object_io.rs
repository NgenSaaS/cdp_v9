//! Object storage for the file connectors (E5-6): Amazon S3 and compatible
//! stores such as `MinIO`, Azure Blob Storage and ADLS Gen2, and Google Cloud
//! Storage.
//!
//! - **Paths:** a file connector's `path` may be a URL, such as
//!   `s3://bucket/in/orders-*.csv`, `gs://bucket/..`, `az://container/..` or
//!   `abfss://container@account.dfs.core.windows.net/..`.
//! - **Wildcards** match within the key, and files load in key order.
//! - **Reading:** each object is downloaded to a staging folder and read
//!   there by the same reader as a local file. The staged copies are removed
//!   when the feed is dropped.
//! - **Writing:** the Parquet sink writes a local file, then uploads it at
//!   commit in one multipart upload. Readers never see a partial object.
//! - **Credentials** come from the environment (`AWS_*`, `AZURE_*`,
//!   `GOOGLE_*`, instance or workload identity), or from `config.storage`
//!   with `secret://` references. Errors never contain their values.
//! - **TLS:** an `http://` endpoint is refused, except for a local host or
//!   with `CDP_ALLOW_INSECURE_TLS=1` (`PLAT-TLS-001`).

use crate::pg::SinkReport;
use futures::StreamExt;
use object_store::path::Path as Key;
use object_store::{ObjectStore, ObjectStoreExt, WriteMultipart};
use platform_core::{Diagnostic, DiagnosticKind, DiagnosticSeverity};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use crate::formats::OBJECT_SCHEMES as SCHEMES;
pub use crate::formats::is_object_url;

fn error(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        kind: DiagnosticKind::Connector,
        severity: DiagnosticSeverity::Error,
        code: code.into(),
        message: platform_core::redact(&message.into()),
        path: None,
        remediation: None,
    }
}

fn store_error(context: &str, e: &object_store::Error) -> Diagnostic {
    match e {
        object_store::Error::NotFound { path, .. } => {
            error("PLAT-OBJ-002", format!("{context}: {path} does not exist"))
        }
        object_store::Error::PermissionDenied { path, .. }
        | object_store::Error::Unauthenticated { path, .. } => error(
            "PLAT-OBJ-003",
            format!("{context}: access to {path} was refused"),
        )
        .with_remediation("check the credentials and the bucket's permissions"),
        other => error("PLAT-OBJ-001", format!("{context}: {other}")),
    }
}

fn runtime() -> Result<tokio::runtime::Runtime, Diagnostic> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| error("PLAT-OBJ-001", format!("cannot start the I/O runtime: {e}")))
}

/// A parsed object URL: the store's root and the key below it.
struct Location {
    scheme: String,
    root: String,
    key: String,
}

fn parse(url: &str) -> Result<Location, Diagnostic> {
    let (scheme, rest) = url
        .split_once("://")
        .filter(|(s, _)| SCHEMES.contains(&s.to_ascii_lowercase().as_str()))
        .ok_or_else(|| {
            Diagnostic::invalid(
                "path",
                "use s3://, gs://, az:// or abfss:// for object storage",
            )
        })?;
    let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
    if authority.is_empty() {
        return Err(Diagnostic::invalid(
            "path",
            "the URL names no bucket or container",
        ));
    }
    Ok(Location {
        scheme: scheme.to_ascii_lowercase(),
        root: format!("{scheme}://{authority}"),
        key: key.trim_start_matches('/').to_owned(),
    })
}

/// The `storage` settings with `allow_http` set only where it is allowed.
fn options(config: &Value) -> Result<Vec<(String, String)>, Diagnostic> {
    let mut out = Vec::new();
    if let Some(storage) = config.get("storage").and_then(Value::as_object) {
        for (key, value) in storage {
            let text = match value {
                Value::String(s) => s.clone(),
                Value::Bool(b) => b.to_string(),
                Value::Number(n) => n.to_string(),
                _ => {
                    return Err(Diagnostic::invalid(
                        format!("config.storage.{key}"),
                        "must be text, a number or a boolean",
                    ));
                }
            };
            if key.ends_with("endpoint") || key.ends_with("endpoint_url") {
                check_endpoint(&text)?;
                if text.starts_with("http://") {
                    out.push(("allow_http".into(), "true".into()));
                }
            }
            if key == "allow_http" {
                continue;
            }
            out.push((key.clone(), text));
        }
    }
    Ok(out)
}

fn check_endpoint(endpoint: &str) -> Result<(), Diagnostic> {
    let Some(rest) = endpoint.strip_prefix("http://") else {
        return Ok(());
    };
    let host = rest.split(['/', ':']).next().unwrap_or_default();
    let local = matches!(host, "localhost" | "127.0.0.1" | "::1" | "[::1]");
    if local || std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() == Ok("1") {
        Ok(())
    } else {
        Err(error(
            "PLAT-TLS-001",
            format!("object storage endpoint {host} must use https"),
        ))
    }
}

fn unknown(key: &str) -> Diagnostic {
    Diagnostic::invalid(
        format!("config.storage.{key}"),
        "not a setting of this object store",
    )
}

/// Builds the store for a URL from the environment and `config.storage`.
fn store(url: &str, config: &Value) -> Result<(Arc<dyn ObjectStore>, Location), Diagnostic> {
    let location = parse(url)?;
    let settings = options(config)?;
    let built: Result<Arc<dyn ObjectStore>, object_store::Error> = match location.scheme.as_str() {
        "s3" | "s3a" => {
            let mut b = object_store::aws::AmazonS3Builder::from_env()
                .with_url(location.root.replacen("s3a://", "s3://", 1));
            for (k, v) in &settings {
                b = b.with_config(
                    object_store::aws::AmazonS3ConfigKey::from_str(k).map_err(|_| unknown(k))?,
                    v,
                );
            }
            b.build().map(|s| Arc::new(s) as Arc<dyn ObjectStore>)
        }
        "gs" => {
            let mut b =
                object_store::gcp::GoogleCloudStorageBuilder::from_env().with_url(&location.root);
            for (k, v) in &settings {
                b = b.with_config(
                    object_store::gcp::GoogleConfigKey::from_str(k).map_err(|_| unknown(k))?,
                    v,
                );
            }
            b.build().map(|s| Arc::new(s) as Arc<dyn ObjectStore>)
        }
        _ => {
            let mut b =
                object_store::azure::MicrosoftAzureBuilder::from_env().with_url(&location.root);
            for (k, v) in &settings {
                b = b.with_config(
                    object_store::azure::AzureConfigKey::from_str(k).map_err(|_| unknown(k))?,
                    v,
                );
            }
            b.build().map(|s| Arc::new(s) as Arc<dyn ObjectStore>)
        }
    };
    let store = built.map_err(|e| {
        error(
            "PLAT-OBJ-001",
            format!("cannot configure {}: {e}", location.root),
        )
        .with_remediation("set the region and credentials in the environment or config.storage")
    })?;
    Ok((store, location))
}

/// Where downloads are staged: `config.staging`, `CDP_OBJECT_STAGING` or the
/// system temporary directory, in a folder per source.
#[must_use]
pub fn staging(url: &str, config: &Value) -> PathBuf {
    let root = config
        .get("staging")
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .or_else(|| std::env::var("CDP_OBJECT_STAGING").ok().map(PathBuf::from))
        .unwrap_or_else(|| std::env::temp_dir().join("cdp-objects"));
    let digest = Sha256::digest(url.as_bytes());
    let tag = digest[..8].iter().fold(String::new(), |mut out, b| {
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{b:02x}"));
        out
    });
    root.join(tag)
}

/// Objects downloaded for a run. The staged copies are deleted on drop.
#[derive(Debug)]
pub struct Fetched {
    /// The object URLs, in key order.
    pub urls: Vec<String>,
    /// Their local copies, in the same order.
    pub files: Vec<PathBuf>,
}

impl Drop for Fetched {
    fn drop(&mut self) {
        for file in &self.files {
            let _ = std::fs::remove_file(file);
        }
    }
}

/// The keys a path names: itself, or the keys its wildcards match.
async fn matching(store: &dyn ObjectStore, location: &Location) -> Result<Vec<String>, Diagnostic> {
    let key = &location.key;
    let Some(wild) = key.find(['*', '?', '[']) else {
        return Ok(vec![key.clone()]);
    };
    let pattern = glob::Pattern::new(key)
        .map_err(|e| error("PLAT-SRC-005", format!("invalid pattern: {e}")))?;
    let prefix = &key[..key[..wild].rfind('/').map_or(0, |i| i + 1)];
    let prefix = (!prefix.is_empty()).then(|| Key::from(prefix.trim_end_matches('/')));
    let options = glob::MatchOptions {
        require_literal_separator: true,
        ..glob::MatchOptions::new()
    };
    let mut keys = Vec::new();
    let mut listing = store.list(prefix.as_ref());
    while let Some(meta) = listing.next().await {
        let meta = meta.map_err(|e| store_error("listing", &e))?;
        let name = meta.location.to_string();
        if pattern.matches_with(&name, options) {
            keys.push(name);
        }
    }
    keys.sort();
    if keys.is_empty() {
        return Err(error(
            "PLAT-SRC-005",
            format!("no objects match {}/{key}", location.root),
        )
        .with_remediation("check the pattern, or wait for the feed to arrive"));
    }
    Ok(keys)
}

async fn download(store: &dyn ObjectStore, key: &str, target: &Path) -> Result<(), Diagnostic> {
    let partial = target.with_extension("part");
    let mut file = std::fs::File::create(&partial)
        .map_err(|e| error("PLAT-OBJ-004", format!("cannot stage {key}: {e}")))?;
    let mut stream = store
        .get(&Key::from(key))
        .await
        .map_err(|e| store_error("reading", &e))?
        .into_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| store_error("reading", &e))?;
        file.write_all(&chunk)
            .map_err(|e| error("PLAT-OBJ-004", format!("cannot stage {key}: {e}")))?;
    }
    file.sync_all()
        .and_then(|()| std::fs::rename(&partial, target))
        .map_err(|e| error("PLAT-OBJ-004", format!("cannot stage {key}: {e}")))
}

/// Downloads every object the URL names into the staging folder.
///
/// # Errors
/// Returns a configuration, listing or transfer diagnostic.
pub fn fetch(url: &str, config: &Value) -> Result<Fetched, Diagnostic> {
    let (store, location) = store(url, config)?;
    let dir = staging(url, config);
    std::fs::create_dir_all(&dir).map_err(|e| {
        error(
            "PLAT-OBJ-004",
            format!("cannot create the staging folder: {e}"),
        )
    })?;
    runtime()?.block_on(async {
        let keys = matching(store.as_ref(), &location).await?;
        let mut fetched = Fetched {
            urls: Vec::with_capacity(keys.len()),
            files: Vec::with_capacity(keys.len()),
        };
        for (index, key) in keys.iter().enumerate() {
            let name = key.rsplit('/').next().unwrap_or(key);
            let target = dir.join(format!("{index:05}-{name}"));
            download(store.as_ref(), key, &target).await?;
            fetched.urls.push(format!("{}/{key}", location.root));
            fetched.files.push(target);
        }
        Ok(fetched)
    })
}

/// Downloads exactly the objects the URLs name (no wildcards), in the order given.
///
/// # Errors
/// Returns a configuration or transfer diagnostic.
pub fn fetch_urls(urls: &[String], config: &Value) -> Result<Fetched, Diagnostic> {
    let mut fetched = Fetched {
        urls: Vec::with_capacity(urls.len()),
        files: Vec::with_capacity(urls.len()),
    };
    let Some(first) = urls.first() else {
        return Ok(fetched);
    };
    let (store, _) = store(first, config)?;
    let dir = staging(first, config);
    std::fs::create_dir_all(&dir).map_err(|e| {
        error(
            "PLAT-OBJ-004",
            format!("cannot create the staging folder: {e}"),
        )
    })?;
    let runtime = runtime()?;
    for (index, url) in urls.iter().enumerate() {
        let location = parse(url)?;
        let name = location.key.rsplit('/').next().unwrap_or(&location.key);
        let target = dir.join(format!("{index:05}-{name}"));
        runtime.block_on(download(store.as_ref(), &location.key, &target))?;
        fetched.urls.push(url.clone());
        fetched.files.push(target);
    }
    Ok(fetched)
}

/// Moves the objects into `directory`, a URL in the same bucket or
/// container. A name already there gets the run id appended.
///
/// # Errors
/// Returns the first move that fails (objects moved before it stay moved).
pub fn archive(
    urls: &[String],
    config: &Value,
    directory: &str,
    run_id: &str,
) -> Result<Vec<String>, Diagnostic> {
    let Some(first) = urls.first() else {
        return Ok(Vec::new());
    };
    let (store, source) = store(first, config)?;
    let target = parse(directory)?;
    if target.root != source.root {
        return Err(Diagnostic::invalid(
            "spec.source.config.archive.directory",
            "archive into the same bucket or container as the source",
        ));
    }
    let folder = target.key.trim_end_matches('/').to_owned();
    runtime()?.block_on(async {
        let mut moved = Vec::with_capacity(urls.len());
        for url in urls {
            let key = parse(url)?.key;
            let name = key.rsplit('/').next().unwrap_or(&key);
            let mut destination = if folder.is_empty() {
                name.to_owned()
            } else {
                format!("{folder}/{name}")
            };
            if store.head(&Key::from(destination.as_str())).await.is_ok() {
                destination = format!("{destination}.{run_id}");
            }
            let from = Key::from(key.as_str());
            store
                .copy(&from, &Key::from(destination.as_str()))
                .await
                .map_err(|e| store_error("archiving", &e))?;
            store
                .delete(&from)
                .await
                .map_err(|e| store_error("archiving", &e))?;
            moved.push(format!("{}/{destination}", source.root));
        }
        Ok(moved)
    })
}

/// Writes one small object, such as a marker or a test input.
///
/// # Errors
/// Returns a configuration or transfer diagnostic.
pub fn put(url: &str, config: &Value, bytes: Vec<u8>) -> Result<(), Diagnostic> {
    let (store, location) = store(url, config)?;
    runtime()?.block_on(async {
        store
            .put(&Key::from(location.key.as_str()), bytes.into())
            .await
            .map(|_| ())
            .map_err(|e| store_error("writing", &e))
    })
}

/// Uploads a local file to a key in one multipart upload.
async fn upload(store: &dyn ObjectStore, file: &Path, key: &str) -> Result<(), Diagnostic> {
    let upload = store
        .put_multipart(&Key::from(key))
        .await
        .map_err(|e| store_error("writing", &e))?;
    let mut writer = WriteMultipart::new_with_chunk_size(upload, 8 * 1024 * 1024);
    let mut input = std::fs::File::open(file)
        .map_err(|e| error("PLAT-OBJ-004", format!("cannot read the staged file: {e}")))?;
    let mut buffer = vec![0_u8; 1024 * 1024];
    loop {
        let read = input
            .read(&mut buffer)
            .map_err(|e| error("PLAT-OBJ-004", format!("cannot read the staged file: {e}")))?;
        if read == 0 {
            break;
        }
        writer
            .wait_for_capacity(4)
            .await
            .map_err(|e| store_error("writing", &e))?;
        writer.write(&buffer[..read]);
    }
    writer
        .finish()
        .await
        .map(|_| ())
        .map_err(|e| store_error("writing", &e))
}

/// A dataset folder in object storage, addressed by keys relative to it
/// (partitioned Parquet, E12-1).
pub struct Bucket {
    store: Arc<dyn ObjectStore>,
    base: String,
    runtime: tokio::runtime::Runtime,
}

impl Bucket {
    /// Opens the folder an object URL names.
    ///
    /// # Errors
    /// Returns a configuration diagnostic.
    pub fn open(url: &str, config: &Value) -> Result<Self, Diagnostic> {
        let (store, location) = store(url, config)?;
        Ok(Self {
            store,
            base: location.key.trim_end_matches('/').to_owned(),
            runtime: runtime()?,
        })
    }

    fn key(&self, relative: &str) -> Key {
        if self.base.is_empty() {
            Key::from(relative)
        } else {
            Key::from(format!("{}/{relative}", self.base))
        }
    }

    /// Uploads a local file.
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn put_file(&self, local: &Path, relative: &str) -> Result<(), Diagnostic> {
        let key = self.key(relative).to_string();
        self.runtime
            .block_on(upload(self.store.as_ref(), local, &key))
    }

    /// Writes a small object.
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn put(&self, relative: &str, bytes: Vec<u8>) -> Result<(), Diagnostic> {
        let key = self.key(relative);
        self.runtime.block_on(async {
            self.store
                .put(&key, bytes.into())
                .await
                .map(|_| ())
                .map_err(|e| store_error("writing", &e))
        })
    }

    /// Writes a small object only if no object has the key yet (E39-2); `Ok(false)` when one
    /// has.
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn put_new(&self, relative: &str, bytes: Vec<u8>) -> Result<bool, Diagnostic> {
        let key = self.key(relative);
        self.runtime.block_on(async {
            let options = object_store::PutOptions {
                mode: object_store::PutMode::Create,
                ..object_store::PutOptions::default()
            };
            match self
                .store
                .put_opts(&key, bytes.clone().into(), options)
                .await
            {
                Ok(_) => Ok(true),
                Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
                // A store without conditional writes: look first, then write.
                Err(
                    object_store::Error::NotImplemented { .. }
                    | object_store::Error::NotSupported { .. },
                ) => match self.store.head(&key).await {
                    Ok(_) => Ok(false),
                    Err(object_store::Error::NotFound { .. }) => self
                        .store
                        .put(&key, bytes.into())
                        .await
                        .map(|_| true)
                        .map_err(|e| store_error("writing", &e)),
                    Err(e) => Err(store_error("reading", &e)),
                },
                Err(e) => Err(store_error("writing", &e)),
            }
        })
    }

    /// Reads a small object whole.
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn get(&self, relative: &str) -> Result<Vec<u8>, Diagnostic> {
        let key = self.key(relative);
        self.runtime.block_on(async {
            let got = self
                .store
                .get(&key)
                .await
                .map_err(|e| store_error("reading", &e))?;
            got.bytes()
                .await
                .map(|b| b.to_vec())
                .map_err(|e| store_error("reading", &e))
        })
    }

    /// Moves an object (a server-side copy, then a delete).
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn rename(&self, from: &str, to: &str) -> Result<(), Diagnostic> {
        let (from, to) = (self.key(from), self.key(to));
        self.runtime.block_on(async {
            self.store
                .copy(&from, &to)
                .await
                .map_err(|e| store_error("moving", &e))?;
            self.store
                .delete(&from)
                .await
                .map_err(|e| store_error("moving", &e))
        })
    }

    /// Deletes an object; a missing one is not an error.
    ///
    /// # Errors
    /// Returns a transfer diagnostic.
    pub fn delete(&self, relative: &str) -> Result<(), Diagnostic> {
        let key = self.key(relative);
        self.runtime.block_on(async {
            match self.store.delete(&key).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(e) => Err(store_error("deleting", &e)),
            }
        })
    }

    /// Every key under a relative prefix ("" for the whole folder), relative
    /// to the folder.
    ///
    /// # Errors
    /// Returns a listing diagnostic.
    pub fn list(&self, prefix: &str) -> Result<Vec<String>, Diagnostic> {
        let full = self.key(prefix.trim_end_matches('/'));
        let strip = if self.base.is_empty() {
            String::new()
        } else {
            format!("{}/", self.base)
        };
        self.runtime.block_on(async {
            let root = (!full.as_ref().is_empty()).then_some(&full);
            let mut listing = self.store.list(root);
            let mut keys = Vec::new();
            while let Some(meta) = listing.next().await {
                let meta = meta.map_err(|e| store_error("listing", &e))?;
                let key = meta.location.to_string();
                keys.push(key.strip_prefix(&strip).unwrap_or(&key).to_owned());
            }
            keys.sort();
            Ok(keys)
        })
    }
}

/// Writes Parquet locally, then uploads it at commit.
pub struct ObjectSink {
    url: String,
    config: Value,
    local: PathBuf,
    parquet: crate::formats::ParquetSink,
}

impl ObjectSink {
    /// Config: `path` (an object URL, `{run_id}` allowed), `compression`,
    /// `storage` and `staging`.
    ///
    /// # Errors
    /// Returns a diagnostic for an invalid configuration.
    pub fn new(config: &Value, run_id: &str) -> Result<Self, Diagnostic> {
        let url = config
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| Diagnostic::invalid("spec.sink.config.path", "required"))?
            .replace("{run_id}", run_id);
        store(&url, config)?;
        let dir = staging(&url, config);
        std::fs::create_dir_all(&dir).map_err(|e| {
            error(
                "PLAT-OBJ-004",
                format!("cannot create the staging folder: {e}"),
            )
        })?;
        let local = dir.join(format!("upload-{run_id}.parquet"));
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
    /// Returns a transfer diagnostic; nothing is visible at the URL until
    /// the upload completes.
    pub fn commit(self) -> Result<SinkReport, Diagnostic> {
        let rows = self.parquet.commit()?;
        let mut report = SinkReport {
            rows_copied: rows,
            rows_affected: rows,
            mode: "replace".into(),
            tls: Some(
                if self.url.contains("http://") {
                    "none"
                } else {
                    "https"
                }
                .into(),
            ),
        };
        if rows == 0 {
            report.mode = "none".into();
            return Ok(report);
        }
        let (store, location) = store(&self.url, &self.config)?;
        let result = runtime()?.block_on(upload(store.as_ref(), &self.local, &location.key));
        let _ = std::fs::remove_file(&self.local);
        result.map(|()| report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn urls_and_endpoints() {
        assert!(is_object_url("s3://lake/in/a.csv"));
        assert!(is_object_url("abfss://c@acct.dfs.core.windows.net/x"));
        assert!(!is_object_url("/data/a.csv"));
        assert!(!is_object_url("https://example.com/a.csv"));
        let l = parse("s3://lake/in/orders-*.csv").unwrap();
        assert_eq!(
            (l.root.as_str(), l.key.as_str()),
            ("s3://lake", "in/orders-*.csv")
        );
        assert!(parse("s3:///x").is_err());
        assert!(check_endpoint("http://localhost:9000").is_ok());
        assert!(check_endpoint("https://s3.example.com").is_ok());
        assert_eq!(
            check_endpoint("http://minio.corp:9000").unwrap_err().code,
            "PLAT-TLS-001"
        );
        let settings =
            options(&json!({"storage": {"aws_endpoint": "http://127.0.0.1:9000"}})).unwrap();
        assert!(settings.contains(&("allow_http".into(), "true".into())));
    }

    #[test]
    fn unknown_settings_are_named_without_values() {
        let e = store("s3://lake/x", &json!({"storage": {"aws_shoe_size": "42"}}))
            .err()
            .unwrap();
        assert!(e.path.unwrap().ends_with("aws_shoe_size"));
        assert!(!e.message.contains("42"));
    }
}
