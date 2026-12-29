//! The vector writer service (E29-1): a separate process that will stream platform data, through
//! guardrails, into vector databases.
//!
//! It reaches the platform only through its HTTP API with a bearer token; the platform does not
//! depend on it. This first piece is the frame the rest hangs on: a checked configuration file,
//! a token that is only ever a `secret://` reference, health, readiness and metrics endpoints, a
//! poller that keeps asking the platform and recovers when it comes back, and a clean stop.
pub mod budget;
pub mod chroma;
pub mod elastic;
pub mod embed;
pub mod evidence;
pub mod guard;
pub mod kafka;
pub mod milvus;
pub mod mongo;
pub mod pgvector;
pub mod qdrant;
pub mod redis_vec;
pub mod sync;
pub mod target;
pub mod weaviate;

use axum::{Router, extract::State as AxState, http::StatusCode, routing::get};
use serde::Deserialize;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Where the platform is and how to speak to it.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlatformConfig {
    /// The platform's address, for example `https://cdp.example.com`.
    pub url: String,
    /// A `secret://env/NAME` or `secret://file/NAME` reference to the bearer token.
    pub token: String,
    /// The workspace this service reads.
    pub workspace: String,
}

/// The service's settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub platform: PlatformConfig,
    /// Where health, readiness and metrics are served.
    #[serde(default = "default_listen")]
    pub listen: String,
    /// Seconds between asks of the platform, 1 to 3600.
    #[serde(default = "default_poll")]
    pub poll_seconds: u64,
    /// How text becomes a vector (E29-4); leave out until a target is configured.
    #[serde(default)]
    pub embedding: Option<embed::EmbedConfig>,
    /// The rules a record must pass before it is embedded (E29-5).
    #[serde(default)]
    pub guard: Option<guard::GuardConfig>,
    /// Caps on embedding spend and a circuit breaker (E29-6).
    #[serde(default)]
    pub budget: Option<budget::BudgetConfig>,
    /// Which vector database to write to (E29-7, E29-8).
    #[serde(default)]
    pub target: Option<target::TargetConfig>,
    /// What to copy from the platform's change feed.
    #[serde(default)]
    pub sync: Option<sync::SyncConfig>,
    /// A `secret://` reference to the token that lets the platform's console read `/v1/status`.
    /// Without it the endpoint is off.
    #[serde(default)]
    pub status_token: Option<String>,
}

fn default_listen() -> String {
    "127.0.0.1:9120".to_owned()
}

fn default_poll() -> u64 {
    5
}

/// Why a configuration or its secrets cannot be used.
#[derive(Debug)]
pub struct ConfigError(pub String);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    /// Reads and checks a configuration file.
    ///
    /// # Errors
    /// When the file cannot be read or holds anything this service does not understand.
    pub fn load(path: &std::path::Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| ConfigError(format!("cannot read {}: {e}", path.display())))?;
        Self::parse(&text)
    }

    /// Checks configuration text.
    ///
    /// # Errors
    /// When it is not valid, with the reason; never with a secret's value.
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let config: Self = serde_yaml_ng::from_str(text)
            .map_err(|e| ConfigError(format!("configuration: {e}")))?;
        let url = &config.platform.url;
        let local = url.starts_with("http://127.0.0.1") || url.starts_with("http://localhost");
        if !(url.starts_with("https://") || local) {
            return Err(ConfigError(
                "platform.url: must start with https:// (http:// only for the machine itself)"
                    .to_owned(),
            ));
        }
        if config
            .status_token
            .as_deref()
            .is_some_and(|t| !t.starts_with("secret://"))
        {
            return Err(ConfigError(
                "status_token: must be a secret:// reference, never the token itself".to_owned(),
            ));
        }
        if !config.platform.token.starts_with("secret://") {
            return Err(ConfigError(
                "platform.token: must be a secret:// reference, never the token itself".to_owned(),
            ));
        }
        let ws = &config.platform.workspace;
        if ws.is_empty()
            || ws.len() > 64
            || !ws
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        {
            return Err(ConfigError(
                "platform.workspace: lower-case letters, digits, '-' or '_'".to_owned(),
            ));
        }
        if !(1..=3600).contains(&config.poll_seconds) {
            return Err(ConfigError("poll_seconds: 1 to 3600".to_owned()));
        }
        if config.listen.parse::<SocketAddr>().is_err() {
            return Err(ConfigError(
                "listen: an address such as 127.0.0.1:9120".to_owned(),
            ));
        }
        if let Some(e) = &config.embedding {
            e.check()?;
        }
        if let Some(g) = &config.guard {
            g.check()?;
        }
        if let Some(b) = &config.budget {
            b.check()?;
        }
        if let Some(t) = &config.target {
            t.check()?;
        }
        if let Some(y) = &config.sync {
            y.check()?;
            if config.target.is_none() || config.embedding.is_none() || config.guard.is_none() {
                return Err(ConfigError(
                    "sync: needs target, embedding and guard sections as well".to_owned(),
                ));
            }
            if config
                .embedding
                .as_ref()
                .and_then(embed::EmbedConfig::dimensions)
                .is_none()
            {
                return Err(ConfigError(
                    "sync: embedding.dimensions must be set so the collection can be made"
                        .to_owned(),
                ));
            }
        }
        Ok(config)
    }
}

/// Reads a secret reference: `secret://env/NAME` reads the variable; `secret://file/NAME` reads
/// the file `NAME` in the directory named by `VECTOR_WRITER_SECRET_DIR`.
///
/// # Errors
/// When the reference is not one of those or its value is missing or empty. The message names the
/// reference, never a value.
pub fn resolve_secret(reference: &str) -> Result<String, ConfigError> {
    resolve_secret_in(
        reference,
        std::env::var("VECTOR_WRITER_SECRET_DIR").ok().as_deref(),
    )
}

/// As [`resolve_secret`], with the directory for `secret://file/` references given.
///
/// # Errors
/// As [`resolve_secret`].
pub fn resolve_secret_in(reference: &str, dir: Option<&str>) -> Result<String, ConfigError> {
    let plain = |name: &str| {
        !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
            && !name.starts_with('.')
    };
    let value = if let Some(name) = reference.strip_prefix("secret://env/") {
        if !plain(name) {
            return Err(ConfigError(format!("{reference}: not a valid name")));
        }
        std::env::var(name).ok()
    } else if let Some(name) = reference.strip_prefix("secret://file/") {
        if !plain(name) {
            return Err(ConfigError(format!("{reference}: not a valid name")));
        }
        let dir = dir.ok_or_else(|| {
            ConfigError(format!("{reference}: VECTOR_WRITER_SECRET_DIR is not set"))
        })?;
        std::fs::read_to_string(std::path::Path::new(dir).join(name))
            .ok()
            .map(|t| t.trim().to_owned())
    } else {
        return Err(ConfigError(format!(
            "{reference}: only secret://env/ and secret://file/ are understood"
        )));
    };
    value
        .filter(|v| !v.is_empty())
        .ok_or_else(|| ConfigError(format!("{reference}: no value found")))
}

/// What the service knows about itself, shared between the poller and the endpoints.
#[derive(Default)]
pub struct Status {
    platform_up: AtomicBool,
    last_ok: AtomicI64,
    polls: AtomicU64,
    failures: AtomicU64,
    started: AtomicI64,
    sync_runs: AtomicU64,
    sync_failures: AtomicU64,
    sync_upserted: AtomicU64,
    sync_removed: AtomicU64,
    sync_swept: AtomicU64,
    sync_last_ok: AtomicI64,
    snapshot: std::sync::Mutex<serde_json::Value>,
    api_token: std::sync::Mutex<Option<String>>,
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0))
}

impl Status {
    fn metrics(&self) -> String {
        let up = u8::from(self.platform_up.load(Ordering::Relaxed));
        format!(
            "# TYPE vector_writer_platform_up gauge\nvector_writer_platform_up {up}\n\
             # TYPE vector_writer_platform_last_ok_timestamp_seconds gauge\nvector_writer_platform_last_ok_timestamp_seconds {}\n\
             # TYPE vector_writer_platform_polls_total counter\nvector_writer_platform_polls_total {}\n\
             # TYPE vector_writer_platform_poll_failures_total counter\nvector_writer_platform_poll_failures_total {}\n\
             # TYPE vector_writer_started_timestamp_seconds gauge\nvector_writer_started_timestamp_seconds {}\n\
             # TYPE vector_writer_sync_runs_total counter\nvector_writer_sync_runs_total {}\n\
             # TYPE vector_writer_sync_failures_total counter\nvector_writer_sync_failures_total {}\n\
             # TYPE vector_writer_points_written_total counter\nvector_writer_points_written_total {}\n\
             # TYPE vector_writer_points_removed_total counter\nvector_writer_points_removed_total {}\n\
             # TYPE vector_writer_points_swept_total counter\nvector_writer_points_swept_total {}\n\
             # TYPE vector_writer_sync_last_ok_timestamp_seconds gauge\nvector_writer_sync_last_ok_timestamp_seconds {}\n",
            self.last_ok.load(Ordering::Relaxed),
            self.polls.load(Ordering::Relaxed),
            self.failures.load(Ordering::Relaxed),
            self.started.load(Ordering::Relaxed),
            self.sync_runs.load(Ordering::Relaxed),
            self.sync_failures.load(Ordering::Relaxed),
            self.sync_upserted.load(Ordering::Relaxed),
            self.sync_removed.load(Ordering::Relaxed),
            self.sync_swept.load(Ordering::Relaxed),
            self.sync_last_ok.load(Ordering::Relaxed),
        )
    }
}

/// A running service. Dropping it does not stop it; call [`Handle::stop`].
pub struct Handle {
    /// Where the endpoints are served (useful when the configured port was 0).
    pub addr: SocketAddr,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Handle {
    /// Asks the service to stop and waits until it has.
    pub fn stop(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }

    /// Whether a stop was asked for.
    #[must_use]
    pub fn stopping(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }
}

/// Starts the service: the endpoints and the poller. The platform does not have to be up.
///
/// # Errors
/// When the token reference cannot be resolved or the listen address cannot be bound.
pub fn start(config: &Config, stop: Arc<AtomicBool>) -> Result<Handle, ConfigError> {
    let token = resolve_secret(&config.platform.token)?;
    start_with_token(config, token, stop)
}

/// As [`start`], with the token already read.
///
/// # Errors
/// When the listen address cannot be bound.
pub fn start_with_token(
    config: &Config,
    token: String,
    stop: Arc<AtomicBool>,
) -> Result<Handle, ConfigError> {
    let listener = std::net::TcpListener::bind(&config.listen)
        .map_err(|e| ConfigError(format!("listen {}: {e}", config.listen)))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| ConfigError(format!("listen: {e}")))?;
    let addr = listener
        .local_addr()
        .map_err(|e| ConfigError(format!("listen: {e}")))?;
    let status = Arc::new(Status::default());
    status.started.store(now(), Ordering::Relaxed);
    if let Some(r) = &config.status_token {
        let t = resolve_secret(r)?;
        if let Ok(mut g) = status.api_token.lock() {
            *g = Some(t);
        }
    }

    let mut extra = Vec::new();
    if config.sync.is_some() {
        let (status, stop, config, token) =
            (status.clone(), stop.clone(), config.clone(), token.clone());
        extra.push(std::thread::spawn(move || {
            sync_thread(&config, &token, &status, &stop);
        }));
    }
    let poller = {
        let (status, stop) = (status.clone(), stop.clone());
        let base = config.platform.url.trim_end_matches('/').to_owned();
        let every = Duration::from_secs(config.poll_seconds);
        std::thread::spawn(move || poll_loop(&base, &token, every, &status, &stop))
    };
    let server = {
        let (status, stop) = (status.clone(), stop.clone());
        std::thread::spawn(move || serve(listener, status, stop))
    };
    let mut threads = vec![poller, server];
    threads.extend(extra);
    Ok(Handle {
        addr,
        stop,
        threads,
    })
}

/// Asks the platform who the token belongs to, again and again; a failure marks the platform down
/// and the next success marks it up. Nothing here ends the process.
fn poll_loop(base: &str, token: &str, every: Duration, status: &Status, stop: &AtomicBool) {
    let agent = crate::http_builder()
        .timeout(Duration::from_secs(5))
        .redirects(0)
        .build();
    while !stop.load(Ordering::SeqCst) {
        status.polls.fetch_add(1, Ordering::Relaxed);
        let answer = agent
            .get(&format!("{base}/v1/me"))
            .set("Authorization", &format!("Bearer {token}"))
            .call();
        match answer {
            Ok(_) => {
                if !status.platform_up.swap(true, Ordering::Relaxed) {
                    tracing::info!("the platform is reachable");
                }
                status.last_ok.store(now(), Ordering::Relaxed);
            }
            Err(e) => {
                status.failures.fetch_add(1, Ordering::Relaxed);
                if status.platform_up.swap(false, Ordering::Relaxed) {
                    tracing::warn!("the platform cannot be reached; waiting");
                }
                // The reason without the request: a status or a kind, never a header.
                let why = match e {
                    ureq::Error::Status(code, _) => format!("answered {code}"),
                    ureq::Error::Transport(t) => format!("{:?}", t.kind()),
                };
                tracing::debug!(%why, "platform check failed");
            }
        }
        let until = std::time::Instant::now() + every;
        while std::time::Instant::now() < until && !stop.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

fn serve(listener: std::net::TcpListener, status: Arc<Status>, stop: Arc<AtomicBool>) {
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    runtime.block_on(async move {
        let Ok(listener) = tokio::net::TcpListener::from_std(listener) else {
            return;
        };
        let app = Router::new()
            .route("/healthz", get(|| async { "ok" }))
            .route("/readyz", get(ready))
            .route("/metrics", get(metrics))
            .route("/v1/status", get(status_view))
            .with_state(status);
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                while !stop.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await;
    });
}

/// The console's view. Needs `Authorization: Bearer <status_token>`; off when none is set.
async fn status_view(
    AxState(status): AxState<Arc<Status>>,
    headers: axum::http::HeaderMap,
) -> (StatusCode, axum::Json<serde_json::Value>) {
    let want = status.api_token.lock().map_or(None, |g| g.clone());
    let Some(want) = want else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(serde_json::json!({"error": "off"})),
        );
    };
    let got = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if !same(got.as_bytes(), want.as_bytes()) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(serde_json::json!({"error": "unauthorised"})),
        );
    }
    let mut v = status
        .snapshot
        .lock()
        .map(|g| g.clone())
        .unwrap_or_default();
    if v.is_null() {
        v = serde_json::json!({"starting": true});
    }
    v["platform_up"] = status.platform_up.load(Ordering::Relaxed).into();
    v["sync_last_ok"] = status.sync_last_ok.load(Ordering::Relaxed).into();
    v["sync_failures"] = status.sync_failures.load(Ordering::Relaxed).into();
    (StatusCode::OK, axum::Json(v))
}

/// Compares without stopping at the first difference.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |d, (x, y)| d | (x ^ y)) == 0
}

async fn ready(AxState(status): AxState<Arc<Status>>) -> (StatusCode, &'static str) {
    if status.platform_up.load(Ordering::Relaxed) {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "platform unreachable")
    }
}

async fn metrics(AxState(status): AxState<Arc<Status>>) -> String {
    status.metrics()
}

/// Reads the source again from its beginning and brings the database in line (what differs is
/// rewritten, what is the same is left), writing the run's evidence like any run.
///
/// # Errors
/// When the token, the settings, the source, the provider or the database stops it.
pub fn backfill(config: &Config) -> Result<sync::Stats, sync::SyncError> {
    let token = resolve_secret(&config.platform.token)
        .map_err(|e| sync::SyncError::Local(e.to_string()))?;
    build_syncer(config, &token)?.backfill()
}

/// Builds the sync loop from the configuration. Separate so a failure can be retried.
fn build_syncer(config: &Config, token: &str) -> Result<sync::Syncer, sync::SyncError> {
    let local = |m: String| sync::SyncError::Local(m);
    let (Some(embedding), Some(guard), Some(target), Some(sync_cfg)) = (
        config.embedding.clone(),
        config.guard.clone(),
        config.target.as_ref(),
        config.sync.clone(),
    ) else {
        return Err(local(
            "sync: target, embedding and guard are needed".to_owned(),
        ));
    };
    let dims = embedding.dimensions().unwrap_or(0);
    let fields: Vec<String> = guard
        .text_fields
        .iter()
        .chain(&guard.metadata_fields)
        .chain(guard.deny_if.iter().map(|d| &d.field))
        .cloned()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let secrets = std::env::var("VECTOR_WRITER_SECRET_DIR").ok();
    let target = target
        .open(secrets.as_deref())
        .map_err(sync::SyncError::Target)?;
    let kafka = sync_cfg
        .kafka
        .clone()
        .map(|k| kafka::KafkaSource::new(k, secrets.as_deref()))
        .transpose()
        .map_err(sync::SyncError::Platform)?;
    let syncer = sync::Syncer::new(
        sync::Platform {
            url: config.platform.url.clone(),
            token: token.to_owned(),
            workspace: config.platform.workspace.clone(),
        },
        sync_cfg,
        guard::Guard::new(guard).map_err(|e| local(e.0))?,
        embed::Embedder::new(embedding).map_err(|e| local(e.0))?,
        config.budget.clone(),
        target,
        fields,
        dims,
    )?;
    Ok(match kafka {
        Some(k) => syncer.with_kafka(k),
        None => syncer,
    })
}

/// Runs the sync until told to stop. A database or provider that is down, a stopped budget or a
/// platform that cannot be reached is logged and tried again after `poll_seconds`; it never ends
/// the process. A sweep for erased customers runs when its interval is up.
fn sync_thread(config: &Config, token: &str, status: &Status, stop: &AtomicBool) {
    let every = Duration::from_secs(config.poll_seconds);
    let sweep_every = config
        .sync
        .as_ref()
        .map_or(3600, |s| s.sweep_interval_seconds);
    let nap = |d: Duration| {
        let until = std::time::Instant::now() + d;
        while !stop.load(Ordering::SeqCst) && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    let mut syncer: Option<sync::Syncer> = None;
    let mut last_sweep = 0i64;
    while !stop.load(Ordering::SeqCst) {
        status.sync_runs.fetch_add(1, Ordering::Relaxed);
        if syncer.is_none() {
            match build_syncer(config, token) {
                Ok(s) => syncer = Some(s),
                Err(e) => {
                    status.sync_failures.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error = %e, "the sync cannot start; will try again");
                    nap(every);
                    continue;
                }
            }
        }
        if let Some(s) = syncer.as_mut() {
            let mut ok = true;
            let result = s.run_once();
            if let Ok(mut g) = status.snapshot.lock() {
                *g = s.snapshot();
            }
            match result {
                Ok(st) => {
                    status
                        .sync_upserted
                        .fetch_add(st.upserted, Ordering::Relaxed);
                    status.sync_removed.fetch_add(st.removed, Ordering::Relaxed);
                    if st.upserted + st.removed > 0 {
                        tracing::info!(
                            upserted = st.upserted,
                            removed = st.removed,
                            blocked = st.blocked,
                            malformed = st.malformed,
                            "synced"
                        );
                    }
                }
                Err(e) => {
                    ok = false;
                    tracing::warn!(error = %e, "the sync stopped; will try again");
                }
            }
            if ok && now() - last_sweep >= i64::try_from(sweep_every).unwrap_or(i64::MAX) {
                match s.sweep() {
                    Ok(n) => {
                        last_sweep = now();
                        status.sync_swept.fetch_add(n, Ordering::Relaxed);
                        if n > 0 {
                            tracing::info!(
                                removed = n,
                                "removed vectors of customers no longer eligible"
                            );
                        }
                    }
                    Err(e) => {
                        ok = false;
                        tracing::warn!(error = %e, "the sweep failed; will try again");
                    }
                }
            }
            if ok {
                status.sync_last_ok.store(now(), Ordering::Relaxed);
            } else {
                status.sync_failures.fetch_add(1, Ordering::Relaxed);
            }
        }
        nap(every);
    }
}

/// An agent builder whose `https://` calls verify TLS against the system's trust store. ureq
/// never uses native-tls unless given a connector: without one every `https://` call fails.
#[must_use]
pub fn http_builder() -> ureq::AgentBuilder {
    let builder = ureq::AgentBuilder::new();
    match native_tls::TlsConnector::new() {
        Ok(tls) => builder.tls_connector(std::sync::Arc::new(tls)),
        Err(_) => builder,
    }
}
