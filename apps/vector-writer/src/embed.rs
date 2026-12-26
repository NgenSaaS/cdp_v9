//! Embedding providers (E29-4): how text becomes a vector.
//!
//! Three ways, as the founder asked for both bringing your own vectors and calling an API:
//! - `provided`: the record already carries its vector; this only checks its size and values.
//! - `openai_compatible`: any server that speaks the `/v1/embeddings` shape (`OpenAI`, Azure's
//!   compatible route, `vLLM`, `Ollama`, Hugging Face text-embeddings-inference, `LiteLLM`).
//! - `cohere`: Cohere's v2 embed route.
//!
//! Texts go out in batches; a throttled or failing server (HTTP 429 or 5xx, or no answer) is
//! retried with a growing wait; every answer is checked for count, size and finite numbers. API
//! keys are `secret://` references and never appear in an error.
use crate::{ConfigError, resolve_secret_in};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

/// Which provider, and how to reach it.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, tag = "provider", rename_all = "snake_case")]
pub enum EmbedConfig {
    /// Vectors arrive with the records.
    Provided {
        /// The size every vector must have.
        dimensions: usize,
    },
    /// An `OpenAI`-shaped `/v1/embeddings` server.
    OpenaiCompatible {
        /// The full address of the embeddings route.
        url: String,
        model: String,
        /// A `secret://` reference; leave out for a server that needs none.
        api_key: Option<String>,
        /// Asked of the server (for models that can shorten) and checked on every answer.
        dimensions: Option<usize>,
        /// Texts per call, 1 to 2048 (Cohere: 1 to 96).
        #[serde(default = "batch")]
        batch_size: usize,
        /// Tries after the first, 0 to 8.
        #[serde(default = "retries")]
        max_retries: u32,
        /// Wait before the first retry; it doubles each time, up to a minute.
        #[serde(default = "base_ms")]
        retry_base_millis: u64,
        /// Seconds to wait for an answer, 1 to 300.
        #[serde(default = "timeout")]
        timeout_seconds: u64,
        /// Allow `http://` to a server that is not on this machine (a private network).
        #[serde(default)]
        allow_insecure_http: bool,
    },
    /// Cohere's v2 embed route.
    Cohere {
        #[serde(default = "cohere_url")]
        url: String,
        model: String,
        api_key: String,
        /// `search_document` (default) for stored text, `search_query` for queries.
        #[serde(default = "document")]
        input_type: String,
        dimensions: Option<usize>,
        /// Texts per call, 1 to 2048 (Cohere: 1 to 96).
        #[serde(default = "batch")]
        batch_size: usize,
        /// Tries after the first, 0 to 8.
        #[serde(default = "retries")]
        max_retries: u32,
        /// Wait before the first retry; it doubles each time, up to a minute.
        #[serde(default = "base_ms")]
        retry_base_millis: u64,
        /// Seconds to wait for an answer, 1 to 300.
        #[serde(default = "timeout")]
        timeout_seconds: u64,
        /// Allow `http://` to a server that is not on this machine (a private network).
        #[serde(default)]
        allow_insecure_http: bool,
    },
}

/// Settings every calling provider shares.
#[derive(Clone, Debug)]
pub struct Common {
    batch_size: usize,
    max_retries: u32,
    retry_base_millis: u64,
    timeout_seconds: u64,
    allow_insecure_http: bool,
}

fn cohere_url() -> String {
    "https://api.cohere.com/v2/embed".to_owned()
}
fn document() -> String {
    "search_document".to_owned()
}
fn batch() -> usize {
    64
}
fn retries() -> u32 {
    3
}
fn base_ms() -> u64 {
    500
}
fn timeout() -> u64 {
    60
}

/// Why embedding failed.
#[derive(Debug)]
pub enum EmbedError {
    /// The provider said no and retrying will not help (bad key, bad request).
    Refused(String),
    /// Out of tries: the provider stayed unreachable, throttled or failing.
    Unavailable(String),
    /// The provider answered with something unusable (wrong count, size or numbers).
    Bad(String),
}

impl std::fmt::Display for EmbedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(m) | Self::Unavailable(m) | Self::Bad(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for EmbedError {}

impl EmbedConfig {
    /// Checks the settings without reaching anything.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        let bad = |m: &str| Err(ConfigError(format!("embedding: {m}")));
        match self {
            Self::Provided { dimensions } => {
                if !(1..=65_536).contains(dimensions) {
                    return bad("dimensions: 1 to 65536");
                }
            }
            Self::OpenaiCompatible {
                url,
                model,
                api_key,
                dimensions,
                ..
            } => {
                check_call(url, model, &self.common(), *dimensions, 2048)?;
                if let Some(k) = api_key
                    && !k.starts_with("secret://")
                {
                    return bad("api_key: must be a secret:// reference, never the key itself");
                }
            }
            Self::Cohere {
                url,
                model,
                api_key,
                input_type,
                dimensions,
                ..
            } => {
                check_call(url, model, &self.common(), *dimensions, 96)?;
                if !api_key.starts_with("secret://") {
                    return bad("api_key: must be a secret:// reference, never the key itself");
                }
                if !matches!(
                    input_type.as_str(),
                    "search_document" | "search_query" | "classification" | "clustering"
                ) {
                    return bad(
                        "input_type: search_document, search_query, classification or clustering",
                    );
                }
            }
        }
        Ok(())
    }

    fn common(&self) -> Common {
        match self {
            Self::Provided { .. } => Common {
                batch_size: 1,
                max_retries: 0,
                retry_base_millis: 0,
                timeout_seconds: 1,
                allow_insecure_http: false,
            },
            Self::OpenaiCompatible {
                batch_size,
                max_retries,
                retry_base_millis,
                timeout_seconds,
                allow_insecure_http,
                ..
            }
            | Self::Cohere {
                batch_size,
                max_retries,
                retry_base_millis,
                timeout_seconds,
                allow_insecure_http,
                ..
            } => Common {
                batch_size: *batch_size,
                max_retries: *max_retries,
                retry_base_millis: *retry_base_millis,
                timeout_seconds: *timeout_seconds,
                allow_insecure_http: *allow_insecure_http,
            },
        }
    }

    /// The vector size every answer must have, when it is known up front.
    #[must_use]
    pub fn dimensions(&self) -> Option<usize> {
        match self {
            Self::Provided { dimensions } => Some(*dimensions),
            Self::OpenaiCompatible { dimensions, .. } | Self::Cohere { dimensions, .. } => {
                *dimensions
            }
        }
    }
}

fn check_call(
    url: &str,
    model: &str,
    c: &Common,
    dimensions: Option<usize>,
    max_batch: usize,
) -> Result<(), ConfigError> {
    let bad = |m: String| Err(ConfigError(format!("embedding: {m}")));
    let local = url.starts_with("http://127.0.0.1") || url.starts_with("http://localhost");
    if !(url.starts_with("https://")
        || local
        || (url.starts_with("http://") && c.allow_insecure_http))
    {
        return bad(
            "url: must start with https:// (http:// only for this machine, or with allow_insecure_http)"
                .to_owned(),
        );
    }
    if model.trim().is_empty() || model.len() > 200 {
        return bad("model: a model name".to_owned());
    }
    if !(1..=max_batch).contains(&c.batch_size) {
        return bad(format!("batch_size: 1 to {max_batch}"));
    }
    if c.max_retries > 8 {
        return bad("max_retries: 0 to 8".to_owned());
    }
    if !(1..=300).contains(&c.timeout_seconds) {
        return bad("timeout_seconds: 1 to 300".to_owned());
    }
    if c.retry_base_millis > 60_000 {
        return bad("retry_base_millis: at most 60000".to_owned());
    }
    if let Some(d) = dimensions
        && !(1..=65_536).contains(&d)
    {
        return bad("dimensions: 1 to 65536".to_owned());
    }
    Ok(())
}

/// A provider ready to use, with its key read.
pub struct Embedder {
    config: EmbedConfig,
    key: Option<String>,
    agent: ureq::Agent,
}

impl Embedder {
    /// Checks the settings and reads the key.
    ///
    /// # Errors
    /// When a setting is wrong or the key's secret has no value.
    pub fn new(config: EmbedConfig) -> Result<Self, ConfigError> {
        Self::new_in(
            config,
            std::env::var("VECTOR_WRITER_SECRET_DIR").ok().as_deref(),
        )
    }

    /// As [`Embedder::new`], with the directory for `secret://file/` references given.
    ///
    /// # Errors
    /// As [`Embedder::new`].
    pub fn new_in(config: EmbedConfig, dir: Option<&str>) -> Result<Self, ConfigError> {
        config.check()?;
        let resolve = |r: &str| resolve_secret_in(r, dir);
        let key = match &config {
            EmbedConfig::Provided { .. } => None,
            EmbedConfig::OpenaiCompatible { api_key, .. } => {
                api_key.as_deref().map(resolve).transpose()?
            }
            EmbedConfig::Cohere { api_key, .. } => Some(resolve(api_key)?),
        };
        let secs = config.common().timeout_seconds;
        let agent = ureq::AgentBuilder::new()
            .timeout(Duration::from_secs(secs))
            .redirects(0)
            .build();
        Ok(Self { config, key, agent })
    }

    /// Texts sent per call.
    #[must_use]
    pub fn batch_size(&self) -> usize {
        self.config.common().batch_size
    }

    /// Whether this provider calls out (false when vectors are brought along).
    #[must_use]
    pub fn calls_out(&self) -> bool {
        !matches!(self.config, EmbedConfig::Provided { .. })
    }

    /// Checks a vector that came with a record.
    ///
    /// # Errors
    /// When its size is not the configured one, or it holds a value that is not a finite number.
    pub fn check_vector(&self, v: &[f32]) -> Result<(), EmbedError> {
        check_vector(v, self.config.dimensions())
    }

    /// Turns texts into vectors, in the same order.
    ///
    /// # Errors
    /// [`EmbedError::Refused`] when the provider refuses, [`EmbedError::Unavailable`] when it
    /// stays down after the retries, [`EmbedError::Bad`] when its answer cannot be used, and
    /// `Refused` when the provider is `provided` (nothing to call).
    pub fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, EmbedError> {
        if !self.calls_out() {
            return Err(EmbedError::Refused(
                "provider `provided` does not embed: records must carry their vectors".to_owned(),
            ));
        }
        let common = self.config.common();
        let size = common.batch_size;
        let mut out = Vec::with_capacity(texts.len());
        for chunk in texts.chunks(size) {
            let got = self.call_with_retries(chunk, &common)?;
            if got.len() != chunk.len() {
                return Err(EmbedError::Bad(format!(
                    "the provider returned {} vectors for {} texts",
                    got.len(),
                    chunk.len()
                )));
            }
            for v in &got {
                check_vector(v, self.config.dimensions())?;
            }
            // Within one run every vector must be the same size, even when none was configured.
            if let (Some(first), Some(prev)) = (got.first(), out.first())
                && first.len() != Vec::<f32>::len(prev)
            {
                return Err(EmbedError::Bad(
                    "the provider changed the vector size between batches".to_owned(),
                ));
            }
            out.extend(got);
        }
        Ok(out)
    }

    fn call_with_retries(&self, texts: &[String], c: &Common) -> Result<Vec<Vec<f32>>, EmbedError> {
        let mut wait = Duration::from_millis(c.retry_base_millis);
        let mut last = String::new();
        for attempt in 0..=c.max_retries {
            if attempt > 0 {
                std::thread::sleep(wait);
                wait = (wait * 2).min(Duration::from_secs(60));
            }
            match self.call_once(texts) {
                Ok(v) => return Ok(v),
                Err(Step::Retry(why, hint)) => {
                    last = why;
                    // A provider that says how long to wait is believed, up to a minute.
                    if let Some(hint) = hint {
                        wait = wait.max(hint.min(Duration::from_secs(60)));
                    }
                }
                Err(Step::Stop(e)) => return Err(e),
            }
        }
        Err(EmbedError::Unavailable(format!(
            "the provider did not answer after {} tries: {last}",
            c.max_retries + 1
        )))
    }

    fn call_once(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, Step> {
        let (url, body) = match &self.config {
            EmbedConfig::Provided { .. } => unreachable!("checked in embed"),
            EmbedConfig::OpenaiCompatible {
                url,
                model,
                dimensions,
                ..
            } => {
                let mut b = json!({"model": model, "input": texts, "encoding_format": "float"});
                if let Some(d) = dimensions {
                    b["dimensions"] = json!(d);
                }
                (url, b)
            }
            EmbedConfig::Cohere {
                url,
                model,
                input_type,
                dimensions,
                ..
            } => {
                let mut b = json!({
                    "model": model, "texts": texts, "input_type": input_type,
                    "embedding_types": ["float"],
                });
                if let Some(d) = dimensions {
                    b["output_dimension"] = json!(d);
                }
                (url, b)
            }
        };
        let mut req = self.agent.post(url).set("Content-Type", "application/json");
        if let Some(k) = &self.key {
            req = req.set("Authorization", &format!("Bearer {k}"));
        }
        let resp = match req.send_string(&body.to_string()) {
            Ok(r) => r,
            Err(ureq::Error::Status(code, r)) => {
                // `Retry-After` in whole seconds; a date form is not read.
                let hint = r
                    .header("Retry-After")
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .map(Duration::from_secs);
                let detail = r.into_string().unwrap_or_default();
                let detail: String = detail.chars().take(200).collect();
                let msg = format!("HTTP {code}: {detail}");
                return Err(if code == 429 || code >= 500 {
                    Step::Retry(msg, hint)
                } else {
                    Step::Stop(EmbedError::Refused(msg))
                });
            }
            Err(ureq::Error::Transport(t)) => {
                return Err(Step::Retry(
                    format!("cannot reach the provider: {}", t.kind()),
                    None,
                ));
            }
        };
        let text = resp
            .into_string()
            .map_err(|_| Step::Retry("the answer was cut off".to_owned(), None))?;
        let value: Value = serde_json::from_str(&text)
            .map_err(|_| Step::Stop(EmbedError::Bad("the answer is not JSON".to_owned())))?;
        parse_answer(&self.config, &value).map_err(Step::Stop)
    }
}

enum Step {
    /// Try again; the second part is how long the provider asked us to wait, if it did.
    Retry(String, Option<Duration>),
    Stop(EmbedError),
}

fn check_vector(v: &[f32], dims: Option<usize>) -> Result<(), EmbedError> {
    if v.is_empty() {
        return Err(EmbedError::Bad("a vector is empty".to_owned()));
    }
    if let Some(d) = dims
        && v.len() != d
    {
        return Err(EmbedError::Bad(format!(
            "a vector has {} values, expected {d}",
            v.len()
        )));
    }
    if v.iter().any(|x| !x.is_finite()) {
        return Err(EmbedError::Bad(
            "a vector holds a value that is not a finite number".to_owned(),
        ));
    }
    Ok(())
}

// A value too large for f32 becomes infinite and is then refused by `check_vector`.
#[allow(clippy::cast_possible_truncation)]
fn floats(v: &Value) -> Option<Vec<f32>> {
    v.as_array()?
        .iter()
        .map(|x| x.as_f64().map(|f| f as f32))
        .collect()
}

fn parse_answer(config: &EmbedConfig, v: &Value) -> Result<Vec<Vec<f32>>, EmbedError> {
    let bad = || EmbedError::Bad("the answer is not in the expected shape".to_owned());
    match config {
        EmbedConfig::Provided { .. } => Err(bad()),
        EmbedConfig::OpenaiCompatible { .. } => {
            let data = v.get("data").and_then(Value::as_array).ok_or_else(bad)?;
            let mut rows: Vec<(usize, Vec<f32>)> = Vec::with_capacity(data.len());
            for (pos, item) in data.iter().enumerate() {
                let index = item
                    .get("index")
                    .and_then(Value::as_u64)
                    .and_then(|i| usize::try_from(i).ok())
                    .unwrap_or(pos);
                rows.push((
                    index,
                    floats(item.get("embedding").ok_or_else(bad)?).ok_or_else(bad)?,
                ));
            }
            rows.sort_by_key(|r| r.0);
            Ok(rows.into_iter().map(|r| r.1).collect())
        }
        EmbedConfig::Cohere { .. } => {
            let rows = v
                .pointer("/embeddings/float")
                .and_then(Value::as_array)
                .ok_or_else(bad)?;
            rows.iter().map(|r| floats(r).ok_or_else(bad)).collect()
        }
    }
}
