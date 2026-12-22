//! Spend and rate guardrails (E29-6): how much embedding a workspace may use, and when to stop
//! calling a provider that keeps failing.
//!
//! Three protections, each optional except the breaker:
//! - daily caps on requests and tokens (days are UTC; a new day starts a new count),
//! - a per-minute cap on requests,
//! - a circuit breaker: after a run of failures it opens and refuses calls for a while, then lets
//!   one probe through; a success closes it, a failure opens it again.
//!
//! Tokens are an estimate (one per four characters, rounded up) because providers count their
//! own way; the caps are a safety net on cost, not an invoice. The clock is passed in, so the
//! rules can be tested without waiting. The state can be saved and restored so a restart does not
//! reset the day's count.
use crate::{ConfigError, embed::EmbedError, embed::Embedder};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

/// The limits.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    /// Embedding calls per UTC day; no cap when left out.
    pub daily_requests: Option<u64>,
    /// Estimated tokens per UTC day; no cap when left out.
    pub daily_tokens: Option<u64>,
    /// Embedding calls per minute; no cap when left out.
    pub requests_per_minute: Option<u32>,
    /// Failures in a row that open the breaker, 1 to 100.
    #[serde(default = "failures")]
    pub breaker_failures: u32,
    /// Seconds the breaker stays open before one probe, 1 to 86400.
    #[serde(default = "open_secs")]
    pub breaker_open_seconds: u64,
}

fn failures() -> u32 {
    5
}
fn open_secs() -> u64 {
    60
}

impl BudgetConfig {
    /// Checks the limits.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        let bad = |m: &str| Err(ConfigError(format!("budget: {m}")));
        if self.daily_requests == Some(0)
            || self.daily_tokens == Some(0)
            || self.requests_per_minute == Some(0)
        {
            return bad("a cap of 0 would stop everything; leave it out for no cap");
        }
        if !(1..=100).contains(&self.breaker_failures) {
            return bad("breaker_failures: 1 to 100");
        }
        if !(1..=86_400).contains(&self.breaker_open_seconds) {
            return bad("breaker_open_seconds: 1 to 86400");
        }
        Ok(())
    }
}

/// Why a call was not allowed. Each says when to try again where that is known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    DailyRequests,
    DailyTokens,
    /// The per-minute cap; try again in this many seconds.
    RateLimited(u64),
    /// The breaker is open; try again in this many seconds.
    BreakerOpen(u64),
}

impl std::fmt::Display for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DailyRequests => f.write_str("the daily request cap is reached"),
            Self::DailyTokens => f.write_str("the daily token cap is reached"),
            Self::RateLimited(s) => {
                write!(f, "the per-minute request cap is reached; retry in {s}s")
            }
            Self::BreakerOpen(s) => write!(f, "the provider keeps failing; retry in {s}s"),
        }
    }
}

impl std::error::Error for Stop {}

/// What is saved between runs.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct State {
    /// The UTC day (seconds since the epoch divided by 86400) the counts belong to.
    pub day: u64,
    pub requests: u64,
    pub tokens: u64,
    /// Start (epoch seconds) of the minute window and its request count.
    pub minute_start: u64,
    pub minute_requests: u32,
    pub consecutive_failures: u32,
    /// Epoch second until which the breaker is open; 0 when closed.
    pub open_until: u64,
}

/// The guard.
pub struct Budget {
    config: BudgetConfig,
    state: State,
    /// How many calls were refused, by kind, since this process began.
    pub refused: [u64; 4],
}

impl Budget {
    /// Checks the limits and starts counting, from `state` when restoring.
    ///
    /// # Errors
    /// When the limits are not valid.
    pub fn new(config: BudgetConfig, state: Option<State>) -> Result<Self, ConfigError> {
        config.check()?;
        Ok(Self {
            config,
            state: state.unwrap_or_default(),
            refused: [0; 4],
        })
    }

    /// The limits, for display.
    #[must_use]
    pub fn limits(&self) -> &BudgetConfig {
        &self.config
    }

    /// The part to save.
    #[must_use]
    pub fn state(&self) -> &State {
        &self.state
    }

    /// Asks to make `requests` calls using about `tokens`. Counts them only when allowed.
    ///
    /// # Errors
    /// The first rule that says no: the breaker, the daily caps, then the minute cap.
    pub fn admit(&mut self, now: u64, requests: u64, tokens: u64) -> Result<(), Stop> {
        let day = now / 86_400;
        if self.state.day != day {
            self.state.day = day;
            self.state.requests = 0;
            self.state.tokens = 0;
        }
        if now.saturating_sub(self.state.minute_start) >= 60 {
            self.state.minute_start = now;
            self.state.minute_requests = 0;
        }
        let stop = self.verdict(now, requests, tokens);
        if let Err(s) = stop {
            let i = match s {
                Stop::DailyRequests => 0,
                Stop::DailyTokens => 1,
                Stop::RateLimited(_) => 2,
                Stop::BreakerOpen(_) => 3,
            };
            self.refused[i] += 1;
            return Err(s);
        }
        self.state.requests += requests;
        self.state.tokens += tokens;
        self.state.minute_requests = self
            .state
            .minute_requests
            .saturating_add(u32::try_from(requests).unwrap_or(u32::MAX));
        Ok(())
    }

    fn verdict(&self, now: u64, requests: u64, tokens: u64) -> Result<(), Stop> {
        let s = &self.state;
        // Open: refuse until the time is up; then the next call is the probe.
        if s.open_until > now {
            return Err(Stop::BreakerOpen(s.open_until - now));
        }
        if let Some(cap) = self.config.daily_requests
            && s.requests + requests > cap
        {
            return Err(Stop::DailyRequests);
        }
        if let Some(cap) = self.config.daily_tokens
            && s.tokens + tokens > cap
        {
            return Err(Stop::DailyTokens);
        }
        if let Some(cap) = self.config.requests_per_minute
            && u64::from(s.minute_requests) + requests > u64::from(cap)
        {
            return Err(Stop::RateLimited(
                (s.minute_start + 60).saturating_sub(now).max(1),
            ));
        }
        Ok(())
    }

    /// The call worked: the breaker closes.
    pub fn record_success(&mut self) {
        self.state.consecutive_failures = 0;
        self.state.open_until = 0;
    }

    /// The call failed: enough in a row open the breaker; a failed probe opens it again.
    pub fn record_failure(&mut self, now: u64) {
        self.state.consecutive_failures = self.state.consecutive_failures.saturating_add(1);
        if self.state.consecutive_failures >= self.config.breaker_failures {
            self.state.open_until = now + self.config.breaker_open_seconds;
        }
    }

    /// Prometheus text for the service's metrics.
    #[must_use]
    pub fn metrics(&self, now: u64) -> String {
        let s = &self.state;
        let open = u8::from(s.open_until > now);
        format!(
            "# TYPE vector_writer_embed_requests_today gauge\nvector_writer_embed_requests_today {}\n\
             # TYPE vector_writer_embed_tokens_today gauge\nvector_writer_embed_tokens_today {}\n\
             # TYPE vector_writer_breaker_open gauge\nvector_writer_breaker_open {open}\n\
             # TYPE vector_writer_embed_refused_total counter\n\
             vector_writer_embed_refused_total{{why=\"daily_requests\"}} {}\n\
             vector_writer_embed_refused_total{{why=\"daily_tokens\"}} {}\n\
             vector_writer_embed_refused_total{{why=\"rate\"}} {}\n\
             vector_writer_embed_refused_total{{why=\"breaker\"}} {}\n",
            s.requests,
            s.tokens,
            self.refused[0],
            self.refused[1],
            self.refused[2],
            self.refused[3],
        )
    }
}

/// About one token per four characters, rounded up.
#[must_use]
pub fn estimate_tokens(texts: &[String]) -> u64 {
    texts
        .iter()
        .map(|t| (t.chars().count() as u64).div_ceil(4))
        .sum()
}

/// Why an embedding through the budget did not happen.
#[derive(Debug)]
pub enum Refused {
    /// The budget said no; nothing was sent.
    Budget(Stop),
    /// The provider was called and failed.
    Provider(EmbedError),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Budget(s) => s.fmt(f),
            Self::Provider(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for Refused {}

fn clock() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Embeds `texts` if the budget allows, counting the calls and feeding the breaker.
///
/// # Errors
/// [`Refused::Budget`] when a cap or the breaker says no (nothing is sent), or
/// [`Refused::Provider`] when the provider fails (counted toward the breaker).
pub fn embed_within(
    budget: &mut Budget,
    embedder: &Embedder,
    texts: &[String],
) -> Result<Vec<Vec<f32>>, Refused> {
    let now = clock();
    let calls = (texts.len() as u64)
        .div_ceil(embedder.batch_size() as u64)
        .max(1);
    budget
        .admit(now, calls, estimate_tokens(texts))
        .map_err(Refused::Budget)?;
    match embedder.embed(texts) {
        Ok(v) => {
            budget.record_success();
            Ok(v)
        }
        Err(e) => {
            budget.record_failure(clock());
            Err(Refused::Provider(e))
        }
    }
}
