//! REST API source runtime (E5-9).
//!
//! A run pages through the endpoint, stages every record as one JSON line in a
//! local file, and hands that file to the JSON reader. Staging first means the
//! cursor is known before anything is written, and a failed call never leaves
//! half a page in the pipeline.
//!
//! ```yaml
//! source:
//!   connector: api
//!   config:
//!     url: https://api.example.com/v1/orders
//!     auth: { type: bearer, token: secret://orders-token }
//!     records: data.items            # where the array is; default: the body
//!     pagination: { type: cursor, param: cursor, next: meta.next, size_param: limit, size: 200 }
//!     incremental: { column: updated_at, param: updated_since }
//!     rate_limit: { requests_per_second: 5 }
//! ```
//!
//! Authentication: `api_key` (`in: header|query`, `name`, `value`), `bearer`
//! (`token`), `basic` (`username`, `password`) and `oauth2` (client
//! credentials: `token_url`, `client_id`, `client_secret`, `scope`).
//! Pagination: `page`, `offset`, `cursor` and `link`. Throttled (429) and
//! failed (5xx, network) calls are retried with back-off. Credentials only go
//! over https (or to a loopback address).
//! Diagnostics name the host and the HTTP status, never the URL's query, the
//! credentials or the response body.

use platform_core::Diagnostic;
use serde_json::Value;
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};

const CONFIG: &str = "PLAT-API-001";
const HTTP: &str = "PLAT-API-002";
const BODY: &str = "PLAT-API-003";
const AUTH: &str = "PLAT-API-004";
const LIMIT: &str = "PLAT-API-005";

fn fail(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(format!("spec.source.config.{path}"), message).with_code(code)
}

/// What a run read.
#[derive(Debug)]
pub struct Staged {
    /// JSON Lines file holding every record.
    pub path: PathBuf,
    pub rows: u64,
    pub requests: u32,
    /// The largest value of the incremental column seen.
    pub cursor: Option<String>,
}

/// The value at a dot path (`data.items`).
fn at<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.')
        .filter(|p| !p.is_empty())
        .try_fold(value, |v, key| v.get(key))
}

fn text(config: &Value, key: &str) -> Option<String> {
    config.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn number(config: &Value, key: &str, default: u64) -> Result<u64, Diagnostic> {
    match config.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(v) => v
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(|| fail(CONFIG, key, "must be a positive whole number")),
    }
}

fn host(url: &str) -> &str {
    url.split("://")
        .nth(1)
        .unwrap_or_default()
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .rsplit('@')
        .next()
        .unwrap_or_default()
}

fn check_transport(url: &str, path: &str) -> Result<(), Diagnostic> {
    let name = host(url).split(':').next().unwrap_or_default();
    if url.starts_with("https://")
        || matches!(name, "localhost" | "127.0.0.1" | "[::1]")
        || std::env::var("CDP_ALLOW_INSECURE_TLS").as_deref() == Ok("1")
    {
        Ok(())
    } else {
        Err(fail(
            "PLAT-TLS-001",
            path,
            format!("an API source must use https: {name}"),
        ))
    }
}

/// How to attach credentials to a call.
enum Auth {
    None,
    Header(String, String),
    Query(String, String),
    Basic(String),
    Oauth2(Box<OAuth>),
}

struct OAuth {
    url: String,
    id: String,
    secret: String,
    scope: Option<String>,
    token: Option<String>,
}

fn auth_from(config: &Value) -> Result<Auth, Diagnostic> {
    let Some(auth) = config.get("auth").filter(|a| !a.is_null()) else {
        return Ok(Auth::None);
    };
    let need =
        |key: &str| text(auth, key).ok_or_else(|| fail(CONFIG, &format!("auth.{key}"), "required"));
    Ok(match auth.get("type").and_then(Value::as_str) {
        Some("api_key") => {
            let name = need("name")?;
            let value = need("value")?;
            match auth.get("in").and_then(Value::as_str).unwrap_or("header") {
                "header" => Auth::Header(name, value),
                "query" => Auth::Query(name, value),
                _ => return Err(fail(CONFIG, "auth.in", "use header or query")),
            }
        }
        Some("bearer") => {
            Auth::Header("Authorization".into(), format!("Bearer {}", need("token")?))
        }
        Some("basic") => {
            let pair = format!("{}:{}", need("username")?, need("password")?);
            Auth::Basic(base64_encode(pair.as_bytes()))
        }
        Some("oauth2") => Auth::Oauth2(Box::new(OAuth {
            url: need("token_url")?,
            id: need("client_id")?,
            secret: need("client_secret")?,
            scope: text(auth, "scope"),
            token: None,
        })),
        _ => {
            return Err(fail(
                CONFIG,
                "auth.type",
                "use api_key, bearer, basic or oauth2",
            ));
        }
    })
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

struct Client {
    agent: ureq::Agent,
    auth: Auth,
    headers: Vec<(String, String)>,
    interval: Duration,
    last: Option<Instant>,
    attempts: u64,
    requests: u32,
    wait_cap: Duration,
}

impl Client {
    fn pace(&mut self) {
        if let Some(last) = self.last {
            let elapsed = last.elapsed();
            if let Some(left) = self.interval.checked_sub(elapsed) {
                std::thread::sleep(left);
            }
        }
        self.last = Some(Instant::now());
    }

    fn token(&mut self) -> Result<(), Diagnostic> {
        let Auth::Oauth2(oauth) = &mut self.auth else {
            return Ok(());
        };
        check_transport(&oauth.url, "auth.token_url")?;
        let mut form = vec![
            ("grant_type", "client_credentials"),
            ("client_id", oauth.id.as_str()),
            ("client_secret", oauth.secret.as_str()),
        ];
        if let Some(scope) = &oauth.scope {
            form.push(("scope", scope));
        }
        let reply = self
            .agent
            .post(&oauth.url)
            .send_form(&form)
            .map_err(|e| match e {
                ureq::Error::Status(status, _) => fail(
                    AUTH,
                    "auth.token_url",
                    format!("the token endpoint refused the client (HTTP {status})"),
                ),
                ureq::Error::Transport(t) => fail(
                    AUTH,
                    "auth.token_url",
                    format!("cannot reach the token endpoint: {}", t.kind()),
                ),
            })?;
        let body = read_json(reply)
            .map_err(|_| fail(AUTH, "auth.token_url", "the token endpoint sent no JSON"))?;
        oauth.token = body
            .get("access_token")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if oauth.token.is_none() {
            return Err(fail(
                AUTH,
                "auth.token_url",
                "the reply has no access_token",
            ));
        }
        Ok(())
    }

    fn request(&self, url: &str, query: &[(String, String)]) -> ureq::Request {
        let mut request = self.agent.get(url).set("Accept", "application/json");
        for (k, v) in &self.headers {
            request = request.set(k, v);
        }
        for (k, v) in query {
            request = request.query(k, v);
        }
        match &self.auth {
            Auth::None => request,
            Auth::Header(k, v) => request.set(k, v),
            Auth::Query(k, v) => request.query(k, v),
            Auth::Basic(token) => request.set("Authorization", &format!("Basic {token}")),
            Auth::Oauth2(o) => request.set(
                "Authorization",
                &format!("Bearer {}", o.token.as_deref().unwrap_or_default()),
            ),
        }
    }

    /// One page: the parsed body and the `Link: rel="next"` target.
    fn get(
        &mut self,
        url: &str,
        query: &[(String, String)],
    ) -> Result<(Value, Option<String>), Diagnostic> {
        if matches!(&self.auth, Auth::Oauth2(o) if o.token.is_none()) {
            self.token()?;
        }
        let mut refreshed = false;
        let mut attempt = 0;
        loop {
            self.pace();
            self.requests += 1;
            match self.request(url, query).call() {
                Ok(response) => {
                    let next = response.header("Link").and_then(link_next);
                    let body = read_json(response).map_err(|_| {
                        fail(BODY, "url", "the response is not JSON or is over 256 MiB")
                    })?;
                    return Ok((body, next));
                }
                Err(ureq::Error::Status(401, _))
                    if matches!(self.auth, Auth::Oauth2(_)) && !refreshed =>
                {
                    refreshed = true;
                    self.token()?;
                }
                Err(ureq::Error::Status(status @ (429 | 500..=599), response))
                    if attempt < self.attempts =>
                {
                    attempt += 1;
                    let asked = response
                        .header("Retry-After")
                        .and_then(|v| v.trim().parse::<u64>().ok())
                        .map(Duration::from_secs);
                    let back_off = Duration::from_millis(100 * (1 << attempt.min(8)));
                    let wait = if status == 429 {
                        asked.unwrap_or(back_off)
                    } else {
                        back_off
                    };
                    std::thread::sleep(wait.min(self.wait_cap));
                }
                Err(ureq::Error::Transport(_)) if attempt < self.attempts => {
                    attempt += 1;
                    std::thread::sleep(
                        Duration::from_millis(100 * (1 << attempt.min(8))).min(self.wait_cap),
                    );
                }
                Err(ureq::Error::Status(status, _)) => {
                    return Err(fail(
                        if matches!(status, 401 | 403) {
                            AUTH
                        } else {
                            HTTP
                        },
                        "url",
                        format!("{} answered HTTP {status}", host(url)),
                    ));
                }
                Err(ureq::Error::Transport(t)) => {
                    return Err(fail(
                        HTTP,
                        "url",
                        format!("cannot reach {}: {}", host(url), t.kind()),
                    ));
                }
            }
        }
    }
}

fn read_json(response: ureq::Response) -> Result<Value, serde_json::Error> {
    use std::io::Read as _;
    serde_json::from_reader(response.into_reader().take(256 * 1024 * 1024))
}

/// The `rel="next"` target of a `Link` header.
fn link_next(header: &str) -> Option<String> {
    header.split(',').find_map(|part| {
        let (target, rel) = part.split_once(';')?;
        rel.contains("rel=\"next\"").then(|| {
            target
                .trim()
                .trim_start_matches('<')
                .trim_end_matches('>')
                .to_owned()
        })
    })
}

enum Paging {
    Single,
    Page {
        param: String,
        next: u64,
        size: Option<(String, u64)>,
    },
    Offset {
        param: String,
        next: u64,
        size: (String, u64),
    },
    Cursor {
        param: String,
        path: String,
        token: Option<String>,
        size: Option<(String, u64)>,
    },
    Link {
        path: Option<String>,
    },
}

fn size_of(p: &Value) -> Result<Option<(String, u64)>, Diagnostic> {
    match text(p, "size_param") {
        Some(name) => Ok(Some((name, number(p, "size", 100)?))),
        None => Ok(None),
    }
}

fn paging_from(config: &Value) -> Result<Paging, Diagnostic> {
    let Some(p) = config.get("pagination").filter(|p| !p.is_null()) else {
        return Ok(Paging::Single);
    };
    Ok(match p.get("type").and_then(Value::as_str) {
        Some("page") => Paging::Page {
            param: text(p, "param").unwrap_or_else(|| "page".into()),
            next: p.get("start").and_then(Value::as_u64).unwrap_or(1),
            size: size_of(p)?,
        },
        Some("offset") => Paging::Offset {
            param: text(p, "param").unwrap_or_else(|| "offset".into()),
            next: 0,
            size: size_of(p)?.ok_or_else(|| {
                fail(
                    CONFIG,
                    "pagination.size_param",
                    "offset paging needs a page size",
                )
            })?,
        },
        Some("cursor") => Paging::Cursor {
            param: text(p, "param").unwrap_or_else(|| "cursor".into()),
            path: text(p, "next").ok_or_else(|| {
                fail(
                    CONFIG,
                    "pagination.next",
                    "name the response field with the next cursor",
                )
            })?,
            token: None,
            size: size_of(p)?,
        },
        Some("link") => Paging::Link {
            path: text(p, "next"),
        },
        _ => {
            return Err(fail(
                CONFIG,
                "pagination.type",
                "use page, offset, cursor or link",
            ));
        }
    })
}

/// The request parameters for the next page, or `None` when the feed is read.
struct Walk {
    paging: Paging,
    url: String,
    first: bool,
}

impl Walk {
    fn query(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        match &self.paging {
            Paging::Page { param, next, size } => {
                out.push((param.clone(), next.to_string()));
                out.extend(size.iter().map(|(n, s)| (n.clone(), s.to_string())));
            }
            Paging::Offset { param, next, size } => {
                out.push((param.clone(), next.to_string()));
                out.push((size.0.clone(), size.1.to_string()));
            }
            Paging::Cursor {
                param, token, size, ..
            } => {
                out.extend(token.iter().map(|t| (param.clone(), t.clone())));
                out.extend(size.iter().map(|(n, s)| (n.clone(), s.to_string())));
            }
            Paging::Single | Paging::Link { .. } => {}
        }
        out
    }

    /// Advances past a page of `count` records; false when it was the last.
    fn advance(&mut self, body: &Value, header_next: Option<String>, count: u64) -> bool {
        self.first = false;
        match &mut self.paging {
            Paging::Single => false,
            Paging::Page { next, size, .. } => {
                *next += 1;
                count > 0 && size.as_ref().is_none_or(|(_, s)| count >= *s)
            }
            Paging::Offset { next, size, .. } => {
                *next += count;
                count > 0 && count >= size.1
            }
            Paging::Cursor { path, token, .. } => {
                *token = at(body, path)
                    .and_then(|v| {
                        v.as_str()
                            .map(str::to_owned)
                            .or_else(|| v.as_u64().map(|n| n.to_string()))
                    })
                    .filter(|t| !t.is_empty());
                token.is_some()
            }
            Paging::Link { path } => {
                let target = path
                    .as_deref()
                    .and_then(|p| at(body, p))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .or(header_next)
                    .filter(|t| !t.is_empty());
                match target {
                    Some(t) => {
                        self.url = absolute(&self.url, &t);
                        true
                    }
                    None => false,
                }
            }
        }
    }
}

fn absolute(base: &str, target: &str) -> String {
    if target.contains("://") {
        return target.to_owned();
    }
    let root = base.find("://").map_or(0, |i| i + 3);
    let origin_end = base[root..].find('/').map_or(base.len(), |i| root + i);
    format!(
        "{}{}",
        &base[..origin_end],
        if target.starts_with('/') {
            target.to_owned()
        } else {
            format!("/{target}")
        }
    )
}

/// The incremental window as query parameters.
/// Query parameters, and the incremental column if there is one.
type Window = (Vec<(String, String)>, Option<String>);

fn window(config: &Value) -> Result<Window, Diagnostic> {
    let Some(inc) = config.get("incremental").filter(|i| !i.is_null()) else {
        return Ok((Vec::new(), None));
    };
    let column =
        text(inc, "column").ok_or_else(|| fail(CONFIG, "incremental.column", "required"))?;
    let param = text(inc, "param").ok_or_else(|| {
        fail(
            CONFIG,
            "incremental.param",
            "name the query parameter that takes the cursor",
        )
    })?;
    let (from, to) = crate::files::range(inc)?;
    let after = inc
        .get("after")
        .filter(|v| !v.is_null())
        .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned));
    let mut out = Vec::new();
    let start = match (&after, from) {
        (Some(a), _) => Some(lookback(a, inc.get("lookback"))?),
        (None, f) => f,
    };
    out.extend(start.map(|s| (param, s)));
    if let (Some(to), Some(name)) = (to, text(inc, "to_param")) {
        out.push((name, to));
    }
    Ok((out, Some(column)))
}

fn lookback(after: &str, window: Option<&Value>) -> Result<String, Diagnostic> {
    let bad = || {
        fail(
            CONFIG,
            "incremental.lookback",
            "use a number, or '<n> seconds|minutes|hours|days'",
        )
    };
    match window {
        None | Some(Value::Null) => Ok(after.to_owned()),
        Some(Value::Number(n)) => {
            let value = after.parse::<f64>().map_err(|_| bad())?;
            Ok((value - n.as_f64().unwrap_or(0.0)).to_string())
        }
        Some(Value::String(text)) => {
            let mut parts = text.split_whitespace();
            let amount: i64 = parts.next().and_then(|n| n.parse().ok()).ok_or_else(bad)?;
            let seconds = match parts.next().map(|u| u.trim_end_matches('s')) {
                Some("second") => 1,
                Some("minute") => 60,
                Some("hour") => 3600,
                Some("day") => 86400,
                _ => return Err(bad()),
            };
            let at = chrono::DateTime::parse_from_rfc3339(after).map_err(|_| {
                fail(
                    CONFIG,
                    "incremental.lookback",
                    "an interval needs an RFC 3339 cursor",
                )
            })?;
            let earlier = at - chrono::Duration::seconds(amount * seconds);
            Ok(earlier.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        }
        Some(_) => Err(bad()),
    }
}

fn larger(current: Option<String>, candidate: &Value) -> Option<String> {
    let text = candidate
        .as_str()
        .map_or_else(|| candidate.to_string(), str::to_owned);
    if candidate.is_null() {
        return current;
    }
    match current {
        None => Some(text),
        Some(old) => {
            let newer = match (old.parse::<f64>(), text.parse::<f64>()) {
                (Ok(a), Ok(b)) => b > a,
                _ => text > old,
            };
            Some(if newer { text } else { old })
        }
    }
}

fn client(config: &Value) -> Result<Client, Diagnostic> {
    let headers = match config.get("headers") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Object(map)) => map
            .iter()
            .map(|(k, v)| {
                v.as_str()
                    .map(|v| (k.clone(), v.to_owned()))
                    .ok_or_else(|| fail(CONFIG, "headers", "header values are text"))
            })
            .collect::<Result<_, _>>()?,
        Some(_) => {
            return Err(fail(
                CONFIG,
                "headers",
                "give a map of header names to text",
            ));
        }
    };
    let per_second = match config.pointer("/rate_limit/requests_per_second") {
        None | Some(Value::Null) => 0.0,
        Some(v) => v.as_f64().filter(|n| *n > 0.0).ok_or_else(|| {
            fail(
                CONFIG,
                "rate_limit.requests_per_second",
                "must be above zero",
            )
        })?,
    };
    let timeout = number(config, "timeout_seconds", 30)?;
    Ok(Client {
        agent: crate::cloud_secrets::agent(Duration::from_secs(timeout)),
        auth: auth_from(config)?,
        headers,
        interval: if per_second > 0.0 {
            Duration::from_secs_f64(1.0 / per_second)
        } else {
            Duration::ZERO
        },
        last: None,
        attempts: config
            .pointer("/retry/attempts")
            .and_then(Value::as_u64)
            .unwrap_or(4),
        requests: 0,
        wait_cap: Duration::from_secs(
            config
                .pointer("/retry/max_wait_seconds")
                .and_then(Value::as_u64)
                .unwrap_or(60),
        ),
    })
}

/// Reads every page and stages the records.
///
/// `config` has its `secret://` references already resolved.
///
/// # Errors
/// Returns `PLAT-API-001` for settings that do not make sense, `-002` when the
/// endpoint cannot be reached or keeps failing, `-003` for an unreadable
/// response, `-004` when the credentials are refused and `-005` when paging
/// does not end.
pub fn fetch(config: &Value) -> Result<Staged, Diagnostic> {
    let path = std::env::temp_dir().join(format!(
        "cdp-api-{}-{:x}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    ));
    let io = |e: std::io::Error| {
        fail(
            "PLAT-SRC-003",
            "url",
            format!("cannot stage the response: {e}"),
        )
    };
    let mut file = std::io::BufWriter::new(std::fs::File::create(&path).map_err(io)?);
    match pull(config, &mut file) {
        Ok((rows, requests, cursor)) => {
            file.flush().map_err(io)?;
            Ok(Staged {
                path,
                rows,
                requests,
                cursor,
            })
        }
        Err(e) => {
            drop(file);
            let _ = std::fs::remove_file(&path);
            Err(e)
        }
    }
}

/// Fixed query parameters plus the incremental window, and the cursor column.
fn parameters(config: &Value) -> Result<Window, Diagnostic> {
    let (window, column) = window(config)?;
    let mut fixed: Vec<(String, String)> = match config.get("params") {
        Some(Value::Object(map)) => map
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.as_str().map_or_else(|| v.to_string(), str::to_owned),
                )
            })
            .collect(),
        _ => Vec::new(),
    };
    fixed.extend(window);
    Ok((fixed, column))
}

/// Walks the pages, writing each record as a line; returns rows, requests and cursor.
fn pull(
    config: &Value,
    file: &mut impl std::io::Write,
) -> Result<(u64, u32, Option<String>), Diagnostic> {
    let url = text(config, "url").ok_or_else(|| fail(CONFIG, "url", "required"))?;
    check_transport(&url, "url")?;
    let records = text(config, "records").unwrap_or_default();
    let (fixed, column) = parameters(config)?;
    let max_pages = number(config, "max_pages", 10_000)?;
    let mut client = client(config)?;
    let mut walk = Walk {
        paging: paging_from(config)?,
        url,
        first: true,
    };
    let io = |e: std::io::Error| {
        fail(
            "PLAT-SRC-003",
            "url",
            format!("cannot stage the response: {e}"),
        )
    };
    let (mut rows, mut cursor, mut pages) = (0_u64, None, 0_u64);
    loop {
        pages += 1;
        if pages > max_pages {
            return Err(fail(
                LIMIT,
                "pagination",
                format!(
                    "still paging after {max_pages} pages; check the pagination settings or raise max_pages"
                ),
            ));
        }
        // Link paging follows the server's URL, which already carries the query.
        let mut query = if matches!(walk.paging, Paging::Link { .. }) && !walk.first {
            Vec::new()
        } else {
            fixed.clone()
        };
        query.extend(walk.query());
        let (body, header_next) = client.get(&walk.url, &query)?;
        let items = if records.is_empty() {
            Some(&body)
        } else {
            at(&body, &records)
        };
        let Some(Value::Array(items)) = items else {
            return Err(fail(
                BODY,
                "records",
                "the response has no array at this path",
            ));
        };
        for item in items {
            let Value::Object(object) = item else {
                return Err(fail(BODY, "records", "every record must be an object"));
            };
            if let Some(c) = &column {
                cursor = larger(cursor, object.get(c).unwrap_or(&Value::Null));
            }
            serde_json::to_writer(&mut *file, object).map_err(|e| io(e.into()))?;
            file.write_all(b"\n").map_err(io)?;
            rows += 1;
        }
        if !walk.advance(&body, header_next, items.len() as u64) {
            break;
        }
    }
    Ok((rows, client.requests, cursor))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn dot_paths_and_links() {
        let body = json!({"data": {"items": [1]}});
        assert_eq!(at(&body, "data.items"), Some(&json!([1])));
        assert_eq!(at(&body, ""), Some(&body));
        assert_eq!(
            link_next("<https://x/p2>; rel=\"next\", <https://x/p9>; rel=\"last\"").as_deref(),
            Some("https://x/p2")
        );
        assert_eq!(absolute("https://h/a/b?x=1", "/c?y=2"), "https://h/c?y=2");
    }

    #[test]
    fn cursor_is_the_largest_value() {
        let c = larger(None, &json!(9));
        let c = larger(c, &json!(10));
        assert_eq!(c.as_deref(), Some("10"));
        let c = larger(
            Some("2026-01-02T00:00:00Z".into()),
            &json!("2026-01-01T00:00:00Z"),
        );
        assert_eq!(c.as_deref(), Some("2026-01-02T00:00:00Z"));
    }

    #[test]
    fn lookback_moves_the_start_back() {
        assert_eq!(lookback("100", Some(&json!(5))).unwrap(), "95");
        assert_eq!(
            lookback("2026-01-01T00:10:00Z", Some(&json!("10 minutes"))).unwrap(),
            "2026-01-01T00:00:00Z"
        );
        assert!(lookback("x", Some(&json!("soon"))).is_err());
    }

    #[test]
    fn credentials_need_https() {
        assert!(check_transport("http://api.example.com/x", "url").is_err());
        assert!(check_transport("https://api.example.com/x", "url").is_ok());
        assert!(check_transport("http://127.0.0.1:8080/x", "url").is_ok());
    }
}
