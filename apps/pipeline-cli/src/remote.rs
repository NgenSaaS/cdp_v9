//! `pipeline-cli remote …` (E36-29): the platform from a terminal, through its API, with a
//! client's own key. Nothing here connects to the control database: every command is an HTTPS
//! request that the API authorises like any other, so a key sees and changes only its client's
//! connections, pipelines, jobs and runs.
//!
//! The address comes from `--server` or `CDP_URL`; the key from `--key-file` (first line),
//! `CDP_API_KEY`, or a person's sign-in saved by `remote login` (E39-7). Plain `http` is refused except to this machine, so a key never crosses the
//! network in the clear.
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::time::Duration;

fn bad(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("remote", message.into()).with_code("PLAT-REMOTE-001")
}

/// A connection to the platform's API with one key.
pub struct Remote {
    agent: ureq::Agent,
    server: String,
    key: String,
    workspace: Option<String>,
}

/// What a request gave back: the status and the parsed body.
pub struct Answer {
    /// The HTTP status.
    pub status: u16,
    /// The body as JSON, or `Value::Null` when it is not JSON.
    pub body: Value,
    /// The body as text.
    pub text: String,
}

impl Answer {
    /// The body, or the platform's diagnostics as an error.
    ///
    /// # Errors
    /// The diagnostics the platform answered with, or one naming the status.
    pub fn ok(self) -> Result<Value, Vec<Diagnostic>> {
        if (200..300).contains(&self.status) {
            return Ok(self.body);
        }
        let mut list: Vec<Diagnostic> = self.body["diagnostics"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|d| {
                Diagnostic::invalid(
                    d["path"].as_str().unwrap_or("platform"),
                    d["message"].as_str().unwrap_or("refused").to_owned(),
                )
                .with_code(d["code"].as_str().unwrap_or("PLAT-REMOTE-002"))
            })
            .collect();
        if list.is_empty() {
            list.push(
                Diagnostic::invalid("platform", format!("the platform answered {}", self.status))
                    .with_code("PLAT-REMOTE-002"),
            );
        }
        Err(list)
    }
}

impl Remote {
    /// Checks the address and reads the key.
    ///
    /// # Errors
    /// `PLAT-REMOTE-001` for no address, an address that would send the key in the clear, or
    /// no key.
    pub fn new(
        server: Option<&str>,
        key_file: Option<&std::path::Path>,
        workspace: Option<&str>,
    ) -> Result<Self, Diagnostic> {
        let server = server
            .map(str::to_owned)
            .or_else(|| std::env::var("CDP_URL").ok())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| bad("give the platform's address with --server or CDP_URL"))?;
        crate::agent::check_server(&server).map_err(|e| bad(e.message))?;
        let key = match key_file {
            Some(path) => crate::agent::read_token(path).map_err(|e| bad(e.message))?,
            None => match std::env::var("CDP_API_KEY")
                .ok()
                .map(|k| k.trim().to_owned())
                .filter(|k| !k.is_empty())
            {
                Some(key) => key,
                // A person's saved sign-in for this server (E39-7).
                None => crate::login::token_for(&server)?.ok_or_else(|| {
                    bad("give a key with --key-file or CDP_API_KEY, or sign in with pipeline-cli remote login")
                })?,
            },
        };
        Ok(Self {
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(120))
                .build(),
            server: server.trim_end_matches('/').to_owned(),
            key,
            workspace: workspace.map(str::to_owned),
        })
    }

    fn url(&self, path: &str) -> String {
        let mut url = format!("{}{path}", self.server);
        if let Some(ws) = &self.workspace {
            url.push(if path.contains('?') { '&' } else { '?' });
            url.push_str("workspace=");
            url.push_str(ws);
        }
        url
    }

    /// One request; `body` is sent as is.
    ///
    /// # Errors
    /// `PLAT-REMOTE-003` when the platform cannot be reached.
    pub fn call(&self, method: &str, path: &str, body: Option<&str>) -> Result<Answer, Diagnostic> {
        let request = self
            .agent
            .request(method, &self.url(path))
            .set("Authorization", &format!("Bearer {}", self.key));
        let result = match body {
            Some(b) => request.send_string(b),
            None => request.call(),
        };
        let response = match result {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r,
            Err(ureq::Error::Transport(t)) => {
                return Err(
                    Diagnostic::invalid("remote", format!("{}: {t}", self.server))
                        .with_code("PLAT-REMOTE-003"),
                );
            }
        };
        let status = response.status();
        let text = response.into_string().unwrap_or_default();
        let body = serde_json::from_str(&text).unwrap_or(Value::Null);
        Ok(Answer { status, body, text })
    }

    /// A request whose answer must be a success.
    ///
    /// # Errors
    /// As [`Self::call`], or the platform's own refusal.
    pub fn json(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> Result<Value, Vec<Diagnostic>> {
        self.call(method, path, body).map_err(|e| vec![e])?.ok()
    }
}

/// `%`-encodes a name for a path.
#[must_use]
pub fn enc(name: &str) -> String {
    url::form_urlencoded::byte_serialize(name.as_bytes()).collect()
}

/// Waits for a pipeline run to end, printing its state as it changes. Returns the last view.
///
/// # Errors
/// As [`Remote::json`].
pub fn wait_run(remote: &Remote, id: i64, quiet: bool) -> Result<Value, Vec<Diagnostic>> {
    let mut last = String::new();
    loop {
        let run = remote.json("GET", &format!("/v1/runs/{id}"), None)?;
        let state = run["state"].as_str().unwrap_or_default().to_owned();
        if state != last && !quiet {
            eprintln!("run {id}: {state}");
            last.clone_from(&state);
        }
        if matches!(state.as_str(), "succeeded" | "failed" | "cancelled") {
            return Ok(run);
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

/// Waits for a job run to end, printing each pipeline run as it changes. Returns the last view.
///
/// # Errors
/// As [`Remote::json`].
pub fn wait_job(remote: &Remote, id: i64, quiet: bool) -> Result<Value, Vec<Diagnostic>> {
    let mut seen = std::collections::BTreeMap::new();
    loop {
        let run = remote.json("GET", &format!("/v1/job-runs/{id}"), None)?;
        for stage in run["stages"].as_array().into_iter().flatten() {
            for p in stage["pipelines"].as_array().into_iter().flatten() {
                let name = p["pipeline"].as_str().unwrap_or_default().to_owned();
                let state = p["state"].as_str().unwrap_or_default().to_owned();
                if seen.get(&name) != Some(&state) && !quiet {
                    eprintln!(
                        "stage {} {name}: {state}",
                        stage["stage"].as_i64().unwrap_or(0) + 1
                    );
                }
                seen.insert(name, state);
            }
        }
        if run["state"] != "running" {
            return Ok(run);
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

/// A column of a list: its heading and how to read it from an item.
pub type Column<'a> = (&'a str, &'a dyn Fn(&Value) -> String);

/// Lines for a list: one per item, the named fields separated by two spaces.
#[must_use]
pub fn lines(items: &Value, fields: &[Column<'_>]) -> String {
    let rows: Vec<Vec<String>> = items
        .as_array()
        .into_iter()
        .flatten()
        .map(|i| fields.iter().map(|(_, f)| f(i)).collect())
        .collect();
    let mut widths: Vec<usize> = fields.iter().map(|(h, _)| h.chars().count()).collect();
    for row in &rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }
    let format = |cells: Vec<String>| {
        cells
            .iter()
            .zip(&widths)
            .map(|(c, w)| format!("{c:<w$}"))
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_owned()
    };
    let mut out = vec![format(
        fields.iter().map(|(h, _)| (*h).to_owned()).collect(),
    )];
    out.extend(rows.into_iter().map(format));
    out.join("\n")
}

/// A field of an item as text: strings as they are, null as `-`, others as JSON.
#[must_use]
pub fn text(v: &Value) -> String {
    match v {
        Value::Null => "-".into(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// The JSON body for a run request.
#[must_use]
pub fn run_body(parameters: &[String]) -> String {
    let map: serde_json::Map<String, Value> = parameters
        .iter()
        .filter_map(|p| p.split_once('='))
        .map(|(k, v)| (k.to_owned(), json!(v)))
        .collect();
    json!({ "parameters": map }).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_never_sent_in_the_clear() {
        assert!(Remote::new(Some("http://platform.example.com"), None, None).is_err());
        // SAFETY of the test: the variable is read only by this process.
        let ok = Remote::new(
            Some("https://platform.example.com"),
            Some(std::path::Path::new("/nonexistent")),
            None,
        );
        assert!(ok.is_err(), "a missing key file is refused");
    }

    #[test]
    fn lists_line_up() {
        let items = json!([{"name": "a", "v": 1}, {"name": "longer", "v": null}]);
        let out = lines(
            &items,
            &[
                ("NAME", &|i: &Value| text(&i["name"])),
                ("V", &|i: &Value| text(&i["v"])),
            ],
        );
        assert_eq!(out, "NAME    V\na       1\nlonger  -");
        assert_eq!(
            run_body(&["day=2026-12-01".into()]),
            r#"{"parameters":{"day":"2026-12-01"}}"#
        );
    }
}
