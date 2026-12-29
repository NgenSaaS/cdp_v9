//! Audience destinations in a cloud warehouse (E28-3, E28-4): Snowflake and Databricks, reached
//! over their HTTPS SQL APIs with a token.
//!
//! The SQL a batch sends is built here from the checked table and column names; every customer id
//! and the audience name travel as bound parameters, never inside the statement text. Additions
//! are a `MERGE` that inserts only rows that are absent and removals delete the matching rows, so
//! sending a batch twice leaves the table as it was after the first.
//!
//! Only the documented SQL statement APIs are used. A statement that is still running when the
//! first answer comes back is asked about until it ends. An answer says nothing about customers,
//! so what is shown on failure is the warehouse's own message with the usual redaction.
use super::{Change, Context, Output, failure};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

/// Which warehouse a destination is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Kind {
    Snowflake,
    Databricks,
    BigQuery,
}

/// The longest one statement is waited for.
const STATEMENT_LIMIT: Duration = Duration::from_secs(120);

/// A statement and its parameters, in order.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Statement {
    pub sql: String,
    pub values: Vec<String>,
}

/// What a table destination is written with.
struct Target {
    kind: Kind,
    table: String,
    id: String,
    audience: Option<String>,
}

impl Target {
    fn quote(&self, name: &str) -> String {
        match self.kind {
            // Unquoted: Snowflake folds plain names to upper case, as a table created without
            // quotes is stored.
            Kind::Snowflake => name.to_owned(),
            Kind::Databricks | Kind::BigQuery => format!("`{name}`"),
        }
    }

    fn placeholder(&self, index: usize) -> String {
        match self.kind {
            Kind::Snowflake => "?".to_owned(),
            Kind::Databricks => format!(":p{index}"),
            Kind::BigQuery => format!("@p{index}"),
        }
    }

    /// The change as one statement: `adds` true merges the ids in, false deletes them.
    fn statement(&self, audience: &str, ids: &[&str], adds: bool) -> Statement {
        let id = self.quote(&self.id);
        // A BigQuery project id may hold '-', so its whole path is quoted.
        let table = if self.kind == Kind::BigQuery {
            format!("`{}`", self.table)
        } else {
            self.table.clone()
        };
        let columns = self
            .audience
            .as_ref()
            .map_or_else(|| id.clone(), |a| format!("{id}, {}", self.quote(a)));
        let width = if self.audience.is_some() { 2 } else { 1 };
        let mut values = Vec::new();
        let mut rows = Vec::new();
        for who in ids {
            let mut row = Vec::new();
            values.push((*who).to_owned());
            row.push(self.placeholder(values.len() - 1));
            if self.audience.is_some() {
                values.push(audience.to_owned());
                row.push(self.placeholder(values.len() - 1));
            }
            rows.push(format!("({})", row.join(", ")));
        }
        let source = match self.kind {
            Kind::Snowflake => {
                let named: Vec<String> = (1..=width)
                    .map(|n| {
                        let alias = if n == 1 {
                            id.clone()
                        } else {
                            self.quote(self.audience.as_deref().unwrap_or_default())
                        };
                        format!("column{n} AS {alias}")
                    })
                    .collect();
                format!(
                    "SELECT {} FROM VALUES {}",
                    named.join(", "),
                    rows.join(", ")
                )
            }
            Kind::Databricks => format!("SELECT * FROM VALUES {} AS v({columns})", rows.join(", ")),
            Kind::BigQuery => {
                // No VALUES list as a source: one SELECT per row, joined.
                let names: Vec<String> = std::iter::once(id.clone())
                    .chain(self.audience.as_ref().map(|a| self.quote(a)))
                    .collect();
                let selects: Vec<String> = rows
                    .iter()
                    .map(|row| {
                        let cells: Vec<&str> = row
                            .trim_start_matches('(')
                            .trim_end_matches(')')
                            .split(", ")
                            .collect();
                        let pairs: Vec<String> = cells
                            .iter()
                            .zip(&names)
                            .map(|(c, n)| format!("{c} AS {n}"))
                            .collect();
                        format!("SELECT {}", pairs.join(", "))
                    })
                    .collect();
                selects.join(" UNION ALL ")
            }
        };
        let join = match &self.audience {
            Some(a) => format!(
                "t.{id} = s.{id} AND t.{audience} = s.{audience}",
                audience = self.quote(a)
            ),
            None => format!("t.{id} = s.{id}"),
        };
        let sql = if adds {
            let from_s = self.audience.as_ref().map_or_else(
                || format!("s.{id}"),
                |a| format!("s.{id}, s.{}", self.quote(a)),
            );
            format!(
                "MERGE INTO {table} AS t USING ({source}) AS s ON {join} WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({from_s})"
            )
        } else {
            format!(
                "MERGE INTO {table} AS t USING ({source}) AS s ON {join} WHEN MATCHED THEN DELETE"
            )
        };
        Statement { sql, values }
    }
}

/// The statements a batch of changes needs: one for the additions, one for the removals.
pub(super) fn statements(
    kind: Kind,
    config: &Value,
    audience: &str,
    changes: &[Change],
) -> Vec<Statement> {
    let target = Target {
        kind,
        table: config["table"].as_str().unwrap_or_default().to_owned(),
        id: config["id_column"]
            .as_str()
            .unwrap_or("profile_id")
            .to_owned(),
        audience: config["audience_column"].as_str().map(str::to_owned),
    };
    let adds: Vec<&str> = changes
        .iter()
        .filter(|c| c.add)
        .map(|c| c.id.as_str())
        .collect();
    let removes: Vec<&str> = changes
        .iter()
        .filter(|c| !c.add)
        .map(|c| c.id.as_str())
        .collect();
    let mut out = Vec::new();
    if !adds.is_empty() {
        out.push(target.statement(audience, &adds, true));
    }
    if !removes.is_empty() {
        out.push(target.statement(audience, &removes, false));
    }
    out
}

/// A warehouse destination being written to.
pub(super) struct WarehouseOutput {
    kind: Kind,
    agent: ureq::Agent,
    base: String,
    token: String,
    config: Value,
    audience: String,
    shown: String,
}

impl WarehouseOutput {
    pub(super) fn open(kind: Kind, config: &Value, context: &Context) -> Result<Self, Diagnostic> {
        let base = config["url"]
            .as_str()
            .unwrap_or_default()
            .trim_end_matches('/')
            .to_owned();
        let local = base.starts_with("http://127.0.0.1") || base.starts_with("http://localhost");
        if !(base.starts_with("https://") || local) {
            return Err(failure(
                "the warehouse address must start with https:// (http:// only for the machine itself)",
            ));
        }
        let token = config["token"].as_str().unwrap_or_default().to_owned();
        if token.is_empty() {
            return Err(failure("the warehouse token is empty"));
        }
        Ok(Self {
            kind,
            agent: connectors::http::builder()
                .timeout(Duration::from_secs(60))
                .redirects(0)
                .build(),
            base,
            token,
            config: config.clone(),
            audience: context.audience.clone(),
            shown: config["table"].as_str().unwrap_or_default().to_owned(),
        })
    }

    /// The project of a `BigQuery` table (its first name).
    fn project(&self) -> &str {
        self.shown.split('.').next().unwrap_or_default()
    }

    fn name(&self) -> &'static str {
        match self.kind {
            Kind::Snowflake => "Snowflake",
            Kind::Databricks => "Databricks",
            Kind::BigQuery => "BigQuery",
        }
    }

    fn request(&self, method: &str, url: &str, body: Option<&Value>) -> Result<Value, Diagnostic> {
        let mut request = self
            .agent
            .request(method, url)
            .set("Authorization", &format!("Bearer {}", self.token))
            .set("Accept", "application/json")
            .set("User-Agent", "cdp-audience-delivery");
        if self.kind == Kind::Snowflake {
            let token_type = self.config["token_type"]
                .as_str()
                .unwrap_or("PROGRAMMATIC_ACCESS_TOKEN");
            request = request.set("X-Snowflake-Authorization-Token-Type", token_type);
        }
        let response = match body {
            Some(b) => request
                .set("Content-Type", "application/json")
                .send_string(&b.to_string()),
            None => request.call(),
        };
        let response = response.map_err(|e| match e {
            ureq::Error::Status(code, r) => {
                let said = r.into_string().unwrap_or_default();
                let message = serde_json::from_str::<Value>(&said)
                    .ok()
                    .and_then(|v| {
                        v["message"]
                            .as_str()
                            .or_else(|| v["error"]["message"].as_str())
                            .map(str::to_owned)
                    })
                    .unwrap_or_default();
                failure(platform_core::redact(&format!(
                    "{} answered {code}{}{}",
                    self.name(),
                    if message.is_empty() { "" } else { ": " },
                    message
                )))
            }
            ureq::Error::Transport(t) => failure(format!(
                "{} could not be reached ({:?})",
                self.name(),
                t.kind()
            )),
        })?;
        let status = response.status();
        let text = response.into_string().unwrap_or_default();
        let mut value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if let Some(object) = value.as_object_mut() {
            object.insert("http_status".into(), json!(status));
        }
        Ok(value)
    }

    /// The address and body that start a statement.
    fn start(&self, statement: &Statement) -> (String, Value) {
        match self.kind {
            Kind::Snowflake => {
                let bindings: serde_json::Map<String, Value> = statement
                    .values
                    .iter()
                    .enumerate()
                    .map(|(i, v)| ((i + 1).to_string(), json!({"type": "TEXT", "value": v})))
                    .collect();
                let mut body = json!({
                    "statement": statement.sql,
                    "timeout": 60,
                    "bindings": bindings,
                });
                for key in ["warehouse", "role"] {
                    if let Some(v) = self.config[key].as_str() {
                        body[key] = json!(v);
                    }
                }
                (format!("{}/api/v2/statements", self.base), body)
            }
            Kind::BigQuery => {
                let parameters: Vec<Value> = statement
                    .values
                    .iter()
                    .enumerate()
                    .map(|(i, v)| {
                        json!({"name": format!("p{i}"), "parameterType": {"type": "STRING"},
                            "parameterValue": {"value": v}})
                    })
                    .collect();
                let mut body = json!({
                    "query": statement.sql,
                    "useLegacySql": false,
                    "parameterMode": "NAMED",
                    "queryParameters": parameters,
                    "timeoutMs": 30_000,
                });
                if let Some(l) = self.config["location"].as_str() {
                    body["location"] = json!(l);
                }
                (
                    format!(
                        "{}/bigquery/v2/projects/{}/queries",
                        self.base,
                        self.project()
                    ),
                    body,
                )
            }
            Kind::Databricks => {
                let parameters: Vec<Value> = statement
                    .values
                    .iter()
                    .enumerate()
                    .map(|(i, v)| json!({"name": format!("p{i}"), "value": v, "type": "STRING"}))
                    .collect();
                (
                    format!("{}/api/2.0/sql/statements/", self.base),
                    json!({
                        "warehouse_id": self.config["warehouse_id"],
                        "statement": statement.sql,
                        "parameters": parameters,
                        "wait_timeout": "30s",
                        "on_wait_timeout": "CONTINUE",
                    }),
                )
            }
        }
    }

    /// Runs one statement and waits for it to end.
    fn run(&self, statement: &Statement) -> Result<u64, Diagnostic> {
        let (url, body) = self.start(statement);
        let sent = body.to_string().len() as u64;
        let started = Instant::now();
        let mut answer = self.request("POST", &url, Some(&body))?;
        loop {
            match self.kind {
                Kind::Snowflake => {
                    // 200 is done; 202 means it is still running and can be asked about.
                    if answer["http_status"] == 200 {
                        return Ok(sent);
                    }
                    let handle = answer["statementStatusUrl"]
                        .as_str()
                        .map(str::to_owned)
                        .or_else(|| {
                            answer["statementHandle"]
                                .as_str()
                                .map(|h| format!("/api/v2/statements/{h}"))
                        })
                        .ok_or_else(|| failure("Snowflake gave no way to follow the statement"))?;
                    if started.elapsed() > STATEMENT_LIMIT {
                        return Err(failure("the Snowflake statement did not finish in time"));
                    }
                    std::thread::sleep(Duration::from_millis(500));
                    answer = self.request("GET", &format!("{}{handle}", self.base), None)?;
                }
                Kind::BigQuery => {
                    if answer["jobComplete"] == true {
                        // A finished job can still carry errors.
                        if let Some(first) = answer["errors"].as_array().and_then(|e| e.first()) {
                            let said = first["message"].as_str().unwrap_or("no reason given");
                            return Err(failure(platform_core::redact(&format!(
                                "BigQuery ended the query: {said}"
                            ))));
                        }
                        return Ok(sent);
                    }
                    let id = answer["jobReference"]["jobId"]
                        .as_str()
                        .ok_or_else(|| failure("BigQuery gave no job id"))?
                        .to_owned();
                    if started.elapsed() > STATEMENT_LIMIT {
                        return Err(failure("the BigQuery query did not finish in time"));
                    }
                    std::thread::sleep(Duration::from_millis(500));
                    let mut url = format!(
                        "{}/bigquery/v2/projects/{}/queries/{id}?timeoutMs=10000",
                        self.base,
                        self.project()
                    );
                    if let Some(l) = answer["jobReference"]["location"]
                        .as_str()
                        .filter(|l| l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
                    {
                        url = format!("{url}&location={l}");
                    }
                    answer = self.request("GET", &url, None)?;
                }
                Kind::Databricks => {
                    match answer["status"]["state"].as_str().unwrap_or_default() {
                        "SUCCEEDED" => return Ok(sent),
                        "FAILED" | "CANCELED" | "CLOSED" => {
                            let said = answer["status"]["error"]["message"]
                                .as_str()
                                .unwrap_or("no reason given");
                            return Err(failure(platform_core::redact(&format!(
                                "Databricks ended the statement: {said}"
                            ))));
                        }
                        _ => {}
                    }
                    let id = answer["statement_id"]
                        .as_str()
                        .ok_or_else(|| failure("Databricks gave no statement id"))?
                        .to_owned();
                    if started.elapsed() > STATEMENT_LIMIT {
                        return Err(failure("the Databricks statement did not finish in time"));
                    }
                    std::thread::sleep(Duration::from_millis(500));
                    answer = self.request(
                        "GET",
                        &format!("{}/api/2.0/sql/statements/{id}", self.base),
                        None,
                    )?;
                }
            }
        }
    }
}

impl Output for WarehouseOutput {
    fn send(&mut self, _: u32, changes: &[Change]) -> Result<u64, Diagnostic> {
        let mut bytes = 0;
        for statement in statements(self.kind, &self.config, &self.audience, changes) {
            bytes += self.run(&statement)?;
        }
        Ok(bytes)
    }

    fn finish(self: Box<Self>) -> Result<String, Diagnostic> {
        Ok(self.shown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(id: &str, add: bool) -> Change {
        Change {
            id: id.to_owned(),
            add,
        }
    }

    #[test]
    fn statements_carry_ids_as_parameters_never_in_the_text() {
        let config = json!({"table": "DB.PUBLIC.MEMBERS", "audience_column": "audience"});
        let changes = [
            change("cust-77", true),
            change("x'); DROP TABLE t; --", true),
            change("cust-88", false),
        ];
        for kind in [Kind::Snowflake, Kind::Databricks, Kind::BigQuery] {
            let out = statements(kind, &config, "ads", &changes);
            assert_eq!(out.len(), 2);
            for statement in &out {
                assert!(!statement.sql.contains("DROP"), "{}", statement.sql);
                assert!(!statement.sql.contains("cust-77") && !statement.sql.contains("cust-88"));
            }
            assert!(out[0].sql.contains("WHEN NOT MATCHED THEN INSERT"));
            assert!(out[1].sql.contains("WHEN MATCHED THEN DELETE"));
            assert_eq!(
                out[0].values,
                ["cust-77", "ads", "x'); DROP TABLE t; --", "ads"]
            );
            assert_eq!(out[1].values, ["cust-88", "ads"]);
        }
    }

    #[test]
    fn the_two_warehouses_differ_only_where_they_must() {
        let config = json!({"table": "c.s.t"});
        let changes = [change("a", true)];
        let snow = &statements(Kind::Snowflake, &config, "ads", &changes)[0].sql;
        let data = &statements(Kind::Databricks, &config, "ads", &changes)[0].sql;
        assert!(
            snow.contains("VALUES (?)") && snow.contains("column1 AS profile_id"),
            "{snow}"
        );
        assert!(
            data.contains("VALUES (:p0)") && data.contains("AS v(`profile_id`)"),
            "{data}"
        );
        assert!(data.contains("`profile_id`") && !snow.contains('`'));
    }

    #[test]
    fn nothing_changed_means_no_statement() {
        let none = statements(Kind::Snowflake, &json!({"table": "a.b.c"}), "x", &[]);
        assert_eq!(none.len(), 0);
    }
}
