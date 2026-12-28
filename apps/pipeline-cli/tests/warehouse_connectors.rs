//! Snowflake, Databricks and `BigQuery` as pipeline sources and sinks (E38-3), against a local
//! server that speaks the shape of each SQL API and keeps tables in memory. It understands only
//! the statements the platform sends (and `SELECT * FROM`), answers the first statement as
//! "still running", pages results two rows at a time and checks the bearer token. This proves
//! what the platform sends and reads, and that a failed run leaves the table as it was; it does
//! not prove anything against the live services.
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

/// A table: column names and types, and rows of text cells.
#[derive(Clone, Debug, Default)]
struct Table {
    columns: Vec<(String, &'static str)>,
    rows: Vec<Vec<Option<String>>>,
}

type Tables = Arc<Mutex<HashMap<String, Table>>>;

fn norm(name: &str) -> String {
    name.replace('`', "").to_ascii_lowercase()
}

/// The text between `start` and the next `end`.
fn between<'a>(text: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let at = text.find(start)? + start.len();
    let rest = &text[at..];
    Some(&rest[..rest.find(end)?])
}

fn names(list: &str) -> Vec<String> {
    list.split(',').map(|c| norm(c.trim())).collect()
}

/// Runs one statement on the tables; returns the result table of a SELECT.
fn execute(tables: &Tables, sql: &str, params: &[Option<String>]) -> Result<Option<Table>, String> {
    let mut t = tables.lock().unwrap();
    let words: Vec<&str> = sql.split_whitespace().collect();
    match words.as_slice() {
        ["CREATE", "TABLE", new, "AS", "SELECT", "*", "FROM", old, ..] => {
            let like = t.get(&norm(old)).ok_or("no such table")?.columns.clone();
            t.insert(
                norm(new),
                Table {
                    columns: like,
                    rows: Vec::new(),
                },
            );
            Ok(None)
        }
        ["DROP", "TABLE", "IF", "EXISTS", name] => {
            t.remove(&norm(name));
            Ok(None)
        }
        ["INSERT", "INTO", name, ..] if sql.contains(" VALUES ") => {
            let cols = names(between(sql, "(", ")").unwrap());
            let table = t.get_mut(&norm(name)).ok_or("no such table")?;
            let at: Vec<usize> = cols
                .iter()
                .map(|c| {
                    table
                        .columns
                        .iter()
                        .position(|(n, _)| n == c)
                        .ok_or(format!("column {c} not found"))
                })
                .collect::<Result<_, _>>()?;
            for chunk in params.chunks(cols.len()) {
                let mut row = vec![None; table.columns.len()];
                for (i, v) in at.iter().zip(chunk) {
                    row[*i].clone_from(v);
                }
                table.rows.push(row);
            }
            Ok(None)
        }
        ["INSERT", "INTO", name, ..] => {
            let cols = names(between(sql, "(", ")").unwrap());
            let from = norm(sql.rsplit(" FROM ").next().unwrap());
            let source = t.get(&from).ok_or("no such table")?.clone();
            let target = t.get_mut(&norm(name)).ok_or("no such table")?;
            for row in &source.rows {
                let mut out = vec![None; target.columns.len()];
                for c in &cols {
                    let s = source.columns.iter().position(|(n, _)| n == c).unwrap();
                    let d = target.columns.iter().position(|(n, _)| n == c).unwrap();
                    out[d].clone_from(&row[s]);
                }
                target.rows.push(out);
            }
            Ok(None)
        }
        ["MERGE", "INTO", name, "AS", "t", "USING", from, ..] => {
            let keys: Vec<String> = between(sql, " ON ", " WHEN ")
                .unwrap()
                .split(" AND ")
                .map(|p| norm(p.split('=').next().unwrap().trim().trim_start_matches("t.")))
                .collect();
            let cols = names(between(sql, "INSERT (", ")").unwrap());
            let source = t.get(&norm(from)).ok_or("no such table")?.clone();
            let target = t.get_mut(&norm(name)).ok_or("no such table")?;
            let spot =
                |table: &Table, c: &str| table.columns.iter().position(|(n, _)| n == c).unwrap();
            for row in &source.rows {
                let key: Vec<Option<String>> =
                    keys.iter().map(|k| row[spot(&source, k)].clone()).collect();
                let found = target
                    .rows
                    .iter()
                    .position(|r| keys.iter().zip(&key).all(|(k, v)| r[spot(target, k)] == *v));
                let mut out = found.map_or_else(
                    || vec![None; target.columns.len()],
                    |i| target.rows[i].clone(),
                );
                for c in &cols {
                    out[spot(target, c)].clone_from(&row[spot(&source, c)]);
                }
                match found {
                    Some(i) => target.rows[i] = out,
                    None => target.rows.push(out),
                }
            }
            Ok(None)
        }
        ["SELECT", "*", "FROM", name] => {
            Ok(Some(t.get(&norm(name)).ok_or("no such table")?.clone()))
        }
        _ => Err(format!("the fake does not understand: {sql}")),
    }
}

/// What the warehouse answers for a result, page `page` (two rows each).
fn page(kind: &str, id: &str, table: &Table, page: usize) -> Value {
    let rows: Vec<&Vec<Option<String>>> = table.rows.iter().skip(page * 2).take(2).collect();
    let pages = table.rows.len().div_ceil(2).max(1);
    let more = page + 1 < pages;
    let cells = |r: &Vec<Option<String>>| r.iter().map(|v| json!(v)).collect::<Vec<_>>();
    match kind {
        "snowflake" => {
            let mut answer = json!({"data": rows.iter().map(|r| cells(r)).collect::<Vec<_>>()});
            if page == 0 {
                answer["statementHandle"] = json!(id);
                answer["resultSetMetaData"] = json!({
                    "rowType": table.columns.iter().map(|(n, t)| match *t {
                        "int" => json!({"name": n.to_uppercase(), "type": "fixed", "scale": 0}),
                        "float" => json!({"name": n.to_uppercase(), "type": "real"}),
                        "date" => json!({"name": n.to_uppercase(), "type": "date"}),
                        _ => json!({"name": n.to_uppercase(), "type": "text"}),
                    }).collect::<Vec<_>>(),
                    "partitionInfo": (0..pages).map(|_| json!({})).collect::<Vec<_>>(),
                });
            }
            answer
        }
        "databricks" => {
            let mut result =
                json!({"data_array": rows.iter().map(|r| cells(r)).collect::<Vec<_>>()});
            if more {
                result["next_chunk_internal_link"] = json!(format!(
                    "/api/2.0/sql/statements/{id}/result/chunks/{}",
                    page + 1
                ));
            }
            if page > 0 {
                return result;
            }
            json!({
                "statement_id": id,
                "status": {"state": "SUCCEEDED"},
                "manifest": {"schema": {"columns": table.columns.iter().map(|(n, t)| json!({
                    "name": n,
                    "type_name": match *t { "int" => "LONG", "float" => "DOUBLE", "date" => "DATE", _ => "STRING" },
                })).collect::<Vec<_>>()}},
                "result": result,
            })
        }
        _ => {
            let mut answer = json!({
                "jobComplete": true,
                "jobReference": {"jobId": id, "location": "EU"},
                "schema": {"fields": table.columns.iter().map(|(n, t)| json!({
                    "name": n,
                    "type": match *t { "int" => "INTEGER", "float" => "FLOAT", "date" => "DATE", _ => "STRING" },
                })).collect::<Vec<_>>()},
                "rows": rows.iter().map(|r| json!({"f": r.iter().map(|v| json!({"v": v})).collect::<Vec<_>>()})).collect::<Vec<_>>(),
            });
            if more {
                answer["pageToken"] = json!(format!("tok/{}", page + 1));
            }
            answer
        }
    }
}

struct Fake {
    url: String,
    tables: Tables,
    statements: Arc<Mutex<Vec<String>>>,
}

fn read_request(
    stream: &mut std::net::TcpStream,
) -> (String, String, HashMap<String, String>, Value) {
    let mut raw = Vec::new();
    let mut buf = [0u8; 8192];
    let (head, mut body) = loop {
        let n = stream.read(&mut buf).unwrap_or(0);
        raw.extend_from_slice(&buf[..n]);
        if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break (
                String::from_utf8_lossy(&raw[..at]).into_owned(),
                raw[at + 4..].to_vec(),
            );
        }
        if n == 0 {
            break (String::new(), Vec::new());
        }
    };
    let mut lines = head.lines();
    let first = lines.next().unwrap_or_default().to_owned();
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let path = parts.next().unwrap_or_default().to_owned();
    let headers: HashMap<String, String> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    let length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while body.len() < length {
        let n = stream.read(&mut buf).unwrap_or(0);
        if n == 0 {
            break;
        }
        body.extend_from_slice(&buf[..n]);
    }
    (
        method,
        path,
        headers,
        serde_json::from_slice(&body).unwrap_or(Value::Null),
    )
}

/// The statement text and its parameters, from the body of each API.
fn statement(kind: &str, body: &Value) -> (String, Vec<Option<String>>) {
    let text = |v: &Value| v.as_str().map(str::to_owned);
    match kind {
        "snowflake" => {
            let mut bound: Vec<(usize, Option<String>)> = body["bindings"]
                .as_object()
                .map(|b| {
                    b.iter()
                        .map(|(k, v)| (k.parse().unwrap(), text(&v["value"])))
                        .collect()
                })
                .unwrap_or_default();
            bound.sort_by_key(|(i, _)| *i);
            (
                text(&body["statement"]).unwrap(),
                bound.into_iter().map(|(_, v)| v).collect(),
            )
        }
        "databricks" => (
            text(&body["statement"]).unwrap(),
            body["parameters"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|p| text(&p["value"]))
                .collect(),
        ),
        _ => (
            text(&body["query"]).unwrap(),
            body["queryParameters"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|p| text(&p["parameterValue"]["value"]))
                .collect(),
        ),
    }
}

fn fake(kind: &'static str, token: String) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let tables: Tables = Arc::default();
    let statements: Arc<Mutex<Vec<String>>> = Arc::default();
    let (keep, seen) = (tables.clone(), statements.clone());
    std::thread::spawn(move || {
        let mut results: HashMap<String, Table> = HashMap::new();
        let mut posts = 0;
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let (method, path, headers, body) = read_request(&mut stream);
            let (status, answer) = if headers.get("authorization")
                != Some(&format!("Bearer {token}"))
            {
                (401, json!({"message": "bad token"}))
            } else if method == "POST" {
                posts += 1;
                let id = format!("s{posts}");
                let (sql, params) = statement(kind, &body);
                seen.lock().unwrap().push(sql.clone());
                match execute(&keep, &sql, &params) {
                    Err(message) => match kind {
                        "databricks" => (
                            200,
                            json!({"statement_id": id, "status": {"state": "FAILED", "error": {"message": message}}}),
                        ),
                        "snowflake" => (422, json!({"message": message})),
                        _ => (400, json!({"error": {"code": 400, "message": message}})),
                    },
                    Ok(result) => {
                        let table = result.unwrap_or_default();
                        results.insert(id.clone(), table.clone());
                        if posts == 1 {
                            // The first statement is still running when the answer comes.
                            match kind {
                                "snowflake" => (202, json!({"statementHandle": id})),
                                "databricks" => (
                                    200,
                                    json!({"statement_id": id, "status": {"state": "RUNNING"}}),
                                ),
                                _ => (
                                    200,
                                    json!({"jobComplete": false, "jobReference": {"jobId": id, "location": "EU"}}),
                                ),
                            }
                        } else {
                            (200, page(kind, &id, &table, 0))
                        }
                    }
                }
            } else {
                // GET: a statement's status or a further page.
                let tail = path
                    .split("/statements/")
                    .nth(1)
                    .or_else(|| path.split("/queries/").nth(1))
                    .unwrap_or_default();
                let id: String = tail
                    .chars()
                    .take_while(char::is_ascii_alphanumeric)
                    .collect();
                let n: usize = if let Some(p) = path.split("partition=").nth(1) {
                    p.parse().unwrap_or(0)
                } else if let Some(p) = path.split("/chunks/").nth(1) {
                    p.parse().unwrap_or(0)
                } else if let Some(p) = path.split("pageToken=tok%2F").nth(1) {
                    p.parse().unwrap_or(0)
                } else {
                    0
                };
                let table = results.get(&id).cloned().unwrap_or_default();
                (200, page(kind, &id, &table, n))
            };
            let text = answer.to_string();
            let reason = match status {
                200 => "OK",
                202 => "Accepted",
                _ => "Error",
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    Fake {
        url,
        tables,
        statements,
    }
}

fn extra(kind: &str) -> &'static str {
    match kind {
        "databricks" => ", warehouse_id: wh1",
        "bigquery" => ", project: my-proj",
        _ => ", warehouse: WH",
    }
}

fn run(dir: &Path, yaml: &str, token: &str) -> std::process::Output {
    let file = dir.join("p.yaml");
    std::fs::write(&file, yaml).unwrap();
    Command::new(CLI)
        .args(["run", file.to_str().unwrap()])
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env("WH_TEST_TOKEN", token)
        .output()
        .unwrap()
}

fn ok(out: &std::process::Output) {
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-wh-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn seed(fake: &Fake, name: &str, rows: &[[Option<&str>; 3]]) {
    fake.tables.lock().unwrap().insert(
        norm(name),
        Table {
            columns: vec![
                ("id".into(), "int"),
                ("name".into(), "text"),
                ("score".into(), "float"),
            ],
            rows: rows
                .iter()
                .map(|r| r.iter().map(|c| c.map(str::to_owned)).collect())
                .collect(),
        },
    );
}

fn rows_of(fake: &Fake, name: &str) -> Vec<Vec<Option<String>>> {
    let mut rows = fake.tables.lock().unwrap()[&norm(name)].rows.clone();
    rows.sort_by_key(|r| r[0].as_deref().and_then(|v| v.parse::<i64>().ok()));
    rows
}

#[test]
fn each_warehouse_round_trips_through_its_api() {
    for kind in ["snowflake", "databricks", "bigquery"] {
        let token = format!("wh-{}-{kind}-x", std::process::id());
        let fake = fake(kind, token.clone());
        let dir = scratch(kind);
        let (src, dst) = ("lake.sales.src", "lake.sales.dst");
        seed(
            &fake,
            src,
            &[
                [Some("1"), Some("ada"), Some("1.5")],
                [Some("2"), Some("grace"), None],
                [Some("3"), Some("edsger"), Some("3")],
                [Some("4"), Some("barbara"), Some("4.25")],
                [Some("5"), Some("donald"), Some("5")],
            ],
        );
        seed(&fake, dst, &[]);
        let connection = format!(
            "url: '{}', token: secret://env/WH_TEST_TOKEN{}",
            fake.url,
            extra(kind)
        );

        // Read: five rows over three pages, typed from the result's metadata.
        let read = format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: read-{kind} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: {kind}, config: {{ {connection}, table: {src} }} }}\n  sink: {{ connector: csv, config: {{ path: '{d}/out.csv' }} }}\n",
            d = dir.display()
        );
        ok(&run(&dir, &read, &token));
        let csv = std::fs::read_to_string(dir.join("out.csv")).unwrap();
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines.len(), 6, "{kind}: {csv}");
        assert_eq!(lines[0].to_ascii_lowercase(), "id,name,score", "{kind}");
        assert!(lines.contains(&"2,grace,"), "{kind}: {csv}");
        assert!(lines.contains(&"4,barbara,4.25"), "{kind}: {csv}");

        // Append: staged, moved in with one statement, the staging table dropped.
        std::fs::write(dir.join("in.csv"), "id,name,score\n1,ada,1.5\n2,grace,2\n").unwrap();
        let write = |mode: &str| {
            format!(
                "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: write-{kind} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{d}/in.csv' }} }}\n  transformations:\n    - {{ type: cast, field: id, to: integer }}\n    - {{ type: cast, field: score, to: float }}\n  sink: {{ connector: {kind}, config: {{ {connection}, table: {dst}{mode} }} }}\n",
                d = dir.display()
            )
        };
        ok(&run(&dir, &write(""), &token));
        assert_eq!(
            rows_of(&fake, dst),
            [
                vec![Some("1".into()), Some("ada".into()), Some("1.5".into())],
                vec![Some("2".into()), Some("grace".into()), Some("2.0".into())],
            ],
            "{kind}"
        );
        assert!(
            !fake
                .tables
                .lock()
                .unwrap()
                .keys()
                .any(|k| k.contains("__cdp_")),
            "{kind}: the staging table is dropped"
        );

        // Upsert on id: the last row of a key in the run wins; others are added.
        std::fs::write(
            dir.join("in.csv"),
            "id,name,score\n2,grace,9\n6,frances,6\n2,grace,7\n",
        )
        .unwrap();
        ok(&run(&dir, &write(", mode: upsert, keys: [id]"), &token));
        let rows = rows_of(&fake, dst);
        assert_eq!(rows.len(), 3, "{kind}: {rows:?}");
        assert_eq!(
            rows[1],
            vec![Some("2".into()), Some("grace".into()), Some("7.0".into())],
            "{kind}"
        );
        let sent = fake.statements.lock().unwrap().clone();
        assert!(sent.iter().any(|s| s.starts_with("MERGE INTO")), "{kind}");
        assert!(
            !sent
                .iter()
                .any(|s| s.contains("frances") || s.contains("grace")),
            "{kind}: values travel as parameters, never in the statement"
        );

        // A run whose column the table lacks fails while staging: the table is unchanged and
        // the staging table is dropped.
        std::fs::write(dir.join("in.csv"), "id,name,score,team\n8,ken,1,a\n").unwrap();
        let out = run(&dir, &write(""), &token);
        assert!(!out.status.success(), "{kind}");
        assert_eq!(rows_of(&fake, dst).len(), 3, "{kind}");
        assert!(
            !fake
                .tables
                .lock()
                .unwrap()
                .keys()
                .any(|k| k.contains("__cdp_")),
            "{kind}"
        );

        // A wrong token is refused with the warehouse's answer.
        let out = run(&dir, &read, "wrong");
        assert!(!out.status.success(), "{kind}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("PLAT-WH-002")
                || String::from_utf8_lossy(&out.stdout).contains("PLAT-WH-002"),
            "{kind}"
        );
    }
}
