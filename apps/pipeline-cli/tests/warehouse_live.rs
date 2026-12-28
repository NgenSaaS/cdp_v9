//! The Snowflake, Databricks and `BigQuery` connectors against real accounts (E39-4). CI has no
//! warehouse accounts, so this runs only where an operator sets the variables below for a
//! test account; a warehouse without them is skipped and named as skipped. It creates a table
//! with a unique name, writes, upserts and reads through pipelines, checks that a failed run
//! leaves the table as it was, and drops the table.
//!
//! ```text
//! CDP_LIVE_SNOWFLAKE_URL=https://<account>.snowflakecomputing.com
//! CDP_LIVE_SNOWFLAKE_TOKEN=<programmatic access token>
//! CDP_LIVE_SNOWFLAKE_SCHEMA=<DATABASE.SCHEMA the token may create tables in>
//! CDP_LIVE_SNOWFLAKE_WAREHOUSE=<warehouse>        (and optionally CDP_LIVE_SNOWFLAKE_ROLE)
//!
//! CDP_LIVE_DATABRICKS_URL=https://<workspace>.cloud.databricks.com
//! CDP_LIVE_DATABRICKS_TOKEN=<token>
//! CDP_LIVE_DATABRICKS_SCHEMA=<catalog.schema>
//! CDP_LIVE_DATABRICKS_WAREHOUSE_ID=<SQL warehouse id>
//!
//! CDP_LIVE_BIGQUERY_TOKEN=<OAuth access token, e.g. gcloud auth print-access-token>
//! CDP_LIVE_BIGQUERY_PROJECT=<project>
//! CDP_LIVE_BIGQUERY_SCHEMA=<dataset>                (and optionally CDP_LIVE_BIGQUERY_LOCATION)
//!
//! cargo test -p pipeline-cli --test warehouse_live -- --nocapture
//! ```
use connectors::warehouse_io::{Kind, execute};
use serde_json::{Value, json};
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;

struct Account {
    kind: Kind,
    name: &'static str,
    /// The pipeline config's connection part, with the token as a secret reference.
    connection: String,
    /// The same settings for the in-process set-up statements, with the token itself.
    config: Value,
    schema: String,
    token_variable: String,
    types: [&'static str; 3],
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn account(name: &'static str) -> Option<Account> {
    let upper = name.to_ascii_uppercase();
    let get = |key: &str| var(&format!("CDP_LIVE_{upper}_{key}"));
    let token_variable = format!("CDP_LIVE_{upper}_TOKEN");
    let token = var(&token_variable)?;
    let schema = get("SCHEMA")?;
    let (kind, url, extra, types) = match name {
        "snowflake" => {
            let mut extra = json!({ "warehouse": get("WAREHOUSE")? });
            if let Some(role) = get("ROLE") {
                extra["role"] = json!(role);
            }
            (
                Kind::Snowflake,
                get("URL")?,
                extra,
                ["NUMBER(38,0)", "VARCHAR", "FLOAT"],
            )
        }
        "databricks" => (
            Kind::Databricks,
            get("URL")?,
            json!({ "warehouse_id": get("WAREHOUSE_ID")? }),
            ["BIGINT", "STRING", "DOUBLE"],
        ),
        _ => {
            let mut extra = json!({ "project": get("PROJECT")? });
            if let Some(location) = get("LOCATION") {
                extra["location"] = json!(location);
            }
            (
                Kind::BigQuery,
                "https://bigquery.googleapis.com".to_owned(),
                extra,
                ["INT64", "STRING", "FLOAT64"],
            )
        }
    };
    let mut config = extra.clone();
    config["url"] = json!(url);
    config["token"] = json!(token);
    let mut connection = format!("url: '{url}', token: 'secret://env/{token_variable}'");
    for (key, value) in extra.as_object().into_iter().flatten() {
        let _ = write!(
            connection,
            ", {key}: '{}'",
            value.as_str().unwrap_or_default()
        );
    }
    Some(Account {
        kind,
        name,
        connection,
        config,
        schema,
        token_variable,
        types,
    })
}

fn run(dir: &Path, account: &Account, yaml: &str) -> std::process::Output {
    let file = dir.join("p.yaml");
    std::fs::write(&file, yaml).unwrap();
    let token = account.config["token"].as_str().unwrap_or_default();
    Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["run", file.to_str().unwrap()])
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env(&account.token_variable, token)
        .output()
        .unwrap()
}

fn ok(name: &str, out: &std::process::Output) {
    assert!(
        out.status.success(),
        "{name}: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The rows of the table, as `id,name,score` lines in id order.
fn rows(dir: &Path, account: &Account, table: &str) -> Vec<String> {
    let read = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: live-read }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: {n}, config: {{ {c}, query: 'SELECT id, name, score FROM {table} ORDER BY id' }} }}\n  sink: {{ connector: csv, config: {{ path: '{d}/out.csv' }} }}\n",
        n = account.name,
        c = account.connection,
        d = dir.display()
    );
    let _ = std::fs::remove_file(dir.join("out.csv"));
    ok(account.name, &run(dir, account, &read));
    std::fs::read_to_string(dir.join("out.csv"))
        .unwrap()
        .lines()
        .skip(1)
        .map(str::to_owned)
        .collect()
}

fn write(dir: &Path, account: &Account, table: &str, mode: &str) -> std::process::Output {
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: live-write }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{d}/in.csv' }} }}\n  transformations:\n    - {{ type: cast, field: id, to: integer }}\n    - {{ type: cast, field: score, to: float }}\n  sink: {{ connector: {n}, config: {{ {c}, table: {table}{mode} }} }}\n",
        n = account.name,
        c = account.connection,
        d = dir.display()
    );
    run(dir, account, &yaml)
}

fn check(account: &Account) {
    let dir =
        std::env::temp_dir().join(format!("cdp-live-{}-{}", account.name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let table = format!("{}.cdp_live_{}", account.schema, std::process::id());
    let [int, text, float] = account.types;
    execute(
        account.kind,
        &account.config,
        &format!("CREATE TABLE {table} (id {int}, name {text}, score {float})"),
    )
    .unwrap_or_else(|e| panic!("{}: create the test table: {e}", account.name));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        std::fs::write(dir.join("in.csv"), "id,name,score\n1,ada,1.5\n2,grace,2\n").unwrap();
        ok(account.name, &write(&dir, account, &table, ""));
        assert_eq!(
            rows(&dir, account, &table),
            ["1,ada,1.5", "2,grace,2.0"],
            "{}",
            account.name
        );

        std::fs::write(
            dir.join("in.csv"),
            "id,name,score\n2,grace,9\n3,edsger,3\n2,grace,7\n",
        )
        .unwrap();
        ok(
            account.name,
            &write(&dir, account, &table, ", mode: upsert, keys: [id]"),
        );
        assert_eq!(
            rows(&dir, account, &table),
            ["1,ada,1.5", "2,grace,7.0", "3,edsger,3.0"],
            "{}",
            account.name
        );

        std::fs::write(dir.join("in.csv"), "id,name,score,team\n8,ken,1,a\n").unwrap();
        assert!(
            !write(&dir, account, &table, "").status.success(),
            "{}",
            account.name
        );
        assert_eq!(
            rows(&dir, account, &table).len(),
            3,
            "{}: unchanged",
            account.name
        );
    }));
    let dropped = execute(
        account.kind,
        &account.config,
        &format!("DROP TABLE IF EXISTS {table}"),
    );
    let _ = std::fs::remove_dir_all(&dir);
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
    dropped.unwrap_or_else(|e| panic!("{}: drop {table}: {e}", account.name));
    eprintln!(
        "{}: passed (append, upsert, read, a failed run left the table unchanged)",
        account.name
    );
}

#[test]
fn each_configured_warehouse_passes_against_its_live_api() {
    let mut ran = 0;
    for name in ["snowflake", "databricks", "bigquery"] {
        match account(name) {
            Some(account) => {
                check(&account);
                ran += 1;
            }
            None => eprintln!(
                "{name}: skipped (its CDP_LIVE_{} settings are not all set)",
                name.to_ascii_uppercase()
            ),
        }
    }
    eprintln!("{ran} of 3 warehouses checked live");
}
