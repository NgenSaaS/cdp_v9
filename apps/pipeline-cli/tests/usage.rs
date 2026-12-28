//! Usage metering per client (E38-4): a day's runs become one usage row per client, recording
//! again changes nothing, and the API serves a client's days and the administrators' CSV export.
#![cfg(feature = "it")]
use chrono::Utc;
use control::Control;
use control::queue::Outcome;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn doc(name: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '/tmp/in.csv' }} }}\n  sink: {{ connector: parquet, config: {{ path: '/tmp/out.parquet' }} }}\n"
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one story: run, meter, read, export
fn a_days_runs_become_one_usage_row_per_client() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let id = std::process::id();
    let schema = format!("cdp_it_usage_{id}");
    let mut c = Control::connect(&url, &schema).unwrap();
    for client in ["acme", "globex"] {
        c.create_account(client, client, "test").unwrap();
    }
    let now = Utc::now();
    let mut n = 0;
    // acme: two runs that wrote rows and one that failed; globex: one run.
    for (client, name, rows, ok) in [
        ("acme", "a1", 100, true),
        ("acme", "a2", 50, true),
        ("acme", "a3", 0, false),
        ("globex", "g1", 7, true),
    ] {
        let yaml = doc(name);
        let pipeline = pipeline_cli::validate_yaml(&yaml).unwrap_or_else(|e| panic!("{e:?}"));
        c.register_in(client, &pipeline, &yaml, now, None).unwrap();
        n += 1;
        c.trigger(
            &control::pipeline_key(client, name),
            now + chrono::Duration::seconds(n),
        )
        .unwrap();
        let job = c.claim("w1", 60).unwrap().expect("a run");
        let outcome = if ok {
            Outcome::Succeeded {
                run_id: format!("r{n}"),
                rows_read: rows,
                rows_written: rows,
                bytes_written: rows * 10,
                artifacts: vec![],
                lineage: None,
            }
        } else {
            Outcome::Failed {
                error: "boom".into(),
            }
        };
        c.complete(&job, "w1", &outcome).unwrap();
    }
    // The failed run has retries left: it is queued again, not finished, so it does not count yet.
    let today = now.date_naive();
    assert_eq!(c.meter_usage(today).unwrap(), 2, "two clients ran today");
    assert_eq!(c.meter_usage(today).unwrap(), 2, "recording again replaces");
    let acme = c.usage(Some("acme"), today, today).unwrap();
    assert_eq!(acme.len(), 1);
    assert_eq!(
        (
            acme[0].runs,
            acme[0].failed,
            acme[0].rows_written,
            acme[0].bytes_written
        ),
        (2, 0, 150, 1500),
        "{acme:?}"
    );
    let all = c.usage(None, today, today).unwrap();
    assert_eq!(all.len(), 2);
    assert!(
        c.usage(None, today, today - chrono::Duration::days(1))
            .is_err(),
        "from after to"
    );

    // The API: a client's days, and the export for administrators.
    let admin = format!("adm-{id}-u");
    let mut server = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_API_TOKEN", &admin)
        .env("CDP_CUSTOMER_ACCOUNTS", "required")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(server.stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let a = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    let get = |path: &str, token: &str| {
        let response = match ureq::get(&format!("http://{a}{path}"))
            .set("Authorization", &format!("Bearer {token}"))
            .call()
        {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r,
            Err(e) => panic!("{e}"),
        };
        let status = response.status();
        (status, response.into_string().unwrap_or_default())
    };
    let (status, body) = get("/v1/usage?workspace=acme", &admin);
    assert_eq!(status, 200, "{body}");
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["days"][0]["rows_written"], 150, "{body}");
    assert_eq!(body["days"].as_array().map(Vec::len), Some(1));
    let (status, csv) = get("/v1/usage/export", &admin);
    assert_eq!(status, 200);
    assert!(csv.starts_with("workspace,day,runs,"), "{csv}");
    assert!(
        csv.contains(&format!("acme,{today},2,0,150,150,1500,")),
        "{csv}"
    );
    assert!(
        csv.contains(&format!("globex,{today},1,0,7,7,70,")),
        "{csv}"
    );
    let (status, _) = get("/v1/usage?from=2026-13-01", &admin);
    assert_eq!(status, 422);

    // A client's own key sees its own days and not the export.
    let created = ureq::post(&format!("http://{a}/v1/accounts/acme/keys"))
        .set("Authorization", &format!("Bearer {admin}"))
        .send_string(&json!({"name": "usage-test", "role": "viewer"}).to_string())
        .unwrap()
        .into_string()
        .unwrap();
    let created: Value = serde_json::from_str(&created).unwrap();
    let token = created["key"].as_str().unwrap_or_default().to_owned();
    assert!(token.starts_with("cdpk_"), "{created}");
    let (status, body) = get("/v1/usage", &token);
    assert_eq!(status, 200, "{body}");
    assert!(
        body.contains("\"acme\"") && !body.contains("globex"),
        "{body}"
    );
    assert_eq!(get("/v1/usage?workspace=globex", &token).0, 403);
    assert_eq!(get("/v1/usage/export", &token).0, 403);

    let _ = server.kill();
    let _ = server.wait();
    drop(c);
    let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    client
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
