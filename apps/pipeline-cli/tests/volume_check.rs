//! Volume checks (E31-1): a run that lands far fewer rows than the source's recent average is
//! flagged in the health list and the activity feed, and the floor is set per source.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let address = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    (child, address)
}

/// Returns the status, the Retry-After header and the body.
fn call(
    address: &str,
    token: &str,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> (u16, Option<String>, Value) {
    let request = ureq::request(method, &format!("http://{address}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let result = match body {
        Some(b) => request.send_string(&b.to_string()),
        None => request.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{method} {path}: {e}"),
    };
    let status = response.status();
    let retry = response.header("retry-after").map(str::to_owned);
    let text = response.into_string().unwrap();
    (
        status,
        retry,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_run_far_below_the_recent_average_is_flagged_and_the_floor_can_be_changed() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_REQUIRE_ALL requires CDP_IT_PG_URL"
        );
        return;
    };
    let schema = format!("cdp_it_vol_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let admin = |m: &str, p: &str, b: Option<&Value>| call(&a, "t0ken", m, p, b);
    let (status, _, _) = admin(
        "PUT",
        "/v1/sources/crm",
        Some(
            &json!({"connector": "postgresql", "config": {"url": "secret://env/VOL_URL", "table": "t"}}),
        ),
    );
    assert_eq!(status, 201);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "INSERT INTO {schema}.pipelines (name, version, hash) VALUES ('ingest-default-crm', 1, 'x')"
    ))
    .unwrap();
    let run = |raw: &mut postgres::Client, n: i64, hours_ago: i64, rows: i64| {
        raw.batch_execute(&format!(
            "INSERT INTO {schema}.jobs (pipeline, version, scheduled_for, reason, state, max_attempts, rows_written, finished_at)
             VALUES ('ingest-default-crm', 1, now() - interval '{hours_ago} hours' + interval '{n} seconds', 'test', 'succeeded', 1, {rows}, now() - interval '{hours_ago} hours')"
        ))
        .unwrap();
    };
    let volume = || {
        let (_, _, h) = admin("GET", "/v1/sources/health", None);
        h["sources"].as_array().unwrap()[0]["volume"].clone()
    };
    let feed = || {
        let (_, _, f) = admin("GET", "/v1/activity?limit=50", None);
        f["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| i["kind"] == "volume_drop")
            .cloned()
            .collect::<Vec<_>>()
    };

    // Too few runs to judge.
    run(&mut raw, 1, 10, 1000);
    run(&mut raw, 2, 9, 1000);
    run(&mut raw, 3, 8, 1000);
    assert_eq!(volume()["checked"], false, "{}", volume());

    // Three normal runs and a normal latest: checked, not breached.
    run(&mut raw, 4, 7, 900);
    let v = volume();
    assert_eq!(
        (v["checked"].clone(), v["breached"].clone()),
        (json!(true), json!(false)),
        "{v}"
    );
    assert_eq!(feed().len(), 0);

    // A latest run of 100 rows against an average near 975 is flagged, without any row content.
    run(&mut raw, 5, 1, 100);
    let v = volume();
    assert_eq!(v["breached"], true, "{v}");
    assert_eq!(v["floor_percent"], 50);
    let items = feed();
    assert_eq!(items.len(), 1, "{items:?}");
    assert_eq!(items[0]["source"], "crm");
    assert!(
        items[0]["text"].as_str().unwrap().contains("100 rows"),
        "{items:?}"
    );

    // A lower floor clears it; 0 turns the check off; a bad value is refused; null restores 50.
    let put = |body: Value| admin("PUT", "/v1/sources/crm/volume", Some(&body));
    assert_eq!(put(json!({"min_percent": 5})).0, 200);
    assert_eq!(volume()["breached"], false);
    assert_eq!(put(json!({"min_percent": 0})).0, 200);
    assert_eq!(volume()["checked"], false);
    assert_eq!(put(json!({"min_percent": 101})).0, 422);
    assert_eq!(put(json!({"min_percent": "half"})).0, 422);
    let (status, _, set) = put(json!({"min_percent": null}));
    assert_eq!(
        (status, set["volume_min_percent"].clone()),
        (200, json!(50))
    );
    assert_eq!(volume()["breached"], true);
    assert_eq!(
        admin(
            "PUT",
            "/v1/sources/nope/volume",
            Some(&json!({"min_percent": 10}))
        )
        .0,
        404
    );

    let _ = child.kill();
    let _ = child.wait();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
