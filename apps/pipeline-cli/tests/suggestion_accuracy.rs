//! Suggestion accuracy (E20-3): what people do with a suggestion is counted when they save the
//! mapping, per workspace, without a value or a column name in the record.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
        .env("CDP_SECRET_CRM", url)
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

fn call(a: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let r =
        ureq::request(method, &format!("http://{a}{path}")).set("Authorization", "Bearer t0ken");
    let result = match body {
        Some(b) => r.send_string(&b.to_string()),
        None => r.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{method} {path}: {e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario, read top to bottom
fn what_people_keep_change_and_drop_is_counted_per_workspace() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let pid = std::process::id();
    let schema = format!("cdp_it_sacc_{pid}");
    let table = format!("sacc_it_{pid}");
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    db.batch_execute(&format!(
        "CREATE TABLE public.{table} (customer_id integer, email_address text, fname text, surname text, city text, zip text);
         INSERT INTO public.{table} VALUES (1, 'a@x.test', 'Ada', 'Lovelace', 'London', 'SW1A 1AA'), (2, 'b@y.test', 'Bo', 'Ng', 'Oslo', '0150')"
    ))
    .unwrap();
    let (mut child, a) = serve(&url, &schema);
    for ws in ["acme", "other"] {
        let (status, body) = call(
            &a,
            "PUT",
            &format!("/v1/sources/crm?workspace={ws}"),
            Some(
                &json!({ "connector": "postgresql", "config": { "url": "secret://crm", "table": format!("public.{table}") } }),
            ),
        );
        assert_eq!(status, 201, "{body}");
    }

    // Nothing compared yet: no ratio is invented.
    let (status, none) = call(
        &a,
        "GET",
        "/v1/mapping/suggestions/accuracy?workspace=acme",
        None,
    );
    assert_eq!(status, 200, "{none}");
    assert_eq!(none["overall"]["suggested"], 0, "{none}");
    assert!(none["overall"]["precision"].is_null() && none["overall"]["recall"].is_null());

    let (status, suggestion) = call(
        &a,
        "POST",
        "/v1/sources/crm/mapping/suggest?workspace=acme",
        None,
    );
    assert_eq!(status, 200, "{suggestion}");
    let links = suggestion["links"].as_array().unwrap();
    assert!(links.len() >= 4, "{suggestion}");
    // Keep the first, wrap the second in a transform (still kept), point the third elsewhere,
    // drop the rest, and add an attribute nobody suggested.
    let mut saved = serde_json::Map::new();
    saved.insert(
        links[0]["attribute"].as_str().unwrap().to_owned(),
        links[0]["column"].clone(),
    );
    saved.insert(
        links[1]["attribute"].as_str().unwrap().to_owned(),
        json!(format!("trim({})", links[1]["column"].as_str().unwrap())),
    );
    saved.insert(
        links[2]["attribute"].as_str().unwrap().to_owned(),
        json!("zip"),
    );
    let extra = ["region", "country", "language", "lifecycle_stage"]
        .into_iter()
        .find(|n| links.iter().all(|l| l["attribute"] != *n))
        .unwrap();
    saved.insert(extra.to_owned(), json!("zip"));
    let (status, put) = call(
        &a,
        "PUT",
        "/v1/sources/crm/mapping?workspace=acme",
        Some(&json!({ "id_column": "customer_id", "mapping": saved })),
    );
    assert_eq!(status, 201, "{put}");
    let dropped = i64::try_from(links.len()).unwrap() - 3;
    let (_, acc) = call(
        &a,
        "GET",
        "/v1/mapping/suggestions/accuracy?workspace=acme",
        None,
    );
    let o = &acc["overall"];
    assert_eq!(
        (
            o["kept"].as_i64(),
            o["changed"].as_i64(),
            o["dropped"].as_i64(),
            o["added"].as_i64()
        ),
        (Some(2), Some(1), Some(dropped), Some(1)),
        "{acc}"
    );
    let suggested = 3 + dropped;
    assert_eq!(o["suggested"], suggested);
    assert_eq!(
        o["precision"].as_f64(),
        Some((2.0 / f64::from(i32::try_from(suggested).unwrap()) * 100.0).round() / 100.0),
        "{acc}"
    );
    assert_eq!(
        o["recall"].as_f64(),
        Some(0.5),
        "kept 2 of the 4 attributes saved: {acc}"
    );
    let bands: i64 = acc["by_confidence"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["suggested"].as_i64().unwrap())
        .sum();
    assert_eq!(bands, suggested, "every suggested link is in a band: {acc}");
    assert!(
        !acc.to_string().contains("zip") && !acc.to_string().contains("Lovelace"),
        "no column or value: {acc}"
    );

    // A later save is not compared with the same suggestion again, and another workspace is its own.
    saved.insert("city".to_owned(), json!("city"));
    let (status, _) = call(
        &a,
        "PUT",
        "/v1/sources/crm/mapping?workspace=acme",
        Some(&json!({ "id_column": "customer_id", "mapping": saved })),
    );
    assert_eq!(status, 201);
    let (_, again) = call(
        &a,
        "GET",
        "/v1/mapping/suggestions/accuracy?workspace=acme",
        None,
    );
    assert_eq!(
        again["overall"], acc["overall"],
        "one suggestion is compared once"
    );
    let (_, other) = call(
        &a,
        "GET",
        "/v1/mapping/suggestions/accuracy?workspace=other",
        None,
    );
    assert_eq!(other["overall"]["suggested"], 0, "{other}");

    let _ = child.kill();
    let _ = child.wait();
    db.batch_execute(&format!(
        "DROP SCHEMA {schema} CASCADE; DROP TABLE public.{table}"
    ))
    .unwrap();
}
