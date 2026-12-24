//! Mapping transforms (E20-2): the expression a mapping holds runs in the
//! generated pipeline, and the preview runs the same text itself. Both are run
//! here on awkward rows and must agree value for value.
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
        .env("CDP_SECRET_CRM", url)
        .env("CDP_SECRET_LANDING", url)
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
fn the_pipeline_and_the_preview_compute_the_same_values() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let pid = std::process::id();
    let schema = format!("cdp_it_tx_{pid}");
    let table = format!("tx_it_{pid}");
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    db.batch_execute(&format!(
        "CREATE TABLE public.{table} (id text, fn text, ln text, co text, price text, zip text);
         INSERT INTO public.{table} VALUES
           ('1', '  Ada ', 'Lovelace', '', '1,234.5', 'SW1A 1AA'),
           ('2', NULL, 'Byron', NULL, '$9', NULL),
           ('3', 'O''Neil', 'x', 'gb ', '', 'ab'),
           ('4', E'\\tTab\\t', 'Zed', 'US', '1', 'é1234'),
           ('5', 'ÉCOLE', 'Straße', '  ', '2', 'abc'),
           ('6', '', '', 'US', NULL, '')"
    ))
    .unwrap();
    let (mut child, a) = serve(&url, &schema);
    let mapping = json!({
        "first_name": "trim(fn)",
        "last_name": "upper(ln)",
        "city": "concat_ws(' ', trim(fn), ln)",
        "region": "coalesce(nullif(trim(co), ''), 'US')",
        "postal_code": "left(replace(zip, ' ', ''), 3)",
        "language": "right(ln, 2)",
        "loyalty_tier": "replace(replace(price, ',', ''), '$', '')",
        "lifecycle_stage": "lower(fn)",
        "acquisition_channel": "nullif(co, 'US')",
        "external_id": "concat_ws('-', co, zip)",
    });
    assert_eq!(
        call(
            &a,
            "PUT",
            "/v1/sources/tx?workspace=acme",
            Some(&json!({ "connector": "postgresql", "config": { "url": "secret://crm", "table": format!("public.{table}") } })),
        )
        .0,
        201
    );
    // Mistakes in an entry are refused with the attribute and the reason.
    let (status, bad) = call(
        &a,
        "PUT",
        "/v1/sources/tx/mapping?workspace=acme",
        Some(
            &json!({ "id_column": "id", "mapping": { "city": "sqrt(fn)", "region": "trim(a, b)" } }),
        ),
    );
    assert_eq!(status, 422, "{bad}");
    let text = bad.to_string();
    assert!(
        text.contains("mapping.city")
            && text.contains("not a transform")
            && text.contains("mapping.region"),
        "{text}"
    );
    let (status, plan) = call(
        &a,
        "POST",
        "/v1/sources/tx/ingestion/plan?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": mapping, "landing_secret": "landing" })),
    );
    assert_eq!(status, 200, "{plan}");
    let dir = std::env::temp_dir().join(format!("cdp-tx-{pid}"));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("ingest.yaml");
    std::fs::write(&file, plan["pipeline"].as_str().unwrap()).unwrap();
    let run = Command::new(CLI)
        .arg("run")
        .arg(&file)
        .current_dir(&dir)
        .env("CDP_SECRET_CRM", &url)
        .env("CDP_SECRET_LANDING", &url)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );

    // What the pipeline landed, row by row, against what the same text gives in Rust.
    let landed = db
        .query(
            &format!(
                "SELECT profile_id, first_name, last_name, city, region, postal_code, language,
                        loyalty_tier, lifecycle_stage, acquisition_channel, external_id
                 FROM {schema}.customer_landing_acme_tx ORDER BY profile_id"
            ),
            &[],
        )
        .unwrap();
    assert_eq!(landed.len(), 6);
    let source = db
        .query(
            &format!("SELECT id, fn, ln, co, price, zip FROM public.{table} ORDER BY id"),
            &[],
        )
        .unwrap();
    let attributes: Vec<&String> = mapping.as_object().unwrap().keys().collect();
    let mut order: Vec<&str> = vec![
        "first_name",
        "last_name",
        "city",
        "region",
        "postal_code",
        "language",
        "loyalty_tier",
        "lifecycle_stage",
        "acquisition_channel",
        "external_id",
    ];
    order.retain(|n| attributes.iter().any(|a| a.as_str() == *n));
    for (row, src) in landed.iter().zip(&source) {
        let cells: Vec<(&str, Option<String>)> = ["fn", "ln", "co", "price", "zip"]
            .iter()
            .enumerate()
            .map(|(i, n)| (*n, src.get::<_, Option<String>>(i + 1)))
            .collect();
        let get = |c: &str| {
            cells
                .iter()
                .find(|(n, _)| *n == c)
                .and_then(|(_, v)| v.clone())
        };
        for (i, attribute) in order.iter().enumerate() {
            let entry = mapping[*attribute].as_str().unwrap();
            let want = control::transforms::parse(entry).unwrap().eval(&get);
            let got: Option<String> = row.get(i + 1);
            assert_eq!(
                got,
                want,
                "row {:?}, {attribute} = {entry}",
                row.get::<_, String>(0)
            );
        }
    }

    // The preview shows the same values for the open attributes (the personal ones are masked).
    let (status, preview) = call(
        &a,
        "POST",
        "/v1/sources/tx/mapping/preview?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": mapping })),
    );
    assert_eq!(status, 200, "{preview}");
    let shown = preview["rows"].as_array().unwrap();
    assert_eq!(shown.len(), 5, "the preview reads the first five rows");
    for row in shown {
        let id = row["profile_id"].as_str().unwrap();
        let landed_row = landed.iter().find(|r| r.get::<_, String>(0) == id).unwrap();
        // region is the column 4 of the landed select, city is 3.
        let city: Option<String> = landed_row.get(3);
        let region: Option<String> = landed_row.get(4);
        let attrs = &row["attributes"];
        assert_eq!(
            attrs.get("city").and_then(Value::as_str).map(str::to_owned),
            city.filter(|c| !c.trim().is_empty()),
            "city of {id}: {row}"
        );
        assert_eq!(
            attrs
                .get("region")
                .and_then(Value::as_str)
                .map(str::to_owned),
            region.filter(|c| !c.trim().is_empty()),
            "region of {id}: {row}"
        );
    }
    let _ = child.kill();
    db.batch_execute(&format!(
        "DROP SCHEMA {schema} CASCADE; DROP TABLE public.{table}"
    ))
    .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
