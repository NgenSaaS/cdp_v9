//! Data sources (E18): registered with secret references only, tested step
//! by step, and read for their schema. The server runs as a process so the
//! secrets it resolves come from its own environment, as in deployment.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url
}

fn serve(url: &str, schema: &str) -> (Child, String) {
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
        .env("CDP_SOURCE_FILE_ROOT", std::env::temp_dir())
        .env("CDP_SECRET_CRM", url)
        .env("CDP_SECRET_DEAD", "postgres://nobody@127.0.0.1:1/none")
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

fn call(address: &str, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let request = ureq::request(method, &format!("http://{address}{path}"))
        .set("Authorization", "Bearer t0ken");
    let result = match body {
        Some(b) => request.send_string(&b.to_string()),
        None => request.call(),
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

/// A request with a binary body and answer.
fn call_bytes(address: &str, method: &str, path: &str, body: Option<&[u8]>) -> (u16, Vec<u8>) {
    let request = ureq::request(method, &format!("http://{address}{path}"))
        .set("Authorization", "Bearer t0ken");
    let result = match body {
        Some(b) => request.send_bytes(b),
        None => request.call(),
    };
    let response = match result {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{method} {path}: {e}"),
    };
    let status = response.status();
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut response.into_reader(), &mut bytes).unwrap();
    (status, bytes)
}

fn workbook(id_column: &str, links: &[(&str, &str)]) -> Vec<u8> {
    let mut book = rust_xlsxwriter::Workbook::new();
    let sheet = book.add_worksheet();
    sheet.set_name("Mapping").unwrap();
    sheet.write_string(0, 0, "attribute").unwrap();
    sheet.write_string(0, 1, "source_column").unwrap();
    for (i, (a, c)) in links.iter().enumerate() {
        sheet
            .write_string(u32::try_from(i + 1).unwrap(), 0, *a)
            .unwrap();
        sheet
            .write_string(u32::try_from(i + 1).unwrap(), 1, *c)
            .unwrap();
    }
    let info = book.add_worksheet();
    info.set_name("Source").unwrap();
    info.write_string(0, 0, "setting").unwrap();
    info.write_string(0, 1, "value").unwrap();
    info.write_string(1, 0, "id_column").unwrap();
    info.write_string(1, 1, id_column).unwrap();
    book.save_to_buffer().unwrap()
}

fn sql(url: &str, statements: &str) {
    let mut client = connectors::pg::connect(url, &Value::Null).unwrap().0;
    client.batch_execute(statements).unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story: register, test, read, refuse, remove
fn a_source_is_registered_tested_read_and_removed() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_src_{}", std::process::id());
    let table = format!("src_it_{}", std::process::id());
    sql(
        &url,
        &format!("CREATE TABLE public.{table} (id int NOT NULL, email text)"),
    );
    let (mut child, address) = serve(&url, &schema);
    let a = address.as_str();

    // Credentials are refused, references accepted.
    let (status, body) = call(
        a,
        "PUT",
        "/v1/sources/crm?workspace=acme",
        Some(&json!({ "connector": "postgresql", "config": { "url": "postgres://u:pw@db/x" } })),
    );
    assert_eq!(status, 422, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-SECRET-001");
    let config = json!({ "url": "secret://crm", "table": format!("public.{table}") });
    let (status, body) = call(
        a,
        "PUT",
        "/v1/sources/crm?workspace=acme",
        Some(&json!({ "connector": "postgresql", "config": config, "owner": "data-team" })),
    );
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["config"]["url"], "secret://crm");

    // The test passes step by step and never shows what the secret holds.
    let (status, result) = call(a, "POST", "/v1/sources/crm/test?workspace=acme", None);
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["ok"], true, "{result}");
    let names: Vec<&str> = result["checks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["secrets", "connect", "read"]);
    assert!(!result.to_string().contains("platform:platform"));
    let (_, kept) = call(a, "GET", "/v1/sources/crm?workspace=acme", None);
    assert_eq!(kept["last_test"]["ok"], true, "the result is kept");

    // Schema discovery.
    let (status, found) = call(
        a,
        "GET",
        "/v1/sources/crm/schema?workspace=acme&schema=public",
        None,
    );
    assert_eq!(status, 200, "{found}");
    let tables = found["tables"].as_array().unwrap();
    let mine = tables.iter().find(|t| t["table"] == table).expect("table");
    assert_eq!(
        mine["columns"][0],
        json!({ "name": "id", "type": "integer", "nullable": false })
    );
    assert_eq!(mine["columns"][1]["name"], "email");
    assert_eq!(mine["columns"][1]["nullable"], true);

    // Samples of one table: the shape of each value, never the value.
    sql(
        &url,
        &format!("INSERT INTO public.{table} VALUES (7, 'Ada.Lovelace@Example.test'), (8, NULL)"),
    );
    let (status, sampled) = call(
        a,
        "GET",
        &format!(
            "/v1/sources/crm/schema?workspace=acme&schema=public&table=public.{table}&samples=3"
        ),
        None,
    );
    assert_eq!(status, 200, "{sampled}");
    assert_eq!(
        sampled["tables"].as_array().unwrap().len(),
        1,
        "only the named table"
    );
    assert_eq!(
        sampled["tables"][0]["columns"][0]["samples"],
        json!(["9", "9"]),
        "{sampled}"
    );
    assert_eq!(
        sampled["tables"][0]["columns"][1]["samples"],
        json!(["Aaa.Aaaaaaaa@Aaaaaaa.aaa"]),
        "a NULL is not a sample: {sampled}"
    );
    assert!(!sampled.to_string().contains("Lovelace"));
    let (status, nope) = call(
        a,
        "GET",
        "/v1/sources/crm/schema?workspace=acme&table=public.no_such_table&samples=3",
        None,
    );
    assert_eq!(status, 422, "{nope}");

    // Failures say which step and what to do.
    let put = |name: &str, config: &Value| {
        let (s, _) = call(
            a,
            "PUT",
            &format!("/v1/sources/{name}?workspace=acme"),
            Some(&json!({ "connector": "postgresql", "config": config })),
        );
        assert_eq!(s, 201);
        call(
            a,
            "POST",
            &format!("/v1/sources/{name}/test?workspace=acme"),
            None,
        )
        .1
    };
    let missing = put("nosecret", &json!({ "url": "secret://not-set" }));
    assert_eq!(missing["ok"], false);
    assert_eq!(
        missing["checks"].as_array().unwrap().len(),
        1,
        "stops at the first failure"
    );
    assert_eq!(missing["checks"][0]["code"], "PLAT-DSRC-102");
    assert!(missing["checks"][0]["remediation"].is_string());
    let dead = put("dead", &json!({ "url": "secret://dead" }));
    assert_eq!(dead["ok"], false);
    assert_eq!(dead["checks"][1]["name"], "connect");
    assert_eq!(dead["checks"][1]["code"], "PLAT-PG-001");
    let denied = put(
        "notable",
        &json!({ "url": "secret://crm", "table": "public.no_such_table" }),
    );
    assert_eq!(denied["checks"][2]["code"], "PLAT-DSRC-103");
    let other = {
        let (s, _) = call(
            a,
            "PUT",
            "/v1/sources/kafka-feed?workspace=acme",
            Some(&json!({ "connector": "kafka", "config": {} })),
        );
        assert_eq!(s, 201);
        call(
            a,
            "POST",
            "/v1/sources/kafka-feed/test?workspace=acme",
            None,
        )
        .1
    };
    assert_eq!(other["checks"][1]["code"], "PLAT-DSRC-100");

    // Workspaces are separate; removal is final.
    let (_, list) = call(a, "GET", "/v1/sources?workspace=acme", None);
    assert_eq!(list.as_array().unwrap().len(), 5);
    let (_, list) = call(a, "GET", "/v1/sources?workspace=other", None);
    assert_eq!(list, json!([]));
    let (status, _) = call(a, "GET", "/v1/sources/crm", None);
    assert_eq!(status, 404, "crm is in acme, not default");
    let (status, _) = call(a, "DELETE", "/v1/sources/crm?workspace=acme", None);
    assert_eq!(status, 200);
    let (status, _) = call(a, "DELETE", "/v1/sources/crm?workspace=acme", None);
    assert_eq!(status, 404);

    // The audit log names the actions, never the configuration's values.
    let (_, log) = call(a, "GET", "/v1/audit?limit=100", None);
    let entries = log.as_array().unwrap();
    assert!(
        entries
            .iter()
            .any(|e| e["action"] == "source.test" && e["detail"] == "acme/crm: ok")
    );
    assert!(
        entries
            .iter()
            .any(|e| e["action"] == "source.test" && e["detail"] == "acme/dead: failed")
    );
    assert!(
        entries
            .iter()
            .any(|e| e["action"] == "source.delete" && e["outcome"] == "succeeded")
    );
    assert!(!log.to_string().contains("platform:platform"));

    child.kill().unwrap();
    let _ = child.wait();
    sql(
        &url,
        &format!("DROP TABLE public.{table}; DROP SCHEMA {schema} CASCADE"),
    );
}

#[test]
#[allow(clippy::too_many_lines)] // one story: plan, run the pipeline, promote, rerun
fn a_source_table_becomes_profiles_through_a_pipeline_and_a_checked_promotion() {
    let Some(url) = database() else {
        return;
    };
    let pid = std::process::id();
    let schema = format!("cdp_it_ing_{pid}");
    let table = format!("ing_people_{pid}");
    sql(
        &url,
        &format!(
            "CREATE TABLE public.{table} (id text, em text, nm text, ltv text, verified text, born text, town text);
             INSERT INTO public.{table} VALUES
               ('1', 'Ada@Example.test', 'Ada', '12.5', 'true', '1990-01-02', 'London'),
               ('2', 'not-an-email', 'Bob', '3', 'false', NULL, 'Oslo'),
               ('3', 'cy@example.test', 'Cy', 'abc', 'maybe', '1990-13-45', 'Rome');"
        ),
    );
    let (mut child, address) = serve(&url, &schema);
    let a = address.as_str();
    let (status, _) = call(
        a,
        "PUT",
        "/v1/sources/crm?workspace=acme",
        Some(
            &json!({ "connector": "postgresql", "config": { "url": "secret://crm", "table": format!("public.{table}") } }),
        ),
    );
    assert_eq!(status, 201);

    // Refused plans say why.
    let (status, body) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/plan?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": { "shoe_size": "x" } })),
    );
    assert_eq!(status, 422, "{body}");

    let mapping = json!({
        "email": "em", "first_name": "nm", "lifetime_value": "ltv",
        "email_verified": "verified", "birth_date": "born", "city": "town",
    });
    let (status, plan) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/plan?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": mapping, "landing_secret": "landing" })),
    );
    assert_eq!(status, 200, "{plan}");
    assert_eq!(plan["mapping_version"], 1);

    // A schedule without registering is refused; with it, the pipeline is in the registry with
    // its next fire time, and asking again changes nothing.
    let asked = |body: Value| {
        call(
            a,
            "POST",
            "/v1/sources/crm/ingestion/plan?workspace=acme",
            Some(&body),
        )
    };
    let (status, refused) = asked(
        json!({ "id_column": "id", "mapping": mapping, "landing_secret": "landing", "schedule": {"cron": "0 * * * *"} }),
    );
    assert_eq!(status, 422, "{refused}");
    let body = json!({ "id_column": "id", "mapping": mapping, "landing_secret": "landing",
        "register": true, "schedule": {"cron": "0 * * * *", "timezone": "UTC"} });
    let (status, scheduled) = asked(body.clone());
    assert_eq!(status, 200, "{scheduled}");
    assert_eq!(
        scheduled["registered"]["name"], "ingest-acme-crm",
        "{scheduled}"
    );
    assert_eq!(scheduled["registered"]["changed"], true, "{scheduled}");
    assert!(
        scheduled["registered"]["next_fire_at"].is_string(),
        "{scheduled}"
    );
    let (status, listed) = call(a, "GET", "/v1/pipelines", None);
    assert_eq!(status, 200);
    assert!(listed.to_string().contains("ingest-acme-crm"), "{listed}");
    let (_, again) = asked(body);
    assert_eq!(again["registered"]["changed"], false, "{again}");
    let (status, bad) = asked(
        json!({ "id_column": "id", "mapping": mapping, "landing_secret": "landing",
            "register": true, "schedule": {"cron": "not a cron"} }),
    );
    assert_eq!(status, 422, "{bad}");

    // Suggestions come from the names, types and values, and repeat none of them.
    let (status, suggestions) = call(
        a,
        "POST",
        "/v1/sources/crm/mapping/suggest?workspace=acme",
        None,
    );
    assert_eq!(status, 200, "{suggestions}");
    assert_eq!(suggestions["suggested"], true);
    assert_eq!(suggestions["id_column"], "id");
    let link = |attribute: &str| {
        suggestions["links"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["attribute"] == attribute)
            .map(|l| l["column"].clone())
    };
    assert_eq!(
        link("first_name"),
        None,
        "'nm' is not a name anyone can read"
    );
    assert_eq!(
        link("lifetime_value"),
        Some(json!("ltv")),
        "ltv is a usual name for lifetime value"
    );
    assert_eq!(link("city"), Some(json!("town")));
    assert!(
        !suggestions.to_string().contains("example.test"),
        "no sample value is returned"
    );
    let (status, _) = call(
        a,
        "POST",
        "/v1/sources/missing/mapping/suggest?workspace=acme",
        None,
    );
    assert_eq!(status, 404);

    // The preview applies the promotion's checks to the first rows, masked.
    let (status, preview) = call(
        a,
        "POST",
        "/v1/sources/crm/mapping/preview?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": mapping })),
    );
    assert_eq!(status, 200, "{preview}");
    let rows = preview["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    let good: Vec<_> = rows.iter().filter(|r| r["ok"] == true).collect();
    assert_eq!(
        good.len(),
        1,
        "the same one row a promotion accepts: {preview}"
    );
    assert_eq!(good[0]["profile_id"], "1");
    assert_eq!(good[0]["attributes"]["email"], "a***@e***.test", "masked");
    assert_eq!(good[0]["attributes"]["lifetime_value"], 12.5);
    assert!(!preview.to_string().contains("Ada@") && !preview.to_string().contains("ada@"));
    let refused = rows.iter().find(|r| r["profile_id"] == "2").unwrap();
    assert!(
        refused["reasons"].to_string().contains("email"),
        "{refused}"
    );
    let (status, bad) = call(
        a,
        "POST",
        "/v1/sources/crm/mapping/preview?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": { "nope": "x" } })),
    );
    assert_eq!(status, 422, "{bad}");
    // Columns the table does not have are all named at once, with the ones it has.
    let (status, missing) = call(
        a,
        "POST",
        "/v1/sources/crm/mapping/preview?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": { "email": "no_such", "city": "also_no" } })),
    );
    assert!(status >= 400, "{missing}");
    let text = missing.to_string();
    assert!(
        text.contains("PLAT-DSRC-104") && text.contains("no_such") && text.contains("also_no"),
        "{missing}"
    );

    // The mapping is versioned. v1 was used by that plan and never changes.
    let (status, v1) = call(a, "GET", "/v1/sources/crm/mapping?workspace=acme", None);
    assert_eq!(status, 200);
    assert!(v1["used_at"].is_string(), "{v1}");
    let (status, same) = call(
        a,
        "PUT",
        "/v1/sources/crm/mapping?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": mapping })),
    );
    assert_eq!(
        (status, same["version"].clone()),
        (200, json!(1)),
        "same mapping, same version"
    );
    let mut changed = mapping.clone();
    changed["city"] = json!("nm");
    let (status, v2) = call(
        a,
        "PUT",
        "/v1/sources/crm/mapping?workspace=acme",
        Some(&json!({ "id_column": "id", "mapping": changed })),
    );
    assert_eq!((status, v2["version"].clone()), (201, json!(2)));
    assert!(v2["used_at"].is_null());
    let (_, again) = call(
        a,
        "GET",
        "/v1/sources/crm/mapping?workspace=acme&version=1",
        None,
    );
    assert_eq!(again["mapping"], mapping, "v1 is unchanged");
    let (_, list) = call(
        a,
        "GET",
        "/v1/sources/crm/mapping/versions?workspace=acme",
        None,
    );
    assert_eq!(list.as_array().unwrap().len(), 2);
    let (status, bad) = call(
        a,
        "PUT",
        "/v1/sources/crm/mapping?workspace=acme",
        Some(&json!({ "id_column": "id; drop", "mapping": { "email": "em", "nope": "x" } })),
    );
    assert_eq!(status, 422, "{bad}");
    assert!(
        bad.to_string().contains("nope") && bad.to_string().contains("id_column"),
        "every reason is listed: {bad}"
    );
    let (status, _) = call(
        a,
        "GET",
        "/v1/sources/crm/mapping?workspace=acme&version=9",
        None,
    );
    assert_eq!(status, 404);
    // The mapping as a workbook, and back: every link survives.
    let (status, book) = call_bytes(
        a,
        "GET",
        "/v1/sources/crm/mapping/workbook?workspace=acme&version=1",
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(&book[..2], b"PK", "an .xlsx is a zip");
    let (status, back) = call_bytes(
        a,
        "PUT",
        "/v1/sources/crm/mapping/workbook?workspace=acme",
        Some(&book),
    );
    assert_eq!(
        status, 201,
        "v1's content differs from the latest, so it is a new version"
    );
    let back: Value = serde_json::from_slice(&back).unwrap();
    assert_eq!(
        back["mapping"], mapping,
        "the round trip keeps every mapping"
    );
    assert_eq!(back["id_column"], "id");
    let (status, _) = call_bytes(
        a,
        "PUT",
        "/v1/sources/crm/mapping/workbook?workspace=acme",
        Some(&book),
    );
    assert_eq!(status, 200, "the same workbook again changes nothing");
    // An analyst's edit: one attribute moved, one added.
    let edited = workbook(
        "id",
        &[("email", "em"), ("city", "town"), ("first_name", "nm")],
    );
    let (status, out) = call_bytes(
        a,
        "PUT",
        "/v1/sources/crm/mapping/workbook?workspace=acme",
        Some(&edited),
    );
    assert_eq!(status, 201);
    let out: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(
        out["mapping"],
        json!({ "email": "em", "city": "town", "first_name": "nm" })
    );
    // Refusals say why, and nothing is saved.
    let bad = workbook(
        "id",
        &[("email", "em"), ("email", "nm"), ("shoe_size", "x")],
    );
    let (status, out) = call_bytes(
        a,
        "PUT",
        "/v1/sources/crm/mapping/workbook?workspace=acme",
        Some(&bad),
    );
    assert_eq!(status, 422, "{}", String::from_utf8_lossy(&out));
    assert!(String::from_utf8_lossy(&out).contains("listed twice"));
    let (status, out) = call_bytes(
        a,
        "PUT",
        "/v1/sources/crm/mapping/workbook?workspace=acme",
        Some(b"not a workbook"),
    );
    assert_eq!(status, 422, "{}", String::from_utf8_lossy(&out));
    let (_, list) = call(
        a,
        "GET",
        "/v1/sources/crm/mapping/versions?workspace=acme",
        None,
    );
    assert_eq!(
        list.as_array().unwrap().len(),
        4,
        "v1, v2, v3 (the v1 workbook) and v4 (the edit)"
    );
    // The next assertions use v1 explicitly.

    // Plan from the stored v1 (not the latest) and run that.
    let (status, plan) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/plan?workspace=acme",
        Some(&json!({ "mapping_version": 1, "landing_secret": "landing" })),
    );
    assert_eq!(
        (status, plan["mapping_version"].clone()),
        (200, json!(1)),
        "{plan}"
    );
    let yaml = plan["pipeline"].as_str().unwrap();
    assert!(
        yaml.contains("secret://crm") && !yaml.contains("platform:platform"),
        "references only"
    );

    // The pipeline is an ordinary one: run it with the CLI.
    let dir = std::env::temp_dir().join(format!("cdp-ingest-{pid}"));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("ingest.yaml");
    std::fs::write(&file, yaml).unwrap();
    let run = Command::new(CLI)
        .arg("run")
        .arg(&file)
        .current_dir(&dir)
        .env("CDP_SECRET_CRM", &url)
        .env("CDP_SECRET_LANDING", &url)
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&run.stdout);
    assert!(
        run.status.success(),
        "{out}\n{}",
        String::from_utf8_lossy(&run.stderr)
    );
    assert!(
        out.contains("rows_read=3") && out.contains("rows_written=3"),
        "{out}"
    );

    // Promotion validates: one good, two refused with reasons.
    let (status, done) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/promote?workspace=acme",
        None,
    );
    assert_eq!(status, 200, "{done}");
    assert_eq!(
        done,
        json!({ "read": 3, "created": 1, "replaced": 0, "unchanged": 0, "rejected": 2, "warned": 0 })
    );
    let (_, ada) = call(a, "GET", "/v1/customers/1?workspace=acme", None);
    assert_eq!(ada["attributes"]["email"], "a***@e***.test");
    assert_eq!(ada["attributes"]["lifetime_value"], 12.5);
    assert_eq!(ada["attributes"]["email_verified"], true);
    assert_eq!(ada["attributes"]["city"], "London");
    let (status, _) = call(a, "GET", "/v1/customers/2?workspace=acme", None);
    assert_eq!(status, 404, "a refused row is not a profile");

    let mut client = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    client
        .batch_execute("SELECT set_config('cdp.workspace', 'acme', false)")
        .unwrap();
    let rejects = client
        .query(
            &format!("SELECT profile_id, reasons::text FROM {schema}.customer_rejects ORDER BY profile_id"),
            &[],
        )
        .unwrap();
    assert_eq!(rejects.len(), 2);
    let reasons: String = rejects[1].get(1);
    assert!(
        reasons.contains("lifetime_value") && reasons.contains("email_verified"),
        "{reasons}"
    );
    let left: i64 = client
        .query_one(
            &format!("SELECT count(*) FROM {schema}.customer_landing_acme_crm"),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(left, 0, "no personal data is left in the landing table");

    // The failed records are in the quarantine store: rule, masked value, source.
    let (status, failed) = call(
        a,
        "GET",
        "/v1/quality/failed?workspace=acme&source=crm",
        None,
    );
    assert_eq!(status, 200, "{failed}");
    assert_eq!(failed["counts"]["open"], 2, "{failed}");
    let records = failed["records"].as_array().unwrap();
    assert_eq!(records.len(), 2);
    assert!(records.iter().all(|r| r["source"] == "crm"), "{failed}");
    let one = records
        .iter()
        .find(|r| r["rules"].to_string().contains("lifetime_value"))
        .expect("the row that failed on lifetime_value");
    assert!(
        one["failed_values"].get("lifetime_value").is_some(),
        "{one}"
    );
    // Running promotion again does not pile up a second copy.
    let (_, _) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/promote?workspace=acme",
        None,
    );
    let (_, still) = call(a, "GET", "/v1/quality/failed?workspace=acme", None);
    assert_eq!(still["records"].as_array().unwrap().len(), 2);
    // Another workspace sees none of them.
    let (_, other) = call(a, "GET", "/v1/quality/failed?workspace=other", None);
    assert_eq!(other["records"].as_array().unwrap().len(), 0, "{other}");
    // Dismissing is audited, final, and a bad id is a 404.
    let id = one["id"].as_i64().unwrap();
    let (status, _) = call(
        a,
        "POST",
        &format!("/v1/quality/failed/{id}/dismiss?workspace=acme"),
        Some(&json!({"note": "known bad export"})),
    );
    assert_eq!(status, 200);
    let (status, _) = call(
        a,
        "POST",
        &format!("/v1/quality/failed/{id}/dismiss?workspace=acme"),
        None,
    );
    assert_eq!(status, 404, "already dismissed");
    let (_, after) = call(
        a,
        "GET",
        "/v1/quality/failed?workspace=acme&status=dismissed",
        None,
    );
    assert_eq!(after["records"][0]["note"], "known bad export");

    // Running it all again changes nothing: the same counts, no new versions.
    let rerun = Command::new(CLI)
        .arg("run")
        .arg(&file)
        .current_dir(&dir)
        .env("CDP_SECRET_CRM", &url)
        .env("CDP_SECRET_LANDING", &url)
        .output()
        .unwrap();
    assert!(rerun.status.success());
    let (_, again) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/promote?workspace=acme",
        None,
    );
    assert_eq!(
        again,
        json!({ "read": 3, "created": 0, "replaced": 0, "unchanged": 1, "rejected": 2, "warned": 0 })
    );
    let (_, ada) = call(a, "GET", "/v1/customers/1?workspace=acme", None);
    assert_eq!(ada["version"], 1);

    // With ?resolve=true the rows become source records that join clusters.
    let rerun = Command::new(CLI)
        .arg("run")
        .arg(&file)
        .current_dir(&dir)
        .env("CDP_SECRET_CRM", &url)
        .env("CDP_SECRET_LANDING", &url)
        .output()
        .unwrap();
    assert!(rerun.status.success());
    let (status, resolved) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/promote?workspace=acme&resolve=true",
        None,
    );
    assert_eq!(status, 200, "{resolved}");
    assert_eq!(
        resolved,
        json!({ "read": 3, "created": 1, "replaced": 0, "unchanged": 0, "rejected": 2, "warned": 0, "merged": 0, "blocked": 0 })
    );
    let (status, who) = call(
        a,
        "GET",
        "/v1/customers/crm:1/identity?workspace=acme",
        None,
    );
    assert_eq!(status, 200, "{who}");
    assert_eq!(who["records"][0]["source"], "crm");
    let (status, counts) = call(a, "GET", "/v1/identity/stats?workspace=acme", None);
    assert_eq!(status, 200, "{counts}");
    assert_eq!(
        (counts["records"].clone(), counts["profiles"].clone()),
        (json!(1), json!(1))
    );
    let (status, _) = call(
        a,
        "GET",
        "/v1/customers/nobody/identity?workspace=acme",
        None,
    );
    assert_eq!(status, 404);

    // The audit log names the steps.
    let (_, log) = call(a, "GET", "/v1/audit?limit=100", None);
    let entries = log.as_array().unwrap();
    assert!(
        entries
            .iter()
            .any(|e| e["action"] == "ingest.plan" && e["detail"] == "acme/crm mapping v1")
            && entries
                .iter()
                .any(|e| e["action"] == "mapping.put" && e["detail"] == "acme/crm v2")
    );
    assert!(entries.iter().any(|e| e["action"] == "ingest.promote"
        && e["detail"] == "acme/crm: 1 created, 0 replaced, 0 unchanged, 2 rejected"));

    child.kill().unwrap();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
    sql(
        &url,
        &format!("DROP TABLE public.{table}; DROP SCHEMA {schema} CASCADE"),
    );
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn failed_records_are_read_again_from_the_source_and_a_fix_there_lands() {
    let Some(url) = database() else {
        return;
    };
    let pid = std::process::id();
    let schema = format!("cdp_it_reprocess_{pid}");
    let table = format!("rep_people_{pid}");
    sql(
        &url,
        &format!(
            "CREATE TABLE public.{table} (id text, em text);
             INSERT INTO public.{table} VALUES ('1', 'ada@example.test'), ('2', 'not-an-email'), ('3', 'still bad'), ('4', 'gone away');"
        ),
    );
    let (mut child, address) = serve(&url, &schema);
    let a = address.as_str();
    let (status, _) = call(
        a,
        "PUT",
        "/v1/sources/crm?workspace=acme",
        Some(
            &json!({ "connector": "postgresql", "config": { "url": "secret://crm", "table": format!("public.{table}") } }),
        ),
    );
    assert_eq!(status, 201);
    let (status, plan) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/plan?workspace=acme",
        Some(
            &json!({ "id_column": "id", "mapping": { "email": "em" }, "landing_secret": "landing" }),
        ),
    );
    assert_eq!(status, 200, "{plan}");
    // Land the rows as the generated pipeline would, then promote: three are refused.
    sql(
        &url,
        &format!(
            "INSERT INTO {schema}.customer_landing_acme_crm (profile_id, email) VALUES
               ('1', 'ada@example.test'), ('2', 'not-an-email'), ('3', 'still bad'), ('4', 'gone away')"
        ),
    );
    let (_, done) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/promote?workspace=acme",
        None,
    );
    assert_eq!(done["rejected"], 3, "{done}");

    // At the source: 2 is corrected, 3 stays wrong, 4 is deleted.
    sql(
        &url,
        &format!(
            "UPDATE public.{table} SET em = 'bob@example.test' WHERE id = '2'; DELETE FROM public.{table} WHERE id = '4';"
        ),
    );
    let (status, out) = call(
        a,
        "POST",
        "/v1/quality/failed/reprocess?workspace=acme&source=crm",
        None,
    );
    assert_eq!(status, 200, "{out}");
    assert_eq!(out["read"], 2, "{out}");
    assert_eq!(out["fixed"], 1, "{out}");
    assert_eq!(out["still_failing"], 1, "{out}");
    assert_eq!(out["not_found_in_source"], 1, "{out}");
    let (status, bob) = call(a, "GET", "/v1/customers/2?workspace=acme", None);
    assert_eq!(status, 200, "{bob}");
    let (_, failed) = call(
        a,
        "GET",
        "/v1/quality/failed?workspace=acme&source=crm",
        None,
    );
    assert_eq!(failed["counts"]["open"], 2, "{failed}");
    assert_eq!(failed["counts"]["resolved"], 1, "{failed}");
    let text = failed.to_string();
    assert!(
        !text.contains("still bad") && !text.contains("not-an-email"),
        "{text}"
    );

    // Resolution on promote is a setting of the workspace: off by default, per workspace, and
    // a promote call that says ?resolve= still decides for itself.
    let (_, off) = call(a, "GET", "/v1/identity/settings?workspace=acme", None);
    assert_eq!(off["resolve_on_promote"], false);
    let (status, _) = call(
        a,
        "PUT",
        "/v1/identity/settings?workspace=acme",
        Some(&json!({ "resolve_on_promote": true })),
    );
    assert_eq!(status, 200);
    let (_, on) = call(a, "GET", "/v1/identity/settings?workspace=acme", None);
    assert_eq!(on["resolve_on_promote"], true);
    let (_, other) = call(a, "GET", "/v1/identity/settings?workspace=other", None);
    assert_eq!(other["resolve_on_promote"], false);
    let (status, _) = call(
        a,
        "PUT",
        "/v1/identity/settings?workspace=acme",
        Some(&json!({ "resolve_on_promote": "yes" })),
    );
    assert_eq!(status, 422);
    sql(
        &url,
        &format!(
            "INSERT INTO {schema}.customer_landing_acme_crm (profile_id, email) VALUES ('7', 'gus@example.test')"
        ),
    );
    let (_, promoted) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/promote?workspace=acme",
        None,
    );
    assert!(
        promoted.get("merged").is_some(),
        "the setting resolved it: {promoted}"
    );

    // A source that does not exist is a 404, and a missing source name is refused.
    let (status, _) = call(
        a,
        "POST",
        "/v1/quality/failed/reprocess?workspace=acme&source=nope",
        None,
    );
    assert_eq!(status, 404);
    let (status, _) = call(
        a,
        "POST",
        "/v1/quality/failed/reprocess?workspace=acme",
        None,
    );
    assert!(status == 404 || status == 422, "{status}");

    let _ = child.kill();
    let _ = child.wait();
    sql(
        &url,
        &format!("DROP SCHEMA {schema} CASCADE; DROP TABLE public.{table};"),
    );
}

#[test]
#[allow(clippy::too_many_lines)] // one story: two runs, one watermark
fn an_incremental_load_reads_only_what_changed_and_keeps_one_row_per_id() {
    let Some(url) = database() else {
        return;
    };
    let pid = std::process::id();
    let schema = format!("cdp_it_inc_{pid}");
    let table = format!("inc_people_{pid}");
    sql(
        &url,
        &format!(
            "CREATE TABLE public.{table} (id text, em text, town text, updated_at timestamptz);
             INSERT INTO public.{table} VALUES
               ('1', 'ada@example.test', 'London', '2026-01-01'),
               ('2', 'bob@example.test', 'Oslo', '2026-01-02');"
        ),
    );
    let (mut child, address) = serve(&url, &schema);
    let a = address.as_str();
    let (status, _) = call(
        a,
        "PUT",
        "/v1/sources/crm?workspace=acme",
        Some(
            &json!({ "connector": "postgresql", "config": { "url": "secret://crm", "table": format!("public.{table}") } }),
        ),
    );
    assert_eq!(status, 201);
    let plan_body = json!({
        "id_column": "id", "mapping": { "email": "em", "city": "town" },
        "landing_secret": "landing", "incremental": { "column": "updated_at" },
    });
    let (status, bad) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/plan?workspace=acme",
        Some(
            &json!({ "id_column": "id", "mapping": { "city": "town" }, "incremental": { "column": "x; drop" } }),
        ),
    );
    assert_eq!(status, 422, "{bad}");
    let (status, plan) = call(
        a,
        "POST",
        "/v1/sources/crm/ingestion/plan?workspace=acme",
        Some(&plan_body),
    );
    assert_eq!(status, 200, "{plan}");
    let yaml = plan["pipeline"].as_str().unwrap();
    assert!(
        yaml.contains("updated_at") && yaml.contains("upsert"),
        "{yaml}"
    );

    let dir = std::env::temp_dir().join(format!("cdp-incremental-{pid}"));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("ingest.yaml");
    std::fs::write(&file, yaml).unwrap();
    let run = || {
        let out = Command::new(CLI)
            .arg("run")
            .arg(&file)
            .current_dir(&dir)
            .env("CDP_SECRET_CRM", &url)
            .env("CDP_SECRET_LANDING", &url)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout).to_string();
        assert!(
            out.status.success(),
            "{text}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        text
    };
    assert!(
        run().contains("rows_read=2"),
        "the first run reads everything"
    );
    let promote = || {
        let (status, body) = call(
            a,
            "POST",
            "/v1/sources/crm/ingestion/promote?workspace=acme",
            None,
        );
        assert_eq!(status, 200, "{body}");
        body
    };
    let first = promote();
    assert_eq!(
        (first["read"].clone(), first["created"].clone()),
        (json!(2), json!(2)),
        "{first}"
    );

    // One new row and one changed row; a second run reads only those two.
    sql(
        &url,
        &format!(
            "INSERT INTO public.{table} VALUES ('3', 'cy@example.test', 'Rome', '2026-02-01');
             UPDATE public.{table} SET town = 'Bergen', updated_at = '2026-02-02' WHERE id = '2';"
        ),
    );
    assert!(
        run().contains("rows_read=2"),
        "only the new and changed rows"
    );
    let second = promote();
    assert_eq!(
        (
            second["read"].clone(),
            second["created"].clone(),
            second["replaced"].clone(),
            second["unchanged"].clone()
        ),
        (json!(2), json!(1), json!(1), json!(0)),
        "a promotion empties the landing table, so only the new and the changed row arrive, and the changed one replaces its profile: {second}"
    );
    child.kill().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    sql(
        &url,
        &format!("DROP TABLE public.{table}; DROP SCHEMA {schema} CASCADE"),
    );
}

#[test]
fn a_csv_source_is_discovered_inside_the_file_root_only() {
    let Some(url) = database() else { return };
    let schema = format!("srcfile_{}", std::process::id());
    let (mut child, a) = serve(&url, &schema);
    let dir = std::env::temp_dir().join(format!("cdp-disc-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("people.csv");
    std::fs::write(
        &file,
        "id,name,score,joined,active,seen\n1,Ada,1.5,2024-01-02,true,2024-01-02T03:04:05Z\n2,Bob,2,2024-02-03,false,\n",
    )
    .unwrap();
    let put = |name: &str, path: &str| {
        call(
            &a,
            "PUT",
            &format!("/v1/sources/{name}?workspace=acme"),
            Some(&json!({ "connector": "csv", "config": { "path": path } })),
        )
    };
    assert_eq!(put("people", file.to_str().unwrap()).0, 201);
    let (status, found) = call(&a, "GET", "/v1/sources/people/schema?workspace=acme", None);
    assert_eq!(status, 200, "{found}");
    let table = &found["tables"][0];
    assert_eq!(table["table"], "people.csv", "{found}");
    let types: Vec<(String, String)> = table["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["name"].as_str().unwrap().to_owned(),
                c["type"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let want = [
        ("id", "integer"),
        ("name", "text"),
        ("score", "number"),
        ("joined", "date"),
        ("active", "boolean"),
        ("seen", "timestamp"),
    ];
    for (name, kind) in want {
        assert!(
            types.contains(&(name.to_owned(), kind.to_owned())),
            "{name} should be {kind}: {types:?}"
        );
    }
    assert_eq!(table["columns"][5]["nullable"], true, "{found}");
    assert!(
        !found.to_string().contains("Ada"),
        "no cell value is returned: {found}"
    );
    // Samples are shapes, never values: letters, digits and punctuation kept as they are.
    let (status, sampled) = call(
        &a,
        "GET",
        "/v1/sources/people/schema?workspace=acme&samples=2",
        None,
    );
    assert_eq!(status, 200, "{sampled}");
    let columns = &sampled["tables"][0]["columns"];
    assert_eq!(columns[1]["samples"], json!(["Aaa", "Aaa"]), "{sampled}");
    assert_eq!(columns[3]["samples"], json!(["9999-99-99", "9999-99-99"]));
    assert_eq!(
        columns[5]["samples"],
        json!(["9999-99-99A99:99:99A"]),
        "an empty cell is not a sample"
    );
    assert!(!sampled.to_string().contains("Ada") && !sampled.to_string().contains("Bob"));
    assert!(
        found["tables"][0]["columns"][1].get("samples").is_none(),
        "no samples unless asked"
    );
    // A file outside the root is not read, and says nothing about its content.
    assert_eq!(put("outside", "/etc/passwd").0, 201);
    let (status, refused) = call(&a, "GET", "/v1/sources/outside/schema?workspace=acme", None);
    assert_eq!(status, 422, "{refused}");
    assert_eq!(
        refused["diagnostics"][0]["code"], "PLAT-DSRC-103",
        "{refused}"
    );
    assert!(!refused.to_string().contains("root:"), "{refused}");
    let _ = child.kill();
    let _ = std::fs::remove_dir_all(&dir);
    sql(&url, &format!("DROP SCHEMA {schema} CASCADE"));
}
