//! Sealed downloads (E36-31): a client's pipeline or job with its secret values, encrypted by a
//! separate seal service for one registered machine, run there with no platform and no secret
//! in that machine's environment. The API process is started without the secret, so it cannot
//! have read it.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Output, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");
const ALLOW: &str = "CDP_SECRET_*,CDP_IT_*";

/// Starts a process and reads the address it prints on its first line.
fn start(mut command: Command, prefix: &str) -> (Child, String) {
    let mut child = command.stderr(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    let mut reader = BufReader::new(child.stderr.take().unwrap());
    reader.read_line(&mut line).unwrap();
    // Keep reading what it prints, so it can go on printing.
    std::thread::spawn(move || for _ in reader.lines() {});
    let address = line
        .trim()
        .strip_prefix(prefix)
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    (child, address)
}

fn api(url: &str, schema: &str, sealer: Option<(&str, &str)>) -> (Child, String) {
    let mut command = Command::new(CLI);
    command
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", ALLOW)
        // The API never needs the value: only the seal service reads it.
        .env_remove("CDP_IT_PG_URL")
        .env_remove("CDP_SEALER_URL")
        .env_remove("CDP_SEALER_TOKEN");
    if let Some((address, token)) = sealer {
        command
            .env("CDP_SEALER_URL", format!("http://{address}"))
            .env("CDP_SEALER_TOKEN", token);
    }
    start(command, "listening on http://")
}

fn call(a: &str, token: &str, method: &str, path: &str, body: &str) -> (u16, Value) {
    let r = ureq::request(method, &format!("http://{a}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let response = match r.send_string(body) {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    (
        status,
        serde_json::from_str(&response.into_string().unwrap_or_default()).unwrap_or(Value::Null),
    )
}

#[test]
#[allow(clippy::too_many_lines)] // one story, step by step
fn a_sealed_download_runs_only_on_its_machine_with_its_secrets_inside() {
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
    let schema = format!("cdp_it_sealed_{id}");
    let data = format!("cdp_it_sealed_data_{id}");
    let dir = std::env::temp_dir().join(format!("cdp-sealed-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    db.batch_execute(&format!(
        "DROP SCHEMA IF EXISTS {data} CASCADE; CREATE SCHEMA {data};
         CREATE TABLE {data}.src (id int PRIMARY KEY, v text);
         INSERT INTO {data}.src SELECT g, 'v' || g FROM generate_series(1, 5) g;
         CREATE TABLE {data}.dst (id int PRIMARY KEY, v text);"
    ))
    .unwrap();
    // A token made at run time, as a deployment would.
    let token: String = format!("seal-{id}-{}", "x".repeat(16));
    let mut sealer_command = Command::new(CLI);
    sealer_command
        .args(["sealer", "--listen", "127.0.0.1:0"])
        .env("CDP_SEALER_TOKEN", &token)
        .env("CDP_IT_PG_URL", &url)
        .env("CDP_CUSTOMER_ENV_ALLOW", ALLOW);
    let (mut sealer, sealer_at) = start(sealer_command, "seal service listening on http://");
    let (mut server, a) = api(&url, &schema, Some((&sealer_at, &token)));

    for client in ["acme", "globex"] {
        assert_eq!(
            call(
                &a,
                "t0ken",
                "POST",
                "/v1/accounts",
                &json!({"id": client, "name": client}).to_string()
            )
            .0,
            201
        );
        let (s, body) = call(
            &a,
            "t0ken",
            "PUT",
            &format!("/v1/sources/db?workspace={client}"),
            &json!({"connector": "postgresql", "config": {"url": "secret://env/CDP_IT_PG_URL"}})
                .to_string(),
        );
        assert_eq!(s, 201, "{body}");
    }
    let (_, key) = call(
        &a,
        "t0ken",
        "POST",
        "/v1/accounts/acme/keys",
        r#"{"name":"terminal","role":"engineer"}"#,
    );
    let key = key["key"].as_str().unwrap().to_owned();
    let key_file = dir.join("key");
    std::fs::write(&key_file, format!("{key}\n")).unwrap();
    let document = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: copy }}\nspec:\n  lifecycle: one_time\n  source: {{ ref: db, config: {{ table: {data}.src }} }}\n  sink: {{ ref: db, config: {{ table: {data}.dst, mode: upsert, keys: [id] }} }}\n"
    );
    let (s, body) = call(&a, &key, "POST", "/v1/pipelines", &document);
    assert!((200..300).contains(&s), "{body}");
    let (s, body) = call(
        &a,
        &key,
        "PUT",
        "/v1/jobs/nightly",
        r#"{"stages": [["copy"]]}"#,
    );
    assert_eq!(s, 200, "{body}");

    let here = |args: &[&str]| -> Output {
        Command::new(CLI)
            .args(args)
            .current_dir(&dir)
            .env("CDP_STATE_DIR", dir.join("state"))
            .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
            .env("CDP_URL", format!("http://{a}"))
            .env("CDP_API_KEY_FILE", &key_file)
            // The client's machine has no secret of its own: the values come from the file.
            .env_remove("CDP_IT_PG_URL")
            .env_remove("CDP_CONTROL_URL")
            .env_remove("CDP_MACHINE_KEY")
            .output()
            .unwrap()
    };
    let says = |o: &Output| {
        format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        )
    };

    // The machine makes its key; the private half stays in its file.
    let o = here(&["machine", "init", "--out", "laptop.key"]);
    assert!(o.status.success(), "{}", says(&o));
    let public = says(&o)
        .lines()
        .find(|l| l.starts_with("zvk1:"))
        .unwrap()
        .to_owned();
    assert!(
        !std::fs::read_to_string(dir.join("laptop.key"))
            .unwrap()
            .contains(&public[5..])
    );
    let o = here(&["machine", "init", "--out", "laptop.key"]);
    assert!(!o.status.success(), "an existing key is not replaced");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.join("laptop.key"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o077, 0, "only the owner reads the key file");
    }
    let o = here(&["machine", "init", "--out", "other.key"]);
    assert!(o.status.success());

    // Only an admin adds a machine; an engineer's key cannot.
    let body = json!({"public_key": public, "description": "migration laptop"}).to_string();
    let (s, _) = call(&a, &key, "PUT", "/v1/machines/laptop", &body);
    assert_eq!(s, 403, "an engineer does not add machines");
    let (s, body) = call(
        &a,
        "t0ken",
        "PUT",
        "/v1/machines/laptop?workspace=acme",
        &body,
    );
    assert_eq!(s, 200, "{body}");
    assert_eq!(body["state"], "active");
    let (s, body) = call(
        &a,
        "t0ken",
        "PUT",
        "/v1/machines/laptop?workspace=acme",
        r#"{"public_key":"not-a-key"}"#,
    );
    assert_eq!(s, 422, "{body}");
    let o = here(&["remote", "machines"]);
    assert!(says(&o).contains("laptop\tactive"), "{}", says(&o));

    // Seal the pipeline for the laptop.
    let o = here(&["remote", "seal", "copy", "--machine", "laptop"]);
    assert!(
        o.status.success() && says(&o).contains("only machine laptop can open it"),
        "{}",
        says(&o)
    );
    let file_text = std::fs::read_to_string(dir.join("copy.laptop.sealed")).unwrap();
    assert!(!file_text.contains(&url), "the value is not in the clear");
    assert!(!file_text.contains(&data), "nor is the document");

    db.execute(&format!("DELETE FROM {data}.dst"), &[]).unwrap();
    let o = here(&["run", "copy.laptop.sealed"]);
    assert!(
        !o.status.success() && says(&o).contains("--machine-key"),
        "{}",
        says(&o)
    );
    let o = here(&["run", "copy.laptop.sealed", "--machine-key", "other.key"]);
    assert!(
        !o.status.success() && says(&o).contains("PLAT-SEAL-003"),
        "another machine cannot open it: {}",
        says(&o)
    );
    std::fs::write(
        dir.join("changed.sealed"),
        file_text.replacen("\"name\": \"copy\"", "\"name\": \"copz\"", 1),
    )
    .unwrap();
    let o = here(&["run", "changed.sealed", "--machine-key", "laptop.key"]);
    assert!(
        !o.status.success() && says(&o).contains("PLAT-SEAL-003"),
        "a changed file does not open: {}",
        says(&o)
    );
    let o = here(&["run", "copy.laptop.sealed", "--machine-key", "laptop.key"]);
    assert!(
        o.status.success() && says(&o).contains("rows_written=5"),
        "{}",
        says(&o)
    );
    assert!(!says(&o).contains(&url), "the value is never printed");
    let count: i64 = db
        .query_one(&format!("SELECT count(*) FROM {data}.dst"), &[])
        .unwrap()
        .get(0);
    assert_eq!(count, 5);

    // A whole job, sealed and run in order.
    let o = here(&[
        "remote",
        "seal-job",
        "nightly",
        "--machine",
        "laptop",
        "--days",
        "2",
    ]);
    assert!(o.status.success(), "{}", says(&o));
    let o = here(&[
        "run",
        "nightly.job.laptop.sealed",
        "--machine-key",
        "laptop.key",
    ]);
    assert!(
        o.status.success() && says(&o).contains("job nightly succeeded"),
        "{}",
        says(&o)
    );

    // The rules: days 1 to 90, the client's own machines, no revoked machine.
    let (s, body) = call(
        &a,
        &key,
        "POST",
        "/v1/pipelines/copy/sealed",
        r#"{"machine":"laptop","days":91}"#,
    );
    assert_eq!(s, 422, "{body}");
    let (s, body) = call(
        &a,
        "t0ken",
        "PUT",
        "/v1/machines/theirs?workspace=globex",
        &json!({"public_key": public}).to_string(),
    );
    assert_eq!(s, 200, "{body}");
    let (s, body) = call(
        &a,
        &key,
        "POST",
        "/v1/pipelines/copy/sealed",
        r#"{"machine":"theirs"}"#,
    );
    assert_eq!(s, 404, "another client's machine is not acme's: {body}");
    let (s, body) = call(
        &a,
        "t0ken",
        "DELETE",
        "/v1/machines/laptop?workspace=acme",
        "",
    );
    assert_eq!(s, 200, "{body}");
    assert!(body["note"].as_str().unwrap().contains("rotate"));
    let (s, body) = call(
        &a,
        &key,
        "POST",
        "/v1/pipelines/copy/sealed",
        r#"{"machine":"laptop"}"#,
    );
    assert_eq!(s, 409, "a revoked machine gets no new file: {body}");

    // The seal service refuses a caller without its token.
    let (s, _) = call(&sealer_at, "wrong", "POST", "/v1/seal", "{}");
    assert_eq!(s, 401);

    // The audit log says who sealed what for which machine and the secret names, no value.
    let (s, entries) = call(
        &a,
        "t0ken",
        "GET",
        "/v1/audit?workspace=acme&action=pipeline.seal",
        "",
    );
    assert_eq!(s, 200, "{entries}");
    let text = entries.to_string();
    assert!(
        text.contains("machine laptop") && text.contains("env/CDP_IT_PG_URL"),
        "{text}"
    );
    assert!(!text.contains(&url));

    // Without a seal service, sealing is not set up.
    let (mut plain, b) = api(&url, &schema, None);
    let (s, body) = call(
        &b,
        "t0ken",
        "POST",
        "/v1/pipelines/copy/sealed?workspace=acme",
        r#"{"machine":"theirs"}"#,
    );
    assert_eq!(s, 404, "{body}");
    let (s, body) = call(
        &b,
        "t0ken",
        "PUT",
        "/v1/machines/spare?workspace=acme",
        &json!({"public_key": public}).to_string(),
    );
    assert_eq!(s, 200, "{body}");
    let (s, body) = call(
        &b,
        "t0ken",
        "POST",
        "/v1/pipelines/copy/sealed?workspace=acme",
        r#"{"machine":"spare"}"#,
    );
    assert_eq!(s, 501, "{body}");

    for child in [&mut server, &mut sealer, &mut plain] {
        let _ = child.kill();
        let _ = child.wait();
    }
    db.batch_execute(&format!(
        "DROP SCHEMA {data} CASCADE; DROP SCHEMA IF EXISTS {schema} CASCADE;"
    ))
    .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
