//! `MySQL`, SQL Server and SFTP sources (E18-3): registered by secret reference, tested step by
//! step and read for their schema, against the services of `docker compose --profile it`.
//! The server runs as a process, so the secrets it resolves come from its own environment.
#![cfg(feature = "it")]
use mysql::prelude::Queryable;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn required(var: &str) -> Option<String> {
    let value = std::env::var(var).ok().filter(|u| !u.is_empty());
    if value.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{var} is required"
        );
        eprintln!("skipping: {var} is not set");
    }
    value
}

fn serve(schema: &str) -> Option<(Child, String)> {
    let control = required("CDP_IT_PG_URL")?;
    let mut child = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", control)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .env("CDP_CUSTOMER_ENV_ALLOW", "CDP_SECRET_*,CDP_IT_*")
        .env("CDP_SECRET_DEAD", "mysql://nobody:nothing@127.0.0.1:1/none")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    stderr.read_line(&mut line).unwrap();
    // Keep reading, so the server never writes to a closed pipe and a failure shows its log.
    std::thread::spawn(move || {
        for line in stderr.lines().map_while(Result::ok) {
            eprintln!("server: {line}");
        }
    });
    let address = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();
    Some((child, address))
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
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", std::process::id())
}

/// Registers a source, tests it and reads its schema; returns the test result and the schema.
fn register_test_discover(
    address: &str,
    name: &str,
    connector: &str,
    config: &Value,
    schema_query: &str,
) -> (Value, Value) {
    let (status, body) = call(
        address,
        "PUT",
        &format!("/v1/sources/{name}?workspace=acme"),
        Some(&json!({ "connector": connector, "config": config })),
    );
    assert_eq!(status, 201, "{body}");
    let (status, result) = call(
        address,
        "POST",
        &format!("/v1/sources/{name}/test?workspace=acme"),
        None,
    );
    assert_eq!(status, 200, "{result}");
    let (status, found) = call(
        address,
        "GET",
        &format!("/v1/sources/{name}/schema?workspace=acme{schema_query}"),
        None,
    );
    assert_eq!(status, 200, "{found}");
    (result, found)
}

fn check_names(result: &Value) -> Vec<&str> {
    result["checks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario: register, test, read, refuse
fn a_mysql_source_is_tested_and_read_for_its_schema() {
    let (Some(url), Some(_)) = (required("CDP_IT_MYSQL_URL"), required("CDP_IT_PG_URL")) else {
        return;
    };
    let table = unique("disc_my");
    let mut db = mysql::Conn::new(mysql::Opts::from_url(&url).unwrap()).unwrap();
    db.query_drop(format!(
        "CREATE TABLE {table} (id BIGINT NOT NULL PRIMARY KEY, email VARCHAR(80) NOT NULL, city VARCHAR(40) NULL, born DATE NULL)"
    ))
    .unwrap();
    db.query_drop(format!(
        "INSERT INTO {table} VALUES (1, 'ada-secret-value@example.test', 'London', '1815-12-10')"
    ))
    .unwrap();
    let database: String = db.query_first("SELECT DATABASE()").unwrap().unwrap();
    let schema = unique("cdp_it_rs_my");
    let Some((mut child, address)) = serve(&schema) else {
        return;
    };

    let config = json!({ "url": "secret://env/CDP_IT_MYSQL_URL", "table": table });
    let (result, found) = register_test_discover(
        &address,
        "shop",
        "mysql",
        &config,
        &format!("&schema={database}"),
    );
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(check_names(&result), ["secrets", "connect", "read"]);
    assert!(!result.to_string().contains("platform:platform"));
    let mine = found["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["table"] == table)
        .unwrap_or_else(|| panic!("{found}"));
    assert_eq!(mine["schema"], database.as_str());
    assert_eq!(mine["type"], "base table");
    assert_eq!(
        mine["primary_key"],
        json!(["id"]),
        "the primary key is found"
    );
    let columns = mine["columns"].as_array().unwrap();
    let by = |name: &str| columns.iter().find(|c| c["name"] == name).unwrap();
    assert_eq!(
        by("id"),
        &json!({ "name": "id", "type": "bigint", "nullable": false })
    );
    assert_eq!(by("city")["nullable"], true);
    assert_eq!(by("born")["type"], "date");
    assert!(
        !found.to_string().contains("ada-secret-value"),
        "no cell value comes back"
    );
    // Samples are shapes of the first rows of one table.
    let (status, sampled) = call(
        &address,
        "GET",
        &format!(
            "/v1/sources/shop/schema?workspace=acme&schema={database}&table={table}&samples=2"
        ),
        None,
    );
    assert_eq!(status, 200, "{sampled}");
    let sampled_columns = &sampled["tables"][0]["columns"];
    assert_eq!(sampled["tables"].as_array().unwrap().len(), 1);
    assert_eq!(
        sampled_columns[1]["samples"],
        json!(["aaa-aaaaaa-aaaaa@aaaaaaa"]),
        "{sampled}"
    );
    assert_eq!(sampled_columns[3]["samples"], json!(["9999-99-99"]));
    assert!(
        !sampled.to_string().contains("ada-secret-value")
            && !sampled.to_string().contains("London")
    );
    // System schemas are not listed.
    let (_, everything) = call(
        &address,
        "GET",
        "/v1/sources/shop/schema?workspace=acme",
        None,
    );
    assert!(
        everything["tables"].as_array().unwrap().iter().all(|t| ![
            "mysql",
            "information_schema",
            "performance_schema",
            "sys"
        ]
        .contains(&t["schema"].as_str().unwrap())),
        "{everything}"
    );

    // A table the account cannot read fails the read check, with what to do about it.
    let missing = json!({ "url": "secret://env/CDP_IT_MYSQL_URL", "table": "no_such_table_here" });
    let (status, _) = call(
        &address,
        "PUT",
        "/v1/sources/gone?workspace=acme",
        Some(&json!({ "connector": "mysql", "config": missing })),
    );
    assert_eq!(status, 201);
    let (_, bad) = call(
        &address,
        "POST",
        "/v1/sources/gone/test?workspace=acme",
        None,
    );
    assert_eq!(bad["ok"], false, "{bad}");
    assert_eq!(bad["checks"][2]["name"], "read");
    assert!(bad["checks"][2]["remediation"].is_string());
    // A server that cannot be reached fails at connect, and the read check does not run.
    let dead = json!({ "url": "secret://dead" });
    call(
        &address,
        "PUT",
        "/v1/sources/dead?workspace=acme",
        Some(&json!({ "connector": "mysql", "config": dead })),
    );
    let (_, nope) = call(
        &address,
        "POST",
        "/v1/sources/dead/test?workspace=acme",
        None,
    );
    assert_eq!(nope["ok"], false, "{nope}");
    assert_eq!(check_names(&nope), ["secrets", "connect"]);

    child.kill().unwrap();
    db.query_drop(format!("DROP TABLE {table}")).unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario: register, test, read, refuse
fn a_sql_server_source_is_tested_and_read_for_its_schema() {
    let (Some(url), Some(_)) = (required("CDP_IT_MSSQL_URL"), required("CDP_IT_PG_URL")) else {
        return;
    };
    let table = unique("disc_ms");
    let mut db = connectors::sqlserver_io::connect(&url, &Value::Null).unwrap();
    db.execute(&format!(
        "CREATE TABLE dbo.{table} (id BIGINT NOT NULL PRIMARY KEY, email NVARCHAR(80) NOT NULL, city NVARCHAR(40) NULL, born DATE NULL)"
    ))
    .unwrap();
    db.execute(&format!("INSERT INTO dbo.{table} VALUES (1, N'ada-secret-value@example.test', N'London', '1815-12-10')"))
        .unwrap();
    let schema = unique("cdp_it_rs_ms");
    let Some((mut child, address)) = serve(&schema) else {
        return;
    };

    let config = json!({ "url": "secret://env/CDP_IT_MSSQL_URL", "table": format!("dbo.{table}") });
    let (result, found) =
        register_test_discover(&address, "erp", "sqlserver", &config, "&schema=dbo");
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(check_names(&result), ["secrets", "connect", "read"]);
    assert!(!result.to_string().contains("Platform-Test-1"));
    let mine = found["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["table"] == table.as_str())
        .unwrap_or_else(|| panic!("{found}"));
    assert_eq!(mine["schema"], "dbo");
    assert_eq!(mine["type"], "base table");
    assert_eq!(
        mine["primary_key"],
        json!(["id"]),
        "the primary key is found"
    );
    let columns = mine["columns"].as_array().unwrap();
    let by = |name: &str| columns.iter().find(|c| c["name"] == name).unwrap();
    assert_eq!(
        by("id"),
        &json!({ "name": "id", "type": "bigint", "nullable": false })
    );
    assert_eq!(by("city")["nullable"], true);
    assert_eq!(by("born")["type"], "date");
    assert!(
        !found.to_string().contains("ada-secret-value"),
        "no cell value comes back"
    );
    // Samples are shapes of the first rows of one table.
    let (status, sampled) = call(
        &address,
        "GET",
        &format!("/v1/sources/erp/schema?workspace=acme&schema=dbo&table=dbo.{table}&samples=2"),
        None,
    );
    assert_eq!(status, 200, "{sampled}");
    let sampled_columns = &sampled["tables"][0]["columns"];
    assert_eq!(
        sampled_columns[1]["samples"],
        json!(["aaa-aaaaaa-aaaaa@aaaaaaa"]),
        "{sampled}"
    );
    assert_eq!(sampled_columns[3]["samples"], json!(["9999-99-99"]));
    assert!(
        !sampled.to_string().contains("ada-secret-value")
            && !sampled.to_string().contains("London")
    );
    // A schema name that is not a plain name is refused, never put into the query.
    let (status, refused) = call(
        &address,
        "GET",
        "/v1/sources/erp/schema?workspace=acme&schema=dbo%27%20OR%201%3D1--",
        None,
    );
    assert!(status >= 400, "{refused}");
    // A missing table fails the read check with a way forward.
    let missing =
        json!({ "url": "secret://env/CDP_IT_MSSQL_URL", "table": "dbo.no_such_table_here" });
    call(
        &address,
        "PUT",
        "/v1/sources/gone?workspace=acme",
        Some(&json!({ "connector": "sqlserver", "config": missing })),
    );
    let (_, bad) = call(
        &address,
        "POST",
        "/v1/sources/gone/test?workspace=acme",
        None,
    );
    assert_eq!(bad["ok"], false, "{bad}");
    assert_eq!(bad["checks"][2]["name"], "read");

    child.kill().unwrap();
    db.execute(&format!("DROP TABLE dbo.{table}")).unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one scenario: register, test, read, refuse
fn an_sftp_source_is_tested_and_its_files_and_columns_are_read() {
    let (Some(url), Some(_), Some(key_file), Some(root)) = (
        required("CDP_IT_SFTP_URL"),
        required("CDP_IT_PG_URL"),
        required("CDP_IT_SFTP_HOST_KEY_FILE"),
        required("CDP_IT_SFTP_ROOT"),
    ) else {
        return;
    };
    let path = if std::path::Path::new(&key_file).is_absolute() {
        std::path::PathBuf::from(&key_file)
    } else {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(&key_file)
    };
    let host_key = std::fs::read_to_string(path).unwrap().trim().to_owned();
    let directory = format!("{root}/{}", unique("disc_sftp"));
    let session = connectors::sftp_io::connect(&url, &json!({ "host_key": host_key })).unwrap();
    session.mkdir_all(&directory);
    session
        .put(
            &format!("{directory}/people_1.csv"),
            b"id,email,city,score\n1,ada-secret-value@example.test,London,9.5\n2,bob@example.test,,7\n",
        )
        .unwrap();
    session
        .put(
            &format!("{directory}/people_2.csv"),
            b"id,email,city,score\n3,cy@example.test,Rome,1\n",
        )
        .unwrap();
    let schema = unique("cdp_it_rs_sftp");
    let Some((mut child, address)) = serve(&schema) else {
        return;
    };

    let config = json!({ "url": "secret://env/CDP_IT_SFTP_URL", "host_key": host_key, "path": format!("{directory}/people_*.csv") });
    let (result, found) = register_test_discover(&address, "drop", "sftp", &config, "");
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(check_names(&result), ["secrets", "connect", "read"]);
    assert_eq!(result["checks"][2]["note"], "2 file(s) match");
    assert!(!result.to_string().contains("platform:platform"));
    assert_eq!(found["files"].as_array().unwrap().len(), 2, "{found}");
    assert_eq!(found["columns_from"], format!("{directory}/people_1.csv"));
    let table = &found["tables"][0];
    assert_eq!(table["table"], "people_1.csv");
    assert_eq!(table["rows_read"], 2);
    let columns = table["columns"].as_array().unwrap();
    let by = |name: &str| columns.iter().find(|c| c["name"] == name).unwrap();
    assert_eq!(by("id")["type"], "integer");
    assert_eq!(by("score")["type"], "number");
    assert_eq!(by("city")["nullable"], true);
    assert_eq!(by("email")["nullable"], false);
    assert!(
        !found.to_string().contains("ada-secret-value"),
        "no cell value comes back"
    );
    let (status, sampled) = call(
        &address,
        "GET",
        "/v1/sources/drop/schema?workspace=acme&samples=2",
        None,
    );
    assert_eq!(status, 200, "{sampled}");
    let sampled_columns = &sampled["tables"][0]["columns"];
    assert_eq!(
        sampled_columns[0]["samples"],
        json!(["9", "9"]),
        "{sampled}"
    );
    assert_eq!(
        sampled_columns[1]["samples"],
        json!(["aaa-aaaaaa-aaaaa@aaaaaaa", "aaa@aaaaaaa.aaaa"])
    );
    assert_eq!(
        sampled_columns[2]["samples"],
        json!(["Aaaaaa"]),
        "an empty cell is not a sample"
    );
    assert!(
        !sampled.to_string().contains("ada-secret-value")
            && !sampled.to_string().contains("London")
    );

    // A pattern that matches nothing fails the read check.
    let none = json!({ "url": "secret://env/CDP_IT_SFTP_URL", "host_key": host_key, "path": format!("{directory}/nothing_*.csv") });
    call(
        &address,
        "PUT",
        "/v1/sources/empty?workspace=acme",
        Some(&json!({ "connector": "sftp", "config": none })),
    );
    let (_, bad) = call(
        &address,
        "POST",
        "/v1/sources/empty/test?workspace=acme",
        None,
    );
    assert_eq!(bad["ok"], false, "{bad}");
    assert_eq!(bad["checks"][2]["name"], "read");
    // A server whose key is not the pinned one is refused at connect.
    let wrong = json!({ "url": "secret://env/CDP_IT_SFTP_URL", "host_key": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "path": format!("{directory}/people_*.csv") });
    call(
        &address,
        "PUT",
        "/v1/sources/pinned?workspace=acme",
        Some(&json!({ "connector": "sftp", "config": wrong })),
    );
    let (_, refused) = call(
        &address,
        "POST",
        "/v1/sources/pinned/test?workspace=acme",
        None,
    );
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(check_names(&refused), ["secrets", "connect"]);

    child.kill().unwrap();
}
