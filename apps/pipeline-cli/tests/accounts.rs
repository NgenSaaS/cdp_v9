//! Customer accounts (E36-1): a platform admin creates, suspends, resumes and archives accounts;
//! a workspace that no active account owns is refused when accounts are required.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn serve(url: &str, schema: &str, required: bool) -> (Child, String) {
    let mut command = Command::new(CLI);
    command
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", url)
        .env("CDP_CONTROL_SCHEMA", schema)
        .env("CDP_API_TOKEN", "t0ken")
        .stderr(Stdio::piped());
    if required {
        command.env("CDP_CUSTOMER_ACCOUNTS", "required");
    } else {
        command.env_remove("CDP_CUSTOMER_ACCOUNTS");
    }
    let mut child = command.spawn().unwrap();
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
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// A request whose body is text (a pipeline document).
fn raw(a: &str, method: &str, path: &str, body: &str) -> (u16, Value) {
    let response = match ureq::request(method, &format!("http://{a}{path}"))
        .set("Authorization", "Bearer t0ken")
        .send_string(body)
    {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

#[test]
#[allow(clippy::too_many_lines)] // one story: create, use, suspend, resume, archive
fn accounts_own_their_workspaces() {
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
    let schema = format!("cdp_it_accounts_{}", std::process::id());
    let (mut server, a) = serve(&url, &schema, true);

    // The default account is there from the start.
    let (status, list) = call(&a, "GET", "/v1/accounts", None);
    assert_eq!(status, 200);
    assert_eq!(list[0]["id"], "default");
    assert_eq!(list[0]["status"], "active");

    // Create one; a repeat, a bad id and a missing name are refused.
    let (status, acme) = call(
        &a,
        "POST",
        "/v1/accounts",
        Some(&json!({"id": "acme", "name": "Acme Retail"})),
    );
    assert_eq!(status, 201, "{acme}");
    assert_eq!(acme["workspace"], "acme");
    assert_eq!(acme["status"], "active");
    assert_eq!(
        call(
            &a,
            "POST",
            "/v1/accounts",
            Some(&json!({"id": "acme", "name": "x"}))
        )
        .0,
        409
    );
    assert_eq!(
        call(
            &a,
            "POST",
            "/v1/accounts",
            Some(&json!({"id": "Bad Id", "name": "x"}))
        )
        .0,
        422
    );
    assert_eq!(
        call(
            &a,
            "POST",
            "/v1/accounts",
            Some(&json!({"id": "nameless", "name": "  "}))
        )
        .0,
        422
    );

    // A workspace with an account works; one without is refused with PLAT-ACCT-002.
    assert_eq!(call(&a, "GET", "/v1/sources?workspace=acme", None).0, 200);
    let (status, refused) = call(&a, "GET", "/v1/sources?workspace=ghost", None);
    assert_eq!(status, 403);
    assert_eq!(
        refused["diagnostics"][0]["code"], "PLAT-ACCT-002",
        "{refused}"
    );
    // Naming no workspace uses the default account.
    assert_eq!(call(&a, "GET", "/v1/sources", None).0, 200);

    // Suspending stops the workspace at once; resuming brings it back.
    let (status, suspended) = call(&a, "POST", "/v1/accounts/acme/suspend", None);
    assert_eq!(status, 200, "{suspended}");
    assert_eq!(suspended["status"], "suspended");
    assert_eq!(call(&a, "GET", "/v1/sources?workspace=acme", None).0, 403);
    assert_eq!(call(&a, "POST", "/v1/accounts/acme/resume", None).0, 200);
    assert_eq!(call(&a, "GET", "/v1/sources?workspace=acme", None).0, 200);

    // The CLI's control commands obey the same rule (E36-5): an active customer works, an unknown
    // one is refused.
    let cli = |workspace: &str| {
        Command::new(CLI)
            .args(["jobs", "--workspace", workspace, "--json"])
            .env("CDP_CONTROL_URL", &url)
            .env("CDP_CONTROL_SCHEMA", &schema)
            .env("CDP_CUSTOMER_ACCOUNTS", "required")
            .output()
            .unwrap()
    };
    assert!(cli("acme").status.success());
    let refused = cli("ghost");
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stdout).contains("PLAT-ACCT-002"));

    // A customer's share of the workers is set here and shown in its account (E36-8).
    let (status, limited) = call(
        &a,
        "PUT",
        "/v1/accounts/acme/limits",
        Some(&json!({"max_concurrent_runs": 2})),
    );
    assert_eq!(status, 200, "{limited}");
    assert_eq!(limited["max_concurrent_runs"], 2, "{limited}");
    let (status, _) = call(
        &a,
        "PUT",
        "/v1/accounts/acme/limits",
        Some(&json!({"max_concurrent_runs": 0})),
    );
    assert_eq!(status, 422);
    let (_, cleared) = call(
        &a,
        "PUT",
        "/v1/accounts/acme/limits",
        Some(&json!({"max_concurrent_runs": null})),
    );
    assert!(cleared["max_concurrent_runs"].is_null(), "{cleared}");

    // Quotas (E37-2): a limit left out keeps its value; a run asked for beyond the waiting limit
    // is refused with 429, and the account's usage counts what waits.
    let (_, both) = call(
        &a,
        "PUT",
        "/v1/accounts/acme/limits",
        Some(
            &json!({"max_concurrent_runs": 3, "max_queued_runs": 1, "max_rows_per_day": 1_000_000}),
        ),
    );
    assert_eq!(
        (
            both["max_concurrent_runs"].as_i64(),
            both["max_queued_runs"].as_i64(),
            both["max_rows_per_day"].as_i64()
        ),
        (Some(3), Some(1), Some(1_000_000)),
        "{both}"
    );
    let (_, kept) = call(
        &a,
        "PUT",
        "/v1/accounts/acme/limits",
        Some(&json!({"max_rows_per_day": null})),
    );
    assert_eq!(kept["max_queued_runs"], 1, "{kept}");
    assert!(kept["max_rows_per_day"].is_null(), "{kept}");
    let quota_doc = "apiVersion: platform/v2\nkind: Pipeline\nmetadata: { name: quota }\nspec:\n  lifecycle: one_time\n  source: { connector: csv, config: { path: '/tmp/in.csv' } }\n  sink: { connector: parquet, config: { path: '/tmp/out.parquet' } }\n";
    let (status, registered) = raw(&a, "POST", "/v1/pipelines?workspace=acme", quota_doc);
    assert!(status < 300, "{registered}");
    let (status, first) = call(&a, "POST", "/v1/pipelines/quota/runs?workspace=acme", None);
    assert!(status < 300, "{first}");
    let (status, refused) = call(&a, "POST", "/v1/pipelines/quota/runs?workspace=acme", None);
    assert_eq!(status, 429, "{refused}");
    assert_eq!(
        refused["diagnostics"][0]["code"], "PLAT-QUOTA-001",
        "{refused}"
    );
    let (_, listed) = call(&a, "GET", "/v1/accounts", None);
    let acme = listed
        .as_array()
        .and_then(|l| l.iter().find(|x| x["id"] == "acme"))
        .cloned()
        .unwrap_or_default();
    assert_eq!(acme["usage"]["queued"], 1, "{acme}");
    assert!(acme["usage"]["rows_24h"].is_number(), "{acme}");

    // Archiving is for good.
    assert_eq!(call(&a, "POST", "/v1/accounts/acme/archive", None).0, 200);
    assert_eq!(call(&a, "GET", "/v1/sources?workspace=acme", None).0, 403);
    assert_eq!(call(&a, "POST", "/v1/accounts/acme/resume", None).0, 422);
    assert_eq!(
        call(&a, "GET", "/v1/accounts/acme", None).1["status"],
        "archived"
    );

    // The default account cannot be closed; an unknown one is not found.
    assert_eq!(
        call(&a, "POST", "/v1/accounts/default/suspend", None).0,
        422
    );
    assert_eq!(call(&a, "POST", "/v1/accounts/ghost/suspend", None).0, 422);
    assert_eq!(call(&a, "GET", "/v1/accounts/ghost", None).0, 404);

    // Every change is in the audit log.
    let (_, audit) = call(&a, "GET", "/v1/audit?limit=200", None);
    let text = audit.to_string();
    for action in [
        "account.create",
        "account.suspend",
        "account.resume",
        "account.archive",
    ] {
        assert!(text.contains(action), "{action} is not audited: {text}");
    }
    let _ = server.kill();
    let _ = server.wait();

    // Without the setting, any workspace name works, as before.
    let (mut open, b) = serve(&url, &schema, false);
    assert_eq!(call(&b, "GET", "/v1/sources?workspace=ghost", None).0, 200);

    // An install that used workspaces before accounts existed adopts them (E36-9): a dry run lists
    // them and writes nothing, then the real run creates the accounts.
    let source = json!({"connector": "postgresql", "config": {"url": "secret://env/X"}});
    assert!(call(&b, "PUT", "/v1/sources/crm?workspace=legacy", Some(&source)).0 < 300);
    let (status, dry) = call(&b, "POST", "/v1/accounts/adopt", None);
    assert_eq!(status, 200, "{dry}");
    assert_eq!(dry["dry_run"], true);
    let listed: Vec<&str> = dry["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["workspace"].as_str())
        .collect();
    assert!(listed.contains(&"legacy"), "{dry}");
    assert_eq!(call(&b, "GET", "/v1/accounts/legacy", None).0, 404);
    let (status, done) = call(&b, "POST", "/v1/accounts/adopt?dry_run=false", None);
    assert_eq!(status, 200, "{done}");
    let (status, account) = call(&b, "GET", "/v1/accounts/legacy", None);
    assert_eq!(status, 200, "{account}");
    assert_eq!(account["status"], "active");
    let (_, again) = call(&b, "POST", "/v1/accounts/adopt", None);
    assert!(!again["accounts"].to_string().contains("legacy"), "{again}");
    let _ = open.kill();
    let _ = open.wait();
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}
