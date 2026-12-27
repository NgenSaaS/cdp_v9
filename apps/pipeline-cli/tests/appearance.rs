//! Appearance (E36-32): the platform admin sets the admin console's look, what clients start
//! with and what they may not change; a client's admin chooses within that; nobody can choose
//! a colour that cannot be read.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_pipeline-cli");

fn call(a: &str, token: &str, method: &str, path: &str, body: &str) -> (u16, Value) {
    let r = ureq::request(method, &format!("http://{a}{path}"))
        .set("Authorization", &format!("Bearer {token}"));
    let response = match r.send_string(body) {
        Ok(r) | Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("{e}"),
    };
    let status = response.status();
    let text = response.into_string().unwrap_or_default();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

#[test]
#[allow(clippy::too_many_lines)] // one story, step by step
fn the_platform_sets_defaults_and_locks_and_each_client_chooses_its_look() {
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
    let schema = format!("cdp_it_look_{}", std::process::id());
    let mut server = Command::new(CLI)
        .args(["serve", "--listen", "127.0.0.1:0"])
        .env("CDP_CONTROL_URL", &url)
        .env("CDP_CONTROL_SCHEMA", &schema)
        .env("CDP_API_TOKEN", "t0ken")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = BufReader::new(server.stderr.take().unwrap());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    std::thread::spawn(move || for _ in reader.lines() {});
    let a = line
        .trim()
        .strip_prefix("listening on http://")
        .unwrap_or_else(|| panic!("{line}"))
        .to_owned();

    // The console's own files: the catalogue and the fonts, served by the platform.
    let (s, catalogue) = call(&a, "", "GET", "/console/themes.json", "");
    assert_eq!(s, 200);
    assert_eq!(catalogue["zorvek"]["themes"].as_object().unwrap().len(), 5);
    let font = ureq::get(&format!("http://{a}/console/fonts/inter.woff2"))
        .call()
        .unwrap();
    assert_eq!(font.header("content-type"), Some("font/woff2"));
    let logo = ureq::get(&format!("http://{a}/console/brand/mark.png"))
        .call()
        .unwrap();
    assert_eq!(logo.header("content-type"), Some("image/png"));
    assert_eq!(
        ureq::get(&format!("http://{a}/console/brand/nope.png"))
            .call()
            .err()
            .map(|e| e.to_string().contains("404")),
        Some(true)
    );
    let page = ureq::get(&format!("http://{a}/console")).call().unwrap();
    assert!(
        page.header("content-security-policy")
            .unwrap()
            .contains("font-src 'self'")
    );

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
    }
    let key = |role: &str| {
        let (s, k) = call(
            &a,
            "t0ken",
            "POST",
            "/v1/accounts/acme/keys",
            &json!({"name": role, "role": role}).to_string(),
        );
        assert_eq!(s, 201, "{k}");
        k["key"].as_str().unwrap().to_owned()
    };
    // A client key is at most an engineer; a client's admin signs in through the organisation's
    // sign-in. Here the platform token stands in for that admin, on acme's workspace.
    let engineer = key("engineer");
    let admin = "t0ken";
    let acme = "/v1/appearance?workspace=acme";

    // Nothing set: Graphite, with its own font, menu and accent.
    let (s, look) = call(&a, &engineer, "GET", "/v1/appearance", "");
    assert_eq!(s, 200, "{look}");
    assert_eq!(
        look["workspace"], "acme",
        "a client key reads its own client's look"
    );
    assert_eq!(look["effective"]["theme"], "graphite");
    assert_eq!(look["effective"]["font"], "inter");
    assert_eq!(
        look["can_change"], false,
        "an engineer does not change the look"
    );
    assert_eq!(call(&a, admin, "GET", acme, "").1["can_change"], true);
    assert_eq!(look["choices"]["themes"][0]["id"], "graphite");

    // The platform: its own look, what clients start with, and a lock.
    let platform = json!({
        "settings": {"theme": "carbon-night"},
        "client_defaults": {"theme": "polar", "density": "compact"},
        "locks": ["corners"],
    });
    let (s, body) = call(
        &a,
        &engineer,
        "PUT",
        "/v1/appearance?workspace=default",
        &platform.to_string(),
    );
    assert_eq!(
        s, 403,
        "a client key does not set the platform's look: {body}"
    );
    let (s, body) = call(
        &a,
        "t0ken",
        "PUT",
        "/v1/appearance?workspace=default",
        &platform.to_string(),
    );
    assert_eq!(s, 200, "{body}");
    assert_eq!(body["effective"]["theme"], "carbon-night");

    let (_, look) = call(&a, &engineer, "GET", "/v1/appearance", "");
    assert_eq!(look["effective"]["theme"], "polar", "{look}");
    assert_eq!(look["effective"]["density"], "compact");
    assert_eq!(look["locks"], json!(["corners"]));

    // The client's admin chooses; an engineer may not; a lock holds; an unreadable accent is refused.
    let mine = json!({"settings": {"theme": "terminal", "menu": "top", "density": "comfortable"}});
    let (s, _) = call(&a, &engineer, "PUT", "/v1/appearance", &mine.to_string());
    assert_eq!(s, 403);
    let (s, body) = call(&a, admin, "PUT", acme, &mine.to_string());
    assert_eq!(s, 200, "{body}");
    assert_eq!(body["effective"]["theme"], "terminal");
    assert_eq!(body["effective"]["font"], "jetbrains-mono");
    assert_eq!(body["effective"]["menu"], "top");
    assert_eq!(body["effective"]["accent"], "#f2a93b");
    let (s, body) = call(
        &a,
        admin,
        "PUT",
        acme,
        r#"{"settings": {"corners": "square"}}"#,
    );
    assert_eq!(s, 403, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-LOOK-003");
    let (s, body) = call(
        &a,
        admin,
        "PUT",
        acme,
        r##"{"settings": {"theme": "graphite", "accent": "#ffe066"}}"##,
    );
    assert_eq!(s, 422, "{body}");
    assert_eq!(body["diagnostics"][0]["code"], "PLAT-LOOK-002");
    let (s, body) = call(
        &a,
        admin,
        "PUT",
        acme,
        r#"{"settings": {"theme": "sunset"}}"#,
    );
    assert_eq!(s, 422, "{body}");
    let (s, _) = call(&a, &engineer, "GET", "/v1/appearance?workspace=globex", "");
    assert_eq!(s, 403, "another client's look is not acme's to read");

    // Another client still has the platform's defaults.
    let (_, look) = call(&a, "t0ken", "GET", "/v1/appearance?workspace=globex", "");
    assert_eq!(look["effective"]["theme"], "polar");

    // Each change is in the audit trail.
    let (_, entries) = call(
        &a,
        "t0ken",
        "GET",
        "/v1/audit?workspace=acme&action=appearance.change",
        "",
    );
    assert!(entries.to_string().contains("theme=terminal"), "{entries}");

    let _ = server.kill();
    let _ = server.wait();
    let mut db = connectors::pg::connect(&url, &Value::Null).unwrap().0;
    db.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
