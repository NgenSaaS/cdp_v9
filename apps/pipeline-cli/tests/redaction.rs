//! Redaction audit (E8-3): seed real secrets, run success and failure paths
//! through the CLI, and search every output for them.
#![cfg(feature = "it")]

use std::path::Path;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn files_under(root: &Path, out: &mut Vec<(String, String)>) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files_under(&path, out);
        } else if let Ok(text) = std::fs::read_to_string(&path) {
            out.push((path.display().to_string(), text));
        }
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn seeded_secrets_never_appear_in_any_output() {
    let Ok(admin_url) = std::env::var("CDP_IT_PG_URL") else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let (role, table) = (
        format!("cdp_redact_{nanos}"),
        format!("redact_target_{nanos}"),
    );
    let password = format!("Seeded-Pw-{nanos}");
    let wrong = format!("Wrong-Pw-{nanos}");
    let (mut db, _) = connectors::pg::connect(&admin_url, &serde_json::Value::Null).expect("admin");
    db.batch_execute(&format!(
        "CREATE ROLE {role} LOGIN PASSWORD '{password}'; CREATE TABLE {table} (id int4 PRIMARY KEY, email text);
         GRANT ALL ON TABLE {table} TO {role}; GRANT USAGE, CREATE ON SCHEMA public TO {role};"
    ))
    .expect("setup");
    let at = admin_url
        .split_once('@')
        .map(|(_, rest)| rest)
        .expect("url host");
    let work = std::env::temp_dir().join(format!("cdp_redact_{nanos}"));
    let secrets = work.join("secrets");
    std::fs::create_dir_all(&secrets).expect("dirs");
    std::fs::write(
        secrets.join("good-url"),
        format!("postgres://{role}:{password}@{at}\n"),
    )
    .expect("secret");
    std::fs::write(
        secrets.join("bad-url"),
        format!("postgres://{role}:{wrong}@{at}\n"),
    )
    .expect("secret");
    std::fs::write(work.join("in.csv"), "id,email\n1,a@x.io\n2,no-at-sign\n").expect("csv");
    let pipeline = |name: &str, secret: &str, rules: &str| {
        let path = work.join(format!("{name}.yaml"));
        std::fs::write(
            &path,
            format!(
                "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - type: quality\n      rules: [{rules}]\n  sink: {{ connector: postgresql, config: {{ url: 'secret://file/{secret}', table: {table}, keys: [id] }} }}\n",
                work.join("in.csv").display()
            ),
        )
        .expect("yaml");
        path
    };
    let quarantine = "{ name: email_valid, check: \"email like '%@%'\", on_fail: quarantine }";
    let failing = "{ name: email_valid, check: \"email like '%@%'\", on_fail: fail }";
    let runs = [
        ("run", pipeline("redact-ok", "good-url", quarantine), true),
        ("run", pipeline("redact-auth", "bad-url", quarantine), false),
        (
            "run",
            pipeline("redact-quality", "good-url", failing),
            false,
        ),
        (
            "explain",
            pipeline("redact-explain", "good-url", quarantine),
            true,
        ),
    ];
    let mut outputs = Vec::new();
    for (command, path, should_succeed) in &runs {
        let mut cli = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"));
        cli.arg(command);
        if *command == "explain" {
            cli.arg("--json");
        }
        let out = cli
            .arg(path)
            .env("CDP_SECRET_DIR", &secrets)
            .env("CDP_EVIDENCE_DIR", work.join("evidence"))
            .env("CDP_STATE_DIR", work.join("state"))
            .output()
            .expect("cli");
        assert_eq!(
            out.status.success(),
            *should_succeed,
            "{command} {}: {}",
            path.display(),
            String::from_utf8_lossy(&out.stderr)
        );
        outputs.push((
            format!("{command} stdout"),
            String::from_utf8_lossy(&out.stdout).into_owned(),
        ));
        outputs.push((
            format!("{command} stderr"),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ));
    }
    files_under(&work.join("evidence"), &mut outputs);
    files_under(&work.join("state"), &mut outputs);
    assert!(
        outputs
            .iter()
            .any(|(name, _)| name.ends_with("evidence.html")),
        "bundles were written"
    );
    assert!(
        outputs.iter().any(|(_, text)| text.contains("PLAT-PG-001")),
        "the auth failure is reported"
    );
    for (name, text) in &outputs {
        for secret in [&password, &wrong] {
            assert!(
                !text.contains(secret.as_str()),
                "{name} leaks a seeded secret"
            );
        }
    }
    db.batch_execute(&format!(
        "DROP TABLE {table}; REVOKE ALL ON SCHEMA public FROM {role}; DROP ROLE {role}"
    ))
    .expect("cleanup");
    let _ = std::fs::remove_dir_all(work);
}
