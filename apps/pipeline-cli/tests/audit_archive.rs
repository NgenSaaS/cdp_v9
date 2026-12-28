//! The audit log's copy outside the control database (E39-2): shipping, checking, and what a
//! database owner's changes look like against the copy, including the one `--verify` cannot
//! see (entries removed from the end).
#![cfg(feature = "it")]

use control::Control;
use control::audit::{AuditEntry, AuditOutcome};
use pipeline_cli::audit_archive::{Archive, check, ship};
use std::process::Command;

fn database() -> Option<String> {
    match std::env::var("CDP_IT_PG_URL") {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
                "CDP_IT_PG_URL is required"
            );
            eprintln!("skipping: CDP_IT_PG_URL is not set");
            None
        }
    }
}

fn entry(action: &str) -> AuditEntry {
    AuditEntry {
        actor: "ops".into(),
        role: Some("admin".into()),
        action: action.into(),
        resource: "/v1/pipelines/orders".into(),
        outcome: AuditOutcome::Succeeded,
        detail: None,
        source: "cli".into(),
    }
}

fn owner(url: &str) -> postgres::Client {
    connectors::pg::connect(url, &serde_json::Value::Null)
        .expect("connect")
        .0
}

#[test]
fn the_copy_catches_what_the_chain_alone_cannot() {
    let Some(url) = database() else { return };
    let schema = format!("cdp_it_auditarch_{}", std::process::id());
    let mut control = Control::connect(&url, &schema).unwrap();
    for n in 0..3 {
        control
            .audit(&entry(&format!("pipeline.register{n}")))
            .unwrap();
    }
    let dir = std::env::temp_dir().join(format!("cdp-audit-copy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let archive = Archive::open(dir.to_str().unwrap()).unwrap();

    let first = ship(&mut control, &archive, 2).unwrap();
    assert_eq!((first.files, first.entries), (2, 3), "two entries a file");
    assert_eq!(control.metrics().unwrap().audit_unshipped_age, Some(0.0));
    let found = check(&mut control, &archive).unwrap();
    assert_eq!((found.archived, found.unshipped), (3, 0));

    control.audit(&entry("pipeline.trigger")).unwrap();
    assert_eq!(check(&mut control, &archive).unwrap().unshipped, 1);
    assert!(
        control
            .metrics()
            .unwrap()
            .audit_unshipped_age
            .is_some_and(|a| a >= 0.0)
    );
    let second = ship(&mut control, &archive, 100).unwrap();
    assert_eq!((second.files, second.entries), (1, 1));
    assert_eq!(
        ship(&mut control, &archive, 100).unwrap().entries,
        0,
        "nothing new"
    );
    let last = second.last;

    // The table's owner turns the trigger off and removes the newest entry. The chain of what
    // is left still holds, so --verify passes; the copy shows the removal, and shipping stops.
    let mut db = owner(&url);
    db.batch_execute(&format!(
        "ALTER TABLE {schema}.audit_log DISABLE TRIGGER USER;
         DELETE FROM {schema}.audit_log WHERE id = {last};
         ALTER TABLE {schema}.audit_log ENABLE TRIGGER USER;"
    ))
    .unwrap();
    assert!(
        control.verify_audit().is_ok(),
        "the chain alone cannot see it"
    );
    let removed = check(&mut control, &archive).unwrap_err();
    assert_eq!(removed.code, "PLAT-AUDIT-002");
    assert!(
        removed.message.contains(&format!("entry {last} ")),
        "{removed}"
    );
    assert!(removed.message.contains("removed"), "{removed}");
    control.audit(&entry("pipeline.pause")).unwrap();
    let refused = ship(&mut control, &archive, 100).unwrap_err();
    assert_eq!(refused.code, "PLAT-AUDIT-002", "{refused}");

    // A changed entry in the middle is caught too.
    db.batch_execute(&format!(
        "ALTER TABLE {schema}.audit_log DISABLE TRIGGER USER;
         UPDATE {schema}.audit_log SET actor = 'someone-else' WHERE id = (SELECT min(id) + 1 FROM {schema}.audit_log);
         ALTER TABLE {schema}.audit_log ENABLE TRIGGER USER;"
    ))
    .unwrap();
    let changed = check(&mut control, &archive).unwrap_err();
    assert!(changed.message.contains("changed"), "{changed}");

    // The archive's files are never replaced.
    let files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .collect();
    assert_eq!(files.len(), 3);
    drop(control);
    db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same through the command line, into an S3-compatible bucket.
#[test]
fn the_command_ships_to_a_bucket_and_checks_it() {
    let Some(url) = database() else { return };
    let endpoint = match std::env::var("CDP_IT_S3_ENDPOINT") {
        Ok(e) if !e.is_empty() => e,
        _ => {
            assert!(
                std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
                "CDP_IT_S3_ENDPOINT is required"
            );
            eprintln!("skipping: CDP_IT_S3_ENDPOINT is not set");
            return;
        }
    };
    let schema = format!("cdp_it_auditbkt_{}", std::process::id());
    let mut control = Control::connect(&url, &schema).unwrap();
    control.audit(&entry("pipeline.register")).unwrap();
    let bucket = format!("cdp-audit-{}", std::process::id());
    create_bucket(&endpoint, &bucket);
    let target = format!("s3://{bucket}/audit");
    let cli = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
            .args(args)
            .args(["--json"])
            .env("CDP_CONTROL_URL", &url)
            .env("CDP_CONTROL_SCHEMA", &schema)
            .env("AWS_ENDPOINT", &endpoint)
            .env("AWS_ALLOW_HTTP", "true")
            .env("AWS_REGION", "us-east-1")
            .env("AWS_ACCESS_KEY_ID", "cdp")
            .env("AWS_SECRET_ACCESS_KEY", "cdp-secret")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()
    };
    let shipped = cli(&["audit", "--ship-to", &target]);
    assert_eq!(shipped["status"], "shipped");
    assert!(shipped["entries"].as_u64().unwrap() >= 1, "{shipped}");
    let checked = cli(&["audit", "--check-copy", &target]);
    assert_eq!(checked["status"], "matches", "{checked}");
    drop(control);
    owner(&url)
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

fn create_bucket(endpoint: &str, bucket: &str) {
    use std::io::{Read, Write};
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut stream = std::net::TcpStream::connect(authority).unwrap();
    write!(
        stream,
        "PUT /{bucket} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(
        response.starts_with("HTTP/1.1 200") || response.contains("BucketAlreadyOwnedByYou"),
        "{response}"
    );
}
