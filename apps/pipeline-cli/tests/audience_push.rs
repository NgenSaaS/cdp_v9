//! Pushing audiences (E26-3) against `PostgreSQL`, a folder and a small local web server: every
//! sync of a push audience is delivered with evidence, changes are checked again when sent, a
//! failed delivery waits and is tried again with the same idempotency key, erasing a customer
//! tells the destination to remove them, and no customer id or credential is in the evidence.
#![cfg(feature = "it")]
use connectors::secrets::PlatformSecrets;
use control::Control;
use pipeline_cli::audience_delivery::{deliver_now, lineage, plan, run_one};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

type Seen = Arc<Mutex<Vec<(u16, HashMap<String, String>, Value)>>>;

/// A web server that answers 500 to its first `fail_first` requests and 200 after, and keeps
/// what it was sent.
fn hook(fail_first: usize) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let keep = seen.clone();
    std::thread::spawn(move || {
        let mut failing = fail_first;
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            let (head, mut body) = loop {
                let n = stream.read(&mut buf).unwrap_or(0);
                raw.extend_from_slice(&buf[..n]);
                if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break (
                        String::from_utf8_lossy(&raw[..at]).into_owned(),
                        raw[at + 4..].to_vec(),
                    );
                }
                if n == 0 {
                    break (String::new(), Vec::new());
                }
            };
            let headers: HashMap<String, String> = head
                .lines()
                .skip(1)
                .filter_map(|l| l.split_once(':'))
                .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
                .collect();
            let length: usize = headers
                .get("content-length")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            while body.len() < length {
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                body.extend_from_slice(&buf[..n]);
            }
            let status = if failing > 0 {
                failing -= 1;
                500
            } else {
                200
            };
            keep.lock().unwrap().push((
                status,
                headers,
                serde_json::from_slice(&body).unwrap_or(Value::Null),
            ));
            let _ = stream.write_all(
                format!("HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            );
        }
    });
    (url, seen)
}

fn env(name: &str) -> Option<String> {
    let value = std::env::var(name).ok().filter(|u| !u.is_empty());
    if value.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "{name} is required"
        );
    }
    value
}

fn put(c: &mut Control, id: &str) {
    let map: Map<String, Value> = json!({"city": "Pune"}).as_object().unwrap().clone();
    c.put_profile("acme", id, &map)
        .unwrap_or_else(|e| panic!("{e:?}"));
}

fn n(v: &Value, key: &str) -> i64 {
    v[key].as_i64().unwrap_or_else(|| panic!("{key} in {v}"))
}

fn secrets_in(dir: &std::path::Path, files: &[(&str, &str)]) -> PlatformSecrets {
    std::fs::create_dir_all(dir).unwrap();
    for (name, value) in files {
        std::fs::write(dir.join(format!("acme.{name}")), value).unwrap();
    }
    PlatformSecrets::with_file_directory(dir)
}

fn lines(path: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// A raw connection with the workspace set, for looking at tables the API does not show.
fn raw(url: &str) -> postgres::Client {
    let (mut client, _) = connectors::pg::connect(url, &Value::Null).unwrap();
    client
        .execute("SELECT set_config('cdp.workspace', 'acme', false)", &[])
        .unwrap();
    client
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_push_audience_delivers_each_sync_with_evidence_and_checks_again_when_sending() {
    let (Some(url), Some(root)) = (env("CDP_IT_PG_URL"), env("CDP_AUDIENCE_FILE_ROOT")) else {
        return;
    };
    let tag = std::process::id();
    let schema = format!("cdp_it_push_{tag}");
    let mut c = Control::connect(&url, &schema).unwrap();
    let (hook_url, seen) = hook(1);
    let secrets_dir = std::env::temp_dir().join(format!("cdp-push-secrets-{tag}"));
    let secrets = secrets_in(
        &secrets_dir,
        &[("hook-url", &hook_url), ("hook-token", "Bearer tok-123456")],
    );
    let ids: Vec<String> = (1..=6).map(|i| format!("cust-{i:03}")).collect();
    for id in &ids {
        put(&mut c, id);
        c.set_consent("acme", id, "ads", "granted", "ana", None)
            .unwrap();
    }
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "eve", None).unwrap();

    let dir = format!("push-{tag}/files");
    let file_dest = json!({"kind": "file", "directory": dir});
    let rest_dest = json!({"kind": "rest", "url": "secret://file/acme.hook-url",
        "headers": {"Authorization": "secret://file/acme.hook-token"}, "batch_size": 4});
    // Refused: an inline token, a folder that leaves the root, an unknown setting.
    for bad in [
        json!({"kind": "rest", "url": "secret://file/acme.hook-url", "headers": {"Authorization": "Bearer abc"}}),
        json!({"kind": "file", "directory": "../outside"}),
        json!({"kind": "file", "directory": "x", "owner": "me"}),
    ] {
        assert!(
            c.put_audience("acme", "files", "ana", None, "pune", "ads", &bad)
                .is_err(),
            "{bad}"
        );
    }
    c.put_audience("acme", "files", "ana", None, "pune", "ads", &file_dest)
        .unwrap();
    c.put_audience("acme", "hook", "ana", None, "pune", "ads", &rest_dest)
        .unwrap();
    c.put_audience(
        "acme",
        "pulled",
        "ana",
        None,
        "pune",
        "ads",
        &json!({"kind": "pull"}),
    )
    .unwrap();

    // Sync 1 queues a delivery for each push audience and none for the pull one.
    let first = c.sync_audience("acme", "files", "eve", None).unwrap();
    let sync1 = n(&first, "id");
    let hook_sync = n(&c.sync_audience("acme", "hook", "eve", None).unwrap(), "id");
    let pulled = n(
        &c.sync_audience("acme", "pulled", "eve", None).unwrap(),
        "id",
    );
    assert!(c.sync_delivery("acme", "pulled", pulled).unwrap().is_none());
    assert_eq!(
        c.sync_delivery("acme", "files", sync1).unwrap().unwrap()["status"],
        "queued"
    );

    // The plan is there before anything is sent.
    let facts = c.sync_facts("acme", "files", sync1).unwrap().unwrap();
    let planned = plan(&facts);
    assert_eq!(planned["expected"]["adds"], 6);
    assert_eq!(planned["delivery_status"], "queued");
    assert!(planned["steps"].as_array().unwrap().len() >= 4);

    // Deliver the file. Everything is sent, the checksum is of what was sent, no id is in the evidence.
    let delivery = loop {
        let d = c.claim_delivery().unwrap().expect("a delivery is due");
        if d.audience == "files" {
            break d;
        }
        // The REST one is taken later, on purpose: put it back as it was.
        c.fail_delivery(&d, "held back by the test").unwrap();
    };
    let sent = run_one(&mut c, &delivery, &secrets).unwrap();
    assert_eq!((sent.adds, sent.removes, sent.withheld), (6, 0, 0));
    let file = std::path::Path::new(&root)
        .join(&dir)
        .join(format!("files-{sync1}.ndjson"));
    let written = lines(&file);
    assert_eq!(written.len(), 6);
    assert!(
        written
            .iter()
            .all(|l| l["change"] == "add" && l["audience"] == "files")
    );
    let mut hasher = Sha256::new();
    for id in &ids {
        hasher.update(format!("add\t{id}\n"));
    }
    let expected = hasher.finalize().iter().fold(String::new(), |mut s, b| {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
        s
    });
    let done = c.sync_delivery("acme", "files", sync1).unwrap().unwrap();
    assert_eq!(done["status"], "delivered");
    assert_eq!(done["checksum"], expected.as_str());
    let shown = done.to_string();
    assert!(!shown.contains("cust-"), "evidence holds no id: {shown}");
    let line = lineage(&c.sync_facts("acme", "files", sync1).unwrap().unwrap());
    assert_eq!(line["eventType"], "COMPLETE");
    assert!(
        line["outputs"][0]["namespace"]
            .as_str()
            .unwrap()
            .ends_with(".destination.file")
    );
    assert_eq!(
        line["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"],
        6
    );
    assert_eq!(line["run"]["runId"].as_str().unwrap().len(), 36);
    assert!(
        deliver_now(&mut c, "acme", "files", sync1, &secrets).is_err(),
        "already delivered"
    );

    // Consent is checked again when sending. Sync 2 adds cust-007; cust-007 withdraws before it is sent.
    put(&mut c, "cust-007");
    c.set_consent("acme", "cust-007", "ads", "granted", "ana", None)
        .unwrap();
    c.set_consent("acme", "cust-006", "ads", "withdrawn", "ana", None)
        .unwrap();
    c.evaluate_segment("acme", "pune").unwrap();
    let second = c.sync_audience("acme", "files", "eve", None).unwrap();
    assert_eq!((n(&second, "added"), n(&second, "removed")), (1, 1));
    c.set_consent("acme", "cust-007", "ads", "withdrawn", "ana", None)
        .unwrap();
    let sync2 = n(&second, "id");
    let late = deliver_now(&mut c, "acme", "files", sync2, &secrets).unwrap();
    assert_eq!(late["status"], "delivered");
    assert_eq!(
        (
            n(&late, "adds_sent"),
            n(&late, "removes_sent"),
            n(&late, "withheld_no_consent")
        ),
        (0, 1, 1)
    );
    let second_file = lines(
        &std::path::Path::new(&root)
            .join(&dir)
            .join(format!("files-{sync2}.ndjson")),
    );
    assert_eq!(second_file.len(), 1);
    assert_eq!(
        (&second_file[0]["id"], &second_file[0]["change"]),
        (&json!("cust-006"), &json!("remove"))
    );

    // REST: the first request is refused (500), so the delivery waits; the retry sends the same
    // batches under the same idempotency keys.
    let waiting = deliver_now(&mut c, "acme", "hook", hook_sync, &secrets).unwrap();
    assert_eq!(waiting["status"], "retrying", "{waiting}");
    assert!(waiting["last_error"].as_str().unwrap().contains("500"));
    assert_eq!(waiting["evidence"]["attempts"].as_array().unwrap().len(), 1);
    let finished = deliver_now(&mut c, "acme", "hook", hook_sync, &secrets).unwrap();
    assert_eq!(finished["status"], "delivered", "{finished}");
    // cust-006 withdrew after this sync was made, so they are not added: checked again when sending.
    assert_eq!(
        (
            n(&finished, "adds_sent"),
            n(&finished, "withheld_no_consent"),
            n(&finished, "batches")
        ),
        (5, 1, 2)
    );
    {
        let log = seen.lock().unwrap();
        let ok: Vec<_> = log.iter().filter(|(s, _, _)| *s == 200).collect();
        assert_eq!(ok.len(), 2, "two batches: 4 changes, then 1 of the next 2");
        let key = |h: &HashMap<String, String>| h["idempotency-key"].clone();
        assert_eq!(key(&log[0].1), key(&ok[0].1), "a retry repeats the key");
        assert_ne!(key(&ok[0].1), key(&ok[1].1));
        assert_eq!(ok[0].1["authorization"], "Bearer tok-123456");
        let total: usize = ok
            .iter()
            .map(|(_, _, b)| b["changes"].as_array().unwrap().len())
            .sum();
        assert_eq!(total, 5);
    }
    assert!(
        !finished.to_string().contains("tok-123456"),
        "no credential in the evidence"
    );

    // Erasing a customer tells both push destinations to remove them; the id is kept only until then.
    c.erase_customer("acme", "cust-001", "cust-001", "ana", "right to erasure")
        .unwrap();
    let mut db = raw(&url);
    let held = |db: &mut postgres::Client| -> i64 {
        db.query_one(
            &format!("SELECT count(*) FROM {schema}.audience_removals"),
            &[],
        )
        .unwrap()
        .get(0)
    };
    assert_eq!(held(&mut db), 2);
    let mut told = 0;
    while let Some(d) = c.claim_delivery().unwrap() {
        assert_eq!(d.reason, "erasure");
        let sent = run_one(&mut c, &d, &secrets).unwrap();
        assert_eq!((sent.adds, sent.removes), (0, 1));
        told += 1;
    }
    assert_eq!(told, 2);
    assert_eq!(
        held(&mut db),
        0,
        "the erased id is dropped once the destination has been told"
    );
    let removal_file = std::fs::read_dir(std::path::Path::new(&root).join(&dir))
        .unwrap()
        .filter_map(Result::ok)
        .find(|f| f.file_name().to_string_lossy().contains("erasure"))
        .expect("an erasure file");
    let removal = lines(&removal_file.path());
    assert_eq!(
        (&removal[0]["id"], &removal[0]["change"]),
        (&json!("cust-001"), &json!("remove"))
    );
    assert!(seen.lock().unwrap().iter().any(|(s, _, b)| *s == 200
        && b["changes"][0]["id"] == "cust-001"
        && b["changes"][0]["change"] == "remove"));

    // A destination that cannot be reached ends failed after its attempts; running it again starts over.
    c.put_audience(
        "acme",
        "dead",
        "ana",
        None,
        "pune",
        "ads",
        &json!({"kind": "rest", "url": "secret://file/acme.dead-url", "max_attempts": 1}),
    )
    .unwrap();
    let dead_secrets = secrets_in(&secrets_dir, &[("dead-url", "http://127.0.0.1:1/none")]);
    let dead = n(&c.sync_audience("acme", "dead", "eve", None).unwrap(), "id");
    let failed = deliver_now(&mut c, "acme", "dead", dead, &dead_secrets).unwrap();
    assert_eq!(
        (failed["status"].as_str().unwrap(), n(&failed, "attempts")),
        ("failed", 1),
        "{failed}"
    );
    let again = deliver_now(&mut c, "acme", "dead", dead, &dead_secrets).unwrap();
    assert_eq!(
        (again["status"].as_str().unwrap(), n(&again, "attempts")),
        ("failed", 1)
    );
    assert_eq!(
        lineage(&c.sync_facts("acme", "dead", dead).unwrap().unwrap())["eventType"],
        "FAIL"
    );

    // Another workspace sees none of it.
    assert_eq!(
        c.audience_deliveries("other", "files", 10).unwrap().len(),
        0
    );
    drop(c);
    let _ = std::fs::remove_dir_all(&secrets_dir);
    let _ = std::fs::remove_dir_all(std::path::Path::new(&root).join(format!("push-{tag}")));
    raw(&url)
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
fn a_postgresql_destination_is_changed_by_adds_and_removes_and_repeats_are_harmless() {
    let Some(url) = env("CDP_IT_PG_URL") else {
        return;
    };
    let tag = std::process::id();
    let schema = format!("cdp_it_pgpush_{tag}");
    let mut c = Control::connect(&url, &schema).unwrap();
    let secrets_dir = std::env::temp_dir().join(format!("cdp-pgpush-secrets-{tag}"));
    let secrets = secrets_in(&secrets_dir, &[("dest-url", &url)]);
    let mut db = raw(&url);
    db.batch_execute(&format!(
        "CREATE TABLE {schema}.members_out (profile_id text, audience text)"
    ))
    .unwrap();
    for id in ["p1", "p2", "p3"] {
        put(&mut c, id);
        c.set_consent("acme", id, "ads", "granted", "ana", None)
            .unwrap();
    }
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "eve", None).unwrap();
    // Refused: a table name that is not a name.
    assert!(c.put_audience("acme", "pg", "ana", None, "pune", "ads",
        &json!({"kind": "postgresql", "url": "secret://file/acme.dest-url", "table": "a; drop table b"})).is_err());
    c.put_audience(
        "acme",
        "pg",
        "ana",
        None,
        "pune",
        "ads",
        &json!({"kind": "postgresql", "url": "secret://file/acme.dest-url",
                "table": format!("{schema}.members_out"), "audience_column": "audience"}),
    )
    .unwrap();
    let rows = |db: &mut postgres::Client| -> Vec<String> {
        db.query(
            &format!("SELECT profile_id FROM {schema}.members_out ORDER BY 1"),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
    };

    let one = n(&c.sync_audience("acme", "pg", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "pg", one, &secrets).unwrap();
    assert_eq!(
        (done["status"].as_str().unwrap(), n(&done, "adds_sent")),
        ("delivered", 3),
        "{done}"
    );
    assert_eq!(rows(&mut db), ["p1", "p2", "p3"]);

    // Sent again (as after a crash before it was recorded): nothing is duplicated.
    db.execute(
        &format!("UPDATE {schema}.audience_deliveries SET status = 'queued' WHERE sync_id = $1"),
        &[&one],
    )
    .unwrap();
    let d = c.claim_delivery().unwrap().unwrap();
    run_one(&mut c, &d, &secrets).unwrap();
    assert_eq!(rows(&mut db), ["p1", "p2", "p3"], "a repeat adds nothing");

    // A withdrawal becomes a removal in the table.
    c.set_consent("acme", "p2", "ads", "withdrawn", "ana", None)
        .unwrap();
    let two = n(&c.sync_audience("acme", "pg", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "pg", two, &secrets).unwrap();
    assert_eq!((n(&done, "adds_sent"), n(&done, "removes_sent")), (0, 1));
    assert_eq!(rows(&mut db), ["p1", "p3"]);

    // A sync that changes nothing is delivered at once, with nothing sent.
    let three = n(&c.sync_audience("acme", "pg", "eve", None).unwrap(), "id");
    let quiet = c.sync_delivery("acme", "pg", three).unwrap().unwrap();
    assert_eq!(quiet["status"], "delivered");
    assert_eq!(quiet["evidence"]["nothing_to_send"], true);
    drop(c);
    let _ = std::fs::remove_dir_all(&secrets_dir);
    drop(db);
    raw(&url)
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

/// The story every table destination tells: three members arrive, a repeat adds nothing, a
/// withdrawal becomes a removal, and a quiet sync sends nothing. `rows` reads the table back.
fn table_story(kind: &str, url: &str, table: &str, mut rows: impl FnMut() -> Vec<String>) {
    let Some(pg) = env("CDP_IT_PG_URL") else {
        return;
    };
    let tag = std::process::id();
    let schema = format!("cdp_it_{kind}push_{tag}");
    let mut c = Control::connect(&pg, &schema).unwrap();
    let secrets_dir = std::env::temp_dir().join(format!("cdp-{kind}push-secrets-{tag}"));
    let secrets = secrets_in(&secrets_dir, &[("dest-url", url)]);
    for id in ["p1", "p2", "p3"] {
        put(&mut c, id);
        c.set_consent("acme", id, "ads", "granted", "ana", None)
            .unwrap();
    }
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "eve", None).unwrap();
    assert!(
        c.put_audience(
            "acme",
            "t",
            "ana",
            None,
            "pune",
            "ads",
            &json!({"kind": kind, "url": "secret://file/acme.dest-url", "table": "a; drop table b"})
        )
        .is_err(),
        "a table name that is not a name is refused"
    );
    c.put_audience(
        "acme",
        "t",
        "ana",
        None,
        "pune",
        "ads",
        &json!({"kind": kind, "url": "secret://file/acme.dest-url", "table": table,
                "audience_column": "audience"}),
    )
    .unwrap();
    let mut db = raw(&pg);

    let one = n(&c.sync_audience("acme", "t", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "t", one, &secrets).unwrap();
    assert_eq!(
        (done["status"].as_str().unwrap(), n(&done, "adds_sent")),
        ("delivered", 3),
        "{done}"
    );
    assert_eq!(rows(), ["p1", "p2", "p3"]);

    // Sent again, as after a crash before it was recorded: nothing is duplicated.
    db.execute(
        &format!("UPDATE {schema}.audience_deliveries SET status = 'queued' WHERE sync_id = $1"),
        &[&one],
    )
    .unwrap();
    let d = c.claim_delivery().unwrap().unwrap();
    run_one(&mut c, &d, &secrets).unwrap();
    assert_eq!(rows(), ["p1", "p2", "p3"], "a repeat adds nothing");

    // A withdrawal becomes a removal in the table.
    c.set_consent("acme", "p2", "ads", "withdrawn", "ana", None)
        .unwrap();
    let two = n(&c.sync_audience("acme", "t", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "t", two, &secrets).unwrap();
    assert_eq!((n(&done, "adds_sent"), n(&done, "removes_sent")), (0, 1));
    assert_eq!(rows(), ["p1", "p3"]);

    let three = n(&c.sync_audience("acme", "t", "eve", None).unwrap(), "id");
    let quiet = c.sync_delivery("acme", "t", three).unwrap().unwrap();
    assert_eq!(quiet["evidence"]["nothing_to_send"], true);
    drop(c);
    let _ = std::fs::remove_dir_all(&secrets_dir);
    drop(db);
    raw(&pg)
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
fn a_mysql_destination_is_changed_by_adds_and_removes_and_repeats_are_harmless() {
    use mysql::prelude::Queryable;
    let Some(url) = env("CDP_IT_MYSQL_URL") else {
        return;
    };
    let table = format!("members_out_my_{}", std::process::id());
    let mut db = mysql::Conn::new(mysql::Opts::from_url(&url).unwrap()).unwrap();
    db.query_drop(format!(
        "CREATE TABLE {table} (profile_id VARCHAR(128), audience VARCHAR(64))"
    ))
    .unwrap();
    let mut reader = mysql::Conn::new(mysql::Opts::from_url(&url).unwrap()).unwrap();
    table_story("mysql", &url, &table, || {
        reader
            .query(format!("SELECT profile_id FROM {table} ORDER BY 1"))
            .unwrap()
    });
    db.query_drop(format!("DROP TABLE {table}")).unwrap();
}

#[test]
fn a_sql_server_destination_is_changed_by_adds_and_removes_and_repeats_are_harmless() {
    let Some(url) = env("CDP_IT_MSSQL_URL") else {
        return;
    };
    let table = format!("dbo.members_out_ms_{}", std::process::id());
    let mut db = connectors::sqlserver_io::connect(&url, &Value::Null).unwrap();
    db.execute(&format!(
        "CREATE TABLE {table} (profile_id NVARCHAR(128), audience NVARCHAR(64))"
    ))
    .unwrap();
    let mut reader = connectors::sqlserver_io::connect(&url, &Value::Null).unwrap();
    table_story("sqlserver", &url, &table, || {
        reader
            .query_text(&format!("SELECT profile_id FROM {table} ORDER BY 1"))
            .unwrap()
            .into_iter()
            .map(|row| row[0].clone().unwrap_or_default())
            .collect()
    });
    db.execute(&format!("DROP TABLE {table}")).unwrap();
}

#[test]
fn a_destination_sets_its_retry_wait_and_the_pace_of_its_batches() {
    let Some(url) = env("CDP_IT_PG_URL") else {
        return;
    };
    let tag = std::process::id();
    let schema = format!("cdp_it_policy_{tag}");
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["p1", "p2", "p3"] {
        put(&mut c, id);
        c.set_consent("acme", id, "ads", "granted", "ana", None)
            .unwrap();
    }
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "eve", None).unwrap();
    let dir = std::env::temp_dir().join(format!("cdp-policy-{tag}"));
    let (hook_url, seen) = hook(0);
    let secrets = secrets_in(
        &dir,
        &[
            ("ok-url", &hook_url),
            ("dead-url", "http://127.0.0.1:1/none"),
        ],
    );

    // Three one-member batches at 600 a minute (a tenth of a second apart) take at least 0.2 s.
    c.put_audience(
        "acme",
        "paced",
        "ana",
        None,
        "pune",
        "ads",
        &json!({"kind": "rest", "url": "secret://file/acme.ok-url", "batch_size": 1, "max_batches_per_minute": 600}),
    )
    .unwrap();
    let sync = n(
        &c.sync_audience("acme", "paced", "eve", None).unwrap(),
        "id",
    );
    let started = std::time::Instant::now();
    let done = deliver_now(&mut c, "acme", "paced", sync, &secrets).unwrap();
    assert_eq!(done["status"], "delivered", "{done}");
    assert_eq!(n(&done, "batches"), 3);
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(200),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(seen.lock().unwrap().len(), 3);

    // A failed attempt waits the destination's own base time, not the default 30 seconds.
    c.put_audience(
        "acme",
        "slow",
        "ana",
        None,
        "pune",
        "ads",
        &json!({"kind": "rest", "url": "secret://file/acme.dead-url", "max_attempts": 3,
            "retry_base_seconds": 5, "retry_max_seconds": 8}),
    )
    .unwrap();
    let dead = n(&c.sync_audience("acme", "slow", "eve", None).unwrap(), "id");
    let failed = deliver_now(&mut c, "acme", "slow", dead, &secrets).unwrap();
    assert_eq!(failed["status"], "retrying", "{failed}");
    let wait: f64 = raw(&url)
        .query_one(
            &format!(
                "SELECT EXTRACT(EPOCH FROM (next_attempt_at - now()))::float8 FROM {schema}.audience_deliveries WHERE sync_id = $1"
            ),
            &[&dead],
        )
        .unwrap()
        .get(0);
    assert!(
        (0.0..=5.5).contains(&wait),
        "waits about 5 seconds, not 30: {wait}"
    );
    drop(c);
    let _ = std::fs::remove_dir_all(&dir);
    raw(&url)
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn a_destination_holds_back_suppressed_members_and_caps_how_often_one_is_added() {
    let Some(url) = env("CDP_IT_PG_URL") else {
        return;
    };
    let tag = std::process::id();
    let schema = format!("cdp_it_suppress_{tag}");
    let mut c = Control::connect(&url, &schema).unwrap();
    for (id, vip) in [("p1", "no"), ("p2", "yes"), ("p3", "no")] {
        let map: Map<String, Value> = json!({"city": "Pune", "loyalty_tier": vip})
            .as_object()
            .unwrap()
            .clone();
        c.put_profile("acme", id, &map).unwrap();
        c.set_consent("acme", id, "ads", "granted", "ana", None)
            .unwrap();
    }
    for (name, field, value) in [("pune", "city", "Pune"), ("vip", "loyalty_tier", "yes")] {
        c.put_segment(
            "acme",
            name,
            "ana",
            None,
            &json!({"filter": {"field": field, "op": "eq", "value": value}}),
        )
        .unwrap();
        c.publish_segment("acme", name, "eve", None).unwrap();
        c.evaluate_segment("acme", name).unwrap();
    }
    let dir = std::env::temp_dir().join(format!("cdp-suppress-{tag}"));
    let (hook_url, seen) = hook(0);
    let secrets = secrets_in(&dir, &[("ok-url", &hook_url)]);
    let dest = |extra: Value| {
        let mut d = json!({"kind": "rest", "url": "secret://file/acme.ok-url"});
        for (k, v) in extra.as_object().unwrap() {
            d[k] = v.clone();
        }
        d
    };
    for bad in [
        dest(json!({"suppress_segments": "vip"})),
        dest(json!({"suppress_segments": ["a", "b", "c", "d", "e", "f"]})),
        dest(json!({"suppress_segments": ["Bad Name"]})),
        dest(json!({"frequency_cap": {"max_adds": 0, "per_hours": 24}})),
        dest(json!({"frequency_cap": {"max_adds": 1}})),
    ] {
        assert!(
            c.put_audience("acme", "x", "ana", None, "pune", "ads", &bad)
                .is_err(),
            "{bad}"
        );
    }

    // A member of the suppression segment is not sent, and the evidence says how many were held.
    c.put_audience(
        "acme",
        "sup",
        "ana",
        None,
        "pune",
        "ads",
        &dest(json!({"suppress_segments": ["vip"]})),
    )
    .unwrap();
    let sync = n(&c.sync_audience("acme", "sup", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "sup", sync, &secrets).unwrap();
    assert_eq!(done["status"], "delivered", "{done}");
    assert_eq!(n(&done, "adds_sent"), 2, "{done}");
    assert_eq!(
        done["evidence"]["withheld_by_destination_rules"], 1,
        "{done}"
    );
    let mut ids: Vec<String> = seen
        .lock()
        .unwrap()
        .iter()
        .flat_map(|(_, _, b)| b["changes"].as_array().cloned().unwrap_or_default())
        .map(|ch| ch["id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    assert_eq!(ids, ["p1", "p3"], "p2 is suppressed");
    // The per-member view says the same, by id and reason (E28-10).
    let status = |c: &mut Control, name: &str, sync: i64| -> Vec<(String, String)> {
        c.sync_member_status("acme", name, sync, None, 100)
            .unwrap()
            .unwrap()["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| {
                (
                    m["id"].as_str().unwrap().to_owned(),
                    m["status"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    assert_eq!(
        status(&mut c, "sup", sync),
        vec![
            pair("p1", "sent"),
            pair("p2", "suppressed_by_segment"),
            pair("p3", "sent")
        ]
    );
    assert!(
        c.sync_member_status("acme", "sup", 999_999, None, 10)
            .unwrap()
            .is_none()
    );

    // A cap of one addition a day: a member sent once, taken out and put back, is not added again.
    c.put_audience(
        "acme",
        "cap",
        "ana",
        None,
        "pune",
        "ads",
        &dest(json!({"frequency_cap": {"max_adds": 1, "per_hours": 24}})),
    )
    .unwrap();
    let first = n(&c.sync_audience("acme", "cap", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "cap", first, &secrets).unwrap();
    assert_eq!(n(&done, "adds_sent"), 3, "{done}");
    c.set_consent("acme", "p1", "ads", "withdrawn", "ana", None)
        .unwrap();
    let out = n(&c.sync_audience("acme", "cap", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "cap", out, &secrets).unwrap();
    assert_eq!(
        n(&done, "removes_sent"),
        1,
        "removals are never held: {done}"
    );
    c.set_consent("acme", "p1", "ads", "granted", "ana", None)
        .unwrap();
    let back = n(&c.sync_audience("acme", "cap", "eve", None).unwrap(), "id");
    let done = deliver_now(&mut c, "acme", "cap", back, &secrets).unwrap();
    assert_eq!(n(&done, "adds_sent"), 0, "{done}");
    assert_eq!(
        done["evidence"]["withheld_by_destination_rules"], 1,
        "{done}"
    );
    let capped = status(&mut c, "cap", back);
    assert_eq!(capped, vec![pair("p1", "frequency_capped")]);
    assert_eq!(
        status(&mut c, "cap", out),
        vec![pair("p1", "changed_since_sync")],
        "the removal was sent, then the member came back"
    );
    drop(c);
    let _ = std::fs::remove_dir_all(&dir);
    raw(&url)
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[test]
#[allow(clippy::too_many_lines)] // one story, top to bottom
fn an_audience_set_to_follow_its_segment_is_synced_when_a_scheduled_evaluation_moves_it() {
    let Some(url) = env("CDP_IT_PG_URL") else {
        return;
    };
    let tag = std::process::id();
    let schema = format!("cdp_it_follow_{tag}");
    let mut c = Control::connect(&url, &schema).unwrap();
    for id in ["p1", "p2"] {
        put(&mut c, id);
        c.set_consent("acme", id, "ads", "granted", "ana", None)
            .unwrap();
    }
    c.put_segment(
        "acme",
        "pune",
        "ana",
        None,
        &json!({"filter": {"field": "city", "op": "eq", "value": "Pune"}}),
    )
    .unwrap();
    c.publish_segment("acme", "pune", "eve", None).unwrap();
    c.evaluate_segment("acme", "pune").unwrap();
    let hook_dest = |follow: bool| {
        let mut d = json!({"kind": "rest", "url": "secret://file/acme.ok-url"});
        if follow {
            d["sync_after_segment"] = json!(true);
        }
        d
    };
    assert!(
        c.put_audience(
            "acme",
            "bad",
            "ana",
            None,
            "pune",
            "ads",
            &json!({"kind": "pull", "sync_after_segment": "yes"})
        )
        .is_err(),
        "true or false only"
    );
    c.put_audience(
        "acme",
        "follows",
        "ana",
        None,
        "pune",
        "ads",
        &hook_dest(true),
    )
    .unwrap();
    c.put_audience(
        "acme",
        "stays",
        "ana",
        None,
        "pune",
        "ads",
        &hook_dest(false),
    )
    .unwrap();
    c.put_refresh_schedule("acme", "segment", "pune", "*/10 * * * *", "UTC", true)
        .unwrap();
    let syncs =
        |c: &mut Control, name: &str| c.audience_syncs("acme", name, 10).unwrap().unwrap().len();

    // Nothing moved since the segment was last evaluated: the pass leaves the audiences alone.
    let later = chrono::Utc::now() + chrono::Duration::days(1);
    let runs = c.run_due_refreshes(later).unwrap();
    assert!(
        runs.iter()
            .all(|r| r.kind == "segment" && r.error.is_none()),
        "{runs:?}"
    );
    assert_eq!(syncs(&mut c, "follows"), 0);

    // A new member arrives; the next scheduled evaluation moves the segment and starts the sync
    // of the audience that follows it, and of no other.
    put(&mut c, "p3");
    c.set_consent("acme", "p3", "ads", "granted", "ana", None)
        .unwrap();
    let later = chrono::Utc::now() + chrono::Duration::days(2);
    let runs = c.run_due_refreshes(later).unwrap();
    assert!(
        runs.iter()
            .any(|r| r.kind == "audience" && r.name == "follows" && r.error.is_none()),
        "{runs:?}"
    );
    assert!(!runs.iter().any(|r| r.name == "stays"), "{runs:?}");
    assert_eq!(syncs(&mut c, "follows"), 1);
    assert_eq!(syncs(&mut c, "stays"), 0);

    // A segment evaluated by hand starts the same sync, once for the same key (E28-9).
    put(&mut c, "p4");
    c.set_consent("acme", "p4", "ads", "granted", "ana", None)
        .unwrap();
    let evaluated = c.evaluate_segment("acme", "pune").unwrap();
    let ran = c.sync_following("acme", "pune", &evaluated, "ana", "manual-pune-1");
    assert!(
        ran.len() == 1 && ran[0].name == "follows" && ran[0].error.is_none(),
        "{ran:?}"
    );
    assert_eq!(syncs(&mut c, "follows"), 2);
    c.sync_following("acme", "pune", &evaluated, "ana", "manual-pune-1");
    assert_eq!(syncs(&mut c, "follows"), 2, "the same key syncs once");
    let quiet = c.evaluate_segment("acme", "pune").unwrap();
    let none = c.sync_following("acme", "pune", &quiet, "ana", "manual-pune-2");
    assert_eq!(none, vec![], "nothing moved, nothing synced");
    assert_eq!(syncs(&mut c, "stays"), 0);
    drop(c);
    raw(&url)
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
