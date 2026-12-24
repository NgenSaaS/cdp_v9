//! Connection tests for REST, file, Kafka and NATS sources (E35-3). The broker tests need the
//! docker compose `kafka` and `nats` services (CI starts them) and are skipped without them.
#![cfg(feature = "it")]
use connectors::secrets::PlatformSecrets;
use control::Control;
use control::sources::SourceInput;
use pipeline_cli::sources::test;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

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

fn source(c: &mut Control, name: &str, connector: &str, config: Value) -> control::sources::Source {
    let input = SourceInput {
        connector: connector.to_owned(),
        config,
        description: None,
        owner: None,
    };
    c.put_source("default", name, &input)
        .unwrap_or_else(|e| panic!("{e:?}"));
    c.source("default", name).unwrap().unwrap()
}

/// Answers `/ok` with two records and anything else with 401.
fn serve() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                continue;
            }
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 || header.trim().is_empty() {
                    break;
                }
            }
            let (status, body) = if line.contains("/ok") {
                ("200 OK", r#"{"items":[{"id":1},{"id":2}]}"#)
            } else {
                ("401 Unauthorized", "")
            };
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    port
}

fn failed_code(result: &Value) -> String {
    let check = result["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["ok"] == false)
        .unwrap_or_else(|| panic!("no failed check in {result}"));
    check["code"].as_str().unwrap_or_default().to_owned()
}

#[test]
fn rest_and_file_sources_are_tested() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_conntest_{}", std::process::id());
    let mut c = Control::connect(&url, &schema).unwrap();
    let secrets = PlatformSecrets::from_env();
    let port = serve();

    let good = source(
        &mut c,
        "feed",
        "api",
        json!({"url": format!("http://127.0.0.1:{port}/ok"), "records": "items"}),
    );
    let result = test(&good, &secrets);
    assert_eq!(result["ok"], true, "{result}");
    assert!(
        result["checks"].to_string().contains("2 record"),
        "{result}"
    );
    let denied = source(
        &mut c,
        "denied",
        "api",
        json!({"url": format!("http://127.0.0.1:{port}/no"), "records": "items"}),
    );
    let result = test(&denied, &secrets);
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(failed_code(&result), "PLAT-API-004", "{result}");

    let dir = std::env::temp_dir().join(format!("cdp-conntest-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("a.csv"), "id\n1\n").unwrap();
    let file = source(
        &mut c,
        "file",
        "csv",
        json!({"path": dir.join("a.csv").display().to_string()}),
    );
    assert_eq!(test(&file, &secrets)["ok"], true);
    let missing = source(
        &mut c,
        "gone",
        "csv",
        json!({"path": dir.join("none.csv").display().to_string()}),
    );
    assert_eq!(failed_code(&test(&missing, &secrets)), "PLAT-DSRC-103");
    // An object-store path is not read by the test, and a Delta folder is checked as a path.
    let bucket = source(
        &mut c,
        "bucket",
        "parquet",
        json!({"path": "s3://bucket/customers/"}),
    );
    let result = test(&bucket, &secrets);
    assert_eq!(result["ok"], true, "{result}");
    assert!(
        result["checks"]
            .to_string()
            .contains("not read by this test"),
        "{result}"
    );
    let folder = source(
        &mut c,
        "lake",
        "delta",
        json!({"path": dir.display().to_string()}),
    );
    assert_eq!(test(&folder, &secrets)["ok"], true);
    let _ = std::fs::remove_dir_all(dir);
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}

#[cfg(all(feature = "kafka", feature = "nats"))]
#[test]
fn kafka_and_nats_sources_are_tested() {
    use data_batch::rows::{Row, rows_to_batch};
    let (Some(pg), Some(kafka), Some(nats)) = (
        database(),
        std::env::var("CDP_IT_KAFKA_URL")
            .ok()
            .filter(|u| !u.is_empty()),
        std::env::var("CDP_IT_NATS_URL")
            .ok()
            .filter(|u| !u.is_empty()),
    ) else {
        return;
    };
    let id = std::process::id();
    let rows: Vec<Row> = vec![[("n".to_owned(), json!(1))].into_iter().collect()];
    let topic = format!("cdp-conntest-{id}");
    let mut sink = connectors::kafka_io::KafkaSink::new(
        &json!({"url": kafka, "topic": topic, "create_topic": true}),
    )
    .unwrap();
    sink.write(&rows_to_batch(&rows).unwrap()).unwrap();
    sink.commit().unwrap();
    let stream = format!("CDPCONN{id}");
    let subject = format!("cdpconn{id}.events");
    let mut sink = connectors::nats_io::NatsSink::new(
        &json!({"url": nats, "subject": subject, "stream": stream, "create_stream": true}),
        "conn-test",
    )
    .unwrap();
    sink.write(&rows_to_batch(&rows).unwrap()).unwrap();
    sink.commit().unwrap();

    let schema = format!("cdp_it_connbrk_{id}");
    let mut c = Control::connect(&pg, &schema).unwrap();
    let secrets = PlatformSecrets::from_env();
    let k = source(
        &mut c,
        "bus",
        "kafka",
        json!({"url": "secret://env/CDP_IT_KAFKA_URL", "topic": topic}),
    );
    let result = test(&k, &secrets);
    assert_eq!(result["ok"], true, "{result}");
    let k_missing = source(
        &mut c,
        "bus2",
        "kafka",
        json!({"url": "secret://env/CDP_IT_KAFKA_URL", "topic": "no-such-topic-here"}),
    );
    assert_eq!(test(&k_missing, &secrets)["ok"], false);
    let n = source(
        &mut c,
        "jet",
        "nats",
        json!({"url": "secret://env/CDP_IT_NATS_URL", "stream": stream, "subject": subject}),
    );
    let result = test(&n, &secrets);
    assert_eq!(result["ok"], true, "{result}");
    let n_missing = source(
        &mut c,
        "jet2",
        "nats",
        json!({"url": "secret://env/CDP_IT_NATS_URL", "stream": "NOSUCHSTREAMHERE"}),
    );
    assert_eq!(test(&n_missing, &secrets)["ok"], false);
    let (mut raw, _) = connectors::pg::connect(&pg, &Value::Null).unwrap();
    raw.batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .unwrap();
}
