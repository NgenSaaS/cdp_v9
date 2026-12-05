//! Object storage (E5-6): the same pipeline runs on local disk and on an
//! S3-compatible store, with identical output, and archives what it read.
#![cfg(feature = "it")]

use connectors::formats::ParquetReader;
use connectors::object_io;
use serde_json::json;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn endpoint() -> Option<String> {
    let url = std::env::var("CDP_IT_S3_ENDPOINT")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_S3_ENDPOINT is required"
        );
        eprintln!("skipping: CDP_IT_S3_ENDPOINT is not set");
    }
    url
}

/// Creates a bucket; the test stores accept anonymous bucket creation.
fn create_bucket(endpoint: &str, bucket: &str) {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut stream = TcpStream::connect(authority).unwrap();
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

fn storage(endpoint: &str) -> serde_json::Value {
    json!({ "storage": {
        "aws_endpoint": endpoint,
        "aws_region": "us-east-1",
        "aws_access_key_id": "cdp",
        "aws_secret_access_key": "cdp-secret",
    }})
}

fn pipeline(input: &str, output: &str, archive: &str, endpoint: &str) -> String {
    let storage = format!(
        "storage: {{ aws_endpoint: '{endpoint}', aws_region: us-east-1, \
         aws_access_key_id: secret://env/CDP_IT_S3_KEY, \
         aws_secret_access_key: secret://env/CDP_IT_S3_SECRET }}"
    );
    format!(
        "apiVersion: platform/v2
kind: Pipeline
metadata: {{ name: object-orders }}
spec:
  lifecycle: one_time
  source:
    connector: csv
    config: {{ path: '{input}', archive: {{ directory: '{archive}' }}, {storage} }}
  transformations:
    - {{ type: filter, expression: \"status = 'ACTIVE'\" }}
    - {{ type: derive, fields: {{ amount: 'cast(amount as decimal(10,2))' }} }}
  sink:
    connector: parquet
    config: {{ path: '{output}', {storage} }}
"
    )
}

fn run(dir: &Path, yaml: &str) -> Output {
    let file = dir.join(format!("pipeline-{}.yaml", yaml.len()));
    std::fs::write(&file, yaml).unwrap();
    Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .arg("run")
        .arg(&file)
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_OBJECT_STAGING", dir.join("staging"))
        .env("CDP_IT_S3_KEY", "cdp")
        .env("CDP_IT_S3_SECRET", "cdp-secret")
        .output()
        .unwrap()
}

fn rows(path: &Path) -> Vec<data_batch::arrow::array::RecordBatch> {
    ParquetReader::open(path, &serde_json::Value::Null)
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

const FIRST: &str = "id,status,amount\n1,ACTIVE,10.50\n2,CLOSED,3.00\n";
const SECOND: &str = "id,status,amount\n3,ACTIVE,7.25\n";

#[test]
fn the_same_pipeline_runs_on_disk_and_on_object_storage() {
    let Some(endpoint) = endpoint() else {
        return;
    };
    let id = std::process::id();
    let bucket = format!("cdp-it-{id}");
    create_bucket(&endpoint, &bucket);
    let dir: PathBuf = std::env::temp_dir().join(format!("cdp-objects-it-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("in")).unwrap();

    let config = storage(&endpoint);
    let s3 = |key: &str| format!("s3://{bucket}/{key}");
    for (name, body) in [("orders-1.csv", FIRST), ("orders-2.csv", SECOND)] {
        std::fs::write(dir.join("in").join(name), body).unwrap();
        object_io::put(
            &s3(&format!("in/{name}")),
            &config,
            body.as_bytes().to_vec(),
        )
        .unwrap();
    }
    // Neither matches `in/orders-*.csv`: wildcards stay within one level.
    object_io::put(&s3("in/notes.txt"), &config, b"x".to_vec()).unwrap();
    object_io::put(
        &s3("in/old/orders-9.csv"),
        &config,
        FIRST.as_bytes().to_vec(),
    )
    .unwrap();

    let local = run(
        &dir,
        &pipeline(
            &dir.join("in/orders-*.csv").display().to_string(),
            &dir.join("local.parquet").display().to_string(),
            &dir.join("archive").display().to_string(),
            &endpoint,
        ),
    );
    assert!(
        local.status.success(),
        "{}",
        String::from_utf8_lossy(&local.stderr)
    );
    let remote_yaml = pipeline(
        &s3("in/orders-*.csv"),
        &s3("out/orders-{run_id}.parquet"),
        &s3("archive"),
        &endpoint,
    );
    let remote = run(&dir, &remote_yaml);
    let stdout = String::from_utf8_lossy(&remote.stdout);
    assert!(
        remote.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&remote.stderr)
    );
    assert!(
        !stdout.contains("cdp-secret"),
        "credentials never reach the output"
    );

    let written = object_io::fetch(&s3("out/orders-*.parquet"), &config).unwrap();
    assert_eq!(
        written.files.len(),
        1,
        "one object per run, no temporary leftovers"
    );
    assert_eq!(
        rows(&written.files[0]),
        rows(&dir.join("local.parquet")),
        "identical output from disk and from object storage"
    );
    let total: usize = rows(&written.files[0])
        .iter()
        .map(data_batch::arrow::array::RecordBatch::num_rows)
        .sum();
    assert_eq!(total, 2);

    // The inputs moved to the archive only after the commit.
    let archived = object_io::fetch(&s3("archive/orders-*.csv"), &config).unwrap();
    assert_eq!(archived.urls.len(), 2);
    let left = object_io::fetch(&s3("in/orders-*.csv"), &config).unwrap_err();
    assert_eq!(left.code, "PLAT-SRC-005");
    assert!(object_io::fetch(&s3("in/old/orders-9.csv"), &config).is_ok());

    // Nothing left to read: the next run fails cleanly and writes nothing.
    let again = run(&dir, &remote_yaml);
    assert!(!again.status.success());
    let output = format!(
        "{}{}",
        String::from_utf8_lossy(&again.stdout),
        String::from_utf8_lossy(&again.stderr)
    );
    assert!(output.contains("PLAT-SRC-005"), "{output}");
    assert_eq!(
        object_io::fetch(&s3("out/orders-*.parquet"), &config)
            .unwrap()
            .files
            .len(),
        1
    );
    let staged = std::fs::read_dir(dir.join("staging")).map_or(0, |d| {
        d.flat_map(|e| std::fs::read_dir(e.unwrap().path()).unwrap())
            .count()
    });
    assert_eq!(staged, 0, "staged copies are removed");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn partitioned_datasets_commit_to_object_storage() {
    let Some(endpoint) = endpoint() else {
        return;
    };
    let id = std::process::id();
    let bucket = format!("cdp-lake-{id}");
    create_bucket(&endpoint, &bucket);
    let dir: PathBuf = std::env::temp_dir().join(format!("cdp-lake-it-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("orders.csv"), FIRST).unwrap();
    let settings = format!(
        "storage: {{ aws_endpoint: '{endpoint}', aws_region: us-east-1, \
         aws_access_key_id: secret://env/CDP_IT_S3_KEY, \
         aws_secret_access_key: secret://env/CDP_IT_S3_SECRET }}"
    );
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: lake-orders }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {{ connector: parquet, config: {{ path: 's3://{bucket}/lake/orders', partition_by: [status], {settings} }} }}\n",
        dir.join("orders.csv").display()
    );
    let output = run(&dir, &yaml);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let lake = object_io::Bucket::open(&format!("s3://{bucket}/lake/orders"), &storage(&endpoint))
        .unwrap();
    let keys = lake.list("").unwrap();
    assert_eq!(keys.len(), 3, "{keys:?}");
    assert!(keys[0].starts_with("_manifests/"), "{keys:?}");
    assert!(keys[1].starts_with("status=ACTIVE/part-"), "{keys:?}");
    assert!(keys[2].starts_with("status=CLOSED/part-"), "{keys:?}");
    assert!(
        lake.list("_staging").unwrap().is_empty(),
        "staging is emptied at commit"
    );
    let _ = std::fs::remove_dir_all(dir);
}
