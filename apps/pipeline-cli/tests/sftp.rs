//! SFTP suite (E5-7) against `docker compose --profile it` (`atmoz/sftp`).
//! Pipelines run as separate CLI processes, so key material can come from
//! the environment as it would in production.
#![cfg(feature = "it")]

use connectors::formats::ParquetReader;
use connectors::sftp_io::{Connection, connect, fingerprint_of_line};
use data_batch::arrow::array::Array;
use std::path::{Path, PathBuf};
use std::process::Command;

struct Service {
    url: String,
    host_key: String,
    client_key: String,
    root: String,
}

fn service() -> Option<Service> {
    let url = std::env::var("CDP_IT_SFTP_URL")
        .ok()
        .filter(|u| !u.is_empty());
    let Some(url) = url else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_SFTP_URL is required"
        );
        eprintln!("skipping: CDP_IT_SFTP_URL is not set");
        return None;
    };
    let read = |var: &str| {
        let path = std::env::var(var).unwrap_or_else(|_| panic!("{var} is required"));
        // Relative paths in infra/it.env are relative to the repository.
        let path = if Path::new(&path).is_absolute() {
            PathBuf::from(path)
        } else {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(path)
        };
        std::fs::read_to_string(path).unwrap().trim().to_owned()
    };
    Some(Service {
        url,
        host_key: read("CDP_IT_SFTP_HOST_KEY_FILE"),
        client_key: read("CDP_IT_SFTP_CLIENT_KEY_FILE"),
        root: std::env::var("CDP_IT_SFTP_ROOT").unwrap_or_else(|_| "/upload".into()),
    })
}

fn session(service: &Service) -> Connection {
    connect(
        &service.url,
        &serde_json::json!({ "host_key": service.host_key }),
    )
    .expect("connect")
}

/// Runs one pipeline in its own process; returns (success, stdout + stderr).
fn run(service: &Service, dir: &Path, name: &str, yaml: &str) -> (bool, String) {
    let file = dir.join(format!("{name}.yaml"));
    std::fs::write(&file, yaml).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_pipeline-cli"))
        .arg("run")
        .arg(&file)
        .env("CDP_EVIDENCE_DIR", dir.join("evidence"))
        .env("CDP_STATE_DIR", dir.join("state"))
        .env("CDP_SFTP_STAGING", dir.join("staging"))
        .env("CDP_IT_SFTP_KEY", &service.client_key)
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status.success(), text)
}

#[test]
#[allow(clippy::too_many_lines)] // one end-to-end scenario
fn sftp_feed_resumes_archives_and_uploads() {
    let Some(service) = service() else {
        return;
    };
    let tag = format!("cdp-{}", std::process::id());
    let remote = format!("{}/{tag}", service.root);
    let local = std::env::temp_dir().join(format!("sftp-it-{tag}"));
    let _ = std::fs::remove_dir_all(&local);
    std::fs::create_dir_all(&local).unwrap();
    let conn = session(&service);
    conn.mkdir_all(&format!("{remote}/in"));
    let first = "id,name\n1,ada\n2,bob\n";
    conn.put(&format!("{remote}/in/sales_1.csv"), first.as_bytes())
        .unwrap();
    conn.put(&format!("{remote}/in/sales_2.csv"), b"id,name\n3,cy\n")
        .unwrap();
    conn.put(&format!("{remote}/in/notes.txt"), b"not a feed file")
        .unwrap();

    // A transfer that broke after 13 bytes in an earlier run: the staged
    // part holds "id,name\n1,ADA" (changed on purpose), so a resumed
    // download keeps it and a restarted one would not.
    let listed = conn.list(&format!("{remote}/in/sales_1.csv")).unwrap();
    let staging = local.join("staging");
    let pattern = format!("{remote}/in/sales_*.csv");
    let feed_dir = connectors::sftp_io::staging(
        &service.url,
        &pattern,
        &serde_json::json!({ "staging": staging }),
    );
    std::fs::create_dir_all(&feed_dir).unwrap();
    std::fs::write(feed_dir.join("sales_1.csv.part"), "id,name\n1,ADA").unwrap();
    std::fs::write(
        feed_dir.join("sales_1.csv.meta"),
        format!("{} {}", listed[0].size, listed[0].mtime),
    )
    .unwrap();

    let endpoint = |extra: &str| {
        format!(
            "url: 'secret://env/CDP_IT_SFTP_URL', host_key: '{}'{extra}",
            service.host_key
        )
    };
    let pipeline = |name: &str, source: &str, sink: &str| {
        format!(
            "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: sftp, config: {{ {source} }} }}\n  sink: {{ connector: sftp, config: {{ {sink} }} }}\n"
        )
    };
    let yaml = pipeline(
        "sftp-feed",
        &endpoint(&format!(
            ", path: '{pattern}', format: csv, archive: {{ directory: '{remote}/done' }}"
        )),
        // The sink signs in with a key instead of the password.
        &format!(
            "url: 'sftp://platform@{}', host_key: '{}', private_key: 'secret://env/CDP_IT_SFTP_KEY', path: '{remote}/out/sales.parquet'",
            service.url.rsplit_once('@').unwrap().1,
            service.host_key
        ),
    );
    let (ok, output) = run(&service, &local, "feed", &yaml);
    assert!(ok, "{output}");

    let parquet = local.join("sales.parquet");
    std::fs::write(
        &parquet,
        conn.get(&format!("{remote}/out/sales.parquet")).unwrap(),
    )
    .unwrap();
    let batches: Vec<_> = ParquetReader::open(&parquet, &serde_json::Value::Null)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let names: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let names = b
                .column_by_name("name")
                .unwrap()
                .as_any()
                .downcast_ref::<data_batch::arrow::array::StringArray>()
                .unwrap()
                .clone();
            (0..names.len()).map(move |i| names.value(i).to_owned())
        })
        .collect();
    assert_eq!(
        names,
        ["ADA", "bob", "cy"],
        "the download resumed from the staged part"
    );
    assert!(!conn.exists(&format!("{remote}/out/sales.parquet.part")));
    assert!(
        conn.exists(&format!("{remote}/done/sales_1.csv")),
        "archived after commit"
    );
    assert!(conn.exists(&format!("{remote}/done/sales_2.csv")));
    assert!(!conn.exists(&format!("{remote}/in/sales_1.csv")));
    assert!(
        conn.exists(&format!("{remote}/in/notes.txt")),
        "unmatched files stay"
    );

    // A second run finds nothing new.
    let (ok, output) = run(&service, &local, "again", &yaml);
    assert!(!ok);
    assert!(output.contains("no files match"), "{output}");

    // A wrong pin is refused, and the message names the presented key.
    let wrong =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIHldI51d1n9sR8PhsmNnR7wA8jIs43a6eRC0v+VjX+Kg other";
    let mismatched = pipeline(
        "sftp-mitm",
        &format!(
            "url: 'secret://env/CDP_IT_SFTP_URL', host_key: '{wrong}', path: '{pattern}', format: csv"
        ),
        &endpoint(&format!(", path: '{remote}/never.parquet'")),
    );
    let (ok, output) = run(&service, &local, "mitm", &mismatched);
    assert!(!ok);
    assert!(output.contains("PLAT-TLS-002"), "{output}");
    let presented = fingerprint_of_line(&service.host_key).unwrap();
    assert!(output.contains(&presented), "{output}");
    let _ = std::fs::remove_dir_all(&local);
}
