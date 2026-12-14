//! Pushing audiences to Kafka and an SFTP server (E26-3), against the docker compose services
//! (CI starts them). The folder, `PostgreSQL` and REST destinations are in `audience_push.rs`.
#![cfg(all(feature = "it", feature = "kafka"))]
use connectors::secrets::PlatformSecrets;
use control::Control;
use pipeline_cli::audience_delivery::deliver_now;
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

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

fn audience(c: &mut Control, name: &str, destination: &Value) -> i64 {
    c.put_audience("acme", name, "ana", None, "pune", "ads", destination)
        .unwrap_or_else(|e| panic!("{e:?}"));
    c.sync_audience("acme", name, "eve", None).unwrap()["id"]
        .as_i64()
        .unwrap()
}

fn story(url: &str, tag: &str) -> Control {
    let mut c =
        Control::connect(url, &format!("cdp_it_pushb_{tag}_{}", std::process::id())).unwrap();
    for id in ["m1", "m2", "m3"] {
        let map: Map<String, Value> = json!({"city": "Pune"}).as_object().unwrap().clone();
        c.put_profile("acme", id, &map).unwrap();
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
    c
}

fn drop_schema(url: &str, tag: &str) {
    let (mut raw, _) = connectors::pg::connect(url, &Value::Null).unwrap();
    raw.batch_execute(&format!(
        "DROP SCHEMA IF EXISTS cdp_it_pushb_{tag}_{} CASCADE",
        std::process::id()
    ))
    .unwrap();
}

#[test]
fn a_kafka_destination_gets_one_message_per_change_keyed_by_member() {
    let (Some(pg), Some(kafka)) = (env("CDP_IT_PG_URL"), env("CDP_IT_KAFKA_URL")) else {
        return;
    };
    let topic = format!("cdp-audience-{}", std::process::id());
    let mut c = story(&pg, "kafka");
    let sync = audience(
        &mut c,
        "bus",
        &json!({"kind": "kafka", "url": "secret://env/CDP_IT_KAFKA_URL", "topic": topic, "create_topic": true}),
    );
    let done = deliver_now(&mut c, "acme", "bus", sync, &PlatformSecrets::from_env()).unwrap();
    assert_eq!(done["status"], "delivered", "{done}");
    assert_eq!(done["adds_sent"], 3);
    let read = connectors::kafka_io::fetch_rows(
        &json!({"url": kafka, "topic": topic, "start": "first", "wait_ms": 500}),
    )
    .unwrap();
    assert_eq!(read.rows.len(), 3);
    let mut ids: Vec<String> = read
        .rows
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    assert_eq!(ids, ["m1", "m2", "m3"]);
    assert!(
        read.rows
            .iter()
            .all(|r| r["change"] == "add" && r["audience"] == "bus" && r["sync_id"] == sync)
    );
    drop(c);
    drop_schema(&pg, "kafka");
}

#[test]
fn an_sftp_destination_gets_the_file_under_its_final_name_only() {
    let (Some(pg), Some(sftp)) = (env("CDP_IT_PG_URL"), env("CDP_IT_SFTP_URL")) else {
        return;
    };
    let key_file = env("CDP_IT_SFTP_HOST_KEY_FILE").unwrap();
    let key_path = if Path::new(&key_file).is_absolute() {
        PathBuf::from(&key_file)
    } else {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(&key_file)
    };
    let host_key = std::fs::read_to_string(key_path).unwrap().trim().to_owned();
    let root = std::env::var("CDP_IT_SFTP_ROOT").unwrap_or_else(|_| "/upload".into());
    let directory = format!("{root}/aud-{}", std::process::id());
    let mut c = story(&pg, "sftp");
    let sync = audience(
        &mut c,
        "drop",
        &json!({"kind": "sftp", "url": "secret://env/CDP_IT_SFTP_URL", "directory": directory,
                "host_key": host_key, "format": "csv"}),
    );
    let done = deliver_now(&mut c, "acme", "drop", sync, &PlatformSecrets::from_env()).unwrap();
    assert_eq!(done["status"], "delivered", "{done}");
    let session = connectors::sftp_io::connect(&sftp, &json!({"host_key": host_key})).unwrap();
    let remote = format!("{directory}/drop-{sync}.csv");
    let text = String::from_utf8(session.get(&remote).unwrap()).unwrap();
    let mut rows: Vec<&str> = text.lines().collect();
    assert_eq!(rows.remove(0), "audience,change,id,sync_id");
    rows.sort_unstable();
    assert_eq!(
        rows,
        [
            format!("drop,add,m1,{sync}"),
            format!("drop,add,m2,{sync}"),
            format!("drop,add,m3,{sync}")
        ]
    );
    assert!(
        !session.exists(&format!("{remote}.part")),
        "no temporary file is left"
    );
    drop(c);
    drop_schema(&pg, "sftp");
}
