//! Evidence and dead letters (E29-16): every run leaves a record with counts and a checksum, a
//! record that was not copied is listed by id and reason, and none of it holds customer values.
#![cfg(feature = "it")]
#![allow(clippy::many_single_char_names)]
mod common;
use common::{World, pg_url, profile, raw, serve};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use vector_writer::embed::{EmbedConfig, Embedder};
use vector_writer::guard::{Guard, GuardConfig};
use vector_writer::sync::{Platform, SyncConfig, Syncer};
use vector_writer::target::TargetConfig;

fn syncer(base: &str, table: &str, dir: &std::path::Path) -> Syncer {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("PG_URL"), pg_url()).unwrap();
    let target: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: pgvector\nurl: secret://file/PG_URL\ntable: {table}\n"
    ))
    .unwrap();
    let target = target.open(dir.to_str()).unwrap();
    let embedder = Embedder::new(
        serde_yaml_ng::from_str::<EmbedConfig>(&format!(
            "provider: openai_compatible\nurl: {base}/v1/embeddings\nmodel: m\nmax_retries: 0\nbatch_size: 50\ndimensions: 4\n"
        ))
        .unwrap(),
    )
    .unwrap();
    let guard = Guard::new(
        serde_yaml_ng::from_str::<GuardConfig>(
            "text_fields: [bio]\nmetadata_fields: [city]\ndeny_terms: [forbidden]\n",
        )
        .unwrap(),
    )
    .unwrap();
    let sync: SyncConfig = serde_yaml_ng::from_str(&format!(
        "purpose: personalisation\npage_size: 2\ncheckpoint: {d}/cp.json\nevidence_dir: {d}/evidence\n",
        d = dir.display()
    ))
    .unwrap();
    Syncer::new(
        Platform {
            url: base.to_owned(),
            token: "t".into(),
            workspace: "acme".into(),
        },
        sync,
        guard,
        embedder,
        None,
        target,
        vec!["bio".into(), "city".into()],
        4,
    )
    .unwrap()
}

fn lines(path: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[test]
fn every_run_has_counts_and_a_checksum_and_no_customer_values() {
    let world = Arc::new(Mutex::new(World::default()));
    let base = serve(world.clone());
    let root = std::env::temp_dir().join(format!("vw-ev-it-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (ta, tb) = (
        format!("vw_ev_a_{}", std::process::id()),
        format!("vw_ev_b_{}", std::process::id()),
    );
    {
        let mut c = raw();
        for t in [&ta, &tb] {
            c.batch_execute(&format!("DROP TABLE IF EXISTS {t}"))
                .unwrap();
        }
    }
    {
        let mut w = world.lock().unwrap();
        w.events = vec![
            profile(1, "p1", "secretbio tea", "Oslo"),
            profile(2, "p2", "secretbio banana", "Rome"),
            profile(
                3,
                "p3",
                "mail ana@example.com about forbidden things",
                "Bonn",
            ),
        ];
        w.eligible = ["p1", "p2", "p3"].map(String::from).to_vec();
    }

    let dir_a = root.join("a");
    let mut a = syncer(&base, &ta, &dir_a);
    a.run_once().unwrap();
    let runs = lines(&dir_a.join("evidence/runs.jsonl"));
    assert_eq!(runs.len(), 1);
    let r = &runs[0];
    assert_eq!(r["kind"], "sync");
    assert_eq!(r["source"], "platform_feed");
    assert_eq!(r["outcome"], "ok");
    assert_eq!(r["counts"]["written"], 2);
    assert_eq!(r["counts"]["blocked"], 1);
    assert_eq!(r["from"]["after"], 0);
    assert_eq!(r["to"]["after"], 3);
    let sum_a = r["checksum"].as_str().unwrap().to_owned();
    assert_eq!(sum_a.len(), 64);

    // The record that was not copied is listed by id and reason.
    let dead = lines(&dir_a.join("evidence/dead_letters.jsonl"));
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0]["id"], "p3");
    assert_eq!(dead[0]["run_id"], r["run_id"]);
    assert_ne!(dead[0]["reason"], "");

    // Nothing a customer wrote is in either file.
    for f in ["runs.jsonl", "dead_letters.jsonl"] {
        let text = std::fs::read_to_string(dir_a.join("evidence").join(f)).unwrap();
        for secret in ["secretbio", "ana@example.com", "Oslo", "Bonn", "tea"] {
            assert!(!text.contains(secret), "{f} holds {secret}");
        }
    }

    // A second copy of the same data has the same checksum; a changed profile changes it.
    let mut b = syncer(&base, &tb, &root.join("b"));
    b.run_once().unwrap();
    let sum_b = lines(&root.join("b/evidence/runs.jsonl"))[0]["checksum"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(sum_a, sum_b);

    // A backfill rereads from the start, finds nothing to change, and is recorded as one.
    let s = a.backfill().unwrap();
    assert_eq!((s.upserted, s.unchanged), (0, 2));
    let runs = lines(&dir_a.join("evidence/runs.jsonl"));
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[1]["kind"], "backfill");
    assert_eq!(runs[1]["counts"]["written"], 0);
    assert_eq!(runs[1]["from"]["after"], 0);

    world.lock().unwrap().events[0] = profile(4, "p1", "different bio", "Oslo");
    let mut c = syncer(
        &base,
        &format!("vw_ev_c_{}", std::process::id()),
        &root.join("c"),
    );
    c.run_once().unwrap();
    let sum_c = lines(&root.join("c/evidence/runs.jsonl"))[0]["checksum"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(sum_a, sum_c);
    let _ = std::fs::remove_dir_all(&root);
}
