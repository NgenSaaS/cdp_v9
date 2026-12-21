//! The sync loop into a real pgvector database (E29-7, E29-8): paging, replay, updates,
//! withdrawal, rules that now block, the erasure sweep, dry run, and nearest-neighbour search.
//! The platform and the embedding API are fakes; the vector database is real.
#![cfg(feature = "it")]
mod common;
use common::{World, pg_url, profile, raw, serve};
use serde_json::json;
use std::sync::{Arc, Mutex};
use vector_writer::embed::{EmbedConfig, Embedder};
use vector_writer::guard::{Guard, GuardConfig};
use vector_writer::sync::{Checkpoint, Platform, Stats, SyncConfig, Syncer};
use vector_writer::target::TargetConfig;

struct Rig {
    syncer: Syncer,
    dir: std::path::PathBuf,
}

fn rig(base: &str, table: &str, dir: &std::path::Path, guard_extra: &str) -> Rig {
    std::fs::write(dir.join("PG_URL"), pg_url()).unwrap();
    let dir_s = dir.to_str().unwrap();
    let target: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: pgvector\nurl: secret://file/PG_URL\ntable: {table}\n"
    ))
    .unwrap();
    let target = target.open(Some(dir_s)).unwrap();
    let embedder = Embedder::new(
        serde_yaml_ng::from_str::<EmbedConfig>(&format!(
            "provider: openai_compatible\nurl: {base}/v1/embeddings\nmodel: m\nmax_retries: 0\nbatch_size: 50\ndimensions: 4\n"
        ))
        .unwrap(),
    )
    .unwrap();
    let guard = Guard::new(
        serde_yaml_ng::from_str::<GuardConfig>(&format!(
            "text_fields: [bio]\nmetadata_fields: [city]\ndeny_terms: [forbidden]\n{guard_extra}"
        ))
        .unwrap(),
    )
    .unwrap();
    let sync: SyncConfig = serde_yaml_ng::from_str(&format!(
        "purpose: personalisation\npage_size: 2\ncheckpoint: {}/cp.json\n",
        dir.display()
    ))
    .unwrap();
    let syncer = Syncer::new(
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
        vec!["bio".into(), "city".into(), "status".into()],
        4,
    )
    .unwrap();
    Rig {
        syncer,
        dir: dir.to_owned(),
    }
}

fn ids(r: &mut Rig) -> Vec<String> {
    r.syncer
        .target()
        .entries(None, 1000)
        .unwrap()
        .into_iter()
        .map(|e| e.0)
        .collect()
}

#[test]
#[allow(clippy::too_many_lines)] // one story: the life of a copy, from first sync to erasure
fn a_copy_is_built_kept_current_and_cleaned_in_a_real_pgvector() {
    let world = Arc::new(Mutex::new(World::default()));
    let base = serve(world.clone());
    let dir = std::env::temp_dir().join(format!("vw-pg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let table = format!("vw_it_{}", std::process::id());
    {
        // Start clean in case an earlier run left the table.
        let mut c = raw();
        c.batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
            .unwrap();
    }
    {
        let mut w = world.lock().unwrap();
        w.events = vec![
            profile(1, "p1", "tea tea tea", "Oslo"),
            profile(2, "p2", "banana", "Rome"),
            profile(3, "p3", "oats and eggs", "Paris"),
            profile(
                4,
                "p4",
                "mail ana@example.com about forbidden things",
                "Bonn",
            ),
            profile(5, "p5", "ate a tomato", "Lyon"),
        ];
        w.eligible = ["p1", "p2", "p3", "p4", "p5"].map(String::from).to_vec();
    }

    // First run: five profiles in pages of two. p4 breaks a rule and is not written.
    let mut r = rig(&base, &table, &dir, "");
    let s = r.syncer.run_once().unwrap();
    assert_eq!(
        s,
        Stats {
            pages: 3,
            upserted: 4,
            blocked: 1,
            removed: 1,
            ..Stats::default()
        },
        "{s:?}"
    );
    assert_eq!(ids(&mut r), vec!["p1", "p2", "p3", "p5"]);
    assert_eq!(r.syncer.after(), 5);
    let saved = Checkpoint::load(&r.dir.join("cp.json")).unwrap();
    assert_eq!(saved.after, 5, "the place is saved after each page");
    assert_eq!(
        world.lock().unwrap().embed_calls,
        3,
        "one call per page that had something to embed"
    );

    // Nearest neighbour, for real: a query heavy in 't' and 'e' is nearest the tea profile.
    let hits = r.syncer.target().nearest(&[0.1, 3.1, 0.1, 3.1], 2).unwrap();
    assert_eq!(hits[0].id, "p1", "{hits:?}");
    assert!(hits[0].distance <= hits[1].distance);

    // A restart with the checkpoint has nothing to do; with the checkpoint lost it re-reads the
    // feed but embeds nothing, because the database remembers what it holds.
    let calls = world.lock().unwrap().embed_calls;
    let mut again = rig(&base, &table, &dir, "");
    assert_eq!(again.syncer.after(), 5);
    assert_eq!(again.syncer.run_once().unwrap().upserted, 0);
    std::fs::remove_file(dir.join("cp.json")).unwrap();
    let mut lost = rig(&base, &table, &dir, "");
    let s = lost.syncer.run_once().unwrap();
    assert_eq!((s.upserted, s.unchanged), (0, 4), "{s:?}");
    assert_eq!(
        world.lock().unwrap().embed_calls,
        calls,
        "replay embeds nothing"
    );

    // A changed profile is written again; the stored fields follow.
    world
        .lock()
        .unwrap()
        .events
        .push(profile(6, "p2", "banana and tea", "Milan"));
    let s = lost.syncer.run_once().unwrap();
    assert_eq!((s.upserted, s.unchanged), (1, 0), "{s:?}");
    let city: String = {
        let mut c = raw();
        c.query_one(
            &format!("SELECT metadata->>'city' FROM {table} WHERE id = 'p2'"),
            &[],
        )
        .unwrap()
        .get(0)
    };
    assert_eq!(city, "Milan");

    // Consent withdrawn: a remove event takes the vector away.
    world.lock().unwrap().events.push((
        7,
        json!({"type": "remove", "id": "p3", "reason": "no_consent"}),
    ));
    let s = lost.syncer.run_once().unwrap();
    assert_eq!(s.removed, 1);
    assert_eq!(ids(&mut lost), vec!["p1", "p2", "p5"]);

    // A rule that now blocks a customer who was written removes the old vector too.
    world
        .lock()
        .unwrap()
        .events
        .push(profile(8, "p5", "this is forbidden now", "Lyon"));
    let s = lost.syncer.run_once().unwrap();
    assert_eq!((s.blocked, s.removed), (1, 1), "{s:?}");
    assert_eq!(ids(&mut lost), vec!["p1", "p2"]);

    // Erasure leaves no event. The sweep finds the stranger and removes it; the others stay.
    world.lock().unwrap().eligible = vec!["p1".into()];
    assert_eq!(lost.syncer.sweep().unwrap(), 1);
    assert_eq!(ids(&mut lost), vec!["p1"]);
    assert_eq!(
        lost.syncer.sweep().unwrap(),
        0,
        "a second sweep finds nothing: repeating is safe"
    );

    // The personal data that was in a written text never reached the model or the table.
    world
        .lock()
        .unwrap()
        .events
        .push(profile(9, "p6", "write to bo@corp.io please", "Kiel"));
    world.lock().unwrap().eligible.push("p6".into());
    lost.syncer.run_once().unwrap();
    let texts = world.lock().unwrap().embedded_texts.clone();
    assert!(texts.iter().any(|t| t.contains("[EMAIL]")), "{texts:?}");
    assert!(
        texts
            .iter()
            .all(|t| !t.contains("corp.io") && !t.contains("ana@example")),
        "{texts:?}"
    );

    // Dry run: counted, nothing written, no place saved.
    world
        .lock()
        .unwrap()
        .events
        .push(profile(10, "p7", "dry dry", "Ulm"));
    let dry_dir = dir.join("dry");
    std::fs::create_dir_all(&dry_dir).unwrap();
    let mut dry = rig(&base, &table, &dry_dir, "dry_run: true");
    let before = ids(&mut dry);
    let s = dry.syncer.run_once().unwrap();
    assert!(s.upserted >= 1);
    assert_eq!(ids(&mut dry), before, "a dry run writes nothing");
    assert!(!dry_dir.join("cp.json").exists());

    let mut c = raw();
    c.batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_collection_for_other_vector_sizes_is_refused() {
    let dir = std::env::temp_dir().join(format!("vw-pg-dims-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("PG_URL"), pg_url()).unwrap();
    let table = format!("vw_dims_{}", std::process::id());
    let cfg: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: pgvector\nurl: secret://file/PG_URL\ntable: {table}\n"
    ))
    .unwrap();
    let mut t = cfg.open(dir.to_str()).unwrap();
    t.ensure(4).unwrap();
    t.ensure(4).unwrap();
    let err = t.ensure(8).unwrap_err().to_string();
    assert!(err.contains("holds vectors of 4"), "{err}");
    let mut c = raw();
    c.batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
