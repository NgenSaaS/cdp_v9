//! The sync loop into a real pgvector database (E29-7, E29-8): paging, replay, updates,
//! withdrawal, rules that now block, the erasure sweep, dry run, and nearest-neighbour search.
//! The platform and the embedding API are fakes; the vector database is real.
#![cfg(feature = "it")]
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use vector_writer::embed::{EmbedConfig, Embedder};
use vector_writer::guard::{Guard, GuardConfig};
use vector_writer::sync::{Checkpoint, Platform, Stats, SyncConfig, Syncer};
use vector_writer::target::TargetConfig;

fn pg_url() -> String {
    std::env::var("VW_IT_PGVECTOR_URL").expect(
        "VW_IT_PGVECTOR_URL must point at a PostgreSQL with pgvector (see docker-compose.yml)",
    )
}

/// A direct connection for the test's own checks (TLS to a local server, certificate unchecked).
fn raw() -> postgres::Client {
    let tls = native_tls::TlsConnector::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    postgres::Client::connect(&pg_url(), postgres_native_tls::MakeTlsConnector::new(tls)).unwrap()
}

#[derive(Default)]
struct World {
    /// (seq, event)
    events: Vec<(i64, Value)>,
    eligible: Vec<String>,
    embed_calls: u32,
    embedded_texts: Vec<String>,
}

fn read_request(s: &mut std::net::TcpStream) -> Option<(String, Vec<u8>)> {
    let mut data = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = s.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        data.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&data).into_owned();
        if let Some(i) = text.find("\r\n\r\n") {
            let len = text[..i]
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if data.len() >= i + 4 + len {
                let line = text.lines().next()?.to_owned();
                return Some((line, data[i + 4..i + 4 + len].to_vec()));
            }
        }
    }
}

fn query(line: &str, key: &str) -> Option<String> {
    let q = line.split_whitespace().nth(1)?.split_once('?')?.1;
    q.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == key).then(|| v.replace("%2C", ","))
    })
}

/// One server playing both the platform's feed and the embedding API.
fn serve(world: Arc<Mutex<World>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut sock) = stream else { continue };
            let Some((line, body)) = read_request(&mut sock) else {
                continue;
            };
            let mut st = world.lock().unwrap();
            let answer = if line.contains("/v1/feed/profiles") {
                let after: i64 = query(&line, "after")
                    .and_then(|a| a.parse().ok())
                    .unwrap_or(0);
                let limit: usize = query(&line, "limit")
                    .and_then(|a| a.parse().ok())
                    .unwrap_or(100);
                let rest: Vec<_> = st.events.iter().filter(|(q, _)| *q > after).collect();
                let page: Vec<Value> = rest
                    .iter()
                    .take(limit)
                    .map(|(q, e)| {
                        let mut e = e.clone();
                        e["seq"] = json!(q);
                        e
                    })
                    .collect();
                let next = rest
                    .iter()
                    .take(limit)
                    .next_back()
                    .map_or(after, |(q, _)| *q);
                json!({"events": page, "next": next, "more": rest.len() > limit})
            } else if line.contains("/v1/feed/ids") {
                let cursor = query(&line, "after").unwrap_or_default();
                let mut ids: Vec<String> = st
                    .eligible
                    .iter()
                    .filter(|i| **i > cursor)
                    .cloned()
                    .collect();
                ids.sort();
                let more = ids.len() > 2;
                ids.truncate(2); // small pages, so the sweep must follow the cursor
                let next = if more { ids.last().cloned() } else { None };
                json!({"ids": ids, "next": next})
            } else if line.contains("/v1/embeddings") {
                let req: Value = serde_json::from_slice(&body).unwrap();
                st.embed_calls += 1;
                let data: Vec<Value> = req["input"].as_array().unwrap().iter().enumerate().map(|(i, t)| {
                    let t = t.as_str().unwrap().to_owned();
                    st.embedded_texts.push(t.clone());
                    let c = |ch: char| {
                        let n = t.chars().filter(|x| x.eq_ignore_ascii_case(&ch)).count();
                    f32::from(u8::try_from(n).unwrap())
                    };
                    json!({"index": i, "embedding": [c('a') + 0.1, c('e') + 0.1, c('o') + 0.1, c('t') + 0.1]})
                }).collect();
                json!({"data": data})
            } else {
                json!({})
            };
            let text = answer.to_string();
            let _ = write!(
                sock,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
        }
    });
    base
}

fn profile(seq: i64, id: &str, bio: &str, city: &str) -> (i64, Value) {
    (
        seq,
        json!({"type": "upsert", "id": id, "version": 1, "synthetic": false,
               "attributes": {"bio": bio, "city": city, "status": "active"}}),
    )
}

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
