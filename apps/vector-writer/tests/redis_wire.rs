//! The Redis writer (E29-13). Against a fake that speaks the Redis protocol and the `FT.*`
//! commands as their documentation describes them (always run), and against a real Redis Stack
//! when `VW_IT_REDIS_ADDR` (`host:port`) is set (CI starts one; feature `it`).
// A test fake: sizes and limits here are small.
#![allow(clippy::cast_possible_truncation, clippy::too_many_lines)]
mod common;
use common::conformance;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use vector_writer::target::TargetConfig;

#[derive(Default)]
struct Fake {
    dim: Option<usize>,
    /// Key to (vector, id, text hash).
    rows: BTreeMap<Vec<u8>, (Vec<f32>, String, String)>,
    cursors: BTreeMap<u64, Vec<(String, String)>>,
    next_cursor: u64,
    commands: Vec<String>,
}

fn read_command(r: &mut BufReader<TcpStream>) -> Option<Vec<Vec<u8>>> {
    let mut line = String::new();
    if r.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let n: usize = line.trim().strip_prefix('*')?.parse().ok()?;
    let mut out = Vec::new();
    for _ in 0..n {
        let mut l = String::new();
        r.read_line(&mut l).ok()?;
        let len: usize = l.trim().strip_prefix('$')?.parse().ok()?;
        let mut b = vec![0u8; len + 2];
        r.read_exact(&mut b).ok()?;
        b.truncate(len);
        out.push(b);
    }
    Some(out)
}

fn bulk(b: &[u8]) -> Vec<u8> {
    let mut o = format!("${}\r\n", b.len()).into_bytes();
    o.extend_from_slice(b);
    o.extend_from_slice(b"\r\n");
    o
}

fn array(items: Vec<Vec<u8>>) -> Vec<u8> {
    let mut o = format!("*{}\r\n", items.len()).into_bytes();
    for i in items {
        o.extend(i);
    }
    o
}

fn s(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn le_floats(b: &[u8]) -> Vec<f32> {
    b.chunks(4)
        .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
        .collect()
}

fn serve(state: Arc<Mutex<Fake>>, password: &'static str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(sock) = stream else { continue };
            let state = state.clone();
            std::thread::spawn(move || {
                let mut out = sock.try_clone().unwrap();
                let mut r = BufReader::new(sock);
                let mut authed = false;
                while let Some(cmd) = read_command(&mut r) {
                    let name = s(&cmd[0]).to_ascii_uppercase();
                    let mut st = state.lock().unwrap();
                    st.commands.push(name.clone());
                    let reply: Vec<u8> = if name == "AUTH" {
                        let given = s(cmd.last().unwrap());
                        if given == password {
                            authed = true;
                            b"+OK\r\n".to_vec()
                        } else {
                            b"-WRONGPASS invalid username-password pair\r\n".to_vec()
                        }
                    } else if !authed {
                        b"-NOAUTH Authentication required.\r\n".to_vec()
                    } else {
                        run(&mut st, &name, &cmd)
                    };
                    drop(st);
                    let _ = out.write_all(&reply);
                }
            });
        }
    });
    port
}

fn rows_reply(rows: &[(String, String)], cursor: u64) -> Vec<u8> {
    let mut items = vec![b":1\r\n".to_vec()];
    for (id, h) in rows {
        items.push(array(vec![
            bulk(b"cdp_id"),
            bulk(id.as_bytes()),
            bulk(b"cdp_hash"),
            bulk(h.as_bytes()),
        ]));
    }
    array(vec![array(items), format!(":{cursor}\r\n").into_bytes()])
}

fn run(st: &mut Fake, name: &str, cmd: &[Vec<u8>]) -> Vec<u8> {
    match name {
        "CLIENT" | "SELECT" => b"+OK\r\n".to_vec(),
        "PING" => b"+PONG\r\n".to_vec(),
        "FT.INFO" => match st.dim {
            None => b"-Unknown index name\r\n".to_vec(),
            Some(n) => array(vec![
                bulk(b"index_name"),
                bulk(&cmd[1]),
                bulk(b"attributes"),
                array(vec![array(vec![
                    bulk(b"identifier"),
                    bulk(b"embedding"),
                    bulk(b"type"),
                    bulk(b"VECTOR"),
                    bulk(b"algorithm"),
                    bulk(b"HNSW"),
                    bulk(b"dim"),
                    format!(":{n}\r\n").into_bytes(),
                    bulk(b"distance_metric"),
                    bulk(b"COSINE"),
                ])]),
            ]),
        },
        "FT.CREATE" => {
            let args: Vec<String> = cmd.iter().map(|a| s(a)).collect();
            assert_eq!(&args[2..4], ["ON", "HASH"]);
            assert_eq!(args[4], "PREFIX");
            assert!(args[6].starts_with("cdp:"), "{args:?}");
            let at = args.iter().position(|a| a == "DIM").unwrap();
            assert!(args.contains(&"HNSW".to_owned()) && args.contains(&"FLOAT32".to_owned()));
            assert_eq!(args[at + 2], "DISTANCE_METRIC");
            assert_eq!(args[at + 3], "COSINE");
            st.dim = args[at + 1].parse().ok();
            b"+OK\r\n".to_vec()
        }
        "HSET" => {
            let f: BTreeMap<String, &Vec<u8>> =
                cmd[2..].chunks(2).map(|c| (s(&c[0]), &c[1])).collect();
            let v = le_floats(f["embedding"]);
            assert_eq!(Some(v.len()), st.dim, "vector size");
            serde_json::from_str::<serde_json::Value>(&s(f["metadata"])).unwrap();
            st.rows
                .insert(cmd[1].clone(), (v, s(f["cdp_id"]), s(f["cdp_hash"])));
            b":4\r\n".to_vec()
        }
        "DEL" => {
            let n = cmd[1..]
                .iter()
                .filter(|k| st.rows.remove(*k).is_some())
                .count();
            format!(":{n}\r\n").into_bytes()
        }
        "FT.AGGREGATE" => {
            let count: usize = s(cmd.last().unwrap()).parse().unwrap();
            assert_eq!(s(&cmd[cmd.len() - 2]), "COUNT");
            let all: Vec<(String, String)> = st
                .rows
                .values()
                .map(|(_, i, h)| (i.clone(), h.clone()))
                .collect();
            page(st, all, count)
        }
        "FT.CURSOR" => {
            assert_eq!(s(&cmd[1]), "READ");
            let id: u64 = s(&cmd[3]).parse().unwrap();
            let count: usize = s(cmd.last().unwrap()).parse().unwrap();
            let Some(rest) = st.cursors.remove(&id) else {
                return b"-Cursor not found\r\n".to_vec();
            };
            page(st, rest, count)
        }
        "FT.SEARCH" => {
            let q = le_floats(&cmd[6]);
            let k: usize = s(&cmd[2])
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse()
                .unwrap();
            let norm = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>().sqrt();
            let mut hits: Vec<(f32, String)> = st
                .rows
                .values()
                .map(|(v, id, _)| {
                    let cos =
                        v.iter().zip(&q).map(|(a, b)| a * b).sum::<f32>() / (norm(v) * norm(&q));
                    (1.0 - cos, id.clone())
                })
                .collect();
            hits.sort_by(|a, b| a.0.total_cmp(&b.0));
            let mut items = vec![format!(":{}\r\n", hits.len().min(k)).into_bytes()];
            for (d, id) in hits.into_iter().take(k) {
                items.push(bulk(format!("cdp:x:{id}").as_bytes()));
                items.push(array(vec![
                    bulk(b"cdp_id"),
                    bulk(id.as_bytes()),
                    bulk(b"dist"),
                    bulk(d.to_string().as_bytes()),
                ]));
            }
            array(items)
        }
        other => format!("-ERR unknown command {other}\r\n").into_bytes(),
    }
}

fn page(st: &mut Fake, mut all: Vec<(String, String)>, count: usize) -> Vec<u8> {
    let rest = all.split_off(count.min(all.len()));
    let cursor = if rest.is_empty() {
        0
    } else {
        st.next_cursor += 1;
        let id = st.next_cursor;
        st.cursors.insert(id, rest);
        id
    };
    rows_reply(&all, cursor)
}

fn open(
    host: &str,
    port: u16,
    tls: bool,
    index: &str,
    password: Option<&str>,
    dir: &std::path::Path,
) -> Box<dyn vector_writer::target::Target> {
    let pw = password.map_or(String::new(), |p| {
        std::fs::write(dir.join("REDIS_PASSWORD"), p).unwrap();
        "password: secret://file/REDIS_PASSWORD\n".to_owned()
    });
    let cfg: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: redis\nhost: {host}\nport: {port}\ntls: {tls}\nindex: {index}\n{pw}"
    ))
    .unwrap();
    cfg.open(dir.to_str()).unwrap()
}

#[test]
fn redis_passes_the_writer_checks_on_the_protocol_it_documents() {
    let state = Arc::new(Mutex::new(Fake::default()));
    let port = serve(state.clone(), "pw-123");
    let dir = std::env::temp_dir().join(format!("vw-rd-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut t = open("127.0.0.1", port, false, "customers", Some("pw-123"), &dir);
    conformance(t.as_mut());
    drop(t);

    // A wrong password is refused and appears in no error.
    let mut wrong = open(
        "127.0.0.1",
        port,
        false,
        "customers",
        Some("nope-nope"),
        &dir,
    );
    let err = wrong.ensure(4).unwrap_err().to_string();
    assert!(
        err.to_ascii_lowercase().contains("auth")
            && !err.contains("nope-nope")
            && !err.contains("pw-123"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_settings_are_checked() {
    let bad = |y: &str| match serde_yaml_ng::from_str::<TargetConfig>(y) {
        Err(e) => e.to_string(),
        Ok(c) => c.check().err().map(|e| e.0).unwrap_or_default(),
    };
    assert!(bad("kind: redis\nhost: redis.internal\ntls: false\nindex: i").contains("tls"));
    assert!(bad("kind: redis\nhost: r.example.com\nindex: i\npassword: abc").contains("secret://"));
    assert!(bad("kind: redis\nhost: r.example.com\nindex: 'a b'").contains("index"));
    assert!(bad("kind: redis\nhost: r.example.com\nindex: i\ncolour: red").contains("colour"));
    assert_eq!(
        bad("kind: redis\nhost: 127.0.0.1\ntls: false\nindex: i_1"),
        ""
    );
    assert_eq!(bad("kind: redis\nhost: r.example.com\nindex: i"), "");
}

/// The same checks against a real Redis Stack (or Redis 8).
#[cfg(feature = "it")]
#[test]
fn redis_passes_the_writer_checks_against_a_real_server() {
    let addr = std::env::var("VW_IT_REDIS_ADDR").expect(
        "VW_IT_REDIS_ADDR must be host:port of a Redis with search (see docker-compose.yml)",
    );
    let (host, port) = addr.split_once(':').unwrap();
    let dir = std::env::temp_dir().join(format!("vw-rd-real-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let index = format!("vw_it_{}", std::process::id());
    let mut t = open(host, port.parse().unwrap(), false, &index, None, &dir);
    conformance(t.as_mut());
    let client = redis::Client::open(format!("redis://{host}:{port}")).unwrap();
    let mut c = client.get_connection().unwrap();
    let _ = redis::cmd("FT.DROPINDEX")
        .arg(&index)
        .arg("DD")
        .query::<()>(&mut c);
    let _ = std::fs::remove_dir_all(&dir);
}
