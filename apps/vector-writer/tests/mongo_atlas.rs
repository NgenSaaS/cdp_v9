//! The `MongoDB` Atlas writer (E29-15). `MongoDB` speaks a binary protocol, so there is no fake of
//! it here: the writer is checked against Atlas Local (the Atlas engine, with vector search, in a
//! container) when `VW_IT_MONGODB_URI` is set (CI starts one; feature `it`). Settings are checked
//! on every build. Atlas itself (the hosted service) has not been tried.
mod common;
use vector_writer::target::TargetConfig;

#[test]
fn the_settings_are_checked_and_the_string_is_a_reference() {
    let bad = |y: &str| match serde_yaml_ng::from_str::<TargetConfig>(y) {
        Err(e) => e.to_string(),
        Ok(c) => c.check().err().map(|e| e.0).unwrap_or_default(),
    };
    assert!(
        bad("kind: mongodb\nuri: 'mongodb+srv://u:p@c.mongodb.net/'\ndatabase: d\ncollection: c")
            .contains("secret://")
    );
    assert!(
        bad("kind: mongodb\nuri: secret://env/M\ndatabase: d\ncollection: ''")
            .contains("collection")
    );
    assert_eq!(
        bad("kind: mongodb\nuri: secret://env/M\ndatabase: d\ncollection: c\nindex: i_1"),
        ""
    );
}

#[cfg(not(feature = "mongodb"))]
#[test]
fn a_build_without_the_driver_says_how_to_get_it() {
    let cfg: TargetConfig =
        serde_yaml_ng::from_str("kind: mongodb\nuri: secret://env/M\ndatabase: d\ncollection: c\n")
            .unwrap();
    let err = cfg.open(None).err().expect("refused").to_string();
    assert!(err.contains("--features mongodb"), "{err}");
}

#[cfg(feature = "mongodb")]
#[test]
fn a_remote_server_without_tls_is_refused_and_the_string_is_not_echoed() {
    let dir = std::env::temp_dir().join(format!("vw-mg-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("M"),
        "mongodb://admin:hunter2pass@db.internal:27017/",
    )
    .unwrap();
    let cfg: TargetConfig = serde_yaml_ng::from_str(
        "kind: mongodb\nuri: secret://file/M\ndatabase: d\ncollection: c\n",
    )
    .unwrap();
    let err = cfg.open(dir.to_str()).err().expect("refused").to_string();
    assert!(
        err.contains("TLS") && !err.contains("hunter2pass") && !err.contains("admin"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The shared writer checks against Atlas Local.
#[cfg(all(feature = "it", feature = "mongodb"))]
#[test]
fn mongodb_passes_the_writer_checks_against_atlas_local() {
    let uri = std::env::var("VW_IT_MONGODB_URI")
        .expect("VW_IT_MONGODB_URI must point at Atlas Local (see docker-compose.yml)");
    let dir = std::env::temp_dir().join(format!("vw-mg-real-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("MONGO_URI"), &uri).unwrap();
    let name = format!("vw_it_{}", std::process::id());
    let cfg: TargetConfig = serde_yaml_ng::from_str(&format!(
        "kind: mongodb\nuri: secret://file/MONGO_URI\ndatabase: {name}\ncollection: customers\n"
    ))
    .unwrap();
    let mut t = cfg.open(dir.to_str()).unwrap();
    common::conformance(t.as_mut());
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}
