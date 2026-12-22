//! The v1 compatibility promise (E32-6): a route that has shipped is not removed or renamed.
//! `docs/reference/api-v1-routes.txt` records every route; this test fails when a recorded route
//! is gone, and when a route exists that is not recorded yet (so a new route is a visible choice).
//! `CDP_WRITE_ROUTES=1 cargo test -p pipeline-cli --test api_compat` rewrites the file.
use pipeline_cli::api::ROUTES;
use std::collections::BTreeSet;
use std::path::Path;

fn file() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/reference/api-v1-routes.txt")
}

#[test]
fn no_shipped_route_is_removed_and_every_route_is_recorded() {
    let now: BTreeSet<String> = ROUTES
        .iter()
        .map(|r| format!("{} {}", r.method.to_uppercase(), r.path))
        .collect();
    if std::env::var("CDP_WRITE_ROUTES").as_deref() == Ok("1") {
        let mut text = String::from(
            "# Every v1 route. A line is never removed or renamed (docs/reference/API_COMPATIBILITY.md).\n",
        );
        for line in &now {
            text.push_str(line);
            text.push('\n');
        }
        std::fs::write(file(), text).unwrap();
        return;
    }
    let recorded: BTreeSet<String> = std::fs::read_to_string(file())
        .expect("docs/reference/api-v1-routes.txt")
        .lines()
        .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
        .map(str::to_owned)
        .collect();
    let removed: Vec<&String> = recorded.difference(&now).collect();
    assert_eq!(
        removed,
        Vec::<&String>::new(),
        "these v1 routes shipped and are gone or renamed, which breaks callers"
    );
    let unrecorded: Vec<&String> = now.difference(&recorded).collect();
    assert_eq!(
        unrecorded,
        Vec::<&String>::new(),
        "new routes: run CDP_WRITE_ROUTES=1 cargo test -p pipeline-cli --test api_compat and commit the file"
    );
}
