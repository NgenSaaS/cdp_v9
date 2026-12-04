//! E2-2 acceptance: every v1 example migrates to v2, and the notes name each
//! rewritten field.
use pipeline_model::{MIGRATION_CODE, Pipeline};

#[test]
fn every_v1_example_migrates_with_a_note_per_rewritten_field() {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v1");
    let mut seen = 0;
    for entry in std::fs::read_dir(&directory).expect("fixtures") {
        let path = entry.expect("entry").path();
        let input = std::fs::read_to_string(&path).expect("read");
        let name = path.display().to_string();
        let (pipeline, notes) =
            Pipeline::load_yaml(&input).unwrap_or_else(|e| panic!("{name}: {e:?}"));
        assert!(pipeline.is_current(), "{name}");
        let paths: Vec<&str> = notes.iter().filter_map(|n| n.path.as_deref()).collect();
        assert!(
            notes
                .iter()
                .all(|n| n.code == MIGRATION_CODE && !n.is_error()),
            "{name}: {notes:?}"
        );
        assert!(
            paths.contains(&"apiVersion") && paths.contains(&"spec.profile"),
            "{name}: {paths:?}"
        );
        let streaming = input.contains("profile: cdc") || input.contains("profile: realtime");
        assert_eq!(
            paths.contains(&"spec.state"),
            streaming,
            "{name}: added state is noted"
        );
        // The migrated document is valid v2 and stable when parsed again.
        let yaml = pipeline.to_yaml().expect("yaml");
        let (again, renotes) =
            Pipeline::load_yaml(&yaml).unwrap_or_else(|e| panic!("{name} re-parse: {e:?}"));
        assert_eq!(again, pipeline, "{name}");
        assert_eq!(
            renotes,
            Vec::new(),
            "{name}: a v2 document needs no migration"
        );
        seen += 1;
    }
    assert_eq!(seen, 7);
}
