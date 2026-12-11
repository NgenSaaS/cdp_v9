//! Assessment suite (E14-3): inventory, scoring and the report over the
//! sample estate, and over hand-written files with known step mixes.

use kettle::assess::{self, Band, Class, Options};
use kettle::{Input, Status};
use std::path::{Path, PathBuf};

fn estate() -> Vec<Input> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/estate");
    let mut inputs: Vec<Input> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "ktr" || e == "kjb"))
        .map(|path| Input {
            text: std::fs::read_to_string(&path).unwrap(),
            path,
        })
        .collect();
    inputs.sort_by(|a, b| a.path.cmp(&b.path));
    inputs
}

fn input(name: &str, text: &str) -> Input {
    Input {
        path: PathBuf::from(name),
        text: text.to_owned(),
    }
}

#[test]
fn the_estate_is_inventoried_and_ranked() {
    let a = assess::assess(&estate(), &Options::default(), None);
    assert_eq!(a.files.len(), 5);
    let by_name = |suffix: &str| a.files.iter().find(|f| f.file.ends_with(suffix)).unwrap();
    // Script logic and a variable make the scoring file costlier than its size suggests.
    let scoring = by_name("legacy_scoring.ktr");
    assert_eq!((scoring.steps, scoring.hops), (3, 2));
    assert_eq!(scoring.variables, ["RUN_DATE"]);
    assert!(
        scoring
            .reasons
            .iter()
            .any(|r| r.starts_with("ScriptValueMod: script logic to rewrite (8)")),
        "{:?}",
        scoring.reasons
    );
    assert_eq!(scoring.name, "legacy_scoring");
    // The biggest transformation outweighs the smallest.
    assert!(by_name("customers.ktr").score > by_name("daily_sales.ktr").score);
    // Totals add up, and the bands cover every file.
    assert_eq!(a.total_score, a.files.iter().map(|f| f.score).sum::<u32>());
    assert_eq!(a.by_band.values().sum::<usize>(), a.files.len());
    // Connections are inventoried by name and database, never by password.
    assert!(a.connections.iter().any(|c| c.database == "ORACLE"));
    let json = serde_json::to_string(&a).unwrap();
    assert!(!json.to_lowercase().contains("password"), "{json}");
    // Usage is counted per type, with the number of files that use it.
    let table_input = a.usage.iter().find(|u| u.kind == "TableInput").unwrap();
    assert_eq!(
        (table_input.class, table_input.files),
        (Class::Supported, 3)
    );
    let script = a.usage.iter().find(|u| u.kind == "ScriptValueMod").unwrap();
    assert_eq!(script.class, Class::Script);
    let mail = a.usage.iter().find(|u| u.kind == "job entry MAIL").unwrap();
    assert_eq!(mail.class, Class::External);
}

#[test]
fn a_conversion_adds_status_and_manual_edits() {
    let inputs = estate();
    let conversion = kettle::convert(&inputs, &kettle::Options::default(), &|_| Ok(()));
    let with = assess::assess(&inputs, &Options::default(), Some(&conversion));
    let without = assess::assess(&inputs, &Options::default(), None);
    let find = |a: &assess::Assessment, suffix: &str| {
        a.files
            .iter()
            .find(|f| f.file.ends_with(suffix))
            .unwrap()
            .clone()
    };
    let scoring = find(&with, "legacy_scoring.ktr");
    assert_eq!(scoring.conversion, Some(Status::NeedsEdits));
    assert!(scoring.score > find(&without, "legacy_scoring.ktr").score);
    assert!(
        scoring
            .reasons
            .iter()
            .any(|r| r.contains("manual edit(s) after conversion")),
        "{:?}",
        scoring.reasons
    );
    assert_eq!(
        find(&with, "daily_sales.ktr").conversion,
        Some(Status::Converted)
    );
}

#[test]
fn weights_branching_and_sql_length_drive_the_score() {
    let sql = "SELECT a FROM t ".repeat(100);
    let plain = input(
        "plain.ktr",
        "<transformation><info><name>plain</name></info>
        <step><name>in</name><type>CsvInput</type></step>
        <step><name>out</name><type>TextFileOutput</type></step>
        <order><hop><from>in</from><to>out</to></hop></order></transformation>",
    );
    let heavy = input(
        "heavy.ktr",
        &format!(
            "<transformation><info><name>heavy</name></info>
            <connection><name>dwh</name><type>POSTGRESQL</type><server>db1</server><database>w</database><password>Encrypted 2be98</password></connection>
            <step><name>in</name><type>TableInput</type><sql>{sql}</sql></step>
            <step><name>js</name><type>ScriptValueMod</type></step>
            <step><name>plugin</name><type>FancyPlugin</type></step>
            <step><name>a</name><type>Dummy</type></step>
            <step><name>b</name><type>Dummy</type></step>
            <order>
              <hop><from>in</from><to>js</to></hop><hop><from>js</from><to>a</to></hop>
              <hop><from>js</from><to>b</to></hop><hop><from>js</from><to>plugin</to></hop>
            </order></transformation>"
        ),
    );
    let a = assess::assess(
        &[plain, heavy],
        &Options {
            hours_per_point: 1.0,
        },
        None,
    );
    let (plain, heavy) = (&a.files[0], &a.files[1]);
    // CsvInput (1) + an unknown output type (6): unknown steps are not free.
    assert_eq!(plain.score, 7);
    assert_eq!(plain.band, Band::Low);
    // TableInput 1 + long SQL 3 (1,599 trimmed characters / 400) + script 8 + unknown 6 + Dummy 1+1 + branching (3-1)*2 + connection 3
    assert_eq!(
        heavy.score,
        1 + 3 + 8 + 6 + 2 + 4 + 3,
        "{:?}",
        heavy.reasons
    );
    assert_eq!(heavy.band, Band::Medium);
    assert!((heavy.hours - f64::from(heavy.score)).abs() < f64::EPSILON);
    assert_eq!(a.connections.len(), 1);
    assert_eq!(a.connections[0].host, "db1");
    assert!(!serde_json::to_string(&a).unwrap().contains("2be98"));
}

#[test]
fn unreadable_files_are_listed_and_the_reports_render() {
    let a = assess::assess(
        &[
            input("broken.ktr", "<transformation>"),
            input("other.xml", "<something/>"),
        ],
        &Options::default(),
        None,
    );
    assert_eq!(a.files[0].kind, "unreadable");
    assert!(a.files[0].reasons[0].starts_with("not readable XML"));
    assert!(a.files[1].reasons[0].contains("not a Kettle transformation or job"));
    let md = assess::markdown(&a);
    assert!(md.starts_with("# Kettle migration assessment"));
    let csv = assess::csv(&a);
    assert_eq!(csv.lines().count(), 3);
    assert!(
        csv.lines()
            .next()
            .unwrap()
            .starts_with("file,kind,name,steps")
    );
    // Fields with commas are quoted.
    let a = assess::assess(
        &[input(
            "a,b.ktr",
            "<transformation><step><name>x</name><type>Dummy</type></step></transformation>",
        )],
        &Options::default(),
        None,
    );
    assert!(assess::csv(&a).contains("\"a,b.ktr\""));
}
