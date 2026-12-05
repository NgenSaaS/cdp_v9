//! Schema drift (E7-6) end to end: the policy decides what a new source
//! column does, before anything is written, and the evidence records it.

use pipeline_cli::{RunOptions, StateLocation, run_yaml_with};
use std::path::{Path, PathBuf};

fn options(dir: &Path) -> RunOptions {
    RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    }
}

fn yaml(name: &str, csv: &Path, sink: &str) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  sink: {sink}\n",
        csv.display()
    )
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("cdp-drift-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn evidence(report: &pipeline_cli::RunReport) -> serde_json::Value {
    let path = report.evidence.as_ref().unwrap().join("evidence.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn a_new_column_follows_the_policy_and_is_recorded() {
    let dir = scratch("files");
    let csv = dir.join("in.csv");
    let out = dir.join("out.parquet");
    let sink = |policy: &str| {
        format!(
            "{{ connector: parquet, config: {{ path: '{}', schema_drift: {policy} }} }}",
            out.display()
        )
    };
    std::fs::write(&csv, "id,name\n1,Ada\n").unwrap();
    let first = run_yaml_with(&yaml("drift", &csv, &sink("fail")), &options(&dir)).unwrap();
    assert!(
        evidence(&first).get("schema_changes").is_none(),
        "a first run sets the baseline"
    );

    std::fs::write(&csv, "id,name,email\n2,Grace,g@example.com\n").unwrap();
    let refused = run_yaml_with(&yaml("drift", &csv, &sink("fail")), &options(&dir)).unwrap_err();
    assert_eq!(refused[0].code, "PLAT-DRIFT-001");
    assert!(
        refused[0].message.contains("email added"),
        "{}",
        refused[0].message
    );

    let ignored = run_yaml_with(&yaml("drift", &csv, &sink("ignore_new")), &options(&dir)).unwrap();
    let record = evidence(&ignored);
    assert_eq!(record["schema_changes"][0]["column"], "email");
    assert_eq!(record["schema_changes"][0]["action"], "dropped");
    let html =
        std::fs::read_to_string(ignored.evidence.as_ref().unwrap().join("evidence.html")).unwrap();
    assert!(html.contains("Schema: email added"));
    // The baseline still lacks email, so a warn run reports it again.
    let warned = run_yaml_with(&yaml("drift", &csv, &sink("warn")), &options(&dir)).unwrap();
    assert_eq!(evidence(&warned)["schema_changes"][0]["action"], "written");
    let codes: Vec<String> = evidence(&warned)["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["code"].as_str().unwrap_or_default().to_owned())
        .collect();
    assert!(codes.contains(&"PLAT-DRIFT-002".to_owned()), "{codes:?}");
    // Now the baseline has email: the same input is no change.
    let steady = run_yaml_with(&yaml("drift", &csv, &sink("fail")), &options(&dir)).unwrap();
    assert!(evidence(&steady).get("schema_changes").is_none());
    let _ = std::fs::remove_dir_all(dir);
}

/// Runs a statement, or a query whose first column is returned as text.
#[cfg(feature = "it")]
fn admin(connector: &str, url: &str, sql: &str) -> Vec<Option<String>> {
    match connector {
        "postgresql" => {
            let mut c = connectors::pg::connect(url, &serde_json::Value::Null)
                .unwrap()
                .0;
            if sql.starts_with("SELECT") {
                c.query(sql, &[])
                    .unwrap()
                    .iter()
                    .map(|r| r.get::<_, Option<String>>(0))
                    .collect()
            } else {
                c.batch_execute(sql).unwrap();
                Vec::new()
            }
        }
        "mysql" => {
            use mysql::prelude::Queryable;
            let mut c = connectors::mysql_io::connect(url, &serde_json::Value::Null).unwrap();
            if sql.starts_with("SELECT") {
                c.query::<Option<String>, _>(sql).unwrap()
            } else {
                c.query_drop(sql).unwrap();
                Vec::new()
            }
        }
        _ => {
            let mut c = connectors::sqlserver_io::connect(url, &serde_json::Value::Null).unwrap();
            if sql.starts_with("SELECT") {
                c.query_text(sql)
                    .unwrap()
                    .into_iter()
                    .map(|r| r.into_iter().next().flatten())
                    .collect()
            } else {
                c.execute(sql).unwrap();
                Vec::new()
            }
        }
    }
}

#[cfg(feature = "it")]
#[test]
fn evolve_adds_the_column_to_database_tables() {
    for (connector, env, text_type) in [
        ("postgresql", "CDP_IT_PG_URL", "text"),
        ("mysql", "CDP_IT_MYSQL_URL", "longtext"),
        ("sqlserver", "CDP_IT_MSSQL_URL", "nvarchar"),
    ] {
        let Some(url) = std::env::var(env).ok().filter(|u| !u.is_empty()) else {
            assert!(
                std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
                "{env} is required"
            );
            continue;
        };
        let dir = scratch(connector);
        let table = format!("drift_{connector}_{}", std::process::id());
        admin(connector, &url, &format!("DROP TABLE IF EXISTS {table}"));
        admin(
            connector,
            &url,
            &format!("CREATE TABLE {table} (id bigint PRIMARY KEY, name varchar(50))"),
        );
        let csv = dir.join("in.csv");
        let sink = format!(
            "{{ connector: {connector}, config: {{ url: 'secret://env/{env}', table: {table}, keys: [id], schema_drift: evolve }} }}"
        );
        let pipeline = |csv_text: &str| {
            std::fs::write(&csv, csv_text).unwrap();
            format!(
                "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: drift-{connector} }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: '{}' }} }}\n  transformations:\n    - {{ type: derive, fields: {{ id: 'cast(id as integer)' }} }}\n  sink: {sink}\n",
                csv.display()
            )
        };
        run_yaml_with(&pipeline("id,name\n1,Ada\n"), &options(&dir))
            .unwrap_or_else(|e| panic!("{connector}: {e:?}"));
        let evolved = run_yaml_with(
            &pipeline("id,name,email\n2,Grace,g@example.com\n"),
            &options(&dir),
        )
        .unwrap_or_else(|e| panic!("{connector}: {e:?}"));
        assert_eq!(
            evidence(&evolved)["schema_changes"][0]["action"],
            "added to the target",
            "{connector}"
        );
        let emails = admin(
            connector,
            &url,
            &format!("SELECT email FROM {table} ORDER BY id"),
        );
        assert_eq!(
            emails,
            [None, Some("g@example.com".to_owned())],
            "{connector}"
        );
        let kind = admin(
            connector,
            &url,
            &format!(
                "SELECT data_type FROM information_schema.columns WHERE table_name = '{table}' AND column_name = 'email'"
            ),
        );
        assert_eq!(
            kind[0].as_deref().map(str::to_lowercase).as_deref(),
            Some(text_type),
            "{connector}"
        );
        admin(connector, &url, &format!("DROP TABLE {table}"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
