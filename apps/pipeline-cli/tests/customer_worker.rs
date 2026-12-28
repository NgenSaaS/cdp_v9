//! A worker runs a customer's job through the customer's registered source, and refuses one that
//! holds another customer's secret (E36-3, E36-4, end to end).
#![cfg(feature = "it")]
use chrono::Utc;
use control::Control;
use control::sources::SourceInput;
use pipeline_cli::control_plane::{ControlDb, WorkerOptions, run_worker};
use pipeline_cli::{RunOptions, StateLocation, validate_yaml};
use serde_json::json;

fn doc(name: &str, source: &str, out: &std::path::Path) -> String {
    format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: {name} }}\nspec:\n  lifecycle: one_time\n  transformations:\n    - {{ type: project, mapping: {{ 'order_id': 'id', 'amount': 'amount' }} }}\n  source: {{ ref: {source} }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
        out.display()
    )
}

#[test]
fn a_worker_runs_through_a_registered_source_and_refuses_another_customers_secret() {
    story(false);
}

/// The same story with the shared `PostgreSQL` state store a multi-node install uses.
#[test]
fn the_same_worker_story_holds_on_the_postgres_state_store() {
    story(true);
}

#[allow(clippy::too_many_lines)]
fn story(postgres_state: bool) {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
        return;
    };
    let schema = format!(
        "cdp_it_cworker{}_{}",
        u8::from(postgres_state),
        std::process::id()
    );
    let dir = std::env::temp_dir().join(format!(
        "cdp-cworker{}-{}",
        u8::from(postgres_state),
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("orders.csv"), "id,amount\n1,10\n2,20\n").unwrap();
    let mut c = Control::connect(&url, &schema).unwrap();
    c.create_account("acme", "Acme", "test").unwrap();
    let input = |connector: &str, config| SourceInput {
        connector: connector.to_owned(),
        config,
        description: None,
        owner: None,
    };
    c.put_source(
        "acme",
        "orders_in",
        &input(
            "csv",
            json!({"path": dir.join("orders.csv").display().to_string()}),
        ),
    )
    .unwrap();
    c.put_source(
        "acme",
        "stolen",
        &input(
            "postgresql",
            json!({"url": "secret://vault/cdp/globex/db#url"}),
        ),
    )
    .unwrap();

    let now = Utc::now();
    let mut ids = Vec::new();
    for (name, source) in [("good", "orders_in"), ("bad", "stolen")] {
        let yaml = doc(name, source, &dir.join(format!("{name}.parquet")));
        // Registered as written (with the ref); validated as the API does, after reading the registry.
        let expanded = pipeline_cli::refs::expand(&mut c, "acme", &yaml).unwrap();
        let pipeline = validate_yaml(&expanded).unwrap_or_else(|e| panic!("{e:?}"));
        c.register_in("acme", &pipeline, &yaml, now, None).unwrap();
        ids.push(
            c.trigger(&control::pipeline_key("acme", name), now)
                .unwrap(),
        );
    }

    let db = ControlDb {
        url: url.clone(),
        schema: schema.clone(),
    };
    let mut options = WorkerOptions::new("it-worker");
    options.once = true;
    options.concurrency = 2;
    options.run = RunOptions {
        state: if postgres_state {
            StateLocation::Postgres(url.clone())
        } else {
            StateLocation::Directory(dir.join("state"))
        },
        evidence_dir: dir.join("evidence"),
        ..RunOptions::default()
    };
    let done = run_worker(&db, &options).unwrap();
    let jobs = c.jobs_in("acme", None, 10).unwrap();
    let errors: Vec<_> = jobs.iter().map(|j| (&j.pipeline, &j.error)).collect();
    assert_eq!((done.succeeded, done.failed), (1, 1), "{done:?} {errors:?}");
    let state = |id: i64| jobs.iter().find(|j| j.id == id).unwrap();
    assert_eq!(
        state(ids[0]).state,
        "succeeded",
        "{:?}",
        state(ids[0]).error
    );
    // Failed, and queued again for its retries: either way it did not succeed.
    assert_ne!(state(ids[1]).state, "succeeded");
    assert!(
        state(ids[1])
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("PLAT-SECRET-020"),
        "{:?}",
        state(ids[1]).error
    );
    assert!(dir.join("good.parquet").exists());
    assert!(!dir.join("bad.parquet").exists());
    // The datasets the run recorded belong to acme's workspace and to no other.
    let query = |workspace: Option<&str>| control::catalog::DatasetQuery {
        search: None,
        owner: None,
        tag: None,
        classification: None,
        workspace: workspace.map(str::to_owned),
        limit: 50,
    };
    let acme = c.datasets(&query(Some("acme"))).unwrap();
    assert!(!acme.is_empty(), "the run recorded datasets");
    assert!(c.datasets(&query(Some("default"))).unwrap().is_empty());
    assert!(c.datasets(&query(Some("globex"))).unwrap().is_empty());
    assert!(c.dataset_in_workspace(acme[0].id, "acme").unwrap());
    assert!(!c.dataset_in_workspace(acme[0].id, "default").unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

/// Where a run resolves a reference, after parameters are filled in, it is held to its customer
/// again (E37-3): this document never passed the registration check, as one put together at run
/// time would not.
#[test]
fn a_customers_run_resolves_only_its_own_secrets() {
    let dir = std::env::temp_dir().join(format!("cdp-cresolve-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: taken }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv, config: {{ path: 'secret://vault/cdp/globex/db#path' }} }}\n  sink: {{ connector: parquet, config: {{ path: '{}' }} }}\n",
        dir.join("taken.parquet").display()
    );
    let options = |workspace: Option<&str>| RunOptions {
        state: StateLocation::Directory(dir.join("state")),
        evidence_dir: dir.join("evidence"),
        workspace: workspace.map(str::to_owned),
        ..RunOptions::default()
    };
    let refused = pipeline_cli::run_yaml_with(&yaml, &options(Some("acme")))
        .expect_err("another customer's secret");
    assert!(
        refused.iter().any(|d| d.code == "PLAT-SECRET-020"),
        "{refused:?}"
    );
    // The operator's own run goes on to the secret store (none here), so it fails otherwise.
    let other = pipeline_cli::run_yaml_with(&yaml, &options(None)).expect_err("no store here");
    assert!(
        other.iter().all(|d| d.code != "PLAT-SECRET-020"),
        "{other:?}"
    );
    assert!(!dir.join("taken.parquet").exists());
    let _ = std::fs::remove_dir_all(dir);
}
