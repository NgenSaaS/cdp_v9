//! The many-tables migration job: one pipeline per table, from a registered
//! source to a registered target, so moving a whole database is one request
//! instead of one hand-written pipeline for each table.
//!
//! The generator only writes pipeline documents. Each one is an ordinary
//! pipeline (`source: { ref }`, `sink: { ref }`), so it has a plan, run
//! evidence and lineage like any other, and each table succeeds or fails on
//! its own.
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// The most tables one request plans.
pub const MAX_TABLES: usize = 2000;

/// What to migrate.
#[derive(Debug, Default)]
pub struct Request<'a> {
    /// Registered source to read.
    pub source: &'a str,
    /// Registered source to write to.
    pub target: &'a str,
    /// The target's connector (decides which sink settings are allowed).
    pub target_connector: &'a str,
    /// Tables as `table` or `schema.table`.
    pub tables: Vec<String>,
    /// Key columns by table name; a table with keys is upserted.
    pub keys: BTreeMap<String, Vec<String>>,
    /// `append` (default), `replace` or `update` for a table without keys.
    pub mode: Option<&'a str>,
    /// Make a missing target table (`MySQL` targets only).
    pub create_table: bool,
    /// Put before each target table name.
    pub prefix: &'a str,
    /// `{cron, timezone}`, to make each pipeline scheduled.
    pub schedule: Option<Value>,
}

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("migration", message).with_code("PLAT-MIG-001")
}

fn identifier(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '$' | '-' | ' '))
}

/// `name` as a pipeline name: lower-case letters, digits, `-` and `_`.
fn slug(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect()
}

/// One `(table, pipeline name, document)` for each requested table.
///
/// # Errors
/// `PLAT-MIG-001` for no tables, too many, an odd table name, a mode that does not fit, a key
/// list on an unlisted table, `create_table` on a target that is not `MySQL`, or two tables that
/// would get the same pipeline name.
pub fn pipelines(request: &Request<'_>) -> Result<Vec<(String, String, Value)>, Diagnostic> {
    if request.tables.is_empty() {
        return Err(invalid(
            "no tables: list them, or leave \"tables\" out to take every table the source shows",
        ));
    }
    if request.tables.len() > MAX_TABLES {
        return Err(invalid(format!(
            "{} tables is more than one request plans (the limit is {MAX_TABLES}); split by schema",
            request.tables.len()
        )));
    }
    let mode = request.mode.unwrap_or("append");
    if !matches!(mode, "append" | "replace" | "update") {
        return Err(invalid("mode is append, replace or update"));
    }
    if mode == "update" && request.keys.is_empty() {
        return Err(invalid(
            "update needs the key columns of each table in \"keys\"",
        ));
    }
    if request.create_table && request.target_connector != "mysql" {
        return Err(invalid(format!(
            "create_table is for MySQL targets; the target {} is {}",
            request.target, request.target_connector
        )));
    }
    if !request.prefix.is_empty() && !identifier(request.prefix) {
        return Err(invalid("prefix: letters, digits, _ and - only"));
    }
    let bare = |t: &str| t.rsplit_once('.').map_or(t, |(_, b)| b).to_owned();
    let listed: BTreeSet<String> = request.tables.iter().map(|t| bare(t)).collect();
    for table in request.keys.keys() {
        if !listed.contains(table) {
            return Err(invalid(format!(
                "keys are given for {table}, which is not in the table list"
            )));
        }
    }
    let mut names = BTreeSet::new();
    let mut out = Vec::new();
    for table in &request.tables {
        let (namespace, leaf) = table.rsplit_once('.').unwrap_or(("", table));
        if !identifier(leaf) || (!namespace.is_empty() && !identifier(namespace)) {
            return Err(invalid(format!(
                "table name '{table}': letters, digits, _, $ and - only"
            )));
        }
        let name = format!("migrate-{}-{}", slug(request.source), slug(&bare(table)));
        if name.len() > 64 || !names.insert(name.clone()) {
            return Err(invalid(format!(
                "tables would share or overflow the pipeline name {name}; migrate them in separate requests"
            )));
        }
        let keys = request.keys.get(&bare(table));
        let mut sink = json!({ "table": format!("{}{}", request.prefix, bare(table)) });
        match keys {
            Some(keys) if !keys.is_empty() => {
                sink["keys"] = json!(keys);
                sink["mode"] = json!(if mode == "update" { "update" } else { "upsert" });
            }
            _ if mode == "update" => {
                return Err(invalid(format!("update needs keys for {table}")));
            }
            _ => sink["mode"] = json!(mode),
        }
        if request.create_table {
            sink["create_table"] = json!(true);
        }
        let mut spec = json!({
            "lifecycle": "one_time",
            "source": { "ref": request.source, "config": { "table": table } },
            "sink": { "ref": request.target, "config": sink },
        });
        if let Some(schedule) = &request.schedule {
            spec["lifecycle"] = json!("scheduled");
            spec["schedule"] = schedule.clone();
        }
        out.push((
            bare(table),
            name.clone(),
            json!({
                "apiVersion": "platform/v2",
                "kind": "Pipeline",
                "metadata": { "name": name },
                "spec": spec,
            }),
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request<'a>(tables: &[&str]) -> Request<'a> {
        Request {
            source: "shop",
            target: "warehouse",
            target_connector: "mysql",
            tables: tables.iter().map(|t| (*t).to_owned()).collect(),
            ..Request::default()
        }
    }

    #[test]
    fn one_pipeline_per_table_with_keys_modes_and_prefix() {
        let mut r = request(&["shop.orders", "customers"]);
        r.keys.insert("orders".into(), vec!["id".into()]);
        r.prefix = "m_";
        r.create_table = true;
        let made = pipelines(&r).unwrap();
        assert_eq!(made.len(), 2);
        assert_eq!(made[0].1, "migrate-shop-orders");
        let orders = &made[0].2["spec"];
        assert_eq!(orders["source"]["config"]["table"], "shop.orders");
        assert_eq!(orders["sink"]["config"]["table"], "m_orders");
        assert_eq!(orders["sink"]["config"]["mode"], "upsert");
        assert_eq!(orders["sink"]["config"]["create_table"], true);
        assert_eq!(made[1].2["spec"]["sink"]["config"]["mode"], "append");
    }

    #[test]
    fn refuses_what_does_not_fit() {
        assert!(pipelines(&request(&[])).is_err());
        let mut r = request(&["a"]);
        r.mode = Some("update");
        assert!(pipelines(&r).is_err(), "update without keys");
        let mut r = request(&["a"]);
        r.target_connector = "postgresql";
        r.create_table = true;
        assert!(pipelines(&r).is_err(), "create_table on a non-MySQL target");
        let mut r = request(&["a"]);
        r.keys.insert("b".into(), vec!["id".into()]);
        assert!(pipelines(&r).is_err(), "keys for an unlisted table");
        assert!(pipelines(&request(&["a;drop"])).is_err(), "odd table name");
        assert!(
            pipelines(&request(&["x.t", "y.t"])).is_err(),
            "same name in two schemas"
        );
        let many: Vec<String> = (0..=MAX_TABLES).map(|i| format!("t{i}")).collect();
        let r = Request {
            tables: many,
            ..request(&[])
        };
        assert!(pipelines(&r).is_err());
    }

    #[test]
    fn a_schedule_makes_each_pipeline_scheduled() {
        let mut r = request(&["a"]);
        r.schedule = Some(json!({ "cron": "0 2 * * *" }));
        let made = pipelines(&r).unwrap();
        assert_eq!(made[0].2["spec"]["lifecycle"], "scheduled");
        assert_eq!(made[0].2["spec"]["schedule"]["cron"], "0 2 * * *");
    }
}
