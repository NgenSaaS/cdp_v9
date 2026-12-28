//! Dataset identity and a run's lineage (E7-4).
//!
//! A dataset is named as `OpenLineage` names it: a namespace (where it lives)
//! and a name (what it is there).
//!
//! | Connector | Namespace | Name |
//! | --- | --- | --- |
//! | postgresql, mysql, sqlserver | `postgres://host:port`, `mysql://…`, `sqlserver://…` | `database.table` |
//! | odbc | `odbc://server:port` from the connection string | `database.table` |
//! | a file on object storage | `s3://bucket`, `gs://bucket`, `az://container` … | the object key |
//! | a local file | `file` | the absolute path |
//! | sftp | `sftp://host:port` | the remote path |
//!
//! Credentials never appear. A URL given as a `secret://` reference is not
//! resolved for naming: its namespace is `<connector>+secret://<reference>`,
//! and `catalog.namespace` on the endpoint names it properly (for example
//! `postgres://warehouse:5432`). A `query` source is named by a hash of the
//! query. `catalog.name` overrides the name.
use control::catalog::{ColumnFacts, DatasetFacts, Field, InputField, RunLineage};
use pipeline_model::{CatalogInfo, Pipeline};
use serde_json::Value;
use sha2::{Digest, Sha256};

const DATABASES: [&str; 10] = [
    "postgresql",
    "postgresql_cdc",
    "mysql",
    "mysql_cdc",
    "sqlserver",
    "sqlserver_cdc",
    "odbc",
    "snowflake",
    "databricks",
    "bigquery",
];

fn text<'a>(config: &'a Value, key: &str) -> Option<&'a str> {
    config
        .get(key)
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
}

fn short_hash(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .take(6)
        .fold(String::new(), |mut out, b| {
            let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{b:02x}"));
            out
        })
}

/// `scheme://host:port` and the database, from a URL without credentials.
fn from_url(url: &str, scheme: &str) -> Option<(String, Option<String>)> {
    let parsed = url::Url::parse(url).ok()?;
    let host = parsed.host_str()?;
    let authority = parsed
        .port()
        .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
    let database = parsed
        .path()
        .trim_start_matches('/')
        .split('/')
        .next()
        .filter(|d| !d.is_empty())
        .map(str::to_owned);
    Some((format!("{scheme}://{authority}"), database))
}

/// `Server=…;Port=…;Database=…` connection strings (ODBC, SQL Server).
fn from_connection_string(text: &str, scheme: &str) -> Option<(String, Option<String>)> {
    let mut server = None;
    let mut port = None;
    let mut database = None;
    for part in text.split(';') {
        let Some((key, value)) = part.split_once('=') else {
            continue;
        };
        let value = value.trim().trim_matches(['{', '}']).to_owned();
        match key.trim().to_ascii_lowercase().as_str() {
            "server" | "host" | "hostname" | "data source" => server = Some(value),
            "port" => port = Some(value),
            "database" | "initial catalog" | "dbname" => database = Some(value),
            _ => {}
        }
    }
    let server = server?;
    // SQL Server writes `host,port`.
    let authority = match (server.split_once(','), port) {
        (Some((host, port)), _) => format!("{host}:{port}"),
        (None, Some(port)) => format!("{server}:{port}"),
        (None, None) => server,
    };
    Some((format!("{scheme}://{authority}"), database))
}

fn database_id(connector: &str, config: &Value) -> (String, String) {
    let scheme = match connector {
        "postgresql" => "postgres",
        // A table followed through its change log is the same dataset as the table.
        "mysql_cdc" => "mysql",
        "sqlserver_cdc" => "sqlserver",
        other => other,
    };
    let url = text(config, "url").unwrap_or_default();
    let (namespace, database) = if let Some(reference) = url.strip_prefix("secret://") {
        (format!("{connector}+secret://{reference}"), None)
    } else {
        from_url(url, scheme)
            .filter(|_| url.contains("://"))
            .or_else(|| from_connection_string(url, scheme))
            .unwrap_or_else(|| (connector.to_owned(), None))
    };
    let object = text(config, "table").map_or_else(
        || {
            text(config, "query").map_or_else(
                || "unknown".to_owned(),
                |q| format!("query-{}", short_hash(q)),
            )
        },
        str::to_owned,
    );
    let name = database.map_or_else(|| object.clone(), |db| format!("{db}.{object}"));
    (namespace, name)
}

fn file_id(connector: &str, config: &Value) -> (String, String) {
    let path = text(config, "path")
        .or_else(|| text(config, "remote_path"))
        .unwrap_or_default();
    if connector == "api" {
        let url = text(config, "url").unwrap_or_default();
        return match url
            .split_once("://")
            .map(|(scheme, rest)| (scheme, rest.split_once('/')))
        {
            Some((scheme, Some((host, path)))) => (
                format!("{scheme}://{host}"),
                format!("/{}", path.split('?').next().unwrap_or_default()),
            ),
            _ => ("api".into(), "endpoint".into()),
        };
    }
    if connector == "kafka" {
        // The brokers' addresses are not part of the name.
        return (
            "kafka://cluster".into(),
            format!(
                "{}/{}",
                text(config, "topic").unwrap_or("unknown"),
                config.get("partition").and_then(Value::as_i64).unwrap_or(0)
            ),
        );
    }
    if connector == "nats" {
        // The server's address is not part of the name: it may hold credentials.
        return (
            "nats://jetstream".into(),
            format!(
                "{}/{}",
                text(config, "stream").unwrap_or("unknown"),
                text(config, "subject").unwrap_or("unknown")
            ),
        );
    }
    if connector == "iceberg" {
        // The catalog's name, never its URI (which may hold credentials).
        let catalog = config
            .get("catalog")
            .and_then(|c| text(c, "name"))
            .unwrap_or("cdp");
        return (
            format!("iceberg://{catalog}"),
            text(config, "table").unwrap_or("unknown").to_owned(),
        );
    }
    if connector == "sftp" {
        let host = text(config, "host").unwrap_or("unknown");
        let port = config.get("port").and_then(Value::as_u64).unwrap_or(22);
        return (format!("sftp://{host}:{port}"), path.to_owned());
    }
    if let Some((scheme, rest)) = path.split_once("://") {
        let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
        let scheme = match scheme {
            "abfs" | "abfss" | "azure" => "az",
            "gcs" => "gs",
            other => other,
        };
        return (format!("{scheme}://{bucket}"), key.to_owned());
    }
    let absolute = std::path::Path::new(path);
    let absolute = if absolute.is_absolute() {
        absolute.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(absolute)
    };
    ("file".to_owned(), absolute.display().to_string())
}

/// A dataset's namespace and name.
#[must_use]
pub fn dataset_id(
    connector: &str,
    config: &Value,
    catalog: Option<&CatalogInfo>,
) -> (String, String) {
    let (namespace, name) = if DATABASES.contains(&connector) {
        database_id(connector, config)
    } else {
        file_id(connector, config)
    };
    (
        catalog
            .and_then(|c| c.namespace.clone())
            .unwrap_or(namespace),
        catalog.and_then(|c| c.name.clone()).unwrap_or(name),
    )
}

fn facts(connector: &str, config: &Value, catalog: Option<&CatalogInfo>) -> DatasetFacts {
    let (namespace, name) = dataset_id(connector, config, catalog);
    let catalog = catalog.cloned().unwrap_or_default();
    DatasetFacts {
        namespace,
        name,
        connector: connector.to_owned(),
        owner: catalog.owner,
        description: catalog.description,
        tags: catalog.tags,
        classification: catalog.classification,
        ..DatasetFacts::default()
    }
}

/// The datasets a pipeline reads (its source, then each `join`/`lookup`
/// reference in step order) and writes, before it runs.
#[must_use]
pub fn plan_lineage(pipeline: &Pipeline, operators: &[planner::PlannedOperator]) -> RunLineage {
    let source = &pipeline.spec.source;
    let sink = &pipeline.spec.sink;
    let mut inputs = vec![facts(
        &source.connector,
        &source.config,
        source.catalog.as_ref(),
    )];
    for reference in planner::lineage::analyze(operators).references {
        let connector = reference
            .get("connector")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let catalog = reference
            .get("catalog")
            .and_then(|c| serde_json::from_value::<CatalogInfo>(c.clone()).ok());
        inputs.push(facts(
            connector,
            reference.get("config").unwrap_or(&Value::Null),
            catalog.as_ref(),
        ));
    }
    RunLineage {
        inputs,
        outputs: vec![facts(&sink.connector, &sink.config, sink.catalog.as_ref())],
    }
}

/// Completes the lineage once the run has written: the output's schema,
/// row counts and column lineage.
pub fn complete(
    lineage: &mut RunLineage,
    operators: &[planner::PlannedOperator],
    written: Option<&[state::store::ColumnSchema]>,
    rows_read: u64,
    rows_written: u64,
) {
    if let Some(source) = lineage.inputs.first_mut() {
        source.rows = Some(rows_read);
    }
    let inputs: Vec<_> = lineage.inputs.iter().map(DatasetFacts::id).collect();
    let Some(output) = lineage.outputs.first_mut() else {
        return;
    };
    output.rows = Some(rows_written);
    let Some(written) = written else {
        return;
    };
    output.schema = Some(
        written
            .iter()
            .map(|c| Field {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
            })
            .collect(),
    );
    let names: Vec<String> = written.iter().map(|c| c.name.clone()).collect();
    output.columns = planner::lineage::analyze(operators)
        .columns(&names)
        .map(|columns| {
            columns
                .into_iter()
                .map(|c| ColumnFacts {
                    column: c.column,
                    inputs: c
                        .origins
                        .into_iter()
                        .filter_map(|o| {
                            inputs.get(o.input).map(|dataset| InputField {
                                dataset: dataset.clone(),
                                column: o.column,
                            })
                        })
                        .collect(),
                    derivation: match c.derivation {
                        planner::lineage::Derivation::Identity => "identity",
                        planner::lineage::Derivation::Transformation => "transformation",
                        planner::lineage::Derivation::Aggregation => "aggregation",
                    }
                    .to_owned(),
                })
                .collect()
        });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn databases_are_named_without_credentials() {
        assert_eq!(
            dataset_id(
                "postgresql",
                &json!({ "url": "postgres://u:pw@db.example:5433/sales?sslmode=require", "table": "public.orders" }),
                None
            ),
            (
                "postgres://db.example:5433".into(),
                "sales.public.orders".into()
            )
        );
        assert_eq!(
            dataset_id(
                "mysql",
                &json!({ "url": "mysql://root:x@10.0.0.5/shop", "query": "select 1" }),
                None
            )
            .0,
            "mysql://10.0.0.5"
        );
        assert!(
            dataset_id(
                "mysql",
                &json!({ "url": "mysql://h/shop", "query": "select 1" }),
                None
            )
            .1
            .starts_with("shop.query-")
        );
        assert_eq!(
            dataset_id(
                "sqlserver",
                &json!({ "url": "Server=sql01,1433;Database=erp;User Id=sa;Password=secret", "table": "dbo.items" }),
                None
            ),
            ("sqlserver://sql01:1433".into(), "erp.dbo.items".into())
        );
        assert_eq!(
            dataset_id(
                "odbc",
                &json!({ "url": "Driver={PostgreSQL Unicode};Server=localhost;Port=5432;Database=dw;Uid=u;Pwd=p", "table": "t" }),
                None
            ),
            ("odbc://localhost:5432".into(), "dw.t".into())
        );
        let (namespace, name) = dataset_id(
            "postgresql",
            &json!({ "url": "secret://vault/pg", "table": "orders" }),
            None,
        );
        assert_eq!(
            (namespace.as_str(), name.as_str()),
            ("postgresql+secret://vault/pg", "orders")
        );
        for (namespace, _) in [
            dataset_id(
                "postgresql",
                &json!({ "url": "postgres://u:pw@h/db", "table": "t" }),
                None,
            ),
            dataset_id(
                "sqlserver",
                &json!({ "url": "Server=h;Password=pw", "table": "t" }),
                None,
            ),
        ] {
            assert!(!namespace.contains("pw"), "{namespace}");
        }
    }

    #[test]
    fn files_and_overrides() {
        assert_eq!(
            dataset_id("parquet", &json!({ "path": "s3://lake/raw/orders/" }), None),
            ("s3://lake".into(), "raw/orders/".into())
        );
        assert_eq!(
            dataset_id("csv", &json!({ "path": "abfss://container/in.csv" }), None),
            ("az://container".into(), "in.csv".into())
        );
        assert_eq!(
            dataset_id("csv", &json!({ "path": "/data/in.csv" }), None),
            ("file".into(), "/data/in.csv".into())
        );
        assert_eq!(
            dataset_id(
                "sftp",
                &json!({ "host": "files.partner", "path": "/out/x.csv" }),
                None
            ),
            ("sftp://files.partner:22".into(), "/out/x.csv".into())
        );
        let catalog = CatalogInfo {
            namespace: Some("postgres://warehouse:5432".into()),
            name: Some("dw.public.orders".into()),
            ..CatalogInfo::default()
        };
        assert_eq!(
            dataset_id(
                "postgresql",
                &json!({ "url": "secret://vault/pg", "table": "orders" }),
                Some(&catalog)
            ),
            (
                "postgres://warehouse:5432".into(),
                "dw.public.orders".into()
            )
        );
    }
}
