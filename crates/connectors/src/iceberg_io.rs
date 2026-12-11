//! Apache Iceberg sink (E12-2).
//!
//! The run's rows are spooled to a local Parquet file as they arrive, so
//! memory stays bounded. At commit the spool is written into the table as
//! Iceberg data files and added in **one snapshot**: a reader sees all of the
//! run's rows or none. A run that fails earlier leaves the table untouched.
//!
//! - **Catalogs:** `sql` (`PostgreSQL`; the catalog tables are the ones
//!   `PyIceberg` and Spark's JDBC catalog use) and `rest` (Polaris,
//!   Nessie, Unity, Tabular-compatible servers, `tabulario/iceberg-rest`).
//! - **Storage:** local files (`file://`) and S3-compatible stores.
//! - **Schema:** the table is created from the first run's columns. A later
//!   run with extra columns adds them as optional columns (additive
//!   evolution); a missing or retyped column stops the run before anything
//!   is written (`PLAT-ICE-004`).
//! - **Modes:** `append` only. Rewriting or merging is not supported.
//!
//! The `iceberg` crate is built on Arrow 58 and the rest of the platform on
//! Arrow 60, so the spool file is the hand-over: this side writes it with
//! one Parquet version and the Iceberg writer reads it with the other.
use arrow_array_58::RecordBatch as Batch58;
use data_batch::arrow::array::RecordBatch;
use iceberg::arrow::{arrow_schema_to_schema_auto_assign_ids, schema_to_arrow_schema};
use iceberg::io::LocalFsStorageFactory;
use iceberg::spec::{DataFileFormat, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::arrow::ArrowWriter;
use parquet_58::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet_58::file::properties::WriterProperties;
use platform_core::Diagnostic;
use serde_json::Value;
use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use crate::pg::SinkReport;

fn problem(code: &str, path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code(code)
}

fn ice(error: &iceberg::Error) -> Diagnostic {
    problem("PLAT-ICE-002", "sink", error.to_string())
}

/// Where the table is and how to reach its catalog.
#[derive(Clone, Debug)]
pub struct IcebergConfig {
    pub catalog_type: String,
    pub catalog_name: String,
    /// The catalog's URI: a REST endpoint, or a `PostgreSQL` URL.
    pub uri: String,
    pub warehouse: Option<String>,
    pub namespace: NamespaceIdent,
    pub table: String,
    /// Extra catalog and storage properties (`token`, `s3.endpoint`, ...).
    pub properties: HashMap<String, String>,
}

impl IcebergConfig {
    /// Reads the sink's configuration. `url` is the catalog URI (it may be a
    /// resolved `secret://` reference); `token` an optional bearer token.
    ///
    /// # Errors
    /// `PLAT-ICE-001` for a missing or malformed setting.
    pub fn parse(config: &Value) -> Result<Self, Diagnostic> {
        let text = |value: Option<&Value>| value.and_then(Value::as_str).map(str::to_owned);
        let bad = |path: &str, message: &str| problem("PLAT-ICE-001", path, message);
        let catalog = config.get("catalog").unwrap_or(&Value::Null);
        let catalog_type = text(catalog.get("type")).unwrap_or_else(|| "rest".into());
        if !["rest", "sql"].contains(&catalog_type.as_str()) {
            return Err(bad("spec.sink.config.catalog.type", "use rest or sql"));
        }
        let uri = text(config.get("url"))
            .or_else(|| text(catalog.get("uri")))
            .ok_or_else(|| bad("spec.sink.config.url", "give the catalog's URI as url"))?;
        let table = text(config.get("table")).ok_or_else(|| {
            bad(
                "spec.sink.config.table",
                "give the table as namespace.table",
            )
        })?;
        let mut parts: Vec<&str> = table.split('.').collect();
        let name = parts.pop().unwrap_or_default().to_owned();
        if parts.is_empty() || name.is_empty() || parts.iter().any(|p| p.is_empty()) {
            return Err(bad(
                "spec.sink.config.table",
                "write the table as namespace.table",
            ));
        }
        let mode = text(config.get("mode")).unwrap_or_else(|| "append".into());
        if mode != "append" {
            return Err(bad(
                "spec.sink.config.mode",
                "the Iceberg sink supports mode: append only",
            ));
        }
        let mut properties: HashMap<String, String> = catalog
            .get("properties")
            .and_then(Value::as_object)
            .map(|o| {
                o.iter()
                    .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_owned())))
                    .collect()
            })
            .unwrap_or_default();
        if let Some(token) = text(config.get("token")) {
            properties.insert("token".into(), token);
        }
        Ok(Self {
            catalog_type,
            catalog_name: text(catalog.get("name")).unwrap_or_else(|| "cdp".into()),
            uri,
            warehouse: text(catalog.get("warehouse")),
            namespace: NamespaceIdent::from_vec(parts.into_iter().map(str::to_owned).collect())
                .map_err(|e| bad("spec.sink.config.table", &e.to_string()))?,
            table: name,
            properties,
        })
    }
}

/// Spools a run's rows and commits them to an Iceberg table.
pub struct IcebergSink {
    config: IcebergConfig,
    /// Prefix of this run's data file names, unique per run.
    prefix: String,
    spool: PathBuf,
    writer: Option<ArrowWriter<File>>,
    rows: u64,
}

impl IcebergSink {
    /// # Errors
    /// `PLAT-ICE-001` for a bad configuration.
    pub fn new(config: &Value, run_id: &str) -> Result<Self, Diagnostic> {
        let config = IcebergConfig::parse(config)?;
        let spool = std::env::temp_dir().join(format!(
            "cdp-iceberg-{}-{run_id}.parquet",
            std::process::id()
        ));
        Ok(Self {
            config,
            prefix: format!("cdp-{run_id}"),
            spool,
            writer: None,
            rows: 0,
        })
    }

    /// # Errors
    /// A diagnostic when the spool cannot be written.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        if self.writer.is_none() {
            let file = File::create(&self.spool)
                .map_err(|e| problem("PLAT-ICE-003", "sink", format!("spool file: {e}")))?;
            let writer = ArrowWriter::try_new(file, batch.schema(), None)
                .map_err(|e| problem("PLAT-ICE-003", "sink", e.to_string()))?;
            self.writer = Some(writer);
        }
        if let Some(writer) = self.writer.as_mut() {
            writer
                .write(batch)
                .map_err(|e| problem("PLAT-ICE-003", "sink", e.to_string()))?;
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    /// Adds the run's rows to the table in one snapshot.
    ///
    /// # Errors
    /// `PLAT-ICE-002` for a catalog or storage failure, `PLAT-ICE-004` when
    /// the run's columns do not fit the table.
    pub fn commit(mut self) -> Result<SinkReport, Diagnostic> {
        if let Some(writer) = self.writer.take() {
            writer
                .close()
                .map_err(|e| problem("PLAT-ICE-003", "sink", e.to_string()))?;
        }
        let result = if self.rows == 0 {
            Ok(())
        } else {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| problem("PLAT-ICE-002", "sink", e.to_string()))?;
            runtime.block_on(append(&self.config, &self.prefix, &self.spool))
        };
        let _ = std::fs::remove_file(&self.spool);
        result?;
        Ok(SinkReport {
            rows_copied: self.rows,
            rows_affected: self.rows,
            mode: "append".into(),
            tls: None,
        })
    }
}

impl Drop for IcebergSink {
    fn drop(&mut self) {
        // A run that stopped before its commit leaves nothing behind.
        let _ = std::fs::remove_file(&self.spool);
    }
}

async fn catalog(config: &IcebergConfig) -> Result<Arc<dyn Catalog>, Diagnostic> {
    let mut props = config.properties.clone();
    props.insert("uri".into(), config.uri.clone());
    if let Some(warehouse) = &config.warehouse {
        props.insert("warehouse".into(), warehouse.clone());
    }
    let local = config
        .warehouse
        .as_deref()
        .is_none_or(|w| w.starts_with("file:") || w.starts_with('/'));
    let storage: Arc<dyn iceberg::io::StorageFactory> = if local {
        Arc::new(LocalFsStorageFactory)
    } else {
        Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        })
    };
    let name = config.catalog_name.clone();
    if config.catalog_type == "sql" {
        use iceberg_catalog_sql::{SQL_CATALOG_PROP_BIND_STYLE, SqlBindStyle, SqlCatalogBuilder};
        if !config.uri.starts_with("postgres") {
            return Err(problem(
                "PLAT-ICE-001",
                "spec.sink.config.url",
                "a sql catalog is a postgres:// URL (SQLite is not built in)",
            ));
        }
        props.insert(
            SQL_CATALOG_PROP_BIND_STYLE.into(),
            SqlBindStyle::DollarNumeric.to_string(),
        );
        let catalog = SqlCatalogBuilder::default()
            .with_storage_factory(storage)
            .load(name, props)
            .await
            .map_err(|e| ice(&e))?;
        Ok(Arc::new(catalog))
    } else {
        let catalog = iceberg_catalog_rest::RestCatalogBuilder::default()
            .with_storage_factory(storage)
            .load(name, props)
            .await
            .map_err(|e| ice(&e))?;
        Ok(Arc::new(catalog))
    }
}

async fn append(
    config: &IcebergConfig,
    prefix: &str,
    spool: &std::path::Path,
) -> Result<(), Diagnostic> {
    let catalog = catalog(config).await?;
    let file = File::open(spool).map_err(|e| problem("PLAT-ICE-003", "sink", e.to_string()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| problem("PLAT-ICE-003", "sink", e.to_string()))?;
    let incoming = arrow_schema_to_schema_auto_assign_ids(reader.schema()).map_err(|e| ice(&e))?;

    if !catalog
        .namespace_exists(&config.namespace)
        .await
        .map_err(|e| ice(&e))?
    {
        catalog
            .create_namespace(&config.namespace, HashMap::new())
            .await
            .map_err(|e| ice(&e))?;
    }
    let ident = TableIdent::new(config.namespace.clone(), config.table.clone());
    let mut table = if catalog.table_exists(&ident).await.map_err(|e| ice(&e))? {
        catalog.load_table(&ident).await.map_err(|e| ice(&e))?
    } else {
        let creation = TableCreation::builder()
            .name(config.table.clone())
            .schema(incoming.clone())
            .build();
        catalog
            .create_table(&config.namespace, creation)
            .await
            .map_err(|e| ice(&e))?
    };

    // Additive evolution: new columns are added; anything else must match.
    let mut added = Vec::new();
    {
        let existing = table.metadata().current_schema();
        for field in incoming.as_struct().fields() {
            match existing.field_by_name(&field.name) {
                None => added.push((field.name.clone(), (*field.field_type).clone())),
                Some(current) if types_match(&current.field_type, &field.field_type) => {}
                Some(current) => {
                    return Err(problem(
                        "PLAT-ICE-004",
                        "sink",
                        format!(
                            "column '{}' is {} in the table and {} in this run; the sink adds columns but does not change types",
                            field.name, current.field_type, field.field_type
                        ),
                    ));
                }
            }
        }
    }
    if !added.is_empty() {
        let tx = Transaction::new(&table);
        let mut action = tx.update_schema();
        for (name, kind) in added {
            action = action.add_column(iceberg::transaction::AddColumn::optional(name, kind));
        }
        table = action
            .apply(tx)
            .map_err(|e| ice(&e))?
            .commit(catalog.as_ref())
            .await
            .map_err(|e| ice(&e))?;
    }

    // The writer needs the table's field ids on the Arrow schema, and the
    // table's column order, which may differ from this run's after evolution.
    let schema = table.metadata().current_schema().clone();
    let target = Arc::new(schema_to_arrow_schema(&schema).map_err(|e| ice(&e))?);
    let location = DefaultLocationGenerator::new(table.metadata()).map_err(|e| ice(&e))?;
    let names = DefaultFileNameGenerator::new(prefix.to_owned(), None, DataFileFormat::Parquet);
    let parquet = ParquetWriterBuilder::new(WriterProperties::default(), schema);
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet,
        table.file_io().clone(),
        location,
        names,
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .map_err(|e| ice(&e))?;
    for batch in reader
        .build()
        .map_err(|e| problem("PLAT-ICE-003", "sink", e.to_string()))?
    {
        let batch = batch.map_err(|e| problem("PLAT-ICE-003", "sink", e.to_string()))?;
        writer
            .write(conform(&batch, &target)?)
            .await
            .map_err(|e| ice(&e))?;
    }
    let files = writer.close().await.map_err(|e| ice(&e))?;
    let tx = Transaction::new(&table);
    tx.fast_append()
        .add_data_files(files)
        .apply(tx)
        .map_err(|e| ice(&e))?
        .commit(catalog.as_ref())
        .await
        .map_err(|e| ice(&e))?;
    Ok(())
}

fn types_match(table: &Type, run: &Type) -> bool {
    table == run
}

/// This run's columns laid out in the table's order and with its field ids;
/// a column the run lacks becomes nulls.
fn conform(batch: &Batch58, target: &Arc<arrow_schema_58::Schema>) -> Result<Batch58, Diagnostic> {
    let columns = target
        .fields()
        .iter()
        .map(|field| match batch.column_by_name(field.name()) {
            Some(column) => Ok(column.clone()),
            None => Ok(arrow_array_58::new_null_array(
                field.data_type(),
                batch.num_rows(),
            )),
        })
        .collect::<Result<Vec<_>, Diagnostic>>()?;
    Batch58::try_new(target.clone(), columns)
        .map_err(|e| problem("PLAT-ICE-004", "sink", e.to_string()))
}
