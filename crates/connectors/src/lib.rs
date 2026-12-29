//! Connector contract, registry and built-in connector declarations.
pub mod api;
pub mod api_io;
pub mod api_source;
pub mod change_rows;
pub mod cloud_secrets;
pub mod csv;
pub mod csv_sink;
pub mod dataset;
pub mod debezium;
pub mod delta;
pub mod evolve;
pub mod extensions;
pub mod file_connectors;
pub mod files;
pub mod formats;
pub mod http;
pub mod iceberg;
#[cfg(feature = "iceberg")]
pub mod iceberg_io;
pub mod json;
pub mod kafka;
#[cfg(feature = "kafka")]
pub mod kafka_io;
pub mod mysql;
pub mod mysql_cdc;
pub mod mysql_io;
pub mod nats;
#[cfg(feature = "nats")]
pub mod nats_io;
#[cfg(feature = "object-store")]
pub mod object_io;
pub mod odbc;
#[cfg(feature = "odbc")]
pub mod odbc_io;
pub mod parquet;
pub mod pg;
pub mod postgres;
pub mod postgres_cdc;
pub mod reference;
pub mod registry;
pub mod secret_store;
pub mod secrets;
pub mod sftp;
pub mod sftp_io;
pub mod sqlserver;
pub mod sqlserver_cdc;
pub mod sqlserver_io;
pub mod vault_ops;
pub mod warehouse;
pub mod warehouse_io;

use platform_core::Diagnostic;
use std::sync::Arc;

/// A registry holding every built-in connector, each verified against the contract.
///
/// # Errors
/// Returns a diagnostic if a built-in connector fails contract verification.
pub fn builtin_registry() -> Result<registry::ConnectorRegistry, Diagnostic> {
    let mut registry = registry::ConnectorRegistry::default();
    registry.register(Arc::new(csv::CsvConnector))?;
    registry.register(Arc::new(json::JsonConnector))?;
    registry.register(Arc::new(postgres::PostgresConnector))?;
    registry.register(Arc::new(postgres_cdc::PostgresCdcConnector))?;
    registry.register(Arc::new(mysql_cdc::MySqlCdcConnector))?;
    registry.register(Arc::new(sqlserver_cdc::SqlServerCdcConnector))?;
    for warehouse in warehouse::WAREHOUSES {
        registry.register(Arc::new(warehouse))?;
    }
    registry.register(Arc::new(mysql::MySqlConnector))?;
    registry.register(Arc::new(sqlserver::SqlServerConnector))?;
    registry.register(Arc::new(iceberg::IcebergConnector))?;
    registry.register(Arc::new(nats::NatsConnector))?;
    registry.register(Arc::new(kafka::KafkaConnector))?;
    registry.register(Arc::new(odbc::OdbcConnector))?;
    registry.register(Arc::new(sftp::SftpConnector))?;
    registry.register(Arc::new(api_source::ApiConnector))?;
    registry.register(Arc::new(parquet::ParquetConnector))?;
    registry.register(Arc::new(delta::DeltaConnector))?;
    registry.register(Arc::new(file_connectors::ExcelConnector))?;
    registry.register(Arc::new(file_connectors::FixedWidthConnector))?;
    Ok(registry)
}
