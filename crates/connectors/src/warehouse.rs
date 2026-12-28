//! Snowflake, Databricks and `BigQuery` connector descriptors; the runtime is in
//! `warehouse_io` (E38-3).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;

/// One of the three cloud warehouses.
pub struct WarehouseConnector {
    pub identity: &'static str,
    pub label: &'static str,
}

/// The three, for the registry.
pub const WAREHOUSES: [WarehouseConnector; 3] = [
    WarehouseConnector {
        identity: "snowflake",
        label: "the Snowflake SQL API",
    },
    WarehouseConnector {
        identity: "databricks",
        label: "the Databricks SQL Statement Execution API",
    },
    WarehouseConnector {
        identity: "bigquery",
        label: "BigQuery jobs.query",
    },
];

impl Connector for WarehouseConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        ConnectorDescriptor {
            identity: self.identity.into(),
            version: "platform/v1".into(),
            capabilities: vec![
                Capability {
                    name: "read".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        format!("one query or table over {}, read page by page", self.label),
                        "integers, floating numbers and booleans typed; other values as text".into(),
                    ],
                    evidence: vec!["warehouse suite".into()],
                },
                Capability {
                    name: "write".into(),
                    supported: true,
                    parameters: vec![],
                    limitations: vec![
                        "append or upsert on keys; the table must exist; rows are staged and moved in at commit in one statement".into(),
                        "upsert keeps the run's rows in memory to keep the last row of each key".into(),
                    ],
                    evidence: vec!["warehouse suite".into()],
                },
            ],
        }
    }
    fn validate(&self) -> Result<(), Diagnostic> {
        Ok(())
    }
    fn contract(&self) -> ConnectorContract {
        ConnectorContract {
            version: "platform/v1".into(),
            config_schema: format!("{}/v1", self.identity),
            secret_reference_fields: vec!["url".into(), "token".into()],
            lifecycle: vec![
                "validate".into(),
                "connect".into(),
                "read".into(),
                "write".into(),
                "commit".into(),
                "close".into(),
            ],
            schema_discovery: false,
            retry_policy: "caller-managed; a running statement is asked about for up to two minutes".into(),
            state_semantics:
                "the table changes only at commit, in one statement; a run that stops earlier leaves it untouched and drops its staging table"
                    .into(),
            telemetry_events: vec!["connector.connect".into(), "connector.read".into(), "connector.write".into()],
            limitations: vec![
                "a bearer token (Snowflake programmatic access token or key-pair JWT, Databricks token, Google access token); tokens are not refreshed".into(),
                "tested against a local server that speaks each API's shape, not against the live services".into(),
            ],
            conformance_evidence: vec![
                "apps/pipeline-cli/tests/warehouse_connectors.rs::each_warehouse_round_trips_through_its_api".into(),
                "crates/connectors/src/warehouse_io.rs::names_are_checked_and_quoted_per_warehouse".into(),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contracts_pass_shared_verification() {
        for connector in &WAREHOUSES {
            crate::api::verify_connector(connector).unwrap();
        }
    }
}
