//! Descriptors for the Excel and fixed-width file sources (E5-5).
use crate::api::{Capability, Connector, ConnectorContract, ConnectorDescriptor};
use platform_core::Diagnostic;

fn read_only(identity: &str, limitation: &str) -> ConnectorDescriptor {
    ConnectorDescriptor {
        identity: identity.into(),
        version: "platform/v1".into(),
        capabilities: vec![Capability {
            name: "read".into(),
            supported: true,
            parameters: vec![],
            limitations: vec![limitation.into()],
            evidence: vec![format!("{identity} reader tests")],
        }],
    }
}

fn contract(identity: &str, limitations: Vec<String>, evidence: &[&str]) -> ConnectorContract {
    ConnectorContract {
        version: "platform/v1".into(),
        config_schema: format!("{identity}/v1"),
        secret_reference_fields: vec![],
        lifecycle: vec!["validate".into(), "read".into(), "close".into()],
        schema_discovery: true,
        retry_policy: "caller-managed; local file reads are not retried".into(),
        state_semantics: "stateless batch file reader; files can be archived after a committed run"
            .into(),
        telemetry_events: vec!["connector.read".into()],
        limitations,
        conformance_evidence: evidence.iter().map(|e| (*e).to_owned()).collect(),
    }
}

pub struct ExcelConnector;
impl Connector for ExcelConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        read_only(
            "excel",
            "one sheet per source; whole sheet read into memory",
        )
    }
    fn validate(&self) -> Result<(), Diagnostic> {
        Ok(())
    }
    fn contract(&self) -> ConnectorContract {
        contract(
            "excel",
            vec![
                "xlsx, xlsm, xls and ods; formulas arrive as their cached values; columns are text"
                    .into(),
            ],
            &[
                "crates/connectors/tests/excel.rs::reads_a_named_sheet_with_typed_cells_as_text",
                "apps/pipeline-cli/tests/file_feeds.rs::excel_to_parquet_and_fixed_width_to_postgres",
            ],
        )
    }
}

pub struct FixedWidthConnector;
impl Connector for FixedWidthConnector {
    fn descriptor(&self) -> ConnectorDescriptor {
        read_only("fixed_width", "UTF-8 text; positions count characters")
    }
    fn validate(&self) -> Result<(), Diagnostic> {
        Ok(())
    }
    fn contract(&self) -> ConnectorContract {
        contract(
            "fixed_width",
            vec!["UTF-8 only; columns are text".into()],
            &[
                "crates/connectors/src/formats.rs::fixed_width_layouts_trim_and_malformed_lines",
                "apps/pipeline-cli/tests/file_feeds.rs::excel_to_parquet_and_fixed_width_to_postgres",
            ],
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_contracts_pass_shared_verification() {
        for connector in [&ExcelConnector as &dyn Connector, &FixedWidthConnector] {
            if let Err(e) = crate::api::verify_connector(connector) {
                panic!("{e}");
            }
        }
    }
}
