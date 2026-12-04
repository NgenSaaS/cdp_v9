//! `docs/reference/connectors.md`, generated from the registry (E5-8) so the
//! limitations page cannot drift from what the connectors declare.
use crate::api::Connector;
use std::fmt::Write as _;

/// The connector reference page.
///
/// # Panics
/// Panics if a built-in connector fails contract verification, which the
/// registry's own tests rule out.
#[must_use]
pub fn page() -> String {
    let registry = crate::builtin_registry().expect("built-in connectors verify");
    let mut out = String::from(
        "# Connectors: capabilities and limitations\n\n\
         This page is generated from the connector registry \
         (`connectors::reference::page`). A test fails when it differs from the code, \
         so update the connector and then this page.\n\n\
         Each connector names its conformance tests. Every database connector runs the \
         shared contract suite (`apps/pipeline-cli/tests/contract.rs`), which covers the \
         round trip, atomic failure, incremental resume, replace and the TLS refusal. \
         A test in `connectors` checks that every named test exists.\n",
    );
    for connector in registry.connectors() {
        section(&mut out, connector.as_ref());
    }
    out
}

fn section(out: &mut String, connector: &dyn Connector) {
    let descriptor = connector.descriptor();
    let contract = connector.contract();
    let _ = write!(
        out,
        "\n## `{}`\n\n| Capability | Supported | Parameters | Limitations |\n| --- | --- | --- | --- |\n",
        descriptor.identity
    );
    for capability in &descriptor.capabilities {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} |",
            capability.name,
            if capability.supported { "yes" } else { "no" },
            dash(&capability.parameters.join(", ")),
            dash(&capability.limitations.join("; ")),
        );
    }
    let secrets = if contract.secret_reference_fields.is_empty() {
        "none".to_owned()
    } else {
        contract
            .secret_reference_fields
            .iter()
            .map(|f| format!("`{f}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let _ = write!(
        out,
        "\n- **Configuration schema:** `{}`; secret references: {secrets}.\n\
         - **State:** {}.\n\
         - **Retries:** {}.\n",
        contract.config_schema, contract.state_semantics, contract.retry_policy
    );
    if !contract.limitations.is_empty() {
        out.push_str("- **Limitations:**\n");
        for limitation in &contract.limitations {
            let _ = writeln!(out, "  - {limitation}");
        }
    }
    out.push_str("- **Conformance tests:**\n");
    for evidence in &contract.conformance_evidence {
        let _ = writeln!(out, "  - `{evidence}`");
    }
}

fn dash(text: &str) -> &str {
    if text.is_empty() { "—" } else { text }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn reference_page_matches_the_registry() {
        let page = page();
        let current = include_str!("../../../docs/reference/connectors.md");
        if current != page {
            if std::env::var("CDP_WRITE_REFERENCE").as_deref() == Ok("1") {
                let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../docs/reference/connectors.md");
                std::fs::write(path, &page).expect("write the page");
            }
            panic!(
                "docs/reference/connectors.md is out of date; rerun this test with \
                 CDP_WRITE_REFERENCE=1 to regenerate it"
            );
        }
    }

    /// Every connector names at least one conformance test, as
    /// `path::test_name`, and every named test exists.
    #[test]
    fn every_connector_names_existing_conformance_tests() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let registry = crate::builtin_registry().expect("registry");
        for connector in registry.connectors() {
            let contract = connector.contract();
            let identity = connector.descriptor().identity;
            assert!(
                !contract.conformance_evidence.is_empty(),
                "{identity} names no conformance test"
            );
            for evidence in &contract.conformance_evidence {
                let (path, test) = evidence
                    .split_once("::")
                    .unwrap_or_else(|| panic!("{identity}: '{evidence}' is not path::test"));
                let source = std::fs::read_to_string(root.join(path))
                    .unwrap_or_else(|_| panic!("{identity}: {path} does not exist"));
                assert!(
                    source.contains(&format!("fn {test}(")),
                    "{identity}: {path} has no test {test}"
                );
            }
        }
    }
}
