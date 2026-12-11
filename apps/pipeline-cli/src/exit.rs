//! Stable exit codes (E9-5), so an orchestrator can decide what to do
//! without parsing messages. The first error diagnostic decides the code.
//!
//! | Code | Meaning | Orchestrator action |
//! | --- | --- | --- |
//! | 0 | Succeeded | continue |
//! | 1 | Internal or unclassified failure | alert |
//! | 2 | Command-line usage error | fix the call |
//! | 3 | Invalid pipeline, configuration or secret | fix it; do not retry |
//! | 4 | A source, target or service is unavailable | retry later |
//! | 5 | Data rejected: quality rule, reconciliation or schema drift | fix the data or the rules |
//! | 6 | Another run of this pipeline holds the lease | retry later |
//!
//! The codes are part of the public interface, and new ones are only ever
//! added.

use platform_core::{Diagnostic, DiagnosticKind};

/// Succeeded.
pub const SUCCESS: i32 = 0;
/// Internal or unclassified failure.
pub const INTERNAL: i32 = 1;
/// Command-line usage error (clap's own code).
pub const USAGE: i32 = 2;
/// Invalid pipeline, configuration or secret: retrying will not help.
pub const INVALID: i32 = 3;
/// A source, target or service is unavailable: retry later.
pub const UNAVAILABLE: i32 = 4;
/// Data rejected by a quality rule, reconciliation or schema drift.
pub const DATA_REJECTED: i32 = 5;
/// Another run of this pipeline holds the lease.
pub const BUSY: i32 = 6;

const INVALID_PREFIXES: [&str; 12] = [
    "PLAT-CONFIG-",
    "PLAT-PARAM-",
    "PLAT-VALIDATION-",
    "PLAT-PLAN-",
    "PLAT-EXPR-",
    "PLAT-TYPE-",
    "PLAT-CAPABILITY-",
    "PLAT-BKF-",
    "PLAT-KTL-",
    "PLAT-SECRET-",
    "PLAT-TLS-",
    "PLAT-OBJ-005",
];
const UNAVAILABLE_PREFIXES: [&str; 9] = [
    "PLAT-SRC-",
    "PLAT-PG-",
    "PLAT-MY-",
    "PLAT-MS-",
    "PLAT-ODBC-",
    "PLAT-OBJ-",
    "PLAT-SFTP-",
    "PLAT-SINK-",
    "PLAT-EXT-",
];
const REJECTED_PREFIXES: [&str; 4] = ["PLAT-QUAL-", "PLAT-RECON-", "PLAT-DRIFT-", "PLAT-DATA-"];

/// The exit code for a failed command.
#[must_use]
pub fn code(diagnostics: &[Diagnostic]) -> i32 {
    let Some(first) = diagnostics.iter().find(|d| d.is_error()) else {
        return INTERNAL;
    };
    let code = first.code.as_str();
    let starts = |prefixes: &[&str]| prefixes.iter().any(|p| code.starts_with(p));
    if code == "PLAT-STATE-001" {
        BUSY
    } else if starts(&INVALID_PREFIXES) {
        INVALID
    } else if starts(&REJECTED_PREFIXES) {
        DATA_REJECTED
    } else if starts(&UNAVAILABLE_PREFIXES) {
        UNAVAILABLE
    } else {
        match first.kind {
            DiagnosticKind::Configuration
            | DiagnosticKind::Validation
            | DiagnosticKind::Capability
            | DiagnosticKind::Planning
            | DiagnosticKind::Governance => INVALID,
            DiagnosticKind::Connector => UNAVAILABLE,
            DiagnosticKind::Execution | DiagnosticKind::State => INTERNAL,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(code_text: &str) -> i32 {
        code(&[Diagnostic::invalid("x", "y").with_code(code_text)])
    }

    #[test]
    fn codes_follow_the_failure_class() {
        assert_eq!(failed("PLAT-CONFIG-002"), INVALID);
        assert_eq!(failed("PLAT-SECRET-003"), INVALID);
        assert_eq!(failed("PLAT-PARAM-002"), INVALID);
        assert_eq!(
            failed("PLAT-OBJ-005"),
            INVALID,
            "a build without object storage"
        );
        assert_eq!(failed("PLAT-OBJ-001"), UNAVAILABLE);
        assert_eq!(failed("PLAT-PG-001"), UNAVAILABLE);
        assert_eq!(failed("PLAT-QUAL-001"), DATA_REJECTED);
        assert_eq!(failed("PLAT-DRIFT-001"), DATA_REJECTED);
        assert_eq!(failed("PLAT-STATE-001"), BUSY);
        assert_eq!(code(&[]), INTERNAL);
        let warning = Diagnostic::invalid("x", "y")
            .with_code("PLAT-QUAL-001")
            .warning();
        assert_eq!(
            code(&[
                warning,
                Diagnostic::invalid("a", "b").with_code("PLAT-PG-003")
            ]),
            UNAVAILABLE
        );
    }
}
