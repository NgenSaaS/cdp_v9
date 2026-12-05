//! Solution templates (E2-3): `pipeline-cli init --solution <name>` writes a
//! starting pipeline for each solution in `templates/`. Each one validates
//! and plans as shipped. Its connection URLs are `secret://` references and
//! its paths are relative, ready to adapt.

use platform_core::Diagnostic;

/// The templates, by solution name.
pub const TEMPLATES: [(&str, &str); 6] = [
    (
        "one-time-ingestion",
        include_str!("../../../templates/one-time-ingestion.yaml"),
    ),
    (
        "scheduled-elt",
        include_str!("../../../templates/scheduled-elt.yaml"),
    ),
    (
        "bi-data-product",
        include_str!("../../../templates/bi-data-product.yaml"),
    ),
    (
        "cdc-realtime",
        include_str!("../../../templates/cdc-realtime.yaml"),
    ),
    (
        "aiml-data-product",
        include_str!("../../../templates/aiml-data-product.yaml"),
    ),
    (
        "data-marketplace",
        include_str!("../../../templates/data-marketplace.yaml"),
    ),
];

/// The template for a solution, with the pipeline's name filled in.
///
/// # Errors
/// Returns a diagnostic for an unknown solution or an invalid name.
pub fn render(solution: &str, name: &str) -> Result<String, Diagnostic> {
    platform_core::Identifier::parse(name)
        .map_err(|_| Diagnostic::invalid("--name", "use letters, digits, '-', '_' or '.'"))?;
    let (_, template) = TEMPLATES
        .iter()
        .find(|(n, _)| *n == solution)
        .ok_or_else(|| {
            let names: Vec<&str> = TEMPLATES.iter().map(|(n, _)| *n).collect();
            Diagnostic::invalid("--solution", format!("choose one of {}", names.join(", ")))
        })?;
    Ok(template.replace("__NAME__", name))
}
