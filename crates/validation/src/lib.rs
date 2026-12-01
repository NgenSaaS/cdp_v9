use pipeline_model::Pipeline;
use platform_core::{Diagnostic, DiagnosticKind, DiagnosticSeverity};
pub fn validate_pipeline(p: &Pipeline) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    if !p.is_v1() {
        out.push(Diagnostic {
            kind: DiagnosticKind::Configuration,
            severity: DiagnosticSeverity::Error,
            code: "PLAT-CONFIG-001".into(),
            message: "expected apiVersion platform/v1 and kind Pipeline".into(),
            path: None,
            remediation: Some("set apiVersion to platform/v1 and kind to Pipeline".into()),
        });
    }
    for (path, e) in [("spec.source", &p.spec.source), ("spec.sink", &p.spec.sink)] {
        if e.connector.trim().is_empty() {
            out.push(
                Diagnostic::invalid(format!("{path}.connector"), "connector is required")
                    .with_remediation("choose a supported connector and provide its configuration"),
            );
        }
    }
    if !matches!(p.spec.source.connector.as_str(), "csv" | "json") {
        out.push(Diagnostic::invalid(
            "spec.source.connector",
            "lean runtime supports csv or json sources",
        ));
    }
    if p.spec.sink.connector != "postgresql" {
        out.push(Diagnostic::invalid(
            "spec.sink.connector",
            "lean runtime supports the postgresql sink",
        ));
    }
    for (index, transformation) in p.spec.transformations.iter().enumerate() {
        if !matches!(
            transformation.kind.as_str(),
            "filter" | "project" | "cast" | "deduplicate" | "sort"
        ) {
            out.push(Diagnostic::invalid(
                format!("spec.transformations[{index}].type"),
                "lean runtime supports filter, project, cast, deduplicate, and sort",
            ));
        }
        let predicate_field =
            pipeline_model::Pipeline::transformation_argument(transformation, "predicate")
                .and_then(|value| value.get("field"));
        if transformation.kind == "filter"
            && pipeline_model::Pipeline::transformation_argument(transformation, "field")
                .or(predicate_field)
                .is_none()
        {
            out.push(Diagnostic::invalid(
                format!("spec.transformations[{index}].field"),
                "filter requires field",
            ));
        }
    }
    out
}
#[cfg(test)]
mod tests {
    use super::*;
    use pipeline_model::*;
    use platform_core::Identifier;
    #[test]
    fn reports_version_error() {
        let p = Pipeline {
            api_version: "v0".into(),
            kind: "Pipeline".into(),
            metadata: Metadata {
                name: Identifier::parse("x").unwrap(),
                labels: Default::default(),
            },
            spec: PipelineSpec {
                profile: Profile::Lean,
                source: Endpoint {
                    connector: "csv".into(),
                    config: Default::default(),
                    secret: None,
                },
                transformations: vec![],
                sink: Endpoint {
                    connector: "postgresql".into(),
                    config: Default::default(),
                    secret: None,
                },
            },
        };
        assert_eq!(validate_pipeline(&p).len(), 1)
    }
}
