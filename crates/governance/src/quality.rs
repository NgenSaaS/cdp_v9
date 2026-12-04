use data_batch::rows::Row;
use platform_core::Diagnostic;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Rule {
    Required {
        field: String,
    },
    Unique {
        field: String,
    },
    Equals {
        field: String,
        value: serde_json::Value,
    },
    Range {
        field: String,
        min: Option<f64>,
        max: Option<f64>,
    },
    ReferentialIntegrity {
        field: String,
        allowed_values: Vec<serde_json::Value>,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Policy {
    Warn,
    Fail,
    Quarantine,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleResult {
    pub rule: String,
    pub passed: usize,
    pub failed: usize,
    /// Row positions are safe evidence: values remain in the protected dataset.
    pub failed_row_indices: Vec<usize>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QualityOutcome {
    Passed,
    Warn,
    Failed,
    Quarantine,
}
pub fn validate_rule(rule: &Rule) -> Result<(), Diagnostic> {
    let field = match rule {
        Rule::Required { field }
        | Rule::Unique { field }
        | Rule::Equals { field, .. }
        | Rule::Range { field, .. }
        | Rule::ReferentialIntegrity { field, .. } => field,
    };
    if field.trim().is_empty() {
        return Err(Diagnostic::invalid(
            "quality.rule.field",
            "field is required",
        ));
    }
    if let Rule::Range {
        min: Some(min),
        max: Some(max),
        ..
    } = rule
        && min > max
    {
        return Err(Diagnostic::invalid(
            "quality.rule.range",
            "min must not exceed max",
        ));
    }
    if let Rule::ReferentialIntegrity { allowed_values, .. } = rule
        && allowed_values.is_empty()
    {
        return Err(Diagnostic::invalid(
            "quality.rule.referential_integrity",
            "allowed values must not be empty",
        ));
    }
    Ok(())
}

pub fn evaluate(rows: &[Row], rule: &Rule) -> RuleResult {
    let failed_row_indices: Vec<usize> = match rule {
        Rule::Required { field } => rows
            .iter()
            .enumerate()
            .filter_map(|(index, row)| {
                row.get(field)
                    .is_none_or(serde_json::Value::is_null)
                    .then_some(index)
            })
            .collect(),
        Rule::Unique { field } => {
            let mut seen = std::collections::BTreeSet::new();
            rows.iter()
                .enumerate()
                .filter_map(|(index, row)| {
                    let value = row
                        .get(field)
                        .map(serde_json::to_string)
                        .transpose()
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| "<missing>".into());
                    (!seen.insert(value)).then_some(index)
                })
                .collect()
        }
        Rule::Equals { field, value } => rows
            .iter()
            .enumerate()
            .filter_map(|(index, row)| (row.get(field) != Some(value)).then_some(index))
            .collect(),
        Rule::Range { field, min, max } => rows
            .iter()
            .enumerate()
            .filter_map(|(index, row)| {
                let Some(value) = row.get(field).and_then(serde_json::Value::as_f64) else {
                    return Some(index);
                };
                (min.is_some_and(|bound| value < bound) || max.is_some_and(|bound| value > bound))
                    .then_some(index)
            })
            .collect(),
        Rule::ReferentialIntegrity {
            field,
            allowed_values,
        } => rows
            .iter()
            .enumerate()
            .filter_map(|(index, row)| {
                (!row
                    .get(field)
                    .is_some_and(|value| allowed_values.contains(value)))
                .then_some(index)
            })
            .collect(),
    };
    RuleResult {
        rule: format!("{rule:?}"),
        passed: rows.len() - failed_row_indices.len(),
        failed: failed_row_indices.len(),
        failed_row_indices,
    }
}

#[must_use]
pub fn apply_policy(result: &RuleResult, policy: Policy) -> QualityOutcome {
    if result.failed == 0 {
        QualityOutcome::Passed
    } else {
        match policy {
            Policy::Warn => QualityOutcome::Warn,
            Policy::Fail => QualityOutcome::Failed,
            Policy::Quarantine => QualityOutcome::Quarantine,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn detects_duplicates() {
        let rows = vec![
            Row::from([("id".into(), 1.into())]),
            Row::from([("id".into(), 1.into())]),
        ];
        assert_eq!(
            evaluate(&rows, &Rule::Unique { field: "id".into() }).failed,
            1
        )
    }
    #[test]
    fn evaluates_ranges_and_policy_outcomes() {
        let rows = vec![
            Row::from([("score".into(), 10.into())]),
            Row::from([("score".into(), 101.into())]),
            Row::from([("score".into(), "invalid".into())]),
        ];
        let result = evaluate(
            &rows,
            &Rule::Range {
                field: "score".into(),
                min: Some(0.0),
                max: Some(100.0),
            },
        );
        assert_eq!(result.failed, 2);
        assert_eq!(apply_policy(&result, Policy::Warn), QualityOutcome::Warn);
        assert_eq!(
            apply_policy(&result, Policy::Quarantine),
            QualityOutcome::Quarantine
        );
    }
    #[test]
    fn referential_integrity_returns_safe_row_indices_and_validates_definition() {
        let rows = vec![
            Row::from([("country".into(), "IN".into())]),
            Row::from([("country".into(), "ZZ".into())]),
            Row::from([("country".into(), "US".into())]),
        ];
        let rule = Rule::ReferentialIntegrity {
            field: "country".into(),
            allowed_values: vec!["IN".into(), "US".into()],
        };
        let result = evaluate(&rows, &rule);
        assert_eq!(result.failed, 1);
        assert_eq!(result.failed_row_indices, vec![1]);
        assert_eq!(apply_policy(&result, Policy::Fail), QualityOutcome::Failed);
        assert!(validate_rule(&rule).is_ok());
        assert!(
            validate_rule(&Rule::ReferentialIntegrity {
                field: String::new(),
                allowed_values: vec![],
            })
            .is_err()
        );
    }
    #[test]
    fn rejects_reversed_range_boundaries() {
        assert!(
            validate_rule(&Rule::Range {
                field: "score".into(),
                min: Some(10.0),
                max: Some(1.0),
            })
            .is_err()
        );
    }
}
