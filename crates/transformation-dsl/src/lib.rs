use platform_core::Diagnostic;
use transformation_ast::{Expression, built_in_functions};
/// Parses the supported typed expression subset: JSON literals, `$field`, binary
/// equality predicates, and registered function calls.
pub fn parse(input: &str) -> Result<Expression, Diagnostic> {
    let s = input.trim();
    if s.is_empty() {
        return Err(Diagnostic::invalid(
            "expression",
            "expression cannot be empty",
        ));
    }
    if let Some(field) = s.strip_suffix(" is not null") {
        return Ok(Expression::NullPredicate {
            expression: Box::new(parse(field)?),
            negated: true,
        });
    }
    if let Some(field) = s.strip_suffix(" is null") {
        return Ok(Expression::NullPredicate {
            expression: Box::new(parse(field)?),
            negated: false,
        });
    }
    if let Some(name) = s.strip_prefix('$') {
        if !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Ok(Expression::FieldRef(name.into()));
        }
        return Err(Diagnostic::invalid(
            "expression",
            "field reference must be $ followed by an identifier",
        ));
    }
    for (symbol, operation) in [("==", "equals"), ("!=", "not_equals")] {
        if let Some((left, right)) = s.split_once(symbol) {
            return Ok(Expression::Binary {
                op: operation.into(),
                left: Box::new(parse(left)?),
                right: Box::new(parse(right)?),
            });
        }
    }
    if let Some((name, rest)) = s.split_once('(') {
        if !rest.ends_with(')') {
            return Err(Diagnostic::invalid(
                "expression",
                "function call is missing closing ')'",
            ));
        }
        let content = &rest[..rest.len() - 1];
        if name.trim() == "cast" {
            let (expression, data_type) = content.split_once(',').ok_or_else(|| {
                Diagnostic::invalid("expression", "cast expects expression and target type")
            })?;
            return Ok(Expression::Cast {
                expression: Box::new(parse(expression)?),
                data_type: data_type.trim().trim_matches('"').into(),
            });
        }
        if !built_in_functions()
            .iter()
            .any(|function| function.name == name.trim())
        {
            return Err(Diagnostic::invalid(
                "expression",
                format!("unknown function '{}'", name.trim()),
            ));
        }
        let arguments = if content.trim().is_empty() {
            vec![]
        } else {
            content
                .split(',')
                .map(parse)
                .collect::<Result<Vec<_>, _>>()?
        };
        return Ok(Expression::FunctionCall {
            name: name.trim().into(),
            arguments,
        });
    }
    serde_json::from_str(s)
        .map(Expression::Literal)
        .map_err(|_| Diagnostic::invalid("expression", "expected $field or JSON literal"))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_field() {
        assert_eq!(
            parse("$email").unwrap(),
            Expression::FieldRef("email".into())
        )
    }
    #[test]
    fn parses_registered_function_and_predicate() {
        assert!(matches!(
            parse("lower($email) == \"a@b.com\"").unwrap(),
            Expression::Binary { .. }
        ));
        assert!(parse("unknown($x)").is_err());
    }
    #[test]
    fn parses_null_predicate_and_cast() {
        assert!(matches!(
            parse("$email is not null").unwrap(),
            Expression::NullPredicate { negated: true, .. }
        ));
        assert!(matches!(
            parse("cast($age, integer)").unwrap(),
            Expression::Cast { .. }
        ));
    }
}
