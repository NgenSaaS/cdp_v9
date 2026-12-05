//! The Calculator step as `derive` steps.

use crate::expr::{ident, literal};
use crate::ktr::Step;
use crate::steps::{Out, derive};
use crate::xml::{flag, list, raw, text};
use crate::{V, s};

/// One calculation as an expression over fields `a`, `b` and `c`.
fn expression(
    kind: &str,
    a: &str,
    b: &str,
    c: &str,
    value_type: &str,
    constant: &str,
) -> Out<String> {
    let (a, b, c) = (ident(a), ident(b), ident(c));
    Ok(match kind {
        "CONSTANT" => literal(value_type, constant, "")?,
        "COPY_FIELD" | "COPY_OF_FIELD" => a,
        "ADD" if value_type == "String" => format!("{a} || {b}"),
        "ADD" => format!("{a} + {b}"),
        "ADD3" => format!("{a} + {b} + {c}"),
        "SUBTRACT" => format!("{a} - {b}"),
        "MULTIPLY" => format!("{a} * {b}"),
        "DIVIDE" => format!("{a} / {b}"),
        "SQUARE" => format!("{a} * {a}"),
        "SQUARE_ROOT" => format!("sqrt({a})"),
        "PERCENT_1" => format!("100 * {a} / {b}"),
        "PERCENT_2" => format!("{a} - ({a} * {b} / 100)"),
        "PERCENT_3" => format!("{a} + ({a} * {b} / 100)"),
        "COMBINATION_1" => format!("{a} + {b} * {c}"),
        "COMBINATION_2" => format!("sqrt({a} * {a} + {b} * {b})"),
        "ROUND_1" | "ROUND_STD_1" => format!("round({a})"),
        "ROUND_2" | "ROUND_STD_2" => format!("round({a}, {b})"),
        "NVL" => format!("coalesce({a}, {b})"),
        "ADD_DAYS" => format!("{a} + cast({b} as integer)"),
        "YEAR_OF_DATE" => format!("year({a})"),
        "MONTH_OF_DATE" => format!("month({a})"),
        "DAY_OF_MONTH" => format!("day({a})"),
        "ABS" => format!("abs({a})"),
        "UPPER_CASE" => format!("upper({a})"),
        "LOWER_CASE" => format!("lower({a})"),
        "INITCAP" => format!("initcap({a})"),
        "STRING_LEN" => format!("length({a})"),
        "MD5" => format!("md5({a})"),
        other => return Err(format!("calculation {other} is not supported")),
    })
}

/// The calculations, grouped into `derive` steps so that a calculation that
/// reads an earlier result of the same step comes after it.
pub(crate) fn calculator(step: &Step) -> Out<Vec<V>> {
    let mut steps = Vec::new();
    let mut group: Vec<(String, V)> = Vec::new();
    for calculation in list(step.node, "calculation") {
        let name = text(calculation, "field_name");
        if flag(calculation, "remove") {
            return Err(format!(
                "'{name}' is a temporary field; CDP keeps it, so drop it before the sink"
            ));
        }
        let kind = text(calculation, "calc_type");
        let (a, b, c) = (
            text(calculation, "field_a"),
            text(calculation, "field_b"),
            text(calculation, "field_c"),
        );
        let value_type = text(calculation, "value_type");
        let mut e = expression(&kind, &a, &b, &c, &value_type, &raw(calculation, "field_a"))
            .map_err(|e| format!("'{name}': {e}"))?;
        if value_type == "Integer"
            && matches!(
                kind.as_str(),
                "DIVIDE" | "SQUARE_ROOT" | "PERCENT_1" | "PERCENT_2" | "PERCENT_3"
            )
        {
            e = format!("cast({e} as integer)");
        }
        let reads_group = [&a, &b, &c]
            .iter()
            .any(|f| !f.is_empty() && group.iter().any(|(n, _)| n == *f));
        if reads_group || group.iter().any(|(n, _)| *n == name) {
            steps.extend(derive(std::mem::take(&mut group)));
        }
        group.push((name, s(e)));
    }
    steps.extend(derive(group));
    if steps.is_empty() {
        return Err("no calculations".into());
    }
    Ok(steps)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expressions() {
        assert_eq!(
            expression("MULTIPLY", "qty", "unit price", "", "Number", "").unwrap(),
            "qty * `unit price`"
        );
        assert_eq!(
            expression("ADD", "a", "b", "", "String", "").unwrap(),
            "a || b"
        );
        assert_eq!(
            expression("CONSTANT", "", "", "", "Integer", "7").unwrap(),
            "7"
        );
        assert!(expression("WEEK_OF_YEAR", "d", "", "", "", "").is_err());
    }
}
