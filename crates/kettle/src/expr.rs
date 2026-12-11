//! Kettle values, masks and filter conditions as CDP expressions.

use crate::xml::{flag, list, text};
use roxmltree::Node;

const KEYWORDS: [&str; 18] = [
    "and", "or", "not", "in", "is", "null", "true", "false", "like", "between", "case", "when",
    "then", "else", "end", "cast", "try_cast", "as",
];

/// A column reference: plain when it is a simple name, otherwise backticked.
pub(crate) fn ident(name: &str) -> String {
    let simple = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !KEYWORDS.contains(&name.to_ascii_lowercase().as_str());
    if simple {
        name.to_owned()
    } else {
        format!("`{}`", name.replace('`', ""))
    }
}

/// A text literal.
pub(crate) fn string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn is_number(value: &str) -> bool {
    !value.is_empty() && value.parse::<f64>().is_ok_and(f64::is_finite)
}

/// A literal of a Kettle type, written as Kettle stores it.
pub(crate) fn literal(kettle_type: &str, value: &str, mask: &str) -> Result<String, String> {
    match kettle_type {
        "Integer" | "Number" | "BigNumber" => {
            let plain = value.trim();
            if is_number(plain) {
                Ok(plain.to_owned())
            } else {
                Err(format!("'{value}' is not a number"))
            }
        }
        "Boolean" => Ok(if matches!(
            value.to_ascii_uppercase().as_str(),
            "Y" | "YES" | "TRUE" | "1"
        ) {
            "true"
        } else {
            "false"
        }
        .to_owned()),
        "Date" | "Timestamp" => {
            let mask = if mask.is_empty() {
                "yyyy/MM/dd HH:mm:ss.SSS"
            } else {
                mask
            };
            let (format, _) = date_format(mask)?;
            Ok(format!(
                "to_timestamp({}, {})",
                string(value),
                string(&format)
            ))
        }
        _ => Ok(string(value)),
    }
}

/// A Java `SimpleDateFormat` pattern as a strftime format, and whether it
/// has a time part.
pub(crate) fn date_format(mask: &str) -> Result<(String, bool), String> {
    let chars: Vec<char> = mask.chars().collect();
    let mut out = String::new();
    let mut time = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '\'' {
            let end = chars[i + 1..]
                .iter()
                .position(|&q| q == '\'')
                .map_or(chars.len(), |p| i + 1 + p);
            let quoted: String = chars[i + 1..end].iter().collect();
            out.push_str(&if quoted.is_empty() {
                "'".into()
            } else {
                quoted.replace('%', "%%")
            });
            i = end + 1;
            continue;
        }
        let run = chars[i..].iter().take_while(|&&x| x == c).count();
        i += run;
        if !c.is_ascii_alphabetic() {
            for _ in 0..run {
                if c == '%' {
                    out.push_str("%%");
                } else {
                    out.push(c);
                }
            }
            continue;
        }
        time |= matches!(c, 'H' | 'h' | 'k' | 'K' | 'm' | 's' | 'S' | 'a');
        out.push_str(match (c, run) {
            ('y', 2) => "%y",
            ('y', _) => "%Y",
            ('M', 1 | 2) => "%m",
            ('M', 3) => "%b",
            ('M', _) => "%B",
            ('d', _) => "%d",
            ('H', _) => "%H",
            ('h', _) => "%I",
            ('m', _) => "%M",
            ('s', _) => "%S",
            ('S', 3) => "%3f",
            ('S', 6) => "%6f",
            ('a', _) => "%p",
            ('E', 1..=3) => "%a",
            ('E', _) => "%A",
            ('Z' | 'X', _) => "%z",
            _ => {
                return Err(format!(
                    "date mask '{mask}' uses '{c}', which has no equivalent"
                ));
            }
        });
    }
    Ok((out, time))
}

/// Whether a mask formats dates rather than numbers.
pub(crate) fn is_date_mask(mask: &str) -> bool {
    mask.chars()
        .any(|c| matches!(c, 'y' | 'M' | 'd' | 'H' | 'h' | 'm' | 's'))
}

/// How a Kettle field becomes the Kettle type it declares. `from_text` is set
/// for file inputs, whose columns arrive as text. `None` means no change.
pub(crate) fn convert(
    field: &str,
    kettle_type: &str,
    mask: &str,
    length: i64,
    precision: i64,
    from_text: bool,
) -> Result<Option<String>, String> {
    let f = ident(field);
    let number_mask = !mask.is_empty() && !is_date_mask(mask);
    if number_mask && mask.contains(',') && from_text {
        return Err(format!(
            "number mask '{mask}' groups digits; strip them before casting"
        ));
    }
    Ok(Some(match kettle_type {
        "" | "-" | "None" => return Ok(None),
        "String" if from_text => return Ok(None),
        "String" if is_date_mask(mask) => {
            format!("format_date({f}, {})", string(&date_format(mask)?.0))
        }
        "String" => format!("cast({f} as string)"),
        "Integer" => format!("cast({f} as integer)"),
        "Number" => format!("cast({f} as float)"),
        "BigNumber" => {
            let p = if (1..=38).contains(&length) {
                length
            } else {
                38
            };
            let s = if (0..=p).contains(&precision) {
                precision
            } else {
                10.min(p)
            };
            format!("cast({f} as decimal({p},{s}))")
        }
        "Date" | "Timestamp" if is_date_mask(mask) => {
            let (format, time) = date_format(mask)?;
            let function = if time || kettle_type == "Timestamp" {
                "to_timestamp"
            } else {
                "to_date"
            };
            format!("{function}({f}, {})", string(&format))
        }
        "Date" | "Timestamp" => format!("cast({f} as timestamp)"),
        "Boolean" => format!("cast({f} as boolean)"),
        other => return Err(format!("Kettle type {other} has no CDP equivalent")),
    }))
}

/// A `FilterRows` condition; `None` when it accepts every row.
pub(crate) fn condition(node: Node<'_, '_>) -> Result<Option<String>, String> {
    let negate = flag(node, "negate");
    let parts = list(node, "conditions/condition");
    let expression = if parts.is_empty() {
        leaf(node)?
    } else {
        let mut combined: Option<String> = None;
        for part in parts {
            let Some(next) = condition(part)? else {
                continue;
            };
            let operator = text(part, "operator").to_ascii_uppercase();
            combined = Some(match (combined, operator.as_str()) {
                (None, "AND NOT" | "OR NOT") => format!("not ({next})"),
                (None, _) => format!("({next})"),
                (Some(left), "OR") => format!("({left} or ({next}))"),
                (Some(left), "AND NOT") => format!("({left} and not ({next}))"),
                (Some(left), "OR NOT") => format!("({left} or not ({next}))"),
                (Some(_), "XOR") => return Err("XOR conditions have no equivalent".into()),
                (Some(left), _) => format!("({left} and ({next}))"),
            });
        }
        combined
    };
    Ok(expression.map(|e| if negate { format!("not ({e})") } else { e }))
}

fn leaf(node: Node<'_, '_>) -> Result<Option<String>, String> {
    let left = text(node, "leftvalue");
    let function = text(node, "function").to_ascii_uppercase();
    if left.is_empty() || function == "TRUE" {
        return Ok(None);
    }
    let l = ident(&left);
    let field = text(node, "rightvalue");
    let value = crate::xml::find(node, "value");
    let right = || -> Result<String, String> {
        if !field.is_empty() {
            return Ok(ident(&field));
        }
        let v = value.ok_or("the condition has no value")?;
        if flag(v, "isnull") {
            return Ok("null".into());
        }
        literal(
            &text(v, "type"),
            &crate::xml::raw(v, "text"),
            &text(v, "mask"),
        )
    };
    Ok(Some(match function.as_str() {
        "=" | "<>" | "<" | "<=" | ">" | ">=" => format!("{l} {function} {}", right()?),
        "IS NULL" => format!("{l} is null"),
        "IS NOT NULL" => format!("{l} is not null"),
        "LIKE" => format!("{l} like {}", right()?),
        "CONTAINS" => format!("contains({l}, {})", right()?),
        "STARTS WITH" => format!("starts_with({l}, {})", right()?),
        "ENDS WITH" => format!("ends_with({l}, {})", right()?),
        "REGEXP" => {
            let pattern = if field.is_empty() {
                let v = value.ok_or("the condition has no value")?;
                string(&format!("^(?:{})$", crate::xml::raw(v, "text")))
            } else {
                format!("concat('^(?:', {}, ')$')", ident(&field))
            };
            format!("regexp_like({l}, {pattern})")
        }
        "IN LIST" => {
            let v = value
                .filter(|_| field.is_empty())
                .ok_or("IN LIST needs a constant list")?;
            let items: Vec<String> = crate::xml::raw(v, "text")
                .split(';')
                .map(|item| string(item.trim()))
                .collect();
            format!("{l} in ({})", items.join(", "))
        }
        other => return Err(format!("condition function '{other}' has no equivalent")),
    }))
}

/// Whether text uses Kettle variables, other than the internal directories
/// the converter resolves.
pub(crate) fn variables(value: &str) -> Vec<String> {
    let mut out = Vec::new();
    for (open, close) in [("${", "}"), ("%%", "%%")] {
        let mut rest = value;
        while let Some(start) = rest.find(open) {
            let after = &rest[start + open.len()..];
            let Some(end) = after.find(close) else {
                break;
            };
            out.push(after[..end].to_owned());
            rest = &after[end + close.len()..];
        }
    }
    out
}

/// Kettle variables written `${NAME}` whose names can be CDP run
/// parameters (letters, digits and underscores), in order, without repeats.
pub(crate) fn parameter_variables(value: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut rest = value;
    while let Some(start) = rest.find("${") {
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            break;
        };
        let name = &after[..end];
        if is_parameter_name(name) && !out.iter().any(|n| n == name) {
            out.push(name.to_owned());
        }
        rest = &after[end + 1..];
    }
    out
}

pub(crate) fn is_parameter_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A Kettle file mask (a regular expression) as a glob, where it is one.
pub(crate) fn mask_to_glob(regex: &str) -> Result<String, String> {
    let body = regex.trim_start_matches('^').trim_end_matches('$');
    let mut out = String::new();
    let mut chars = body.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '.' if chars.peek() == Some(&'*') => {
                chars.next();
                out.push('*');
            }
            '.' if chars.peek() == Some(&'+') => {
                chars.next();
                out.push_str("?*");
            }
            '.' => out.push('?'),
            '\\' => match chars.next() {
                Some(next) if !next.is_ascii_alphanumeric() => out.push(next),
                _ => return Err(format!("file mask '{regex}' is not a simple wildcard")),
            },
            '[' | ']' | '(' | ')' | '{' | '}' | '|' | '+' | '^' | '$' | '?' | '*' => {
                return Err(format!("file mask '{regex}' is not a simple wildcard"));
            }
            other => out.push(other),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idents_and_literals() {
        assert_eq!(ident("amount"), "amount");
        assert_eq!(ident("first name"), "`first name`");
        assert_eq!(ident("end"), "`end`");
        assert_eq!(string("it's"), "'it''s'");
        assert_eq!(literal("Integer", " 42 ", "").unwrap(), "42");
        assert!(literal("Integer", "x", "").is_err());
        assert_eq!(literal("Boolean", "Y", "").unwrap(), "true");
    }

    #[test]
    fn java_masks() {
        assert_eq!(
            date_format("yyyy-MM-dd").unwrap(),
            ("%Y-%m-%d".into(), false)
        );
        assert_eq!(
            date_format("dd/MM/yyyy HH:mm:ss.SSS").unwrap(),
            ("%d/%m/%Y %H:%M:%S.%3f".into(), true)
        );
        assert_eq!(date_format("yyyyMMdd'T'HHmm").unwrap().0, "%Y%m%dT%H%M");
        assert!(date_format("yyyy-ww").is_err());
    }

    #[test]
    fn globs_and_variables() {
        assert_eq!(mask_to_glob(".*\\.csv").unwrap(), "*.csv");
        assert_eq!(mask_to_glob("^sales_.*\\.txt$").unwrap(), "sales_*.txt");
        assert!(mask_to_glob("(a|b)\\.csv").is_err());
        assert_eq!(variables("${A}/x/%%B%%"), ["A", "B"]);
        assert_eq!(
            parameter_variables("${A}/${Internal.X}/${A}/${_b2}/%%C%%"),
            ["A", "_b2"]
        );
    }

    #[test]
    fn conditions_combine_left_to_right() {
        let xml = r"<condition><negate>N</negate><conditions>
            <condition><negate>N</negate><leftvalue>status</leftvalue><function>=</function>
              <value><type>String</type><text>ACTIVE</text><isnull>N</isnull></value></condition>
            <condition><negate>N</negate><operator>OR</operator><leftvalue>vip</leftvalue><function>IS NOT NULL</function></condition>
            <condition><negate>Y</negate><operator>AND</operator><leftvalue>amount</leftvalue><function>&gt;=</function>
              <value><type>Integer</type><text>50</text><isnull>N</isnull></value></condition>
            <condition><negate>N</negate><operator>AND</operator><leftvalue>country</leftvalue><function>IN LIST</function>
              <value><type>String</type><text>IN;LK</text><isnull>N</isnull></value></condition>
          </conditions></condition>";
        let doc = roxmltree::Document::parse(xml).unwrap();
        assert_eq!(
            condition(doc.root_element()).unwrap().unwrap(),
            "((((status = 'ACTIVE') or (vip is not null)) and (not (amount >= 50))) and (country in ('IN', 'LK')))"
        );
    }
}
