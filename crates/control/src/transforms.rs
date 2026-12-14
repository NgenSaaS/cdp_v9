//! Transforms in a mapping (E20-2): a source column may be cleaned or built
//! from several columns before it becomes a customer attribute.
//!
//! A mapping entry is a plain column name (as before) or a small expression
//! over columns: `trim(email)`, `lower(trim(email))`,
//! `concat_ws(' ', first_name, last_name)`, `coalesce(nullif(trim(country), ''), 'US')`,
//! `replace(price, ',', '')`, `left(postcode, 3)`.
//!
//! Only these functions exist: `trim`, `lower`, `upper`, `replace`, `left`,
//! `right`, `concat_ws`, `coalesce` and `nullif`. Each is also a function of
//! the transformation engine, with the same meaning for nulls, so the same
//! expression runs in the ingestion pipeline and in the mapping preview, and
//! a test runs both on the same rows to keep them equal. Text literals are in
//! single quotes (`''` for a quote); numbers are whole numbers.
/// The longest entry, in characters.
const MAX_LEN: usize = 500;
/// The deepest nesting of calls.
const MAX_DEPTH: usize = 8;

/// A parsed mapping entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Column(String),
    Text(String),
    Int(usize),
    Call(Func, Vec<Expr>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Func {
    Trim,
    Lower,
    Upper,
    Replace,
    Left,
    Right,
    ConcatWs,
    Coalesce,
    NullIf,
}

impl Func {
    fn named(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "trim" => Self::Trim,
            "lower" => Self::Lower,
            "upper" => Self::Upper,
            "replace" => Self::Replace,
            "left" => Self::Left,
            "right" => Self::Right,
            "concat_ws" => Self::ConcatWs,
            "coalesce" => Self::Coalesce,
            "nullif" => Self::NullIf,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Trim => "trim",
            Self::Lower => "lower",
            Self::Upper => "upper",
            Self::Replace => "replace",
            Self::Left => "left",
            Self::Right => "right",
            Self::ConcatWs => "concat_ws",
            Self::Coalesce => "coalesce",
            Self::NullIf => "nullif",
        }
    }

    /// `(fewest, most)` arguments.
    fn arity(self) -> (usize, usize) {
        match self {
            Self::Trim | Self::Lower | Self::Upper => (1, 1),
            Self::Left | Self::Right | Self::NullIf => (2, 2),
            Self::Replace => (3, 3),
            Self::ConcatWs | Self::Coalesce => (2, 16),
        }
    }
}

fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !s.starts_with(|c: char| c.is_ascii_digit())
}

struct Parser<'a> {
    chars: std::iter::Peekable<std::str::Chars<'a>>,
}

impl Parser<'_> {
    fn skip(&mut self) {
        while self.chars.peek().is_some_and(|c| c.is_whitespace()) {
            self.chars.next();
        }
    }

    fn expr(&mut self, depth: usize) -> Result<Expr, String> {
        if depth > MAX_DEPTH {
            return Err(format!("nested more than {MAX_DEPTH} deep"));
        }
        self.skip();
        match self.chars.peek().copied() {
            Some('\'') => {
                self.chars.next();
                let mut text = String::new();
                loop {
                    match self.chars.next() {
                        Some('\'') if self.chars.peek() == Some(&'\'') => {
                            self.chars.next();
                            text.push('\'');
                        }
                        Some('\'') => return Ok(Expr::Text(text)),
                        Some(c) => text.push(c),
                        None => return Err("a text in quotes is not closed".to_owned()),
                    }
                }
            }
            Some(c) if c.is_ascii_digit() => {
                let mut digits = String::new();
                while let Some(d) = self.chars.peek().filter(|d| d.is_ascii_digit()) {
                    digits.push(*d);
                    self.chars.next();
                }
                digits
                    .parse()
                    .map(Expr::Int)
                    .map_err(|_| format!("'{digits}' is too large"))
            }
            Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                let mut word = String::new();
                while let Some(d) = self
                    .chars
                    .peek()
                    .filter(|d| d.is_ascii_alphanumeric() || **d == '_')
                {
                    word.push(*d);
                    self.chars.next();
                }
                self.skip();
                if self.chars.peek() != Some(&'(') {
                    return if is_name(&word) {
                        Ok(Expr::Column(word))
                    } else {
                        Err(format!("'{word}' is not a column name"))
                    };
                }
                self.chars.next();
                let func = Func::named(&word).ok_or_else(|| {
                    format!(
                        "'{word}' is not a transform (use trim, lower, upper, replace, left, right, concat_ws, coalesce or nullif)"
                    )
                })?;
                let mut args = Vec::new();
                loop {
                    args.push(self.expr(depth + 1)?);
                    self.skip();
                    match self.chars.next() {
                        Some(',') => {}
                        Some(')') => break,
                        _ => return Err(format!("{}(...): expected ',' or ')'", func.name())),
                    }
                }
                check_args(func, &args)?;
                Ok(Expr::Call(func, args))
            }
            Some(c) => Err(format!("unexpected '{c}'")),
            None => Err("an expression is missing".to_owned()),
        }
    }
}

fn check_args(func: Func, args: &[Expr]) -> Result<(), String> {
    let (low, high) = func.arity();
    if args.len() < low || args.len() > high {
        return Err(format!(
            "{} takes {} argument(s), not {}",
            func.name(),
            if low == high {
                low.to_string()
            } else {
                format!("{low} to {high}")
            },
            args.len()
        ));
    }
    let text_literal = |i: usize| matches!(args.get(i), Some(Expr::Text(_)));
    match func {
        Func::Left | Func::Right if !matches!(args[1], Expr::Int(n) if n <= 1000) => Err(format!(
            "{}: the second argument is a whole number, at most 1000",
            func.name()
        )),
        Func::ConcatWs if !text_literal(0) => {
            Err("concat_ws: the first argument is the separator, a text in quotes".to_owned())
        }
        Func::Replace if matches!(&args[1], Expr::Text(t) if t.is_empty()) => {
            Err("replace: the text to find cannot be empty".to_owned())
        }
        _ => {
            // Everywhere else the arguments are text: no bare numbers.
            let from = usize::from(matches!(func, Func::Left | Func::Right));
            if args
                .iter()
                .enumerate()
                .any(|(i, a)| matches!(a, Expr::Int(_)) && !(from == 1 && i == 1))
            {
                return Err(format!(
                    "{}: a number is only for left and right",
                    func.name()
                ));
            }
            Ok(())
        }
    }
}

/// Parses a mapping entry: a column name, or an expression.
///
/// # Errors
/// What is wrong with it, in words for the person who wrote it.
pub fn parse(entry: &str) -> Result<Expr, String> {
    let entry = entry.trim();
    if entry.is_empty() {
        return Err("empty".to_owned());
    }
    if entry.chars().count() > MAX_LEN {
        return Err(format!("longer than {MAX_LEN} characters"));
    }
    let mut p = Parser {
        chars: entry.chars().peekable(),
    };
    let e = p.expr(0)?;
    p.skip();
    if let Some(c) = p.chars.next() {
        return Err(format!("unexpected '{c}' after the expression"));
    }
    if matches!(e, Expr::Text(_) | Expr::Int(_)) {
        return Err("a mapping entry needs a column, not only a value".to_owned());
    }
    Ok(e)
}

impl Expr {
    /// Every source column the expression reads, once each.
    #[must_use]
    pub fn columns(&self) -> Vec<String> {
        let mut out = Vec::new();
        self.collect(&mut out);
        out
    }

    fn collect(&self, out: &mut Vec<String>) {
        match self {
            Self::Column(c) => {
                if !out.contains(c) {
                    out.push(c.clone());
                }
            }
            Self::Call(_, args) => args.iter().for_each(|a| a.collect(out)),
            _ => {}
        }
    }

    /// True for a bare column (no transform).
    #[must_use]
    pub fn is_column(&self) -> bool {
        matches!(self, Self::Column(_))
    }

    /// The same expression in the transformation engine's language.
    #[must_use]
    pub fn sql(&self) -> String {
        match self {
            Self::Column(c) => c.clone(),
            Self::Text(t) => format!("'{}'", t.replace('\'', "''")),
            Self::Int(n) => n.to_string(),
            Self::Call(f, args) => format!(
                "{}({})",
                f.name(),
                args.iter().map(Self::sql).collect::<Vec<_>>().join(", ")
            ),
        }
    }

    /// The value for one row, given the row's columns as text (`None` for a
    /// null). Mirrors the engine's functions, null for null.
    pub fn eval(&self, get: &dyn Fn(&str) -> Option<String>) -> Option<String> {
        match self {
            Self::Column(c) => get(c),
            Self::Text(t) => Some(t.clone()),
            Self::Int(n) => Some(n.to_string()),
            Self::Call(f, args) => {
                let v: Vec<Option<String>> = args.iter().map(|a| a.eval(get)).collect();
                match f {
                    Func::Trim => v[0].as_ref().map(|s| s.trim().to_owned()),
                    Func::Lower => v[0].as_ref().map(|s| s.to_lowercase()),
                    Func::Upper => v[0].as_ref().map(|s| s.to_uppercase()),
                    Func::Replace => match (&v[0], &v[1], &v[2]) {
                        (Some(s), Some(from), Some(to)) => Some(s.replace(from.as_str(), to)),
                        _ => None,
                    },
                    Func::Left | Func::Right => {
                        let n = match &args[1] {
                            Self::Int(n) => *n,
                            _ => 0,
                        };
                        v[0].as_ref().map(|s| {
                            let count = s.chars().count();
                            if matches!(f, Func::Left) {
                                s.chars().take(n).collect()
                            } else {
                                s.chars().skip(count.saturating_sub(n)).collect()
                            }
                        })
                    }
                    Func::ConcatWs => {
                        let sep = v[0].clone()?;
                        Some(
                            v[1..]
                                .iter()
                                .flatten()
                                .map(String::as_str)
                                .collect::<Vec<_>>()
                                .join(&sep),
                        )
                    }
                    Func::Coalesce => v.into_iter().flatten().next(),
                    Func::NullIf => match (&v[0], &v[1]) {
                        (Some(a), Some(b)) if a == b => None,
                        (a, _) => a.clone(),
                    },
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(entry: &str, row: &[(&str, &str)]) -> Option<String> {
        parse(entry).unwrap().eval(&|c| {
            row.iter()
                .find(|(k, _)| *k == c)
                .map(|(_, v)| (*v).to_owned())
        })
    }

    #[test]
    fn a_column_name_is_still_a_column() {
        assert_eq!(parse("email"), Ok(Expr::Column("email".into())));
        assert!(parse("email").unwrap().is_column());
        assert_eq!(parse(" email ").unwrap().columns(), ["email"]);
    }

    #[test]
    fn transforms_run_on_a_row() {
        let row = [("first", "Ada"), ("last", "Lovelace"), ("c", "  gb ")];
        assert_eq!(
            run("concat_ws(' ', first, last)", &row).as_deref(),
            Some("Ada Lovelace")
        );
        assert_eq!(run("upper(trim(c))", &row).as_deref(), Some("GB"));
        assert_eq!(run("left(last, 3)", &row).as_deref(), Some("Lov"));
        assert_eq!(run("right(last, 3)", &row).as_deref(), Some("ace"));
        assert_eq!(
            run("replace(last, 'a', 'A')", &row).as_deref(),
            Some("LovelAce")
        );
        assert_eq!(
            run("coalesce(nullif(trim(missing), ''), 'US')", &row).as_deref(),
            Some("US")
        );
        // Nulls: a missing column skips in concat_ws and nulls the others.
        assert_eq!(
            run("concat_ws('-', first, missing)", &row).as_deref(),
            Some("Ada")
        );
        assert_eq!(run("lower(missing)", &row), None);
    }

    #[test]
    fn the_engine_text_is_the_same_expression() {
        let e = parse("coalesce(nullif(trim(country), ''), 'it''s')").unwrap();
        assert_eq!(e.sql(), "coalesce(nullif(trim(country), ''), 'it''s')");
        assert_eq!(e.columns(), ["country"]);
    }

    #[test]
    fn mistakes_are_named() {
        for (entry, part) in [
            ("", "empty"),
            ("'x'", "needs a column"),
            ("sqrt(a)", "not a transform"),
            ("trim(a, b)", "takes 1"),
            ("left(a, b)", "whole number"),
            ("concat_ws(a, b)", "separator"),
            ("replace(a, '', 'x')", "cannot be empty"),
            ("trim(a", "expected"),
            ("trim(a) b", "after the expression"),
            ("trim(1)", "only for left"),
            ("a b", "after the expression"),
            ("trim('abc)", "not closed"),
        ] {
            let why = parse(entry).unwrap_err();
            assert!(why.contains(part), "{entry}: {why}");
        }
        let deep = format!("{}a{}", "trim(".repeat(10), ")".repeat(10));
        assert!(parse(&deep).unwrap_err().contains("nested"));
    }
}
