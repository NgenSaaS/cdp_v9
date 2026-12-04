//! Expression syntax (E1-4), close to SQL:
//!
//! ```text
//! status = 'ACTIVE' and age >= 18
//! case when amount > 1000 then 'large' when amount > 0 then 'small' else 'none' end
//! upper(trim(name)) || ' (' || cast(id as string) || ')'
//! country in ('IN', 'LK') and email is not null and name like 'A%'
//! ```
//!
//! * Columns are bare identifiers, names in backticks (for spaces and other
//!   characters), or the older `$name`.
//! * Text is `'single quoted'` (`''` escapes a quote); `"double quoted"` is
//!   also text, for compatibility with the earlier DSL.
//! * Keywords and function names are case-insensitive.
//! * Precedence, lowest first: `or`, `and`, `not`, then comparisons
//!   (`=`, `==`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `is`, `in`, `like`,
//!   `between`), then `||`, `+ -`, `* / %`, and unary `-`.
use crate::ast::Expression;
use crate::functions;
use platform_core::Diagnostic;
use serde_json::Value;

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Number(String),
    Text(String),
    Ident(String),
    Quoted(String),
    Field(String),
    Symbol(&'static str),
}

fn error(position: usize, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(
        "expression",
        format!("{} (at character {})", message.into(), position + 1),
    )
    .with_code("PLAT-EXPR-001")
}

const SYMBOLS: [&str; 17] = [
    "||", "==", "!=", "<>", "<=", ">=", "(", ")", ",", "+", "-", "*", "/", "%", "=", "<", ">",
];

fn tokenize(input: &str) -> Result<Vec<(usize, Token)>, Diagnostic> {
    let chars: Vec<(usize, char)> = input.char_indices().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let (start, c) = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '\'' || c == '"' || c == '`' {
            let mut text = String::new();
            i += 1;
            loop {
                let Some(&(_, next)) = chars.get(i) else {
                    return Err(error(start, "unterminated quoted text"));
                };
                i += 1;
                if next == c {
                    if chars.get(i).map(|&(_, d)| d) == Some(c) {
                        text.push(c);
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    text.push(next);
                }
            }
            tokens.push((
                start,
                if c == '`' {
                    Token::Quoted(text)
                } else {
                    Token::Text(text)
                },
            ));
        } else if c.is_ascii_digit()
            || (c == '.' && chars.get(i + 1).is_some_and(|&(_, d)| d.is_ascii_digit()))
        {
            let begin = i;
            while i < chars.len() {
                let d = chars[i].1;
                let exponent_sign = (d == '+' || d == '-') && matches!(chars[i - 1].1, 'e' | 'E');
                if d.is_ascii_digit() || d == '.' || d == 'e' || d == 'E' || exponent_sign {
                    i += 1;
                } else {
                    break;
                }
            }
            let text: String = chars[begin..i].iter().map(|&(_, d)| d).collect();
            tokens.push((start, Token::Number(text)));
        } else if c.is_alphabetic() || c == '_' || c == '$' {
            let begin = i;
            i += 1;
            while i < chars.len() && (chars[i].1.is_alphanumeric() || chars[i].1 == '_') {
                i += 1;
            }
            let text: String = chars[begin..i].iter().map(|&(_, d)| d).collect();
            if let Some(name) = text.strip_prefix('$') {
                if name.is_empty() {
                    return Err(error(
                        start,
                        "field reference must be $ followed by an identifier",
                    ));
                }
                tokens.push((start, Token::Field(name.to_owned())));
            } else {
                tokens.push((start, Token::Ident(text)));
            }
        } else {
            let rest: String = chars[i..chars.len().min(i + 2)]
                .iter()
                .map(|&(_, d)| d)
                .collect();
            let symbol = SYMBOLS
                .iter()
                .find(|s| rest.starts_with(**s))
                .ok_or_else(|| error(start, format!("unexpected character '{c}'")))?;
            i += symbol.chars().count();
            tokens.push((start, Token::Symbol(symbol)));
        }
    }
    Ok(tokens)
}

struct Parser {
    tokens: Vec<(usize, Token)>,
    position: usize,
    end: usize,
}

fn binary(op: &str, left: Expression, right: Expression) -> Expression {
    Expression::Binary {
        op: op.into(),
        left: Box::new(left),
        right: Box::new(right),
    }
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.position).map(|(_, t)| t)
    }

    fn here(&self) -> usize {
        self.tokens.get(self.position).map_or(self.end, |(p, _)| *p)
    }

    fn keyword(&self, word: &str) -> bool {
        matches!(self.peek(), Some(Token::Ident(w)) if w.eq_ignore_ascii_case(word))
    }

    fn eat_keyword(&mut self, word: &str) -> bool {
        let found = self.keyword(word);
        if found {
            self.position += 1;
        }
        found
    }

    fn expect_keyword(&mut self, word: &str) -> Result<(), Diagnostic> {
        if self.eat_keyword(word) {
            Ok(())
        } else {
            Err(error(self.here(), format!("expected '{word}'")))
        }
    }

    fn eat_symbol(&mut self, symbol: &str) -> bool {
        let found = matches!(self.peek(), Some(Token::Symbol(s)) if *s == symbol);
        if found {
            self.position += 1;
        }
        found
    }

    fn expect_symbol(&mut self, symbol: &str) -> Result<(), Diagnostic> {
        if self.eat_symbol(symbol) {
            Ok(())
        } else {
            Err(error(self.here(), format!("expected '{symbol}'")))
        }
    }

    fn or(&mut self) -> Result<Expression, Diagnostic> {
        let mut left = self.and()?;
        while self.eat_keyword("or") {
            left = binary("or", left, self.and()?);
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Expression, Diagnostic> {
        let mut left = self.not()?;
        while self.eat_keyword("and") {
            left = binary("and", left, self.not()?);
        }
        Ok(left)
    }

    fn not(&mut self) -> Result<Expression, Diagnostic> {
        if self.eat_keyword("not") {
            return Ok(Expression::Unary {
                op: "not".into(),
                expression: Box::new(self.not()?),
            });
        }
        self.comparison()
    }

    fn comparison(&mut self) -> Result<Expression, Diagnostic> {
        let left = self.concat()?;
        if self.eat_keyword("is") {
            let negated = self.eat_keyword("not");
            self.expect_keyword("null")?;
            return Ok(Expression::NullPredicate {
                expression: Box::new(left),
                negated,
            });
        }
        let negated = self.eat_keyword("not");
        if self.eat_keyword("in") {
            self.expect_symbol("(")?;
            let mut list = vec![self.or()?];
            while self.eat_symbol(",") {
                list.push(self.or()?);
            }
            self.expect_symbol(")")?;
            return Ok(Expression::InList {
                expression: Box::new(left),
                list,
                negated,
            });
        }
        if self.eat_keyword("like") {
            let like = binary("like", left, self.concat()?);
            return Ok(if negated { not(like) } else { like });
        }
        if self.eat_keyword("between") {
            let low = self.concat()?;
            self.expect_keyword("and")?;
            let high = self.concat()?;
            let between = binary(
                "and",
                binary(">=", left.clone(), low),
                binary("<=", left, high),
            );
            return Ok(if negated { not(between) } else { between });
        }
        if negated {
            return Err(error(
                self.here(),
                "expected 'in', 'like' or 'between' after 'not'",
            ));
        }
        let op = match self.peek() {
            Some(Token::Symbol(s @ ("=" | "==" | "!=" | "<>" | "<" | "<=" | ">" | ">="))) => *s,
            _ => return Ok(left),
        };
        self.position += 1;
        let op = match op {
            "==" => "=",
            "<>" => "!=",
            other => other,
        };
        Ok(binary(op, left, self.concat()?))
    }

    fn concat(&mut self) -> Result<Expression, Diagnostic> {
        let mut left = self.additive()?;
        while self.eat_symbol("||") {
            left = binary("||", left, self.additive()?);
        }
        Ok(left)
    }

    fn additive(&mut self) -> Result<Expression, Diagnostic> {
        let mut left = self.multiplicative()?;
        loop {
            let op = if self.eat_symbol("+") {
                "+"
            } else if self.eat_symbol("-") {
                "-"
            } else {
                return Ok(left);
            };
            left = binary(op, left, self.multiplicative()?);
        }
    }

    fn multiplicative(&mut self) -> Result<Expression, Diagnostic> {
        let mut left = self.unary()?;
        loop {
            let op = if self.eat_symbol("*") {
                "*"
            } else if self.eat_symbol("/") {
                "/"
            } else if self.eat_symbol("%") {
                "%"
            } else {
                return Ok(left);
            };
            left = binary(op, left, self.unary()?);
        }
    }

    fn unary(&mut self) -> Result<Expression, Diagnostic> {
        if self.eat_symbol("-") {
            let operand = self.unary()?;
            // Fold negative number literals so `-5` stays an integer literal.
            if let Expression::Literal(Value::Number(n)) = &operand {
                if let Some(i) = n.as_i64().and_then(i64::checked_neg) {
                    return Ok(Expression::Literal(Value::from(i)));
                }
                if let Some(f) = n.as_f64() {
                    return Ok(Expression::Literal(Value::from(-f)));
                }
            }
            return Ok(Expression::Unary {
                op: "-".into(),
                expression: Box::new(operand),
            });
        }
        if self.eat_symbol("+") {
            return self.unary();
        }
        self.primary()
    }

    fn primary(&mut self) -> Result<Expression, Diagnostic> {
        let at = self.here();
        let Some((_, token)) = self.tokens.get(self.position).cloned() else {
            return Err(error(at, "unexpected end of expression"));
        };
        self.position += 1;
        match token {
            Token::Number(text) => {
                number(&text).ok_or_else(|| error(at, format!("invalid number '{text}'")))
            }
            Token::Text(text) => Ok(Expression::Literal(Value::String(text))),
            Token::Quoted(name) | Token::Field(name) => Ok(Expression::FieldRef(name)),
            Token::Symbol("(") => {
                let inner = self.or()?;
                self.expect_symbol(")")?;
                Ok(inner)
            }
            Token::Symbol(s) => Err(error(at, format!("unexpected '{s}'"))),
            Token::Ident(word) => self.word(&word, at),
        }
    }

    fn word(&mut self, word: &str, at: usize) -> Result<Expression, Diagnostic> {
        match word.to_ascii_lowercase().as_str() {
            "true" => return Ok(Expression::Literal(Value::Bool(true))),
            "false" => return Ok(Expression::Literal(Value::Bool(false))),
            "null" => return Ok(Expression::Literal(Value::Null)),
            "case" => return self.case(),
            "cast" | "try_cast" if matches!(self.peek(), Some(Token::Symbol("("))) => {
                return self.cast(word.eq_ignore_ascii_case("try_cast"));
            }
            "and" | "or" | "not" | "is" | "in" | "like" | "between" | "when" | "then" | "else"
            | "end" | "as" => {
                return Err(error(at, format!("unexpected keyword '{word}'")));
            }
            _ => {}
        }
        if !self.eat_symbol("(") {
            return Ok(Expression::FieldRef(word.to_owned()));
        }
        let name = word.to_ascii_lowercase();
        let spec = functions::lookup(&name)
            .ok_or_else(|| error(at, format!("unknown function '{word}'")))?;
        let mut arguments = Vec::new();
        if !self.eat_symbol(")") {
            loop {
                arguments.push(self.or()?);
                if self.eat_symbol(")") {
                    break;
                }
                self.expect_symbol(",")?;
            }
        }
        spec.check_arity(arguments.len())
            .map_err(|message| error(at, message))?;
        Ok(Expression::FunctionCall { name, arguments })
    }

    fn case(&mut self) -> Result<Expression, Diagnostic> {
        let subject = if self.keyword("when") || self.keyword("end") {
            None
        } else {
            Some(self.or()?)
        };
        let mut branches = Vec::new();
        while self.eat_keyword("when") {
            let condition = self.or()?;
            self.expect_keyword("then")?;
            let value = self.or()?;
            let condition = match &subject {
                Some(subject) => binary("=", subject.clone(), condition),
                None => condition,
            };
            branches.push((condition, value));
        }
        if branches.is_empty() {
            return Err(error(self.here(), "case needs at least one 'when'"));
        }
        let otherwise = if self.eat_keyword("else") {
            self.or()?
        } else {
            Expression::Literal(Value::Null)
        };
        self.expect_keyword("end")?;
        Ok(Expression::Case {
            branches,
            otherwise: Box::new(otherwise),
        })
    }

    fn cast(&mut self, safe: bool) -> Result<Expression, Diagnostic> {
        self.expect_symbol("(")?;
        let expression = self.or()?;
        if !self.eat_keyword("as") {
            self.expect_symbol(",")?;
        }
        let at = self.here();
        let mut type_name = match self.tokens.get(self.position).cloned() {
            Some((_, Token::Ident(word) | Token::Text(word))) => word.to_ascii_lowercase(),
            _ => return Err(error(at, "expected a type name")),
        };
        self.position += 1;
        if self.eat_symbol("(") {
            let mut parts = Vec::new();
            loop {
                match self.tokens.get(self.position).cloned() {
                    Some((_, Token::Number(n))) => parts.push(n),
                    _ => return Err(error(self.here(), "expected a number")),
                }
                self.position += 1;
                if self.eat_symbol(")") {
                    break;
                }
                self.expect_symbol(",")?;
            }
            type_name = format!("{type_name}({})", parts.join(","));
        }
        crate::ast::parse_type_name(&type_name).map_err(|message| error(at, message))?;
        self.expect_symbol(")")?;
        Ok(Expression::Cast {
            expression: Box::new(expression),
            data_type: type_name,
            safe,
        })
    }
}

fn not(expression: Expression) -> Expression {
    Expression::Unary {
        op: "not".into(),
        expression: Box::new(expression),
    }
}

fn number(text: &str) -> Option<Expression> {
    if !text.contains(['.', 'e', 'E'])
        && let Ok(i) = text.parse::<i64>()
    {
        return Some(Expression::Literal(Value::from(i)));
    }
    text.parse::<f64>()
        .ok()
        .filter(|f| f.is_finite())
        .and_then(serde_json::Number::from_f64)
        .map(|n| Expression::Literal(Value::Number(n)))
}

/// Parses an expression.
///
/// # Errors
/// Returns `PLAT-EXPR-001` with the character position of the problem.
pub fn parse(input: &str) -> Result<Expression, Diagnostic> {
    let tokens = tokenize(input)?;
    if tokens.is_empty() {
        return Err(error(0, "expression cannot be empty"));
    }
    let mut parser = Parser {
        tokens,
        position: 0,
        end: input.chars().count(),
    };
    let expression = parser.or()?;
    if parser.position < parser.tokens.len() {
        return Err(error(parser.here(), "unexpected text after the expression"));
    }
    Ok(expression)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn field(name: &str) -> Expression {
        Expression::FieldRef(name.into())
    }
    fn lit(value: Value) -> Expression {
        Expression::Literal(value)
    }

    #[test]
    fn precedence_and_associativity() {
        assert_eq!(
            parse("a + b * 2 - 1").unwrap(),
            binary(
                "-",
                binary("+", field("a"), binary("*", field("b"), lit(json!(2)))),
                lit(json!(1))
            )
        );
        assert_eq!(
            parse("not a = 1 or b and c").unwrap(),
            binary(
                "or",
                not(binary("=", field("a"), lit(json!(1)))),
                binary("and", field("b"), field("c"))
            )
        );
        assert_eq!(parse("-5").unwrap(), lit(json!(-5)));
        assert_eq!(parse("1.5e3").unwrap(), lit(json!(1500.0)));
    }

    #[test]
    fn literals_fields_and_quoting() {
        assert_eq!(parse("'it''s'").unwrap(), lit(json!("it's")));
        assert_eq!(parse("\"a@b.com\"").unwrap(), lit(json!("a@b.com")));
        assert_eq!(parse("`first name`").unwrap(), field("first name"));
        assert_eq!(parse("$email").unwrap(), field("email"));
        assert_eq!(parse("NULL").unwrap(), lit(Value::Null));
        assert_eq!(parse("x <> 1").unwrap(), parse("x != 1").unwrap());
        assert_eq!(parse("x == 1").unwrap(), parse("x = 1").unwrap());
    }

    #[test]
    fn predicates_case_and_cast() {
        assert!(matches!(
            parse("email is not null").unwrap(),
            Expression::NullPredicate { negated: true, .. }
        ));
        assert!(matches!(
            parse("c not in ('IN', 'LK')").unwrap(),
            Expression::InList { negated: true, ref list, .. } if list.len() == 2
        ));
        assert_eq!(
            parse("x between 1 and 3").unwrap(),
            binary(
                "and",
                binary(">=", field("x"), lit(json!(1))),
                binary("<=", field("x"), lit(json!(3)))
            )
        );
        let Expression::Case {
            branches,
            otherwise,
        } = parse("case s when 'A' then 1 else 0 end").unwrap()
        else {
            panic!()
        };
        assert_eq!(branches[0].0, binary("=", field("s"), lit(json!("A"))));
        assert_eq!(*otherwise, lit(json!(0)));
        assert!(matches!(
            parse("cast(age as integer)").unwrap(),
            Expression::Cast { safe: false, .. }
        ));
        assert!(matches!(
            parse("try_cast(p, decimal(10,2))").unwrap(),
            Expression::Cast { safe: true, .. }
        ));
        assert!(
            matches!(parse("UPPER(name)").unwrap(), Expression::FunctionCall { ref name, .. } if name == "upper")
        );
    }

    #[test]
    fn errors_name_the_position() {
        for (input, needle) in [
            ("", "cannot be empty"),
            ("a +", "unexpected end"),
            ("(a", "expected ')'"),
            ("'open", "unterminated"),
            ("nosuch(a)", "unknown function 'nosuch'"),
            ("lower(a, b)", "expects 1"),
            ("cast(a as blob)", "type"),
            ("a b", "unexpected text"),
            ("case end", "at least one"),
            ("a ! b", "unexpected character"),
        ] {
            let message = parse(input).unwrap_err().message;
            assert!(
                message.contains(needle) && message.contains("at character"),
                "{input}: {message}"
            );
        }
    }
}
