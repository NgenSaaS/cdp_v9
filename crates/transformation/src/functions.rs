//! The built-in function registry (E1-4).
//!
//! Each function declares its parameter kinds, its result type and its null
//! handling. The type checker ([`crate::ast::resolve`]) and the executors read
//! the same table, so a function cannot be typed one way and run another.
//!
//! Null handling: a [`NullHandling::Propagate`] function returns null when any
//! argument is null. [`NullHandling::Custom`] functions document their rule in
//! `nulls`.
use crate::ast::DataType;
use serde::Serialize;

/// What an argument position accepts. A null literal or null-typed column is
/// accepted everywhere.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Param {
    Any,
    String,
    Numeric,
    Integer,
    Boolean,
    /// Date or timestamp.
    Temporal,
}

impl Param {
    #[must_use]
    pub fn accepts(self, data_type: &DataType) -> bool {
        match (self, data_type) {
            (_, DataType::Null) | (Self::Any, _) => true,
            (Self::String, t) => matches!(t, DataType::String | DataType::Json),
            (Self::Numeric, t) => is_numeric(t),
            (Self::Integer, t) => *t == DataType::Integer,
            (Self::Boolean, t) => *t == DataType::Boolean,
            (Self::Temporal, t) => matches!(t, DataType::Date | DataType::Timestamp { .. }),
        }
    }
}

#[must_use]
pub fn is_numeric(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Integer | DataType::Float | DataType::Decimal { .. }
    )
}

/// How the result type is derived from the argument types.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Returns {
    Boolean,
    Integer,
    Float,
    String,
    Date,
    /// A UTC timestamp.
    Timestamp,
    /// The type of argument `n`.
    SameAs(usize),
    /// The common type of arguments `n..`.
    CommonFrom(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NullHandling {
    Propagate,
    Custom,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    String,
    Numeric,
    Conditional,
    DateTime,
    Hash,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct FunctionSpec {
    pub name: &'static str,
    pub category: Category,
    /// Parameter kinds; with `variadic`, the last one repeats.
    pub params: &'static [Param],
    /// How many leading parameters are required.
    pub required: usize,
    pub variadic: bool,
    pub returns: Returns,
    pub null_handling: NullHandling,
    /// The null rule in words, for `Custom` functions and the reference page.
    pub nulls: &'static str,
    pub deterministic: bool,
    pub description: &'static str,
}

impl FunctionSpec {
    /// The parameter kind at `index`, or `None` past the end.
    #[must_use]
    pub fn param(&self, index: usize) -> Option<Param> {
        self.params.get(index).copied().or_else(|| {
            if self.variadic {
                self.params.last().copied()
            } else {
                None
            }
        })
    }

    /// Checks an argument count.
    ///
    /// # Errors
    /// Describes the expected count.
    pub fn check_arity(&self, count: usize) -> Result<(), String> {
        let max = if self.variadic {
            usize::MAX
        } else {
            self.params.len()
        };
        if count < self.required || count > max {
            let expected = if self.variadic {
                format!("at least {}", self.required)
            } else if self.required == self.params.len() {
                self.required.to_string()
            } else {
                format!("{} to {}", self.required, self.params.len())
            };
            return Err(format!(
                "function '{}' expects {expected} argument(s), found {count}",
                self.name
            ));
        }
        Ok(())
    }
}

const P: NullHandling = NullHandling::Propagate;
const PROPAGATES: &str = "null when any argument is null";

#[allow(clippy::too_many_arguments)]
const fn f(
    name: &'static str,
    category: Category,
    params: &'static [Param],
    required: usize,
    returns: Returns,
    description: &'static str,
) -> FunctionSpec {
    FunctionSpec {
        name,
        category,
        params,
        required,
        variadic: false,
        returns,
        null_handling: P,
        nulls: PROPAGATES,
        deterministic: true,
        description,
    }
}

const fn custom(spec: FunctionSpec, nulls: &'static str) -> FunctionSpec {
    FunctionSpec {
        null_handling: NullHandling::Custom,
        nulls,
        ..spec
    }
}

const fn variadic(spec: FunctionSpec) -> FunctionSpec {
    FunctionSpec {
        variadic: true,
        ..spec
    }
}

const fn volatile(spec: FunctionSpec) -> FunctionSpec {
    FunctionSpec {
        deterministic: false,
        ..spec
    }
}

use Category as C;
use Param::{Any, Boolean as B, Integer as I, Numeric as N, String as S, Temporal as T};
use Returns as R;

/// Every built-in function, sorted by category then name.
pub static FUNCTIONS: &[FunctionSpec] = &[
    // String
    variadic(custom(
        f(
            "concat",
            C::String,
            &[Any],
            1,
            R::String,
            "Joins values as text",
        ),
        "null arguments are skipped; all null gives an empty string",
    )),
    variadic(custom(
        f(
            "concat_ws",
            C::String,
            &[S, Any],
            2,
            R::String,
            "Joins values with a separator",
        ),
        "a null separator gives null; null values are skipped",
    )),
    f(
        "contains",
        C::String,
        &[S, S],
        2,
        R::Boolean,
        "Whether the text contains the substring",
    ),
    f(
        "ends_with",
        C::String,
        &[S, S],
        2,
        R::Boolean,
        "Whether the text ends with the suffix",
    ),
    f(
        "initcap",
        C::String,
        &[S],
        1,
        R::String,
        "Capitalises the first letter of each word",
    ),
    f(
        "left",
        C::String,
        &[S, I],
        2,
        R::String,
        "The first n characters",
    ),
    f(
        "length",
        C::String,
        &[S],
        1,
        R::Integer,
        "Number of characters",
    ),
    f("lower", C::String, &[S], 1, R::String, "Lower-cases text"),
    f(
        "lpad",
        C::String,
        &[S, I, S],
        2,
        R::String,
        "Pads on the left to n characters (default fill is a space)",
    ),
    f(
        "ltrim",
        C::String,
        &[S],
        1,
        R::String,
        "Removes leading whitespace",
    ),
    f(
        "regexp_extract",
        C::String,
        &[S, S, I],
        2,
        R::String,
        "The first match of a pattern, or of group n; null when nothing matches",
    ),
    f(
        "regexp_like",
        C::String,
        &[S, S],
        2,
        R::Boolean,
        "Whether the text matches a regular expression",
    ),
    f(
        "regexp_replace",
        C::String,
        &[S, S, S],
        3,
        R::String,
        "Replaces every match of a pattern ($1 refers to groups)",
    ),
    f(
        "replace",
        C::String,
        &[S, S, S],
        3,
        R::String,
        "Replaces every occurrence of a substring",
    ),
    f(
        "reverse",
        C::String,
        &[S],
        1,
        R::String,
        "Reverses the characters",
    ),
    f(
        "right",
        C::String,
        &[S, I],
        2,
        R::String,
        "The last n characters",
    ),
    f(
        "rpad",
        C::String,
        &[S, I, S],
        2,
        R::String,
        "Pads on the right to n characters (default fill is a space)",
    ),
    f(
        "rtrim",
        C::String,
        &[S],
        1,
        R::String,
        "Removes trailing whitespace",
    ),
    f(
        "split_part",
        C::String,
        &[S, S, I],
        3,
        R::String,
        "The nth field (from 1) after splitting on a delimiter; empty when out of range",
    ),
    f(
        "starts_with",
        C::String,
        &[S, S],
        2,
        R::Boolean,
        "Whether the text starts with the prefix",
    ),
    f(
        "substr",
        C::String,
        &[S, I, I],
        2,
        R::String,
        "Characters from position (from 1), optionally limited to a length",
    ),
    f(
        "trim",
        C::String,
        &[S],
        1,
        R::String,
        "Removes leading and trailing whitespace",
    ),
    f("upper", C::String, &[S], 1, R::String, "Upper-cases text"),
    // Numeric
    f("abs", C::Numeric, &[N], 1, R::SameAs(0), "Absolute value"),
    f(
        "ceil",
        C::Numeric,
        &[N],
        1,
        R::SameAs(0),
        "Smallest whole number not below the value",
    ),
    f(
        "div",
        C::Numeric,
        &[I, I],
        2,
        R::Integer,
        "Integer division, truncated toward zero; division by zero is an error",
    ),
    f(
        "exp",
        C::Numeric,
        &[N],
        1,
        R::Float,
        "e raised to the value",
    ),
    f(
        "floor",
        C::Numeric,
        &[N],
        1,
        R::SameAs(0),
        "Largest whole number not above the value",
    ),
    f(
        "ln",
        C::Numeric,
        &[N],
        1,
        R::Float,
        "Natural logarithm; non-positive input is an error",
    ),
    f(
        "log10",
        C::Numeric,
        &[N],
        1,
        R::Float,
        "Base-10 logarithm; non-positive input is an error",
    ),
    f(
        "mod",
        C::Numeric,
        &[N, N],
        2,
        R::CommonFrom(0),
        "Remainder with the sign of the dividend; modulo zero is an error",
    ),
    f(
        "power",
        C::Numeric,
        &[N, N],
        2,
        R::Float,
        "Base raised to the exponent",
    ),
    f(
        "round",
        C::Numeric,
        &[N, I],
        1,
        R::SameAs(0),
        "Rounds half away from zero to n decimal places (default 0); decimals keep their scale",
    ),
    f("sign", C::Numeric, &[N], 1, R::Integer, "-1, 0 or 1"),
    f(
        "sqrt",
        C::Numeric,
        &[N],
        1,
        R::Float,
        "Square root; negative input is an error",
    ),
    f(
        "trunc",
        C::Numeric,
        &[N, I],
        1,
        R::SameAs(0),
        "Truncates toward zero to n decimal places (default 0)",
    ),
    // Conditional
    variadic(custom(
        f(
            "coalesce",
            C::Conditional,
            &[Any],
            1,
            R::CommonFrom(0),
            "The first non-null argument",
        ),
        "null only when every argument is null",
    )),
    variadic(custom(
        f(
            "greatest",
            C::Conditional,
            &[Any],
            1,
            R::CommonFrom(0),
            "The largest argument",
        ),
        "null arguments are ignored; null only when every argument is null",
    )),
    custom(
        f(
            "if",
            C::Conditional,
            &[B, Any, Any],
            3,
            R::CommonFrom(1),
            "The second argument when the condition is true, else the third",
        ),
        "a null condition counts as false",
    ),
    custom(
        f(
            "ifnull",
            C::Conditional,
            &[Any, Any],
            2,
            R::CommonFrom(0),
            "The first argument, or the second when the first is null",
        ),
        "null only when both arguments are null",
    ),
    variadic(custom(
        f(
            "least",
            C::Conditional,
            &[Any],
            1,
            R::CommonFrom(0),
            "The smallest argument",
        ),
        "null arguments are ignored; null only when every argument is null",
    )),
    custom(
        f(
            "nullif",
            C::Conditional,
            &[Any, Any],
            2,
            R::SameAs(0),
            "Null when both arguments are equal, else the first",
        ),
        "a null first argument gives null; a null second argument gives the first",
    ),
    // Date and time
    volatile(custom(
        f(
            "current_date",
            C::DateTime,
            &[],
            0,
            R::Date,
            "Today's date in UTC",
        ),
        "never null",
    )),
    f(
        "date_add",
        C::DateTime,
        &[T, I, S],
        2,
        R::SameAs(0),
        "Adds n units (day by default; also year, month, week, hour, minute, second)",
    ),
    f(
        "date_diff",
        C::DateTime,
        &[S, T, T],
        3,
        R::Integer,
        "Whole units from the second argument to the third (year, month, week, day, hour, minute, second)",
    ),
    f(
        "date_trunc",
        C::DateTime,
        &[S, T],
        2,
        R::SameAs(1),
        "Truncates to the start of a unit (year, quarter, month, week, day, hour, minute, second)",
    ),
    f(
        "day",
        C::DateTime,
        &[T],
        1,
        R::Integer,
        "Day of the month, 1-31",
    ),
    f(
        "day_of_week",
        C::DateTime,
        &[T],
        1,
        R::Integer,
        "ISO day of week, Monday = 1 to Sunday = 7",
    ),
    f(
        "format_date",
        C::DateTime,
        &[T, S],
        2,
        R::String,
        "Formats a date or timestamp with strftime codes such as %d/%m/%Y",
    ),
    f(
        "hour",
        C::DateTime,
        &[T],
        1,
        R::Integer,
        "Hour, 0-23, in the timestamp's own time zone",
    ),
    f("minute", C::DateTime, &[T], 1, R::Integer, "Minute, 0-59"),
    f("month", C::DateTime, &[T], 1, R::Integer, "Month, 1-12"),
    volatile(custom(
        f(
            "now",
            C::DateTime,
            &[],
            0,
            R::Timestamp,
            "The current UTC timestamp, fixed for the whole run",
        ),
        "never null",
    )),
    f("second", C::DateTime, &[T], 1, R::Integer, "Second, 0-59"),
    f(
        "to_date",
        C::DateTime,
        &[S, S],
        1,
        R::Date,
        "Parses text as a date (ISO by default, or a strftime format); unparseable text is an error",
    ),
    f(
        "to_timestamp",
        C::DateTime,
        &[S, S],
        1,
        R::Timestamp,
        "Parses text as a UTC timestamp; an explicit offset is converted to UTC, text without one is taken as UTC",
    ),
    f("year", C::DateTime, &[T], 1, R::Integer, "Year"),
    // Hash
    f(
        "md5",
        C::Hash,
        &[S],
        1,
        R::String,
        "Lower-case hex MD5 of the UTF-8 text (for change detection, not security)",
    ),
    f(
        "sha256",
        C::Hash,
        &[S],
        1,
        R::String,
        "Lower-case hex SHA-256 of the UTF-8 text",
    ),
];

/// Finds a function by its case-insensitive name.
#[must_use]
pub fn lookup(name: &str) -> Option<&'static FunctionSpec> {
    FUNCTIONS
        .iter()
        .find(|spec| spec.name.eq_ignore_ascii_case(name))
}

/// The function table of `docs/reference/expressions.md`, generated from the
/// registry so the page cannot drift from the code.
#[must_use]
pub fn reference_table() -> String {
    use std::fmt::Write as _;
    let param = |p: Param| match p {
        Param::Any => "any",
        Param::String => "text",
        Param::Numeric => "number",
        Param::Integer => "integer",
        Param::Boolean => "boolean",
        Param::Temporal => "date/timestamp",
    };
    let mut out = String::from(
        "| Function | Arguments | Returns | Nulls | Description |\n| --- | --- | --- | --- | --- |\n",
    );
    for category in [
        Category::String,
        Category::Numeric,
        Category::Conditional,
        Category::DateTime,
        Category::Hash,
    ] {
        for spec in FUNCTIONS.iter().filter(|f| f.category == category) {
            let mut args: Vec<String> = spec
                .params
                .iter()
                .enumerate()
                .map(|(i, p)| {
                    if i < spec.required {
                        param(*p).to_owned()
                    } else {
                        format!("[{}]", param(*p))
                    }
                })
                .collect();
            if spec.variadic {
                args.push("...".into());
            }
            let returns = match spec.returns {
                Returns::Boolean => "boolean".to_owned(),
                Returns::Integer => "integer".to_owned(),
                Returns::Float => "float".to_owned(),
                Returns::String => "text".to_owned(),
                Returns::Date => "date".to_owned(),
                Returns::Timestamp => "timestamp (UTC)".to_owned(),
                Returns::SameAs(i) => format!("type of argument {}", i + 1),
                Returns::CommonFrom(0) => "common type of the arguments".to_owned(),
                Returns::CommonFrom(i) => format!("common type of arguments {}+", i + 1),
            };
            let volatile = if spec.deterministic {
                ""
            } else {
                " Changes between runs."
            };
            let _ = writeln!(
                out,
                "| `{}` | {} | {returns} | {} | {}.{volatile} |",
                spec.name,
                args.join(", "),
                spec.nulls,
                spec.description
            );
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn reference_page_matches_the_registry() {
        let page = include_str!("../../../docs/reference/expressions.md");
        let table = reference_table();
        assert!(
            page.contains(&table),
            "docs/reference/expressions.md is out of date; replace its function table with:\n{table}"
        );
    }

    #[test]
    fn registry_is_large_unique_and_consistent() {
        assert!(FUNCTIONS.len() >= 40, "{} functions", FUNCTIONS.len());
        let names: BTreeSet<_> = FUNCTIONS.iter().map(|f| f.name).collect();
        assert_eq!(names.len(), FUNCTIONS.len(), "names are unique");
        for spec in FUNCTIONS {
            assert!(
                spec.required <= spec.params.len() || spec.variadic,
                "{}",
                spec.name
            );
            assert!(
                !spec.description.is_empty() && !spec.nulls.is_empty(),
                "{}",
                spec.name
            );
            if let Returns::SameAs(i) | Returns::CommonFrom(i) = spec.returns {
                assert!(i < spec.params.len(), "{}", spec.name);
            }
        }
        for category in [C::String, C::Numeric, C::Conditional, C::DateTime, C::Hash] {
            assert!(FUNCTIONS.iter().any(|f| f.category == category));
        }
    }

    #[test]
    fn arity_messages() {
        let substr = lookup("SUBSTR").unwrap();
        assert!(substr.check_arity(2).is_ok() && substr.check_arity(3).is_ok());
        assert_eq!(
            substr.check_arity(1).unwrap_err(),
            "function 'substr' expects 2 to 3 argument(s), found 1"
        );
        assert!(lookup("coalesce").unwrap().check_arity(9).is_ok());
        assert_eq!(lookup("concat_ws").unwrap().param(5), Some(Any));
    }
}
