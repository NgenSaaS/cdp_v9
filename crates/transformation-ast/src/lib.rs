use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataType {
    Null,
    Boolean,
    /// 64-bit signed integer.
    Integer,
    /// 64-bit IEEE float.
    Float,
    String,
    /// JSON text; carried as UTF-8 with `cdp.semantic = json` field metadata in Arrow.
    Json,
    /// Exact decimal; precision 1..=76, scale <= precision.
    Decimal {
        precision: u8,
        scale: i8,
    },
    /// Calendar date without time zone.
    Date,
    /// Microsecond timestamp; `timezone` is an IANA name, or `None` for local/naive.
    Timestamp {
        timezone: Option<String>,
    },
    Binary,
    List(Box<DataType>),
    Struct(Vec<Field>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

pub type Schema = Vec<Field>;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Expression {
    Literal(serde_json::Value),
    FieldRef(String),
    Unary {
        op: String,
        expression: Box<Self>,
    },
    Binary {
        op: String,
        left: Box<Self>,
        right: Box<Self>,
    },
    FunctionCall {
        name: String,
        arguments: Vec<Self>,
    },
    Case {
        branches: Vec<(Self, Self)>,
        otherwise: Box<Self>,
    },
    Cast {
        expression: Box<Self>,
        data_type: String,
    },
    NullPredicate {
        expression: Box<Self>,
        negated: bool,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FunctionMetadata {
    pub name: String,
    pub argument_types: Vec<DataType>,
    pub return_type: DataType,
    pub deterministic: bool,
    pub null_propagating: bool,
}
#[must_use]
pub fn built_in_functions() -> Vec<FunctionMetadata> {
    vec![
        FunctionMetadata {
            name: "lower".into(),
            argument_types: vec![DataType::String],
            return_type: DataType::String,
            deterministic: true,
            null_propagating: true,
        },
        FunctionMetadata {
            name: "concat".into(),
            argument_types: vec![DataType::String],
            return_type: DataType::String,
            deterministic: true,
            null_propagating: true,
        },
    ]
}

pub fn infer_type(expression: &Expression, schema: &Schema) -> Result<DataType, String> {
    let fields = schema
        .iter()
        .map(|field| (&field.name, &field.data_type))
        .collect::<BTreeMap<_, _>>();
    infer(expression, &fields)
}

fn infer(
    expression: &Expression,
    fields: &BTreeMap<&String, &DataType>,
) -> Result<DataType, String> {
    match expression {
        Expression::Literal(value) => Ok(match value {
            serde_json::Value::Null => DataType::Null,
            serde_json::Value::Bool(_) => DataType::Boolean,
            serde_json::Value::Number(number) if number.is_i64() || number.is_u64() => {
                DataType::Integer
            }
            serde_json::Value::Number(_) => DataType::Float,
            serde_json::Value::String(_) => DataType::String,
            _ => DataType::Json,
        }),
        Expression::FieldRef(name) => fields
            .get(name)
            .map(|value| (*value).clone())
            .ok_or_else(|| format!("unknown field '{name}'")),
        Expression::Unary { op, expression } => {
            let value = infer(expression, fields)?;
            if matches!(op.as_str(), "not") && value == DataType::Boolean {
                Ok(DataType::Boolean)
            } else {
                Err(format!("operator '{op}' cannot accept {value:?}"))
            }
        }
        Expression::Binary { op, left, right } => {
            let left = infer(left, fields)?;
            let right = infer(right, fields)?;
            if matches!(op.as_str(), "equals" | "not_equals") && left == right {
                Ok(DataType::Boolean)
            } else {
                Err(format!(
                    "operator '{op}' cannot compare {left:?} and {right:?}"
                ))
            }
        }
        Expression::FunctionCall { name, arguments } => {
            let function = built_in_functions()
                .into_iter()
                .find(|function| function.name == *name)
                .ok_or_else(|| format!("unknown function '{name}'"))?;
            if arguments.len() != function.argument_types.len() {
                return Err(format!(
                    "function '{name}' expects {} arguments",
                    function.argument_types.len()
                ));
            }
            for (argument, expected) in arguments.iter().zip(&function.argument_types) {
                if infer(argument, fields)? != *expected {
                    return Err(format!(
                        "function '{name}' received an incompatible argument"
                    ));
                }
            }
            Ok(function.return_type)
        }
        Expression::Case {
            branches,
            otherwise,
        } => {
            let expected = infer(otherwise, fields)?;
            for (condition, value) in branches {
                if infer(condition, fields)? != DataType::Boolean
                    || infer(value, fields)? != expected
                {
                    return Err(
                        "CASE branches must use boolean conditions and one output type".into(),
                    );
                }
            }
            Ok(expected)
        }
        Expression::Cast { data_type, .. } => match data_type.as_str() {
            "string" => Ok(DataType::String),
            "integer" => Ok(DataType::Integer),
            "float" => Ok(DataType::Float),
            "boolean" => Ok(DataType::Boolean),
            other => Err(format!("unsupported cast target '{other}'")),
        },
        Expression::NullPredicate { .. } => Ok(DataType::Boolean),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn type_checks_registered_function() {
        let expression = Expression::FunctionCall {
            name: "lower".into(),
            arguments: vec![Expression::FieldRef("email".into())],
        };
        let schema = vec![Field {
            name: "email".into(),
            data_type: DataType::String,
            nullable: false,
        }];
        assert_eq!(infer_type(&expression, &schema).unwrap(), DataType::String);
    }
}
