//! Semantic type ↔ Arrow type mapping (E1-1, ADR-0009).
//!
//! | Semantic | Arrow |
//! |---|---|
//! | Null | Null |
//! | Boolean | Boolean |
//! | Integer | Int64 |
//! | Float | Float64 |
//! | String | Utf8 |
//! | Json | Utf8 + field metadata `cdp.semantic = json` |
//! | Decimal(p ≤ 38, s) | Decimal128(p, s) |
//! | Decimal(39..=76, s) | Decimal256(p, s) |
//! | Date | Date32 |
//! | Timestamp(tz) | Timestamp(Microsecond, tz) |
//! | Binary | Binary |
//! | List(t) | List(item: t) |
//! | Struct(fields) | Struct(fields) |
//!
//! Reading Arrow data from connectors is more permissive (`from_arrow`): every
//! signed and unsigned integer up to 32 bits widens to Integer, `UInt64` becomes
//! Decimal(20, 0), `Float16`/`Float32` widen to Float, `LargeUtf8`/`Utf8View` become
//! String, `Date64` becomes Date, and any timestamp unit becomes Timestamp.
use arrow::datatypes::{
    DataType as Arrow, Field as ArrowField, Fields, Schema, SchemaRef, TimeUnit,
};
use platform_core::Diagnostic;
use std::collections::HashMap;
use std::sync::Arc;
use transformation::ast::{DataType, Field};

/// Arrow field-metadata key carrying the semantic type where Arrow is ambiguous.
pub const SEMANTIC_KEY: &str = "cdp.semantic";
pub const DECIMAL128_MAX_PRECISION: u8 = 38;
pub const DECIMAL256_MAX_PRECISION: u8 = 76;

fn unsupported(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("type", detail).with_code("PLAT-TYPE-001")
}

/// Maps a semantic type to its Arrow type.
///
/// # Errors
/// Returns `PLAT-TYPE-001` for an out-of-range decimal.
pub fn to_arrow(data_type: &DataType) -> Result<Arrow, Diagnostic> {
    Ok(match data_type {
        DataType::Null => Arrow::Null,
        DataType::Boolean => Arrow::Boolean,
        DataType::Integer => Arrow::Int64,
        DataType::Float => Arrow::Float64,
        DataType::String | DataType::Json => Arrow::Utf8,
        DataType::Decimal { precision, scale } => {
            if *precision == 0 || i16::from(*scale) > i16::from(*precision) {
                return Err(unsupported(format!(
                    "decimal({precision}, {scale}) needs 1 <= precision and scale <= precision"
                )));
            }
            if *precision <= DECIMAL128_MAX_PRECISION {
                Arrow::Decimal128(*precision, *scale)
            } else if *precision <= DECIMAL256_MAX_PRECISION {
                Arrow::Decimal256(*precision, *scale)
            } else {
                return Err(unsupported(format!(
                    "decimal precision {precision} exceeds {DECIMAL256_MAX_PRECISION}"
                )));
            }
        }
        DataType::Date => Arrow::Date32,
        DataType::Timestamp { timezone } => {
            Arrow::Timestamp(TimeUnit::Microsecond, timezone.as_deref().map(Arc::from))
        }
        DataType::Binary => Arrow::Binary,
        DataType::List(inner) => Arrow::List(Arc::new(field_to_arrow(&Field {
            name: "item".into(),
            data_type: (**inner).clone(),
            nullable: true,
        })?)),
        DataType::Struct(fields) => Arrow::Struct(
            fields
                .iter()
                .map(field_to_arrow)
                .collect::<Result<Fields, _>>()?,
        ),
    })
}

/// Maps a semantic field, attaching `cdp.semantic` metadata where needed.
///
/// # Errors
/// Propagates [`to_arrow`] errors.
pub fn field_to_arrow(field: &Field) -> Result<ArrowField, Diagnostic> {
    let arrow = ArrowField::new(&field.name, to_arrow(&field.data_type)?, field.nullable);
    Ok(if field.data_type == DataType::Json {
        arrow.with_metadata(HashMap::from([(SEMANTIC_KEY.into(), "json".into())]))
    } else {
        arrow
    })
}

/// Maps a semantic schema to an Arrow schema.
///
/// # Errors
/// Propagates [`to_arrow`] errors.
pub fn schema_to_arrow(fields: &[Field]) -> Result<SchemaRef, Diagnostic> {
    Ok(Arc::new(Schema::new(
        fields
            .iter()
            .map(field_to_arrow)
            .collect::<Result<Vec<_>, _>>()?,
    )))
}

/// Maps an Arrow type to its semantic type.
///
/// # Errors
/// Returns `PLAT-TYPE-001` for Arrow types the platform does not support yet.
pub fn from_arrow(data_type: &Arrow) -> Result<DataType, Diagnostic> {
    Ok(match data_type {
        Arrow::Null => DataType::Null,
        Arrow::Boolean => DataType::Boolean,
        Arrow::Int8
        | Arrow::Int16
        | Arrow::Int32
        | Arrow::Int64
        | Arrow::UInt8
        | Arrow::UInt16
        | Arrow::UInt32 => DataType::Integer,
        Arrow::UInt64 => DataType::Decimal {
            precision: 20,
            scale: 0,
        },
        Arrow::Float16 | Arrow::Float32 | Arrow::Float64 => DataType::Float,
        Arrow::Utf8 | Arrow::LargeUtf8 | Arrow::Utf8View => DataType::String,
        Arrow::Decimal128(precision, scale) | Arrow::Decimal256(precision, scale) => {
            DataType::Decimal {
                precision: *precision,
                scale: *scale,
            }
        }
        Arrow::Date32 | Arrow::Date64 => DataType::Date,
        Arrow::Timestamp(_, timezone) => DataType::Timestamp {
            timezone: timezone.as_deref().map(str::to_owned),
        },
        Arrow::Binary | Arrow::LargeBinary | Arrow::BinaryView | Arrow::FixedSizeBinary(_) => {
            DataType::Binary
        }
        Arrow::List(item) | Arrow::LargeList(item) | Arrow::FixedSizeList(item, _) => {
            DataType::List(Box::new(field_from_arrow(item)?.data_type))
        }
        Arrow::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| field_from_arrow(f))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        other => return Err(unsupported(format!("Arrow type {other} is not supported"))),
    })
}

/// Maps an Arrow field, honouring `cdp.semantic` metadata.
///
/// # Errors
/// Propagates [`from_arrow`] errors.
pub fn field_from_arrow(field: &ArrowField) -> Result<Field, Diagnostic> {
    let is_json = field
        .metadata()
        .get(SEMANTIC_KEY)
        .is_some_and(|v| v == "json");
    let data_type = match from_arrow(field.data_type())? {
        DataType::String if is_json => DataType::Json,
        other => other,
    };
    Ok(Field {
        name: field.name().clone(),
        data_type,
        nullable: field.is_nullable(),
    })
}

/// Maps an Arrow schema to a semantic schema.
///
/// # Errors
/// Propagates [`from_arrow`] errors.
pub fn schema_from_arrow(schema: &Schema) -> Result<Vec<Field>, Diagnostic> {
    schema
        .fields()
        .iter()
        .map(|f| field_from_arrow(f))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_semantic_type() -> Vec<DataType> {
        vec![
            DataType::Null,
            DataType::Boolean,
            DataType::Integer,
            DataType::Float,
            DataType::String,
            DataType::Json,
            DataType::Decimal {
                precision: 18,
                scale: 2,
            },
            DataType::Decimal {
                precision: 38,
                scale: 0,
            },
            DataType::Decimal {
                precision: 50,
                scale: 10,
            },
            DataType::Date,
            DataType::Timestamp { timezone: None },
            DataType::Timestamp {
                timezone: Some("Asia/Kolkata".into()),
            },
            DataType::Binary,
            DataType::List(Box::new(DataType::Integer)),
            DataType::Struct(vec![
                Field {
                    name: "amount".into(),
                    data_type: DataType::Decimal {
                        precision: 12,
                        scale: 2,
                    },
                    nullable: false,
                },
                Field {
                    name: "payload".into(),
                    data_type: DataType::Json,
                    nullable: true,
                },
            ]),
        ]
    }

    #[test]
    fn every_semantic_type_round_trips_through_arrow() {
        for data_type in every_semantic_type() {
            let field = Field {
                name: "c".into(),
                data_type: data_type.clone(),
                nullable: true,
            };
            let arrow = field_to_arrow(&field).unwrap();
            assert_eq!(field_from_arrow(&arrow).unwrap(), field, "{data_type:?}");
        }
    }

    #[test]
    fn schema_round_trip() {
        let fields: Vec<Field> = every_semantic_type()
            .into_iter()
            .enumerate()
            .map(|(i, data_type)| Field {
                name: format!("c{i}"),
                data_type,
                nullable: i % 2 == 0,
            })
            .collect();
        let arrow = schema_to_arrow(&fields).unwrap();
        assert_eq!(schema_from_arrow(&arrow).unwrap(), fields);
    }

    #[test]
    fn decimal_width_follows_precision() {
        assert_eq!(
            to_arrow(&DataType::Decimal {
                precision: 38,
                scale: 4
            })
            .unwrap(),
            Arrow::Decimal128(38, 4)
        );
        assert_eq!(
            to_arrow(&DataType::Decimal {
                precision: 39,
                scale: 4
            })
            .unwrap(),
            Arrow::Decimal256(39, 4)
        );
        for bad in [(0, 0), (5, 6), (77, 0)] {
            let error = to_arrow(&DataType::Decimal {
                precision: bad.0,
                scale: bad.1,
            })
            .unwrap_err();
            assert_eq!(error.code, "PLAT-TYPE-001");
        }
    }

    #[test]
    fn connector_types_widen_predictably() {
        for narrow in [Arrow::Int8, Arrow::Int32, Arrow::UInt16, Arrow::UInt32] {
            assert_eq!(from_arrow(&narrow).unwrap(), DataType::Integer);
        }
        assert_eq!(
            from_arrow(&Arrow::UInt64).unwrap(),
            DataType::Decimal {
                precision: 20,
                scale: 0
            }
        );
        assert_eq!(from_arrow(&Arrow::Float32).unwrap(), DataType::Float);
        assert_eq!(from_arrow(&Arrow::LargeUtf8).unwrap(), DataType::String);
        assert_eq!(from_arrow(&Arrow::Date64).unwrap(), DataType::Date);
        assert_eq!(
            from_arrow(&Arrow::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))).unwrap(),
            DataType::Timestamp {
                timezone: Some("UTC".into())
            }
        );
        assert_eq!(
            from_arrow(&Arrow::Duration(TimeUnit::Second))
                .unwrap_err()
                .code,
            "PLAT-TYPE-001"
        );
    }
}
