use crate::types::{CellValue, ExtractedBatch};
use anyhow::Result;
use deltalake::arrow::array::{
    Array, BinaryBuilder, BooleanBuilder, Decimal128Builder, Float64Builder, Int32Builder,
    Int64Builder, StringBuilder,
};
use deltalake::arrow::datatypes::{DataType, Field, Schema};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::kernel::{DataType as DeltaDataType, PrimitiveType, StructType};
use std::sync::Arc;

pub const DECIMAL_PRECISION: u8 = 38;
pub const DECIMAL_SCALE: i8 = 10;

/// Scale a `rust_decimal::Decimal` into an `i128` at an explicit target scale.
pub(crate) fn decimal_to_i128_scaled_with(
    d: rust_decimal::Decimal,
    target_scale: i8,
) -> Result<i128> {
    let scale_u32 = u32::try_from(target_scale)
        .map_err(|_| anyhow::anyhow!("Negative Decimal scale {} unsupported", target_scale))?;
    let rounded = d.round_dp(scale_u32);
    let diff = scale_u32.saturating_sub(rounded.scale());
    let factor = 10_i128
        .checked_pow(diff)
        .ok_or_else(|| anyhow::anyhow!("Decimal scale factor overflow for {}", d))?;
    rounded
        .mantissa()
        .checked_mul(factor)
        .ok_or_else(|| anyhow::anyhow!("Decimal128 overflow for {}", d))
}

/// Scale a `rust_decimal::Decimal` into an `i128` at fixed scale [`DECIMAL_SCALE`] (10).
pub(crate) fn decimal_to_i128_scaled(d: rust_decimal::Decimal) -> Result<i128> {
    decimal_to_i128_scaled_with(d, DECIMAL_SCALE)
}

/// Convert a Delta [`DeltaDataType`] to the corresponding Arrow [`DataType`] supported by [`rows_to_record_batch`].
pub fn delta_to_arrow_type(dt: &DeltaDataType) -> Option<DataType> {
    match dt {
        DeltaDataType::Primitive(PrimitiveType::Integer) => Some(DataType::Int32),
        DeltaDataType::Primitive(PrimitiveType::Long) => Some(DataType::Int64),
        DeltaDataType::Primitive(PrimitiveType::Short) => Some(DataType::Int64),
        DeltaDataType::Primitive(PrimitiveType::Byte) => Some(DataType::Int64),
        DeltaDataType::Primitive(PrimitiveType::Float)
        | DeltaDataType::Primitive(PrimitiveType::Double) => Some(DataType::Float64),
        DeltaDataType::Primitive(PrimitiveType::Decimal(dec)) => {
            Some(DataType::Decimal128(dec.precision(), dec.scale() as i8))
        }
        DeltaDataType::Primitive(PrimitiveType::Boolean) => Some(DataType::Boolean),
        DeltaDataType::Primitive(PrimitiveType::Binary) => Some(DataType::Binary),
        DeltaDataType::Primitive(PrimitiveType::String) => Some(DataType::Utf8),
        _ => None,
    }
}

/// Align inferred Arrow fields with an existing Delta table schema for incremental writes
/// (e.g. preserving legacy `Utf8`/`Float64` column types on pre-existing tables).
pub fn align_arrow_schema_with_delta(fields: &[Field], delta_schema: &StructType) -> Vec<Field> {
    fields
        .iter()
        .map(|f| {
            if let Some(existing) = delta_schema.field(f.name())
                && let Some(aligned_dt) = delta_to_arrow_type(existing.data_type())
            {
                Field::new(
                    f.name(),
                    aligned_dt,
                    existing.is_nullable() || f.is_nullable(),
                )
            } else {
                f.clone()
            }
        })
        .collect()
}

/// Map SQL column `DATA_TYPE` names (MSSQL, PostgreSQL, MySQL, and SQLite) to the corresponding
/// Delta Lake primitive type, preserving lossless `Decimal(38, 10)` and `Binary` types.
pub fn sql_type_to_delta_type(sql_type: &str) -> DeltaDataType {
    let lower = sql_type.trim().to_ascii_lowercase();
    let base = lower.split('(').next().unwrap_or(&lower).trim();
    match base {
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" | "int2" | "int4" | "int8"
        | "integer" | "serial" | "smallserial" | "bigserial" | "oid" => {
            DeltaDataType::Primitive(PrimitiveType::Long)
        }
        "real" | "float" | "double" | "float4" | "float8" | "double precision" => {
            DeltaDataType::Primitive(PrimitiveType::Double)
        }
        "decimal" | "numeric" | "money" | "smallmoney" => DeltaDataType::Primitive(
            PrimitiveType::decimal(DECIMAL_PRECISION, DECIMAL_SCALE as u8)
                .expect("valid decimal(38, 10)"),
        ),
        "bit" | "bool" | "boolean" => DeltaDataType::Primitive(PrimitiveType::Boolean),
        "binary" | "varbinary" | "image" | "timestamp" | "rowversion" | "bytea" | "blob"
        | "tinyblob" | "mediumblob" | "longblob" => DeltaDataType::Primitive(PrimitiveType::Binary),
        _ => DeltaDataType::Primitive(PrimitiveType::String),
    }
}

/// Convert an Arrow [`DataType`] to the corresponding Delta Lake [`DeltaDataType`].
pub fn to_delta_type(dt: &DataType) -> DeltaDataType {
    match dt {
        DataType::Int8 => DeltaDataType::Primitive(PrimitiveType::Byte),
        DataType::Int16 | DataType::UInt8 => DeltaDataType::Primitive(PrimitiveType::Short),
        DataType::Int32 | DataType::UInt16 => DeltaDataType::Primitive(PrimitiveType::Integer),
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => {
            DeltaDataType::Primitive(PrimitiveType::Long)
        }
        DataType::Float32 => DeltaDataType::Primitive(PrimitiveType::Float),
        DataType::Float64 => DeltaDataType::Primitive(PrimitiveType::Double),
        DataType::Boolean => DeltaDataType::Primitive(PrimitiveType::Boolean),
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            DeltaDataType::Primitive(PrimitiveType::Binary)
        }
        DataType::Date32 | DataType::Date64 => DeltaDataType::Primitive(PrimitiveType::Date),
        DataType::Timestamp(_, Some(_)) => DeltaDataType::Primitive(PrimitiveType::Timestamp),
        DataType::Timestamp(_, None) => DeltaDataType::Primitive(PrimitiveType::TimestampNtz),
        DataType::Decimal128(p, s) => u8::try_from(*s)
            .ok()
            .and_then(|scale| PrimitiveType::decimal(*p, scale).ok())
            .map(DeltaDataType::Primitive)
            .unwrap_or(DeltaDataType::Primitive(PrimitiveType::String)),
        _ => DeltaDataType::Primitive(PrimitiveType::String),
    }
}

/// Infer Arrow fields directly from typed rows in an [`ExtractedBatch`].
pub fn infer_schema(batch: &ExtractedBatch) -> Result<Vec<Field>> {
    let first_row = batch
        .rows
        .first()
        .ok_or_else(|| anyhow::anyhow!("Cannot infer schema from empty batch"))?;

    let col_names = first_row.columns();
    let mut fields = Vec::with_capacity(col_names.len());

    for (col_idx, name) in col_names.iter().enumerate() {
        let mut final_dt = DataType::Null;

        for row in &batch.rows {
            let val = row
                .values()
                .get(col_idx)
                .filter(|_| {
                    row.columns()
                        .get(col_idx)
                        .map(|c| c == name)
                        .unwrap_or(false)
                })
                .or_else(|| row.get(name));

            if let Some(cell) = val {
                let dt = match cell {
                    CellValue::Null => DataType::Null,
                    CellValue::Bool(_) => DataType::Boolean,
                    CellValue::Int64(_) => DataType::Int64,
                    CellValue::Float64(_) => DataType::Float64,
                    CellValue::Decimal(_) => DataType::Decimal128(DECIMAL_PRECISION, DECIMAL_SCALE),
                    CellValue::Bytes(_) => DataType::Binary,
                    CellValue::Str(_) => DataType::Utf8,
                };

                final_dt = match (final_dt, dt) {
                    (DataType::Null, new_dt) => new_dt,
                    (curr, DataType::Null) => curr,
                    (a, b) if a == b => a,
                    (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
                        DataType::Float64
                    }
                    (DataType::Int64, DataType::Decimal128(p, s))
                    | (DataType::Decimal128(p, s), DataType::Int64) => DataType::Decimal128(p, s),
                    (DataType::Decimal128(_, _), DataType::Float64)
                    | (DataType::Float64, DataType::Decimal128(_, _)) => DataType::Float64,
                    _ => DataType::Utf8,
                };
            }
        }

        if matches!(final_dt, DataType::Null) {
            final_dt = DataType::Utf8;
        }

        fields.push(Field::new(name, final_dt, true));
    }

    Ok(fields)
}

/// Build an Arrow [`RecordBatch`] directly from [`crate::types::TypedRow`] slices.
pub fn rows_to_record_batch(
    rows: &[crate::types::TypedRow],
    schema: Arc<Schema>,
) -> Result<RecordBatch> {
    let mut columns: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len());

    for field in schema.fields() {
        let name = field.name();
        match field.data_type() {
            DataType::Int32 => {
                let mut builder = Int32Builder::new();
                for row in rows {
                    builder.append_option(
                        row.get(name)
                            .and_then(|v| v.as_i64())
                            .and_then(|n| i32::try_from(n).ok()),
                    );
                }
                columns.push(Arc::new(builder.finish()));
            }
            DataType::Int64 => {
                let mut builder = Int64Builder::new();
                for row in rows {
                    builder.append_option(row.get(name).and_then(|v| v.as_i64()));
                }
                columns.push(Arc::new(builder.finish()));
            }
            DataType::Float64 => {
                let mut builder = Float64Builder::new();
                for row in rows {
                    builder.append_option(row.get(name).and_then(|v| v.as_f64()));
                }
                columns.push(Arc::new(builder.finish()));
            }
            DataType::Decimal128(p, s) => {
                let mut builder =
                    Decimal128Builder::new().with_data_type(DataType::Decimal128(*p, *s));
                for row in rows {
                    match row.get(name) {
                        Some(CellValue::Decimal(d)) => {
                            builder.append_value(decimal_to_i128_scaled_with(*d, *s)?);
                        }
                        Some(CellValue::Int64(n)) => {
                            builder.append_value(decimal_to_i128_scaled_with(
                                rust_decimal::Decimal::from(*n),
                                *s,
                            )?);
                        }
                        Some(CellValue::Float64(f)) => {
                            if let Ok(d) = rust_decimal::Decimal::try_from(*f) {
                                builder.append_value(decimal_to_i128_scaled_with(d, *s)?);
                            } else {
                                builder.append_null();
                            }
                        }
                        _ => builder.append_null(),
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
            DataType::Boolean => {
                let mut builder = BooleanBuilder::new();
                for row in rows {
                    builder.append_option(row.get(name).and_then(|v| v.as_bool()));
                }
                columns.push(Arc::new(builder.finish()));
            }
            DataType::Binary => {
                let mut builder = BinaryBuilder::new();
                for row in rows {
                    match row.get(name) {
                        Some(CellValue::Bytes(b)) => builder.append_value(b.as_slice()),
                        _ => builder.append_null(),
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
            _ => {
                let mut builder = StringBuilder::new();
                for row in rows {
                    match row.get(name) {
                        None | Some(CellValue::Null) => builder.append_null(),
                        Some(CellValue::Str(s)) => builder.append_value(s),
                        Some(other) => builder.append_value(other.to_csv_string()),
                    }
                }
                columns.push(Arc::new(builder.finish()));
            }
        }
    }

    Ok(RecordBatch::try_new(schema, columns)?)
}

/// Convert an [`ExtractedBatch`] to an Arrow [`RecordBatch`].
pub fn batch_to_recordbatch(batch: &ExtractedBatch) -> Result<RecordBatch> {
    if batch.rows.is_empty() {
        return Err(anyhow::anyhow!("Cannot convert empty batch to RecordBatch"));
    }

    let fields = infer_schema(batch)?;
    let arrow_schema = Arc::new(Schema::new(fields));
    rows_to_record_batch(&batch.rows, arrow_schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sql_type_to_delta_type_mssql_and_postgres() {
        assert_eq!(
            sql_type_to_delta_type("int4"),
            DeltaDataType::Primitive(PrimitiveType::Long)
        );
        assert_eq!(
            sql_type_to_delta_type("int8"),
            DeltaDataType::Primitive(PrimitiveType::Long)
        );
        assert_eq!(
            sql_type_to_delta_type("bigserial"),
            DeltaDataType::Primitive(PrimitiveType::Long)
        );
        assert_eq!(
            sql_type_to_delta_type("double precision"),
            DeltaDataType::Primitive(PrimitiveType::Double)
        );
        assert_eq!(
            sql_type_to_delta_type("boolean"),
            DeltaDataType::Primitive(PrimitiveType::Boolean)
        );
        assert_eq!(
            sql_type_to_delta_type("bool"),
            DeltaDataType::Primitive(PrimitiveType::Boolean)
        );
        assert_eq!(
            sql_type_to_delta_type("bytea"),
            DeltaDataType::Primitive(PrimitiveType::Binary)
        );
        assert_eq!(
            sql_type_to_delta_type("numeric"),
            DeltaDataType::Primitive(
                PrimitiveType::decimal(DECIMAL_PRECISION, DECIMAL_SCALE as u8).unwrap()
            )
        );
        assert_eq!(
            sql_type_to_delta_type("timestamp with time zone"),
            DeltaDataType::Primitive(PrimitiveType::String)
        );
        assert_eq!(
            sql_type_to_delta_type("varchar(50)"),
            DeltaDataType::Primitive(PrimitiveType::String)
        );
        assert_eq!(
            sql_type_to_delta_type("decimal(18, 4)"),
            DeltaDataType::Primitive(
                PrimitiveType::decimal(DECIMAL_PRECISION, DECIMAL_SCALE as u8).unwrap()
            )
        );
        assert_eq!(
            sql_type_to_delta_type("mediumint"),
            DeltaDataType::Primitive(PrimitiveType::Long)
        );
        assert_eq!(
            sql_type_to_delta_type("double"),
            DeltaDataType::Primitive(PrimitiveType::Double)
        );
        assert_eq!(
            sql_type_to_delta_type("blob"),
            DeltaDataType::Primitive(PrimitiveType::Binary)
        );
    }
}
