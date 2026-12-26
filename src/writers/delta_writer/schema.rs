use crate::types::{CellValue, ExtractedBatch};
use anyhow::Result;
use deltalake::arrow::array::{
    Array, BinaryBuilder, BooleanBuilder, Decimal128Builder, FixedSizeBinaryArray, Float64Builder,
    Int32Builder, Int64Builder, StringArray, StringBuilder,
};
use deltalake::arrow::compute::cast;
use deltalake::arrow::datatypes::{DataType, Field, Schema};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::kernel::engine::arrow_conversion::TryIntoArrow;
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

/// Return true for Oracle `NUMBER(p,0)` / `NUMBER(p)` types guaranteed to fit in `i64` (`1 <= p <= 18`).
pub(crate) fn is_oracle_int_number_type(lower: &str) -> bool {
    let Some(rest) = lower.strip_prefix("number") else {
        return false;
    };
    let rest = rest.trim();
    let Some(inner) = rest.strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
        return false;
    };
    let mut parts = inner.split(',').map(str::trim);
    let Some(p) = parts.next().and_then(|s| s.parse::<u8>().ok()) else {
        return false;
    };
    let scale = match parts.next() {
        Some(s) => match s.parse::<i8>() {
            Ok(v) => v,
            Err(_) => return false,
        },
        None => 0,
    };
    parts.next().is_none() && (1..=18).contains(&p) && scale == 0
}

/// Map SQL column `DATA_TYPE` names (MSSQL, PostgreSQL, MySQL, SQLite, and Oracle) to the
/// corresponding Delta Lake primitive type, preserving lossless `Decimal(38, 10)` and `Binary` types.
pub fn sql_type_to_delta_type(sql_type: &str) -> DeltaDataType {
    let lower = sql_type.trim().to_ascii_lowercase();
    if is_oracle_int_number_type(&lower) {
        return DeltaDataType::Primitive(PrimitiveType::Long);
    }
    let base = lower.split('(').next().unwrap_or(&lower).trim();
    match base {
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" | "int2" | "int4" | "int8"
        | "integer" | "serial" | "smallserial" | "bigserial" | "oid" => {
            DeltaDataType::Primitive(PrimitiveType::Long)
        }
        "real" | "float" | "double" | "float4" | "float8" | "double precision" | "binary_float"
        | "binary_double" => DeltaDataType::Primitive(PrimitiveType::Double),
        "decimal" | "numeric" | "money" | "smallmoney" | "number" => DeltaDataType::Primitive(
            PrimitiveType::decimal(DECIMAL_PRECISION, DECIMAL_SCALE as u8)
                .expect("valid decimal(38, 10)"),
        ),
        "bit" | "bool" | "boolean" => DeltaDataType::Primitive(PrimitiveType::Boolean),
        // Exact "timestamp" (no parens) stays Binary for MSSQL rowversion compatibility;
        // Oracle TIMESTAMP(6) / WITH TIME ZONE variants fall through to String.
        "timestamp" if lower == "timestamp" => DeltaDataType::Primitive(PrimitiveType::Binary),
        "binary" | "varbinary" | "image" | "rowversion" | "bytea" | "blob" | "tinyblob"
        | "mediumblob" | "longblob" | "raw" | "long raw" | "bfile" => {
            DeltaDataType::Primitive(PrimitiveType::Binary)
        }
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

/// Format a 16-byte binary UUID slice as a canonical lowercase RFC 4122 string.
fn format_uuid_bytes(bytes: &[u8]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

/// Convert an Arrow `List` / `LargeList` / `FixedSizeList` array column to compact UTF-8 JSON strings.
fn list_array_to_json_strings(col: &Arc<dyn Array>, col_name: &str) -> Result<Arc<dyn Array>> {
    use deltalake::arrow::json::WriterBuilder;
    use deltalake::arrow::json::writer::LineDelimited;

    let single_schema = Arc::new(Schema::new(vec![Field::new(
        "item",
        col.data_type().clone(),
        true,
    )]));
    let single_batch = RecordBatch::try_new(single_schema, vec![col.clone()])?;
    let mut buf = Vec::new();
    {
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, LineDelimited>(&mut buf);
        writer.write(&single_batch)?;
        writer.finish()?;
    }
    let text = String::from_utf8(buf).map_err(|e| {
        anyhow::anyhow!(
            "Failed to serialize Arrow list column '{}' to UTF-8 JSON: {}",
            col_name,
            e
        )
    })?;

    let mut builder = StringBuilder::with_capacity(col.len(), col.len() * 16);
    for (row_idx, line) in text.lines().enumerate() {
        if col.is_null(row_idx) {
            builder.append_null();
            continue;
        }
        let parsed: serde_json::Value = serde_json::from_str(line)?;
        match parsed.get("item") {
            Some(serde_json::Value::Null) | None => builder.append_null(),
            Some(val) => builder.append_value(serde_json::to_string(val)?),
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Normalize an incoming Arrow [`RecordBatch`] (e.g. from ADBC or native DB builders) so its schema,
/// field metadata, column order, and physical Arrow types match `delta_schema` exactly.
pub(crate) fn normalize_record_batch_for_delta(
    batch: &RecordBatch,
    delta_schema: &StructType,
) -> Result<RecordBatch> {
    let target_schema: Schema = delta_schema.try_into_arrow()?;
    if batch.schema().as_ref() == &target_schema {
        return Ok(batch.clone());
    }

    let source_schema = batch.schema();
    let mut columns: Vec<Arc<dyn Array>> = Vec::with_capacity(target_schema.fields().len());

    for target_field in target_schema.fields() {
        let col_idx = source_schema.index_of(target_field.name()).map_err(|_| {
            anyhow::anyhow!(
                "RecordBatch missing column '{}' required by Delta table schema",
                target_field.name()
            )
        })?;
        let col = batch.column(col_idx);
        let target_dt = target_field.data_type();

        if col.data_type() == target_dt {
            columns.push(col.clone());
        } else if matches!(col.data_type(), DataType::FixedSizeBinary(16))
            && matches!(target_dt, DataType::Utf8)
        {
            let fsb = col
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "Expected FixedSizeBinaryArray for '{}'",
                        target_field.name()
                    )
                })?;
            let formatted: StringArray = (0..fsb.len())
                .map(|i| {
                    if fsb.is_null(i) {
                        None
                    } else {
                        Some(format_uuid_bytes(fsb.value(i)))
                    }
                })
                .collect();
            columns.push(Arc::new(formatted));
        } else if matches!(
            col.data_type(),
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
        ) && matches!(target_dt, DataType::Utf8)
        {
            columns.push(list_array_to_json_strings(col, target_field.name())?);
        } else {
            let casted = cast(col, target_dt).map_err(|e| {
                anyhow::anyhow!(
                    "Failed to cast column '{}' from {:?} to {:?}: {}",
                    target_field.name(),
                    col.data_type(),
                    target_dt,
                    e
                )
            })?;
            columns.push(casted);
        }
    }

    Ok(RecordBatch::try_new(Arc::new(target_schema), columns)?)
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

    #[test]
    fn test_normalize_record_batch_for_delta_strips_metadata_and_casts_uuid_and_types() {
        use deltalake::arrow::datatypes::TimeUnit;
        use deltalake::kernel::StructField;
        use std::collections::HashMap;

        let mut uuid_meta = HashMap::new();
        uuid_meta.insert("MSSQL:type".to_string(), "UNIQUEIDENTIFIER".to_string());
        uuid_meta.insert("ARROW:extension:name".to_string(), "arrow.uuid".to_string());
        let mut int_meta = HashMap::new();
        int_meta.insert("MSSQL:type".to_string(), "INT".to_string());

        let src_schema = Arc::new(Schema::new(vec![
            Field::new("CustomerID", DataType::Int32, false).with_metadata(int_meta),
            Field::new("rowguid", DataType::FixedSizeBinary(16), false).with_metadata(uuid_meta),
            Field::new(
                "OrderDate",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("UnitPrice", DataType::Decimal128(19, 4), true),
        ]));

        let uuid_bytes: [u8; 16] = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let mut price_builder =
            Decimal128Builder::new().with_data_type(DataType::Decimal128(19, 4));
        price_builder.append_value(123_4500);
        let src_batch = RecordBatch::try_new(
            src_schema,
            vec![
                Arc::new(deltalake::arrow::array::Int32Array::from(vec![42])),
                Arc::new(
                    FixedSizeBinaryArray::try_from_iter(std::iter::once(uuid_bytes.as_slice()))
                        .unwrap(),
                ),
                Arc::new(
                    deltalake::arrow::array::TimestampMicrosecondArray::from(vec![Some(
                        1_700_000_000_000_000i64,
                    )])
                    .with_timezone("UTC"),
                ),
                Arc::new(price_builder.finish()),
            ],
        )
        .unwrap();

        // Case 1: Delta table expects Binary for FixedSizeBinary(16) and strips field metadata
        let delta_binary = StructType::try_new(vec![
            StructField::new("CustomerID", DeltaDataType::INTEGER, false),
            StructField::new("rowguid", DeltaDataType::BINARY, false),
            StructField::new("OrderDate", DeltaDataType::TIMESTAMP, true),
            StructField::new(
                "UnitPrice",
                DeltaDataType::Primitive(PrimitiveType::decimal(19, 4).unwrap()),
                true,
            ),
        ])
        .unwrap();
        let norm1 = normalize_record_batch_for_delta(&src_batch, &delta_binary).unwrap();
        assert!(norm1.schema().field(0).metadata().is_empty());
        assert!(norm1.schema().field(1).metadata().is_empty());
        assert_eq!(norm1.schema().field(1).data_type(), &DataType::Binary);

        // Case 2: Partitioned schema expects Int64, Utf8 UUID string, Utf8 timestamp, Decimal128(38,10)
        let delta_part = StructType::try_new(vec![
            StructField::new("CustomerID", DeltaDataType::LONG, true),
            StructField::new("rowguid", DeltaDataType::STRING, true),
            StructField::new("OrderDate", DeltaDataType::STRING, true),
            StructField::new(
                "UnitPrice",
                DeltaDataType::Primitive(
                    PrimitiveType::decimal(DECIMAL_PRECISION, DECIMAL_SCALE as u8).unwrap(),
                ),
                true,
            ),
        ])
        .unwrap();
        let norm2 = normalize_record_batch_for_delta(&src_batch, &delta_part).unwrap();
        assert_eq!(norm2.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(norm2.schema().field(1).data_type(), &DataType::Utf8);
        assert_eq!(norm2.schema().field(2).data_type(), &DataType::Utf8);
        assert_eq!(
            norm2.schema().field(3).data_type(),
            &DataType::Decimal128(DECIMAL_PRECISION, DECIMAL_SCALE)
        );
        let guid_arr = norm2
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(guid_arr.value(0), "01234567-89ab-cdef-0123-456789abcdef");
    }

    #[test]
    fn test_normalize_record_batch_for_delta_adbc_postgres_types() {
        use deltalake::arrow::array::{
            Date32Array, ListBuilder, StringBuilder, StringViewArray, TimestampMicrosecondArray,
        };
        use deltalake::arrow::datatypes::TimeUnit;
        use deltalake::kernel::StructField;

        let mut list_builder = ListBuilder::new(StringBuilder::new());
        list_builder.values().append_value("vip");
        list_builder.values().append_value("math");
        list_builder.append(true);
        list_builder.append(false);
        let list_arr = list_builder.finish();

        let src_schema = Arc::new(Schema::new(vec![
            Field::new("tags", list_arr.data_type().clone(), true),
            Field::new("note", DataType::Utf8View, true),
            Field::new("order_date", DataType::Date32, true),
            Field::new(
                "created_at",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
        ]));

        let src_batch = RecordBatch::try_new(
            src_schema,
            vec![
                Arc::new(list_arr),
                Arc::new(StringViewArray::from(vec![Some("hello"), None])),
                Arc::new(Date32Array::from(vec![Some(20485), Some(20486)])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(1_700_000_000_000_000i64),
                    None,
                ])),
            ],
        )
        .unwrap();

        let delta_schema = StructType::try_new(vec![
            StructField::new("tags", DeltaDataType::STRING, true),
            StructField::new("note", DeltaDataType::STRING, true),
            StructField::new("order_date", DeltaDataType::STRING, true),
            StructField::new("created_at", DeltaDataType::STRING, true),
        ])
        .unwrap();

        let normalized = normalize_record_batch_for_delta(&src_batch, &delta_schema).unwrap();
        let tags = normalized
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(tags.value(0), r#"["vip","math"]"#);
        assert!(tags.is_null(1));

        let notes = normalized
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(notes.value(0), "hello");
        assert!(notes.is_null(1));

        let dates = normalized
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(dates.value(0), "2026-02-01");
    }

    #[test]
    fn test_sql_type_to_delta_type_preserves_mssql_timestamp_and_postgres_variants() {
        // MSSQL legacy rowversion alias ("timestamp") must stay Binary
        assert_eq!(
            sql_type_to_delta_type("timestamp"),
            DeltaDataType::Primitive(PrimitiveType::Binary)
        );
        // Postgres information_schema emits explicit timezone qualifiers -> String
        assert_eq!(
            sql_type_to_delta_type("timestamp without time zone"),
            DeltaDataType::Primitive(PrimitiveType::String)
        );
        assert_eq!(
            sql_type_to_delta_type("timestamp with time zone"),
            DeltaDataType::Primitive(PrimitiveType::String)
        );
        assert_eq!(
            sql_type_to_delta_type("uuid"),
            DeltaDataType::Primitive(PrimitiveType::String)
        );
        assert_eq!(
            sql_type_to_delta_type("jsonb"),
            DeltaDataType::Primitive(PrimitiveType::String)
        );
        assert_eq!(
            sql_type_to_delta_type("ARRAY"),
            DeltaDataType::Primitive(PrimitiveType::String)
        );
    }

    #[test]
    fn test_sql_type_to_delta_type_oracle_types() {
        let dec = DeltaDataType::Primitive(
            PrimitiveType::decimal(DECIMAL_PRECISION, DECIMAL_SCALE as u8).unwrap(),
        );
        // Integer-like Oracle NUMBER(p,0) / NUMBER(p) with 1 <= p <= 18 -> Long
        for t in ["NUMBER(10,0)", "NUMBER(18,0)", "NUMBER(10)", "INTEGER"] {
            assert_eq!(
                sql_type_to_delta_type(t),
                DeltaDataType::Primitive(PrimitiveType::Long),
                "expected Long for {t}"
            );
        }
        // Decimal / oversized / unconstrained NUMBER -> Decimal(38, 10)
        for t in [
            "NUMBER(18,4)",
            "NUMBER(20,0)",
            "NUMBER",
            "NUMBER(19,0)",
            "NUMBER(0,0)",
        ] {
            assert_eq!(sql_type_to_delta_type(t), dec, "expected Decimal for {t}");
        }
        // Floating point -> Double
        for t in ["BINARY_FLOAT", "BINARY_DOUBLE"] {
            assert_eq!(
                sql_type_to_delta_type(t),
                DeltaDataType::Primitive(PrimitiveType::Double),
                "expected Double for {t}"
            );
        }
        // Binary & MSSQL rowversion timestamp -> Binary
        for t in ["RAW", "RAW(16)", "LONG RAW", "BFILE", "BLOB", "timestamp"] {
            assert_eq!(
                sql_type_to_delta_type(t),
                DeltaDataType::Primitive(PrimitiveType::Binary),
                "expected Binary for {t}"
            );
        }
        // Oracle timestamps & text/JSON -> String
        for t in [
            "TIMESTAMP(6)",
            "TIMESTAMP(6) WITH TIME ZONE",
            "TIMESTAMP(6) WITH LOCAL TIME ZONE",
            "DATE",
            "VARCHAR2",
            "NVARCHAR2",
            "CLOB",
            "NCLOB",
            "JSON",
        ] {
            assert_eq!(
                sql_type_to_delta_type(t),
                DeltaDataType::Primitive(PrimitiveType::String),
                "expected String for {t}"
            );
        }
    }
}
