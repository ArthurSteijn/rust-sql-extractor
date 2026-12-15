use anyhow::{Result, anyhow};
use arrow_array::RecordBatch;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Decimal128Builder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_schema::{DataType, Field, Schema};
use std::fmt::Write as _;
use std::sync::Arc;
use tiberius::{Column, ColumnType, Row};
use tracing::debug;

pub const ARROW_DECIMAL_PRECISION: u8 = 38;
pub const ARROW_DECIMAL_SCALE: i8 = 10;

/// Map a Tiberius TDS `ColumnType` to the exact Arrow `DataType` produced by the
/// `TypedRow` + `infer_schema` pipeline so Delta schemas remain 100% compatible.
pub fn column_type_to_arrow_type(col_type: ColumnType) -> DataType {
    match col_type {
        ColumnType::Int1
        | ColumnType::Int2
        | ColumnType::Int4
        | ColumnType::Int8
        | ColumnType::Intn => DataType::Int64,
        ColumnType::Float4 | ColumnType::Float8 | ColumnType::Floatn => DataType::Float64,
        ColumnType::Numericn | ColumnType::Decimaln | ColumnType::Money | ColumnType::Money4 => {
            DataType::Decimal128(ARROW_DECIMAL_PRECISION, ARROW_DECIMAL_SCALE)
        }
        ColumnType::Bit | ColumnType::Bitn => DataType::Boolean,
        ColumnType::BigVarBin | ColumnType::BigBinary | ColumnType::Image => DataType::Binary,
        _ => DataType::Utf8,
    }
}

/// Scale a `rust_decimal::Decimal` into an `i128` at fixed scale `ARROW_DECIMAL_SCALE` (10).
pub fn scale_decimal_to_i128(d: rust_decimal::Decimal) -> Result<i128> {
    let scale_u32 = u32::try_from(ARROW_DECIMAL_SCALE)
        .map_err(|_| anyhow!("Negative Decimal scale {} unsupported", ARROW_DECIMAL_SCALE))?;
    let rounded = d.round_dp(scale_u32);
    let diff = scale_u32.saturating_sub(rounded.scale());
    let factor = 10_i128
        .checked_pow(diff)
        .ok_or_else(|| anyhow!("Decimal scale factor overflow for {}", d))?;
    rounded
        .mantissa()
        .checked_mul(factor)
        .ok_or_else(|| anyhow!("Decimal128 overflow for {}", d))
}

enum ColumnBuilder {
    Int64(Int64Builder),
    Float64(Float64Builder),
    Decimal128(Decimal128Builder),
    Boolean(BooleanBuilder),
    Binary(BinaryBuilder),
    Utf8(StringBuilder),
}

impl ColumnBuilder {
    fn new(col_type: ColumnType, capacity: usize) -> Self {
        let cap = capacity.max(16);
        match column_type_to_arrow_type(col_type) {
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(cap)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(cap)),
            DataType::Decimal128(p, s) => Self::Decimal128(
                Decimal128Builder::with_capacity(cap).with_data_type(DataType::Decimal128(p, s)),
            ),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(cap)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(cap, cap * 16)),
            _ => Self::Utf8(StringBuilder::with_capacity(cap, cap * 16)),
        }
    }

    fn finish_and_reset(&mut self, capacity: usize) -> Arc<dyn arrow_array::Array> {
        let cap = capacity.max(16);
        match self {
            Self::Int64(b) => {
                let arr = std::mem::replace(b, Int64Builder::with_capacity(cap)).finish();
                Arc::new(arr)
            }
            Self::Float64(b) => {
                let arr = std::mem::replace(b, Float64Builder::with_capacity(cap)).finish();
                Arc::new(arr)
            }
            Self::Decimal128(b) => {
                let dt = DataType::Decimal128(ARROW_DECIMAL_PRECISION, ARROW_DECIMAL_SCALE);
                let arr =
                    std::mem::replace(b, Decimal128Builder::with_capacity(cap).with_data_type(dt))
                        .finish();
                Arc::new(arr)
            }
            Self::Boolean(b) => {
                let arr = std::mem::replace(b, BooleanBuilder::with_capacity(cap)).finish();
                Arc::new(arr)
            }
            Self::Binary(b) => {
                let arr =
                    std::mem::replace(b, BinaryBuilder::with_capacity(cap, cap * 16)).finish();
                Arc::new(arr)
            }
            Self::Utf8(b) => {
                let arr =
                    std::mem::replace(b, StringBuilder::with_capacity(cap, cap * 16)).finish();
                Arc::new(arr)
            }
        }
    }
}

/// Accumulates `tiberius::Row`s directly into column-oriented Arrow `ArrayBuilder`s
/// with zero intermediate `TypedRow` or `CellValue` allocations.
pub struct RowBatchBuilder {
    schema: Arc<Schema>,
    col_names: Vec<String>,
    col_types: Vec<ColumnType>,
    builders: Vec<ColumnBuilder>,
    capacity: usize,
    row_count: usize,
    scratch: String,
}

impl RowBatchBuilder {
    /// Construct a `RowBatchBuilder` from Tiberius column metadata.
    pub fn from_columns(cols: &[Column], capacity: usize) -> Self {
        let names_and_types: Vec<(String, ColumnType)> = cols
            .iter()
            .map(|c| (c.name().to_string(), c.column_type()))
            .collect();
        Self::from_names_and_types(&names_and_types, capacity)
    }

    /// Construct a `RowBatchBuilder` from `(column_name, ColumnType)` pairs.
    pub fn from_names_and_types(cols: &[(String, ColumnType)], capacity: usize) -> Self {
        let cap = capacity.max(16);
        let mut fields = Vec::with_capacity(cols.len());
        let mut col_names = Vec::with_capacity(cols.len());
        let mut col_types = Vec::with_capacity(cols.len());
        let mut builders = Vec::with_capacity(cols.len());

        for (name, col_type) in cols {
            fields.push(Field::new(name, column_type_to_arrow_type(*col_type), true));
            col_names.push(name.clone());
            col_types.push(*col_type);
            builders.push(ColumnBuilder::new(*col_type, cap));
        }

        Self {
            schema: Arc::new(Schema::new(fields)),
            col_names,
            col_types,
            builders,
            capacity: cap,
            row_count: 0,
            scratch: String::with_capacity(64),
        }
    }

    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    pub fn len(&self) -> usize {
        self.row_count
    }

    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    /// Decode every column of `row` directly into its pre-typed Arrow builder.
    pub fn append_row(&mut self, row: &Row) -> Result<()> {
        for idx in 0..self.col_types.len() {
            let col_type = self.col_types[idx];
            match (&mut self.builders[idx], col_type) {
                (ColumnBuilder::Int64(b), ColumnType::Int1) => {
                    b.append_option(row.get::<u8, _>(idx).map(|v| v as i64));
                }
                (ColumnBuilder::Int64(b), ColumnType::Int2) => {
                    b.append_option(row.get::<i16, _>(idx).map(|v| v as i64));
                }
                (ColumnBuilder::Int64(b), ColumnType::Int4) => {
                    b.append_option(row.get::<i32, _>(idx).map(|v| v as i64));
                }
                (ColumnBuilder::Int64(b), ColumnType::Int8) => {
                    b.append_option(row.get::<i64, _>(idx));
                }
                (ColumnBuilder::Int64(b), _) => {
                    if let Ok(Some(v)) = row.try_get::<i64, _>(idx) {
                        b.append_value(v);
                    } else if let Ok(Some(v)) = row.try_get::<i32, _>(idx) {
                        b.append_value(v as i64);
                    } else if let Ok(Some(v)) = row.try_get::<i16, _>(idx) {
                        b.append_value(v as i64);
                    } else if let Ok(Some(v)) = row.try_get::<u8, _>(idx) {
                        b.append_value(v as i64);
                    } else {
                        b.append_null();
                    }
                }
                (ColumnBuilder::Float64(b), ColumnType::Float4) => {
                    b.append_option(row.get::<f32, _>(idx).map(|v| v as f64));
                }
                (ColumnBuilder::Float64(b), ColumnType::Float8) => {
                    b.append_option(row.get::<f64, _>(idx));
                }
                (ColumnBuilder::Float64(b), _) => {
                    if let Ok(Some(v)) = row.try_get::<f64, _>(idx) {
                        b.append_value(v);
                    } else if let Ok(Some(v)) = row.try_get::<f32, _>(idx) {
                        b.append_value(v as f64);
                    } else {
                        b.append_null();
                    }
                }
                (ColumnBuilder::Decimal128(b), ColumnType::Money | ColumnType::Money4) => {
                    match row.try_get::<rust_decimal::Decimal, _>(idx) {
                        Ok(Some(d)) => b.append_value(scale_decimal_to_i128(d)?),
                        Ok(None) => b.append_null(),
                        Err(_) => match row.try_get::<f64, _>(idx) {
                            Ok(Some(v)) => match rust_decimal::Decimal::try_from(v) {
                                Ok(d) => b.append_value(scale_decimal_to_i128(d.round_dp(4))?),
                                Err(_) => b.append_null(),
                            },
                            _ => b.append_null(),
                        },
                    }
                }
                (ColumnBuilder::Decimal128(b), _) => {
                    match row.try_get::<rust_decimal::Decimal, _>(idx) {
                        Ok(Some(d)) => b.append_value(scale_decimal_to_i128(d)?),
                        Ok(None) => b.append_null(),
                        Err(_) => match row.try_get::<f64, _>(idx) {
                            Ok(Some(v)) => match rust_decimal::Decimal::try_from(v) {
                                Ok(d) => b.append_value(scale_decimal_to_i128(d)?),
                                Err(_) => b.append_null(),
                            },
                            _ => b.append_null(),
                        },
                    }
                }
                (ColumnBuilder::Boolean(b), _) => match row.try_get::<bool, _>(idx) {
                    Ok(Some(v)) => b.append_value(v),
                    _ => b.append_null(),
                },
                (ColumnBuilder::Binary(b), _) => match row.get::<&[u8], _>(idx) {
                    Some(bytes) => b.append_value(bytes),
                    None => b.append_null(),
                },
                (
                    ColumnBuilder::Utf8(b),
                    ColumnType::NChar
                    | ColumnType::BigVarChar
                    | ColumnType::NVarchar
                    | ColumnType::Text
                    | ColumnType::NText
                    | ColumnType::Xml
                    | ColumnType::BigChar,
                ) => match row.try_get::<&str, _>(idx) {
                    Ok(Some(s)) => b.append_value(s),
                    _ => b.append_null(),
                },
                (ColumnBuilder::Utf8(b), ColumnType::Guid) => {
                    match row.get::<tiberius::Uuid, _>(idx) {
                        Some(g) => {
                            self.scratch.clear();
                            let _ = write!(&mut self.scratch, "{g}");
                            b.append_value(&self.scratch);
                        }
                        None => b.append_null(),
                    }
                }
                (
                    ColumnBuilder::Utf8(b),
                    ColumnType::Datetime
                    | ColumnType::Datetime2
                    | ColumnType::Datetime4
                    | ColumnType::Datetimen,
                ) => match row.get::<chrono::NaiveDateTime, _>(idx) {
                    Some(dt) => {
                        self.scratch.clear();
                        let _ = write!(&mut self.scratch, "{}", dt.format("%Y-%m-%d %H:%M:%S%.f"));
                        b.append_value(&self.scratch);
                    }
                    None => b.append_null(),
                },
                (ColumnBuilder::Utf8(b), ColumnType::DatetimeOffsetn) => {
                    match row.get::<chrono::DateTime<chrono::FixedOffset>, _>(idx) {
                        Some(dt) => {
                            self.scratch.clear();
                            let _ = write!(&mut self.scratch, "{}", dt.to_rfc3339());
                            b.append_value(&self.scratch);
                        }
                        None => b.append_null(),
                    }
                }
                (ColumnBuilder::Utf8(b), ColumnType::Daten) => {
                    match row.get::<chrono::NaiveDate, _>(idx) {
                        Some(d) => {
                            self.scratch.clear();
                            let _ = write!(&mut self.scratch, "{d}");
                            b.append_value(&self.scratch);
                        }
                        None => b.append_null(),
                    }
                }
                (ColumnBuilder::Utf8(b), ColumnType::Timen) => {
                    match row.get::<chrono::NaiveTime, _>(idx) {
                        Some(t) => {
                            self.scratch.clear();
                            let _ = write!(&mut self.scratch, "{}", t.format("%H:%M:%S%.f"));
                            b.append_value(&self.scratch);
                        }
                        None => b.append_null(),
                    }
                }
                (ColumnBuilder::Utf8(b), other_type) => {
                    debug!(
                        "unknown column type for {}: {:?}, falling back to scalar/null",
                        self.col_names[idx], other_type
                    );
                    if let Ok(Some(v)) = row.try_get::<&str, _>(idx) {
                        b.append_value(v);
                    } else if let Ok(Some(v)) = row.try_get::<bool, _>(idx) {
                        self.scratch.clear();
                        let _ = write!(&mut self.scratch, "{v}");
                        b.append_value(&self.scratch);
                    } else if let Ok(Some(v)) = row.try_get::<i64, _>(idx) {
                        self.scratch.clear();
                        let _ = write!(&mut self.scratch, "{v}");
                        b.append_value(&self.scratch);
                    } else if let Ok(Some(v)) = row.try_get::<f64, _>(idx) {
                        self.scratch.clear();
                        let _ = write!(&mut self.scratch, "{v}");
                        b.append_value(&self.scratch);
                    } else {
                        b.append_null();
                    }
                }
            }
        }
        self.row_count += 1;
        Ok(())
    }

    /// Finalize accumulated columns into an Arrow `RecordBatch` and reset row count to 0.
    pub fn finish_batch(&mut self) -> Result<RecordBatch> {
        let cap = self.capacity;
        let columns: Vec<Arc<dyn arrow_array::Array>> = self
            .builders
            .iter_mut()
            .map(|b| b.finish_and_reset(cap))
            .collect();
        self.row_count = 0;
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use std::str::FromStr;

    #[test]
    fn test_column_type_to_arrow_type_parity() {
        assert_eq!(column_type_to_arrow_type(ColumnType::Int1), DataType::Int64);
        assert_eq!(column_type_to_arrow_type(ColumnType::Int2), DataType::Int64);
        assert_eq!(column_type_to_arrow_type(ColumnType::Int4), DataType::Int64);
        assert_eq!(column_type_to_arrow_type(ColumnType::Int8), DataType::Int64);
        assert_eq!(column_type_to_arrow_type(ColumnType::Intn), DataType::Int64);

        assert_eq!(
            column_type_to_arrow_type(ColumnType::Float4),
            DataType::Float64
        );
        assert_eq!(
            column_type_to_arrow_type(ColumnType::Float8),
            DataType::Float64
        );
        assert_eq!(
            column_type_to_arrow_type(ColumnType::Floatn),
            DataType::Float64
        );

        assert_eq!(
            column_type_to_arrow_type(ColumnType::Decimaln),
            DataType::Decimal128(38, 10)
        );
        assert_eq!(
            column_type_to_arrow_type(ColumnType::Money),
            DataType::Decimal128(38, 10)
        );
        assert_eq!(
            column_type_to_arrow_type(ColumnType::Bitn),
            DataType::Boolean
        );
        assert_eq!(
            column_type_to_arrow_type(ColumnType::BigVarBin),
            DataType::Binary
        );
        assert_eq!(
            column_type_to_arrow_type(ColumnType::NVarchar),
            DataType::Utf8
        );
        assert_eq!(
            column_type_to_arrow_type(ColumnType::Datetime2),
            DataType::Utf8
        );
        assert_eq!(column_type_to_arrow_type(ColumnType::Guid), DataType::Utf8);
    }

    #[test]
    fn test_scale_decimal_to_i128() {
        let d = Decimal::from_str("123.45").unwrap();
        assert_eq!(scale_decimal_to_i128(d).unwrap(), 1_234_500_000_000);

        let neg = Decimal::from_str("-0.0001").unwrap();
        assert_eq!(scale_decimal_to_i128(neg).unwrap(), -1_000_000);

        let rounded = Decimal::from_str("1.1234567890123").unwrap();
        assert_eq!(scale_decimal_to_i128(rounded).unwrap(), 11_234_567_890);
    }

    #[test]
    fn test_row_batch_builder_from_types_and_reset() {
        let mut builder = RowBatchBuilder::from_names_and_types(
            &[
                ("id".to_string(), ColumnType::Int4),
                ("amount".to_string(), ColumnType::Decimaln),
                ("name".to_string(), ColumnType::NVarchar),
                ("active".to_string(), ColumnType::Bitn),
                ("raw".to_string(), ColumnType::BigVarBin),
                ("score".to_string(), ColumnType::Float8),
            ],
            128,
        );
        assert!(builder.is_empty());
        assert_eq!(builder.schema().fields().len(), 6);
        assert_eq!(builder.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(
            builder.schema().field(1).data_type(),
            &DataType::Decimal128(38, 10)
        );
        assert_eq!(builder.schema().field(2).data_type(), &DataType::Utf8);
        assert_eq!(builder.schema().field(3).data_type(), &DataType::Boolean);
        assert_eq!(builder.schema().field(4).data_type(), &DataType::Binary);
        assert_eq!(builder.schema().field(5).data_type(), &DataType::Float64);

        let batch = builder.finish_batch().unwrap();
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 6);
        assert!(builder.is_empty());
    }
}
