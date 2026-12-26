use crate::connectors::oracle_connector::json_value_to_serde;
use crate::connectors::{ARROW_DECIMAL_PRECISION, ARROW_DECIMAL_SCALE, scale_decimal_to_i128};
use anyhow::{Result, anyhow};
use arrow_array::RecordBatch;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Decimal128Builder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_schema::{DataType, Field, Schema};
use oracledb::{
    DB_TYPE_BINARY_DOUBLE, DB_TYPE_BINARY_FLOAT, DB_TYPE_BINARY_INTEGER, DB_TYPE_BOOLEAN,
    DB_TYPE_DATE, DB_TYPE_INTERVAL_DS, DB_TYPE_INTERVAL_YM, DB_TYPE_JSON, DB_TYPE_NUMBER,
    DB_TYPE_TIMESTAMP, DB_TYPE_TIMESTAMP_LTZ, DB_TYPE_TIMESTAMP_TZ, DB_TYPE_VECTOR, DbType,
    JsonValue, Metadata, OracleIntervalDS, OracleIntervalYM, OracleNumber, OracleTimestamp, Row,
    Vector,
};
use rust_decimal::Decimal;
use std::str::FromStr;
use std::sync::Arc;

/// Map an Oracle `(DbType, precision, scale)` triple to the exact Arrow 59 `DataType`
/// produced by `OracleConnector` + `infer_schema` so Delta schemas stay identical.
pub fn oracle_type_to_arrow_type(db_type: &DbType, precision: u8, scale: i8) -> DataType {
    if db_type == DB_TYPE_BOOLEAN {
        return DataType::Boolean;
    }
    if db_type == DB_TYPE_BINARY_INTEGER {
        return DataType::Int64;
    }
    if db_type == DB_TYPE_NUMBER {
        if scale == 0 && precision > 0 && precision <= 18 {
            return DataType::Int64;
        }
        return DataType::Decimal128(ARROW_DECIMAL_PRECISION, ARROW_DECIMAL_SCALE);
    }
    if db_type == DB_TYPE_BINARY_FLOAT || db_type == DB_TYPE_BINARY_DOUBLE {
        return DataType::Float64;
    }
    if db_type.is_binary_type() {
        return DataType::Binary;
    }
    DataType::Utf8
}

/// Map an `oracledb::Metadata` column descriptor to an Arrow 59 `DataType`.
pub fn oracle_metadata_to_arrow_type(meta: &Metadata) -> DataType {
    oracle_type_to_arrow_type(meta.db_type(), meta.precision(), meta.scale())
}

enum OracleColumnBuilder {
    Int64(Int64Builder),
    Float64(Float64Builder),
    Decimal128(Decimal128Builder),
    Boolean(BooleanBuilder),
    Binary(BinaryBuilder),
    Utf8(StringBuilder),
}

impl OracleColumnBuilder {
    fn new(data_type: &DataType, capacity: usize) -> Self {
        let cap = capacity.max(16);
        match data_type {
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(cap)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(cap)),
            DataType::Decimal128(p, s) => Self::Decimal128(
                Decimal128Builder::with_capacity(cap).with_data_type(DataType::Decimal128(*p, *s)),
            ),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(cap)),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(cap, cap * 16)),
            _ => Self::Utf8(StringBuilder::with_capacity(cap, cap * 16)),
        }
    }

    #[cfg(test)]
    fn append_null(&mut self) {
        match self {
            Self::Int64(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Decimal128(b) => b.append_null(),
            Self::Boolean(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
            Self::Utf8(b) => b.append_null(),
        }
    }

    fn finish_and_reset(&mut self, capacity: usize) -> Arc<dyn arrow_array::Array> {
        let cap = capacity.max(16);
        match self {
            Self::Int64(b) => {
                Arc::new(std::mem::replace(b, Int64Builder::with_capacity(cap)).finish())
            }
            Self::Float64(b) => {
                Arc::new(std::mem::replace(b, Float64Builder::with_capacity(cap)).finish())
            }
            Self::Decimal128(b) => {
                let dt = DataType::Decimal128(ARROW_DECIMAL_PRECISION, ARROW_DECIMAL_SCALE);
                Arc::new(
                    std::mem::replace(b, Decimal128Builder::with_capacity(cap).with_data_type(dt))
                        .finish(),
                )
            }
            Self::Boolean(b) => {
                Arc::new(std::mem::replace(b, BooleanBuilder::with_capacity(cap)).finish())
            }
            Self::Binary(b) => {
                Arc::new(std::mem::replace(b, BinaryBuilder::with_capacity(cap, cap * 16)).finish())
            }
            Self::Utf8(b) => {
                Arc::new(std::mem::replace(b, StringBuilder::with_capacity(cap, cap * 16)).finish())
            }
        }
    }
}

/// Accumulates Oracle rows directly into column-oriented Arrow 59 builders
/// with zero intermediate `CellValue` / `TypedRow` allocations.
pub struct OracleRowBatchBuilder {
    schema: Arc<Schema>,
    db_types: Vec<&'static DbType>,
    builders: Vec<OracleColumnBuilder>,
    capacity: usize,
    row_count: usize,
}

impl OracleRowBatchBuilder {
    /// Construct a builder from Oracle cursor column metadata.
    pub fn new(cols: &[Metadata], batch_size: usize) -> Self {
        let specs: Vec<(String, &'static DbType, u8, i8)> = cols
            .iter()
            .map(|m| (m.name().to_string(), m.db_type(), m.precision(), m.scale()))
            .collect();
        Self::from_specs(&specs, batch_size)
    }

    /// Construct a builder from explicit `(name, db_type, precision, scale)` tuples.
    pub fn from_specs(cols: &[(String, &'static DbType, u8, i8)], batch_size: usize) -> Self {
        let cap = batch_size.max(16);
        let mut fields = Vec::with_capacity(cols.len());
        let mut db_types = Vec::with_capacity(cols.len());
        let mut builders = Vec::with_capacity(cols.len());

        for (name, db_type, precision, scale) in cols {
            let dt = oracle_type_to_arrow_type(db_type, *precision, *scale);
            fields.push(Field::new(name, dt.clone(), true));
            db_types.push(*db_type);
            builders.push(OracleColumnBuilder::new(&dt, cap));
        }

        Self {
            schema: Arc::new(Schema::new(fields)),
            db_types,
            builders,
            capacity: cap,
            row_count: 0,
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

    /// Decode a single `oracledb::Row` directly into the Arrow column builders.
    pub fn push_row(&mut self, row: &Row) -> Result<()> {
        for idx in 0..self.db_types.len() {
            let db_type = self.db_types[idx];
            match &mut self.builders[idx] {
                OracleColumnBuilder::Int64(b) => {
                    b.append_option(row.get::<Option<i64>>(idx)?);
                }
                OracleColumnBuilder::Float64(b) => {
                    if db_type == DB_TYPE_BINARY_FLOAT {
                        b.append_option(row.get::<Option<f32>>(idx)?.map(f64::from));
                    } else {
                        b.append_option(row.get::<Option<f64>>(idx)?);
                    }
                }
                OracleColumnBuilder::Decimal128(b) => {
                    match row.get::<Option<OracleNumber>>(idx)? {
                        Some(num) => {
                            let s = num.to_string();
                            let dec = Decimal::from_str(&s).map_err(|e| {
                                anyhow!("Failed to parse Oracle NUMBER '{}' as Decimal: {}", s, e)
                            })?;
                            b.append_value(scale_decimal_to_i128(dec)?);
                        }
                        None => b.append_null(),
                    }
                }
                OracleColumnBuilder::Boolean(b) => {
                    b.append_option(row.get::<Option<bool>>(idx)?);
                }
                OracleColumnBuilder::Binary(b) => {
                    b.append_option(row.get::<Option<Vec<u8>>>(idx)?);
                }
                OracleColumnBuilder::Utf8(b) => {
                    if db_type == DB_TYPE_DATE
                        || db_type == DB_TYPE_TIMESTAMP
                        || db_type == DB_TYPE_TIMESTAMP_TZ
                        || db_type == DB_TYPE_TIMESTAMP_LTZ
                    {
                        match row.get::<Option<OracleTimestamp>>(idx)? {
                            Some(ts) => b.append_value(ts.to_string()),
                            None => b.append_null(),
                        }
                    } else if db_type == DB_TYPE_JSON {
                        match row.get::<Option<JsonValue>>(idx)? {
                            Some(v) => {
                                b.append_value(serde_json::to_string(&json_value_to_serde(&v))?);
                            }
                            None => b.append_null(),
                        }
                    } else if db_type == DB_TYPE_INTERVAL_DS {
                        match row.get::<Option<OracleIntervalDS>>(idx)? {
                            Some(iv) => b.append_value(iv.to_string()),
                            None => b.append_null(),
                        }
                    } else if db_type == DB_TYPE_INTERVAL_YM {
                        match row.get::<Option<OracleIntervalYM>>(idx)? {
                            Some(iv) => b.append_value(iv.to_string()),
                            None => b.append_null(),
                        }
                    } else if db_type == DB_TYPE_VECTOR {
                        match row.get::<Option<Vector>>(idx)? {
                            Some(vec_val) => b.append_value(format!("{vec_val:?}")),
                            None => b.append_null(),
                        }
                    } else {
                        b.append_option(row.get::<Option<String>>(idx)?);
                    }
                }
            }
        }
        self.row_count += 1;
        Ok(())
    }

    /// Flush accumulated rows into an Arrow `RecordBatch`, resetting builders for the next batch.
    /// Returns `Ok(None)` when no rows have been accumulated.
    pub fn finish_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.row_count == 0 {
            return Ok(None);
        }
        let cap = self.capacity;
        let arrays: Vec<Arc<dyn arrow_array::Array>> = self
            .builders
            .iter_mut()
            .map(|b| b.finish_and_reset(cap))
            .collect();
        self.row_count = 0;
        let batch = RecordBatch::try_new(self.schema.clone(), arrays)
            .map_err(|e| anyhow!("Failed to construct Oracle Arrow RecordBatch: {}", e))?;
        Ok(Some(batch))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::Connector;
    use crate::connectors::oracle_connector::OracleConnector;
    use arrow_array::{
        Array, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray,
    };
    use oracledb::{DB_TYPE_BLOB, DB_TYPE_CLOB, DB_TYPE_LONG_RAW, DB_TYPE_RAW, DB_TYPE_VARCHAR};

    #[test]
    fn test_oracle_type_to_arrow_type_mapping() {
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_NUMBER, 10, 0),
            DataType::Int64
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_NUMBER, 18, 0),
            DataType::Int64
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_NUMBER, 19, 0),
            DataType::Decimal128(38, 10)
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_NUMBER, 18, 4),
            DataType::Decimal128(38, 10)
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_NUMBER, 0, -127),
            DataType::Decimal128(38, 10)
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_BINARY_INTEGER, 0, 0),
            DataType::Int64
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_BINARY_FLOAT, 0, 0),
            DataType::Float64
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_BINARY_DOUBLE, 0, 0),
            DataType::Float64
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_BLOB, 0, 0),
            DataType::Binary
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_RAW, 16, 0),
            DataType::Binary
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_LONG_RAW, 0, 0),
            DataType::Binary
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_BOOLEAN, 0, 0),
            DataType::Boolean
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_DATE, 0, 0),
            DataType::Utf8
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_TIMESTAMP, 0, 6),
            DataType::Utf8
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_TIMESTAMP_TZ, 0, 6),
            DataType::Utf8
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_VARCHAR, 50, 0),
            DataType::Utf8
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_CLOB, 0, 0),
            DataType::Utf8
        );
        assert_eq!(
            oracle_type_to_arrow_type(DB_TYPE_JSON, 0, 0),
            DataType::Utf8
        );
    }

    #[test]
    fn test_oracle_row_batch_builder_append_and_flush_across_batches() {
        let mut builder = OracleRowBatchBuilder::from_specs(
            &[
                ("ID".to_string(), DB_TYPE_NUMBER, 10, 0),
                ("AMOUNT".to_string(), DB_TYPE_NUMBER, 18, 4),
                ("SCORE".to_string(), DB_TYPE_BINARY_DOUBLE, 0, 0),
                ("ACTIVE".to_string(), DB_TYPE_BOOLEAN, 0, 0),
                ("PAYLOAD".to_string(), DB_TYPE_BLOB, 0, 0),
                ("NAME".to_string(), DB_TYPE_VARCHAR, 100, 0),
            ],
            16,
        );
        assert!(builder.is_empty());
        assert!(builder.finish_batch().unwrap().is_none());

        // Batch 1: populated row + null row
        if let OracleColumnBuilder::Int64(b) = &mut builder.builders[0] {
            b.append_value(42);
        }
        if let OracleColumnBuilder::Decimal128(b) = &mut builder.builders[1] {
            b.append_value(
                scale_decimal_to_i128(Decimal::from_str("12500.5000").unwrap()).unwrap(),
            );
        }
        if let OracleColumnBuilder::Float64(b) = &mut builder.builders[2] {
            b.append_value(9.25);
        }
        if let OracleColumnBuilder::Boolean(b) = &mut builder.builders[3] {
            b.append_value(true);
        }
        if let OracleColumnBuilder::Binary(b) = &mut builder.builders[4] {
            b.append_value(b"\xDE\xAD\xBE\xEF");
        }
        if let OracleColumnBuilder::Utf8(b) = &mut builder.builders[5] {
            b.append_value("alice");
        }
        builder.row_count += 1;

        for b in &mut builder.builders {
            b.append_null();
        }
        builder.row_count += 1;

        assert_eq!(builder.len(), 2);
        let batch1 = builder.finish_batch().unwrap().unwrap();
        assert_eq!(batch1.num_rows(), 2);
        assert!(builder.is_empty());

        let ids = batch1
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 42);
        assert!(ids.is_null(1));

        let amounts = batch1
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(amounts.value(0), 125_005_000_000_000i128);
        assert!(amounts.is_null(1));

        let scores = batch1
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((scores.value(0) - 9.25).abs() < f64::EPSILON);
        assert!(scores.is_null(1));

        let active = batch1
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(active.value(0));
        assert!(active.is_null(1));

        let payload = batch1
            .column(4)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(payload.value(0), b"\xDE\xAD\xBE\xEF");
        assert!(payload.is_null(1));

        let names = batch1
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alice");
        assert!(names.is_null(1));

        // Batch 2: verify reset works cleanly
        if let OracleColumnBuilder::Int64(b) = &mut builder.builders[0] {
            b.append_value(99);
        }
        for b in &mut builder.builders[1..] {
            b.append_null();
        }
        builder.row_count += 1;

        let batch2 = builder.finish_batch().unwrap().unwrap();
        assert_eq!(batch2.num_rows(), 1);
        let ids2 = batch2
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids2.value(0), 99);
        assert!(builder.finish_batch().unwrap().is_none());
    }

    #[test]
    fn test_oracle_connector_supports_arrow_stream() {
        let conn = OracleConnector::new("oracle://u:p@localhost:1521/FREEPDB1");
        assert!(conn.supports_arrow_stream());
    }
}
