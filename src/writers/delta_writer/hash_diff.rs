use super::merge::cell_dedup_key;
use crate::types::{CellValue, TypedRow};
use anyhow::Result;
use deltalake::DeltaTable;
use deltalake::arrow::array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray,
    StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use deltalake::arrow::datatypes::DataType;
use deltalake::datafusion::prelude::SessionContext;
use rust_decimal::Decimal;
use std::collections::HashMap;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HashDiffMetrics {
    pub unchanged: usize,
    pub inserted: usize,
    pub updated: usize,
    pub deleted: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExistingHashEntry {
    pub hash: String,
    pub pk_values: Vec<CellValue>,
}

/// Build a canonical deduplication key and owned PK values for `row`.
/// Returns `None` if any primary key column is missing or null.
pub fn build_row_pk_key(
    primary_keys: &[String],
    row: &TypedRow,
) -> Option<(String, Vec<CellValue>)> {
    if primary_keys.is_empty() {
        return None;
    }
    let mut key = String::new();
    let mut pk_values = Vec::with_capacity(primary_keys.len());
    for (idx, pk) in primary_keys.iter().enumerate() {
        let val = row.get(pk)?;
        if val.is_null() {
            return None;
        }
        if idx > 0 {
            key.push('\x1f');
        }
        key.push_str(&cell_dedup_key(val));
        pk_values.push(val.clone());
    }
    Some((key, pk_values))
}

/// Convert a single cell from an Arrow `Array` at `row_idx` into the matching [`CellValue`].
pub fn arrow_cell_to_cell_value(col: &dyn Array, row_idx: usize) -> Result<CellValue> {
    if col.is_null(row_idx) {
        return Ok(CellValue::Null);
    }
    match col.data_type() {
        DataType::Int8 => {
            let a = col.as_any().downcast_ref::<Int8Array>().expect("Int8Array");
            Ok(CellValue::Int64(a.value(row_idx) as i64))
        }
        DataType::Int16 => {
            let a = col
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("Int16Array");
            Ok(CellValue::Int64(a.value(row_idx) as i64))
        }
        DataType::Int32 => {
            let a = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32Array");
            Ok(CellValue::Int64(a.value(row_idx) as i64))
        }
        DataType::Int64 => {
            let a = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array");
            Ok(CellValue::Int64(a.value(row_idx)))
        }
        DataType::UInt8 => {
            let a = col
                .as_any()
                .downcast_ref::<UInt8Array>()
                .expect("UInt8Array");
            Ok(CellValue::Int64(a.value(row_idx) as i64))
        }
        DataType::UInt16 => {
            let a = col
                .as_any()
                .downcast_ref::<UInt16Array>()
                .expect("UInt16Array");
            Ok(CellValue::Int64(a.value(row_idx) as i64))
        }
        DataType::UInt32 => {
            let a = col
                .as_any()
                .downcast_ref::<UInt32Array>()
                .expect("UInt32Array");
            Ok(CellValue::Int64(a.value(row_idx) as i64))
        }
        DataType::UInt64 => {
            let a = col
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("UInt64Array");
            Ok(CellValue::Int64(i64::try_from(a.value(row_idx))?))
        }
        DataType::Float32 => {
            let a = col
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("Float32Array");
            Ok(CellValue::Float64(a.value(row_idx) as f64))
        }
        DataType::Float64 => {
            let a = col
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("Float64Array");
            Ok(CellValue::Float64(a.value(row_idx)))
        }
        DataType::Boolean => {
            let a = col
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("BooleanArray");
            Ok(CellValue::Bool(a.value(row_idx)))
        }
        DataType::Decimal128(_, scale) => {
            let a = col
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128Array");
            let s = u32::try_from(*scale)
                .map_err(|_| anyhow::anyhow!("Negative Decimal scale {} unsupported", scale))?;
            let d = Decimal::from_i128_with_scale(a.value(row_idx), s);
            Ok(CellValue::Decimal(d.normalize()))
        }
        DataType::Utf8 => {
            let a = col
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("StringArray");
            Ok(CellValue::Str(a.value(row_idx).to_string()))
        }
        DataType::LargeUtf8 => {
            let a = col
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("LargeStringArray");
            Ok(CellValue::Str(a.value(row_idx).to_string()))
        }
        DataType::Utf8View => {
            let a = col
                .as_any()
                .downcast_ref::<StringViewArray>()
                .expect("StringViewArray");
            Ok(CellValue::Str(a.value(row_idx).to_string()))
        }
        DataType::Binary => {
            let a = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("BinaryArray");
            Ok(CellValue::Bytes(a.value(row_idx).to_vec()))
        }
        DataType::LargeBinary => {
            let a = col
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("LargeBinaryArray");
            Ok(CellValue::Bytes(a.value(row_idx).to_vec()))
        }
        DataType::BinaryView => {
            let a = col
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .expect("BinaryViewArray");
            Ok(CellValue::Bytes(a.value(row_idx).to_vec()))
        }
        other => anyhow::bail!(
            "Unsupported primary key Arrow type for hash diff: {:?}",
            other
        ),
    }
}

fn quote_df_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Read `(primary_keys..., _hash)` from an existing Delta table via DataFusion.
/// Returns `Ok(None)` if the table does not contain `_hash` or any primary key column
/// (forcing a clean baseline load).
pub async fn load_existing_hashes(
    table: &DeltaTable,
    primary_keys: &[String],
) -> Result<Option<HashMap<String, ExistingHashEntry>>> {
    if primary_keys.is_empty() || table.version().is_none() {
        return Ok(None);
    }

    let delta_schema = table.snapshot()?.schema();
    if delta_schema.field("_hash").is_none() {
        return Ok(None);
    }
    for pk in primary_keys {
        if delta_schema.field(pk).is_none() {
            return Ok(None);
        }
    }

    let ctx = SessionContext::new();
    table.update_datafusion_session(&ctx.state())?;
    let provider = table.table_provider().await?;
    ctx.register_table("target_table", provider)?;

    let mut select_cols: Vec<String> = primary_keys.iter().map(|c| quote_df_ident(c)).collect();
    select_cols.push(quote_df_ident("_hash"));
    let sql = format!("SELECT {} FROM target_table", select_cols.join(", "));
    let batches = ctx.sql(&sql).await?.collect().await?;

    let pk_len = primary_keys.len();
    let mut index = HashMap::new();

    for batch in &batches {
        let hash_col = batch.column(pk_len);
        for row_idx in 0..batch.num_rows() {
            let hash_cell = arrow_cell_to_cell_value(hash_col.as_ref(), row_idx)?;
            let Some(hash_str) = hash_cell.as_str().map(str::to_string) else {
                continue;
            };

            let mut key = String::new();
            let mut pk_values = Vec::with_capacity(pk_len);
            let mut missing_pk = false;

            for col_idx in 0..pk_len {
                let cell = arrow_cell_to_cell_value(batch.column(col_idx).as_ref(), row_idx)?;
                if cell.is_null() {
                    missing_pk = true;
                    break;
                }
                if col_idx > 0 {
                    key.push('\x1f');
                }
                key.push_str(&cell_dedup_key(&cell));
                pk_values.push(cell);
            }

            if !missing_pk {
                index.insert(
                    key,
                    ExistingHashEntry {
                        hash: hash_str,
                        pk_values,
                    },
                );
            }
        }
    }

    Ok(Some(index))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writers::delta_writer::schema::{DECIMAL_PRECISION, DECIMAL_SCALE};
    use deltalake::arrow::array::Decimal128Builder;
    use serde_json::json;
    use std::str::FromStr;
    use std::sync::Arc;

    #[test]
    fn test_pk_key_parity_between_typed_row_and_arrow_arrays() {
        let pks = vec!["id".to_string(), "code".to_string()];
        let row = TypedRow::from_json_value(json!({"id": 42, "code": "AB", "name": "x"})).unwrap();
        let (row_key, row_pks) = build_row_pk_key(&pks, &row).unwrap();
        assert_eq!(row_pks.len(), 2);

        let id_arr = Int64Array::from(vec![42]);
        let code_arr = StringArray::from(vec!["AB"]);
        let c0 = arrow_cell_to_cell_value(&id_arr, 0).unwrap();
        let c1 = arrow_cell_to_cell_value(&code_arr, 0).unwrap();
        let arrow_key = format!("{}\x1f{}", cell_dedup_key(&c0), cell_dedup_key(&c1));

        assert_eq!(row_key, arrow_key);

        let mut dec_builder = Decimal128Builder::new()
            .with_data_type(DataType::Decimal128(DECIMAL_PRECISION, DECIMAL_SCALE));
        dec_builder.append_value(1_234_500_000_000);
        let dec_arr = Arc::new(dec_builder.finish());
        let dec_cell = arrow_cell_to_cell_value(dec_arr.as_ref(), 0).unwrap();
        assert_eq!(
            dec_cell,
            CellValue::Decimal(Decimal::from_str("123.45").unwrap())
        );
    }
}
