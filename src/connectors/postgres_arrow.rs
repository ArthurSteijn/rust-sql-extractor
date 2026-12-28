use crate::connectors::postgres_connector::{RawPgFallback, decode_special_pg_numeric};
use crate::connectors::{ARROW_DECIMAL_PRECISION, ARROW_DECIMAL_SCALE, scale_decimal_to_i128};
use anyhow::{Result, anyhow, bail};
use arrow_array::RecordBatch;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Decimal128Builder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use rust_decimal::Decimal;
use std::fmt::Write as _;
use std::sync::Arc;
use tokio_postgres::types::{FromSql, Kind, Type};
use tokio_postgres::{Column, Row};

/// Magic 11-byte header starting every PostgreSQL binary COPY stream (`PGCOPY\n\xff\r\n\0`).
pub const PGCOPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// Map a PostgreSQL `Type` to the exact Arrow `DataType` produced by `PostgresConnector` + `infer_schema`.
pub fn pg_type_to_arrow_type(col_type: &Type) -> DataType {
    match *col_type {
        Type::BOOL => DataType::Boolean,
        Type::INT2 | Type::INT4 | Type::INT8 | Type::OID => DataType::Int64,
        Type::FLOAT4 | Type::FLOAT8 => DataType::Float64,
        Type::NUMERIC => DataType::Decimal128(ARROW_DECIMAL_PRECISION, ARROW_DECIMAL_SCALE),
        Type::BYTEA => DataType::Binary,
        _ => DataType::Utf8,
    }
}

/// Return the SQL body without a trailing semicolon when `query` is eligible to wrap inside
/// `COPY (<query>) TO STDOUT (FORMAT binary)`, or `None` for non-query / multi-statement SQL.
pub fn is_copy_eligible_query(query: &str) -> Option<&str> {
    let trimmed = query.trim();
    let without_semi = trimmed.strip_suffix(';').unwrap_or(trimmed).trim();
    if without_semi.is_empty() || without_semi.contains(';') {
        return None;
    }
    let upper = without_semi
        .chars()
        .take(12)
        .collect::<String>()
        .to_ascii_uppercase();
    let starts_ok = upper.starts_with("SELECT ")
        || upper.starts_with("SELECT\t")
        || upper.starts_with("SELECT\n")
        || upper.starts_with("SELECT\r")
        || upper.starts_with("WITH ")
        || upper.starts_with("WITH\t")
        || upper.starts_with("WITH\n")
        || upper.starts_with('(');
    starts_ok.then_some(without_semi)
}

enum PgColumnBuilder {
    Int64(Int64Builder),
    Float64(Float64Builder),
    Decimal128(Decimal128Builder),
    Boolean(BooleanBuilder),
    Binary(BinaryBuilder),
    Utf8(StringBuilder),
}

impl PgColumnBuilder {
    fn new(col_type: &Type, capacity: usize) -> Self {
        let cap = capacity.max(16);
        match pg_type_to_arrow_type(col_type) {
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

/// Accumulates PostgreSQL rows (from binary `COPY` or `query_raw`) directly into Arrow builders.
pub struct PgRowBatchBuilder {
    schema: Arc<Schema>,
    col_types: Vec<Type>,
    builders: Vec<PgColumnBuilder>,
    capacity: usize,
    row_count: usize,
    scratch: String,
}

impl PgRowBatchBuilder {
    pub fn from_columns(cols: &[Column], capacity: usize) -> Self {
        let pairs: Vec<(String, Type)> = cols
            .iter()
            .map(|c| (c.name().to_string(), c.type_().clone()))
            .collect();
        Self::from_names_and_types(&pairs, capacity)
    }

    pub fn from_names_and_types(cols: &[(String, Type)], capacity: usize) -> Self {
        let cap = capacity.max(16);
        let mut fields = Vec::with_capacity(cols.len());
        let mut col_types = Vec::with_capacity(cols.len());
        let mut builders = Vec::with_capacity(cols.len());

        for (name, ty) in cols {
            fields.push(Field::new(name, pg_type_to_arrow_type(ty), true));
            col_types.push(ty.clone());
            builders.push(PgColumnBuilder::new(ty, cap));
        }

        Self {
            schema: Arc::new(Schema::new(fields)),
            col_types,
            builders,
            capacity: cap,
            row_count: 0,
            scratch: String::with_capacity(64),
        }
    }

    pub fn num_columns(&self) -> usize {
        self.col_types.len()
    }

    pub fn len(&self) -> usize {
        self.row_count
    }

    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    /// Finish one binary `PGCOPY` row after calling `append_binary_field` for every column `0..num_columns()`.
    pub fn end_row(&mut self) {
        self.row_count += 1;
    }

    /// Decode a single raw PostgreSQL binary COPY field directly into its column builder.
    pub fn append_binary_field(&mut self, col_idx: usize, raw: Option<&[u8]>) -> Result<()> {
        let col_type = &self.col_types[col_idx];
        let builder = &mut self.builders[col_idx];
        let Some(bytes) = raw else {
            builder.append_null();
            return Ok(());
        };

        match (builder, col_type) {
            (PgColumnBuilder::Boolean(b), _) => {
                if bytes.len() != 1 {
                    bail!("Invalid BOOL binary payload length {}", bytes.len());
                }
                b.append_value(bytes[0] != 0);
            }
            (PgColumnBuilder::Int64(b), ty) if *ty == Type::INT2 => {
                let arr: [u8; 2] = bytes
                    .try_into()
                    .map_err(|_| anyhow!("Invalid INT2 binary payload length {}", bytes.len()))?;
                b.append_value(i16::from_be_bytes(arr) as i64);
            }
            (PgColumnBuilder::Int64(b), ty) if *ty == Type::INT4 => {
                let arr: [u8; 4] = bytes
                    .try_into()
                    .map_err(|_| anyhow!("Invalid INT4 binary payload length {}", bytes.len()))?;
                b.append_value(i32::from_be_bytes(arr) as i64);
            }
            (PgColumnBuilder::Int64(b), ty) if *ty == Type::INT8 => {
                let arr: [u8; 8] = bytes
                    .try_into()
                    .map_err(|_| anyhow!("Invalid INT8 binary payload length {}", bytes.len()))?;
                b.append_value(i64::from_be_bytes(arr));
            }
            (PgColumnBuilder::Int64(b), ty) if *ty == Type::OID => {
                let arr: [u8; 4] = bytes
                    .try_into()
                    .map_err(|_| anyhow!("Invalid OID binary payload length {}", bytes.len()))?;
                b.append_value(u32::from_be_bytes(arr) as i64);
            }
            (PgColumnBuilder::Int64(b), ty) => {
                let v = i64::from_sql(ty, bytes).map_err(|e| anyhow!("pg i64 decode: {}", e))?;
                b.append_value(v);
            }
            (PgColumnBuilder::Float64(b), ty) if *ty == Type::FLOAT4 => {
                let arr: [u8; 4] = bytes
                    .try_into()
                    .map_err(|_| anyhow!("Invalid FLOAT4 binary payload length {}", bytes.len()))?;
                b.append_value(f32::from_be_bytes(arr) as f64);
            }
            (PgColumnBuilder::Float64(b), _) => {
                let arr: [u8; 8] = bytes
                    .try_into()
                    .map_err(|_| anyhow!("Invalid FLOAT8 binary payload length {}", bytes.len()))?;
                b.append_value(f64::from_be_bytes(arr));
            }
            (PgColumnBuilder::Decimal128(b), ty) => {
                if let Some(special) = decode_special_pg_numeric(bytes) {
                    tracing::debug!(
                        "Mapping Postgres special NUMERIC '{}' to NULL in Decimal128 column",
                        special
                    );
                    b.append_null();
                } else {
                    let dec = Decimal::from_sql(ty, bytes)
                        .map_err(|e| anyhow!("pg NUMERIC decode: {}", e))?;
                    b.append_value(scale_decimal_to_i128(dec)?);
                }
            }
            (PgColumnBuilder::Binary(b), _) => {
                b.append_value(bytes);
            }
            (PgColumnBuilder::Utf8(b), ty) => {
                append_utf8_binary_value(b, ty, bytes, &mut self.scratch)?;
            }
        }
        Ok(())
    }

    /// Fallback row encoder when executing via `query_raw` (zero `TypedRow` allocations).
    pub fn append_row(&mut self, row: &Row) -> Result<()> {
        for idx in 0..self.col_types.len() {
            let raw = row
                .try_get::<_, Option<RawPgFallback>>(idx)
                .ok()
                .flatten()
                .map(|r| r.0);
            self.append_binary_field(idx, raw.as_deref())?;
        }
        self.row_count += 1;
        Ok(())
    }

    pub fn finish_batch(&mut self) -> Result<RecordBatch> {
        let cap = self.capacity;
        let arrays: Vec<Arc<dyn arrow_array::Array>> = self
            .builders
            .iter_mut()
            .map(|b| b.finish_and_reset(cap))
            .collect();
        self.row_count = 0;
        RecordBatch::try_new(self.schema.clone(), arrays)
            .map_err(|e| anyhow!("Failed to construct Postgres Arrow RecordBatch: {}", e))
    }
}

fn append_utf8_binary_value(
    b: &mut StringBuilder,
    ty: &Type,
    bytes: &[u8],
    scratch: &mut String,
) -> Result<()> {
    match *ty {
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN | Type::JSON => {
            let s = std::str::from_utf8(bytes)
                .map_err(|e| anyhow!("Invalid UTF-8 in Postgres {} value: {}", ty.name(), e))?;
            b.append_value(s);
        }
        Type::JSONB => {
            // PostgreSQL binary JSONB begins with a 1-byte format version (1) followed by UTF-8 JSON.
            let payload = match bytes.split_first() {
                Some((&1, rest)) => rest,
                _ => bail!("Unsupported PostgreSQL binary JSONB version"),
            };
            let s = std::str::from_utf8(payload)
                .map_err(|e| anyhow!("Invalid UTF-8 in Postgres JSONB value: {}", e))?;
            b.append_value(s);
        }
        Type::UUID => {
            let u =
                uuid::Uuid::from_sql(ty, bytes).map_err(|e| anyhow!("pg UUID decode: {}", e))?;
            scratch.clear();
            let _ = write!(scratch, "{}", u);
            b.append_value(scratch.as_str());
        }
        Type::DATE | Type::TIMESTAMP | Type::TIMESTAMPTZ if is_pg_infinity(bytes) => {
            // chrono cannot represent these, so map them to NULL like special NUMERIC values.
            tracing::debug!("Mapping Postgres infinite {} to NULL", ty.name());
            b.append_null();
        }
        Type::DATE => {
            let d = NaiveDate::from_sql(ty, bytes).map_err(|e| anyhow!("pg DATE decode: {}", e))?;
            scratch.clear();
            let _ = write!(scratch, "{}", d.format("%Y-%m-%d"));
            b.append_value(scratch.as_str());
        }
        Type::TIME => {
            let t = NaiveTime::from_sql(ty, bytes).map_err(|e| anyhow!("pg TIME decode: {}", e))?;
            scratch.clear();
            let _ = write!(scratch, "{}", t.format("%H:%M:%S%.f"));
            b.append_value(scratch.as_str());
        }
        Type::TIMESTAMP => {
            let dt = NaiveDateTime::from_sql(ty, bytes)
                .map_err(|e| anyhow!("pg TIMESTAMP decode: {}", e))?;
            scratch.clear();
            let _ = write!(scratch, "{}", dt.format("%Y-%m-%dT%H:%M:%S%.f"));
            b.append_value(scratch.as_str());
        }
        Type::TIMESTAMPTZ => {
            let dt = DateTime::<Utc>::from_sql(ty, bytes)
                .map_err(|e| anyhow!("pg TIMESTAMPTZ decode: {}", e))?;
            b.append_value(dt.to_rfc3339());
        }
        Type::TEXT_ARRAY | Type::VARCHAR_ARRAY => append_array_json::<String>(b, ty, bytes),
        Type::INT4_ARRAY => append_array_json::<i32>(b, ty, bytes),
        Type::INT8_ARRAY => append_array_json::<i64>(b, ty, bytes),
        Type::FLOAT8_ARRAY => append_array_json::<f64>(b, ty, bytes),
        Type::BOOL_ARRAY => append_array_json::<bool>(b, ty, bytes),
        Type::UUID_ARRAY => match Vec::<Option<uuid::Uuid>>::from_sql(ty, bytes) {
            Ok(v) => {
                let strs: Vec<Option<String>> =
                    v.into_iter().map(|o| o.map(|u| u.to_string())).collect();
                match serde_json::to_string(&strs) {
                    Ok(s) => b.append_value(s),
                    Err(_) => b.append_null(),
                }
            }
            Err(_) => b.append_null(),
        },
        _ => {
            if matches!(ty.kind(), Kind::Enum(_))
                || *ty == Type::CHAR
                || std::str::from_utf8(bytes).is_ok_and(|s| {
                    !s.chars()
                        .any(|c| c.is_control() && c != '\n' && c != '\r' && c != '\t')
                })
            {
                match std::str::from_utf8(bytes) {
                    Ok(s) => b.append_value(s),
                    Err(_) => b.append_value(String::from_utf8_lossy(bytes).as_ref()),
                }
            } else {
                scratch.clear();
                for byte in bytes {
                    let _ = write!(scratch, "{:02x}", byte);
                }
                b.append_value(scratch.as_str());
            }
        }
    }
    Ok(())
}

/// `infinity` / `-infinity` are sent as the largest / smallest value of the wire integer
/// (`i32` for DATE, `i64` for TIMESTAMP and TIMESTAMPTZ).
fn is_pg_infinity(bytes: &[u8]) -> bool {
    if let Ok(days) = <[u8; 4]>::try_from(bytes) {
        matches!(i32::from_be_bytes(days), i32::MIN | i32::MAX)
    } else if let Ok(micros) = <[u8; 8]>::try_from(bytes) {
        matches!(i64::from_be_bytes(micros), i64::MIN | i64::MAX)
    } else {
        false
    }
}

fn append_array_json<'a, T: serde::Serialize + FromSql<'a>>(
    b: &mut StringBuilder,
    ty: &Type,
    bytes: &'a [u8],
) {
    match Vec::<Option<T>>::from_sql(ty, bytes) {
        Ok(v) => match serde_json::to_string(&v) {
            Ok(s) => b.append_value(s),
            Err(_) => b.append_null(),
        },
        Err(_) => b.append_null(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyParserState {
    Header,
    Rows,
    Eof,
}

/// Chunk-resilient streaming state machine for PostgreSQL's `PGCOPY` binary stream format.
pub struct PgBinaryCopyParser {
    buf: Vec<u8>,
    pos: usize,
    state: CopyParserState,
}

impl Default for PgBinaryCopyParser {
    fn default() -> Self {
        Self::new()
    }
}

impl PgBinaryCopyParser {
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(64 * 1024),
            pos: 0,
            state: CopyParserState::Header,
        }
    }

    pub fn is_eof(&self) -> bool {
        self.state == CopyParserState::Eof
    }

    /// Append a network chunk and decode every complete row into `builder`.
    pub fn push_chunk(&mut self, chunk: &[u8], builder: &mut PgRowBatchBuilder) -> Result<()> {
        if self.state == CopyParserState::Eof {
            return Ok(());
        }
        self.buf.extend_from_slice(chunk);

        if self.state == CopyParserState::Header {
            if self.buf.len() - self.pos < 19 {
                return Ok(());
            }
            if &self.buf[self.pos..self.pos + 11] != PGCOPY_SIGNATURE {
                bail!("Invalid PostgreSQL binary COPY signature");
            }
            let flags = u32::from_be_bytes([
                self.buf[self.pos + 11],
                self.buf[self.pos + 12],
                self.buf[self.pos + 13],
                self.buf[self.pos + 14],
            ]);
            if (flags & 0xFFFF_0000) != 0 {
                bail!(
                    "Unsupported critical flags {:#x} in PostgreSQL binary COPY header",
                    flags
                );
            }
            let ext_len = i32::from_be_bytes([
                self.buf[self.pos + 15],
                self.buf[self.pos + 16],
                self.buf[self.pos + 17],
                self.buf[self.pos + 18],
            ]);
            if ext_len < 0 {
                bail!("Negative extension length {} in PGCOPY header", ext_len);
            }
            let total_hdr = 19 + ext_len as usize;
            if self.buf.len() - self.pos < total_hdr {
                return Ok(());
            }
            self.pos += total_hdr;
            self.state = CopyParserState::Rows;
        }

        let expected_cols = builder.num_columns();
        while self.state == CopyParserState::Rows {
            if self.buf.len() - self.pos < 2 {
                break;
            }
            let field_count = i16::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
            if field_count == -1 {
                self.pos += 2;
                self.state = CopyParserState::Eof;
                break;
            }
            if field_count < 0 || (field_count as usize) != expected_cols {
                bail!(
                    "PGCOPY row field count {} does not match prepared column count {}",
                    field_count,
                    expected_cols
                );
            }

            // Scan atomically to confirm all fields of the current tuple arrived before mutating builder.
            let mut cursor = self.pos + 2;
            let mut complete = true;
            for _ in 0..expected_cols {
                if self.buf.len() - cursor < 4 {
                    complete = false;
                    break;
                }
                let len = i32::from_be_bytes([
                    self.buf[cursor],
                    self.buf[cursor + 1],
                    self.buf[cursor + 2],
                    self.buf[cursor + 3],
                ]);
                cursor += 4;
                if len < -1 {
                    bail!("Invalid PGCOPY field length {}", len);
                }
                if len >= 0 {
                    let ulen = len as usize;
                    if self.buf.len() - cursor < ulen {
                        complete = false;
                        break;
                    }
                    cursor += ulen;
                }
            }
            if !complete {
                break;
            }

            let mut decode_cursor = self.pos + 2;
            for col_idx in 0..expected_cols {
                let len = i32::from_be_bytes([
                    self.buf[decode_cursor],
                    self.buf[decode_cursor + 1],
                    self.buf[decode_cursor + 2],
                    self.buf[decode_cursor + 3],
                ]);
                decode_cursor += 4;
                if len == -1 {
                    builder.append_binary_field(col_idx, None)?;
                } else {
                    let ulen = len as usize;
                    let slice = &self.buf[decode_cursor..decode_cursor + ulen];
                    builder.append_binary_field(col_idx, Some(slice))?;
                    decode_cursor += ulen;
                }
            }
            builder.end_row();
            self.pos = decode_cursor;
        }

        if self.pos >= 64 * 1024 {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
        Ok(())
    }

    /// Assert that the stream reached the `PGCOPY` `-1` end-of-data trailer.
    pub fn finish(&self) -> Result<()> {
        if self.state != CopyParserState::Eof {
            bail!(
                "Truncated PostgreSQL binary COPY stream (ended in state {:?} with {} unparsed bytes)",
                self.state,
                self.buf.len().saturating_sub(self.pos)
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        Array, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray,
    };
    use tokio_postgres::types::ToSql;

    type PgCopyRow<'a> = Vec<Option<(&'a Type, Vec<u8>)>>;

    fn encode_pgcopy_stream(rows: &[PgCopyRow<'_>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(PGCOPY_SIGNATURE);
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());

        for row in rows {
            out.extend_from_slice(&(row.len() as i16).to_be_bytes());
            for cell in row {
                match cell {
                    None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some((_ty, bytes)) => {
                        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                        out.extend_from_slice(bytes);
                    }
                }
            }
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    fn pg_bin<T: ToSql + Sync>(ty: &Type, val: &T) -> Vec<u8> {
        let mut buf = tokio_postgres::types::private::BytesMut::new();
        val.to_sql(ty, &mut buf).unwrap();
        buf.to_vec()
    }

    #[test]
    fn test_pg_type_to_arrow_type_mapping() {
        assert_eq!(pg_type_to_arrow_type(&Type::BOOL), DataType::Boolean);
        assert_eq!(pg_type_to_arrow_type(&Type::INT2), DataType::Int64);
        assert_eq!(pg_type_to_arrow_type(&Type::INT4), DataType::Int64);
        assert_eq!(pg_type_to_arrow_type(&Type::INT8), DataType::Int64);
        assert_eq!(pg_type_to_arrow_type(&Type::OID), DataType::Int64);
        assert_eq!(pg_type_to_arrow_type(&Type::FLOAT4), DataType::Float64);
        assert_eq!(pg_type_to_arrow_type(&Type::FLOAT8), DataType::Float64);
        assert_eq!(
            pg_type_to_arrow_type(&Type::NUMERIC),
            DataType::Decimal128(38, 10)
        );
        assert_eq!(pg_type_to_arrow_type(&Type::BYTEA), DataType::Binary);
        assert_eq!(pg_type_to_arrow_type(&Type::TEXT), DataType::Utf8);
        assert_eq!(pg_type_to_arrow_type(&Type::UUID), DataType::Utf8);
        assert_eq!(pg_type_to_arrow_type(&Type::TIMESTAMPTZ), DataType::Utf8);
        assert_eq!(pg_type_to_arrow_type(&Type::JSONB), DataType::Utf8);
        assert_eq!(pg_type_to_arrow_type(&Type::TEXT_ARRAY), DataType::Utf8);
    }

    #[test]
    fn test_is_copy_eligible_query() {
        assert_eq!(
            is_copy_eligible_query("  SELECT * FROM \"public\".\"orders\";  "),
            Some("SELECT * FROM \"public\".\"orders\"")
        );
        assert!(is_copy_eligible_query("WITH cte AS (SELECT 1) SELECT * FROM cte").is_some());
        assert_eq!(is_copy_eligible_query("SELECT 1; SELECT 2"), None);
        assert_eq!(is_copy_eligible_query("INSERT INTO t VALUES (1)"), None);
    }

    #[test]
    fn test_pgcopy_parser_decodes_all_supported_types_across_byte_chunks() {
        let uid = uuid::Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap();
        let d = NaiveDate::from_ymd_opt(2026, 2, 1).unwrap();
        let ts = DateTime::<Utc>::from_naive_utc_and_offset(
            NaiveDateTime::new(d, NaiveTime::from_hms_micro_opt(10, 0, 0, 123456).unwrap()),
            Utc,
        );
        let dec = Decimal::new(125005000, 4);
        let jsonb_bytes = [vec![1u8], br#"{"tier":"gold"}"#.to_vec()].concat();
        let tags: Vec<Option<String>> = vec![Some("vip".to_string()), Some("math".to_string())];

        let cols = vec![
            ("id".to_string(), Type::INT8),
            ("active".to_string(), Type::BOOL),
            ("score".to_string(), Type::FLOAT8),
            ("limit".to_string(), Type::NUMERIC),
            ("uid".to_string(), Type::UUID),
            ("raw".to_string(), Type::BYTEA),
            ("meta".to_string(), Type::JSONB),
            ("tags".to_string(), Type::TEXT_ARRAY),
            ("updated".to_string(), Type::TIMESTAMPTZ),
        ];

        let stream_bytes = encode_pgcopy_stream(&[
            vec![
                Some((&Type::INT8, pg_bin(&Type::INT8, &42i64))),
                Some((&Type::BOOL, pg_bin(&Type::BOOL, &true))),
                Some((&Type::FLOAT8, pg_bin(&Type::FLOAT8, &3.5f64))),
                Some((&Type::NUMERIC, pg_bin(&Type::NUMERIC, &dec))),
                Some((&Type::UUID, pg_bin(&Type::UUID, &uid))),
                Some((&Type::BYTEA, vec![0xDE, 0xAD, 0xBE, 0xEF])),
                Some((&Type::JSONB, jsonb_bytes)),
                Some((&Type::TEXT_ARRAY, pg_bin(&Type::TEXT_ARRAY, &tags))),
                Some((&Type::TIMESTAMPTZ, pg_bin(&Type::TIMESTAMPTZ, &ts))),
            ],
            vec![
                Some((&Type::INT8, pg_bin(&Type::INT8, &43i64))),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            ],
        ]);

        let mut parser = PgBinaryCopyParser::new();
        let mut builder = PgRowBatchBuilder::from_names_and_types(&cols, 100);
        for b in stream_bytes.chunks(1) {
            parser.push_chunk(b, &mut builder).unwrap();
        }
        assert!(parser.is_eof());
        parser.finish().unwrap();
        let batch = builder.finish_batch().unwrap();
        assert_eq!(batch.num_rows(), 2);

        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 42);
        assert_eq!(ids.value(1), 43);

        let active = batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(active.value(0));
        assert!(active.is_null(1));

        let score = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((score.value(0) - 3.5).abs() < f64::EPSILON);

        let limit = batch
            .column(3)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(limit.value(0), 125_005_000_000_000i128);

        let uid_col = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(uid_col.value(0), "11111111-1111-4111-8111-111111111111");

        let raw_col = batch
            .column(5)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(raw_col.value(0), &[0xDE, 0xAD, 0xBE, 0xEF]);

        let meta_col = batch
            .column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(meta_col.value(0), r#"{"tier":"gold"}"#);

        let tags_col = batch
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(tags_col.value(0), r#"["vip","math"]"#);

        let ts_col = batch
            .column(8)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(ts_col.value(0).starts_with("2026-02-01T10:00:00.123456"));
    }

    #[test]
    fn test_pgcopy_parser_rejects_invalid_magic_and_critical_flags() {
        let mut builder = PgRowBatchBuilder::from_names_and_types(&[("id".into(), Type::INT4)], 8);
        let mut parser = PgBinaryCopyParser::new();
        assert!(
            parser
                .push_chunk(b"BADHEADER\0\0\0\0\0\0\0\0\0\0", &mut builder)
                .is_err()
        );

        let mut critical_hdr = Vec::new();
        critical_hdr.extend_from_slice(PGCOPY_SIGNATURE);
        critical_hdr.extend_from_slice(&(1i32 << 16).to_be_bytes());
        critical_hdr.extend_from_slice(&0i32.to_be_bytes());
        let mut p2 = PgBinaryCopyParser::new();
        assert!(p2.push_chunk(&critical_hdr, &mut builder).is_err());
    }
}
