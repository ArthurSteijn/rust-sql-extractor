use anyhow::Result;
use base64::Engine;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::sync::Arc;

/// Column schema information for extracted tables
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ColumnSchema {
    pub name: String,
    pub sql_type: String, // e.g., nvarchar, int, datetime2
    pub nullable: bool,
}

/// Table schema with columns
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableSchema {
    pub name: String,
    pub columns: Vec<ColumnSchema>,
}

/// Persisted state for resumable/incremental extraction
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExtractionState {
    pub schema: String,
    pub table: String,
    pub last_extraction: DateTime<Utc>,
    pub strategy_state: StrategyState,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum StrategyState {
    Cdc { last_lsn: String },
    ChangeTracking { last_version: i64 },
    Watermark { last_value: serde_json::Value },
    FullExtract { completed: bool },
}

/// Metadata about an extraction run or batch
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExtractionMetadata {
    pub source: String, // connection string or reference id (do NOT store secrets)
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub batch_id: String,
}

/// Typed cell value avoiding per-cell `serde_json::Value` allocations and preserving
/// exact `Decimal` and binary `Bytes` fidelity across connectors and Arrow/Delta writers.
#[derive(Debug, Clone, PartialEq)]
pub enum CellValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Decimal(Decimal),
    Str(String),
    Bytes(Vec<u8>),
}

impl CellValue {
    pub fn is_null(&self) -> bool {
        matches!(self, CellValue::Null)
    }

    pub fn is_string(&self) -> bool {
        matches!(self, CellValue::Str(_))
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            CellValue::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            CellValue::Int64(n) => Some(*n),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            CellValue::Int64(n) => u64::try_from(*n).ok(),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            CellValue::Float64(f) => Some(*f),
            CellValue::Int64(n) => Some(*n as f64),
            CellValue::Decimal(d) => {
                use rust_decimal::prelude::ToPrimitive;
                d.to_f64()
            }
            _ => None,
        }
    }

    pub fn as_decimal(&self) -> Option<Decimal> {
        match self {
            CellValue::Decimal(d) => Some(*d),
            CellValue::Int64(n) => Some(Decimal::from(*n)),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            CellValue::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            CellValue::Bytes(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    /// Convert to `serde_json::Value` for JSON/UI serialization and watermark state tracking.
    pub fn to_json_value(&self) -> serde_json::Value {
        match self {
            CellValue::Null => serde_json::Value::Null,
            CellValue::Bool(b) => serde_json::Value::Bool(*b),
            CellValue::Int64(n) => serde_json::Value::from(*n),
            CellValue::Float64(f) => serde_json::Value::from(*f),
            CellValue::Decimal(d) => serde_json::Value::String(d.to_string()),
            CellValue::Str(s) => serde_json::Value::String(s.clone()),
            CellValue::Bytes(b) => {
                serde_json::Value::String(base64::engine::general_purpose::STANDARD.encode(b))
            }
        }
    }

    /// Construct a [`CellValue`] from a `serde_json::Value`.
    pub fn from_json_value(val: serde_json::Value) -> Self {
        match val {
            serde_json::Value::Null => CellValue::Null,
            serde_json::Value::Bool(b) => CellValue::Bool(b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    CellValue::Int64(i)
                } else if let Some(f) = n.as_f64() {
                    CellValue::Float64(f)
                } else {
                    CellValue::Str(n.to_string())
                }
            }
            serde_json::Value::String(s) => CellValue::Str(s),
            other => CellValue::Str(other.to_string()),
        }
    }

    /// Format a display string for CSV (`Null` renders as empty string).
    pub fn to_csv_string(&self) -> String {
        match self {
            CellValue::Null => String::new(),
            CellValue::Bool(b) => if *b { "true" } else { "false" }.to_string(),
            CellValue::Int64(n) => n.to_string(),
            CellValue::Float64(f) => f.to_string(),
            CellValue::Decimal(d) => d.to_string(),
            CellValue::Str(s) => s.clone(),
            CellValue::Bytes(b) => base64::engine::general_purpose::STANDARD.encode(b),
        }
    }
}

impl fmt::Display for CellValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CellValue::Null => write!(f, "NULL"),
            CellValue::Bool(b) => write!(f, "{b}"),
            CellValue::Int64(n) => write!(f, "{n}"),
            CellValue::Float64(v) => write!(f, "{v}"),
            CellValue::Decimal(d) => write!(f, "{d}"),
            CellValue::Str(s) => write!(f, "{s}"),
            CellValue::Bytes(b) => {
                write!(f, "{}", base64::engine::general_purpose::STANDARD.encode(b))
            }
        }
    }
}

impl From<serde_json::Value> for CellValue {
    fn from(value: serde_json::Value) -> Self {
        Self::from_json_value(value)
    }
}

impl Serialize for CellValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            CellValue::Null => serializer.serialize_unit(),
            CellValue::Bool(b) => serializer.serialize_bool(*b),
            CellValue::Int64(n) => serializer.serialize_i64(*n),
            CellValue::Float64(f) => serializer.serialize_f64(*f),
            CellValue::Decimal(d) => serializer.serialize_str(&d.to_string()),
            CellValue::Str(s) => serializer.serialize_str(s),
            CellValue::Bytes(b) => {
                serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(b))
            }
        }
    }
}

impl<'de> Deserialize<'de> for CellValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let v = serde_json::Value::deserialize(deserializer)?;
        Ok(CellValue::from_json_value(v))
    }
}

/// A compact row sharing column names via `Arc<[String]>` across all rows in a batch.
#[derive(Debug, Clone, PartialEq)]
pub struct TypedRow {
    columns: Arc<[String]>,
    values: Vec<CellValue>,
}

impl TypedRow {
    pub fn new(columns: Arc<[String]>, values: Vec<CellValue>) -> Self {
        Self { columns, values }
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    pub fn columns_arc(&self) -> &Arc<[String]> {
        &self.columns
    }

    pub fn values(&self) -> &[CellValue] {
        &self.values
    }

    pub fn get(&self, name: &str) -> Option<&CellValue> {
        let idx = self.columns.iter().position(|c| c == name)?;
        self.values.get(idx)
    }

    pub fn get_ignore_ascii_case(&self, name: &str) -> Option<&CellValue> {
        self.get(name).or_else(|| {
            let idx = self
                .columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case(name))?;
            self.values.get(idx)
        })
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &CellValue)> {
        self.columns
            .iter()
            .map(String::as_str)
            .zip(self.values.iter())
    }

    pub fn insert(&mut self, key: impl Into<String>, value: CellValue) {
        let key = key.into();
        if let Some(idx) = self.columns.iter().position(|c| c == &key) {
            if idx < self.values.len() {
                self.values[idx] = value;
            }
            return;
        }
        let mut cols = self.columns.to_vec();
        cols.push(key);
        self.columns = Arc::from(cols);
        self.values.push(value);
    }

    /// Append a new column value using a pre-allocated shared column list (avoids cloning column names per row).
    pub fn append_with_shared_columns(&mut self, new_columns: Arc<[String]>, value: CellValue) {
        self.columns = new_columns;
        self.values.push(value);
    }

    /// Return a copy of this row excluding columns matching `predicate`.
    pub fn without_columns<F>(&self, mut predicate: F) -> Self
    where
        F: FnMut(&str) -> bool,
    {
        let mut cols = Vec::with_capacity(self.columns.len());
        let mut vals = Vec::with_capacity(self.values.len());
        for (col, val) in self.iter() {
            if !predicate(col) {
                cols.push(col.to_string());
                vals.push(val.clone());
            }
        }
        Self {
            columns: Arc::from(cols),
            values: vals,
        }
    }

    pub fn to_json_object(&self) -> serde_json::Value {
        let mut map = serde_json::Map::with_capacity(self.columns.len());
        for (col, val) in self.iter() {
            map.insert(col.to_string(), val.to_json_value());
        }
        serde_json::Value::Object(map)
    }

    pub fn from_json_value(val: serde_json::Value) -> Result<Self> {
        let obj = val
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("expected JSON object for TypedRow"))?;
        let mut cols = Vec::with_capacity(obj.len());
        let mut vals = Vec::with_capacity(obj.len());
        for (k, v) in obj {
            cols.push(k.clone());
            vals.push(CellValue::from_json_value(v.clone()));
        }
        Ok(Self {
            columns: Arc::from(cols),
            values: vals,
        })
    }
}

impl Serialize for TypedRow {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.columns.len()))?;
        for (col, val) in self.iter() {
            map.serialize_entry(col, val)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for TypedRow {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let map = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        let mut cols = Vec::with_capacity(map.len());
        let mut vals = Vec::with_capacity(map.len());
        for (k, v) in map {
            cols.push(k);
            vals.push(CellValue::from_json_value(v));
        }
        Ok(Self {
            columns: Arc::from(cols),
            values: vals,
        })
    }
}

/// A single extracted batch of rows
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExtractedBatch {
    pub table: String,
    pub rows: Vec<TypedRow>,
    pub metadata: ExtractionMetadata,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extraction_strategy: Option<String>, // e.g., "FullExtract", "Cdc", "ChangeTracking", "Watermark"
}

impl ExtractedBatch {
    pub fn new(
        table: impl Into<String>,
        rows: Vec<TypedRow>,
        metadata: ExtractionMetadata,
    ) -> Self {
        Self {
            table: table.into(),
            rows,
            metadata,
            extraction_strategy: None,
        }
    }

    pub fn with_strategy(
        table: impl Into<String>,
        rows: Vec<TypedRow>,
        metadata: ExtractionMetadata,
        strategy: impl Into<String>,
    ) -> Self {
        Self {
            table: table.into(),
            rows,
            metadata,
            extraction_strategy: Some(strategy.into()),
        }
    }

    /// Convenience constructor for tests and JSON callers: converts `Vec<serde_json::Value>` into `Vec<TypedRow>`.
    pub fn from_json_rows(
        table: impl Into<String>,
        json_rows: Vec<serde_json::Value>,
        metadata: ExtractionMetadata,
    ) -> Result<Self> {
        let rows = json_rows
            .into_iter()
            .map(TypedRow::from_json_value)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self::new(table, rows, metadata))
    }
}
