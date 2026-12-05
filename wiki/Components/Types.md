# Types

---

**Last Updated**: 2026-02-16  
**Component Type**: Core Layer / Data Structures  
**Scope**: Core data types and structures used throughout the library  
**Dependencies**: serde (serialization), chrono (timestamps), serde_json (JSON)  
**Dependents**: All components (MetadataExtractor, DataExtractor, Catalog, Writers, Connectors)  
**Tags**: #types #data-structures #schema #batch #metadata #state  
**Agent Keywords**: table schema, column schema, extracted batch, extraction metadata, extraction state, strategy state, core types

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Define core data structures shared across all components |
| **Entry Points** | [src/types.rs](src/types.rs) |
| **Key Types** | `TableSchema`, `ColumnSchema`, `ExtractedBatch`, `ExtractionMetadata`, `ExtractionState`, `StrategyState` |
| **Serialization** | All types implement `Serialize` and `Deserialize` |

## Overview

The **types** module defines the fundamental data structures used throughout rust-sql-extractor. These types provide:
- **Schema representation** (tables, columns, data types)
- **Data batching** (streaming extraction results)
- **State tracking** (incremental extraction checkpoints)
- **Metadata** (extraction provenance and timing)

**Design Principles**:
- **Serializable**: All types support JSON serialization for persistence
- **Clone-able**: Efficient cloning for parallel processing
- **Debuggable**: All types implement `Debug` for troubleshooting
- **Type-safe**: Strong typing prevents runtime errors

## Schema Types

### TableSchema

Represents the complete schema metadata for a database table.

```rust
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TableSchema {
    pub name: String, // Table name (may include schema prefix)
    pub columns: Vec<ColumnSchema>,
}

impl TableSchema {
    pub fn new(name: impl Into<String>, columns: Vec<ColumnSchema>) -> Self {
        Self {
            name: name.into(),
            columns,
        }
    }
    
    /// Find a column by name (case-insensitive)
    pub fn find_column(&self, column_name: &str) -> Option<&ColumnSchema> {
        self.columns.iter()
            .find(|c| c.name.eq_ignore_ascii_case(column_name))
    }
    
    /// Get column names as a vector
    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter()
            .map(|c| c.name.as_str())
            .collect()
    }
}
```

**Example**:
```rust
let schema = TableSchema {
    name: "SalesLT.Customer".to_string(),
    columns: vec![
        ColumnSchema {
            name: "CustomerID".to_string(),
            sql_type: "int".to_string(),
            nullable: false,
        },
        ColumnSchema {
            name: "FirstName".to_string(),
            sql_type: "nvarchar".to_string(),
            nullable: false,
        },
        ColumnSchema {
            name: "ModifiedDate".to_string(),
            sql_type: "datetime".to_string(),
            nullable: false,
        },
    ],
};
```

### ColumnSchema

Represents a single column's metadata.

```rust
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ColumnSchema {
    pub name: String,       // Column name
    pub sql_type: String,   // SQL data type (e.g., "nvarchar", "int", "datetime")
    pub nullable: bool,     // Whether NULL values allowed
}

impl ColumnSchema {
    pub fn new(
        name: impl Into<String>,
        sql_type: impl Into<String>,
        nullable: bool,
    ) -> Self {
        Self {
            name: name.into(),
            sql_type: sql_type.into(),
            nullable,
        }
    }
    
    /// Check if this is a string-like type
    pub fn is_string_type(&self) -> bool {
        matches!(
            self.sql_type.to_lowercase().as_str(),
            "nvarchar" | "varchar" | "char" | "nchar" | "text" | "ntext"
        )
    }
    
    /// Check if this is a numeric type
    pub fn is_numeric_type(&self) -> bool {
        matches!(
            self.sql_type.to_lowercase().as_str(),
            "int" | "bigint" | "smallint" | "tinyint" | "decimal" | "numeric" | "float" | "real" | "money"
        )
    }
    
    /// Check if this is a datetime type
    pub fn is_datetime_type(&self) -> bool {
        matches!(
            self.sql_type.to_lowercase().as_str(),
            "datetime" | "datetime2" | "date" | "time" | "smalldatetime" | "datetimeoffset"
        )
    }
}
```

**Example**:
```rust
let column = ColumnSchema {
    name: "EmailAddress".to_string(),
    sql_type: "nvarchar".to_string(),
    nullable: true,
};

assert!(column.is_string_type());
assert!(!column.is_numeric_type());
```

## Data Types

### ExtractedBatch

Represents a batch of rows extracted from a table during streaming extraction.

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractedBatch {
    pub table: String,                  // Table name (format: "Schema.Table")
    pub rows: Vec<Value>,               // JSON objects representing rows
    pub metadata: ExtractionMetadata,   // Batch metadata (timing, source)
    
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extraction_strategy: Option<String>, // "CDC", "ChangeTracking", "Watermark", "FullExtract"
}

impl ExtractedBatch {
    pub fn new(
        table: String,
        rows: Vec<Value>,
        metadata: ExtractionMetadata,
    ) -> Self {
        Self {
            table,
            rows,
            metadata,
            extraction_strategy: None,
        }
    }
    
    /// Get the number of rows in this batch
    pub fn len(&self) -> usize {
        self.rows.len()
    }
    
    /// Check if the batch is empty
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
    
    /// Set the extraction strategy
    pub fn with_strategy(mut self, strategy: impl Into<String>) -> Self {
        self.extraction_strategy = Some(strategy.into());
        self
    }
}
```

**Row Structure**: Each row is a `serde_json::Value::Object` with column names as keys:
```json
{
  "CustomerID": 1,
  "FirstName": "Alice",
  "LastName": "Smith",
  "EmailAddress": "alice@example.com",
  "ModifiedDate": "2024-01-15T10:30:00Z"
}
```

**Example**:
```rust
use serde_json::json;

let batch = ExtractedBatch {
    table: "SalesLT.Customer".to_string(),
    rows: vec![
        json!({"CustomerID": 1, "FirstName": "Alice"}),
        json!({"CustomerID": 2, "FirstName": "Bob"}),
    ],
    metadata: ExtractionMetadata {
        source: "localhost".to_string(),
        started_at: Utc::now(),
        finished_at: None,
        batch_id: "batch-1".to_string(),
    },
    extraction_strategy: Some("CDC".to_string()),
};

assert_eq!(batch.len(), 2);
```

### ExtractionMetadata

Metadata for a batch of extracted data (provenance and timing).

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionMetadata {
    pub source: String,                       // Connection string or source identifier
    pub started_at: DateTime<Utc>,            // Batch extraction start time
    pub finished_at: Option<DateTime<Utc>>,   // Batch completion time
    pub batch_id: String,                     // Unique batch identifier
}

impl ExtractionMetadata {
    pub fn new(source: impl Into<String>, batch_id: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            started_at: Utc::now(),
            finished_at: None,
            batch_id: batch_id.into(),
        }
    }
    
    /// Mark the batch as complete
    pub fn complete(&mut self) {
        self.finished_at = Some(Utc::now());
    }
    
    /// Calculate extraction duration
    pub fn duration(&self) -> Option<chrono::Duration> {
        self.finished_at.map(|end| end - self.started_at)
    }
}
```

**Example**:
```rust
let mut metadata = ExtractionMetadata::new("localhost", "batch-1");
// ... perform extraction ...
metadata.complete();

if let Some(duration) = metadata.duration() {
    println!("Extraction took {} ms", duration.num_milliseconds());
}
```

## State Types

### ExtractionState

Persistent state for incremental extraction (saved to catalog after each run).

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionState {
    pub schema: String,
    pub table: String,
    pub last_extraction: DateTime<Utc>,
    pub strategy_state: StrategyState,
}

impl ExtractionState {
    pub fn new(
        schema: impl Into<String>,
        table: impl Into<String>,
        strategy_state: StrategyState,
    ) -> Self {
        Self {
            schema: schema.into(),
            table: table.into(),
            last_extraction: Utc::now(),
            strategy_state,
        }
    }
    
    /// Get the full table name (Schema.Table)
    pub fn full_name(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }
}
```

**Example**:
```rust
let state = ExtractionState {
    schema: "SalesLT".to_string(),
    table: "Customer".to_string(),
    last_extraction: Utc::now(),
    strategy_state: StrategyState::Cdc {
        last_lsn: "0x00000027000000d80001".to_string(),
    },
};
```

### StrategyState

Strategy-specific state for incremental extraction (checkpoint values).

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum StrategyState {
    Cdc {
        last_lsn: String, // Log Sequence Number (hex string)
    },
    ChangeTracking {
        last_version: i64, // Sync version number
    },
    Watermark {
        last_value: serde_json::Value, // Max watermark value (DateTime, Int, Binary)
    },
    FullExtract {
        completed: bool, // Whether extraction completed successfully
    },
}
```

**Serialization Examples**:

**CDC State**:
```json
{
  "type": "Cdc",
  "last_lsn": "0x00000027000000d80001"
}
```

**Change Tracking State**:
```json
{
  "type": "ChangeTracking",
  "last_version": 12345
}
```

**Watermark State** (DateTime):
```json
{
  "type": "Watermark",
  "last_value": "2024-01-15T10:30:00Z"
}
```

**Watermark State** (Identity):
```json
{
  "type": "Watermark",
  "last_value": 987654
}
```

**Full Extract State**:
```json
{
  "type": "FullExtract",
  "completed": true
}
```

## Type Relationships

### Schema Discovery Flow

:::mermaid
graph LR
    A[INFORMATION_SCHEMA] --> B[Connector.discover_schema]
    B --> C[TableSchema]
    C --> D[Vec<ColumnSchema>]
    D --> E[MetadataExtractor]
    E --> F[ExtractionAdvisor]
    F --> G[Catalog]
:::

### Data Extraction Flow

:::mermaid
graph LR
    A[Catalog] --> B[DataExtractor]
    B --> C[Query Results]
    C --> D[ExtractedBatch]
    D --> E[Writer.write_batch]
    E --> F[Delta/CSV/JSONL]
    
    B --> G[ExtractionState]
    G --> H[StrategyState]
    H --> A
:::

## Common Patterns

### Schema-Driven Extraction

```rust
// 1. Discover schema
let schema = connector.discover_schema("SalesLT.Customer").await?;

// 2. Validate required columns
schema.find_column("CustomerID")
    .ok_or_else(|| anyhow!("Missing primary key"))?;

schema.find_column("ModifiedDate")
    .ok_or_else(|| anyhow!("Missing watermark column"))?;

// 3. Extract data
let batches = connector.extract_table_batches("SalesLT.Customer", 10_000);
```

### State Persistence

```rust
// 1. Extract data
let result = extractor.extract_cdc("SalesLT", "Customer", last_lsn, &options).await?;

// 2. Capture new state
let state = ExtractionState {
    schema: "SalesLT".to_string(),
    table: "Customer".to_string(),
    last_extraction: Utc::now(),
    strategy_state: result.state.strategy_state,
};

// 3. Persist to catalog
catalog.mark_extracted("SalesLT", "Customer", state.strategy_state);
catalog.save().await?;
```

### Batch Streaming

```rust
use futures::StreamExt;

let mut stream = connector.extract_table_batches("SalesLT.Customer", 10_000);
let mut total_rows = 0;

while let Some(batch_result) = stream.next().await {
    let batch: ExtractedBatch = batch_result?;
    total_rows += batch.len();
    
    // Process batch
    writer.write_batch(&batch).await?;
}

println!("Extracted {} rows", total_rows);
```

## Type Conversions

### SQL Type â†’ Rust Type Mapping

| SQL Type | Rust Type | JSON Type | StrategyState Representation |
|----------|-----------|-----------|------------------------------|
| `int`, `bigint` | `i32`, `i64` | Number | `Value::Number` |
| `varchar`, `nvarchar` | `String` | String | `Value::String` |
| `datetime`, `datetime2` | `NaiveDateTime` | String (ISO 8601) | `Value::String("2024-01-15T10:30:00Z")` |
| `bit` | `bool` | Boolean | `Value::Bool` |
| `decimal`, `numeric` | `String` | String | `Value::String("123.45")` |
| `binary`, `varbinary` | `Vec<u8>` | String (Base64) | `Value::String("AQID")` |

### Watermark Type Detection

```rust
fn detect_watermark_type(column: &ColumnSchema) -> Option<WatermarkType> {
    match column.sql_type.to_lowercase().as_str() {
        "datetime" | "datetime2" | "date" | "datetimeoffset" => Some(WatermarkType::DateTime),
        "int" | "bigint" | "smallint" => if column.name.to_lowercase().contains("id") {
            Some(WatermarkType::Identity)
        } else {
            None
        },
        "timestamp" | "rowversion" => Some(WatermarkType::RowVersion),
        _ => None,
    }
}
```

## Testing Support

### Mock Data Construction

```rust
use serde_json::json;

fn mock_batch() -> ExtractedBatch {
    ExtractedBatch {
        table: "test.orders".to_string(),
        rows: vec![
            json!({"OrderID": 1, "Amount": 100.50}),
            json!({"OrderID": 2, "Amount": 250.75}),
        ],
        metadata: ExtractionMetadata {
            source: "test".to_string(),
            started_at: Utc::now(),
            finished_at: None,
            batch_id: "test-batch".to_string(),
        },
        extraction_strategy: Some("FullExtract".to_string()),
    }
}

#[test]
fn test_batch_processing() {
    let batch = mock_batch();
    assert_eq!(batch.len(), 2);
    assert!(batch.extraction_strategy.is_some());
}
```

### Schema Assertions

```rust
#[test]
fn test_schema_discovery() {
    let schema = TableSchema {
        name: "SalesLT.Product".to_string(),
        columns: vec![
            ColumnSchema::new("ProductID", "int", false),
            ColumnSchema::new("Name", "nvarchar", false),
            ColumnSchema::new("ListPrice", "decimal", false),
        ],
    };
    
    assert!(schema.find_column("ProductID").is_some());
    assert!(schema.find_column("NonExistent").is_none());
    assert_eq!(schema.column_names().len(), 3);
}
```

## Dependencies

### Direct Dependencies
- **serde** - Serialization/deserialization trait support
- **serde_json** - JSON value representation
- **chrono** - DateTime types
- **anyhow** - Error handling (used in methods, not type definitions)

### Used By
- **MetadataExtractor** - Returns `TableSchema`, `ColumnSchema`
- **DataExtractor** - Returns `ExtractedBatch`, `ExtractionState`
- **Catalog** - Stores `ExtractionState`, `StrategyState`
- **Connectors** - Returns `TableSchema`, `ExtractedBatch`
- **Writers** - Consumes `ExtractedBatch`

## Related Documentation

- [/Components/Components](/Components/Components) - Component overview
- [/Components/Metadata-Extractor](/Components/Metadata-Extractor) - Uses TableSchema, ColumnSchema
- [/Components/Data-Extractor](/Components/Data-Extractor) - Uses ExtractedBatch, ExtractionState
- [/Components/Catalog](/Components/Catalog) - Persists ExtractionState
- [/Components/Connectors](/Components/Connectors) - Returns TableSchema, ExtractedBatch
- [/Components/Writers](/Components/Writers) - Consumes ExtractedBatch
