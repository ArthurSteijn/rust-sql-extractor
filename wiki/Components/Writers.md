# Writers

---

**Last Updated**: 2026-02-16  
**Component Type**: Infrastructure Layer / Output Abstraction  
**Scope**: Data output format abstraction for multiple file formats  
**Dependencies**: deltalake (Delta format), tokio (async I/O), serde_json (JSON serialization)  
**Dependents**: DataExtractor  
**Tags**: #writers #output #delta #csv #jsonl #abstraction  
**Agent Keywords**: writer trait, delta writer, csv writer, jsonl writer, merge delta writer, output format, write batch, finalize writer

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Abstract data output to support multiple file formats (Delta, CSV, JSONL) |
| **Entry Points** | [src/writers/mod.rs](src/writers/mod.rs#L10) |
| **Trait** | `Writer` (async trait) |
| **Implementations** | `DeltaWriter`, `MergeDeltaWriter`, `CsvWriter`, `JsonLinesWriter` |
| **Feature Flags** | `delta` (enables DeltaWriter and MergeDeltaWriter) |

## Overview

The **Writer** trait provides a unified interface for writing extraction results to various output formats. This abstraction allows DataExtractor to remain format-agnostic while supporting multiple file formats.

**Design Goals**:
- **Format Independence**: Single extraction logic works with multiple output formats
- **Streaming Support**: Batch-by-batch writing for memory efficiency
- **Schema Evolution**: Dynamic schema inference from data
- **Advanced Features**: Merge-on-write, hash-based deduplication, schema validation

**Available Writers**:
- `DeltaWriter` - Transactional Delta Lake format with ACID properties
- `MergeDeltaWriter` - Delta Lake with hash-based merge for deduplication
- `CsvWriter` - Simple CSV with headers
- `JsonLinesWriter` - Newline-delimited JSON (JSONL)

## Writer Trait

### Definition

```rust
use async_trait::async_trait;
use anyhow::Result;

#[async_trait]
pub trait Writer: Send + Sync {
    /// Write a batch of extracted rows to the output format.
    /// Called multiple times during streaming extraction.
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()>;
    
    /// Finalize output and close resources.
    /// Called once after all batches are written.
    async fn finish(&mut self) -> Result<()>;
}
```

### Trait Methods

| Method | Purpose | Call Pattern |
|--------|---------|-------------|
| `write_batch(batch)` | Write batch of rows | Called N times during extraction |
| `finish()` | Finalize, flush, close | Called once at end |

### Batch Structure

```rust
#[derive(Debug)]
pub struct ExtractedBatch {
    pub table: String,
    pub rows: Vec<Value>, // JSON objects representing rows
    pub metadata: ExtractionMetadata,
    pub extraction_strategy: Option<String>, // "CDC", "ChangeTracking", "Watermark", "FullExtract"
}
```

## DeltaWriter

### Purpose

Write data to Delta Lake format with ACID transactions, schema evolution, and time travel.

### Constructor

```rust
impl DeltaWriter {
    pub fn new(path: impl AsRef<Path>) -> Self
}

impl Default for DeltaWriter {
    fn default() -> Self // Uses ".rust_sql_extractor_delta" path
}
```

### Behavior

**Table Initialization**:
- Schema inferred from first batch
- Delta table created on first write
- Subsequent batches append

**Full Extract Overwrite**:
- If `extraction_strategy == "FullExtract"` AND first batch AND table exists:
  - Deletes all existing rows before writing (Overwrite mode)
- Otherwise: Append mode

**Schema Evolution**:
- Schema locked on table creation
- Columns must match for subsequent writes
- Type mismatches cause errors

### Implementation

```rust
#[async_trait]
impl Writer for DeltaWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        if batch.rows.is_empty() {
            return Ok(());
        }
        
        // 1. Infer Arrow schema from JSON batch
        let fields = infer_schema(batch)?;
        let arrow_schema = Arc::new(Schema::new(fields.clone()));
        let record_batch = json_to_record_batch(batch, arrow_schema)?;
        
        // 2. Initialize Delta table if first batch
        if self.table.is_none() {
            let delta_fields: Vec<StructField> = fields
                .iter()
                .map(|f| StructField::new(
                    f.name().clone(),
                    to_delta_type(f.data_type()),
                    f.is_nullable(),
                ))
                .collect();
            
            let url = path_to_url(&self.output_dir)?;
            let delta_table = DeltaTable::try_from_url(url).await?;
            let struct_type = StructType::try_new(delta_fields)?;
            let table = delta_table
                .create()
                .with_save_mode(SaveMode::Overwrite)
                .with_columns(struct_type.fields().cloned())
                .await?;
            self.table = Some(table);
        }
        
        let table = self.table.as_mut().unwrap();
        
        // 3. Overwrite behavior for FullExtract
        if !self.first_batch_written 
            && batch.extraction_strategy.as_deref() == Some("FullExtract")
            && table.version().map(|v| v > 0).unwrap_or(false) {
            
            // Delete all rows
            let (new_table, metrics) = table.delete()
                .with_predicate(lit(true))
                .await?;
            tracing::debug!("Overwrite: deleted {} rows", metrics.num_deleted_rows);
            *table = new_table;
        }
        
        self.first_batch_written = true;
        
        // 4. Write batch
        let mut writer = RecordBatchWriter::for_table(table)?;
        writer.write(record_batch).await?;
        writer.flush_and_commit(table).await?;
        
        Ok(())
    }
    
    async fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}
```

### Type Mapping (JSON â†’ Delta)

| Arrow Type | Delta Type | JSON Example |
|-----------|------------|--------------|
| `Int32` | `Integer` | `{"age": 25}` |
| `Int64` | `Long` | `{"id": 1234567890}` |
| `Float64` | `Double` | `{"price": 19.99}` |
| `Boolean` | `Boolean` | `{"active": true}` |
| `Utf8` (default) | `String` | `{"name": "Alice"}` |
| `Date32` | `Date` | `{"date": "2024-01-15"}` |
| `Timestamp` | `Timestamp` | `{"created_at": "2024-01-15T10:30:00Z"}` |
| `Binary` | `Binary` | `{"data": [65, 66, 67]}` |

**Schema Inference**:
```rust
fn infer_schema(batch: &ExtractedBatch) -> Result<Vec<Field>> {
    // Sample first row to determine types
    let first_row = batch.rows.first()
        .ok_or_else(|| anyhow::anyhow!("empty batch"))?;
    
    if let Value::Object(map) = first_row {
        let fields: Vec<Field> = map.iter()
            .map(|(name, value)| {
                let data_type = match value {
                    Value::Null => DataType::Utf8, // Default to String
                    Value::Bool(_) => DataType::Boolean,
                    Value::Number(n) if n.is_i64() => DataType::Int64,
                    Value::Number(n) if n.is_f64() => DataType::Float64,
                    Value::String(_) => DataType::Utf8,
                    Value::Array(_) => DataType::Utf8, // Serialize as JSON string
                    Value::Object(_) => DataType::Utf8, // Serialize as JSON string
                };
                Field::new(name, data_type, true) // All fields nullable
            })
            .collect();
        
        Ok(fields)
    } else {
        Err(anyhow::anyhow!("expected JSON object"))
    }
}
```

### Delta Features

**Transaction Log**: Each write creates a new Delta log entry in `_delta_log/`

**Time Travel**:
```rust
// Query historical versions
let table = DeltaTable::try_from_uri("./output/SalesLT.Customer").await?;
let version_5 = table.load_version(5).await?;
```

**ACID Properties**:
- âœ… Atomicity: All-or-nothing writes
- âœ… Consistency: Schema validation
- âœ… Isolation: Snapshot isolation
- âœ… Durability: Transaction log

## MergeDeltaWriter

### Purpose

Delta Lake writer with **hash-based merge** for deduplication. Compares row hashes to detect changes and avoid duplicate writes.

### Constructor

```rust
impl MergeDeltaWriter {
    pub fn new(
        path: impl AsRef<Path>,
        primary_key_columns: Vec<String>,
        hash_column: &str, // Usually "_hash"
    ) -> Self
}
```

### Behavior

**Hash-Based Merge Logic**:
1. Calculate SHA256 hash of each row (excluding `_hash`, `__*`, `SYS_CHANGE_OPERATION` columns)
2. Query existing Delta table for current hashes by primary key
3. Compare new hash with existing hash:
   - **Different hash** â†’ Update row
   - **Same hash** â†’ Skip (no change)
   - **No existing row** â†’ Insert

**Use Case**: Incremental loads where source system doesn't provide change tracking

### Hash Calculation

```rust
fn apply_hashing(batch: &mut ExtractedBatch) -> Result<()> {
    for row_val in &mut batch.rows {
        if let Some(row) = row_val.as_object_mut() {
            let mut hasher = Sha256::new();
            let mut keys: Vec<&String> = row.keys().collect();
            keys.sort(); // Deterministic ordering
            
            for key in keys {
                // Skip internal columns
                if key.starts_with("__") || key == "_hash" || key == "SYS_CHANGE_OPERATION" {
                    continue;
                }
                let val = row.get(key).unwrap();
                hasher.update(val.to_string().as_bytes());
            }
            
            let hash = hex::encode(hasher.finalize());
            row.insert("_hash".to_string(), Value::String(hash));
        }
    }
    Ok(())
}
```

### Example

```rust
let mut writer = MergeDeltaWriter::new(
    "./output/SalesLT.Product",
    vec!["ProductID".to_string()], // Primary key
    "_hash", // Hash column name
);

// First run: all rows inserted with hashes
extractor.extract_full_with_hash_merge(&advice, &options, &mut writer).await?;

// Second run: only changed rows updated
extractor.extract_full_with_hash_merge(&advice, &options, &mut writer).await?;
```

## CsvWriter

### Purpose

Write data to CSV format with headers.

### Constructor

```rust
impl CsvWriter {
    pub fn new(output_path: impl Into<PathBuf>) -> Self
}
```

### Behavior

**Header Extraction**:
- Headers inferred from first batch (column names)
- Written as first line of CSV

**Value Formatting**:
- `null` â†’ empty string
- `true/false` â†’ "true"/"false"
- Numbers â†’ string representation
- Strings â†’ direct output (no escaping)
- Objects/Arrays â†’ JSON serialization

**Buffering**:
- All rows buffered in memory
- File written on `finish()`

### Implementation

```rust
#[async_trait]
impl Writer for CsvWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        if batch.rows.is_empty() {
            return Ok(());
        }
        
        let headers = Self::extract_headers(batch)?;
        
        // Capture headers on first batch
        if self.headers.is_none() {
            self.headers = Some(headers.clone());
            self.buffer.push(headers.join(","));
        }
        
        // Add data rows
        if let Some(ref hdrs) = self.headers {
            for row in &batch.rows {
                if let Value::Object(map) = row {
                    let record: Vec<String> = hdrs.iter()
                        .map(|header| {
                            let val = map.get(header).cloned().unwrap_or(Value::Null);
                            Self::json_to_csv_string(&val)
                        })
                        .collect();
                    self.buffer.push(record.join(","));
                }
            }
        }
        
        Ok(())
    }
    
    async fn finish(&mut self) -> Result<()> {
        let csv_content = self.buffer.join("\n");
        let mut file = tokio::fs::File::create(&self.output_path).await?;
        file.write_all(csv_content.as_bytes()).await?;
        file.sync_all().await?;
        Ok(())
    }
}
```

### Example

```rust
let mut writer = CsvWriter::new("./output/customers.csv");

// Write batches
for batch in batches {
    writer.write_batch(&batch).await?;
}

// Finalize
writer.finish().await?;
```

**Output**:
```csv
CustomerID,FirstName,LastName,ModifiedDate
1,Alice,Smith,2024-01-15T10:30:00Z
2,Bob,Jones,2024-01-16T11:45:00Z
```

## JsonLinesWriter

### Purpose

Write data in newline-delimited JSON format (JSONL). Each line is a complete JSON object.

### Constructor

```rust
impl JsonLinesWriter {
    pub fn new(output_path: impl Into<PathBuf>) -> Self
}
```

### Behavior

**Format**: One JSON object per line
```json
{"id": 1, "name": "Alice"}
{"id": 2, "name": "Bob"}
```

**Buffering**:
- All rows buffered as strings in memory
- File written on `finish()`

**Trailing Newline**: Added after all content

### Implementation

```rust
#[async_trait]
impl Writer for JsonLinesWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        for row in &batch.rows {
            // Compact JSON (no pretty-printing)
            let line = serde_json::to_string(row)?;
            self.buffer.push(line);
        }
        Ok(())
    }
    
    async fn finish(&mut self) -> Result<()> {
        let jsonl_content = self.buffer.join("\n");
        let mut file = tokio::fs::File::create(&self.output_path).await?;
        file.write_all(jsonl_content.as_bytes()).await?;
        
        if !jsonl_content.is_empty() {
            file.write_all(b"\n").await?; // Trailing newline
        }
        
        file.sync_all().await?;
        Ok(())
    }
}
```

### Example

```rust
let mut writer = JsonLinesWriter::new("./output/orders.jsonl");

// Write batches
for batch in batches {
    writer.write_batch(&batch).await?;
}

// Finalize
writer.finish().await?;
```

**Output**:
```jsonl
{"OrderID":1,"CustomerID":100,"OrderDate":"2024-01-15"}
{"OrderID":2,"CustomerID":101,"OrderDate":"2024-01-16"}
```

## Writer Selection

### WriterFormat Enum

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterFormat {
    Delta,
    Csv,
    JsonLines,
}
```

### Factory Pattern

```rust
pub fn create_writer(
    format: WriterFormat,
    output_path: impl AsRef<Path>,
) -> Result<Box<dyn Writer>> {
    match format {
        WriterFormat::Delta => Ok(Box::new(DeltaWriter::new(output_path))),
        WriterFormat::Csv => Ok(Box::new(CsvWriter::new(output_path))),
        WriterFormat::JsonLines => Ok(Box::new(JsonLinesWriter::new(output_path))),
    }
}
```

### Configuration

```rust
let options = ExtractionOptions {
    output_dir: PathBuf::from("./output"),
    writer_format: WriterFormat::Delta, // or Csv, JsonLines
    batch_size: 10_000,
};
```

## Feature Flag Configuration

### Enabling Delta Support

```toml
# Cargo.toml
[features]
default = []
delta = ["dep:deltalake"]

[dependencies]
deltalake = { version = "0.30", optional = true }
```

### Conditional Compilation

```rust
#[cfg(feature = "delta")]
mod delta_writer;

#[cfg(feature = "delta")]
pub use delta_writer::{DeltaWriter, MergeDeltaWriter};

#[cfg(not(feature = "delta"))]
pub struct DeltaWriter; // Stub for non-Delta builds
```

## Performance Considerations

### Memory Usage by Writer

| Writer | Memory Profile | Notes |
|--------|---------------|-------|
| **DeltaWriter** | Low (streaming) | Writes batches immediately to Parquet |
| **MergeDeltaWriter** | Medium | Must query existing hashes, performs merge |
| **CsvWriter** | High (buffered) | All rows buffered until `finish()` |
| **JsonLinesWriter** | High (buffered) | All rows buffered until `finish()` |

### Recommendations

**Large Tables (> 1M rows)**:
- âœ… Use DeltaWriter (streaming)
- âš ï¸ Avoid CsvWriter/JsonLinesWriter (memory exhaustion)

**Small Tables (< 100K rows)**:
- âœ… All writers suitable

**Deduplication Required**:
- âœ… Use MergeDeltaWriter with hash-based merge

**Simple Flat Files**:
- âœ… Use CsvWriter or JsonLinesWriter

## Testing

### Example Test

```rust
#[tokio::test]
async fn test_delta_writer() {
    let output_dir = "./test_outputs/delta_test";
    let mut writer = DeltaWriter::new(output_dir);
    
    let batch = ExtractedBatch {
        table: "customers".to_string(),
        rows: vec![
            json!({"id": 1, "name": "Alice"}),
            json!({"id": 2, "name": "Bob"}),
        ],
        metadata: ExtractionMetadata {
            source: "test".to_string(),
            started_at: Utc::now(),
            finished_at: None,
            batch_id: "batch-1".to_string(),
        },
        extraction_strategy: None,
    };
    
    writer.write_batch(&batch).await.unwrap();
    writer.finish().await.unwrap();
    
    // Verify Delta table exists
    let table = DeltaTable::try_from_uri(output_dir).await.unwrap();
    assert!(table.version().unwrap() > 0);
}
```

## Dependencies

### Direct Dependencies
- **deltalake** v0.30 - Delta Lake format (feature-gated)
- **tokio** - Async file I/O
- **serde_json** - JSON serialization
- **csv** - CSV writing (optional, not currently used)

### Used By
- **DataExtractor** - Creates writers for extraction output

## Related Documentation

- [/Components/Components](/Components/Components) - Component overview
- [/Architecture/Writer-Pattern](/Architecture/Writer-Pattern) - Design pattern details
- [/Components/Data-Extractor](/Components/Data-Extractor) - Uses writers for output
- [/CLI-and-API/CLI-and-API](/CLI-and-API/CLI-and-API) - Writer format selection in CLI
