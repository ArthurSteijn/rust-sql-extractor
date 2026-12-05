# Writer Pattern

---

**Last Updated**: 2026-02-16  
**Component Type**: Design Pattern / Interface  
**Scope**: Output format abstraction  
**Dependencies**: types.rs, async-trait  
**Tags**: #trait #abstraction #output #writer #pattern  
**Agent Keywords**: writer trait, output abstraction, delta writer, csv writer, jsonl writer, async trait, format switching

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Abstract output format for extensibility |
| **Entry Points** | [src/writers/mod.rs](src/writers/mod.rs) |
| **Key Pattern** | Strategy pattern via trait abstraction |
| **Implementations** | CsvWriter, JsonLinesWriter, DeltaWriter, MergeDeltaWriter |
**Key Methods** | `write_batch()`, `finish()` |

## Overview

The **Writer trait** defines a format-agnostic interface for writing extracted data. This allows data extraction code to remain unchanged while supporting multiple output formats (CSV, JSONL, Delta Lake, Parquet, Avro, Iceberg, etc.).

**Benefits**:
- âœ… **Extensibility**: Add new formats by implementing the trait
- âœ… **Runtime Switching**: Choose format via `WriterFormat` enum or CLI flags
- âœ… **Type Safety**: Compiler enforces interface contract
- âœ… **Async Operations**: Non-blocking I/O for high throughput

## Trait Definition

**Location**: [src/writers/mod.rs](src/writers/mod.rs)

```rust
use crate::types::ExtractedBatch;
use anyhow::Result;
use async_trait::async_trait;

#[async_trait]
pub trait Writer: Send + Sync {
    /// Write an extracted batch to the output
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()>;

    /// Finish and close the writer, flushing any pending data
    async fn finish(&mut self) -> Result<()>;
}
```

## Method Catalog

| Method | Return Type | Purpose | Called By |
|--------|-------------|---------|-----------|
| `write_batch()` | `Result<()>` | Write one batch of rows to output | DataExtractor, MetadataExtractor |
| `finish()` | `Result<()>` | Flush buffers, close files, finalize output | DataExtractor, MetadataExtractor |

## Implementation: CsvWriter

**Purpose**: Write batches to CSV files

**Location**: [src/writers/csv_writer.rs](src/writers/csv_writer.rs)

```rust
use crate::types::ExtractedBatch;
use crate::writers::Writer;
use anyhow::{Context, Result};
use async_trait::async_trait;
use std::path::PathBuf;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;

pub struct CsvWriter {
    path: PathBuf,
    file: Option<File>,
    header_written: bool,
}

impl CsvWriter {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            file: None,
            header_written: false,
        }
    }
}

#[async_trait]
impl Writer for CsvWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        // Create file on first batch
        if self.file.is_none() {
            let file = File::create(&self.path).await
                .with_context(|| format!("Failed to create CSV file: {}", self.path.display()))?;
            self.file = Some(file);
        }
        
        let file = self.file.as_mut().unwrap();
        
        // Write CSV header (column names) if first batch
        if !self.header_written && !batch.rows.is_empty() {
            if let Some(first_row) = batch.rows.first().and_then(|r| r.as_object()) {
                let headers: Vec<_> = first_row.keys().collect();
                let header_line = headers.join(",") + "\n";
                file.write_all(header_line.as_bytes()).await?;
                self.header_written = true;
            }
        }
        
        // Write rows
        for row_value in &batch.rows {
            if let Some(row) = row_value.as_object() {
                let values: Vec<String> = row.values()
                    .map(|v| match v {
                        serde_json::Value::String(s) => format!("\"{}\"", s.replace("\"", "\"\"")),
                        serde_json::Value::Null => String::new(),
                        other => other.to_string(),
                    })
                    .collect();
                let line = values.join(",") + "\n";
                file.write_all(line.as_bytes()).await?;
            }
        }
        
        Ok(())
    }
    
    async fn finish(&mut self) -> Result<()> {
        if let Some(mut file) = self.file.take() {
            file.flush().await?;
        }
        Ok(())
    }
}
```

## Implementation: JsonLinesWriter

**Purpose**: Write batches to JSONL (one JSON object per line)

**Location**: [src/writers/jsonl_writer.rs](src/writers/jsonl_writer.rs)

```rust
pub struct JsonLinesWriter {
    path: PathBuf,
    file: Option<File>,
}

impl JsonLinesWriter {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            file: None,
        }
    }
}

#[async_trait]
impl Writer for JsonLinesWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        if self.file.is_none() {
            let file = File::create(&self.path).await?;
            self.file = Some(file);
        }
        
        let file = self.file.as_mut().unwrap();
        
        for row in &batch.rows {
            let line = serde_json::to_string(row)? + "\n";
            file.write_all(line.as_bytes()).await?;
        }
        
        Ok(())
    }
    
    async fn finish(&mut self) -> Result<()> {
        if let Some(mut file) = self.file.take() {
            file.flush().await?;
        }
        Ok(())
    }
}
```

## Implementation: DeltaWriter

**Purpose**: Write batches to Delta Lake (append-only)

**Location**: [src/writers/delta_writer.rs](src/writers/delta_writer.rs)

**Feature Gate**: `#[cfg(feature = "delta")]`

```rust
use deltalake::DeltaTable;
use arrow::array::*;
use arrow::datatypes::*;
use arrow::record_batch::RecordBatch;

pub struct DeltaWriter {
    table_path: PathBuf,
    table: Option<DeltaTable>,
}

impl DeltaWriter {
    pub fn new(table_path: impl Into<PathBuf>) -> Self {
        Self {
            table_path: table_path.into(),
            table: None,
        }
    }
    
    async fn ensure_table(&mut self, batch: &ExtractedBatch) -> Result<()> {
        if self.table.is_some() {
            return Ok(());
        }
        
        let url = path_to_url(&self.table_path)?;
        
        // Try to open existing table
        if self.table_path.join("_delta_log").exists() {
            let table = DeltaTable::try_from_url(url).await?;
            self.table = Some(table);
            return Ok(());
        }
        
        // Create new table with inferred schema
        let fields = infer_schema(batch)?;
        let delta_fields: Vec<StructField> = fields
            .iter()
            .map(|f| {
                StructField::new(
                    f.name().clone(),
                    to_delta_type(f.data_type()),
                    f.is_nullable(),
                )
            })
            .collect();

        let delta_table = DeltaTable::try_from_url(url).await?;
        let struct_type = StructType::try_new(delta_fields)?;
        let table = delta_table
            .create()
            .with_save_mode(SaveMode::Overwrite)
            .with_columns(struct_type.fields().cloned())
            .await?;
        
        self.table = Some(table);
        Ok(())
    }
}

#[async_trait]
impl Writer for DeltaWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        self.ensure_table(batch).await?;
        
        // Convert JSON rows to Arrow RecordBatch
        let record_batch = convert_to_arrow_batch(batch)?;
        
        // Write to Delta table
        let table = self.table.as_mut().unwrap();
        table.insert(record_batch).await?;
        
        Ok(())
    }
    
    async fn finish(&mut self) -> Result<()> {
        // Delta table automatically commits on insert
        Ok(())
    }
}
```

## Implementation: MergeDeltaWriter

**Purpose**: Write with upsert/delete (for CDC/CT/Hash-based merge)

**Location**: [src/writers/delta_writer.rs](src/writers/delta_writer.rs)

**Feature Gate**: `#[cfg(feature = "delta")]`

```rust
pub struct MergeDeltaWriter {
    table_path: PathBuf,
    table: Option<DeltaTable>,
    primary_key_columns: Vec<String>,
    operation_column: String, // "__$operation", "SYS_CHANGE_OPERATION", or "_hash"
}

impl MergeDeltaWriter {
    pub fn new(
        table_path: impl Into<PathBuf>,
        primary_key_columns: Vec<String>,
        operation_column: impl Into<String>,
    ) -> Self {
        Self {
            table_path: table_path.into(),
            table: None,
            primary_key_columns,
            operation_column: operation_column.into(),
        }
    }
}

#[async_trait]
impl Writer for MergeDeltaWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        self.ensure_table(batch).await?;
        
        let table = self.table.as_mut().unwrap();
        
        // Separate rows into deletes, updates, and inserts
        let (deletes, upserts) = separate_operations(batch, &self.operation_column)?;
        
        // Batch delete using IN clause predicates (optimized)
        if !deletes.is_empty() {
            let predicate = build_in_clause_predicate(&deletes, &self.primary_key_columns)?;
            table.delete(&predicate).await?;
        }
        
        // Batch upsert
        if !upserts.is_empty() {
            let record_batch = convert_to_arrow_batch_filtered(&upserts)?;
            table.insert(record_batch).await?;
        }
        
        Ok(())
    }
    
    async fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

// Build IN clause predicate: "id IN (1, 2, 3)"
fn build_in_clause_predicate(
    rows: &[&serde_json::Value],
    pk_columns: &[String],
) -> Result<String> {
    // Single-column PK
    if pk_columns.len() == 1 {
        let col = &pk_columns[0];
        let values: Vec<String> = rows.iter()
            .filter_map(|r| r.get(col))
            .map(|v| format_value(v))
            .collect();
        return Ok(format!("{} IN ({})", col, values.join(", ")));
    }
    
    // Multi-column PK: use OR predicates
    let predicates: Vec<String> = rows.iter()
        .map(|row| {
            let conditions: Vec<String> = pk_columns.iter()
                .filter_map(|col| row.get(col).map(|v| format!("{} = {}", col, format_value(v))))
                .collect();
            format!("({})", conditions.join(" AND "))
        })
        .collect();
    
    Ok(predicates.join(" OR "))
}
```

## Runtime Format Switching

### WriterFormat Enum

**Location**: [src/writers/writer_format.rs](src/writers/writer_format.rs)

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum WriterFormat {
    Csv,
    Jsonl,
    #[cfg(feature = "delta")]
    Delta,
}

impl WriterFormat {
    pub fn create_writer(&self, path: impl Into<PathBuf>) -> Box<dyn Writer> {
        match self {
            WriterFormat::Csv => Box::new(CsvWriter::new(path)),
            WriterFormat::Jsonl => Box::new(JsonLinesWriter::new(path)),
            #[cfg(feature = "delta")]
            WriterFormat::Delta => Box::new(DeltaWriter::new(path)),
        }
    }
}
```

### CLI Usage

```bash
# Extract to CSV
sql-extractor extract --format csv --output ./exports

# Extract to Delta Lake
sql-extractor extract --format delta --output ./delta_lake
```

### Library Usage

```rust
use rust_sql_extractor::*;

let format = WriterFormat::Delta;
let path = PathBuf::from("./output/SalesLT.Customer");
let writer = format.create_writer(&path);

// Use writer with DataExtractor
let extractor = DataExtractor::new(&connector, "./output");
extractor.extract_with_writer(entry, writer, &options).await?;
```

## Adding a New Writer

### Step 1: Create New File

```rust
// src/writers/avro_writer.rs

use crate::types::ExtractedBatch;
use crate::writers::Writer;
use anyhow::Result;
use async_trait::async_trait;
use std::path::PathBuf;

pub struct AvroWriter {
    path: PathBuf,
    writer: Option<avro_rs::Writer<'static, std::fs::File>>,
}

impl AvroWriter {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            writer: None,
        }
    }
}
```

### Step 2: Implement Writer Trait

```rust
#[async_trait]
impl Writer for AvroWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        // Initialize writer on first batch
        if self.writer.is_none() {
            let schema = infer_avro_schema(batch)?;
            let file = std::fs::File::create(&self.path)?;
            self.writer = Some(avro_rs::Writer::new(schema, file));
        }
        
        let writer = self.writer.as_mut().unwrap();
        
        // Convert JSON rows to Avro records
        for row in &batch.rows {
            let avro_record = json_to_avro(row)?;
            writer.append(avro_record)?;
        }
        
        Ok(())
    }
    
    async fn finish(&mut self) -> Result<()> {
        if let Some(writer) = self.writer.take() {
            writer.flush()?;
        }
        Ok(())
    }
}
```

### Step 3: Register in mod.rs

```rust
// src/writers/mod.rs

pub mod avro_writer;
pub use avro_writer::AvroWriter;
```

### Step 4: Add to WriterFormat (Optional)

```rust
#[derive(Debug, Clone, Copy)]
pub enum WriterFormat {
    Csv,
    Jsonl,
    Delta,
    Avro,
}

impl WriterFormat {
    pub fn create_writer(&self, path: PathBuf) -> Box<dyn Writer> {
        match self {
            WriterFormat::Csv => Box::new(CsvWriter::new(path)),
            WriterFormat::Jsonl => Box::new(JsonLinesWriter::new(path)),
            WriterFormat::Delta => Box::new(DeltaWriter::new(path)),
            WriterFormat::Avro => Box::new(AvroWriter::new(path)),
        }
    }
}
```

## Common Writer Tasks

| Task | Writer | Example |
|------|--------|---------|
| **Export to CSV** | CsvWriter | `let mut writer = CsvWriter::new("./output.csv")` |
| **Export to JSONL** | JsonLinesWriter | `let mut writer = JsonLinesWriter::new("./output.jsonl")` |
| **Append to Delta** | DeltaWriter | `let mut writer = DeltaWriter::new("./delta_table")` |
| **Merge to Delta** | MergeDeltaWriter | `let mut writer = MergeDeltaWriter::new("./table", vec!["id"], "__$operation")` |
| **Runtime selection** | WriterFormat | `let writer = WriterFormat::Delta.create_writer(path)` |

## Dependencies

### Core Dependencies
- **async-trait** - Async methods in traits
- **anyhow** - Error handling
- **tokio** - Async file I/O
- **serde_json** - JSON row handling

### Implementation-Specific
- **csv** (v1.3) - CSV formatting (CsvWriter)
- **deltalake** (v0.30) - Delta Lake operations (DeltaWriter, MergeDeltaWriter)
- **arrow** / **parquet** (v52) - Columnar data format (via deltalake)

## Related Documentation

- [/Architecture/Architecture](/Architecture/Architecture) - System architecture
- [/Components/Writers](/Components/Writers) - Writer component details
- [/Components/Data-Extractor](/Components/Data-Extractor) - Uses Writers for output
