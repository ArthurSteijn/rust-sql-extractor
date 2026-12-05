# Data Extractor

---

**Last Updated**: 2026-02-16  
**Component Type**: Application Layer / Orchestrator  
**Scope**: Data extraction orchestration with strategy-specific implementations  
**Dependencies**: Connector, Writer, Catalog, ExtractionAdvisor, StrategyState  
**Dependents**: CLI, Web UI, Scheduler  
**Tags**: #extractor #orchestration #cdc #change-tracking #watermark #streaming  
**Agent Keywords**: data extractor, extract table, extract from catalog, cdc extraction, change tracking extraction, watermark extraction, full extract, streaming batches

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Orchestrate data extraction using CDC, Change Tracking, Watermark, or Full strategies |
| **Entry Points** | [src/data_extractor.rs](src/data_extractor.rs#L50) |
| **Key Classes** | `DataExtractor`, `ExtractionOptions`, `ExtractionResult` |
| **Common Operations** | `extract_table()`, `extract_from_catalog()`, `extract_cdc()`, `extract_change_tracking()`, `extract_watermark()`, `extract_full()` |
| **Batch Size** | Configurable, default 10,000 rows per batch |
| **Output** | Streams `ExtractedBatch` to `Writer` trait implementers |

## Overview

**DataExtractor** is the orchestration component for all data extraction operations in rust-sql-extractor. It implements strategy-specific extraction methods (CDC, Change Tracking, Watermark, Full) and manages state tracking for incremental loads.

**Core Responsibilities**:
- Execute extraction strategies based on catalog configuration
- Stream data in configurable batches to minimize memory usage
- Track state (LSN, version, watermark) for incremental extraction
- Handle error recovery and partial extraction scenarios
- Support custom filters and hash-based merge operations

**Architecture Pattern**: Strategy pattern with async streaming

## Constructor & Configuration

### DataExtractor

```rust
impl DataExtractor {
    pub fn new(connector: Arc<dyn Connector>) -> Self
}
```

**Example**:
```rust
let connector = Arc::new(TiberiusConnector::connect(&conn_str).await?);
let extractor = DataExtractor::new(connector);
```

### ExtractionOptions

```rust
#[derive(Debug, Clone)]
pub struct ExtractionOptions {
    pub output_dir: PathBuf,
    pub writer_format: WriterFormat,
    pub batch_size: usize, // Default: 10,000
}

impl Default for ExtractionOptions {
    fn default() -> Self {
        Self {
            output_dir: PathBuf::from("./output"),
            writer_format: WriterFormat::Delta,
            batch_size: 10_000,
        }
    }
}
```

## API Reference

### High-Level Extraction

| Method | Purpose | Use Case |
|--------|---------|----------|
| `extract_from_catalog(entry, options)` | Extract single table from catalog entry | Primary extraction method for scheduled/CLI runs |
| `extract_table(schema, table, strategy, state, options)` | Extract with explicit strategy | Manual extraction with custom configuration |

### Strategy-Specific Methods

| Method | Strategy | State Management |
|--------|----------|------------------|
| `extract_cdc(schema, table, last_lsn, options)` | CDC | Tracks LSN (Log Sequence Number) |
| `extract_change_tracking(schema, table, last_version, options)` | Change Tracking | Tracks Sync Version |
| `extract_watermark(schema, table, column, last_value, options)` | Watermark | Tracks max column value (DateTime/Identity/RowVersion) |
| `extract_full(schema, table, options)` | Full Extract | No state (always full table scan) |
| `extract_full_with_state(schema, table, strategy, options)` | Full + State Capture | Captures state for future incremental runs |

### State Helpers

| Method | Return Type | Purpose |
|--------|-------------|---------|
| `get_current_cdc_lsn(schema, table)` | `Result<String>` | Get current CDC max LSN |
| `get_current_ct_version()` | `Result<i64>` | Get current CT sync version |
| `get_max_watermark(schema, table, column)` | `Result<serde_json::Value>` | Get max watermark column value |

## Extraction Workflow

### General Flow

:::mermaid
graph TD
    A[extract_from_catalog] --> B{Check Strategy}
    B -->|CDC| C[extract_cdc]
    B -->|ChangeTracking| D[extract_change_tracking]
    B -->|Watermark| E[extract_watermark]
    B -->|FullExtract| F[extract_full]
    
    C --> G[Stream Batches]
    D --> G
    E --> G
    F --> G
    
    G --> H[Writer.write_batch]
    H --> I{More Batches?}
    I -->|Yes| G
    I -->|No| J[Finalize Writer]
    J --> K[Capture Final State]
    K --> L[Return ExtractionResult]
:::

### Batch Streaming Pattern

All strategies follow this pattern:

```rust
// 1. Build query
let query = build_cdc_query(schema, table, last_lsn, custom_filter);

// 2. Execute streaming query
let mut stream = connector.query_stream(&query).await?;

// 3. Batch accumulator
let mut batch_accumulator = Vec::new();
let mut total_rows = 0;

// 4. Stream batches to writer
while let Some(row) = stream.try_next().await? {
    batch_accumulator.push(row);
    
    if batch_accumulator.len() >= options.batch_size {
        let batch = ExtractedBatch {
            data: std::mem::take(&mut batch_accumulator),
            batch_number: total_rows / options.batch_size,
            schema: schema.to_string(),
            table: table.to_string(),
        };
        
        writer.write_batch(&batch).await?;
        total_rows += batch.data.len();
    }
}

// 5. Flush final partial batch
if !batch_accumulator.is_empty() {
    writer.write_batch(&ExtractedBatch { /* ... */ }).await?;
}

// 6. Finalize
writer.finalize().await?;
```

## Strategy Implementations

### CDC Extraction

```rust
pub async fn extract_cdc(
    &self,
    schema: &str,
    table: &str,
    last_lsn: Option<String>,
    options: &ExtractionOptions,
) -> Result<ExtractionResult> {
    // Get current max LSN
    let current_lsn = self.get_current_cdc_lsn(schema, table).await?;
    
    // Build CDC query with LSN range
    let query = if let Some(ref lsn) = last_lsn {
        format!(
            r#"
            SELECT *
            FROM cdc.fn_cdc_get_all_changes_{schema}_{table}(@begin_lsn, @end_lsn, 'all')
            -- @begin_lsn = {lsn}, @end_lsn = {current_lsn}
            "#
        )
    } else {
        // First run: get all current data
        format!("SELECT * FROM [{schema}].[{table}]")
    };
    
    // Stream and write batches
    let mut writer = self.create_writer(schema, table, options)?;
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: schema.to_string(),
            table: table.to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Cdc { 
                last_lsn: current_lsn 
            },
        },
    })
}
```

**CDC Details**:
- **LSN Tracking**: Queries `sys.fn_cdc_get_max_lsn()` for current endpoint
- **Change Operations**: Captures INSERT (1), UPDATE (2/4), DELETE (3) operations
- **Initial Load**: If `last_lsn` is None, performs full table scan and captures current LSN
- **Performance**: Uses CDC system functions for efficient change capture

### Change Tracking Extraction

```rust
pub async fn extract_change_tracking(
    &self,
    schema: &str,
    table: &str,
    last_version: Option<i64>,
    options: &ExtractionOptions,
) -> Result<ExtractionResult> {
    let current_version = self.get_current_ct_version().await?;
    
    let query = if let Some(ver) = last_version {
        // Incremental: merge changes
        format!(
            r#"
            SELECT t.*, ct.SYS_CHANGE_OPERATION
            FROM [{schema}].[{table}] t
            RIGHT OUTER JOIN CHANGETABLE(CHANGES [{schema}].[{table}], {ver}) ct
                ON /* primary key join */
            WHERE ct.SYS_CHANGE_VERSION <= {current_version}
            "#
        )
    } else {
        // Full load
        format!("SELECT * FROM [{schema}].[{table}]")
    };
    
    let mut writer = self.create_writer(schema, table, options)?;
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: schema.to_string(),
            table: table.to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::ChangeTracking { 
                last_version: current_version 
            },
        },
    })
}
```

**Change Tracking Details**:
- **Version Tracking**: Uses `CHANGE_TRACKING_CURRENT_VERSION()` for sync point
- **Operations**: `SYS_CHANGE_OPERATION` = 'I' (insert), 'U' (update), 'D' (delete)
- **Merge Logic**: RIGHT OUTER JOIN to get all changes including deletes
- **Retention**: Respects `CHANGE_RETENTION` period configured on database

### Watermark Extraction

```rust
pub async fn extract_watermark(
    &self,
    schema: &str,
    table: &str,
    watermark_column: &str,
    last_value: Option<serde_json::Value>,
    options: &ExtractionOptions,
) -> Result<ExtractionResult> {
    // Build incremental query
    let query = if let Some(ref val) = last_value {
        format!(
            r#"
            SELECT *
            FROM [{schema}].[{table}]
            WHERE [{watermark_column}] > {}
            ORDER BY [{watermark_column}]
            "#,
            Self::format_watermark_value(val)
        )
    } else {
        format!("SELECT * FROM [{schema}].[{table}] ORDER BY [{watermark_column}]")
    };
    
    let mut writer = self.create_writer(schema, table, options)?;
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    // Capture new max watermark
    let new_max = self.get_max_watermark(schema, table, watermark_column).await?;
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: schema.to_string(),
            table: table.to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Watermark { 
                last_value: new_max 
            },
        },
    })
}
```

**Watermark Details**:
- **Column Types**: Supports DateTime, Identity (INT), RowVersion (BINARY)
- **Filter**: `WHERE column > last_value` for incremental capture
- **Ordering**: Results ordered by watermark column for consistent processing
- **Max Capture**: Queries `MAX(column)` after extraction to checkpoint progress

### Full Extract

```rust
pub async fn extract_full(
    &self,
    schema: &str,
    table: &str,
    options: &ExtractionOptions,
) -> Result<ExtractionResult> {
    let query = format!("SELECT * FROM [{schema}].[{table}]");
    
    let mut writer = self.create_writer(schema, table, options)?;
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: schema.to_string(),
            table: table.to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::FullExtract { 
                completed: true 
            },
        },
    })
}
```

**Full Extract Details**:
- **Use Case**: Tables without incremental metadata or initial baseline
- **State**: Marks extraction complete but does not enable incremental on next run
- **Performance**: Scans entire table every execution

## ExtractionResult

```rust
#[derive(Debug)]
pub struct ExtractionResult {
    pub rows_extracted: usize,
    pub state: ExtractionMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionMetadata {
    pub schema: String,
    pub table: String,
    pub last_extraction: DateTime<Utc>,
    pub strategy_state: StrategyState,
}
```

## Usage Examples

### Extract from Catalog Entry

```rust
use rust_sql_extractor::*;

let catalog = Catalog::load("./catalog").await?;
let connector = Arc::new(TiberiusConnector::connect(&conn_str).await?);
let extractor = DataExtractor::new(connector);

let options = ExtractionOptions {
    output_dir: PathBuf::from("./output"),
    writer_format: WriterFormat::Delta,
    batch_size: 5000,
};

for entry in catalog.enabled_entries() {
    println!("Extracting {}...", entry.full_name());
    
    let result = extractor.extract_from_catalog(entry, &options).await?;
    
    println!("  Extracted {} rows", result.rows_extracted);
    
    // Update catalog with new state
    catalog.mark_extracted(&entry.schema, &entry.table, result.state.strategy_state);
}

catalog.save().await?;
```

### Manual CDC Extraction

```rust
let extractor = DataExtractor::new(connector);

// First run (full load + capture LSN)
let result = extractor.extract_cdc("SalesLT", "Customer", None, &options).await?;
println!("Initial load: {} rows", result.rows_extracted);

// Store LSN for next run
let last_lsn = match result.state.strategy_state {
    StrategyState::Cdc { last_lsn } => last_lsn,
    _ => panic!("Expected CDC state"),
};

// Incremental run (changes only)
let result = extractor.extract_cdc("SalesLT", "Customer", Some(last_lsn), &options).await?;
println!("Incremental: {} rows changed", result.rows_extracted);
```

### Watermark with Custom Filter

```rust
let options = ExtractionOptions {
    output_dir: PathBuf::from("./output"),
    writer_format: WriterFormat::Csv,
    batch_size: 10_000,
};

let result = extractor.extract_watermark(
    "SalesLT", 
    "SalesOrderHeader", 
    "ModifiedDate",
    Some(serde_json::json!("2024-01-01T00:00:00Z")),
    &options,
).await?;

println!("Extracted {} orders modified after 2024-01-01", result.rows_extracted);
```

## Memory Management

### Streaming Architecture

DataExtractor uses **streaming batch processing** to handle large tables efficiently:

1. **Query Streaming**: Connector returns async stream of rows (not full result set)
2. **Batch Accumulation**: Rows collected up to `batch_size` (default 10K)
3. **Incremental Write**: Each batch written immediately, memory freed
4. **Memory Profile**: Max memory â‰ˆ `batch_size * row_size`

**Example**: 1M row table with 10K batch size = 100 writes, ~10K rows in memory at any time

### Batch Size Tuning

| Scenario | Recommended Batch Size |
|----------|------------------------|
| **Small tables** (< 100K rows) | 10,000 (default) |
| **Large tables** (> 1M rows) | 50,000 - 100,000 |
| **Wide tables** (many columns) | 5,000 - 10,000 |
| **Memory constrained** | 1,000 - 5,000 |
| **Network optimized** | 20,000 - 50,000 |

## Error Handling

### Partial Extraction Recovery

```rust
match extractor.extract_from_catalog(entry, &options).await {
    Ok(result) => {
        catalog.mark_extracted(&entry.schema, &entry.table, result.state.strategy_state);
    }
    Err(e) => {
        eprintln!("Failed to extract {}.{}: {}", entry.schema, entry.table, e);
        // State not updated - next run will retry from last successful state
    }
}
```

**Recovery Behavior**:
- âœ… Partial writes may exist in output directory
- âœ… Catalog state **NOT** updated on failure
- âœ… Next run retries from last successful checkpoint
- âš ï¸ Manual cleanup of partial output may be needed for Delta writers

## Performance Considerations

### Query Optimization

1. **CDC**: Uses CDC system functions (indexed on LSN)
2. **Change Tracking**: Leverages CT internal tracking (efficient)
3. **Watermark**: Benefits from index on watermark column
4. **Full**: Minimal overhead, but scans entire table

### Parallel Extraction

```rust
use tokio::task;

let tasks: Vec<_> = catalog.enabled_entries()
    .iter()
    .map(|entry| {
        let extractor = extractor.clone();
        let entry = entry.clone();
        let options = options.clone();
        
        task::spawn(async move {
            extractor.extract_from_catalog(&entry, &options).await
        })
    })
    .collect();

for result in futures::future::join_all(tasks).await {
    // Handle results
}
```

**Caution**: Monitor database connection pool limits and CPU/IO contention

## Dependencies

### Direct Dependencies
- **Connector trait** - Database query execution
- **Writer trait** - Output formatting (Delta, CSV, JSONL)
- **serde_json** - Watermark value serialization
- **chrono** - Timestamp handling
- **anyhow** - Error propagation

### Uses These Components
- **Catalog** - Source of extraction configuration (indirect)
- **StrategyState** - State tracking structures

### Used By
- **CLI binary** - `sql-extractor extract` command
- **Web UI** - Manual extraction endpoint
- **Scheduler** - Automated extraction jobs

## Related Documentation

- [/Components/Components](/Components/Components) - Component overview
- [/Components/Catalog](/Components/Catalog) - Extraction configuration source
- [/Components/Connectors](/Components/Connectors) - Database abstraction
- [/Components/Writers](/Components/Writers) - Output formats
- [/Strategies/CDC-Extraction](/Strategies/CDC-Extraction) - CDC strategy details
- [/Strategies/Change-Tracking](/Strategies/Change-Tracking) - CT strategy details
- [/Strategies/Watermark-Extraction](/Strategies/Watermark-Extraction) - Watermark strategy details
- [/Strategies/Full-Extract](/Strategies/Full-Extract) - Full extract strategy
