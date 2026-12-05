# Full Extract

---

**Last Updated**: 2026-02-09  
**Strategy Type**: Complete Table Extraction  
**Scope**: Extract all rows from a table on every run  
**Dependencies**: None  
**Best For**: Small reference tables, dimension tables, tables without incremental metadata  
**Tags**: #strategy #full-extract #baseline #overwrite  
**Agent Keywords**: full table extraction, full load, baseline extraction, overwrite mode, no incremental, complete refresh

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Extract complete table contents on every execution |
| **State Tracking** | `completed` flag only |
| **Performance** | Poor for large tables (full scan every time) |
| **Overhead** | None |
| **Deletions** | âœ… Tracked (via overwrite) |
| **Use Case** | Small tables, no incremental options available |

## Overview

**Full Extract** is the fallback strategy when no incremental method is available. It extracts the entire table on every execution, replacing the previous dataset.

**How It Works**:
1. Query `SELECT * FROM table`
2. Write all rows to output
3. Mark extraction complete

**When Used**:
- No CDC, Change Tracking, or watermark column available
- Reference/dimension tables (< 10K rows)
- Initial baseline for incremental strategies
- User explicitly requests full refresh

**Characteristics**:
- âœ… Simple, always works
- âœ… No SQL Server feature dependencies
- âœ… Deletions handled via overwrite
- âŒ Poor performance for large tables
- âŒ High network/storage overhead

## Detection Logic

ExtractionAdvisor recommends Full Extract when all incremental options fail:

```rust
pub async fn advise_table(
    &self,
    schema: &str,
    table: &str,
) -> Result<TableExtractionAdvice> {
    // Check CDC
    if let Some(cdc) = self.check_cdc(schema, table).await? {
        return Ok(advice_with_cdc(cdc));
    }
    
    // Check Change Tracking
    if self.check_change_tracking(schema, table).await? {
        return Ok(advice_with_ct());
    }
    
    // Check Watermark
    if let Some(watermark) = self.check_watermark(schema, table).await? {
        return Ok(advice_with_watermark(watermark));
    }
    
    // Fallback: Full Extract
    Ok(TableExtractionAdvice {
        schema: schema.to_string(),
        table: table.to_string(),
        strategy: ExtractionStrategy::FullExtract,
        recommendation_summary: "No incremental metadata found. Recommending full extraction.".to_string(),
        primary_key_columns: self.get_primary_keys(schema, table).await?,
        columns: self.get_columns(schema, table).await?,
        use_hashing: false,
    })
}
```

## Extraction Process

### Simple Full Extract

```sql
-- Query: Complete table scan
SELECT *
FROM [SalesLT].[ProductCategory];
```

**State After Extraction**:
```json
{
  "schema": "SalesLT",
  "table": "ProductCategory",
  "last_extraction": "2024-01-15T10:00:00Z",
  "strategy_state": {
    "FullExtract": {
      "completed": true
    }
  }
}
```

### Full Extract with Baseline State Capture

For tables that **could** use incremental strategies in the future, capture state during full extract:

```rust
pub async fn extract_full_with_state(
    &self,
    advice: &TableExtractionAdvice,
    options: &ExtractionOptions,
    table_path: &Path,
) -> Result<ExtractionResult> {
    // 1. Perform full extract
    let query = format!("SELECT * FROM [{}].[{}]", advice.schema, advice.table);
    let mut writer = DeltaWriter::new(table_path);
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    // 2. Capture state for future incremental runs
    let strategy_state = match &advice.strategy {
        ExtractionStrategy::Cdc { .. } => {
            let lsn = self.get_current_cdc_lsn(&advice.schema, &advice.table).await?;
            StrategyState::Cdc { last_lsn: lsn }
        },
        ExtractionStrategy::ChangeTracking => {
            let version = self.get_current_ct_version().await?;
            StrategyState::ChangeTracking { last_version: version }
        },
        ExtractionStrategy::Watermark { column, .. } => {
            let max_value = self.get_max_watermark(&advice.schema, &advice.table, column).await?;
            StrategyState::Watermark { last_value: max_value }
        },
        ExtractionStrategy::FullExtract => {
            StrategyState::FullExtract { completed: true }
        },
    };
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state,
        },
    })
}
```

**Use Case**: User runs full extract with `--force-full` flag to establish baseline, then subsequent runs use incremental.

## DataExtractor Implementation

### Simple Implementation

```rust
pub async fn extract_full(
    &self,
    schema: &str,
    table: &str,
    options: &ExtractionOptions,
) -> Result<ExtractionResult> {
    let query = format!("SELECT * FROM [{}].[{}]", schema, table);
    
    let mut writer = self.create_writer(schema, table, options)?;
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: schema.to_string(),
            table: table.to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::FullExtract {
                completed: true,
            },
        },
    })
}
```

### With Custom Filter

```rust
pub async fn extract_full_with_filter(
    &self,
    schema: &str,
    table: &str,
    filter: &str,
    options: &ExtractionOptions,
) -> Result<ExtractionResult> {
    let query = format!(
        "SELECT * FROM [{}].[{}] WHERE {}",
        schema, table, filter
    );
    
    let mut writer = self.create_writer(schema, table, options)?;
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: schema.to_string(),
            table: table.to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::FullExtract {
                completed: true,
            },
        },
    })
}
```

## Writer Behavior

### Delta Writer: Overwrite Mode

```rust
#[async_trait]
impl Writer for DeltaWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        // ... (table initialization)
        
        // CRITICAL: Overwrite behavior for FullExtract
        if !self.first_batch_written
            && batch.extraction_strategy.as_deref() == Some("FullExtract")
            && table.version().map(|v| v > 0).unwrap_or(false) {
            
            tracing::info!("Full extraction: deleting all existing rows");
            
            let (new_table, metrics) = table.delete()
                .with_predicate(lit(true)) // Delete everything
                .await?;
            
            tracing::info!("Deleted {} rows", metrics.num_deleted_rows);
            *table = new_table;
        }
        
        self.first_batch_written = true;
        
        // Write new batch
        let mut writer = RecordBatchWriter::for_table(table)?;
        writer.write(record_batch).await?;
        writer.flush_and_commit(table).await?;
        
        Ok(())
    }
}
```

**Behavior**:
- **First batch** of FullExtract: Delete all existing rows
- **Subsequent batches**: Append normally
- **Result**: Complete replacement of table data

### CSV/JSONL Writers: File Overwrite

```rust
#[async_trait]
impl Writer for CsvWriter {
    async fn finish(&mut self) -> Result<()> {
        // File is created/overwritten on finish()
        let csv_content = self.buffer.join("\n");
        let mut file = tokio::fs::File::create(&self.output_path).await?;
        file.write_all(csv_content.as_bytes()).await?;
        file.sync_all().await?;
        Ok(())
    }
}
```

**Behavior**: Output file completely replaced on each run

## Performance Characteristics

### Query Performance

| Table Size | Full Extract Time | Incremental (CDC) Time | Ratio |
|-----------|-------------------|----------------------|-------|
| 1K rows | 0.1s | 0.05s | 2x |
| 10K rows | 0.5s | 0.05s | 10x |
| 100K rows | 5s | 0.1s | 50x |
| 1M rows | 60s | 0.5s | 120x |
| 10M rows | 10 min | 2s | 300x |

**Recommendation**: Avoid Full Extract for tables > 100K rows unless necessary

### Network & I/O Impact

**Full Extract** (1M row table, 1KB/row):
- Network: 1 GB transferred
- Disk write: 1 GB
- Duration: 60 seconds

**CDC Extract** (10K changes):
- Network: 10 MB transferred
- Disk write: 10 MB (Delta merge)
- Duration: 0.5 seconds

**Savings**: 100x reduction in data transfer and storage I/O

## Use Cases

### 1. Small Reference Tables

```rust
// ProductCategory table: 40 rows
let result = extractor.extract_full("SalesLT", "ProductCategory", &options).await?;
// Fast enough for full extract every time
```

**Criteria**:
- < 10K rows
- Updated infrequently
- Query time < 1 second

### 2. Dimension Tables (SCD Type 1)

Tables where you always want the current state:
```rust
// Customer dimension: 50K rows, all attributes needed
let result = extractor.extract_full("dim", "Customer", &options).await?;
// Simpler than tracking history
```

### 3. Initial Baseline

```rust
// First run: full extract to establish baseline
let result = extractor.extract_full_with_state(&advice, &options, &path).await?;
// Captures CDC LSN for next run

// Subsequent runs: incremental CDC
let result = extractor.extract_cdc("Sales", "Orders", Some(last_lsn), &options).await?;
```

### 4. Force Refresh (CLI Flag)

```bash
# User requests full refresh to fix data issues
sql-extractor extract --table SalesLT.Customer --force-full
```

## Optimization

### 1. Add WHERE Clause

Reduce extraction scope with custom filter:
```sql
-- Only active customers
SELECT * FROM [SalesLT].[Customer]
WHERE IsActive = 1;

-- Only recent orders
SELECT * FROM [Sales].[Orders]
WHERE OrderDate >= DATEADD(YEAR, -1, GETUTCDATE());
```

**Catalog Configuration**:
```json
{
  "schema": "Sales",
  "table": "Orders",
  "strategy": "FullExtract",
  "custom_filter": "OrderDate >= DATEADD(YEAR, -1, GETUTCDATE())",
  "enabled": true
}
```

### 2. Batch Size Tuning

```rust
let options = ExtractionOptions {
    batch_size: 50_000, // Larger batches for full scans
    ..Default::default()
};
```

**Guideline**:
- Small tables (< 10K): batch_size = 10_000
- Medium tables (10K-100K): batch_size = 20_000
- Large tables (> 100K): batch_size = 50_000

### 3. Off-Peak Scheduling

```json
{
  "name": "Full Extract - Reference Tables",
  "cron_expression": "0 2 * * *",
  "tables": ["SalesLT.ProductCategory", "SalesLT.ProductModel"],
  "enabled": true
}
```

Run full extracts during low-activity periods.

### 4. Partition Pruning

```sql
-- Only extract current year partition
SELECT * FROM [Sales].[Orders]
WHERE OrderDate >= '2024-01-01';
```

## Monitoring

### Track Extraction Time

```rust
let start = std::time::Instant::now();
let result = extractor.extract_full(schema, table, &options).await?;
let duration = start.elapsed();

tracing::info!(
    "Full extract {}.{}: {} rows in {:?}",
    schema, table, result.rows_extracted, duration
);
```

### Alert on Slow Extractions

```rust
if duration > std::time::Duration::from_secs(300) {
    tracing::warn!(
        "Full extract {}.{} took {:?} - consider incremental strategy",
        schema, table, duration
    );
}
```

## Comparison with Incremental Strategies

| Feature | Full Extract | CDC | Change Tracking | Watermark |
|---------|-------------|-----|-----------------|-----------|
| **Setup** | None | Complex | Simple | Simple |
| **Performance** | âŒ Poor (large tables) | âœ… Excellent | âœ… Excellent | âœ… Good |
| **Deletions** | âœ… Yes (overwrite) | âœ… Yes | âœ… Yes | âŒ No |
| **Dependencies** | None | CDC enabled | CT enabled | Watermark column |
| **Best For** | Small tables | Large tables | Large tables | Portable solution |

**Migration Path**:
1. Start with Full Extract (works everywhere)
2. Add watermark column â†’ switch to Watermark strategy
3. Enable Change Tracking â†’ switch to CT strategy
4. Enable CDC â†’ switch to CDC strategy (most efficient)

## Error Handling

### Memory Exhaustion

**Problem**: Full extract of 10M row table exhausts memory

**Solution**: Batched streaming (already implemented)
```rust
// DataExtractor streams batches automatically
let mut stream = connector.extract_table_batches(table, batch_size);

while let Some(batch) = stream.next().await {
    writer.write_batch(&batch).await?;
    // Memory freed after each batch
}
```

### Partial Writes

**Problem**: Extraction fails mid-stream

**Detection**:
```rust
match extractor.extract_full(schema, table, &options).await {
    Ok(result) => {
        catalog.mark_extracted(schema, table, result.state.strategy_state);
        catalog.save().await?;
    }
    Err(e) => {
        tracing::error!("Extraction failed: {}", e);
        // State NOT updated - next run retries from beginning
    }
}
```

**Manual Cleanup**:
```bash
# Remove partial Delta table
rm -rf output/SalesLT.Customer

# Retry extraction
sql-extractor extract --table SalesLT.Customer
```

## Usage Examples

### CLI

```bash
# Simple full extract
sql-extractor extract --table SalesLT.ProductCategory

# Force full refresh (ignore saved state)
sql-extractor extract --table Sales.Orders --force-full

# Full extract with custom filter
sql-extractor extract --table Sales.Orders --filter "OrderDate >= '2024-01-01'"
```

### Programmatic

```rust
use rust_sql_extractor::*;

let connector = TiberiusConnector::connect(&conn_str).await?;
let extractor = DataExtractor::new(&connector, "./output");

let options = ExtractionOptions {
    batch_size: 10_000,
    ..Default::default()
};

// Full extract
let result = extractor.extract_full("SalesLT", "ProductCategory", &options).await?;

println!("Extracted {} rows", result.rows_extracted);
assert!(matches!(
    result.state.strategy_state,
    StrategyState::FullExtract { completed: true }
));
```

## Dependencies

### SQL Requirements
- Table exists and accessible
- SELECT permission

### Rust Dependencies
- **Connector** - Query execution
- **Writer** - Output formatting
- **DataExtractor** - Orchestration

## Related Documentation

- [/Strategies/Strategies](/Strategies/Strategies) - Strategy overview
- [/Strategies/CDC-Extraction](/Strategies/CDC-Extraction) - Incremental alternative
- [/Strategies/Change-Tracking](/Strategies/Change-Tracking) - Incremental alternative
- [/Strategies/Watermark-Extraction](/Strategies/Watermark-Extraction) - Incremental alternative
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction implementation
