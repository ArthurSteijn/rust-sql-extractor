# CDC Extraction

---

**Last Updated**: 2026-02-16  
**Component Type**: Extraction Strategy  
**Scope**: Change Data Capture (CDC) incremental extraction  
**Dependencies**: SQL Server CDC enabled, DataExtractor, MergeDeltaWriter  
**Tags**: #cdc #incremental #change-data-capture #strategy  
**Agent Keywords**: cdc, change data capture, incremental extraction, lsn, log sequence number, capture instance

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Extract only changed rows using SQL Server CDC |
| **Entry Points** | `DataExtractor::extract_cdc()`, `DataExtractor::extract_cdc_merge()` |
| **State Tracking** | LSN (Log Sequence Number) in `StrategyState::Cdc` |
| **Prerequisites** | CDC enabled on table, capture instance exists |
| **Performance** | â­â­â­ Excellent (only changed rows scanned) |

## Overview

**Change Data Capture (CDC)** is a SQL Server feature that automatically tracks all INSERT, UPDATE, and DELETE operations in a shadow table. The DataExtractor uses CDC system functions to query only changed rows since the last extraction, making it the most efficient incremental strategy.

**Key Benefits**:
- âœ… **Complete Change History**: Captures every change with operation type
- âœ… **Minimal Source Load**: No table scan, reads from CDC shadow table
- âœ… **Delete Tracking**: Can identify and propagate deletions
- âœ… **Guaranteed Ordering**: LSN provides chronological order
- âœ… **Column-Level Tracking**: `__$update_mask` shows which columns changed

**Trade-offs**:
- âŒ **Requires Setup**: DBA must enable CDC (one-time setup)
- âŒ **Storage Cost**: CDC shadow tables consume disk space
- âŒ **Retention Policy**: Old LSNs are purged (typically 3+ days)

## CDC Architecture

### SQL Server CDC Components

:::mermaid
graph LR
    A[Source Table: dbo.Customer] -->|INSERT/UPDATE/DELETE| B[Transaction Log]
    B -->|CDC Capture Process| C[CDC Shadow Table: cdc.dbo_Customer_CT]
    C -->|rust-sql-extractor| D[DataExtractor]
    D -->|Query with LSN range| C
    C -->|Changed Rows| D
    D -->|Write| E[Delta Lake]
:::

### CDC Shadow Table Columns

| Column | Type | Purpose |
|--------|------|---------|
| **__$start_lsn** | binary(10) | Log Sequence Number (unique change ID) |
| **__$seqval** | binary(10) | Sequence within LSN for same-transaction operations |
| **__$operation** | int | 1=DELETE, 2=INSERT, 3=UPDATE (before), 4=UPDATE (after) |
| **__$update_mask** | varbinary | Bitmap showing which columns changed |
| **...all source columns...** | varies | Captured column values |

## Enabling CDC (DBA Task)

### Database-Level

```sql
-- Enable CDC on database
USE YourDatabase;
GO
EXEC sys.sp_cdc_enable_db;
GO

-- Verify
SELECT name, is_cdc_enabled 
FROM sys.databases 
WHERE name = DB_NAME();
```

### Table-Level

```sql
-- Enable CDC on table
EXEC sys.sp_cdc_enable_table 
    @source_schema = N'dbo', 
    @source_name = N'Customer', 
    @role_name = NULL, -- No role restriction
    @capture_instance = NULL; -- Auto-generate name
GO

-- Verify
SELECT * FROM cdc.change_tables;
```

**Capture Instance Naming**: Typically `schema_table_CT` (e.g., `dbo_Customer_CT`)

## Detection (ExtractionAdvisor)

```rust
async fn check_cdc(&self, schema: &str, table: &str) -> Result<Option<TableExtractionAdvice>> {
    // Check if CDC schema exists
    let shim_query = "SELECT TOP 1 1 FROM sys.schemas WHERE name = 'cdc'";
    let mut stream = self.connector.query_batches("check_cdc_schema", shim_query, 1);
    if stream.next().await.is_none() {
        return Ok(None); // CDC not enabled on database
    }

    // Check if table has CDC enabled
    let query = format!(
        "SELECT ct.capture_instance 
         FROM cdc.change_tables ct 
         JOIN sys.tables t ON ct.source_object_id = t.object_id 
         JOIN sys.schemas s ON t.schema_id = s.schema_id 
         WHERE s.name = '{}' AND t.name = '{}'",
        schema, table
    );

    let mut stream = self.connector.query_batches("check_cdc", &query, 1);
    if let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        if !batch.rows.is_empty() {
            let capture_instance = batch.rows[0]["capture_instance"].as_str().unwrap().to_string();
            return Ok(Some(TableExtractionAdvice {
                schema: schema.to_string(),
                table: table.to_string(),
                strategy: ExtractionStrategy::Cdc { capture_instance: capture_instance.clone() },
                primary_key_columns: self.get_primary_keys(schema, table).await?,
                recommendation_summary: format!("CDC enabled. Capture instance: {}", capture_instance),
                columns: vec![],
                use_hashing: false,
            }));
        }
    }

    Ok(None)
}
```

## Extraction Implementation

### Phase 1: Initial Full Load

**First Run**: When `extraction_state` is `None`, perform full extract to establish baseline

```rust
pub async fn extract_cdc(
    &self,
    advice: &TableExtractionAdvice,
    capture_instance: &str,
    state: Option<ExtractionState>,
    options: &ExtractionOptions,
    writer: &mut dyn Writer,
) -> Result<ExtractionResult> {
    // No state = first run = full extract to establish baseline
    if state.is_none() {
        tracing::info!("No CDC state found for {}.{}, performing initial full extract",
            advice.schema, advice.table);
        return self.extract_full_with_state(advice, options, &table_path).await;
    }

    // ... incremental CDC extraction follows
}
```

### Phase 2: Incremental CDC Extraction

```rust
pub async fn extract_cdc(
    &self,
    advice: &TableExtractionAdvice,
    capture_instance: &str,
    state: Option<ExtractionState>,
    options: &ExtractionOptions,
    writer: &mut dyn Writer,
) -> Result<ExtractionResult> {
    let last_lsn = match &state {
        Some(ExtractionState { strategy_state: StrategyState::Cdc { last_lsn }, .. }) => {
            last_lsn.clone()
        }
        _ => "0x00000000000000000000".to_string(), // Initial LSN
    };

    // Get current max LSN
    let max_lsn_query = "SELECT sys.fn_cdc_get_max_lsn() AS max_lsn";
    let mut stream = self.connector.query_batches(&advice.full_name(), max_lsn_query, 1);
    let max_lsn = /* parse from result */;

    // Query CDC function for changes
    let query = format!(
        "SELECT * FROM cdc.fn_cdc_get_all_changes_{}(@from_lsn, @to_lsn, 'all')
         WHERE __$start_lsn > {} AND __$start_lsn <= {}",
        capture_instance, last_lsn, max_lsn
    );

    let mut stream = self.connector.query_batches(&advice.full_name(), &query, options.batch_size);
    let mut total_rows = 0;

    while let Some(batch_res) = stream.next().await {
        let mut batch = batch_res?;
        total_rows += batch.rows.len();
        
        if advice.use_hashing {
            self.apply_hashing(&mut batch)?;
        }
        
        writer.write_batch(&batch).await?;
    }

    // Return new state with updated LSN
    Ok(ExtractionResult {
        state: ExtractionState {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Cdc { last_lsn: max_lsn },
        },
        rows_extracted: total_rows,
        query,
    })
}
```

### Phase 3: Merge Deletes and Upserts

For delete tracking, use `MergeDeltaWriter`:

```rust
pub async fn extract_cdc_merge(
    &self,
    advice: &TableExtractionAdvice,
    capture_instance: &str,
    state: Option<ExtractionState>,
    options: &ExtractionOptions,
    writer: &mut MergeDeltaWriter,
) -> Result<ExtractionResult> {
    // Same as extract_cdc, but writer is MergeDeltaWriter
    // Operation column: "__$operation"
    // 1 = DELETE, 2 = INSERT, 4 = UPDATE (after image)
    
    // MergeDeltaWriter will:
    // 1. Separate rows by __$operation
    // 2. Batch delete rows where __$operation = 1
    // 3. Batch insert rows where __$operation IN (2, 4)
}
```

## CDC Query Examples

### Get Max LSN

```sql
SELECT sys.fn_cdc_get_max_lsn() AS max_lsn;
-- Result: 0x00000027000000840003
```

### Get All Changes Since Last LSN

```sql
DECLARE @from_lsn binary(10) = 0x00000025000000420001;
DECLARE @to_lsn binary(10) = sys.fn_cdc_get_max_lsn();

SELECT * 
FROM cdc.fn_cdc_get_all_changes_dbo_Customer_CT(@from_lsn, @to_lsn, 'all')
WHERE __$start_lsn > @from_lsn AND __$start_lsn <= @to_lsn
ORDER BY __$start_lsn, __$seqval;
```

**Result Columns**:
```
__$start_lsn | __$operation | CustomerID | FirstName | LastName | ModifiedDate
0x...001     | 2 (INSERT)   | 101        | John      | Doe      | 2024-01-15
0x...002     | 4 (UPDATE)   | 101        | John      | Smith    | 2024-01-16
0x...003     | 1 (DELETE)   | 101        | NULL      | NULL     | 2024-01-17
```

### Get Net Changes (Latest State Only)

```sql
SELECT * 
FROM cdc.fn_cdc_get_net_changes_dbo_Customer_CT(@from_lsn, @to_lsn, 'all')
ORDER BY __$start_lsn;
```

**Note**: rust-sql-extractor uses `fn_cdc_get_all_changes_*` to capture full history.

## State Management

### Catalog Entry

```json
{
  "schema": "dbo",
  "table": "Customer",
  "strategy": {
    "Cdc": {
      "capture_instance": "dbo_Customer_CT"
    }
  },
  "extraction_state": {
    "schema": "dbo",
    "table": "Customer",
    "last_extraction": "2024-01-16T10:30:00Z",
    "strategy_state": {
      "Cdc": {
        "last_lsn": "0x00000027000000840003"
      }
    }
  }
}
```

### LSN Progression

| Run | From LSN | To LSN | Rows | State After |
|-----|----------|--------|------|-------------|
| 1 (Initial) | N/A | N/A | 1,000,000 | Full extract, LSN = 0x...000001 |
| 2 | 0x...000001 | 0x...000010 | 150 | CDC incremental, LSN = 0x...000010 |
| 3 | 0x...000010 | 0x...000025 | 320 | CDC incremental, LSN = 0x...000025 |

## Performance Characteristics

### Comparison vs Full Extract (10M row table)

| Metric | CDC | Full Extract |
|--------|-----|--------------|
| **Rows Scanned** | Only changed (typically <1%) | All 10M rows |
| **Network Transfer** | ~10KB (100 changed rows) | ~1GB (full table) |
| **Extraction Time** | 2 seconds | 200 seconds |
| **Database Load** | Minimal (read CDC shadow table) | High (full table scan) |
| **Disk I/O** | Low | High |

### Optimization: Batch Deletes with IN Clause

**Before** (Row-by-row deletes):
```rust
for row in &delete_rows {
    let predicate = format!("CustomerID = {}", row["CustomerID"]);
    table.delete(&predicate).await?; // N transactions
}
```

**After** (Batch deletes):
```rust
let ids = delete_rows.iter()
    .map(|r| r["CustomerID"].as_i64().unwrap())
    .collect::<Vec<_>>();
let predicate = format!("CustomerID IN ({})", ids.join(", "));
table.delete(&predicate).await?; // 1 transaction
```

**Result**: 90% reduction in transactions (21 â†’ 2 per batch)

## Troubleshooting

### CDC Not Enabled Error

```
Error: Failed to extract table dbo.Customer
Caused by: No CDC capture instance found
```

**Solution**: Enable CDC on the table (see "Enabling CDC" section above)

### LSN Out of Range Error

```
Error: LSN 0x00000020000000100001 is before the minimum LSN
```

**Cause**: Requested LSN has been purged by CDC cleanup job

**Solution**: Reset extraction state to trigger full load:
```bash
sql-extractor catalog reset-state --tables "dbo.Customer"
```

### Empty CDC Results

**Check CDC Status**:
```sql
-- Verify CDC is capturing
SELECT * FROM cdc.change_tables;

-- Check CDC jobs are running
EXEC sys.sp_cdc_help_jobs;

-- View current LSN range
SELECT sys.fn_cdc_get_min_lsn('dbo_Customer_CT') AS min_lsn,
       sys.fn_cdc_get_max_lsn() AS max_lsn;
```

## Related Documentation

- [/Strategies/Strategies](/Strategies/Strategies) - Strategy overview
- [/Strategies/Change-Tracking](/Strategies/Change-Tracking) - Alternative incremental strategy
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction orchestration
- [/Components/Extraction-Advisor](/Components/Extraction-Advisor) - CDC detection
- [/Components/Writers](/Components/Writers) - MergeDeltaWriter for deletes
