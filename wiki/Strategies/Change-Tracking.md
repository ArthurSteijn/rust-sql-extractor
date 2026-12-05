# Change Tracking Extraction

---

**Last Updated**: 2026-02-09  
**Strategy Type**: Incremental Change Capture  
**Scope**: Lightweight change tracking using SQL Server Change Tracking feature  
**Dependencies**: SQL Server Change Tracking enabled on database and tables  
**Best For**: Tables with low-to-moderate change volume, simple change capture needs  
**Tags**: #strategy #change-tracking #incremental #sync-version  
**Agent Keywords**: change tracking, sync version, CHANGETABLE, SYS_CHANGE_VERSION, SYS_CHANGE_OPERATION, incremental extraction

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Capture only rows that changed since last extraction using Change Tracking |
| **State Tracking** | `CHANGE_TRACKING_CURRENT_VERSION()` sync version |
| **Performance** | Excellent (indexed tracking tables) |
| **Overhead** | Low (2-3% storage, minimal CPU) |
| **Retention** | Configurable (default 2 days) |
| **Deletions** | âœ… Tracked (optional with `SYS_CHANGE_OPERATION`) |

## Overview

**SQL Server Change Tracking** is a lightweight synchronization mechanism that records which rows have changed without capturing the actual changed values. It's simpler than CDC and ideal for scenarios where you need to know **what changed**, not **what it changed from**.

**How It Works**:
1. Change Tracking creates internal tracking tables
2. SQL Server records INSERTs, UPDATEs, DELETEs with version numbers
3. Query `CHANGETABLE(CHANGES ...)` to get changed primary keys
4. Join with base table to get current values

**Use Cases**:
- Incremental data warehouse loads
- Cache synchronization
- Reporting table refresh
- Change-based ETL pipelines

## Prerequisites

### Enable Change Tracking on Database

```sql
-- Enable at database level
ALTER DATABASE AdventureWorksLT
SET CHANGE_TRACKING = ON
(CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);
```

**Parameters**:
- `CHANGE_RETENTION`: How long to keep change history (2-14 days typical)
- `AUTO_CLEANUP`: Automatically purge old changes

### Enable Change Tracking on Table

```sql
-- Enable on specific table
ALTER TABLE SalesLT.Customer
ENABLE CHANGE_TRACKING
WITH (TRACK_COLUMNS_UPDATED = OFF);
```

**Options**:
- `TRACK_COLUMNS_UPDATED = OFF`: Don't track which specific columns changed (recommended for performance)
- `TRACK_COLUMNS_UPDATED = ON`: Track column-level changes (adds overhead)

### Verify Change Tracking

```sql
-- Check database-level setting
SELECT 
    name,
    is_change_tracking_on,
    change_tracking_retention_period,
    change_tracking_retention_period_units_desc
FROM sys.databases
WHERE name = 'AdventureWorksLT';

-- Check table-level settings
SELECT 
    OBJECT_NAME(object_id) AS table_name,
    is_track_columns_updated_on
FROM sys.change_tracking_tables;
```

## Detection Query

ExtractionAdvisor uses this query to detect Change Tracking:

```sql
SELECT 1
FROM sys.change_tracking_tables ct
INNER JOIN sys.tables t ON ct.object_id = t.object_id
INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
WHERE s.name = @schema AND t.name = @table;
```

## Extraction Process

### Initial Load (No Previous State)

```sql
-- First run: full table extraction
SELECT *
FROM [SalesLT].[Customer];

-- Capture current version for next run
SELECT CHANGE_TRACKING_CURRENT_VERSION();
-- Returns: 1234
```

**State After Initial Load**:
```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "last_extraction": "2024-01-15T10:00:00Z",
  "strategy_state": {
    "ChangeTracking": {
      "last_version": 1234
    }
  }
}
```

### Incremental Load (With Previous State)

```sql
-- Get changes since last version
DECLARE @last_version BIGINT = 1234;
DECLARE @current_version BIGINT = CHANGE_TRACKING_CURRENT_VERSION();

SELECT 
    t.*,
    ct.SYS_CHANGE_VERSION,
    ct.SYS_CHANGE_OPERATION, -- 'I' (insert), 'U' (update), 'D' (delete)
    ct.SYS_CHANGE_COLUMNS,   -- Changed columns bitmap (if TRACK_COLUMNS_UPDATED = ON)
    ct.SYS_CHANGE_CONTEXT    -- Application context (rarely used)
FROM [SalesLT].[Customer] t
RIGHT OUTER JOIN CHANGETABLE(CHANGES [SalesLT].[Customer], @last_version) ct
    ON t.CustomerID = ct.CustomerID  -- Primary key join
WHERE ct.SYS_CHANGE_VERSION <= @current_version;
```

**Query Behavior**:
- `RIGHT OUTER JOIN`: Includes deleted rows (NULL in base table)
- `SYS_CHANGE_OPERATION = 'I'`: New rows
- `SYS_CHANGE_OPERATION = 'U'`: Modified rows
- `SYS_CHANGE_OPERATION = 'D'`: Deleted rows (NULL values except PK)

### State Update

After successful extraction:
```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "last_extraction": "2024-01-15T11:00:00Z",
  "strategy_state": {
    "ChangeTracking": {
      "last_version": 1250
    }
  }
}
```

## DataExtractor Implementation

### Pseudo-code

```rust
pub async fn extract_change_tracking(
    &self,
    schema: &str,
    table: &str,
    last_version: Option<i64>,
    options: &ExtractionOptions,
) -> Result<ExtractionResult> {
    // Get current version
    let current_version = self.get_current_ct_version().await?;
    
    // Build query based on state
    let query = if let Some(last_ver) = last_version {
        // Incremental: query changes since last_version
        let pk_columns = self.get_primary_key_columns(schema, table).await?;
        let pk_join = pk_columns.iter()
            .map(|pk| format!("t.[{}] = ct.[{}]", pk, pk))
            .collect::<Vec<_>>()
            .join(" AND ");
        
        format!(
            r#"
            DECLARE @last_version BIGINT = {};
            DECLARE @current_version BIGINT = {};
            
            SELECT 
                t.*,
                ct.SYS_CHANGE_OPERATION
            FROM [{}].[{}] t
            RIGHT OUTER JOIN CHANGETABLE(CHANGES [{}].[{}], @last_version) ct
                ON {}
            WHERE ct.SYS_CHANGE_VERSION <= @current_version
            "#,
            last_ver, current_version, schema, table, schema, table, pk_join
        )
    } else {
        // Initial load: full table
        format!("SELECT * FROM [{}].[{}]", schema, table)
    };
    
    // Stream data to writer
    let mut writer = self.create_writer(schema, table, options)?;
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: schema.to_string(),
            table: table.to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::ChangeTracacking {
                last_version: current_version,
            },
        },
    })
}
```

### Get Current Version

```rust
async fn get_current_ct_version(&self) -> Result<i64> {
    let query = "SELECT CHANGE_TRACKING_CURRENT_VERSION()";
    let row = self.connector.query_single(query).await?;
    let version: i64 = row.get(0)?;
    Ok(version)
}
```

## Handling Deletions

### Strategy 1: Track Delete Operations (Recommended)

```sql
SELECT 
    t.*,
    ct.SYS_CHANGE_OPERATION
FROM [SalesLT].[Customer] t
RIGHT OUTER JOIN CHANGETABLE(CHANGES [SalesLT].[Customer], @last_version) ct
    ON t.CustomerID = ct.CustomerID
WHERE ct.SYS_CHANGE_VERSION <= @current_version;
```

**Result for Deleted Row**:
```json
{
  "CustomerID": 123,
  "FirstName": null,
  "LastName": null,
  "SYS_CHANGE_OPERATION": "D"
}
```

**Delta Lake Merge**:
```sql
MERGE INTO target
USING source
ON target.CustomerID = source.CustomerID
WHEN MATCHED AND source.SYS_CHANGE_OPERATION = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

### Strategy 2: Soft Deletes

Add `IsDeleted` flag in target:
```rust
if row.get("SYS_CHANGE_OPERATION") == Some("D") {
    row.insert("IsDeleted", true);
    row.insert("DeletedAt", Utc::now());
}
```

## Performance Considerations

### Change Tracking Overhead

| Aspect | Impact |
|--------|--------|
| **Storage** | 2-3% of base table size |
| **DML Performance** | < 5% overhead on INSERT/UPDATE/DELETE |
| **Query Performance** | Excellent (indexed internal tables) |
| **Maintenance** | Auto-cleanup (configurable) |

### Optimization Best Practices

1. **Set Appropriate Retention**:
   - Too short: Risk of missed changes if extraction fails
   - Too long: Increased storage and cleanup overhead
   - Recommended: 2-3x extraction frequency (e.g., 2 days for daily runs)

2. **Disable Column Tracking**:
   ```sql
   ALTER TABLE SalesLT.Customer
   ENABLE CHANGE_TRACKING
   WITH (TRACK_COLUMNS_UPDATED = OFF); -- Reduces overhead
   ```

3. **Index Primary Keys**:
   - Change Tracking requires primary key or unique index
   - Ensure PKs are properly indexed for join performance

4. **Batch Size Tuning**:
   ```rust
   let options = ExtractionOptions {
       batch_size: 10_000, // Adjust based on change volume
       ..Default::default()
   };
   ```

### Query Performance Example

```sql
-- Efficient: indexed PK join
SELECT t.*, ct.SYS_CHANGE_OPERATION
FROM [SalesLT].[Customer] t
RIGHT OUTER JOIN CHANGETABLE(CHANGES [SalesLT].[Customer], 1000) ct
    ON t.CustomerID = ct.CustomerID;  -- PK join
-- Execution time: ~50ms for 10K changes

-- Inefficient: querying version range without filter
SELECT *
FROM CHANGETABLE(CHANGES [SalesLT].[Customer], 1) ct; -- Full scan from version 1
-- Execution time: seconds to minutes
```

## Comparison with CDC

| Feature | Change Tracking | CDC |
|---------|----------------|-----|
| **Setup** | Simple (2 commands) | Complex (SQL Agent, storage) |
| **Storage** | 2-3% | 5-20% |
| **DML Overhead** | < 5% | 10-15% |
| **Data Captured** | Primary key only, current values | All column values, before/after |
| **Retention** | Days | Weeks/months |
| **Deletions** | Yes (operation flag) | Yes (with values) |
| **Schema Changes** | Automatic | Manual reconfiguration |
| **Best For** | Simple sync, cache refresh | Auditing, data warehousing |

**When to Use Change Tracking**:
- âœ… Incremental ETL without historical values
- âœ… Simple change detection
- âœ… Low-maintenance solution
- âœ… Database-level feature support unavailable

**When to Use CDC Instead**:
- âœ… Need historical values (before/after)
- âœ… Compliance/auditing requirements
- âœ… Complex change analysis
- âœ… Multiple consumers with different sync points

## Error Handling

### Version Cleanup (Data Loss)

**Problem**: Extraction interval > retention period â†’ changes lost

```sql
-- Check minimum version available
SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('SalesLT.Customer'));
-- Returns: 1200

-- Your last_version: 1000
-- Error: Changes between 1000-1199 purged
```

**Detection**:
```rust
async fn validate_version(&self, table_object_id: i64, last_version: i64) -> Result<()> {
    let query = format!(
        "SELECT CHANGE_TRACKING_MIN_VALID_VERSION({})",
        table_object_id
    );
    let min_version: i64 = self.connector.query_single(&query).await?.get(0)?;
    
    if last_version < min_version {
        return Err(anyhow!(
            "Change tracking data lost. Last version {} is below minimum {}. Require full reload.",
            last_version, min_version
        ));
    }
    Ok(())
}
```

**Recovery**: Fall back to full extract

```rust
if let Err(e) = validate_version(table_id, last_version).await {
    tracing::warn!("Change tracking validation failed: {}. Performing full extract.", e);
    return self.extract_full( schema, table, options).await;
}
```

### Schema Changes

Change Tracking handles schema changes automatically (columns added/dropped), but **primary key changes require manual intervention**:

```sql
-- Primary key change invalidates Change Tracking
ALTER TABLE SalesLT.Customer DROP CONSTRAINT PK_Customer;
-- Change Tracking automatically disabled

-- Re-enable after PK changes
ALTER TABLE SalesLT.Customer
ADD CONSTRAINT PK_Customer PRIMARY KEY (NewCustomerID);

ALTER TABLE SalesLT.Customer
ENABLE CHANGE_TRACKING;
```

## Usage Examples

### CLI Extraction

```bash
# Initial load
sql-extractor extract --table SalesLT.Customer

# Incremental run (uses saved state)
sql-extractor extract --table SalesLT.Customer

# Force full reload (ignore state)
sql-extractor extract --table SalesLT.Customer --force-full
```

### Programmatic Extraction

```rust
use rust_sql_extractor::*;

let connector = TiberiusConnector::connect(&conn_str).await?;
let extractor = DataExtractor::new(&connector, "./output");

let options = ExtractionOptions {
    batch_size: 10_000,
    ..Default::default()
};

// First run (full load)
let result = extractor.extract_change_tracking(
    "SalesLT",
    "Customer",
    None, // No previous version
    &options
).await?;

println!("Extracted {} rows", result.rows_extracted);
let last_version = match result.state.strategy_state {
    StrategyState::ChangeTracking { last_version } => last_version,
    _ => panic!(),
};

// Incremental run
let result = extractor.extract_change_tracking(
    "SalesLT",
    "Customer",
    Some(last_version),
    &options
).await?;

println!("Incremental: {} changes", result.rows_extracted);
```

## Monitoring

### Change Volume Query

```sql
SELECT 
    OBJECT_NAME(object_id) AS table_name,
    COUNT(*) AS change_count
FROM sys.dm_tran_commit_table
WHERE commit_time >= DATEADD(HOUR, -1, GETDATE())
GROUP BY object_id
ORDER BY change_count DESC;
```

### Retention Check

```sql
SELECT 
    t.name AS table_name,
    CHANGE_TRACKING_MIN_VALID_VERSION(t.object_id) AS min_valid_version,
    CHANGE_TRACKING_CURRENT_VERSION() AS current_version,
    CHANGE_TRACKING_CURRENT_VERSION() - CHANGE_TRACKING_MIN_VALID_VERSION(t.object_id) AS retention_window
FROM sys.change_tracking_tables ct
INNER JOIN sys.tables t ON ct.object_id = t.object_id;
```

## Dependencies

### SQL Server Requirements
- SQL Server 2008+ (2012+ recommended)
- Change Tracking feature enabled
- Primary key or unique index on tables

### Rust Dependencies
- **Connector** - Query execution
- **DataExtractor** - Orchestration
- **Catalog** - State persistence

## Related Documentation

- [/Strategies/Strategies](/Strategies/Strategies) - Strategy overview
- [/Strategies/CDC-Extraction](/Strategies/CDC-Extraction) - Alternative incremental strategy
- [/Strategies/Watermark-Extraction](/Strategies/Watermark-Extraction) - Column-based incremental
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction implementation
- [/Components/Extraction-Advisor](/Components/Extraction-Advisor) - Strategy detection
