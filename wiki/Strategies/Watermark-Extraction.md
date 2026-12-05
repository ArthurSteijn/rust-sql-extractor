# Watermark Extraction

---

**Last Updated**: 2026-02-16  
**Strategy Type**: Column-Based Incremental Capture  
**Scope**: Incremental extraction using monotonically increasing column values  
**Dependencies**: Monotonic watermark column (DateTime, Identity, RowVersion)  
**Best For**: Tables with reliable timestamp/sequence columns, no CDC/CT available  
**Tags**: #strategy #watermark #incremental #timestamp #identity  
**Agent Keywords**: watermark column, modified date, datetime watermark, identity watermark, rowversion, incremental extraction

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Capture rows where watermark column > last extracted value |
| **State Tracking** | `MAX(watermark_column)` from last extraction |
| **Performance** | Good (requires index on watermark column) |
| **Overhead** | None (no SQL Server feature required) |
| **Deletions** | âŒ Not tracked (use soft deletes) |
| **Supported Types** | DateTime, DateTime2, Int (Identity), Binary (RowVersion) |

## Overview

**Watermark-based extraction** uses a monotonically increasing column to identify new or modified rows. This is the most portable incremental strategy, working with any database that has a reliable timestamp or sequence column.

**How It Works**:
1. Track the maximum value of the watermark column from last extraction
2. Query `WHERE watermark_column > last_value`
3. Extract results and update state with new maximum

**Common Watermark Columns**:
- `ModifiedDate` / `UpdatedAt` / `LastModified` (DateTime)
- `CreatedDate` / `CreatedAt` (DateTime, for insert-only tables)
- `ID` columns with AUTO_INCREMENT/IDENTITY (Int)
- `RowVersion` / `Timestamp` (Binary)

**Use Cases**:
- Tables without CDC or Change Tracking
- Cross-platform extraction (works on any RDBMS)
- Simple append-only or update-tracked tables
- Staging tables with ETL timestamps

## Prerequisites

### Required: Monotonic Watermark Column

The watermark column **must** satisfy:
1. **Non-nullable**: No NULL values allowed
2. **Monotonically increasing**: New/updated rows always have higher values
3. **Indexed**: For query performance
4. **Updated on every change**: For UPDATE tracking

### Recommended Column Patterns

**DateTime Watermark** (Most Common):
```sql
ALTER TABLE SalesLT.Customer
ADD ModifiedDate DATETIME2 NOT NULL DEFAULT GETUTCDATE();

-- Update trigger to maintain ModifiedDate
CREATE TRIGGER trg_Customer_ModifiedDate
ON SalesLT.Customer
AFTER UPDATE
AS
BEGIN
    UPDATE c
    SET c.ModifiedDate = GETUTCDATE()
    FROM SalesLT.Customer c
    INNER JOIN inserted i ON c.CustomerID = i.CustomerID;
END;
```

**Identity Column Watermark** (Insert-Only Tables):
```sql
CREATE TABLE Orders (
    OrderID INT IDENTITY(1,1) PRIMARY KEY,
    CustomerID INT,
    OrderDate DATETIME,
    -- OrderID is the watermark
);
```

**RowVersion Watermark** (SQL Server Only):
```sql
ALTER TABLE SalesLT.Product
ADD RowVer ROWVERSION NOT NULL;
-- SQL Server automatically updates RowVer on every UPDATE
```

### Index Watermark Column

```sql
-- Critical for query performance
CREATE INDEX IX_Customer_ModifiedDate 
ON SalesLT.Customer (ModifiedDate);
```

## Detection Logic

ExtractionAdvisor detects watermark columns with this logic:

```rust
async fn detect_watermark_column(&self, schema: &str, table: &str) -> Result<Option<WatermarkCandidate>> {
    let query = format!(
        r#"
        SELECT 
            c.COLUMN_NAME,
            c.DATA_TYPE,
            c.IS_NULLABLE,
            CASE 
                WHEN c.DATA_TYPE IN ('datetime', 'datetime2', 'datetimeoffset') THEN 'DateTime'
                WHEN c.DATA_TYPE IN ('int', 'bigint') AND ic.COLUMN_NAME IS NOT NULL THEN 'Identity'
                WHEN c.DATA_TYPE = 'timestamp' THEN 'RowVersion'
                ELSE NULL
            END AS watermark_type
        FROM INFORMATION_SCHEMA.COLUMNS c
        LEFT JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc 
            ON tc.TABLE_SCHEMA = c.TABLE_SCHEMA 
            AND tc.TABLE_NAME = c.TABLE_NAME 
            AND tc.CONSTRAINT_TYPE = 'IDENTITY'
        LEFT JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ic
            ON ic.TABLE_SCHEMA = c.TABLE_SCHEMA
            AND ic.TABLE_NAME = c.TABLE_NAME
            AND ic.COLUMN_NAME = c.COLUMN_NAME
            AND tc.CONSTRAINT_NAME = ic.CONSTRAINT_NAME
        WHERE c.TABLE_SCHEMA = '{}'
          AND c.TABLE_NAME = '{}'
          AND c.IS_NULLABLE = 'NO'
          AND (
              c.DATA_TYPE IN ('datetime', 'datetime2', 'datetimeoffset')
              OR (c.DATA_TYPE IN ('int', 'bigint') AND ic.COLUMN_NAME IS NOT NULL)
              OR c.DATA_TYPE = 'timestamp'
          )
        ORDER BY 
            CASE c.DATA_TYPE 
                WHEN 'datetime' THEN 1
                WHEN 'datetime2' THEN 1
                WHEN 'timestamp' THEN 2
                ELSE 3
            END,
            c.COLUMN_NAME
        "#,
        schema, table
    );
    
    let row = self.connector.query_single(&query).await?;
    
    if let Some(column_name) = row.get::<&str, _>("COLUMN_NAME") {
        Ok(Some(WatermarkCandidate {
            column_name: column_name.to_string(),
            watermark_type: row.get("watermark_type")?,
            confidence: calculate_confidence(&column_name, &watermark_type),
        }))
    } else {
        Ok(None)
    }
}
```

**Confidence Scoring**:
```rust
fn calculate_confidence(column_name: &str, watermark_type: &str) -> f64 {
    let name_lower = column_name.to_lowercase();
    
    match watermark_type {
        "DateTime" => {
            if name_lower.contains("modified") || name_lower.contains("updated") {
                0.9 // High confidence
            } else if name_lower.contains("created") || name_lower.contains("date") {
                0.7 // Medium confidence
            } else {
                0.5 // Low confidence
            }
        },
        "Identity" => {
            if name_lower.ends_with("id") && name_lower.contains("order") {
                0.8 // High for OrderID-type columns
            } else {
                0.6
            }
        },
        "RowVersion" => 0.95, // Very high (SQL Server managed)
        _ => 0.3,
    }
}
```

## Extraction Process

### Initial Load (No Previous State)

```sql
-- First run: full table extraction with ordering
SELECT *
FROM [SalesLT].[Customer]
ORDER BY ModifiedDate;

-- Capture maximum watermark for next run
SELECT MAX(ModifiedDate)
FROM [SalesLT].[Customer];
-- Returns: 2024-01-15 10:30:00.123
```

**State After Initial Load**:
```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "last_extraction": "2024-01-15T11:00:00Z",
  "strategy_state": {
    "Watermark": {
      "last_value": "2024-01-15T10:30:00.123Z"
    }
  }
}
```

### Incremental Load (With Previous State)

```sql
-- Get rows modified since last extraction
SELECT *
FROM [SalesLT].[Customer]
WHERE ModifiedDate > '2024-01-15 10:30:00.123'
ORDER BY ModifiedDate;

-- Capture new maximum
SELECT MAX(ModifiedDate)
FROM [SalesLT].[Customer]
WHERE ModifiedDate > '2024-01-15 10:30:00.123';
-- Returns: 2024-01-15 11:00:00.456
```

**State Update**:
```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "last_extraction": "2024-01-15T12:00:00Z",
  "strategy_state": {
    "Watermark": {
      "last_value": "2024-01-15T11:00:00.456Z"
    }
  }
}
```

## Watermark Types

### DateTime Watermark

**SQL Server Types**: `datetime`, `datetime2`, `datetimeoffset`, `date`, `time`

**Extraction Query**:
```sql
SELECT *
FROM [SalesLT].[Customer]
WHERE ModifiedDate > @last_value
ORDER BY ModifiedDate;
```

**State Representation**:
```json
{
  "Watermark": {
    "last_value": "2024-01-15T10:30:00.123Z"
  }
}
```

**Advantages**:
- âœ… Human-readable
- âœ… Easy to troubleshoot
- âœ… Works across time zones (use UTC)

**Pitfalls**:
- âš ï¸ Clock skew can cause missed updates
- âš ï¸ Concurrent updates may have same timestamp
- âš ï¸ Application must maintain column on updates

### Identity Watermark

**SQL Server Types**: `int IDENTITY`, `bigint IDENTITY`

**Extraction Query**:
```sql
SELECT *
FROM [Sales].[Orders]
WHERE OrderID > @last_value
ORDER BY OrderID;
```

**State Representation**:
```json
{
  "Watermark": {
    "last_value": 987654
  }
}
```

**Advantages**:
- âœ… Guaranteed monotonic (database-managed)
- âœ… No timestamp precision issues
- âœ… Fast integer comparison

**Limitations**:
- âŒ Only works for INSERT-only tables
- âŒ UPDATEs not tracked (identity doesn't change)

**Use Case**: Append-only transaction tables (Orders, Logs, Events)

### RowVersion Watermark

**SQL Server Type**: `rowversion` / `timestamp`

**Extraction Query**:
```sql
SELECT *
FROM [SalesLT].[Product]
WHERE RowVer > @last_value
ORDER BY RowVer;
```

**State Representation**:
```json
{
  "Watermark": {
    "last_value": "AAAAAAAAB9E=" 
  }
}
```
(Base64-encoded binary)

**Advantages**:
- âœ… Automatic management by SQL Server
- âœ… Tracks both INSERT and UPDATE
- âœ… No application code required

**Limitations**:
- âŒ SQL Server specific
- âŒ Binary comparison (less human-readable)

## DataExtractor Implementation

### Pseudo-code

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
            FROM [{}].[{}]
            WHERE [{}] > {}
            ORDER BY [{}]
            "#,
            schema, table, watermark_column,
            Self::format_watermark_value(val),
            watermark_column
        )
    } else {
        // Initial load
        format!(
            "SELECT * FROM [{}].[{}] ORDER BY [{}]",
            schema, table, watermark_column
        )
    };
    
    // Stream data to writer
    let mut writer = self.create_writer(schema, table, options)?;
    let rows_written = self.stream_to_writer(&query, &mut writer, options).await?;
    
    // Capture new maximum watermark
    let new_max = self.get_max_watermark(schema, table, watermark_column).await?;
    
    Ok(ExtractionResult {
        rows_extracted: rows_written,
        state: ExtractionMetadata {
            schema: schema.to_string(),
            table: table.to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Watermark {
                last_value: new_max,
            },
        },
    })
}
```

### Get Maximum Watermark

```rust
async fn get_max_watermark(
    &self,
    schema: &str,
    table: &str,
    column: &str,
) -> Result<serde_json::Value> {
    let query = format!(
        "SELECT MAX([{}]) AS max_value FROM [{}].[{}]",
        column, schema, table
    );
    
    let row = self.connector.query_single(&query).await?;
    let max_value: serde_json::Value = row.get("max_value")?;
    
    Ok(max_value)
}
```

### Format Watermark Value for SQL

```rust
fn format_watermark_value(val: &serde_json::Value) -> String {
    match val {
        Value::String(s) => format!("'{}'", s.replace("'", "''")), // Escape quotes
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => if *b { "1".to_string() } else { "0".to_string() },
        _ => "NULL".to_string(),
    }
}
```

## Optimization

### Indexing Strategy

**Critical**: Index on watermark column
```sql
CREATE INDEX IX_Customer_ModifiedDate 
ON SalesLT.Customer (ModifiedDate)
INCLUDE (CustomerID, FirstName, LastName); -- Optional: covering index
```

**Query Plan Analysis**:
```sql
-- Without index: Table Scan (slow)
SELECT * FROM SalesLT.Customer WHERE ModifiedDate > '2024-01-15';
-- Cost: 100 units

-- With index: Index Seek (fast)
CREATE INDEX IX_Customer_ModifiedDate ON SalesLT.Customer (ModifiedDate);
SELECT * FROM SalesLT.Customer WHERE ModifiedDate > '2024-01-15';
-- Cost: 5 units
```

### Partitioning for Large Tables

```sql
-- Partition by date range
CREATE PARTITION FUNCTION PF_ModifiedDate (datetime2)
AS RANGE RIGHT FOR VALUES 
('2023-01-01', '2023-07-01', '2024-01-01');

CREATE PARTITION SCHEME PS_ModifiedDate
AS PARTITION PF_ModifiedDate
ALL TO ([PRIMARY]);

-- Create table on partition scheme
CREATE TABLE Customers (
    CustomerID INT,
    FirstName NVARCHAR(50),
    ModifiedDate DATETIME2 NOT NULL,
    INDEX IX_ModifiedDate CLUSTERED (ModifiedDate)
) ON PS_ModifiedDate(ModifiedDate);
```

**Benefits**:
- Partition elimination for historical queries
- Faster incremental extractions (only scan recent partitions)

### Batch Size Tuning

```rust
let options = ExtractionOptions {
    batch_size: match expected_changes {
        0..=1_000 => 1_000,
        1_001..=10_000 => 5_000,
        10_001..=100_000 => 10_000,
        _ => 50_000,
    },
    ..Default::default()
};
```

## Handling Edge Cases

### Concurrent Updates (Timestamp Collisions)

**Problem**: Multiple rows updated in same millisecond
```sql
UPDATE SalesLT.Customer SET ... WHERE CustomerID IN (1, 2, 3);
-- All get ModifiedDate = '2024-01-15 10:30:00.123'
```

**Solution 1**: Use higher precision timestamp
```sql
ALTER TABLE SalesLT.Customer
ALTER COLUMN ModifiedDate DATETIME2(7); -- Nanosecond precision
```

**Solution 2**: Composite watermark (timestamp + ID)
```sql
SELECT *
FROM SalesLT.Customer
WHERE ModifiedDate >= @last_timestamp
  AND NOT (ModifiedDate = @last_timestamp AND CustomerID <= @last_id)
ORDER BY ModifiedDate, CustomerID;
```

### Clock Skew

**Problem**: Application server clock ahead of database server
```
App time:  2024-01-15 10:35:00
DB time:   2024-01-15 10:30:00
Row inserted with ModifiedDate = 2024-01-15 10:34:00
```

**Solution**: Always use database time
```sql
CREATE OR ALTER TRIGGER trg_Customer_ModifiedDate
ON SalesLT.Customer
AFTER UPDATE
AS
BEGIN
    UPDATE c
    SET c.ModifiedDate = SYSUTCDATETIME() -- Database time
    FROM SalesLT.Customer c
    INNER JOIN inserted i ON c.CustomerID = i.CustomerID;
END;
```

### Deletions Not Tracked

**Problem**: Watermark extraction doesn't capture DELETE operations

**Solution**: Soft deletes
```sql
ALTER TABLE SalesLT.Customer
ADD IsDeleted BIT NOT NULL DEFAULT 0,
    DeletedDate DATETIME2 NULL;

-- Instead of DELETE
UPDATE SalesLT.Customer
SET IsDeleted = 1, DeletedDate = GETUTCDATE(), ModifiedDate = GETUTCDATE()
WHERE CustomerID = 123;
```

**Extraction Filter**:
```sql
SELECT *
FROM SalesLT.Customer
WHERE ModifiedDate > @last_value
  AND (IsDeleted = 0 OR DeletedDate > @last_value);
```

## Comparison with Other Strategies

| Feature | Watermark | CDC | Change Tracking |
|---------|-----------|-----|-----------------|
| **Setup** | Simple (column + index) | Complex | Simple |
| **Deletions** | âŒ (soft deletes only) | âœ… | âœ… |
| **Overhead** | None | 10-15% | < 5% |
| **Portability** | âœ… Any database | âŒ SQL Server only | âŒ SQL Server only |
| **Historical Values** | âŒ Current only | âœ… Before/after | âŒ Current only |
| **Accuracy** | âš ï¸ Depends on column maintenance | âœ… 100% | âœ… 100% |
| **Best For** | Cross-platform, simple tables | Auditing, compliance | Simple CDC alternative |

**When to Use Watermark**:
- âœ… CDC/CT not available
- âœ… Cross-platform extraction
- âœ… Simple append/update patterns
- âœ… Column already exists and maintained

**When to Use Alternative**:
- âœ… Need 100% accuracy â†’ CDC
- âœ… Need deletion tracking â†’ CDC or Change Tracking
- âœ… SQL Server only â†’ Change Tracking (simpler than CDC)

## Usage Examples

### CLI Extraction

```bash
# Advisor recommends watermark column
sql-extractor advise --catalog ./catalog

# Extract using watermark
sql-extractor extract --table SalesLT.Customer

# Override watermark column
sql-extractor extract --table SalesLT.Customer --watermark-column UpdatedAt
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
let result = extractor.extract_watermark(
    "SalesLT",
    "Customer",
    "ModifiedDate",
    None,
    &options
).await?;

println!("Extracted {} rows", result.rows_extracted);
let last_value = match result.state.strategy_state {
    StrategyState::Watermark { last_value } => last_value,
    _ => panic!(),
};

// Incremental run
let result = extractor.extract_watermark(
    "SalesLT",
    "Customer",
    "ModifiedDate",
    Some(last_value),
    &options
).await?;

println!("Incremental: {} changes", result.rows_extracted);
```

## Monitoring

### Check Watermark Distribution

```sql
-- Analyze watermark value distribution
SELECT 
    DATEPART(YEAR, ModifiedDate) AS Year,
    DATEPART(MONTH, ModifiedDate) AS Month,
    COUNT(*) AS RowCount
FROM SalesLT.Customer
GROUP BY DATEPART(YEAR, ModifiedDate), DATEPART(MONTH, ModifiedDate)
ORDER BY Year DESC, Month DESC;
```

### Detect Stale Data

```sql
-- Find tables with old watermark values
SELECT 
    t.name AS table_name,
    MAX(c.ModifiedDate) AS last_modified,
    DATEDIFF(DAY, MAX(c.ModifiedDate), GETUTCDATE()) AS days_since_change
FROM sys.tables t
INNER JOIN SalesLT.Customer c ON 1=1 -- Replace with actual join
GROUP BY t.name
HAVING DATEDIFF(DAY, MAX(c.ModifiedDate), GETUTCDATE()) > 7;
```

## Dependencies

### SQL Requirements
- Watermark column exists and indexed
- Column updated on every change (for UPDATE tracking)
- Non-nullable column values

### Rust Dependencies
- **Connector** - Query execution
- **DataExtractor** - Orchestration
- **Catalog** - State persistence
- **serde_json** - Watermark value serialization

## Related Documentation

- [/Strategies/Strategies](/Strategies/Strategies) - Strategy overview
- [/Strategies/CDC-Extraction](/Strategies/CDC-Extraction) - Alternative incremental strategy
- [/Strategies/Change-Tracking](/Strategies/Change-Tracking) - Alternative incremental strategy
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction implementation
- [/Components/Extraction-Advisor](/Components/Extraction-Advisor) - Watermark detection logic
