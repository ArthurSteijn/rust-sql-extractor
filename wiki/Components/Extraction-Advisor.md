# Extraction Advisor

---

**Last Updated**: 2026-02-16  
**Component Type**: Application Layer Service  
**Scope**: Extraction strategy recommendation engine  
**Dependencies**: Connector trait, MetadataExtractor  
**Dependents**: Catalog  
**Tags**: #advisor #strategy #recommendation #cdc #change-tracking #watermark  
**Agent Keywords**: extraction advisor, strategy recommendation, cdc detection, change tracking detection, watermark detection, advise table

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Analyze table metadata and recommend optimal extraction strategy |
| **Entry Points** | [src/extraction_advisor.rs](src/extraction_advisor.rs#L41) |
| **Key Classes** | `ExtractionAdvisor` |
| **Common Operations** | `advise_all_tables()`, `advise_table()`, `check_cdc()`, `check_change_tracking()`, `check_watermark()` |
| **Output** | `TableExtractionAdvice` (strategy, PK columns, recommendation summary, columns) |

## Overview

**ExtractionAdvisor** analyzes database tables to recommend the most efficient extraction strategy. It checks for CDC enablement, Change Tracking, watermark columns (Identity/DateTime/RowVersion), and falls back to full extraction when no incremental options exist.

**Recommendation Priority**:
1. **CDC** (highest priority) - If enabled on table
2. **Change Tracking** - If enabled and CDC not available
3. **Watermark** - If suitable incrementing column found (DateTime preferred)
4. **Full Extract** (fallback) - No incremental metadata available

**Key Outputs**:
- Strategy recommendation (`ExtractionStrategy` enum)
- Primary key columns (for merge operations)
- Column metadata (names, types, nullability, identity)
- Human-readable recommendation summary

## API Reference

### Constructor

```rust
impl<'a> ExtractionAdvisor<'a> {
    pub fn new(connector: &'a dyn Connector) -> Self
}
```

**Parameters**:
- `connector`: Reference to any type implementing the `Connector` trait

**Example**:
```rust
let connector = TiberiusConnector::connect(&conn_str).await?;
let advisor = ExtractionAdvisor::new(&connector);
```

### Methods Catalog

| Method | Return Type | Purpose |
|--------|-------------|---------|
| `advise_all_tables()` | `Result<Vec<TableExtractionAdvice>>` | Generate advice for all tables in database |
| `advise_table(schema, table)` | `Result<TableExtractionAdvice>` | Generate advice for specific table |
| `check_cdc(schema, table)` | `Result<Option<TableExtractionAdvice>>` | Check if CDC enabled |
| `check_change_tracking(schema, table)` | `Result<Option<TableExtractionAdvice>>` | Check if CT enabled |
| `check_watermark(schema, table)` | `Result<Option<TableExtractionAdvice>>` | Detect watermark columns |
| `get_primary_keys(schema, table)` | `Result<Vec<String>>` | Query primary key column names |

## Recommendation Algorithm

### Decision Flow

:::mermaid
graph TD
    A[advise_table] --> B[0. Fetch Columns via MetadataExtractor]
    B --> C{1. check_cdc}
    C -->|CDC Enabled| D[Recommend CDC Strategy]
    C -->|Not Enabled| E{2. check_change_tracking}
    E -->|CT Enabled| F[Recommend CT Strategy]
    E -->|Not Enabled| G{3. check_watermark}
    G -->|Watermark Found| H[Recommend Watermark Strategy]
    G -->|No Watermark| I[Recommend Full Extract]
    
    D --> J[Return TableExtractionAdvice]
    F --> J
    H --> J
    I --> J
:::

### Implementation

```rust
pub async fn advise_table(&self, schema: &str, table: &str) 
    -> Result<TableExtractionAdvice> 
{
    // 0. Fetch Columns
    let metadata_extractor = MetadataExtractor::new(self.connector);
    let columns = metadata_extractor.get_columns(schema, table).await?;

    // 1. Check CDC
    if let Some(mut cdc_advice) = self.check_cdc(schema, table).await? {
        cdc_advice.columns = columns;
        return Ok(cdc_advice);
    }

    // 2. Check Change Tracking
    if let Some(mut ct_advice) = self.check_change_tracking(schema, table).await? {
        ct_advice.columns = columns;
        return Ok(ct_advice);
    }

    // 3. Check Watermark (Identity/DateTime)
    if let Some(mut wm_advice) = self.check_watermark(schema, table).await? {
        wm_advice.columns = columns;
        return Ok(wm_advice);
    }

    // 4. Default to Full Extract
    Ok(TableExtractionAdvice {
        schema: schema.to_string(),
        table: table.to_string(),
        strategy: ExtractionStrategy::FullExtract,
        primary_key_columns: self.get_primary_keys(schema, table).await?,
        recommendation_summary: "No incremental metadata found. Recommending full extraction.".to_string(),
        columns,
        use_hashing: false,
    })
}
```

## Detection Methods

### CDC Detection

**Query**: Check `cdc.change_tables` system view

```rust
async fn check_cdc(&self, schema: &str, table: &str) 
    -> Result<Option<TableExtractionAdvice>> 
{
    // First check if CDC schema exists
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
        if let Some(row) = batch.rows.first() {
            let capture_instance = row["capture_instance"].as_str().unwrap().to_string();
            return Ok(Some(TableExtractionAdvice {
                schema: schema.to_string(),
                table: table.to_string(),
                strategy: ExtractionStrategy::Cdc { capture_instance },
                primary_key_columns: self.get_primary_keys(schema, table).await?,
                recommendation_summary: "CDC is enabled. Most efficient for tracking all changes.".to_string(),
                columns: Vec::new(),
                use_hashing: false,
            }));
        }
    }

    Ok(None)
}
```

**Result**: If CDC enabled, returns `ExtractionStrategy::Cdc { capture_instance }` with recommendation summary.

### Change Tracking Detection

**Query**: Check `sys.change_tracking_tables` system view

```rust
async fn check_change_tracking(&self, schema: &str, table: &str) 
    -> Result<Option<TableExtractionAdvice>> 
{
    let query = format!(
        "SELECT ctt.min_valid_version 
         FROM sys.change_tracking_tables ctt 
         JOIN sys.tables t ON ctt.object_id = t.object_id 
         JOIN sys.schemas s ON t.schema_id = s.schema_id 
         WHERE s.name = '{}' AND t.name = '{}'",
        schema, table
    );

    let mut stream = self.connector.query_batches("check_ct", &query, 1);
    if let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        if let Some(row) = batch.rows.first() {
            let min_valid_version = row["min_valid_version"].as_i64().unwrap_or(0);
            return Ok(Some(TableExtractionAdvice {
                schema: schema.to_string(),
                table: table.to_string(),
                strategy: ExtractionStrategy::ChangeTracking { min_valid_version },
                primary_key_columns: self.get_primary_keys(schema, table).await?,
                recommendation_summary: "Change Tracking is enabled. Efficient for incremental sync.".to_string(),
                columns: Vec::new(),
                use_hashing: false,
            }));
        }
    }

    Ok(None)
}
```

**Result**: If CT enabled, returns `ExtractionStrategy::ChangeTracking { min_valid_version }`.

### Watermark Detection

**Strategy**: Look for suitable incrementing columns (Identity, DateTime, RowVersion)

**Priority**:
1. **DateTime columns** with naming patterns: `modified`, `updated`, `timestamp`, `*_at`
2. ~~Identity columns~~ (currently disabled per user preference)
3. ~~RowVersion/Timestamp columns~~ (currently disabled per user preference)

```rust
async fn check_watermark(&self, schema: &str, table: &str) 
    -> Result<Option<TableExtractionAdvice>> 
{
    let query = format!(
        "SELECT COLUMN_NAME, DATA_TYPE, 
                COLUMNPROPERTY(OBJECT_ID(TABLE_SCHEMA + '.' + TABLE_NAME), COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY
         FROM INFORMATION_SCHEMA.COLUMNS 
         WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}'
         ORDER BY IS_IDENTITY DESC",
        schema, table
    );

    let mut stream = self.connector.query_batches("check_watermark", &query, 100);
    let mut best_column = None;
    let mut best_type = None;

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        for row in batch.rows {
            let col_name = row["COLUMN_NAME"].as_str().unwrap().to_string();
            let data_type = row["DATA_TYPE"].as_str().unwrap().to_string();
            let is_identity = row["IS_IDENTITY"].as_i64().unwrap_or(0);

            // Check for DateTime watermark columns (preferred)
            if best_column.is_none()
                && (data_type == "datetime" || data_type == "datetime2" || data_type == "datetimeoffset")
            {
                let col_lower = col_name.to_lowercase();
                if col_lower.contains("modified")
                    || col_lower.contains("updated")
                    || col_lower.contains("timestamp")
                    || col_lower.ends_with("_at")
                {
                    best_column = Some(col_name);
                    best_type = Some(WatermarkType::DateTime);
                }
            }
        }
    }

    if let (Some(column), Some(watermark_type)) = (best_column, best_type) {
        let summary = format!("Using datetime column '{}' as watermark.", column);

        return Ok(Some(TableExtractionAdvice {
            schema: schema.to_string(),
            table: table.to_string(),
            strategy: ExtractionStrategy::Watermark { column, watermark_type },
            primary_key_columns: self.get_primary_keys(schema, table).await?,
            recommendation_summary: summary,
            columns: Vec::new(),
            use_hashing: false,
        }));
    }

    Ok(None)
}
```

**Watermark Candidates**: Columns matching naming patterns for modification tracking.

### Primary Key Lookup

```rust
async fn get_primary_keys(&self, schema: &str, table: &str) -> Result<Vec<String>> {
    let query = format!(
        "SELECT COLUMN_NAME 
         FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE 
         WHERE OBJECTPROPERTY(OBJECT_ID(CONSTRAINT_SCHEMA + '.' + CONSTRAINT_NAME), 'IsPrimaryKey') = 1
         AND TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}'
         ORDER BY ORDINAL_POSITION",
        schema, table
    );

    let mut pks = Vec::new();
    let mut stream = self.connector.query_batches("get_pks", &query, 100);
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        for row in batch.rows {
            if let Some(col) = row.get("COLUMN_NAME").and_then(|v| v.as_str()) {
                pks.push(col.to_string());
            }
        }
    }
    Ok(pks)
}
```

## Output Data Structures

### TableExtractionAdvice

```rust
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TableExtractionAdvice {
    pub schema: String,
    pub table: String,
    pub strategy: ExtractionStrategy,
    pub primary_key_columns: Vec<String>,
    pub recommendation_summary: String,
    pub columns: Vec<ColumnEntry>,
    pub use_hashing: bool,
}
```

### ExtractionStrategy Variants

```rust
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum ExtractionStrategy {
    Cdc { capture_instance: String },
    ChangeTracking { min_valid_version: i64 },
    Watermark { column: String, watermark_type: WatermarkType },
    FullExtract,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum WatermarkType {
    Identity,
    DateTime,
    RowVersion,
}
```

## Usage Examples

### Advise All Tables

```rust
use rust_sql_extractor::*;

let connector = TiberiusConnector::connect(&conn_str).await?;
let advisor = ExtractionAdvisor::new(&connector);

let advices = advisor.advise_all_tables().await?;
for advice in &advices {
    println!("{}.{}: {:?} - {}", 
        advice.schema, 
        advice.table, 
        advice.strategy, 
        advice.recommendation_summary
    );
}
```

**Output**:
```
SalesLT.Address: FullExtract - No incremental metadata found. Recommending full extraction.
SalesLT.Customer: Watermark - Using datetime column 'ModifiedDate' as watermark.
SalesLT.SalesOrderHeader: Cdc - CDC is enabled. Most efficient for tracking all changes.
```

### Advise Single Table

```rust
let advice = advisor.advise_table("SalesLT", "Customer").await?;
match advice.strategy {
    ExtractionStrategy::Cdc { capture_instance } => {
        println!("Use CDC with capture instance: {}", capture_instance);
    }
    ExtractionStrategy::ChangeTracking { min_valid_version } => {
        println!("Use CT with min version: {}", min_valid_version);
    }
    ExtractionStrategy::Watermark { column, watermark_type } => {
        println!("Use watermark column: {} ({:?})", column, watermark_type);
    }
    ExtractionStrategy::FullExtract => {
        println!("Use full extraction");
    }
}
```

### Integration with Catalog

```rust
let mut catalog = Catalog::new("./catalog");
catalog.refresh(&connector).await?; // Uses ExtractionAdvisor internally
catalog.save().await?;

// Catalog now contains advice for all tables
for entry in catalog.entries() {
    println!("{}: {:?}", entry.full_name(), entry.strategy);
}
```

## Performance Characteristics

| Operation | Complexity | Tables/Second |
|-----------|------------|---------------|
| `advise_all_tables()` | O(n) tables | ~100 tables/sec |
| `advise_table()` | O(1) | ~200 tables/sec |
| `check_cdc()` | O(1) | Fast (system view lookup) |
| `check_change_tracking()` | O(1) | Fast (system view lookup) |
| `check_watermark()` | O(columns) | Moderate (INFORMATION_SCHEMA) |

## Dependencies

### Direct Dependencies
- **Connector trait** - Database queries
- **MetadataExtractor** - Column metadata retrieval

### Used By
- **Catalog** - Calls `advise_all_tables()` during `refresh()`
- **CLI** - `advise` command displays recommendations

## Related Documentation

- [/Components/Components](/Components/Components) - Component overview
- [/Components/Metadata-Extractor](/Components/Metadata-Extractor) - Provides column metadata
- [/Components/Catalog](/Components/Catalog) - Stores advice
- [/Strategies/Strategies](/Strategies/Strategies) - Strategy details
- [/Strategies/CDC-Extraction](/Strategies/CDC-Extraction) - CDC strategy guide
- [/Strategies/Change-Tracking](/Strategies/Change-Tracking) - CT strategy guide
- [/Strategies/Watermark-Extraction](/Strategies/Watermark-Extraction) - Watermark strategy guide
