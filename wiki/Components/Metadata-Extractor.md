# Metadata Extractor

---

**Last Updated**: 2026-02-16  
**Component Type**: Infrastructure Layer Service  
**Scope**: Database metadata extraction  
**Dependencies**: Connector trait  
**Dependents**: ExtractionAdvisor, Catalog  
**Tags**: #metadata #schema #discovery #extractor  
**Agent Keywords**: metadata extraction, schema discovery, primary keys, foreign keys, indexes, cdc status, change tracking, column metadata

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Extract database metadata (schema, tables, columns, PKs, FKs, indexes, CDC/CT status) |
| **Entry Points** | [src/metadata_extractor.rs](src/metadata_extractor.rs#L6) |
| **Key Classes** | `MetadataExtractor` (struct with methods) |
| **Common Operations** | `extract_table_metadata()`, `extract_column_metadata()`, `get_columns()`, `extract_cdc_status()` |
| **Config Location** | N/A (uses provided Connector) |

## Overview

**MetadataExtractor** is responsible for discovering and extracting database metadata from the source system. It queries system tables (INFORMATION_SCHEMA, sys.*) via the Connector trait to retrieve comprehensive metadata including tables, columns, primary keys, foreign keys, indexes, and CDC/Change Tracking status.

**Key Capabilities**:
- Database and schema enumeration
- Table and column metadata with data types and nullability
- Primary key discovery with ordinal positions
- Foreign key relationship mapping
- Index definitions with column lists
- CDC capture instance detection
- Change Tracking status verification
- Row count estimation via sys.partitions

## API Reference

### Constructor

```rust
impl<'a> MetadataExtractor<'a> {
    pub fn new(connector: &'a dyn Connector) -> Self
}
```

**Parameters**:
- `connector`: Reference to any type implementing the `Connector` trait

**Example**:
```rust
let connector = TiberiusConnector::connect(&conn_str).await?;
let extractor = MetadataExtractor::new(&connector);
```

### Methods Catalog

| Method | Return Type | Purpose | Output |
|--------|-------------|---------|--------|
| `extract_database_metadata()` | `Result<()>` | Extract database and schema names | Via Writer |
| `extract_table_metadata()` | `Result<()>` | Extract table names and types | Via Writer |
| `extract_column_metadata()` | `Result<()>` | Extract columns with PK flag | Via Writer |
| `extract_primary_keys()` | `Result<()>` | Extract PK constraints with ordinals | Via Writer |
| `extract_foreign_keys()` | `Result<()>` | Extract FK relationships | Via Writer |
| `extract_indexes()` | `Result<()>` | Extract indexes with columns | Via Writer |
| `extract_cdc_status()` | `Result<()>` | Check CDC enabled tables | Via Writer |
| `extract_change_tracking_status()` | `Result<()>` | Check CT enabled tables | Via Writer |
| `get_columns()` | `Result<Vec<ColumnEntry>>` | Get columns for specific table | Direct return |
| `get_row_count()` | `Result<Option<i64>>` | Estimate rows via sys.partitions | Direct return |

## Implementation Patterns

### Pattern: Query System Tables via Connector

All metadata methods follow the same pattern:
1. Construct SQL query for system tables
2. Execute via `connector.query_batches()`
3. Stream results in batches
4. Write to provided `Writer`

**Example**: Extract Table Metadata

```rust
pub async fn extract_table_metadata(&self, writer: &mut dyn Writer) -> Result<()> {
    use futures::StreamExt;
    let query = r#"
        SELECT DISTINCT
            TABLE_SCHEMA,
            TABLE_NAME,
            TABLE_TYPE
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_TYPE = 'BASE TABLE'
        ORDER BY TABLE_SCHEMA, TABLE_NAME
    "#;
    
    let mut stream = self.connector.query_batches("table_metadata", query, 1000);

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        writer.write_batch(&batch).await?;
    }
    writer.finish().await?;
    Ok(())
}
```

### Pattern: Direct Query for Single Table

For advisory purposes, `get_columns()` returns data directly:

```rust
pub async fn get_columns(&self, schema: &str, table: &str) 
    -> Result<Vec<ColumnEntry>> 
{
    let query = format!(
        r#"
        SELECT 
            COLUMN_NAME, 
            DATA_TYPE, 
            IS_NULLABLE,
            COLUMNPROPERTY(OBJECT_ID(TABLE_SCHEMA + '.' + TABLE_NAME), COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY
        FROM INFORMATION_SCHEMA.COLUMNS 
        WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}'
        ORDER BY ORDINAL_POSITION
        "#,
        schema, table
    );

    let mut columns = Vec::new();
    let mut stream = self.connector.query_batches("get_columns", &query, 1000);

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        for row in batch.rows {
            columns.push(ColumnEntry {
                name: row["COLUMN_NAME"].as_str().unwrap().to_string(),
                data_type: row["DATA_TYPE"].as_str().unwrap().to_string(),
                is_nullable: row["IS_NULLABLE"].as_str().unwrap() == "YES",
                is_identity: row["IS_IDENTITY"].as_i64().unwrap_or(0) == 1,
            });
        }
    }

    Ok(columns)
}
```

## System Table Queries

### Primary Keys

```sql
SELECT 
    s.name AS TABLE_SCHEMA,
    t.name AS TABLE_NAME,
    kc.name AS CONSTRAINT_NAME,
    c.name AS COLUMN_NAME,
    ic.key_ordinal AS KEY_ORDINAL
FROM sys.key_constraints kc
JOIN sys.tables t ON kc.parent_object_id = t.object_id
JOIN sys.schemas s ON t.schema_id = s.schema_id
JOIN sys.index_columns ic ON kc.parent_object_id = ic.object_id AND kc.unique_index_id = ic.index_id
JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
WHERE kc.type = 'PK'
ORDER BY s.name, t.name, ic.key_ordinal
```

### Foreign Keys

```sql
SELECT 
    ps.name AS PARENT_SCHEMA,
    pt.name AS PARENT_TABLE,
    pc.name AS PARENT_COLUMN,
    fk.name AS FK_NAME,
    rs.name AS REFERENCED_SCHEMA,
    rt.name AS REFERENCED_TABLE,
    rc.name AS REFERENCED_COLUMN
FROM sys.foreign_keys fk
JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id
JOIN sys.tables pt ON fk.parent_object_id = pt.object_id
JOIN sys.schemas ps ON pt.schema_id = ps.schema_id
JOIN sys.columns pc ON fkc.parent_object_id = pc.object_id AND fkc.parent_column_id = pc.column_id
JOIN sys.tables rt ON fk.referenced_object_id = rt.object_id
JOIN sys.schemas rs ON rt.schema_id = rs.schema_id
JOIN sys.columns rc ON fkc.referenced_object_id = rc.object_id AND fkc.referenced_column_id = rc.column_id
ORDER BY ps.name, pt.name, fk.name
```

### CDC Status

```sql
SELECT 
    s.name AS TABLE_SCHEMA,
    t.name AS TABLE_NAME,
    ct.capture_instance AS CAPTURE_INSTANCE,
    ct.start_lsn AS START_LSN
FROM cdc.change_tables ct
JOIN sys.tables t ON ct.source_object_id = t.object_id
JOIN sys.schemas s ON t.schema_id = s.schema_id
ORDER BY s.name, t.name
```

### Change Tracking Status

```sql
SELECT 
    DB_NAME() AS DATABASE_NAME,
    CASE WHEN ctd.database_id IS NOT NULL THEN 1 ELSE 0 END AS DATABASE_CT_ENABLED,
    s.name AS TABLE_SCHEMA,
    t.name AS TABLE_NAME,
    CASE WHEN ctt.object_id IS NOT NULL THEN 1 ELSE 0 END AS TABLE_CT_ENABLED
FROM sys.databases d
LEFT JOIN sys.change_tracking_databases ctd ON d.database_id = ctd.database_id
CROSS JOIN sys.tables t
JOIN sys.schemas s ON t.schema_id = s.schema_id
LEFT JOIN sys.change_tracking_tables ctt ON t.object_id = ctt.object_id
WHERE d.name = DB_NAME()
ORDER BY s.name, t.name
```

### Row Count Estimation

```sql
SELECT 
    s.name AS TABLE_SCHEMA,
    t.name AS TABLE_NAME,
    SUM(p.rows) AS ROW_COUNT
FROM sys.tables t
JOIN sys.schemas s ON t.schema_id = s.schema_id
JOIN sys.partitions p ON t.object_id = p.object_id
WHERE p.index_id IN (0, 1) -- Heap or clustered index
GROUP BY s.name, t.name
```

## Usage Examples

### Extract All Metadata to Delta

```rust
use rust_sql_extractor::*;

let connector = TiberiusConnector::connect(&conn_str).await?;
let extractor = MetadataExtractor::new(&connector);

// Extract to Delta tables
let mut table_writer = DeltaWriter::new("./metadata/tables");
extractor.extract_table_metadata(&mut table_writer).await?;

let mut column_writer = DeltaWriter::new("./metadata/columns");
extractor.extract_column_metadata(&mut column_writer).await?;

let mut pk_writer = DeltaWriter::new("./metadata/primary_keys");
extractor.extract_primary_keys(&mut pk_writer).await?;

let mut fk_writer = DeltaWriter::new("./metadata/foreign_keys");
extractor.extract_foreign_keys(&mut fk_writer).await?;

let mut index_writer = DeltaWriter::new("./metadata/indexes");
extractor.extract_indexes(&mut index_writer).await?;

let mut cdc_writer = DeltaWriter::new("./metadata/cdc_status");
extractor.extract_cdc_status(&mut cdc_writer).await?;
```

### Get Columns for Advisor

```rust
let columns = extractor.get_columns("SalesLT", "Customer").await?;
for col in columns {
    println!("{}: {} (nullable: {}, identity: {})", 
        col.name, col.data_type, col.is_nullable, col.is_identity);
}
```

## Dependencies

### Direct Dependencies
- **Connector trait** - Database abstraction for queries
- **Writer trait** - Output abstraction for extracted metadata
- **Types** - ColumnEntry, ExtractedBatch, TableSchema

### Used By
- **ExtractionAdvisor** - Calls `get_columns()`, `get_row_count()` for strategy decisions
- **Catalog** - Indirectly via ExtractionAdvisor during `refresh()`
- **CLI** - `metadata` command writes to JSON/CSV/Delta

## Related Documentation

- [/Components/Components](/Components/Components) - Component overview
- [/Components/Extraction-Advisor](/Components/Extraction-Advisor) - Uses metadata for recommendations
- [/Components/Catalog](/Components/Catalog) - Stores metadata results
- [/Architecture/Connector-Pattern](/Architecture/Connector-Pattern) - Database abstraction
- [/Architecture/Writer-Pattern](/Architecture/Writer-Pattern) - Output abstraction
