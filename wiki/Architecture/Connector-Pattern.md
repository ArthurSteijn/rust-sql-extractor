# Connector Pattern

---

**Last Updated**: 2026-02-16  
**Component Type**: Design Pattern / Interface  
**Scope**: Database connectivity abstraction  
**Dependencies**: types.rs, async-trait, futures  
**Tags**: #trait #abstraction #database #connector #pattern  
**Agent Keywords**: connector trait, database abstraction, tiberius connector, mock connector, async trait, streaming

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Abstract database connectivity for extensibility |
| **Entry Points** | [src/connectors/mod.rs](src/connectors/mod.rs) |
| **Key Pattern** | Strategy pattern via trait abstraction |
| **Implementations** | MockMssqlConnector, TiberiusConnector |
| **Key Methods** | `discover_schema()`, `extract_table_batches()`, `query_batches()` |

## Overview

The **Connector trait** defines a database-agnostic interface for metadata discovery and data extraction. This allows the library to support multiple databases (MSSQL, Oracle, PostgreSQL, MySQL) without changing business logic in MetadataExtractor, ExtractionAdvisor, or DataExtractor.

**Benefits**:
- âœ… **Extensibility**: Add new databases by implementing the trait
- âœ… **Testability**: MockMssqlConnector for unit tests without database
- âœ… **Type Safety**: Compiler enforces interface contract
- âœ… **Async Streaming**: Backpressure-aware data transfer

## Trait Definition

**Location**: [src/connectors/mod.rs](src/connectors/mod.rs)

```rust
use crate::types::{ExtractedBatch, TableSchema};
use anyhow::Result;
use async_trait::async_trait;
use futures::stream::BoxStream;

#[async_trait]
pub trait Connector: Send + Sync {
    /// Discover the schema for a given table or view.
    async fn discover_schema(&self, table: &str) -> Result<TableSchema>;

    /// Extract rows in batches for the provided table.
    fn extract_table_batches(
        &self,
        table: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>>;

    /// Execute a raw query and extract rows in batches.
    fn query_batches(
        &self,
        table_name: &str,
        query: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>>;
}
```

## Method Catalog

| Method | Return Type | Purpose | Usage |
|--------|-------------|---------|-------|
| `discover_schema()` | `Result<TableSchema>` | Query INFORMATION_SCHEMA for column metadata | MetadataExtractor, ExtractionAdvisor |
| `extract_table_batches()` | `BoxStream<Result<ExtractedBatch>>` | Stream all rows from a table | DataExtractor (simple queries) |
| `query_batches()` | `BoxStream<Result<ExtractedBatch>>` | Stream rows from custom SQL query | DataExtractor (CDC/CT/Watermark), MetadataExtractor |

## Implementation: MockMssqlConnector

**Purpose**: Testing without database dependency

**Location**: [src/connectors/mod.rs](src/connectors/mod.rs) (mod mock)

```rust
pub struct MockMssqlConnector {
    pub source_id: String,
}

impl MockMssqlConnector {
    pub fn new(source_id: impl Into<String>) -> Self {
        Self {
            source_id: source_id.into(),
        }
    }
}

#[async_trait]
impl Connector for MockMssqlConnector {
    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        Ok(TableSchema {
            name: table.to_string(),
            columns: vec![
                ColumnSchema {
                    name: "id".to_string(),
                    sql_type: "int".to_string(),
                    nullable: false,
                },
                ColumnSchema {
                    name: "name".to_string(),
                    sql_type: "nvarchar".to_string(),
                    nullable: true,
                },
            ],
        })
    }

    fn extract_table_batches(
        &self,
        table: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>> {
        use futures::stream::{self, StreamExt};
        
        let table = table.to_string();
        let source_id = self.source_id.clone();
        
        let metadata = ExtractionMetadata {
            source: source_id,
            started_at: Utc::now(),
            finished_at: None,
            batch_id: "mock-batch-1".to_string(),
        };
        
        let mut rows = Vec::new();
        for i in 0..(batch_size.min(3)) {
            rows.push(json!({ "id": i, "name": format!("name-{}", i) }));
        }
        
        let batch = ExtractedBatch::new(table, rows, metadata);
        stream::once(async move { Ok(batch) }).boxed()
    }

    fn query_batches(
        &self,
        table_name: &str,
        _query: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>> {
        // Delegate to extract_table_batches
        self.extract_table_batches(table_name, batch_size)
    }
}
```

## Implementation: TiberiusConnector

**Purpose**: Production MSSQL connectivity via TDS protocol

**Location**: [src/connectors/tiberius_connector.rs](src/connectors/tiberius_connector.rs)

**Feature Gate**: `#[cfg(feature = "mssql")]`

### Connection Management

```rust
use tiberius::{Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

pub struct TiberiusConnector {
    config: Config,
}

impl TiberiusConnector {
    pub async fn connect(conn_str: &str) -> Result<Self> {
        // Parse connection string
        let config = Config::from_ado_string(conn_str)?;
        
        // Test connection
        let tcp = TcpStream::connect(config.get_addr()).await?;
        let _ = Client::connect(config.clone(), tcp.compat_write()).await?;
        
        Ok(Self { config })
    }
    
    async fn get_client(&self) -> Result<Client<Compat<TcpStream>>> {
        let tcp = TcpStream::connect(self.config.get_addr()).await?;
        let client = Client::connect(self.config.clone(), tcp.compat_write()).await?;
        Ok(client)
    }
}
```

### Schema Discovery

```rust
#[async_trait]
impl Connector for TiberiusConnector {
    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        let mut client = self.get_client().await?;
        
        let query = format!(
            "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE 
             FROM INFORMATION_SCHEMA.COLUMNS 
             WHERE TABLE_SCHEMA + '.' + TABLE_NAME = '{}' 
             ORDER BY ORDINAL_POSITION",
            table
        );
        
        let stream = client.query(&query, &[]).await?;
        let rows = stream.into_first_result().await?;
        
        let columns = rows.into_iter().map(|row| {
            ColumnSchema {
                name: row.get::<&str, _>(0).unwrap().to_string(),
                sql_type: row.get::<&str, _>(1).unwrap().to_string(),
                nullable: row.get::<&str, _>(2).unwrap() == "YES",
            }
        }).collect();
        
        Ok(TableSchema {
            name: table.to_string(),
            columns,
        })
    }
}
```

### Streaming Extraction

```rust
fn query_batches(
    &self,
    table_name: &str,
    query: &str,
    batch_size: usize,
) -> BoxStream<'static, Result<ExtractedBatch>> {
    let config = self.config.clone();
    let table_name = table_name.to_string();
    let query = query.to_string();
    
    let stream = async_stream::try_stream! {
        let mut client = {
            let tcp = TcpStream::connect(config.get_addr()).await?;
            Client::connect(config.clone(), tcp.compat_write()).await?
        };
        
        let stream = client.query(&query, &[]).await?;
        let rows = stream.into_first_result().await?;
        
        let mut batch_rows = Vec::new();
        for row in rows {
            let json_row = convert_row_to_json(&row)?;
            batch_rows.push(json_row);
            
            if batch_rows.len() >= batch_size {
                let batch = ExtractedBatch::new(
                    table_name.clone(),
                    std::mem::take(&mut batch_rows),
                    ExtractionMetadata {
                        source: "tiberius".to_string(),
                        started_at: Utc::now(),
                        finished_at: None,
                        batch_id: uuid::Uuid::new_v4().to_string(),
                    },
                );
                yield batch;
            }
        }
        
        // Yield remaining rows
        if !batch_rows.is_empty() {
            let batch = ExtractedBatch::new(
                table_name.clone(),
                batch_rows,
                ExtractionMetadata {
                    source: "tiberius".to_string(),
                    started_at: Utc::now(),
                    finished_at: None,
                    batch_id: uuid::Uuid::new_v4().to_string(),
                },
            );
            yield batch;
        }
    };
    
    stream.boxed()
}
```

### Type Mapping

**Challenge**: Convert SQL Server types to JSON-compatible values

**Solution**: Explicit enum matching on `tiberius::ColumnType`

```rust
fn convert_row_to_json(row: &tiberius::Row) -> Result<serde_json::Value> {
    let mut map = serde_json::Map::new();
    
    for (i, col) in row.columns().iter().enumerate() {
        let col_name = col.name();
        let col_value = match col.column_type() {
            ColumnType::Int4 => row.get::<i32, _>(i).map(|v| json!(v)),
            ColumnType::Int8 => row.get::<i64, _>(i).map(|v| json!(v)),
            ColumnType::Float8 => row.get::<f64, _>(i).map(|v| json!(v)),
            ColumnType::Bit => row.get::<bool, _>(i).map(|v| json!(v)),
            ColumnType::NVarchar => row.get::<&str, _>(i).map(|v| json!(v)),
            ColumnType::Datetime | ColumnType::Datetime2 => 
                row.get::<chrono::NaiveDateTime, _>(i).map(|v| json!(v.to_string())),
            ColumnType::Numeric => row.get::<rust_decimal::Decimal, _>(i).map(|v| json!(v.to_string())),
            ColumnType::Guid => row.get::<uuid::Uuid, _>(i).map(|v| json!(v.to_string())),
            _ => Some(json!(null)),
        };
        
        map.insert(col_name.to_string(), col_value.unwrap_or(json!(null)));
    }
    
    Ok(serde_json::Value::Object(map))
}
```

## Adding a New Connector

### Step 1: Create New File

```rust
// src/connectors/oracle_connector.rs

use crate::connectors::Connector;
use crate::types::{TableSchema, ExtractedBatch, ColumnSchema, ExtractionMetadata};
use anyhow::Result;
use async_trait::async_trait;
use futures::stream::BoxStream;

pub struct OracleConnector {
    connection_string: String,
}

impl OracleConnector {
    pub async fn connect(conn_str: &str) -> Result<Self> {
        // Initialize Oracle connection
        Ok(Self {
            connection_string: conn_str.to_string(),
        })
    }
}
```

### Step 2: Implement Connector Trait

```rust
#[async_trait]
impl Connector for OracleConnector {
    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        // Query Oracle USER_TAB_COLUMNS or ALL_TAB_COLUMNS
        todo!("SELECT COLUMN_NAME, DATA_TYPE, NULLABLE FROM USER_TAB_COLUMNS WHERE TABLE_NAME = ?")
    }
    
    fn extract_table_batches(
        &self,
        table: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>> {
        // Stream rows using ROWNUM or ROW_NUMBER()
        todo!("SELECT * FROM (SELECT t.*, ROW_NUMBER() OVER (ORDER BY ...) AS rn FROM {} t) WHERE rn BETWEEN ? AND ?", table)
    }
    
    fn query_batches(
        &self,
        table_name: &str,
        query: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>> {
        // Execute custom query and stream results
        todo!()
    }
}
```

### Step 3: Register in mod.rs

```rust
// src/connectors/mod.rs

#[cfg(feature = "oracle")]
pub mod oracle_connector;

#[cfg(feature = "oracle")]
pub use oracle_connector::OracleConnector;
```

### Step 4: Add Feature Flag (Cargo.toml)

```toml
[features]
oracle = ["dep:oracledb", "dep:rustls"]

[dependencies]
oracledb = { version = "26.0.0-beta.7", optional = true }
```

*(Note: Oracle support is now implemented in `src/connectors/oracle_connector.rs`, `src/connectors/oracle_dialect.rs`, and `src/connectors/oracle_arrow.rs`.)*

## Common Connector Tasks

| Task | Method | Example |
|------|--------|---------|
| **Get table columns** | `discover_schema()` | `let schema = connector.discover_schema("dbo.users").await?` |
| **Extract all rows** | `extract_table_batches()` | `let stream = connector.extract_table_batches("dbo.users", 10000)` |
| **Execute CDC query** | `query_batches()` | `let stream = connector.query_batches("users", "SELECT * FROM cdc.fn_cdc_get_all_changes_dbo_users(...)", 1000)` |
| **Test connectivity** | Constructor | `TiberiusConnector::connect(&conn_str).await?` |

## Dependencies

### Core Dependencies
- **async-trait** - Async methods in traits
- **anyhow** - Error handling
- **futures** - BoxStream for streaming results

### Implementation-Specific
- **tiberius** (v0.12) - MSSQL TDS protocol (TiberiusConnector)
- **tokio** / **tokio-util** - Async runtime and compat layer
- **serde_json** - Row conversion to JSON
- **chrono** - DateTime handling
- **uuid** - Batch ID generation
- **rust_decimal** - NUMERIC type handling

## Related Documentation

- [/Architecture/Architecture](/Architecture/Architecture) - System architecture
- [/Components/Connectors](/Components/Connectors) - Connector component details
- [/Components/Metadata-Extractor](/Components/Metadata-Extractor) - Uses Connector for metadata queries
- [/Components/Data-Extractor](/Components/Data-Extractor) - Uses Connector for data extraction
