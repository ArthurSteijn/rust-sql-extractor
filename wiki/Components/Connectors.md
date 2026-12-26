# Connectors

---

**Last Updated**: 2026-12-25  
**Component Type**: Infrastructure Layer / Database Abstraction  
**Scope**: Multi-database connectivity, SQL dialect abstraction, and query streaming  
**Dependencies**: `tiberius` (MSSQL), `tokio-postgres` + `rustls` (PostgreSQL), `mysql_async` + `rustls` (MySQL/MariaDB), `rusqlite` (SQLite), `oracledb` + `rustls` (Oracle), `adbc_core` / `adbc_driver_manager` (ADBC), `tokio` (async runtime)  
**Dependents**: MetadataExtractor, ExtractionAdvisor, DataExtractor  
**Tags**: #connector #database #abstraction #dialect #tiberius #mssql #postgres #mysql #sqlite #oracle #adbc #streaming  
**Agent Keywords**: connector trait, sql dialect, tiberius connector, postgres connector, mysql connector, sqlite connector, oracle connector, adbc connector, database abstraction, query batches, streaming results, mock connector

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Abstract database connectivity to enable multi-database support |
| **Entry Points** | [src/connectors/mod.rs](src/connectors/mod.rs), [src/connectors/dialect.rs](src/connectors/dialect.rs) |
| **Traits** | `Connector` (async streaming extraction), `SqlDialect` (dialect-specific SQL generation & quoting) |
| **Implementations** | `TiberiusConnector` (`mssql`), `PostgresConnector` (`postgres`), `MysqlConnector` (`mysql`), `SqliteConnector` (`sqlite`), `OracleConnector` (`oracle`), `AdbcConnector` (`adbc`), `MockMssqlConnector` (testing) |
| **Feature Flags** | `mssql`, `postgres`, `mysql`, `sqlite`, `oracle`, `adbc` |

## Overview

The **Connector** trait provides a database-agnostic abstraction for rust-sql-extractor. All database interactions flow through this trait, allowing the core library to remain independent of specific database drivers.

**Design Goals**:
- **Portability**: Support multiple databases (MSSQL, PostgreSQL, MySQL/MariaDB, SQLite, Oracle, ADBC) without changing core logic
- **Dialect Separation**: Isolate quoting, literal escaping, pagination, and catalog queries in `SqlDialect` (`src/connectors/dialect.rs`)
- **Test Isolation**: Enable comprehensive testing without database dependencies
- **Async Streaming**: Efficiently handle large result sets with memory-bounded streaming
- **Type Safety**: Strongly-typed schema discovery and data extraction

**Current Implementations**:
- `TiberiusConnector` (`mssql`) — Pure-Rust TDS connector for SQL Server / Azure SQL
- `PostgresConnector` (`postgres`) — Pure-Rust async PostgreSQL connector via `tokio-postgres` + `rustls`
- `MysqlConnector` (`mysql`) — Pure-Rust async MySQL / MariaDB connector via `mysql_async` + `rustls`
- `SqliteConnector` (`sqlite`) — Self-contained bundled SQLite connector via `rusqlite`
- `OracleConnector` (`oracle`) — Pure-Rust Thin Oracle connector via `oracledb` + `rustls` (zero Instant Client, Arrow 59 fast path)
- `AdbcConnector` (`adbc`) — Dynamic Apache Arrow ADBC connector with native `RecordBatch` streaming
- `MockMssqlConnector` — In-memory test double for unit tests

## Connector Trait

### Definition

```rust
use async_trait::async_trait;
use futures::stream::BoxStream;
use anyhow::Result;

#[async_trait]
pub trait Connector: Send + Sync {
    /// Discover schema metadata for a table
    async fn discover_schema(&self, table: &str) -> Result<TableSchema>;
    
    /// Stream table data in batches using default query (SELECT *)
    fn extract_table_batches(
        &self,
        table: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>>;
    
    /// Stream data from custom query in batches
    fn query_batches(
        &self,
        table_name: &str,
        query: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>>;
}
```

### Trait Methods

| Method | Purpose | Return Type |
|--------|---------|-------------|
| `discover_schema(table)` | Query INFORMATION_SCHEMA for column metadata | `Result<TableSchema>` |
| `extract_table_batches(table, batch_size)` | Stream full table with SELECT * | `BoxStream<Result<ExtractedBatch>>` |
| `query_batches(table_name, query, batch_size)` | Stream custom query results | `BoxStream<Result<ExtractedBatch>>` |

## TiberiusConnector Implementation

### Constructor

```rust
impl TiberiusConnector {
    // Create from explicit connection string
    pub fn new(conn_str: impl Into<String>) -> Self
    
    // Load from MSSQL_CONN environment variable
    pub fn from_env() -> Option<Self>
}
```

**Connection String Format** (ADO.NET style):
```
server=tcp:localhost,1433;database=AdventureWorks;IntegratedSecurity=true;TrustServerCertificate=true
```

**Environment Configuration**:
```bash
# .env file
MSSQL_CONN="server=tcp:localhost,1433;database=AdventureWorks;user=sa;password=YourPassword;TrustServerCertificate=true"
```

### Connection Management

```rust
async fn connect(&self) -> Result<Client<Compat<TcpStream>>> {
    // Parse host and port from connection string
    let (host, port) = parse_host_port(&self.conn_str);
    
    // Establish TCP connection
    let tcp = TcpStream::connect((host.as_str(), port)).await?;
    let tcp = tcp.compat(); // Convert to futures 0.3 AsyncRead/AsyncWrite
    
    // Create tiberius client
    let client = Client::connect(
        tiberius::Config::from_ado_string(&self.conn_str)?, 
        tcp
    ).await?;
    
    Ok(client)
}
```

**Connection Pooling**: Not currently implemented; each operation creates a new connection. Production deployments should use connection pooling (e.g., `bb8-tiberius`, `deadpool`).

### Schema Discovery

```rust
async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
    let mut client = self.connect().await?;
    
    let query = r#"
        SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE 
        FROM INFORMATION_SCHEMA.COLUMNS 
        WHERE TABLE_NAME = @P1
    "#;
    
    let mut stream = client.query(query, &[&table]).await?;
    let mut columns = Vec::new();
    
    while let Some(item) = stream.try_next().await? {
        if let QueryItem::Row(row) = item {
            let column_name: &str = row.get(0).unwrap_or("");
            let data_type: &str = row.get(1).unwrap_or("");
            let is_nullable: &str = row.get(2).unwrap_or("");
            
            columns.push(ColumnSchema {
                name: column_name.to_string(),
                sql_type: data_type.to_string(),
                nullable: is_nullable.eq_ignore_ascii_case("YES"),
            });
        }
    }
    
    Ok(TableSchema {
        name: table.to_string(),
        columns,
    })
}
```

### Streaming Data Extraction

**Architecture**: Async channel-based streaming to decouple query execution from batch consumption

```rust
fn query_batches(
    &self,
    table_name: &str,
    query: &str,
    batch_size: usize,
) -> BoxStream<'static, Result<ExtractedBatch>> {
    let conn_str = self.conn_str.clone();
    let table_name = table_name.to_string();
    let query = query.to_string();
    
    // Create channel for streaming batches
    let (tx, rx) = tokio::sync::mpsc::channel(2); // Buffer 2 batches
    
    // Spawn background task for query execution
    tokio::spawn(async move {
        let result = async {
            let mut client = connect(&conn_str).await?;
            let mut stream = client.query(&query, &[]).await?;
            
            let mut current_batch: Vec<Value> = Vec::new();
            let mut batch_id = 0;
            
            while let Some(item) = stream.try_next().await? {
                if let QueryItem::Row(row) = item {
                    // Convert row to JSON object
                    let json_row = convert_row_to_json(&row)?;
                    current_batch.push(json_row);
                    
                    // Send batch when size reached
                    if current_batch.len() >= batch_size {
                        batch_id += 1;
                        let batch = ExtractedBatch::new(
                            table_name.clone(),
                            std::mem::take(&mut current_batch),
                            metadata(batch_id)
                        );
                        
                        if tx.send(Ok(batch)).await.is_err() {
                            return Ok(()); // Consumer dropped, exit
                        }
                    }
                }
            }
            
            // Send final partial batch
            if !current_batch.is_empty() {
                batch_id += 1;
                let batch = ExtractedBatch::new(table_name, current_batch, metadata(batch_id));
                let _ = tx.send(Ok(batch)).await;
            }
            
            Ok::<(), anyhow::Error>(())
        }.await;
        
        if let Err(e) = result {
            let _ = tx.send(Err(e)).await;
        }
    });
    
    // Return stream that reads from channel
    stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|val| (val, rx))
    }).boxed()
}
```

**Memory Profile**:
- Channel buffer: 2 batches (configurable)
- Active batch accumulation: 1 batch
- Total memory: ~3 Ã— batch_size Ã— row_size

### Type Mapping (MSSQL â†’ JSON)

| SQL Server Type | Rust Type | JSON Type | Notes |
|----------------|-----------|-----------|-------|
| `INT`, `BIGINT`, `SMALLINT` | `i32`, `i64`, `i16` | Number | Direct conversion |
| `TINYINT` | `u8` | Number | Unsigned byte |
| `FLOAT`, `REAL` | `f64`, `f32` | Number | IEEE 754 |
| `BIT` | `bool` | Boolean | True/false |
| `VARCHAR`, `NVARCHAR`, `CHAR` | `String` | String | UTF-8 encoded |
| `DATETIME`, `DATETIME2`, `DATE` | `NaiveDateTime`, `NaiveDate` | String (ISO 8601) | RFC 3339 format |
| `TIME` | `NaiveTime` | String (ISO 8601) | HH:MM:SS.fff |
| `DECIMAL`, `NUMERIC` | `Decimal` | String | Preserved precision |
| `BINARY`, `VARBINARY`, `IMAGE` | `Vec<u8>` | String (Base64) | Base64 encoded |
| `UNIQUEIDENTIFIER` | `Uuid` | String | Hyphenated format |
| `XML` | `String` | String | Raw XML text |
| `NULL` | - | Null | All types nullable |

**Implementation**:
```rust
fn convert_row_value(row: &Row, index: usize, col_type: ColumnType) -> Result<Value> {
    match col_type {
        ColumnType::Int4 => match row.get::<i32, _>(index) {
            Some(v) => Ok(Value::from(v)),
            None => Ok(Value::Null),
        },
        ColumnType::Float8 => match row.get::<f64, _>(index) {
            Some(v) => Ok(Value::from(v)),
            None => Ok(Value::Null),
        },
        ColumnType::BigVarChar | ColumnType::NVarchar => match row.get::<&str, _>(index) {
            Some(v) => Ok(Value::String(v.to_string())),
            None => Ok(Value::Null),
        },
        ColumnType::Datetime => match row.get::<NaiveDateTime, _>(index) {
            Some(v) => Ok(Value::String(v.to_string())),
            None => Ok(Value::Null),
        },
        ColumnType::BigVarBin => match row.get::<&[u8], _>(index) {
            Some(bytes) => Ok(Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))),
            None => Ok(Value::Null),
        },
        _ => Ok(Value::Null), // Unsupported types default to null
    }
}
```

## MockMssqlConnector (Testing)

### Purpose

In-memory test double for integration tests without requiring live database

### Example

```rust
use rust_sql_extractor::connectors::MockMssqlConnector;

#[tokio::test]
async fn test_extraction_advisor() {
    let connector = MockMssqlConnector::new()
        .with_table("dbo", "Orders", vec!["OrderID"], Some("OrderID"))
        .with_cdc_enabled("dbo", "Orders", "dbo_Orders");
    
    let advisor = ExtractionAdvisor::new(&connector);
    let advice = advisor.advise_table("dbo", "Orders").await?;
    
    assert!(matches!(advice.strategy, ExtractionStrategy::Cdc { .. }));
}
```

**Configuration Methods**:
- `with_table(schema, table, pk_columns, identity_col)` - Add table definition
- `with_cdc_enabled(schema, table, capture_instance)` - Enable CDC
- `with_change_tracking_enabled(schema, table)` - Enable Change Tracking
- `with_column(schema, table, name, data_type, is_nullable)` - Add column

## Connection String Parsing

```rust
fn parse_host_port(conn_str: &str) -> (String, u16) {
    // Extract from "server=tcp:host,port" format
    let default_host = "localhost".to_string();
    let default_port = 1433u16;
    
    for part in conn_str.split(';') {
        if part.trim().to_lowercase().starts_with("server=") {
            let server = part.trim()[7..].trim();
            if let Some(tcp_part) = server.strip_prefix("tcp:") {
                let parts: Vec<&str> = tcp_part.split(',').collect();
                let host = parts.get(0).unwrap_or(&"localhost").to_string();
                let port = parts
                    .get(1)
                    .and_then(|p| p.parse::<u16>().ok())
                    .unwrap_or(default_port);
                return (host, port);
            }
        }
    }
    
    (default_host, default_port)
}
```

## Feature Flag Configuration

### Enabling MSSQL Support

```toml
# Cargo.toml
[features]
default = []
mssql = ["dep:tiberius", "dep:tokio-util"]

[dependencies]
tiberius = { version = "0.12", optional = true }
tokio-util = { version = "0.7", features = ["compat"], optional = true }
```

### Conditional Compilation

```rust
#[cfg(feature = "mssql")]
mod tiberius_connector;

#[cfg(feature = "mssql")]
pub use tiberius_connector::TiberiusConnector;

#[cfg(not(feature = "mssql"))]
pub struct TiberiusConnector; // Stub for non-MSSQL builds
```

## Usage Examples

### Basic Connection

```rust
use rust_sql_extractor::TiberiusConnector;

// From environment variable
let connector = TiberiusConnector::from_env()
    .expect("MSSQL_CONN not set");

// From explicit connection string
let connector = TiberiusConnector::new(
    "server=tcp:localhost,1433;database=AdventureWorks;IntegratedSecurity=true;TrustServerCertificate=true"
);
```

### Schema Discovery

```rust
let schema = connector.discover_schema("SalesLT.Customer").await?;

for column in &schema.columns {
    println!("{}: {} (nullable: {})", 
        column.name, 
        column.sql_type, 
        column.nullable
    );
}
```

### Streaming Data

```rust
use futures::StreamExt;

let mut stream = connector.extract_table_batches("SalesLT.Customer", 1000);

while let Some(batch_result) = stream.next().await {
    let batch = batch_result?;
    println!("Received batch with {} rows", batch.rows.len());
    
    // Process batch
    for row in &batch.rows {
        println!("{}", serde_json::to_string_pretty(row)?);
    }
}
```

### Custom Query

```rust
let query = r#"
    SELECT CustomerID, FirstName, LastName, ModifiedDate
    FROM SalesLT.Customer
    WHERE ModifiedDate > '2024-01-01'
    ORDER BY ModifiedDate DESC
"#;

let mut stream = connector.query_batches("Customer", query, 5000);

while let Some(batch_result) = stream.next().await {
    let batch = batch_result?;
    // Process batch
}
```

## Native & ADBC Connectors

### `SqlDialect` Abstraction
Each connector exposes `fn dialect(&self) -> &dyn SqlDialect` ([src/connectors/dialect.rs](src/connectors/dialect.rs)), encapsulating:
- Identifier quoting (`[...]`, `"..."`, or backticks) and string/watermark/boolean literal formatting
- Metadata catalog queries (databases, tables, columns, primary/foreign keys, indexes, watermark candidates, CDC/Change Tracking)
- Strategy queries (`SELECT`, bounded previews, incremental watermark clauses)

Implemented dialects: `MssqlDialect` (`mssql_dialect.rs`), `PostgresDialect` (`postgres_dialect.rs`), `MysqlDialect` (`mysql_dialect.rs`), `SqliteDialect` (`sqlite_dialect.rs`), and `OracleDialect` (`oracle_dialect.rs`).

### `PostgresConnector` (`postgres` feature)
- Entry point: `src/connectors/postgres_connector.rs` + `src/connectors/postgres_arrow.rs` (`POSTGRES_CONN` or `DATABASE_URL`).
- Uses `tokio-postgres` + `tokio-postgres-rustls` (`ring` TLS provider), streams `COPY (...) TO STDOUT (FORMAT binary)` directly into Arrow `RecordBatch` builders (`supports_arrow_stream() == true`) with a `query_raw` fallback, and supports physical `ctid` heap-page partitioning for `--partitions > 1`.

### `MysqlConnector` (`mysql` feature)
- Entry point: `src/connectors/mysql_connector.rs` (`MYSQL_CONN`).
- Uses `mysql_async` (`default-rustls-ring`) supporting `mysql://` and `mariadb://` URIs, column-type-aware MySQL text-protocol value conversion, and `INFORMATION_SCHEMA` discovery.

### `SqliteConnector` (`sqlite` feature)
- Entry point: `src/connectors/sqlite_connector.rs` (`SQLITE_CONN`).
- Uses bundled `rusqlite` (`sqlite:///path/to/db.sqlite`, `sqlite:./local.db`, `sqlite::memory:`) via `spawn_blocking` + mpsc channel streaming and `sqlite_master` / `pragma_*` discovery.

### `OracleConnector` (`oracle` feature)
- Entry point: `src/connectors/oracle_connector.rs` + `src/connectors/oracle_arrow.rs` (`ORACLE_CONN`).
- Uses Oracle's official pure-Rust Thin driver (`oracledb 26.0.0-beta.7`, default features without `oracledb/arrow` so `arrow-array` remains at `59`) with zero Instant Client dependency.
- Supports `oracle://` / `oracles://` URIs (converted into explicit TNS descriptors), semicolon key-value strings, and classic Easy Connect (`user/pass@host:1521/service`). URI query params: `sid`, `service_name`, `tls`, `sslmode`, `wallet_location`, `wallet_password`, `config_dir`, `connect_timeout`, `auth_mode`, `fetch_array_size`, `prefetch_rows`.
- Runs synchronous Oracle Net I/O inside `tokio::task::spawn_blocking` streaming both `ExtractedBatch` and native Arrow 59 `RecordBatch` (`supports_arrow_stream() == true`).
- `OracleDialect` queries read-only `ALL_*` views filtered by `ALL_USERS.ORACLE_MAINTAINED = 'N'`, formats ANSI `TIMESTAMP` watermarks, and supports physical `ROWID` block-range partitioning (`DBA_EXTENTS` + `ALL_OBJECTS` + `ALL_TABLES` + `DBMS_ROWID.ROWID_CREATE`) on heap-organized tables (requires `SELECT ON SYS.DBA_EXTENTS` / `SELECT_CATALOG_ROLE`), falling back automatically to `NUMBER(p,0)` (`1 <= p <= 18`) / `INTEGER` PK range partitioning or single-stream full extract if unavailable.

### `AdbcConnector` (`adbc` feature)
- Entry point: `src/connectors/adbc_connector.rs` (`ADBC_CONN`, `ADBC_DRIVER`).
- Loads dynamic ADBC drivers at runtime (`supports_arrow_stream() == true`) for zero-JSON `RecordBatch` streaming and routes dialect queries by backend (including `OracleDialect` for `driver=oracle` / `oracle://` / `oracles://`).

## Dependencies

### Direct Dependencies
- **tiberius** (`0.13`, `mssql`) — Pure-Rust MSSQL TDS driver
- **tokio-postgres** (`0.7`) + **tokio-postgres-rustls** (`0.13`, `postgres`) — Pure-Rust PostgreSQL driver
- **mysql_async** (`0.37`, `mysql`) — Pure-Rust MySQL / MariaDB async driver
- **rusqlite** (`0.43`, `sqlite`, `bundled`) — Self-contained embedded SQLite driver
- **oracledb** (`26.0.0-beta.7`, `oracle`) — Pure-Rust Oracle Thin driver (default features; `arrow` feature disabled to stay on Arrow 59)
- **adbc_core** / **adbc_driver_manager** (`=0.25.0`, `adbc`) — Dynamic Apache Arrow ADBC drivers
- **tokio** — Async runtime
- **tokio-util** (`mssql`) — Compatibility adapters for `tiberius`
- **futures** — Stream combinators
- **async-trait** — Async trait support
- **base64** — Binary data encoding
- **serde_json** — JSON value conversion

### Used By
- **MetadataExtractor** - Schema discovery
- **ExtractionAdvisor** - CDC/CT detection queries
- **DataExtractor** - Data streaming

## Related Documentation

- [/Components/Components](/Components/Components) - Component overview
- [/Components/Metadata-Extractor](/Components/Metadata-Extractor) - Uses Connector for metadata
- [/Architecture/Connector-Pattern](/Architecture/Connector-Pattern) - Design pattern details
- [/Components/Data-Extractor](/Components/Data-Extractor) - Uses Connector for extraction
