# Core Library

---

**Last Updated**: 2026-02-16  
**Component Type**: Library Entry Point  
**Scope**: Public API surface and module exports  
**Dependencies**: All modules  
**Tags**: #core #api #library #rust  
**Agent Keywords**: public api, module exports, library interface, entry point, lib.rs

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Export public API and initialize components |
| **Entry Points** | [src/lib.rs](src/lib.rs) |
| **Config Location** | [Cargo.toml](Cargo.toml) |
| **Key Patterns** | Module re-exports, feature-gated compilation |
| **Public Types** | All types from `types`, `catalog`, `connectors`, `writers` modules |
| **Initialization** | `init_test_logging()` for debugging |

## Overview

The core library (`lib.rs`) is the main entry point for rust-sql-extractor as a library. It defines the public API surface by re-exporting modules and provides initialization helpers.

**Responsibilities**:
- Export public types and traits from all modules
- Feature-gated compilation (#[cfg(feature = "...")])
- Testing utilities (init_test_logging)
- Basic connectivity smoke tests

## Module Catalog

| Module | Export | Purpose | Feature Gate |
|--------|--------|---------|--------------|
| `catalog` | `pub use catalog::*` | Catalog storage and management | Always |
| `connectors` | `pub use connectors::*` | Database connectivity traits | Always |
| `data_extractor` | `pub use data_extractor::*` | Data extraction orchestration | `#[cfg(feature = "delta")]` |
| `extraction_advisor` | `pub use extraction_advisor::*` | Strategy recommendation | Always |
| `metadata_extractor` | `pub use metadata_extractor::*` | Metadata discovery | Always |
| `schedule` | `pub use schedule::*` | Scheduled extraction jobs | Always |
| `types` | `pub use types::*` | Core data structures | Always |
| `writers` | `pub use writers::*` | Output format abstraction | Always |

## Public API Surface

### Exported Types (from `types.rs`)
```rust
pub struct ColumnSchema {
    pub name: String,
    pub sql_type: String,
    pub nullable: bool,
}

pub struct TableSchema {
    pub name: String,
    pub columns: Vec<ColumnSchema>,
}

pub struct ExtractedBatch {
    pub table: String,
    pub rows: Vec<serde_json::Value>,
    pub metadata: ExtractionMetadata,
    pub extraction_strategy: Option<String>,
}

pub struct ExtractionMetadata {
    pub source: String,
    pub started_at: chrono::DateTime<chrono::Utc>,
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
    pub batch_id: String,
}
```

### Exported Traits

#### Connector Trait
```rust
#[async_trait]
pub trait Connector: Send + Sync {
    async fn discover_schema(&self, table: &str) -> Result<TableSchema>;
    fn extract_table_batches(&self, table: &str, batch_size: usize) -> BoxStream<'static, Result<ExtractedBatch>>;
    fn query_batches(&self, table_name: &str, query: &str, batch_size: usize) -> BoxStream<'static, Result<ExtractedBatch>>;
}
```

#### Writer Trait
```rust
#[async_trait]
pub trait Writer: Send + Sync {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()>;
    async fn finish(&mut self) -> Result<()>;
}
```

### Exported Implementations

| Type | Description | Feature Gate |
|------|-------------|--------------|
| `MockMssqlConnector` | Mock database connector for testing | Always |
| `TiberiusConnector` | MSSQL connectivity via tiberius | `#[cfg(feature = "mssql")]` |
| `CsvWriter` | CSV output writer | Always |
| `JsonLinesWriter` | JSONL output writer | Always |
| `DeltaWriter` | Delta Lake append writer | `#[cfg(feature = "delta")]` |
| `MergeDeltaWriter` | Delta Lake merge/upsert writer | `#[cfg(feature = "delta")]` |
| `MetadataExtractor` | Schema and metadata discovery | Always |
| `ExtractionAdvisor` | Strategy recommendation engine | Always |
| `Catalog` | Persistent metadata storage | Always |
| `DataExtractor` | Extraction orchestration | `#[cfg(feature = "delta")]` |
| `ScheduleStore` | Scheduled job management | Always |

## Initialization Patterns

### Test Logging Setup

**Function**: `init_test_logging()`

**Purpose**: Initialize tracing subscriber for tests and debugging

**Code**:
```rust
pub fn init_test_logging() {
    use tracing_subscriber::EnvFilter;
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env()
            .add_directive(tracing::Level::DEBUG.into()))
        .try_init();
}
```

**Usage**:
```rust
#[tokio::test]
async fn test_extraction() {
    rust_sql_extractor::init_test_logging();
    // Test code with tracing output
}
```

## Usage Examples

### Basic Library Usage (No Features)
```rust
use rust_sql_extractor::*;

// Use mock connector for testing
let conn = connectors::mock::MockMssqlConnector::new("test-source");

// Discover schema
let schema = conn.discover_schema("dbo.users").await?;
println!("Columns: {:?}", schema.columns);

// Extract to CSV
let mut writer = CsvWriter::new("./output/users.csv");
let mut stream = conn.extract_table_batches("dbo.users", 1000);

while let Some(batch) = stream.next().await {
    let batch = batch?;
    writer.write_batch(&batch).await?;
}
writer.finish().await?;
```

### With MSSQL Feature
```rust
use rust_sql_extractor::*;

let conn_str = std::env::var("MSSQL_CONN")?;
let connector = TiberiusConnector::connect(&conn_str).await?;

let schema = connector.discover_schema("SalesLT.Customer").await?;
println!("Table: {}, Columns: {}", schema.name, schema.columns.len());
```

### With Delta Feature
```rust
use rust_sql_extractor::*;

let connector = TiberiusConnector::connect(&conn_str).await?;
let extractor = DataExtractor::new(&connector, "./output");

let mut catalog = Catalog::new("./catalog");
catalog.refresh(&connector).await?;

for entry in catalog.enabled_entries() {
    let result = extractor.extract_from_catalog(entry, &ExtractionOptions::default()).await?;
    println!("Extracted {} rows from {}", result.rows_extracted, entry.full_name());
}
```

## Feature-Gated Compilation

### Pattern: Conditional Module Inclusion

```rust
// Always available
pub mod catalog;
pub mod connectors;
pub mod extraction_advisor;
pub mod metadata_extractor;
pub mod schedule;
pub mod types;
pub mod writers;

// Only with delta feature
#[cfg(feature = "delta")]
pub mod data_extractor;

#[cfg(feature = "delta")]
pub use data_extractor::*;
```

### Build Examples

```bash
# Minimal build (no database, no Delta)
cargo build

# With MSSQL support
cargo build --features mssql

# With Delta Lake support
cargo build --features delta

# All features
cargo build --features mssql,delta,ui
```

## Testing

### Unit Test (Included in lib.rs)

```rust
#[cfg(test)]
mod tests {
    use crate::connectors::Connector;
    use crate::connectors::mock::MockMssqlConnector;

    #[tokio::test]
    async fn mock_connector_discover_and_extract() {
        use futures::StreamExt;
        let conn = MockMssqlConnector::new("mock-source");
        
        // Discover schema
        let schema = conn.discover_schema("dbo.users").await.unwrap();
        assert_eq!(schema.name, "dbo.users");
        assert!(!schema.columns.is_empty());

        // Extract batches
        let mut stream = conn.extract_table_batches("dbo.users", 2);
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.table, "dbo.users");
        assert!(batch.rows.len() <= 2);
    }
}
```

## Dependencies

### Direct Dependencies (from lib.rs imports)
- **async-trait** - Async trait methods
- **anyhow** - Error handling
- **chrono** - DateTime types
- **serde** / **serde_json** - Serialization
- **futures** - Stream abstractions
- **tokio** - Async runtime

### Feature-Gated Dependencies
- **tiberius** (via ConnectorsNotes:: Used in TiberiusConnector (mssql feature)
- **deltalake** (via Writers/DataExtractor): Delta Lake functionality (delta feature)
- **axum** (via CLI binary): Web UI (ui feature)

## Related Documentation

- [/Architecture/Architecture](/Architecture/Architecture) - Overall system architecture
- [/Components/Types](/Components/Types) - Core data structures
- [/Components/Connectors](/Components/Connectors) - Database connectivity
- [/Components/Writers](/Components/Writers) - Output formats
- [/Components/Metadata-Extractor](/Components/Metadata-Extractor) - Metadata discovery
- [/Components/Extraction-Advisor](/Components/Extraction-Advisor) - Strategy recommendations
- [/Components/Catalog](/Components/Catalog) - Catalog management
- [/Components/Data-Extractor](/Components/Data-Extractor) - Data extraction orchestration
