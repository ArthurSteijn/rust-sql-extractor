# Catalog

---

**Last Updated**: 2026-02-16  
**Component Type**: Application Layer / Repository  
**Scope**: Persistent metadata and extraction configuration management  
**Dependencies**: ExtractionAdvisor, MetadataExtractor, Connector  
**Dependents**: DataExtractor, CLI, Web UI, Scheduler  
**Tags**: #catalog #configuration #state #persistence #json  
**Agent Keywords**: catalog, entries.json, catalog entry, refresh catalog, save catalog, extraction state, user configuration

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Store and manage table metadata, extraction strategies, user configuration, and extraction state |
| **Entry Points** | [src/catalog.rs](src/catalog.rs#L95) |
| **Key Classes** | `Catalog`, `CatalogEntry`, `CatalogUpdate` |
| **Common Operations** | `load()`, `save()`, `refresh()`, `enabled_entries()`, `find()`, `update_entry()`, `mark_extracted()` |
| **Storage Location** | `{catalog_dir}/entries.json` |

## Overview

The **Catalog** is the central configuration repository for rust-sql-extractor. It persists table metadata, extraction recommendations, user preferences, and extraction state to `entries.json`. The catalog enables a **two-phase workflow**: metadata discovery followed by user-configurable extraction.

**Core Responsibilities**:
- Store metadata from ExtractionAdvisor (strategy recommendations, PKs, columns)
- Persist user configuration (enabled/disabled, priority, custom filters, hashing)
- Track extraction state (last run, LSN/version/watermark for incremental extractions)
- Provide filtered views (enabled tables, sorted by priority)
- Support state reset for re-initialization

**Storage Format**: JSON file at `{catalog_dir}/entries.json`

## Data Model

### CatalogEntry

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogEntry {
    // From Metadata (read-only)
    pub schema: String,
    pub table: String,
    pub primary_key_columns: Vec<String>,
    pub row_count: Option<i64>, // From sys.partitions
    pub columns: Vec<ColumnEntry>,

    // From Advisor (user can override)
    pub strategy: ExtractionStrategy,
    pub recommendation_summary: String,

    // User-editable
    pub enabled: bool, // default: true
    pub priority: i32, // default: 0 (higher = earlier extraction)
    pub custom_filter: Option<String>, // WHERE clause
    pub use_hashing: bool, // Enable hash-based merge
    pub watermark_column: Option<String>, // Override watermark column

    // State (managed by system)
    pub last_refreshed: DateTime<Utc>,
    pub last_extracted: Option<DateTime<Utc>>,
    pub extraction_state: Option<StrategyState>, // LSN/version/watermark value
}
```

### ColumnEntry

```rust
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ColumnEntry {
    pub name: String,
    pub data_type: String,
    pub is_nullable: bool,
    pub is_identity: bool,
}
```

### CatalogUpdate

```rust
#[derive(Debug, Default)]
pub struct CatalogUpdate {
    pub enabled: Option<bool>,
    pub priority: Option<i32>,
    pub custom_filter: Option<Option<String>>, // Option<Option> to allow None (clear filter)
    pub strategy: Option<ExtractionStrategy>,
    pub use_hashing: Option<bool>,
    pub watermark_column: Option<Option<String>>,
}
```

## API Reference

### Constructor & Loading

```rust
impl Catalog {
    // Create new empty catalog
    pub fn new(path: impl AsRef<Path>) -> Self
    
    // Load existing catalog from disk
    pub async fn load(path: impl AsRef<Path>) -> Result<Self>
}
```

**Example**:
```rust
// Create new catalog
let catalog = Catalog::new("./catalog");

// Load existing catalog
let catalog = Catalog::load("./catalog").await?;
```

### Core Operations

| Method | Return Type | Purpose |
|--------|-------------|---------|
| `save()` | `Result<()>` | Write entries to `entries.json` |
| `refresh(&connector)` | `Result<()>` | Update metadata from database, preserve user config |
| `entries()` | `&[CatalogEntry]` | Get all entries (read-only) |
| `entries_mut()` | `&mut Vec<CatalogEntry>` | Get mutable entries |
| `enabled_entries()` | `Vec<&CatalogEntry>` | Get enabled entries sorted by priority (descending) |
| `find(schema, table)` | `Option<&CatalogEntry>` | Find specific entry |
| `find_mut(schema, table)` | `Option<&mut CatalogEntry>` | Find mutable entry |
| `update_entry(schema, table, updates)` | `bool` | Apply updates to entry |
| `mark_extracted(schema, table, state)` | `()` | Update extraction state after successful run |
| `reset_extraction_state(preserve_config)` | `()` | Clear extraction state, optionally reset config |
| `len()` | `usize` | Number of entries |
| `is_empty()` | `bool` | Check if empty |
| `path()` | `&Path` | Get catalog directory path |

## Catalog Workflow

### Two-Phase Extraction Pattern

:::mermaid
sequenceDiagram
    participant User
    participant CLI
    participant Catalog
    participant Advisor as ExtractionAdvisor
    participant Extractor as DataExtractor
    participant DB as MSSQL
    
    User->>CLI: sql-extractor metadata
    CLI->>Catalog: refresh(&connector)
    Catalog->>Advisor: advise_all_tables()
    Advisor->>DB: Query metadata
    DB-->>Advisor: Tables, PKs, CDC/CT status
    Advisor-->>Catalog: Vec<TableExtractionAdvice>
    Catalog->>Catalog: Merge with existing (preserve user config)
    Catalog->>Catalog: save()
    
    User->>User: Edit entries.json (enable/disable, priority, filters)
    
    User->>CLI: sql-extractor extract
    CLI->>Catalog: load()
    Catalog-->>CLI: Catalog with entries
    CLI->>Catalog: enabled_entries()
    Catalog-->>CLI: Filtered & sorted entries
    
    loop For each enabled entry
        CLI->>Extractor: extract_from_catalog(entry)
        Extractor->>DB: Extract with strategy
        DB-->>Extractor: Data batches
        Extractor-->>CLI: ExtractionResult with new state
        CLI->>Catalog: mark_extracted(schema, table, state)
    end
    
    CLI->>Catalog: save()
:::

### Refresh Logic (Preserving User Configuration)

```rust
pub async fn refresh(&mut self, connector: &dyn Connector) -> Result<()> {
    let advisor = ExtractionAdvisor::new(connector);
    let advices = advisor.advise_all_tables().await?;

    // Fetch row counts and watermark candidates
    let metadata_extractor = MetadataExtractor::new(connector);
    let row_counts = metadata_extractor.extract_table_row_counts().await.unwrap_or_default();
    let watermark_columns = metadata_extractor.detect_all_watermark_columns().await.unwrap_or_default();

    // Build lookup of existing entries
    let existing: HashMap<String, CatalogEntry> = 
        self.entries.drain(..)
            .map(|e| (e.full_name(), e))
            .collect();

    for advice in advices {
        let key = format!("{}.{}", advice.schema, advice.table);

        let mut entry = if let Some(mut existing_entry) = existing.get(&key).cloned() {
            // PRESERVE USER OVERRIDES:
            // - enabled, priority, custom_filter, use_hashing, watermark_column
            // - last_extracted, extraction_state (for incremental tracking)
            
            // UPDATE METADATA:
            existing_entry.primary_key_columns = advice.primary_key_columns.clone();
            existing_entry.recommendation_summary = advice.recommendation_summary.clone();
            existing_entry.columns = advice.columns.clone();
            existing_entry.last_refreshed = Utc::now();
            
            // Only update strategy if recommendation matches (not user-overridden)
            if existing_entry.recommendation_summary == advice.recommendation_summary {
                existing_entry.strategy = advice.strategy;
            }
            
            existing_entry
        } else {
            CatalogEntry::from_advice(advice)
        };

        // Update row count
        entry.row_count = row_counts.get(&key).copied();

        // Auto-detect watermark if not set and confidence high
        if entry.watermark_column.is_none() {
            if let Some(candidate) = watermark_columns.get(&key) {
                if candidate.confidence > 0.3 {
                    entry.watermark_column = Some(candidate.column_name.clone());
                }
            }
        }

        self.entries.push(entry);
    }

    Ok(())
}
```

**Key Preservation Rules**:
- âœ… User configuration fields are **never** overwritten on refresh
- âœ… Extraction state (LSN, version, watermark) is preserved for incremental tracking
- âœ… Metadata fields are updated from latest database state
- âœ… Strategy is only updated if not user-modified

## JSON Structure

### Example entries.json

```json
[
  {
    "schema": "SalesLT",
    "table": "Customer",
    "primary_key_columns": ["CustomerID"],
    "row_count": 847,
    "columns": [
      {
        "name": "CustomerID",
        "data_type": "int",
        "is_nullable": false,
        "is_identity": true
      },
      {
        "name": "FirstName",
        "data_type": "nvarchar",
        "is_nullable": false,
        "is_identity": false
      },
      {
        "name": "ModifiedDate",
        "data_type": "datetime",
        "is_nullable": false,
        "is_identity": false
      }
    ],
    "strategy": {
      "Watermark": {
        "column": "ModifiedDate",
        "watermark_type": "DateTime"
      }
    },
    "recommendation_summary": "Using datetime column 'ModifiedDate' as watermark.",
    "enabled": true,
    "priority": 10,
    "custom_filter": null,
    "use_hashing": false,
    "watermark_column": "ModifiedDate",
    "last_refreshed": "2024-01-15T10:30:00Z",
    "last_extracted": "2024-01-15T11:00:00Z",
    "extraction_state": {
      "schema": "SalesLT",
      "table": "Customer",
      "last_extraction": "2024-01-15T11:00:00Z",
      "strategy_state": {
        "Watermark": {
          "last_value": "2024-01-15T10:59:30Z"
        }
      }
    }
  },
  {
    "schema": "SalesLT",
    "table": "Product",
    "primary_key_columns": ["ProductID"],
    "row_count": 295,
    "columns": [ /* ... */ ],
    "strategy": "FullExtract",
    "recommendation_summary": "No incremental metadata found. Recommending full extraction.",
    "enabled": false,
    "priority": 0,
    "custom_filter": "WHERE ListPrice > 100",
    "use_hashing": true,
    "watermark_column": null,
    "last_refreshed": "2024-01-15T10:30:00Z",
    "last_extracted": null,
    "extraction_state": null
  }
]
```

## Usage Examples

### Create and Populate Catalog

```rust
use rust_sql_extractor::*;

let connector = TiberiusConnector::connect(&conn_str).await?;
let mut catalog = Catalog::new("./catalog");

// Populate from database
catalog.refresh(&connector).await?;
catalog.save().await?;

println!("Catalog contains {} tables", catalog.len());
```

### Load and Filter Entries

```rust
let catalog = Catalog::load("./catalog").await?;

// Get all enabled entries sorted by priority
for entry in catalog.enabled_entries() {
    println!("{} (priority: {}): {:?}", 
        entry.full_name(), 
        entry.priority, 
        entry.strategy
    );
}

// Find specific table
if let Some(entry) = catalog.find("SalesLT", "Customer") {
    println!("Customer has {} rows", entry.row_count.unwrap_or(0));
}
```

### Update Entry Configuration

```rust
let mut catalog = Catalog::load("./catalog").await?;

// Enable hash-based merge for Product table
let updates = CatalogUpdate {
    use_hashing: Some(true),
    enabled: Some(true),
    ..Default::default()
};

catalog.update_entry("SalesLT", "Product", updates);
catalog.save().await?;
```

### Mark Extraction Complete

```rust
// After successful extraction
let result = extractor.extract_from_catalog(entry, &options).await?;

catalog.mark_extracted(
    &entry.schema, 
    &entry.table, 
    result.state.strategy_state
);
catalog.save().await?;
```

### Reset Extraction State

```rust
// Clear state while preserving user config
catalog.reset_extraction_state(true);
catalog.save().await?;

// Next extraction will do full load, then establish incremental state
```

## State Management

### Extraction State Types

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StrategyState {
    Cdc { last_lsn: String },
    ChangeTracking { last_version: i64 },
    Watermark { last_value: serde_json::Value },
    FullExtract { completed: bool },
}
```

### State Lifecycle

| State | Initial | After First Run | After Incremental Run |
|-------|---------|----------------|----------------------|
| **CDC** | None | `Cdc { last_lsn: "0x...001" }` | `Cdc { last_lsn: "0x...025" }` |
| **CT** | None | `ChangeTracking { last_version: 1000 }` | `ChangeTracking { last_version: 1050 }` |
| **Watermark** | None | `Watermark { last_value: "2024-01-15T10:00:00Z" }` | `Watermark { last_value: "2024-01-15T11:00:00Z" }` |
| **Full** | None | `FullExtract { completed: true }` | `FullExtract { completed: true }` |

## User Configuration Patterns

### Disable Specific Tables

```json
{
  "schema": "dbo",
  "table": "AuditLog",
  "enabled": false,
  ...
}
```

### Set Extraction Priority

Higher priority = extracted first

```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "priority": 100,
  ...
}
```

### Add Custom Filter

```json
{
  "schema": "SalesLT",
  "table": "Product",
  "custom_filter": "WHERE ListPrice > 100 AND SellStartDate >= '2024-01-01'",
  ...
}
```

### Enable Hash-Based Merge

Requires primary key

```json
{
  "schema": "SalesLT",
  "table": "Product",
  "primary_key_columns": ["ProductID"],
  "use_hashing": true,
  ...
}
```

## Dependencies

### Direct Dependencies
- **ExtractionAdvisor** - Provides strategy recommendations during `refresh()`
- **MetadataExtractor** - Provides row counts and watermark detection
- **Connector trait** - Indirect (via Advisor/Extractor)
- **serde/serde_json** - JSON serialization
- **tokio::fs** - Async file I/O

### Used By
- **DataExtractor** - Reads entries for extraction
- **CLI** - `metadata`, `advise`, `extract` commands
- **Web UI** - Catalog editor
- **Scheduler** - Reads entries for scheduled runs

## Related Documentation

- [/Components/Components](/Components/Components) - Component overview
- [/Components/Extraction-Advisor](/Components/Extraction-Advisor) - Generates advice
- [/Components/Data-Extractor](/Components/Data-Extractor) - Consumes catalog
- [/CLI-and-API/CLI-and-API](/CLI-and-API/CLI-and-API) - CLI commands
- [/CLI-and-API/Web-UI](/CLI-and-API/Web-UI) - Catalog editor UI
