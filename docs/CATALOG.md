# Extraction Catalog

The Extraction Catalog provides a **two-phase workflow** for database extraction that separates metadata discovery from actual data extraction, allowing user intervention between phases.

## Overview

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  Phase 1:       │     │  User Reviews/   │     │  Phase 2:       │
│  Catalog Refresh├────►│  Edits entries   ├────►│  Data Extraction│
│                 │     │                  │     │                 │
└─────────────────┘     └──────────────────┘     └─────────────────┘
```

## Quick Start

```rust
use rust_sql_extractor::{Catalog, DataExtractor, ExtractionOptions};

// Phase 1: Refresh catalog from database
let mut catalog = Catalog::new("./output/catalog");
catalog.refresh(&connector).await?;
catalog.save().await?;

// User edits ./output/catalog/entries.json (optional)

// Phase 2: Extract enabled tables
let extractor = DataExtractor::new(&connector, "./output");
let options = ExtractionOptions::default();

for entry in catalog.enabled_entries() {
    let result = extractor.extract_from_catalog(entry, &options).await?;
    println!("Extracted {}: {} rows", entry.full_name(), result.rows_extracted);
}
```

---

## Catalog Structure

After `catalog.refresh()` and `catalog.save()`, you'll have:

```
catalog/
└── entries.json    # Array of table configurations
```

---

## entries.json Schema

Each entry in `entries.json` represents one table:

```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "primary_key_columns": ["CustomerID"],
  "strategy": { "Watermark": { "column": "ModifiedDate", "watermark_type": "DateTime" } },
  "recommendation_summary": "Using datetime column 'ModifiedDate' as watermark.",
  "enabled": true,
  "priority": 0,
  "custom_filter": null,
  "last_refreshed": "2024-01-15T10:30:00Z",
  "last_extracted": null,
  "extraction_state": null
}
```

### Read-Only Fields (auto-populated)

| Field | Description |
|-------|-------------|
| `schema` | Database schema name |
| `table` | Table name |
| `primary_key_columns` | List of primary key column names |
| `strategy` | Extraction strategy (see below) |
| `recommendation_summary` | Human-readable strategy explanation |
| `last_refreshed` | Timestamp of last catalog refresh |
| `last_extracted` | Timestamp of last successful extraction |
| `extraction_state` | Internal state for incremental extraction |

### User-Editable Fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | boolean | `true` | Set to `false` to exclude from extraction |
| `priority` | integer | `0` | Higher values are extracted first |
| `custom_filter` | string | `null` | Custom WHERE clause for extraction |

---

## User Intervention Examples

### Exclude Tables

To skip extracting a table, set `enabled: false`:

```json
{
  "schema": "dbo",
  "table": "AuditLogs",
  "enabled": false,
  ...
}
```

### Set Extraction Priority

Higher priority tables are extracted first:

```json
{
  "schema": "SalesLT",
  "table": "SalesOrderHeader",
  "priority": 100,
  ...
}
```

### Add Custom Filter

Filter data during extraction (overrides strategy):

```json
{
  "schema": "dbo",
  "table": "Orders",
  "custom_filter": "WHERE OrderDate >= '2024-01-01'",
  ...
}
```

### Override Strategy

Change the extraction strategy:

```json
{
  "strategy": { "FullExtract": null },
  ...
}
```

---

## Extraction Strategies

The catalog advisor automatically selects the best strategy:

| Strategy | When Used | State Tracked |
|----------|-----------|---------------|
| `Cdc` | CDC enabled on table | Last LSN |
| `ChangeTracking` | CT enabled on table | Last version |
| `Watermark` | Identity/DateTime/RowVersion column found | Last value |
| `FullExtract` | No incremental method available | Completed flag |

### Strategy JSON Examples

**CDC:**
```json
{ "Cdc": { "capture_instance": "dbo_Orders" } }
```

**Change Tracking:**
```json
{ "ChangeTracking": { "min_valid_version": 12345 } }
```

**Watermark (Identity):**
```json
{ "Watermark": { "column": "OrderID", "watermark_type": "Identity" } }
```

**Watermark (DateTime):**
```json
{ "Watermark": { "column": "ModifiedDate", "watermark_type": "DateTime" } }
```

**Full Extract:**
```json
{ "FullExtract": null }
```

---

## Preserving User Edits

When you run `catalog.refresh()` again:

- **Preserved**: `enabled`, `priority`, `custom_filter`
- **Updated**: `primary_key_columns`, `recommendation_summary`, `last_refreshed`
- **Strategy**: Only updated if you haven't manually changed it

---

## Options

```rust
let options = ExtractionOptions {
    track_deletes: true,   // Include __$operation column for CDC/CT
    batch_size: 10000,     // Rows per batch
};
```

---

## Output Structure

```
output/
├── catalog/
│   └── entries.json
├── SalesLT.Customer/       # Delta table
│   ├── _delta_log/
│   └── part-*.parquet
├── SalesLT.Product/
└── _state/                 # Extraction checkpoints
    ├── SalesLT.Customer.json
    └── SalesLT.Product.json
```
