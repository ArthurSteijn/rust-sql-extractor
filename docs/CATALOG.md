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
  "row_count": 847,
  "strategy": { "Watermark": { "column": "ModifiedDate", "watermark_type": "DateTime" } },
  "recommendation_summary": "Using datetime column 'ModifiedDate' as watermark.",
  "enabled": true,
  "priority": 0,
  "custom_filter": null,
  "use_hashing": false,
  "watermark_column": "ModifiedDate",
  "schedule": "hourly",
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
| `row_count` | Approximate source row count (`sys.partitions` on MSSQL, `ALL_TABLES.NUM_ROWS` on Oracle, etc.) |
| `strategy` | Extraction strategy (see below) |
| `recommendation_summary` | Human-readable strategy explanation |
| `last_refreshed` | Timestamp of last catalog refresh |
| `last_extracted` | Timestamp of last successful extraction |
| `extraction_state` | Saved incremental cursor (watermark value, CDC LSN, or CT version) |

### User-Editable Fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | boolean | `true` | Set to `false` to exclude from extraction |
| `priority` | integer | `0` | Higher values are extracted first |
| `custom_filter` | string | `null` | Custom WHERE clause for extraction |
| `use_hashing` | boolean | `false` | Compute SHA-256 `_row_hash` and merge on full/watermark loads |
| `watermark_column` | string | `null` | Auto-detected or overridden watermark column |
| `schedule` | string | `null` | Optional orchestrator schedule tag (e.g. `"hourly"`, `"daily"`) |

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
| `Watermark` | Identity/DateTime/RowVersion column found *(Oracle: Identity/DateTime; `ALL_USERS.ORACLE_MAINTAINED = 'N'`)* | Last value |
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

- **Preserved**: `enabled`, `priority`, `custom_filter`, `use_hashing`, `watermark_column`, `schedule`
- **Updated**: `primary_key_columns`, `row_count`, `recommendation_summary`, `last_refreshed`
- **Strategy**: Only updated if you haven't manually changed it

---

## Orchestrator CLI Commands (`tables` & `--no-catalog-save`)

External orchestrators such as Apache Airflow can query `entries.json` directly without opening a database connection:

```bash
# List enabled tables tagged "hourly" as JSON
sql-extractor tables --catalog-dir ./catalog --schedule hourly --format json

# List distinct schedule tags configured across the catalog
sql-extractor tables --catalog-dir ./catalog --list-schedules

# Extract without writing back to a read-only catalog (state is recovered from _delta_log)
sql-extractor extract --catalog-dir ./catalog --schedule hourly --no-catalog-save
```

---

## Options

```rust
let options = ExtractionOptions {
    track_deletes: true,       // Include __$operation / SYS_CHANGE_OPERATION deletes
    batch_size: 10000,         // Rows per batch
    concurrency: 4,            // Parallel table workers
    auto_reseed_on_gap: true,  // Auto full reload if CDC/CT retention expired
    ..Default::default()
};
```

---

## Output & Checkpoint Structure

Incremental cursors (`extraction_state`) are checkpointed in two places:

1. **Delta commit metadata** inside each table's `_delta_log/*.json` (committed atomically with the Parquet write).
2. **`catalog/entries.json`** via reload-and-merge (skipped when `--no-catalog-save` is set).

```
workspace/
├── catalog/
│   ├── entries.json        # Table definitions & cached cursors
│   ├── schedules.json      # Built-in scheduler definitions
│   └── runs.json           # Web UI / scheduler run history
└── output/
    ├── SalesLT.Customer/   # Delta table (_delta_log holds authoritative commit state)
    │   ├── _delta_log/
    │   └── part-*.parquet
    └── SalesLT.Product/
```
