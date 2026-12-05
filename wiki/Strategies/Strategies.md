# Extraction Strategies

---

**Last Updated**: 2026-02-16  
**Component Type**: Documentation Index  
**Scope**: Extraction strategy patterns  
**Tags**: #strategies #cdc #change-tracking #watermark #full-extract #hash-merge  
**Agent Keywords**: extraction strategies, cdc, change data capture, change tracking, watermark, incremental extraction, full extract, hash based merge

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Document extraction strategy patterns and implementations |
| **Key Strategies** | CDC, Change Tracking, Watermark, Full Extract, Hash-Based Merge |
| **Implementation** | ExtractionAdvisor (recommendation), DataExtractor (execution) |
| **Configuration** | CatalogEntry.strategy field |

## Strategy Catalog

| Strategy | When Used | Performance | Complexity | Documentation |
|----------|-----------|-------------|------------|---------------|
| **CDC** | Tables with SQL Server CDC enabled | â­â­â­ Excellent | Medium | [CDC-Extraction](/Strategies/CDC-Extraction) |
| **Change Tracking** | Tables with SQL Server CT enabled | â­â­â­ Good | Low | [Change-Tracking](/Strategies/Change-Tracking) |
| **Watermark** | Tables with Identity/DateTime/RowVersion incrementing columns | â­â­ Good | Low | [Watermark-Extraction](/Strategies/Watermark-Extraction) |
| **Full Extract** | Initial load, no incremental metadata, or state reset | â­ Slow | Very Low | [Full-Extract](/Strategies/Full-Extract) |
| **Hash-Based Merge** | Full extract with row-level change detection via hashing | â­â­ Moderate | Medium | [Hash-Based-Merge](/Strategies/Hash-Based-Merge) |

## Strategy Selection Decision Tree

:::mermaid
graph TD
    A[Analyze Table] --> B{CDC Enabled?}
    B -->|Yes| C[Use CDC Strategy]
    B -->|No| D{Change Tracking Enabled?}
    D -->|Yes| E[Use CT Strategy]
    D -->|No| F{Has Watermark Column?}
    F -->|Yes - Identity| G[Use Watermark Strategy - Identity]
    F -->|Yes - DateTime| H[Use Watermark Strategy - DateTime]
    F -->|Yes - RowVersion| I[Use Watermark Strategy - RowVersion]
    F -->|No| J{use_hashing Enabled?}
    J -->|Yes + Has PK| K[Use Hash-Based Merge]
    J -->|No or No PK| L[Use Full Extract]
:::

## Strategy Comparison

### Capabilities Matrix

| Capability | CDC | CT | Watermark | Full | Hash-Merge |
|------------|-----|----|-----------| -----|------------|
| **Incremental** | âœ… | âœ… | âœ… | âŒ | âŒ (Full scan) |
| **Track Deletes** | âœ… | âœ… | âŒ | âŒ | âœ… (via absence) |
| **Track Updates** | âœ… | âœ… | âŒ (append only) | âŒ | âœ… (via hash) |
| **Column-Level Changes** | âœ… (__$update_mask) | âŒ | âŒ | âŒ | âŒ |
| **Guaranteed Order** | âœ… (LSN) | âœ… (Version) | âœ… (Column value) | âŒ | âŒ |
| **Requires PK** | âŒ | âœ… | âŒ | âŒ | âœ… |
| **Requires Setup** | âœ… (DBA) | âœ… (DBA) | âŒ | âŒ | âŒ |

### Performance Comparison (10M row table, 1K rows changed)

| Strategy | Rows Scanned | Network Transfer | Delta Transactions | Total Time |
|----------|--------------|------------------|-------------------|------------|
| **CDC** | 1K | 1K | 2 (delete + insert) | 2 seconds |
| **Change Tracking** | 1K | 1K | 2 (delete + insert) | 3 seconds |
| **Watermark** | 1K | 1K | 1 (append) | 3 seconds |
| **Full Extract** | 10M | 10M | 1 (replace) | 200 seconds |
| **Hash-Based Merge** | 10M | 10M (with hash) | ~20 (delete + insert per batch) | 350 seconds |

## Strategy Workflow

### Metadata Phase (Recommendation)

:::mermaid
sequenceDiagram
    participant Advisor as ExtractionAdvisor
    participant Conn as Connector
    participant DB as MSSQL
    
    Advisor->>Conn: Check CDC enabled
    Conn->>DB: Query cdc.change_tables
    DB-->>Conn: Result (capture_instance or empty)
    Conn-->>Advisor: CDC status
    
    alt CDC Enabled
        Advisor->>Advisor: Recommend ExtractionStrategy::Cdc
    else CDC Not Enabled
        Advisor->>Conn: Check CT enabled
        Conn->>DB: Query sys.change_tracking_tables
        DB-->>Conn: Result (enabled or not)
        Conn-->>Advisor: CT status
        
        alt CT Enabled
            Advisor->>Advisor: Recommend ExtractionStrategy::ChangeTracking
        else CT Not Enabled
            Advisor->>Advisor: Check for watermark columns (Identity/DateTime/RowVersion)
            
            alt Watermark Found
                Advisor->>Advisor: Recommend ExtractionStrategy::Watermark
            else No Watermark
                Advisor->>Advisor: Recommend ExtractionStrategy::FullExtract
            end
        end
    end
:::

### Extraction Phase (Execution)

:::mermaid
sequenceDiagram
    participant DataExt as DataExtractor
    participant Catalog
    participant Conn as Connector
    participant Writer
    
    DataExt->>Catalog: Load CatalogEntry
    Catalog-->>DataExt: Entry with strategy
    
    DataExt->>DataExt: Match strategy type
    
    alt CDC
        DataExt->>Conn: Query cdc.fn_cdc_get_all_changes_...
    else Change Tracking
        DataExt->>Conn: Query CHANGETABLE(CHANGES ...)
    else Watermark
        DataExt->>Conn: Query WHERE watermark_col > last_value
    else Full Extract
        DataExt->>Conn: Query SELECT * FROM table
    end
    
    Conn-->>DataExt: Stream batches
    
    loop For each batch
        DataExt->>Writer: write_batch()
        Writer-->>DataExt: Success
    end
    
    DataExt->>Catalog: Update extraction_state
:::

## Strategy State Management

### Persisted State Structure

```rust
#[derive(Serialize, Deserialize)]
pub enum StrategyState {
    Cdc { last_lsn: String },
    ChangeTracking { last_version: i64 },
    Watermark { last_value: serde_json::Value },
    FullExtract { completed: bool },
}

pub struct ExtractionState {
    pub schema: String,
    pub table: String,
    pub last_extraction: DateTime<Utc>,
    pub strategy_state: StrategyState,
}
```

**Storage**: Embedded in `CatalogEntry.extraction_state`, persisted to `catalog/entries.json`

### State Transition Rules

| Current State | Trigger | New State |
|---------------|---------|-----------|
| None | First extraction (CDC/CT table) | Full Extract â†’ Then CDC/CT |
| None | First extraction (Watermark table) | Watermark with last_value |
| None | First extraction (No incremental) | FullExtract{ completed: true } |
| CDC/CT/Watermark | Successful incremental | Update last_lsn/last_version/last_value |
| Any | force_full=true | Full Extract (preserve state for next run) |
| Any | Reset state command | None â†’ Triggers full then incremental |

## Strategy Override Patterns

### User Configuration Override

Users can override the advisory strategy by editing `catalog/entries.json`:

```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "strategy": { "Watermark": { "column": "ModifiedDate", "watermark_type": "DateTime" } },
  "watermark_column": "ModifiedDate"
}
```

### Force Full Extract (CLI)

```bash
# Ignores incremental state, does full extract
sql-extractor extract --force-full --tables "SalesLT.Customer"
```

### Enable Hash-Based Merge (Web UI or JSON)

```json
{
  "use_hashing": true,
  "primary_key_columns": ["CustomerID"]
}
```

## Common Agent Tasks

| Task | Method | Documentation |
|------|--------|---------------|
| **Recommend strategy** | `ExtractionAdvisor::advise_table()` | [/Components/Extraction-Advisor](/Components/Extraction-Advisor) |
| **Execute CDC extraction** | `DataExtractor::extract_cdc()` | [/Strategies/CDC-Extraction](/Strategies/CDC-Extraction) |
| **Execute CT extraction** | `DataExtractor::extract_change_tracking()` | [/Strategies/Change-Tracking](/Strategies/Change-Tracking) |
| **Execute watermark extraction** | `DataExtractor::extract_watermark()` | [/Strategies/Watermark-Extraction](/Strategies/Watermark-Extraction) |
| **Execute full extraction** | `DataExtractor::extract_full()` | [/Strategies/Full-Extract](/Strategies/Full-Extract) |
| **Execute hash-based merge** | `DataExtractor::extract_full_with_hash_merge()` | [/Strategies/Hash-Based-Merge](/Strategies/Hash-Based-Merge) |
| **Reset extraction state** | `Catalog::reset_extraction_state()` | [/Components/Catalog](/Components/Catalog) |

## Related Documentation

- [/Components/Extraction-Advisor](/Components/Extraction-Advisor) - Strategy recommendation engine
- [/Components/Data-Extractor](/Components/Data-Extractor) - Strategy execution
- [/Components/Catalog](/Components/Catalog) - Strategy configuration storage
- [/Architecture/Data-Flow](/Architecture/Data-Flow) - Data flow patterns
