# Data Flow

---

**Last Updated**: 2026-02-16  
**Component Type**: Architecture Documentation  
**Scope**: Data flow patterns and sequences  
**Tags**: #data-flow #sequence #streaming #architecture  
**Agent Keywords**: data flow, sequence diagram, streaming, batching, state management

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Document how data flows through the system |
| **Key Patterns** | Streaming batches, async pagination, state persistence |
| **Data Sources** | MSSQL database via TiberiusConnector |
| **Data Sinks** | Delta Lake, CSV files, JSONL files |
| **Intermediate Storage** | Catalog JSON files, Run history JSON |

## Overview

Data flows through rust-sql-extractor in distinct phases: **Metadata Discovery** â†’ **Strategy Recommendation** â†’ **User Configuration** â†’ **Data Extraction** â†’ **Output Storage**. Each phase uses async streaming to minimize memory usage and enable backpressure.

## Complete Extraction Workflow

:::mermaid
graph TD
    A[User: sql-extractor metadata] -->|CLI Command| B[CLI Handler]
    B -->|Connect| C[TiberiusConnector]
    C -->|Query| D[MSSQL Database]
    D -->|Result Sets| C
    C -->|Streaming Batches| E[MetadataExtractor]
    E -->|Table/Column Info| F[ExtractionAdvisor]
    F -->|Check CDC/CT/Watermark| D
    F -->|TableExtractionAdvice| G[Catalog]
    G -->|Serialize| H[catalog/entries.json]
    
    I[User: Edit entries.json] -->|Enable/Disable Tables| H
    
    J[User: sql-extractor extract] -->|CLI Command| K[CLI Handler]
    K -->|Load| H
    H -->|Deserialize| G
    G -->|Enabled Entries| L[DataExtractor]
    L -->|Extract Strategy| M{Strategy Type}
    M -->|CDC| N[CDC Query]
    M -->|Change Tracking| O[CT Query]
    M -->|Watermark| P[Watermark Query]
    M -->|Full| Q[SELECT * Query]
    
    N & O & P & Q -->|Execute| C
    C -->|Streaming Batches| L
    L -->|Apply Hashing| L
    L -->|Write Batch| R[Writer: Delta/CSV/JSONL]
    R -->|Persist| S[Output Storage]
    L -->|Update State| G
    G -->|Save| H
    L -->|ExtractionResult| T[runs.json]
:::

## Metadata Extraction Flow

### Phase 1: Schema Discovery

:::mermaid
sequenceDiagram
    participant CLI
    participant Catalog
    participant Advisor
    participant MetaExtractor as MetadataExtractor
    participant Conn as Connector
    participant DB as MSSQL
    
    CLI->>Catalog: refresh(&connector)
    Catalog->>Advisor: advise_all_tables()
    
    Advisor->>Conn: query_batches("list_tables", "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES")
    Conn->>DB: Execute query
    DB-->>Conn: Result set (streaming)
    Conn-->>Advisor: BoxStream<ExtractedBatch>
    
    loop For each table
        Advisor->>MetaExtractor: get_columns(schema, table)
        MetaExtractor->>Conn: query_batches("SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE...")
        Conn->>DB: Execute query
        DB-->>Conn: Column metadata
        Conn-->>MetaExtractor: ExtractedBatch
        MetaExtractor-->>Advisor: Vec<ColumnEntry>
        
        Advisor->>Advisor: check_cdc(schema, table)
        Advisor->>Advisor: check_change_tracking(schema, table)
        Advisor->>Advisor: check_watermark(schema, table)
        Advisor->>Advisor: Determine strategy
    end
    
    Advisor-->>Catalog: Vec<TableExtractionAdvice>
    Catalog->>Catalog: Create/update CatalogEntry
    Catalog->>CLI: Save to entries.json
:::

**Key Points**:
- Single database connection for all queries
- Streaming results minimize memory usage
- Strategy selection is automatic but user-editable
- Catalog persists both metadata and recommendations

### Phase 2Row Count Enrichment

:::mermaid
sequenceDiagram
    participant Catalog
    participant Conn as Connector
    participant DB as MSSQL
    
    Catalog->>Conn: query_batches("SELECT object_id, SUM(rows) FROM sys.partitions GROUP BY object_id")
    Conn->>DB: Execute query
    DB-->>Conn: Row counts per table
    Conn-->>Catalog: ExtractedBatch
    Catalog->>Catalog: Match by object_id, update CatalogEntry.row_count
:::

## Data Extraction Flow

### Phase 1: Load Configuration

:::mermaid
sequenceDiagram
    participant CLI
    participant Catalog
    participant FS as File System
    
    CLI->>Catalog: load("./catalog")
    Catalog->>FS: Read entries.json
    FS-->>Catalog: JSON content
    Catalog->>Catalog: Deserialize Vec<CatalogEntry>
    Catalog-->>CLI: Catalog instance
    CLI->>Catalog: enabled_entries()
    Catalog-->>CLI: Filtered Vec<CatalogEntry> (enabled=true)
:::

### Phase 2: Strategy-Based Extraction

#### CDC Extraction

:::mermaid
sequenceDiagram
    participant DataExt as DataExtractor
    participant Conn as Connector
    participant DB as MSSQL (CDC)
    participant Writer as DeltaWriter/MergeDeltaWriter
    participant Delta as Delta Lake
    
    DataExt->>DataExt: Load previous LSN from extraction_state
    DataExt->>Conn: query_batches("SELECT sys.fn_cdc_get_max_lsn()")
    Conn->>DB: Get current max LSN
    DB-->>Conn: max_lsn
    Conn-->>DataExt: max_lsn
    
    DataExt->>Conn: query_batches("SELECT * FROM cdc.fn_cdc_get_all_changes_... WHERE __$start_lsn > prev_lsn")
    Conn->>DB: Execute CDC query
    DB-->>Conn: Changed rows (streaming)
    Conn-->>DataExt: BoxStream<ExtractedBatch>
    
    loop For each batch
        DataExt->>DataExt: apply_hashing() (if enabled)
        DataExt->>Writer: write_batch(batch)
        Writer->>Writer: Separate deletes/upserts by __$operation
        Writer->>Delta: delete(predicate) (batch deletes with IN clause)
        Writer->>Delta: insert(record_batch) (batch inserts)
        Delta-->>Writer: Success
        Writer-->>DataExt: Success
    end
    
    DataExt->>DataExt: Update extraction_state.last_lsn = max_lsn
    DataExt-->>CLI: ExtractionResult{ rows_extracted, state, query }
:::

**Key Optimizations**:
- Batch deletes use IN clause predicates (90% faster than row-by-row)
- Streaming prevents loading entire change set into memory
- LSN tracking enables resumable extraction

#### Full Extract with Hash-Based Merge

:::mermaid
sequenceDiagram
    participant DataExt as DataExtractor
    participant Conn as Connector
    participant DB as MSSQL
    participant Writer as MergeDeltaWriter
    participant Delta as Delta Lake
    
    DataExt->>Conn: extract_table_batches("SELECT * FROM table")
    Conn->>DB: Execute query
    DB-->>Conn: All rows (streaming)
    Conn-->>DataExt: BoxStream<ExtractedBatch>
    
    loop For each batch
        DataExt->>DataExt: apply_hashing(batch) - Add _hash column (SHA256)
        DataExt->>Delta: Load existing hashes for PK in batch
        Delta-->>DataExt: Existing rows with _hash
        
        DataExt->>DataExt: Compare hashes
        DataExt->>DataExt: Identify changed rows
        
        DataExt->>Writer: write_batch(changed_rows_only)
        Writer->>Delta: delete(WHERE id IN (...))
        Writer->>Delta: insert(changed_rows)
        Delta-->>Writer: Success
    end
    
    DataExt-->>CLI: ExtractionResult
:::

## State Management Flow

### Extraction State Persistence

:::mermaid
sequenceDiagram
    participant DataExt as DataExtractor
    participant Catalog
    participant Entry as CatalogEntry
    participant FS as File System
    
    DataExt->>DataExt: Extract table (CDC/CT/Watermark)
    DataExt->>DataExt: Build ExtractionState{ last_lsn/last_version/last_value }
    DataExt->>Entry: Update extraction_state field
    DataExt->>Entry: Update last_extracted timestamp
    DataExt->>Catalog: Update entry in catalog
    Catalog->>FS: Save entries.json
    FS-->>Catalog: Success
    Catalog-->>DataExt: Success
:::

**State Structure**:
```rust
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

### Run History Tracking

:::mermaid
sequenceDiagram
    participant CLI/UI
    participant DataExt as DataExtractor
    participant RunStore
    participant FS as File System
    
    CLI/UI->>DataExt: extract_from_catalog(entry)
    DataExt->>DataExt: Extract table
    DataExt-->>CLI/UI: ExtractionResult{ rows_extracted, state, query, duration }
    
    CLI/UI->>RunStore: Record run
    RunStore->>RunStore: Create ExtractionRun{ id, started_at, finished_at, tables: Vec<TableResult> }
    RunStore->>FS: Append to runs.json
    FS-->>RunStore: Success
:::

## Streaming Patterns

### Backpressure-Aware Streaming

```rust
// Producer: Connector generates batches from database
fn extract_table_batches(&self, table: &str, batch_size: usize) 
    -> BoxStream<'static, Result<ExtractedBatch>> 
{
    let stream = async_stream::try_stream! {
        let mut offset = 0;
        loop {
            let query = format!("SELECT * FROM {} ORDER BY id OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
                table, offset, batch_size);
            
            let rows = execute_query(&query).await?;
            if rows.is_empty() {
                break;
            }
            
            let batch = ExtractedBatch { table, rows, ... };
            yield batch; // Pause here until consumer requests next batch
            
            offset += batch_size;
        }
    };
    stream.boxed()
}

// Consumer: DataExtractor processes batches as available
let mut stream = connector.extract_table_batches("dbo.users", 10000);
while let Some(batch_res) = stream.next().await {
    let batch = batch_res?;
    writer.write_batch(&batch).await?; // Backpressure: blocks until write completes
}
```

**Benefits**:
- âœ… Constant memory usage regardless of table size
- âœ… Slow writers don't cause database connection timeout
- âœ… Early termination on error without fetching remaining rows

### Batch Size Trade-offs

| Batch Size | Memory Usage | Throughput | Transactions | Use Case |
|------------|--------------|------------|--------------|----------|
| 1,000 | Low | Moderate | High | Wide tables (100+ columns) |
| 10,000 (default) | Moderate | High | Moderate | Most tables |
| 100,000 | High | Highest | Low | Narrow tables, bulk loads |

## Scheduling Flow

### Cron-Based Recurring Extractions

:::mermaid
sequenceDiagram
    participant Scheduler as CronScheduler
    participant Store as ScheduleStore
    participant Catalog
    participant DataExt as DataExtractor
    
    Scheduler->>Scheduler: Timer tick (every minute)
    Scheduler->>Store: Check for due schedules
    Store-->>Scheduler: Enabled schedules where next_run_at <= now
    
    loop For each schedule
        Scheduler->>Catalog: Load catalog
        Catalog-->>Scheduler: Vec<CatalogEntry>
        Scheduler->>Scheduler: Filter by schedule.tables
        
        loop For each selected table
            Scheduler->>DataExt: extract_from_catalog(entry, options)
            DataExt-->>Scheduler: ExtractionResult
            Scheduler->>Scheduler: Append to run history
        end
        
        Scheduler->>Store: Update last_run_at, next_run_at
        Store->>Store: Save schedules.json
    end
:::

## Error Handling Flow

### Graceful Degradation

:::mermaid
graph TD
    A[Start Extraction] --> B{Connection OK?}
    B -->|No| C[Return Error with Context]
    B -->|Yes| D[Query Database]
    D --> E{Query Succeeded?}
    E -->|No| F[Log Query + Error]
    F --> G[Return ExtractionError]
    E -->|Yes| H[Stream Batch]
    H --> I{Write Succeeded?}
    I -->|No| J[Stop Streaming]
    J --> K[Return Error with Partial State]
    I -->|Yes| L{More Batches?}
    L -->|Yes| H
    L -->|No| M[Update State]
    M --> N[Save Catalog]
    N --> O[Return Success]
:::

**Error Context Example**:
```
Error: Failed to extract table SalesLT.Customer

Caused by:
    0: Failed to write batch 5 of 10
    1: Delta transaction failed
    2: Permission denied: cannot write to /output/SalesLT.Customer/_delta_log/
```

## Performance Metrics

### Typical Throughput (10,000 row batches)

| Operation | Throughput | Bottleneck |
|-----------|------------|------------|
| **Metadata Extraction** | 100 tables/sec | Database query latency |
| **Full Extract (MSSQL â†’ Delta)** | 50,000 rows/sec | Network + Parquet encoding |
| **CDC Extract** | 100,000 rows/sec | Minimal overhead (changes only) |
| **Hash-Based Merge** | 30,000 rows/sec | Hash computation + Delta delete |

## Related Documentation

- [/Architecture/Architecture](/Architecture/Architecture) - Overall system architecture
- [/Architecture/Connector-Pattern](/Architecture/Connector-Pattern) - Database abstraction
- [/Architecture/Writer-Pattern](/Architecture/Writer-Pattern) - Output abstraction
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction orchestration
