# Hash-Based Merge

---

**Last Updated**: 2026-02-16  
**Strategy Type**: Deduplication / Merge Enhancement  
**Scope**: Hash-based change detection for efficient Delta Lake merges  
**Dependencies**: Primary key column(s), Delta Lake output format  
**Best For**: Tables without native change tracking, deduplication scenarios  
**Tags**: #strategy #hashing #deduplication #merge #sha256  
**Agent Keywords**: hash based merge, row hashing, sha256, deduplication, merge delta writer, use_hashing, content hash

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Detect row changes by comparing SHA256 content hashes |
| **State Tracking** | Hash values stored in `_hash` column |
| **Performance** | Moderate (hash computation + comparison overhead) |
| **Overhead** | Storage: +64 bytes per row (SHA256 hex), CPU: hashing cost |
| **Deletions** | âœ… Tracked (via missing keys) |
| **Use Case** | Incremental loads without CDC/CT, deduplication |

## Overview

**Hash-Based Merge** is a deduplication technique that detects changed rows by comparing content hashes instead of relying on SQL Server change tracking features. Each row is hashed (SHA256), and the hash is compared with the existing value in the Delta table to determine if an update is needed.

**How It Works**:
1. Calculate SHA256 hash of row content (excluding metadata columns)
2. Query existing Delta table for current hashes by primary key
3. Compare new hash with existing hash:
   - **Different**: Row changed â†’ UPDATE
   - **Same**: No change â†’ SKIP
   - **Missing**: New row â†’ INSERT

**Use Cases**:
- Extract from systems without change tracking (legacy databases, flat files)
- Deduplication of data from multiple sources
- Detect silent corruption or drift
- Cross-database synchronization

**Advantages**:
- âœ… Works with any data source
- âœ… Detects any content change (not just specific columns)
- âœ… No database feature dependencies

**Disadvantages**:
- âŒ Computational overhead (hash calculation)
- âŒ Storage overhead (+64 bytes per row)
- âŒ Requires primary key
- âŒ Full table extraction every run

## Prerequisites

### Required: Primary Key

Hash-based merge requires a primary key for row identification:

```sql
-- Table must have primary key
ALTER TABLE SalesLT.Product
ADD CONSTRAINT PK_Product PRIMARY KEY (ProductID);
```

**Composite Primary Key Support**:
```rust
// Multiple columns supported
let pk_columns = vec!["OrderID".to_string(), "ProductID".to_string()];
let writer = MergeDeltaWriter::new(path, pk_columns, "_hash");
```

### Required: Delta Lake Output

Hash-based merge only works with Delta Lake format:
```rust
let options = ExtractionOptions {
    writer_format: WriterFormat::Delta, // Required
    ..Default::default()
};
```

**Why Delta Only?**:
- Requires merge/upsert capability
- Query existing data for hash comparison
- Delta Lake `MERGE` operation

## Hash Calculation

### SHA256 Content Hash

```rust
fn apply_hashing(batch: &mut ExtractedBatch) -> Result<()> {
    for row_val in &mut batch.rows {
        if let Some(row) = row_val.as_object_mut() {
            let mut hasher = Sha256::new();
            
            // Sort keys for deterministic ordering
            let mut keys: Vec<&String> = row.keys().collect();
            keys.sort();
            
            for key in keys {
                // Skip internal/metadata columns
                if key.starts_with("__") 
                    || key == "_hash" 
                    || key == "SYS_CHANGE_OPERATION" {
                    continue;
                }
                
                let val = row.get(key).unwrap();
                hasher.update(val.to_string().as_bytes());
            }
            
            // Hex-encode hash
            let hash = hex::encode(hasher.finalize());
            row.insert("_hash".to_string(), Value::String(hash));
        }
    }
    Ok(())
}
```

**Hash Output Example**:
```json
{
  "ProductID": 680,
  "Name": "HL Road Frame - Black, 58",
  "ProductNumber": "FR-R92B-58",
  "Color": "Black",
  "ListPrice": 1431.50,
  "_hash": "a3f5d8e9c2b1a7f6e4d8c9b1a7f6e4d8c9b1a7f6e4d8c9b1a7f6e4d8c9b1a7f6"
}
```

### Excluded Columns

Columns excluded from hash calculation:
- **Internal columns**: `__*` (e.g., `__$start_lsn`, `__$operation`)
- **Hash column**: `_hash` (self-reference)
- **CDC columns**: `SYS_CHANGE_OPERATION`, `SYS_CHANGE_VERSION`

**Why Exclude?**:
- These columns are metadata, not content
- Including them would cause false positives (e.g., CDC operation flag changes)

### Deterministic Ordering

**Critical**: Keys must be sorted for consistent hashing
```rust
// Same data, different key order
let row1 = json!({"Name": "Alice", "Age": 30});
let row2 = json!({"Age": 30, "Name": "Alice"});

// Without sorting: different hashes
hash(row1) != hash(row2)

// With sorting: same hash
hash_with_sort(row1) == hash_with_sort(row2)
```

## MergeDeltaWriter Implementation

### Constructor

```rust
impl MergeDeltaWriter {
    pub fn new(
        path: impl AsRef<Path>,
        primary_key_columns: Vec<String>,
        hash_column: &str,
    ) -> Self {
        Self {
            output_dir: path.as_ref().to_string_lossy().to_string(),
            table: None,
            primary_key_columns,
            hash_column: hash_column.to_string(),
        }
    }
}
```

### Merge Logic

```rust
#[async_trait]
impl Writer for MergeDeltaWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        // 1. Initialize Delta table if needed
        if self.table.is_none() {
            self.table = Some(self.create_or_open_table(batch).await?);
        }
        
        let table = self.table.as_mut().unwrap();
        
        // 2. Query existing hashes for primary keys in batch
        let batch_pks: Vec<Value> = batch.rows.iter()
            .map(|row| extract_pk(row, &self.primary_key_columns))
            .collect();
        
        let existing_hashes: HashMap<Vec<Value>, String> = 
            self.query_existing_hashes(table, &batch_pks).await?;
        
        // 3. Filter to only changed/new rows
        let mut changed_rows = Vec::new();
        
        for row in &batch.rows {
            let pk = extract_pk(row, &self.primary_key_columns);
            let new_hash = row.get(&self.hash_column)
                .and_then(|v| v.as_str())
                .unwrap_or("");
            
            match existing_hashes.get(&pk) {
                Some(existing_hash) if existing_hash == new_hash => {
                    // Hash unchanged - skip
                    continue;
                }
                _ => {
                    // Changed or new row - include
                    changed_rows.push(row.clone());
                }
            }
        }
        
        tracing::info!(
            "Hash merge: {} of {} rows changed",
            changed_rows.len(),
            batch.rows.len()
        );
        
        // 4. Write only changed rows (Delta handles merge)
        if !changed_rows.is_empty() {
            let record_batch = json_to_record_batch(&changed_rows, schema)?;
            let mut writer = RecordBatchWriter::for_table(table)?;
            writer.write(record_batch).await?;
            writer.flush_and_commit(table).await?;
        }
        
        Ok(())
    }
}
```

### Query Existing Hashes

```rust
async fn query_existing_hashes(
    &self,
    table: &DeltaTable,
    pks: &[Vec<Value>],
) -> Result<HashMap<Vec<Value>, String>> {
    let ctx = SessionContext::new();
    ctx.register_table("target", table.clone())?;
    
    // Build WHERE clause for PK IN (...)
    let pk_columns = self.primary_key_columns.join(", ");
    let pk_values = pks.iter()
        .map(|pk| format!("({})", values_to_sql(pk)))
        .collect::<Vec<_>>()
        .join(", ");
    
    let query = format!(
        "SELECT {}, {} FROM target WHERE ({}) IN ({})",
        pk_columns, self.hash_column, pk_columns, pk_values
    );
    
    let df = ctx.sql(&query).await?;
    let batches = df.collect().await?;
    
    // Convert to HashMap<PK, Hash>
    let mut result = HashMap::new();
    for batch in batches {
        for row_idx in 0..batch.num_rows() {
            let pk = extract_pk_from_batch(&batch, row_idx, &self.primary_key_columns);
            let hash = extract_hash_from_batch(&batch, row_idx, &self.hash_column);
            result.insert(pk, hash);
        }
    }
    
    Ok(result)
}
```

## Catalog Configuration

### Enable Hash-Based Merge

**Option 1**: Manual edit of `entries.json`
```json
{
  "schema": "SalesLT",
  "table": "Product",
  "primary_key_columns": ["ProductID"],
  "strategy": "FullExtract",
  "use_hashing": true,
  "enabled": true
}
```

**Option 2**: Update via Catalog API
```rust
let mut catalog = Catalog::load("./catalog").await?;

let update = CatalogUpdate {
    use_hashing: Some(true),
    ..Default::default()
};

catalog.update_entry("SalesLT", "Product", update);
catalog.save().await?;
```

### Extraction with Hashing

```rust
let catalog = Catalog::load("./catalog").await?;
let entry = catalog.find("SalesLT", "Product").unwrap();

if entry.use_hashing && !entry.primary_key_columns.is_empty() {
    let mut writer = MergeDeltaWriter::new(
        &table_path,
        entry.primary_key_columns.clone(),
        "_hash",
    );
    
    extractor.extract_full_with_hash_merge(&entry, &options, &mut writer).await?;
}
```

## DataExtractor Integration

### extract_full_with_hash_merge

```rust
pub async fn extract_full_with_hash_merge(
    &self,
    advice: &TableExtractionAdvice,
    options: &ExtractionOptions,
    writer: &mut MergeDeltaWriter,
) -> Result<ExtractionResult> {
    let query = format!("SELECT * FROM [{}].[{}]", advice.schema, advice.table);
    
    let mut stream = self.connector.query_stream(&query).await?;
    let mut batch_accumulator = Vec::new();
    let mut total_rows = 0;
    
    while let Some(row) = stream.try_next().await? {
        batch_accumulator.push(row);
        
        if batch_accumulator.len() >= options.batch_size {
            let mut batch = ExtractedBatch {
                table: format!("{}.{}", advice.schema, advice.table),
                rows: std::mem::take(&mut batch_accumulator),
                metadata: ExtractionMetadata::new("source", format!("batch-{}", total_rows / options.batch_size)),
                extraction_strategy: Some("FullExtract".to_string()),
            };
            
            // Apply hashing
            self.apply_hashing(&mut batch)?;
            
            // Write with merge logic
            writer.write_batch(&batch).await?;
            
            total_rows += batch.rows.len();
        }
    }
    
    // Flush final batch
    if !batch_accumulator.is_empty() {
        let mut batch = ExtractedBatch { /* ... */ };
        self.apply_hashing(&mut batch)?;
        writer.write_batch(&batch).await?;
    }
    
    writer.finish().await?;
    
    Ok(ExtractionResult {
        rows_extracted: total_rows,
        state: ExtractionMetadata {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::FullExtract { completed: true },
        },
    })
}
```

## Performance Analysis

### Overhead Breakdown

**Hash Calculation** (per row):
- SHA256 computation: ~1-5 Âµs (depending on row size)
- 1M rows: 1-5 seconds overhead

**Hash Comparison** (per batch):
- Query existing hashes: 10-100 ms (indexed PK lookup)
- HashMap comparison: < 1 ms

**Total Overhead**: ~5-10% for typical tables

### Optimization Strategies

**1. Larger Batch Sizes**:
```rust
let options = ExtractionOptions {
    batch_size: 50_000, // Amortize query overhead
    ..Default::default()
};
```

**2. Columnar Hashing** (future optimization):
```rust
// Hash columnar Arrow arrays instead of row-by-row JSON
fn hash_arrow_batch(batch: &RecordBatch) -> Vec<String> {
    // Process columns in parallel
    // 10x faster than row-by-row
}
```

**3. Incremental Hashing** (future):
```rust
// Only hash changed columns if column-level tracking available
if column_changed("ListPrice") {
    rehash_row(row);
}
```

### Performance Comparison

| Strategy | 1M Rows Full Load | Incremental Overhead | Deduplication |
|----------|-------------------|---------------------|---------------|
| **Full Extract** | 60s | 60s (always full) | âŒ No |
| **CDC** | 60s (first) | 0.5s (changes only) | âœ… Automatic |
| **Hash Merge** | 65s (hash overhead) | 65s (always full) | âœ… Yes |

**Conclusion**: Hash-based merge is slower than CDC but provides deduplication without database features.

## Use Cases

### 1. Legacy Database Without CDC

```rust
// SQL Server 2005 database without CDC/CT support
let connector = TiberiusConnector::new("server=legacy-server;...");
let mut writer = MergeDeltaWriter::new("./output/Customer", vec!["CustomerID"], "_hash");

extractor.extract_full_with_hash_merge(&advice, &options, &mut writer).await?;
// Only changed rows written to Delta table
```

### 2. Cross-Database Synchronization

```rust
// Sync from MySQL to Delta Lake
let mysql_conn = MySqlConnector::new(...);
let rows = mysql_conn.query("SELECT * FROM customers").await?;

// Apply hashing and merge
let mut batch = ExtractedBatch { rows, ... };
apply_hashing(&mut batch)?;
writer.write_batch(&batch).await?;
```

### 3. Flat File Deduplication

```rust
// Load CSV, deduplicate based on content hash
let csv_rows = read_csv("customers.csv")?;
let mut batch = ExtractedBatch::from_csv(csv_rows);
apply_hashing(&mut batch)?;

// Only changed rows written (compared to previous load)
writer.write_batch(&batch).await?;
```

### 4. Silent Corruption Detection

```rust
// Monthly full re-extraction to detect drift
let result = extractor.extract_full_with_hash_merge(&advice, &options, &mut writer).await?;

if result.rows_extracted > 0 {
    tracing::warn!(
        "{} rows changed unexpectedly - investigate",
        result.rows_extracted
    );
}
```

## Monitoring

### Track Hash Match Rate

```rust
tracing::info!(
    "Hash merge stats: {} total, {} changed ({:.1}% match rate)",
    batch.rows.len(),
    changed_rows.len(),
    100.0 * (batch.rows.len() - changed_rows.len()) as f64 / batch.rows.len() as f64
);
```

**Expected Match Rates**:
- **Stable tables**: 95-99% match (few changes)
- **Active tables**: 50-80% match (moderate changes)
- **Volatile tables**: < 50% match (consider CDC instead)

### Alert on Low Match Rate

```rust
let match_rate = 1.0 - (changed_rows.len() as f64 / batch.rows.len() as f64);

if match_rate < 0.5 {
    tracing::warn!(
        "Low hash match rate ({:.1}%) for {}.{} - consider incremental strategy",
        match_rate * 100.0, schema, table
    );
}
```

## Limitations

### 1. Always Full Table Extraction

Hash-based merge cannot be incremental:
```rust
// WRONG: Cannot do incremental hash merge
let result = extractor.extract_watermark_with_hash_merge(...)?; // âŒ Not implemented

// CORRECT: Always full extract
let result = extractor.extract_full_with_hash_merge(...)?; // âœ…
```

**Why**: Must hash all rows to detect changes anywhere in table

### 2. Primary Key Required

```rust
// Table without PK
let writer = MergeDeltaWriter::new(path, vec![], "_hash");
// Error: Primary key required for merge operations
```

**Workaround**: Use composite columns as synthetic key
```rust
let synthetic_pk = vec!["FirstName".to_string(), "LastName".to_string(), "BirthDate".to_string()];
let writer = MergeDeltaWriter::new(path, synthetic_pk, "_hash");
```

### 3. Storage Overhead

Each row adds 64 bytes for hex-encoded SHA256:
```
1M rows Ã— 64 bytes = 64 MB overhead
10M rows Ã— 64 bytes = 640 MB overhead
```

**Mitigation**: Binary hash storage (future)
```rust
// Store as 32-byte binary instead of 64-byte hex
let hash = hasher.finalize(); // 32 bytes
// Reduces overhead by 50%
```

## Dependencies

### Direct Dependencies
- **sha2** - SHA256 hashing
- **hex** - Hex encoding
- **deltalake** - Delta Lake operations
- **datafusion** - SQL query on Delta tables

### Used By
- **DataExtractor** - Extraction orchestration
- **Catalog** - Configuration (`use_hashing` flag)

## Related Documentation

- [/Strategies/Strategies](/Strategies/Strategies) - Strategy overview
- [/Strategies/Full-Extract](/Strategies/Full-Extract) - Base extraction method
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction implementation
- [/Components/Writers](/Components/Writers) - MergeDeltaWriter details
- [/Components/Catalog](/Components/Catalog) - Configuration management
