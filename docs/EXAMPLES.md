# rust-sql-extractor — Usage Examples

## Basic Data Extraction

```rust
use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
use rust_sql_extractor::connectors::Connector;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    use futures::StreamExt;
    
    let conn = TiberiusConnector::from_env()
        .ok_or(anyhow::anyhow!("MSSQL_CONN not set"))?;
    
    // Discover schema
    let schema = conn.discover_schema("dbo.Users").await?;
    println!("Schema: {:?}", schema);
    
    // Extract data in batches
    let mut stream = conn.extract_table_batches("dbo.Users", 1000);
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        println!("Batch {}: {} rows", batch.metadata.batch_id, batch.rows.len());
    }
    
    Ok(())
}
```

## Metadata Extraction

```rust
use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
use rust_sql_extractor::metadata_extractor::MetadataExtractor;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let conn = TiberiusConnector::from_env()
        .ok_or(anyhow::anyhow!("MSSQL_CONN not set"))?;
    
    let extractor = MetadataExtractor::new(conn);
    
    // Extract full metadata for a table
    let metadata = extractor.extract_table_metadata("SalesLT", "Customer").await?;
    
    println!("Table: {}.{}", metadata.schema, metadata.name);
    println!("Columns: {:?}", metadata.columns);
    println!("Primary Keys: {:?}", metadata.primary_keys);
    println!("CDC Enabled: {}", metadata.cdc_enabled);
    
    Ok(())
}
```

## Extraction Advisor

```rust
use rust_sql_extractor::extraction_advisor::ExtractionAdvisor;

// After collecting metadata...
let advisor = ExtractionAdvisor::new();
let advice = advisor.recommend(&table_metadata);

match advice.strategy {
    ExtractionStrategy::CDC => println!("Use CDC for incremental extraction"),
    ExtractionStrategy::ChangeTracking => println!("Use Change Tracking"),
    ExtractionStrategy::Watermark => println!("Use watermark column: {:?}", advice.watermark_column),
    ExtractionStrategy::Full => println!("Full extraction required"),
}
```

## Writing to Delta Lake

```rust
use rust_sql_extractor::writers::delta_writer::DeltaWriter;
use rust_sql_extractor::writers::Writer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let writer = DeltaWriter::new("./output/my_table")?;
    
    // Write extracted batches
    for batch in batches {
        writer.write_batch(&batch).await?;
    }
    
    writer.finalize().await?;
    Ok(())
}
```
