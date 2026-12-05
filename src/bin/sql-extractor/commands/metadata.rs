use anyhow::Result;
use comfy_table::{Cell, Table};
use rust_sql_extractor::MetadataExtractor;
use rust_sql_extractor::writers::{JsonLinesWriter, Writer};
use std::path::Path;
use tokio::fs;
use tracing::info;

use crate::connector_factory::{ConnectorKind, create_connector};

/// Run the metadata command
pub async fn run(
    connection: &str,
    connector_kind: ConnectorKind,
    adbc_driver: Option<&str>,
    format: &str,
    output_dir: &str,
) -> Result<()> {
    info!("Connecting to database...");
    let connector = create_connector(connection, connector_kind, adbc_driver)?;

    let extractor = MetadataExtractor::new(connector.as_ref());

    match format {
        "json" => {
            if output_dir.contains("://") {
                anyhow::bail!("Remote URIs are not supported for metadata JSON export");
            }
            run_json(&extractor, output_dir).await
        }
        _ => run_table(&extractor).await,
    }
}

async fn run_table(extractor: &MetadataExtractor<'_>) -> Result<()> {
    // Use internal collector to gather metadata for display
    let mut collector = MetadataCollector::new();

    info!("Extracting database metadata...");
    extractor.extract_database_metadata(&mut collector).await?;

    info!("Extracting table metadata...");
    extractor.extract_table_metadata(&mut collector).await?;

    info!("Extracting column metadata...");
    extractor.extract_column_metadata(&mut collector).await?;

    info!("Extracting primary keys...");
    extractor.extract_primary_keys(&mut collector).await?;

    info!("Extracting CDC status...");
    extractor.extract_cdc_status(&mut collector).await?;

    info!("Extracting Change Tracking status...");
    extractor
        .extract_change_tracking_status(&mut collector)
        .await?;

    // Display results
    println!("\n=== Databases ===");
    display_batches(&collector.batches, "database");

    println!("\n=== Tables ===");
    display_batches(&collector.batches, "table");

    println!("\n=== Columns ===");
    display_batches(&collector.batches, "column");

    println!("\n=== Primary Keys ===");
    display_batches(&collector.batches, "primary_key");

    println!("\n=== CDC Status ===");
    display_batches(&collector.batches, "cdc_status");

    println!("\n=== Change Tracking ===");
    display_batches(&collector.batches, "change_tracking");

    Ok(())
}

async fn run_json(extractor: &MetadataExtractor<'_>, output_dir: &str) -> Result<()> {
    let out_path = Path::new(output_dir);
    fs::create_dir_all(&out_path).await?;

    // Extract each metadata type to separate JSONL files
    let db_file = out_path.join("databases.jsonl");
    let mut db_writer = JsonLinesWriter::new(&db_file);
    info!("Extracting database metadata to {:?}...", db_file);
    extractor.extract_database_metadata(&mut db_writer).await?;
    db_writer.finish().await?;

    let table_file = out_path.join("tables.jsonl");
    let mut table_writer = JsonLinesWriter::new(&table_file);
    info!("Extracting table metadata to {:?}...", table_file);
    extractor.extract_table_metadata(&mut table_writer).await?;
    table_writer.finish().await?;

    let column_file = out_path.join("columns.jsonl");
    let mut column_writer = JsonLinesWriter::new(&column_file);
    info!("Extracting column metadata to {:?}...", column_file);
    extractor
        .extract_column_metadata(&mut column_writer)
        .await?;
    column_writer.finish().await?;

    let pk_file = out_path.join("primary_keys.jsonl");
    let mut pk_writer = JsonLinesWriter::new(&pk_file);
    info!("Extracting primary keys to {:?}...", pk_file);
    extractor.extract_primary_keys(&mut pk_writer).await?;
    pk_writer.finish().await?;

    let fk_file = out_path.join("foreign_keys.jsonl");
    let mut fk_writer = JsonLinesWriter::new(&fk_file);
    info!("Extracting foreign keys to {:?}...", fk_file);
    extractor.extract_foreign_keys(&mut fk_writer).await?;
    fk_writer.finish().await?;

    let idx_file = out_path.join("indexes.jsonl");
    let mut idx_writer = JsonLinesWriter::new(&idx_file);
    info!("Extracting indexes to {:?}...", idx_file);
    extractor.extract_indexes(&mut idx_writer).await?;
    idx_writer.finish().await?;

    let cdc_file = out_path.join("cdc_status.jsonl");
    let mut cdc_writer = JsonLinesWriter::new(&cdc_file);
    info!("Extracting CDC status to {:?}...", cdc_file);
    extractor.extract_cdc_status(&mut cdc_writer).await?;
    cdc_writer.finish().await?;

    let ct_file = out_path.join("change_tracking.jsonl");
    let mut ct_writer = JsonLinesWriter::new(&ct_file);
    info!("Extracting Change Tracking status to {:?}...", ct_file);
    extractor
        .extract_change_tracking_status(&mut ct_writer)
        .await?;
    ct_writer.finish().await?;

    println!("Metadata exported to: {}", output_dir);
    Ok(())
}

fn display_batches(batches: &[rust_sql_extractor::ExtractedBatch], filter_table: &str) {
    for batch in batches {
        if !batch.table.contains(filter_table) {
            continue;
        }
        if batch.rows.is_empty() {
            println!("  (no data)");
            continue;
        }

        let mut table = Table::new();

        // Get headers from first row
        if let Some(first_row) = batch.rows.first() {
            let col_names = first_row.columns();
            let headers: Vec<Cell> = col_names.iter().map(Cell::new).collect();
            table.set_header(headers);

            for row in &batch.rows {
                let cells: Vec<Cell> = col_names
                    .iter()
                    .map(|k| {
                        let val = row
                            .get(k)
                            .unwrap_or(&rust_sql_extractor::types::CellValue::Null);
                        Cell::new(val.to_string())
                    })
                    .collect();
                table.add_row(cells);
            }
        }

        println!("{table}");
    }
}

/// Internal writer that collects batches in memory for display
struct MetadataCollector {
    batches: Vec<rust_sql_extractor::ExtractedBatch>,
}

impl MetadataCollector {
    fn new() -> Self {
        Self {
            batches: Vec::new(),
        }
    }
}

#[async_trait::async_trait]
impl rust_sql_extractor::writers::Writer for MetadataCollector {
    async fn write_batch(&mut self, batch: &rust_sql_extractor::ExtractedBatch) -> Result<()> {
        self.batches.push(batch.clone());
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}
