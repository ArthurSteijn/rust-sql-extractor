use anyhow::Result;
use comfy_table::{Cell, Table};
use rust_sql_extractor::extraction_advisor::ExtractionStrategy;
use rust_sql_extractor::{Catalog, ExtractionAdvisor};
use std::path::Path;
use tracing::info;

use crate::connector_factory::{ConnectorKind, create_connector};

/// Run the advise command
pub async fn run(
    connection: &str,
    connector_kind: ConnectorKind,
    adbc_driver: Option<&str>,
    filter: Option<&str>,
    catalog_dir: &Path,
) -> Result<()> {
    info!("Connecting to database...");
    let connector = create_connector(connection, connector_kind, adbc_driver)?;

    let advisor = ExtractionAdvisor::new(connector.as_ref());

    info!("Analyzing tables for extraction recommendations...");
    let mut advices = advisor.advise_all_tables().await?;

    // Apply filter if provided
    if let Some(pattern) = filter {
        let pattern = pattern.replace('%', "");
        advices.retain(|a| {
            let full_name = format!("{}.{}", a.schema, a.table);
            full_name.contains(&pattern)
        });
    }

    if advices.is_empty() {
        println!("No tables found matching the filter.");
        return Ok(());
    }

    // Display recommendations
    let mut table = Table::new();
    table.set_header(vec![
        Cell::new("Schema"),
        Cell::new("Table"),
        Cell::new("Strategy"),
        Cell::new("Details"),
        Cell::new("Recommendation"),
    ]);

    for advice in &advices {
        let (strategy_name, details) = match &advice.strategy {
            ExtractionStrategy::Cdc { capture_instance } => {
                ("CDC".to_string(), format!("capture: {}", capture_instance))
            }
            ExtractionStrategy::ChangeTracking { min_valid_version } => (
                "Change Tracking".to_string(),
                format!("min_version: {}", min_valid_version),
            ),
            ExtractionStrategy::Watermark {
                column,
                watermark_type,
            } => (
                "Watermark".to_string(),
                format!("{}: {:?}", column, watermark_type),
            ),
            ExtractionStrategy::FullExtract => ("Full Extract".to_string(), "-".to_string()),
        };

        table.add_row(vec![
            Cell::new(&advice.schema),
            Cell::new(&advice.table),
            Cell::new(strategy_name),
            Cell::new(details),
            Cell::new(&advice.recommendation_summary),
        ]);
    }

    println!("{table}");
    println!("\nTotal tables: {}", advices.len());

    // Save to catalog
    let mut catalog = Catalog::load(catalog_dir)
        .await
        .unwrap_or_else(|_| Catalog::new(catalog_dir));
    catalog.refresh(connector.as_ref()).await?;
    catalog.save().await?;

    println!("Catalog saved to: {}", catalog_dir.display());

    Ok(())
}
