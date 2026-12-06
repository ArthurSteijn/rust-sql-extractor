//! `tables` command — list catalog tables (optionally per schedule tag) so
//! external orchestrators such as Airflow can generate DAGs / mapped tasks
//! from catalog metadata without connecting to the source database.

use anyhow::{Result, bail};
use rust_sql_extractor::Catalog;
use serde::Serialize;
use std::path::Path;

#[derive(Debug, Serialize)]
pub struct TableListing {
    pub table: String,
    pub schema: String,
    pub name: String,
    pub schedule: Option<String>,
    pub priority: i32,
    pub enabled: bool,
    pub strategy: String,
}

/// Build the listing (pure, for tests).
pub fn build_listing(
    catalog: &Catalog,
    schedule: Option<&str>,
    include_disabled: bool,
) -> Vec<TableListing> {
    let mut entries: Vec<_> = catalog
        .entries()
        .iter()
        .filter(|e| include_disabled || e.enabled)
        .filter(|e| match schedule {
            Some(s) => e
                .schedule
                .as_deref()
                .is_some_and(|t| t.eq_ignore_ascii_case(s)),
            None => true,
        })
        .collect();
    entries.sort_by_key(|e| std::cmp::Reverse(e.priority));
    entries
        .into_iter()
        .map(|e| TableListing {
            table: e.full_name(),
            schema: e.schema.clone(),
            name: e.table.clone(),
            schedule: e.schedule.clone(),
            priority: e.priority,
            enabled: e.enabled,
            strategy: match &e.strategy {
                rust_sql_extractor::ExtractionStrategy::Cdc { .. } => "Cdc",
                rust_sql_extractor::ExtractionStrategy::ChangeTracking { .. } => "ChangeTracking",
                rust_sql_extractor::ExtractionStrategy::Watermark { .. } => "Watermark",
                rust_sql_extractor::ExtractionStrategy::FullExtract => "FullExtract",
            }
            .to_string(),
        })
        .collect()
}

pub async fn run(
    catalog_dir: &Path,
    schedule: Option<&str>,
    format: &str,
    include_disabled: bool,
    list_schedules: bool,
) -> Result<()> {
    let catalog = Catalog::load(catalog_dir).await?;

    if list_schedules {
        let tags = catalog.schedules();
        match format {
            "json" => println!("{}", serde_json::to_string(&tags)?),
            "text" => tags.iter().for_each(|t| println!("{t}")),
            other => bail!("Unknown format: {other}. Use: json, text"),
        }
        return Ok(());
    }

    let listing = build_listing(&catalog, schedule, include_disabled);
    match format {
        "json" => println!("{}", serde_json::to_string(&listing)?),
        "text" => listing.iter().for_each(|t| println!("{}", t.table)),
        other => bail!("Unknown format: {other}. Use: json, text"),
    }
    Ok(())
}
