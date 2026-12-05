use anyhow::{Result, bail};
use futures::StreamExt;
use rust_sql_extractor::Catalog;
use rust_sql_extractor::connectors::Connector;
use rust_sql_extractor::writers::{CsvWriter, JsonLinesWriter, Writer};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use tokio::fs;
use tracing::info;

use crate::connector_factory::{ConnectorKind, create_connector};

#[cfg(feature = "delta")]
use rust_sql_extractor::writers::DeltaWriter;

#[cfg(feature = "delta")]
use rust_sql_extractor::{DataExtractor, ExtractionOptions};

/// Tuning options for catalog-driven (Delta) extraction runs.
#[derive(Debug, Clone, Copy)]
pub struct RunOptions {
    pub concurrency: usize,
    pub force_full: bool,
    pub track_deletes: bool,
    pub auto_reseed_on_gap: bool,
}

/// Run the extract command
#[allow(clippy::too_many_arguments)]
pub async fn run(
    connection: &str,
    connector_kind: ConnectorKind,
    adbc_driver: Option<&str>,
    tables: Option<&str>,
    batch_size: usize,
    run_opts: RunOptions,
    format: &str,
    output_dir: &str,
    catalog_dir: &Path,
) -> Result<()> {
    info!("Connecting to database...");
    let connector = create_connector(connection, connector_kind, adbc_driver)?;

    let is_remote = output_dir.contains("://");
    if is_remote && format != "delta" {
        bail!("Remote URIs are only supported for 'delta' format");
    }

    if !is_remote {
        fs::create_dir_all(output_dir).await?;
    }

    // Acquire storage options for cloud destinations (OneLake / ADLS)
    let storage_options = build_storage_options(output_dir).await;

    // Parse tables to extract
    let table_list: Vec<&str> = match tables {
        Some(t) => t.split(',').map(|s| s.trim()).collect(),
        None => {
            // Load from catalog if no tables specified
            let mut catalog = Catalog::load(catalog_dir).await?;
            let enabled: Vec<String> = catalog
                .enabled_entries()
                .iter()
                .map(|e| e.full_name())
                .collect();
            if enabled.is_empty() {
                bail!(
                    "No tables specified and no enabled entries in catalog. Run 'advise' first or specify --tables"
                );
            }
            info!("Extracting {} tables from catalog", enabled.len());
            return extract_from_catalog(
                connector,
                &mut catalog,
                batch_size,
                run_opts,
                format,
                output_dir,
                storage_options,
            )
            .await;
        }
    };

    for table in table_list {
        info!("Extracting table: {}", table);
        extract_table(
            connector.as_ref(),
            table,
            batch_size,
            format,
            output_dir,
            &storage_options,
        )
        .await?;
    }

    println!("Extraction complete. Output: {}", output_dir);
    Ok(())
}

/// Detect cloud destination and build appropriate storage options.
/// For OneLake: tries ONELAKE_BEARER_TOKEN env var first, then falls back to `az account get-access-token`.
async fn build_storage_options(output_dir: &str) -> HashMap<String, String> {
    let mut opts = HashMap::new();
    let is_onelake = output_dir.contains("onelake.dfs.fabric.microsoft.com");
    let is_adls = output_dir.starts_with("abfss://") || output_dir.starts_with("abfs://");

    if is_onelake || is_adls {
        // Check env var first (useful for CI/CD)
        let token = if let Ok(t) = std::env::var("ONELAKE_BEARER_TOKEN") {
            if !t.is_empty() {
                info!("Using bearer token from ONELAKE_BEARER_TOKEN environment variable");
                Some(t)
            } else {
                None
            }
        } else {
            // Fall back to az CLI
            info!("Acquiring bearer token via az CLI...");
            match acquire_az_token().await {
                Ok(t) => {
                    info!("Bearer token acquired from az CLI");
                    Some(t)
                }
                Err(e) => {
                    tracing::warn!(
                        "Could not acquire az CLI token (continuing without auth): {}",
                        e
                    );
                    None
                }
            }
        };

        if let Some(t) = token {
            opts.insert("bearer_token".to_string(), t);
            if is_onelake {
                opts.insert("use_fabric_endpoint".to_string(), "true".to_string());
            }
        }
    }
    opts
}

/// Acquire an Azure storage-scoped bearer token via `az account get-access-token`.
pub async fn acquire_az_token() -> Result<String> {
    let output = tokio::process::Command::new("az")
        .args([
            "account",
            "get-access-token",
            "--resource",
            "https://storage.azure.com/",
            "--query",
            "accessToken",
            "-o",
            "tsv",
        ])
        .output()
        .await?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("az CLI error: {}", stderr.trim());
    }

    let token = String::from_utf8(output.stdout)?.trim().to_string();
    if token.is_empty() {
        bail!("az CLI returned an empty token — are you logged in? Run `az login`.");
    }
    Ok(token)
}

async fn extract_table(
    connector: &dyn Connector,
    table: &str,
    batch_size: usize,
    format: &str,
    output_dir: &str,
    _storage_options: &HashMap<String, String>,
) -> Result<()> {
    let safe_name = table.replace('.', "/");

    match format {
        "csv" => {
            let file_path = Path::new(output_dir).join(format!("{}.csv", safe_name));
            let mut writer = CsvWriter::new(&file_path);
            extract_to_writer(connector, table, batch_size, &mut writer).await?;
            writer.finish().await?;
            println!("  -> {}", file_path.display());
        }
        "jsonl" => {
            let file_path = Path::new(output_dir).join(format!("{}.jsonl", safe_name));
            let mut writer = JsonLinesWriter::new(&file_path);
            extract_to_writer(connector, table, batch_size, &mut writer).await?;
            writer.finish().await?;
            println!("  -> {}", file_path.display());
        }
        #[cfg(feature = "delta")]
        "delta" => {
            let table_dir = if output_dir.contains("://") {
                let sep = if output_dir.ends_with('/') { "" } else { "/" };
                format!("{}{}{}", output_dir, sep, safe_name)
            } else {
                Path::new(output_dir)
                    .join(&safe_name)
                    .to_string_lossy()
                    .into_owned()
            };

            if !output_dir.contains("://") {
                fs::create_dir_all(&table_dir).await?;
            }

            let mut writer =
                DeltaWriter::new_with_storage_options(&table_dir, _storage_options.clone());
            let total_rows = if let Some(mut arrow_stream) =
                connector.extract_table_record_batches(table, batch_size)
            {
                let mut rows = 0usize;
                while let Some(batch) = arrow_stream.next().await {
                    let batch = batch?;
                    rows += batch.num_rows();
                    writer
                        .write_record_batch(&batch, Some("FullExtract"))
                        .await?;
                }
                if rows == 0 {
                    tracing::debug!("No rows extracted for {}", table);
                }
                rows
            } else {
                extract_to_writer(connector, table, batch_size, &mut writer).await?
            };
            writer.finish().await?;
            if total_rows == 0 {
                let (schema, tbl) = table.split_once('.').unwrap_or(("dbo", table));
                let columns =
                    rust_sql_extractor::metadata_extractor::MetadataExtractor::new(connector)
                        .get_columns(schema, tbl)
                        .await
                        .unwrap_or_default();
                rust_sql_extractor::writers::delta_writer::ensure_empty_delta_table(
                    &table_dir,
                    _storage_options,
                    &columns,
                    false,
                    true,
                )
                .await?;
            }
            println!("  -> {} (Delta table)", table_dir);
        }
        #[cfg(not(feature = "delta"))]
        "delta" => {
            bail!("Delta format requires the 'delta' feature. Rebuild with --features delta");
        }
        _ => {
            bail!("Unknown format: {}. Use: delta, csv, or jsonl", format);
        }
    }

    Ok(())
}

async fn extract_to_writer(
    connector: &dyn Connector,
    table: &str,
    batch_size: usize,
    writer: &mut dyn Writer,
) -> Result<usize> {
    let mut stream = connector.extract_table_batches(table, batch_size);
    let mut total_rows = 0usize;

    while let Some(batch_result) = stream.next().await {
        let batch = batch_result?;
        total_rows += batch.rows.len();
        writer.write_batch(&batch).await?;
    }

    info!("  Extracted {} rows", total_rows);
    Ok(total_rows)
}

#[cfg(feature = "delta")]
async fn extract_from_catalog(
    connector: Arc<dyn Connector>,
    catalog: &mut Catalog,
    batch_size: usize,
    run_opts: RunOptions,
    format: &str,
    output_dir: &str,
    storage_options: HashMap<String, String>,
) -> Result<()> {
    // For delta format, use DataExtractor for proper strategy-based extraction
    if format == "delta" {
        use futures::stream::{self, StreamExt};

        let extractor = Arc::new(
            DataExtractor::new(connector.as_ref(), output_dir)
                .with_storage_options(storage_options.clone()),
        );
        let options = ExtractionOptions {
            batch_size,
            concurrency: run_opts.concurrency.max(1),
            force_full: run_opts.force_full,
            track_deletes: run_opts.track_deletes,
            auto_reseed_on_gap: run_opts.auto_reseed_on_gap,
        };

        let entries: Vec<_> = catalog.enabled_entries().into_iter().cloned().collect();
        let results: Vec<_> = stream::iter(entries)
            .map(|entry| {
                let opts = options.clone();
                let ext = extractor.clone();
                async move {
                    info!(
                        "Extracting {}.{} using {:?} strategy",
                        entry.schema, entry.table, entry.strategy
                    );
                    let result = ext.extract_from_catalog(&entry, &opts).await;
                    (entry, result)
                }
            })
            .buffer_unordered(options.concurrency)
            .collect()
            .await;

        let mut has_errors = false;
        for (entry, result) in results {
            match result {
                Ok(res) => {
                    println!(
                        "  {}.{}: {} rows extracted",
                        entry.schema, entry.table, res.rows_extracted
                    );
                    catalog.mark_extracted(&entry.schema, &entry.table, res.state.strategy_state);
                }
                Err(e) => {
                    eprintln!(
                        "  {}.{} extraction failed: {:#}",
                        entry.schema, entry.table, e
                    );
                    has_errors = true;
                }
            }
        }

        catalog.save().await?;

        if has_errors {
            anyhow::bail!("One or more tables failed to extract.");
        }
    } else {
        // For other formats, use simple extraction (sequential — writer objects aren't shared)
        let mut has_errors = false;
        for entry in catalog.enabled_entries() {
            let table = entry.full_name();
            if let Err(e) = extract_table(
                connector.as_ref(),
                &table,
                batch_size,
                format,
                output_dir,
                &storage_options,
            )
            .await
            {
                eprintln!("  {} extraction failed: {:#}", table, e);
                has_errors = true;
            }
        }

        if has_errors {
            anyhow::bail!("One or more tables failed to extract.");
        }
    }

    println!("Extraction complete. Output: {}", output_dir);
    Ok(())
}

#[cfg(not(feature = "delta"))]
async fn extract_from_catalog(
    connector: Arc<dyn Connector>,
    catalog: &mut Catalog,
    batch_size: usize,
    run_opts: RunOptions,
    format: &str,
    output_dir: &str,
    _storage_options: HashMap<String, String>,
) -> Result<()> {
    let _ = run_opts;
    for entry in catalog.enabled_entries() {
        let table = entry.full_name();
        extract_table(
            connector.as_ref(),
            &table,
            batch_size,
            format,
            output_dir,
            &_storage_options,
        )
        .await?;
    }

    println!("Extraction complete. Output: {}", output_dir);
    Ok(())
}
