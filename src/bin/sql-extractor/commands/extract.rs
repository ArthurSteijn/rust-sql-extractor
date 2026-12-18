use anyhow::{Result, bail};
use futures::StreamExt;
use rust_sql_extractor::Catalog;
use rust_sql_extractor::connectors::Connector;
use rust_sql_extractor::logging::summary::{
    RunStatus, RunSummary, TableSummary, write_run_summary_to_target,
};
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
#[cfg_attr(not(feature = "delta"), allow(dead_code))]
#[derive(Debug, Clone, Copy)]
pub struct RunOptions {
    pub concurrency: usize,
    pub force_full: bool,
    pub track_deletes: bool,
    pub auto_reseed_on_gap: bool,
    /// Persist per-table extraction state to `entries.json` (reload-and-merge).
    /// When false the catalog is treated as read-only and state lives only in
    /// the Delta log.
    pub save_catalog: bool,
    pub target_file_size_mb: Option<u64>,
    pub partitions: usize,
    pub parquet_compression: rust_sql_extractor::ParquetCompression,
}

/// Result of resolving `--tables` / `--schedule` against the catalog.
#[derive(Debug, Default)]
pub struct TableSelection {
    /// Catalog entries to extract with their configured strategy (priority order).
    pub entries: Vec<rust_sql_extractor::CatalogEntry>,
    /// Requested tables not present in the catalog (plain full extract).
    pub unknown: Vec<String>,
}

fn parse_table_list(tables: &str) -> Vec<String> {
    tables
        .split(',')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// Resolve which tables to extract.
///
/// * `--tables` decides *which* tables run. Each requested table is looked up
///   in the catalog (case-insensitive) so its strategy, filters and state are
///   used; explicitly requested tables run even when disabled.
/// * `--schedule` restricts to catalog entries with that schedule tag.
/// * Without `--tables`, all enabled entries (optionally filtered by schedule) run.
pub fn select_tables(
    catalog: &Catalog,
    tables: Option<&str>,
    schedule: Option<&str>,
) -> TableSelection {
    let matches_schedule = |e: &rust_sql_extractor::CatalogEntry| match schedule {
        Some(s) => e
            .schedule
            .as_deref()
            .is_some_and(|t| t.eq_ignore_ascii_case(s)),
        None => true,
    };

    let mut sel = TableSelection::default();
    match tables {
        None => {
            sel.entries = catalog
                .enabled_entries()
                .into_iter()
                .filter(|e| matches_schedule(e))
                .cloned()
                .collect();
        }
        Some(list) => {
            for name in parse_table_list(list) {
                let found = catalog
                    .entries()
                    .iter()
                    .find(|e| e.full_name().eq_ignore_ascii_case(&name));
                match found {
                    Some(e) if !matches_schedule(e) => {
                        tracing::warn!(
                            "Skipping {}: schedule tag {:?} does not match --schedule {:?}",
                            name,
                            e.schedule,
                            schedule
                        );
                    }
                    Some(e) => {
                        if !e.enabled {
                            tracing::warn!(
                                "{} is disabled in the catalog but was explicitly requested",
                                name
                            );
                        }
                        if !sel.entries.iter().any(|x| x.full_name() == e.full_name()) {
                            sel.entries.push(e.clone());
                        }
                    }
                    None => {
                        if !sel.unknown.contains(&name) {
                            sel.unknown.push(name);
                        }
                    }
                }
            }
            sel.entries.sort_by_key(|e| std::cmp::Reverse(e.priority));
        }
    }
    sel
}

/// Format row count, elapsed seconds, and throughput for CLI logs.
pub(crate) fn format_extraction_summary(rows: usize, elapsed: std::time::Duration) -> String {
    let secs = elapsed.as_secs_f64();
    if secs >= 0.001 {
        let rate = (rows as f64 / secs).round() as u64;
        format!("{} rows in {:.2}s ({} rows/s)", rows, secs, rate)
    } else {
        format!("{} rows in {:.2}s", rows, secs)
    }
}

/// Run the extract command
#[allow(clippy::too_many_arguments)]
pub async fn run(
    connection: &str,
    connector_kind: ConnectorKind,
    adbc_driver: Option<&str>,
    tables: Option<&str>,
    schedule: Option<&str>,
    batch_size: usize,
    run_opts: RunOptions,
    format: &str,
    output_dir: &str,
    catalog_dir: &Path,
    run_id: &str,
    summary_file: Option<&str>,
) -> Result<()> {
    let started_at = chrono::Utc::now();
    let run_started = std::time::Instant::now();
    info!(
        event_name = "RunStarted",
        run_id = %run_id,
        "Connecting to database..."
    );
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

    let mut catalog = match Catalog::load(catalog_dir).await {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(
                run_id = %run_id,
                "Could not load catalog at {}: {:#}",
                catalog_dir.display(),
                e
            );
            Catalog::new(catalog_dir)
        }
    };

    let selection = select_tables(&catalog, tables, schedule);
    if selection.entries.is_empty() && selection.unknown.is_empty() {
        bail!(
            "No tables selected. Specify --tables, check --schedule, or run 'advise' to populate the catalog"
        );
    }
    info!(
        run_id = %run_id,
        catalog_tables = selection.entries.len() as u64,
        unknown_tables = selection.unknown.len() as u64,
        "Extracting {} catalog table(s){}",
        selection.entries.len(),
        if selection.unknown.is_empty() {
            String::new()
        } else {
            format!(" and {} table(s) not in catalog", selection.unknown.len())
        }
    );

    let mut table_summaries: Vec<TableSummary> = Vec::new();
    let mut total_tables = 0usize;
    let mut total_rows = 0usize;
    let mut has_errors = false;

    if !selection.entries.is_empty() {
        let (summaries, cat_errors) = extract_from_catalog(
            connector.clone(),
            &mut catalog,
            selection.entries,
            batch_size,
            run_opts,
            format,
            output_dir,
            storage_options.clone(),
            run_id,
        )
        .await;
        for s in summaries {
            if s.status == RunStatus::Succeeded {
                total_tables += 1;
                total_rows += s.rows_extracted;
            }
            table_summaries.push(s);
        }
        has_errors |= cat_errors;
    }

    for table in &selection.unknown {
        tracing::warn!(
            run_id = %run_id,
            table = %table,
            "{} is not in the catalog; performing a plain full extract (no incremental state)",
            table
        );
        let summary = extract_table_with_summary(
            connector.as_ref(),
            table,
            "FullExtract".to_string(),
            batch_size,
            format,
            output_dir,
            &storage_options,
            run_opts,
            run_id,
        )
        .await;
        if summary.status == RunStatus::Succeeded {
            total_tables += 1;
            total_rows += summary.rows_extracted;
        } else {
            has_errors = true;
        }
        table_summaries.push(summary);
    }

    let total_duration_ms = run_started.elapsed().as_millis() as u64;
    let total_rps = TableSummary::compute_rows_per_sec(total_rows, total_duration_ms);
    let tables_failed = table_summaries
        .iter()
        .filter(|t| t.status == RunStatus::Failed)
        .count();
    let run_summary = RunSummary {
        run_id: run_id.to_string(),
        status: if has_errors {
            RunStatus::Failed
        } else {
            RunStatus::Succeeded
        },
        connector: format!("{:?}", connector_kind).to_ascii_lowercase(),
        format: format.to_string(),
        output_dir: output_dir.to_string(),
        started_at,
        completed_at: chrono::Utc::now(),
        duration_ms: total_duration_ms,
        tables_succeeded: total_tables,
        tables_failed,
        total_rows,
        rows_per_sec: total_rps,
        tables: table_summaries,
    };

    if has_errors {
        tracing::error!(
            event_name = "RunFailed",
            run_id = %run_id,
            tables_succeeded = total_tables as u64,
            tables_failed = tables_failed as u64,
            duration_ms = total_duration_ms,
            "Extraction failed for {} table(s)",
            tables_failed
        );
    }

    if let Some(summary_path) = summary_file {
        let summary_opts =
            match rust_sql_extractor::azure_storage::detect_azure_target(summary_path) {
                Some(target) => {
                    if rust_sql_extractor::azure_storage::detect_azure_target(output_dir)
                        == Some(target)
                        && !storage_options.is_empty()
                    {
                        storage_options.clone()
                    } else {
                        build_storage_options(summary_path).await
                    }
                }
                None => HashMap::new(),
            };
        write_run_summary_to_target(summary_path, &run_summary, &summary_opts).await?;
    }

    if has_errors {
        bail!("One or more tables failed to extract.");
    }
    let summary = format_extraction_summary(total_rows, run_started.elapsed());
    info!(
        event_name = "RunCompleted",
        run_id = %run_id,
        tables = total_tables as u64,
        rows = total_rows as u64,
        duration_ms = total_duration_ms,
        rows_per_sec = total_rps,
        "Extraction complete: {} table(s), {}. Output: {}",
        total_tables,
        summary,
        output_dir
    );
    println!(
        "Extraction complete: {} table(s), {}. Output: {}",
        total_tables, summary, output_dir
    );
    Ok(())
}

#[cfg(feature = "ui")]
pub use rust_sql_extractor::azure_storage::acquire_az_token;
use rust_sql_extractor::azure_storage::build_storage_options;

#[allow(clippy::too_many_arguments)]
async fn extract_table(
    connector: &dyn Connector,
    table: &str,
    batch_size: usize,
    format: &str,
    output_dir: &str,
    _storage_options: &HashMap<String, String>,
    _target_file_size_mb: Option<u64>,
    _parquet_compression: rust_sql_extractor::ParquetCompression,
) -> Result<usize> {
    let started = std::time::Instant::now();
    let safe_name = table.replace('.', "/");

    let extracted_rows = match format {
        "csv" => {
            let file_path = Path::new(output_dir).join(format!("{}.csv", safe_name));
            let mut writer = CsvWriter::new(&file_path);
            let rows = extract_to_writer(connector, table, batch_size, &mut writer).await?;
            writer.finish().await?;
            println!("  -> {}", file_path.display());
            rows
        }
        "jsonl" => {
            let file_path = Path::new(output_dir).join(format!("{}.jsonl", safe_name));
            let mut writer = JsonLinesWriter::new(&file_path);
            let rows = extract_to_writer(connector, table, batch_size, &mut writer).await?;
            writer.finish().await?;
            println!("  -> {}", file_path.display());
            rows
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

            let target_bytes = _target_file_size_mb
                .filter(|&mb| mb > 0)
                .map(|mb| mb.saturating_mul(1024 * 1024));
            let mut writer =
                DeltaWriter::new_with_storage_options(&table_dir, _storage_options.clone())
                    .with_target_file_size(target_bytes)
                    .with_parquet_compression(_parquet_compression);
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
                let (schema, tbl) = table
                    .split_once('.')
                    .unwrap_or((connector.dialect().default_schema(), table));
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
            total_rows
        }
        #[cfg(not(feature = "delta"))]
        "delta" => {
            bail!("Delta format requires the 'delta' feature. Rebuild with --features delta");
        }
        _ => {
            bail!("Unknown format: {}. Use: delta, csv, or jsonl", format);
        }
    };

    let summary = format_extraction_summary(extracted_rows, started.elapsed());
    info!("  {}: {} extracted", table, summary);
    println!("  {}: {} extracted", table, summary);
    Ok(extracted_rows)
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

#[allow(clippy::too_many_arguments)]
async fn extract_table_with_summary(
    connector: &dyn Connector,
    table: &str,
    strategy: String,
    batch_size: usize,
    format: &str,
    output_dir: &str,
    storage_options: &HashMap<String, String>,
    run_opts: RunOptions,
    run_id: &str,
) -> TableSummary {
    let t_started = std::time::Instant::now();
    match extract_table(
        connector,
        table,
        batch_size,
        format,
        output_dir,
        storage_options,
        run_opts.target_file_size_mb,
        run_opts.parquet_compression,
    )
    .await
    {
        Ok(rows) => {
            let dur_ms = t_started.elapsed().as_millis() as u64;
            let rps = TableSummary::compute_rows_per_sec(rows, dur_ms);
            tracing::info!(
                event_name = "TableExtracted",
                run_id = %run_id,
                table = %table,
                strategy = %strategy,
                rows = rows as u64,
                duration_ms = dur_ms,
                rows_per_sec = rps,
                "{}: {} rows in {:.2}s ({} rows/s)",
                table,
                rows,
                t_started.elapsed().as_secs_f64(),
                rps
            );
            TableSummary {
                table: table.to_string(),
                strategy,
                rows_extracted: rows,
                duration_ms: dur_ms,
                rows_per_sec: rps,
                status: RunStatus::Succeeded,
                error: None,
            }
        }
        Err(e) => {
            let dur_ms = t_started.elapsed().as_millis() as u64;
            let err_msg = format!("{:#}", e);
            tracing::error!(
                event_name = "TableExtractFailed",
                run_id = %run_id,
                table = %table,
                strategy = %strategy,
                duration_ms = dur_ms,
                error = %err_msg,
                "  {} extraction failed: {}",
                table,
                err_msg
            );
            eprintln!("  {} extraction failed: {}", table, err_msg);
            TableSummary {
                table: table.to_string(),
                strategy,
                rows_extracted: 0,
                duration_ms: dur_ms,
                rows_per_sec: 0,
                status: RunStatus::Failed,
                error: Some(err_msg),
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn extract_catalog_sequential(
    connector: &dyn Connector,
    entries: &[rust_sql_extractor::CatalogEntry],
    batch_size: usize,
    run_opts: RunOptions,
    format: &str,
    output_dir: &str,
    storage_options: &HashMap<String, String>,
    run_id: &str,
) -> (Vec<TableSummary>, bool) {
    let mut summaries = Vec::with_capacity(entries.len());
    let mut has_errors = false;
    for entry in entries {
        let table = entry.full_name();
        let strategy = format!("{:?}", entry.strategy);
        let summary = extract_table_with_summary(
            connector,
            &table,
            strategy,
            batch_size,
            format,
            output_dir,
            storage_options,
            run_opts,
            run_id,
        )
        .await;
        if summary.status == RunStatus::Failed {
            has_errors = true;
        }
        summaries.push(summary);
    }
    (summaries, has_errors)
}

#[cfg(feature = "delta")]
#[allow(clippy::too_many_arguments)]
async fn extract_from_catalog(
    connector: Arc<dyn Connector>,
    catalog: &mut Catalog,
    entries: Vec<rust_sql_extractor::CatalogEntry>,
    batch_size: usize,
    run_opts: RunOptions,
    format: &str,
    output_dir: &str,
    storage_options: HashMap<String, String>,
    run_id: &str,
) -> (Vec<TableSummary>, bool) {
    // For delta format, use DataExtractor for proper strategy-based extraction
    if format == "delta" {
        use futures::stream::{self, StreamExt};

        let mut summaries = Vec::with_capacity(entries.len());
        let mut has_errors = false;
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
            target_file_size_mb: run_opts.target_file_size_mb,
            partitions: run_opts.partitions.max(1),
            parquet_compression: run_opts.parquet_compression,
        };

        let mut results = stream::iter(entries)
            .map(|entry| {
                let opts = options.clone();
                let ext = extractor.clone();
                let rid = run_id.to_string();
                async move {
                    info!(
                        run_id = %rid,
                        table = %entry.full_name(),
                        strategy = ?entry.strategy,
                        "Extracting {}.{} using {:?} strategy",
                        entry.schema,
                        entry.table,
                        entry.strategy
                    );
                    let started = std::time::Instant::now();
                    let result = ext.extract_from_catalog(&entry, &opts).await;
                    (entry, result, started.elapsed())
                }
            })
            .buffer_unordered(options.concurrency);

        // Checkpoint each table's state as soon as it completes so a crash
        // or Airflow task kill mid-run does not lose finished tables.
        while let Some((entry, result, elapsed)) = results.next().await {
            let table_name = entry.full_name();
            let strategy_str = format!("{:?}", entry.strategy);
            let dur_ms = elapsed.as_millis() as u64;
            match result {
                Ok(res) => {
                    let rps = TableSummary::compute_rows_per_sec(res.rows_extracted, dur_ms);
                    let summary = format_extraction_summary(res.rows_extracted, elapsed);
                    info!(
                        event_name = "TableExtracted",
                        run_id = %run_id,
                        table = %table_name,
                        strategy = %strategy_str,
                        rows = res.rows_extracted as u64,
                        duration_ms = dur_ms,
                        rows_per_sec = rps,
                        "{}.{}: {} extracted",
                        entry.schema,
                        entry.table,
                        summary
                    );
                    println!("  {}.{}: {} extracted", entry.schema, entry.table, summary);
                    if run_opts.save_catalog {
                        if let Err(e) = catalog
                            .checkpoint_extraction_state(
                                &entry.schema,
                                &entry.table,
                                res.state.strategy_state,
                            )
                            .await
                        {
                            // Delta log still holds the committed state; warn only.
                            tracing::warn!(
                                run_id = %run_id,
                                table = %table_name,
                                "Failed to checkpoint catalog state for {}.{}: {:#}",
                                entry.schema,
                                entry.table,
                                e
                            );
                        }
                    } else {
                        catalog.mark_extracted(
                            &entry.schema,
                            &entry.table,
                            res.state.strategy_state,
                        );
                    }
                    summaries.push(TableSummary {
                        table: table_name,
                        strategy: strategy_str,
                        rows_extracted: res.rows_extracted,
                        duration_ms: dur_ms,
                        rows_per_sec: rps,
                        status: RunStatus::Succeeded,
                        error: None,
                    });
                }
                Err(e) => {
                    let err_msg = format!("{:#}", e);
                    tracing::error!(
                        event_name = "TableExtractFailed",
                        run_id = %run_id,
                        table = %table_name,
                        strategy = %strategy_str,
                        duration_ms = dur_ms,
                        error = %err_msg,
                        "  {}.{} extraction failed: {}",
                        entry.schema,
                        entry.table,
                        err_msg
                    );
                    eprintln!(
                        "  {}.{} extraction failed: {}",
                        entry.schema, entry.table, err_msg
                    );
                    has_errors = true;
                    summaries.push(TableSummary {
                        table: table_name,
                        strategy: strategy_str,
                        rows_extracted: 0,
                        duration_ms: dur_ms,
                        rows_per_sec: 0,
                        status: RunStatus::Failed,
                        error: Some(err_msg),
                    });
                }
            }
        }

        (summaries, has_errors)
    } else {
        // For other formats, use simple extraction (sequential — writer objects aren't shared)
        let _ = catalog;
        extract_catalog_sequential(
            connector.as_ref(),
            &entries,
            batch_size,
            run_opts,
            format,
            output_dir,
            &storage_options,
            run_id,
        )
        .await
    }
}

#[cfg(not(feature = "delta"))]
#[allow(clippy::too_many_arguments)]
async fn extract_from_catalog(
    connector: Arc<dyn Connector>,
    _catalog: &mut Catalog,
    entries: Vec<rust_sql_extractor::CatalogEntry>,
    batch_size: usize,
    run_opts: RunOptions,
    format: &str,
    output_dir: &str,
    storage_options: HashMap<String, String>,
    run_id: &str,
) -> (Vec<TableSummary>, bool) {
    extract_catalog_sequential(
        connector.as_ref(),
        &entries,
        batch_size,
        run_opts,
        format,
        output_dir,
        &storage_options,
        run_id,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_sql_extractor::CatalogEntry;
    use rust_sql_extractor::extraction_advisor::ExtractionStrategy;

    fn entry(table: &str, enabled: bool, priority: i32, schedule: Option<&str>) -> CatalogEntry {
        CatalogEntry {
            schema: "SalesLT".to_string(),
            table: table.to_string(),
            primary_key_columns: vec![],
            row_count: None,
            columns: vec![],
            strategy: ExtractionStrategy::FullExtract,
            recommendation_summary: String::new(),
            enabled,
            priority,
            custom_filter: None,
            use_hashing: false,
            watermark_column: None,
            schedule: schedule.map(str::to_string),
            last_refreshed: chrono::Utc::now(),
            last_extracted: None,
            #[cfg(feature = "delta")]
            extraction_state: None,
            state_reset_at: None,
        }
    }

    fn catalog() -> Catalog {
        let mut c = Catalog::new("./unused");
        c.entries_mut()
            .push(entry("Customer", true, 1, Some("hourly")));
        c.entries_mut()
            .push(entry("Product", true, 5, Some("daily")));
        c.entries_mut()
            .push(entry("Address", false, 0, Some("daily")));
        c.entries_mut().push(entry("Order", true, 0, None));
        c
    }

    #[test]
    fn select_all_enabled_without_tables() {
        let sel = select_tables(&catalog(), None, None);
        let names: Vec<_> = sel.entries.iter().map(|e| e.table.as_str()).collect();
        assert_eq!(names, vec!["Product", "Customer", "Order"]);
        assert!(sel.unknown.is_empty());
    }

    #[test]
    fn select_by_schedule() {
        let sel = select_tables(&catalog(), None, Some("DAILY"));
        let names: Vec<_> = sel.entries.iter().map(|e| e.table.as_str()).collect();
        assert_eq!(names, vec!["Product"]);
    }

    #[test]
    fn tables_use_catalog_entries_and_report_unknown() {
        let sel = select_tables(
            &catalog(),
            Some("saleslt.customer, SalesLT.Address,dbo.Missing,SalesLT.Customer"),
            None,
        );
        let names: Vec<_> = sel.entries.iter().map(|e| e.table.as_str()).collect();
        // Disabled Address is included because it was explicitly requested
        assert_eq!(names, vec!["Customer", "Address"]);
        assert_eq!(sel.unknown, vec!["dbo.Missing"]);
    }

    #[test]
    fn tables_intersect_with_schedule() {
        let sel = select_tables(
            &catalog(),
            Some("SalesLT.Customer,SalesLT.Product"),
            Some("hourly"),
        );
        let names: Vec<_> = sel.entries.iter().map(|e| e.table.as_str()).collect();
        assert_eq!(names, vec!["Customer"]);
    }

    #[test]
    fn formats_extraction_summary() {
        assert_eq!(
            format_extraction_summary(2_601_600, std::time::Duration::from_secs(10)),
            "2601600 rows in 10.00s (260160 rows/s)"
        );
        assert_eq!(
            format_extraction_summary(0, std::time::Duration::from_secs(2)),
            "0 rows in 2.00s (0 rows/s)"
        );
        assert_eq!(
            format_extraction_summary(5, std::time::Duration::ZERO),
            "5 rows in 0.00s"
        );
    }

    #[tokio::test]
    async fn extract_catalog_sequential_records_success_and_failure_summaries() {
        let dir = std::env::temp_dir().join(format!(
            "sql_extractor_extract_seq_{}",
            rust_sql_extractor::generate_run_id()
        ));
        tokio::fs::create_dir_all(dir.join("SalesLT"))
            .await
            .unwrap();

        let connector =
            rust_sql_extractor::connectors::mock::MockMssqlConnector::new("mock-source");
        let entries = vec![
            entry("Customer", true, 1, None),
            entry("Product", true, 2, None),
        ];
        let run_opts = RunOptions {
            concurrency: 1,
            force_full: false,
            track_deletes: false,
            auto_reseed_on_gap: false,
            save_catalog: false,
            target_file_size_mb: None,
            partitions: 1,
            parquet_compression: rust_sql_extractor::ParquetCompression::default(),
        };
        let storage_options = HashMap::new();
        let out_str = dir.to_string_lossy().into_owned();

        let (ok_summaries, ok_err) = extract_catalog_sequential(
            &connector,
            &entries,
            2,
            run_opts,
            "jsonl",
            &out_str,
            &storage_options,
            "run-test-ok",
        )
        .await;
        assert!(!ok_err);
        assert_eq!(ok_summaries.len(), 2);
        assert!(
            ok_summaries
                .iter()
                .all(|s| s.status == RunStatus::Succeeded)
        );
        assert!(ok_summaries.iter().all(|s| s.rows_extracted == 2));
        assert!(ok_summaries.iter().all(|s| s.error.is_none()));

        let (fail_summaries, fail_err) = extract_catalog_sequential(
            &connector,
            &entries,
            2,
            run_opts,
            "unsupported_format",
            &out_str,
            &storage_options,
            "run-test-fail",
        )
        .await;
        assert!(fail_err);
        assert_eq!(fail_summaries.len(), 2);
        assert!(fail_summaries.iter().all(|s| s.status == RunStatus::Failed));
        assert!(fail_summaries.iter().all(|s| s.rows_extracted == 0));
        assert!(fail_summaries.iter().all(|s| {
            s.error
                .as_deref()
                .is_some_and(|e| e.contains("Unknown format"))
        }));

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
