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

    let mut catalog = match Catalog::load(catalog_dir).await {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(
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
        "Extracting {} catalog table(s){}",
        selection.entries.len(),
        if selection.unknown.is_empty() {
            String::new()
        } else {
            format!(" and {} table(s) not in catalog", selection.unknown.len())
        }
    );

    let run_started = std::time::Instant::now();
    let mut total_tables = 0usize;
    let mut total_rows = 0usize;
    let mut has_errors = false;
    if !selection.entries.is_empty() {
        match extract_from_catalog(
            connector.clone(),
            &mut catalog,
            selection.entries,
            batch_size,
            run_opts,
            format,
            output_dir,
            storage_options.clone(),
        )
        .await
        {
            Ok((tables_ok, rows_ok)) => {
                total_tables += tables_ok;
                total_rows += rows_ok;
            }
            Err(e) => {
                eprintln!("{:#}", e);
                has_errors = true;
            }
        }
    }

    for table in &selection.unknown {
        tracing::warn!(
            "{} is not in the catalog; performing a plain full extract (no incremental state)",
            table
        );
        match extract_table(
            connector.as_ref(),
            table,
            batch_size,
            format,
            output_dir,
            &storage_options,
            run_opts.target_file_size_mb,
        )
        .await
        {
            Ok(rows) => {
                total_tables += 1;
                total_rows += rows;
            }
            Err(e) => {
                eprintln!("  {} extraction failed: {:#}", table, e);
                has_errors = true;
            }
        }
    }

    if has_errors {
        bail!("One or more tables failed to extract.");
    }
    let summary = format_extraction_summary(total_rows, run_started.elapsed());
    info!(
        "Extraction complete: {} table(s), {}. Output: {}",
        total_tables, summary, output_dir
    );
    println!(
        "Extraction complete: {} table(s), {}. Output: {}",
        total_tables, summary, output_dir
    );
    Ok(())
}

/// Kind of Azure storage destination detected from the output URI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AzureTarget {
    /// Microsoft Fabric OneLake (`onelake.dfs.fabric.microsoft.com`)
    OneLake,
    /// Azure Data Lake Storage Gen2 / Blob (`abfss://`, `az://`, `*.dfs.core.windows.net`)
    Adls,
}

/// Credential source resolved from the environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AzureCredential {
    BearerToken,
    ServicePrincipal,
    AccountKey,
    SasToken,
    WorkloadIdentity,
    /// Nothing explicit configured: try az CLI (unless disabled), then managed identity.
    Default,
}

/// Detect whether `output_dir` points at OneLake or ADLS.
pub fn detect_azure_target(output_dir: &str) -> Option<AzureTarget> {
    let lower = output_dir.trim().to_ascii_lowercase();
    if lower.contains("onelake.dfs.fabric.microsoft.com")
        || lower.contains("onelake.blob.fabric.microsoft.com")
    {
        return Some(AzureTarget::OneLake);
    }
    let scheme_adls = ["abfss://", "abfs://", "az://", "adl://", "azure://"]
        .iter()
        .any(|s| lower.starts_with(s));
    let host_adls = lower.starts_with("https://")
        && (lower.contains(".dfs.core.windows.net") || lower.contains(".blob.core.windows.net"));
    (scheme_adls || host_adls).then_some(AzureTarget::Adls)
}

/// Build Delta/object_store storage options for Azure destinations from
/// environment variables. Pure function (env lookup injected) for testability.
///
/// Precedence:
/// 1. `AZURE_STORAGE_TOKEN` / `ONELAKE_BEARER_TOKEN` (bearer token)
/// 2. `AZURE_CLIENT_ID` + `AZURE_CLIENT_SECRET` + `AZURE_TENANT_ID` (service principal)
/// 3. `AZURE_STORAGE_ACCOUNT_KEY` (ADLS only)
/// 4. `AZURE_STORAGE_SAS_TOKEN` (ADLS only)
/// 5. `AZURE_FEDERATED_TOKEN_FILE` + client/tenant id (AKS workload identity)
/// 6. Default: az CLI / managed identity (optionally user-assigned via `AZURE_CLIENT_ID`)
pub fn storage_options_from_env(
    target: AzureTarget,
    env: &dyn Fn(&str) -> Option<String>,
) -> (HashMap<String, String>, AzureCredential) {
    let get = |k: &str| {
        env(k)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let mut opts = HashMap::new();
    if target == AzureTarget::OneLake {
        opts.insert("use_fabric_endpoint".to_string(), "true".to_string());
        opts.insert("azure_use_fabric_endpoint".to_string(), "true".to_string());
    }

    if let Some(token) = get("AZURE_STORAGE_TOKEN").or_else(|| get("ONELAKE_BEARER_TOKEN")) {
        opts.insert("bearer_token".to_string(), token);
        return (opts, AzureCredential::BearerToken);
    }

    let client_id = get("AZURE_CLIENT_ID");
    let tenant_id = get("AZURE_TENANT_ID");
    if let (Some(cid), Some(secret), Some(tid)) = (
        client_id.clone(),
        get("AZURE_CLIENT_SECRET"),
        tenant_id.clone(),
    ) {
        opts.insert("azure_client_id".to_string(), cid);
        opts.insert("azure_client_secret".to_string(), secret);
        opts.insert("azure_tenant_id".to_string(), tid);
        return (opts, AzureCredential::ServicePrincipal);
    }

    if target == AzureTarget::Adls {
        if let Some(key) = get("AZURE_STORAGE_ACCOUNT_KEY") {
            opts.insert("azure_storage_account_key".to_string(), key);
            return (opts, AzureCredential::AccountKey);
        }
        if let Some(sas) = get("AZURE_STORAGE_SAS_TOKEN") {
            opts.insert("azure_storage_sas_token".to_string(), sas);
            return (opts, AzureCredential::SasToken);
        }
    }

    if let (Some(file), Some(cid), Some(tid)) = (
        get("AZURE_FEDERATED_TOKEN_FILE"),
        client_id.clone(),
        tenant_id,
    ) {
        opts.insert("azure_federated_token_file".to_string(), file);
        opts.insert("azure_client_id".to_string(), cid);
        opts.insert("azure_tenant_id".to_string(), tid);
        return (opts, AzureCredential::WorkloadIdentity);
    }

    // User-assigned managed identity
    if let Some(cid) = client_id {
        opts.insert("azure_client_id".to_string(), cid);
    }
    (opts, AzureCredential::Default)
}

/// Detect cloud destination and build appropriate storage options.
///
/// When no explicit credential is configured, the az CLI is tried unless
/// `SQL_EXTRACTOR_AZURE_AUTH=managed-identity`; otherwise the object store
/// falls back to the Azure managed identity endpoint (IMDS).
pub(crate) async fn build_storage_options(output_dir: &str) -> HashMap<String, String> {
    let Some(target) = detect_azure_target(output_dir) else {
        return HashMap::new();
    };
    let (mut opts, cred) = storage_options_from_env(target, &|k| std::env::var(k).ok());
    info!(
        "Azure destination {:?}: using {:?} credentials",
        target, cred
    );

    if cred == AzureCredential::Default {
        let mode = std::env::var("SQL_EXTRACTOR_AZURE_AUTH")
            .unwrap_or_default()
            .to_ascii_lowercase();
        if mode != "managed-identity" {
            match acquire_az_token().await {
                Ok(t) => {
                    info!("Bearer token acquired from az CLI");
                    opts.insert("bearer_token".to_string(), t);
                }
                Err(e) if mode == "az-cli" => {
                    tracing::error!("az CLI authentication required but failed: {}", e);
                }
                Err(e) => {
                    info!(
                        "az CLI unavailable ({}); falling back to managed identity",
                        e
                    );
                }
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
    _target_file_size_mb: Option<u64>,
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
                    .with_target_file_size(target_bytes);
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
) -> Result<(usize, usize)> {
    let mut tables_ok = 0usize;
    let mut total_rows = 0usize;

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
            target_file_size_mb: run_opts.target_file_size_mb,
            partitions: run_opts.partitions.max(1),
        };

        let mut results = stream::iter(entries)
            .map(|entry| {
                let opts = options.clone();
                let ext = extractor.clone();
                async move {
                    info!(
                        "Extracting {}.{} using {:?} strategy",
                        entry.schema, entry.table, entry.strategy
                    );
                    let started = std::time::Instant::now();
                    let result = ext.extract_from_catalog(&entry, &opts).await;
                    (entry, result, started.elapsed())
                }
            })
            .buffer_unordered(options.concurrency);

        // Checkpoint each table's state as soon as it completes so a crash
        // or Airflow task kill mid-run does not lose finished tables.
        let mut has_errors = false;
        while let Some((entry, result, elapsed)) = results.next().await {
            match result {
                Ok(res) => {
                    tables_ok += 1;
                    total_rows += res.rows_extracted;
                    let summary = format_extraction_summary(res.rows_extracted, elapsed);
                    info!("{}.{}: {} extracted", entry.schema, entry.table, summary);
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

        if has_errors {
            anyhow::bail!("One or more catalog tables failed to extract.");
        }
    } else {
        // For other formats, use simple extraction (sequential — writer objects aren't shared)
        let _ = catalog;
        let mut has_errors = false;
        for entry in &entries {
            let table = entry.full_name();
            match extract_table(
                connector.as_ref(),
                &table,
                batch_size,
                format,
                output_dir,
                &storage_options,
                run_opts.target_file_size_mb,
            )
            .await
            {
                Ok(rows) => {
                    tables_ok += 1;
                    total_rows += rows;
                }
                Err(e) => {
                    eprintln!("  {} extraction failed: {:#}", table, e);
                    has_errors = true;
                }
            }
        }

        if has_errors {
            anyhow::bail!("One or more catalog tables failed to extract.");
        }
    }

    Ok((tables_ok, total_rows))
}

#[cfg(not(feature = "delta"))]
#[allow(clippy::too_many_arguments)]
async fn extract_from_catalog(
    connector: Arc<dyn Connector>,
    _catalog: &mut Catalog,
    entries: Vec<rust_sql_extractor::CatalogEntry>,
    batch_size: usize,
    _run_opts: RunOptions,
    format: &str,
    output_dir: &str,
    storage_options: HashMap<String, String>,
) -> Result<(usize, usize)> {
    let mut tables_ok = 0usize;
    let mut total_rows = 0usize;
    for entry in &entries {
        let rows = extract_table(
            connector.as_ref(),
            &entry.full_name(),
            batch_size,
            format,
            output_dir,
            &storage_options,
            _run_opts.target_file_size_mb,
        )
        .await?;
        tables_ok += 1;
        total_rows += rows;
    }
    Ok((tables_ok, total_rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_sql_extractor::CatalogEntry;
    use rust_sql_extractor::extraction_advisor::ExtractionStrategy;

    fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| map.get(k).cloned()
    }

    #[test]
    fn detects_azure_targets() {
        use AzureTarget::*;
        assert_eq!(
            detect_azure_target("https://onelake.dfs.fabric.microsoft.com/ws/lh/Files"),
            Some(OneLake)
        );
        assert_eq!(
            detect_azure_target("abfss://ws@onelake.dfs.fabric.microsoft.com/lh"),
            Some(OneLake)
        );
        assert_eq!(
            detect_azure_target("abfss://raw@acct.dfs.core.windows.net/x"),
            Some(Adls)
        );
        assert_eq!(
            detect_azure_target("https://acct.dfs.core.windows.net/raw/x"),
            Some(Adls)
        );
        assert_eq!(detect_azure_target("az://raw/x"), Some(Adls));
        assert_eq!(detect_azure_target("./output"), None);
        assert_eq!(detect_azure_target("s3://bucket/x"), None);
    }

    #[test]
    fn service_principal_for_adls() {
        let env = env_from(&[
            ("AZURE_CLIENT_ID", "cid"),
            ("AZURE_CLIENT_SECRET", "sec"),
            ("AZURE_TENANT_ID", "tid"),
        ]);
        let (opts, cred) = storage_options_from_env(AzureTarget::Adls, &env);
        assert_eq!(cred, AzureCredential::ServicePrincipal);
        assert_eq!(opts["azure_client_secret"], "sec");
        assert!(!opts.contains_key("use_fabric_endpoint"));
    }

    #[test]
    fn onelake_always_sets_fabric_endpoint() {
        let (opts, cred) = storage_options_from_env(AzureTarget::OneLake, &env_from(&[]));
        assert_eq!(cred, AzureCredential::Default);
        assert_eq!(opts["use_fabric_endpoint"], "true");
    }

    #[test]
    fn bearer_token_takes_precedence() {
        let env = env_from(&[
            ("ONELAKE_BEARER_TOKEN", "tok"),
            ("AZURE_CLIENT_ID", "cid"),
            ("AZURE_CLIENT_SECRET", "sec"),
            ("AZURE_TENANT_ID", "tid"),
        ]);
        let (opts, cred) = storage_options_from_env(AzureTarget::OneLake, &env);
        assert_eq!(cred, AzureCredential::BearerToken);
        assert_eq!(opts["bearer_token"], "tok");
        assert!(!opts.contains_key("azure_client_secret"));
    }

    #[test]
    fn adls_account_key_and_sas_and_workload_identity() {
        let (o, c) = storage_options_from_env(
            AzureTarget::Adls,
            &env_from(&[("AZURE_STORAGE_ACCOUNT_KEY", "k")]),
        );
        assert_eq!(c, AzureCredential::AccountKey);
        assert_eq!(o["azure_storage_account_key"], "k");

        let (_, c) = storage_options_from_env(
            AzureTarget::Adls,
            &env_from(&[("AZURE_STORAGE_SAS_TOKEN", "sv=1")]),
        );
        assert_eq!(c, AzureCredential::SasToken);

        // Account key is ignored for OneLake
        let (_, c) = storage_options_from_env(
            AzureTarget::OneLake,
            &env_from(&[("AZURE_STORAGE_ACCOUNT_KEY", "k")]),
        );
        assert_eq!(c, AzureCredential::Default);

        let (o, c) = storage_options_from_env(
            AzureTarget::Adls,
            &env_from(&[
                ("AZURE_FEDERATED_TOKEN_FILE", "/var/run/token"),
                ("AZURE_CLIENT_ID", "cid"),
                ("AZURE_TENANT_ID", "tid"),
            ]),
        );
        assert_eq!(c, AzureCredential::WorkloadIdentity);
        assert_eq!(o["azure_federated_token_file"], "/var/run/token");
    }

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
}
