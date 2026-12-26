#![allow(clippy::double_must_use)]

#[cfg(feature = "ui")]
mod api;
mod cli;
mod commands;
mod connector_factory;
#[cfg(feature = "ui")]
mod scheduler;

use anyhow::Result;
use clap::Parser;
use cli::{Cli, Commands};

fn main() -> Result<()> {
    // Build tokio runtime with increased stack size for worker threads
    // Default is 2MB, we increase to 16MB to handle wide tables with 100+ columns
    // This prevents stack overflow when processing batches with many columns and large string values
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(16 * 1024 * 1024) // 16MB stack size (8x default)
        .enable_all()
        .build()?;

    runtime.block_on(async_main())
}

async fn async_main() -> Result<()> {
    // Load .env file if present
    let _ = dotenvy::dotenv();

    let cli = Cli::parse();
    let run_id = rust_sql_extractor::generate_run_id();

    let mut extra_sinks: Vec<std::sync::Arc<dyn rust_sql_extractor::LogSink>> = Vec::new();
    if let Some(sink) = build_app_insights_sink(&cli) {
        extra_sinks.push(sink);
    }
    if let Some(sink) = build_log_analytics_dcr_sink(&cli) {
        extra_sinks.push(sink);
    }
    if let Some(sink) = build_azure_storage_sink(&cli, &run_id).await {
        extra_sinks.push(sink);
    }

    let guard = rust_sql_extractor::init_logging(rust_sql_extractor::LoggingConfig {
        format: cli.log_format,
        log_file: cli.log_file.clone(),
        extra_sinks,
        run_id,
        ..Default::default()
    })?;
    let run_id = guard.run_id().to_string();

    let result = dispatch_command(cli, &run_id).await;
    guard.shutdown().await;
    result
}

fn build_app_insights_sink(cli: &Cli) -> Option<std::sync::Arc<dyn rust_sql_extractor::LogSink>> {
    let conn = cli
        .appinsights_connection_string
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;

    #[cfg(feature = "azure-logs")]
    {
        match rust_sql_extractor::logging::app_insights::AppInsightsConfig::from_connection_string(
            conn,
            &cli.cloud_role_name,
        )
        .and_then(rust_sql_extractor::logging::app_insights::AppInsightsSink::new)
        {
            Ok(sink) => Some(std::sync::Arc::new(sink)),
            Err(err) => {
                eprintln!(
                    "Warning: Azure Application Insights sink disabled due to invalid configuration: {:#}",
                    err
                );
                None
            }
        }
    }
    #[cfg(not(feature = "azure-logs"))]
    {
        let _ = conn;
        eprintln!(
            "Warning: --appinsights-connection-string / APPLICATIONINSIGHTS_CONNECTION_STRING ignored because binary was built without '--features azure-logs'."
        );
        None
    }
}

fn build_log_analytics_dcr_sink(
    cli: &Cli,
) -> Option<std::sync::Arc<dyn rust_sql_extractor::LogSink>> {
    let dce = cli
        .log_analytics_dce
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let dcr = cli
        .log_analytics_dcr_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let (Some(dce), Some(dcr)) = (dce, dcr) else {
        if dce.is_some() || dcr.is_some() {
            eprintln!(
                "Warning: both --log-analytics-dce and --log-analytics-dcr-id must be set; Log Analytics DCR sink disabled."
            );
        }
        return None;
    };

    #[cfg(feature = "azure-logs")]
    {
        let provider = std::sync::Arc::new(
            rust_sql_extractor::logging::azure_auth::AzureTokenProvider::from_env(&|k| {
                std::env::var(k).ok()
            }),
        );
        match rust_sql_extractor::logging::log_analytics_dcr::LogAnalyticsDcrConfig::new(
            dce,
            dcr,
            Some(cli.log_analytics_stream.clone()),
        )
        .and_then(|cfg| {
            rust_sql_extractor::logging::log_analytics_dcr::LogAnalyticsDcrSink::new(cfg, provider)
        }) {
            Ok(sink) => Some(std::sync::Arc::new(sink)),
            Err(err) => {
                eprintln!(
                    "Warning: Log Analytics DCR sink disabled due to invalid configuration: {:#}",
                    err
                );
                None
            }
        }
    }
    #[cfg(not(feature = "azure-logs"))]
    {
        let _ = (dce, dcr);
        eprintln!(
            "Warning: --log-analytics-dce/--log-analytics-dcr-id ignored because binary was built without '--features azure-logs'."
        );
        None
    }
}

async fn build_azure_storage_sink(
    cli: &Cli,
    run_id: &str,
) -> Option<std::sync::Arc<dyn rust_sql_extractor::LogSink>> {
    let uri = cli
        .log_storage_uri
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;

    #[cfg(feature = "azure-storage-logs")]
    {
        let storage_options = rust_sql_extractor::azure_storage::build_storage_options(uri).await;
        let cfg = rust_sql_extractor::logging::azure_storage_sink::AzureStorageLogConfig {
            base_uri: uri.to_string(),
            compress_gzip: cli.log_storage_gzip,
            storage_options,
        };
        match rust_sql_extractor::logging::azure_storage_sink::AzureStorageLogSink::from_config(
            &cfg, run_id,
        ) {
            Ok(sink) => Some(std::sync::Arc::new(sink)),
            Err(err) => {
                eprintln!(
                    "Warning: Azure Storage log sink disabled due to invalid configuration: {:#}",
                    err
                );
                None
            }
        }
    }
    #[cfg(not(feature = "azure-storage-logs"))]
    {
        let _ = (uri, run_id);
        eprintln!(
            "Warning: --log-storage-uri ignored because binary was built without '--features azure-storage-logs'."
        );
        None
    }
}

async fn dispatch_command(cli: Cli, run_id: &str) -> Result<()> {
    // Validate connection string is available (except for ui/tables commands which can work without it)
    let env_non_empty = |k: &str| {
        std::env::var(k)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    let connection = cli
        .connection
        .clone()
        .or_else(|| env_non_empty("POSTGRES_CONN"))
        .or_else(|| env_non_empty("MYSQL_CONN"))
        .or_else(|| env_non_empty("SQLITE_CONN"))
        .or_else(|| env_non_empty("ORACLE_CONN"))
        .or_else(|| env_non_empty("DATABASE_URL"));

    match cli.command {
        Commands::Metadata { format } => {
            let conn = connection.ok_or_else(|| {
                anyhow::anyhow!(
                    "Connection string required. Set MSSQL_CONN, POSTGRES_CONN, MYSQL_CONN, SQLITE_CONN, ORACLE_CONN, or DATABASE_URL environment variable or use --connection"
                )
            })?;
            commands::metadata::run(
                &conn,
                cli.connector,
                cli.adbc_driver.as_deref(),
                &format,
                &cli.output,
            )
            .await?;
        }
        Commands::Advise { filter } => {
            let conn = connection.ok_or_else(|| {
                anyhow::anyhow!(
                    "Connection string required. Set MSSQL_CONN, POSTGRES_CONN, MYSQL_CONN, SQLITE_CONN, ORACLE_CONN, or DATABASE_URL environment variable or use --connection"
                )
            })?;
            commands::advise::run(
                &conn,
                cli.connector,
                cli.adbc_driver.as_deref(),
                filter.as_deref(),
                &cli.catalog_dir,
            )
            .await?;
        }
        Commands::Extract {
            tables,
            batch_size,
            format,
            concurrency,
            force_full,
            track_deletes,
            auto_reseed_on_gap,
            schedule,
            no_catalog_save,
            target_file_size_mb,
            partitions,
            parquet_compression,
            summary_file,
        } => {
            let conn = connection.ok_or_else(|| {
                anyhow::anyhow!(
                    "Connection string required. Set MSSQL_CONN, POSTGRES_CONN, MYSQL_CONN, SQLITE_CONN, ORACLE_CONN, or DATABASE_URL environment variable or use --connection"
                )
            })?;
            commands::extract::run(
                &conn,
                cli.connector,
                cli.adbc_driver.as_deref(),
                tables.as_deref(),
                schedule.as_deref(),
                batch_size,
                commands::extract::RunOptions {
                    concurrency: concurrency as usize,
                    force_full,
                    track_deletes,
                    auto_reseed_on_gap,
                    save_catalog: !no_catalog_save,
                    target_file_size_mb,
                    partitions: partitions as usize,
                    parquet_compression,
                },
                &format,
                &cli.output,
                &cli.catalog_dir,
                run_id,
                summary_file.as_deref(),
            )
            .await?;
        }
        Commands::Tables {
            schedule,
            format,
            all,
            list_schedules,
        } => {
            commands::tables::run(
                &cli.catalog_dir,
                schedule.as_deref(),
                &format,
                all,
                list_schedules,
            )
            .await?;
        }
        Commands::Start { port, no_open } => {
            commands::ui::run(
                port,
                no_open,
                connection,
                cli.connector,
                cli.adbc_driver,
                cli.catalog_dir,
                cli.output,
            )
            .await?;
        }
        Commands::Schedule { api, port } => {
            commands::schedule::run(
                connection,
                cli.connector,
                cli.adbc_driver,
                cli.catalog_dir,
                cli.output,
                api,
                port,
            )
            .await?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_app_insights_sink_none_and_whitespace() {
        let mut cli = Cli::try_parse_from(["sql-extractor", "extract"]).unwrap();
        cli.appinsights_connection_string = None;
        assert!(build_app_insights_sink(&cli).is_none());

        cli.appinsights_connection_string = Some("   ".to_string());
        assert!(build_app_insights_sink(&cli).is_none());
    }

    #[test]
    fn test_build_app_insights_sink_invalid_returns_none() {
        let mut cli = Cli::try_parse_from(["sql-extractor", "extract"]).unwrap();
        cli.appinsights_connection_string =
            Some("IngestionEndpoint=https://example.com".to_string());
        assert!(build_app_insights_sink(&cli).is_none());
    }

    #[test]
    fn test_build_app_insights_sink_valid_depends_on_feature() {
        let mut cli = Cli::try_parse_from(["sql-extractor", "extract"]).unwrap();
        cli.appinsights_connection_string =
            Some("InstrumentationKey=00000000-0000-0000-0000-000000000000".to_string());
        let sink = build_app_insights_sink(&cli);
        #[cfg(feature = "azure-logs")]
        assert_eq!(sink.as_ref().map(|s| s.name()), Some("azure-app-insights"));
        #[cfg(not(feature = "azure-logs"))]
        assert!(sink.is_none());
    }

    #[test]
    fn test_build_log_analytics_dcr_sink_none_and_unpaired() {
        let mut cli = Cli::try_parse_from(["sql-extractor", "extract"]).unwrap();
        cli.log_analytics_dce = None;
        cli.log_analytics_dcr_id = None;
        assert!(build_log_analytics_dcr_sink(&cli).is_none());

        cli.log_analytics_dce = Some("   ".to_string());
        cli.log_analytics_dcr_id = Some("   ".to_string());
        assert!(build_log_analytics_dcr_sink(&cli).is_none());

        // Only DCE provided -> None
        cli.log_analytics_dce = Some("https://dce.ingest.monitor.azure.com".to_string());
        cli.log_analytics_dcr_id = None;
        assert!(build_log_analytics_dcr_sink(&cli).is_none());

        // Only DCR provided -> None
        cli.log_analytics_dce = None;
        cli.log_analytics_dcr_id = Some("dcr-00112233445566778899aabbccddeeff".to_string());
        assert!(build_log_analytics_dcr_sink(&cli).is_none());
    }

    #[test]
    fn test_build_log_analytics_dcr_sink_invalid_url_returns_none() {
        let mut cli = Cli::try_parse_from(["sql-extractor", "extract"]).unwrap();
        cli.log_analytics_dce = Some("not-a-valid-url".to_string());
        cli.log_analytics_dcr_id = Some("dcr-00112233445566778899aabbccddeeff".to_string());
        assert!(build_log_analytics_dcr_sink(&cli).is_none());
    }

    #[test]
    fn test_build_log_analytics_dcr_sink_valid_depends_on_feature() {
        let mut cli = Cli::try_parse_from(["sql-extractor", "extract"]).unwrap();
        cli.log_analytics_dce = Some("https://dce.ingest.monitor.azure.com".to_string());
        cli.log_analytics_dcr_id = Some("dcr-00112233445566778899aabbccddeeff".to_string());
        let sink = build_log_analytics_dcr_sink(&cli);
        #[cfg(feature = "azure-logs")]
        assert_eq!(
            sink.as_ref().map(|s| s.name()),
            Some("azure-log-analytics-dcr")
        );
        #[cfg(not(feature = "azure-logs"))]
        assert!(sink.is_none());
    }

    #[tokio::test]
    async fn test_build_azure_storage_sink_none_whitespace_and_invalid() {
        let mut cli = Cli::try_parse_from(["sql-extractor", "extract"]).unwrap();
        cli.log_storage_uri = None;
        assert!(build_azure_storage_sink(&cli, "run-1").await.is_none());

        cli.log_storage_uri = Some("   ".to_string());
        assert!(build_azure_storage_sink(&cli, "run-1").await.is_none());

        // Unsupported object_store scheme fails initialization cleanly (non-fatal None)
        cli.log_storage_uri = Some("ftp://invalid-scheme/logs".to_string());
        assert!(build_azure_storage_sink(&cli, "run-1").await.is_none());
    }
}
