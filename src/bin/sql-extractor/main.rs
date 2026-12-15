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

    // Initialize tracing (quiet noisy Delta kernel / DataFusion internals unless RUST_LOG overrides)
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                tracing_subscriber::EnvFilter::new("info,buoyant_kernel=warn,datafusion=warn")
            }),
        )
        .init();

    let cli = Cli::parse();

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
        .or_else(|| env_non_empty("DATABASE_URL"));

    match cli.command {
        Commands::Metadata { format } => {
            let conn = connection.ok_or_else(|| {
                anyhow::anyhow!(
                    "Connection string required. Set MSSQL_CONN, POSTGRES_CONN, MYSQL_CONN, SQLITE_CONN, or DATABASE_URL environment variable or use --connection"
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
                    "Connection string required. Set MSSQL_CONN, POSTGRES_CONN, MYSQL_CONN, SQLITE_CONN, or DATABASE_URL environment variable or use --connection"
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
        } => {
            let conn = connection.ok_or_else(|| {
                anyhow::anyhow!(
                    "Connection string required. Set MSSQL_CONN, POSTGRES_CONN, MYSQL_CONN, SQLITE_CONN, or DATABASE_URL environment variable or use --connection"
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
                },
                &format,
                &cli.output,
                &cli.catalog_dir,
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
