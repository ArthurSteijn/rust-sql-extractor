//! Headless scheduler command — runs scheduled extractions without the web UI.

use anyhow::Result;
use std::path::PathBuf;

#[cfg(feature = "ui")]
use {
    crate::api::router::AppState, rust_sql_extractor::catalog::Catalog,
    rust_sql_extractor::schedule::ScheduleStore, std::sync::Arc, tokio::net::TcpListener,
    tracing::info,
};

/// Run the headless scheduler.
///
/// Starts the cron scheduler and optionally exposes the API (without static
/// UI assets) so schedules can be managed remotely.
#[cfg(feature = "ui")]
pub async fn run(
    connection: Option<String>,
    connector_kind: crate::connector_factory::ConnectorKind,
    adbc_driver: Option<String>,
    catalog_dir: PathBuf,
    output_dir: String,
    api: bool,
    port: u16,
) -> Result<()> {
    use crate::api::router::build_app;

    // Load or create catalog
    let catalog = Catalog::load(&catalog_dir).await.unwrap_or_else(|_| {
        info!("Creating new catalog at {:?}", catalog_dir);
        Catalog::new(&catalog_dir)
    });

    // Load run store
    let runs_path = catalog_dir.join("runs.json");
    let run_store = Arc::new(tokio::sync::RwLock::new(
        crate::api::runs::ExtractionRunStore::load_from_file(runs_path, 50).await,
    ));

    // Load schedule store
    let schedules_path = catalog_dir.join("schedules.json");
    let schedule_store = Arc::new(tokio::sync::RwLock::new(
        ScheduleStore::load_from_file(schedules_path).await,
    ));

    // Create scheduler handle before AppState
    let scheduler = {
        use crate::scheduler::SchedulerHandle;
        let handle = SchedulerHandle::new()
            .await
            .expect("Failed to create scheduler");
        Arc::new(tokio::sync::Mutex::new(handle))
    };

    // Create shared state
    let state = Arc::new(AppState::new(
        catalog,
        connection,
        connector_kind,
        adbc_driver,
        catalog_dir,
        output_dir,
        run_store,
        schedule_store,
        scheduler.clone(),
    ));

    // Load any saved settings (storage options, SPN credentials)
    state.load_settings().await;

    // Start the scheduler
    {
        use crate::scheduler::start_scheduler;
        start_scheduler(&scheduler, &state).await?;
    }

    let enabled_count = {
        let store = state.schedule_store.read().await;
        store.get_enabled().len()
    };

    println!("╔═══════════════════════════════════════════════════════════╗");
    println!("║           SQL Extractor Scheduler                         ║");
    println!("╠═══════════════════════════════════════════════════════════╣");
    println!("║                                                           ║");
    println!("║  Active schedules: {:<38} ║", enabled_count);
    if api {
        println!("║  API running at:   http://127.0.0.1:{:<21} ║", port);
        println!("║  API token:        {:<38} ║", state.api_token);
    } else {
        println!("║  API: disabled (use --api to enable)                      ║");
    }
    println!("║                                                           ║");
    println!("║  Press Ctrl+C to stop                                     ║");
    println!("╚═══════════════════════════════════════════════════════════╝");

    if api {
        let app = build_app(state.clone());
        let addr = format!("127.0.0.1:{}", port);
        let listener = TcpListener::bind(&addr).await?;
        info!("Schedule API listening on {}", addr);
        axum::serve(listener, app).await?;
    } else {
        // Just wait forever (Ctrl+C)
        tokio::signal::ctrl_c().await?;
        info!("Received Ctrl+C, shutting down scheduler");
    }

    // Shut down the scheduler
    {
        let mut handle = scheduler.lock().await;
        handle.shutdown().await?;
    }
    Ok(())
}

/// Placeholder for when UI feature is not enabled.
#[cfg(not(feature = "ui"))]
pub async fn run(
    _connection: Option<String>,
    _connector_kind: crate::connector_factory::ConnectorKind,
    _adbc_driver: Option<String>,
    _catalog_dir: PathBuf,
    _output_dir: String,
    _api: bool,
    _port: u16,
) -> Result<()> {
    println!("╔═══════════════════════════════════════════════════════════╗");
    println!("║           SQL Extractor Scheduler                         ║");
    println!("╠═══════════════════════════════════════════════════════════╣");
    println!("║                                                           ║");
    println!("║  The scheduler feature is not enabled.                    ║");
    println!("║                                                           ║");
    println!("║  To enable, reinstall with:                               ║");
    println!("║    cargo install --path . --features mssql,delta,ui       ║");
    println!("╚═══════════════════════════════════════════════════════════╝");
    Ok(())
}
