//! Web UI command - launches a web-based catalog editor.

use anyhow::Result;
use std::path::PathBuf;

#[cfg(feature = "ui")]
use {
    crate::api::router::{AppState, build_app_with_fallback},
    axum::{
        body::Body,
        extract::State,
        http::{Response, StatusCode, Uri, header},
        response::IntoResponse,
    },
    rust_embed::RustEmbed,
    rust_sql_extractor::catalog::Catalog,
    std::sync::Arc,
    tokio::net::TcpListener,
    tracing::info,
};

/// Embedded frontend assets (built from ui/dist)
#[cfg(feature = "ui")]
#[derive(RustEmbed)]
#[folder = "ui/dist"]
struct Assets;

#[cfg(feature = "ui")]
fn escape_html_attr(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(feature = "ui")]
fn render_index_html(raw: &[u8], api_token: &str) -> Response<Body> {
    let html = String::from_utf8_lossy(raw);
    let meta_tag = format!(
        r#"<meta name="sql-extractor-token" content="{}">"#,
        escape_html_attr(api_token)
    );
    let injected = if html.contains("</head>") {
        html.replacen("</head>", &format!("    {}\n  </head>", meta_tag), 1)
    } else {
        format!("{}\n{}", meta_tag, html)
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(injected))
        .expect("valid index.html response")
}

/// Serve static files from embedded assets
#[cfg(feature = "ui")]
async fn serve_static(State(state): State<Arc<AppState>>, uri: Uri) -> impl IntoResponse {
    let path = uri.path().trim_start_matches('/');

    // Default to index.html for root or unknown paths (SPA routing)
    let path = if path.is_empty() || !path.contains('.') {
        "index.html"
    } else {
        path
    };

    if path == "index.html" {
        return match Assets::get("index.html") {
            Some(content) => render_index_html(content.data.as_ref(), &state.api_token),
            None => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Body::from("Not Found"))
                .expect("valid 404 response"),
        };
    }

    match Assets::get(path) {
        Some(content) => {
            let mime = mime_guess::from_path(path).first_or_octet_stream();
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, mime.as_ref())
                .body(Body::from(content.data.into_owned()))
                .expect("valid static response")
        }
        None => {
            // Fall back to index.html for SPA routing
            match Assets::get("index.html") {
                Some(content) => render_index_html(content.data.as_ref(), &state.api_token),
                None => Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Body::from("Not Found"))
                    .expect("valid 404 response"),
            }
        }
    }
}

/// Run the UI command
#[cfg(feature = "ui")]
pub async fn run(
    port: u16,
    no_open: bool,
    connection: Option<String>,
    connector_kind: crate::connector_factory::ConnectorKind,
    adbc_driver: Option<String>,
    catalog_dir: PathBuf,
    output_dir: String,
) -> Result<()> {
    use axum::routing::get;
    use rust_sql_extractor::schedule::ScheduleStore;

    // Load or create catalog
    let catalog = Catalog::load(&catalog_dir).await.unwrap_or_else(|_| {
        info!("Creating new catalog at {:?}", catalog_dir);
        Catalog::new(&catalog_dir)
    });

    // Load run store from file (or create new)
    let runs_path = catalog_dir.join("runs.json");
    let run_store = Arc::new(tokio::sync::RwLock::new(
        crate::api::runs::ExtractionRunStore::load_from_file(runs_path, 50).await,
    ));

    // Load schedule store
    let schedules_path = catalog_dir.join("schedules.json");
    let schedule_store = Arc::new(tokio::sync::RwLock::new(
        ScheduleStore::load_from_file(schedules_path).await,
    ));

    // Create scheduler handle before AppState so it can be shared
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

    // Start the cron scheduler for any enabled schedules
    {
        use crate::scheduler::start_scheduler;
        if let Err(e) = start_scheduler(&scheduler, &state).await {
            tracing::warn!("Failed to start scheduler: {}", e);
        }
    }

    // Build router with API and static file serving
    let app = build_app_with_fallback(state.clone(), Some(get(serve_static)));

    // Bind to address
    let addr = format!("127.0.0.1:{}", port);
    let listener = TcpListener::bind(&addr).await?;
    let url = format!("http://{}", addr);

    println!("╔═══════════════════════════════════════════════════════════╗");
    println!("║           SQL Extractor Web UI                            ║");
    println!("╠═══════════════════════════════════════════════════════════╣");
    println!("║                                                           ║");
    println!("║  Server running at: {:<37} ║", url);
    println!("║                                                           ║");
    println!("║  Press Ctrl+C to stop the server                          ║");
    println!("╚═══════════════════════════════════════════════════════════╝");

    // Open browser if requested
    if !no_open && let Err(e) = open::that(&url) {
        eprintln!(
            "Failed to open browser: {}. Please navigate to {} manually.",
            e, url
        );
    }

    // Run server
    axum::serve(listener, app).await?;

    Ok(())
}

/// Placeholder for when UI feature is not enabled
#[cfg(not(feature = "ui"))]
pub async fn run(
    port: u16,
    _no_open: bool,
    _connection: Option<String>,
    _connector_kind: crate::connector_factory::ConnectorKind,
    _adbc_driver: Option<String>,
    _catalog_dir: PathBuf,
    _output_dir: String,
) -> Result<()> {
    println!("╔═══════════════════════════════════════════════════════════╗");
    println!("║           SQL Extractor Web UI                            ║");
    println!("╠═══════════════════════════════════════════════════════════╣");
    println!("║                                                           ║");
    println!("║  The web UI feature is not enabled.                       ║");
    println!("║                                                           ║");
    println!("║  To enable the web UI, reinstall with:                    ║");
    println!("║    cargo install --path . --features mssql,delta,ui       ║");
    println!("║                                                           ║");
    println!(
        "║  Requested port: {}                                    ║",
        port
    );
    println!("╚═══════════════════════════════════════════════════════════╝");

    Ok(())
}
