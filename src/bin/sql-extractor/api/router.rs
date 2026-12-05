//! Router setup and application state for the web UI.

use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{MethodRouter, get, patch, post},
};
use rust_sql_extractor::catalog::Catalog;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;
use tower_http::cors::{Any, CorsLayer};

use super::logs::{ActivityLog, SharedActivityLog};
use super::runs::SharedRunStore;
use super::{catalog, connection, health, logs, metadata, runs, schedules, settings};
use rust_sql_extractor::schedule::SharedScheduleStore;

#[cfg(feature = "ui")]
use crate::scheduler::SharedScheduler;

/// Shared application state
pub struct AppState {
    /// The catalog instance (thread-safe)
    pub catalog: RwLock<Catalog>,
    /// Database connection string (mutable for UI updates)
    pub connection: RwLock<Option<String>>,
    /// Catalog directory path (reserved for future use)
    pub _catalog_dir: PathBuf,
    /// Output directory path
    pub output_dir: RwLock<String>,
    /// Storage options for cloud backends (e.g. OneLake bearer_token, use_fabric_endpoint)
    pub storage_options: RwLock<HashMap<String, String>>,
    /// Activity log for tracking actions
    pub activity_log: SharedActivityLog,
    /// Extraction run store for tracking runs
    pub run_store: SharedRunStore,
    /// Schedule store for managing recurring extraction jobs
    pub schedule_store: SharedScheduleStore,
    /// Connector backend preference and optional explicit ADBC driver path/name
    pub connector_kind: std::sync::RwLock<crate::connector_factory::ConnectorKind>,
    pub adbc_driver: std::sync::RwLock<Option<String>>,
    /// Scheduler handle for dynamic cron job management
    #[cfg(feature = "ui")]
    pub scheduler: SharedScheduler,
    /// Random or env-configured bearer token required on API routes
    pub api_token: String,
}

impl AppState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        catalog: Catalog,
        connection: Option<String>,
        connector_kind: crate::connector_factory::ConnectorKind,
        adbc_driver: Option<String>,
        catalog_dir: PathBuf,
        output_dir: String,
        run_store: SharedRunStore,
        schedule_store: SharedScheduleStore,
        #[cfg(feature = "ui")] scheduler: SharedScheduler,
    ) -> Self {
        let api_token = std::env::var("SQL_EXTRACTOR_API_TOKEN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                format!(
                    "{}{}",
                    uuid::Uuid::new_v4().simple(),
                    uuid::Uuid::new_v4().simple()
                )
            });

        Self {
            catalog: RwLock::new(catalog),
            connection: RwLock::new(connection),
            _catalog_dir: catalog_dir,
            output_dir: RwLock::new(output_dir),
            storage_options: RwLock::new(HashMap::new()),
            activity_log: Arc::new(RwLock::new(ActivityLog::new(500))),
            run_store,
            schedule_store,
            connector_kind: std::sync::RwLock::new(connector_kind),
            adbc_driver: std::sync::RwLock::new(adbc_driver),
            #[cfg(feature = "ui")]
            scheduler,
            api_token,
        }
    }

    /// Override the API session token (useful in tests).
    #[allow(dead_code)]
    pub fn with_api_token(mut self, token: impl Into<String>) -> Self {
        self.api_token = token.into();
        self
    }

    pub fn build_connector(
        &self,
        conn_str: &str,
    ) -> anyhow::Result<Arc<dyn rust_sql_extractor::connectors::Connector>> {
        let kind = *self
            .connector_kind
            .read()
            .expect("connector_kind lock poisoned");
        let driver = self
            .adbc_driver
            .read()
            .expect("adbc_driver lock poisoned")
            .clone();
        crate::connector_factory::create_connector(conn_str, kind, driver.as_deref())
    }

    /// Log an info message
    pub async fn log_info(&self, action: impl Into<String>, message: impl Into<String>) {
        let mut log = self.activity_log.write().await;
        log.info(action, message);
    }

    /// Log a success message
    pub async fn log_success(&self, action: impl Into<String>, message: impl Into<String>) {
        let mut log = self.activity_log.write().await;
        log.success(action, message);
    }

    /// Log a warning message
    pub async fn log_warning(&self, action: impl Into<String>, message: impl Into<String>) {
        let mut log = self.activity_log.write().await;
        log.warning(action, message);
    }

    /// Log an error message
    pub async fn log_error(
        &self,
        action: impl Into<String>,
        message: impl Into<String>,
        details: Option<String>,
    ) {
        let mut log = self.activity_log.write().await;
        log.error(action, message, details);
    }

    /// Load storage options (like Azure SPN credentials) and connector preferences from disk
    pub async fn load_settings(&self) {
        let path = self._catalog_dir.join("settings.json");
        if let Ok(data) = tokio::fs::read_to_string(&path).await
            && let Ok(mut saved) = serde_json::from_str::<HashMap<String, String>>(&data)
        {
            if let Some(kind_str) = saved.remove("_connector_kind")
                && let Some(parsed) = crate::connector_factory::ConnectorKind::parse_str(&kind_str)
            {
                let mut kind_guard = self
                    .connector_kind
                    .write()
                    .expect("connector_kind lock poisoned");
                if *kind_guard == crate::connector_factory::ConnectorKind::Auto {
                    *kind_guard = parsed;
                }
            }
            if let Some(driver) = saved.remove("_adbc_driver") {
                let trimmed = driver.trim().to_string();
                if !trimmed.is_empty() {
                    let mut driver_guard =
                        self.adbc_driver.write().expect("adbc_driver lock poisoned");
                    if driver_guard.is_none() {
                        *driver_guard = Some(trimmed);
                    }
                }
            }

            let mut opts = self.storage_options.write().await;
            *opts = saved;
        }
    }

    /// Save storage options and connector preferences to disk, omitting sensitive secret keys
    pub async fn save_settings(&self) {
        let path = self._catalog_dir.join("settings.json");
        let opts = self.storage_options.read().await;
        let sensitive_keys = [
            "bearer_token",
            "azure_bearer_token",
            "client_secret",
            "azure_client_secret",
        ];
        let mut sanitized: HashMap<String, String> = opts
            .iter()
            .filter(|(k, _)| {
                let lower = k.to_lowercase();
                !sensitive_keys.iter().any(|s| lower == *s)
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        drop(opts);

        let kind = *self
            .connector_kind
            .read()
            .expect("connector_kind lock poisoned");
        sanitized.insert("_connector_kind".to_string(), kind.as_str().to_string());
        if let Some(driver) = self
            .adbc_driver
            .read()
            .expect("adbc_driver lock poisoned")
            .clone()
        {
            let trimmed = driver.trim().to_string();
            if !trimmed.is_empty() {
                sanitized.insert("_adbc_driver".to_string(), trimmed);
            }
        }

        let dir = &self._catalog_dir;
        let _ = rust_sql_extractor::storage_io::with_dir_lock(dir, || async {
            rust_sql_extractor::storage_io::atomic_write_json(&path, &sanitized).await
        })
        .await;
    }
}

/// Build the API router
pub fn api_router() -> Router<Arc<AppState>> {
    Router::new()
        // Health
        .route("/health", get(health::health_check))
        // Connection endpoints - combine methods on same path
        .route(
            "/connection",
            get(connection::get_connection)
                .post(connection::set_connection)
                .delete(connection::clear_connection),
        )
        .route("/connection/test", post(connection::test_connection))
        // Catalog endpoints - combine GET and PATCH on same path
        .route("/catalog", get(catalog::list_entries))
        .route("/catalog/refresh", post(catalog::refresh_catalog))
        .route("/catalog/reset-state", post(catalog::reset_catalog_state))
        .route("/catalog/compare-all", get(catalog::compare_all))
        .route("/catalog/schema/{schema}", patch(catalog::update_schema))
        .route(
            "/catalog/{schema}/{table}",
            get(catalog::get_entry).patch(catalog::update_entry),
        )
        .route(
            "/catalog/{schema}/{table}/preview",
            get(catalog::preview_table),
        )
        .route(
            "/catalog/{schema}/{table}/compare",
            get(catalog::compare_table),
        )
        .route("/catalog/{schema}/{table}/runs", get(runs::get_table_runs))
        // Metadata endpoints
        .route("/metadata/tables", get(metadata::list_tables))
        .route(
            "/metadata/tables/{schema}/{table}",
            get(metadata::get_table_details),
        )
        // Logs endpoints - combine methods on same path
        .route(
            "/logs",
            get(logs::get_logs_from_state).delete(logs::clear_logs_from_state),
        )
        .route("/logs/since/{id}", get(logs::get_logs_since_from_state))
        // Extraction runs endpoints - combine methods on same path
        .route("/runs", get(runs::get_runs).delete(runs::clear_runs))
        .route("/runs/start", post(runs::start_extraction))
        .route("/runs/latest", get(runs::get_latest_run))
        .route("/runs/{id}", get(runs::get_run))
        // Schedule endpoints
        .route(
            "/schedules",
            get(schedules::list_schedules).post(schedules::create_schedule),
        )
        .route(
            "/schedules/{id}",
            get(schedules::get_schedule)
                .patch(schedules::update_schedule)
                .delete(schedules::delete_schedule),
        )
        .route("/schedules/{id}/trigger", post(schedules::trigger_schedule))
        // Settings endpoints
        .route(
            "/settings",
            get(settings::get_settings).post(settings::set_settings),
        )
        .route(
            "/settings/onelake/refresh-token",
            post(settings::refresh_onelake_token),
        )
}

/// Fallback handler for unmatched routes - logs the request for debugging
async fn fallback_handler(request: Request) -> impl IntoResponse {
    let method = request.method().clone();
    let uri = request.uri().clone();
    tracing::warn!("FALLBACK: Unmatched route - {} {}", method, uri);
    (
        StatusCode::NOT_FOUND,
        format!("Route not found: {} {}", method, uri),
    )
}

/// Check whether an HTTP `Origin` header value is allowed by CORS policy.
/// Allows `http(s)://localhost(:port)` and `http(s)://127.0.0.1(:port)` on any port,
/// plus any comma-separated origins configured in `CORS_ALLOWED_ORIGINS`.
pub fn is_allowed_cors_origin(origin: &str) -> bool {
    let extra = std::env::var("CORS_ALLOWED_ORIGINS").ok();
    is_allowed_cors_origin_with_extra(origin, extra.as_deref())
}

/// Testable helper for [`is_allowed_cors_origin`] that accepts an optional
/// comma-separated list of extra allowed origins.
pub fn is_allowed_cors_origin_with_extra(origin: &str, extra_origins: Option<&str>) -> bool {
    let trimmed = origin.trim();
    for prefix in &[
        "http://localhost",
        "https://localhost",
        "http://127.0.0.1",
        "https://127.0.0.1",
    ] {
        if let Some(rest) = trimmed.strip_prefix(prefix)
            && (rest.is_empty()
                || (rest.starts_with(':')
                    && !rest[1..].is_empty()
                    && rest[1..].chars().all(|c| c.is_ascii_digit())))
        {
            return true;
        }
    }

    if let Some(extra) = extra_origins {
        for allowed in extra.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()) {
            if allowed == trimmed {
                return true;
            }
        }
    }

    false
}

/// Extract the bare hostname (lowercased, without port) from an HTTP `Host` header value
/// or an origin string (e.g. `https://custom.corp.internal:8443`).
fn extract_hostname(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .unwrap_or(trimmed);
    let authority = without_scheme.split('/').next()?.trim();
    if authority.is_empty() {
        return None;
    }

    if let Some(rest) = authority.strip_prefix('[') {
        let close = rest.find(']')?;
        let ipv6_host = &authority[..=close + 1];
        let after = &rest[close + 1..];
        if !after.is_empty() {
            let port = after.strip_prefix(':')?;
            if port.is_empty() || !port.chars().all(|c| c.is_ascii_digit()) {
                return None;
            }
        }
        return Some(ipv6_host);
    }

    if let Some((host, port)) = authority.split_once(':') {
        if host.is_empty() || port.is_empty() || !port.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        Some(host)
    } else {
        Some(authority)
    }
}

/// Check whether an HTTP `Host` header is allowed (blocks DNS rebinding attacks).
pub fn is_allowed_host(host_header: &str, extra_origins: Option<&str>) -> bool {
    let Some(host) = extract_hostname(host_header) else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "[::1]" {
        return true;
    }
    if let Some(extra) = extra_origins {
        for allowed in extra.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()) {
            if let Some(allowed_host) = extract_hostname(allowed)
                && host.eq_ignore_ascii_case(allowed_host)
            {
                return true;
            }
        }
    }
    false
}

/// Constant-time byte slice comparison to prevent timing side-channels on token checks.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Middleware rejecting requests whose `Host` header is not localhost / configured origin.
async fn require_allowed_host(req: Request, next: Next) -> Response {
    let extra = std::env::var("CORS_ALLOWED_ORIGINS").ok();
    let host_ok = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|h| is_allowed_host(h, extra.as_deref()));

    if !host_ok {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({ "error": "Invalid Host header" })),
        )
            .into_response();
    }

    next.run(req).await
}

/// Middleware requiring `X-Api-Token` or `Authorization: Bearer` on `/api/*` routes (except `/health`).
async fn require_api_token(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path();
    if path == "/health" || path == "/api/health" {
        return next.run(req).await;
    }

    let provided = req
        .headers()
        .get("x-api-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .or_else(|| {
            req.headers()
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| {
                    v.strip_prefix("Bearer ")
                        .or_else(|| v.strip_prefix("bearer "))
                })
                .map(str::trim)
        });

    let authorized =
        provided.is_some_and(|tok| constant_time_eq(tok.as_bytes(), state.api_token.as_bytes()));

    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "error": "Missing or invalid API token" })),
        )
            .into_response();
    }

    next.run(req).await
}

/// Build the full application router with Host guard, API token auth, and CORS support.
pub fn build_app(state: Arc<AppState>) -> Router {
    build_app_with_fallback(state, None)
}

/// Build the full application router with an optional fallback handler (e.g. static SPA assets).
pub fn build_app_with_fallback(
    state: Arc<AppState>,
    fallback: Option<MethodRouter<Arc<AppState>>>,
) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(tower_http::cors::AllowOrigin::predicate(
            |origin, _req_parts| origin.to_str().map(is_allowed_cors_origin).unwrap_or(false),
        ))
        .allow_methods(Any)
        .allow_headers(Any);

    // Log routes for debugging
    tracing::info!("Building API router with routes:");
    tracing::info!("  GET|PATCH /api/catalog/{{schema}}/{{table}}");

    let api = api_router()
        .fallback(fallback_handler)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_api_token,
        ));

    let mut app = Router::new().nest("/api", api);
    if let Some(fb) = fallback {
        app = app.fallback(fb);
    }

    app.layer(cors)
        .layer(middleware::from_fn(require_allowed_host))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_sql_extractor::catalog::Catalog;
    use rust_sql_extractor::schedule::ScheduleStore;

    #[test]
    fn test_is_allowed_cors_origin_allows_any_localhost_port_and_rejects_external() {
        assert!(is_allowed_cors_origin("http://localhost:5173"));
        assert!(is_allowed_cors_origin("http://localhost:3000"));
        assert!(is_allowed_cors_origin("http://127.0.0.1:9090"));
        assert!(is_allowed_cors_origin("https://localhost:8443"));
        assert!(!is_allowed_cors_origin("http://localhost:"));
        assert!(!is_allowed_cors_origin("http://localhost.evil.com"));
        assert!(!is_allowed_cors_origin("https://evil.example.com"));
    }

    #[test]
    fn test_is_allowed_cors_origin_env_var() {
        let extra = Some("https://custom.corp.internal, http://app.example.com");
        assert!(is_allowed_cors_origin_with_extra(
            "https://custom.corp.internal",
            extra
        ));
        assert!(is_allowed_cors_origin_with_extra(
            "http://app.example.com",
            extra
        ));
        assert!(!is_allowed_cors_origin_with_extra(
            "https://unauthorized.com",
            extra
        ));
    }

    #[tokio::test]
    async fn test_save_settings_redacts_secrets() {
        let temp_dir = std::env::temp_dir().join(format!("test_settings_{}", uuid::Uuid::new_v4()));
        let _ = tokio::fs::create_dir_all(&temp_dir).await;

        let catalog = Catalog::new(temp_dir.join("catalog.json"));
        let run_store = Arc::new(RwLock::new(runs::ExtractionRunStore::new(10)));
        let schedule_store = Arc::new(RwLock::new(ScheduleStore::new(
            temp_dir.join("schedules.json"),
        )));
        #[cfg(feature = "ui")]
        let scheduler = Arc::new(tokio::sync::Mutex::new(
            crate::scheduler::SchedulerHandle::new().await.unwrap(),
        ));

        let state = AppState::new(
            catalog,
            None,
            crate::connector_factory::ConnectorKind::Auto,
            None,
            temp_dir.clone(),
            temp_dir.to_string_lossy().to_string(),
            run_store,
            schedule_store,
            #[cfg(feature = "ui")]
            scheduler,
        );

        {
            let mut opts = state.storage_options.write().await;
            opts.insert("account".to_string(), "myaccount".to_string());
            opts.insert("bearer_token".to_string(), "secret-token".to_string());
            opts.insert(
                "azure_bearer_token".to_string(),
                "secret-token-azure".to_string(),
            );
            opts.insert("client_secret".to_string(), "secret-client".to_string());
            opts.insert(
                "azure_client_secret".to_string(),
                "secret-azure-client".to_string(),
            );
        }

        state.save_settings().await;

        let settings_path = temp_dir.join("settings.json");
        let content = tokio::fs::read_to_string(&settings_path).await.unwrap();
        assert!(content.contains("myaccount"));
        assert!(!content.contains("secret-token"));
        assert!(!content.contains("bearer_token"));
        assert!(!content.contains("azure_bearer_token"));
        assert!(!content.contains("client_secret"));
        assert!(!content.contains("azure_client_secret"));

        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
    }

    #[test]
    fn test_is_allowed_host() {
        assert!(is_allowed_host("localhost", None));
        assert!(is_allowed_host("localhost:8080", None));
        assert!(is_allowed_host("127.0.0.1:3000", None));
        assert!(is_allowed_host("[::1]:8080", None));
        assert!(!is_allowed_host("evil.com", None));
        assert!(!is_allowed_host("localhost.evil.com:8080", None));
        assert!(!is_allowed_host("localhost:", None));
        assert!(is_allowed_host(
            "custom.corp.internal:8443",
            Some("https://custom.corp.internal")
        ));
    }

    async fn send_raw_http(addr: std::net::SocketAddr, request: &str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[tokio::test]
    async fn test_host_guard_and_api_token_auth() {
        let temp_dir = std::env::temp_dir().join(format!("test_auth_{}", uuid::Uuid::new_v4()));
        let _ = tokio::fs::create_dir_all(&temp_dir).await;

        let catalog = Catalog::new(&temp_dir);
        let run_store = Arc::new(RwLock::new(runs::ExtractionRunStore::new(10)));
        let schedule_store = Arc::new(RwLock::new(ScheduleStore::new(
            temp_dir.join("schedules.json"),
        )));
        #[cfg(feature = "ui")]
        let scheduler = Arc::new(tokio::sync::Mutex::new(
            crate::scheduler::SchedulerHandle::new().await.unwrap(),
        ));

        let state = Arc::new(
            AppState::new(
                catalog,
                None,
                crate::connector_factory::ConnectorKind::Auto,
                None,
                temp_dir.clone(),
                temp_dir.to_string_lossy().to_string(),
                run_store,
                schedule_store,
                #[cfg(feature = "ui")]
                scheduler,
            )
            .with_api_token("secret-test-token-123"),
        );

        let app = build_app(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        // 1. Disallowed Host -> 403
        let resp = send_raw_http(
            addr,
            "GET /api/health HTTP/1.1\r\nHost: evil.example.com\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 403"), "got: {resp}");

        // 2. /api/health allowed without token -> 200
        let resp = send_raw_http(
            addr,
            "GET /api/health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200"), "got: {resp}");

        // 3. Protected endpoint without token -> 401
        let resp = send_raw_http(
            addr,
            "GET /api/catalog HTTP/1.1\r\nHost: localhost:8080\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 401"), "got: {resp}");

        // 4. Protected endpoint with wrong token -> 401
        let resp = send_raw_http(
            addr,
            "GET /api/catalog HTTP/1.1\r\nHost: localhost:8080\r\nX-Api-Token: wrong\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 401"), "got: {resp}");

        // 5. Protected endpoint with X-Api-Token -> 200
        let resp = send_raw_http(
            addr,
            "GET /api/catalog HTTP/1.1\r\nHost: localhost:8080\r\nX-Api-Token: secret-test-token-123\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200"), "got: {resp}");

        // 6. Protected endpoint with Authorization: Bearer -> 200
        let resp = send_raw_http(
            addr,
            "GET /api/catalog HTTP/1.1\r\nHost: 127.0.0.1:8080\r\nAuthorization: Bearer secret-test-token-123\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200"), "got: {resp}");

        server.abort();
        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
    }
}
