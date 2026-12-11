//! Catalog API endpoints for CRUD operations on extraction catalog entries.

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use futures::StreamExt;
use rust_sql_extractor::catalog::{CatalogEntry, CatalogUpdate};
use rust_sql_extractor::extraction_advisor::ExtractionStrategy;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use super::router::AppState;

/// Response wrapper for catalog entries
#[derive(Serialize)]
pub struct CatalogResponse {
    pub entries: Vec<CatalogEntry>,
    pub total: usize,
}

/// Request body for updating a catalog entry
#[derive(Deserialize)]
pub struct UpdateEntryRequest {
    pub enabled: Option<bool>,
    pub priority: Option<i32>,
    pub custom_filter: Option<Option<String>>,
    pub strategy: Option<ExtractionStrategy>,
    pub use_hashing: Option<bool>,
    pub watermark_column: Option<Option<String>>,
    #[serde(default)]
    pub schedule: Option<Option<String>>,
}

/// Response for refresh operation
#[derive(Serialize)]
pub struct RefreshResponse {
    pub success: bool,
    pub message: String,
    pub entries_count: usize,
}

/// GET /api/catalog - List all catalog entries
pub async fn list_entries(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let catalog = state.catalog.read().await;
    let entries: Vec<CatalogEntry> = catalog.entries().to_vec();
    let total = entries.len();

    Json(CatalogResponse { entries, total })
}

/// GET /api/catalog/:schema/:table - Get a single catalog entry
pub async fn get_entry(
    State(state): State<Arc<AppState>>,
    Path((schema, table)): Path<(String, String)>,
) -> impl IntoResponse {
    let catalog = state.catalog.read().await;

    match catalog.find(&schema, &table) {
        Some(entry) => (StatusCode::OK, Json(Some(entry.clone()))).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "error": "Entry not found",
                "schema": schema,
                "table": table
            })),
        )
            .into_response(),
    }
}

/// PATCH /api/catalog/:schema/:table - Update a catalog entry
pub async fn update_entry(
    State(state): State<Arc<AppState>>,
    Path((schema, table)): Path<(String, String)>,
    Json(request): Json<UpdateEntryRequest>,
) -> impl IntoResponse {
    tracing::info!("PATCH /api/catalog/{}/{} - Updating entry", schema, table);
    tracing::debug!(
        "Update request: enabled={:?}, priority={:?}",
        request.enabled,
        request.priority
    );

    let active_connector = {
        let conn_guard = state.connection.read().await;
        conn_guard
            .as_deref()
            .and_then(|c| state.build_connector(c).ok())
    };
    let mut catalog = state.catalog.write().await;

    // Validation: use_hashing requires primary key columns
    if let Some(true) = request.use_hashing
        && let Some(entry) = catalog.find(&schema, &table)
        && entry.primary_key_columns.is_empty()
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "Row Hashing requires Primary Key columns for merge operations",
                "schema": schema,
                "table": table
            })),
        )
            .into_response();
    }

    if let Some(Some(ref filter)) = request.custom_filter {
        let allowed_cols: Option<Vec<String>> = catalog
            .find(&schema, &table)
            .filter(|e| !e.columns.is_empty())
            .map(|e| e.columns.iter().map(|c| c.name.clone()).collect());
        let dialect: &dyn rust_sql_extractor::connectors::SqlDialect = active_connector
            .as_deref()
            .map(|c| c.dialect())
            .unwrap_or(&rust_sql_extractor::connectors::MSSQL_DIALECT);
        if let Err(e) = rust_sql_extractor::filter::compile_custom_filter(
            filter,
            allowed_cols.as_deref(),
            dialect,
        ) {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": e.to_string(),
                    "schema": schema,
                    "table": table
                })),
            )
                .into_response();
        }
    }

    let update = CatalogUpdate {
        enabled: request.enabled,
        priority: request.priority,
        custom_filter: request.custom_filter,
        strategy: request.strategy,
        use_hashing: request.use_hashing,
        watermark_column: request.watermark_column,
        schedule: request.schedule,
    };

    if catalog.update_entry(&schema, &table, update) {
        tracing::info!("Entry {}.{} updated successfully", schema, table);

        // Save changes to disk
        if let Err(e) = catalog.save().await {
            tracing::error!("Failed to save catalog: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "error": format!("Failed to save catalog: {}", e)
                })),
            )
                .into_response();
        }

        // Return updated entry
        match catalog.find(&schema, &table) {
            Some(entry) => (StatusCode::OK, Json(serde_json::json!(entry))).into_response(),
            None => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "error": "Entry disappeared after update"
                })),
            )
                .into_response(),
        }
    } else {
        tracing::warn!("Entry not found: {}.{}", schema, table);
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "error": "Entry not found",
                "schema": schema,
                "table": table
            })),
        )
            .into_response()
    }
}

/// POST /api/catalog/refresh - Refresh catalog from database
pub async fn refresh_catalog(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    state
        .log_info("Refresh", "Starting catalog refresh from database")
        .await;

    // Get connection string
    let connection = {
        let conn_guard = state.connection.read().await;
        match conn_guard.as_ref() {
            Some(conn) => conn.clone(),
            None => {
                state
                    .log_error("Refresh", "No database connection configured", None)
                    .await;
                return (
                    StatusCode::BAD_REQUEST,
                    Json(RefreshResponse {
                        success: false,
                        message:
                            "No database connection configured. Please set a connection first."
                                .to_string(),
                        entries_count: 0,
                    }),
                )
                    .into_response();
            }
        }
    };

    state.log_info("Refresh", "Connecting to database...").await;

    // Create connector
    let connector = match state.build_connector(&connection) {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(RefreshResponse {
                    success: false,
                    message: format!("Connector configuration error: {}", e),
                    entries_count: 0,
                }),
            )
                .into_response();
        }
    };

    state
        .log_info("Refresh", "Extracting metadata from database...")
        .await;

    // Refresh catalog
    let mut catalog = state.catalog.write().await;
    if let Err(e) = catalog.refresh(connector.as_ref()).await {
        let err_msg = format!("Failed to refresh catalog: {}", e);
        state
            .log_error("Refresh", &err_msg, Some(e.to_string()))
            .await;
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(RefreshResponse {
                success: false,
                message: err_msg,
                entries_count: 0,
            }),
        )
            .into_response();
    }

    let count = catalog.len();
    state
        .log_info(
            "Refresh",
            format!("Found {} tables, saving catalog...", count),
        )
        .await;

    // Save to disk
    if let Err(e) = catalog.save().await {
        let err_msg = format!("Failed to save catalog: {}", e);
        state
            .log_error("Refresh", &err_msg, Some(e.to_string()))
            .await;
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(RefreshResponse {
                success: false,
                message: err_msg,
                entries_count: count,
            }),
        )
            .into_response();
    }

    state
        .log_success(
            "Refresh",
            format!("Successfully refreshed {} table entries", count),
        )
        .await;

    (
        StatusCode::OK,
        Json(RefreshResponse {
            success: true,
            message: format!("Refreshed {} entries from database", count),
            entries_count: count,
        }),
    )
        .into_response()
}

/// Request body for bulk schema update
#[derive(Deserialize)]
pub struct BulkSchemaUpdateRequest {
    pub enabled: bool,
}

/// Response for bulk update
#[derive(Serialize)]
pub struct BulkUpdateResponse {
    pub success: bool,
    pub message: String,
    pub updated_count: usize,
}

/// Request body for reset state operation
#[derive(Deserialize)]
pub struct ResetStateRequest {
    /// If true, only clears extraction state (high-water marks, timestamps)
    /// If false, also resets enabled/priority/custom_filter to defaults
    #[serde(default = "default_true_reset")]
    pub preserve_config: bool,
}

fn default_true_reset() -> bool {
    true
}

/// Response for reset state operation
#[derive(Serialize)]
pub struct ResetStateResponse {
    pub success: bool,
    pub message: String,
    pub entries_reset: usize,
}

/// POST /api/catalog/reset-state - Reset extraction state for all entries
pub async fn reset_catalog_state(
    State(state): State<Arc<AppState>>,
    Json(request): Json<ResetStateRequest>,
) -> impl IntoResponse {
    state
        .log_info("Reset", "Resetting catalog extraction state...")
        .await;

    let mut catalog = state.catalog.write().await;
    let entries_count = catalog.len();
    let entries_with_state = catalog.entries_with_state_count();

    catalog.reset_extraction_state(request.preserve_config);

    // Save changes
    if let Err(e) = catalog.save().await {
        let err_msg = format!("Failed to save catalog after reset: {}", e);
        state
            .log_error("Reset", &err_msg, Some(e.to_string()))
            .await;
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ResetStateResponse {
                success: false,
                message: err_msg,
                entries_reset: 0,
            }),
        )
            .into_response();
    }

    let mode = if request.preserve_config {
        "state only"
    } else {
        "full reset"
    };

    state
        .log_success(
            "Reset",
            format!(
                "Reset {} entries ({} had state) - mode: {}",
                entries_count, entries_with_state, mode
            ),
        )
        .await;

    (
        StatusCode::OK,
        Json(ResetStateResponse {
            success: true,
            message: format!(
                "Reset extraction state for {} entries (mode: {})",
                entries_count, mode
            ),
            entries_reset: entries_count,
        }),
    )
        .into_response()
}

/// PATCH /api/catalog/schema/:schema - Bulk update all tables in a schema
pub async fn update_schema(
    State(state): State<Arc<AppState>>,
    Path(schema): Path<String>,
    Json(request): Json<BulkSchemaUpdateRequest>,
) -> impl IntoResponse {
    let mut catalog = state.catalog.write().await;

    let mut updated_count = 0;
    for entry in catalog.entries_mut().iter_mut() {
        if entry.schema == schema {
            entry.enabled = request.enabled;
            updated_count += 1;
        }
    }

    if updated_count == 0 {
        return (
            StatusCode::NOT_FOUND,
            Json(BulkUpdateResponse {
                success: false,
                message: format!("No tables found in schema '{}'", schema),
                updated_count: 0,
            }),
        )
            .into_response();
    }

    // Save changes
    if let Err(e) = catalog.save().await {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(BulkUpdateResponse {
                success: false,
                message: format!("Failed to save catalog: {}", e),
                updated_count,
            }),
        )
            .into_response();
    }

    let action = if request.enabled {
        "enabled"
    } else {
        "disabled"
    };
    state
        .log_success(
            "Catalog",
            format!("{} {} tables in schema '{}'", action, updated_count, schema),
        )
        .await;

    (
        StatusCode::OK,
        Json(BulkUpdateResponse {
            success: true,
            message: format!(
                "{} {} tables in schema '{}'",
                action
                    .chars()
                    .next()
                    .map(|c| c.to_uppercase().to_string())
                    .unwrap_or_default()
                    + &action[1..],
                updated_count,
                schema
            ),
            updated_count,
        }),
    )
        .into_response()
}

/// Default / maximum number of rows returned by the preview endpoint
const PREVIEW_DEFAULT_LIMIT: usize = 100;
const PREVIEW_MAX_LIMIT: usize = 1000;

/// Query parameters for table preview
#[derive(Deserialize, Default)]
pub struct PreviewQuery {
    /// `source` (SQL Server, default) or `target` (extracted Delta table)
    pub side: Option<String>,
    /// Optional WHERE predicate (restricted, AST-validated grammar)
    pub filter: Option<String>,
    /// Max rows to return (default 100, max 1000)
    pub limit: Option<usize>,
}

/// Response for table preview
#[derive(Serialize)]
pub struct PreviewResponse {
    pub schema: String,
    pub table: String,
    pub columns: Vec<String>,
    pub rows: Vec<serde_json::Value>,
    pub total: usize,
    /// `source` or `target`
    pub side: String,
    /// Human-readable reference to where the data came from (server.db.[schema].[table] or Delta URI)
    pub source_ref: String,
    /// The query that was executed
    pub query: String,
    pub limit: usize,
}

fn preview_error(status: StatusCode, msg: String) -> axum::response::Response {
    (status, Json(serde_json::json!({ "error": msg }))).into_response()
}

/// Clamp a requested preview limit into the supported range.
pub fn clamp_preview_limit(limit: Option<usize>) -> usize {
    limit
        .unwrap_or(PREVIEW_DEFAULT_LIMIT)
        .clamp(1, PREVIEW_MAX_LIMIT)
}

/// GET /api/catalog/:schema/:table/preview - Preview sample data from source or target
pub async fn preview_table(
    State(state): State<Arc<AppState>>,
    Path((schema, table)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<PreviewQuery>,
) -> impl IntoResponse {
    let limit = clamp_preview_limit(params.limit);
    let filter = params
        .filter
        .as_deref()
        .map(str::trim)
        .filter(|f| !f.is_empty())
        .map(str::to_string);
    let side = params
        .side
        .as_deref()
        .unwrap_or("source")
        .to_ascii_lowercase();

    match side.as_str() {
        "source" => preview_source(state, schema, table, filter, limit).await,
        "target" => preview_target(state, schema, table, filter, limit).await,
        other => preview_error(
            StatusCode::BAD_REQUEST,
            format!("Invalid side '{}': expected 'source' or 'target'", other),
        ),
    }
}

async fn preview_source(
    state: Arc<AppState>,
    schema: String,
    table: String,
    filter: Option<String>,
    limit: usize,
) -> axum::response::Response {
    let connection = match state.connection.read().await.as_ref() {
        Some(conn) => conn.clone(),
        None => {
            return preview_error(
                StatusCode::BAD_REQUEST,
                "No database connection configured".to_string(),
            );
        }
    };

    let connector = match state.build_connector(&connection) {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("Connector configuration error: {}", e)
                })),
            )
                .into_response();
        }
    };
    let dialect = connector.dialect();

    let quoted_table = match dialect.quote_table(&schema, &table) {
        Ok(q) => q,
        Err(e) => {
            return preview_error(
                StatusCode::BAD_REQUEST,
                format!("Invalid table identifier: {}", e),
            );
        }
    };

    let where_clause = match &filter {
        Some(f) => {
            let allowed: Vec<String> = {
                let catalog = state.catalog.read().await;
                catalog
                    .find(&schema, &table)
                    .map(|e| e.columns.iter().map(|c| c.name.clone()).collect())
                    .unwrap_or_default()
            };
            match rust_sql_extractor::filter::compile_custom_filter(f, Some(&allowed), dialect) {
                Ok(w) => Some(w),
                Err(e) => {
                    return preview_error(
                        StatusCode::BAD_REQUEST,
                        format!("Invalid filter: {}", e),
                    );
                }
            }
        }
        None => None,
    };

    let query = match dialect.build_preview_query(&schema, &table, where_clause.as_deref(), limit) {
        Ok(q) => q,
        Err(e) => {
            return preview_error(
                StatusCode::BAD_REQUEST,
                format!("Invalid preview query: {}", e),
            );
        }
    };

    let server = crate::connector_factory::extract_any_server_name(&connection);
    let database = crate::connector_factory::extract_any_database_name(&connection)
        .unwrap_or_else(|| "?".to_string());
    let source_ref = format!("{}.{}.{}", server, database, quoted_table);

    let mut stream = connector.query_batches(&quoted_table, &query, limit);

    let mut all_rows: Vec<serde_json::Value> = Vec::new();
    let mut columns: Vec<String> = Vec::new();

    while let Some(result) = stream.next().await {
        match result {
            Ok(batch) => {
                if columns.is_empty()
                    && let Some(first_row) = batch.rows.first()
                {
                    columns = first_row.columns().to_vec();
                }
                all_rows.extend(batch.rows.iter().map(|r| r.to_json_object()));
            }
            Err(e) => {
                return preview_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to preview table: {}", e),
                );
            }
        }
    }

    let total = all_rows.len();
    (
        StatusCode::OK,
        Json(PreviewResponse {
            schema,
            table,
            columns,
            rows: all_rows,
            total,
            side: "source".to_string(),
            source_ref,
            query,
            limit,
        }),
    )
        .into_response()
}

async fn preview_target(
    state: Arc<AppState>,
    schema: String,
    table: String,
    filter: Option<String>,
    limit: usize,
) -> axum::response::Response {
    let table_path = {
        let output_dir = state.output_dir.read().await;
        resolve_delta_table_path(&output_dir, &schema, &table)
    };
    let storage_options = state.storage_options.read().await.clone();

    match preview_delta_rows(&table_path, storage_options, filter.as_deref(), limit).await {
        Ok((columns, rows, query)) => {
            let total = rows.len();
            (
                StatusCode::OK,
                Json(PreviewResponse {
                    schema,
                    table,
                    columns,
                    rows,
                    total,
                    side: "target".to_string(),
                    source_ref: table_path,
                    query,
                    limit,
                }),
            )
                .into_response()
        }
        Err(e) => {
            let msg = e.to_string();
            let status = if msg.starts_with("Invalid filter") {
                StatusCode::BAD_REQUEST
            } else if msg.contains("no _delta_log") || msg.contains("Not a Delta table") {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            preview_error(status, format!("Failed to preview target: {}", msg))
        }
    }
}

/// Read up to `limit` rows from a Delta table, optionally filtered, returning
/// `(columns, rows, executed_query)`.
#[cfg(feature = "delta")]
async fn preview_delta_rows(
    path: &str,
    storage_options: std::collections::HashMap<String, String>,
    filter: Option<&str>,
    limit: usize,
) -> anyhow::Result<(Vec<String>, Vec<serde_json::Value>, String)> {
    use deltalake::arrow::datatypes::DataType;
    use deltalake::arrow::util::display::array_value_to_string;
    use deltalake::datafusion::prelude::SessionContext;

    let url = rust_sql_extractor::writers::delta_writer::path_to_url(path)
        .map_err(|e| anyhow::anyhow!("Invalid path {:?}: {}", path, e))?;

    if url.scheme() == "file"
        && let Ok(file_path) = url.to_file_path()
        && !file_path.join("_delta_log").exists()
    {
        return Err(anyhow::anyhow!(
            "Not a Delta table (no _delta_log) - table has not been extracted yet: {:?}",
            file_path
        ));
    }

    let table = if storage_options.is_empty() {
        deltalake::open_table(url).await?
    } else {
        deltalake::open_table_with_storage_options(url, storage_options).await?
    };

    let ctx = SessionContext::new();
    table.update_datafusion_session(&ctx.state())?;
    let provider = table.table_provider().await?;
    let field_names: Vec<String> = provider
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    ctx.register_table("target_table", provider)?;

    let where_clause = match filter {
        Some(f) => {
            let w =
                rust_sql_extractor::connectors::compile_datafusion_filter(f, Some(&field_names))
                    .map_err(|e| anyhow::anyhow!("Invalid filter: {}", e))?;
            format!(" {}", w)
        }
        None => String::new(),
    };
    let query = format!("SELECT * FROM target_table{} LIMIT {}", where_clause, limit);

    let batches = ctx.sql(&query).await?.collect().await?;

    let mut columns: Vec<String> = Vec::new();
    let mut rows: Vec<serde_json::Value> = Vec::new();
    for batch in &batches {
        let schema = batch.schema();
        if columns.is_empty() {
            columns = schema.fields().iter().map(|f| f.name().clone()).collect();
        }
        for row_idx in 0..batch.num_rows() {
            let mut obj = serde_json::Map::with_capacity(batch.num_columns());
            for (col_idx, field) in schema.fields().iter().enumerate() {
                let array = batch.column(col_idx);
                let value = if array.is_null(row_idx) {
                    serde_json::Value::Null
                } else {
                    let s = array_value_to_string(array, row_idx)?;
                    match field.data_type() {
                        DataType::Boolean => s
                            .parse::<bool>()
                            .map(serde_json::Value::Bool)
                            .unwrap_or(serde_json::Value::String(s)),
                        DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64 => s
                            .parse::<i64>()
                            .map(serde_json::Value::from)
                            .unwrap_or(serde_json::Value::String(s)),
                        DataType::Float32 | DataType::Float64 => s
                            .parse::<f64>()
                            .ok()
                            .and_then(serde_json::Number::from_f64)
                            .map(serde_json::Value::Number)
                            .unwrap_or(serde_json::Value::String(s)),
                        _ => serde_json::Value::String(s),
                    }
                };
                obj.insert(field.name().clone(), value);
            }
            rows.push(serde_json::Value::Object(obj));
        }
    }
    if columns.is_empty() {
        columns = field_names;
    }

    let display_query = query.replace("target_table", &format!("delta.`{}`", path));
    Ok((columns, rows, display_query))
}

#[cfg(not(feature = "delta"))]
async fn preview_delta_rows(
    _path: &str,
    _storage_options: std::collections::HashMap<String, String>,
    _filter: Option<&str>,
    _limit: usize,
) -> anyhow::Result<(Vec<String>, Vec<serde_json::Value>, String)> {
    Err(anyhow::anyhow!("Delta feature not enabled"))
}

/// Response for row count comparison
#[derive(Serialize)]
pub struct CompareResponse {
    pub schema: String,
    pub table: String,
    pub source_count: Option<i64>,
    pub target_count: Option<i64>,
    pub match_status: String,
}

/// GET /api/catalog/:schema/:table/compare - Compare source vs target row counts
/// Resolves the Delta table path for comparison.
/// Prioritizes `<output_dir>/<schema>/<table>` (matching `DataExtractor::build_table_path`),
/// and falls back to `<output_dir>/<schema>.<table>` if the directory exists in legacy format.
pub fn resolve_delta_table_path(output_dir: &str, schema: &str, table: &str) -> String {
    if output_dir.contains("://") {
        let sep = if output_dir.ends_with('/') { "" } else { "/" };
        format!("{}{}{}/{}", output_dir, sep, schema, table)
    } else {
        let standard_path = std::path::Path::new(output_dir).join(schema).join(table);
        if standard_path.exists() {
            standard_path.to_string_lossy().into_owned()
        } else {
            let legacy_path =
                std::path::Path::new(output_dir).join(format!("{}.{}", schema, table));
            if legacy_path.exists() {
                legacy_path.to_string_lossy().into_owned()
            } else {
                standard_path.to_string_lossy().into_owned()
            }
        }
    }
}

pub async fn compare_table(
    State(state): State<Arc<AppState>>,
    Path((schema, table)): Path<(String, String)>,
) -> impl IntoResponse {
    // Get source row count from catalog
    let source_count = {
        let catalog = state.catalog.read().await;
        catalog.find(&schema, &table).and_then(|e| e.row_count)
    };

    // Get target row count from Delta table on disk
    let output_dir = state.output_dir.read().await;
    let table_path_str = resolve_delta_table_path(&output_dir, &schema, &table);

    let storage_options = state.storage_options.read().await.clone();
    drop(output_dir);

    let target_count = match count_delta_rows(&table_path_str, storage_options).await {
        Ok(count) => Some(count),
        Err(e) => {
            tracing::warn!("Failed to count Delta rows for {}.{}: {}", schema, table, e);
            None
        }
    };

    let match_status = match (source_count, target_count) {
        (Some(src), Some(tgt)) if src == tgt => "match".to_string(),
        (Some(_), Some(_)) => "mismatch".to_string(),
        (None, None) => "no_data".to_string(),
        _ => "partial".to_string(),
    };

    (
        StatusCode::OK,
        Json(CompareResponse {
            schema,
            table,
            source_count,
            target_count,
            match_status,
        }),
    )
        .into_response()
}

/// Summary stats for compare-all response
#[derive(Serialize)]
pub struct CompareSummary {
    pub total: usize,
    pub matched: usize,
    pub mismatched: usize,
    pub partial: usize,
    pub no_data: usize,
}

/// Response for compare-all
#[derive(Serialize)]
pub struct CompareAllResponse {
    pub tables: Vec<CompareResponse>,
    pub summary: CompareSummary,
}

/// GET /api/catalog/compare-all - Compare source vs target row counts for all tables
pub async fn compare_all(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let entries: Vec<(String, String, Option<i64>)> = {
        let catalog = state.catalog.read().await;
        catalog
            .entries()
            .iter()
            .map(|e| (e.schema.clone(), e.table.clone(), e.row_count))
            .collect()
    };

    let mut tables = Vec::new();

    for (schema, table, source_count) in entries {
        let output_dir_read = state.output_dir.read().await;
        let table_path_str = resolve_delta_table_path(&output_dir_read, &schema, &table);
        let storage_options = state.storage_options.read().await.clone();
        drop(output_dir_read);

        let target_count = match count_delta_rows(&table_path_str, storage_options).await {
            Ok(count) => Some(count),
            Err(e) => {
                tracing::warn!("Failed to count Delta rows for {}.{}: {}", schema, table, e);
                None
            }
        };

        let match_status = match (source_count, target_count) {
            (Some(src), Some(tgt)) if src == tgt => "match".to_string(),
            (Some(_), Some(_)) => "mismatch".to_string(),
            (None, None) => "no_data".to_string(),
            _ => "partial".to_string(),
        };

        tables.push(CompareResponse {
            schema,
            table,
            source_count,
            target_count,
            match_status,
        });
    }

    let summary = CompareSummary {
        total: tables.len(),
        matched: tables.iter().filter(|t| t.match_status == "match").count(),
        mismatched: tables
            .iter()
            .filter(|t| t.match_status == "mismatch")
            .count(),
        partial: tables
            .iter()
            .filter(|t| t.match_status == "partial")
            .count(),
        no_data: tables
            .iter()
            .filter(|t| t.match_status == "no_data")
            .count(),
    };

    (StatusCode::OK, Json(CompareAllResponse { tables, summary })).into_response()
}

/// Count rows in a Delta table at the given path using datafusion
#[cfg(feature = "delta")]
async fn count_delta_rows(
    path: &str,
    storage_options: std::collections::HashMap<String, String>,
) -> anyhow::Result<i64> {
    use deltalake::arrow::array::Int64Array;
    use deltalake::datafusion::prelude::SessionContext;

    let url = rust_sql_extractor::writers::delta_writer::path_to_url(path)
        .map_err(|e| anyhow::anyhow!("Invalid path {:?}: {}", path, e))?;

    // Check if local file exists to skip unnecessary open errors
    if url.scheme() == "file"
        && let Ok(file_path) = url.to_file_path()
        && !file_path.join("_delta_log").exists()
    {
        return Err(anyhow::anyhow!(
            "Not a Delta table (no _delta_log): {:?}",
            file_path
        ));
    }

    let table = if storage_options.is_empty() {
        deltalake::open_table(url).await?
    } else {
        deltalake::open_table_with_storage_options(url, storage_options).await?
    };

    let ctx = SessionContext::new();
    table.update_datafusion_session(&ctx.state())?;
    let provider = table.table_provider().await?;
    ctx.register_table("target_table", provider)?;

    let df = ctx.sql("SELECT COUNT(*) as cnt FROM target_table").await?;
    let batches = df.collect().await?;

    if let Some(batch) = batches.first() {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("Unexpected column type"))?;
        Ok(array.value(0))
    } else {
        Ok(0)
    }
}

#[cfg(not(feature = "delta"))]
async fn count_delta_rows(
    _path: &str,
    _storage_options: std::collections::HashMap<String, String>,
) -> anyhow::Result<i64> {
    Err(anyhow::anyhow!("Delta feature not enabled"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_delta_table_path_remote_and_local() {
        let remote = "abfss://ws@onelake.dfs.fabric.microsoft.com/lake/Files";
        assert_eq!(
            resolve_delta_table_path(remote, "SalesLT", "Customer"),
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lake/Files/SalesLT/Customer"
        );

        let local = "test_output";
        let expected = std::path::Path::new("test_output")
            .join("SalesLT")
            .join("Customer")
            .to_string_lossy()
            .into_owned();
        assert_eq!(
            resolve_delta_table_path(local, "SalesLT", "Customer"),
            expected
        );
    }

    #[test]
    fn test_custom_filter_validation_in_catalog() {
        assert!(rust_sql_extractor::connectors::validate_custom_filter("WHERE id > 10").is_ok());
        assert!(
            rust_sql_extractor::connectors::validate_custom_filter("WHERE 1=1; DROP TABLE users;")
                .is_err()
        );
    }

    #[test]
    fn test_clamp_preview_limit() {
        assert_eq!(clamp_preview_limit(None), 100);
        assert_eq!(clamp_preview_limit(Some(0)), 1);
        assert_eq!(clamp_preview_limit(Some(50_000)), 1000);
    }

    #[test]
    fn test_preview_table_identifier_quoting() {
        let quoted = rust_sql_extractor::connectors::quote_table_identifier("dbo.Users").unwrap();
        assert_eq!(quoted, "[dbo].[Users]");
        assert!(
            rust_sql_extractor::connectors::quote_table_identifier("dbo.Users; DROP TABLE x")
                .is_err()
        );
    }
}
