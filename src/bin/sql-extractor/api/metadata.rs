//! Metadata API endpoints for querying database metadata.

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use rust_sql_extractor::ExtractedBatch;
use rust_sql_extractor::MetadataExtractor;
use rust_sql_extractor::writers::Writer;
use serde::Serialize;
use std::sync::Arc;

use super::router::AppState;

/// Response for table list
#[derive(Serialize)]
pub struct TablesResponse {
    pub tables: Vec<TableInfo>,
    pub total: usize,
}

/// Basic table information
#[derive(Serialize, Clone)]
pub struct TableInfo {
    pub schema: String,
    pub table: String,
    pub full_name: String,
}

/// Detailed table information including columns, keys, etc.
#[derive(Serialize)]
pub struct TableDetailResponse {
    pub schema: String,
    pub table: String,
    pub columns: Vec<serde_json::Value>,
    pub primary_keys: Vec<serde_json::Value>,
    pub foreign_keys: Vec<serde_json::Value>,
    pub indexes: Vec<serde_json::Value>,
    pub cdc_enabled: bool,
    pub change_tracking_enabled: bool,
}

/// Internal writer that collects batches in memory
struct MetadataCollector {
    batches: Vec<ExtractedBatch>,
}

impl MetadataCollector {
    fn new() -> Self {
        Self {
            batches: Vec::new(),
        }
    }

    fn get_rows(&self, table_filter: &str) -> Vec<serde_json::Value> {
        self.batches
            .iter()
            .filter(|b| b.table.contains(table_filter))
            .flat_map(|b| b.rows.iter().map(|r| r.to_json_object()))
            .collect()
    }
}

#[async_trait::async_trait]
impl Writer for MetadataCollector {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> anyhow::Result<()> {
        self.batches.push(batch.clone());
        Ok(())
    }

    async fn finish(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}

/// GET /api/metadata/tables - List all tables
pub async fn list_tables(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let connection = {
        let conn_guard = state.connection.read().await;
        match conn_guard.as_ref() {
            Some(conn) => conn.clone(),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": "No database connection configured. Please set a connection first."
                    })),
                )
                    .into_response();
            }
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
    let extractor = MetadataExtractor::new(connector.as_ref());
    let mut collector = MetadataCollector::new();

    if let Err(e) = extractor.extract_table_metadata(&mut collector).await {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "error": format!("Failed to extract metadata: {}", e)
            })),
        )
            .into_response();
    }

    let tables: Vec<TableInfo> = collector
        .get_rows("table")
        .iter()
        .filter_map(|row| {
            let obj = row.as_object()?;
            let schema = obj.get("schema_name")?.as_str()?.to_string();
            let table = obj.get("table_name")?.as_str()?.to_string();
            Some(TableInfo {
                full_name: format!("{}.{}", schema, table),
                schema,
                table,
            })
        })
        .collect();

    let total = tables.len();
    (StatusCode::OK, Json(TablesResponse { tables, total })).into_response()
}

/// GET /api/metadata/tables/:schema/:table - Get detailed table information
pub async fn get_table_details(
    State(state): State<Arc<AppState>>,
    Path((schema, table)): Path<(String, String)>,
) -> impl IntoResponse {
    let connection = {
        let conn_guard = state.connection.read().await;
        match conn_guard.as_ref() {
            Some(conn) => conn.clone(),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": "No database connection configured. Please set a connection first."
                    })),
                )
                    .into_response();
            }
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
    let extractor = MetadataExtractor::new(connector.as_ref());
    let mut collector = MetadataCollector::new();

    // Extract all metadata types
    let _ = extractor.extract_column_metadata(&mut collector).await;
    let _ = extractor.extract_primary_keys(&mut collector).await;
    let _ = extractor.extract_foreign_keys(&mut collector).await;
    let _ = extractor.extract_indexes(&mut collector).await;
    let _ = extractor.extract_cdc_status(&mut collector).await;
    let _ = extractor
        .extract_change_tracking_status(&mut collector)
        .await;

    // Filter for the specific table
    let columns: Vec<_> = collector
        .get_rows("column")
        .into_iter()
        .filter(|row| {
            row.as_object()
                .map(|o| {
                    o.get("schema_name").and_then(|v| v.as_str()) == Some(&schema)
                        && o.get("table_name").and_then(|v| v.as_str()) == Some(&table)
                })
                .unwrap_or(false)
        })
        .collect();

    let primary_keys: Vec<_> = collector
        .get_rows("primary_key")
        .into_iter()
        .filter(|row| {
            row.as_object()
                .map(|o| {
                    o.get("schema_name").and_then(|v| v.as_str()) == Some(&schema)
                        && o.get("table_name").and_then(|v| v.as_str()) == Some(&table)
                })
                .unwrap_or(false)
        })
        .collect();

    let foreign_keys: Vec<_> = collector
        .get_rows("foreign_key")
        .into_iter()
        .filter(|row| {
            row.as_object()
                .map(|o| {
                    o.get("schema_name").and_then(|v| v.as_str()) == Some(&schema)
                        && o.get("table_name").and_then(|v| v.as_str()) == Some(&table)
                })
                .unwrap_or(false)
        })
        .collect();

    let indexes: Vec<_> = collector
        .get_rows("index")
        .into_iter()
        .filter(|row| {
            row.as_object()
                .map(|o| {
                    o.get("schema_name").and_then(|v| v.as_str()) == Some(&schema)
                        && o.get("table_name").and_then(|v| v.as_str()) == Some(&table)
                })
                .unwrap_or(false)
        })
        .collect();

    let cdc_enabled = collector.get_rows("cdc").iter().any(|row| {
        row.as_object()
            .map(|o| {
                o.get("schema_name").and_then(|v| v.as_str()) == Some(&schema)
                    && o.get("table_name").and_then(|v| v.as_str()) == Some(&table)
                    && o.get("is_cdc_enabled")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false)
            })
            .unwrap_or(false)
    });

    let change_tracking_enabled = collector.get_rows("change_tracking").iter().any(|row| {
        row.as_object()
            .map(|o| {
                o.get("schema_name").and_then(|v| v.as_str()) == Some(&schema)
                    && o.get("table_name").and_then(|v| v.as_str()) == Some(&table)
                    && o.get("is_tracked")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false)
            })
            .unwrap_or(false)
    });

    (
        StatusCode::OK,
        Json(TableDetailResponse {
            schema,
            table,
            columns,
            primary_keys,
            foreign_keys,
            indexes,
            cdc_enabled,
            change_tracking_enabled,
        }),
    )
        .into_response()
}
