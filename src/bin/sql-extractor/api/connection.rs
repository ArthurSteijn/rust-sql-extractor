//! Connection management API endpoints.

use crate::connector_factory::{extract_any_database_name, mask_any_connection_string};
use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use super::router::AppState;

async fn ping_connector(
    connector: &dyn rust_sql_extractor::connectors::Connector,
) -> anyhow::Result<()> {
    let query = connector.dialect().build_ping_query();
    let mut stream = connector.query_batches("ping", query, 1);
    if let Some(batch_res) = stream.next().await {
        batch_res?;
    }
    Ok(())
}

/// Response for connection status
#[derive(Serialize)]
pub struct ConnectionStatus {
    pub connected: bool,
    pub connection_string: Option<String>,
    pub database: Option<String>,
    pub error: Option<String>,
}

/// Request to set connection
#[derive(Deserialize)]
pub struct SetConnectionRequest {
    pub connection_string: String,
}

/// Response for set connection
#[derive(Serialize)]
pub struct SetConnectionResponse {
    pub success: bool,
    pub message: String,
    pub database: Option<String>,
}

/// GET /api/connection - Get current connection status
pub async fn get_connection(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let connection = state.connection.read().await;

    match connection.as_ref() {
        Some(conn_str) => {
            // Mask the password in the connection string for display
            let masked = mask_any_connection_string(conn_str);

            // Try to extract database name
            let database = extract_any_database_name(conn_str);

            (
                StatusCode::OK,
                Json(ConnectionStatus {
                    connected: true,
                    connection_string: Some(masked),
                    database,
                    error: None,
                }),
            )
        }
        None => (
            StatusCode::OK,
            Json(ConnectionStatus {
                connected: false,
                connection_string: None,
                database: None,
                error: None,
            }),
        ),
    }
}

/// POST /api/connection - Set and test connection
pub async fn set_connection(
    State(state): State<Arc<AppState>>,
    Json(request): Json<SetConnectionRequest>,
) -> impl IntoResponse {
    let conn_str = request.connection_string.trim().to_string();

    if conn_str.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(SetConnectionResponse {
                success: false,
                message: "Connection string cannot be empty".to_string(),
                database: None,
            }),
        );
    }

    state
        .log_info("Connection", "Testing database connection...")
        .await;

    // Test the connection by trying to discover schema
    let connector = match state.build_connector(&conn_str) {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(SetConnectionResponse {
                    success: false,
                    message: format!("Connector configuration error: {}", e),
                    database: None,
                }),
            );
        }
    };

    // Try a lightweight query to test connectivity across MSSQL / PostgreSQL / ADBC
    match ping_connector(connector.as_ref()).await {
        Ok(_) => {
            let database = extract_any_database_name(&conn_str);

            // Update the connection in state
            {
                let mut connection = state.connection.write().await;
                *connection = Some(conn_str);
            }

            state
                .log_success(
                    "Connection",
                    format!(
                        "Connected to database: {}",
                        database.as_deref().unwrap_or("unknown")
                    ),
                )
                .await;

            (
                StatusCode::OK,
                Json(SetConnectionResponse {
                    success: true,
                    message: "Connection successful".to_string(),
                    database,
                }),
            )
        }
        Err(e) => {
            state
                .log_error("Connection", "Connection failed", Some(format!("{:#}", e)))
                .await;
            (
                StatusCode::BAD_REQUEST,
                Json(SetConnectionResponse {
                    success: false,
                    message: format!("Connection failed: {:#}", e),
                    database: None,
                }),
            )
        }
    }
}

/// POST /api/connection/test - Test connection without saving
pub async fn test_connection(
    State(state): State<Arc<AppState>>,
    Json(request): Json<SetConnectionRequest>,
) -> impl IntoResponse {
    let conn_str = request.connection_string.trim().to_string();

    if conn_str.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(SetConnectionResponse {
                success: false,
                message: "Connection string cannot be empty".to_string(),
                database: None,
            }),
        );
    }

    let connector = match state.build_connector(&conn_str) {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(SetConnectionResponse {
                    success: false,
                    message: format!("Connector configuration error: {}", e),
                    database: None,
                }),
            );
        }
    };

    match ping_connector(connector.as_ref()).await {
        Ok(_) => {
            let database = extract_any_database_name(&conn_str);
            (
                StatusCode::OK,
                Json(SetConnectionResponse {
                    success: true,
                    message: "Connection test successful".to_string(),
                    database,
                }),
            )
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(SetConnectionResponse {
                success: false,
                message: format!("Connection failed: {:#}", e),
                database: None,
            }),
        ),
    }
}

/// DELETE /api/connection - Clear connection
pub async fn clear_connection(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let mut connection = state.connection.write().await;
    *connection = None;

    state
        .log_info("Connection", "Disconnected from database")
        .await;

    (
        StatusCode::OK,
        Json(serde_json::json!({
            "success": true,
            "message": "Connection cleared"
        })),
    )
}
