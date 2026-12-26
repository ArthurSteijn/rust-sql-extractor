//! Settings API for application configuration.

use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use super::router::AppState;

/// The application settings
#[derive(Debug, Serialize, Deserialize)]
pub struct AppSettings {
    pub output_dir: String,
    /// Whether a cloud bearer token is currently configured
    pub has_bearer_token: bool,
    /// Whether a Service Principal is configured
    pub has_service_principal: bool,
    /// The configured use_fabric_endpoint value (if any)
    pub use_fabric_endpoint: bool,
    /// Active connector backend ("auto", "tiberius", "postgres", "mysql", "sqlite", "oracle", "adbc")
    pub connector_kind: String,
    /// Optional explicit ADBC driver name or shared library path
    pub adbc_driver: Option<String>,
    /// Whether the binary was compiled with the `adbc` feature
    pub adbc_available: bool,
    /// Whether the binary was compiled with the `postgres` feature
    pub postgres_available: bool,
    /// Whether the binary was compiled with the `mysql` feature
    pub mysql_available: bool,
    /// Whether the binary was compiled with the `sqlite` feature
    pub sqlite_available: bool,
    /// Whether the binary was compiled with the `oracle` feature
    pub oracle_available: bool,
    /// Whether the binary was compiled with the `mssql` feature
    pub mssql_available: bool,
}

/// Request to update settings
#[derive(Debug, Deserialize)]
pub struct UpdateSettingsRequest {
    pub output_dir: String,

    // Auth method 1: Bearer Token
    pub bearer_token: Option<String>,

    // Auth method 2: Service Principal
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub tenant_id: Option<String>,

    pub use_fabric_endpoint: Option<bool>,

    /// Optional connector backend override ("auto", "tiberius", "postgres", "mysql", "sqlite", "oracle", "adbc")
    pub connector_kind: Option<String>,
    /// Optional explicit ADBC driver name or shared library path
    pub adbc_driver: Option<String>,
}

/// Response for settings update
#[derive(Serialize)]
pub struct UpdateSettingsResponse {
    pub success: bool,
    pub message: String,
}

/// Response for token refresh from az CLI
#[derive(Serialize)]
pub struct RefreshTokenResponse {
    pub success: bool,
    pub message: String,
}

/// Compute auth flags from storage options: (has_bearer_token, has_service_principal, use_fabric_endpoint).
/// Service principal requires both client_id and client_secret to be non-empty.
pub fn compute_auth_flags(opts: &std::collections::HashMap<String, String>) -> (bool, bool, bool) {
    let has_bearer_token = opts.get("bearer_token").is_some_and(|v| !v.is_empty());
    let has_service_principal = opts.get("client_id").is_some_and(|v| !v.is_empty())
        && opts.get("client_secret").is_some_and(|v| !v.is_empty());
    let use_fabric_endpoint = opts.get("use_fabric_endpoint").is_some_and(|v| v == "true");
    (has_bearer_token, has_service_principal, use_fabric_endpoint)
}

/// GET /api/settings - Get current application settings
pub async fn get_settings(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let output_dir = state.output_dir.read().await.clone();
    let opts = state.storage_options.read().await;
    let (has_bearer_token, has_service_principal, use_fabric_endpoint) = compute_auth_flags(&opts);
    let connector_kind = (*state
        .connector_kind
        .read()
        .expect("connector_kind lock poisoned"))
    .as_str()
    .to_string();
    let adbc_driver = state
        .adbc_driver
        .read()
        .expect("adbc_driver lock poisoned")
        .clone();

    (
        StatusCode::OK,
        Json(AppSettings {
            output_dir,
            has_bearer_token,
            has_service_principal,
            use_fabric_endpoint,
            connector_kind,
            adbc_driver,
            adbc_available: cfg!(feature = "adbc"),
            postgres_available: cfg!(feature = "postgres"),
            mysql_available: cfg!(feature = "mysql"),
            sqlite_available: cfg!(feature = "sqlite"),
            oracle_available: cfg!(feature = "oracle"),
            mssql_available: cfg!(feature = "mssql"),
        }),
    )
}

/// POST /api/settings - Update application settings
pub async fn set_settings(
    State(state): State<Arc<AppState>>,
    Json(request): Json<UpdateSettingsRequest>,
) -> impl IntoResponse {
    let parsed_connector_kind = if let Some(ref raw) = request.connector_kind {
        match crate::connector_factory::ConnectorKind::parse_str(raw) {
            Some(kind) => Some(kind),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(UpdateSettingsResponse {
                        success: false,
                        message: format!(
                            "Invalid connector_kind '{}'. Expected 'auto', 'tiberius', 'postgres', 'mysql', 'sqlite', 'oracle', or 'adbc'.",
                            raw
                        ),
                    }),
                );
            }
        }
    } else {
        None
    };

    if let Some(kind) = parsed_connector_kind {
        *state
            .connector_kind
            .write()
            .expect("connector_kind lock poisoned") = kind;
    }

    if let Some(ref raw_driver) = request.adbc_driver {
        let trimmed = raw_driver.trim().to_string();
        *state
            .adbc_driver
            .write()
            .expect("adbc_driver lock poisoned") = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        };
    }

    let old_dir = {
        let mut dir = state.output_dir.write().await;
        let old = dir.clone();
        // Strip surrounding whitespace and quote characters that users sometimes
        // accidentally include when pasting a URL (e.g. "https://...")
        let cleaned = request
            .output_dir
            .trim()
            .trim_matches('"')
            .trim_matches('\'')
            .to_string();
        *dir = cleaned;
        old
    };

    // Update storage options for cloud auth only when storage/auth fields are provided
    let update_storage_auth = request.bearer_token.is_some()
        || request.client_id.is_some()
        || request.client_secret.is_some()
        || request.tenant_id.is_some()
        || request.use_fabric_endpoint.is_some();

    if update_storage_auth {
        let mut opts = state.storage_options.write().await;
        opts.clear(); // Clear old auth

        if request.use_fabric_endpoint.unwrap_or(false) {
            opts.insert("use_fabric_endpoint".to_string(), "true".to_string());
            opts.insert("azure_use_fabric_endpoint".to_string(), "true".to_string());
        }

        if let Some(token) = &request.bearer_token
            && !token.is_empty()
        {
            opts.insert("bearer_token".to_string(), token.clone());
            opts.insert("azure_bearer_token".to_string(), token.clone());
        }

        if let Some(cid) = &request.client_id
            && !cid.is_empty()
        {
            opts.insert("client_id".to_string(), cid.clone());
            opts.insert("azure_client_id".to_string(), cid.clone());
            if let Some(sec) = &request.client_secret {
                opts.insert("client_secret".to_string(), sec.clone());
                opts.insert("azure_client_secret".to_string(), sec.clone());
            }
            if let Some(tid) = &request.tenant_id {
                opts.insert("tenant_id".to_string(), tid.clone());
                opts.insert("azure_tenant_id".to_string(), tid.clone());
            }
        }
    }

    state.save_settings().await;

    state
        .log_info(
            "Settings",
            format!(
                "Output directory changed from '{}' to '{}'",
                old_dir, request.output_dir
            ),
        )
        .await;

    (
        StatusCode::OK,
        Json(UpdateSettingsResponse {
            success: true,
            message: "Settings updated successfully".to_string(),
        }),
    )
}

/// POST /api/settings/onelake/refresh-token
/// Invokes `az account get-access-token --resource https://storage.azure.com/`
/// and stores the result as the active bearer token.
pub async fn refresh_onelake_token(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match crate::commands::extract::acquire_az_token().await {
        Ok(token) => {
            let mut opts = state.storage_options.write().await;
            opts.insert("bearer_token".to_string(), token.clone());
            opts.insert("azure_bearer_token".to_string(), token);
            opts.insert("use_fabric_endpoint".to_string(), "true".to_string());
            opts.insert("azure_use_fabric_endpoint".to_string(), "true".to_string());
            drop(opts);

            state.save_settings().await;

            state
                .log_success(
                    "OneLake Auth",
                    "Bearer token refreshed from az CLI successfully",
                )
                .await;

            (
                StatusCode::OK,
                Json(RefreshTokenResponse {
                    success: true,
                    message: "OneLake bearer token refreshed successfully".to_string(),
                }),
            )
        }
        Err(e) => {
            let msg = format!("Failed to acquire token via az CLI: {}", e);
            state.log_error("OneLake Auth", &msg, None).await;
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(RefreshTokenResponse {
                    success: false,
                    message: msg,
                }),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn test_compute_auth_flags_requires_client_secret_for_service_principal() {
        let mut opts = HashMap::new();
        opts.insert("client_id".to_string(), "my-client-id".to_string());
        // Missing client_secret (e.g. after server restart when secret was not persisted)
        let (has_token, has_sp, _) = compute_auth_flags(&opts);
        assert!(!has_token);
        assert!(
            !has_sp,
            "has_service_principal must be false when client_secret is absent"
        );

        opts.insert("client_secret".to_string(), "my-secret".to_string());
        let (_, has_sp_with_secret, _) = compute_auth_flags(&opts);
        assert!(has_sp_with_secret);
    }

    #[test]
    fn test_compute_auth_flags_bearer_and_fabric_endpoint() {
        let mut opts = HashMap::new();
        opts.insert("bearer_token".to_string(), "token123".to_string());
        opts.insert("use_fabric_endpoint".to_string(), "true".to_string());
        let (has_token, has_sp, use_fabric) = compute_auth_flags(&opts);
        assert!(has_token);
        assert!(!has_sp);
        assert!(use_fabric);
    }

    #[test]
    fn test_update_settings_request_connector_fields_are_optional() {
        let minimal: UpdateSettingsRequest =
            serde_json::from_str(r#"{"output_dir":"./output"}"#).unwrap();
        assert_eq!(minimal.output_dir, "./output");
        assert!(minimal.connector_kind.is_none());
        assert!(minimal.adbc_driver.is_none());

        let with_connector: UpdateSettingsRequest = serde_json::from_str(
            r#"{"output_dir":"./output","connector_kind":"adbc","adbc_driver":"mssql"}"#,
        )
        .unwrap();
        assert_eq!(with_connector.connector_kind.as_deref(), Some("adbc"));
        assert_eq!(with_connector.adbc_driver.as_deref(), Some("mssql"));
    }
}
