//! Schedule API endpoints for managing recurring extraction jobs.

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use super::router::AppState;
use super::runs::StartExtractionRequest;

// ── DTOs ──────────────────────────────────────────────────────────────────

/// Request to create a new schedule.
#[derive(Deserialize)]
pub struct CreateScheduleRequest {
    pub name: String,
    pub cron_expression: String,
    /// Tables in "Schema.Table" format.
    pub tables: Vec<String>,
}

/// Request to update an existing schedule.
#[derive(Deserialize)]
pub struct UpdateScheduleRequest {
    pub name: Option<String>,
    pub enabled: Option<bool>,
    pub cron_expression: Option<String>,
    pub tables: Option<Vec<String>>,
}

/// API response for a single schedule.
#[derive(Serialize)]
pub struct ScheduleResponse {
    pub id: u64,
    pub name: String,
    pub enabled: bool,
    pub cron_expression: String,
    pub tables: Vec<String>,
    pub created_at: DateTime<Utc>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub next_run_at: Option<DateTime<Utc>>,
}

/// API response for a list of schedules.
#[derive(Serialize)]
pub struct SchedulesListResponse {
    pub schedules: Vec<ScheduleResponse>,
    pub total: usize,
}

impl From<&rust_sql_extractor::schedule::Schedule> for ScheduleResponse {
    fn from(s: &rust_sql_extractor::schedule::Schedule) -> Self {
        Self {
            id: s.id,
            name: s.name.clone(),
            enabled: s.enabled,
            cron_expression: s.cron_expression.clone(),
            tables: s
                .tables
                .iter()
                .map(|(schema, table)| format!("{}.{}", schema, table))
                .collect(),
            created_at: s.created_at,
            last_run_at: s.last_run_at,
            next_run_at: s.next_run_at,
        }
    }
}

// ── Handlers ──────────────────────────────────────────────────────────────

/// GET /api/schedules — list all schedules.
pub async fn list_schedules(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let store = state.schedule_store.read().await;
    let schedules: Vec<ScheduleResponse> =
        store.get_all().iter().map(ScheduleResponse::from).collect();
    let total = schedules.len();
    (
        StatusCode::OK,
        Json(SchedulesListResponse { schedules, total }),
    )
}

/// POST /api/schedules — create a new schedule.
pub async fn create_schedule(
    State(state): State<Arc<AppState>>,
    Json(request): Json<CreateScheduleRequest>,
) -> impl IntoResponse {
    // Validate cron expression
    if let Err(e) = validate_cron(&request.cron_expression) {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        )
            .into_response();
    }

    if request.name.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Schedule name is required" })),
        )
            .into_response();
    }

    // Create in store
    let id = {
        let mut store = state.schedule_store.write().await;
        let id = store.create(rust_sql_extractor::schedule::CreateSchedule {
            name: request.name.clone(),
            cron_expression: request.cron_expression.clone(),
            tables: request.tables.clone(),
        });
        let _ = store.save().await;
        id
    };

    // Register cron job so it starts without a server restart
    #[cfg(feature = "ui")]
    {
        let mut scheduler = state.scheduler.lock().await;
        if let Err(e) = scheduler
            .register_job(id, &request.cron_expression, state.clone())
            .await
        {
            tracing::warn!("Failed to register cron for schedule {}: {}", id, e);
            let mut store = state.schedule_store.write().await;
            store.delete(id);
            let _ = store.save().await;
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("Failed to register schedule cron job: {}", e)
                })),
            )
                .into_response();
        }
    }

    // Compute and store next_run_at
    if let Ok(next) = crate::scheduler::next_cron_occurrence(&request.cron_expression) {
        let mut store = state.schedule_store.write().await;
        store.set_next_run(id, Some(next));
        let _ = store.save().await;
    }

    // Build response (re-read to include next_run_at)
    let response = {
        let store = state.schedule_store.read().await;
        match store.get(id) {
            Some(s) => ScheduleResponse::from(s),
            None => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": "Schedule created but could not be retrieved" })),
                )
                    .into_response();
            }
        }
    };

    state
        .log_success(
            "Schedules",
            format!(
                "Created schedule '{}' (id={}) with cron '{}'",
                request.name, id, request.cron_expression
            ),
        )
        .await;

    (StatusCode::CREATED, Json(response)).into_response()
}

/// GET /api/schedules/:id — get a single schedule.
pub async fn get_schedule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<u64>,
) -> impl IntoResponse {
    let store = state.schedule_store.read().await;
    match store.get(id) {
        Some(s) => (StatusCode::OK, Json(ScheduleResponse::from(s))).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Schedule not found" })),
        )
            .into_response(),
    }
}

/// PATCH /api/schedules/:id — update a schedule.
pub async fn update_schedule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<u64>,
    Json(request): Json<UpdateScheduleRequest>,
) -> impl IntoResponse {
    // Validate cron if provided
    if let Some(ref cron) = request.cron_expression
        && let Err(e) = validate_cron(cron)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        )
            .into_response();
    }

    let needs_cron_update = request.cron_expression.is_some() || request.enabled.is_some();

    // Update in store
    let update_result = {
        let mut store = state.schedule_store.write().await;
        let updated = store.update(
            id,
            rust_sql_extractor::schedule::ScheduleUpdate {
                name: request.name.clone(),
                enabled: request.enabled,
                cron_expression: request.cron_expression.clone(),
                tables: request.tables.clone(),
            },
        );

        if !updated {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "error": "Schedule not found" })),
            )
                .into_response();
        }

        let _ = store.save().await;
        match store.get(id) {
            Some(schedule) => (schedule.cron_expression.clone(), schedule.enabled),
            None => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": "Schedule updated but could not be retrieved" })),
                )
                    .into_response();
            }
        }
    };
    let (cron_expr, enabled) = update_result;

    // Update cron job if cron expression or enabled status changed
    #[cfg(feature = "ui")]
    if needs_cron_update {
        let mut scheduler = state.scheduler.lock().await;
        if enabled {
            if let Err(e) = scheduler.register_job(id, &cron_expr, state.clone()).await {
                tracing::warn!("Failed to update cron for schedule {}: {}", id, e);
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": format!("Failed to register updated cron job: {}", e)
                    })),
                )
                    .into_response();
            }
        } else {
            let _ = scheduler.unregister_job(id).await;
        }
    }

    // Update next_run_at
    {
        let mut store = state.schedule_store.write().await;
        if enabled {
            if let Ok(next) = crate::scheduler::next_cron_occurrence(&cron_expr) {
                store.set_next_run(id, Some(next));
            }
        } else {
            store.set_next_run(id, None);
        }
        let _ = store.save().await;
    }

    // Build response (re-read to include updated next_run_at)
    let response = {
        let store = state.schedule_store.read().await;
        match store.get(id) {
            Some(s) => ScheduleResponse::from(s),
            None => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": "Schedule updated but could not be retrieved" })),
                )
                    .into_response();
            }
        }
    };

    state
        .log_info("Schedules", format!("Updated schedule id={}", id))
        .await;

    (StatusCode::OK, Json(response)).into_response()
}

/// DELETE /api/schedules/:id — delete a schedule.
pub async fn delete_schedule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<u64>,
) -> impl IntoResponse {
    let name = {
        let mut store = state.schedule_store.write().await;
        let name = store.get(id).map(|s| s.name.clone());
        if !store.delete(id) {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "error": "Schedule not found" })),
            )
                .into_response();
        }
        let _ = store.save().await;
        name
    };

    // Remove cron job
    #[cfg(feature = "ui")]
    {
        let mut scheduler = state.scheduler.lock().await;
        let _ = scheduler.unregister_job(id).await;
    }

    if let Some(name) = name {
        state
            .log_info(
                "Schedules",
                format!("Deleted schedule '{}' (id={})", name, id),
            )
            .await;
    }

    (
        StatusCode::OK,
        Json(serde_json::json!({ "success": true, "message": "Schedule deleted" })),
    )
        .into_response()
}

/// POST /api/schedules/:id/trigger — manually trigger a schedule's extraction.
pub async fn trigger_schedule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<u64>,
) -> impl IntoResponse {
    let schedule = {
        let store = state.schedule_store.read().await;
        store.get(id).cloned()
    };

    let schedule = match schedule {
        Some(s) => s,
        None => {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "error": "Schedule not found" })),
            )
                .into_response();
        }
    };

    // Build table list
    let table_strings: Vec<String> = schedule
        .tables
        .iter()
        .map(|(schema, table)| format!("{}.{}", schema, table))
        .collect();

    if table_strings.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Schedule has no tables" })),
        )
            .into_response();
    }

    state
        .log_info(
            "Schedules",
            format!(
                "Manually triggered schedule '{}' — {} tables",
                schedule.name,
                table_strings.len()
            ),
        )
        .await;

    // Delegate to the runs start_extraction handler logic
    let request = StartExtractionRequest {
        tables: Some(table_strings),
        options: None,
    };

    // Reuse the extraction start flow
    super::runs::start_extraction(State(state), Json(request))
        .await
        .into_response()
}

// ── Helpers ──────────────────────────────────────────────────────────────

/// Basic cron expression validation.
fn validate_cron(cron: &str) -> Result<(), String> {
    let fields = cron.split_whitespace().count();
    if fields != 5 {
        return Err(format!(
            "Invalid cron expression '{}': expected 5 fields, got {}",
            cron, fields
        ));
    }
    // Try parsing with cron_parser
    match crate::scheduler::next_cron_occurrence(cron) {
        Ok(_) => Ok(()),
        Err(e) => Err(format!("Invalid cron expression '{}': {}", cron, e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_cron_valid_and_invalid() {
        assert!(validate_cron("0 0 * * *").is_ok());
        assert!(validate_cron("*/15 * * * *").is_ok());
        assert!(validate_cron("invalid cron expression").is_err());
    }
}
