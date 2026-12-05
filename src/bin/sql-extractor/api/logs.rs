//! Activity logging API for tracking actions and errors in the UI.

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::RwLock;

use super::router::AppState;

/// Log entry level
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Info,
    Success,
    Warning,
    Error,
}

/// A single log entry
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub id: u64,
    pub timestamp: DateTime<Utc>,
    pub level: LogLevel,
    pub action: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
}

/// Activity log that stores entries in memory
pub struct ActivityLog {
    entries: Vec<LogEntry>,
    next_id: u64,
    max_entries: usize,
}

impl ActivityLog {
    pub fn new(max_entries: usize) -> Self {
        Self {
            entries: Vec::new(),
            next_id: 1,
            max_entries,
        }
    }

    pub fn log(
        &mut self,
        level: LogLevel,
        action: impl Into<String>,
        message: impl Into<String>,
        details: Option<String>,
    ) {
        let entry = LogEntry {
            id: self.next_id,
            timestamp: Utc::now(),
            level,
            action: action.into(),
            message: message.into(),
            details,
        };

        self.next_id += 1;
        self.entries.push(entry);

        // Keep only last max_entries
        if self.entries.len() > self.max_entries {
            self.entries.remove(0);
        }
    }

    pub fn info(&mut self, action: impl Into<String>, message: impl Into<String>) {
        self.log(LogLevel::Info, action, message, None);
    }

    pub fn success(&mut self, action: impl Into<String>, message: impl Into<String>) {
        self.log(LogLevel::Success, action, message, None);
    }

    #[allow(dead_code)]
    pub fn warning(&mut self, action: impl Into<String>, message: impl Into<String>) {
        self.log(LogLevel::Warning, action, message, None);
    }

    pub fn error(
        &mut self,
        action: impl Into<String>,
        message: impl Into<String>,
        details: Option<String>,
    ) {
        self.log(LogLevel::Error, action, message, details);
    }

    pub fn entries(&self) -> &[LogEntry] {
        &self.entries
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn since_id(&self, id: u64) -> Vec<&LogEntry> {
        self.entries.iter().filter(|e| e.id > id).collect()
    }
}

/// Response for log entries
#[derive(Serialize)]
pub struct LogsResponse {
    pub entries: Vec<LogEntry>,
    pub total: usize,
    pub last_id: u64,
}

/// Shared activity log type
pub type SharedActivityLog = Arc<RwLock<ActivityLog>>;

/// GET /api/logs - Get all log entries
pub async fn get_logs_from_state(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let log = state.activity_log.read().await;
    let entries = log.entries().to_vec();
    let total = entries.len();
    let last_id = entries.last().map(|e| e.id).unwrap_or(0);

    (
        StatusCode::OK,
        Json(LogsResponse {
            entries,
            total,
            last_id,
        }),
    )
}

/// GET /api/logs/since/:id - Get log entries since given ID (for polling)
pub async fn get_logs_since_from_state(
    State(state): State<Arc<AppState>>,
    Path(since_id): Path<u64>,
) -> impl IntoResponse {
    let log = state.activity_log.read().await;
    let entries: Vec<LogEntry> = log.since_id(since_id).into_iter().cloned().collect();
    let total = entries.len();
    let last_id = entries.last().map(|e| e.id).unwrap_or(since_id);

    (
        StatusCode::OK,
        Json(LogsResponse {
            entries,
            total,
            last_id,
        }),
    )
}

/// DELETE /api/logs - Clear all logs
pub async fn clear_logs_from_state(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let mut log = state.activity_log.write().await;
    log.clear();

    (
        StatusCode::OK,
        Json(serde_json::json!({ "success": true, "message": "Logs cleared" })),
    )
}
