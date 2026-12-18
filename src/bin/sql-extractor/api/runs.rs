//! Extraction runs API for tracking data extraction jobs and results.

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

/// Status of an extraction run
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Pending,
    Running,
    Completed,
    Failed,
}

/// Result for a single table extraction
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableResult {
    pub schema: String,
    pub table: String,
    pub status: RunStatus,
    pub rows_processed: usize,
    pub total_rows: Option<usize>,
    pub rows_extracted: Option<usize>,
    pub error: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    /// Duration of extraction in seconds (computed from started_at and completed_at)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_seconds: Option<f64>,
    /// The SQL query used for extraction
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    /// The extraction strategy used (CDC, ChangeTracking, Watermark, FullExtract)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,
}

/// Extraction options configurable per API run
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ExtractionOptionsDto {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force_full: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track_deletes: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_reseed_on_gap: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_file_size_mb: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partitions: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parquet_compression: Option<String>,
}

impl ExtractionOptionsDto {
    pub fn to_extraction_options(
        &self,
    ) -> Result<rust_sql_extractor::data_extractor::ExtractionOptions, String> {
        let mut opts = rust_sql_extractor::data_extractor::ExtractionOptions::default();

        if let Some(batch_size) = self.batch_size {
            if !(1_000..=1_000_000).contains(&batch_size) {
                return Err(format!(
                    "batch_size must be between 1,000 and 1,000,000 (got {})",
                    batch_size
                ));
            }
            opts.batch_size = batch_size;
        }

        if let Some(concurrency) = self.concurrency {
            if !(1..=16).contains(&concurrency) {
                return Err(format!(
                    "concurrency must be between 1 and 16 (got {})",
                    concurrency
                ));
            }
            opts.concurrency = concurrency;
        }

        if let Some(force_full) = self.force_full {
            opts.force_full = force_full;
        }
        if let Some(track_deletes) = self.track_deletes {
            opts.track_deletes = track_deletes;
        }
        if let Some(auto_reseed_on_gap) = self.auto_reseed_on_gap {
            opts.auto_reseed_on_gap = auto_reseed_on_gap;
        }
        if let Some(mb) = self.target_file_size_mb {
            if mb > 4096 {
                return Err(format!(
                    "target_file_size_mb must be between 0 and 4096 (got {})",
                    mb
                ));
            }
            opts.target_file_size_mb = Some(mb);
        }
        if let Some(partitions) = self.partitions {
            if !(1..=32).contains(&partitions) {
                return Err(format!(
                    "partitions must be between 1 and 32 (got {})",
                    partitions
                ));
            }
            opts.partitions = partitions;
        }
        if let Some(ref codec) = self.parquet_compression {
            opts.parquet_compression = codec
                .parse::<rust_sql_extractor::ParquetCompression>()
                .map_err(|e| e.to_string())?;
        }

        Ok(opts)
    }

    pub fn is_empty(&self) -> bool {
        self.batch_size.is_none()
            && self.concurrency.is_none()
            && self.force_full.is_none()
            && self.track_deletes.is_none()
            && self.auto_reseed_on_gap.is_none()
            && self.target_file_size_mb.is_none()
            && self.partitions.is_none()
            && self.parquet_compression.is_none()
    }
}

/// A single extraction run
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionRun {
    pub id: u64,
    pub status: RunStatus,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub tables_total: usize,
    pub tables_completed: usize,
    pub tables_failed: usize,
    pub rows_total: usize,
    pub table_results: Vec<TableResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<ExtractionOptionsDto>,
}

impl ExtractionRun {
    /// Compute duration in seconds for API responses
    pub fn duration_seconds(&self) -> Option<i64> {
        self.completed_at
            .map(|end| (end - self.started_at).num_seconds())
    }
}

impl ExtractionRun {
    pub fn new(id: u64, tables: Vec<(String, String, Option<usize>)>) -> Self {
        let table_results: Vec<TableResult> = tables
            .into_iter()
            .map(|(schema, table, total_rows)| TableResult {
                schema,
                table,
                status: RunStatus::Pending,
                rows_processed: 0,
                total_rows,
                rows_extracted: None,
                error: None,
                started_at: None,
                completed_at: None,
                duration_seconds: None,
                query: None,
                strategy: None,
            })
            .collect();

        let tables_total = table_results.len();

        Self {
            id,
            status: RunStatus::Pending,
            started_at: Utc::now(),
            completed_at: None,
            tables_total,
            tables_completed: 0,
            tables_failed: 0,
            rows_total: 0,
            table_results,
            options: None,
        }
    }

    pub fn start_table(&mut self, schema: &str, table: &str) {
        if self.status == RunStatus::Pending {
            self.status = RunStatus::Running;
        }

        if let Some(result) = self
            .table_results
            .iter_mut()
            .find(|r| r.schema == schema && r.table == table)
        {
            result.status = RunStatus::Running;
            result.started_at = Some(Utc::now());
        }
    }

    pub fn complete_table(
        &mut self,
        schema: &str,
        table: &str,
        rows: usize,
        query: Option<String>,
        strategy: Option<String>,
    ) {
        if let Some(result) = self
            .table_results
            .iter_mut()
            .find(|r| r.schema == schema && r.table == table)
        {
            result.status = RunStatus::Completed;
            result.rows_extracted = Some(rows);
            let completed_at = Utc::now();
            result.completed_at = Some(completed_at);
            // Compute duration if we have a start time
            if let Some(started) = result.started_at {
                let duration = (completed_at - started).num_milliseconds() as f64 / 1000.0;
                result.duration_seconds = Some(duration);
            }
            result.query = query;
            result.strategy = strategy;
        }

        self.tables_completed += 1;
        self.rows_total += rows;
        self.check_completion();
    }

    pub fn fail_table(&mut self, schema: &str, table: &str, error: String, query: Option<String>) {
        if let Some(result) = self
            .table_results
            .iter_mut()
            .find(|r| r.schema == schema && r.table == table)
        {
            result.status = RunStatus::Failed;
            result.error = Some(error);
            let completed_at = Utc::now();
            result.completed_at = Some(completed_at);
            // Compute duration if we have a start time
            if let Some(started) = result.started_at {
                let duration = (completed_at - started).num_milliseconds() as f64 / 1000.0;
                result.duration_seconds = Some(duration);
            }
            result.query = query;
        }

        self.tables_failed += 1;
        self.check_completion();
    }

    pub fn update_table_progress(
        &mut self,
        schema: &str,
        table: &str,
        rows_processed: usize,
        total_rows: Option<usize>,
    ) {
        if let Some(result) = self
            .table_results
            .iter_mut()
            .find(|r| r.schema == schema && r.table == table)
        {
            result.rows_processed = rows_processed;
            if total_rows.is_some() {
                result.total_rows = total_rows;
            }
        }
    }

    fn check_completion(&mut self) {
        if self.tables_completed + self.tables_failed >= self.tables_total {
            self.completed_at = Some(Utc::now());
            self.status = if self.tables_failed > 0 && self.tables_completed == 0 {
                RunStatus::Failed
            } else {
                RunStatus::Completed
            };
        }
    }
}

/// Storage for extraction runs with file persistence
pub struct ExtractionRunStore {
    runs: Vec<ExtractionRun>,
    next_id: u64,
    max_runs: usize,
    file_path: Option<std::path::PathBuf>,
}

/// Serializable format for runs file
#[derive(Serialize, Deserialize)]
struct RunsFile {
    next_id: u64,
    runs: Vec<ExtractionRun>,
}

impl ExtractionRunStore {
    #[allow(dead_code)]
    pub fn new(max_runs: usize) -> Self {
        Self {
            runs: Vec::new(),
            next_id: 1,
            max_runs,
            file_path: None,
        }
    }

    /// Load runs from a file, or create a new store if file doesn't exist
    pub async fn load_from_file(path: impl Into<std::path::PathBuf>, max_runs: usize) -> Self {
        let path = path.into();

        match tokio::fs::read_to_string(&path).await {
            Ok(contents) => match serde_json::from_str::<RunsFile>(&contents) {
                Ok(data) => {
                    tracing::info!("Loaded {} runs from {}", data.runs.len(), path.display());
                    Self {
                        runs: data.runs,
                        next_id: data.next_id,
                        max_runs,
                        file_path: Some(path),
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to parse runs file: {}, starting fresh", e);
                    Self {
                        runs: Vec::new(),
                        next_id: 1,
                        max_runs,
                        file_path: Some(path),
                    }
                }
            },
            Err(_) => {
                tracing::info!("No runs file found at {}, starting fresh", path.display());
                Self {
                    runs: Vec::new(),
                    next_id: 1,
                    max_runs,
                    file_path: Some(path),
                }
            }
        }
    }

    /// Save runs to file (if file_path is set) atomically under directory lock.
    pub async fn save(&self) -> anyhow::Result<()> {
        if let Some(ref path) = self.file_path {
            let data = RunsFile {
                next_id: self.next_id,
                runs: self.runs.clone(),
            };
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                rust_sql_extractor::storage_io::with_dir_lock(parent, || async {
                    rust_sql_extractor::storage_io::atomic_write_json(path, &data).await
                })
                .await?;
            } else {
                rust_sql_extractor::storage_io::atomic_write_json(path, &data).await?;
            }
            tracing::debug!("Saved {} runs to {}", self.runs.len(), path.display());
        }
        Ok(())
    }

    pub fn create_run(&mut self, tables: Vec<(String, String, Option<usize>)>) -> u64 {
        self.create_run_with_options(tables, None)
    }

    pub fn create_run_with_options(
        &mut self,
        tables: Vec<(String, String, Option<usize>)>,
        options: Option<ExtractionOptionsDto>,
    ) -> u64 {
        let id = self.next_id;
        self.next_id += 1;

        let mut run = ExtractionRun::new(id, tables);
        run.options = options.filter(|o| !o.is_empty());
        self.runs.push(run);

        // Keep only last max_runs
        while self.runs.len() > self.max_runs {
            self.runs.remove(0);
        }

        id
    }

    pub fn get_run(&self, id: u64) -> Option<&ExtractionRun> {
        self.runs.iter().find(|r| r.id == id)
    }

    pub fn get_run_mut(&mut self, id: u64) -> Option<&mut ExtractionRun> {
        self.runs.iter_mut().find(|r| r.id == id)
    }

    pub fn get_all(&self) -> &[ExtractionRun] {
        &self.runs
    }

    pub fn get_latest(&self) -> Option<&ExtractionRun> {
        self.runs.last()
    }

    pub fn clear(&mut self) {
        self.runs.clear();
    }

    /// Return run history entries for a single table, newest first.
    pub fn table_history(
        &self,
        schema: &str,
        table: &str,
        limit: usize,
    ) -> Vec<TableRunHistoryItem> {
        self.runs
            .iter()
            .rev()
            .filter_map(|run| {
                run.table_results
                    .iter()
                    .find(|tr| {
                        tr.schema.eq_ignore_ascii_case(schema)
                            && tr.table.eq_ignore_ascii_case(table)
                    })
                    .map(|tr| TableRunHistoryItem {
                        run_id: run.id,
                        run_started_at: run.started_at,
                        result: tr.clone(),
                    })
            })
            .take(limit)
            .collect()
    }

    /// Check if a specific table is currently being extracted in any active run
    pub fn is_table_running(&self, schema: &str, table: &str) -> bool {
        self.runs.iter().any(|run| {
            matches!(run.status, RunStatus::Pending | RunStatus::Running)
                && run.table_results.iter().any(|tr| {
                    tr.schema == schema
                        && tr.table == table
                        && matches!(tr.status, RunStatus::Pending | RunStatus::Running)
                })
        })
    }
}

/// Shared extraction run store
pub type SharedRunStore = Arc<RwLock<ExtractionRunStore>>;

/// API response for a single run (includes computed duration_seconds)
#[derive(Serialize)]
pub struct RunWithDuration {
    #[serde(flatten)]
    pub run: ExtractionRun,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_seconds: Option<i64>,
}

impl From<&ExtractionRun> for RunWithDuration {
    fn from(run: &ExtractionRun) -> Self {
        Self {
            run: run.clone(),
            duration_seconds: run.duration_seconds(),
        }
    }
}

/// A single table's result within a run, used for per-table history.
#[derive(Debug, Clone, Serialize)]
pub struct TableRunHistoryItem {
    pub run_id: u64,
    pub run_started_at: DateTime<Utc>,
    #[serde(flatten)]
    pub result: TableResult,
}

/// Query params for per-table history
#[derive(Deserialize)]
pub struct TableHistoryQuery {
    pub limit: Option<usize>,
}

/// GET /api/catalog/:schema/:table/runs - Extraction history for one table
pub async fn get_table_runs(
    State(state): State<Arc<AppState>>,
    Path((schema, table)): Path<(String, String)>,
    axum::extract::Query(q): axum::extract::Query<TableHistoryQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    let store = state.run_store.read().await;
    let runs = store.table_history(&schema, &table, limit);
    (
        StatusCode::OK,
        Json(serde_json::json!({ "runs": runs, "total": runs.len() })),
    )
}

/// Response for list of runs
#[derive(Serialize)]
pub struct RunsResponse {
    pub runs: Vec<RunWithDuration>,
    pub total: usize,
}

/// Request to start extraction
#[derive(Deserialize)]
pub struct StartExtractionRequest {
    /// Optional list of specific tables to extract (schema.table format)
    /// If empty, extract all enabled tables
    pub tables: Option<Vec<String>>,
    /// Optional extraction tuning options
    #[serde(default)]
    pub options: Option<ExtractionOptionsDto>,
}

/// Response for starting extraction
#[derive(Serialize)]
pub struct StartExtractionResponse {
    pub success: bool,
    pub message: String,
    pub run_id: Option<u64>,
}

/// GET /api/runs - Get all extraction runs
pub async fn get_runs(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let store = state.run_store.read().await;
    let runs: Vec<RunWithDuration> = store
        .get_all()
        .iter()
        .rev()
        .map(RunWithDuration::from)
        .collect();
    let total = runs.len();

    (StatusCode::OK, Json(RunsResponse { runs, total }))
}

/// GET /api/runs/:id - Get a specific extraction run
pub async fn get_run(
    State(state): State<Arc<AppState>>,
    Path(run_id): Path<u64>,
) -> impl IntoResponse {
    let store = state.run_store.read().await;

    match store.get_run(run_id) {
        Some(run) => (StatusCode::OK, Json(RunWithDuration::from(run))).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Run not found" })),
        )
            .into_response(),
    }
}

/// GET /api/runs/latest - Get the most recent extraction run
pub async fn get_latest_run(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let store = state.run_store.read().await;

    match store.get_latest() {
        Some(run) => (StatusCode::OK, Json(RunWithDuration::from(run))).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "No runs found" })),
        )
            .into_response(),
    }
}

/// DELETE /api/runs - Clear all runs
pub async fn clear_runs(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let mut store = state.run_store.write().await;
    store.clear();
    let _ = store.save().await; // Persist to disk

    (
        StatusCode::OK,
        Json(serde_json::json!({ "success": true, "message": "Runs cleared" })),
    )
}

/// POST /api/runs/start - Start a new extraction run
pub async fn start_extraction(
    State(state): State<Arc<AppState>>,
    Json(request): Json<StartExtractionRequest>,
) -> impl IntoResponse {
    let resolved_options = match request.options.as_ref() {
        Some(dto) => match dto.to_extraction_options() {
            Ok(opts) => opts,
            Err(msg) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(StartExtractionResponse {
                        success: false,
                        message: msg,
                        run_id: None,
                    }),
                );
            }
        },
        None => rust_sql_extractor::data_extractor::ExtractionOptions::default(),
    };

    // Check connection
    {
        let conn = state.connection.read().await;
        if conn.is_none() {
            return (
                StatusCode::BAD_REQUEST,
                Json(StartExtractionResponse {
                    success: false,
                    message: "No database connection configured".to_string(),
                    run_id: None,
                }),
            );
        }
    }

    // Get tables and their row counts to extract
    let catalog = state.catalog.read().await;
    let tables: Vec<(String, String, Option<usize>)> = if let Some(table_list) = request.tables {
        // Specific tables requested
        table_list
            .iter()
            .filter_map(|t| {
                let parts: Vec<&str> = t.split('.').collect();
                if parts.len() == 2 {
                    let (schema, table) = (parts[0], parts[1]);
                    let row_count = catalog
                        .find(schema, table)
                        .and_then(|e| e.row_count)
                        .map(|c| c as usize);
                    Some((schema.to_string(), table.to_string(), row_count))
                } else {
                    None
                }
            })
            .collect()
    } else {
        // All enabled tables
        catalog
            .entries()
            .iter()
            .filter(|e| e.enabled)
            .map(|e| {
                (
                    e.schema.clone(),
                    e.table.clone(),
                    e.row_count.map(|c| c as usize),
                )
            })
            .collect()
    };

    drop(catalog);

    if tables.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(StartExtractionResponse {
                success: false,
                message: "No tables to extract".to_string(),
                run_id: None,
            }),
        );
    }

    state
        .log_info(
            "Extraction",
            format!("Starting extraction for {} tables", tables.len()),
        )
        .await;

    // Create the run
    let run_id = {
        let mut store = state.run_store.write().await;
        store.create_run_with_options(tables.clone(), request.options)
    };

    // Clone state for the background task
    let state_clone = state.clone();
    let tables_clone: Vec<(String, String)> = tables
        .iter()
        .map(|(s, t, _)| (s.clone(), t.clone()))
        .collect();

    // Spawn background extraction task with panic handling
    tokio::spawn(async move {
        use futures::FutureExt;

        // Catch panics (e.g., stack overflow) to prevent server crash
        // Use FutureExt::catch_unwind for async code - cannot use block_on inside a runtime
        let result = std::panic::AssertUnwindSafe(run_extraction_task_with_options(
            state_clone.clone(),
            run_id,
            tables_clone.clone(),
            resolved_options,
        ))
        .catch_unwind()
        .await;

        if let Err(panic_err) = result {
            let panic_msg = if let Some(s) = panic_err.downcast_ref::<&str>() {
                s.to_string()
            } else if let Some(s) = panic_err.downcast_ref::<String>() {
                s.clone()
            } else {
                "Unknown panic (possibly stack overflow)".to_string()
            };

            // Mark all pending/running tables as failed
            let mut store = state_clone.run_store.write().await;
            if let Some(run) = store.get_run_mut(run_id) {
                // Fail each table that hasn't completed
                let tables_to_fail: Vec<_> = run
                    .table_results
                    .iter()
                    .filter(|r| matches!(r.status, RunStatus::Pending | RunStatus::Running))
                    .map(|r| (r.schema.clone(), r.table.clone()))
                    .collect();

                for (schema, table) in tables_to_fail {
                    run.fail_table(&schema, &table, format!("Panic: {}", panic_msg), None);
                }
            }
            let _ = store.save().await;
            drop(store);

            state_clone
                .log_error(
                    "Extraction",
                    "Extraction task panicked",
                    Some(panic_msg.clone()),
                )
                .await;

            eprintln!("⚠️  Extraction task panicked: {}", panic_msg);
            eprintln!(
                "💡 If this is a stack overflow, consider increasing the tokio worker stack size"
            );
            eprintln!(
                "   Current stack: 16MB (set in main.rs). For extremely wide tables (300+ columns),"
            );
            eprintln!("   you may need 32MB or more, or enable chunked processing.");
        }
    });

    (
        StatusCode::OK,
        Json(StartExtractionResponse {
            success: true,
            message: format!("Started extraction for {} tables", tables.len()),
            run_id: Some(run_id),
        }),
    )
}

/// Background task to run extraction.
///
/// This is also called by the scheduler service for scheduled runs.
pub async fn run_extraction_task(state: Arc<AppState>, run_id: u64, tables: Vec<(String, String)>) {
    run_extraction_task_with_options(
        state,
        run_id,
        tables,
        rust_sql_extractor::data_extractor::ExtractionOptions::default(),
    )
    .await;
}

/// Background task to run extraction with explicit [`ExtractionOptions`].
pub async fn run_extraction_task_with_options(
    state: Arc<AppState>,
    run_id: u64,
    tables: Vec<(String, String)>,
    options: rust_sql_extractor::data_extractor::ExtractionOptions,
) {
    use futures::stream::{self, StreamExt};

    let concurrency = options.concurrency.max(1);

    stream::iter(tables)
        .map(|(schema, table)| {
            let state = state.clone();
            let options = options.clone();
            async move {
                extract_single_table(state, run_id, schema, table, options).await;
            }
        })
        .buffer_unordered(concurrency)
        .collect::<()>()
        .await;

    // Log final stats
    let (completed, failed, total_rows) = {
        let store = state.run_store.read().await;
        if let Some(run) = store.get_run(run_id) {
            (run.tables_completed, run.tables_failed, run.rows_total)
        } else {
            (0, 0, 0)
        }
    };

    if failed > 0 {
        state
            .log_warning(
                "Extraction",
                format!(
                    "Extraction completed: {} tables, {} failed, {} total rows",
                    completed, failed, total_rows
                ),
            )
            .await;
    } else {
        state
            .log_success(
                "Extraction",
                format!(
                    "Extraction completed: {} tables, {} total rows",
                    completed, total_rows
                ),
            )
            .await;
    }
}

/// Extract a single table and update the run store and catalog.
async fn extract_single_table(
    state: Arc<AppState>,
    run_id: u64,
    schema: String,
    table: String,
    options: rust_sql_extractor::data_extractor::ExtractionOptions,
) {
    use rust_sql_extractor::data_extractor::DataExtractor;

    // Get connection string
    let conn_str = {
        let conn = state.connection.read().await;
        match conn.as_ref() {
            Some(s) => s.clone(),
            None => {
                state
                    .log_error("Extraction", "No connection available", None)
                    .await;
                return;
            }
        }
    };

    // Mark table as running
    {
        let mut store = state.run_store.write().await;
        if let Some(run) = store.get_run_mut(run_id) {
            run.start_table(&schema, &table);
        }
    }

    state
        .log_info("Extraction", format!("Extracting {}.{}", schema, table))
        .await;

    let connector = match state.build_connector(&conn_str) {
        Ok(c) => c,
        Err(e) => {
            let error_msg = format!("Connector configuration error: {}", e);
            {
                let mut store = state.run_store.write().await;
                if let Some(run) = store.get_run_mut(run_id) {
                    run.fail_table(&schema, &table, error_msg.clone(), None);
                }
                let _ = store.save().await;
            }
            state
                .log_error(
                    "Extraction",
                    format!("Failed to extract {}.{}: {}", schema, table, error_msg),
                    None,
                )
                .await;
            return;
        }
    };
    let output_dir = state.output_dir.read().await.clone();
    let storage_opts = state.storage_options.read().await.clone();

    // Progress callback — updates the live row count in the run store
    let run_store_cb = state.run_store.clone();
    let schema_cb = schema.clone();
    let table_cb = table.clone();
    let extractor = DataExtractor::new(connector.as_ref(), &output_dir)
        .with_storage_options(storage_opts)
        .with_progress_callback(Arc::new(move |update| {
            let run_store = run_store_cb.clone();
            let schema_cb = schema_cb.clone();
            let table_cb = table_cb.clone();
            tokio::spawn(async move {
                let mut store = run_store.write().await;
                if let Some(run) = store.get_run_mut(run_id) {
                    run.update_table_progress(
                        &schema_cb,
                        &table_cb,
                        update.rows_processed,
                        update.total_rows,
                    );
                }
            });
        }));

    // Get catalog entry
    let entry = {
        let catalog = state.catalog.read().await;
        catalog.find(&schema, &table).cloned()
    };

    match entry {
        Some(entry) => {
            match extractor.extract_from_catalog(&entry, &options).await {
                Ok(result) => {
                    let strategy_name = Some(
                        if entry.use_hashing && !entry.primary_key_columns.is_empty() {
                            "Full - Merge with Row Hash".to_string()
                        } else {
                            match &entry.strategy {
                            rust_sql_extractor::extraction_advisor::ExtractionStrategy::Cdc { .. } => {
                                "Cdc".to_string()
                            }
                            rust_sql_extractor::extraction_advisor::ExtractionStrategy::ChangeTracking {
                                ..
                            } => "ChangeTracking".to_string(),
                            rust_sql_extractor::extraction_advisor::ExtractionStrategy::Watermark {
                                ..
                            } => "Watermark".to_string(),
                            rust_sql_extractor::extraction_advisor::ExtractionStrategy::FullExtract => {
                                "FullExtract".to_string()
                            }
                        }
                        },
                    );

                    {
                        let mut store = state.run_store.write().await;
                        if let Some(run) = store.get_run_mut(run_id) {
                            run.complete_table(
                                &schema,
                                &table,
                                result.rows_extracted,
                                Some(result.query.clone()),
                                strategy_name,
                            );
                        }
                        let _ = store.save().await;
                    }

                    state
                        .log_success(
                            "Extraction",
                            format!(
                                "Extracted {} rows from {}.{}",
                                result.rows_extracted, schema, table
                            ),
                        )
                        .await;

                    // Refresh source row count and persist extraction state to catalog
                    {
                        let metadata_extractor =
                            rust_sql_extractor::metadata_extractor::MetadataExtractor::new(
                                connector.as_ref(),
                            );
                        let fresh_row_count = metadata_extractor
                            .extract_single_table_row_count(&schema, &table)
                            .await
                            .unwrap_or(None);

                        let mut catalog = state.catalog.write().await;
                        if let Some(cat_entry) = catalog
                            .entries_mut()
                            .iter_mut()
                            .find(|e| e.schema == schema && e.table == table)
                        {
                            cat_entry.last_extracted = Some(chrono::Utc::now());
                            cat_entry.extraction_state = Some(result.state.strategy_state);
                            if let Some(count) = fresh_row_count {
                                cat_entry.row_count = Some(count);
                            }
                        }
                        let _ = catalog.save().await;
                    }
                }
                Err(e) => {
                    let (error_msg, query) = if let Some(ext_err) =
                        e.downcast_ref::<rust_sql_extractor::data_extractor::ExtractionError>()
                    {
                        (ext_err.message.clone(), Some(ext_err.query.clone()))
                    } else {
                        (format!("{:#}", e), None)
                    };

                    {
                        let mut store = state.run_store.write().await;
                        if let Some(run) = store.get_run_mut(run_id) {
                            run.fail_table(&schema, &table, error_msg.clone(), query);
                        }
                        let _ = store.save().await;
                    }

                    // Print to terminal for immediate visibility
                    tracing::error!("Failed to extract {}.{}: {}", schema, table, error_msg);

                    state
                        .log_error(
                            "Extraction",
                            format!("Failed to extract {}.{}: {}", schema, table, error_msg),
                            None,
                        )
                        .await;
                }
            }
        }
        None => {
            let error_msg = format!("Table {}.{} not found in catalog", schema, table);
            {
                let mut store = state.run_store.write().await;
                if let Some(run) = store.get_run_mut(run_id) {
                    run.fail_table(&schema, &table, error_msg.clone(), None);
                }
                let _ = store.save().await;
            }
            state.log_error("Extraction", &error_msg, None).await;
        }
    }
}

#[cfg(test)]
mod table_history_tests {
    use super::*;

    #[test]
    fn table_history_filters_and_orders_newest_first() {
        let mut store = ExtractionRunStore::new(10);
        let a = ("SalesLT".to_string(), "Customer".to_string(), None);
        let b = ("SalesLT".to_string(), "Product".to_string(), None);
        let r1 = store.create_run(vec![a.clone(), b.clone()]);
        let _r2 = store.create_run(vec![b]);
        let r3 = store.create_run(vec![a]);

        let hist = store.table_history("saleslt", "customer", 10);
        assert_eq!(
            hist.iter().map(|h| h.run_id).collect::<Vec<_>>(),
            vec![r3, r1]
        );

        let limited = store.table_history("SalesLT", "Customer", 1);
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].run_id, r3);
    }

    #[test]
    fn extraction_options_dto_defaults_and_validation() {
        let def = ExtractionOptionsDto::default();
        assert!(def.is_empty());
        let opts = def.to_extraction_options().unwrap();
        assert_eq!(opts.batch_size, 100_000);
        assert_eq!(opts.concurrency, 4);
        assert!(!opts.force_full);
        assert!(!opts.track_deletes);
        assert!(!opts.auto_reseed_on_gap);

        let custom = ExtractionOptionsDto {
            batch_size: Some(50_000),
            concurrency: Some(2),
            force_full: Some(true),
            track_deletes: Some(true),
            auto_reseed_on_gap: Some(true),
            ..Default::default()
        };
        assert!(!custom.is_empty());
        let custom_opts = custom.to_extraction_options().unwrap();
        assert_eq!(custom_opts.batch_size, 50_000);
        assert_eq!(custom_opts.concurrency, 2);
        assert!(custom_opts.force_full);
        assert!(custom_opts.track_deletes);
        assert!(custom_opts.auto_reseed_on_gap);

        assert!(
            ExtractionOptionsDto {
                batch_size: Some(0),
                ..Default::default()
            }
            .to_extraction_options()
            .is_err()
        );
        assert!(
            ExtractionOptionsDto {
                batch_size: Some(2_000_000),
                ..Default::default()
            }
            .to_extraction_options()
            .is_err()
        );
        assert!(
            ExtractionOptionsDto {
                concurrency: Some(0),
                ..Default::default()
            }
            .to_extraction_options()
            .is_err()
        );
        assert!(
            ExtractionOptionsDto {
                concurrency: Some(32),
                ..Default::default()
            }
            .to_extraction_options()
            .is_err()
        );
    }

    #[test]
    fn test_extraction_options_dto_target_file_size_mb_validation() {
        let ok_dto = ExtractionOptionsDto {
            target_file_size_mb: Some(256),
            ..Default::default()
        };
        let opts = ok_dto.to_extraction_options().unwrap();
        assert_eq!(opts.target_file_size_mb, Some(256));

        let disable_dto = ExtractionOptionsDto {
            target_file_size_mb: Some(0),
            ..Default::default()
        };
        let opts_disabled = disable_dto.to_extraction_options().unwrap();
        assert_eq!(opts_disabled.target_file_size_bytes(), None);

        let too_large = ExtractionOptionsDto {
            target_file_size_mb: Some(5000),
            ..Default::default()
        };
        assert!(too_large.to_extraction_options().is_err());
    }

    #[test]
    fn test_extraction_options_dto_partitions_validation() {
        let ok = ExtractionOptionsDto {
            partitions: Some(8),
            ..Default::default()
        };
        assert_eq!(ok.to_extraction_options().unwrap().partitions, 8);

        let zero = ExtractionOptionsDto {
            partitions: Some(0),
            ..Default::default()
        };
        assert!(zero.to_extraction_options().is_err());

        let too_high = ExtractionOptionsDto {
            partitions: Some(33),
            ..Default::default()
        };
        assert!(too_high.to_extraction_options().is_err());
    }

    #[test]
    fn test_extraction_options_dto_parquet_compression_validation() {
        let ok = ExtractionOptionsDto {
            parquet_compression: Some("zstd(1)".to_string()),
            ..Default::default()
        };
        let opts = ok.to_extraction_options().unwrap();
        assert_eq!(
            opts.parquet_compression,
            rust_sql_extractor::ParquetCompression::Zstd(1)
        );

        let snappy = ExtractionOptionsDto {
            parquet_compression: Some("snappy".to_string()),
            ..Default::default()
        };
        assert_eq!(
            snappy.to_extraction_options().unwrap().parquet_compression,
            rust_sql_extractor::ParquetCompression::Snappy
        );

        let invalid = ExtractionOptionsDto {
            parquet_compression: Some("invalid_codec".to_string()),
            ..Default::default()
        };
        assert!(invalid.to_extraction_options().is_err());

        let out_of_range = ExtractionOptionsDto {
            parquet_compression: Some("zstd(99)".to_string()),
            ..Default::default()
        };
        assert!(out_of_range.to_extraction_options().is_err());
    }
}
