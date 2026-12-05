//! Scheduler service — manages cron jobs for scheduled extractions.
//!
//! Provides a [`SchedulerHandle`] that is stored in [`AppState`] so that API
//! handlers can register and unregister cron jobs dynamically when schedules
//! are created, updated, or deleted.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_cron_scheduler::{Job, JobScheduler};
use uuid::Uuid;

use crate::api::router::AppState;
use crate::api::runs::StartExtractionRequest;

/// Normalize cron expression for `tokio_cron_scheduler`.
/// Standard POSIX cron has 5 fields (`min hour dom month dow`), but `tokio_cron_scheduler`
/// requires 6 fields (`sec min hour dom month dow`). If a 5-field expression is supplied,
/// we prepend `"0 "` so it triggers at second 0.
pub fn normalize_cron_for_scheduler(cron_expr: &str) -> String {
    let trimmed = cron_expr.trim();
    if trimmed.split_whitespace().count() == 5 {
        format!("0 {}", trimmed)
    } else {
        trimmed.to_string()
    }
}

/// Compute the next UTC occurrence for a 5-field cron expression.
pub(crate) fn next_cron_occurrence(
    cron_expr: &str,
) -> anyhow::Result<chrono::DateTime<chrono::Utc>> {
    let now = jiff::Timestamp::now().to_zoned_datetime(jiff::tz::TimeZone::UTC);
    let next = cron_parser::parse(cron_expr, &now)?;
    let ts = next.timestamp();
    let nanos = u32::try_from(ts.subsec_nanosecond()).unwrap_or(0);
    chrono::DateTime::from_timestamp(ts.as_second(), nanos)
        .ok_or_else(|| anyhow::anyhow!("Invalid timestamp from cron expression '{}'", cron_expr))
}

/// A shareable handle to the cron scheduler.
///
/// Stored in [`AppState`] behind `Arc<Mutex<_>>` so API handlers can
/// register/unregister cron jobs when schedules change.
pub struct SchedulerHandle {
    scheduler: JobScheduler,
    /// Maps schedule_id → cron job UUID for removal/updates.
    job_map: HashMap<u64, Uuid>,
}

/// Thread-safe shared scheduler handle.
pub type SharedScheduler = Arc<Mutex<SchedulerHandle>>;

impl SchedulerHandle {
    /// Create a new scheduler handle (does **not** start it yet).
    pub async fn new() -> anyhow::Result<Self> {
        let scheduler = JobScheduler::new().await?;
        Ok(Self {
            scheduler,
            job_map: HashMap::new(),
        })
    }

    /// Start the scheduler background loop.
    pub async fn start(&self) -> anyhow::Result<()> {
        self.scheduler.start().await?;
        tracing::info!("Scheduler started with {} active jobs", self.job_map.len());
        Ok(())
    }

    /// Register a cron job for a schedule.
    ///
    /// If a job already exists for this `schedule_id` it is removed first,
    /// making this method safe to call for both create and update operations.
    pub async fn register_job(
        &mut self,
        schedule_id: u64,
        cron_expression: &str,
        state: Arc<AppState>,
    ) -> anyhow::Result<()> {
        // Remove existing job if present
        if let Some(old_uuid) = self.job_map.remove(&schedule_id) {
            let _ = self.scheduler.remove(&old_uuid).await;
        }

        let state_for_job = state.clone();
        let normalized = normalize_cron_for_scheduler(cron_expression);
        let job = Job::new_async(normalized.as_str(), move |_uuid, _lock| {
            let st = state_for_job.clone();
            Box::pin(async move {
                tracing::info!("Cron trigger for schedule_id={}", schedule_id);
                trigger_schedule_extraction(st, schedule_id).await;
            })
        })?;

        let uuid = self.scheduler.add(job).await?;
        self.job_map.insert(schedule_id, uuid);
        tracing::debug!(
            "Registered cron job for schedule_id={} (uuid={})",
            schedule_id,
            uuid
        );
        Ok(())
    }

    /// Remove the cron job for a schedule.
    pub async fn unregister_job(&mut self, schedule_id: u64) -> anyhow::Result<()> {
        if let Some(uuid) = self.job_map.remove(&schedule_id) {
            self.scheduler.remove(&uuid).await?;
            tracing::debug!(
                "Removed cron job for schedule_id={} (uuid={})",
                schedule_id,
                uuid
            );
        }
        Ok(())
    }

    /// Stop the scheduler.
    pub async fn shutdown(&mut self) -> anyhow::Result<()> {
        self.scheduler.shutdown().await?;
        self.job_map.clear();
        tracing::info!("Scheduler stopped");
        Ok(())
    }
}

/// Load all enabled schedules and register their cron jobs, then start
/// the scheduler.  Called during startup from the `ui` or `schedule` commands.
pub async fn start_scheduler(
    scheduler: &SharedScheduler,
    state: &Arc<AppState>,
) -> anyhow::Result<()> {
    let schedules = {
        let store = state.schedule_store.read().await;
        store.get_enabled().into_iter().cloned().collect::<Vec<_>>()
    };

    let mut handle = scheduler.lock().await;
    for schedule in &schedules {
        if let Err(e) = handle
            .register_job(schedule.id, &schedule.cron_expression, state.clone())
            .await
        {
            tracing::warn!(
                "Failed to register schedule '{}' (id={}): {}",
                schedule.name,
                schedule.id,
                e
            );
        }
    }
    handle.start().await?;
    drop(handle);

    // Update next_run_at for all enabled schedules
    {
        let mut store = state.schedule_store.write().await;
        for schedule in &schedules {
            if let Ok(next) = next_cron_occurrence(&schedule.cron_expression) {
                store.set_next_run(schedule.id, Some(next));
            }
        }
        let _ = store.save().await;
    }

    Ok(())
}

/// Trigger an extraction run for a schedule's tables.
async fn trigger_schedule_extraction(state: Arc<AppState>, schedule_id: u64) {
    // Look up the schedule
    let schedule = {
        let store = state.schedule_store.read().await;
        store.get(schedule_id).cloned()
    };

    let schedule = match schedule {
        Some(s) if s.enabled => s,
        Some(_) => {
            tracing::debug!("Schedule {} is disabled, skipping", schedule_id);
            return;
        }
        None => {
            tracing::warn!("Schedule {} not found, skipping", schedule_id);
            return;
        }
    };

    let table_strings: Vec<String> = schedule
        .tables
        .iter()
        .map(|(schema, table)| format!("{}.{}", schema, table))
        .collect();

    state
        .log_info(
            "Schedule",
            format!(
                "Schedule '{}' triggered — extracting {} tables",
                schedule.name,
                table_strings.len()
            ),
        )
        .await;

    // Reuse the same extraction flow as the API
    let request = StartExtractionRequest {
        tables: Some(table_strings),
        options: None,
    };

    // Inline the start_extraction logic (simplified) to avoid axum extractor deps
    let conn_available = {
        let conn = state.connection.read().await;
        conn.is_some()
    };

    if !conn_available {
        state
            .log_error(
                "Schedule",
                format!(
                    "Schedule '{}' skipped — no database connection",
                    schedule.name
                ),
                None,
            )
            .await;
        return;
    }

    let catalog = state.catalog.read().await;
    let run_store = state.run_store.read().await;
    let tables_with_counts: Vec<(String, String, Option<usize>)> =
        if let Some(table_list) = request.tables {
            table_list
            .iter()
            .filter_map(|t| {
                let parts: Vec<&str> = t.split('.').collect();
                if parts.len() == 2 {
                    let (schema, table) = (parts[0], parts[1]);

                    // Skip if already running
                    if run_store.is_table_running(schema, table) {
                        tracing::warn!(
                            "Skipping table {}.{} for schedule '{}' because it is already running",
                            schema,
                            table,
                            schedule.name
                        );
                        return None;
                    }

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
            catalog
                .entries()
                .iter()
                .filter(|e| e.enabled)
                .filter(|e| {
                    if run_store.is_table_running(&e.schema, &e.table) {
                        tracing::warn!(
                            "Skipping table {}.{} for schedule '{}' because it is already running",
                            e.schema,
                            e.table,
                            schedule.name
                        );
                        false
                    } else {
                        true
                    }
                })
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
    drop(run_store);

    if tables_with_counts.is_empty() {
        state
            .log_warning(
                "Schedule",
                format!("Schedule '{}' — no valid tables to extract (or all tables are currently running)", schedule.name),
            )
            .await;
        return;
    }

    // Extract just (schema, table) for the extraction task
    let tables: Vec<(String, String)> = tables_with_counts
        .iter()
        .map(|(s, t, _)| (s.clone(), t.clone()))
        .collect();

    // Create the run
    let run_id = {
        let mut store = state.run_store.write().await;
        store.create_run(tables_with_counts)
    };

    // Mark schedule as having run
    {
        let mut store = state.schedule_store.write().await;
        store.mark_run(schedule_id);
        let _ = store.save().await;
    }

    // Spawn extraction in background (same pattern as runs::start_extraction)
    let state_clone = state.clone();
    tokio::spawn(async move {
        use futures::FutureExt;

        let result = std::panic::AssertUnwindSafe(crate::api::runs::run_extraction_task(
            state_clone.clone(),
            run_id,
            tables.clone(),
        ))
        .catch_unwind()
        .await;

        if let Err(panic_err) = result {
            let panic_msg = if let Some(s) = panic_err.downcast_ref::<&str>() {
                s.to_string()
            } else if let Some(s) = panic_err.downcast_ref::<String>() {
                s.clone()
            } else {
                "Unknown panic".to_string()
            };

            let mut store = state_clone.run_store.write().await;
            if let Some(run) = store.get_run_mut(run_id) {
                let tables_to_fail: Vec<_> = run
                    .table_results
                    .iter()
                    .filter(|r| {
                        matches!(
                            r.status,
                            crate::api::runs::RunStatus::Pending
                                | crate::api::runs::RunStatus::Running
                        )
                    })
                    .map(|r| (r.schema.clone(), r.table.clone()))
                    .collect();
                for (schema, table) in tables_to_fail {
                    run.fail_table(&schema, &table, format!("Panic: {}", panic_msg), None);
                }
            }
            let _ = store.save().await;
            drop(store);

            state_clone
                .log_error("Schedule", "Scheduled extraction panicked", Some(panic_msg))
                .await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_cron_for_scheduler_converts_5_field_to_6_field() {
        assert_eq!(normalize_cron_for_scheduler("0 2 * * *"), "0 0 2 * * *");
        assert_eq!(
            normalize_cron_for_scheduler("*/15 * * * *"),
            "0 */15 * * * *"
        );
        assert_eq!(normalize_cron_for_scheduler("0 0 2 * * *"), "0 0 2 * * *");
    }

    #[tokio::test]
    async fn test_scheduler_accepts_5_field_cron_expression() {
        let norm = normalize_cron_for_scheduler("0 2 * * *");
        let job = Job::new_async(norm.as_str(), |_uuid, _l| Box::pin(async {}));
        assert!(
            job.is_ok(),
            "6-field normalized cron must be accepted by tokio_cron_scheduler"
        );
    }
}
