//! Schedule storage for recurring extraction jobs.
//!
//! Schedules are persisted to `schedules.json` alongside the catalog.
//! Each schedule defines a cron expression and a list of tables to extract.

use crate::storage_io::{atomic_write_json, with_dir_lock};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;

/// A single scheduled extraction job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schedule {
    /// Unique identifier.
    pub id: u64,
    /// Human-readable name (e.g. "Nightly Full Sync").
    pub name: String,
    /// Whether this schedule is active.
    pub enabled: bool,
    /// Cron expression (5-field: min hour dom month dow).
    pub cron_expression: String,
    /// Tables to extract as `(schema, table)` pairs.
    pub tables: Vec<(String, String)>,
    /// When this schedule was created.
    pub created_at: DateTime<Utc>,
    /// Timestamp of the last completed run triggered by this schedule.
    #[serde(default)]
    pub last_run_at: Option<DateTime<Utc>>,
    /// Next scheduled run time (computed by the scheduler).
    #[serde(default)]
    pub next_run_at: Option<DateTime<Utc>>,
}

/// Request to create a new schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSchedule {
    pub name: String,
    pub cron_expression: String,
    /// Tables in "Schema.Table" format.
    pub tables: Vec<String>,
}

/// Request to update an existing schedule.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ScheduleUpdate {
    pub name: Option<String>,
    pub enabled: Option<bool>,
    pub cron_expression: Option<String>,
    /// Tables in "Schema.Table" format.
    pub tables: Option<Vec<String>>,
}

/// Persistent storage for schedules.
pub struct ScheduleStore {
    schedules: Vec<Schedule>,
    next_id: u64,
    file_path: PathBuf,
}

/// Serializable format for the `schedules.json` file.
#[derive(Serialize, Deserialize)]
struct SchedulesFile {
    next_id: u64,
    schedules: Vec<Schedule>,
}

/// Thread-safe shared schedule store.
pub type SharedScheduleStore = Arc<RwLock<ScheduleStore>>;

impl ScheduleStore {
    /// Create a new empty store that will persist to `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            schedules: Vec::new(),
            next_id: 1,
            file_path: path.into(),
        }
    }

    /// Load schedules from a JSON file, or create a new store if the file
    /// doesn't exist.
    pub async fn load_from_file(path: impl Into<PathBuf>) -> Self {
        let path = path.into();

        match tokio::fs::read_to_string(&path).await {
            Ok(contents) => match serde_json::from_str::<SchedulesFile>(&contents) {
                Ok(data) => {
                    tracing::info!(
                        "Loaded {} schedules from {}",
                        data.schedules.len(),
                        path.display()
                    );
                    Self {
                        schedules: data.schedules,
                        next_id: data.next_id,
                        file_path: path,
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to parse schedules file: {}, starting fresh", e);
                    Self::new(path)
                }
            },
            Err(_) => {
                tracing::info!(
                    "No schedules file found at {}, starting fresh",
                    path.display()
                );
                Self::new(path)
            }
        }
    }

    /// Persist the current state to disk atomically under the directory lock.
    pub async fn save(&self) -> Result<()> {
        let data = SchedulesFile {
            next_id: self.next_id,
            schedules: self.schedules.clone(),
        };
        if let Some(parent) = self.file_path.parent()
            && !parent.as_os_str().is_empty()
        {
            with_dir_lock(parent, || async {
                atomic_write_json(&self.file_path, &data)
                    .await
                    .context("Failed to write schedules file")
            })
            .await?;
        } else {
            atomic_write_json(&self.file_path, &data)
                .await
                .context("Failed to write schedules file")?;
        }
        tracing::debug!(
            "Saved {} schedules to {}",
            self.schedules.len(),
            self.file_path.display()
        );
        Ok(())
    }

    /// Create a new schedule and return its ID.
    pub fn create(&mut self, req: CreateSchedule) -> u64 {
        let id = self.next_id;
        self.next_id += 1;

        let tables: Vec<(String, String)> = req
            .tables
            .iter()
            .filter_map(|t| {
                let parts: Vec<&str> = t.split('.').collect();
                if parts.len() == 2 {
                    Some((parts[0].to_string(), parts[1].to_string()))
                } else {
                    None
                }
            })
            .collect();

        let schedule = Schedule {
            id,
            name: req.name,
            enabled: true,
            cron_expression: req.cron_expression,
            tables,
            created_at: Utc::now(),
            last_run_at: None,
            next_run_at: None,
        };

        self.schedules.push(schedule);
        id
    }

    /// Update an existing schedule. Returns `true` if found and updated.
    pub fn update(&mut self, id: u64, update: ScheduleUpdate) -> bool {
        if let Some(schedule) = self.schedules.iter_mut().find(|s| s.id == id) {
            if let Some(name) = update.name {
                schedule.name = name;
            }
            if let Some(enabled) = update.enabled {
                schedule.enabled = enabled;
            }
            if let Some(cron) = update.cron_expression {
                schedule.cron_expression = cron;
            }
            if let Some(tables) = update.tables {
                schedule.tables = tables
                    .iter()
                    .filter_map(|t| {
                        let parts: Vec<&str> = t.split('.').collect();
                        if parts.len() == 2 {
                            Some((parts[0].to_string(), parts[1].to_string()))
                        } else {
                            None
                        }
                    })
                    .collect();
            }
            true
        } else {
            false
        }
    }

    /// Delete a schedule by ID. Returns `true` if found and removed.
    pub fn delete(&mut self, id: u64) -> bool {
        let len_before = self.schedules.len();
        self.schedules.retain(|s| s.id != id);
        self.schedules.len() < len_before
    }

    /// Get a schedule by ID.
    pub fn get(&self, id: u64) -> Option<&Schedule> {
        self.schedules.iter().find(|s| s.id == id)
    }

    /// Get a mutable schedule by ID.
    pub fn get_mut(&mut self, id: u64) -> Option<&mut Schedule> {
        self.schedules.iter_mut().find(|s| s.id == id)
    }

    /// Get all schedules.
    pub fn get_all(&self) -> &[Schedule] {
        &self.schedules
    }

    /// Get all enabled schedules.
    pub fn get_enabled(&self) -> Vec<&Schedule> {
        self.schedules.iter().filter(|s| s.enabled).collect()
    }

    /// Mark a schedule as having just run.
    pub fn mark_run(&mut self, id: u64) {
        if let Some(schedule) = self.get_mut(id) {
            schedule.last_run_at = Some(Utc::now());
        }
    }

    /// Update the next_run_at for a schedule.
    pub fn set_next_run(&mut self, id: u64, next: Option<DateTime<Utc>>) {
        if let Some(schedule) = self.get_mut(id) {
            schedule.next_run_at = next;
        }
    }
}

/// Parse "Schema.Table" strings into `(schema, table)` pairs.
pub fn parse_table_list(tables: &[String]) -> Vec<(String, String)> {
    tables
        .iter()
        .filter_map(|t| {
            let parts: Vec<&str> = t.split('.').collect();
            if parts.len() == 2 {
                Some((parts[0].to_string(), parts[1].to_string()))
            } else {
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_schedule() {
        let mut store = ScheduleStore::new("test_schedules.json");
        let id = store.create(CreateSchedule {
            name: "Nightly".into(),
            cron_expression: "0 0 * * *".into(),
            tables: vec!["SalesLT.Customer".into(), "SalesLT.Product".into()],
        });
        assert_eq!(id, 1);
        assert_eq!(store.get_all().len(), 1);
        let s = store.get(1).unwrap();
        assert_eq!(s.name, "Nightly");
        assert!(s.enabled);
        assert_eq!(s.tables.len(), 2);
        assert_eq!(s.tables[0], ("SalesLT".into(), "Customer".into()));
    }

    #[test]
    fn test_update_schedule() {
        let mut store = ScheduleStore::new("test_schedules.json");
        store.create(CreateSchedule {
            name: "Test".into(),
            cron_expression: "0 * * * *".into(),
            tables: vec!["dbo.Orders".into()],
        });

        assert!(store.update(
            1,
            ScheduleUpdate {
                name: Some("Updated".into()),
                enabled: Some(false),
                ..Default::default()
            }
        ));

        let s = store.get(1).unwrap();
        assert_eq!(s.name, "Updated");
        assert!(!s.enabled);
    }

    #[test]
    fn test_delete_schedule() {
        let mut store = ScheduleStore::new("test_schedules.json");
        store.create(CreateSchedule {
            name: "To Delete".into(),
            cron_expression: "0 0 * * *".into(),
            tables: vec![],
        });
        assert!(store.delete(1));
        assert!(store.get(1).is_none());
        assert!(!store.delete(99));
    }

    #[test]
    fn test_get_enabled() {
        let mut store = ScheduleStore::new("test_schedules.json");
        store.create(CreateSchedule {
            name: "Enabled".into(),
            cron_expression: "0 0 * * *".into(),
            tables: vec![],
        });
        store.create(CreateSchedule {
            name: "Disabled".into(),
            cron_expression: "0 0 * * *".into(),
            tables: vec![],
        });
        store.update(
            2,
            ScheduleUpdate {
                enabled: Some(false),
                ..Default::default()
            },
        );

        let enabled = store.get_enabled();
        assert_eq!(enabled.len(), 1);
        assert_eq!(enabled[0].name, "Enabled");
    }

    #[test]
    fn test_mark_run() {
        let mut store = ScheduleStore::new("test_schedules.json");
        store.create(CreateSchedule {
            name: "Test".into(),
            cron_expression: "0 0 * * *".into(),
            tables: vec![],
        });
        assert!(store.get(1).unwrap().last_run_at.is_none());
        store.mark_run(1);
        assert!(store.get(1).unwrap().last_run_at.is_some());
    }

    #[test]
    fn test_parse_table_list() {
        let tables = vec![
            "SalesLT.Customer".into(),
            "dbo.Orders".into(),
            "InvalidTable".into(),
        ];
        let parsed = parse_table_list(&tables);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0], ("SalesLT".into(), "Customer".into()));
        assert_eq!(parsed[1], ("dbo".into(), "Orders".into()));
    }
}
