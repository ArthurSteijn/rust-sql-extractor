use crate::connectors::Connector;
use crate::extraction_advisor::{ExtractionAdvisor, ExtractionStrategy, TableExtractionAdvice};
use crate::metadata_extractor::MetadataExtractor;
use crate::storage_io::{atomic_write_json, with_dir_lock};
#[cfg(feature = "delta")]
use crate::types::StrategyState;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tokio::fs;

/// Column details for a table
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ColumnEntry {
    pub name: String,
    pub data_type: String,
    pub is_nullable: bool,
    pub is_identity: bool,
}

/// A single entry in the extraction catalog
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogEntry {
    // From Metadata (read-only)
    pub schema: String,
    pub table: String,
    pub primary_key_columns: Vec<String>,
    /// Approximate row count from source table (from sys.partitions)
    #[serde(default)]
    pub row_count: Option<i64>,
    /// Column information
    #[serde(default)]
    pub columns: Vec<ColumnEntry>,

    // From Advisor (user can override)
    pub strategy: ExtractionStrategy,
    pub recommendation_summary: String,

    // User-editable
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub custom_filter: Option<String>,
    #[serde(default)]
    pub use_hashing: bool,
    /// Auto-detected or user-specified watermark column for incremental extraction
    #[serde(default)]
    pub watermark_column: Option<String>,
    /// Optional schedule tag (e.g. "hourly", "daily") used by external
    /// orchestrators such as Airflow to group tables into separate DAGs/runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,

    // State (managed by system)
    pub last_refreshed: DateTime<Utc>,
    #[serde(default)]
    pub last_extracted: Option<DateTime<Utc>>,
    #[cfg(feature = "delta")]
    #[serde(default)]
    pub extraction_state: Option<StrategyState>,
    /// Timestamp of the most recent explicit state reset so stale Delta log checkpoints
    /// committed prior to the reset are not re-adopted.
    #[serde(default)]
    pub state_reset_at: Option<DateTime<Utc>>,
}

fn default_true() -> bool {
    true
}

impl CatalogEntry {
    /// Create from TableExtractionAdvice
    pub fn from_advice(advice: TableExtractionAdvice) -> Self {
        Self {
            schema: advice.schema,
            table: advice.table,
            primary_key_columns: advice.primary_key_columns,
            row_count: None,
            strategy: advice.strategy,
            recommendation_summary: advice.recommendation_summary,
            enabled: true,
            priority: 0,
            custom_filter: None,
            use_hashing: false,
            watermark_column: None,
            schedule: None,
            columns: advice.columns,
            last_refreshed: Utc::now(),
            last_extracted: None,
            #[cfg(feature = "delta")]
            extraction_state: None,
            state_reset_at: None,
        }
    }

    /// Convert back to TableExtractionAdvice for extraction
    pub fn to_advice(&self) -> TableExtractionAdvice {
        TableExtractionAdvice {
            schema: self.schema.clone(),
            table: self.table.clone(),
            strategy: self.strategy.clone(),
            primary_key_columns: self.primary_key_columns.clone(),
            recommendation_summary: self.recommendation_summary.clone(),
            columns: self.columns.clone(),
            use_hashing: self.use_hashing,
        }
    }

    /// Full table identifier
    pub fn full_name(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }
}

/// Updates that can be applied to a catalog entry
#[derive(Debug, Default)]
pub struct CatalogUpdate {
    pub enabled: Option<bool>,
    pub priority: Option<i32>,
    pub custom_filter: Option<Option<String>>,
    pub strategy: Option<ExtractionStrategy>,
    pub use_hashing: Option<bool>,
    pub watermark_column: Option<Option<String>>,
    pub schedule: Option<Option<String>>,
}

/// Persistent catalog of tables and their extraction configuration
pub struct Catalog {
    path: PathBuf,
    entries: Vec<CatalogEntry>,
}

impl Catalog {
    /// Create a new empty catalog at the given path
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
            entries: Vec::new(),
        }
    }

    /// Load catalog from disk
    pub async fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let entries_path = path.join("entries.json");

        let entries = if entries_path.exists() {
            let content = fs::read_to_string(&entries_path)
                .await
                .context("Failed to read catalog entries")?;
            serde_json::from_str(&content).context("Failed to parse catalog entries")?
        } else {
            Vec::new()
        };

        Ok(Self { path, entries })
    }

    /// Save catalog to disk atomically while holding the catalog directory lock.
    pub async fn save(&self) -> Result<()> {
        let entries_path = self.path.join("entries.json");
        with_dir_lock(&self.path, || async {
            atomic_write_json(&entries_path, &self.entries)
                .await
                .context("Failed to write catalog entries")
        })
        .await
    }

    /// Refresh catalog from database, preserving user overrides
    pub async fn refresh(&mut self, connector: &dyn Connector) -> Result<()> {
        let advisor = ExtractionAdvisor::new(connector);
        let advices = advisor.advise_all_tables().await?;

        // Fetch row counts for all tables
        let metadata_extractor = MetadataExtractor::new(connector);
        let row_counts = metadata_extractor
            .extract_table_row_counts()
            .await
            .unwrap_or_default();

        // Detect watermark columns for all tables
        let watermark_columns = metadata_extractor
            .detect_all_watermark_columns()
            .await
            .unwrap_or_default();

        // Build lookup of existing entries for preserving user overrides
        let existing: std::collections::HashMap<String, CatalogEntry> =
            self.entries.drain(..).map(|e| (e.full_name(), e)).collect();

        for advice in advices {
            let key = format!("{}.{}", advice.schema, advice.table);

            let mut entry = if let Some(mut existing_entry) = existing.get(&key).cloned() {
                // Preserve user overrides, update metadata
                existing_entry.primary_key_columns = advice.primary_key_columns.clone();
                existing_entry.recommendation_summary = advice.recommendation_summary.clone();
                existing_entry.columns = advice.columns.clone();
                existing_entry.last_refreshed = Utc::now();
                // Only update strategy if user hasn't overridden it
                // (we assume they haven't if recommendation matches)
                if existing_entry.recommendation_summary == advice.recommendation_summary {
                    existing_entry.strategy = advice.strategy;
                }
                // Note: last_extracted and extraction_state are preserved automatically via clone
                // Note: watermark_column is preserved if already set by user
                existing_entry
            } else {
                CatalogEntry::from_advice(advice)
            };

            // Update row count from metadata
            entry.row_count = row_counts.get(&key).copied();

            // Auto-detect watermark column if not already set by user
            if entry.watermark_column.is_none()
                && let Some(candidate) = watermark_columns.get(&key)
                && candidate.confidence > 0.3
            {
                // Only auto-set if confidence is reasonable (> 0.3)
                entry.watermark_column = Some(candidate.column_name.clone());
            }

            self.entries.push(entry);
        }

        Ok(())
    }

    /// Get all entries
    pub fn entries(&self) -> &[CatalogEntry] {
        &self.entries
    }

    /// Get mutable access to all entries
    pub fn entries_mut(&mut self) -> &mut Vec<CatalogEntry> {
        &mut self.entries
    }

    /// Get enabled entries sorted by priority (descending)
    pub fn enabled_entries(&self) -> Vec<&CatalogEntry> {
        let mut entries: Vec<_> = self.entries.iter().filter(|e| e.enabled).collect();
        entries.sort_by_key(|b| std::cmp::Reverse(b.priority));
        entries
    }

    /// Find entry by schema and table
    pub fn find(&self, schema: &str, table: &str) -> Option<&CatalogEntry> {
        self.entries
            .iter()
            .find(|e| e.schema == schema && e.table == table)
    }

    /// Find entry mutably by schema and table
    pub fn find_mut(&mut self, schema: &str, table: &str) -> Option<&mut CatalogEntry> {
        self.entries
            .iter_mut()
            .find(|e| e.schema == schema && e.table == table)
    }

    /// Update a single entry
    pub fn update_entry(&mut self, schema: &str, table: &str, updates: CatalogUpdate) -> bool {
        if let Some(entry) = self.find_mut(schema, table) {
            if let Some(enabled) = updates.enabled {
                entry.enabled = enabled;
            }
            if let Some(priority) = updates.priority {
                entry.priority = priority;
            }
            if let Some(custom_filter) = updates.custom_filter {
                entry.custom_filter = custom_filter;
            }
            if let Some(strategy) = updates.strategy {
                entry.strategy = strategy;
            }
            if let Some(use_hashing) = updates.use_hashing {
                entry.use_hashing = use_hashing;
            }
            if let Some(watermark_column) = updates.watermark_column {
                entry.watermark_column = watermark_column;
            }
            if let Some(schedule) = updates.schedule {
                entry.schedule = schedule.filter(|s| !s.trim().is_empty());
            }
            true
        } else {
            false
        }
    }

    /// Mark entry as extracted with updated state
    #[cfg(feature = "delta")]
    pub fn mark_extracted(&mut self, schema: &str, table: &str, state: StrategyState) {
        if let Some(entry) = self.find_mut(schema, table) {
            entry.last_extracted = Some(Utc::now());
            entry.extraction_state = Some(state);
        }
    }

    /// Persist extraction state for a single table using reload-and-merge.
    ///
    /// While holding the catalog directory lock, the latest `entries.json` is
    /// re-read from disk, only the state fields (`last_extracted`,
    /// `extraction_state`) of the given table are updated, and the file is
    /// atomically rewritten. This lets several processes (e.g. parallel
    /// Airflow tasks) share one catalog directory without clobbering each
    /// other's state or concurrent user edits. The in-memory catalog is
    /// updated as well.
    #[cfg(feature = "delta")]
    pub async fn checkpoint_extraction_state(
        &mut self,
        schema: &str,
        table: &str,
        state: StrategyState,
    ) -> Result<()> {
        let now = Utc::now();
        if let Some(entry) = self.find_mut(schema, table) {
            entry.last_extracted = Some(now);
            entry.extraction_state = Some(state.clone());
        }

        let dir = self.path.clone();
        let entries_path = dir.join("entries.json");
        let fallback = self.entries.clone();
        with_dir_lock(&dir, || async {
            let mut on_disk: Vec<CatalogEntry> = if entries_path.exists() {
                let content = fs::read_to_string(&entries_path)
                    .await
                    .context("Failed to read catalog entries")?;
                serde_json::from_str(&content).context("Failed to parse catalog entries")?
            } else {
                fallback
            };
            if let Some(entry) = on_disk
                .iter_mut()
                .find(|e| e.schema == schema && e.table == table)
            {
                entry.last_extracted = Some(now);
                entry.extraction_state = Some(state);
            }
            atomic_write_json(&entries_path, &on_disk)
                .await
                .context("Failed to write catalog entries")
        })
        .await
    }

    /// Distinct schedule tags present on enabled entries (sorted).
    pub fn schedules(&self) -> Vec<String> {
        let mut tags: Vec<String> = self
            .entries
            .iter()
            .filter(|e| e.enabled)
            .filter_map(|e| e.schedule.clone())
            .collect();
        tags.sort();
        tags.dedup();
        tags
    }

    /// Get catalog path
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of entries
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if empty
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Reset extraction state for all entries
    ///
    /// # Arguments
    /// * `preserve_config` - If true, only clears extraction state (last_extracted, extraction_state)
    ///   If false, also resets enabled/priority/custom_filter/watermark_column to defaults
    pub fn reset_extraction_state(&mut self, preserve_config: bool) {
        let reset_ts = Utc::now();
        for entry in &mut self.entries {
            // Always clear extraction state
            entry.last_extracted = None;
            entry.state_reset_at = Some(reset_ts);
            #[cfg(feature = "delta")]
            {
                entry.extraction_state = None;
            }

            // Optionally reset user configuration
            if !preserve_config {
                entry.enabled = true; // default_true()
                entry.priority = 0;
                entry.custom_filter = None;
                entry.use_hashing = false;
                entry.watermark_column = None;
            }
        }
    }

    /// Get count of entries with extraction state
    pub fn entries_with_state_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| e.last_extracted.is_some())
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_enabled_entries_ordering() {
        let mut catalog = Catalog::new(PathBuf::from("/tmp/test_catalog"));
        let make_entry = |table: &str, enabled: bool, priority: i32| CatalogEntry {
            schema: "dbo".to_string(),
            table: table.to_string(),
            primary_key_columns: vec![],
            row_count: None,
            columns: vec![],
            strategy: ExtractionStrategy::FullExtract,
            recommendation_summary: String::new(),
            enabled,
            priority,
            custom_filter: None,
            use_hashing: false,
            watermark_column: None,
            schedule: None,
            last_refreshed: Utc::now(),
            last_extracted: None,
            #[cfg(feature = "delta")]
            extraction_state: None,
            state_reset_at: None,
        };

        catalog.entries_mut().push(make_entry("t1", true, 10));
        catalog.entries_mut().push(make_entry("t2", false, 100));
        catalog.entries_mut().push(make_entry("t3", true, 50));
        catalog.entries_mut().push(make_entry("t4", true, 5));

        let enabled = catalog.enabled_entries();
        assert_eq!(enabled.len(), 3);
        assert_eq!(enabled[0].table, "t3");
        assert_eq!(enabled[1].table, "t1");
        assert_eq!(enabled[2].table, "t4");
    }

    fn entry(table: &str, schedule: Option<&str>) -> CatalogEntry {
        CatalogEntry {
            schema: "dbo".to_string(),
            table: table.to_string(),
            primary_key_columns: vec![],
            row_count: None,
            columns: vec![],
            strategy: ExtractionStrategy::FullExtract,
            recommendation_summary: String::new(),
            enabled: true,
            priority: 0,
            custom_filter: None,
            use_hashing: false,
            watermark_column: None,
            schedule: schedule.map(str::to_string),
            last_refreshed: Utc::now(),
            last_extracted: None,
            #[cfg(feature = "delta")]
            extraction_state: None,
            state_reset_at: None,
        }
    }

    #[test]
    fn test_schedules_distinct_sorted() {
        let mut catalog = Catalog::new(PathBuf::from("/tmp/test_catalog_sched"));
        catalog.entries_mut().push(entry("a", Some("hourly")));
        catalog.entries_mut().push(entry("b", Some("daily")));
        catalog.entries_mut().push(entry("c", Some("hourly")));
        catalog.entries_mut().push(entry("d", None));
        assert_eq!(catalog.schedules(), vec!["daily", "hourly"]);
    }

    #[cfg(feature = "delta")]
    #[tokio::test]
    async fn test_checkpoint_merges_with_concurrent_writer() {
        let dir = std::env::temp_dir().join(format!(
            "catalog_merge_{}_{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        let mut a = Catalog::new(&dir);
        a.entries_mut().push(entry("t1", None));
        a.entries_mut().push(entry("t2", None));
        a.save().await.unwrap();

        // Two independent processes load the same catalog
        let mut p1 = Catalog::load(&dir).await.unwrap();
        let mut p2 = Catalog::load(&dir).await.unwrap();

        p1.checkpoint_extraction_state(
            "dbo",
            "t1",
            StrategyState::ChangeTracking { last_version: 7 },
        )
        .await
        .unwrap();
        p2.checkpoint_extraction_state(
            "dbo",
            "t2",
            StrategyState::ChangeTracking { last_version: 9 },
        )
        .await
        .unwrap();

        let merged = Catalog::load(&dir).await.unwrap();
        assert_eq!(
            merged.find("dbo", "t1").unwrap().extraction_state,
            Some(StrategyState::ChangeTracking { last_version: 7 })
        );
        assert_eq!(
            merged.find("dbo", "t2").unwrap().extraction_state,
            Some(StrategyState::ChangeTracking { last_version: 9 })
        );
        let _ = fs::remove_dir_all(&dir).await;
    }
}
