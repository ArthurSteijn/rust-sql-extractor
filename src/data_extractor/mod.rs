pub mod cdc;
pub mod change_tracking;
pub mod full;
pub mod hashing;
pub mod partitioning;
pub mod watermark;

pub use crate::connectors::{
    format_watermark_literal, quote_identifier_segment, quote_table_identifier,
    validate_capture_instance, validate_custom_filter, validate_lsn,
};
pub use crate::types::{ExtractionState, StrategyState};
pub use cdc::parse_lsn_bytes;

use crate::connectors::Connector;
use crate::extraction_advisor::{ExtractionStrategy, TableExtractionAdvice};
use crate::writers::{DeltaWriter, MergeDeltaWriter};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Arc;
use tokio::fs;

/// Progress information for an active extraction
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressUpdate {
    pub schema: String,
    pub table: String,
    pub rows_processed: usize,
    pub total_rows: Option<usize>,
}

pub type ProgressCallback = Arc<dyn Fn(ProgressUpdate) + Send + Sync>;

/// Error that includes the failed query
#[derive(Debug)]
pub struct ExtractionError {
    pub message: String,
    pub query: String,
}

impl std::fmt::Display for ExtractionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ExtractionError {}

/// Typed error returned when SQL Server CDC or Change Tracking retention has
/// purged changes older than the saved cursor.
#[derive(Debug, Clone)]
pub struct RetentionExpiredError {
    pub schema: String,
    pub table: String,
    pub strategy: String,
    pub saved_cursor: String,
    pub min_valid_cursor: String,
}

impl std::fmt::Display for RetentionExpiredError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Incremental retention expired for {}.{} ({}): saved cursor {} is older than minimum valid cursor {}. Reset table state or enable auto_reseed_on_gap to run a full baseline.",
            self.schema, self.table, self.strategy, self.saved_cursor, self.min_valid_cursor
        )
    }
}

impl std::error::Error for RetentionExpiredError {}

/// Options for extraction behavior
#[derive(Debug, Clone)]
pub struct ExtractionOptions {
    /// Track deletions for CDC/CT (includes __$operation / SYS_CHANGE_OPERATION)
    pub track_deletes: bool,
    /// Batch size for extraction queries
    pub batch_size: usize,
    /// Force full table extraction, ignoring any saved state
    pub force_full: bool,
    /// Maximum number of tables to extract concurrently (defaults to 4)
    pub concurrency: usize,
    /// Automatically re-run a full baseline extract if incremental retention expired
    pub auto_reseed_on_gap: bool,
    /// Optional target Parquet file size in MB (`None` or `Some(0)` disables rotation)
    pub target_file_size_mb: Option<u64>,
    /// Number of parallel PK range partitions for full table extraction (defaults to 1)
    pub partitions: usize,
    /// Parquet column compression codec used by Delta Lake writers (defaults to `zstd(3)`)
    pub parquet_compression: crate::writers::ParquetCompression,
}

impl ExtractionOptions {
    /// Convert `target_file_size_mb` to bytes for `DeltaWriter` / `MergeDeltaWriter`.
    /// Returns `None` when unset or `0`.
    pub fn target_file_size_bytes(&self) -> Option<u64> {
        self.target_file_size_mb
            .filter(|&mb| mb > 0)
            .map(|mb| mb.saturating_mul(1024 * 1024))
    }
}

impl Default for ExtractionOptions {
    fn default() -> Self {
        Self {
            track_deletes: false,
            batch_size: 100000,
            force_full: false,
            concurrency: 4,
            auto_reseed_on_gap: false,
            target_file_size_mb: None,
            partitions: 1,
            parquet_compression: crate::writers::ParquetCompression::default(),
        }
    }
}

/// Result of a single table extraction
#[derive(Debug)]
pub struct ExtractionResult {
    pub state: ExtractionState,
    pub rows_extracted: usize,
    /// The SQL query used for extraction
    pub query: String,
}

pub struct DataExtractor<'a> {
    pub(crate) connector: &'a dyn Connector,
    pub(crate) output_dir: String,
    pub(crate) storage_options: std::collections::HashMap<String, String>,
    pub(crate) progress_callback: Option<ProgressCallback>,
}

impl<'a> DataExtractor<'a> {
    pub fn new(connector: &'a dyn Connector, output_dir: impl Into<String>) -> Self {
        Self {
            connector,
            output_dir: output_dir.into(),
            storage_options: std::collections::HashMap::new(),
            progress_callback: None,
        }
    }

    /// Set cloud storage credentials to pass through to the Delta writer.
    pub fn with_storage_options(
        mut self,
        options: std::collections::HashMap<String, String>,
    ) -> Self {
        self.storage_options = options;
        self
    }

    pub fn with_progress_callback(mut self, callback: ProgressCallback) -> Self {
        self.progress_callback = Some(callback);
        self
    }

    pub(crate) fn report_progress(
        &self,
        schema: &str,
        table: &str,
        rows_processed: usize,
        total_rows: Option<usize>,
    ) {
        if let Some(ref cb) = self.progress_callback {
            cb(ProgressUpdate {
                schema: schema.to_string(),
                table: table.to_string(),
                rows_processed,
                total_rows,
            });
        }
    }

    /// Helper to correctly build the output path, handling both local paths and remote URIs
    pub(crate) fn build_table_path(&self, schema: &str, table: &str) -> String {
        let name = format!("{}/{}", schema, table);
        if self.output_dir.contains("://") {
            let sep = if self.output_dir.ends_with('/') {
                ""
            } else {
                "/"
            };
            format!("{}{}{}", self.output_dir, sep, name)
        } else {
            Path::new(&self.output_dir)
                .join(name)
                .to_string_lossy()
                .into_owned()
        }
    }

    /// Extract a single table based on advice
    pub async fn extract_table(
        &self,
        advice: &TableExtractionAdvice,
        state: Option<ExtractionState>,
        options: &ExtractionOptions,
    ) -> Result<ExtractionResult> {
        self.extract_table_with_total_rows(advice, state, options, None)
            .await
    }

    /// Extract all tables from a list of advice, running up to `options.concurrency`
    /// tables in parallel.
    pub async fn extract_all(
        &self,
        advices: &[TableExtractionAdvice],
        options: &ExtractionOptions,
    ) -> Result<Vec<ExtractionResult>> {
        use futures::stream::{self, StreamExt};

        let concurrency = options.concurrency;
        let results: Vec<Result<ExtractionResult>> = stream::iter(advices.iter().cloned())
            .map(|advice| {
                let opts = options.clone();
                async move { self.extract_table(&advice, None, &opts).await }
            })
            .buffer_unordered(concurrency)
            .collect()
            .await;

        results.into_iter().collect()
    }

    /// Extract a single table from a catalog entry (supports custom_filter and reset tracking)
    pub async fn extract_from_catalog(
        &self,
        entry: &crate::catalog::CatalogEntry,
        options: &ExtractionOptions,
    ) -> Result<ExtractionResult> {
        let advice = entry.to_advice();

        if let Some(ref filter) = entry.custom_filter {
            return self
                .extract_with_filter(
                    &advice,
                    filter,
                    options,
                    entry.row_count.map(|c| c as usize),
                )
                .await;
        }

        let state = entry.extraction_state.as_ref().map(|s| ExtractionState {
            schema: entry.schema.clone(),
            table: entry.table.clone(),
            last_extraction: entry.last_extracted.unwrap_or_else(Utc::now),
            strategy_state: s.clone(),
        });

        self.extract_table_internal(
            &advice,
            state,
            entry.state_reset_at,
            options,
            entry.row_count.map(|c| c as usize),
        )
        .await
    }

    pub(crate) async fn ensure_empty_table_if_needed(
        &self,
        advice: &TableExtractionAdvice,
        table_path: &str,
        overwrite: bool,
    ) -> Result<()> {
        let columns = if !advice.columns.is_empty() {
            advice.columns.clone()
        } else {
            crate::metadata_extractor::MetadataExtractor::new(self.connector)
                .get_columns(&advice.schema, &advice.table)
                .await
                .unwrap_or_default()
        };

        crate::writers::delta_writer::ensure_empty_delta_table(
            table_path,
            &self.storage_options,
            &columns,
            advice.use_hashing,
            overwrite,
        )
        .await
    }

    /// Extract a single table based on advice, with optional total_rows for progress reporting
    pub async fn extract_table_with_total_rows(
        &self,
        advice: &TableExtractionAdvice,
        state: Option<ExtractionState>,
        options: &ExtractionOptions,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        self.extract_table_internal(advice, state, None, options, total_rows)
            .await
    }

    fn strategy_matches(advice: &ExtractionStrategy, state: &StrategyState) -> bool {
        match (advice, state) {
            (ExtractionStrategy::Cdc { .. }, StrategyState::Cdc { .. }) => true,
            (ExtractionStrategy::ChangeTracking { .. }, StrategyState::ChangeTracking { .. }) => {
                true
            }
            (ExtractionStrategy::Watermark { .. }, StrategyState::Watermark { last_value }) => {
                !last_value.is_null()
            }
            (ExtractionStrategy::FullExtract, StrategyState::FullExtract { .. }) => true,
            _ => false,
        }
    }

    async fn reconcile_state(
        &self,
        advice: &TableExtractionAdvice,
        table_path: &str,
        caller_state: Option<ExtractionState>,
        state_reset_at: Option<DateTime<Utc>>,
        force_full: bool,
    ) -> Option<ExtractionState> {
        if force_full {
            return None;
        }

        let delta_state = match crate::writers::delta_writer::read_committed_state(
            table_path,
            &self.storage_options,
        )
        .await
        {
            Ok(s) => s.filter(|ds| Self::strategy_matches(&advice.strategy, &ds.strategy_state)),
            Err(e) => {
                tracing::warn!(
                    "Could not inspect Delta log state for {}.{}: {}",
                    advice.schema,
                    advice.table,
                    e
                );
                None
            }
        };

        match (caller_state, delta_state) {
            (None, Some(ds)) => {
                if let Some(reset_ts) = state_reset_at
                    && ds.last_extraction <= reset_ts
                {
                    return None;
                }
                tracing::warn!(
                    "Recovered incremental extraction state from Delta log for {}.{}",
                    advice.schema,
                    advice.table
                );
                Some(ds)
            }
            (Some(cs), Some(ds)) => {
                let newer_than_reset = state_reset_at.is_none_or(|r| ds.last_extraction > r);
                if ds.last_extraction > cs.last_extraction && newer_than_reset {
                    tracing::warn!(
                        "Recovered newer extraction state from Delta log for {}.{} ({} > {})",
                        advice.schema,
                        advice.table,
                        ds.last_extraction,
                        cs.last_extraction
                    );
                    Some(ds)
                } else {
                    Some(cs)
                }
            }
            (cs, None) => cs,
        }
    }

    async fn extract_table_internal(
        &self,
        advice: &TableExtractionAdvice,
        caller_state: Option<ExtractionState>,
        state_reset_at: Option<DateTime<Utc>>,
        options: &ExtractionOptions,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        let table_path = self.build_table_path(&advice.schema, &advice.table);
        if !self.output_dir.contains("://") {
            fs::create_dir_all(&table_path).await?;
        }

        let state = self
            .reconcile_state(
                advice,
                &table_path,
                caller_state,
                state_reset_at,
                options.force_full,
            )
            .await;

        if options.force_full {
            return self
                .extract_full_with_state(advice, options, &table_path, total_rows)
                .await;
        }

        if advice.use_hashing && !advice.primary_key_columns.is_empty() {
            tracing::info!(
                "Hash-based extraction enabled for {}.{}, performing full extract with hash merge",
                advice.schema,
                advice.table
            );
            let mut writer = MergeDeltaWriter::new_with_storage_options(
                &table_path,
                advice.primary_key_columns.clone(),
                "_hash",
                self.storage_options.clone(),
            )
            .with_target_file_size(options.target_file_size_bytes())
            .with_parquet_compression(options.parquet_compression)
            .with_track_deletes(options.track_deletes);
            return self
                .extract_full_with_hash_merge(advice, options, &mut writer, &table_path, total_rows)
                .await;
        }

        match &advice.strategy {
            ExtractionStrategy::Cdc { capture_instance } => {
                if state.is_none() {
                    tracing::info!(
                        "No CDC state found for {}.{}, performing initial full extract",
                        advice.schema,
                        advice.table
                    );
                    self.extract_full_with_state(advice, options, &table_path, total_rows)
                        .await
                } else if options.track_deletes {
                    let mut writer = MergeDeltaWriter::new_with_storage_options(
                        &table_path,
                        advice.primary_key_columns.clone(),
                        "__$operation",
                        self.storage_options.clone(),
                    )
                    .with_target_file_size(options.target_file_size_bytes())
                    .with_parquet_compression(options.parquet_compression);
                    self.extract_cdc_incremental(
                        advice,
                        capture_instance,
                        state,
                        options,
                        &mut writer,
                        &table_path,
                        total_rows,
                    )
                    .await
                } else {
                    let mut writer = DeltaWriter::new_with_storage_options(
                        &table_path,
                        self.storage_options.clone(),
                    )
                    .with_target_file_size(options.target_file_size_bytes())
                    .with_parquet_compression(options.parquet_compression);
                    self.extract_cdc_incremental(
                        advice,
                        capture_instance,
                        state,
                        options,
                        &mut writer,
                        &table_path,
                        total_rows,
                    )
                    .await
                }
            }
            ExtractionStrategy::ChangeTracking { .. } => {
                if state.is_none() {
                    tracing::info!(
                        "No Change Tracking state found for {}.{}, performing initial full extract",
                        advice.schema,
                        advice.table
                    );
                    self.extract_full_with_state(advice, options, &table_path, total_rows)
                        .await
                } else if options.track_deletes {
                    let mut writer = MergeDeltaWriter::new_with_storage_options(
                        &table_path,
                        advice.primary_key_columns.clone(),
                        "SYS_CHANGE_OPERATION",
                        self.storage_options.clone(),
                    )
                    .with_target_file_size(options.target_file_size_bytes())
                    .with_parquet_compression(options.parquet_compression);
                    self.extract_change_tracking_incremental(
                        advice,
                        state,
                        options,
                        &mut writer,
                        &table_path,
                        total_rows,
                    )
                    .await
                } else {
                    let mut writer = DeltaWriter::new_with_storage_options(
                        &table_path,
                        self.storage_options.clone(),
                    )
                    .with_target_file_size(options.target_file_size_bytes())
                    .with_parquet_compression(options.parquet_compression);
                    self.extract_change_tracking_incremental(
                        advice,
                        state,
                        options,
                        &mut writer,
                        &table_path,
                        total_rows,
                    )
                    .await
                }
            }
            ExtractionStrategy::Watermark {
                column,
                watermark_type,
            } => {
                if state.is_none() {
                    tracing::info!(
                        "No watermark state found for {}.{}, performing initial full extract",
                        advice.schema,
                        advice.table
                    );
                    self.extract_full_with_state(advice, options, &table_path, total_rows)
                        .await
                } else {
                    let mut writer = DeltaWriter::new_with_storage_options(
                        &table_path,
                        self.storage_options.clone(),
                    )
                    .with_target_file_size(options.target_file_size_bytes())
                    .with_parquet_compression(options.parquet_compression);
                    self.extract_watermark(
                        advice,
                        column,
                        watermark_type,
                        state,
                        options,
                        &mut writer,
                        &table_path,
                        total_rows,
                    )
                    .await
                }
            }
            ExtractionStrategy::FullExtract => {
                let mut writer = DeltaWriter::new_with_storage_options(
                    &table_path,
                    self.storage_options.clone(),
                )
                .with_target_file_size(options.target_file_size_bytes())
                .with_parquet_compression(options.parquet_compression);
                self.extract_full(advice, options, &mut writer, &table_path, total_rows)
                    .await
            }
        }
    }
}

#[cfg(all(test, feature = "mssql"))]
mod tests {
    use super::*;
    use crate::connectors::mssql_dialect::{MSSQL_DIALECT, build_ct_select_and_join};
    use crate::connectors::tiberius_connector::TiberiusConnector;
    use crate::connectors::{SqlDialect, validate_custom_filter, validate_lsn};
    use crate::extraction_advisor::WatermarkType;
    use crate::types::{CellValue, ExtractedBatch};
    use futures::StreamExt;
    use std::sync::Mutex;

    #[test]
    fn test_build_table_path() {
        let connector = TiberiusConnector::new(
            "server=localhost;database=master;integratedSecurity=true".to_string(),
        );

        let extractor = DataExtractor::new(&connector, "output_dir");
        let path = extractor.build_table_path("SalesLT", "Customer");
        assert!(
            path.contains("SalesLT") && path.contains("Customer"),
            "Path should contain schema and table: {}",
            path
        );
        assert!(
            path.ends_with(&format!("SalesLT{}Customer", std::path::MAIN_SEPARATOR))
                || path.ends_with("SalesLT/Customer")
        );

        let extractor = DataExtractor::new(
            &connector,
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Files",
        );
        let path = extractor.build_table_path("SalesLT", "Customer");
        assert_eq!(
            path,
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Files/SalesLT/Customer"
        );

        let extractor = DataExtractor::new(
            &connector,
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Files/",
        );
        let path = extractor.build_table_path("SalesLT", "Customer");
        assert_eq!(
            path,
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/item/Files/SalesLT/Customer"
        );
    }

    #[test]
    fn test_apply_hashing_collision_resistance() {
        let mut b1 = ExtractedBatch::from_json_rows(
            "test",
            vec![serde_json::json!({"col1": "ab", "col2": "c"})],
            crate::types::ExtractionMetadata {
                source: "s".into(),
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "b1".into(),
            },
        )
        .unwrap();
        let mut b2 = ExtractedBatch::from_json_rows(
            "test",
            vec![serde_json::json!({"col1": "a", "col2": "bc"})],
            crate::types::ExtractionMetadata {
                source: "s".into(),
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "b2".into(),
            },
        )
        .unwrap();

        hashing::apply_hashing(&mut b1).unwrap();
        hashing::apply_hashing(&mut b2).unwrap();

        let h1 = b1.rows[0].get("_hash").unwrap().as_str().unwrap();
        let h2 = b2.rows[0].get("_hash").unwrap().as_str().unwrap();
        assert_ne!(
            h1, h2,
            "Concatenation of different column boundaries must not collide"
        );

        // Also ensure Int64(1) != Str("1")
        let mut b3 = ExtractedBatch::from_json_rows(
            "test",
            vec![serde_json::json!({"col": 1})],
            crate::types::ExtractionMetadata {
                source: "s".into(),
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "b3".into(),
            },
        )
        .unwrap();
        let mut b4 = ExtractedBatch::from_json_rows(
            "test",
            vec![serde_json::json!({"col": "1"})],
            crate::types::ExtractionMetadata {
                source: "s".into(),
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "b4".into(),
            },
        )
        .unwrap();
        hashing::apply_hashing(&mut b3).unwrap();
        hashing::apply_hashing(&mut b4).unwrap();
        assert_ne!(
            b3.rows[0].get("_hash").unwrap().as_str().unwrap(),
            b4.rows[0].get("_hash").unwrap().as_str().unwrap()
        );
    }

    #[test]
    fn test_validate_custom_filter() {
        assert!(validate_custom_filter("WHERE id > 10").is_ok());
        assert!(validate_custom_filter("id > 10").is_ok());
        assert!(validate_custom_filter("WHERE id = 5; DROP TABLE users;").is_err());
        assert!(validate_custom_filter("WHERE id = 5 -- comment").is_err());
        assert!(validate_custom_filter("WHERE id = 5 /* comment */").is_err());
    }

    #[test]
    fn test_validate_lsn() {
        assert!(validate_lsn("0x00000028000001600001").is_ok());
        assert!(validate_lsn("0x12AF").is_ok());
        assert!(validate_lsn("12AF").is_err());
        assert!(validate_lsn("0xZZZZ").is_err());
        assert!(validate_lsn("0x; DROP TABLE users;").is_err());
    }

    #[test]
    fn test_build_ct_select_and_join_projects_ct_primary_keys() {
        let pks = vec!["OrderID".to_string(), "LineID".to_string()];
        let (select_cols, pk_join) = build_ct_select_and_join(&pks, true).unwrap();
        assert_eq!(
            select_cols,
            "t.*, CT.[OrderID], CT.[LineID], CT.SYS_CHANGE_OPERATION"
        );
        assert_eq!(
            pk_join,
            "t.[OrderID] = CT.[OrderID] AND t.[LineID] = CT.[LineID]"
        );

        let (select_cols_no_op, _) = build_ct_select_and_join(&pks, false).unwrap();
        assert_eq!(select_cols_no_op, "t.*, CT.[OrderID], CT.[LineID]");

        assert!(build_ct_select_and_join(&[], true).is_err());
        assert!(build_ct_select_and_join(&["bad;col".to_string()], true).is_err());
        assert!(build_ct_select_and_join(&["bad/*comment*/col".to_string()], true).is_err());
    }

    #[test]
    fn test_quoted_schema_table_and_columns() {
        assert_eq!(
            MSSQL_DIALECT.quote_table("SalesLT", "Customer").unwrap(),
            "[SalesLT].[Customer]"
        );
        assert_eq!(
            MSSQL_DIALECT
                .quote_table("[SalesLT]", "[Customer]")
                .unwrap(),
            "[SalesLT].[Customer]"
        );
        assert!(
            MSSQL_DIALECT
                .quote_table("SalesLT; DROP TABLE x", "Customer")
                .is_err()
        );
        assert!(
            MSSQL_DIALECT
                .quote_table("SalesLT", "Customer; DROP TABLE x")
                .is_err()
        );
    }

    #[test]
    fn test_format_watermark_literal_valid_and_rejects_injection() {
        assert_eq!(
            format_watermark_literal(&WatermarkType::Identity, &serde_json::json!(42)).unwrap(),
            "42"
        );
        assert_eq!(
            format_watermark_literal(&WatermarkType::Identity, &serde_json::json!("-10")).unwrap(),
            "-10"
        );
        assert!(
            format_watermark_literal(
                &WatermarkType::Identity,
                &serde_json::json!("1 OR 1=1; DROP TABLE users")
            )
            .is_err()
        );

        assert_eq!(
            format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2025-01-15T10:20:30.123456Z")
            )
            .unwrap(),
            "CAST('2025-01-15 10:20:30.123456' AS DATETIME2(7))"
        );
        assert_eq!(
            format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2025-01-15 10:20:30.123")
            )
            .unwrap(),
            "'2025-01-15 10:20:30.123'"
        );
        assert_eq!(
            format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2025-01-15 10:20:30.1234567")
            )
            .unwrap(),
            "CAST('2025-01-15 10:20:30.1234567' AS DATETIME2(7))"
        );
        assert_eq!(
            format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2025-01-15 10:20:30.1230000")
            )
            .unwrap(),
            "'2025-01-15 10:20:30.123'"
        );
        assert_eq!(
            format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2025-01-15T10:20:30.123456+02:00")
            )
            .unwrap(),
            "CAST('2025-01-15 10:20:30.123456+02:00' AS DATETIMEOFFSET(7))"
        );
        assert!(
            format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2025-01-01'; DROP TABLE users;--")
            )
            .is_err()
        );

        assert_eq!(
            format_watermark_literal(
                &WatermarkType::RowVersion,
                &serde_json::json!("0x00000001A2B3")
            )
            .unwrap(),
            "0x00000001A2B3"
        );
        assert!(
            format_watermark_literal(
                &WatermarkType::RowVersion,
                &serde_json::json!("0x1234; DROP TABLE users")
            )
            .is_err()
        );
    }

    struct StubWatermarkConnector;

    #[async_trait::async_trait]
    impl Connector for StubWatermarkConnector {
        async fn discover_schema(&self, table: &str) -> Result<crate::types::TableSchema> {
            Ok(crate::types::TableSchema {
                name: table.to_string(),
                columns: vec![],
            })
        }

        fn extract_table_batches(
            &self,
            table: &str,
            batch_size: usize,
        ) -> futures::stream::BoxStream<'static, Result<ExtractedBatch>> {
            self.query_batches(table, &format!("SELECT * FROM {}", table), batch_size)
        }

        fn query_batches(
            &self,
            table_name: &str,
            query: &str,
            _batch_size: usize,
        ) -> futures::stream::BoxStream<'static, Result<ExtractedBatch>> {
            let rows = if query.contains("MAX(") {
                vec![serde_json::json!({ "max_val": "2025-02-01T12:00:00Z" })]
            } else {
                vec![
                    serde_json::json!({ "id": 1, "updated_at": "2025-01-01T00:00:00Z" }),
                    serde_json::json!({ "id": 2, "updated_at": "2025-02-01T12:00:00Z" }),
                ]
            };
            let batch = ExtractedBatch::from_json_rows(
                table_name.to_string(),
                rows,
                crate::types::ExtractionMetadata {
                    source: "stub".to_string(),
                    started_at: Utc::now(),
                    finished_at: None,
                    batch_id: "b1".to_string(),
                },
            )
            .unwrap();
            futures::stream::once(async move { Ok(batch) }).boxed()
        }
    }

    #[tokio::test]
    async fn test_watermark_first_run_captures_watermark_state() -> Result<()> {
        let out_dir = std::env::temp_dir().join(format!(
            "wm_first_run_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = tokio::fs::remove_dir_all(&out_dir).await;

        let connector = StubWatermarkConnector;
        let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy().as_ref());
        let advice = TableExtractionAdvice {
            schema: "dbo".to_string(),
            table: "events".to_string(),
            strategy: ExtractionStrategy::Watermark {
                column: "updated_at".to_string(),
                watermark_type: WatermarkType::DateTime,
            },
            primary_key_columns: vec!["id".to_string()],
            use_hashing: false,
            recommendation_summary: "Watermark".to_string(),
            columns: vec![],
        };

        let result = extractor
            .extract_table(&advice, None, &ExtractionOptions::default())
            .await?;

        let _ = tokio::fs::remove_dir_all(&out_dir).await;

        assert_eq!(result.rows_extracted, 2);
        match result.state.strategy_state {
            StrategyState::Watermark { last_value } => {
                assert_eq!(last_value, serde_json::json!("2025-02-01T12:00:00Z"));
            }
            other => panic!("Expected Watermark state on first run, got {:?}", other),
        }
        Ok(())
    }

    struct StubIncrementalConnector {
        min_lsn: String,
        max_lsn: String,
        next_from_lsn: String,
        ct_current: i64,
        ct_min_valid: Option<i64>,
        recorded_queries: Arc<Mutex<Vec<String>>>,
    }

    impl StubIncrementalConnector {
        fn new() -> Self {
            Self {
                min_lsn: "0x00000010000000000001".to_string(),
                max_lsn: "0x00000020000000000005".to_string(),
                next_from_lsn: "0x00000015000000000002".to_string(),
                ct_current: 100,
                ct_min_valid: Some(10),
                recorded_queries: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    #[async_trait::async_trait]
    impl Connector for StubIncrementalConnector {
        async fn discover_schema(&self, table: &str) -> Result<crate::types::TableSchema> {
            Ok(crate::types::TableSchema {
                name: table.to_string(),
                columns: vec![],
            })
        }

        fn extract_table_batches(
            &self,
            table: &str,
            batch_size: usize,
        ) -> futures::stream::BoxStream<'static, Result<ExtractedBatch>> {
            self.query_batches(table, &format!("SELECT * FROM {}", table), batch_size)
        }

        fn query_batches(
            &self,
            table_name: &str,
            query: &str,
            _batch_size: usize,
        ) -> futures::stream::BoxStream<'static, Result<ExtractedBatch>> {
            self.recorded_queries
                .lock()
                .unwrap()
                .push(query.to_string());
            let meta = crate::types::ExtractionMetadata {
                source: "stub".to_string(),
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "b1".to_string(),
            };

            let rows = if query.contains("fn_cdc_get_min_lsn") {
                vec![serde_json::json!({
                    "min_lsn": self.min_lsn,
                    "max_lsn": self.max_lsn,
                    "next_from_lsn": self.next_from_lsn,
                })]
            } else if query.contains("fn_cdc_get_max_lsn()") {
                vec![serde_json::json!({ "max_lsn": self.max_lsn })]
            } else if query.contains("CHANGE_TRACKING_MIN_VALID_VERSION") {
                match self.ct_min_valid {
                    Some(mv) => vec![serde_json::json!({
                        "current_version": self.ct_current,
                        "min_valid_version": mv,
                    })],
                    None => vec![serde_json::json!({
                        "current_version": self.ct_current,
                        "min_valid_version": null,
                    })],
                }
            } else if query.contains("CHANGE_TRACKING_CURRENT_VERSION") {
                vec![serde_json::json!({ "current_version": self.ct_current })]
            } else if query.contains("cdc.fn_cdc_get_all_changes") {
                vec![serde_json::json!({
                    "id": 1,
                    "name": "cdc_row",
                    "__$operation": 2,
                    "__$start_lsn": self.max_lsn,
                })]
            } else if query.contains("CHANGETABLE") {
                vec![serde_json::json!({
                    "id": 2,
                    "name": "ct_row",
                    "SYS_CHANGE_OPERATION": "I",
                })]
            } else {
                vec![serde_json::json!({ "id": 99, "name": "baseline" })]
            };

            let batch = ExtractedBatch::from_json_rows(table_name.to_string(), rows, meta).unwrap();
            futures::stream::once(async move { Ok(batch) }).boxed()
        }
    }

    #[tokio::test]
    async fn test_cdc_uses_incremented_from_lsn_and_pinned_max_and_detects_retention_gap()
    -> Result<()> {
        let out_dir = std::env::temp_dir().join(format!(
            "cdc_window_test_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = tokio::fs::remove_dir_all(&out_dir).await;

        let advice = TableExtractionAdvice {
            schema: "dbo".to_string(),
            table: "orders".to_string(),
            strategy: ExtractionStrategy::Cdc {
                capture_instance: "dbo_orders".to_string(),
            },
            primary_key_columns: vec!["id".to_string()],
            use_hashing: false,
            recommendation_summary: "CDC".to_string(),
            columns: vec![],
        };

        // 1. Valid incremental window -> uses next_from_lsn and pinned max_lsn with 'all'
        let conn = StubIncrementalConnector::new();
        let extractor = DataExtractor::new(&conn, out_dir.to_string_lossy().as_ref());
        let saved = ExtractionState {
            schema: "dbo".to_string(),
            table: "orders".to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Cdc {
                last_lsn: "0x00000015000000000001".to_string(),
            },
        };
        let res = extractor
            .extract_table(&advice, Some(saved), &ExtractionOptions::default())
            .await?;
        assert_eq!(res.rows_extracted, 1);
        assert!(res.query.contains("0x00000015000000000002"));
        assert!(res.query.contains("0x00000020000000000005"));
        assert!(res.query.ends_with("'all')"));
        assert!(!res.query.contains("all update old"));

        // 2. Empty window (next_from_lsn > max_lsn) -> short-circuits without calling fn_cdc_get_all_changes
        let mut idle_conn = StubIncrementalConnector::new();
        idle_conn.max_lsn = "0x00000015000000000001".to_string();
        idle_conn.next_from_lsn = "0x00000015000000000002".to_string();
        let idle_ext = DataExtractor::new(&idle_conn, out_dir.to_string_lossy().as_ref());
        let idle_res = idle_ext
            .extract_table(
                &advice,
                Some(ExtractionState {
                    schema: "dbo".to_string(),
                    table: "orders".to_string(),
                    last_extraction: Utc::now(),
                    strategy_state: StrategyState::Cdc {
                        last_lsn: "0x00000015000000000001".to_string(),
                    },
                }),
                &ExtractionOptions::default(),
            )
            .await?;
        assert_eq!(idle_res.rows_extracted, 0);
        assert!(
            !idle_conn
                .recorded_queries
                .lock()
                .unwrap()
                .iter()
                .any(|q| q.contains("fn_cdc_get_all_changes"))
        );

        // 3. Expired retention -> fails fast with RetentionExpiredError
        let mut stale_conn = StubIncrementalConnector::new();
        stale_conn.min_lsn = "0x00000018000000000000".to_string();
        let stale_ext = DataExtractor::new(&stale_conn, out_dir.to_string_lossy().as_ref());
        let stale_state = ExtractionState {
            schema: "dbo".to_string(),
            table: "orders".to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Cdc {
                last_lsn: "0x00000015000000000001".to_string(),
            },
        };
        let err = stale_ext
            .extract_table(
                &advice,
                Some(stale_state.clone()),
                &ExtractionOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<RetentionExpiredError>().is_some());

        // 4. With auto_reseed_on_gap = true -> reseeds via full baseline
        let reseed_opts = ExtractionOptions {
            auto_reseed_on_gap: true,
            ..Default::default()
        };
        let reseed_res = stale_ext
            .extract_table(&advice, Some(stale_state), &reseed_opts)
            .await?;
        assert!(reseed_res.query.starts_with("SELECT * FROM [dbo].[orders]"));

        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn test_ct_retention_validation_upper_bound_and_recovery_from_delta() -> Result<()> {
        let out_dir = std::env::temp_dir().join(format!(
            "ct_window_test_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = tokio::fs::remove_dir_all(&out_dir).await;

        let advice = TableExtractionAdvice {
            schema: "dbo".to_string(),
            table: "items".to_string(),
            strategy: ExtractionStrategy::ChangeTracking {
                min_valid_version: 1,
            },
            primary_key_columns: vec!["id".to_string()],
            use_hashing: false,
            recommendation_summary: "CT".to_string(),
            columns: vec![],
        };

        // 1. Valid CT window -> includes <= current_version and commits checkpoint to Delta log
        let conn = StubIncrementalConnector::new();
        let extractor = DataExtractor::new(&conn, out_dir.to_string_lossy().as_ref());
        let saved = ExtractionState {
            schema: "dbo".to_string(),
            table: "items".to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::ChangeTracking { last_version: 50 },
        };
        let res = extractor
            .extract_table(&advice, Some(saved), &ExtractionOptions::default())
            .await?;
        assert_eq!(res.rows_extracted, 1);
        assert!(res.query.contains("CT.SYS_CHANGE_VERSION > 50"));
        assert!(res.query.contains("CT.SYS_CHANGE_VERSION <= 100"));

        // Verify Delta log checkpoint recovers saved version=100 even when caller passes None!
        let mut next_conn = StubIncrementalConnector::new();
        next_conn.ct_current = 120;
        let next_ext = DataExtractor::new(&next_conn, out_dir.to_string_lossy().as_ref());
        let recovered_res = next_ext
            .extract_table(&advice, None, &ExtractionOptions::default())
            .await?;
        assert!(
            recovered_res.query.contains("CT.SYS_CHANGE_VERSION > 100"),
            "Must recover last_version=100 from Delta log, query was: {}",
            recovered_res.query
        );

        // 2. Expired CT retention -> fails fast with RetentionExpiredError
        let mut expired_conn = StubIncrementalConnector::new();
        expired_conn.ct_min_valid = Some(150);
        expired_conn.ct_current = 200;
        let expired_ext = DataExtractor::new(&expired_conn, out_dir.to_string_lossy().as_ref());
        let err = expired_ext
            .extract_table(
                &advice,
                Some(ExtractionState {
                    schema: "dbo".to_string(),
                    table: "items".to_string(),
                    last_extraction: Utc::now(),
                    strategy_state: StrategyState::ChangeTracking { last_version: 120 },
                }),
                &ExtractionOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(err.downcast_ref::<RetentionExpiredError>().is_some());

        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        Ok(())
    }

    #[test]
    fn test_custom_filter_blocks_tsql_stacking() {
        let cell = CellValue::Str("ok".to_string());
        assert_eq!(cell.as_str(), Some("ok"));
        assert!(validate_custom_filter("id = 1 DROP TABLE dbo.orders").is_err());
    }

    #[tokio::test]
    async fn test_watermark_null_saved_state_falls_back_to_full_extract() -> Result<()> {
        let out_dir = std::env::temp_dir().join(format!(
            "wm_null_state_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = tokio::fs::remove_dir_all(&out_dir).await;

        let connector = StubWatermarkConnector;
        let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy().as_ref());
        let advice = TableExtractionAdvice {
            schema: "dbo".to_string(),
            table: "events".to_string(),
            strategy: ExtractionStrategy::Watermark {
                column: "updated_at".to_string(),
                watermark_type: WatermarkType::DateTime,
            },
            primary_key_columns: vec!["id".to_string()],
            use_hashing: false,
            recommendation_summary: "Watermark".to_string(),
            columns: vec![],
        };

        let null_state = ExtractionState {
            schema: "dbo".to_string(),
            table: "events".to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Watermark {
                last_value: serde_json::Value::Null,
            },
        };

        let result = extractor
            .extract_table(&advice, Some(null_state), &ExtractionOptions::default())
            .await?;
        let _ = tokio::fs::remove_dir_all(&out_dir).await;

        assert_eq!(result.rows_extracted, 2);
        assert!(result.query.starts_with("SELECT * FROM [dbo].[events]"));
        match result.state.strategy_state {
            StrategyState::Watermark { last_value } => {
                assert_eq!(last_value, serde_json::json!("2025-02-01T12:00:00Z"));
            }
            other => panic!("Expected Watermark state, got {:?}", other),
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_reconcile_ignores_mismatched_strategy_in_delta_log() -> Result<()> {
        use crate::writers::Writer;

        let out_dir = std::env::temp_dir().join(format!(
            "wm_mismatch_reconcile_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        let table_dir = out_dir.join("cdc").join("SalesLT_Orders_CT");
        tokio::fs::create_dir_all(&table_dir).await?;

        // Seed Delta log with a stale null Watermark checkpoint
        let mut writer = DeltaWriter::new(table_dir.to_string_lossy());
        let seed_batch = ExtractedBatch::from_json_rows(
            "cdc.SalesLT_Orders_CT",
            vec![serde_json::json!({ "id": 1, "updated_at": "2025-01-01" })],
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "b0".to_string(),
            },
        )?;
        writer.write_batch(&seed_batch).await?;
        writer.set_commit_state(ExtractionState {
            schema: "cdc".to_string(),
            table: "SalesLT_Orders_CT".to_string(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Watermark {
                last_value: serde_json::Value::Null,
            },
        });
        writer.finish().await?;

        // Now extract with FullExtract strategy -> must ignore mismatched Watermark checkpoint and succeed
        let connector = StubWatermarkConnector;
        let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy().as_ref());
        let advice = TableExtractionAdvice {
            schema: "cdc".to_string(),
            table: "SalesLT_Orders_CT".to_string(),
            strategy: ExtractionStrategy::FullExtract,
            primary_key_columns: vec![],
            use_hashing: false,
            recommendation_summary: "Full".to_string(),
            columns: vec![],
        };

        let result = extractor
            .extract_table(&advice, None, &ExtractionOptions::default())
            .await?;
        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        assert_eq!(result.rows_extracted, 2);
        Ok(())
    }
}

#[cfg(all(test, feature = "delta"))]
mod arrow_tests {
    use super::*;
    use crate::extraction_advisor::WatermarkType;
    use futures::StreamExt;

    struct StubArrowConnector;

    #[async_trait::async_trait]
    impl Connector for StubArrowConnector {
        async fn discover_schema(&self, table: &str) -> Result<crate::types::TableSchema> {
            Ok(crate::types::TableSchema {
                name: table.to_string(),
                columns: vec![],
            })
        }

        fn supports_arrow_stream(&self) -> bool {
            true
        }

        fn query_record_batches(
            &self,
            _table_name: &str,
            query: &str,
            _batch_size: usize,
        ) -> Option<futures::stream::BoxStream<'static, Result<arrow_array::RecordBatch>>> {
            use arrow_array::{Int32Array, RecordBatch, StringArray};
            use arrow_schema::{DataType, Field, Schema};

            let batch = if query.contains("MAX(") {
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "max_val",
                    DataType::Int32,
                    true,
                )]));
                RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![20]))]).unwrap()
            } else {
                let schema = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("name", DataType::Utf8, true),
                ]));
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int32Array::from(vec![10, 20])),
                        Arc::new(StringArray::from(vec![Some("first"), Some("second")])),
                    ],
                )
                .unwrap()
            };
            Some(futures::stream::once(async move { Ok(batch) }).boxed())
        }

        fn extract_table_batches(
            &self,
            _table: &str,
            _batch_size: usize,
        ) -> futures::stream::BoxStream<'static, Result<crate::types::ExtractedBatch>> {
            panic!("Arrow fast path must not call JSON extract_table_batches")
        }

        fn query_batches(
            &self,
            table_name: &str,
            query: &str,
            _batch_size: usize,
        ) -> futures::stream::BoxStream<'static, Result<crate::types::ExtractedBatch>> {
            if query.contains("MAX(") {
                let batch = crate::types::ExtractedBatch::from_json_rows(
                    table_name.to_string(),
                    vec![serde_json::json!({ "max_val": 20 })],
                    crate::types::ExtractionMetadata {
                        source: "stub-arrow".to_string(),
                        started_at: chrono::Utc::now(),
                        finished_at: None,
                        batch_id: "b1".to_string(),
                    },
                )
                .unwrap();
                return futures::stream::once(async move { Ok(batch) }).boxed();
            }
            panic!("Arrow fast path must not call JSON query_batches for data extraction")
        }
    }

    #[tokio::test]
    async fn test_arrow_fast_path_full_and_watermark_extraction() -> Result<()> {
        let out_dir = std::env::temp_dir().join(format!(
            "arrow_fast_path_{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = tokio::fs::remove_dir_all(&out_dir).await;

        let connector = StubArrowConnector;
        let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy().as_ref());
        let advice = TableExtractionAdvice {
            schema: "dbo".to_string(),
            table: "items".to_string(),
            strategy: ExtractionStrategy::Watermark {
                column: "id".to_string(),
                watermark_type: WatermarkType::Identity,
            },
            primary_key_columns: vec!["id".to_string()],
            use_hashing: false,
            recommendation_summary: "Watermark".to_string(),
            columns: vec![],
        };

        // Run 1: initial full extract via Arrow fast path, capturing watermark state
        let res1 = extractor
            .extract_table(&advice, None, &ExtractionOptions::default())
            .await?;
        assert_eq!(res1.rows_extracted, 2);
        assert_eq!(
            res1.state.strategy_state,
            StrategyState::Watermark {
                last_value: serde_json::json!(20)
            }
        );

        // Run 2: incremental watermark extract via Arrow fast path
        let res2 = extractor
            .extract_table(&advice, Some(res1.state), &ExtractionOptions::default())
            .await?;
        assert_eq!(res2.rows_extracted, 2);
        assert!(res2.query.contains("WHERE [id] > 20"));

        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        Ok(())
    }
}

#[cfg(test)]
mod options_tests {
    use super::*;

    #[test]
    fn test_extraction_options_target_file_size_bytes() {
        let mut opts = ExtractionOptions::default();
        assert_eq!(opts.target_file_size_mb, None);
        assert_eq!(opts.target_file_size_bytes(), None);

        opts.target_file_size_mb = Some(0);
        assert_eq!(opts.target_file_size_bytes(), None);

        opts.target_file_size_mb = Some(256);
        assert_eq!(opts.target_file_size_bytes(), Some(256 * 1024 * 1024));
    }
}
