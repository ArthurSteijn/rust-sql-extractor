pub mod checkpoint;
pub mod hash_diff;
pub mod merge;
pub mod schema;

pub use checkpoint::{DELTA_STATE_METADATA_KEY, commit_actions_with_state, read_committed_state};
pub use merge::{ChangeOperation, MergeDeltaWriter, build_pk_tuple_predicate};
pub use schema::{batch_to_recordbatch, infer_schema, sql_type_to_delta_type, to_delta_type};

use crate::types::{ExtractedBatch, ExtractionState};
use anyhow::Result;
use async_trait::async_trait;
use deltalake::DeltaTable;
use deltalake::arrow::datatypes::Schema;
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::kernel::{Action, StructField, StructType};
use deltalake::protocol::SaveMode;
use deltalake::writer::{DeltaWriter as DeltaWriterTrait, RecordBatchWriter};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;
use url::Url;

use schema::{
    align_arrow_schema_with_delta, normalize_record_batch_for_delta, rows_to_record_batch,
};

/// Convert a local path or cloud URI into a [`Url`], delegating to
/// [`crate::azure_storage::path_to_url`].
pub fn path_to_url(path: &str) -> Result<Url> {
    crate::azure_storage::path_to_url(path)
}

pub(crate) fn is_missing_delta_table_error(err: &impl std::fmt::Display) -> bool {
    let msg = err.to_string();
    msg.contains("Not a Delta table") || msg.contains("no log files")
}

/// Try loading an existing Delta table without creating one. Returns `Ok(None)` if absent.
pub(crate) async fn try_open_existing_table(
    output_dir: &str,
    storage_options: &HashMap<String, String>,
) -> Result<Option<DeltaTable>> {
    let url = path_to_url(output_dir)?;
    let table_result = if storage_options.is_empty() {
        DeltaTable::try_from_url(url).await
    } else {
        DeltaTable::try_from_url_with_storage_options(url, storage_options.clone()).await
    };

    match table_result {
        Ok(table) if table.version().is_some() => Ok(Some(table)),
        Ok(_) => Ok(None),
        Err(e) if is_missing_delta_table_error(&e) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Open an existing Delta table or create/overwrite one with the supplied fields.
pub(crate) async fn open_or_create_delta_table(
    output_dir: &str,
    storage_options: &HashMap<String, String>,
    delta_fields: &[StructField],
    save_mode: SaveMode,
) -> Result<DeltaTable> {
    let url = path_to_url(output_dir)?;
    let table_result = if storage_options.is_empty() {
        DeltaTable::try_from_url(url.clone()).await
    } else {
        DeltaTable::try_from_url_with_storage_options(url.clone(), storage_options.clone()).await
    };

    let delta_table = match table_result {
        Ok(table) => table,
        Err(e) if is_missing_delta_table_error(&e) => {
            tracing::warn!(
                "Corrupted or empty delta table detected at {}, re-initializing: {}",
                url,
                e
            );
            let mut builder = deltalake::DeltaTableBuilder::from_url(url)?;
            if !storage_options.is_empty() {
                builder = builder.with_storage_options(storage_options.clone());
            }
            builder.build()?
        }
        Err(e) => return Err(e.into()),
    };

    let struct_type = StructType::try_new(delta_fields.to_vec())?;
    let table = delta_table
        .create()
        .with_save_mode(save_mode)
        .with_columns(struct_type.fields().cloned())
        .await?;
    Ok(table)
}

/// Delta Lake writer: writes extracted batches to a formal Delta Table.
pub struct DeltaWriter {
    output_dir: String,
    storage_options: HashMap<String, String>,
    table: Option<DeltaTable>,
    record_writer: tokio::sync::Mutex<Option<RecordBatchWriter>>,
    first_batch_written: bool,
    cached_schema: Option<Arc<Schema>>,
    pending_state: Option<ExtractionState>,
    target_file_size: Option<u64>,
    parquet_compression: crate::writers::ParquetCompression,
}

impl DeltaWriter {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            output_dir: path.into(),
            storage_options: HashMap::new(),
            table: None,
            record_writer: tokio::sync::Mutex::new(None),
            first_batch_written: false,
            cached_schema: None,
            pending_state: None,
            target_file_size: None,
            parquet_compression: crate::writers::ParquetCompression::default(),
        }
    }

    /// Create writer with cloud storage credentials (e.g. OneLake bearer token).
    pub fn new_with_storage_options(
        path: impl Into<String>,
        storage_options: HashMap<String, String>,
    ) -> Self {
        Self {
            output_dir: path.into(),
            storage_options,
            table: None,
            record_writer: tokio::sync::Mutex::new(None),
            first_batch_written: false,
            cached_schema: None,
            pending_state: None,
            target_file_size: None,
            parquet_compression: crate::writers::ParquetCompression::default(),
        }
    }

    /// Configure target Parquet file size in bytes (`None` or `Some(0)` disables rotation).
    pub fn with_target_file_size(mut self, bytes: Option<u64>) -> Self {
        self.target_file_size = bytes.filter(|&b| b > 0);
        self
    }

    /// Configure Parquet column compression codec (defaults to ZSTD level 3).
    pub fn with_parquet_compression(
        mut self,
        compression: crate::writers::ParquetCompression,
    ) -> Self {
        self.parquet_compression = compression;
        self
    }

    async fn write_prepared_record_batch(&mut self, record_batch: RecordBatch) -> Result<()> {
        let table = self
            .table
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("Delta table not initialized"))?;

        if !self.first_batch_written {
            self.first_batch_written = true;
        }

        let mut guard = self.record_writer.lock().await;
        if guard.is_none() {
            let writer_props = self.parquet_compression.to_writer_properties()?;
            let mut rb_writer =
                RecordBatchWriter::for_table(table)?.with_writer_properties(writer_props);
            if let Some(size) = self.target_file_size {
                rb_writer = rb_writer.with_target_file_size(size);
            }
            *guard = Some(rb_writer);
        }
        let writer = guard
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("RecordBatchWriter not initialized"))?;
        writer.write(record_batch).await?;
        Ok(())
    }
}

impl Default for DeltaWriter {
    fn default() -> Self {
        Self::new(".rust_sql_extractor_delta")
    }
}

/// Initialize or overwrite a Delta table before launching concurrent partition writers.
pub(crate) async fn init_table_for_parallel_write(
    output_dir: &str,
    storage_options: &HashMap<String, String>,
    delta_fields: &[StructField],
    overwrite: bool,
) -> Result<DeltaTable> {
    let save_mode = if overwrite {
        SaveMode::Overwrite
    } else {
        SaveMode::Ignore
    };
    open_or_create_delta_table(output_dir, storage_options, delta_fields, save_mode).await
}

/// Commit `Add` actions produced by parallel partition writers in a single atomic Delta transaction.
pub(crate) async fn commit_parallel_adds(
    table: &mut DeltaTable,
    adds: Vec<deltalake::kernel::Add>,
    state: Option<ExtractionState>,
) -> Result<()> {
    let actions: Vec<Action> = adds.into_iter().map(Action::Add).collect();
    commit_actions_with_state(table, actions, state).await
}

/// Ensure a valid Delta table exists on disk/storage even when 0 rows were extracted.
pub async fn ensure_empty_delta_table(
    output_dir: &str,
    storage_options: &HashMap<String, String>,
    columns: &[crate::catalog::ColumnEntry],
    use_hashing: bool,
    overwrite: bool,
) -> Result<()> {
    let mut delta_fields: Vec<StructField> = columns
        .iter()
        .map(|col| {
            StructField::new(
                col.name.clone(),
                sql_type_to_delta_type(&col.data_type),
                true,
            )
        })
        .collect();

    if use_hashing && !columns.iter().any(|c| c.name == "_hash") {
        delta_fields.push(StructField::new(
            "_hash",
            deltalake::kernel::DataType::Primitive(deltalake::kernel::PrimitiveType::String),
            true,
        ));
    }

    if delta_fields.is_empty() {
        tracing::warn!(
            "Cannot create empty Delta table at {}: no column metadata available",
            output_dir
        );
        return Ok(());
    }

    let url = path_to_url(output_dir)?;

    let table_result = if storage_options.is_empty() {
        DeltaTable::try_from_url(url.clone()).await
    } else {
        DeltaTable::try_from_url_with_storage_options(url.clone(), storage_options.clone()).await
    };

    let delta_table = match table_result {
        Ok(table) => table,
        Err(e) if is_missing_delta_table_error(&e) => {
            let mut builder = deltalake::DeltaTableBuilder::from_url(url)?;
            if !storage_options.is_empty() {
                builder = builder.with_storage_options(storage_options.clone());
            }
            builder.build()?
        }
        Err(e) => return Err(e.into()),
    };

    if delta_table.version().is_some() {
        if overwrite {
            debug!(
                "Empty Full/Overwrite extraction at {}: resetting rows and schema",
                output_dir
            );
            let struct_type = StructType::try_new(delta_fields)?;
            let _ = delta_table
                .create()
                .with_save_mode(SaveMode::Overwrite)
                .with_columns(struct_type.fields().cloned())
                .await?;
        } else {
            debug!(
                "Empty incremental extraction at {}: preserving existing Delta table",
                output_dir
            );
        }
        return Ok(());
    }

    tracing::info!(
        "Creating empty Delta table with {} columns at {}",
        delta_fields.len(),
        output_dir
    );
    let struct_type = StructType::try_new(delta_fields)?;
    let _ = delta_table
        .create()
        .with_save_mode(SaveMode::Ignore)
        .with_columns(struct_type.fields().cloned())
        .await?;
    Ok(())
}

#[async_trait]
impl super::Writer for DeltaWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        if batch.rows.is_empty() {
            debug!("skipping empty batch for Delta");
            return Ok(());
        }

        let is_full_extract = !self.first_batch_written
            && batch.extraction_strategy.as_deref() == Some("FullExtract");

        let arrow_schema = if let Some(ref schema) = self.cached_schema {
            schema.clone()
        } else {
            let inferred_fields = infer_schema(batch)?;
            if self.table.is_none() {
                let delta_fields: Vec<StructField> = inferred_fields
                    .iter()
                    .map(|f| {
                        StructField::new(
                            f.name().clone(),
                            to_delta_type(f.data_type()),
                            f.is_nullable(),
                        )
                    })
                    .collect();

                let save_mode = if is_full_extract {
                    SaveMode::Overwrite
                } else {
                    SaveMode::Ignore
                };
                let table = open_or_create_delta_table(
                    &self.output_dir,
                    &self.storage_options,
                    &delta_fields,
                    save_mode,
                )
                .await?;

                let aligned_fields = if is_full_extract {
                    inferred_fields
                } else {
                    align_arrow_schema_with_delta(&inferred_fields, &table.snapshot()?.schema())
                };
                let schema = Arc::new(Schema::new(aligned_fields));
                self.table = Some(table);
                self.cached_schema = Some(schema.clone());
                schema
            } else {
                let schema = Arc::new(Schema::new(inferred_fields));
                self.cached_schema = Some(schema.clone());
                schema
            }
        };

        let record_batch = rows_to_record_batch(&batch.rows, arrow_schema)?;
        self.write_prepared_record_batch(record_batch).await
    }

    async fn write_record_batch(
        &mut self,
        batch: &RecordBatch,
        extraction_strategy: Option<&str>,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            debug!("skipping empty Arrow RecordBatch for Delta");
            return Ok(());
        }

        let is_full_extract =
            !self.first_batch_written && extraction_strategy == Some("FullExtract");

        if self.table.is_none() {
            let schema = batch.schema();
            let delta_fields: Vec<StructField> = schema
                .fields()
                .iter()
                .map(|f| {
                    StructField::new(
                        f.name().clone(),
                        to_delta_type(f.data_type()),
                        f.is_nullable(),
                    )
                })
                .collect();

            let save_mode = if is_full_extract {
                SaveMode::Overwrite
            } else {
                SaveMode::Ignore
            };
            let table = open_or_create_delta_table(
                &self.output_dir,
                &self.storage_options,
                &delta_fields,
                save_mode,
            )
            .await?;
            self.table = Some(table);
            self.cached_schema = Some(schema);
        }

        let delta_schema = self
            .table
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Delta table not initialized"))?
            .snapshot()?
            .schema();
        let normalized = normalize_record_batch_for_delta(batch, &delta_schema)?;
        self.write_prepared_record_batch(normalized).await
    }

    fn set_commit_state(&mut self, state: ExtractionState) {
        self.pending_state = Some(state);
    }

    async fn finish(&mut self) -> Result<()> {
        debug!("finishing delta writer");
        let pending_state = self.pending_state.take();
        let mut guard = self.record_writer.lock().await;
        if let (Some(mut writer), Some(table)) = (guard.take(), self.table.as_mut()) {
            let adds: Vec<Action> = writer.flush().await?.into_iter().map(Action::Add).collect();
            commit_actions_with_state(table, adds, pending_state).await?;
        } else if let Some(state) = pending_state {
            drop(guard);
            if self.table.is_none()
                && let Some(existing) =
                    try_open_existing_table(&self.output_dir, &self.storage_options).await?
            {
                self.table = Some(existing);
            }
            if let Some(table) = self.table.as_mut()
                && table.version().is_some()
            {
                commit_actions_with_state(table, Vec::new(), Some(state)).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{CellValue, StrategyState, TypedRow};
    use serde_json::json;
    use std::path::Path;

    #[test]
    fn test_build_pk_tuple_predicate_skips_null_pk_values() {
        let single_pks = vec!["id".to_string()];
        let null_rows =
            vec![TypedRow::from_json_value(json!({"id": null, "name": "deleted"})).unwrap()];
        assert!(
            build_pk_tuple_predicate(&single_pks, &null_rows).is_none(),
            "Single PK with null value must return None instead of string literal 'null'"
        );

        let comp_pks = vec!["order_id".to_string(), "line_id".to_string()];
        let partial_null_rows =
            vec![TypedRow::from_json_value(json!({"order_id": 1, "line_id": null})).unwrap()];
        assert!(
            build_pk_tuple_predicate(&comp_pks, &partial_null_rows).is_none(),
            "Composite PK with a null component must return None"
        );

        let mixed_rows = vec![
            TypedRow::from_json_value(json!({"order_id": 1, "line_id": null})).unwrap(),
            TypedRow::from_json_value(json!({"order_id": 2, "line_id": 3})).unwrap(),
        ];
        let pred = build_pk_tuple_predicate(&comp_pks, &mixed_rows);
        assert!(pred.is_some());
        let pred_str = format!("{}", pred.unwrap());
        assert!(
            !pred_str.contains("null"),
            "Predicate must not contain literal 'null': {}",
            pred_str
        );
    }

    #[tokio::test]
    async fn test_composite_pk_delete_does_not_delete_cartesian_product() -> Result<()> {
        let table_dir = std::env::temp_dir().join(format!("delta_test_comp_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let pks = vec!["order_id".to_string(), "line_id".to_string()];
        let mut writer =
            MergeDeltaWriter::new(table_dir.to_string_lossy(), pks, "SYS_CHANGE_OPERATION");

        let mut batch1 = ExtractedBatch::from_json_rows(
            "dbo.OrderLines",
            vec![
                json!({"order_id": 1, "line_id": 1, "qty": 10, "SYS_CHANGE_OPERATION": "I"}),
                json!({"order_id": 1, "line_id": 2, "qty": 20, "SYS_CHANGE_OPERATION": "I"}),
                json!({"order_id": 2, "line_id": 1, "qty": 30, "SYS_CHANGE_OPERATION": "I"}),
                json!({"order_id": 2, "line_id": 2, "qty": 40, "SYS_CHANGE_OPERATION": "I"}),
            ],
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: chrono::Utc::now(),
                finished_at: None,
                batch_id: "b1".to_string(),
            },
        )?;
        batch1.extraction_strategy = Some("ChangeTracking".to_string());
        writer.write_batch_merge(&batch1).await?;

        let mut batch2 = ExtractedBatch::from_json_rows(
            "dbo.OrderLines",
            vec![
                json!({"order_id": 1, "line_id": 1, "qty": 11, "SYS_CHANGE_OPERATION": "U"}),
                json!({"order_id": 2, "line_id": 2, "qty": 44, "SYS_CHANGE_OPERATION": "U"}),
            ],
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: chrono::Utc::now(),
                finished_at: None,
                batch_id: "b2".to_string(),
            },
        )?;
        batch2.extraction_strategy = Some("ChangeTracking".to_string());
        writer.write_batch_merge(&batch2).await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(
            cnt, 4,
            "Composite PK upsert must not delete untouched (1,2) and (2,1) rows"
        );
        Ok(())
    }

    async fn count_delta_table_rows(table_dir: &Path) -> Result<i64> {
        let url = path_to_url(&table_dir.to_string_lossy())?;
        let table = deltalake::open_table(url).await?;
        let ctx = deltalake::datafusion::prelude::SessionContext::new();
        table.update_datafusion_session(&ctx.state())?;
        ctx.register_table("t", table.table_provider().await?)?;
        let df = ctx.sql("SELECT COUNT(*) FROM t").await?;
        let batches = df.collect().await?;
        Ok(batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<deltalake::arrow::array::Int64Array>()
            .unwrap()
            .value(0))
    }

    fn make_test_batch(
        rows: Vec<serde_json::Value>,
        strategy: &str,
        batch_id: &str,
    ) -> ExtractedBatch {
        let mut batch = ExtractedBatch::from_json_rows(
            "dbo.Items",
            rows,
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: chrono::Utc::now(),
                finished_at: None,
                batch_id: batch_id.to_string(),
            },
        )
        .unwrap();
        batch.extraction_strategy = Some(strategy.to_string());
        batch
    }

    #[tokio::test]
    async fn test_delta_writer_incremental_preserves_existing_rows() -> Result<()> {
        use crate::writers::Writer;

        let table_dir = std::env::temp_dir().join(format!("delta_test_inc_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let mut writer1 = DeltaWriter::new(table_dir.to_string_lossy());
        writer1
            .write_batch(&make_test_batch(
                vec![json!({"id": 1, "name": "a"}), json!({"id": 2, "name": "b"})],
                "Watermark",
                "b1",
            ))
            .await?;
        writer1.finish().await?;

        let mut writer2 = DeltaWriter::new(table_dir.to_string_lossy());
        writer2
            .write_batch(&make_test_batch(
                vec![json!({"id": 3, "name": "c"})],
                "Watermark",
                "b2",
            ))
            .await?;
        writer2.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(
            cnt, 3,
            "Incremental DeltaWriter must preserve existing rows"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_writer_full_extract_overwrites_existing_rows() -> Result<()> {
        use crate::writers::Writer;

        let table_dir = std::env::temp_dir().join(format!("delta_test_full_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let mut writer1 = DeltaWriter::new(table_dir.to_string_lossy());
        writer1
            .write_batch(&make_test_batch(
                vec![json!({"id": 1, "name": "a"}), json!({"id": 2, "name": "b"})],
                "FullExtract",
                "b1",
            ))
            .await?;
        writer1.finish().await?;

        let mut writer2 = DeltaWriter::new(table_dir.to_string_lossy());
        writer2
            .write_batch(&make_test_batch(
                vec![json!({"id": 99, "name": "fresh"})],
                "FullExtract",
                "b2",
            ))
            .await?;
        writer2.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(cnt, 1, "FullExtract must overwrite prior rows");
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_writer_multi_batch_commits_on_finish() -> Result<()> {
        use crate::writers::Writer;

        let table_dir = std::env::temp_dir().join(format!("delta_test_multi_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let mut writer = DeltaWriter::new(table_dir.to_string_lossy());
        writer
            .write_batch(&make_test_batch(
                vec![json!({"id": 1, "name": "a"})],
                "FullExtract",
                "b1",
            ))
            .await?;
        writer
            .write_batch(&make_test_batch(
                vec![json!({"id": 2, "name": "b"}), json!({"id": 3, "name": "c"})],
                "FullExtract",
                "b2",
            ))
            .await?;
        writer.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(cnt, 3, "All batches must be committed on finish()");
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_writer_target_file_size_rotates_parquet_files() -> Result<()> {
        use crate::writers::Writer;

        let table_dir = std::env::temp_dir().join(format!("delta_test_rotate_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        // Write 10 batches of 500 rows (5,000 total) with 8 KB target to force multi-file rotation
        let mut writer =
            DeltaWriter::new(table_dir.to_string_lossy()).with_target_file_size(Some(8 * 1024));

        let payload = "x".repeat(200);
        for batch_idx in 0..10_usize {
            let start = batch_idx * 500;
            let rows: Vec<serde_json::Value> = (start..start + 500)
                .map(|i| json!({"id": i, "payload": format!("{}-{}", i, payload)}))
                .collect();
            let batch = make_test_batch(rows, "FullExtract", &format!("b{}", batch_idx + 1));
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;

        let mut parquet_count = 0usize;
        let mut entries = tokio::fs::read_dir(&table_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_name().to_string_lossy().ends_with(".parquet") {
                parquet_count += 1;
            }
        }

        let row_count = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;

        assert_eq!(
            row_count, 5_000,
            "All rows must be committed across rotated files"
        );
        assert!(
            parquet_count >= 2,
            "Expected >= 2 rotated parquet files with 8 KB target, got {}",
            parquet_count
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_writer_parquet_compression_zstd_default_and_snappy() -> Result<()> {
        use crate::writers::{ParquetCompression, Writer};
        use deltalake::parquet::basic::Compression;
        use deltalake::parquet::file::reader::{FileReader, SerializedFileReader};

        async fn write_and_inspect(
            suffix: &str,
            compression: Option<ParquetCompression>,
        ) -> Result<(Compression, u64)> {
            let table_dir = std::env::temp_dir().join(format!(
                "delta_test_codec_{}_{}",
                suffix,
                uuid_or_nanos()
            ));
            let _ = tokio::fs::remove_dir_all(&table_dir).await;
            tokio::fs::create_dir_all(&table_dir).await?;

            let mut writer = DeltaWriter::new(table_dir.to_string_lossy());
            if let Some(c) = compression {
                writer = writer.with_parquet_compression(c);
            }

            let rows: Vec<serde_json::Value> = (0..2_000)
                .map(|i| {
                    json!({
                        "id": i,
                        "payload": format!(
                            "repetitive-payload-prefix-{:06}-{}",
                            i % 10,
                            "abcdef".repeat(20)
                        )
                    })
                })
                .collect();
            let batch = make_test_batch(rows, "FullExtract", "b1");
            writer.write_batch(&batch).await?;
            writer.finish().await?;

            let mut entries = tokio::fs::read_dir(&table_dir).await?;
            let mut pq_path = None;
            while let Some(entry) = entries.next_entry().await? {
                if entry.file_name().to_string_lossy().ends_with(".parquet") {
                    pq_path = Some(entry.path());
                    break;
                }
            }
            let pq_path = pq_path.expect("expected a written .parquet file");
            let file_len = tokio::fs::metadata(&pq_path).await?.len();
            let file = std::fs::File::open(&pq_path)?;
            let reader = SerializedFileReader::new(file)?;
            let actual_codec = reader.metadata().row_group(0).column(0).compression();

            let _ = tokio::fs::remove_dir_all(&table_dir).await;
            Ok((actual_codec, file_len))
        }

        let (default_codec, zstd_size) = write_and_inspect("default_zstd", None).await?;
        let (snappy_codec, snappy_size) =
            write_and_inspect("snappy", Some(ParquetCompression::Snappy)).await?;

        assert!(
            matches!(default_codec, Compression::ZSTD(_)),
            "Default DeltaWriter compression must be ZSTD, got {:?}",
            default_codec
        );
        assert_eq!(snappy_codec, Compression::SNAPPY);
        assert!(
            zstd_size < snappy_size,
            "Expected ZSTD ({} bytes) to be smaller than Snappy ({} bytes)",
            zstd_size,
            snappy_size
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_parallel_adds_commit_atomically_in_single_transaction() -> Result<()> {
        let table_dir = std::env::temp_dir().join(format!("delta_test_par_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let fields = vec![
            StructField::new(
                "id",
                deltalake::kernel::DataType::Primitive(deltalake::kernel::PrimitiveType::Long),
                false,
            ),
            StructField::new(
                "val",
                deltalake::kernel::DataType::Primitive(deltalake::kernel::PrimitiveType::String),
                true,
            ),
        ];

        let mut table = init_table_for_parallel_write(
            &table_dir.to_string_lossy(),
            &HashMap::new(),
            &fields,
            true,
        )
        .await?;
        let base_version = table.version().unwrap();

        let schema = Arc::new(Schema::new(vec![
            deltalake::arrow::datatypes::Field::new(
                "id",
                deltalake::arrow::datatypes::DataType::Int64,
                false,
            ),
            deltalake::arrow::datatypes::Field::new(
                "val",
                deltalake::arrow::datatypes::DataType::Utf8,
                true,
            ),
        ]));

        let mut all_adds = Vec::new();
        for part in 0..4_i64 {
            let mut rb_writer = RecordBatchWriter::for_table(&table)?;
            let ids: Vec<i64> = (part * 10..(part + 1) * 10).collect();
            let vals: Vec<String> = ids.iter().map(|i| format!("v-{}", i)).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(deltalake::arrow::array::Int64Array::from(ids)),
                    Arc::new(deltalake::arrow::array::StringArray::from(vals)),
                ],
            )?;
            rb_writer.write(batch).await?;
            all_adds.extend(rb_writer.flush().await?);
        }

        let state = ExtractionState {
            schema: "dbo".to_string(),
            table: "Orders".to_string(),
            last_extraction: chrono::Utc::now(),
            strategy_state: StrategyState::FullExtract { completed: true },
        };
        commit_parallel_adds(&mut table, all_adds, Some(state.clone())).await?;

        assert_eq!(table.version().unwrap(), base_version + 1);
        let row_count = count_delta_table_rows(&table_dir).await?;
        let committed_state =
            read_committed_state(&table_dir.to_string_lossy(), &HashMap::new()).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;

        assert_eq!(row_count, 40);
        assert_eq!(committed_state, Some(state));
        Ok(())
    }

    fn make_hashed_batch(rows: Vec<serde_json::Value>, batch_id: &str) -> ExtractedBatch {
        let mut batch = make_test_batch(rows, "FullExtract", batch_id);
        crate::data_extractor::hashing::apply_hashing(&mut batch).unwrap();
        batch
    }

    async fn count_parquet_files(dir: &Path) -> Result<usize> {
        let mut count = 0usize;
        let mut entries = tokio::fs::read_dir(dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_name().to_string_lossy().ends_with(".parquet") {
                count += 1;
            }
        }
        Ok(count)
    }

    #[tokio::test]
    async fn test_hash_diff_merge_skips_unchanged_and_applies_surgical_updates() -> Result<()> {
        use crate::writers::Writer;

        let table_dir =
            std::env::temp_dir().join(format!("delta_test_hash_diff_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let pks = vec!["id".to_string()];

        // Run 1: Baseline load of 10 rows across 2 batches -> commits once
        {
            let mut w1 = MergeDeltaWriter::new(table_dir.to_string_lossy(), pks.clone(), "_hash");
            let b1 = make_hashed_batch(
                (1..=5)
                    .map(|i| json!({"id": i, "val": format!("v{}", i)}))
                    .collect(),
                "b1",
            );
            let b2 = make_hashed_batch(
                (6..=10)
                    .map(|i| json!({"id": i, "val": format!("v{}", i)}))
                    .collect(),
                "b2",
            );
            w1.write_batch_with_hash_merge(&b1).await?;
            w1.write_batch_with_hash_merge(&b2).await?;
            w1.finish().await?;
        }

        let files_after_run1 = count_parquet_files(&table_dir).await?;
        assert_eq!(count_delta_table_rows(&table_dir).await?, 10);

        // Run 2: Identical rows -> writes 0 new Parquet files
        {
            let mut w2 = MergeDeltaWriter::new(table_dir.to_string_lossy(), pks.clone(), "_hash");
            let b = make_hashed_batch(
                (1..=10)
                    .map(|i| json!({"id": i, "val": format!("v{}", i)}))
                    .collect(),
                "b3",
            );
            w2.write_batch_with_hash_merge(&b).await?;
            w2.finish().await?;
        }
        let files_after_run2 = count_parquet_files(&table_dir).await?;
        assert_eq!(
            files_after_run2, files_after_run1,
            "Unchanged re-run must not write any new Parquet files"
        );

        // Run 3: 1 updated (id=3), 1 inserted (id=11), 1 deleted (id=1) with track_deletes=true
        {
            let mut w3 = MergeDeltaWriter::new(table_dir.to_string_lossy(), pks, "_hash")
                .with_track_deletes(true);
            let mut rows: Vec<serde_json::Value> = (2..=10)
                .map(|i| {
                    if i == 3 {
                        json!({"id": 3, "val": "v3_updated"})
                    } else {
                        json!({"id": i, "val": format!("v{}", i)})
                    }
                })
                .collect();
            rows.push(json!({"id": 11, "val": "v11"}));
            let b = make_hashed_batch(rows, "b4");
            w3.write_batch_with_hash_merge(&b).await?;
            w3.finish().await?;
        }

        let final_count = count_delta_table_rows(&table_dir).await?;
        assert_eq!(
            final_count, 10,
            "9 kept + 1 updated + 1 inserted - 1 deleted = 10"
        );

        let url = path_to_url(&table_dir.to_string_lossy())?;
        let table = deltalake::open_table(url).await?;
        let ctx = deltalake::datafusion::prelude::SessionContext::new();
        table.update_datafusion_session(&ctx.state())?;
        ctx.register_table("t", table.table_provider().await?)?;
        let updated_df = ctx
            .sql("SELECT val FROM t WHERE id = 3")
            .await?
            .collect()
            .await?;
        let val =
            deltalake::arrow::util::display::array_value_to_string(updated_df[0].column(0), 0)?;
        assert_eq!(val, "v3_updated");

        let deleted_df = ctx
            .sql("SELECT COUNT(*) FROM t WHERE id = 1")
            .await?
            .collect()
            .await?;
        let del_cnt = deleted_df[0]
            .column(0)
            .as_any()
            .downcast_ref::<deltalake::arrow::array::Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(del_cnt, 0);

        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        Ok(())
    }

    #[tokio::test]
    async fn test_hash_diff_merge_composite_pk() -> Result<()> {
        use crate::writers::Writer;

        let table_dir =
            std::env::temp_dir().join(format!("delta_test_hash_comp_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let pks = vec!["order_id".to_string(), "line_id".to_string()];

        let mut w1 = MergeDeltaWriter::new(table_dir.to_string_lossy(), pks.clone(), "_hash");
        w1.write_batch_with_hash_merge(&make_hashed_batch(
            vec![
                json!({"order_id": 1, "line_id": 1, "qty": 10}),
                json!({"order_id": 1, "line_id": 2, "qty": 20}),
                json!({"order_id": 2, "line_id": 1, "qty": 30}),
            ],
            "b1",
        ))
        .await?;
        w1.finish().await?;

        let mut w2 = MergeDeltaWriter::new(table_dir.to_string_lossy(), pks, "_hash")
            .with_track_deletes(true);
        w2.write_batch_with_hash_merge(&make_hashed_batch(
            vec![
                json!({"order_id": 1, "line_id": 1, "qty": 15}), // updated
                json!({"order_id": 1, "line_id": 2, "qty": 20}), // unchanged
                                                                 // (2,1) deleted
            ],
            "b2",
        ))
        .await?;
        w2.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(cnt, 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_writer_lossless_decimal_and_binary_and_checkpoint() -> Result<()> {
        use crate::writers::Writer;
        use rust_decimal::Decimal;
        use std::str::FromStr;

        let table_dir =
            std::env::temp_dir().join(format!("delta_test_typed_ckpt_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let cols: Arc<[String]> =
            Arc::from(["id".to_string(), "price".to_string(), "payload".to_string()]);
        let rows = vec![TypedRow::new(
            cols,
            vec![
                CellValue::Int64(7),
                CellValue::Decimal(Decimal::from_str("12345678901234.5678901234").unwrap()),
                CellValue::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]),
            ],
        )];
        let batch = ExtractedBatch::with_strategy(
            "dbo.Typed",
            rows,
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: chrono::Utc::now(),
                finished_at: None,
                batch_id: "b1".to_string(),
            },
            "FullExtract",
        );

        let expected_state = ExtractionState {
            schema: "dbo".to_string(),
            table: "Typed".to_string(),
            last_extraction: chrono::Utc::now(),
            strategy_state: StrategyState::ChangeTracking { last_version: 42 },
        };

        let mut writer = DeltaWriter::new(table_dir.to_string_lossy());
        writer.write_batch(&batch).await?;
        writer.set_commit_state(expected_state.clone());
        writer.finish().await?;

        let url = path_to_url(&table_dir.to_string_lossy())?;
        let table = deltalake::open_table(url).await?;
        let schema_str = format!("{:?}", table.snapshot()?.schema());
        assert!(
            schema_str.contains("DecimalType { precision: 38, scale: 10 }"),
            "got: {schema_str}"
        );
        assert!(schema_str.contains("Binary"), "got: {schema_str}");

        let recovered = read_committed_state(&table_dir.to_string_lossy(), &HashMap::new()).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(
            recovered.as_ref().map(|s| &s.strategy_state),
            Some(&StrategyState::ChangeTracking { last_version: 42 })
        );
        Ok(())
    }

    fn uuid_or_nanos() -> i64 {
        static COUNTER: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
        let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0) + seq
    }

    fn sample_columns() -> Vec<crate::catalog::ColumnEntry> {
        vec![
            crate::catalog::ColumnEntry {
                name: "id".to_string(),
                data_type: "int".to_string(),
                is_nullable: false,
                is_identity: true,
            },
            crate::catalog::ColumnEntry {
                name: "amount".to_string(),
                data_type: "decimal".to_string(),
                is_nullable: true,
                is_identity: false,
            },
            crate::catalog::ColumnEntry {
                name: "active".to_string(),
                data_type: "bit".to_string(),
                is_nullable: false,
                is_identity: false,
            },
            crate::catalog::ColumnEntry {
                name: "name".to_string(),
                data_type: "nvarchar".to_string(),
                is_nullable: true,
                is_identity: false,
            },
            crate::catalog::ColumnEntry {
                name: "updated_at".to_string(),
                data_type: "datetime2".to_string(),
                is_nullable: true,
                is_identity: false,
            },
        ]
    }

    #[tokio::test]
    async fn test_ensure_empty_delta_table_creates_queryable_zero_row_table() -> Result<()> {
        let table_dir =
            std::env::temp_dir().join(format!("delta_test_empty_create_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let cols = sample_columns();
        let opts = HashMap::new();
        ensure_empty_delta_table(&table_dir.to_string_lossy(), &opts, &cols, true, true).await?;

        assert!(
            table_dir.join("_delta_log").exists(),
            "_delta_log must exist"
        );

        let url = path_to_url(&table_dir.to_string_lossy())?;
        let table = deltalake::open_table(url).await?;
        let schema_fields: Vec<String> = table
            .snapshot()?
            .schema()
            .fields()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(
            schema_fields,
            vec!["id", "amount", "active", "name", "updated_at", "_hash"]
        );

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(cnt, 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_ensure_empty_delta_table_preserves_existing_rows_when_not_overwrite() -> Result<()>
    {
        use crate::writers::Writer;
        let table_dir =
            std::env::temp_dir().join(format!("delta_test_empty_keep_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let mut writer = DeltaWriter::new(table_dir.to_string_lossy());
        let cols: Arc<[String]> = Arc::from([
            "id".to_string(),
            "amount".to_string(),
            "active".to_string(),
            "name".to_string(),
            "updated_at".to_string(),
        ]);
        let batch = ExtractedBatch::with_strategy(
            "dbo.Items",
            vec![
                TypedRow::new(
                    cols.clone(),
                    vec![
                        CellValue::Int64(1),
                        CellValue::Decimal(rust_decimal::Decimal::new(105, 1)),
                        CellValue::Bool(true),
                        CellValue::Str("a".to_string()),
                        CellValue::Str("2026-01-01".to_string()),
                    ],
                ),
                TypedRow::new(
                    cols,
                    vec![
                        CellValue::Int64(2),
                        CellValue::Decimal(rust_decimal::Decimal::new(205, 1)),
                        CellValue::Bool(false),
                        CellValue::Str("b".to_string()),
                        CellValue::Str("2026-01-02".to_string()),
                    ],
                ),
            ],
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: chrono::Utc::now(),
                finished_at: None,
                batch_id: "b1".to_string(),
            },
            "Watermark",
        );
        writer.write_batch(&batch).await?;
        writer.finish().await?;

        let opts = HashMap::new();
        ensure_empty_delta_table(
            &table_dir.to_string_lossy(),
            &opts,
            &sample_columns(),
            false,
            false,
        )
        .await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(cnt, 2, "Incremental empty run must keep existing rows");
        Ok(())
    }

    #[tokio::test]
    async fn test_ensure_empty_delta_table_clears_existing_rows_when_overwrite() -> Result<()> {
        use crate::writers::Writer;
        let table_dir =
            std::env::temp_dir().join(format!("delta_test_empty_overwrite_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let mut writer = DeltaWriter::new(table_dir.to_string_lossy());
        let batch = make_test_batch(
            vec![
                json!({"id": 1, "amount": 10.5, "active": true, "name": "a", "updated_at": "2026-01-01"}),
                json!({"id": 2, "amount": 20.5, "active": false, "name": "b", "updated_at": "2026-01-02"}),
            ],
            "FullExtract",
            "b1",
        );
        writer.write_batch(&batch).await?;
        writer.finish().await?;

        let opts = HashMap::new();
        ensure_empty_delta_table(
            &table_dir.to_string_lossy(),
            &opts,
            &sample_columns(),
            false,
            true,
        )
        .await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(cnt, 0, "Overwrite empty run must clear existing rows");
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_delta_table_accepts_subsequent_batch_writes() -> Result<()> {
        use crate::writers::Writer;
        let table_dir =
            std::env::temp_dir().join(format!("delta_test_empty_then_write_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let opts = HashMap::new();
        ensure_empty_delta_table(
            &table_dir.to_string_lossy(),
            &opts,
            &sample_columns(),
            false,
            true,
        )
        .await?;
        assert_eq!(count_delta_table_rows(&table_dir).await?, 0);

        let mut writer = DeltaWriter::new(table_dir.to_string_lossy());
        let cols: Arc<[String]> = Arc::from([
            "id".to_string(),
            "amount".to_string(),
            "active".to_string(),
            "name".to_string(),
            "updated_at".to_string(),
        ]);
        let batch = ExtractedBatch::with_strategy(
            "dbo.Items",
            vec![
                TypedRow::new(
                    cols.clone(),
                    vec![
                        CellValue::Int64(1),
                        CellValue::Decimal(rust_decimal::Decimal::new(105, 1)),
                        CellValue::Bool(true),
                        CellValue::Str("a".to_string()),
                        CellValue::Str("2026-01-01".to_string()),
                    ],
                ),
                TypedRow::new(
                    cols,
                    vec![
                        CellValue::Int64(2),
                        CellValue::Decimal(rust_decimal::Decimal::new(205, 1)),
                        CellValue::Bool(false),
                        CellValue::Str("b".to_string()),
                        CellValue::Str("2026-01-02".to_string()),
                    ],
                ),
            ],
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: chrono::Utc::now(),
                finished_at: None,
                batch_id: "b1".to_string(),
            },
            "Watermark",
        );
        writer.write_batch(&batch).await?;
        writer.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(cnt, 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_full_extract_overwrites_legacy_utf8_schema_with_binary_and_decimal() -> Result<()>
    {
        use crate::writers::Writer;
        use rust_decimal::Decimal;
        use std::str::FromStr;

        let table_dir =
            std::env::temp_dir().join(format!("delta_test_legacy_ow_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        // 1. Simulate a pre-PR#4 Delta table where LSNs were Utf8 strings and amounts were Float64
        let mut legacy_writer = DeltaWriter::new(table_dir.to_string_lossy());
        let legacy_batch = make_test_batch(
            vec![json!({"start_lsn": "0x0001", "amount": 12.5})],
            "FullExtract",
            "b1",
        );
        legacy_writer.write_batch(&legacy_batch).await?;
        legacy_writer.finish().await?;

        // 2. Run a new FullExtract with Binary Bytes and Decimal128
        let mut new_writer = DeltaWriter::new(table_dir.to_string_lossy());
        let cols: Arc<[String]> = Arc::from(["start_lsn".to_string(), "amount".to_string()]);
        let new_batch = ExtractedBatch::with_strategy(
            "cdc.lsn_time_mapping",
            vec![TypedRow::new(
                cols,
                vec![
                    CellValue::Bytes(vec![0x00, 0x00, 0x00, 0x28]),
                    CellValue::Decimal(Decimal::from_str("99.95").unwrap()),
                ],
            )],
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: chrono::Utc::now(),
                finished_at: None,
                batch_id: "b2".to_string(),
            },
            "FullExtract",
        );
        new_writer.write_batch(&new_batch).await?;
        new_writer.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let url = path_to_url(&table_dir.to_string_lossy())?;
        let table = deltalake::open_table(url).await?;
        let schema_str = format!("{:?}", table.snapshot()?.schema());
        let _ = tokio::fs::remove_dir_all(&table_dir).await;

        assert_eq!(cnt, 1);
        assert!(schema_str.contains("Binary"), "got: {schema_str}");
        assert!(
            schema_str.contains("DecimalType { precision: 38, scale: 10 }"),
            "got: {schema_str}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_incremental_append_coerces_to_existing_legacy_utf8_schema() -> Result<()> {
        use crate::writers::Writer;

        let table_dir =
            std::env::temp_dir().join(format!("delta_test_legacy_inc_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        // 1. Existing table has start_lsn as Utf8
        let mut legacy_writer = DeltaWriter::new(table_dir.to_string_lossy());
        let legacy_batch = make_test_batch(vec![json!({"start_lsn": "0x0001"})], "Watermark", "b1");
        legacy_writer.write_batch(&legacy_batch).await?;
        legacy_writer.finish().await?;

        // 2. Incremental append passes CellValue::Bytes -> must coerce to Utf8 cleanly
        let mut inc_writer = DeltaWriter::new(table_dir.to_string_lossy());
        let cols: Arc<[String]> = Arc::from(["start_lsn".to_string()]);
        let inc_batch = ExtractedBatch::with_strategy(
            "cdc.lsn_time_mapping",
            vec![TypedRow::new(
                cols,
                vec![CellValue::Bytes(vec![0x00, 0x02])],
            )],
            crate::types::ExtractionMetadata {
                source: "test".to_string(),
                started_at: chrono::Utc::now(),
                finished_at: None,
                batch_id: "b2".to_string(),
            },
            "Watermark",
        );
        inc_writer.write_batch(&inc_batch).await?;
        inc_writer.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(
            cnt, 2,
            "Incremental append must preserve both old and new rows"
        );
        Ok(())
    }

    #[test]
    fn test_to_delta_type_maps_rich_arrow_types() {
        use deltalake::arrow::datatypes::{DataType, TimeUnit};
        use deltalake::kernel::{DataType as DeltaDataType, PrimitiveType};

        assert_eq!(
            to_delta_type(&DataType::Int8),
            DeltaDataType::Primitive(PrimitiveType::Byte)
        );
        assert_eq!(
            to_delta_type(&DataType::Int16),
            DeltaDataType::Primitive(PrimitiveType::Short)
        );
        assert_eq!(
            to_delta_type(&DataType::Int32),
            DeltaDataType::Primitive(PrimitiveType::Integer)
        );
        assert_eq!(
            to_delta_type(&DataType::Int64),
            DeltaDataType::Primitive(PrimitiveType::Long)
        );
        assert_eq!(
            to_delta_type(&DataType::Float32),
            DeltaDataType::Primitive(PrimitiveType::Float)
        );
        assert_eq!(
            to_delta_type(&DataType::Float64),
            DeltaDataType::Primitive(PrimitiveType::Double)
        );
        assert_eq!(
            to_delta_type(&DataType::Boolean),
            DeltaDataType::Primitive(PrimitiveType::Boolean)
        );
        assert_eq!(
            to_delta_type(&DataType::Binary),
            DeltaDataType::Primitive(PrimitiveType::Binary)
        );
        assert_eq!(
            to_delta_type(&DataType::Date32),
            DeltaDataType::Primitive(PrimitiveType::Date)
        );
        assert_eq!(
            to_delta_type(&DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into())
            )),
            DeltaDataType::Primitive(PrimitiveType::Timestamp)
        );
        assert_eq!(
            to_delta_type(&DataType::Timestamp(TimeUnit::Microsecond, None)),
            DeltaDataType::Primitive(PrimitiveType::TimestampNtz)
        );
        assert_eq!(
            to_delta_type(&DataType::Decimal128(18, 2)),
            DeltaDataType::Primitive(PrimitiveType::decimal(18, 2).unwrap())
        );
    }

    #[tokio::test]
    async fn test_delta_writer_write_record_batch_preserves_types_and_appends() -> Result<()> {
        use crate::writers::Writer;
        use deltalake::arrow::array::{BooleanArray, Decimal128Array, Int32Array, StringArray};
        use deltalake::arrow::datatypes::{DataType, Field};
        use deltalake::kernel::{DataType as DeltaDataType, PrimitiveType};

        let table_dir =
            std::env::temp_dir().join(format!("delta_test_arrow_inc_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Decimal128(10, 2), true),
            Field::new("active", DataType::Boolean, false),
        ]));

        let rb1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("alpha"), None])),
                Arc::new(
                    Decimal128Array::from(vec![Some(12345), Some(67890)])
                        .with_precision_and_scale(10, 2)?,
                ),
                Arc::new(BooleanArray::from(vec![true, false])),
            ],
        )?;

        let mut writer1 = DeltaWriter::new(table_dir.to_string_lossy());
        writer1.write_record_batch(&rb1, Some("Watermark")).await?;
        writer1.finish().await?;

        let rb2 = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(StringArray::from(vec![Some("gamma")])),
                Arc::new(Decimal128Array::from(vec![Some(999)]).with_precision_and_scale(10, 2)?),
                Arc::new(BooleanArray::from(vec![true])),
            ],
        )?;

        let mut writer2 = DeltaWriter::new(table_dir.to_string_lossy());
        writer2.write_record_batch(&rb2, Some("Watermark")).await?;
        writer2.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let url = path_to_url(&table_dir.to_string_lossy())?;
        let table = deltalake::open_table(url).await?;
        let snapshot = table.snapshot()?;
        let delta_schema = snapshot.schema();
        let amount_field = delta_schema
            .field("amount")
            .expect("amount column in delta schema");
        assert_eq!(
            amount_field.data_type(),
            &DeltaDataType::Primitive(PrimitiveType::decimal(10, 2).unwrap())
        );

        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(
            cnt, 3,
            "Incremental write_record_batch must preserve existing rows"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_writer_write_record_batch_full_extract_overwrites() -> Result<()> {
        use crate::writers::Writer;
        use deltalake::arrow::array::Int32Array;
        use deltalake::arrow::datatypes::{DataType, Field};

        let table_dir =
            std::env::temp_dir().join(format!("delta_test_arrow_full_{}", uuid_or_nanos()));
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        tokio::fs::create_dir_all(&table_dir).await?;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let rb1 =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])?;
        let rb2 = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![99]))])?;

        let mut writer1 = DeltaWriter::new(table_dir.to_string_lossy());
        writer1
            .write_record_batch(&rb1, Some("FullExtract"))
            .await?;
        writer1.finish().await?;

        let mut writer2 = DeltaWriter::new(table_dir.to_string_lossy());
        writer2
            .write_record_batch(&rb2, Some("FullExtract"))
            .await?;
        writer2.finish().await?;

        let cnt = count_delta_table_rows(&table_dir).await?;
        let _ = tokio::fs::remove_dir_all(&table_dir).await;
        assert_eq!(
            cnt, 1,
            "FullExtract write_record_batch must overwrite prior rows"
        );
        Ok(())
    }
}
