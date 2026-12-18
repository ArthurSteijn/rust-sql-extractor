use super::hashing::apply_hashing;
use super::{DataExtractor, ExtractionError, ExtractionOptions, ExtractionResult};
use crate::extraction_advisor::{ExtractionStrategy, TableExtractionAdvice};
use crate::filter::compile_custom_filter;
use crate::types::{ExtractionState, StrategyState};
use crate::writers::{DeltaWriter, Writer};
use anyhow::Result;
use chrono::Utc;
use futures::StreamExt;
use tokio::fs;

impl<'a> DataExtractor<'a> {
    /// Extract with a custom WHERE filter (validated and compiled via AST parser).
    pub(super) async fn extract_with_filter(
        &self,
        advice: &TableExtractionAdvice,
        filter: &str,
        options: &ExtractionOptions,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        let dialect = self.connector.dialect();
        let allowed_cols: Option<Vec<String>> = if advice.columns.is_empty() {
            None
        } else {
            Some(advice.columns.iter().map(|c| c.name.clone()).collect())
        };
        let compiled_where = compile_custom_filter(filter, allowed_cols.as_deref(), dialect)?;

        let table_path = self.build_table_path(&advice.schema, &advice.table);
        if !self.output_dir.contains("://") {
            fs::create_dir_all(&table_path).await?;
        }

        if let Some(result) = self
            .try_extract_full_partitioned(
                advice,
                options,
                &table_path,
                Some(&compiled_where),
                StrategyState::FullExtract { completed: true },
                total_rows,
            )
            .await?
        {
            return Ok(result);
        }

        let mut writer =
            DeltaWriter::new_with_storage_options(&table_path, self.storage_options.clone())
                .with_target_file_size(options.target_file_size_bytes())
                .with_parquet_compression(options.parquet_compression);

        let query =
            dialect.build_select_all_query(&advice.schema, &advice.table, Some(&compiled_where))?;

        let rows_extracted = self
            .stream_query_to_writer(
                advice,
                "filtered_extract",
                &query,
                options.batch_size,
                advice.use_hashing,
                &mut writer,
                total_rows,
            )
            .await?;

        if rows_extracted == 0 {
            self.ensure_empty_table_if_needed(advice, &table_path, true)
                .await?;
        }

        let state = ExtractionState {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::FullExtract { completed: true },
        };
        writer.set_commit_state(state.clone());
        writer.finish().await?;

        Ok(ExtractionResult {
            state,
            rows_extracted,
            query,
        })
    }

    /// Full table extraction that captures CDC/CT/Watermark state **before** scanning
    /// so concurrent transactions committed during the baseline scan are captured by the
    /// next incremental run rather than missed.
    pub(super) async fn extract_full_with_state(
        &self,
        advice: &TableExtractionAdvice,
        options: &ExtractionOptions,
        table_path: &str,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        let dialect = self.connector.dialect();

        // Capture incremental baseline cursor BEFORE streaming SELECT *
        let strategy_state = match &advice.strategy {
            ExtractionStrategy::Cdc { capture_instance } => {
                crate::connectors::validate_capture_instance(capture_instance)?;
                let lsn = self.get_current_cdc_lsn().await?;
                StrategyState::Cdc { last_lsn: lsn }
            }
            ExtractionStrategy::ChangeTracking { .. } => {
                let version = self.get_current_ct_version().await?;
                StrategyState::ChangeTracking {
                    last_version: version,
                }
            }
            ExtractionStrategy::Watermark {
                column,
                watermark_type: _,
            } => {
                let max_val = self
                    .get_max_watermark(&advice.schema, &advice.table, column)
                    .await?;
                StrategyState::Watermark {
                    last_value: max_val,
                }
            }
            ExtractionStrategy::FullExtract => StrategyState::FullExtract { completed: true },
        };

        if let Some(result) = self
            .try_extract_full_partitioned(
                advice,
                options,
                table_path,
                None,
                strategy_state.clone(),
                total_rows,
            )
            .await?
        {
            return Ok(result);
        }

        let mut writer =
            DeltaWriter::new_with_storage_options(table_path, self.storage_options.clone())
                .with_target_file_size(options.target_file_size_bytes())
                .with_parquet_compression(options.parquet_compression);

        let query = dialect.build_select_all_query(&advice.schema, &advice.table, None)?;

        let rows_extracted = self
            .stream_query_to_writer(
                advice,
                "force_full_extract",
                &query,
                options.batch_size,
                false,
                &mut writer,
                total_rows,
            )
            .await?;

        if rows_extracted == 0 {
            self.ensure_empty_table_if_needed(advice, table_path, true)
                .await?;
        }

        let state = ExtractionState {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state,
        };
        writer.set_commit_state(state.clone());
        writer.finish().await?;

        Ok(ExtractionResult {
            state,
            rows_extracted,
            query,
        })
    }

    pub(super) async fn extract_full(
        &self,
        advice: &TableExtractionAdvice,
        options: &ExtractionOptions,
        writer: &mut dyn Writer,
        table_path: &str,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        if let Some(result) = self
            .try_extract_full_partitioned(
                advice,
                options,
                table_path,
                None,
                StrategyState::FullExtract { completed: true },
                total_rows,
            )
            .await?
        {
            return Ok(result);
        }

        let query =
            self.connector
                .dialect()
                .build_select_all_query(&advice.schema, &advice.table, None)?;

        let rows_extracted = self
            .stream_query_to_writer(
                advice,
                "full_extract",
                &query,
                options.batch_size,
                advice.use_hashing,
                writer,
                total_rows,
            )
            .await?;

        if rows_extracted == 0 {
            self.ensure_empty_table_if_needed(advice, table_path, true)
                .await?;
        }

        let state = ExtractionState {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::FullExtract { completed: true },
        };
        writer.set_commit_state(state.clone());
        writer.finish().await?;

        Ok(ExtractionResult {
            state,
            rows_extracted,
            query,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_query_to_writer(
        &self,
        advice: &TableExtractionAdvice,
        stream_label: &str,
        query: &str,
        batch_size: usize,
        apply_hashing_flag: bool,
        writer: &mut dyn Writer,
        total_rows: Option<usize>,
    ) -> Result<usize> {
        let mut rows_extracted = 0;

        #[cfg(any(feature = "delta", feature = "adbc"))]
        if !apply_hashing_flag
            && let Some(mut arrow_stream) =
                self.connector
                    .query_record_batches(stream_label, query, batch_size)
        {
            while let Some(batch_res) = arrow_stream.next().await {
                let batch = batch_res.map_err(|e| {
                    anyhow::anyhow!(ExtractionError {
                        message: format!("{:#}", e),
                        query: query.to_string(),
                    })
                })?;
                rows_extracted += batch.num_rows();
                self.report_progress(&advice.schema, &advice.table, rows_extracted, total_rows);
                writer
                    .write_record_batch(&batch, Some("FullExtract"))
                    .await?;
            }
            return Ok(rows_extracted);
        }

        let mut stream = self
            .connector
            .query_batches(stream_label, query, batch_size);
        while let Some(batch_res) = stream.next().await {
            let mut batch = batch_res.map_err(|e| {
                anyhow::anyhow!(ExtractionError {
                    message: format!("{:#}", e),
                    query: query.to_string(),
                })
            })?;
            batch.extraction_strategy = Some("FullExtract".to_string());
            rows_extracted += batch.rows.len();
            self.report_progress(&advice.schema, &advice.table, rows_extracted, total_rows);
            if apply_hashing_flag {
                apply_hashing(&mut batch)?;
            }
            writer.write_batch(&batch).await?;
        }
        Ok(rows_extracted)
    }

    /// Full table extraction with hash-based merge for deduplication.
    pub(super) async fn extract_full_with_hash_merge(
        &self,
        advice: &TableExtractionAdvice,
        options: &ExtractionOptions,
        writer: &mut dyn Writer,
        table_path: &str,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        let query =
            self.connector
                .dialect()
                .build_select_all_query(&advice.schema, &advice.table, None)?;

        let mut rows_extracted = 0;
        let mut stream =
            self.connector
                .query_batches("full_extract_hash_merge", &query, options.batch_size);

        while let Some(batch_res) = stream.next().await {
            let mut batch = batch_res.map_err(|e| {
                anyhow::anyhow!(ExtractionError {
                    message: format!("{:#}", e),
                    query: query.clone(),
                })
            })?;
            batch.extraction_strategy = Some("FullExtract".to_string());
            rows_extracted += batch.rows.len();
            self.report_progress(&advice.schema, &advice.table, rows_extracted, total_rows);

            apply_hashing(&mut batch)?;
            writer.write_batch_with_hash_merge(&batch).await?;
        }

        if rows_extracted == 0 {
            self.ensure_empty_table_if_needed(advice, table_path, true)
                .await?;
        }

        let state = ExtractionState {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::FullExtract { completed: true },
        };
        writer.set_commit_state(state.clone());
        writer.finish().await?;

        Ok(ExtractionResult {
            state,
            rows_extracted,
            query,
        })
    }
}
