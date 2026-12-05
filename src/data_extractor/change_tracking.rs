use super::hashing::apply_hashing;
use super::{
    DataExtractor, ExtractionError, ExtractionOptions, ExtractionResult, RetentionExpiredError,
};
use crate::extraction_advisor::TableExtractionAdvice;
use crate::types::{ExtractionState, StrategyState};
use crate::writers::Writer;
use anyhow::Result;
use chrono::Utc;
use futures::StreamExt;

impl<'a> DataExtractor<'a> {
    pub(super) async fn get_current_ct_version(&self) -> Result<i64> {
        let query = self.connector.dialect().build_ct_current_version_query()?;
        let mut stream = self.connector.query_batches("get_ct_version", &query, 1);
        if let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            Ok(batch
                .rows
                .first()
                .and_then(|r| r.get("current_version"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0))
        } else {
            Ok(0)
        }
    }

    /// Unified Change Tracking incremental extraction supporting both append (`DeltaWriter`)
    /// and upsert/delete (`MergeDeltaWriter`) through `&mut dyn Writer`.
    ///
    /// Guarantees:
    /// 1. Retention validation against `CHANGE_TRACKING_MIN_VALID_VERSION`.
    /// 2. Empty window short-circuit when `from_version >= current_version`.
    /// 3. Upper-bounded query (`CT.SYS_CHANGE_VERSION > from_version AND <= current_version`).
    pub(super) async fn extract_change_tracking_incremental(
        &self,
        advice: &TableExtractionAdvice,
        state: Option<ExtractionState>,
        options: &ExtractionOptions,
        writer: &mut dyn Writer,
        table_path: &str,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        let from_version = match &state {
            Some(s) => match &s.strategy_state {
                StrategyState::ChangeTracking { last_version } => *last_version,
                _ => {
                    return self
                        .extract_full_with_state(advice, options, table_path, total_rows)
                        .await;
                }
            },
            None => {
                return self
                    .extract_full_with_state(advice, options, table_path, total_rows)
                    .await;
            }
        };

        let dialect = self.connector.dialect();
        let bounds_query = dialect.build_ct_bounds_query(&advice.schema, &advice.table)?;
        let mut bounds_stream = self
            .connector
            .query_batches("get_ct_bounds", &bounds_query, 1);

        let bounds_row = bounds_stream
            .next()
            .await
            .transpose()?
            .and_then(|b| b.rows.into_iter().next())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Failed to query Change Tracking bounds for {}.{}",
                    advice.schema,
                    advice.table
                )
            })?;

        let current_version = bounds_row
            .get("current_version")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let min_valid_version = bounds_row.get("min_valid_version").and_then(|v| v.as_i64());

        // 1. Validate Change Tracking retention
        match min_valid_version {
            None => {
                return Err(RetentionExpiredError {
                    schema: advice.schema.clone(),
                    table: advice.table.clone(),
                    strategy: "ChangeTracking".to_string(),
                    saved_cursor: from_version.to_string(),
                    min_valid_cursor: "NULL (Change Tracking disabled)".to_string(),
                }
                .into());
            }
            Some(min_v) if from_version < min_v => {
                if options.auto_reseed_on_gap {
                    tracing::warn!(
                        "Change Tracking retention expired for {}.{} (saved {}, min_valid_version {}); auto_reseed_on_gap=true, performing full baseline",
                        advice.schema,
                        advice.table,
                        from_version,
                        min_v
                    );
                    return self
                        .extract_full_with_state(advice, options, table_path, total_rows)
                        .await;
                }
                return Err(RetentionExpiredError {
                    schema: advice.schema.clone(),
                    table: advice.table.clone(),
                    strategy: "ChangeTracking".to_string(),
                    saved_cursor: from_version.to_string(),
                    min_valid_cursor: min_v.to_string(),
                }
                .into());
            }
            Some(_) => {}
        }

        // 2. Empty window short-circuit
        if from_version >= current_version {
            return Ok(ExtractionResult {
                state: ExtractionState {
                    schema: advice.schema.clone(),
                    table: advice.table.clone(),
                    last_extraction: Utc::now(),
                    strategy_state: StrategyState::ChangeTracking {
                        last_version: from_version,
                    },
                },
                rows_extracted: 0,
                query: bounds_query,
            });
        }

        // 3. Query bounded (from_version, current_version] window
        let query = dialect.build_ct_changes_query(
            &advice.schema,
            &advice.table,
            &advice.primary_key_columns,
            from_version,
            current_version,
            options.track_deletes,
        )?;

        let mut rows_extracted = 0;
        let mut stream = self
            .connector
            .query_batches("ct_extract", &query, options.batch_size);
        while let Some(batch_res) = stream.next().await {
            let mut batch = batch_res.map_err(|e| {
                anyhow::anyhow!(ExtractionError {
                    message: format!("{:#}", e),
                    query: query.clone(),
                })
            })?;
            batch.extraction_strategy = Some("ChangeTracking".to_string());
            rows_extracted += batch.rows.len();
            self.report_progress(&advice.schema, &advice.table, rows_extracted, total_rows);
            if advice.use_hashing {
                apply_hashing(&mut batch)?;
            }
            writer.write_batch(&batch).await?;
        }

        if rows_extracted == 0 {
            self.ensure_empty_table_if_needed(advice, table_path, false)
                .await?;
        }

        let new_state = ExtractionState {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::ChangeTracking {
                last_version: current_version,
            },
        };
        writer.set_commit_state(new_state.clone());
        writer.finish().await?;

        Ok(ExtractionResult {
            state: new_state,
            rows_extracted,
            query,
        })
    }
}
