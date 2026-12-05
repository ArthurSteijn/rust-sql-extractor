use super::hashing::apply_hashing;
use super::{DataExtractor, ExtractionError, ExtractionOptions, ExtractionResult};
use crate::extraction_advisor::{TableExtractionAdvice, WatermarkType};
use crate::types::{ExtractionState, StrategyState};
use crate::writers::Writer;
use anyhow::Result;
use chrono::Utc;
use futures::StreamExt;

impl<'a> DataExtractor<'a> {
    pub(super) async fn get_max_watermark(
        &self,
        schema: &str,
        table: &str,
        column: &str,
    ) -> Result<serde_json::Value> {
        let query = self
            .connector
            .dialect()
            .build_max_watermark_query(schema, table, column)?;
        let mut stream = self.connector.query_batches("get_max_watermark", &query, 1);
        if let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            Ok(batch
                .rows
                .first()
                .and_then(|r| r.get("max_val"))
                .map(|v| v.to_json_value())
                .unwrap_or(serde_json::Value::Null))
        } else {
            Ok(serde_json::Value::Null)
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn extract_watermark(
        &self,
        advice: &TableExtractionAdvice,
        column: &str,
        watermark_type: &WatermarkType,
        state: Option<ExtractionState>,
        options: &ExtractionOptions,
        writer: &mut dyn Writer,
        table_path: &str,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        let last_wm = state.as_ref().and_then(|s| match &s.strategy_state {
            StrategyState::Watermark { last_value } if !last_value.is_null() => Some(last_value),
            _ => None,
        });

        let Some(prev_val) = last_wm else {
            tracing::info!(
                "No watermark state found for {}.{}, performing initial full extract",
                advice.schema,
                advice.table
            );
            return self
                .extract_full_with_state(advice, options, table_path, total_rows)
                .await;
        };

        let query = self.connector.dialect().build_watermark_extract_query(
            &advice.schema,
            &advice.table,
            column,
            watermark_type,
            Some(prev_val),
        )?;

        let mut rows_extracted = 0;
        let mut last_value = prev_val.clone();

        #[cfg(any(feature = "delta", feature = "adbc"))]
        let used_arrow = if !advice.use_hashing
            && let Some(mut arrow_stream) =
                self.connector
                    .query_record_batches("watermark_extract", &query, options.batch_size)
        {
            while let Some(batch_res) = arrow_stream.next().await {
                let batch = batch_res.map_err(|e| {
                    anyhow::anyhow!(ExtractionError {
                        message: format!("{:#}", e),
                        query: query.clone(),
                    })
                })?;
                rows_extracted += batch.num_rows();
                self.report_progress(&advice.schema, &advice.table, rows_extracted, total_rows);

                if let Some(val) = extract_last_arrow_value(&batch, column) {
                    last_value = val;
                }

                writer.write_record_batch(&batch, Some("Watermark")).await?;
            }
            true
        } else {
            false
        };
        #[cfg(not(any(feature = "delta", feature = "adbc")))]
        let used_arrow = false;

        if !used_arrow {
            let mut stream =
                self.connector
                    .query_batches("watermark_extract", &query, options.batch_size);
            while let Some(batch_res) = stream.next().await {
                let mut batch = batch_res.map_err(|e| {
                    anyhow::anyhow!(ExtractionError {
                        message: format!("{:#}", e),
                        query: query.clone(),
                    })
                })?;
                batch.extraction_strategy = Some("Watermark".to_string());
                rows_extracted += batch.rows.len();
                self.report_progress(&advice.schema, &advice.table, rows_extracted, total_rows);

                if let Some(row) = batch
                    .rows
                    .iter()
                    .rev()
                    .find(|r| r.get(column).is_some_and(|v| !v.is_null()))
                    && let Some(val) = row.get(column)
                {
                    last_value = val.to_json_value();
                }

                if advice.use_hashing {
                    apply_hashing(&mut batch)?;
                }
                writer.write_batch(&batch).await?;
            }
        }

        if rows_extracted == 0 {
            self.ensure_empty_table_if_needed(advice, table_path, false)
                .await?;
        }

        let new_state = ExtractionState {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state: StrategyState::Watermark { last_value },
        };
        if rows_extracted > 0 {
            writer.set_commit_state(new_state.clone());
        }
        writer.finish().await?;

        Ok(ExtractionResult {
            state: new_state,
            rows_extracted,
            query,
        })
    }
}

/// Extract the last row's value for `column` from an Arrow `RecordBatch` as JSON.
#[cfg(any(feature = "delta", feature = "adbc"))]
fn extract_last_arrow_value(
    batch: &arrow_array::RecordBatch,
    column: &str,
) -> Option<serde_json::Value> {
    if batch.num_rows() == 0 {
        return None;
    }
    let last_row = batch.slice(batch.num_rows() - 1, 1);
    let mut buf = Vec::new();
    {
        let mut writer = arrow_json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, arrow_json::writer::LineDelimited>(&mut buf);
        writer.write(&last_row).ok()?;
        writer.finish().ok()?;
    }
    let line = std::str::from_utf8(&buf).ok()?.lines().next()?;
    let obj: serde_json::Value = serde_json::from_str(line).ok()?;
    obj.get(column).cloned()
}
