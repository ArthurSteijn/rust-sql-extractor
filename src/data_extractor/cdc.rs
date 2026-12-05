use super::hashing::apply_hashing;
use super::{
    DataExtractor, ExtractionError, ExtractionOptions, ExtractionResult, RetentionExpiredError,
};
use crate::connectors::validate_lsn;
use crate::extraction_advisor::TableExtractionAdvice;
use crate::types::{ExtractionState, StrategyState};
use crate::writers::Writer;
use anyhow::Result;
use chrono::Utc;
use futures::StreamExt;

/// Parse a `0x...` SQL Server LSN hex string into a fixed 10-byte big-endian representation
/// for exact chronological comparison.
pub fn parse_lsn_bytes(lsn: &str) -> Result<[u8; 10]> {
    validate_lsn(lsn)?;
    let trimmed = lsn.trim();
    let hex_part = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);

    if hex_part.len() > 20 {
        anyhow::bail!("LSN '{}' exceeds 10 bytes (20 hex digits)", lsn);
    }

    let padded = format!("{:0>20}", hex_part);
    let decoded = hex::decode(padded)?;
    let mut bytes = [0u8; 10];
    bytes.copy_from_slice(&decoded);
    Ok(bytes)
}

impl<'a> DataExtractor<'a> {
    pub(super) async fn get_current_cdc_lsn(&self) -> Result<String> {
        let query = self.connector.dialect().build_cdc_max_lsn_query()?;
        let mut stream = self.connector.query_batches("get_max_lsn", &query, 1);
        if let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            Ok(batch
                .rows
                .first()
                .and_then(|r| r.get("max_lsn"))
                .and_then(|v| v.as_str())
                .unwrap_or("0x00000000000000000000")
                .to_string())
        } else {
            Ok("0x00000000000000000000".to_string())
        }
    }

    /// Unified CDC incremental extraction supporting both append (`DeltaWriter`)
    /// and upsert/delete (`MergeDeltaWriter`) through `&mut dyn Writer`.
    ///
    /// Guarantees:
    /// 1. Retention check (`last_lsn < min_lsn` -> [`RetentionExpiredError`] or auto-reseed).
    /// 2. Exclusive lower bound via `sys.fn_cdc_increment_lsn(last_lsn)`.
    /// 3. Pinned inclusive upper bound (`max_lsn` sampled before the query).
    /// 4. Empty window short-circuit when `next_from_lsn > max_lsn` or `max_lsn == 0`.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn extract_cdc_incremental(
        &self,
        advice: &TableExtractionAdvice,
        capture_instance: &str,
        state: Option<ExtractionState>,
        options: &ExtractionOptions,
        writer: &mut dyn Writer,
        table_path: &str,
        total_rows: Option<usize>,
    ) -> Result<ExtractionResult> {
        let last_lsn = match &state {
            Some(s) => match &s.strategy_state {
                StrategyState::Cdc { last_lsn } => last_lsn.clone(),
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
        let bounds_query = dialect.build_cdc_bounds_query(capture_instance, &last_lsn)?;
        let mut bounds_stream = self
            .connector
            .query_batches("get_cdc_bounds", &bounds_query, 1);

        let bounds_row = bounds_stream
            .next()
            .await
            .transpose()?
            .and_then(|b| b.rows.into_iter().next())
            .ok_or_else(|| {
                anyhow::anyhow!("Failed to query CDC LSN bounds for {}", capture_instance)
            })?;

        let min_lsn = bounds_row
            .get("min_lsn")
            .and_then(|v| v.as_str())
            .unwrap_or("0x00000000000000000000")
            .to_string();
        let max_lsn = bounds_row
            .get("max_lsn")
            .and_then(|v| v.as_str())
            .unwrap_or("0x00000000000000000000")
            .to_string();
        let next_from_lsn = bounds_row
            .get("next_from_lsn")
            .and_then(|v| v.as_str())
            .unwrap_or("0x00000000000000000000")
            .to_string();

        let last_bytes = parse_lsn_bytes(&last_lsn)?;
        let min_bytes = parse_lsn_bytes(&min_lsn)?;
        let max_bytes = parse_lsn_bytes(&max_lsn)?;
        let next_bytes = parse_lsn_bytes(&next_from_lsn)?;
        let zero = [0u8; 10];

        // 1. Check CDC retention window
        if min_bytes == zero || last_bytes < min_bytes {
            if options.auto_reseed_on_gap && min_bytes != zero {
                tracing::warn!(
                    "CDC retention expired for {}.{} (saved {}, min_lsn {}); auto_reseed_on_gap=true, performing full baseline",
                    advice.schema,
                    advice.table,
                    last_lsn,
                    min_lsn
                );
                return self
                    .extract_full_with_state(advice, options, table_path, total_rows)
                    .await;
            }
            return Err(RetentionExpiredError {
                schema: advice.schema.clone(),
                table: advice.table.clone(),
                strategy: "CDC".to_string(),
                saved_cursor: last_lsn,
                min_valid_cursor: if min_bytes == zero {
                    "NULL/0x0 (capture instance missing or disabled)".to_string()
                } else {
                    min_lsn
                },
            }
            .into());
        }

        // 2. Empty window short-circuit (never pass from_lsn > to_lsn to SQL Server)
        if max_bytes == zero || next_bytes > max_bytes || last_bytes >= max_bytes {
            let preserved_lsn = if max_bytes != zero && max_bytes > last_bytes {
                max_lsn
            } else {
                last_lsn
            };
            return Ok(ExtractionResult {
                state: ExtractionState {
                    schema: advice.schema.clone(),
                    table: advice.table.clone(),
                    last_extraction: Utc::now(),
                    strategy_state: StrategyState::Cdc {
                        last_lsn: preserved_lsn,
                    },
                },
                rows_extracted: 0,
                query: bounds_query,
            });
        }

        // 3. Query bounded [next_from_lsn, max_lsn] window
        let query = dialect.build_cdc_changes_query(
            capture_instance,
            &next_from_lsn,
            &max_lsn,
            options.track_deletes,
        )?;

        let mut rows_extracted = 0;
        let mut stream = self
            .connector
            .query_batches("cdc_extract", &query, options.batch_size);
        while let Some(batch_res) = stream.next().await {
            let mut batch = batch_res.map_err(|e| {
                anyhow::anyhow!(ExtractionError {
                    message: format!("{:#}", e),
                    query: query.clone(),
                })
            })?;
            batch.extraction_strategy = Some("Cdc".to_string());
            if !options.track_deletes {
                batch.rows = batch
                    .rows
                    .iter()
                    .map(|r| r.without_columns(|c| c.starts_with("__$")))
                    .collect();
            }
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
            strategy_state: StrategyState::Cdc { last_lsn: max_lsn },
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
