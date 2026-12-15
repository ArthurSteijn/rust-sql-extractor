use super::{DataExtractor, ExtractionError, ExtractionOptions, ExtractionResult};
use crate::extraction_advisor::TableExtractionAdvice;
use crate::types::{CellValue, ExtractionState, StrategyState};
use crate::writers::delta_writer::schema::{
    align_arrow_schema_with_delta, infer_schema, normalize_record_batch_for_delta,
    rows_to_record_batch, sql_type_to_delta_type,
};
use crate::writers::delta_writer::{commit_parallel_adds, init_table_for_parallel_write};
use anyhow::Result;
use chrono::Utc;
use deltalake::arrow::datatypes::Schema;
use deltalake::kernel::StructField;
use deltalake::writer::{DeltaWriter as _, RecordBatchWriter};
use futures::stream::{self, StreamExt};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Contiguous primary key range for a single parallel extraction stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PkRange {
    pub index: usize,
    pub lower_inclusive: i64,
    pub upper: i64,
    pub upper_inclusive: bool,
}

fn is_integer_sql_type(sql_type: &str) -> bool {
    let lower = sql_type.trim().to_ascii_lowercase();
    let base = lower.split('(').next().unwrap_or(&lower).trim();
    matches!(
        base,
        "tinyint"
            | "smallint"
            | "mediumint"
            | "int"
            | "bigint"
            | "int2"
            | "int4"
            | "int8"
            | "integer"
            | "serial"
            | "smallserial"
            | "bigserial"
            | "oid"
    )
}

/// Return the primary key column name when the table has a single integer primary key
/// suitable for numeric range partitioning.
pub fn is_partitionable_pk(advice: &TableExtractionAdvice) -> Option<String> {
    if advice.primary_key_columns.len() != 1 {
        return None;
    }
    let pk = &advice.primary_key_columns[0];
    let col = advice
        .columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(pk))?;
    is_integer_sql_type(&col.data_type).then(|| col.name.clone())
}

/// Split `[min_pk, max_pk]` into up to `partitions` gap-free, non-overlapping ranges.
pub fn compute_pk_ranges(min_pk: i64, max_pk: i64, partitions: usize) -> Vec<PkRange> {
    if min_pk > max_pk || partitions == 0 {
        return Vec::new();
    }
    if min_pk == max_pk || partitions == 1 {
        return vec![PkRange {
            index: 0,
            lower_inclusive: min_pk,
            upper: max_pk,
            upper_inclusive: true,
        }];
    }

    let span: i128 = (max_pk as i128) - (min_pk as i128) + 1;
    let count = (partitions as i128).min(span) as usize;
    let step = span / (count as i128);
    let remainder = span % (count as i128);

    let mut ranges = Vec::with_capacity(count);
    let mut cursor = min_pk as i128;

    for idx in 0..count {
        let extra = if (idx as i128) < remainder { 1 } else { 0 };
        let width = step + extra;
        let is_last = idx + 1 == count;
        let upper = if is_last {
            max_pk
        } else {
            (cursor + width) as i64
        };
        ranges.push(PkRange {
            index: idx,
            lower_inclusive: cursor as i64,
            upper,
            upper_inclusive: is_last,
        });
        cursor += width;
    }

    ranges
}

fn cell_to_i64(cell: &CellValue) -> Option<i64> {
    match cell {
        CellValue::Int64(n) => Some(*n),
        CellValue::Str(s) => s.trim().parse::<i64>().ok(),
        CellValue::Decimal(d) => d.to_string().parse::<i64>().ok(),
        _ => None,
    }
}

impl<'a> DataExtractor<'a> {
    /// Attempt a parallel PK-range-partitioned full extraction.
    /// Returns `Ok(None)` when the table is not eligible (`partitions <= 1`, no single integer PK,
    /// empty table, or single-row bounds) so callers fall back seamlessly to single-stream extraction.
    pub(super) async fn try_extract_full_partitioned(
        &self,
        advice: &TableExtractionAdvice,
        options: &ExtractionOptions,
        table_path: &str,
        where_clause: Option<&str>,
        strategy_state: StrategyState,
        total_rows: Option<usize>,
    ) -> Result<Option<ExtractionResult>> {
        if options.partitions <= 1 || advice.use_hashing {
            return Ok(None);
        }

        let Some(pk_col) = is_partitionable_pk(advice) else {
            return Ok(None);
        };

        let dialect = self.connector.dialect();
        let bounds_sql =
            dialect.build_pk_bounds_query(&advice.schema, &advice.table, &pk_col, where_clause)?;
        let mut bounds_stream = self.connector.query_batches("pk_bounds", &bounds_sql, 1);
        let Some(bounds_batch) = bounds_stream.next().await.transpose()? else {
            return Ok(None);
        };
        let Some(bounds_row) = bounds_batch.rows.first() else {
            return Ok(None);
        };

        let min_pk = bounds_row
            .get_ignore_ascii_case("min_pk")
            .and_then(cell_to_i64);
        let max_pk = bounds_row
            .get_ignore_ascii_case("max_pk")
            .and_then(cell_to_i64);
        let (Some(min_pk), Some(max_pk)) = (min_pk, max_pk) else {
            return Ok(None);
        };

        if min_pk >= max_pk {
            return Ok(None);
        }

        let ranges = compute_pk_ranges(min_pk, max_pk, options.partitions);
        if ranges.len() <= 1 {
            return Ok(None);
        }

        let delta_fields: Vec<StructField> = advice
            .columns
            .iter()
            .map(|c| StructField::new(c.name.clone(), sql_type_to_delta_type(&c.data_type), true))
            .collect();
        if delta_fields.is_empty() {
            return Ok(None);
        }

        tracing::info!(
            "Partitioned full extract for {}.{} across {} PK ranges on {} ({}..={})",
            advice.schema,
            advice.table,
            ranges.len(),
            pk_col,
            min_pk,
            max_pk
        );

        let mut table =
            init_table_for_parallel_write(table_path, &self.storage_options, &delta_fields, true)
                .await?;

        let target_file_size = options.target_file_size_bytes();
        let progress_counter = Arc::new(AtomicUsize::new(0));
        let delta_schema = table.snapshot()?.schema();
        let table_ref = &table;

        let part_results: Vec<Result<(usize, Vec<deltalake::kernel::Add>)>> =
            stream::iter(ranges.iter().copied())
                .map(|range| {
                    let pk_col = pk_col.clone();
                    let progress = progress_counter.clone();
                    let delta_schema = delta_schema.clone();
                    async move {
                        let part_sql = dialect.build_pk_range_query(
                            &advice.schema,
                            &advice.table,
                            &pk_col,
                            range.lower_inclusive,
                            range.upper,
                            range.upper_inclusive,
                            where_clause,
                        )?;

                        let mut rb_writer = RecordBatchWriter::for_table(table_ref)?;
                        if let Some(size) = target_file_size {
                            rb_writer = rb_writer.with_target_file_size(size);
                        }

                        let mut part_rows = 0usize;
                        let mut used_arrow = false;

                        #[cfg(any(feature = "delta", feature = "adbc"))]
                        if let Some(mut arrow_stream) = self.connector.query_record_batches(
                            "partitioned_extract",
                            &part_sql,
                            options.batch_size,
                        ) {
                            used_arrow = true;
                            while let Some(batch_res) = arrow_stream.next().await {
                                let rb = batch_res.map_err(|e| {
                                    anyhow::anyhow!(ExtractionError {
                                        message: format!("{:#}", e),
                                        query: part_sql.clone(),
                                    })
                                })?;
                                let n = rb.num_rows();
                                if n > 0 {
                                    let normalized =
                                        normalize_record_batch_for_delta(&rb, &delta_schema)?;
                                    rb_writer.write(normalized).await?;
                                    part_rows += n;
                                    let done = progress.fetch_add(n, Ordering::Relaxed) + n;
                                    self.report_progress(
                                        &advice.schema,
                                        &advice.table,
                                        done,
                                        total_rows,
                                    );
                                }
                            }
                        }

                        if !used_arrow {
                            let mut cached_schema: Option<Arc<Schema>> = None;
                            let mut row_stream = self.connector.query_batches(
                                "partitioned_extract",
                                &part_sql,
                                options.batch_size,
                            );
                            while let Some(batch_res) = row_stream.next().await {
                                let batch = batch_res.map_err(|e| {
                                    anyhow::anyhow!(ExtractionError {
                                        message: format!("{:#}", e),
                                        query: part_sql.clone(),
                                    })
                                })?;
                                if batch.rows.is_empty() {
                                    continue;
                                }
                                let arrow_schema = match &cached_schema {
                                    Some(s) => s.clone(),
                                    None => {
                                        let inferred = infer_schema(&batch)?;
                                        let aligned =
                                            align_arrow_schema_with_delta(&inferred, &delta_schema);
                                        let s = Arc::new(Schema::new(aligned));
                                        cached_schema = Some(s.clone());
                                        s
                                    }
                                };
                                let n = batch.rows.len();
                                let rb = rows_to_record_batch(&batch.rows, arrow_schema)?;
                                rb_writer.write(rb).await?;
                                part_rows += n;
                                let done = progress.fetch_add(n, Ordering::Relaxed) + n;
                                self.report_progress(
                                    &advice.schema,
                                    &advice.table,
                                    done,
                                    total_rows,
                                );
                            }
                        }

                        let adds = rb_writer.flush().await?;
                        Ok((part_rows, adds))
                    }
                })
                .buffer_unordered(options.partitions)
                .collect()
                .await;

        let mut total_extracted = 0usize;
        let mut all_adds = Vec::new();
        for res in part_results {
            let (rows, adds) = res?;
            total_extracted += rows;
            all_adds.extend(adds);
        }

        let state = ExtractionState {
            schema: advice.schema.clone(),
            table: advice.table.clone(),
            last_extraction: Utc::now(),
            strategy_state,
        };
        commit_parallel_adds(&mut table, all_adds, Some(state.clone())).await?;

        let summary_query = format!(
            "{} /* partitioned across {} PK ranges on {} ({}..={}) */",
            dialect.build_select_all_query(&advice.schema, &advice.table, where_clause)?,
            ranges.len(),
            pk_col,
            min_pk,
            max_pk
        );

        Ok(Some(ExtractionResult {
            state,
            rows_extracted: total_extracted,
            query: summary_query,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::ColumnEntry;
    use crate::extraction_advisor::ExtractionStrategy;

    fn sample_advice(pks: Vec<&str>, cols: Vec<(&str, &str)>) -> TableExtractionAdvice {
        TableExtractionAdvice {
            schema: "dbo".to_string(),
            table: "Orders".to_string(),
            strategy: ExtractionStrategy::FullExtract,
            primary_key_columns: pks.into_iter().map(str::to_string).collect(),
            recommendation_summary: String::new(),
            columns: cols
                .into_iter()
                .map(|(n, t)| ColumnEntry {
                    name: n.to_string(),
                    data_type: t.to_string(),
                    is_nullable: false,
                    is_identity: true,
                })
                .collect(),
            use_hashing: false,
        }
    }

    #[test]
    fn test_is_partitionable_pk_checks_single_integer_pk() {
        let int_pk = sample_advice(vec!["order_id"], vec![("order_id", "bigint")]);
        assert_eq!(is_partitionable_pk(&int_pk).as_deref(), Some("order_id"));

        let sqlite_pk = sample_advice(vec!["id"], vec![("id", "INTEGER")]);
        assert_eq!(is_partitionable_pk(&sqlite_pk).as_deref(), Some("id"));

        let str_pk = sample_advice(vec!["code"], vec![("code", "nvarchar(50)")]);
        assert_eq!(is_partitionable_pk(&str_pk), None);

        let composite_pk = sample_advice(
            vec!["order_id", "line_id"],
            vec![("order_id", "int"), ("line_id", "int")],
        );
        assert_eq!(is_partitionable_pk(&composite_pk), None);

        let no_pk = sample_advice(vec![], vec![("id", "int")]);
        assert_eq!(is_partitionable_pk(&no_pk), None);
    }

    #[test]
    fn test_compute_pk_ranges_covers_interval_without_gaps_or_overlaps() {
        let ranges = compute_pk_ranges(1, 100, 4);
        assert_eq!(ranges.len(), 4);
        assert_eq!(
            ranges[0],
            PkRange {
                index: 0,
                lower_inclusive: 1,
                upper: 26,
                upper_inclusive: false
            }
        );
        assert_eq!(
            ranges[1],
            PkRange {
                index: 1,
                lower_inclusive: 26,
                upper: 51,
                upper_inclusive: false
            }
        );
        assert_eq!(
            ranges[2],
            PkRange {
                index: 2,
                lower_inclusive: 51,
                upper: 76,
                upper_inclusive: false
            }
        );
        assert_eq!(
            ranges[3],
            PkRange {
                index: 3,
                lower_inclusive: 76,
                upper: 100,
                upper_inclusive: true
            }
        );

        for k in 1..=100 {
            let hits = ranges
                .iter()
                .filter(|r| {
                    k >= r.lower_inclusive
                        && if r.upper_inclusive {
                            k <= r.upper
                        } else {
                            k < r.upper
                        }
                })
                .count();
            assert_eq!(hits, 1, "Key {} matched {} ranges", k, hits);
        }
    }

    #[test]
    fn test_compute_pk_ranges_edge_cases() {
        let neg = compute_pk_ranges(-10, 10, 4);
        assert_eq!(neg.len(), 4);
        for k in -10..=10 {
            let hits = neg
                .iter()
                .filter(|r| {
                    k >= r.lower_inclusive
                        && if r.upper_inclusive {
                            k <= r.upper
                        } else {
                            k < r.upper
                        }
                })
                .count();
            assert_eq!(hits, 1);
        }

        let small = compute_pk_ranges(5, 6, 8);
        assert_eq!(small.len(), 2);

        let single = compute_pk_ranges(42, 42, 4);
        assert_eq!(
            single,
            vec![PkRange {
                index: 0,
                lower_inclusive: 42,
                upper: 42,
                upper_inclusive: true
            }]
        );

        assert!(compute_pk_ranges(10, 5, 4).is_empty());

        let wide = compute_pk_ranges(i64::MIN / 2, i64::MAX / 2, 4);
        assert_eq!(wide.len(), 4);
        assert_eq!(wide.first().unwrap().lower_inclusive, i64::MIN / 2);
        assert_eq!(wide.last().unwrap().upper, i64::MAX / 2);
        assert!(wide.last().unwrap().upper_inclusive);
    }
}
