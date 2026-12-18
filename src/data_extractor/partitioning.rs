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

/// Contiguous physical heap-page (`ctid`) range for a single parallel PostgreSQL extraction stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CtidRange {
    pub index: usize,
    pub start_page: u64,
    /// Exclusive upper page bound; `None` on the final range so newly appended pages are included.
    pub end_page_exclusive: Option<u64>,
}

/// Split `[0, total_pages)` into up to `partitions` contiguous heap-page ranges.
/// The last range leaves `end_page_exclusive` open (`None`) to avoid missing tail blocks.
pub fn compute_ctid_ranges(total_pages: u64, partitions: usize) -> Vec<CtidRange> {
    if total_pages == 0 || partitions == 0 {
        return Vec::new();
    }
    if total_pages == 1 || partitions == 1 {
        return vec![CtidRange {
            index: 0,
            start_page: 0,
            end_page_exclusive: None,
        }];
    }

    let count = (partitions as u64).min(total_pages) as usize;
    let step = total_pages / (count as u64);
    let remainder = total_pages % (count as u64);

    let mut ranges = Vec::with_capacity(count);
    let mut cursor = 0u64;

    for idx in 0..count {
        let extra = if (idx as u64) < remainder { 1 } else { 0 };
        let width = step + extra;
        let is_last = idx + 1 == count;
        let end = if is_last { None } else { Some(cursor + width) };
        ranges.push(CtidRange {
            index: idx,
            start_page: cursor,
            end_page_exclusive: end,
        });
        cursor += width;
    }

    ranges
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
    async fn try_build_ctid_partition_plan(
        &self,
        advice: &TableExtractionAdvice,
        partitions: usize,
        where_clause: Option<&str>,
    ) -> Result<Option<(Vec<String>, String)>> {
        let dialect = self.connector.dialect();
        if !dialect.supports_ctid_partitioning() {
            return Ok(None);
        }
        let Some(page_count_sql) =
            dialect.build_ctid_page_count_query(&advice.schema, &advice.table)?
        else {
            return Ok(None);
        };

        let mut probe_stream = self
            .connector
            .query_batches("ctid_pages", &page_count_sql, 1);
        let Some(probe_batch) = probe_stream.next().await.transpose()? else {
            return Ok(None);
        };
        let Some(row) = probe_batch.rows.first() else {
            return Ok(None);
        };

        let relkind = row
            .get_ignore_ascii_case("relkind")
            .and_then(|c| c.as_str())
            .map(str::trim)
            .unwrap_or("");
        if relkind != "r" {
            return Ok(None);
        }

        let page_count = row
            .get_ignore_ascii_case("page_count")
            .and_then(cell_to_i64)
            .unwrap_or(0);
        if page_count < (partitions as i64) {
            return Ok(None);
        }

        let ranges = compute_ctid_ranges(page_count as u64, partitions);
        if ranges.len() <= 1 {
            return Ok(None);
        }

        let mut queries = Vec::with_capacity(ranges.len());
        for range in &ranges {
            queries.push(dialect.build_ctid_range_query(
                &advice.schema,
                &advice.table,
                range.start_page,
                range.end_page_exclusive,
                where_clause,
            )?);
        }

        let summary_suffix = format!(
            "partitioned across {} ctid heap-page ranges (0..{})",
            ranges.len(),
            page_count
        );
        Ok(Some((queries, summary_suffix)))
    }

    async fn try_build_pk_partition_plan(
        &self,
        advice: &TableExtractionAdvice,
        partitions: usize,
        where_clause: Option<&str>,
    ) -> Result<Option<(Vec<String>, String)>> {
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

        let ranges = compute_pk_ranges(min_pk, max_pk, partitions);
        if ranges.len() <= 1 {
            return Ok(None);
        }

        let mut queries = Vec::with_capacity(ranges.len());
        for range in &ranges {
            queries.push(dialect.build_pk_range_query(
                &advice.schema,
                &advice.table,
                &pk_col,
                range.lower_inclusive,
                range.upper,
                range.upper_inclusive,
                where_clause,
            )?);
        }

        let summary_suffix = format!(
            "partitioned across {} PK ranges on {} ({}..={})",
            ranges.len(),
            pk_col,
            min_pk,
            max_pk
        );
        Ok(Some((queries, summary_suffix)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_partition_queries(
        &self,
        advice: &TableExtractionAdvice,
        options: &ExtractionOptions,
        table_path: &str,
        where_clause: Option<&str>,
        partition_queries: Vec<String>,
        strategy_state: StrategyState,
        total_rows: Option<usize>,
        summary_suffix: &str,
    ) -> Result<Option<ExtractionResult>> {
        let delta_fields: Vec<StructField> = advice
            .columns
            .iter()
            .map(|c| StructField::new(c.name.clone(), sql_type_to_delta_type(&c.data_type), true))
            .collect();
        if delta_fields.is_empty() {
            return Ok(None);
        }

        tracing::info!(
            "Partitioned full extract for {}.{}: {}",
            advice.schema,
            advice.table,
            summary_suffix
        );

        let mut table =
            init_table_for_parallel_write(table_path, &self.storage_options, &delta_fields, true)
                .await?;

        let target_file_size = options.target_file_size_bytes();
        let writer_props = options.parquet_compression.to_writer_properties()?;
        let progress_counter = Arc::new(AtomicUsize::new(0));
        let delta_schema = table.snapshot()?.schema();
        let table_ref = &table;

        let part_results: Vec<Result<(usize, Vec<deltalake::kernel::Add>)>> =
            stream::iter(partition_queries)
                .map(|part_sql| {
                    let progress = progress_counter.clone();
                    let delta_schema = delta_schema.clone();
                    let writer_props = writer_props.clone();
                    async move {
                        let mut rb_writer = RecordBatchWriter::for_table(table_ref)?
                            .with_writer_properties(writer_props);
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
            "{} /* {} */",
            self.connector.dialect().build_select_all_query(
                &advice.schema,
                &advice.table,
                where_clause
            )?,
            summary_suffix
        );

        Ok(Some(ExtractionResult {
            state,
            rows_extracted: total_extracted,
            query: summary_query,
        }))
    }

    /// Attempt a parallel range-partitioned full extraction (`ctid` heap pages on PostgreSQL,
    /// or single integer PK ranges otherwise).
    /// Returns `Ok(None)` when the table is not eligible so callers fall back seamlessly.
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

        let Some((queries, summary_suffix)) = (match self
            .try_build_ctid_partition_plan(advice, options.partitions, where_clause)
            .await?
        {
            Some(plan) => Some(plan),
            None => {
                self.try_build_pk_partition_plan(advice, options.partitions, where_clause)
                    .await?
            }
        }) else {
            return Ok(None);
        };

        self.execute_partition_queries(
            advice,
            options,
            table_path,
            where_clause,
            queries,
            strategy_state,
            total_rows,
            &summary_suffix,
        )
        .await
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

    #[test]
    fn test_compute_ctid_ranges_covers_heap_pages_with_open_tail() {
        let ranges = compute_ctid_ranges(100, 4);
        assert_eq!(
            ranges,
            vec![
                CtidRange {
                    index: 0,
                    start_page: 0,
                    end_page_exclusive: Some(25),
                },
                CtidRange {
                    index: 1,
                    start_page: 25,
                    end_page_exclusive: Some(50),
                },
                CtidRange {
                    index: 2,
                    start_page: 50,
                    end_page_exclusive: Some(75),
                },
                CtidRange {
                    index: 3,
                    start_page: 75,
                    end_page_exclusive: None,
                },
            ]
        );

        let remainder_ranges = compute_ctid_ranges(10, 4);
        assert_eq!(remainder_ranges.len(), 4);
        assert_eq!(remainder_ranges[0].start_page, 0);
        assert_eq!(remainder_ranges[0].end_page_exclusive, Some(3));
        assert_eq!(remainder_ranges[1].start_page, 3);
        assert_eq!(remainder_ranges[1].end_page_exclusive, Some(6));
        assert_eq!(remainder_ranges[2].start_page, 6);
        assert_eq!(remainder_ranges[2].end_page_exclusive, Some(8));
        assert_eq!(remainder_ranges[3].start_page, 8);
        assert_eq!(remainder_ranges[3].end_page_exclusive, None);

        assert!(compute_ctid_ranges(0, 4).is_empty());
        assert!(compute_ctid_ranges(100, 0).is_empty());
        assert_eq!(compute_ctid_ranges(1, 4).len(), 1);
    }

    #[tokio::test]
    async fn test_try_extract_full_partitioned_uses_ctid_on_postgres_without_int_pk() -> Result<()>
    {
        use crate::connectors::postgres_dialect::POSTGRES_DIALECT;
        use crate::connectors::{Connector, SqlDialect};
        use crate::types::{ExtractedBatch, ExtractionMetadata, TableSchema};
        use tokio::sync::Mutex;

        struct StubCtidConnector {
            relkind: &'static str,
            page_count: i64,
            queries: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait::async_trait]
        impl Connector for StubCtidConnector {
            fn dialect(&self) -> &dyn SqlDialect {
                &POSTGRES_DIALECT
            }

            async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
                Ok(TableSchema {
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
                let q = query.to_string();
                let queries = self.queries.clone();
                let relkind = self.relkind;
                let page_count = self.page_count;
                let tbl = table_name.to_string();
                futures::stream::once(async move {
                    queries.lock().await.push(q.clone());
                    let rows = if q.contains("pg_relation_size") {
                        vec![serde_json::json!({"relkind": relkind, "page_count": page_count})]
                    } else if q.contains("'(0,0)'") {
                        vec![serde_json::json!({"uid": "a1", "payload": "p1"})]
                    } else {
                        vec![serde_json::json!({"uid": "a2", "payload": "p2"})]
                    };
                    ExtractedBatch::from_json_rows(
                        tbl,
                        rows,
                        ExtractionMetadata {
                            source: "stub-pg".to_string(),
                            started_at: Utc::now(),
                            finished_at: None,
                            batch_id: "b1".to_string(),
                        },
                    )
                })
                .boxed()
            }
        }

        let queries = Arc::new(Mutex::new(Vec::new()));
        let conn = StubCtidConnector {
            relkind: "r",
            page_count: 100,
            queries: queries.clone(),
        };
        let out_dir = std::env::temp_dir().join(format!(
            "ctid_part_test_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        tokio::fs::create_dir_all(&out_dir).await?;

        // UUID primary key is NOT integer-PK partitionable, yet Postgres ctid MUST handle p=2.
        let advice = TableExtractionAdvice {
            schema: "public".to_string(),
            table: "events".to_string(),
            strategy: ExtractionStrategy::FullExtract,
            primary_key_columns: vec!["uid".to_string()],
            recommendation_summary: String::new(),
            columns: vec![
                ColumnEntry {
                    name: "uid".to_string(),
                    data_type: "uuid".to_string(),
                    is_nullable: false,
                    is_identity: false,
                },
                ColumnEntry {
                    name: "payload".to_string(),
                    data_type: "text".to_string(),
                    is_nullable: true,
                    is_identity: false,
                },
            ],
            use_hashing: false,
        };
        let opts = ExtractionOptions {
            partitions: 2,
            ..Default::default()
        };
        let extractor = DataExtractor::new(&conn, out_dir.to_string_lossy().as_ref());
        let table_path = out_dir.join("public").join("events");
        tokio::fs::create_dir_all(&table_path).await?;

        let result = extractor
            .try_extract_full_partitioned(
                &advice,
                &opts,
                table_path.to_string_lossy().as_ref(),
                None,
                StrategyState::FullExtract { completed: true },
                None,
            )
            .await?
            .expect("ctid partitioning must handle UUID-PK Postgres table");

        assert_eq!(result.rows_extracted, 2);
        let ran = queries.lock().await;
        assert!(
            ran.iter()
                .any(|q| q.contains("ctid >= '(0,0)'::tid AND ctid < '(50,0)'::tid"))
        );
        assert!(
            ran.iter()
                .any(|q| q.contains("ctid >= '(50,0)'::tid") && !q.contains("AND ctid <"))
        );

        let parent_queries = Arc::new(Mutex::new(Vec::new()));
        let parent_conn = StubCtidConnector {
            relkind: "p",
            page_count: 100,
            queries: parent_queries,
        };
        let parent_ext = DataExtractor::new(&parent_conn, out_dir.to_string_lossy().as_ref());
        let parent_res = parent_ext
            .try_extract_full_partitioned(
                &advice,
                &opts,
                table_path.to_string_lossy().as_ref(),
                None,
                StrategyState::FullExtract { completed: true },
                None,
            )
            .await?;
        assert!(parent_res.is_none());

        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        Ok(())
    }
}
