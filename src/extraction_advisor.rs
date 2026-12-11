use crate::connectors::Connector;
use crate::metadata_extractor::MetadataExtractor;
use anyhow::Result;
use futures::StreamExt;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum WatermarkType {
    Identity,
    DateTime,
    RowVersion,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum ExtractionStrategy {
    /// Use CDC - most efficient for tracking changes
    Cdc { capture_instance: String },
    /// Use Change Tracking with version-based sync
    ChangeTracking { min_valid_version: i64 },
    /// Use watermark column for incremental extraction
    Watermark {
        column: String,
        watermark_type: WatermarkType,
    },
    /// Full table extraction (no incremental option)
    FullExtract,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TableExtractionAdvice {
    pub schema: String,
    pub table: String,
    pub strategy: ExtractionStrategy,
    pub primary_key_columns: Vec<String>,
    pub recommendation_summary: String,
    pub columns: Vec<crate::catalog::ColumnEntry>,
    pub use_hashing: bool,
}

pub struct ExtractionAdvisor<'a> {
    pub connector: &'a dyn Connector,
}

impl<'a> ExtractionAdvisor<'a> {
    pub fn new(connector: &'a dyn Connector) -> Self {
        Self { connector }
    }

    /// Provides advice for all tables in the current connection.
    pub async fn advise_all_tables(&self) -> Result<Vec<TableExtractionAdvice>> {
        // Implementation might need to query list of tables first
        // For simplicity in this initial version, we could have a method that takes a list or queries them.
        let mut advices = Vec::new();

        // 1. Get all tables
        let table_query = self.connector.dialect().build_list_base_tables_query();
        let mut stream = self
            .connector
            .query_batches("list_tables", table_query, 1000);

        let mut table_names = Vec::new();
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                let schema = row
                    .get_ignore_ascii_case("TABLE_SCHEMA")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let table = row
                    .get_ignore_ascii_case("TABLE_NAME")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                table_names.push((schema, table));
            }
        }

        for (schema, table) in table_names {
            advices.push(self.advise_table(&schema, &table).await?);
        }

        Ok(advices)
    }

    pub async fn advise_table(&self, schema: &str, table: &str) -> Result<TableExtractionAdvice> {
        // 0. Fetch Columns
        let metadata_extractor = MetadataExtractor::new(self.connector);
        let columns = metadata_extractor.get_columns(schema, table).await?;

        // 1. Check CDC
        if let Some(mut cdc_advice) = self.check_cdc(schema, table).await? {
            cdc_advice.columns = columns;
            return Ok(cdc_advice);
        }

        // 2. Check Change Tracking
        if let Some(mut ct_advice) = self.check_change_tracking(schema, table).await? {
            ct_advice.columns = columns;
            return Ok(ct_advice);
        }

        // 3. Check Watermark (Identity/DateTime)
        if let Some(mut wm_advice) = self.check_watermark(schema, table).await? {
            wm_advice.columns = columns;
            return Ok(wm_advice);
        }

        // 4. Default to Full Extract
        Ok(TableExtractionAdvice {
            schema: schema.to_string(),
            table: table.to_string(),
            strategy: ExtractionStrategy::FullExtract,
            primary_key_columns: self.get_primary_keys(schema, table).await?,
            recommendation_summary: "No incremental metadata found. Recommending full extraction."
                .to_string(),
            columns,
            use_hashing: false,
        })
    }

    async fn check_cdc(&self, schema: &str, table: &str) -> Result<Option<TableExtractionAdvice>> {
        let dialect = self.connector.dialect();
        if !dialect.supports_cdc() {
            return Ok(None);
        }

        if let Some(shim_query) = dialect.build_check_cdc_schema_query() {
            let mut stream = self
                .connector
                .query_batches("check_cdc_schema", shim_query, 1);
            let mut has_cdc_schema = false;
            if let Some(res) = stream.next().await
                && res.is_ok()
            {
                has_cdc_schema = true;
            }

            if !has_cdc_schema {
                return Ok(None);
            }
        }

        let Some(query) = dialect.build_check_cdc_table_query(schema, table)? else {
            return Ok(None);
        };

        let mut stream = self.connector.query_batches("check_cdc", &query, 1);
        if let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            if let Some(row) = batch.rows.first() {
                let capture_instance = row
                    .get_ignore_ascii_case("capture_instance")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                return Ok(Some(TableExtractionAdvice {
                    schema: schema.to_string(),
                    table: table.to_string(),
                    strategy: ExtractionStrategy::Cdc { capture_instance },
                    primary_key_columns: self.get_primary_keys(schema, table).await?,
                    recommendation_summary:
                        "CDC is enabled. Most efficient for tracking all changes.".to_string(),
                    columns: Vec::new(),
                    use_hashing: false,
                }));
            }
        }
        Ok(None)
    }

    async fn check_change_tracking(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<TableExtractionAdvice>> {
        let dialect = self.connector.dialect();
        if !dialect.supports_change_tracking() {
            return Ok(None);
        }
        let Some(query) = dialect.build_check_ct_table_query(schema, table)? else {
            return Ok(None);
        };

        let mut stream = self.connector.query_batches("check_ct", &query, 1);
        if let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            if let Some(row) = batch.rows.first() {
                let min_valid_version = row
                    .get_ignore_ascii_case("min_valid_version")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                return Ok(Some(TableExtractionAdvice {
                    schema: schema.to_string(),
                    table: table.to_string(),
                    strategy: ExtractionStrategy::ChangeTracking { min_valid_version },
                    primary_key_columns: self.get_primary_keys(schema, table).await?,
                    recommendation_summary:
                        "Change Tracking is enabled. Efficient for incremental sync.".to_string(),
                    columns: Vec::new(),
                    use_hashing: false,
                }));
            }
        }
        Ok(None)
    }

    async fn check_watermark(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<TableExtractionAdvice>> {
        let dialect = self.connector.dialect();
        let query = dialect.build_table_columns_query(schema, table)?;

        let mut stream = self.connector.query_batches("check_watermark", &query, 100);
        let mut best_column = None;
        let mut best_type = None;

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                let col_name = row
                    .get_ignore_ascii_case("COLUMN_NAME")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let data_type = row
                    .get_ignore_ascii_case("DATA_TYPE")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let is_identity = row
                    .get_ignore_ascii_case("IS_IDENTITY")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);

                if is_identity == 1 {
                    // Ignored for now as per user request (dateTime only)
                } else if best_column.is_none() && dialect.is_datetime_data_type(&data_type) {
                    let col_lower = col_name.to_lowercase();
                    if col_lower.contains("modified")
                        || col_lower.contains("updated")
                        || col_lower.contains("timestamp")
                        || col_lower.ends_with("_at")
                    {
                        best_column = Some(col_name);
                        best_type = Some(WatermarkType::DateTime);
                    }
                }
            }
        }

        if let (Some(column), Some(watermark_type)) = (best_column, best_type) {
            let summary = match watermark_type {
                WatermarkType::Identity => {
                    format!("Using identity column '{}' as watermark.", column)
                }
                WatermarkType::DateTime => {
                    format!("Using datetime column '{}' as watermark.", column)
                }
                WatermarkType::RowVersion => {
                    format!("Using rowversion column '{}' as watermark.", column)
                }
            };

            return Ok(Some(TableExtractionAdvice {
                schema: schema.to_string(),
                table: table.to_string(),
                strategy: ExtractionStrategy::Watermark {
                    column,
                    watermark_type,
                },
                primary_key_columns: self.get_primary_keys(schema, table).await?,
                recommendation_summary: summary,
                columns: Vec::new(),
                use_hashing: false,
            }));
        }

        Ok(None)
    }

    async fn get_primary_keys(&self, schema: &str, table: &str) -> Result<Vec<String>> {
        let query = self
            .connector
            .dialect()
            .build_table_primary_keys_query(schema, table)?;

        let mut pks = Vec::new();
        let mut stream = self.connector.query_batches("get_pks", &query, 100);
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                if let Some(col) = row
                    .get_ignore_ascii_case("COLUMN_NAME")
                    .and_then(|v| v.as_str())
                {
                    pks.push(col.to_string());
                }
            }
        }
        Ok(pks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::SqlDialect;
    use crate::connectors::postgres_dialect::POSTGRES_DIALECT;
    use crate::types::{CellValue, ExtractedBatch, ExtractionMetadata, TableSchema, TypedRow};
    use async_trait::async_trait;
    use chrono::Utc;
    use futures::stream::{self, BoxStream};
    use std::sync::Arc;

    struct MockPostgresConnector;

    fn make_batch(table: &str, cols: &[&str], rows: Vec<Vec<CellValue>>) -> ExtractedBatch {
        let cols_arc: Arc<[String]> =
            Arc::from(cols.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        let typed_rows = rows
            .into_iter()
            .map(|vals| TypedRow::new(cols_arc.clone(), vals))
            .collect();
        ExtractedBatch::new(
            table,
            typed_rows,
            ExtractionMetadata {
                source: "mock-pg".to_string(),
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "b1".to_string(),
            },
        )
    }

    #[async_trait]
    impl Connector for MockPostgresConnector {
        fn dialect(&self) -> &dyn SqlDialect {
            &POSTGRES_DIALECT
        }

        async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
            Ok(TableSchema {
                name: table.to_string(),
                columns: Vec::new(),
            })
        }

        fn extract_table_batches(
            &self,
            _table: &str,
            _batch_size: usize,
        ) -> BoxStream<'static, Result<ExtractedBatch>> {
            stream::empty().boxed()
        }

        fn query_batches(
            &self,
            table_name: &str,
            _query: &str,
            _batch_size: usize,
        ) -> BoxStream<'static, Result<ExtractedBatch>> {
            let batch = match table_name {
                "list_tables" => make_batch(
                    "list_tables",
                    &["table_schema", "table_name"],
                    vec![vec![
                        CellValue::Str("public".to_string()),
                        CellValue::Str("orders".to_string()),
                    ]],
                ),
                "get_columns" | "check_watermark" => make_batch(
                    table_name,
                    &["column_name", "data_type", "is_nullable", "is_identity"],
                    vec![
                        vec![
                            CellValue::Str("id".to_string()),
                            CellValue::Str("bigint".to_string()),
                            CellValue::Str("NO".to_string()),
                            CellValue::Int64(1),
                        ],
                        vec![
                            CellValue::Str("updated_at".to_string()),
                            CellValue::Str("timestamp with time zone".to_string()),
                            CellValue::Str("NO".to_string()),
                            CellValue::Int64(0),
                        ],
                    ],
                ),
                "get_pks" => make_batch(
                    "get_pks",
                    &["column_name"],
                    vec![vec![CellValue::Str("id".to_string())]],
                ),
                "check_cdc" | "check_cdc_schema" | "check_ct" => {
                    panic!("CDC/CT queries must not run for PostgresDialect");
                }
                _ => make_batch(table_name, &[], Vec::new()),
            };
            stream::once(async move { Ok(batch) }).boxed()
        }
    }

    #[tokio::test]
    async fn test_advisor_postgres_skips_cdc_ct_and_detects_watermark() {
        let conn = MockPostgresConnector;
        let advisor = ExtractionAdvisor::new(&conn);
        let advices = advisor.advise_all_tables().await.unwrap();
        assert_eq!(advices.len(), 1);
        let advice = &advices[0];
        assert_eq!(advice.schema, "public");
        assert_eq!(advice.table, "orders");
        assert_eq!(advice.primary_key_columns, vec!["id".to_string()]);
        assert_eq!(
            advice.strategy,
            ExtractionStrategy::Watermark {
                column: "updated_at".to_string(),
                watermark_type: WatermarkType::DateTime,
            }
        );
    }
}
