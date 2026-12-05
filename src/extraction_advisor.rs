use crate::connectors::Connector;
use crate::connectors::mssql_dialect::escape_sql_string_inner;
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
        // Query INFORMATION_SCHEMA.TABLES
        let table_query = "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE'";
        let mut stream = self
            .connector
            .query_batches("list_tables", table_query, 1000);

        let mut table_names = Vec::new();
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                let schema = row
                    .get("TABLE_SCHEMA")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let table = row
                    .get("TABLE_NAME")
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
        // First check if CDC schema exists
        let shim_query = "SELECT TOP 1 1 FROM sys.schemas WHERE name = 'cdc'";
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

        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        let query = format!(
            "SELECT ct.capture_instance 
             FROM cdc.change_tables ct 
             JOIN sys.tables t ON ct.source_object_id = t.object_id 
             JOIN sys.schemas s ON t.schema_id = s.schema_id 
             WHERE s.name = '{}' AND t.name = '{}'",
            schema_lit, table_lit
        );

        let mut stream = self.connector.query_batches("check_cdc", &query, 1);
        if let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            if let Some(row) = batch.rows.first() {
                let capture_instance = row
                    .get("capture_instance")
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
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        let query = format!(
            "SELECT ctt.min_valid_version 
             FROM sys.change_tracking_tables ctt 
             JOIN sys.tables t ON ctt.object_id = t.object_id 
             JOIN sys.schemas s ON t.schema_id = s.schema_id 
             WHERE s.name = '{}' AND t.name = '{}'",
            schema_lit, table_lit
        );

        let mut stream = self.connector.query_batches("check_ct", &query, 1);
        if let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            if let Some(row) = batch.rows.first() {
                let min_valid_version = row
                    .get("min_valid_version")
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
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        // Query columns for Identity or common DateTime watermark patterns
        let query = format!(
            "SELECT COLUMN_NAME, DATA_TYPE, COLUMNPROPERTY(OBJECT_ID(TABLE_SCHEMA + '.' + TABLE_NAME), COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY
             FROM INFORMATION_SCHEMA.COLUMNS 
             WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}'
             ORDER BY IS_IDENTITY DESC",
            schema_lit, table_lit
        );

        let mut stream = self.connector.query_batches("check_watermark", &query, 100);
        let mut best_column = None;
        let mut best_type = None;

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                let col_name = row
                    .get("COLUMN_NAME")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let data_type = row
                    .get("DATA_TYPE")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let is_identity = row.get("IS_IDENTITY").and_then(|v| v.as_i64()).unwrap_or(0);

                if is_identity == 1 {
                    // Ignored for now as per user request (dateTime only)
                    // best_column = Some(col_name);
                    // best_type = Some(WatermarkType::Identity);
                    // break;
                } else if best_column.is_none()
                    && (data_type == "datetime"
                        || data_type == "datetime2"
                        || data_type == "datetimeoffset")
                {
                    let col_lower = col_name.to_lowercase();
                    if col_lower.contains("modified")
                        || col_lower.contains("updated")
                        || col_lower.contains("timestamp")
                        || col_lower.ends_with("_at")
                    {
                        best_column = Some(col_name);
                        best_type = Some(WatermarkType::DateTime);
                    }
                } else if best_column.is_none()
                    && (data_type == "rowversion" || data_type == "timestamp")
                {
                    // Ignored for now as per user request (dateTime only)
                    // best_column = Some(col_name);
                    // best_type = Some(WatermarkType::RowVersion);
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
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        let query = format!(
            "SELECT COLUMN_NAME 
             FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE 
             WHERE OBJECTPROPERTY(OBJECT_ID(CONSTRAINT_SCHEMA + '.' + CONSTRAINT_NAME), 'IsPrimaryKey') = 1
             AND TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}'
             ORDER BY ORDINAL_POSITION",
            schema_lit, table_lit
        );

        let mut pks = Vec::new();
        let mut stream = self.connector.query_batches("get_pks", &query, 100);
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                if let Some(col) = row.get("COLUMN_NAME").and_then(|v| v.as_str()) {
                    pks.push(col.to_string());
                }
            }
        }
        Ok(pks)
    }
}
