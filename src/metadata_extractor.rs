use crate::connectors::Connector;
use crate::writers::Writer;
use anyhow::Result;

/// MetadataExtractor coordinates the extraction of database schema and structure metadata.
pub struct MetadataExtractor<'a> {
    connector: &'a dyn Connector,
}

impl<'a> MetadataExtractor<'a> {
    pub fn new(connector: &'a dyn Connector) -> Self {
        Self { connector }
    }

    /// Extracts database and schema names into a Delta Table.
    pub async fn extract_database_metadata(&self, writer: &mut dyn Writer) -> Result<()> {
        use futures::StreamExt;
        let query = self.connector.dialect().build_database_metadata_query();
        let mut stream = self
            .connector
            .query_batches("database_metadata", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;
        Ok(())
    }

    /// Extracts schema, table, and column information (including Primary Key status) into a Delta Table.
    pub async fn extract_column_metadata(&self, writer: &mut dyn Writer) -> Result<()> {
        use futures::StreamExt;
        let query = self.connector.dialect().build_column_metadata_query();
        let mut stream = self.connector.query_batches("column_metadata", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;
        Ok(())
    }

    /// Extracts schema and table names (without column details) into the writer.
    pub async fn extract_table_metadata(&self, writer: &mut dyn Writer) -> Result<()> {
        use futures::StreamExt;
        let query = self.connector.dialect().build_table_metadata_query();
        let mut stream = self.connector.query_batches("table_metadata", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;
        Ok(())
    }

    /// Extracts primary key constraints with column ordinals.
    pub async fn extract_primary_keys(&self, writer: &mut dyn Writer) -> Result<()> {
        use futures::StreamExt;
        let query = self.connector.dialect().build_primary_keys_metadata_query();
        let mut stream = self.connector.query_batches("primary_keys", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;
        Ok(())
    }

    /// Extracts foreign key relationships between tables.
    pub async fn extract_foreign_keys(&self, writer: &mut dyn Writer) -> Result<()> {
        use futures::StreamExt;
        let query = self.connector.dialect().build_foreign_keys_metadata_query();
        let mut stream = self.connector.query_batches("foreign_keys", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;
        Ok(())
    }

    /// Extracts index definitions with columns.
    pub async fn extract_indexes(&self, writer: &mut dyn Writer) -> Result<()> {
        use futures::StreamExt;
        let query = self.connector.dialect().build_indexes_metadata_query();
        let mut stream = self.connector.query_batches("indexes", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;
        Ok(())
    }

    /// Extracts CDC (Change Data Capture) status at database and table level.
    pub async fn extract_cdc_status(&self, writer: &mut dyn Writer) -> Result<()> {
        use futures::StreamExt;
        let Some(query) = self.connector.dialect().build_cdc_status_query() else {
            writer.finish().await?;
            return Ok(());
        };
        let mut stream = self.connector.query_batches("cdc_status", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;
        Ok(())
    }

    /// Extracts Change Tracking status at database and table level.
    pub async fn extract_change_tracking_status(&self, writer: &mut dyn Writer) -> Result<()> {
        use futures::StreamExt;
        let Some(query) = self
            .connector
            .dialect()
            .build_change_tracking_status_query()
        else {
            writer.finish().await?;
            return Ok(());
        };
        let mut stream = self
            .connector
            .query_batches("change_tracking_status", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            writer.write_batch(&batch).await?;
        }
        writer.finish().await?;
        Ok(())
    }

    /// Extracts columns for a specific table.
    pub async fn get_columns(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Vec<crate::catalog::ColumnEntry>> {
        use futures::StreamExt;
        let query = self
            .connector
            .dialect()
            .build_table_columns_query(schema, table)?;

        let mut columns = Vec::new();
        let mut stream = self.connector.query_batches("get_columns", &query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                if let (Some(name), Some(data_type), Some(is_nullable)) = (
                    row.get_ignore_ascii_case("COLUMN_NAME")
                        .and_then(|v| v.as_str()),
                    row.get_ignore_ascii_case("DATA_TYPE")
                        .and_then(|v| v.as_str()),
                    row.get_ignore_ascii_case("IS_NULLABLE")
                        .and_then(|v| v.as_str()),
                ) {
                    let is_identity = row
                        .get_ignore_ascii_case("IS_IDENTITY")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0)
                        == 1;
                    columns.push(crate::catalog::ColumnEntry {
                        name: name.to_string(),
                        data_type: data_type.to_string(),
                        is_nullable: is_nullable.eq_ignore_ascii_case("YES"),
                        is_identity,
                    });
                }
            }
        }

        Ok(columns)
    }

    /// Extracts approximate row counts for all tables.
    /// Returns a HashMap with "schema.table" keys and row counts as values.
    pub async fn extract_table_row_counts(&self) -> Result<std::collections::HashMap<String, i64>> {
        use futures::StreamExt;
        let query = self.connector.dialect().build_table_row_counts_query();

        let mut result = std::collections::HashMap::new();
        let mut stream = self
            .connector
            .query_batches("table_row_counts", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in &batch.rows {
                if let (Some(schema), Some(table), Some(count)) = (
                    row.get_ignore_ascii_case("schema_name")
                        .and_then(|v| v.as_str()),
                    row.get_ignore_ascii_case("table_name")
                        .and_then(|v| v.as_str()),
                    row.get_ignore_ascii_case("row_count")
                        .and_then(|v| v.as_i64()),
                ) {
                    result.insert(format!("{}.{}", schema, table), count);
                }
            }
        }

        Ok(result)
    }

    /// Extracts approximate row count for a single table.
    pub async fn extract_single_table_row_count(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<i64>> {
        use futures::StreamExt;
        let query = self
            .connector
            .dialect()
            .build_single_table_row_count_query(schema, table)?;

        let mut stream = self
            .connector
            .query_batches("single_table_row_count", &query, 100);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in &batch.rows {
                if let Some(count) = row
                    .get_ignore_ascii_case("row_count")
                    .and_then(|v| v.as_i64())
                {
                    return Ok(Some(count));
                }
            }
        }

        Ok(None)
    }

    /// Detects potential watermark columns for a specific table.
    /// Returns columns that match datetime types and common naming patterns for modified/updated timestamps.
    /// Columns are sorted by confidence (indexed columns with matching names first).
    pub async fn detect_watermark_columns(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Vec<WatermarkCandidate>> {
        use futures::StreamExt;

        let query = self
            .connector
            .dialect()
            .build_detect_watermark_columns_query(schema, table)?;

        let mut candidates = Vec::new();
        let mut stream = self
            .connector
            .query_batches("detect_watermark", &query, 100);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                if let (Some(column_name), Some(data_type)) = (
                    row.get_ignore_ascii_case("column_name")
                        .and_then(|v| v.as_str()),
                    row.get_ignore_ascii_case("data_type")
                        .and_then(|v| v.as_str()),
                ) {
                    let is_indexed = row
                        .get_ignore_ascii_case("is_indexed")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0)
                        == 1;
                    let name_score = row
                        .get_ignore_ascii_case("name_score")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0) as f32;

                    // Calculate confidence: indexed=0.5, name_score/3=0.5 (max 1.0)
                    let confidence = (if is_indexed { 0.5 } else { 0.0 }) + (name_score / 6.0);

                    candidates.push(WatermarkCandidate {
                        column_name: column_name.to_string(),
                        data_type: data_type.to_string(),
                        is_indexed,
                        confidence,
                    });
                }
            }
        }

        Ok(candidates)
    }

    /// Auto-detect watermark columns for all tables.
    /// Returns a map of "schema.table" to detected watermark column (best candidate only).
    pub async fn detect_all_watermark_columns(
        &self,
    ) -> Result<std::collections::HashMap<String, WatermarkCandidate>> {
        use futures::StreamExt;

        let query = self
            .connector
            .dialect()
            .build_detect_all_watermark_columns_query();

        let mut result: std::collections::HashMap<String, WatermarkCandidate> =
            std::collections::HashMap::new();
        let mut stream = self
            .connector
            .query_batches("detect_all_watermarks", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                if let (Some(schema), Some(table), Some(column_name), Some(data_type)) = (
                    row.get_ignore_ascii_case("schema_name")
                        .and_then(|v| v.as_str()),
                    row.get_ignore_ascii_case("table_name")
                        .and_then(|v| v.as_str()),
                    row.get_ignore_ascii_case("column_name")
                        .and_then(|v| v.as_str()),
                    row.get_ignore_ascii_case("data_type")
                        .and_then(|v| v.as_str()),
                ) {
                    let key = format!("{}.{}", schema, table);

                    // Only store the first (best) candidate per table
                    result.entry(key).or_insert_with(|| {
                        let is_indexed = row
                            .get_ignore_ascii_case("is_indexed")
                            .and_then(|v| v.as_i64())
                            .unwrap_or(0)
                            == 1;
                        let name_score = row
                            .get_ignore_ascii_case("name_score")
                            .and_then(|v| v.as_i64())
                            .unwrap_or(0) as f32;
                        let confidence = (if is_indexed { 0.5 } else { 0.0 }) + (name_score / 6.0);

                        WatermarkCandidate {
                            column_name: column_name.to_string(),
                            data_type: data_type.to_string(),
                            is_indexed,
                            confidence,
                        }
                    });
                }
            }
        }

        Ok(result)
    }
}

/// A candidate watermark column with metadata about its suitability
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WatermarkCandidate {
    pub column_name: String,
    pub data_type: String,
    pub is_indexed: bool,
    /// Confidence score 0.0-1.0 based on naming patterns and index status
    pub confidence: f32,
}
