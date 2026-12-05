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
        let query = "SELECT DB_NAME() AS [DatabaseName], SCHEMA_NAME AS [SchemaName] FROM INFORMATION_SCHEMA.SCHEMATA";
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
        let query = r#"
                    SELECT DISTINCT
                        c.TABLE_SCHEMA,
                        c.TABLE_NAME,
                        c.COLUMN_NAME,
                        c.DATA_TYPE,
                        c.IS_NULLABLE,
                        CASE WHEN u.COLUMN_NAME IS NULL THEN 0 ELSE 1 END AS IS_PRIMARY_KEY,
                        COLUMNPROPERTY(OBJECT_ID(c.TABLE_SCHEMA + '.' + c.TABLE_NAME), c.COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY
                    FROM INFORMATION_SCHEMA.COLUMNS c
                    LEFT JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE u 
                        ON c.TABLE_SCHEMA = u.TABLE_SCHEMA 
                        AND c.TABLE_NAME = u.TABLE_NAME 
                        AND c.COLUMN_NAME = u.COLUMN_NAME
                    "#;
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
        let query = r#"
            SELECT DISTINCT
                TABLE_SCHEMA,
                TABLE_NAME,
                TABLE_TYPE
            FROM INFORMATION_SCHEMA.TABLES
            ORDER BY TABLE_SCHEMA, TABLE_NAME
        "#;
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
        let query = r#"
            SELECT 
                s.name AS TABLE_SCHEMA,
                t.name AS TABLE_NAME,
                kc.name AS CONSTRAINT_NAME,
                c.name AS COLUMN_NAME,
                ic.key_ordinal AS KEY_ORDINAL
            FROM sys.key_constraints kc
            JOIN sys.tables t ON kc.parent_object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.index_columns ic ON kc.parent_object_id = ic.object_id AND kc.unique_index_id = ic.index_id
            JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE kc.type = 'PK'
            ORDER BY s.name, t.name, ic.key_ordinal
        "#;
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
        let query = r#"
            SELECT 
                ps.name AS PARENT_SCHEMA,
                pt.name AS PARENT_TABLE,
                pc.name AS PARENT_COLUMN,
                fk.name AS FK_NAME,
                rs.name AS REFERENCED_SCHEMA,
                rt.name AS REFERENCED_TABLE,
                rc.name AS REFERENCED_COLUMN
            FROM sys.foreign_keys fk
            JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id
            JOIN sys.tables pt ON fk.parent_object_id = pt.object_id
            JOIN sys.schemas ps ON pt.schema_id = ps.schema_id
            JOIN sys.columns pc ON fkc.parent_object_id = pc.object_id AND fkc.parent_column_id = pc.column_id
            JOIN sys.tables rt ON fk.referenced_object_id = rt.object_id
            JOIN sys.schemas rs ON rt.schema_id = rs.schema_id
            JOIN sys.columns rc ON fkc.referenced_object_id = rc.object_id AND fkc.referenced_column_id = rc.column_id
            ORDER BY ps.name, pt.name, fk.name
        "#;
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
        let query = r#"
            SELECT 
                s.name AS TABLE_SCHEMA,
                t.name AS TABLE_NAME,
                i.name AS INDEX_NAME,
                i.type_desc AS INDEX_TYPE,
                i.is_unique AS IS_UNIQUE,
                i.is_primary_key AS IS_PRIMARY_KEY,
                c.name AS COLUMN_NAME,
                ic.key_ordinal AS KEY_ORDINAL,
                ic.is_descending_key AS IS_DESCENDING
            FROM sys.indexes i
            JOIN sys.tables t ON i.object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE i.name IS NOT NULL
            ORDER BY s.name, t.name, i.name, ic.key_ordinal
        "#;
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
        let query = r#"
            SELECT 
                DB_NAME() AS DATABASE_NAME,
                d.is_cdc_enabled AS DATABASE_CDC_ENABLED,
                s.name AS TABLE_SCHEMA,
                t.name AS TABLE_NAME,
                t.is_tracked_by_cdc AS TABLE_CDC_ENABLED
            FROM sys.databases d
            CROSS JOIN sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE d.name = DB_NAME()
            ORDER BY s.name, t.name
        "#;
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
        let query = r#"
            SELECT 
                DB_NAME() AS DATABASE_NAME,
                CASE WHEN ctd.database_id IS NOT NULL THEN 1 ELSE 0 END AS DATABASE_CT_ENABLED,
                s.name AS TABLE_SCHEMA,
                t.name AS TABLE_NAME,
                CASE WHEN ctt.object_id IS NOT NULL THEN 1 ELSE 0 END AS TABLE_CT_ENABLED
            FROM sys.databases d
            LEFT JOIN sys.change_tracking_databases ctd ON d.database_id = ctd.database_id
            CROSS JOIN sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            LEFT JOIN sys.change_tracking_tables ctt ON t.object_id = ctt.object_id
            WHERE d.name = DB_NAME()
            ORDER BY s.name, t.name
        "#;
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
        let query = format!(
            r#"
            SELECT 
                COLUMN_NAME, 
                DATA_TYPE, 
                IS_NULLABLE,
                COLUMNPROPERTY(OBJECT_ID(TABLE_SCHEMA + '.' + TABLE_NAME), COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY
            FROM INFORMATION_SCHEMA.COLUMNS 
            WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}'
            ORDER BY ORDINAL_POSITION
            "#,
            schema, table
        );

        let mut columns = Vec::new();
        let mut stream = self.connector.query_batches("get_columns", &query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                if let (Some(name), Some(data_type), Some(is_nullable)) = (
                    row.get("COLUMN_NAME").and_then(|v| v.as_str()),
                    row.get("DATA_TYPE").and_then(|v| v.as_str()),
                    row.get("IS_NULLABLE").and_then(|v| v.as_str()),
                ) {
                    let is_identity =
                        row.get("IS_IDENTITY").and_then(|v| v.as_i64()).unwrap_or(0) == 1;
                    columns.push(crate::catalog::ColumnEntry {
                        name: name.to_string(),
                        data_type: data_type.to_string(),
                        is_nullable: is_nullable == "YES",
                        is_identity,
                    });
                }
            }
        }

        Ok(columns)
    }

    /// Extracts approximate row counts for all tables using sys.partitions.
    /// Returns a HashMap with "schema.table" keys and row counts as values.
    pub async fn extract_table_row_counts(&self) -> Result<std::collections::HashMap<String, i64>> {
        use futures::StreamExt;
        let query = r#"
            SELECT 
                s.name AS schema_name,
                t.name AS table_name,
                SUM(p.rows) AS row_count
            FROM sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.partitions p ON t.object_id = p.object_id
            WHERE p.index_id IN (0, 1)
            GROUP BY s.name, t.name
        "#;

        let mut result = std::collections::HashMap::new();
        let mut stream = self
            .connector
            .query_batches("table_row_counts", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in &batch.rows {
                if let (Some(schema), Some(table), Some(count)) = (
                    row.get("schema_name").and_then(|v| v.as_str()),
                    row.get("table_name").and_then(|v| v.as_str()),
                    row.get("row_count").and_then(|v| v.as_i64()),
                ) {
                    result.insert(format!("{}.{}", schema, table), count);
                }
            }
        }

        Ok(result)
    }

    /// Extracts approximate row count for a single table using sys.partitions.
    pub async fn extract_single_table_row_count(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Option<i64>> {
        use futures::StreamExt;
        let query = format!(
            r#"
            SELECT SUM(p.rows) AS row_count
            FROM sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.partitions p ON t.object_id = p.object_id
            WHERE p.index_id IN (0, 1)
              AND s.name = '{}'
              AND t.name = '{}'
            "#,
            schema, table
        );

        let mut stream = self
            .connector
            .query_batches("single_table_row_count", &query, 100);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in &batch.rows {
                if let Some(count) = row.get("row_count").and_then(|v| v.as_i64()) {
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

        // Query to find datetime columns with naming patterns and index info
        let query = format!(
            r#"
            SELECT 
                c.name AS column_name,
                ty.name AS data_type,
                CASE WHEN ic.column_id IS NOT NULL THEN 1 ELSE 0 END AS is_indexed,
                CASE 
                    WHEN c.name LIKE '%Modified%' OR c.name LIKE '%modified%' THEN 3
                    WHEN c.name LIKE '%Updated%' OR c.name LIKE '%updated%' THEN 3
                    WHEN c.name LIKE '%Changed%' OR c.name LIKE '%changed%' THEN 2
                    WHEN c.name LIKE '%Timestamp%' OR c.name LIKE '%timestamp%' THEN 2
                    WHEN c.name LIKE '%Date%' OR c.name LIKE '%date%' THEN 1
                    WHEN c.name LIKE '%Time%' OR c.name LIKE '%time%' THEN 1
                    ELSE 0
                END AS name_score
            FROM sys.columns c
            JOIN sys.types ty ON c.user_type_id = ty.user_type_id
            LEFT JOIN sys.index_columns ic 
                ON c.object_id = ic.object_id 
                AND c.column_id = ic.column_id
            WHERE c.object_id = OBJECT_ID('[{schema}].[{table}]')
                AND ty.name IN ('datetime', 'datetime2', 'datetimeoffset', 'smalldatetime', 'date')
            ORDER BY 
                (CASE WHEN ic.column_id IS NOT NULL THEN 10 ELSE 0 END + 
                 CASE 
                    WHEN c.name LIKE '%Modified%' OR c.name LIKE '%modified%' THEN 3
                    WHEN c.name LIKE '%Updated%' OR c.name LIKE '%updated%' THEN 3
                    WHEN c.name LIKE '%Changed%' OR c.name LIKE '%changed%' THEN 2
                    WHEN c.name LIKE '%Timestamp%' OR c.name LIKE '%timestamp%' THEN 2
                    WHEN c.name LIKE '%Date%' OR c.name LIKE '%date%' THEN 1
                    WHEN c.name LIKE '%Time%' OR c.name LIKE '%time%' THEN 1
                    ELSE 0
                 END) DESC,
                c.name
            "#,
            schema = schema,
            table = table
        );

        let mut candidates = Vec::new();
        let mut stream = self
            .connector
            .query_batches("detect_watermark", &query, 100);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                if let (Some(column_name), Some(data_type)) = (
                    row.get("column_name").and_then(|v| v.as_str()),
                    row.get("data_type").and_then(|v| v.as_str()),
                ) {
                    let is_indexed =
                        row.get("is_indexed").and_then(|v| v.as_i64()).unwrap_or(0) == 1;
                    let name_score =
                        row.get("name_score").and_then(|v| v.as_i64()).unwrap_or(0) as f32;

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

        // Query all tables with potential watermark columns
        // Wrapped in subquery to allow ORDER BY without DISTINCT constraint
        let query = r#"
            SELECT
                schema_name,
                table_name,
                column_name,
                data_type,
                is_indexed,
                name_score
            FROM (
                SELECT
                    s.name AS schema_name,
                    t.name AS table_name,
                    c.name AS column_name,
                    ty.name AS data_type,
                    CASE WHEN ic.column_id IS NOT NULL THEN 1 ELSE 0 END AS is_indexed,
                    CASE 
                        WHEN c.name LIKE '%Modified%' OR c.name LIKE '%modified%' THEN 3
                        WHEN c.name LIKE '%Updated%' OR c.name LIKE '%updated%' THEN 3
                        WHEN c.name LIKE '%Changed%' OR c.name LIKE '%changed%' THEN 2
                        WHEN c.name LIKE '%Timestamp%' OR c.name LIKE '%timestamp%' THEN 2
                        WHEN c.name LIKE '%Date%' OR c.name LIKE '%date%' THEN 1
                        WHEN c.name LIKE '%Time%' OR c.name LIKE '%time%' THEN 1
                        ELSE 0
                    END AS name_score,
                    ROW_NUMBER() OVER (PARTITION BY s.name, t.name ORDER BY
                        (CASE WHEN ic.column_id IS NOT NULL THEN 10 ELSE 0 END + 
                         CASE 
                            WHEN c.name LIKE '%Modified%' OR c.name LIKE '%modified%' THEN 3
                            WHEN c.name LIKE '%Updated%' OR c.name LIKE '%updated%' THEN 3
                            ELSE 0
                         END) DESC) AS rn
                FROM sys.tables t
                JOIN sys.schemas s ON t.schema_id = s.schema_id
                JOIN sys.columns c ON t.object_id = c.object_id
                JOIN sys.types ty ON c.user_type_id = ty.user_type_id
                LEFT JOIN sys.index_columns ic 
                    ON c.object_id = ic.object_id 
                    AND c.column_id = ic.column_id
                WHERE ty.name IN ('datetime', 'datetime2', 'datetimeoffset', 'smalldatetime', 'date')
                  AND (c.name LIKE '%Modified%' OR c.name LIKE '%modified%'
                       OR c.name LIKE '%Updated%' OR c.name LIKE '%updated%'
                       OR c.name LIKE '%Changed%' OR c.name LIKE '%changed%'
                       OR c.name LIKE '%Timestamp%' OR c.name LIKE '%timestamp%')
            ) ranked
            WHERE rn = 1
            ORDER BY schema_name, table_name
        "#;

        let mut result: std::collections::HashMap<String, WatermarkCandidate> =
            std::collections::HashMap::new();
        let mut stream = self
            .connector
            .query_batches("detect_all_watermarks", query, 1000);

        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            for row in batch.rows {
                if let (Some(schema), Some(table), Some(column_name), Some(data_type)) = (
                    row.get("schema_name").and_then(|v| v.as_str()),
                    row.get("table_name").and_then(|v| v.as_str()),
                    row.get("column_name").and_then(|v| v.as_str()),
                    row.get("data_type").and_then(|v| v.as_str()),
                ) {
                    let key = format!("{}.{}", schema, table);

                    // Only store the first (best) candidate per table
                    result.entry(key).or_insert_with(|| {
                        let is_indexed =
                            row.get("is_indexed").and_then(|v| v.as_i64()).unwrap_or(0) == 1;
                        let name_score =
                            row.get("name_score").and_then(|v| v.as_i64()).unwrap_or(0) as f32;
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
