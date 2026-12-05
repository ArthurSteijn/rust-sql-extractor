//! Integration tests for metadata extraction and the extraction advisor.
//!
//! These tests require a live MSSQL database; set `MSSQL_CONN` in `.env` or
//! the environment. Tests are silently skipped when the variable is absent.

#[cfg(feature = "mssql")]
mod common;

#[cfg(feature = "mssql")]
mod metadata_tests {
    use anyhow::Result;
    use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
    use rust_sql_extractor::metadata_extractor::MetadataExtractor;
    use rust_sql_extractor::writers::{JsonLinesWriter, WriterFormat};
    use tokio::fs;
    use tokio::io::AsyncWriteExt;

    use crate::common;

    // ── Database & column metadata ──────────────────────────────────────

    #[tokio::test]
    async fn test_metadata_extraction() -> Result<()> {
        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_metadata_extraction").await?;
        let connector = TiberiusConnector::new(conn_str);
        let extractor = MetadataExtractor::new(&connector);

        // Test database metadata
        let db_file = output_dir.join("db_metadata.jsonl");
        let mut db_writer = JsonLinesWriter::new(&db_file);
        extractor.extract_database_metadata(&mut db_writer).await?;
        assert!(fs::metadata(&db_file).await.is_ok());
        let content = fs::read_to_string(&db_file).await?;
        assert!(content.contains("DatabaseName"));

        // Test column metadata
        let col_file = output_dir.join("col_metadata.jsonl");
        let mut col_writer = JsonLinesWriter::new(&col_file);
        extractor.extract_column_metadata(&mut col_writer).await?;
        assert!(fs::metadata(&col_file).await.is_ok());
        let content = fs::read_to_string(&col_file).await?;
        assert!(content.contains("TABLE_NAME"));
        assert!(content.contains("IS_PRIMARY_KEY"));

        Ok(())
    }

    // ── Table-level metadata ────────────────────────────────────────────

    #[tokio::test]
    async fn test_table_metadata_extraction() -> Result<()> {
        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_table_metadata").await?;
        let connector = TiberiusConnector::new(conn_str);
        let extractor = MetadataExtractor::new(&connector);

        let table_file = output_dir.join("table_metadata.jsonl");
        let mut table_writer = JsonLinesWriter::new(&table_file);
        extractor.extract_table_metadata(&mut table_writer).await?;

        assert!(fs::metadata(&table_file).await.is_ok());
        let content = fs::read_to_string(&table_file).await?;
        assert!(
            content.contains("TABLE_SCHEMA"),
            "Should contain TABLE_SCHEMA"
        );
        assert!(content.contains("TABLE_NAME"), "Should contain TABLE_NAME");
        assert!(content.contains("TABLE_TYPE"), "Should contain TABLE_TYPE");
        assert!(
            !content.contains("COLUMN_NAME"),
            "Should NOT contain COLUMN_NAME"
        );

        Ok(())
    }

    // ── Writer format switching ─────────────────────────────────────────

    #[tokio::test]
    async fn test_format_switching() -> Result<()> {
        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_format_switching").await?;
        let connector = TiberiusConnector::new(conn_str);
        let extractor = MetadataExtractor::new(&connector);

        // JSON Lines
        let jsonl_file = output_dir.join("tables.jsonl");
        let mut jsonl_writer = WriterFormat::JsonLines.create_writer(&jsonl_file);
        extractor
            .extract_table_metadata(jsonl_writer.as_mut())
            .await?;
        let jsonl_content = fs::read_to_string(&jsonl_file).await?;
        assert!(jsonl_content.contains("TABLE_SCHEMA"));

        // CSV
        let csv_file = output_dir.join("tables.csv");
        let mut csv_writer = WriterFormat::Csv.create_writer(&csv_file);
        extractor
            .extract_table_metadata(csv_writer.as_mut())
            .await?;
        let csv_content = fs::read_to_string(&csv_file).await?;
        assert!(csv_content.contains("TABLE_SCHEMA"));

        Ok(())
    }

    // ── Enhanced schema discovery (PKs, FKs, indexes, CDC, CT) ──────────

    #[tokio::test]
    async fn test_enhanced_schema_discovery() -> Result<()> {
        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_enhanced_schema_discovery").await?;
        let connector = TiberiusConnector::new(conn_str);
        let extractor = MetadataExtractor::new(&connector);

        // Primary keys
        let pk_file = output_dir.join("primary_keys.jsonl");
        let mut pk_writer = JsonLinesWriter::new(&pk_file);
        extractor.extract_primary_keys(&mut pk_writer).await?;
        assert!(fs::metadata(&pk_file).await.is_ok());
        let pk_content = fs::read_to_string(&pk_file).await?;
        assert!(
            pk_content.contains("CONSTRAINT_NAME") || pk_content.is_empty(),
            "Should contain CONSTRAINT_NAME or be empty if no PKs"
        );

        // Foreign keys
        let fk_file = output_dir.join("foreign_keys.jsonl");
        let mut fk_writer = JsonLinesWriter::new(&fk_file);
        extractor.extract_foreign_keys(&mut fk_writer).await?;
        assert!(fs::metadata(&fk_file).await.is_ok());
        let fk_content = fs::read_to_string(&fk_file).await?;
        if !fk_content.is_empty() {
            assert!(fk_content.contains("FK_NAME"), "Should contain FK_NAME");
            assert!(
                fk_content.contains("REFERENCED_TABLE"),
                "Should contain REFERENCED_TABLE"
            );
        }

        // Indexes
        let idx_file = output_dir.join("indexes.jsonl");
        let mut idx_writer = JsonLinesWriter::new(&idx_file);
        extractor.extract_indexes(&mut idx_writer).await?;
        assert!(fs::metadata(&idx_file).await.is_ok());
        let idx_content = fs::read_to_string(&idx_file).await?;
        assert!(
            idx_content.contains("INDEX_NAME") || idx_content.is_empty(),
            "Should contain INDEX_NAME or be empty"
        );

        // CDC status
        let cdc_file = output_dir.join("cdc_status.jsonl");
        let mut cdc_writer = JsonLinesWriter::new(&cdc_file);
        extractor.extract_cdc_status(&mut cdc_writer).await?;
        assert!(fs::metadata(&cdc_file).await.is_ok());
        let cdc_content = fs::read_to_string(&cdc_file).await?;
        assert!(cdc_content.contains("DATABASE_CDC_ENABLED"));
        assert!(cdc_content.contains("TABLE_CDC_ENABLED"));

        // Change Tracking status
        let ct_file = output_dir.join("change_tracking_status.jsonl");
        let mut ct_writer = JsonLinesWriter::new(&ct_file);
        extractor
            .extract_change_tracking_status(&mut ct_writer)
            .await?;
        assert!(fs::metadata(&ct_file).await.is_ok());
        let ct_content = fs::read_to_string(&ct_file).await?;
        assert!(ct_content.contains("DATABASE_CT_ENABLED"));
        assert!(ct_content.contains("TABLE_CT_ENABLED"));

        Ok(())
    }

    // ── Extraction advisor ──────────────────────────────────────────────

    #[tokio::test]
    async fn test_extraction_advisor() -> Result<()> {
        use rust_sql_extractor::extraction_advisor::ExtractionAdvisor;

        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_extraction_advisor").await?;
        let connector = TiberiusConnector::new(conn_str);
        let advisor = ExtractionAdvisor::new(&connector);

        let advices = advisor.advise_all_tables().await?;

        let advice_file = output_dir.join("extraction_advice.jsonl");
        for advice in &advices {
            let line = serde_json::to_string(advice)? + "\n";
            fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&advice_file)
                .await?
                .write_all(line.as_bytes())
                .await?;
        }

        assert!(!advices.is_empty());
        for advice in advices.iter().take(5) {
            println!(
                "Table: {}.{} -> Strategy: {:?} ({})",
                advice.schema, advice.table, advice.strategy, advice.recommendation_summary
            );
        }

        Ok(())
    }
}
