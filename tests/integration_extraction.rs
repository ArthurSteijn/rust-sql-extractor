//! Integration tests for data extraction workflows.
//!
//! Covers full/incremental extraction, hash-based upserts, CDC merge mode,
//! catalog-driven extraction, and writer output (CSV, JSONL, Delta).
//!
//! Requires `MSSQL_CONN` in `.env` or the environment. Silently skipped when absent.

#[cfg(feature = "mssql")]
mod common;

// ── Writer output tests (CSV, JSONL) ────────────────────────────────────

#[cfg(feature = "mssql")]
mod writer_tests {
    use anyhow::Result;
    use futures::StreamExt;
    use rust_sql_extractor::connectors::Connector as ConnectorTrait;
    use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
    use rust_sql_extractor::writers::{CsvWriter, JsonLinesWriter, Writer};
    use tokio::fs;

    use crate::common;

    #[tokio::test]
    async fn test_extract_to_writers() -> Result<()> {
        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_extract_to_writers").await?;
        let table = "SalesLT.SalesOrderHeader";

        let conn = TiberiusConnector::new(conn_str);
        let mut stream = conn.extract_table_batches(table, 5);

        let csv_file = output_dir.join("sales_orders.csv");
        let mut csv_writer = CsvWriter::new(&csv_file);

        let jsonl_file = output_dir.join("sales_orders.jsonl");
        let mut jsonl_writer = JsonLinesWriter::new(&jsonl_file);

        let mut batch_count = 0;
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            csv_writer.write_batch(&batch).await?;
            jsonl_writer.write_batch(&batch).await?;
            batch_count += 1;
        }
        assert!(
            batch_count > 0,
            "Should have extracted batches from {}",
            table
        );

        csv_writer.finish().await?;
        jsonl_writer.finish().await?;

        let csv_content = fs::read_to_string(&csv_file).await?;
        assert!(
            csv_content.contains("SalesOrderID"),
            "CSV should contain header"
        );

        let jsonl_content = fs::read_to_string(&jsonl_file).await?;
        let lines: Vec<&str> = jsonl_content.lines().collect();
        assert!(!lines.is_empty(), "JSONL should not be empty");
        for line in &lines {
            if !line.is_empty() {
                assert!(serde_json::from_str::<serde_json::Value>(line).is_ok());
            }
        }

        Ok(())
    }

    #[tokio::test]
    #[cfg(feature = "delta")]
    async fn test_extract_to_delta() -> Result<()> {
        use rust_sql_extractor::writers::DeltaWriter;

        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_extract_to_delta").await?;
        let table = "SalesLT.SalesOrderHeader";

        let conn = TiberiusConnector::new(conn_str);
        let mut stream = conn.extract_table_batches(table, 5);

        let test_dir = output_dir.join("delta_sales_orders");
        fs::create_dir_all(&test_dir).await?;

        let mut delta_writer = DeltaWriter::new(test_dir.to_string_lossy());
        let mut batch_count = 0;
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            delta_writer.write_batch(&batch).await?;
            batch_count += 1;
        }
        assert!(
            batch_count > 0,
            "Should have extracted batches from {}",
            table
        );
        delta_writer.finish().await?;

        let mut entries = fs::read_dir(&test_dir).await?;
        let mut parquet_count = 0;
        while let Some(entry) = entries.next_entry().await? {
            if entry.path().extension().is_some_and(|ext| ext == "parquet") {
                parquet_count += 1;
            }
        }
        assert!(parquet_count >= 1, "Should have at least one parquet file");

        Ok(())
    }
}

// ── Data extraction tests (require mssql + delta) ───────────────────────

#[cfg(all(feature = "mssql", feature = "delta"))]
mod extraction_tests {
    use anyhow::Result;
    use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};
    use rust_sql_extractor::extraction_advisor::ExtractionAdvisor;
    use serde_json::Value;
    use std::path::PathBuf;
    use tokio::fs;

    use crate::common;

    // ── Helpers ─────────────────────────────────────────────────────────

    /// Assert that the Delta log schema contains a `_hash` column.
    async fn assert_delta_has_hash_column(delta_dir: &std::path::Path) -> Result<()> {
        let log_dir = delta_dir.join("_delta_log");
        let mut entries = fs::read_dir(&log_dir).await?;
        let mut json_files: Vec<PathBuf> = Vec::new();

        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "json") {
                json_files.push(path);
            }
        }

        json_files.sort();
        let first_log = json_files
            .first()
            .ok_or_else(|| anyhow::anyhow!("No delta log files found"))?;

        let content = fs::read_to_string(first_log).await?;
        for line in content.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(line)?;
            if let Some(meta) = value.get("metaData")
                && let Some(schema_string) = meta.get("schemaString").and_then(|v| v.as_str())
            {
                assert!(
                    schema_string.contains("\"name\":\"_hash\"")
                        || schema_string.contains("\"_hash\""),
                    "Delta schema should include _hash column"
                );
                return Ok(());
            }
        }

        Err(anyhow::anyhow!(
            "Delta log metadata with schemaString was not found"
        ))
    }

    // ── Basic data extraction ───────────────────────────────────────────

    #[tokio::test]
    async fn test_data_extraction() -> Result<()> {
        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_data_extraction").await?;
        let connector = TiberiusConnector::new(conn_str);
        let advisor = ExtractionAdvisor::new(&connector);
        let extractor = DataExtractor::new(&connector, output_dir.to_string_lossy());

        let advice = advisor.advise_table("SalesLT", "Address").await?;
        println!("Advice for SalesLT.Address: {:?}", advice);

        let options = ExtractionOptions {
            track_deletes: false,
            batch_size: 100000,
            force_full: false,
            concurrency: 4,
            auto_reseed_on_gap: false,
            ..Default::default()
        };

        let result = extractor.extract_table(&advice, None, &options).await?;
        println!(
            "Extracted {} rows using {:?}",
            result.rows_extracted, result.state.strategy_state
        );

        let delta_path = output_dir.join("SalesLT").join("Address");
        assert!(delta_path.exists(), "Delta table directory should exist");

        assert!(result.rows_extracted > 0, "Should have extracted some rows");

        Ok(())
    }

    // ── Hash-based extraction (lib API) ─────────────────────────────────

    #[tokio::test]
    async fn test_hash_extract_via_lib() -> Result<()> {
        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_hash_extract_via_lib").await?;
        let connector = TiberiusConnector::new(conn_str);
        let advisor = ExtractionAdvisor::new(&connector);
        let extractor = DataExtractor::new(&connector, output_dir.to_string_lossy());

        let mut advice = advisor
            .advise_table("SalesLT", "SalesOrderHeaderEnlarged")
            .await?;
        assert!(
            !advice.primary_key_columns.is_empty(),
            "SalesLT.SalesOrderHeaderEnlarged should have a primary key"
        );
        advice.use_hashing = true;

        let options = ExtractionOptions {
            batch_size: 100000,
            ..Default::default()
        };

        let result = extractor.extract_table(&advice, None, &options).await?;
        assert!(result.rows_extracted > 0, "Should extract rows");

        let delta_dir = output_dir.join("SalesLT").join("SalesOrderHeaderEnlarged");
        assert!(delta_dir.exists(), "Delta table directory should exist");
        assert_delta_has_hash_column(&delta_dir).await?;

        Ok(())
    }

    // ── Hash-based extraction (CLI) ─────────────────────────────────────

    #[tokio::test]
    async fn test_hash_extract_via_cli() -> Result<()> {
        use rust_sql_extractor::catalog::Catalog;
        use std::process::Command;

        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_hash_extract_via_cli").await?;
        let catalog_dir = output_dir.join("catalog");
        let connector = TiberiusConnector::new(conn_str.clone());
        let advisor = ExtractionAdvisor::new(&connector);

        let mut advice = advisor
            .advise_table("SalesLT", "SalesOrderHeaderEnlarged")
            .await?;
        assert!(
            !advice.primary_key_columns.is_empty(),
            "SalesLT.SalesOrderHeaderEnlarged should have a primary key"
        );
        advice.use_hashing = true;

        let mut catalog = Catalog::new(&catalog_dir);
        let mut entry = rust_sql_extractor::catalog::CatalogEntry::from_advice(advice);
        entry.enabled = true;
        entry.use_hashing = true;
        catalog.entries_mut().push(entry);
        catalog.save().await?;

        let status = Command::new(env!("CARGO_BIN_EXE_sql-extractor"))
            .arg("--output")
            .arg(&output_dir)
            .arg("--catalog-dir")
            .arg(&catalog_dir)
            .arg("extract")
            .arg("--format")
            .arg("delta")
            .arg("--batch-size")
            .arg("100000")
            .env("MSSQL_CONN", &conn_str)
            .status()?;

        assert!(status.success(), "CLI extraction should succeed");

        let delta_dir = output_dir.join("SalesLT").join("SalesOrderHeaderEnlarged");
        assert!(delta_dir.exists(), "Delta table directory should exist");
        assert_delta_has_hash_column(&delta_dir).await?;

        // Verify catalog recorded state
        let saved_catalog = Catalog::load(&catalog_dir).await?;
        let entry = saved_catalog
            .find("SalesLT", "SalesOrderHeaderEnlarged")
            .expect("Entry must exist in catalog");
        assert!(
            entry.last_extracted.is_some(),
            "Catalog must record last_extracted after CLI extraction"
        );

        Ok(())
    }

    // ── Catalog-driven extraction ───────────────────────────────────────

    #[tokio::test]
    async fn test_catalog_workflow() -> Result<()> {
        use rust_sql_extractor::catalog::{Catalog, CatalogUpdate};
        use rust_sql_extractor::extraction_advisor::ExtractionStrategy;

        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_catalog_workflow").await?;
        let catalog_path = output_dir.join("catalog");
        let connector = TiberiusConnector::new(conn_str);

        let mut catalog = Catalog::new(&catalog_path);
        catalog.refresh(&connector).await?;
        catalog.save().await?;

        println!("Catalog has {} entries", catalog.len());
        assert!(!catalog.is_empty(), "Should have some tables in catalog");

        let entries_file = catalog_path.join("entries.json");
        assert!(entries_file.exists(), "entries.json should exist");

        catalog.update_entry(
            "SalesLT",
            "ProductDescription",
            CatalogUpdate {
                enabled: Some(false),
                ..Default::default()
            },
        );
        catalog.save().await?;

        let extractor = DataExtractor::new(&connector, output_dir.to_string_lossy());
        let options = ExtractionOptions::default();

        let enabled = catalog.enabled_entries();
        println!("Extracting {} enabled tables", enabled.len());

        let good_entry = enabled.iter().find(|e| {
            e.schema == "SalesLT" && matches!(e.strategy, ExtractionStrategy::Watermark { .. })
        });

        if let Some(entry) = good_entry {
            let result = extractor.extract_from_catalog(entry, &options).await?;
            println!(
                "Extracted {}.{}: {} rows",
                entry.schema, entry.table, result.rows_extracted
            );
            assert!(
                result.rows_extracted > 0,
                "Should have extracted rows from {}.{}",
                entry.schema,
                entry.table
            );
        } else if let Some(entry) = enabled.first() {
            let result = extractor.extract_from_catalog(entry, &options).await?;
            println!(
                "Extracted {}.{}: {} rows",
                entry.schema, entry.table, result.rows_extracted
            );
        }

        Ok(())
    }

    // ── CDC merge extraction ────────────────────────────────────────────

    #[tokio::test]
    async fn test_cdc_merge_extraction() -> Result<()> {
        use futures::StreamExt;
        use rust_sql_extractor::connectors::Connector;
        use rust_sql_extractor::data_extractor::StrategyState;
        use rust_sql_extractor::extraction_advisor::ExtractionStrategy;

        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_cdc_merge_extraction").await?;
        let connector = TiberiusConnector::new(conn_str);
        let advisor = ExtractionAdvisor::new(&connector);
        let extractor = DataExtractor::new(&connector, output_dir.to_string_lossy());

        let cdc_query = "SELECT s.name as schema_name, t.name as table_name, ct.capture_instance
                         FROM cdc.change_tables ct
                         JOIN sys.tables t ON ct.source_object_id = t.object_id
                         JOIN sys.schemas s ON t.schema_id = s.schema_id";

        let mut stream = connector.query_batches("find_cdc_tables", cdc_query, 100);
        let mut cdc_tables: Vec<(String, String, String)> = Vec::new();

        while let Some(batch_res) = stream.next().await {
            match batch_res {
                Ok(batch) => {
                    for row in batch.rows {
                        let schema = row
                            .get("schema_name")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        let table = row
                            .get("table_name")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        let capture = row
                            .get("capture_instance")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        cdc_tables.push((schema, table, capture));
                    }
                }
                Err(e) => {
                    println!("No CDC tables found or CDC not enabled: {}", e);
                    return Ok(());
                }
            }
        }

        if cdc_tables.is_empty() {
            println!("No CDC-enabled tables found in database, skipping test");
            return Ok(());
        }

        println!("Found {} CDC-enabled tables:", cdc_tables.len());
        for (schema, table, capture) in &cdc_tables {
            println!("  - {}.{} (capture: {})", schema, table, capture);
        }

        let (schema, table, _) = &cdc_tables[0];
        let advice = advisor.advise_table(schema, table).await?;
        println!("\nAdvice for {}.{}: {:?}", schema, table, advice);

        match &advice.strategy {
            ExtractionStrategy::Cdc { capture_instance } => {
                println!("Confirmed CDC with capture instance: {}", capture_instance);
            }
            other => {
                println!("Warning: Expected CDC but got: {:?}", other);
            }
        }

        let options = ExtractionOptions {
            track_deletes: true,
            batch_size: 1000,
            force_full: false,
            concurrency: 4,
            auto_reseed_on_gap: false,
            ..Default::default()
        };

        let result = extractor.extract_table(&advice, None, &options).await?;
        println!(
            "Extracted {} rows from {}.{} using {:?}",
            result.rows_extracted, schema, table, result.state.strategy_state
        );

        let delta_path = output_dir.join(schema).join(table);
        assert!(delta_path.exists(), "Delta table directory should exist");

        match result.state.strategy_state {
            StrategyState::Cdc { ref last_lsn } => {
                println!("CDC extraction complete, last LSN: {}", last_lsn);
                assert!(!last_lsn.is_empty(), "Should have tracked LSN");
            }
            _ => {
                println!("Used non-CDC strategy for extraction");
            }
        }

        Ok(())
    }

    // ── Force-full CDC extraction ───────────────────────────────────────

    #[tokio::test]
    async fn test_force_full_cdc_extraction() -> Result<()> {
        use futures::StreamExt;
        use rust_sql_extractor::connectors::Connector;
        use rust_sql_extractor::data_extractor::StrategyState;
        use rust_sql_extractor::extraction_advisor::ExtractionStrategy;

        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let output_dir = common::create_test_output_dir("test_force_full_cdc").await?;
        let connector = TiberiusConnector::new(conn_str);
        let advisor = ExtractionAdvisor::new(&connector);
        let extractor = DataExtractor::new(&connector, output_dir.to_string_lossy());

        let cdc_query = "SELECT TOP 1 s.name as schema_name, t.name as table_name
                         FROM cdc.change_tables ct
                         JOIN sys.tables t ON ct.source_object_id = t.object_id
                         JOIN sys.schemas s ON t.schema_id = s.schema_id";

        let mut stream = connector.query_batches("find_cdc_table", cdc_query, 1);
        let cdc_table = if let Some(batch_res) = stream.next().await {
            match batch_res {
                Ok(batch) => batch.rows.first().map(|row| {
                    let schema = row
                        .get("schema_name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let table = row
                        .get("table_name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    (schema, table)
                }),
                Err(_) => None,
            }
        } else {
            None
        };

        let Some((schema, table)) = cdc_table else {
            println!("No CDC tables found, skipping test");
            return Ok(());
        };

        let advice = advisor.advise_table(&schema, &table).await?;
        println!("Advice for {}.{}: {:?}", schema, table, advice);

        assert!(
            matches!(&advice.strategy, ExtractionStrategy::Cdc { .. }),
            "Expected CDC strategy"
        );

        let options = ExtractionOptions {
            force_full: true,
            track_deletes: false,
            batch_size: 1000,
            concurrency: 4,
            auto_reseed_on_gap: false,
            ..Default::default()
        };

        let result = extractor.extract_table(&advice, None, &options).await?;
        println!(
            "Force-full extracted {} rows from {}.{}",
            result.rows_extracted, schema, table
        );

        match result.state.strategy_state {
            StrategyState::Cdc { ref last_lsn } => {
                println!("State captured with LSN: {}", last_lsn);
                assert!(!last_lsn.is_empty(), "Should have captured LSN");
                assert!(last_lsn.starts_with("0x"), "LSN should be hex format");
            }
            _ => panic!(
                "Expected CDC state but got {:?}",
                result.state.strategy_state
            ),
        }

        println!("Force-full extraction successful with state capture for future incremental runs");
        Ok(())
    }
}
