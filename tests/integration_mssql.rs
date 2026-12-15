//! Integration tests for raw MSSQL connectivity and OneLake cloud writes.
//!
//! Requires `MSSQL_CONN` in `.env` or environment. OneLake tests additionally
//! require `ONELAKE_URL` and either `ONELAKE_BEARER_TOKEN` or Azure SP credentials.

#![cfg(feature = "mssql")]

mod common;

// ── Raw connector tests ─────────────────────────────────────────────────

use anyhow::{Result, anyhow};
use futures::{StreamExt, TryStreamExt};
use rust_sql_extractor::connectors::Connector as ConnectorTrait;
use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
use tiberius::{Client, QueryItem};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncReadCompatExt;

#[tokio::test]
async fn mssql_smoke_connect() -> Result<()> {
    let Some(conn_str) = common::mssql_conn_or_skip() else {
        return Ok(());
    };
    let (host, port) = common::parse_host_port(&conn_str);

    let tcp = TcpStream::connect((host.as_str(), port)).await?;
    let tcp = tcp.compat();

    let mut client = Client::connect(tiberius::Config::from_ado_string(&conn_str)?, tcp).await?;

    let mut stream = client.query("SELECT 1 as n", &[]).await?;
    let mut found = false;
    while let Some(item) = stream.try_next().await? {
        if let QueryItem::Row(row) = item {
            let val: i32 = row.get(0).unwrap_or(0);
            assert_eq!(val, 1);
            found = true;
            break;
        }
    }

    if found {
        Ok(())
    } else {
        Err(anyhow!("no row returned from smoke query"))
    }
}

#[tokio::test]
async fn mssql_discover_and_extract() -> Result<()> {
    let Some(conn_str) = common::mssql_conn_or_skip() else {
        return Ok(());
    };

    let conn = TiberiusConnector::new(conn_str);
    let schema = conn.discover_schema("SalesOrderHeader").await?;

    assert!(schema.columns.iter().any(|c| c.name == "SalesOrderID"));
    assert!(schema.columns.iter().any(|c| c.name == "OrderDate"));

    let mut stream = conn.extract_table_batches("SalesLT.SalesOrderHeader", 10);
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch?);
    }
    assert!(
        !batches.is_empty(),
        "Should extract at least one batch from SalesOrderHeader"
    );

    let total_rows: usize = batches.iter().map(|b| b.rows.len()).sum();
    assert!(total_rows > 0, "Should have rows in the batch");

    Ok(())
}

// ── Schema diagnostic (Customer + Address in one test) ──────────────────

#[tokio::test]
async fn test_schema_diagnostic() -> Result<()> {
    let Some(conn_str) = common::mssql_conn_or_skip() else {
        return Ok(());
    };

    for table in &["SalesLT.Customer", "SalesLT.Address"] {
        println!("\n=== Schema diagnostic for {} ===", table);
        let connector = TiberiusConnector::new(conn_str.clone());
        let mut stream = connector.extract_table_batches(table, 5);

        let mut batch_num = 0;
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res?;
            batch_num += 1;
            println!("--- Batch {} ({} rows) ---", batch_num, batch.rows.len());
            common::print_batch_schema(&batch);

            if batch_num >= 2 {
                break;
            }
        }
    }

    Ok(())
}

// ── OneLake write tests ─────────────────────────────────────────────────

#[cfg(feature = "delta")]
mod onelake_write_tests {
    //! Extract SalesLT.Customer and SalesLT.Address and write to OneLake.

    use anyhow::Result;
    use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};
    use rust_sql_extractor::extraction_advisor::ExtractionAdvisor;

    use crate::common;

    #[tokio::test]
    async fn test_customer_extract_to_onelake() -> Result<()> {
        let Some((conn_str, onelake_url)) = common::onelake_env_or_skip() else {
            println!("Skipping: required env vars absent");
            return Ok(());
        };

        let storage_opts = common::build_storage_options();
        let connector = TiberiusConnector::new(conn_str);
        let advisor = ExtractionAdvisor::new(&connector);

        let advice = advisor.advise_table("SalesLT", "Customer").await?;
        println!("[Customer] Strategy: {:?}", advice.strategy);
        println!("[Customer] Primary keys: {:?}", advice.primary_key_columns);

        let extractor =
            DataExtractor::new(&connector, &onelake_url).with_storage_options(storage_opts);

        let options = ExtractionOptions {
            batch_size: 1000,
            force_full: true,
            track_deletes: false,
            concurrency: 1,
            auto_reseed_on_gap: false,
            ..Default::default()
        };

        println!("[Customer] Extracting to: {}", onelake_url);
        let result = extractor
            .extract_table(&advice, None, &options)
            .await
            .map_err(|e| anyhow::anyhow!("Customer OneLake write failed: {:#}", e))?;

        println!("[Customer] Extracted {} rows", result.rows_extracted);
        assert!(
            result.rows_extracted > 0,
            "Should have extracted Customer rows"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_address_extract_to_onelake() -> Result<()> {
        let Some((conn_str, onelake_url)) = common::onelake_env_or_skip() else {
            println!("Skipping: required env vars absent");
            return Ok(());
        };

        let storage_opts = common::build_storage_options();
        let connector = TiberiusConnector::new(conn_str);
        let advisor = ExtractionAdvisor::new(&connector);

        let advice = advisor.advise_table("SalesLT", "Address").await?;
        println!("[Address] Strategy: {:?}", advice.strategy);
        println!("[Address] Primary keys: {:?}", advice.primary_key_columns);

        let extractor =
            DataExtractor::new(&connector, &onelake_url).with_storage_options(storage_opts);

        let options = ExtractionOptions {
            batch_size: 1000,
            force_full: true,
            track_deletes: false,
            concurrency: 1,
            auto_reseed_on_gap: false,
            ..Default::default()
        };

        println!("[Address] Extracting to: {}", onelake_url);
        let result = extractor
            .extract_table(&advice, None, &options)
            .await
            .map_err(|e| anyhow::anyhow!("Address OneLake write failed: {:#}", e))?;

        println!("[Address] Extracted {} rows", result.rows_extracted);
        assert!(
            result.rows_extracted > 0,
            "Should have extracted Address rows"
        );

        Ok(())
    }

    #[tokio::test]
    async fn mssql_arrow_stream_matches_typed_rows() -> Result<()> {
        use futures::StreamExt;
        use rust_sql_extractor::connectors::Connector as ConnectorTrait;

        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let conn = TiberiusConnector::new(conn_str);
        assert!(conn.supports_arrow_stream());

        let query = "SELECT TOP 25 SalesOrderID, OrderDate, TotalDue FROM SalesLT.SalesOrderHeader ORDER BY SalesOrderID";

        let mut typed_rows_count = 0usize;
        let mut row_stream = conn.query_batches("SalesLT.SalesOrderHeader", query, 10);
        while let Some(batch) = row_stream.next().await {
            typed_rows_count += batch?.rows.len();
        }

        let mut arrow_rows_count = 0usize;
        let mut arrow_stream = conn
            .query_record_batches("SalesLT.SalesOrderHeader", query, 10)
            .expect("TiberiusConnector must provide Arrow RecordBatch stream");
        let mut first_schema = None;
        while let Some(rb) = arrow_stream.next().await {
            let rb = rb?;
            if first_schema.is_none() {
                first_schema = Some(rb.schema());
            }
            arrow_rows_count += rb.num_rows();
        }

        assert_eq!(arrow_rows_count, typed_rows_count);
        let schema = first_schema.expect("at least one RecordBatch");
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "SalesOrderID");
        assert_eq!(schema.field(1).name(), "OrderDate");
        assert_eq!(schema.field(2).name(), "TotalDue");

        Ok(())
    }
}
