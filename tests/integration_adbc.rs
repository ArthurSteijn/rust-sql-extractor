//! Live ADBC integration test (ignored by default).
//!
//! Run with:
//!   ADBC_CONN="driver=mssql;uri=sqlserver://..." ADBC_TABLE="SalesLT.Customer" \
//!     cargo test --features adbc,delta --test integration_adbc -- --ignored --nocapture

#![cfg(all(feature = "adbc", feature = "delta"))]

use anyhow::Result;
use futures::StreamExt;
use rust_sql_extractor::connectors::Connector;
use rust_sql_extractor::connectors::adbc_connector::AdbcConnector;
use rust_sql_extractor::writers::{DeltaWriter, Writer};

#[tokio::test]
#[ignore = "Requires an installed ADBC native driver and live database via ADBC_CONN"]
async fn adbc_live_extract_to_delta() -> Result<()> {
    let conn_str = std::env::var("ADBC_CONN")?;
    let driver_override = std::env::var("ADBC_DRIVER").ok();
    let table = std::env::var("ADBC_TABLE").unwrap_or_else(|_| "SalesLT.Customer".to_string());

    let connector = AdbcConnector::from_connection_string(&conn_str, driver_override.as_deref())?;
    let schema = connector.discover_schema(&table).await?;
    assert!(!schema.columns.is_empty(), "Expected columns for {}", table);

    let out_dir = std::env::temp_dir().join(format!(
        "adbc_live_delta_{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    let _ = tokio::fs::remove_dir_all(&out_dir).await;
    tokio::fs::create_dir_all(&out_dir).await?;

    let mut writer = DeltaWriter::new(out_dir.to_string_lossy());
    let mut stream = connector
        .extract_table_record_batches(&table, 1000)
        .expect("ADBC supports Arrow streaming");
    let mut rows = 0usize;
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        rows += batch.num_rows();
        writer
            .write_record_batch(&batch, Some("FullExtract"))
            .await?;
    }
    writer.finish().await?;

    let _ = tokio::fs::remove_dir_all(&out_dir).await;
    assert!(rows > 0, "Expected non-zero rows from {}", table);
    Ok(())
}
