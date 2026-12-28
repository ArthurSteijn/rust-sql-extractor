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

    #[tokio::test]
    async fn test_mssql_all_datatypes_arrow_row_parity_and_delta_e2e() -> Result<()> {
        use deltalake::arrow::array::{
            Array, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int64Array,
            StringArray,
        };
        use deltalake::datafusion::prelude::SessionContext;
        use futures::StreamExt;
        use rust_decimal::Decimal;
        use rust_sql_extractor::catalog::Catalog;
        use rust_sql_extractor::connectors::Connector as ConnectorTrait;
        use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};
        use rust_sql_extractor::types::CellValue;
        use rust_sql_extractor::writers::delta_writer::path_to_url;
        use std::str::FromStr;
        use tiberius::Client;
        use tokio::fs;
        use tokio::net::TcpStream;
        use tokio_util::compat::TokioAsyncReadCompatExt;

        let Some(conn_str) = common::mssql_conn_or_skip() else {
            return Ok(());
        };

        let connect = || async {
            let (host, port) = common::parse_host_port(&conn_str);
            let tcp = TcpStream::connect((host.as_str(), port)).await?;
            Client::connect(tiberius::Config::from_ado_string(&conn_str)?, tcp.compat()).await
        };

        let mut client = connect().await?;
        client
            .simple_query("DROP TABLE IF EXISTS dbo.AllTypesMatrixTest")
            .await?
            .into_results()
            .await?;

        let test_res: Result<()> = async {
            client
                .simple_query(
                    r#"
                    CREATE TABLE dbo.AllTypesMatrixTest (
                        id INT PRIMARY KEY,
                        c_tinyint TINYINT NULL,
                        c_smallint SMALLINT NULL,
                        c_int INT NULL,
                        c_bigint BIGINT NULL,
                        c_bit BIT NULL,
                        c_real REAL NULL,
                        c_float FLOAT NULL,
                        c_decimal DECIMAL(18, 4) NULL,
                        c_numeric NUMERIC(12, 2) NULL,
                        c_money MONEY NULL,
                        c_smallmoney SMALLMONEY NULL,
                        c_char CHAR(5) NULL,
                        c_nchar NCHAR(5) NULL,
                        c_varchar VARCHAR(50) NULL,
                        c_nvarchar NVARCHAR(50) NULL,
                        c_xml XML NULL,
                        c_binary BINARY(4) NULL,
                        c_varbinary VARBINARY(32) NULL,
                        c_guid UNIQUEIDENTIFIER NULL,
                        c_date DATE NULL,
                        c_time TIME(6) NULL,
                        c_smalldatetime SMALLDATETIME NULL,
                        c_datetime DATETIME NULL,
                        c_datetime2 DATETIME2(6) NULL,
                        c_datetimeoffset DATETIMEOFFSET(6) NULL
                    )
                    "#,
                )
                .await?
                .into_results()
                .await?;

            client
                .simple_query(
                    r#"
                    INSERT INTO dbo.AllTypesMatrixTest VALUES
                    (
                        1,
                        200,
                        -1234,
                        123456,
                        9000000000000,
                        1,
                        1.5,
                        3.25,
                        12345.6789,
                        -99.25,
                        -12.3456,
                        56.78,
                        'abc',
                        N'éé',
                        'hello',
                        N'Café 日本語',
                        '<item id="1">ok</item>',
                        0xDEADBEEF,
                        0xCAFEBABE,
                        '11111111-1111-4111-8111-111111111111',
                        '2026-03-04',
                        '09:08:07.125000',
                        '2026-03-04 09:08:00',
                        '2026-03-04 09:08:07.500',
                        '2026-03-04 09:08:07.125000',
                        '2026-03-04 09:08:07.125000 +02:00'
                    ),
                    (
                        2,
                        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                        NULL, NULL, NULL
                    )
                    "#,
                )
                .await?
                .into_results()
                .await?;

            let conn = TiberiusConnector::new(conn_str.clone());
            let query = "SELECT * FROM dbo.AllTypesMatrixTest ORDER BY id";

            // 1. TypedRow path
            let mut row_stream = conn.query_batches("dbo.AllTypesMatrixTest", query, 10);
            let row_batch = row_stream.next().await.transpose()?.expect("row batch");
            assert_eq!(row_batch.rows.len(), 2);
            let r1 = &row_batch.rows[0];
            let r2 = &row_batch.rows[1];

            assert_eq!(r1.get("c_tinyint"), Some(&CellValue::Int64(200)));
            assert_eq!(r1.get("c_smallint"), Some(&CellValue::Int64(-1234)));
            assert_eq!(r1.get("c_int"), Some(&CellValue::Int64(123_456)));
            assert_eq!(
                r1.get("c_bigint"),
                Some(&CellValue::Int64(9_000_000_000_000))
            );
            assert_eq!(r1.get("c_bit"), Some(&CellValue::Bool(true)));
            assert_eq!(r1.get("c_real"), Some(&CellValue::Float64(1.5)));
            assert_eq!(r1.get("c_float"), Some(&CellValue::Float64(3.25)));
            assert_eq!(
                r1.get("c_decimal"),
                Some(&CellValue::Decimal(Decimal::from_str("12345.6789")?))
            );
            assert_eq!(
                r1.get("c_numeric"),
                Some(&CellValue::Decimal(Decimal::from_str("-99.25")?))
            );
            assert_eq!(
                r1.get("c_money"),
                Some(&CellValue::Decimal(Decimal::from_str("-12.3456")?))
            );
            assert_eq!(
                r1.get("c_smallmoney"),
                Some(&CellValue::Decimal(Decimal::from_str("56.78")?))
            );
            assert_eq!(r1.get("c_char"), Some(&CellValue::Str("abc  ".into())));
            assert_eq!(r1.get("c_nchar"), Some(&CellValue::Str("éé   ".into())));
            assert_eq!(r1.get("c_varchar"), Some(&CellValue::Str("hello".into())));
            assert_eq!(
                r1.get("c_nvarchar"),
                Some(&CellValue::Str("Café 日本語".into()))
            );
            assert_eq!(
                r1.get("c_xml"),
                Some(&CellValue::Str("<item id=\"1\">ok</item>".into()))
            );
            assert_eq!(
                r1.get("c_binary"),
                Some(&CellValue::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]))
            );
            assert_eq!(
                r1.get("c_varbinary"),
                Some(&CellValue::Bytes(vec![0xCA, 0xFE, 0xBA, 0xBE]))
            );
            assert_eq!(
                r1.get("c_guid"),
                Some(&CellValue::Str(
                    "11111111-1111-4111-8111-111111111111".into()
                ))
            );
            assert_eq!(r1.get("c_date"), Some(&CellValue::Str("2026-03-04".into())));
            assert_eq!(
                r1.get("c_time"),
                Some(&CellValue::Str("09:08:07.125".into()))
            );
            assert_eq!(
                r1.get("c_smalldatetime"),
                Some(&CellValue::Str("2026-03-04 09:08:00".into()))
            );
            assert_eq!(
                r1.get("c_datetime"),
                Some(&CellValue::Str("2026-03-04 09:08:07.500".into()))
            );
            assert_eq!(
                r1.get("c_datetime2"),
                Some(&CellValue::Str("2026-03-04 09:08:07.125".into()))
            );
            assert!(
                r1.get("c_datetimeoffset")
                    .and_then(|v| v.as_str())
                    .is_some_and(
                        |s| s.starts_with("2026-03-04T09:08:07.125") && s.ends_with("+02:00")
                    )
            );
            for col in r2.columns() {
                if col != "id" {
                    assert_eq!(r2.get(col), Some(&CellValue::Null), "row 2 col {col}");
                }
            }

            // 2. Arrow 59 fast path parity
            let mut arrow_stream = conn
                .query_record_batches("dbo.AllTypesMatrixTest", query, 10)
                .expect("TiberiusConnector supports Arrow");
            let rb = arrow_stream.next().await.transpose()?.expect("arrow batch");
            assert_eq!(rb.num_rows(), 2);
            let i64_col = |n: &str| {
                rb.column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            };
            let f64_col = |n: &str| {
                rb.column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
            };
            let dec_col = |n: &str| {
                rb.column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .unwrap()
            };
            let str_col = |n: &str| {
                rb.column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
            };
            let bin_col = |n: &str| {
                rb.column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap()
            };

            assert_eq!(i64_col("c_tinyint").value(0), 200);
            assert_eq!(i64_col("c_smallint").value(0), -1234);
            assert_eq!(i64_col("c_int").value(0), 123_456);
            assert_eq!(i64_col("c_bigint").value(0), 9_000_000_000_000);
            assert!(
                rb.column_by_name("c_bit")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .value(0)
            );
            assert!((f64_col("c_real").value(0) - 1.5).abs() < f64::EPSILON);
            assert!((f64_col("c_float").value(0) - 3.25).abs() < f64::EPSILON);
            assert_eq!(dec_col("c_decimal").value(0), 123_456_789_000_000i128);
            assert_eq!(dec_col("c_numeric").value(0), -992_500_000_000i128);
            assert_eq!(dec_col("c_money").value(0), -123_456_000_000i128);
            assert_eq!(dec_col("c_smallmoney").value(0), 567_800_000_000i128);
            assert_eq!(str_col("c_char").value(0), "abc  ");
            assert_eq!(str_col("c_nchar").value(0), "éé   ");
            assert_eq!(str_col("c_nvarchar").value(0), "Café 日本語");
            assert_eq!(str_col("c_xml").value(0), "<item id=\"1\">ok</item>");
            assert_eq!(bin_col("c_binary").value(0), &[0xDE, 0xAD, 0xBE, 0xEF]);
            assert_eq!(bin_col("c_varbinary").value(0), &[0xCA, 0xFE, 0xBA, 0xBE]);
            assert_eq!(
                str_col("c_guid").value(0),
                "11111111-1111-4111-8111-111111111111"
            );
            assert_eq!(str_col("c_date").value(0), "2026-03-04");
            assert_eq!(str_col("c_time").value(0), "09:08:07.125");
            assert_eq!(str_col("c_smalldatetime").value(0), "2026-03-04 09:08:00");
            assert_eq!(str_col("c_datetime").value(0), "2026-03-04 09:08:07.500");
            assert_eq!(str_col("c_datetime2").value(0), "2026-03-04 09:08:07.125");
            assert!(
                str_col("c_datetimeoffset")
                    .value(0)
                    .starts_with("2026-03-04T09:08:07.125")
                    && str_col("c_datetimeoffset").value(0).ends_with("+02:00")
            );

            for col_idx in 1..rb.num_columns() {
                assert!(
                    rb.column(col_idx).is_null(1),
                    "Arrow column {} should be NULL on row 2",
                    rb.schema().field(col_idx).name()
                );
            }

            // 3. Delta Lake write
            let root = common::create_test_output_dir("mssql_all_types_delta").await?;
            let _ = fs::remove_dir_all(&root).await;
            fs::create_dir_all(&root).await?;
            let out_dir = root.join("output");
            let cat_dir = root.join("catalog");
            let mut cat = Catalog::new(&cat_dir);
            cat.refresh(&conn).await?;
            let entry = cat
                .find("dbo", "AllTypesMatrixTest")
                .expect("AllTypesMatrixTest catalog entry")
                .clone();
            let extractor = DataExtractor::new(&conn, out_dir.to_string_lossy());
            let res = extractor
                .extract_from_catalog(
                    &entry,
                    &ExtractionOptions {
                        batch_size: 10,
                        ..Default::default()
                    },
                )
                .await?;
            assert_eq!(res.rows_extracted, 2);

            let url = path_to_url(
                &out_dir
                    .join("dbo")
                    .join("AllTypesMatrixTest")
                    .to_string_lossy(),
            )?;
            let table = deltalake::open_table(url).await?;
            let ctx = SessionContext::new();
            table.update_datafusion_session(&ctx.state())?;
            ctx.register_table("t", table.table_provider().await?)?;
            let batches = ctx.sql("SELECT COUNT(*) FROM t").await?.collect().await?;
            let count = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            let _ = fs::remove_dir_all(&root).await;
            assert_eq!(count, 2);

            Ok(())
        }
        .await;

        let _ = client
            .simple_query("DROP TABLE IF EXISTS dbo.AllTypesMatrixTest")
            .await;

        test_res
    }
}
