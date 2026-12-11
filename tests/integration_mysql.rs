//! Comprehensive end-to-end integration tests for the native MySQL connector,
//! metadata extractor, extraction advisor, writers, and Delta Lake workflows.
//!
//! Requires a live MySQL / MariaDB database via `MYSQL_CONN` (e.g.
//! `mysql://root:StrongMySqlPassword123@127.0.0.1:33306/testdb?sslmode=disable`).
//! Tests are silently skipped when `MYSQL_CONN` is absent.

#![cfg(feature = "mysql")]

mod common;

use anyhow::Result;
use futures::StreamExt;
use rust_decimal::Decimal;
use rust_sql_extractor::catalog::Catalog;
use rust_sql_extractor::connectors::Connector;
use rust_sql_extractor::connectors::mysql_connector::MysqlConnector;
use rust_sql_extractor::extraction_advisor::{
    ExtractionAdvisor, ExtractionStrategy, WatermarkType,
};
use rust_sql_extractor::metadata_extractor::MetadataExtractor;
use rust_sql_extractor::types::CellValue;
use rust_sql_extractor::writers::{CsvWriter, JsonLinesWriter, Writer};
use std::str::FromStr;
use tokio::fs;
use tokio::sync::Mutex;

static MYSQL_TEST_LOCK: Mutex<()> = Mutex::const_new(());

fn mysql_conn_or_skip() -> Option<String> {
    let _ = dotenvy::dotenv();
    std::env::var("MYSQL_CONN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

async fn exec_sql(connector: &MysqlConnector, sql: &str) -> Result<()> {
    let mut stream = connector.query_batches("exec_sql", sql, 100);
    while let Some(res) = stream.next().await {
        res?;
    }
    Ok(())
}

async fn reset_and_seed_mysql_tables(connector: &MysqlConnector) -> Result<()> {
    let statements = [
        "DROP TABLE IF EXISTS orders",
        "DROP TABLE IF EXISTS product_notes",
        "DROP TABLE IF EXISTS empty_events",
        "DROP TABLE IF EXISTS customers",
        r#"
        CREATE TABLE customers (
            customer_id BIGINT AUTO_INCREMENT PRIMARY KEY,
            first_name VARCHAR(50) NOT NULL,
            last_name TEXT NOT NULL,
            is_active BOOLEAN NOT NULL,
            credit_limit DECIMAL(18, 4),
            avatar_hash VARBINARY(32),
            metadata JSON,
            updated_at DATETIME(6) NOT NULL,
            INDEX idx_customers_updated_at (updated_at)
        )
        "#,
        r#"
        INSERT INTO customers (
            first_name, last_name, is_active, credit_limit, avatar_hash, metadata, updated_at
        ) VALUES
        (
            'Ada', 'Lovelace', TRUE, 12500.5000, UNHEX('DEADBEEF'),
            JSON_OBJECT('tier', 'gold', 'verified', TRUE),
            '2026-01-10 10:00:00.123456'
        ),
        (
            'Grace', 'Hopper', TRUE, 99999.1234, UNHEX('CAFEBABE'),
            JSON_OBJECT('tier', 'platinum'),
            '2026-01-11 12:30:00.654321'
        )
        "#,
        r#"
        CREATE TABLE orders (
            order_id INT AUTO_INCREMENT PRIMARY KEY,
            customer_id BIGINT NOT NULL,
            status ENUM('pending', 'paid', 'shipped') NOT NULL,
            total_due DECIMAL(18, 4) NOT NULL,
            order_date DATE NOT NULL,
            created_at DATETIME(3) NOT NULL,
            CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
            INDEX idx_orders_cust_date (customer_id ASC, created_at DESC)
        )
        "#,
        r#"
        INSERT INTO orders (customer_id, status, total_due, order_date, created_at) VALUES
        (1, 'paid', 250.7500, '2026-02-01', '2026-02-01 09:15:30.125'),
        (2, 'shipped', 1024.0000, '2026-02-02', '2026-02-02 14:45:00.000')
        "#,
        r#"
        CREATE TABLE product_notes (
            note_id INT PRIMARY KEY,
            title VARCHAR(200) NOT NULL,
            body TEXT
        )
        "#,
        r#"
        INSERT INTO product_notes (note_id, title, body) VALUES
        (1, 'Widget A', 'Initial note for A'),
        (2, 'Widget B', 'Initial note for B')
        "#,
        r#"
        CREATE TABLE empty_events (
            event_id BIGINT AUTO_INCREMENT PRIMARY KEY,
            payload BLOB,
            amount DECIMAL(10, 2),
            is_processed BOOLEAN,
            created_at DATETIME(6)
        )
        "#,
        "ANALYZE TABLE customers, orders, product_notes, empty_events",
    ];

    for sql in statements {
        exec_sql(connector, sql).await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_mysql_metadata_extraction_e2e() -> Result<()> {
    let Some(conn_str) = mysql_conn_or_skip() else {
        return Ok(());
    };
    let _guard = MYSQL_TEST_LOCK.lock().await;

    let connector = MysqlConnector::new(conn_str);
    assert_eq!(connector.dialect().name(), "mysql");
    reset_and_seed_mysql_tables(&connector).await?;

    let output_dir = common::create_test_output_dir("mysql_e2e_metadata").await?;
    let extractor = MetadataExtractor::new(&connector);

    let db_file = output_dir.join("databases.jsonl");
    let mut db_writer = JsonLinesWriter::new(&db_file);
    extractor.extract_database_metadata(&mut db_writer).await?;
    let db_content = fs::read_to_string(&db_file).await?;
    assert!(db_content.contains("DatabaseName"));

    let tbl_file = output_dir.join("tables.jsonl");
    let mut tbl_writer = JsonLinesWriter::new(&tbl_file);
    extractor.extract_table_metadata(&mut tbl_writer).await?;
    let tbl_content = fs::read_to_string(&tbl_file).await?;
    assert!(tbl_content.contains("TABLE_SCHEMA"));
    assert!(tbl_content.contains("customers"));
    assert!(tbl_content.contains("orders"));

    let col_file = output_dir.join("columns.jsonl");
    let mut col_writer = JsonLinesWriter::new(&col_file);
    extractor.extract_column_metadata(&mut col_writer).await?;
    let col_content = fs::read_to_string(&col_file).await?;
    assert!(col_content.contains("IS_PRIMARY_KEY"));
    assert!(col_content.contains("IS_IDENTITY"));

    let cust_cols = extractor.get_columns("", "customers").await?;
    let cid = cust_cols
        .iter()
        .find(|c| c.name == "customer_id")
        .expect("customer_id");
    assert!(
        cid.is_identity,
        "AUTO_INCREMENT should report is_identity=true"
    );

    let pk_file = output_dir.join("primary_keys.jsonl");
    let mut pk_writer = JsonLinesWriter::new(&pk_file);
    extractor.extract_primary_keys(&mut pk_writer).await?;
    let pk_content = fs::read_to_string(&pk_file).await?;
    assert!(pk_content.contains("customer_id"));

    let fk_file = output_dir.join("foreign_keys.jsonl");
    let mut fk_writer = JsonLinesWriter::new(&fk_file);
    extractor.extract_foreign_keys(&mut fk_writer).await?;
    let fk_content = fs::read_to_string(&fk_file).await?;
    assert!(fk_content.contains("FK_NAME"));
    assert!(fk_content.contains("REFERENCED_TABLE"));
    assert!(fk_content.contains("customers"));

    let idx_file = output_dir.join("indexes.jsonl");
    let mut idx_writer = JsonLinesWriter::new(&idx_file);
    extractor.extract_indexes(&mut idx_writer).await?;
    let idx_content = fs::read_to_string(&idx_file).await?;
    assert!(idx_content.contains("idx_customers_updated_at"));
    assert!(idx_content.contains("idx_orders_cust_date"));

    let cdc_file = output_dir.join("cdc.jsonl");
    let mut cdc_writer = JsonLinesWriter::new(&cdc_file);
    extractor.extract_cdc_status(&mut cdc_writer).await?;
    assert_eq!(fs::read_to_string(&cdc_file).await?.trim(), "");

    let ct_file = output_dir.join("ct.jsonl");
    let mut ct_writer = JsonLinesWriter::new(&ct_file);
    extractor
        .extract_change_tracking_status(&mut ct_writer)
        .await?;
    assert_eq!(fs::read_to_string(&ct_file).await?.trim(), "");

    let counts = extractor.extract_table_row_counts().await?;
    assert!(!counts.is_empty());

    let candidates = extractor.detect_watermark_columns("", "customers").await?;
    assert!(!candidates.is_empty());
    assert_eq!(candidates[0].column_name, "updated_at");
    assert!(candidates[0].is_indexed);

    Ok(())
}

#[tokio::test]
async fn test_mysql_advisor_and_catalog_refresh_e2e() -> Result<()> {
    let Some(conn_str) = mysql_conn_or_skip() else {
        return Ok(());
    };
    let _guard = MYSQL_TEST_LOCK.lock().await;

    let connector = MysqlConnector::new(conn_str);
    reset_and_seed_mysql_tables(&connector).await?;

    let advisor = ExtractionAdvisor::new(&connector);
    let advices = advisor.advise_all_tables().await?;

    let customers = advices
        .iter()
        .find(|a| a.table == "customers")
        .expect("customers advice");
    assert_eq!(customers.primary_key_columns, vec!["customer_id"]);
    assert_eq!(
        customers.strategy,
        ExtractionStrategy::Watermark {
            column: "updated_at".to_string(),
            watermark_type: WatermarkType::DateTime,
        }
    );

    let notes = advices
        .iter()
        .find(|a| a.table == "product_notes")
        .expect("product_notes advice");
    assert_eq!(notes.primary_key_columns, vec!["note_id"]);
    assert_eq!(notes.strategy, ExtractionStrategy::FullExtract);

    let cat_dir = common::create_test_output_dir("mysql_e2e_catalog").await?;
    let _ = fs::remove_dir_all(&cat_dir).await;
    fs::create_dir_all(&cat_dir).await?;

    let mut catalog = Catalog::new(&cat_dir);
    catalog.refresh(&connector).await?;
    catalog.save().await?;

    let reloaded = Catalog::load(&cat_dir).await?;
    let db_schema = customers.schema.as_str();
    assert!(reloaded.find(db_schema, "customers").is_some());
    assert!(reloaded.find(db_schema, "orders").is_some());
    assert!(reloaded.find(db_schema, "product_notes").is_some());
    assert!(reloaded.find(db_schema, "empty_events").is_some());

    Ok(())
}

#[tokio::test]
async fn test_mysql_rich_types_and_writers_e2e() -> Result<()> {
    let Some(conn_str) = mysql_conn_or_skip() else {
        return Ok(());
    };
    let _guard = MYSQL_TEST_LOCK.lock().await;

    let connector = MysqlConnector::new(conn_str);
    reset_and_seed_mysql_tables(&connector).await?;

    let schema = connector.discover_schema("customers").await?;
    assert!(schema.columns.iter().any(|c| c.name == "credit_limit"));
    assert!(schema.columns.iter().any(|c| c.name == "avatar_hash"));

    let mut stream = connector.extract_table_batches("customers", 10);
    let batch = stream.next().await.transpose()?.expect("customers batch");
    assert_eq!(batch.rows.len(), 2);

    let ada = batch
        .rows
        .iter()
        .find(|r| r.get("first_name") == Some(&CellValue::Str("Ada".to_string())))
        .expect("Ada row");
    assert_eq!(ada.get("is_active"), Some(&CellValue::Bool(true)));
    assert_eq!(
        ada.get("credit_limit"),
        Some(&CellValue::Decimal(Decimal::from_str("12500.5000")?))
    );
    assert_eq!(
        ada.get("avatar_hash"),
        Some(&CellValue::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]))
    );
    assert!(
        ada.get("metadata")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.contains("gold"))
    );

    let mut ord_stream = connector.extract_table_batches("orders", 10);
    let ord_batch = ord_stream.next().await.transpose()?.expect("orders batch");
    let first_ord = &ord_batch.rows[0];
    assert_eq!(
        first_ord.get("status"),
        Some(&CellValue::Str("paid".to_string()))
    );
    assert_eq!(
        first_ord.get("order_date"),
        Some(&CellValue::Str("2026-02-01".to_string()))
    );

    let preview_sql = connector.dialect().build_preview_query(
        "",
        "customers",
        Some("WHERE `is_active` = TRUE"),
        1,
    )?;
    let mut prev_stream = connector.query_batches("preview", &preview_sql, 10);
    let prev_batch = prev_stream.next().await.transpose()?.expect("preview");
    assert_eq!(prev_batch.rows.len(), 1);

    let out_dir = common::create_test_output_dir("mysql_e2e_writers").await?;
    let csv_path = out_dir.join("customers.csv");
    let jsonl_path = out_dir.join("customers.jsonl");
    let mut csv_writer = CsvWriter::new(&csv_path);
    let mut jsonl_writer = JsonLinesWriter::new(&jsonl_path);
    csv_writer.write_batch(&batch).await?;
    jsonl_writer.write_batch(&batch).await?;
    csv_writer.finish().await?;
    jsonl_writer.finish().await?;

    assert!(fs::read_to_string(&csv_path).await?.contains("Ada"));
    assert_eq!(fs::read_to_string(&jsonl_path).await?.lines().count(), 2);

    Ok(())
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn test_mysql_delta_e2e_watermark_filter_hash_and_empty() -> Result<()> {
    use deltalake::arrow::array::{Array, Int64Array};
    use deltalake::arrow::util::display::array_value_to_string;
    use deltalake::datafusion::prelude::SessionContext;
    use rust_sql_extractor::catalog::CatalogUpdate;
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};
    use rust_sql_extractor::types::StrategyState;
    use rust_sql_extractor::writers::delta_writer::path_to_url;

    let Some(conn_str) = mysql_conn_or_skip() else {
        return Ok(());
    };
    let _guard = MYSQL_TEST_LOCK.lock().await;

    let connector = MysqlConnector::new(conn_str);
    reset_and_seed_mysql_tables(&connector).await?;

    let root = common::create_test_output_dir("mysql_e2e_delta").await?;
    let _ = fs::remove_dir_all(&root).await;
    fs::create_dir_all(&root).await?;

    let out_dir = root.join("output");
    let cat_dir = root.join("catalog");
    fs::create_dir_all(&out_dir).await?;
    fs::create_dir_all(&cat_dir).await?;

    let mut catalog = Catalog::new(&cat_dir);
    catalog.refresh(&connector).await?;
    let db_schema = catalog
        .entries()
        .iter()
        .find(|e| e.table == "customers")
        .map(|e| e.schema.clone())
        .expect("customers entry");

    let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy());
    let opts = ExtractionOptions {
        batch_size: 100,
        concurrency: 1,
        ..Default::default()
    };

    async fn query_delta_count(table_dir: &std::path::Path) -> Result<i64> {
        let url = path_to_url(&table_dir.to_string_lossy())?;
        let table = deltalake::open_table(url).await?;
        let ctx = SessionContext::new();
        table.update_datafusion_session(&ctx.state())?;
        let provider = table.table_provider().await?;
        ctx.register_table("t", provider)?;
        let batches = ctx
            .sql("SELECT COUNT(*) AS cnt FROM t")
            .await?
            .collect()
            .await?;
        let arr = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count int64");
        Ok(arr.value(0))
    }

    // 1. Watermark incremental extraction on customers
    let cust_entry = catalog.find(&db_schema, "customers").unwrap().clone();
    let r1 = extractor.extract_from_catalog(&cust_entry, &opts).await?;
    assert_eq!(r1.rows_extracted, 2);
    assert!(matches!(
        r1.state.strategy_state,
        StrategyState::Watermark { .. }
    ));
    catalog.mark_extracted(&db_schema, "customers", r1.state.strategy_state);

    let customers_delta = out_dir.join(&db_schema).join("customers");
    assert_eq!(query_delta_count(&customers_delta).await?, 2);

    exec_sql(
        &connector,
        r#"
        INSERT INTO customers (
            first_name, last_name, is_active, credit_limit, avatar_hash, metadata, updated_at
        ) VALUES (
            'Alan', 'Turing', FALSE, 50000.0000, UNHEX('01020304'),
            JSON_OBJECT('tier', 'silver'),
            '2026-01-12 08:15:30.987654'
        )
        "#,
    )
    .await?;

    let cust_entry_2 = catalog.find(&db_schema, "customers").unwrap().clone();
    let r2 = extractor.extract_from_catalog(&cust_entry_2, &opts).await?;
    assert_eq!(r2.rows_extracted, 1);
    catalog.mark_extracted(&db_schema, "customers", r2.state.strategy_state);
    assert_eq!(query_delta_count(&customers_delta).await?, 3);

    let cust_entry_3 = catalog.find(&db_schema, "customers").unwrap().clone();
    let r3 = extractor.extract_from_catalog(&cust_entry_3, &opts).await?;
    assert_eq!(r3.rows_extracted, 0);
    assert_eq!(query_delta_count(&customers_delta).await?, 3);

    // 2. Custom WHERE filter on customers
    let filter_out = root.join("filtered_output");
    fs::create_dir_all(&filter_out).await?;
    let filter_extractor = DataExtractor::new(&connector, filter_out.to_string_lossy());
    catalog.update_entry(
        &db_schema,
        "customers",
        CatalogUpdate {
            custom_filter: Some(Some(
                "WHERE `is_active` = TRUE AND `credit_limit` > 20000".to_string(),
            )),
            ..Default::default()
        },
    );
    let filtered_entry = catalog.find(&db_schema, "customers").unwrap().clone();
    let rf = filter_extractor
        .extract_from_catalog(&filtered_entry, &opts)
        .await?;
    assert_eq!(rf.rows_extracted, 1);
    assert_eq!(
        query_delta_count(&filter_out.join(&db_schema).join("customers")).await?,
        1
    );

    // 3. Row Hashing merge/upsert on product_notes
    catalog.update_entry(
        &db_schema,
        "product_notes",
        CatalogUpdate {
            use_hashing: Some(true),
            ..Default::default()
        },
    );
    let notes_entry = catalog.find(&db_schema, "product_notes").unwrap().clone();
    let n1 = extractor.extract_from_catalog(&notes_entry, &opts).await?;
    assert_eq!(n1.rows_extracted, 2);

    let notes_delta = out_dir.join(&db_schema).join("product_notes");
    assert_eq!(query_delta_count(&notes_delta).await?, 2);

    exec_sql(
        &connector,
        "UPDATE product_notes SET body = 'Updated note for A' WHERE note_id = 1",
    )
    .await?;
    exec_sql(
        &connector,
        "INSERT INTO product_notes (note_id, title, body) VALUES (3, 'Widget C', 'New note for C')",
    )
    .await?;

    let n2 = extractor.extract_from_catalog(&notes_entry, &opts).await?;
    assert_eq!(n2.rows_extracted, 3);
    assert_eq!(query_delta_count(&notes_delta).await?, 3);

    let url = path_to_url(&notes_delta.to_string_lossy())?;
    let table = deltalake::open_table(url).await?;
    let ctx = SessionContext::new();
    table.update_datafusion_session(&ctx.state())?;
    ctx.register_table("notes", table.table_provider().await?)?;
    let batches = ctx
        .sql("SELECT body FROM notes WHERE note_id = 1")
        .await?
        .collect()
        .await?;
    assert_eq!(batches.len(), 1);
    let body = array_value_to_string(batches[0].column(0), 0)?;
    assert_eq!(body, "Updated note for A");

    // 4. Empty table extraction creates a queryable zero-row Delta table
    let empty_entry = catalog.find(&db_schema, "empty_events").unwrap().clone();
    let e1 = extractor.extract_from_catalog(&empty_entry, &opts).await?;
    assert_eq!(e1.rows_extracted, 0);
    assert_eq!(
        query_delta_count(&out_dir.join(&db_schema).join("empty_events")).await?,
        0
    );

    Ok(())
}
