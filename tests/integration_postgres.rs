//! Comprehensive end-to-end integration tests for the native PostgreSQL connector,
//! metadata extractor, extraction advisor, writers, and Delta Lake incremental flows.
//!
//! Requires a live PostgreSQL database via `POSTGRES_CONN` (e.g.
//! `postgresql://postgres:StrongPgPassword123@127.0.0.1:55432/testdb?sslmode=disable`).
//! Tests are silently skipped when `POSTGRES_CONN` is absent.

#![cfg(feature = "postgres")]

mod common;

use anyhow::Result;
use futures::StreamExt;
use rust_decimal::Decimal;
use rust_sql_extractor::catalog::Catalog;
use rust_sql_extractor::connectors::Connector;
use rust_sql_extractor::connectors::postgres_connector::PostgresConnector;
use rust_sql_extractor::extraction_advisor::{
    ExtractionAdvisor, ExtractionStrategy, WatermarkType,
};
use rust_sql_extractor::metadata_extractor::MetadataExtractor;
use rust_sql_extractor::types::CellValue;
use rust_sql_extractor::writers::{CsvWriter, JsonLinesWriter, Writer};
use std::str::FromStr;
use tokio::fs;
use tokio::sync::Mutex;

/// Serialize live DB tests that reset and mutate the shared `sales` schema.
static PG_TEST_LOCK: Mutex<()> = Mutex::const_new(());

fn postgres_conn_or_skip() -> Option<String> {
    let _ = dotenvy::dotenv();
    std::env::var("POSTGRES_CONN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

async fn exec_sql(connector: &PostgresConnector, sql: &str) -> Result<()> {
    let mut stream = connector.query_batches("exec_sql", sql, 100);
    while let Some(res) = stream.next().await {
        res?;
    }
    Ok(())
}

async fn reset_and_seed_sales_schema(connector: &PostgresConnector) -> Result<()> {
    let statements = [
        "DROP SCHEMA IF EXISTS sales CASCADE",
        "CREATE SCHEMA sales",
        "CREATE TYPE sales.order_status AS ENUM ('pending', 'paid', 'shipped')",
        r#"
        CREATE TABLE sales.customers (
            customer_id BIGSERIAL PRIMARY KEY,
            first_name VARCHAR(50) NOT NULL,
            last_name TEXT NOT NULL,
            is_active BOOLEAN NOT NULL,
            credit_limit NUMERIC(18, 4),
            avatar_hash BYTEA,
            external_id UUID NOT NULL,
            metadata JSONB,
            tags TEXT[],
            scores INTEGER[],
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
        "CREATE INDEX idx_customers_updated_at ON sales.customers (updated_at)",
        r#"
        INSERT INTO sales.customers (
            first_name, last_name, is_active, credit_limit, avatar_hash,
            external_id, metadata, tags, scores, updated_at
        ) VALUES
        (
            'Ada', 'Lovelace', TRUE, 12500.5000, E'\\xDEADBEEF',
            '11111111-1111-4111-8111-111111111111',
            '{"tier":"gold","verified":true}',
            ARRAY['vip', 'math'],
            ARRAY[10, 20, 30],
            TIMESTAMPTZ '2026-01-10 10:00:00.123456+00:00'
        ),
        (
            'Grace', 'Hopper', TRUE, 99999.1234, E'\\xCAFEBABE',
            '22222222-2222-4222-8222-222222222222',
            '{"tier":"platinum"}',
            ARRAY['compiler'],
            ARRAY[40, 50],
            TIMESTAMPTZ '2026-01-11 12:30:00.654321+00:00'
        )
        "#,
        r#"
        CREATE TABLE sales.orders (
            order_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            customer_id BIGINT NOT NULL REFERENCES sales.customers(customer_id),
            status sales.order_status NOT NULL,
            total_due NUMERIC(18, 4) NOT NULL,
            order_date DATE NOT NULL,
            created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL
        )
        "#,
        "CREATE INDEX idx_orders_cust_date ON sales.orders (customer_id ASC, created_at DESC)",
        r#"
        INSERT INTO sales.orders (customer_id, status, total_due, order_date, created_at) VALUES
        (1, 'paid', 250.7500, DATE '2026-02-01', TIMESTAMP '2026-02-01 09:15:30.125'),
        (2, 'shipped', 1024.0000, DATE '2026-02-02', TIMESTAMP '2026-02-02 14:45:00')
        "#,
        r#"
        CREATE TABLE sales.product_notes (
            note_id INT PRIMARY KEY,
            title TEXT NOT NULL,
            body TEXT
        )
        "#,
        r#"
        INSERT INTO sales.product_notes (note_id, title, body) VALUES
        (1, 'Widget A', 'Initial note for A'),
        (2, 'Widget B', 'Initial note for B')
        "#,
        r#"
        CREATE TABLE sales.empty_events (
            event_id BIGSERIAL PRIMARY KEY,
            payload BYTEA,
            amount NUMERIC(10, 2),
            is_processed BOOLEAN,
            created_at TIMESTAMPTZ
        )
        "#,
        "ANALYZE sales.customers",
        "ANALYZE sales.orders",
        "ANALYZE sales.product_notes",
        "ANALYZE sales.empty_events",
        "SELECT pg_stat_force_next_flush()",
    ];

    for sql in statements {
        exec_sql(connector, sql).await?;
    }
    Ok(())
}

#[tokio::test]
async fn test_postgres_metadata_extraction_e2e() -> Result<()> {
    let Some(conn_str) = postgres_conn_or_skip() else {
        return Ok(());
    };
    let _guard = PG_TEST_LOCK.lock().await;

    let connector = PostgresConnector::new(conn_str);
    assert_eq!(connector.dialect().name(), "postgres");
    assert_eq!(connector.dialect().default_schema(), "public");
    reset_and_seed_sales_schema(&connector).await?;

    let output_dir = common::create_test_output_dir("pg_e2e_metadata").await?;
    let extractor = MetadataExtractor::new(&connector);

    // 1. Database & schema metadata
    let db_file = output_dir.join("databases.jsonl");
    let mut db_writer = JsonLinesWriter::new(&db_file);
    extractor.extract_database_metadata(&mut db_writer).await?;
    let db_content = fs::read_to_string(&db_file).await?;
    assert!(db_content.contains("DatabaseName"));
    assert!(db_content.contains("sales"));
    assert!(!db_content.contains("pg_catalog"));

    // 2. Table metadata
    let tbl_file = output_dir.join("tables.jsonl");
    let mut tbl_writer = JsonLinesWriter::new(&tbl_file);
    extractor.extract_table_metadata(&mut tbl_writer).await?;
    let tbl_content = fs::read_to_string(&tbl_file).await?;
    assert!(tbl_content.contains("TABLE_SCHEMA"));
    assert!(tbl_content.contains("customers"));
    assert!(tbl_content.contains("orders"));
    assert!(!tbl_content.contains("pg_class"));

    // 3. Column metadata (including IS_PRIMARY_KEY & IS_IDENTITY)
    let col_file = output_dir.join("columns.jsonl");
    let mut col_writer = JsonLinesWriter::new(&col_file);
    extractor.extract_column_metadata(&mut col_writer).await?;
    let col_content = fs::read_to_string(&col_file).await?;
    assert!(col_content.contains("IS_PRIMARY_KEY"));
    assert!(col_content.contains("IS_IDENTITY"));

    let cust_cols = extractor.get_columns("sales", "customers").await?;
    let cid_col = cust_cols
        .iter()
        .find(|c| c.name == "customer_id")
        .expect("customer_id column");
    assert!(
        cid_col.is_identity,
        "BIGSERIAL column should report is_identity=true"
    );

    let order_cols = extractor.get_columns("sales", "orders").await?;
    let oid_col = order_cols
        .iter()
        .find(|c| c.name == "order_id")
        .expect("order_id column");
    assert!(
        oid_col.is_identity,
        "GENERATED ALWAYS AS IDENTITY should report is_identity=true"
    );

    // 4. Primary keys, Foreign keys, Indexes
    let pk_file = output_dir.join("primary_keys.jsonl");
    let mut pk_writer = JsonLinesWriter::new(&pk_file);
    extractor.extract_primary_keys(&mut pk_writer).await?;
    let pk_content = fs::read_to_string(&pk_file).await?;
    assert!(pk_content.contains("CONSTRAINT_NAME"));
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
    assert!(idx_content.contains("\"IS_DESCENDING\":true"));

    // 5. CDC and Change Tracking gracefully produce empty output without error
    let cdc_file = output_dir.join("cdc_status.jsonl");
    let mut cdc_writer = JsonLinesWriter::new(&cdc_file);
    extractor.extract_cdc_status(&mut cdc_writer).await?;
    assert_eq!(fs::read_to_string(&cdc_file).await?.trim(), "");

    let ct_file = output_dir.join("ct_status.jsonl");
    let mut ct_writer = JsonLinesWriter::new(&ct_file);
    extractor
        .extract_change_tracking_status(&mut ct_writer)
        .await?;
    assert_eq!(fs::read_to_string(&ct_file).await?.trim(), "");

    // 6. Row counts (wait briefly for pg_stat collector flush if needed)
    let mut counts = extractor.extract_table_row_counts().await?;
    if counts.get("sales.customers").copied().unwrap_or(0) == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        counts = extractor.extract_table_row_counts().await?;
    }
    assert_eq!(counts.get("sales.customers").copied(), Some(2));
    assert_eq!(
        extractor
            .extract_single_table_row_count("sales", "orders")
            .await?,
        Some(2)
    );

    // 7. Watermark detection
    let candidates = extractor
        .detect_watermark_columns("sales", "customers")
        .await?;
    assert!(!candidates.is_empty());
    assert_eq!(candidates[0].column_name, "updated_at");
    assert!(candidates[0].is_indexed);
    assert!(candidates[0].confidence >= 0.9);

    let all_wm = extractor.detect_all_watermark_columns().await?;
    assert_eq!(
        all_wm
            .get("sales.customers")
            .map(|c| c.column_name.as_str()),
        Some("updated_at")
    );

    Ok(())
}

#[tokio::test]
async fn test_postgres_advisor_and_catalog_refresh_e2e() -> Result<()> {
    let Some(conn_str) = postgres_conn_or_skip() else {
        return Ok(());
    };
    let _guard = PG_TEST_LOCK.lock().await;

    let connector = PostgresConnector::new(conn_str);
    reset_and_seed_sales_schema(&connector).await?;

    let advisor = ExtractionAdvisor::new(&connector);
    let advices = advisor.advise_all_tables().await?;

    let customers = advices
        .iter()
        .find(|a| a.schema == "sales" && a.table == "customers")
        .expect("sales.customers advice");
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
        .find(|a| a.schema == "sales" && a.table == "product_notes")
        .expect("sales.product_notes advice");
    assert_eq!(notes.primary_key_columns, vec!["note_id"]);
    assert_eq!(notes.strategy, ExtractionStrategy::FullExtract);

    // Persist and reload catalog
    let cat_dir = common::create_test_output_dir("pg_e2e_catalog").await?;
    let _ = fs::remove_dir_all(&cat_dir).await;
    fs::create_dir_all(&cat_dir).await?;

    let mut catalog = Catalog::new(&cat_dir);
    catalog.refresh(&connector).await?;
    catalog.save().await?;

    let reloaded = Catalog::load(&cat_dir).await?;
    assert!(reloaded.find("sales", "customers").is_some());
    assert!(reloaded.find("sales", "orders").is_some());
    assert!(reloaded.find("sales", "product_notes").is_some());
    assert!(reloaded.find("sales", "empty_events").is_some());

    Ok(())
}

#[tokio::test]
async fn test_postgres_rich_types_and_writers_e2e() -> Result<()> {
    let Some(conn_str) = postgres_conn_or_skip() else {
        return Ok(());
    };
    let _guard = PG_TEST_LOCK.lock().await;

    let connector = PostgresConnector::new(conn_str);
    reset_and_seed_sales_schema(&connector).await?;

    // Schema discovery
    let schema = connector.discover_schema("sales.customers").await?;
    assert!(schema.columns.iter().any(|c| c.name == "credit_limit"));
    assert!(schema.columns.iter().any(|c| c.name == "avatar_hash"));

    // Extract typed batches from customers and inspect CellValue fidelity
    let mut stream = connector.extract_table_batches("sales.customers", 10);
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
    assert_eq!(
        ada.get("external_id"),
        Some(&CellValue::Str(
            "11111111-1111-4111-8111-111111111111".to_string()
        ))
    );
    assert!(
        ada.get("metadata")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.contains("gold"))
    );
    assert_eq!(
        ada.get("tags"),
        Some(&CellValue::Str(r#"["vip","math"]"#.to_string()))
    );
    assert_eq!(
        ada.get("scores"),
        Some(&CellValue::Str("[10,20,30]".to_string()))
    );

    // Custom ENUM + DATE + TIMESTAMP on sales.orders
    let mut ord_stream = connector.extract_table_batches("sales.orders", 10);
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

    // Preview LIMIT query
    let preview_sql = connector.dialect().build_preview_query(
        "sales",
        "customers",
        Some(r#"WHERE "is_active" = TRUE"#),
        1,
    )?;
    let mut prev_stream = connector.query_batches("preview", &preview_sql, 10);
    let prev_batch = prev_stream
        .next()
        .await
        .transpose()?
        .expect("preview batch");
    assert_eq!(prev_batch.rows.len(), 1);

    // CSV & JSONL writers
    let out_dir = common::create_test_output_dir("pg_e2e_writers").await?;
    let csv_path = out_dir.join("customers.csv");
    let jsonl_path = out_dir.join("customers.jsonl");
    let mut csv_writer = CsvWriter::new(&csv_path);
    let mut jsonl_writer = JsonLinesWriter::new(&jsonl_path);
    csv_writer.write_batch(&batch).await?;
    jsonl_writer.write_batch(&batch).await?;
    csv_writer.finish().await?;
    jsonl_writer.finish().await?;

    let csv_text = fs::read_to_string(&csv_path).await?;
    assert!(csv_text.contains("Ada"));
    assert!(csv_text.contains("Grace"));
    let jsonl_text = fs::read_to_string(&jsonl_path).await?;
    assert_eq!(jsonl_text.lines().count(), 2);

    Ok(())
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn test_postgres_delta_e2e_watermark_filter_hash_and_empty() -> Result<()> {
    use deltalake::arrow::array::{Array, Int64Array};
    use deltalake::arrow::util::display::array_value_to_string;
    use deltalake::datafusion::prelude::SessionContext;
    use rust_sql_extractor::catalog::CatalogUpdate;
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};
    use rust_sql_extractor::types::StrategyState;
    use rust_sql_extractor::writers::delta_writer::path_to_url;

    let Some(conn_str) = postgres_conn_or_skip() else {
        return Ok(());
    };
    let _guard = PG_TEST_LOCK.lock().await;

    let connector = PostgresConnector::new(conn_str);
    reset_and_seed_sales_schema(&connector).await?;

    let root = common::create_test_output_dir("pg_e2e_delta").await?;
    let _ = fs::remove_dir_all(&root).await;
    fs::create_dir_all(&root).await?;

    let out_dir = root.join("output");
    let cat_dir = root.join("catalog");
    fs::create_dir_all(&out_dir).await?;
    fs::create_dir_all(&cat_dir).await?;

    let mut catalog = Catalog::new(&cat_dir);
    catalog.refresh(&connector).await?;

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

    // 1. Watermark incremental extraction on sales.customers
    let cust_entry = catalog.find("sales", "customers").unwrap().clone();
    let r1 = extractor.extract_from_catalog(&cust_entry, &opts).await?;
    assert_eq!(r1.rows_extracted, 2);
    assert!(matches!(
        r1.state.strategy_state,
        StrategyState::Watermark { .. }
    ));
    catalog.mark_extracted("sales", "customers", r1.state.strategy_state);

    let customers_delta = out_dir.join("sales").join("customers");
    assert_eq!(query_delta_count(&customers_delta).await?, 2);

    // Insert 1 new row with microsecond timestamp > Grace's updated_at
    exec_sql(
        &connector,
        r#"
        INSERT INTO sales.customers (
            first_name, last_name, is_active, credit_limit, avatar_hash,
            external_id, metadata, tags, scores, updated_at
        ) VALUES (
            'Alan', 'Turing', FALSE, 50000.0000, E'\\x01020304',
            '33333333-3333-4333-8333-333333333333',
            '{"tier":"silver"}',
            ARRAY['enigma'],
            ARRAY[99],
            TIMESTAMPTZ '2026-01-12 08:15:30.987654+00:00'
        )
        "#,
    )
    .await?;

    let cust_entry_2 = catalog.find("sales", "customers").unwrap().clone();
    let r2 = extractor.extract_from_catalog(&cust_entry_2, &opts).await?;
    assert_eq!(
        r2.rows_extracted, 1,
        "Incremental watermark run should extract only Alan Turing"
    );
    catalog.mark_extracted("sales", "customers", r2.state.strategy_state);
    assert_eq!(query_delta_count(&customers_delta).await?, 3);

    // Third run with no changes -> 0 rows
    let cust_entry_3 = catalog.find("sales", "customers").unwrap().clone();
    let r3 = extractor.extract_from_catalog(&cust_entry_3, &opts).await?;
    assert_eq!(r3.rows_extracted, 0);
    assert_eq!(query_delta_count(&customers_delta).await?, 3);

    // 2. Custom WHERE filter on sales.customers
    let filter_out = root.join("filtered_output");
    fs::create_dir_all(&filter_out).await?;
    let filter_extractor = DataExtractor::new(&connector, filter_out.to_string_lossy());
    catalog.update_entry(
        "sales",
        "customers",
        CatalogUpdate {
            custom_filter: Some(Some(
                r#"WHERE "is_active" = TRUE AND "credit_limit" > 20000"#.to_string(),
            )),
            ..Default::default()
        },
    );
    let filtered_entry = catalog.find("sales", "customers").unwrap().clone();
    let rf = filter_extractor
        .extract_from_catalog(&filtered_entry, &opts)
        .await?;
    assert_eq!(
        rf.rows_extracted, 1,
        "Filter should match only Grace Hopper"
    );
    assert_eq!(
        query_delta_count(&filter_out.join("sales").join("customers")).await?,
        1
    );

    // 3. Row Hashing merge/upsert on sales.product_notes
    catalog.update_entry(
        "sales",
        "product_notes",
        CatalogUpdate {
            use_hashing: Some(true),
            ..Default::default()
        },
    );
    let notes_entry = catalog.find("sales", "product_notes").unwrap().clone();
    let n1 = extractor.extract_from_catalog(&notes_entry, &opts).await?;
    assert_eq!(n1.rows_extracted, 2);

    let notes_delta = out_dir.join("sales").join("product_notes");
    assert_eq!(query_delta_count(&notes_delta).await?, 2);

    exec_sql(
        &connector,
        "UPDATE sales.product_notes SET body = 'Updated note for A' WHERE note_id = 1",
    )
    .await?;
    exec_sql(
        &connector,
        "INSERT INTO sales.product_notes (note_id, title, body) VALUES (3, 'Widget C', 'New note for C')",
    )
    .await?;

    let n2 = extractor.extract_from_catalog(&notes_entry, &opts).await?;
    assert_eq!(n2.rows_extracted, 3);
    assert_eq!(query_delta_count(&notes_delta).await?, 3);

    // Verify note_id = 1 body was updated in Delta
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
    let empty_entry = catalog.find("sales", "empty_events").unwrap().clone();
    let e1 = extractor.extract_from_catalog(&empty_entry, &opts).await?;
    assert_eq!(e1.rows_extracted, 0);
    let empty_delta = out_dir.join("sales").join("empty_events");
    assert_eq!(query_delta_count(&empty_delta).await?, 0);

    Ok(())
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn test_postgres_binary_copy_arrow_and_ctid_partitioned_delta_e2e() -> Result<()> {
    use deltalake::arrow::array::Int64Array;
    use deltalake::datafusion::prelude::SessionContext;
    use rust_sql_extractor::catalog::Catalog;
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};
    use rust_sql_extractor::writers::delta_writer::path_to_url;

    let Some(conn_str) = postgres_conn_or_skip() else {
        return Ok(());
    };
    let _guard = PG_TEST_LOCK.lock().await;

    let connector = PostgresConnector::new(conn_str);
    reset_and_seed_sales_schema(&connector).await?;

    // 1. Direct Arrow RecordBatch extraction via PGCOPY across all seeded types
    let mut arrow_stream = connector
        .extract_table_record_batches("sales.customers", 1)
        .expect("PostgresConnector supports native Arrow stream");
    let mut total_arrow_rows = 0usize;
    while let Some(rb) = arrow_stream.next().await {
        let batch = rb?;
        assert_eq!(batch.num_rows(), 1);
        total_arrow_rows += batch.num_rows();
    }
    assert_eq!(total_arrow_rows, 2);

    // 2. Empty table returns cleanly with 0 rows
    let mut empty_stream = connector
        .extract_table_record_batches("sales.empty_events", 100)
        .unwrap();
    let mut empty_rows = 0usize;
    while let Some(rb) = empty_stream.next().await {
        empty_rows += rb?.num_rows();
    }
    assert_eq!(empty_rows, 0);

    // 3. Seed multi-page heap table without integer PK and run p=4 ctid + binary COPY -> Delta
    exec_sql(
        &connector,
        r#"
        CREATE TABLE sales.ctid_events (
            event_uid UUID NOT NULL,
            payload TEXT NOT NULL
        )
        "#,
    )
    .await?;
    exec_sql(
        &connector,
        r#"
        INSERT INTO sales.ctid_events
        SELECT md5(g::text)::uuid, repeat('x', 200)
        FROM generate_series(1, 5000) AS g
        "#,
    )
    .await?;

    let root = common::create_test_output_dir("pg_ctid_bin_copy").await?;
    let _ = fs::remove_dir_all(&root).await;
    fs::create_dir_all(&root).await?;
    let out_dir = root.join("output");
    let cat_dir = root.join("catalog");

    let mut cat = Catalog::new(&cat_dir);
    cat.refresh(&connector).await?;
    let entry = cat.find("sales", "ctid_events").unwrap().clone();

    let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy());
    let res = extractor
        .extract_from_catalog(
            &entry,
            &ExtractionOptions {
                batch_size: 1_000,
                partitions: 4,
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(res.rows_extracted, 5_000);
    assert!(
        res.query.contains("ctid"),
        "Expected ctid partitioning summary in query, got: {}",
        res.query
    );

    let url = path_to_url(&out_dir.join("sales").join("ctid_events").to_string_lossy())?;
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
    assert_eq!(count, 5_000);

    Ok(())
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn test_postgres_infinite_dates_do_not_abort_arrow_extraction() -> Result<()> {
    use deltalake::arrow::array::{Array, StringArray};

    let Some(conn_str) = postgres_conn_or_skip() else {
        return Ok(());
    };
    let _guard = PG_TEST_LOCK.lock().await;

    let connector = PostgresConnector::new(conn_str);
    reset_and_seed_sales_schema(&connector).await?;
    exec_sql(
        &connector,
        "CREATE TABLE sales.prices (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, tz TIMESTAMPTZ)",
    )
    .await?;
    exec_sql(
        &connector,
        r#"
        INSERT INTO sales.prices VALUES
        (1, '2026-01-01', '2026-01-01 10:00:00', '2026-01-01 10:00:00+00'),
        (2, 'infinity', 'infinity', 'infinity'),
        (3, '-infinity', '-infinity', '-infinity')
        "#,
    )
    .await?;

    let mut stream = connector
        .extract_table_record_batches("sales.prices", 10)
        .expect("PostgresConnector supports native Arrow stream");
    let batch = stream.next().await.transpose()?.expect("prices batch");
    assert_eq!(batch.num_rows(), 3);
    for (name, first) in [
        ("d", "2026-01-01"),
        ("ts", "2026-01-01T10:00:00"),
        ("tz", "2026-01-01T10:00:00+00:00"),
    ] {
        let col = batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .expect("string column");
        assert_eq!(col.value(0), first);
        assert!(col.is_null(1), "{name}: infinity should be NULL");
        assert!(col.is_null(2), "{name}: -infinity should be NULL");
    }

    Ok(())
}
