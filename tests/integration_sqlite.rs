//! Self-contained end-to-end integration tests for the SQLite connector,
//! metadata extractor, extraction advisor, writers, and Delta Lake workflows.
//!
//! Runs automatically against temporary local SQLite databases with no external
//! service required.

#![cfg(feature = "sqlite")]

mod common;

use anyhow::Result;
use futures::StreamExt;
use rust_sql_extractor::catalog::Catalog;
use rust_sql_extractor::connectors::Connector;
use rust_sql_extractor::connectors::sqlite_connector::SqliteConnector;
use rust_sql_extractor::extraction_advisor::{
    ExtractionAdvisor, ExtractionStrategy, WatermarkType,
};
use rust_sql_extractor::metadata_extractor::MetadataExtractor;
use rust_sql_extractor::types::CellValue;
use rust_sql_extractor::writers::{CsvWriter, JsonLinesWriter, Writer};
use std::path::PathBuf;
use tokio::fs;

async fn exec_sql(connector: &SqliteConnector, sql: &str) -> Result<()> {
    let mut stream = connector.query_batches("exec_sql", sql, 100);
    while let Some(res) = stream.next().await {
        res?;
    }
    Ok(())
}

async fn setup_sqlite_db(name: &str) -> Result<(PathBuf, SqliteConnector)> {
    let dir = common::create_test_output_dir(name).await?;
    let _ = fs::remove_dir_all(&dir).await;
    fs::create_dir_all(&dir).await?;
    let db_path = dir.join("test.sqlite");
    let conn_str = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let connector = SqliteConnector::new(conn_str);

    let statements = [
        "PRAGMA foreign_keys = ON",
        r#"
        CREATE TABLE customers (
            customer_id INTEGER PRIMARY KEY AUTOINCREMENT,
            first_name TEXT NOT NULL,
            last_name TEXT NOT NULL,
            is_active INTEGER NOT NULL,
            credit_limit REAL,
            avatar_hash BLOB,
            updated_at DATETIME NOT NULL
        )
        "#,
        "CREATE INDEX idx_customers_updated_at ON customers (updated_at)",
        r#"
        INSERT INTO customers (
            customer_id, first_name, last_name, is_active, credit_limit, avatar_hash, updated_at
        ) VALUES
        (1, 'Ada', 'Lovelace', 1, 12500.5, X'DEADBEEF', '2026-01-10T10:00:00.123000Z'),
        (2, 'Grace', 'Hopper', 1, 99999.25, X'CAFEBABE', '2026-01-11T12:30:00.654000Z')
        "#,
        r#"
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY AUTOINCREMENT,
            customer_id INTEGER NOT NULL REFERENCES customers(customer_id),
            total_due REAL NOT NULL,
            order_date DATE NOT NULL
        )
        "#,
        "CREATE INDEX idx_orders_customer ON orders (customer_id)",
        r#"
        INSERT INTO orders (order_id, customer_id, total_due, order_date) VALUES
        (1, 1, 250.75, '2026-02-01'),
        (2, 2, 1024.0, '2026-02-02')
        "#,
        r#"
        CREATE TABLE product_notes (
            note_id INTEGER PRIMARY KEY,
            title TEXT NOT NULL,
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
            event_id INTEGER PRIMARY KEY AUTOINCREMENT,
            payload BLOB,
            amount REAL,
            is_processed BOOLEAN,
            created_at DATETIME
        )
        "#,
    ];

    for sql in statements {
        exec_sql(&connector, sql).await?;
    }

    Ok((dir, connector))
}

#[tokio::test]
async fn test_sqlite_metadata_extraction_e2e() -> Result<()> {
    let (dir, connector) = setup_sqlite_db("sqlite_e2e_metadata").await?;
    assert_eq!(connector.dialect().name(), "sqlite");
    assert_eq!(connector.dialect().default_schema(), "main");

    let extractor = MetadataExtractor::new(&connector);

    let db_file = dir.join("databases.jsonl");
    let mut db_writer = JsonLinesWriter::new(&db_file);
    extractor.extract_database_metadata(&mut db_writer).await?;
    let db_content = fs::read_to_string(&db_file).await?;
    assert!(db_content.contains("DatabaseName"));
    assert!(db_content.contains("main"));

    let tbl_file = dir.join("tables.jsonl");
    let mut tbl_writer = JsonLinesWriter::new(&tbl_file);
    extractor.extract_table_metadata(&mut tbl_writer).await?;
    let tbl_content = fs::read_to_string(&tbl_file).await?;
    assert!(tbl_content.contains("customers"));
    assert!(tbl_content.contains("orders"));
    assert!(!tbl_content.contains("sqlite_sequence"));

    let col_file = dir.join("columns.jsonl");
    let mut col_writer = JsonLinesWriter::new(&col_file);
    extractor.extract_column_metadata(&mut col_writer).await?;
    let col_content = fs::read_to_string(&col_file).await?;
    assert!(col_content.contains("IS_PRIMARY_KEY"));
    assert!(col_content.contains("IS_IDENTITY"));

    let cust_cols = extractor.get_columns("main", "customers").await?;
    let cid = cust_cols
        .iter()
        .find(|c| c.name == "customer_id")
        .expect("customer_id");
    assert!(cid.is_identity);

    let pk_file = dir.join("primary_keys.jsonl");
    let mut pk_writer = JsonLinesWriter::new(&pk_file);
    extractor.extract_primary_keys(&mut pk_writer).await?;
    let pk_content = fs::read_to_string(&pk_file).await?;
    assert!(pk_content.contains("customer_id"));

    let fk_file = dir.join("foreign_keys.jsonl");
    let mut fk_writer = JsonLinesWriter::new(&fk_file);
    extractor.extract_foreign_keys(&mut fk_writer).await?;
    let fk_content = fs::read_to_string(&fk_file).await?;
    assert!(fk_content.contains("REFERENCED_TABLE"));
    assert!(fk_content.contains("customers"));

    let idx_file = dir.join("indexes.jsonl");
    let mut idx_writer = JsonLinesWriter::new(&idx_file);
    extractor.extract_indexes(&mut idx_writer).await?;
    let idx_content = fs::read_to_string(&idx_file).await?;
    assert!(idx_content.contains("idx_customers_updated_at"));
    assert!(idx_content.contains("idx_orders_customer"));

    let cdc_file = dir.join("cdc.jsonl");
    let mut cdc_writer = JsonLinesWriter::new(&cdc_file);
    extractor.extract_cdc_status(&mut cdc_writer).await?;
    assert_eq!(fs::read_to_string(&cdc_file).await?.trim(), "");

    let ct_file = dir.join("ct.jsonl");
    let mut ct_writer = JsonLinesWriter::new(&ct_file);
    extractor
        .extract_change_tracking_status(&mut ct_writer)
        .await?;
    assert_eq!(fs::read_to_string(&ct_file).await?.trim(), "");

    let candidates = extractor
        .detect_watermark_columns("main", "customers")
        .await?;
    assert!(!candidates.is_empty());
    assert_eq!(candidates[0].column_name, "updated_at");
    assert!(candidates[0].is_indexed);

    let _ = fs::remove_dir_all(&dir).await;
    Ok(())
}

#[tokio::test]
async fn test_sqlite_advisor_and_catalog_refresh_e2e() -> Result<()> {
    let (dir, connector) = setup_sqlite_db("sqlite_e2e_advisor").await?;

    let advisor = ExtractionAdvisor::new(&connector);
    let advices = advisor.advise_all_tables().await?;

    let customers = advices
        .iter()
        .find(|a| a.schema == "main" && a.table == "customers")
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
        .find(|a| a.schema == "main" && a.table == "product_notes")
        .expect("product_notes advice");
    assert_eq!(notes.primary_key_columns, vec!["note_id"]);
    assert_eq!(notes.strategy, ExtractionStrategy::FullExtract);

    let cat_dir = dir.join("catalog");
    fs::create_dir_all(&cat_dir).await?;
    let mut catalog = Catalog::new(&cat_dir);
    catalog.refresh(&connector).await?;
    catalog.save().await?;

    let reloaded = Catalog::load(&cat_dir).await?;
    assert!(reloaded.find("main", "customers").is_some());
    assert!(reloaded.find("main", "orders").is_some());
    assert!(reloaded.find("main", "product_notes").is_some());
    assert!(reloaded.find("main", "empty_events").is_some());

    let _ = fs::remove_dir_all(&dir).await;
    Ok(())
}

#[tokio::test]
async fn test_sqlite_rich_types_and_writers_e2e() -> Result<()> {
    let (dir, connector) = setup_sqlite_db("sqlite_e2e_writers").await?;

    let schema = connector.discover_schema("main.customers").await?;
    assert!(schema.columns.iter().any(|c| c.name == "credit_limit"));
    assert!(schema.columns.iter().any(|c| c.name == "avatar_hash"));

    let mut stream = connector.extract_table_batches("main.customers", 10);
    let batch = stream.next().await.transpose()?.expect("customers batch");
    assert_eq!(batch.rows.len(), 2);

    let ada = batch
        .rows
        .iter()
        .find(|r| r.get("first_name") == Some(&CellValue::Str("Ada".to_string())))
        .expect("Ada row");
    assert_eq!(ada.get("customer_id"), Some(&CellValue::Int64(1)));
    assert_eq!(ada.get("credit_limit"), Some(&CellValue::Float64(12500.5)));
    assert_eq!(
        ada.get("avatar_hash"),
        Some(&CellValue::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]))
    );

    let preview_sql = connector.dialect().build_preview_query(
        "main",
        "customers",
        Some(r#"WHERE "is_active" = 1"#),
        1,
    )?;
    let mut prev_stream = connector.query_batches("preview", &preview_sql, 10);
    let prev_batch = prev_stream.next().await.transpose()?.expect("preview");
    assert_eq!(prev_batch.rows.len(), 1);

    let csv_path = dir.join("customers.csv");
    let jsonl_path = dir.join("customers.jsonl");
    let mut csv_writer = CsvWriter::new(&csv_path);
    let mut jsonl_writer = JsonLinesWriter::new(&jsonl_path);
    csv_writer.write_batch(&batch).await?;
    jsonl_writer.write_batch(&batch).await?;
    csv_writer.finish().await?;
    jsonl_writer.finish().await?;

    assert!(fs::read_to_string(&csv_path).await?.contains("Ada"));
    assert_eq!(fs::read_to_string(&jsonl_path).await?.lines().count(), 2);

    let _ = fs::remove_dir_all(&dir).await;
    Ok(())
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn test_sqlite_delta_e2e_watermark_filter_hash_and_empty() -> Result<()> {
    use deltalake::arrow::array::{Array, Int64Array};
    use deltalake::arrow::util::display::array_value_to_string;
    use deltalake::datafusion::prelude::SessionContext;
    use rust_sql_extractor::catalog::CatalogUpdate;
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};
    use rust_sql_extractor::types::StrategyState;
    use rust_sql_extractor::writers::delta_writer::path_to_url;

    let (dir, connector) = setup_sqlite_db("sqlite_e2e_delta").await?;
    let out_dir = dir.join("output");
    let cat_dir = dir.join("catalog");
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

    // 1. Watermark incremental extraction on main.customers
    let cust_entry = catalog.find("main", "customers").unwrap().clone();
    let r1 = extractor.extract_from_catalog(&cust_entry, &opts).await?;
    assert_eq!(r1.rows_extracted, 2);
    assert!(matches!(
        r1.state.strategy_state,
        StrategyState::Watermark { .. }
    ));
    catalog.mark_extracted("main", "customers", r1.state.strategy_state);

    let customers_delta = out_dir.join("main").join("customers");
    assert_eq!(query_delta_count(&customers_delta).await?, 2);

    exec_sql(
        &connector,
        r#"
        INSERT INTO customers (
            customer_id, first_name, last_name, is_active, credit_limit, avatar_hash, updated_at
        ) VALUES (
            3, 'Alan', 'Turing', 0, 50000.0, X'01020304', '2026-01-12T08:15:30.987000Z'
        )
        "#,
    )
    .await?;

    let cust_entry_2 = catalog.find("main", "customers").unwrap().clone();
    let r2 = extractor.extract_from_catalog(&cust_entry_2, &opts).await?;
    assert_eq!(r2.rows_extracted, 1);
    catalog.mark_extracted("main", "customers", r2.state.strategy_state);
    assert_eq!(query_delta_count(&customers_delta).await?, 3);

    let cust_entry_3 = catalog.find("main", "customers").unwrap().clone();
    let r3 = extractor.extract_from_catalog(&cust_entry_3, &opts).await?;
    assert_eq!(r3.rows_extracted, 0);
    assert_eq!(query_delta_count(&customers_delta).await?, 3);

    // 2. Custom WHERE filter on main.customers
    let filter_out = dir.join("filtered_output");
    fs::create_dir_all(&filter_out).await?;
    let filter_extractor = DataExtractor::new(&connector, filter_out.to_string_lossy());
    catalog.update_entry(
        "main",
        "customers",
        CatalogUpdate {
            custom_filter: Some(Some(
                r#"WHERE "is_active" = 1 AND "credit_limit" > 20000"#.to_string(),
            )),
            ..Default::default()
        },
    );
    let filtered_entry = catalog.find("main", "customers").unwrap().clone();
    let rf = filter_extractor
        .extract_from_catalog(&filtered_entry, &opts)
        .await?;
    assert_eq!(rf.rows_extracted, 1);
    assert_eq!(
        query_delta_count(&filter_out.join("main").join("customers")).await?,
        1
    );

    // 3. Row Hashing merge/upsert on main.product_notes
    catalog.update_entry(
        "main",
        "product_notes",
        CatalogUpdate {
            use_hashing: Some(true),
            ..Default::default()
        },
    );
    let notes_entry = catalog.find("main", "product_notes").unwrap().clone();
    let n1 = extractor.extract_from_catalog(&notes_entry, &opts).await?;
    assert_eq!(n1.rows_extracted, 2);

    let notes_delta = out_dir.join("main").join("product_notes");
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
    let empty_entry = catalog.find("main", "empty_events").unwrap().clone();
    let e1 = extractor.extract_from_catalog(&empty_entry, &opts).await?;
    assert_eq!(e1.rows_extracted, 0);
    assert_eq!(
        query_delta_count(&out_dir.join("main").join("empty_events")).await?,
        0
    );

    let _ = fs::remove_dir_all(&dir).await;
    Ok(())
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn test_sqlite_partitioned_full_extract_e2e() -> Result<()> {
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};

    let (dir, connector) = setup_sqlite_db("sqlite_e2e_partitioned").await?;

    for id in 3..=100_i64 {
        let sql = format!(
            "INSERT INTO product_notes (note_id, title, body) VALUES ({}, 'Title {}', 'Body {}')",
            id, id, id
        );
        exec_sql(&connector, &sql).await?;
    }

    let advisor = ExtractionAdvisor::new(&connector);
    let mut advice = advisor.advise_table("main", "product_notes").await?;
    advice.strategy = ExtractionStrategy::FullExtract;

    let out_dir = dir.join("delta_partitioned");
    let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy());
    let opts = ExtractionOptions {
        batch_size: 10,
        partitions: 4,
        ..ExtractionOptions::default()
    };

    let result = extractor.extract_table(&advice, None, &opts).await?;
    assert_eq!(result.rows_extracted, 100);
    assert!(
        result.query.contains("partitioned across"),
        "Expected partitioned extraction summary query, got: {}",
        result.query
    );

    let table_path = out_dir.join("main").join("product_notes");
    let url =
        rust_sql_extractor::writers::delta_writer::path_to_url(&table_path.to_string_lossy())?;
    let table = deltalake::open_table(url).await?;
    let ctx = deltalake::datafusion::prelude::SessionContext::new();
    table.update_datafusion_session(&ctx.state())?;
    ctx.register_table("t", table.table_provider().await?)?;
    let df = ctx
        .sql("SELECT COUNT(*), MIN(note_id), MAX(note_id) FROM t")
        .await?;
    let batches = df.collect().await?;
    let cnt = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<deltalake::arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(cnt, 100);

    let _ = fs::remove_dir_all(&dir).await;
    Ok(())
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn test_sqlite_hash_diff_merge_incremental_e2e() -> Result<()> {
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};

    let (dir, connector) = setup_sqlite_db("sqlite_e2e_hash_diff").await?;
    let advisor = ExtractionAdvisor::new(&connector);
    let mut advice = advisor.advise_table("main", "product_notes").await?;
    advice.strategy = ExtractionStrategy::FullExtract;
    advice.use_hashing = true;

    let out_dir = dir.join("delta_hash_diff");
    let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy());
    let opts = ExtractionOptions {
        batch_size: 100,
        track_deletes: true,
        ..ExtractionOptions::default()
    };

    // Run 1: Initial baseline (2 rows)
    let r1 = extractor.extract_table(&advice, None, &opts).await?;
    assert_eq!(r1.rows_extracted, 2);

    // Mutate SQLite: update row 1, delete row 2, insert row 3
    exec_sql(
        &connector,
        "UPDATE product_notes SET body = 'Updated A' WHERE note_id = 1",
    )
    .await?;
    exec_sql(&connector, "DELETE FROM product_notes WHERE note_id = 2").await?;
    exec_sql(
        &connector,
        "INSERT INTO product_notes (note_id, title, body) VALUES (3, 'Widget C', 'New C')",
    )
    .await?;

    // Run 2: Incremental hash-diff merge
    let r2 = extractor
        .extract_table(&advice, Some(r1.state), &opts)
        .await?;
    assert_eq!(r2.rows_extracted, 2);

    let table_path = out_dir.join("main").join("product_notes");
    let url =
        rust_sql_extractor::writers::delta_writer::path_to_url(&table_path.to_string_lossy())?;
    let table = deltalake::open_table(url).await?;
    let ctx = deltalake::datafusion::prelude::SessionContext::new();
    table.update_datafusion_session(&ctx.state())?;
    ctx.register_table("t", table.table_provider().await?)?;

    let df = ctx
        .sql("SELECT note_id, body FROM t ORDER BY note_id")
        .await?;
    let batches = df.collect().await?;
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<deltalake::arrow::array::Int64Array>()
        .unwrap();
    let body0 = deltalake::arrow::util::display::array_value_to_string(batches[0].column(1), 0)?;
    let body1 = deltalake::arrow::util::display::array_value_to_string(batches[0].column(1), 1)?;

    assert_eq!(ids.len(), 2);
    assert_eq!(ids.value(0), 1);
    assert_eq!(body0, "Updated A");
    assert_eq!(ids.value(1), 3);
    assert_eq!(body1, "New C");

    let _ = fs::remove_dir_all(&dir).await;
    Ok(())
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn test_sqlite_all_storage_classes_edge_cases_and_mixed_affinity_delta_e2e() -> Result<()> {
    use deltalake::arrow::array::Int64Array;
    use deltalake::arrow::datatypes::DataType;
    use deltalake::datafusion::prelude::SessionContext;
    use rust_sql_extractor::data_extractor::{DataExtractor, ExtractionOptions};
    use rust_sql_extractor::writers::delta_writer::path_to_url;

    let dir = common::create_test_output_dir("sqlite_e2e_all_types").await?;
    let _ = fs::remove_dir_all(&dir).await;
    fs::create_dir_all(&dir).await?;
    let db_path = dir.join("all_types.sqlite");
    let conn_str = format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/"));
    let connector = SqliteConnector::new(conn_str);

    exec_sql(
        &connector,
        r#"
        CREATE TABLE all_types_matrix (
            id INTEGER PRIMARY KEY,
            c_int INTEGER,
            c_real REAL,
            c_text TEXT,
            c_blob BLOB,
            c_mixed ANY
        )
        "#,
    )
    .await?;

    exec_sql(
        &connector,
        &format!(
            r#"
            INSERT INTO all_types_matrix (id, c_int, c_real, c_text, c_blob, c_mixed) VALUES
            (1, {}, -12345.625, 'Café 🚀 日本語', X'000102FF', 42),
            (2, {}, 9e999, '', X'', 2.5),
            (3, 0, -9e999, 'plain', X'CAFE', 'hello'),
            (4, NULL, NULL, NULL, NULL, X'ABCD'),
            (5, 1, 0.0, 'last', X'01', NULL)
            "#,
            i64::MAX,
            i64::MIN
        ),
    )
    .await?;

    let mut stream = connector.query_batches(
        "main.all_types_matrix",
        "SELECT * FROM all_types_matrix ORDER BY id",
        10,
    );
    let batch = stream.next().await.transpose()?.expect("all_types batch");
    assert_eq!(batch.rows.len(), 5);

    assert_eq!(
        batch.rows[0].get("c_int"),
        Some(&CellValue::Int64(i64::MAX))
    );
    assert_eq!(
        batch.rows[0].get("c_real"),
        Some(&CellValue::Float64(-12345.625))
    );
    assert_eq!(
        batch.rows[0].get("c_text"),
        Some(&CellValue::Str("Café 🚀 日本語".into()))
    );
    assert_eq!(
        batch.rows[0].get("c_blob"),
        Some(&CellValue::Bytes(vec![0x00, 0x01, 0x02, 0xFF]))
    );
    assert_eq!(batch.rows[0].get("c_mixed"), Some(&CellValue::Int64(42)));

    assert_eq!(
        batch.rows[1].get("c_int"),
        Some(&CellValue::Int64(i64::MIN))
    );
    assert!(matches!(
        batch.rows[1].get("c_real"),
        Some(CellValue::Float64(f)) if f.is_infinite() && f.is_sign_positive()
    ));
    assert_eq!(
        batch.rows[1].get("c_text"),
        Some(&CellValue::Str("".into()))
    );
    assert_eq!(batch.rows[1].get("c_blob"), Some(&CellValue::Bytes(vec![])));
    assert_eq!(batch.rows[1].get("c_mixed"), Some(&CellValue::Float64(2.5)));

    assert_eq!(batch.rows[2].get("c_int"), Some(&CellValue::Int64(0)));
    assert!(matches!(
        batch.rows[2].get("c_real"),
        Some(CellValue::Float64(f)) if f.is_infinite() && f.is_sign_negative()
    ));
    assert_eq!(
        batch.rows[2].get("c_mixed"),
        Some(&CellValue::Str("hello".into()))
    );

    for col in ["c_int", "c_real", "c_text", "c_blob"] {
        assert_eq!(batch.rows[3].get(col), Some(&CellValue::Null));
    }
    assert_eq!(
        batch.rows[3].get("c_mixed"),
        Some(&CellValue::Bytes(vec![0xAB, 0xCD]))
    );
    assert_eq!(batch.rows[4].get("c_mixed"), Some(&CellValue::Null));

    // Write to Delta Lake and confirm mixed-affinity column widens cleanly to Utf8.
    let out_dir = dir.join("output");
    let cat_dir = dir.join("catalog");
    fs::create_dir_all(&out_dir).await?;
    fs::create_dir_all(&cat_dir).await?;
    let mut cat = Catalog::new(&cat_dir);
    cat.refresh(&connector).await?;
    let entry = cat.find("main", "all_types_matrix").unwrap().clone();

    let extractor = DataExtractor::new(&connector, out_dir.to_string_lossy());
    let res = extractor
        .extract_from_catalog(
            &entry,
            &ExtractionOptions {
                batch_size: 10,
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(res.rows_extracted, 5);

    let url = path_to_url(
        &out_dir
            .join("main")
            .join("all_types_matrix")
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
    assert_eq!(count, 5);

    let mixed_batches = ctx
        .sql("SELECT c_mixed FROM t ORDER BY id")
        .await?
        .collect()
        .await?;
    assert!(matches!(
        mixed_batches[0].schema().field(0).data_type(),
        DataType::Utf8 | DataType::Utf8View
    ));

    let _ = fs::remove_dir_all(&dir).await;
    Ok(())
}
