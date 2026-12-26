pub mod dialect;
pub mod mssql_dialect;
pub mod mysql_dialect;
pub mod oracle_dialect;
pub mod postgres_dialect;
pub mod sqlite_dialect;

pub use crate::filter::{compile_datafusion_filter, validate_custom_filter};
pub use dialect::SqlDialect;
pub use mssql_dialect::{
    MSSQL_DIALECT, MssqlDialect, build_ct_select_and_join, format_watermark_literal,
    quote_identifier_segment, quote_table_identifier, validate_capture_instance, validate_lsn,
};
pub use mysql_dialect::{
    MYSQL_DIALECT, MysqlDialect, mysql_format_watermark_literal, mysql_quote_identifier_segment,
    mysql_quote_table_identifier,
};
pub use oracle_dialect::{
    ORACLE_DIALECT, OracleDialect, oracle_format_watermark_literal,
    oracle_quote_identifier_segment, oracle_quote_table_identifier,
};
pub use postgres_dialect::{
    POSTGRES_DIALECT, PostgresDialect, pg_format_watermark_literal, pg_quote_identifier_segment,
    pg_quote_table_identifier,
};
pub use sqlite_dialect::{
    SQLITE_DIALECT, SqliteDialect, sqlite_format_watermark_literal,
    sqlite_quote_identifier_segment, sqlite_quote_table_identifier,
};

use crate::types::{ExtractedBatch, TableSchema};
use anyhow::Result;
use async_trait::async_trait;
use futures::stream::BoxStream;

/// Connector trait: abstract over different database engines.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait Connector: Send + Sync {
    /// SQL dialect used by this database connector.
    fn dialect(&self) -> &dyn SqlDialect {
        &mssql_dialect::MSSQL_DIALECT
    }

    /// Discover the schema for a given table or view.
    async fn discover_schema(&self, table: &str) -> Result<TableSchema>;

    /// Extract rows in batches for the provided table.
    fn extract_table_batches(
        &self,
        table: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>>;

    /// Execute a raw query and extract rows in batches.
    fn query_batches(
        &self,
        table_name: &str,
        query: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>>;

    /// Whether this connector natively streams Apache Arrow `RecordBatch`es.
    #[cfg(any(feature = "delta", feature = "adbc"))]
    fn supports_arrow_stream(&self) -> bool {
        false
    }

    /// Execute a raw query and stream native Apache Arrow `RecordBatch`es.
    /// Returns `None` if this connector does not support native Arrow streaming.
    #[cfg(any(feature = "delta", feature = "adbc"))]
    fn query_record_batches(
        &self,
        _table_name: &str,
        _query: &str,
        _batch_size: usize,
    ) -> Option<BoxStream<'static, Result<arrow_array::RecordBatch>>> {
        None
    }

    /// Extract rows for a table as a native Apache Arrow `RecordBatch` stream.
    /// Returns `None` if this connector does not support native Arrow streaming.
    #[cfg(any(feature = "delta", feature = "adbc"))]
    fn extract_table_record_batches(
        &self,
        table: &str,
        batch_size: usize,
    ) -> Option<BoxStream<'static, Result<arrow_array::RecordBatch>>> {
        use futures::StreamExt;

        if !self.supports_arrow_stream() {
            return None;
        }
        match self.dialect().quote_table_identifier(table) {
            Ok(quoted) => {
                let query = format!("SELECT * FROM {}", quoted);
                self.query_record_batches(table, &query, batch_size)
            }
            Err(e) => Some(futures::stream::once(async move { Err(e) }).boxed()),
        }
    }
}

pub mod mock {
    use super::*;
    use crate::types::{CellValue, ColumnSchema, ExtractionMetadata, TypedRow};
    use chrono::Utc;
    use std::sync::Arc;

    /// A lightweight mock MSSQL connector used for early development and tests.
    pub struct MockMssqlConnector {
        pub source_id: String,
    }

    impl MockMssqlConnector {
        pub fn new(source_id: impl Into<String>) -> Self {
            Self {
                source_id: source_id.into(),
            }
        }
    }

    #[async_trait]
    impl Connector for MockMssqlConnector {
        fn dialect(&self) -> &dyn SqlDialect {
            &mssql_dialect::MSSQL_DIALECT
        }

        async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
            // Return a fixed schema for tests
            Ok(TableSchema {
                name: table.to_string(),
                columns: vec![
                    ColumnSchema {
                        name: "id".to_string(),
                        sql_type: "int".to_string(),
                        nullable: false,
                    },
                    ColumnSchema {
                        name: "name".to_string(),
                        sql_type: "nvarchar".to_string(),
                        nullable: true,
                    },
                ],
            })
        }

        fn extract_table_batches(
            &self,
            table: &str,
            batch_size: usize,
        ) -> BoxStream<'static, Result<ExtractedBatch>> {
            use futures::stream::{self, StreamExt};

            let table = table.to_string();
            let source_id = self.source_id.clone();

            // Create a single batch with sample rows for the initial milestone
            let metadata = ExtractionMetadata {
                source: source_id,
                started_at: Utc::now(),
                finished_at: None,
                batch_id: "mock-batch-1".to_string(),
            };

            let cols: Arc<[String]> = Arc::from(["id".to_string(), "name".to_string()]);
            let mut rows = Vec::new();
            for i in 0..(batch_size.min(3)) {
                rows.push(TypedRow::new(
                    cols.clone(),
                    vec![
                        CellValue::Int64(i as i64),
                        CellValue::Str(format!("name-{}", i)),
                    ],
                ));
            }

            let batch = ExtractedBatch::new(table, rows, metadata);
            stream::once(async move { Ok(batch) }).boxed()
        }

        fn query_batches(
            &self,
            table_name: &str,
            _query: &str,
            batch_size: usize,
        ) -> BoxStream<'static, Result<ExtractedBatch>> {
            // Re-use extract_table_batches for the mock
            self.extract_table_batches(table_name, batch_size)
        }
    }
}

#[cfg(any(feature = "delta", feature = "adbc"))]
pub const ARROW_DECIMAL_PRECISION: u8 = 38;
#[cfg(any(feature = "delta", feature = "adbc"))]
pub const ARROW_DECIMAL_SCALE: i8 = 10;

/// Scale a `rust_decimal::Decimal` into an `i128` at fixed scale [`ARROW_DECIMAL_SCALE`] (10).
#[cfg(any(feature = "delta", feature = "adbc"))]
pub fn scale_decimal_to_i128(d: rust_decimal::Decimal) -> Result<i128> {
    let scale_u32 = u32::try_from(ARROW_DECIMAL_SCALE).map_err(|_| {
        anyhow::anyhow!("Negative Decimal scale {} unsupported", ARROW_DECIMAL_SCALE)
    })?;
    let rounded = d.round_dp(scale_u32);
    let diff = scale_u32.saturating_sub(rounded.scale());
    let factor = 10_i128
        .checked_pow(diff)
        .ok_or_else(|| anyhow::anyhow!("Decimal scale factor overflow for {}", d))?;
    rounded
        .mantissa()
        .checked_mul(factor)
        .ok_or_else(|| anyhow::anyhow!("Decimal128 overflow for {}", d))
}

#[cfg(feature = "mssql")]
pub mod tiberius_connector;

#[cfg(all(feature = "mssql", any(feature = "delta", feature = "adbc")))]
pub mod tiberius_arrow;

#[cfg(feature = "postgres")]
pub mod postgres_connector;

#[cfg(all(feature = "postgres", any(feature = "delta", feature = "adbc")))]
pub mod postgres_arrow;

#[cfg(feature = "mysql")]
pub mod mysql_connector;

#[cfg(feature = "sqlite")]
pub mod sqlite_connector;

#[cfg(feature = "oracle")]
pub mod oracle_connector;

#[cfg(all(feature = "oracle", any(feature = "delta", feature = "adbc")))]
pub mod oracle_arrow;

#[cfg(feature = "adbc")]
pub mod adbc_connector;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_quote_identifier_segment() {
        assert_eq!(quote_identifier_segment("id").unwrap(), "[id]");
        assert_eq!(quote_identifier_segment("[col]").unwrap(), "[col]");
        assert_eq!(quote_identifier_segment("col]name").unwrap(), "[col]]name]");
        assert!(quote_identifier_segment("").is_err());
        assert!(quote_identifier_segment("col; DROP TABLE x").is_err());
        assert!(quote_identifier_segment("col -- comment").is_err());
        assert!(quote_identifier_segment("col /* comment */").is_err());
        assert!(quote_identifier_segment("col\0").is_err());
    }

    #[test]
    fn test_quote_table_identifier() {
        assert_eq!(
            quote_table_identifier("SalesLT.SalesOrderHeader").unwrap(),
            "[SalesLT].[SalesOrderHeader]"
        );
        assert_eq!(quote_table_identifier("dbo").unwrap(), "[dbo]");
        assert!(quote_table_identifier("dbo.Users; DROP TABLE Users--").is_err());
        assert!(quote_table_identifier("").is_err());
    }

    #[test]
    fn test_validate_capture_instance() {
        assert!(validate_capture_instance("dbo_table").is_ok());
        assert!(validate_capture_instance("cdc-instance_1").is_ok());
        assert!(validate_capture_instance("").is_err());
        assert!(validate_capture_instance("dbo table").is_err());
        assert!(validate_capture_instance("dbo;drop").is_err());
    }

    #[test]
    fn test_validate_custom_filter() {
        assert!(validate_custom_filter("WHERE id > 10").is_ok());
        assert!(validate_custom_filter("WHERE id = 5; DROP TABLE users;").is_err());
        assert!(validate_custom_filter("WHERE id = 5 -- comment").is_err());
        assert!(validate_custom_filter("WHERE id = 5 /* comment */").is_err());
        assert!(validate_custom_filter("WHERE id = 5 */").is_err());
    }

    #[test]
    fn test_validate_lsn() {
        assert!(validate_lsn("0x00000028000001600001").is_ok());
        assert!(validate_lsn("0x12AF").is_ok());
        assert!(validate_lsn("12AF").is_err());
        assert!(validate_lsn("0xZZZZ").is_err());
        assert!(validate_lsn("0x; DROP TABLE users;").is_err());
    }

    #[cfg(any(feature = "delta", feature = "adbc"))]
    #[test]
    fn test_default_connector_arrow_stream_is_disabled() {
        let conn = mock::MockMssqlConnector::new("mock");
        assert!(!conn.supports_arrow_stream());
        assert!(
            conn.query_record_batches("dbo.users", "SELECT 1", 10)
                .is_none()
        );
        assert!(conn.extract_table_record_batches("dbo.users", 10).is_none());
    }
}
