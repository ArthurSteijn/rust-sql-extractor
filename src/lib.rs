//! Core library for rust-sql-extractor
//!
//! This crate contains connector traits and data types for extracting data
//! from relational databases. The initial milestone implements a connector
//! trait and a mock MSSQL connector to drive development and tests.

#![allow(clippy::double_must_use)]

pub mod azure_storage;
pub mod catalog;
pub mod connectors;
#[cfg(feature = "delta")]
pub mod data_extractor;
pub mod extraction_advisor;
pub mod filter;
pub mod logging;
pub mod metadata_extractor;
pub mod schedule;
pub mod storage_io;
pub mod types;
pub mod writers;

pub use catalog::*;
pub use connectors::*;
#[cfg(feature = "delta")]
pub use data_extractor::*;
pub use extraction_advisor::*;
pub use filter::*;
pub use logging::*;
pub use metadata_extractor::*;
pub use schedule::*;
pub use storage_io::*;
pub use types::*;
pub use writers::*;

/// Initialize tracing for tests and debugging.
pub fn init_test_logging() {
    use tracing_subscriber::EnvFilter;
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive(tracing::Level::DEBUG.into()))
        .try_init();
}

#[cfg(test)]
mod tests {
    use crate::connectors::Connector;
    use crate::connectors::mock::MockMssqlConnector;

    #[tokio::test]
    async fn mock_connector_discover_and_extract() {
        use futures::StreamExt;
        let conn = MockMssqlConnector::new("mock-source");
        let schema = conn.discover_schema("dbo.users").await.unwrap();
        assert_eq!(schema.name, "dbo.users");
        assert!(!schema.columns.is_empty());

        let mut stream = conn.extract_table_batches("dbo.users", 2);
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.table, "dbo.users");
        assert!(batch.rows.len() <= 2);
    }
}
