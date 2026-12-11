use crate::connectors::sqlite_dialect::SQLITE_DIALECT;
use crate::connectors::{Connector, SqlDialect};
use crate::types::{
    CellValue, ColumnSchema, ExtractedBatch, ExtractionMetadata, TableSchema, TypedRow,
};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::Utc;
use dotenvy::dotenv;
use futures::{StreamExt, stream, stream::BoxStream};
use rusqlite::Connection;
use rusqlite::types::ValueRef;
use std::env;
use std::sync::Arc;

/// Native self-contained SQLite connector (feature-gated behind `sqlite`).
pub struct SqliteConnector {
    pub conn_str: String,
}

impl SqliteConnector {
    pub fn new(conn_str: impl Into<String>) -> Self {
        Self {
            conn_str: conn_str.into(),
        }
    }

    /// Create a connector from `SQLITE_CONN` environment variable if present.
    pub fn from_env() -> Option<Self> {
        let _ = dotenv();
        env::var("SQLITE_CONN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(Self::new)
    }
}

/// Convert a SQLite connection string (`sqlite:///path/to/db.sqlite`, `sqlite://:memory:`,
/// `sqlite:./local.db`, or raw filesystem path) into a `rusqlite` path.
pub fn parse_sqlite_path(conn_str: &str) -> String {
    let trimmed = conn_str.trim();
    let lower = trimmed.to_ascii_lowercase();
    let without_query = if let Some((base, _q)) = trimmed.split_once('?') {
        base
    } else {
        trimmed
    };

    if lower.starts_with("sqlite://") {
        let rest = &without_query[9..];
        let bytes = rest.as_bytes();
        // Handle `sqlite:///C:/path/to.db` on Windows -> `C:/path/to.db`
        if bytes.len() >= 3
            && bytes[0] == b'/'
            && bytes[1].is_ascii_alphabetic()
            && bytes[2] == b':'
        {
            rest[1..].to_string()
        } else {
            rest.to_string()
        }
    } else if lower.starts_with("sqlite:") {
        without_query[7..].to_string()
    } else {
        without_query.to_string()
    }
}

/// Mask any query parameters in a SQLite connection string (no passwords in normal file URIs).
pub fn mask_sqlite_connection_string(conn_str: &str) -> String {
    conn_str.trim().to_string()
}

/// Extract a friendly database name (file stem or `:memory:`) from a SQLite connection string.
pub fn extract_sqlite_database_name(conn_str: &str) -> Option<String> {
    let path_str = parse_sqlite_path(conn_str);
    if path_str.is_empty() {
        return None;
    }
    if path_str == ":memory:" {
        return Some(":memory:".to_string());
    }
    let name = std::path::Path::new(&path_str)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .filter(|n| !n.is_empty())
        .unwrap_or(path_str);
    Some(name)
}

/// Return `"local"` for embedded SQLite connections.
pub fn extract_sqlite_server_name(_conn_str: &str) -> String {
    "local".to_string()
}

fn parse_sqlite_schema_and_table(input: &str) -> (Option<&str>, &str) {
    let trimmed = input.trim();
    if let Some((schema, table)) = trimmed.split_once('.') {
        let s = schema.trim().trim_matches('"');
        let t = table.trim().trim_matches('"');
        if !s.is_empty() {
            return (Some(s), t);
        }
        return (None, t);
    }
    (None, trimmed.trim_matches('"'))
}

fn open_sqlite(conn_str: &str) -> Result<Connection> {
    let path = parse_sqlite_path(conn_str);
    if path.is_empty() {
        anyhow::bail!("SQLite connection path cannot be empty");
    }
    Connection::open(&path).map_err(|e| anyhow!("Failed to open SQLite database '{}': {}", path, e))
}

#[async_trait]
impl Connector for SqliteConnector {
    fn dialect(&self) -> &dyn SqlDialect {
        &SQLITE_DIALECT
    }

    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        let conn_str = self.conn_str.clone();
        let table_owned = table.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = open_sqlite(&conn_str)?;
            let (_schema, table_name) = parse_sqlite_schema_and_table(&table_owned);
            let escaped = crate::connectors::mssql_dialect::escape_sql_string_inner(table_name)?;
            let pragma_sql = format!(
                "SELECT name, type, \"notnull\" FROM pragma_table_info('{}') ORDER BY cid",
                escaped
            );
            let mut stmt = conn.prepare(&pragma_sql)?;
            let mut rows = stmt.query([])?;
            let mut cols = Vec::new();
            while let Some(row) = rows.next()? {
                let name: String = row.get(0)?;
                let raw_type: String = row.get::<_, String>(1).unwrap_or_default();
                let sql_type = if raw_type.is_empty() {
                    "TEXT".to_string()
                } else {
                    raw_type
                };
                let not_null: i64 = row.get(2).unwrap_or(0);
                cols.push(ColumnSchema {
                    name,
                    sql_type,
                    nullable: not_null == 0,
                });
            }
            Ok(TableSchema {
                name: table_owned,
                columns: cols,
            })
        })
        .await
        .map_err(|e| anyhow!("SQLite schema discovery task panicked: {}", e))?
    }

    fn extract_table_batches(
        &self,
        table: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>> {
        match self.dialect().quote_table_identifier(table) {
            Ok(quoted) => {
                let query = format!("SELECT * FROM {}", quoted);
                self.query_batches(table, &query, batch_size)
            }
            Err(e) => stream::once(async move { Err(e) }).boxed(),
        }
    }

    fn query_batches(
        &self,
        table_name: &str,
        query: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>> {
        let conn_str = self.conn_str.clone();
        let table_name = table_name.to_string();
        let query = query.to_string();
        let (tx, rx) = tokio::sync::mpsc::channel(2);

        tokio::task::spawn_blocking(move || {
            let res: Result<()> = (|| {
                let conn = open_sqlite(&conn_str)?;
                let masked_source = mask_sqlite_connection_string(&conn_str);
                let mut stmt = conn.prepare(&query)?;

                if stmt.column_count() == 0 {
                    stmt.execute([])?;
                    return Ok(());
                }

                let col_names: Vec<String> = stmt.column_names().map(str::to_string).collect();
                let cols_arc: Arc<[String]> = Arc::from(col_names);
                let col_count = cols_arc.len();

                let mut rows = stmt.query([])?;
                let mut current_rows: Vec<TypedRow> = Vec::new();
                let mut batch_id = 0usize;

                while let Some(row) = rows.next()? {
                    let mut values = Vec::with_capacity(col_count);
                    for i in 0..col_count {
                        let val_ref = row.get_ref(i)?;
                        values.push(convert_sqlite_value(val_ref));
                    }
                    current_rows.push(TypedRow::new(cols_arc.clone(), values));

                    if batch_size > 0 && current_rows.len() >= batch_size {
                        batch_id += 1;
                        let metadata = ExtractionMetadata {
                            source: masked_source.clone(),
                            started_at: Utc::now(),
                            finished_at: None,
                            batch_id: format!("sqlite-batch-{}", batch_id),
                        };
                        let batch = ExtractedBatch::new(table_name.clone(), current_rows, metadata);
                        if tx.blocking_send(Ok(batch)).is_err() {
                            return Ok(());
                        }
                        current_rows = Vec::new();
                    }
                }

                if !current_rows.is_empty() {
                    batch_id += 1;
                    let metadata = ExtractionMetadata {
                        source: masked_source,
                        started_at: Utc::now(),
                        finished_at: None,
                        batch_id: format!("sqlite-batch-{}", batch_id),
                    };
                    let batch = ExtractedBatch::new(table_name, current_rows, metadata);
                    let _ = tx.blocking_send(Ok(batch));
                }

                Ok(())
            })();

            if let Err(e) = res {
                let _ = tx.blocking_send(Err(e));
            }
        });

        stream::unfold(
            rx,
            |mut rx| async move { rx.recv().await.map(|val| (val, rx)) },
        )
        .boxed()
    }
}

fn convert_sqlite_value(val: ValueRef<'_>) -> CellValue {
    match val {
        ValueRef::Null => CellValue::Null,
        ValueRef::Integer(i) => CellValue::Int64(i),
        ValueRef::Real(f) => CellValue::Float64(f),
        ValueRef::Text(bytes) => CellValue::Str(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => CellValue::Bytes(bytes.to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_sqlite_path_and_names() {
        assert_eq!(parse_sqlite_path("sqlite:///tmp/app.db"), "/tmp/app.db");
        assert_eq!(
            parse_sqlite_path("sqlite:///C:/data/app.db"),
            "C:/data/app.db"
        );
        assert_eq!(parse_sqlite_path("sqlite://./local.db"), "./local.db");
        assert_eq!(parse_sqlite_path("sqlite::memory:"), ":memory:");
        assert_eq!(
            extract_sqlite_database_name("sqlite:///C:/data/analytics.sqlite").as_deref(),
            Some("analytics.sqlite")
        );
        assert_eq!(extract_sqlite_server_name("sqlite://./x.db"), "local");
    }

    #[tokio::test]
    async fn test_sqlite_connector_dialect_and_rejects_invalid_identifier() {
        let conn = SqliteConnector::new("sqlite::memory:");
        assert_eq!(conn.dialect().name(), "sqlite");
        let mut stream = conn.extract_table_batches("main.users; DROP TABLE users;--", 100);
        let first = stream.next().await.expect("error item");
        assert!(first.is_err());
    }
}
