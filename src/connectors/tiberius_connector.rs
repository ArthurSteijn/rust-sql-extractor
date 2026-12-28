use crate::connectors::{Connector, SqlDialect, mssql_dialect::MSSQL_DIALECT};
use crate::types::{
    CellValue, ColumnSchema, ExtractedBatch, ExtractionMetadata, TableSchema, TypedRow,
};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::Utc;
use dotenvy::dotenv;
use futures::{StreamExt, TryStreamExt, stream, stream::BoxStream};
use std::env;
use std::sync::Arc;
use tiberius::Client;
use tiberius::{ColumnType, QueryItem, Row};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncReadCompatExt;
use tracing::debug;

/// Tiberius-based MSSQL connector (feature-gated behind `mssql`).
///
/// This is a minimal, safe scaffold for a real connector. Implementations
/// connecting to production databases must handle TLS, authentication, and
/// resource management. The functions below currently return a not-implemented
/// error to avoid forcing driver or environment requirements at build-time.
pub struct TiberiusConnector {
    pub conn_str: String,
}

impl TiberiusConnector {
    pub fn new(conn_str: impl Into<String>) -> Self {
        Self {
            conn_str: conn_str.into(),
        }
    }

    /// Create a connector from the `MSSQL_CONN` environment variable if present.
    ///
    /// This reads `.env` when present (dotenv support) and returns `None` if
    /// the environment variable is not set. Do not use this to store secrets
    /// in the repository.
    pub fn from_env() -> Option<Self> {
        // Load .env if present, ignore errors
        let _ = dotenv();
        match env::var("MSSQL_CONN") {
            Ok(s) if !s.is_empty() => Some(Self::new(s)),
            _ => None,
        }
    }
}

/// Parse an optionally schema-qualified table name (with optional brackets)
/// into `(Option<schema>, table)`.
pub(crate) fn parse_schema_and_table(input: &str) -> (Option<&str>, &str) {
    let trimmed = input.trim();
    if let Some((schema, table)) = trimmed.split_once('.') {
        let s = schema.trim().trim_start_matches('[').trim_end_matches(']');
        let t = table.trim().trim_start_matches('[').trim_end_matches(']');
        if !s.is_empty() {
            return (Some(s), t);
        }
        return (None, t);
    }
    let t = trimmed.trim_start_matches('[').trim_end_matches(']');
    (None, t)
}

#[async_trait]
impl Connector for TiberiusConnector {
    fn dialect(&self) -> &dyn SqlDialect {
        &MSSQL_DIALECT
    }

    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        let mut client = connect_client(&self.conn_str).await?;

        let (schema_name, table_name) = parse_schema_and_table(table);
        let rows = if let Some(schema) = schema_name {
            let query = "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2";
            client.query(query, &[&schema, &table_name]).await?
        } else {
            let query = "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = @P1";
            client.query(query, &[&table_name]).await?
        };

        let mut cols = Vec::new();
        let mut stream = rows;
        while let Some(item) = stream.try_next().await? {
            match item {
                QueryItem::Row(row) => {
                    let column_name: &str = row.get::<&str, _>(0).unwrap_or("");
                    let data_type: &str = row.get::<&str, _>(1).unwrap_or("");
                    let is_nullable: &str = row.get::<&str, _>(2).unwrap_or("");
                    cols.push(ColumnSchema {
                        name: column_name.to_string(),
                        sql_type: data_type.to_string(),
                        nullable: is_nullable.eq_ignore_ascii_case("YES"),
                    });
                }
                _ => { /* ignore other query items like ColMetadata */ }
            }
        }

        Ok(TableSchema {
            name: table.to_string(),
            columns: cols,
        })
    }

    fn extract_table_batches(
        &self,
        table: &str,
        batch_size: usize,
    ) -> BoxStream<'static, Result<ExtractedBatch>> {
        match quote_table_identifier(table) {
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

        tokio::spawn(async move {
            let res = async {
                let mut client = connect_client(&conn_str).await?;
                let mut stream = client.query(query, &[]).await?;

                let mut current_rows: Vec<TypedRow> = Vec::new();
                let mut shared_columns: Option<Arc<[String]>> = None;
                let mut batch_id = 0usize;
                let masked_source = mask_connection_string(&conn_str);

                while let Some(item) = stream.try_next().await? {
                    if let QueryItem::Row(row) = item {
                        let cols_arc = match &shared_columns {
                            Some(arc) => arc.clone(),
                            None => {
                                let names: Vec<String> =
                                    row.columns().iter().map(|c| c.name().to_string()).collect();
                                let arc: Arc<[String]> = Arc::from(names);
                                shared_columns = Some(arc.clone());
                                arc
                            }
                        };

                        let mut values = Vec::with_capacity(row.len());
                        for i in 0..row.len() {
                            let col = row
                                .columns()
                                .get(i)
                                .ok_or_else(|| anyhow!("missing column metadata"))?;
                            let col_name = col.name();
                            let col_type = col.column_type();
                            let val = convert_row_value(&row, i, col_name, col_type)
                                .unwrap_or(CellValue::Null);
                            values.push(val);
                        }
                        current_rows.push(TypedRow::new(cols_arc, values));

                        if batch_size > 0 && current_rows.len() >= batch_size {
                            batch_id += 1;
                            let metadata = ExtractionMetadata {
                                source: masked_source.clone(),
                                started_at: Utc::now(),
                                finished_at: None,
                                batch_id: format!("batch-{}", batch_id),
                            };
                            let batch =
                                ExtractedBatch::new(table_name.clone(), current_rows, metadata);
                            if tx.send(Ok(batch)).await.is_err() {
                                return Ok(());
                            }
                            current_rows = Vec::new();
                        }
                    }
                }

                if !current_rows.is_empty() {
                    batch_id += 1;
                    let metadata = ExtractionMetadata {
                        source: masked_source,
                        started_at: Utc::now(),
                        finished_at: None,
                        batch_id: format!("batch-{}", batch_id),
                    };
                    let batch = ExtractedBatch::new(table_name, current_rows, metadata);
                    let _ = tx.send(Ok(batch)).await;
                }
                Ok::<(), anyhow::Error>(())
            }
            .await;

            if let Err(e) = res {
                let _ = tx.send(Err(e)).await;
            }
        });

        stream::unfold(
            rx,
            |mut rx| async move { rx.recv().await.map(|val| (val, rx)) },
        )
        .boxed()
    }

    #[cfg(any(feature = "delta", feature = "adbc"))]
    fn supports_arrow_stream(&self) -> bool {
        true
    }

    #[cfg(any(feature = "delta", feature = "adbc"))]
    fn query_record_batches(
        &self,
        _table_name: &str,
        query: &str,
        batch_size: usize,
    ) -> Option<BoxStream<'static, Result<arrow_array::RecordBatch>>> {
        use crate::connectors::tiberius_arrow::RowBatchBuilder;

        let conn_str = self.conn_str.clone();
        let query = query.to_string();
        let effective_batch_size = if batch_size == 0 { 100_000 } else { batch_size };
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::spawn(async move {
            let res = async {
                let mut client = connect_client(&conn_str).await?;
                let mut stream = client.query(query, &[]).await?;
                let mut builder: Option<RowBatchBuilder> = None;

                while let Some(item) = stream.try_next().await? {
                    match item {
                        QueryItem::Metadata(meta) => {
                            if builder.is_none() && !meta.columns().is_empty() {
                                builder = Some(RowBatchBuilder::from_columns(
                                    meta.columns(),
                                    effective_batch_size,
                                ));
                            }
                        }
                        QueryItem::Row(row) => {
                            let b = builder.get_or_insert_with(|| {
                                RowBatchBuilder::from_columns(row.columns(), effective_batch_size)
                            });
                            b.append_row(&row)?;

                            if b.len() >= effective_batch_size {
                                let record_batch = b.finish_batch()?;
                                if tx.send(Ok(record_batch)).await.is_err() {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }

                if let Some(mut b) = builder
                    && !b.is_empty()
                {
                    let record_batch = b.finish_batch()?;
                    let _ = tx.send(Ok(record_batch)).await;
                }
                Ok::<(), anyhow::Error>(())
            }
            .await;

            if let Err(e) = res {
                let _ = tx.send(Err(e)).await;
            }
        });

        Some(
            stream::unfold(
                rx,
                |mut rx| async move { rx.recv().await.map(|val| (val, rx)) },
            )
            .boxed(),
        )
    }
}

/// Convert an `f64` decoded by Tiberius from `MONEY`/`SMALLMONEY` into an exact
/// 4-decimal-place [`CellValue::Decimal`] matching SQL Server's fixed-point money scale.
pub(crate) fn money_f64_to_cell(v: f64) -> CellValue {
    match rust_decimal::Decimal::try_from(v) {
        Ok(d) => CellValue::Decimal(d.round_dp(4)),
        Err(_) => CellValue::Float64(v),
    }
}

/// Convert a row value to a [`CellValue`] based on column type.
/// Preserves lossless `rust_decimal::Decimal`, raw binary `Vec<u8>`, and full `datetime2` precision.
fn convert_row_value(
    row: &Row,
    index: usize,
    col_name: &str,
    col_type: ColumnType,
) -> Result<CellValue> {
    let val = match col_type {
        // Integer types
        ColumnType::Int1 => match row.get::<u8, _>(index) {
            Some(v) => CellValue::Int64(v as i64),
            None => CellValue::Null,
        },
        ColumnType::Int2 => match row.get::<i16, _>(index) {
            Some(v) => CellValue::Int64(v as i64),
            None => CellValue::Null,
        },
        ColumnType::Int4 => match row.get::<i32, _>(index) {
            Some(v) => CellValue::Int64(v as i64),
            None => CellValue::Null,
        },
        ColumnType::Int8 => match row.get::<i64, _>(index) {
            Some(v) => CellValue::Int64(v),
            None => CellValue::Null,
        },
        ColumnType::Intn => {
            if let Ok(Some(v)) = row.try_get::<i64, _>(index) {
                CellValue::Int64(v)
            } else if let Ok(Some(v)) = row.try_get::<i32, _>(index) {
                CellValue::Int64(v as i64)
            } else if let Ok(Some(v)) = row.try_get::<i16, _>(index) {
                CellValue::Int64(v as i64)
            } else if let Ok(Some(v)) = row.try_get::<u8, _>(index) {
                CellValue::Int64(v as i64)
            } else {
                CellValue::Null
            }
        }
        // Float types
        ColumnType::Float4 => match row.get::<f32, _>(index) {
            Some(v) => CellValue::Float64(v as f64),
            None => CellValue::Null,
        },
        ColumnType::Float8 => match row.get::<f64, _>(index) {
            Some(v) => CellValue::Float64(v),
            None => CellValue::Null,
        },
        ColumnType::Floatn => {
            if let Ok(Some(v)) = row.try_get::<f64, _>(index) {
                CellValue::Float64(v)
            } else if let Ok(Some(v)) = row.try_get::<f32, _>(index) {
                CellValue::Float64(v as f64)
            } else {
                CellValue::Null
            }
        }
        // Numeric/Decimal: preserve exact Decimal representation
        ColumnType::Numericn | ColumnType::Decimaln => {
            match row.try_get::<rust_decimal::Decimal, _>(index) {
                Ok(Some(d)) => CellValue::Decimal(d),
                Ok(None) => CellValue::Null,
                Err(_) => match row.try_get::<f64, _>(index) {
                    Ok(Some(v)) => CellValue::Float64(v),
                    _ => CellValue::Null,
                },
            }
        }
        // Money / SmallMoney: Tiberius decodes wire money as f64; normalize to 4dp Decimal
        ColumnType::Money | ColumnType::Money4 => {
            match row.try_get::<rust_decimal::Decimal, _>(index) {
                Ok(Some(d)) => CellValue::Decimal(d),
                Ok(None) => CellValue::Null,
                Err(_) => match row.try_get::<f64, _>(index) {
                    Ok(Some(v)) => money_f64_to_cell(v),
                    _ => CellValue::Null,
                },
            }
        }
        // Bit (boolean, fixed and nullable Bitn)
        ColumnType::Bit | ColumnType::Bitn => match row.try_get::<bool, _>(index) {
            Ok(Some(v)) => CellValue::Bool(v),
            _ => CellValue::Null,
        },
        // String types
        ColumnType::NChar
        | ColumnType::BigVarChar
        | ColumnType::NVarchar
        | ColumnType::Text
        | ColumnType::NText
        | ColumnType::BigChar => match row.try_get::<&str, _>(index) {
            Ok(Some(v)) => CellValue::Str(v.to_string()),
            _ => CellValue::Null,
        },
        ColumnType::Xml => match row.try_get::<&tiberius::xml::XmlData, _>(index) {
            Ok(Some(v)) => CellValue::Str(v.as_ref().to_string()),
            _ => CellValue::Null,
        },
        // Binary types: keep raw bytes instead of inflating to base64
        ColumnType::BigVarBin | ColumnType::BigBinary | ColumnType::Image => {
            match row.get::<&[u8], _>(index) {
                Some(v) => CellValue::Bytes(v.to_vec()),
                None => CellValue::Null,
            }
        }
        // Guid
        ColumnType::Guid => match row.get::<tiberius::Uuid, _>(index) {
            Some(g) => CellValue::Str(g.to_string()),
            None => CellValue::Null,
        },
        // Datetime types (preserve full fractional sub-second precision)
        ColumnType::Datetime
        | ColumnType::Datetime2
        | ColumnType::Datetime4
        | ColumnType::Datetimen => match row.get::<chrono::NaiveDateTime, _>(index) {
            Some(dt) => CellValue::Str(dt.format("%Y-%m-%d %H:%M:%S%.f").to_string()),
            None => CellValue::Null,
        },
        ColumnType::DatetimeOffsetn => {
            match row.get::<chrono::DateTime<chrono::FixedOffset>, _>(index) {
                Some(dt) => CellValue::Str(dt.to_rfc3339()),
                None => CellValue::Null,
            }
        }
        ColumnType::Daten => match row.get::<chrono::NaiveDate, _>(index) {
            Some(d) => CellValue::Str(d.to_string()),
            None => CellValue::Null,
        },
        ColumnType::Timen => match row.get::<chrono::NaiveTime, _>(index) {
            Some(t) => CellValue::Str(t.format("%H:%M:%S%.f").to_string()),
            None => CellValue::Null,
        },
        // Fallback
        _ => {
            debug!(
                "unknown column type for {}: {:?}, falling back to scalar/binary/null",
                col_name, col_type
            );
            if let Ok(Some(v)) = row.try_get::<bool, _>(index) {
                CellValue::Bool(v)
            } else if let Ok(Some(v)) = row.try_get::<f64, _>(index) {
                CellValue::Float64(v)
            } else if let Ok(Some(v)) = row.try_get::<i64, _>(index) {
                CellValue::Int64(v)
            } else if let Ok(Some(v)) = row.try_get::<&str, _>(index) {
                CellValue::Str(v.to_string())
            } else if let Ok(Some(v)) = row.try_get::<&[u8], _>(index) {
                CellValue::Bytes(v.to_vec())
            } else {
                CellValue::Null
            }
        }
    };
    Ok(val)
}

pub use crate::connectors::{
    quote_identifier_segment, quote_table_identifier, validate_capture_instance,
};

pub(crate) fn compute_retry_backoff_secs(attempt: u32) -> u64 {
    2u64.saturating_pow(attempt).min(30)
}

pub(crate) fn is_transient_wakeup_error_msg(code: Option<u32>, msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    code == Some(40613)
        || lower.contains("is not currently available")
        || lower.contains("the connection handshake")
}

/// Helper to connect a Tiberius client, retrying if transient Azure SQL Serverless
/// auto-resume error 40613 or a cold-start handshake timeout occurs.
async fn connect_client(conn_str: &str) -> Result<Client<tokio_util::compat::Compat<TcpStream>>> {
    let (host, port) = parse_host_port(conn_str);
    let mut attempts = 0;
    const MAX_RETRIES: usize = 5;

    loop {
        attempts += 1;
        let tcp = TcpStream::connect((host.as_str(), port)).await?;
        let tcp = tcp.compat();
        let mut config = tiberius::Config::from_ado_string(conn_str)?;
        config.handshake_timeout(Some(std::time::Duration::from_secs(30)));

        match Client::connect(config, tcp).await {
            Ok(client) => return Ok(client),
            Err(err) => {
                let (code, msg) = match &err {
                    tiberius::error::Error::Server(s) => (Some(s.code()), s.message().to_string()),
                    _ => (None, err.to_string()),
                };
                if is_transient_wakeup_error_msg(code, &msg) && attempts <= MAX_RETRIES {
                    let backoff = compute_retry_backoff_secs(attempts as u32);
                    tracing::warn!(
                        "Azure SQL Serverless database is waking up (code: {:?}, msg: {}), retrying connection (attempt {}/{}) in {}s...",
                        code,
                        msg,
                        attempts,
                        MAX_RETRIES,
                        backoff
                    );
                    tokio::time::sleep(tokio::time::Duration::from_secs(backoff)).await;
                    continue;
                }
                return Err(err.into());
            }
        }
    }
}

/// Split connection string into key-value segments delimited by semicolons,
/// respecting single and double quotes.
fn split_conn_segments(s: &str) -> Vec<&str> {
    let mut segments = Vec::new();
    let mut start = 0;
    let mut in_single_quote = false;
    let mut in_double_quote = false;

    for (idx, ch) in s.char_indices() {
        match ch {
            '\'' if !in_double_quote => in_single_quote = !in_single_quote,
            '"' if !in_single_quote => in_double_quote = !in_double_quote,
            ';' if !in_single_quote && !in_double_quote => {
                let seg = s[start..idx].trim();
                if !seg.is_empty() {
                    segments.push(seg);
                }
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }
    if start < s.len() {
        let seg = s[start..].trim();
        if !seg.is_empty() {
            segments.push(seg);
        }
    }
    segments
}

/// Helper: best-effort parse host and port from ADO-style connection string
pub(crate) fn parse_host_port(conn: &str) -> (String, u16) {
    for seg in split_conn_segments(conn) {
        if let Some((key, val)) = seg.split_once('=') {
            let k = key.trim();
            if k.eq_ignore_ascii_case("server")
                || k.eq_ignore_ascii_case("data source")
                || k.eq_ignore_ascii_case("addr")
                || k.eq_ignore_ascii_case("address")
            {
                let mut server = val.trim();
                if (server.starts_with('"') && server.ends_with('"') && server.len() >= 2)
                    || (server.starts_with('\'') && server.ends_with('\'') && server.len() >= 2)
                {
                    server = &server[1..server.len() - 1];
                }
                let server = if server
                    .get(..4)
                    .is_some_and(|p| p.eq_ignore_ascii_case("tcp:"))
                {
                    &server[4..]
                } else {
                    server
                };
                if let Some((host, port_str)) = server.split_once(',') {
                    let host = host.trim();
                    if let Ok(p) = port_str.trim().parse::<u16>() {
                        return (host.to_string(), p);
                    }
                    return (host.to_string(), 1433);
                }
                if let Some((host, port_str)) = server.split_once(':') {
                    let host = host.trim();
                    if let Ok(p) = port_str.trim().parse::<u16>() {
                        return (host.to_string(), p);
                    }
                }
                return (server.to_string(), 1433);
            }
        }
    }
    ("127.0.0.1".to_string(), 1433)
}

/// Mask password credentials in ADO-style connection strings.
pub fn mask_connection_string(conn_str: &str) -> String {
    let has_trailing_semicolon = conn_str.trim_end().ends_with(';');
    let segments = split_conn_segments(conn_str);
    let mut result = Vec::with_capacity(segments.len());

    for seg in segments {
        if let Some((key, _val)) = seg.split_once('=') {
            let key_trimmed = key.trim();
            if key_trimmed.eq_ignore_ascii_case("password")
                || key_trimmed.eq_ignore_ascii_case("pwd")
            {
                result.push(format!("{}=********", key_trimmed));
            } else {
                result.push(seg.to_string());
            }
        } else {
            result.push(seg.to_string());
        }
    }

    let mut masked = result.join(";");
    if has_trailing_semicolon && !masked.is_empty() {
        masked.push(';');
    }
    masked
}

/// Extract database name from ADO-style connection string (Database= or Initial Catalog=).
pub fn extract_database_name(conn_str: &str) -> Option<String> {
    for seg in split_conn_segments(conn_str) {
        if let Some((key, val)) = seg.split_once('=') {
            let k = key.trim();
            if k.eq_ignore_ascii_case("database") || k.eq_ignore_ascii_case("initial catalog") {
                let mut v = val.trim();
                if (v.starts_with('"') && v.ends_with('"') && v.len() >= 2)
                    || (v.starts_with('\'') && v.ends_with('\'') && v.len() >= 2)
                {
                    v = &v[1..v.len() - 1];
                }
                return Some(v.to_string());
            }
        }
    }
    None
}

/// Extract the server host name from an ADO-style connection string (Server= / Data Source=).
pub fn extract_server_name(conn_str: &str) -> String {
    parse_host_port(conn_str).0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mask_connection_string_handles_unicode_and_variants() {
        let conn = "Server=tcp:myserver.database.windows.net,1433;Database=Café İ;User ID=admin;Password=SuperSecret123!;Encrypt=true";
        let masked = mask_connection_string(conn);
        assert!(!masked.contains("SuperSecret123!"));
        assert!(masked.contains("Password=********"));
        assert!(masked.contains("Database=Café İ"));

        let conn_pwd_end = "Server=localhost;Pwd=EndSecretWithoutSemicolon";
        let masked2 = mask_connection_string(conn_pwd_end);
        assert_eq!(masked2, "Server=localhost;Pwd=********");
    }

    #[test]
    fn test_extract_database_name_handles_unicode_and_no_trailing_semicolon() {
        let conn = "Server=myserver;Initial Catalog=Sales_İ_DB";
        assert_eq!(extract_database_name(conn).as_deref(), Some("Sales_İ_DB"));
    }

    #[test]
    fn test_parse_host_port_without_trailing_semicolon() {
        let conn = "Server=tcp:sql.example.com,14330";
        assert_eq!(
            parse_host_port(conn),
            ("sql.example.com".to_string(), 14330)
        );
    }

    #[test]
    fn test_parse_host_port_multibyte_utf8() {
        let conn = "Server=€€,1433";
        assert_eq!(parse_host_port(conn), ("€€".to_string(), 1433));

        let conn_tcp = "Server=tcp:€€,1433";
        assert_eq!(parse_host_port(conn_tcp), ("€€".to_string(), 1433));
    }

    #[test]
    fn test_quote_table_identifier_escapes_brackets_and_rejects_injection() {
        assert_eq!(
            quote_table_identifier("SalesLT.SalesOrderHeader").unwrap(),
            "[SalesLT].[SalesOrderHeader]"
        );
        assert_eq!(quote_table_identifier("dbo").unwrap(), "[dbo]");
        assert!(quote_table_identifier("dbo.Users; DROP TABLE Users--").is_err());
        assert!(quote_table_identifier("").is_err());
    }

    #[tokio::test]
    async fn test_extract_table_batches_rejects_invalid_identifier() {
        let conn =
            TiberiusConnector::new("Server=localhost;Database=test;User ID=sa;Password=secret");
        let mut stream = conn.extract_table_batches("table; DROP TABLE users;--", 100);
        let first = stream.next().await;
        assert!(first.is_some());
        assert!(first.unwrap().is_err());
    }

    #[test]
    fn test_quote_identifier_segment_and_validate_capture_instance() {
        assert_eq!(
            crate::connectors::quote_identifier_segment("ModifiedDate").unwrap(),
            "[ModifiedDate]"
        );
        assert!(crate::connectors::quote_identifier_segment("col; DROP TABLE x").is_err());

        assert!(crate::connectors::validate_capture_instance("SalesLT_Customer").is_ok());
        assert!(
            crate::connectors::validate_capture_instance("SalesLT_Customer; DROP TABLE x").is_err()
        );
        assert!(crate::connectors::validate_capture_instance("").is_err());
    }

    #[test]
    fn test_serverless_retry_backoff_and_wakeup_detection() {
        assert_eq!(compute_retry_backoff_secs(1), 2);
        assert_eq!(compute_retry_backoff_secs(2), 4);
        assert_eq!(compute_retry_backoff_secs(3), 8);
        assert_eq!(compute_retry_backoff_secs(5), 30);

        assert!(is_transient_wakeup_error_msg(
            Some(40613),
            "Database is unavailable"
        ));
        assert!(is_transient_wakeup_error_msg(
            Some(0),
            "Database 'adventureworks' on server 'srv' is not currently available."
        ));
        assert!(is_transient_wakeup_error_msg(
            None,
            "the connection handshake (prelogin, TLS negotiation and login) did not complete within 15s"
        ));
        assert!(!is_transient_wakeup_error_msg(
            Some(18456),
            "Login failed for user"
        ));
    }

    #[test]
    fn test_parse_schema_and_table() {
        assert_eq!(parse_schema_and_table("users"), (None, "users"));
        assert_eq!(parse_schema_and_table("dbo.users"), (Some("dbo"), "users"));
        assert_eq!(
            parse_schema_and_table("[SalesLT].[Customer]"),
            (Some("SalesLT"), "Customer")
        );
    }

    #[test]
    fn test_money_f64_to_cell_preserves_decimal_and_handles_nan() {
        use std::str::FromStr;

        let c1 = money_f64_to_cell(123.45000000000001);
        assert_eq!(
            c1,
            CellValue::Decimal(rust_decimal::Decimal::from_str("123.4500").unwrap())
        );

        let c2 = money_f64_to_cell(0.0);
        assert_eq!(
            c2,
            CellValue::Decimal(rust_decimal::Decimal::from_str("0").unwrap())
        );

        let c3 = money_f64_to_cell(f64::NAN);
        assert!(matches!(c3, CellValue::Float64(v) if v.is_nan()));
    }

    #[cfg(any(feature = "delta", feature = "adbc"))]
    #[test]
    fn test_tiberius_supports_arrow_stream_is_true() {
        let conn =
            TiberiusConnector::new("server=localhost;database=master;integratedSecurity=true");
        assert!(conn.supports_arrow_stream());
    }
}
