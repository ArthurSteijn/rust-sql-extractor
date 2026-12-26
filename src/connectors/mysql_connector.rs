use crate::connectors::mysql_dialect::MYSQL_DIALECT;
use crate::connectors::{Connector, SqlDialect};
use crate::types::{
    CellValue, ColumnSchema, ExtractedBatch, ExtractionMetadata, TableSchema, TypedRow,
};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::Utc;
use dotenvy::dotenv;
use futures::{StreamExt, stream, stream::BoxStream};
use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use mysql_async::{Column, Conn, Opts, OptsBuilder, SslOpts, Value};
use rust_decimal::Decimal;
use std::env;
use std::str::FromStr;
use std::sync::{Arc, Once};

static RUSTLS_PROVIDER_INIT: Once = Once::new();

fn ensure_rustls_ring_provider() {
    RUSTLS_PROVIDER_INIT.call_once(|| {
        // rustls 0.23.49 deprecated ring, kept for ring-only feature builds
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Native pure-Rust MySQL / MariaDB connector (feature-gated behind `mysql`).
pub struct MysqlConnector {
    pub conn_str: String,
}

impl MysqlConnector {
    pub fn new(conn_str: impl Into<String>) -> Self {
        Self {
            conn_str: conn_str.into(),
        }
    }

    /// Create a connector from `MYSQL_CONN` environment variable if present.
    pub fn from_env() -> Option<Self> {
        let _ = dotenv();
        env::var("MYSQL_CONN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(Self::new)
    }
}

/// Parse an optionally schema-qualified MySQL table name (with optional backticks)
/// into `(Option<schema>, table)`.
pub(crate) fn parse_mysql_schema_and_table(input: &str) -> (Option<&str>, &str) {
    let trimmed = input.trim();
    if let Some((schema, table)) = trimmed.split_once('.') {
        let s = schema.trim().trim_matches('`');
        let t = table.trim().trim_matches('`');
        if !s.is_empty() {
            return (Some(s), t);
        }
        return (None, t);
    }
    (None, trimmed.trim_matches('`'))
}

/// Mask passwords in MySQL / MariaDB connection URIs (`mysql://user:pass@host:3306/db`).
pub fn mask_mysql_connection_string(conn_str: &str) -> String {
    let trimmed = conn_str.trim();
    let Some(scheme_pos) = trimmed.find("://") else {
        return trimmed.to_string();
    };
    let after_scheme = &trimmed[scheme_pos + 3..];
    let (authority_and_path, query_opt) = match after_scheme.split_once('?') {
        Some((a, q)) => (a, Some(q)),
        None => (after_scheme, None),
    };
    let masked_auth_path = if let Some(at_pos) = authority_and_path.find('@') {
        let userinfo = &authority_and_path[..at_pos];
        let rest = &authority_and_path[at_pos + 1..];
        let masked_userinfo = if let Some((user, _pass)) = userinfo.split_once(':') {
            format!("{}:********", user)
        } else {
            userinfo.to_string()
        };
        format!("{}@{}", masked_userinfo, rest)
    } else {
        authority_and_path.to_string()
    };
    let masked_query = query_opt.map(|q| {
        q.split('&')
            .map(|pair| {
                if let Some((k, _v)) = pair.split_once('=')
                    && (k.eq_ignore_ascii_case("password") || k.eq_ignore_ascii_case("pwd"))
                {
                    format!("{}=********", k)
                } else {
                    pair.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("&")
    });
    match masked_query {
        Some(q) => format!("{}://{masked_auth_path}?{q}", &trimmed[..scheme_pos]),
        None => format!("{}://{masked_auth_path}", &trimmed[..scheme_pos]),
    }
}

/// Extract database name from a MySQL / MariaDB URI.
pub fn extract_mysql_database_name(conn_str: &str) -> Option<String> {
    let trimmed = conn_str.trim();
    let scheme_pos = trimmed.find("://")?;
    let after = &trimmed[scheme_pos + 3..];
    let no_query = after.split('?').next().unwrap_or("");
    if let Some((_, path)) = no_query.split_once('/') {
        let db = path.trim_matches('/');
        if !db.is_empty() {
            return Some(db.to_string());
        }
    }
    if let Some((_, q)) = after.split_once('?') {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && (k.eq_ignore_ascii_case("database") || k.eq_ignore_ascii_case("dbname"))
                && !v.is_empty()
            {
                return Some(v.to_string());
            }
        }
    }
    None
}

/// Extract server host name from a MySQL / MariaDB URI.
pub fn extract_mysql_server_name(conn_str: &str) -> String {
    let trimmed = conn_str.trim();
    if let Some(scheme_pos) = trimmed.find("://") {
        let after = &trimmed[scheme_pos + 3..];
        let authority_and_path = after.split('?').next().unwrap_or("");
        let authority = authority_and_path.split('/').next().unwrap_or("");
        let host_port = authority
            .rsplit_once('@')
            .map(|(_, hp)| hp)
            .unwrap_or(authority);
        let host = if let Some(rest) = host_port.strip_prefix('[') {
            rest.split(']').next().unwrap_or("localhost")
        } else {
            host_port.split(':').next().unwrap_or("localhost")
        };
        let host = host.trim();
        if !host.is_empty() {
            return host.to_string();
        }
    }
    "localhost".to_string()
}

fn parse_mysql_opts(conn_str: &str) -> Result<Opts> {
    let trimmed = conn_str.trim();
    let normalized = if trimmed.len() >= 10 && trimmed[..10].eq_ignore_ascii_case("mariadb://") {
        format!("mysql://{}", &trimmed[10..])
    } else {
        trimmed.to_string()
    };

    let mut ssl_override: Option<Option<SslOpts>> = None;
    let clean_url = if let Some((base, query)) = normalized.split_once('?') {
        let mut kept = Vec::new();
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            if let Some((k, v)) = pair.split_once('=')
                && (k.eq_ignore_ascii_case("sslmode") || k.eq_ignore_ascii_case("ssl-mode"))
            {
                let vl = v.trim().to_ascii_lowercase();
                if vl == "disable" || vl == "disabled" || vl == "false" {
                    ssl_override = Some(None);
                } else if vl == "require" || vl == "required" || vl == "true" {
                    ssl_override = Some(Some(
                        SslOpts::default().with_danger_accept_invalid_certs(true),
                    ));
                } else if vl == "verify-ca" || vl == "verify-full" {
                    ssl_override = Some(Some(SslOpts::default()));
                }
                continue;
            }
            kept.push(pair);
        }
        if kept.is_empty() {
            base.to_string()
        } else {
            format!("{}?{}", base, kept.join("&"))
        }
    } else {
        normalized
    };

    let opts = Opts::from_url(&clean_url)
        .map_err(|e| anyhow!("Invalid MySQL connection string: {}", e))?;
    if let Some(ssl) = ssl_override {
        Ok(Opts::from(OptsBuilder::from_opts(opts).ssl_opts(ssl)))
    } else {
        Ok(opts)
    }
}

async fn connect_mysql(conn_str: &str) -> Result<Conn> {
    ensure_rustls_ring_provider();
    let opts = parse_mysql_opts(conn_str)?;
    Conn::new(opts)
        .await
        .map_err(|e| anyhow!("Failed to connect to MySQL: {}", e))
}

#[async_trait]
impl Connector for MysqlConnector {
    fn dialect(&self) -> &dyn SqlDialect {
        &MYSQL_DIALECT
    }

    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        let mut conn = connect_mysql(&self.conn_str).await?;
        let (schema_name, table_name) = parse_mysql_schema_and_table(table);

        let rows: Vec<(String, String, String)> = if let Some(schema) = schema_name {
            let query = "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE \
                         FROM information_schema.COLUMNS \
                         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
                         ORDER BY ORDINAL_POSITION";
            conn.exec(query, (schema, table_name)).await?
        } else {
            let query = "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE \
                         FROM information_schema.COLUMNS \
                         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? \
                         ORDER BY ORDINAL_POSITION";
            conn.exec(query, (table_name,)).await?
        };

        let cols = rows
            .into_iter()
            .map(|(name, sql_type, is_nullable)| ColumnSchema {
                name,
                sql_type,
                nullable: is_nullable.eq_ignore_ascii_case("YES"),
            })
            .collect();

        let _ = conn.disconnect().await;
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

        tokio::spawn(async move {
            let res = async {
                let mut conn = connect_mysql(&conn_str).await?;
                let masked_source = mask_mysql_connection_string(&conn_str);

                let mut result = conn.query_iter(&query).await?;
                let mut current_rows: Vec<TypedRow> = Vec::new();
                let mut shared_columns: Option<Arc<[String]>> = None;
                let mut batch_id = 0usize;

                while let Some(mut row) = result.next().await? {
                    let cols_arc = match &shared_columns {
                        Some(arc) => arc.clone(),
                        None => {
                            let names: Vec<String> = row
                                .columns_ref()
                                .iter()
                                .map(|c| c.name_str().into_owned())
                                .collect();
                            let arc: Arc<[String]> = Arc::from(names);
                            shared_columns = Some(arc.clone());
                            arc
                        }
                    };

                    let col_meta: Vec<Column> = row.columns_ref().to_vec();
                    let mut values = Vec::with_capacity(col_meta.len());
                    for (i, col) in col_meta.iter().enumerate() {
                        let val = row.take::<Value, _>(i).unwrap_or(Value::NULL);
                        values.push(convert_mysql_value(val, col));
                    }
                    current_rows.push(TypedRow::new(cols_arc, values));

                    if batch_size > 0 && current_rows.len() >= batch_size {
                        batch_id += 1;
                        let metadata = ExtractionMetadata {
                            source: masked_source.clone(),
                            started_at: Utc::now(),
                            finished_at: None,
                            batch_id: format!("mysql-batch-{}", batch_id),
                        };
                        let batch = ExtractedBatch::new(table_name.clone(), current_rows, metadata);
                        if tx.send(Ok(batch)).await.is_err() {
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
                        batch_id: format!("mysql-batch-{}", batch_id),
                    };
                    let batch = ExtractedBatch::new(table_name, current_rows, metadata);
                    let _ = tx.send(Ok(batch)).await;
                }

                drop(result);
                let _ = conn.disconnect().await;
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
}

fn format_mysql_datetime(
    date: (u16, u8, u8),
    time: (u8, u8, u8, u32),
    col_type: ColumnType,
) -> String {
    let (y, m, d) = date;
    let (h, min, s, us) = time;
    if col_type == ColumnType::MYSQL_TYPE_DATE {
        return format!("{:04}-{:02}-{:02}", y, m, d);
    }
    if us == 0 {
        format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02}", y, m, d, h, min, s)
    } else {
        let subsec = format!("{:06}", us);
        let frac = subsec.trim_end_matches('0');
        format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{}",
            y, m, d, h, min, s, frac
        )
    }
}

fn convert_mysql_value(val: Value, col: &Column) -> CellValue {
    let col_type = col.column_type();
    match val {
        Value::NULL => CellValue::Null,
        Value::Int(i) => {
            if col_type == ColumnType::MYSQL_TYPE_TINY && col.column_length() == 1 {
                CellValue::Bool(i != 0)
            } else {
                CellValue::Int64(i)
            }
        }
        Value::UInt(u) => {
            if col_type == ColumnType::MYSQL_TYPE_TINY && col.column_length() == 1 {
                CellValue::Bool(u != 0)
            } else if let Ok(i) = i64::try_from(u) {
                CellValue::Int64(i)
            } else {
                CellValue::Str(u.to_string())
            }
        }
        Value::Float(f) => CellValue::Float64(f as f64),
        Value::Double(d) => CellValue::Float64(d),
        Value::Date(y, m, d, h, min, s, us) => {
            CellValue::Str(format_mysql_datetime((y, m, d), (h, min, s, us), col_type))
        }
        Value::Time(neg, days, h, min, s, us) => {
            let sign = if neg { "-" } else { "" };
            let total_hours = (days as u64) * 24 + (h as u64);
            if us == 0 {
                CellValue::Str(format!("{}{:02}:{:02}:{:02}", sign, total_hours, min, s))
            } else {
                let subsec = format!("{:06}", us);
                let frac = subsec.trim_end_matches('0');
                CellValue::Str(format!(
                    "{}{:02}:{:02}:{:02}.{}",
                    sign, total_hours, min, s, frac
                ))
            }
        }
        Value::Bytes(b) => {
            match col_type {
                ColumnType::MYSQL_TYPE_TINY => {
                    if let Ok(s) = std::str::from_utf8(&b)
                        && let Ok(n) = s.trim().parse::<i64>()
                    {
                        if col.column_length() == 1 {
                            return CellValue::Bool(n != 0);
                        }
                        return CellValue::Int64(n);
                    }
                    CellValue::Bytes(b)
                }
                ColumnType::MYSQL_TYPE_SHORT
                | ColumnType::MYSQL_TYPE_LONG
                | ColumnType::MYSQL_TYPE_INT24
                | ColumnType::MYSQL_TYPE_LONGLONG
                | ColumnType::MYSQL_TYPE_YEAR => {
                    if let Ok(s) = std::str::from_utf8(&b) {
                        let t = s.trim();
                        if let Ok(i) = t.parse::<i64>() {
                            return CellValue::Int64(i);
                        }
                        return CellValue::Str(t.to_string());
                    }
                    CellValue::Bytes(b)
                }
                ColumnType::MYSQL_TYPE_FLOAT | ColumnType::MYSQL_TYPE_DOUBLE => {
                    if let Ok(s) = std::str::from_utf8(&b)
                        && let Ok(f) = s.trim().parse::<f64>()
                    {
                        return CellValue::Float64(f);
                    }
                    CellValue::Bytes(b)
                }
                ColumnType::MYSQL_TYPE_DECIMAL | ColumnType::MYSQL_TYPE_NEWDECIMAL => {
                    if let Ok(s) = std::str::from_utf8(&b)
                        && let Ok(dec) = Decimal::from_str(s.trim())
                    {
                        return CellValue::Decimal(dec);
                    }
                    match String::from_utf8(b) {
                        Ok(s) => CellValue::Str(s),
                        Err(e) => CellValue::Bytes(e.into_bytes()),
                    }
                }
                ColumnType::MYSQL_TYPE_BIT => {
                    if b.len() == 1 && col.column_length() == 1 {
                        CellValue::Bool(b[0] != 0)
                    } else {
                        CellValue::Bytes(b)
                    }
                }
                ColumnType::MYSQL_TYPE_DATE
                | ColumnType::MYSQL_TYPE_NEWDATE
                | ColumnType::MYSQL_TYPE_TIME
                | ColumnType::MYSQL_TYPE_TIME2
                | ColumnType::MYSQL_TYPE_DATETIME
                | ColumnType::MYSQL_TYPE_DATETIME2
                | ColumnType::MYSQL_TYPE_TIMESTAMP
                | ColumnType::MYSQL_TYPE_TIMESTAMP2
                | ColumnType::MYSQL_TYPE_JSON => match String::from_utf8(b) {
                    Ok(s) => CellValue::Str(s),
                    Err(e) => CellValue::Bytes(e.into_bytes()),
                },
                _ => {
                    // MySQL charset ID 63 is `binary` (BINARY/VARBINARY/BLOB).
                    if col.character_set() == 63 {
                        return CellValue::Bytes(b);
                    }
                    match String::from_utf8(b) {
                        Ok(s) => CellValue::Str(s),
                        Err(e) => CellValue::Bytes(e.into_bytes()),
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mask_and_extract_mysql_uri() {
        let uri = "mysql://admin:SuperSecret!@mysql.internal:3306/orders_db?sslmode=disable";
        let masked = mask_mysql_connection_string(uri);
        assert!(!masked.contains("SuperSecret!"));
        assert!(masked.contains("admin:********@mysql.internal:3306/orders_db"));
        assert_eq!(
            extract_mysql_database_name(uri).as_deref(),
            Some("orders_db")
        );
        assert_eq!(extract_mysql_server_name(uri), "mysql.internal");

        let opts = parse_mysql_opts("mariadb://u:p@127.0.0.1:3306/app?sslmode=disable").unwrap();
        assert_eq!(opts.ip_or_hostname(), "127.0.0.1");
        assert_eq!(opts.db_name(), Some("app"));
        assert!(opts.ssl_opts().is_none());
    }

    #[tokio::test]
    async fn test_mysql_connector_dialect_and_rejects_invalid_identifier() {
        let conn = MysqlConnector::new("mysql://root:pw@localhost:3306/test");
        assert_eq!(conn.dialect().name(), "mysql");
        let mut stream = conn.extract_table_batches("test.users; DROP TABLE users;--", 100);
        let first = stream.next().await.expect("error item");
        assert!(first.is_err());
    }
}
