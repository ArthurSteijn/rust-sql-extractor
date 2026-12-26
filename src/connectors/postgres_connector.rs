use crate::connectors::postgres_dialect::POSTGRES_DIALECT;
use crate::connectors::{Connector, SqlDialect};
use crate::types::{
    CellValue, ColumnSchema, ExtractedBatch, ExtractionMetadata, TableSchema, TypedRow,
};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use dotenvy::dotenv;
use futures::{TryStreamExt, stream, stream::BoxStream};
use rust_decimal::Decimal;
use std::env;
use std::error::Error as StdError;
use std::str::FromStr;
use std::sync::Arc;
use tokio_postgres::types::{FromSql, Kind, ToSql, Type};
use tokio_postgres::{Client, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Native pure-Rust PostgreSQL connector (feature-gated behind `postgres`).
pub struct PostgresConnector {
    pub conn_str: String,
}

impl PostgresConnector {
    pub fn new(conn_str: impl Into<String>) -> Self {
        Self {
            conn_str: conn_str.into(),
        }
    }

    /// Create a connector from `POSTGRES_CONN` or `DATABASE_URL` environment variables if present.
    pub fn from_env() -> Option<Self> {
        let _ = dotenv();
        for key in ["POSTGRES_CONN", "DATABASE_URL"] {
            if let Ok(s) = env::var(key)
                && !s.trim().is_empty()
            {
                return Some(Self::new(s));
            }
        }
        None
    }
}

/// Parse an optionally schema-qualified PostgreSQL table name (with optional double quotes)
/// into `(Option<schema>, table)`.
pub(crate) fn parse_pg_schema_and_table(input: &str) -> (Option<&str>, &str) {
    let trimmed = input.trim();
    if let Some((schema, table)) = trimmed.split_once('.') {
        let s = schema.trim().trim_matches('"');
        let t = table.trim().trim_matches('"');
        if !s.is_empty() {
            return (Some(s), t);
        }
        return (None, t);
    }
    let t = trimmed.trim_matches('"');
    (None, t)
}

/// Mask passwords in PostgreSQL URIs (`postgres://user:pass@host:5432/db?password=...`)
/// and libpq key-value connection strings (`host=... password=...`).
pub fn mask_postgres_connection_string(conn_str: &str) -> String {
    let trimmed = conn_str.trim();
    if let Some(scheme_pos) = trimmed.find("://") {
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
                    if let Some((k, _v)) = pair.split_once('=') {
                        if k.eq_ignore_ascii_case("password") || k.eq_ignore_ascii_case("pwd") {
                            format!("{}=********", k)
                        } else {
                            pair.to_string()
                        }
                    } else {
                        pair.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join("&")
        });
        return match masked_query {
            Some(q) => format!("{}://{masked_auth_path}?{q}", &trimmed[..scheme_pos]),
            None => format!("{}://{masked_auth_path}", &trimmed[..scheme_pos]),
        };
    }

    // Key-value libpq string (space-delimited tokens, values may be single-quoted)
    let mut out = Vec::new();
    for token in split_libpq_tokens(trimmed) {
        if let Some((k, _v)) = token.split_once('=') {
            let kt = k.trim();
            if kt.eq_ignore_ascii_case("password") || kt.eq_ignore_ascii_case("pwd") {
                out.push(format!("{}=********", kt));
            } else {
                out.push(token.to_string());
            }
        } else {
            out.push(token.to_string());
        }
    }
    out.join(" ")
}

/// Extract database name from a PostgreSQL URI or libpq key-value connection string.
pub fn extract_postgres_database_name(conn_str: &str) -> Option<String> {
    let trimmed = conn_str.trim();
    if let Some(scheme_pos) = trimmed.find("://") {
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
                    && (k.eq_ignore_ascii_case("dbname") || k.eq_ignore_ascii_case("database"))
                    && !v.is_empty()
                {
                    return Some(v.to_string());
                }
            }
        }
        return None;
    }

    for token in split_libpq_tokens(trimmed) {
        if let Some((k, v)) = token.split_once('=') {
            let kt = k.trim();
            if kt.eq_ignore_ascii_case("dbname") || kt.eq_ignore_ascii_case("database") {
                let db = unquote_libpq(v.trim());
                if !db.is_empty() {
                    return Some(db.to_string());
                }
            }
        }
    }
    None
}

/// Extract server host name from a PostgreSQL URI or libpq key-value connection string.
pub fn extract_postgres_server_name(conn_str: &str) -> String {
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
        return if host.is_empty() {
            "localhost".to_string()
        } else {
            host.to_string()
        };
    }

    for token in split_libpq_tokens(trimmed) {
        if let Some((k, v)) = token.split_once('=') {
            let kt = k.trim();
            if kt.eq_ignore_ascii_case("host") || kt.eq_ignore_ascii_case("hostaddr") {
                let h = unquote_libpq(v.trim());
                if !h.is_empty() {
                    return h.to_string();
                }
            }
        }
    }
    "localhost".to_string()
}

fn unquote_libpq(s: &str) -> &str {
    if ((s.starts_with('\'') && s.ends_with('\'')) || (s.starts_with('"') && s.ends_with('"')))
        && s.len() >= 2
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

fn split_libpq_tokens(s: &str) -> Vec<&str> {
    let mut tokens = Vec::new();
    let mut start = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;

    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_single => escaped = true,
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            c if c.is_whitespace() && !in_single && !in_double => {
                let tok = s[start..idx].trim();
                if !tok.is_empty() {
                    tokens.push(tok);
                }
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }
    if start < s.len() {
        let tok = s[start..].trim();
        if !tok.is_empty() {
            tokens.push(tok);
        }
    }
    tokens
}

/// Normalize `sslmode=verify-ca` / `sslmode=verify-full` to `sslmode=require` because
/// `tokio_postgres::Config::from_str` only recognizes `disable`, `prefer`, and `require`,
/// while `rustls` verifies certificates against the native root store whenever TLS is used.
fn normalize_pg_sslmode(conn_str: &str) -> String {
    let trimmed = conn_str.trim();
    if let Some(scheme_pos) = trimmed.find("://") {
        let after = &trimmed[scheme_pos + 3..];
        if let Some((base, query)) = after.split_once('?') {
            let new_query: Vec<String> = query
                .split('&')
                .map(|pair| {
                    if let Some((k, v)) = pair.split_once('=')
                        && k.eq_ignore_ascii_case("sslmode")
                        && (v.eq_ignore_ascii_case("verify-ca")
                            || v.eq_ignore_ascii_case("verify-full"))
                    {
                        return format!("{}=require", k);
                    }
                    pair.to_string()
                })
                .collect();
            return format!(
                "{}://{}?{}",
                &trimmed[..scheme_pos],
                base,
                new_query.join("&")
            );
        }
        return trimmed.to_string();
    }

    split_libpq_tokens(trimmed)
        .into_iter()
        .map(|tok| {
            if let Some((k, v)) = tok.split_once('=')
                && k.trim().eq_ignore_ascii_case("sslmode")
            {
                let val = unquote_libpq(v.trim());
                if val.eq_ignore_ascii_case("verify-ca") || val.eq_ignore_ascii_case("verify-full")
                {
                    return "sslmode=require".to_string();
                }
            }
            tok.to_string()
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn build_rustls_connector() -> Result<MakeRustlsConnect> {
    let mut root_store = rustls::RootCertStore::empty();
    let certs = rustls_native_certs::load_native_certs();
    for cert in certs.certs {
        let _ = root_store.add(cert);
    }
    // rustls 0.23.49 deprecated ring, kept for ring-only feature builds
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| anyhow!("Failed to initialize rustls protocol versions: {}", e))?
        .with_root_certificates(root_store)
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(tls_config))
}

async fn connect_client(conn_str: &str) -> Result<Client> {
    let normalized = normalize_pg_sslmode(conn_str);
    let config = tokio_postgres::Config::from_str(&normalized)
        .map_err(|e| anyhow!("Invalid PostgreSQL connection string: {}", e))?;
    let tls = build_rustls_connector()?;
    let (client, connection) = config
        .connect(tls)
        .await
        .map_err(|e| anyhow!("Failed to connect to PostgreSQL: {}", e))?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::error!("PostgreSQL connection error: {}", e);
        }
    });
    Ok(client)
}

#[async_trait]
impl Connector for PostgresConnector {
    fn dialect(&self) -> &dyn SqlDialect {
        &POSTGRES_DIALECT
    }

    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        let client = connect_client(&self.conn_str).await?;
        let (schema_name, table_name) = parse_pg_schema_and_table(table);

        let rows = if let Some(schema) = schema_name {
            let query = "SELECT column_name, data_type, is_nullable \
                         FROM information_schema.columns \
                         WHERE table_schema = $1 AND table_name = $2 \
                         ORDER BY ordinal_position";
            client.query(query, &[&schema, &table_name]).await?
        } else {
            let query = "SELECT column_name, data_type, is_nullable \
                         FROM information_schema.columns \
                         WHERE table_schema = current_schema() AND table_name = $1 \
                         ORDER BY ordinal_position";
            client.query(query, &[&table_name]).await?
        };

        let mut cols = Vec::with_capacity(rows.len());
        for row in rows {
            let name: &str = row.try_get(0).unwrap_or("");
            let sql_type: &str = row.try_get(1).unwrap_or("");
            let is_nullable: &str = row.try_get(2).unwrap_or("");
            cols.push(ColumnSchema {
                name: name.to_string(),
                sql_type: sql_type.to_string(),
                nullable: is_nullable.eq_ignore_ascii_case("YES"),
            });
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
        use futures::StreamExt;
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
        use futures::StreamExt;

        let conn_str = self.conn_str.clone();
        let table_name = table_name.to_string();
        let query = query.to_string();
        let (tx, rx) = tokio::sync::mpsc::channel(2);

        tokio::spawn(async move {
            let res = async {
                let client = connect_client(&conn_str).await?;
                let stream = client
                    .query_raw(&query, std::iter::empty::<&(dyn ToSql + Sync)>())
                    .await?;
                futures::pin_mut!(stream);

                let mut current_rows: Vec<TypedRow> = Vec::new();
                let mut shared_columns: Option<Arc<[String]>> = None;
                let mut batch_id = 0usize;
                let masked_source = mask_postgres_connection_string(&conn_str);

                while let Some(row) = stream.try_next().await? {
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
                    for (i, col) in row.columns().iter().enumerate() {
                        let val = convert_pg_value(&row, i, col.type_());
                        values.push(val);
                    }
                    current_rows.push(TypedRow::new(cols_arc, values));

                    if batch_size > 0 && current_rows.len() >= batch_size {
                        batch_id += 1;
                        let metadata = ExtractionMetadata {
                            source: masked_source.clone(),
                            started_at: Utc::now(),
                            finished_at: None,
                            batch_id: format!("pg-batch-{}", batch_id),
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
                        batch_id: format!("pg-batch-{}", batch_id),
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
        use crate::connectors::postgres_arrow::{
            PgBinaryCopyParser, PgRowBatchBuilder, is_copy_eligible_query,
        };
        use futures::StreamExt;

        let conn_str = self.conn_str.clone();
        let query = query.to_string();
        let effective_batch_size = if batch_size == 0 { 100_000 } else { batch_size };
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::spawn(async move {
            let res: Result<()> = async {
                let client = connect_client(&conn_str).await?;
                let stmt = client.prepare(&query).await?;
                let cols = stmt.columns();
                if cols.is_empty() {
                    return Ok(());
                }

                let mut builder = PgRowBatchBuilder::from_columns(cols, effective_batch_size);
                let mut used_copy = false;

                if let Some(copy_body) = is_copy_eligible_query(&query) {
                    let copy_sql = format!("COPY ({}) TO STDOUT (FORMAT binary)", copy_body);
                    match client.copy_out(&copy_sql).await {
                        Ok(copy_stream) => {
                            used_copy = true;
                            futures::pin_mut!(copy_stream);
                            let mut parser = PgBinaryCopyParser::new();

                            while let Some(chunk_res) = copy_stream.try_next().await? {
                                parser.push_chunk(&chunk_res, &mut builder)?;
                                if builder.len() >= effective_batch_size {
                                    let rb = builder.finish_batch()?;
                                    if tx.send(Ok(rb)).await.is_err() {
                                        return Ok(());
                                    }
                                }
                            }
                            parser.finish()?;
                        }
                        Err(e) => {
                            tracing::debug!(
                                "Binary COPY unavailable for query, falling back to query_raw: {}",
                                e
                            );
                        }
                    }
                }

                if !used_copy {
                    let row_stream = client
                        .query_raw(&stmt, std::iter::empty::<&(dyn ToSql + Sync)>())
                        .await?;
                    futures::pin_mut!(row_stream);
                    while let Some(row) = row_stream.try_next().await? {
                        builder.append_row(&row)?;
                        if builder.len() >= effective_batch_size {
                            let rb = builder.finish_batch()?;
                            if tx.send(Ok(rb)).await.is_err() {
                                return Ok(());
                            }
                        }
                    }
                }

                if !builder.is_empty() {
                    let rb = builder.finish_batch()?;
                    let _ = tx.send(Ok(rb)).await;
                }
                Ok(())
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

/// Raw wire fallback for custom enums, domains, `NUMERIC` `NaN`/`Infinity`, `"char"`, and unknown types.
pub(crate) struct RawPgFallback(pub(crate) Vec<u8>);

impl<'a> FromSql<'a> for RawPgFallback {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn StdError + Sync + Send>> {
        Ok(RawPgFallback(raw.to_vec()))
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }
}

fn serialize_array<'a, T: serde::Serialize + FromSql<'a>>(row: &'a Row, idx: usize) -> CellValue {
    match row.try_get::<_, Option<Vec<Option<T>>>>(idx) {
        Ok(Some(v)) => serde_json::to_string(&v)
            .map(CellValue::Str)
            .unwrap_or(CellValue::Null),
        Ok(None) => CellValue::Null,
        Err(_) => CellValue::Null,
    }
}

pub(crate) fn decode_special_pg_numeric(raw: &[u8]) -> Option<&'static str> {
    if raw.len() >= 8 {
        let sign = u16::from_be_bytes([raw[4], raw[5]]);
        return match sign {
            0xC000 => Some("NaN"),
            0xD000 => Some("Infinity"),
            0xF000 => Some("-Infinity"),
            _ => None,
        };
    }
    None
}

fn convert_pg_value(row: &Row, idx: usize, col_type: &Type) -> CellValue {
    match *col_type {
        Type::BOOL => row
            .try_get::<_, Option<bool>>(idx)
            .ok()
            .flatten()
            .map(CellValue::Bool)
            .unwrap_or(CellValue::Null),
        Type::INT2 => row
            .try_get::<_, Option<i16>>(idx)
            .ok()
            .flatten()
            .map(|v| CellValue::Int64(v as i64))
            .unwrap_or(CellValue::Null),
        Type::INT4 => row
            .try_get::<_, Option<i32>>(idx)
            .ok()
            .flatten()
            .map(|v| CellValue::Int64(v as i64))
            .unwrap_or(CellValue::Null),
        Type::INT8 => row
            .try_get::<_, Option<i64>>(idx)
            .ok()
            .flatten()
            .map(CellValue::Int64)
            .unwrap_or(CellValue::Null),
        Type::OID => row
            .try_get::<_, Option<u32>>(idx)
            .ok()
            .flatten()
            .map(|v| CellValue::Int64(v as i64))
            .unwrap_or(CellValue::Null),
        Type::FLOAT4 => row
            .try_get::<_, Option<f32>>(idx)
            .ok()
            .flatten()
            .map(|v| CellValue::Float64(v as f64))
            .unwrap_or(CellValue::Null),
        Type::FLOAT8 => row
            .try_get::<_, Option<f64>>(idx)
            .ok()
            .flatten()
            .map(CellValue::Float64)
            .unwrap_or(CellValue::Null),
        Type::NUMERIC => match row.try_get::<_, Option<Decimal>>(idx) {
            Ok(Some(d)) => CellValue::Decimal(d),
            Ok(None) => CellValue::Null,
            Err(_) => match row.try_get::<_, Option<RawPgFallback>>(idx) {
                Ok(Some(raw)) => {
                    if let Some(special) = decode_special_pg_numeric(&raw.0) {
                        CellValue::Str(special.to_string())
                    } else {
                        CellValue::Bytes(raw.0)
                    }
                }
                _ => CellValue::Null,
            },
        },
        Type::BYTEA => row
            .try_get::<_, Option<Vec<u8>>>(idx)
            .ok()
            .flatten()
            .map(CellValue::Bytes)
            .unwrap_or(CellValue::Null),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => row
            .try_get::<_, Option<String>>(idx)
            .ok()
            .flatten()
            .map(CellValue::Str)
            .unwrap_or(CellValue::Null),
        Type::UUID => row
            .try_get::<_, Option<uuid::Uuid>>(idx)
            .ok()
            .flatten()
            .map(|u| CellValue::Str(u.to_string()))
            .unwrap_or(CellValue::Null),
        Type::JSON | Type::JSONB => row
            .try_get::<_, Option<serde_json::Value>>(idx)
            .ok()
            .flatten()
            .map(|v| CellValue::Str(v.to_string()))
            .unwrap_or(CellValue::Null),
        Type::DATE => row
            .try_get::<_, Option<NaiveDate>>(idx)
            .ok()
            .flatten()
            .map(|d| CellValue::Str(d.format("%Y-%m-%d").to_string()))
            .unwrap_or(CellValue::Null),
        Type::TIME => row
            .try_get::<_, Option<NaiveTime>>(idx)
            .ok()
            .flatten()
            .map(|t| CellValue::Str(t.format("%H:%M:%S%.f").to_string()))
            .unwrap_or(CellValue::Null),
        Type::TIMESTAMP => row
            .try_get::<_, Option<NaiveDateTime>>(idx)
            .ok()
            .flatten()
            .map(|dt| CellValue::Str(dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string()))
            .unwrap_or(CellValue::Null),
        Type::TIMESTAMPTZ => row
            .try_get::<_, Option<DateTime<Utc>>>(idx)
            .ok()
            .flatten()
            .map(|dt| CellValue::Str(dt.to_rfc3339()))
            .unwrap_or(CellValue::Null),
        Type::TEXT_ARRAY | Type::VARCHAR_ARRAY => serialize_array::<String>(row, idx),
        Type::INT4_ARRAY => serialize_array::<i32>(row, idx),
        Type::INT8_ARRAY => serialize_array::<i64>(row, idx),
        Type::FLOAT8_ARRAY => serialize_array::<f64>(row, idx),
        Type::BOOL_ARRAY => serialize_array::<bool>(row, idx),
        Type::UUID_ARRAY => match row.try_get::<_, Option<Vec<Option<uuid::Uuid>>>>(idx) {
            Ok(Some(v)) => {
                let strs: Vec<Option<String>> =
                    v.into_iter().map(|o| o.map(|u| u.to_string())).collect();
                serde_json::to_string(&strs)
                    .map(CellValue::Str)
                    .unwrap_or(CellValue::Null)
            }
            _ => CellValue::Null,
        },
        _ => match row.try_get::<_, Option<RawPgFallback>>(idx) {
            Ok(Some(raw)) => {
                if matches!(col_type.kind(), Kind::Enum(_))
                    || *col_type == Type::CHAR
                    || std::str::from_utf8(&raw.0).is_ok_and(|s| {
                        !s.chars()
                            .any(|c| c.is_control() && c != '\n' && c != '\r' && c != '\t')
                    })
                {
                    match String::from_utf8(raw.0) {
                        Ok(s) => CellValue::Str(s),
                        Err(e) => CellValue::Bytes(e.into_bytes()),
                    }
                } else {
                    CellValue::Bytes(raw.0)
                }
            }
            _ => CellValue::Null,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[test]
    fn test_mask_postgres_connection_string() {
        let masked_uri = mask_postgres_connection_string(
            "postgresql://admin:SuperSecret!@db.example.com:5432/analytics?sslmode=require&password=extra",
        );
        assert!(!masked_uri.contains("SuperSecret!"));
        assert!(!masked_uri.contains("extra"));
        assert!(masked_uri.contains("admin:********@db.example.com:5432/analytics"));
        assert!(masked_uri.contains("password=********"));

        let masked_kv = mask_postgres_connection_string(
            "host=localhost port=5432 dbname=app user=pg password=mysecret",
        );
        assert!(!masked_kv.contains("mysecret"));
        assert!(masked_kv.contains("password=********"));
        assert!(masked_kv.contains("dbname=app"));
    }

    #[test]
    fn test_extract_postgres_database_and_server_name() {
        let uri = "postgres://user:pw@pg.internal:5432/orders_db?sslmode=require";
        assert_eq!(
            extract_postgres_database_name(uri).as_deref(),
            Some("orders_db")
        );
        assert_eq!(extract_postgres_server_name(uri), "pg.internal");

        let kv = "host=10.0.0.5 dbname='Sales DB' user=postgres";
        assert_eq!(
            extract_postgres_database_name(kv).as_deref(),
            Some("Sales DB")
        );
        assert_eq!(extract_postgres_server_name(kv), "10.0.0.5");
    }

    #[test]
    fn test_normalize_pg_sslmode() {
        assert_eq!(
            normalize_pg_sslmode("postgres://u:p@h:5432/db?sslmode=verify-full"),
            "postgres://u:p@h:5432/db?sslmode=require"
        );
        assert_eq!(
            normalize_pg_sslmode("host=h dbname=db sslmode=verify-ca"),
            "host=h dbname=db sslmode=require"
        );
        assert_eq!(
            normalize_pg_sslmode("postgres://u:p@h:5432/db?sslmode=disable"),
            "postgres://u:p@h:5432/db?sslmode=disable"
        );
    }

    #[test]
    fn test_parse_pg_schema_and_table() {
        assert_eq!(parse_pg_schema_and_table("users"), (None, "users"));
        assert_eq!(
            parse_pg_schema_and_table("public.orders"),
            (Some("public"), "orders")
        );
        assert_eq!(
            parse_pg_schema_and_table("\"Sales\".\"OrderItems\""),
            (Some("Sales"), "OrderItems")
        );
    }

    #[tokio::test]
    async fn test_postgres_connector_dialect_and_rejects_invalid_identifier() {
        let conn = PostgresConnector::new("postgresql://postgres:pw@localhost:5432/test");
        assert_eq!(conn.dialect().name(), "postgres");
        let mut stream = conn.extract_table_batches("public.users; DROP TABLE users;--", 100);
        let first = stream.next().await.expect("error item");
        assert!(first.is_err());
    }

    #[cfg(any(feature = "delta", feature = "adbc"))]
    #[tokio::test]
    async fn test_postgres_connector_supports_arrow_stream_and_rejects_bad_identifier() {
        let conn = PostgresConnector::new("postgresql://postgres:pw@localhost:5432/test");
        assert!(conn.supports_arrow_stream());
        let mut arrow_stream = conn
            .extract_table_record_batches("public.users; DROP TABLE users;--", 100)
            .expect("PostgresConnector supports Arrow streaming");
        let first = arrow_stream.next().await.expect("error item");
        assert!(first.is_err());
    }
}
