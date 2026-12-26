use crate::connectors::mssql_dialect::MSSQL_DIALECT;
use crate::connectors::mysql_dialect::MYSQL_DIALECT;
use crate::connectors::oracle_dialect::ORACLE_DIALECT;
use crate::connectors::postgres_dialect::POSTGRES_DIALECT;
use crate::connectors::sqlite_dialect::SQLITE_DIALECT;
use crate::connectors::{Connector, SqlDialect};
use crate::types::{ColumnSchema, ExtractedBatch, ExtractionMetadata, TableSchema};
use adbc_core::options::{AdbcVersion, OptionDatabase, OptionValue};
use adbc_core::{Connection, Database, Driver, LOAD_FLAG_DEFAULT, Statement};
use adbc_driver_manager::ManagedDriver;
use anyhow::{Context, Result, anyhow};
use arrow_array::RecordBatch;
use arrow_json::WriterBuilder;
use arrow_json::writer::LineDelimited;
use async_trait::async_trait;
use chrono::Utc;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;

/// Configuration required to load and connect to an ADBC driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdbcConfig {
    /// Driver manifest name (e.g. `"mssql"`, `"postgresql"`) or shared library path.
    pub driver: String,
    /// Target database URI or driver-specific connection string passed via `OptionDatabase::Uri`.
    pub uri: String,
    /// Optional custom C entrypoint symbol (for non-standard driver shared libraries).
    pub entrypoint: Option<String>,
    /// Extra database options passed via `OptionDatabase::Other(key)`.
    pub options: HashMap<String, String>,
}

/// Parse an ADBC connection string into [`AdbcConfig`].
///
/// Supported formats:
/// 1. `adbc://<driver>?uri=<encoded-uri>&entrypoint=<sym>&<opt>=<val>`
/// 2. Semicolon key-value pairs: `driver=<name_or_path>;uri=<uri>;entrypoint=<sym>;...`
/// 3. Raw driver URI (e.g. `sqlserver://...`, `postgresql://...`) when `driver_override` is supplied.
pub fn parse_adbc_connection_string(
    conn_str: &str,
    driver_override: Option<&str>,
) -> Result<AdbcConfig> {
    let trimmed = conn_str.trim();
    if trimmed.is_empty() {
        return Err(anyhow!("ADBC connection string cannot be empty"));
    }

    // Format 1: adbc://<driver>?uri=...
    if let Some(rest) = strip_prefix_ignore_ascii_case(trimmed, "adbc://") {
        let (driver_part, query_part) = rest.split_once('?').unwrap_or((rest, ""));
        let driver_from_url = driver_part.trim_end_matches('/').trim();
        let driver = driver_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(driver_from_url);
        if driver.is_empty() {
            return Err(anyhow!(
                "ADBC URI must specify a driver (e.g. adbc://mssql?uri=...)"
            ));
        }

        let mut uri = None;
        let mut entrypoint = None;
        let mut options = HashMap::new();

        for pair in query_part.split('&').filter(|p| !p.is_empty()) {
            let (raw_k, raw_v) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(raw_k);
            let val = percent_decode(raw_v);
            if key.eq_ignore_ascii_case("uri") {
                uri = Some(val);
            } else if key.eq_ignore_ascii_case("entrypoint") {
                if !val.is_empty() {
                    entrypoint = Some(val);
                }
            } else {
                options.insert(key, val);
            }
        }

        let uri = uri.ok_or_else(|| {
            anyhow!("ADBC URI 'adbc://{driver}?...' must include a 'uri=' query parameter")
        })?;

        return Ok(AdbcConfig {
            driver: driver.to_string(),
            uri,
            entrypoint,
            options,
        });
    }

    // Format 2: semicolon-delimited key=value pairs containing driver=... or uri=...
    let segments = split_semicolon_segments(trimmed);
    let mut driver = driver_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let mut uri: Option<String> = None;
    let mut entrypoint: Option<String> = None;
    let mut options = HashMap::new();
    let mut has_kv_driver_or_uri = false;

    for seg in &segments {
        if let Some((raw_k, raw_v)) = seg.split_once('=') {
            let key = raw_k.trim();
            let val = unquote(raw_v.trim());
            if key.eq_ignore_ascii_case("driver") {
                has_kv_driver_or_uri = true;
                if driver.is_none() && !val.is_empty() {
                    driver = Some(val.to_string());
                }
            } else if key.eq_ignore_ascii_case("uri") {
                has_kv_driver_or_uri = true;
                if !val.is_empty() {
                    uri = Some(val.to_string());
                }
            } else if key.eq_ignore_ascii_case("entrypoint") {
                if !val.is_empty() {
                    entrypoint = Some(val.to_string());
                }
            } else if !key.is_empty() {
                options.insert(key.to_string(), val.to_string());
            }
        }
    }

    if has_kv_driver_or_uri {
        let driver = driver.ok_or_else(|| {
            anyhow!("ADBC connection string requires 'driver=<name_or_path>' or --adbc-driver")
        })?;
        // If `uri=` was omitted in a semicolon ADO-like string (e.g. `driver=mssql;Server=...`),
        // pass the remaining connection string without `driver=` as `uri`.
        let final_uri = uri.unwrap_or_else(|| {
            segments
                .iter()
                .filter(|seg| {
                    seg.split_once('=')
                        .map(|(k, _)| {
                            let kt = k.trim();
                            !kt.eq_ignore_ascii_case("driver")
                                && !kt.eq_ignore_ascii_case("entrypoint")
                        })
                        .unwrap_or(true)
                })
                .copied()
                .collect::<Vec<_>>()
                .join(";")
        });
        let final_options = if final_uri.contains(';') {
            HashMap::new()
        } else {
            options
        };
        return Ok(AdbcConfig {
            driver,
            uri: final_uri,
            entrypoint,
            options: final_options,
        });
    }

    // Format 3: raw driver URI (e.g. sqlserver://...) paired with --adbc-driver
    let driver = driver.ok_or_else(|| {
        anyhow!(
            "Raw ADBC connection URI requires --adbc-driver (or use 'driver=<name>;uri=<uri>' / 'adbc://<driver>?uri=...')"
        )
    })?;
    Ok(AdbcConfig {
        driver,
        uri: trimmed.to_string(),
        entrypoint: None,
        options: HashMap::new(),
    })
}

/// Mask credentials in ADBC connection strings (URL userinfo, query params, and key=value segments).
pub fn mask_adbc_connection_string(conn_str: &str) -> String {
    let masked_segments = split_semicolon_segments(conn_str)
        .into_iter()
        .map(|seg| {
            if let Some((k, v)) = seg.split_once('=') {
                let kt = k.trim();
                if is_secret_key(kt) {
                    format!("{}=********", kt)
                } else {
                    format!("{}={}", kt, mask_uri_secrets(v.trim()))
                }
            } else {
                mask_uri_secrets(seg)
            }
        })
        .collect::<Vec<_>>();

    if masked_segments.len() > 1 {
        let mut out = masked_segments.join(";");
        if conn_str.trim_end().ends_with(';') {
            out.push(';');
        }
        out
    } else {
        mask_uri_secrets(conn_str.trim())
    }
}

/// Best-effort extraction of database name from an ADBC connection string.
pub fn extract_adbc_database_name(conn_str: &str) -> Option<String> {
    if let Ok(cfg) = parse_adbc_connection_string(conn_str, Some("auto")) {
        if let Some(db) = cfg
            .options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("database"))
            .map(|(_, v)| v.clone())
            .filter(|v| !v.is_empty())
        {
            return Some(db);
        }
        if let Some(db) = extract_db_from_uri_or_ado(&cfg.uri) {
            return Some(db);
        }
    }
    extract_db_from_uri_or_ado(conn_str)
}

/// Convert an Apache Arrow [`RecordBatch`] into JSON object rows suitable for `ExtractedBatch`.
/// Preserves explicit JSON `null` keys for every column in the schema.
pub fn record_batch_to_json_rows(batch: &RecordBatch) -> Result<Vec<Value>> {
    if batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let mut buf = Vec::new();
    {
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, LineDelimited>(&mut buf);
        writer.write(batch)?;
        writer.finish()?;
    }
    let text = String::from_utf8(buf).context("Arrow JSON output was not valid UTF-8")?;
    let mut rows = Vec::with_capacity(batch.num_rows());
    for line in text.lines() {
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            rows.push(serde_json::from_str::<Value>(trimmed)?);
        }
    }
    Ok(rows)
}

/// Apache Arrow ADBC connector (feature-gated behind `adbc`).
///
/// Loads an ADBC driver dynamically via `adbc_driver_manager` and executes
/// queries on a blocking thread pool while streaming Arrow `RecordBatch`es back
/// asynchronously over a bounded Tokio channel.
pub struct AdbcConnector {
    config: AdbcConfig,
    masked_source: String,
}

impl AdbcConnector {
    pub fn new(config: AdbcConfig) -> Self {
        let masked_source = mask_adbc_connection_string(&config.uri);
        Self {
            config,
            masked_source,
        }
    }

    pub fn from_connection_string(conn_str: &str, driver_override: Option<&str>) -> Result<Self> {
        let config = parse_adbc_connection_string(conn_str, driver_override)?;
        let masked_source = mask_adbc_connection_string(conn_str);
        Ok(Self {
            config,
            masked_source,
        })
    }

    pub fn config(&self) -> &AdbcConfig {
        &self.config
    }

    fn load_driver(config: &AdbcConfig) -> Result<ManagedDriver> {
        let is_explicit_path = config.driver.contains('/')
            || config.driver.contains('\\')
            || config.driver.ends_with(".dll")
            || config.driver.ends_with(".so")
            || config.driver.ends_with(".dylib");

        let entrypoint = config.entrypoint.as_deref().map(str::as_bytes);

        if is_explicit_path {
            ManagedDriver::load_dynamic_from_filename(
                Path::new(&config.driver),
                entrypoint,
                AdbcVersion::default(),
            )
            .map_err(|e| anyhow!("Failed to load ADBC driver '{}': {}", config.driver, e))
        } else {
            ManagedDriver::load_from_name(
                &config.driver,
                entrypoint,
                AdbcVersion::default(),
                LOAD_FLAG_DEFAULT,
                None,
            )
            .map_err(|e| anyhow!("Failed to load ADBC driver '{}': {}", config.driver, e))
        }
    }

    fn open_connection(config: &AdbcConfig) -> Result<adbc_driver_manager::ManagedConnection> {
        let mut driver = Self::load_driver(config)?;
        let mut opts: Vec<(OptionDatabase, OptionValue)> =
            vec![(OptionDatabase::Uri, OptionValue::String(config.uri.clone()))];
        for (k, v) in &config.options {
            opts.push((
                OptionDatabase::Other(k.clone()),
                OptionValue::String(v.clone()),
            ));
        }
        let db = driver
            .new_database_with_opts(opts)
            .map_err(|e| anyhow!("Failed to initialize ADBC database: {}", e))?;
        db.new_connection()
            .map_err(|e| anyhow!("Failed to open ADBC connection: {}", e))
    }
}

#[async_trait]
impl Connector for AdbcConnector {
    fn dialect(&self) -> &dyn SqlDialect {
        let driver_lower = self.config.driver.to_ascii_lowercase();
        let uri_lower = self.config.uri.trim().to_ascii_lowercase();
        if driver_lower.contains("postgres")
            || uri_lower.starts_with("postgres://")
            || uri_lower.starts_with("postgresql://")
        {
            &POSTGRES_DIALECT
        } else if driver_lower.contains("mysql")
            || driver_lower.contains("mariadb")
            || uri_lower.starts_with("mysql://")
            || uri_lower.starts_with("mariadb://")
        {
            &MYSQL_DIALECT
        } else if driver_lower.contains("sqlite") || uri_lower.starts_with("sqlite:") {
            &SQLITE_DIALECT
        } else if driver_lower.contains("oracle")
            || uri_lower.starts_with("oracle://")
            || uri_lower.starts_with("oracles://")
        {
            &ORACLE_DIALECT
        } else {
            &MSSQL_DIALECT
        }
    }

    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        let config = self.config.clone();
        let table_owned = table.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = Self::open_connection(&config)?;
            let (db_schema, table_name) = parse_qualified_table(&table_owned);
            let arrow_schema = conn
                .get_table_schema(None, db_schema.as_deref(), &table_name)
                .map_err(|e| {
                    anyhow!("ADBC get_table_schema failed for '{}': {}", table_owned, e)
                })?;
            let columns = arrow_schema
                .fields()
                .iter()
                .map(|field| ColumnSchema {
                    name: field.name().clone(),
                    sql_type: format!("{:?}", field.data_type()),
                    nullable: field.is_nullable(),
                })
                .collect();
            Ok(TableSchema {
                name: table_owned,
                columns,
            })
        })
        .await
        .map_err(|e| anyhow!("ADBC schema discovery task panicked: {}", e))?
    }

    fn supports_arrow_stream(&self) -> bool {
        true
    }

    fn query_record_batches(
        &self,
        _table_name: &str,
        query: &str,
        _batch_size: usize,
    ) -> Option<BoxStream<'static, Result<RecordBatch>>> {
        let config = self.config.clone();
        let query = query.to_string();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let res: Result<()> = (|| {
                let mut conn = Self::open_connection(&config)?;
                let mut stmt = conn
                    .new_statement()
                    .map_err(|e| anyhow!("ADBC new_statement failed: {}", e))?;
                stmt.set_sql_query(&query)
                    .map_err(|e| anyhow!("ADBC set_sql_query failed: {}", e))?;
                let reader = stmt
                    .execute()
                    .map_err(|e| anyhow!("ADBC execute failed: {}", e))?;
                for batch_res in reader {
                    let batch = batch_res.map_err(|e| anyhow!("ADBC Arrow stream error: {}", e))?;
                    if tx.blocking_send(Ok(batch)).is_err() {
                        return Ok(());
                    }
                }
                Ok(())
            })();

            if let Err(e) = res {
                let _ = tx.blocking_send(Err(e));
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
        let Some(arrow_stream) = self.query_record_batches(table_name, query, batch_size) else {
            return stream::once(async {
                Err(anyhow!("ADBC connector failed to initialize Arrow stream"))
            })
            .boxed();
        };
        let table = table_name.to_string();
        let masked_source = self.masked_source.clone();

        arrow_stream
            .enumerate()
            .map(move |(idx, batch_res)| {
                let record_batch = batch_res?;
                let rows = record_batch_to_json_rows(&record_batch)?;
                let metadata = ExtractionMetadata {
                    source: masked_source.clone(),
                    started_at: Utc::now(),
                    finished_at: None,
                    batch_id: format!("adbc-batch-{}", idx + 1),
                };
                ExtractedBatch::from_json_rows(table.clone(), rows, metadata)
            })
            .boxed()
    }
}

fn strip_prefix_ignore_ascii_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            )
        {
            out.push(((hi << 4) | lo) as u8);
            i += 3;
            continue;
        }
        if bytes[i] == b'+' {
            out.push(b' ');
        } else {
            out.push(bytes[i]);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn unquote(s: &str) -> &str {
    if ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
        && s.len() >= 2
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

fn split_semicolon_segments(s: &str) -> Vec<&str> {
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

fn is_secret_key(k: &str) -> bool {
    k.eq_ignore_ascii_case("password")
        || k.eq_ignore_ascii_case("pwd")
        || k.eq_ignore_ascii_case("secret")
        || k.eq_ignore_ascii_case("token")
        || k.eq_ignore_ascii_case("access_token")
}

fn mask_uri_secrets(uri: &str) -> String {
    let Some(scheme_pos) = uri.find("://") else {
        return uri.to_string();
    };
    let after_scheme = &uri[scheme_pos + 3..];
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
                if let Some((k, v)) = pair.split_once('=') {
                    if is_secret_key(k) {
                        format!("{}=********", k)
                    } else if k.eq_ignore_ascii_case("uri") {
                        format!("{}={}", k, mask_uri_secrets(&percent_decode(v)))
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

    match masked_query {
        Some(q) => format!("{}://{masked_auth_path}?{q}", &uri[..scheme_pos]),
        None => format!("{}://{masked_auth_path}", &uri[..scheme_pos]),
    }
}

fn extract_db_from_uri_or_ado(s: &str) -> Option<String> {
    for seg in split_semicolon_segments(s) {
        if let Some((k, v)) = seg.split_once('=') {
            let kt = k.trim();
            if kt.eq_ignore_ascii_case("database") || kt.eq_ignore_ascii_case("initial catalog") {
                let db = unquote(v.trim());
                if !db.is_empty() {
                    return Some(db.to_string());
                }
            }
        }
    }
    if let Some((_, q)) = s.split_once('?') {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && k.eq_ignore_ascii_case("database")
            {
                let decoded = percent_decode(v);
                if !decoded.is_empty() {
                    return Some(decoded);
                }
            }
        }
    }
    if let Some(scheme_pos) = s.find("://") {
        let after = &s[scheme_pos + 3..];
        let no_query = after.split('?').next().unwrap_or("");
        if let Some((_, path)) = no_query.split_once('/') {
            let db = path.trim_matches('/');
            if !db.is_empty() {
                return Some(db.to_string());
            }
        }
    }
    None
}

fn parse_qualified_table(input: &str) -> (Option<String>, String) {
    let strip_ident = |s: &str| {
        s.trim()
            .trim_start_matches(['[', '"', '`'])
            .trim_end_matches([']', '"', '`'])
            .to_string()
    };
    let trimmed = input.trim();
    if let Some((schema, table)) = trimmed.split_once('.') {
        let s = strip_ident(schema);
        let t = strip_ident(table);
        if !s.is_empty() {
            return (Some(s), t);
        }
        return (None, t);
    }
    (None, strip_ident(trimmed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{BooleanArray, Int32Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn test_parse_adbc_connection_string_formats() {
        let cfg1 = parse_adbc_connection_string(
            "adbc://mssql?uri=sqlserver%3A%2F%2Fsa%3Apass%40localhost%3A1433%3Fdatabase%3DAppDB",
            None,
        )
        .unwrap();
        assert_eq!(cfg1.driver, "mssql");
        assert_eq!(
            cfg1.uri,
            "sqlserver://sa:pass@localhost:1433?database=AppDB"
        );

        let cfg2 = parse_adbc_connection_string(
            "driver=postgresql;uri=postgresql://user:secret@db:5432/analytics",
            None,
        )
        .unwrap();
        assert_eq!(cfg2.driver, "postgresql");
        assert_eq!(cfg2.uri, "postgresql://user:secret@db:5432/analytics");

        let cfg3 = parse_adbc_connection_string(
            "sqlserver://sa:secret@localhost:1433?database=TestDB",
            Some("mssql"),
        )
        .unwrap();
        assert_eq!(cfg3.driver, "mssql");
        assert_eq!(
            cfg3.uri,
            "sqlserver://sa:secret@localhost:1433?database=TestDB"
        );

        assert!(
            parse_adbc_connection_string("sqlserver://localhost:1433", None).is_err(),
            "Raw URI without driver_override must fail"
        );
    }

    #[test]
    fn test_mask_adbc_connection_string_redacts_secrets() {
        let masked_kv = mask_adbc_connection_string(
            "driver=mssql;uri=sqlserver://sa:SuperSecret123@localhost:1433?database=Sales&password=AlsoSecret",
        );
        assert!(!masked_kv.contains("SuperSecret123"));
        assert!(!masked_kv.contains("AlsoSecret"));
        assert!(masked_kv.contains("sa:********@localhost:1433"));
        assert!(masked_kv.contains("password=********"));

        let masked_adbc = mask_adbc_connection_string(
            "adbc://mssql?uri=sqlserver%3A%2F%2Fadmin%3ATopSecret%40db.local%3A1433",
        );
        assert!(!masked_adbc.contains("TopSecret"));
        assert!(masked_adbc.contains("admin:********@db.local:1433"));
    }

    #[test]
    fn test_extract_adbc_database_name() {
        assert_eq!(
            extract_adbc_database_name(
                "driver=mssql;uri=sqlserver://sa:pw@localhost:1433?database=AdventureWorksLT"
            )
            .as_deref(),
            Some("AdventureWorksLT")
        );
        assert_eq!(
            extract_adbc_database_name("driver=postgresql;uri=postgresql://u:p@host:5432/mydb")
                .as_deref(),
            Some("mydb")
        );
    }

    #[test]
    fn test_record_batch_to_json_rows_all_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("active", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("Alice"), None])),
                Arc::new(BooleanArray::from(vec![true, false])),
            ],
        )
        .unwrap();

        let rows = record_batch_to_json_rows(&batch).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], 1);
        assert_eq!(rows[0]["name"], "Alice");
        assert_eq!(rows[0]["active"], true);
        assert!(rows[1].as_object().unwrap().contains_key("name"));
        assert!(rows[1]["name"].is_null());
    }

    #[tokio::test]
    async fn test_adbc_extract_table_batches_rejects_invalid_identifier() {
        let conn = AdbcConnector::from_connection_string(
            "driver=mssql;uri=sqlserver://sa:pw@localhost:1433?database=test",
            None,
        )
        .unwrap();
        let mut stream = conn.extract_table_batches("dbo.Users; DROP TABLE Users;--", 100);
        let first = stream.next().await.expect("error item");
        assert!(first.is_err());

        let mut arrow_stream = conn
            .extract_table_record_batches("dbo.Users; DROP TABLE Users;--", 100)
            .expect("ADBC supports arrow stream");
        let first_arrow = arrow_stream.next().await.expect("error item");
        assert!(first_arrow.is_err());
    }

    #[test]
    fn test_adbc_connector_selects_dialect_by_driver_and_uri() {
        let pg_conn = AdbcConnector::from_connection_string(
            "driver=postgresql;uri=postgresql://user:pw@localhost:5432/analytics",
            None,
        )
        .unwrap();
        assert_eq!(pg_conn.dialect().name(), "postgres");
        assert!(pg_conn.dialect().supports_ctid_partitioning());
        assert_eq!(
            pg_conn
                .dialect()
                .quote_table_identifier("public.orders")
                .unwrap(),
            "\"public\".\"orders\""
        );

        let mssql_conn = AdbcConnector::from_connection_string(
            "driver=mssql;uri=sqlserver://sa:pw@localhost:1433?database=test",
            None,
        )
        .unwrap();
        assert_eq!(mssql_conn.dialect().name(), "mssql");
        assert_eq!(
            mssql_conn
                .dialect()
                .quote_table_identifier("dbo.orders")
                .unwrap(),
            "[dbo].[orders]"
        );

        let mysql_conn = AdbcConnector::from_connection_string(
            "driver=mysql;uri=mysql://root:pw@localhost:3306/app",
            None,
        )
        .unwrap();
        assert_eq!(mysql_conn.dialect().name(), "mysql");
        assert_eq!(
            mysql_conn
                .dialect()
                .quote_table_identifier("app.orders")
                .unwrap(),
            "`app`.`orders`"
        );

        let sqlite_conn =
            AdbcConnector::from_connection_string("driver=sqlite;uri=sqlite://./local.db", None)
                .unwrap();
        assert_eq!(sqlite_conn.dialect().name(), "sqlite");
        assert_eq!(
            sqlite_conn
                .dialect()
                .quote_table_identifier("main.orders")
                .unwrap(),
            "\"main\".\"orders\""
        );

        let oracle_conn = AdbcConnector::from_connection_string(
            "driver=oracle;uri=oracle://user:pw@localhost:1521/FREEPDB1",
            None,
        )
        .unwrap();
        assert_eq!(oracle_conn.dialect().name(), "oracle");
        assert!(oracle_conn.dialect().supports_rowid_partitioning());
        assert_eq!(
            oracle_conn
                .dialect()
                .quote_table_identifier("APP.ORDERS")
                .unwrap(),
            "\"APP\".\"ORDERS\""
        );
    }
}
