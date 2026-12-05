//! Shared test helpers for integration tests.
//!
//! Usage: add `mod common;` at the top of each integration test file.

#![allow(dead_code)]

use anyhow::Result;
use std::collections::HashMap;
use std::env;
use std::path::PathBuf;
use tokio::fs;

/// Load `.env` and return the `MSSQL_CONN` value, or `None` if absent/empty.
///
/// Tests should call this at the start and `return Ok(())` when `None`
/// to silently skip when no database is available.
pub fn mssql_conn_or_skip() -> Option<String> {
    let _ = dotenvy::dotenv();
    env::var("MSSQL_CONN").ok().filter(|s| !s.is_empty())
}

/// Create (and return) a test output directory under `test_outputs/<name>`.
pub async fn create_test_output_dir(name: &str) -> Result<PathBuf> {
    let dir = PathBuf::from("test_outputs").join(name);
    fs::create_dir_all(&dir).await?;
    Ok(dir)
}

/// Parse `Server=host,port` from an ADO-style connection string.
///
/// Falls back to `127.0.0.1:1433` when parsing fails.
pub fn parse_host_port(conn: &str) -> (String, u16) {
    let lower = conn.to_lowercase();
    if let Some(idx) = lower.find("server=")
        && let Some(rest) = conn[idx + 7..].split_once(';')
    {
        let server = rest.0.trim();
        let server = server.strip_prefix("tcp:").unwrap_or(server);
        if let Some((host, port)) = server.split_once(',') {
            if let Ok(p) = port.parse::<u16>() {
                return (host.to_string(), p);
            }
            return (host.to_string(), 1433);
        }
        return (server.to_string(), 1433);
    }
    ("127.0.0.1".to_string(), 1433)
}

/// Build the storage-options map from `ONELAKE_*` / `AZURE_*` env vars,
/// the same way the application does.
pub fn build_storage_options() -> HashMap<String, String> {
    let mut opts = HashMap::new();

    opts.insert("use_fabric_endpoint".to_string(), "true".to_string());
    opts.insert("azure_use_fabric_endpoint".to_string(), "true".to_string());

    if let Ok(token) = env::var("ONELAKE_BEARER_TOKEN")
        && !token.is_empty()
    {
        opts.insert("bearer_token".to_string(), token.clone());
        opts.insert("azure_bearer_token".to_string(), token);
    }

    if let Ok(client_id) = env::var("AZURE_CLIENT_ID")
        && !client_id.is_empty()
    {
        opts.insert("client_id".to_string(), client_id.clone());
        opts.insert("azure_client_id".to_string(), client_id);
    }
    if let Ok(secret) = env::var("AZURE_CLIENT_SECRET")
        && !secret.is_empty()
    {
        opts.insert("client_secret".to_string(), secret.clone());
        opts.insert("azure_client_secret".to_string(), secret);
    }
    if let Ok(tid) = env::var("AZURE_TENANT_ID")
        && !tid.is_empty()
    {
        opts.insert("tenant_id".to_string(), tid.clone());
        opts.insert("azure_tenant_id".to_string(), tid);
    }

    opts
}

/// Returns `(MSSQL_CONN, ONELAKE_URL)` if all required OneLake env vars are
/// configured, or `None` to skip the test.
pub fn onelake_env_or_skip() -> Option<(String, String)> {
    let _ = dotenvy::dotenv();
    let mssql = env::var("MSSQL_CONN").ok().filter(|s| !s.is_empty())?;
    let onelake_url = env::var("ONELAKE_URL")
        .ok()
        .filter(|s| !s.is_empty() && !s.contains('<') && !s.contains("your_"))?;

    let has_token = env::var("ONELAKE_BEARER_TOKEN")
        .map(|v| !v.is_empty() && !v.contains("your_"))
        .unwrap_or(false);
    let has_sp = env::var("AZURE_CLIENT_ID")
        .map(|v| !v.is_empty() && !v.contains("your_"))
        .unwrap_or(false);

    if !has_token && !has_sp {
        println!(
            "Skipping OneLake test: no valid auth credentials \
             (ONELAKE_BEARER_TOKEN or AZURE_CLIENT_ID)"
        );
        return None;
    }

    Some((mssql, onelake_url))
}

/// Print the column names and JSON type tags for the first row. Useful for
/// schema-diagnostic tests run with `--nocapture`.
#[allow(dead_code)]
pub fn print_batch_schema(batch: &rust_sql_extractor::types::ExtractedBatch) {
    if let Some(first_row) = batch.rows.first() {
        for (col, val) in first_row.iter() {
            let type_tag = match val {
                rust_sql_extractor::types::CellValue::Null => "null",
                rust_sql_extractor::types::CellValue::Bool(_) => "bool",
                rust_sql_extractor::types::CellValue::Int64(_) => "i64",
                rust_sql_extractor::types::CellValue::Float64(_) => "f64",
                rust_sql_extractor::types::CellValue::Decimal(_) => "decimal",
                rust_sql_extractor::types::CellValue::Str(_) => "string",
                rust_sql_extractor::types::CellValue::Bytes(_) => "bytes",
            };
            println!("  {} = {:?} ({})", col, val, type_tag);
        }
    }
}
