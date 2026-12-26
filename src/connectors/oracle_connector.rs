use crate::connectors::oracle_dialect::ORACLE_DIALECT;
use crate::connectors::{Connector, SqlDialect};
use crate::types::{
    CellValue, ColumnSchema, ExtractedBatch, ExtractionMetadata, TableSchema, TypedRow,
};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use chrono::Utc;
use dotenvy::dotenv;
use futures::{StreamExt, stream, stream::BoxStream};
use oracledb::{
    AUTH_MODE_DEFAULT, AUTH_MODE_SYSASM, AUTH_MODE_SYSBKP, AUTH_MODE_SYSDBA, AUTH_MODE_SYSDGD,
    AUTH_MODE_SYSKMT, AUTH_MODE_SYSOPER, AUTH_MODE_SYSRAC, Config, Connection,
    DB_TYPE_BINARY_DOUBLE, DB_TYPE_BINARY_FLOAT, DB_TYPE_BINARY_INTEGER, DB_TYPE_BLOB,
    DB_TYPE_BOOLEAN, DB_TYPE_DATE, DB_TYPE_INTERVAL_DS, DB_TYPE_INTERVAL_YM, DB_TYPE_JSON,
    DB_TYPE_LONG_RAW, DB_TYPE_NUMBER, DB_TYPE_RAW, DB_TYPE_TIMESTAMP, DB_TYPE_TIMESTAMP_LTZ,
    DB_TYPE_TIMESTAMP_TZ, DB_TYPE_VECTOR, JsonValue, Metadata, OracleIntervalDS, OracleIntervalYM,
    OracleNumber, OracleTimestamp, Row, Vector,
};
use rust_decimal::Decimal;
use std::env;
use std::str::FromStr;
use std::sync::{Arc, Once};
use std::time::Duration;

const DEFAULT_FETCH_ARRAY_SIZE: u32 = 1000;
const DEFAULT_PREFETCH_ROWS: u32 = 1000;
const MAX_FETCH_SIZE: u32 = 50_000;

static RUSTLS_PROVIDER_INIT: Once = Once::new();

fn ensure_rustls_ring_provider() {
    RUSTLS_PROVIDER_INIT.call_once(|| {
        // rustls 0.23.49 deprecated ring, kept for ring-only feature builds
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Native pure-Rust Oracle Database connector (feature-gated behind `oracle`).
///
/// Uses Oracle's official pure-Rust Thin driver (`oracledb`) with zero Instant Client dependency.
pub struct OracleConnector {
    pub conn_str: String,
}

impl OracleConnector {
    pub fn new(conn_str: impl Into<String>) -> Self {
        Self {
            conn_str: conn_str.into(),
        }
    }

    /// Create a connector from the `ORACLE_CONN` environment variable if present.
    pub fn from_env() -> Option<Self> {
        let _ = dotenv();
        env::var("ORACLE_CONN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(Self::new)
    }
}

/// Parsed Oracle connection configuration derived from a URI, semicolon KV string,
/// or classic Easy Connect string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OracleConnectConfig {
    pub user: Option<String>,
    pub password: Option<String>,
    pub connect_string: String,
    pub wallet_location: Option<String>,
    pub wallet_password: Option<String>,
    pub config_dir: Option<String>,
    pub connect_timeout: Option<Duration>,
    pub auth_mode: u8,
    pub fetch_array_size: u32,
    pub prefetch_rows: u32,
}

impl Default for OracleConnectConfig {
    fn default() -> Self {
        Self {
            user: None,
            password: None,
            connect_string: String::new(),
            wallet_location: None,
            wallet_password: None,
            config_dir: None,
            connect_timeout: None,
            auth_mode: AUTH_MODE_DEFAULT,
            fetch_array_size: DEFAULT_FETCH_ARRAY_SIZE,
            prefetch_rows: DEFAULT_PREFETCH_ROWS,
        }
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn parse_bool_flag(raw: &str, key: &str) -> Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        other => Err(anyhow!(
            "Invalid boolean value '{}' for Oracle option '{}'",
            other,
            key
        )),
    }
}

fn parse_auth_mode(raw: &str) -> Result<u8> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "default" => Ok(AUTH_MODE_DEFAULT),
        "sysdba" => Ok(AUTH_MODE_SYSDBA),
        "sysoper" => Ok(AUTH_MODE_SYSOPER),
        "sysasm" => Ok(AUTH_MODE_SYSASM),
        "sysbkp" => Ok(AUTH_MODE_SYSBKP),
        "sysdgd" => Ok(AUTH_MODE_SYSDGD),
        "syskmt" => Ok(AUTH_MODE_SYSKMT),
        "sysrac" => Ok(AUTH_MODE_SYSRAC),
        other => Err(anyhow!(
            "Unsupported Oracle auth_mode '{}'; expected default, sysdba, sysoper, sysasm, sysbkp, sysdgd, syskmt, or sysrac",
            other
        )),
    }
}

fn validate_tns_value(label: &str, value: &str) -> Result<()> {
    if value.contains(['(', ')', '\0', '\n', '\r']) {
        anyhow::bail!(
            "Invalid character in Oracle {} value '{}': parentheses and control characters are not allowed",
            label,
            value
        );
    }
    Ok(())
}

fn parse_host_and_port(host_port: &str, default_port: u16) -> Result<(String, u16)> {
    let trimmed = host_port.trim();
    if trimmed.is_empty() {
        anyhow::bail!("Oracle host cannot be empty");
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((host, after_bracket)) = rest.split_once(']') else {
            anyhow::bail!("Unclosed IPv6 bracket in Oracle host '{}'", trimmed);
        };
        let host = host.trim();
        if host.is_empty() {
            anyhow::bail!("Oracle IPv6 host cannot be empty");
        }
        let port = if after_bracket.is_empty() {
            default_port
        } else if let Some(port_str) = after_bracket.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| anyhow!("Invalid Oracle port '{}' in '{}'", port_str, trimmed))?
        } else {
            anyhow::bail!(
                "Unexpected trailing characters after IPv6 host in '{}'",
                trimmed
            );
        };
        return Ok((host.to_string(), port));
    }
    if let Some((host, port_str)) = trimmed.rsplit_once(':') {
        // Avoid splitting bare unbracketed IPv6 literals containing multiple colons.
        if !host.contains(':') {
            let port = port_str
                .parse::<u16>()
                .map_err(|_| anyhow!("Invalid Oracle port '{}' in '{}'", port_str, trimmed))?;
            let host = host.trim();
            if host.is_empty() {
                anyhow::bail!("Oracle host cannot be empty");
            }
            return Ok((host.to_string(), port));
        }
    }
    Ok((trimmed.to_string(), default_port))
}

fn is_uri_scheme(trimmed: &str) -> Option<(bool, &str)> {
    if trimmed.len() >= 10 && trimmed[..10].eq_ignore_ascii_case("oracles://") {
        Some((true, &trimmed[10..]))
    } else if trimmed.len() >= 9 && trimmed[..9].eq_ignore_ascii_case("oracle://") {
        Some((false, &trimmed[9..]))
    } else {
        None
    }
}

fn looks_like_kv_connection_string(trimmed: &str) -> bool {
    if trimmed.starts_with('(') {
        return false;
    }
    if trimmed.contains(';') {
        return true;
    }
    let Some((k, _)) = trimmed.split_once('=') else {
        return false;
    };
    matches!(
        k.trim().to_ascii_lowercase().as_str(),
        "user"
            | "user id"
            | "uid"
            | "password"
            | "pwd"
            | "connectstring"
            | "connect string"
            | "data source"
            | "server"
            | "walletlocation"
            | "wallet_location"
            | "walletpassword"
            | "wallet_password"
            | "configdir"
            | "config_dir"
            | "authmode"
            | "auth_mode"
            | "connecttimeout"
            | "connect_timeout"
            | "fetcharraysize"
            | "fetch_array_size"
            | "prefetchrows"
            | "prefetch_rows"
    )
}

/// Parse an Oracle connection string in URI (`oracle://` / `oracles://`),
/// semicolon key-value (`User=...;Password=...;ConnectString=...`), or classic Easy Connect
/// (`user/password@host:1521/service`) format.
///
/// For `oracle://` / `oracles://` URIs with a host and service/SID, an explicit TNS connect
/// descriptor is built to avoid `oracledb 26.0.0-beta.7` Easy Connect hyphen parsing bug (#115).
pub fn parse_oracle_connection_string(conn_str: &str) -> Result<OracleConnectConfig> {
    let trimmed = conn_str.trim();
    if trimmed.is_empty() {
        anyhow::bail!("Oracle connection string cannot be empty");
    }

    if let Some((is_oracles, after_scheme)) = is_uri_scheme(trimmed) {
        let mut cfg = OracleConnectConfig::default();
        let mut use_tls = is_oracles;
        let default_port = if is_oracles { 1522 } else { 1521 };
        let mut sid: Option<String> = None;
        let mut service_override: Option<String> = None;

        let (authority_and_path, query_opt) = match after_scheme.split_once('?') {
            Some((a, q)) => (a, Some(q)),
            None => (after_scheme, None),
        };
        let (authority, path_opt) = match authority_and_path.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (authority_and_path, None),
        };
        let host_part = if let Some((userinfo, hp)) = authority.rsplit_once('@') {
            if let Some((u, p)) = userinfo.split_once(':') {
                let user = percent_decode(u);
                let pass = percent_decode(p);
                if !user.is_empty() {
                    cfg.user = Some(user);
                }
                cfg.password = Some(pass);
            } else {
                let user = percent_decode(userinfo);
                if !user.is_empty() {
                    cfg.user = Some(user);
                }
            }
            hp
        } else {
            authority
        };

        if let Some(q) = query_opt {
            for pair in q.split('&') {
                let pair = pair.trim();
                if pair.is_empty() {
                    continue;
                }
                let Some((k_raw, v_raw)) = pair.split_once('=') else {
                    continue;
                };
                let key = k_raw.trim().to_ascii_lowercase();
                let val = percent_decode(v_raw.trim());
                match key.as_str() {
                    "sid" => {
                        if !val.is_empty() {
                            sid = Some(val);
                        }
                    }
                    "service_name" => {
                        if !val.is_empty() {
                            service_override = Some(val);
                        }
                    }
                    "tls" => {
                        use_tls = parse_bool_flag(&val, "tls")?;
                    }
                    "sslmode" => match val.to_ascii_lowercase().as_str() {
                        "require" | "verify-ca" | "verify-full" => use_tls = true,
                        "disable" => use_tls = false,
                        other => {
                            anyhow::bail!(
                                "Unsupported Oracle sslmode '{}'; expected require, verify-ca, verify-full, or disable",
                                other
                            );
                        }
                    },
                    "wallet_location" => {
                        if !val.is_empty() {
                            cfg.wallet_location = Some(val);
                        }
                    }
                    "wallet_password" => {
                        if !val.is_empty() {
                            cfg.wallet_password = Some(val);
                        }
                    }
                    "config_dir" => {
                        if !val.is_empty() {
                            cfg.config_dir = Some(val);
                        }
                    }
                    "connect_timeout" => {
                        let secs = val.parse::<u64>().map_err(|_| {
                            anyhow!("Invalid Oracle connect_timeout '{}': expected seconds", val)
                        })?;
                        cfg.connect_timeout = Some(Duration::from_secs(secs));
                    }
                    "auth_mode" => {
                        cfg.auth_mode = parse_auth_mode(&val)?;
                    }
                    "fetch_array_size" => {
                        let size = val
                            .parse::<u32>()
                            .map_err(|_| anyhow!("Invalid Oracle fetch_array_size '{}'", val))?;
                        cfg.fetch_array_size = size.clamp(1, MAX_FETCH_SIZE);
                    }
                    "prefetch_rows" => {
                        let size = val
                            .parse::<u32>()
                            .map_err(|_| anyhow!("Invalid Oracle prefetch_rows '{}'", val))?;
                        cfg.prefetch_rows = size.clamp(0, MAX_FETCH_SIZE);
                    }
                    _ => {}
                }
            }
        }

        let path_service = path_opt
            .map(|p| percent_decode(p.trim_matches('/')))
            .filter(|s| !s.is_empty());
        let service = service_override.or(path_service);

        if sid.is_none() && service.is_none() {
            if cfg.config_dir.is_some() {
                let alias = percent_decode(host_part.trim());
                if alias.is_empty() {
                    anyhow::bail!("Oracle TNS alias cannot be empty when config_dir is set");
                }
                cfg.connect_string = alias;
                return Ok(cfg);
            }
            anyhow::bail!(
                "Oracle URI must specify a service name, ?sid=<SID>, or ?config_dir=<dir> with a TNS alias"
            );
        }

        let (host, port) = parse_host_and_port(host_part, default_port)?;
        validate_tns_value("host", &host)?;
        let proto = if use_tls { "tcps" } else { "tcp" };
        let connect_data = if let Some(sid_val) = sid {
            validate_tns_value("SID", &sid_val)?;
            format!("(SID={sid_val})")
        } else {
            let service_val = service.expect("checked Some above");
            validate_tns_value("service_name", &service_val)?;
            format!("(SERVICE_NAME={service_val})")
        };
        cfg.connect_string = format!(
            "(DESCRIPTION=(ADDRESS=(PROTOCOL={proto})(HOST={host})(PORT={port}))(CONNECT_DATA={connect_data}))"
        );
        return Ok(cfg);
    }

    if looks_like_kv_connection_string(trimmed) {
        let mut cfg = OracleConnectConfig::default();
        for token in trimmed.split(';') {
            let token = token.trim();
            if token.is_empty() {
                continue;
            }
            let Some((k_raw, v_raw)) = token.split_once('=') else {
                anyhow::bail!(
                    "Invalid key-value segment '{}' in Oracle connection string",
                    token
                );
            };
            let key = k_raw.trim().to_ascii_lowercase();
            let val = v_raw.trim();
            match key.as_str() {
                "user" | "user id" | "uid" => {
                    if !val.is_empty() {
                        cfg.user = Some(val.to_string());
                    }
                }
                "password" | "pwd" => {
                    cfg.password = Some(val.to_string());
                }
                "connectstring" | "connect string" | "data source" | "server" => {
                    if !val.is_empty() {
                        cfg.connect_string = val.to_string();
                    }
                }
                "walletlocation" | "wallet_location" | "wallet location" => {
                    if !val.is_empty() {
                        cfg.wallet_location = Some(val.to_string());
                    }
                }
                "walletpassword" | "wallet_password" | "wallet password" => {
                    if !val.is_empty() {
                        cfg.wallet_password = Some(val.to_string());
                    }
                }
                "configdir" | "config_dir" | "config dir" => {
                    if !val.is_empty() {
                        cfg.config_dir = Some(val.to_string());
                    }
                }
                "connecttimeout" | "connect_timeout" | "connect timeout" => {
                    let secs = val.parse::<u64>().map_err(|_| {
                        anyhow!("Invalid Oracle connect_timeout '{}': expected seconds", val)
                    })?;
                    cfg.connect_timeout = Some(Duration::from_secs(secs));
                }
                "authmode" | "auth_mode" | "auth mode" => {
                    cfg.auth_mode = parse_auth_mode(val)?;
                }
                "fetcharraysize" | "fetch_array_size" | "fetch array size" => {
                    let size = val
                        .parse::<u32>()
                        .map_err(|_| anyhow!("Invalid Oracle fetch_array_size '{}'", val))?;
                    cfg.fetch_array_size = size.clamp(1, MAX_FETCH_SIZE);
                }
                "prefetchrows" | "prefetch_rows" | "prefetch rows" => {
                    let size = val
                        .parse::<u32>()
                        .map_err(|_| anyhow!("Invalid Oracle prefetch_rows '{}'", val))?;
                    cfg.prefetch_rows = size.clamp(0, MAX_FETCH_SIZE);
                }
                _ => {}
            }
        }
        if cfg.connect_string.is_empty() {
            anyhow::bail!(
                "Oracle key-value connection string is missing ConnectString (or Data Source / Server)"
            );
        }
        return Ok(cfg);
    }

    // Classic Easy Connect: user/password@host:1521/service (or user@host:1521/service)
    let mut cfg = OracleConnectConfig::default();
    if let Some((creds, target)) = trimmed.rsplit_once('@') {
        let target = target.trim();
        if target.is_empty() {
            anyhow::bail!("Oracle Easy Connect target cannot be empty");
        }
        if let Some((u, p)) = creds.split_once('/') {
            let user = u.trim();
            if !user.is_empty() {
                cfg.user = Some(user.to_string());
            }
            cfg.password = Some(p.to_string());
        } else {
            let user = creds.trim();
            if !user.is_empty() {
                cfg.user = Some(user.to_string());
            }
        }
        cfg.connect_string = target.to_string();
        return Ok(cfg);
    }

    cfg.connect_string = trimmed.to_string();
    Ok(cfg)
}

fn is_sensitive_oracle_key(key: &str) -> bool {
    matches!(
        key.trim().to_ascii_lowercase().as_str(),
        "password" | "pwd" | "wallet_password" | "walletpassword" | "wallet password" | "token"
    )
}

/// Mask passwords, wallet passwords, and tokens across Oracle URIs (`oracle://` / `oracles://`),
/// semicolon key-value strings, and classic Easy Connect strings (`user/pass@host:1521/service`).
pub fn mask_oracle_connection_string(conn_str: &str) -> String {
    let trimmed = conn_str.trim();

    if let Some(scheme_pos) = trimmed.find("://") {
        let scheme = &trimmed[..scheme_pos];
        let after_scheme = &trimmed[scheme_pos + 3..];
        let (authority_and_path, query_opt) = match after_scheme.split_once('?') {
            Some((a, q)) => (a, Some(q)),
            None => (after_scheme, None),
        };
        let (authority, path_opt) = match authority_and_path.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (authority_and_path, None),
        };
        let masked_authority = if let Some((userinfo, hp)) = authority.rsplit_once('@') {
            let masked_userinfo = if let Some((user, _pass)) = userinfo.split_once(':') {
                format!("{}:********", user)
            } else {
                userinfo.to_string()
            };
            format!("{}@{}", masked_userinfo, hp)
        } else {
            authority.to_string()
        };
        let masked_auth_path = match path_opt {
            Some(p) => format!("{}/{}", masked_authority, p),
            None => masked_authority,
        };
        let masked_query = query_opt.map(|q| {
            q.split('&')
                .map(|pair| {
                    if let Some((k, _v)) = pair.split_once('=')
                        && is_sensitive_oracle_key(k)
                    {
                        format!("{}=********", k)
                    } else {
                        pair.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join("&")
        });
        return match masked_query {
            Some(q) => format!("{}://{}?{}", scheme, masked_auth_path, q),
            None => format!("{}://{}", scheme, masked_auth_path),
        };
    }

    if looks_like_kv_connection_string(trimmed) {
        let parts: Vec<String> = trimmed
            .split(';')
            .map(|token| {
                if let Some((k, _v)) = token.split_once('=')
                    && is_sensitive_oracle_key(k)
                {
                    format!("{}=********", k)
                } else {
                    token.to_string()
                }
            })
            .collect();
        return parts.join(";");
    }

    if let Some((creds, target)) = trimmed.rsplit_once('@') {
        if let Some((user, _pass)) = creds.split_once('/') {
            return format!("{}/********@{}", user, target);
        }
        return trimmed.to_string();
    }

    trimmed.to_string()
}

fn extract_tns_keyword_value(descriptor: &str, keyword: &str) -> Option<String> {
    let upper = descriptor.to_ascii_uppercase();
    let needle = format!("({}=", keyword.to_ascii_uppercase());
    let start = upper.find(&needle)? + needle.len();
    let rest = &descriptor[start..];
    let end = rest.find(')')?;
    let val = rest[..end].trim();
    (!val.is_empty()).then(|| val.to_string())
}

/// Extract service name, SID, or TNS alias from an Oracle connection string.
pub fn extract_oracle_database_name(conn_str: &str) -> Option<String> {
    let trimmed = conn_str.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Ok(cfg) = parse_oracle_connection_string(trimmed) {
        if let Some(svc) = extract_tns_keyword_value(&cfg.connect_string, "SERVICE_NAME") {
            return Some(svc);
        }
        if let Some(sid) = extract_tns_keyword_value(&cfg.connect_string, "SID") {
            return Some(sid);
        }
        let target = cfg.connect_string.trim();
        if let Some((_, svc)) = target.rsplit_once('/') {
            let svc = svc.split('?').next().unwrap_or(svc).trim();
            if !svc.is_empty() {
                return Some(svc.to_string());
            }
        }
        if !target.is_empty() && !target.starts_with('(') {
            return Some(target.to_string());
        }
    }

    if let Some((_, after_scheme)) = is_uri_scheme(trimmed) {
        let (auth_path, query_opt) = match after_scheme.split_once('?') {
            Some((a, q)) => (a, Some(q)),
            None => (after_scheme, None),
        };
        if let Some(q) = query_opt {
            for pair in q.split('&') {
                if let Some((k, v)) = pair.split_once('=')
                    && (k.eq_ignore_ascii_case("service_name") || k.eq_ignore_ascii_case("sid"))
                    && !v.trim().is_empty()
                {
                    return Some(percent_decode(v.trim()));
                }
            }
        }
        if let Some((_, path)) = auth_path.split_once('/') {
            let svc = path.trim_matches('/');
            if !svc.is_empty() {
                return Some(percent_decode(svc));
            }
        }
    }

    if let Some(svc) = extract_tns_keyword_value(trimmed, "SERVICE_NAME") {
        return Some(svc);
    }
    if let Some(sid) = extract_tns_keyword_value(trimmed, "SID") {
        return Some(sid);
    }
    if let Some((_, target)) = trimmed.rsplit_once('@')
        && let Some((_, svc)) = target.rsplit_once('/')
    {
        let svc = svc.trim();
        if !svc.is_empty() {
            return Some(svc.to_string());
        }
    }
    None
}

/// Extract server hostname (or unbracketed IPv6 literal) from an Oracle connection string.
pub fn extract_oracle_server_name(conn_str: &str) -> String {
    let trimmed = conn_str.trim();

    if let Some((_, after_scheme)) = is_uri_scheme(trimmed) {
        let authority_and_path = after_scheme.split('?').next().unwrap_or("");
        let authority = authority_and_path.split('/').next().unwrap_or("");
        let host_port = authority
            .rsplit_once('@')
            .map(|(_, hp)| hp)
            .unwrap_or(authority);
        if let Ok((host, _)) = parse_host_and_port(host_port, 1521) {
            return host;
        }
    }

    if let Ok(cfg) = parse_oracle_connection_string(trimmed) {
        if let Some(host) = extract_tns_keyword_value(&cfg.connect_string, "HOST") {
            let clean = host.trim().trim_start_matches('[').trim_end_matches(']');
            if !clean.is_empty() {
                return clean.to_string();
            }
        }
        let target = cfg
            .connect_string
            .trim()
            .trim_start_matches("//")
            .split('/')
            .next()
            .unwrap_or("");
        if !target.is_empty()
            && !target.starts_with('(')
            && let Ok((host, _)) = parse_host_and_port(target, 1521)
        {
            return host;
        }
    }

    if let Some(host) = extract_tns_keyword_value(trimmed, "HOST") {
        let clean = host.trim().trim_start_matches('[').trim_end_matches(']');
        if !clean.is_empty() {
            return clean.to_string();
        }
    }

    "localhost".to_string()
}

/// Parse an optionally schema-qualified Oracle table name (with optional double quotes)
/// into `(Option<schema>, table)`.
pub(crate) fn parse_oracle_schema_and_table(input: &str) -> (Option<&str>, &str) {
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

/// Normalize Oracle SQL before execution: trim whitespace and strip a trailing semicolon
/// on plain SQL statements (Oracle rejects trailing `;` over TTC), while preserving trailing `;`
/// on PL/SQL `BEGIN ... END;` / `DECLARE ... END;` blocks.
pub(crate) fn normalize_oracle_sql(query: &str) -> &str {
    let trimmed = query.trim();
    let upper_prefix: String = trimmed
        .chars()
        .take(8)
        .collect::<String>()
        .to_ascii_uppercase();
    let is_plsql = ["BEGIN", "DECLARE"].iter().any(|kw| {
        if let Some(rest) = upper_prefix.strip_prefix(kw) {
            rest.is_empty()
                || rest
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_whitespace() || c == ';')
        } else {
            false
        }
    });
    if is_plsql {
        trimmed
    } else {
        trimmed.trim_end_matches(';').trim_end()
    }
}

/// Convert an `oracledb::JsonValue` recursively into `serde_json::Value`.
pub(crate) fn json_value_to_serde(value: &JsonValue) -> serde_json::Value {
    match value {
        JsonValue::Null => serde_json::Value::Null,
        JsonValue::Boolean(b) => serde_json::Value::Bool(*b),
        JsonValue::BinaryDouble(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or_else(|| serde_json::Value::String(f.to_string())),
        JsonValue::BinaryFloat(f) => serde_json::Number::from_f64(f64::from(*f))
            .map(serde_json::Value::Number)
            .unwrap_or_else(|| serde_json::Value::String(f.to_string())),
        JsonValue::Number(n) => {
            let s = n.to_string();
            if !s.contains('.')
                && !s.contains('e')
                && !s.contains('E')
                && let Ok(i) = s.parse::<i64>()
            {
                return serde_json::Value::Number(i.into());
            }
            if let Ok(f) = s.parse::<f64>()
                && let Some(num) = serde_json::Number::from_f64(f)
            {
                return serde_json::Value::Number(num);
            }
            serde_json::Value::String(s)
        }
        JsonValue::String(s) => serde_json::Value::String(s.clone()),
        JsonValue::Timestamp(ts) => serde_json::Value::String(ts.to_string()),
        JsonValue::IntervalDS(iv) => serde_json::Value::String(iv.to_string()),
        JsonValue::IntervalYM(iv) => serde_json::Value::String(iv.to_string()),
        JsonValue::Raw(bytes) | JsonValue::JsonId(bytes) => {
            let mut hex = String::with_capacity(bytes.len() * 2);
            for b in bytes {
                use std::fmt::Write as _;
                let _ = write!(hex, "{b:02X}");
            }
            serde_json::Value::String(hex)
        }
        JsonValue::Vector(v) => serde_json::Value::String(format!("{v:?}")),
        JsonValue::JsonArray(items) => {
            serde_json::Value::Array(items.iter().map(json_value_to_serde).collect())
        }
        JsonValue::JsonObject(map) => serde_json::Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), json_value_to_serde(v)))
                .collect(),
        ),
    }
}

/// Open a synchronous `oracledb::Connection` from a connection string.
///
/// Must only be called from inside `tokio::task::spawn_blocking`.
pub(crate) fn open_oracle_connection(conn_str: &str) -> Result<(Connection, OracleConnectConfig)> {
    ensure_rustls_ring_provider();
    let cfg = parse_oracle_connection_string(conn_str)?;

    let mut ora_cfg = Config::default();
    if let Some(ref config_dir) = cfg.config_dir {
        ora_cfg = ora_cfg.set_config_dir(config_dir);
    }
    if let Some(ref wallet_location) = cfg.wallet_location {
        ora_cfg = ora_cfg.set_wallet_location(wallet_location);
    }
    if let Some(ref wallet_password) = cfg.wallet_password {
        ora_cfg = ora_cfg.set_wallet_password(wallet_password);
    }
    if let Some(timeout) = cfg.connect_timeout {
        ora_cfg = ora_cfg.set_transport_connect_timeout(Some(timeout));
    }
    if cfg.auth_mode != AUTH_MODE_DEFAULT {
        ora_cfg = ora_cfg.set_auth_mode(cfg.auth_mode);
    }
    if let Some(ref user) = cfg.user {
        ora_cfg = ora_cfg.set_credentials(user, cfg.password.as_deref().unwrap_or(""));
    }
    ora_cfg = ora_cfg
        .set_connect_string(&cfg.connect_string)
        .map_err(|e| anyhow!("Invalid Oracle connect descriptor: {}", e))?;

    let conn =
        oracledb::connect(ora_cfg).map_err(|e| anyhow!("Failed to connect to Oracle: {}", e))?;
    Ok((conn, cfg))
}

fn convert_oracle_cell(row: &Row, idx: usize, meta: &Metadata) -> Result<CellValue> {
    let db_type = meta.db_type();

    if db_type == DB_TYPE_BOOLEAN {
        return Ok(row
            .get::<Option<bool>>(idx)?
            .map(CellValue::Bool)
            .unwrap_or(CellValue::Null));
    }
    if db_type == DB_TYPE_BINARY_INTEGER {
        return Ok(row
            .get::<Option<i64>>(idx)?
            .map(CellValue::Int64)
            .unwrap_or(CellValue::Null));
    }
    if db_type == DB_TYPE_NUMBER {
        let Some(num) = row.get::<Option<OracleNumber>>(idx)? else {
            return Ok(CellValue::Null);
        };
        let s = num.to_string();
        if !s.contains('.')
            && !s.contains('e')
            && !s.contains('E')
            && let Ok(n) = s.parse::<i64>()
        {
            return Ok(CellValue::Int64(n));
        }
        if let Ok(d) = Decimal::from_str(&s) {
            return Ok(CellValue::Decimal(d));
        }
        if let Ok(f) = s.parse::<f64>() {
            return Ok(CellValue::Float64(f));
        }
        return Ok(CellValue::Str(s));
    }
    if db_type == DB_TYPE_BINARY_FLOAT {
        return Ok(row
            .get::<Option<f32>>(idx)?
            .map(|v| CellValue::Float64(f64::from(v)))
            .unwrap_or(CellValue::Null));
    }
    if db_type == DB_TYPE_BINARY_DOUBLE {
        return Ok(row
            .get::<Option<f64>>(idx)?
            .map(CellValue::Float64)
            .unwrap_or(CellValue::Null));
    }
    if db_type == DB_TYPE_RAW || db_type == DB_TYPE_LONG_RAW || db_type == DB_TYPE_BLOB {
        return Ok(row
            .get::<Option<Vec<u8>>>(idx)?
            .map(CellValue::Bytes)
            .unwrap_or(CellValue::Null));
    }
    if db_type == DB_TYPE_DATE
        || db_type == DB_TYPE_TIMESTAMP
        || db_type == DB_TYPE_TIMESTAMP_TZ
        || db_type == DB_TYPE_TIMESTAMP_LTZ
    {
        return Ok(row
            .get::<Option<OracleTimestamp>>(idx)?
            .map(|ts| CellValue::Str(ts.to_string()))
            .unwrap_or(CellValue::Null));
    }
    if db_type == DB_TYPE_JSON {
        return match row.get::<Option<JsonValue>>(idx)? {
            Some(v) => Ok(CellValue::Str(serde_json::to_string(
                &json_value_to_serde(&v),
            )?)),
            None => Ok(CellValue::Null),
        };
    }
    if db_type == DB_TYPE_INTERVAL_DS {
        return Ok(row
            .get::<Option<OracleIntervalDS>>(idx)?
            .map(|v| CellValue::Str(v.to_string()))
            .unwrap_or(CellValue::Null));
    }
    if db_type == DB_TYPE_INTERVAL_YM {
        return Ok(row
            .get::<Option<OracleIntervalYM>>(idx)?
            .map(|v| CellValue::Str(v.to_string()))
            .unwrap_or(CellValue::Null));
    }
    if db_type == DB_TYPE_VECTOR {
        return Ok(row
            .get::<Option<Vector>>(idx)?
            .map(|v| CellValue::Str(format!("{v:?}")))
            .unwrap_or(CellValue::Null));
    }

    Ok(row
        .get::<Option<String>>(idx)?
        .map(CellValue::Str)
        .unwrap_or(CellValue::Null))
}

#[async_trait]
impl Connector for OracleConnector {
    fn dialect(&self) -> &dyn SqlDialect {
        &ORACLE_DIALECT
    }

    async fn discover_schema(&self, table: &str) -> Result<TableSchema> {
        let conn_str = self.conn_str.clone();
        let table_owned = table.to_string();
        tokio::task::spawn_blocking(move || {
            let (conn, cfg) = open_oracle_connection(&conn_str)?;
            let (schema_opt, table_name) = parse_oracle_schema_and_table(&table_owned);
            let sql =
                ORACLE_DIALECT.build_table_columns_query(schema_opt.unwrap_or(""), table_name)?;
            let stmt = conn
                .statement(&sql)?
                .fetch_array_size(cfg.fetch_array_size)
                .prefetch_rows(cfg.prefetch_rows)
                .build()?;
            let cursor = stmt.query(&[])?;
            let mut cols = Vec::new();
            for row_res in cursor {
                let row = row_res?;
                let name: String = row.get(0)?;
                let sql_type: String = row.get::<Option<String>>(1)?.unwrap_or_default();
                let nullable_str: String = row.get::<Option<String>>(2)?.unwrap_or_default();
                cols.push(ColumnSchema {
                    name,
                    sql_type,
                    nullable: !nullable_str.eq_ignore_ascii_case("NO"),
                });
            }
            Ok(TableSchema {
                name: table_owned,
                columns: cols,
            })
        })
        .await
        .map_err(|e| anyhow!("Oracle schema discovery task panicked: {}", e))?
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
                let (conn, cfg) = open_oracle_connection(&conn_str)?;
                let masked_source = mask_oracle_connection_string(&conn_str);
                let sql = normalize_oracle_sql(&query);
                // Do NOT call .fetch_lobs(): oracledb fetches CLOB/NCLOB as String and BLOB as Vec<u8>.
                let mut stmt = conn
                    .statement(sql)?
                    .fetch_array_size(cfg.fetch_array_size)
                    .prefetch_rows(cfg.prefetch_rows)
                    .build()?;

                if !stmt.is_query() {
                    stmt.execute(&[])?;
                    conn.commit()?;
                    return Ok(());
                }

                let mut cursor = stmt.query(&[])?;
                let col_meta: Vec<Metadata> = cursor.columns().to_vec();
                let col_names: Arc<[String]> = Arc::from(
                    col_meta
                        .iter()
                        .map(|m| m.name().to_string())
                        .collect::<Vec<_>>(),
                );
                let col_count = col_meta.len();

                let mut current_rows: Vec<TypedRow> = Vec::new();
                let mut batch_id = 0usize;

                for row_res in &mut cursor {
                    let row = row_res?;
                    let mut values = Vec::with_capacity(col_count);
                    for (idx, meta) in col_meta.iter().enumerate() {
                        values.push(convert_oracle_cell(&row, idx, meta)?);
                    }
                    current_rows.push(TypedRow::new(col_names.clone(), values));

                    if batch_size > 0 && current_rows.len() >= batch_size {
                        batch_id += 1;
                        let metadata = ExtractionMetadata {
                            source: masked_source.clone(),
                            started_at: Utc::now(),
                            finished_at: None,
                            batch_id: format!("oracle-batch-{}", batch_id),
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
                        batch_id: format!("oracle-batch-{}", batch_id),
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

        stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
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
        let conn_str = self.conn_str.clone();
        let query = query.to_string();
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tokio::task::spawn_blocking(move || {
            let res: Result<()> = (|| {
                let (conn, cfg) = open_oracle_connection(&conn_str)?;
                let sql = normalize_oracle_sql(&query);
                // Do NOT call .fetch_lobs(): oracledb fetches CLOB/NCLOB as String and BLOB as Vec<u8>.
                let mut stmt = conn
                    .statement(sql)?
                    .fetch_array_size(cfg.fetch_array_size)
                    .prefetch_rows(cfg.prefetch_rows)
                    .build()?;

                if !stmt.is_query() {
                    stmt.execute(&[])?;
                    conn.commit()?;
                    return Ok(());
                }

                let mut cursor = stmt.query(&[])?;
                let mut builder = crate::connectors::oracle_arrow::OracleRowBatchBuilder::new(
                    cursor.columns(),
                    batch_size,
                );

                for row_res in &mut cursor {
                    let row = row_res?;
                    builder.push_row(&row)?;
                    if batch_size > 0
                        && builder.len() >= batch_size
                        && let Some(batch) = builder.finish_batch()?
                        && tx.blocking_send(Ok(batch)).is_err()
                    {
                        return Ok(());
                    }
                }

                if let Some(batch) = builder.finish_batch()? {
                    let _ = tx.blocking_send(Ok(batch));
                }

                Ok(())
            })();

            if let Err(e) = res {
                let _ = tx.blocking_send(Err(e));
            }
        });

        Some(
            stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            })
            .boxed(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[test]
    fn test_parse_oracle_uri_builds_explicit_tns_descriptor() {
        let cfg = parse_oracle_connection_string(
            "oracle://app%40user:p%40ss%3Aw%2Frd%231@db.example.com:1521/sales-prod",
        )
        .unwrap();
        assert_eq!(cfg.user.as_deref(), Some("app@user"));
        assert_eq!(cfg.password.as_deref(), Some("p@ss:w/rd#1"));
        assert_eq!(
            cfg.connect_string,
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=tcp)(HOST=db.example.com)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sales-prod)))"
        );
        assert_eq!(cfg.auth_mode, AUTH_MODE_DEFAULT);
        assert_eq!(cfg.fetch_array_size, 1000);
        assert_eq!(cfg.prefetch_rows, 1000);
    }

    #[test]
    fn test_parse_oracles_uri_tls_wallet_sid_and_options() {
        let cfg = parse_oracle_connection_string(
            "oracles://sys:secret@ora.internal/?sid=ORCL&wallet_location=%2Fetc%2Fwallet&wallet_password=w%21pw&auth_mode=sysdba&connect_timeout=15&fetch_array_size=99999&prefetch_rows=250",
        )
        .unwrap();
        assert_eq!(cfg.user.as_deref(), Some("sys"));
        assert_eq!(cfg.password.as_deref(), Some("secret"));
        assert_eq!(cfg.wallet_location.as_deref(), Some("/etc/wallet"));
        assert_eq!(cfg.wallet_password.as_deref(), Some("w!pw"));
        assert_eq!(cfg.auth_mode, AUTH_MODE_SYSDBA);
        assert_eq!(cfg.connect_timeout, Some(Duration::from_secs(15)));
        assert_eq!(cfg.fetch_array_size, MAX_FETCH_SIZE);
        assert_eq!(cfg.prefetch_rows, 250);
        assert_eq!(
            cfg.connect_string,
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=tcps)(HOST=ora.internal)(PORT=1522))(CONNECT_DATA=(SID=ORCL)))"
        );
    }

    #[test]
    fn test_parse_oracle_uri_tns_alias_with_config_dir() {
        let cfg = parse_oracle_connection_string(
            "oracle://appuser:pw@my_tns_alias?config_dir=/etc/oracle",
        )
        .unwrap();
        assert_eq!(cfg.config_dir.as_deref(), Some("/etc/oracle"));
        assert_eq!(cfg.connect_string, "my_tns_alias");
        assert_eq!(cfg.user.as_deref(), Some("appuser"));
        assert_eq!(cfg.password.as_deref(), Some("pw"));
    }

    #[test]
    fn test_parse_oracle_uri_rejects_missing_service_without_config_dir() {
        assert!(parse_oracle_connection_string("oracle://appuser:pw@localhost:1521").is_err());
    }

    #[test]
    fn test_parse_oracle_uri_rejects_tns_descriptor_injection() {
        assert!(
            parse_oracle_connection_string("oracle://u:p@host:1521/svc)(CONNECT_DATA=(SID=EVIL)")
                .is_err()
        );
    }

    #[test]
    fn test_parse_oracle_kv_and_easy_connect() {
        let kv = parse_oracle_connection_string(
            "User Id=scott;Pwd=tiger;Data Source=localhost:1521/FREEPDB1;WalletLocation=/wallet;WalletPassword=wpw;ConfigDir=/tns;AuthMode=sysoper;ConnectTimeout=30",
        )
        .unwrap();
        assert_eq!(kv.user.as_deref(), Some("scott"));
        assert_eq!(kv.password.as_deref(), Some("tiger"));
        assert_eq!(kv.connect_string, "localhost:1521/FREEPDB1");
        assert_eq!(kv.wallet_location.as_deref(), Some("/wallet"));
        assert_eq!(kv.wallet_password.as_deref(), Some("wpw"));
        assert_eq!(kv.config_dir.as_deref(), Some("/tns"));
        assert_eq!(kv.auth_mode, AUTH_MODE_SYSOPER);
        assert_eq!(kv.connect_timeout, Some(Duration::from_secs(30)));

        let easy = parse_oracle_connection_string("scott/tiger@localhost:1521/FREEPDB1").unwrap();
        assert_eq!(easy.user.as_deref(), Some("scott"));
        assert_eq!(easy.password.as_deref(), Some("tiger"));
        assert_eq!(easy.connect_string, "localhost:1521/FREEPDB1");
    }

    #[test]
    fn test_mask_oracle_connection_string_all_formats() {
        assert_eq!(
            mask_oracle_connection_string(
                "oracle://app:s3cr3t@db.host:1521/FREEPDB1?wallet_password=wpass&token=tok123&tls=true"
            ),
            "oracle://app:********@db.host:1521/FREEPDB1?wallet_password=********&token=********&tls=true"
        );
        assert_eq!(
            mask_oracle_connection_string("oracles://admin:pw@db.host/svc?password=extra&pwd=ext2"),
            "oracles://admin:********@db.host/svc?password=********&pwd=********"
        );
        assert_eq!(
            mask_oracle_connection_string(
                "User=app;Password=topsecret;WalletPassword=wsec;Token=abc;ConnectString=localhost:1521/FREEPDB1"
            ),
            "User=app;Password=********;WalletPassword=********;Token=********;ConnectString=localhost:1521/FREEPDB1"
        );
        assert_eq!(
            mask_oracle_connection_string("scott/tiger@localhost:1521/FREEPDB1"),
            "scott/********@localhost:1521/FREEPDB1"
        );
    }

    #[test]
    fn test_extract_oracle_database_and_server_name_incl_ipv6() {
        assert_eq!(
            extract_oracle_database_name("oracle://u:p@db.example.com:1521/FREEPDB1"),
            Some("FREEPDB1".to_string())
        );
        assert_eq!(
            extract_oracle_database_name("oracle://u:p@db.example.com:1521/?sid=ORCL"),
            Some("ORCL".to_string())
        );
        assert_eq!(
            extract_oracle_database_name("oracle://u:p@my_alias?config_dir=/etc/oracle"),
            Some("my_alias".to_string())
        );
        assert_eq!(
            extract_oracle_database_name("scott/tiger@db.local:1521/sales-prod"),
            Some("sales-prod".to_string())
        );
        assert_eq!(
            extract_oracle_server_name("oracle://u:p@db.example.com:1521/FREEPDB1"),
            "db.example.com"
        );
        assert_eq!(
            extract_oracle_server_name("oracle://u:p@[::1]:1521/FREEPDB1"),
            "::1"
        );
        assert_eq!(
            extract_oracle_server_name("oracles://u:p@[2001:db8::1]:1522/FREEPDB1"),
            "2001:db8::1"
        );
        assert_eq!(
            extract_oracle_server_name("scott/tiger@ora-host.internal:1521/FREEPDB1"),
            "ora-host.internal"
        );
    }

    #[test]
    fn test_normalize_oracle_sql() {
        assert_eq!(
            normalize_oracle_sql("  SELECT * FROM DUAL;  "),
            "SELECT * FROM DUAL"
        );
        assert_eq!(
            normalize_oracle_sql("SELECT 1 FROM DUAL"),
            "SELECT 1 FROM DUAL"
        );
        assert_eq!(
            normalize_oracle_sql("  BEGIN NULL; END;  "),
            "BEGIN NULL; END;"
        );
        assert_eq!(
            normalize_oracle_sql("declare x number := 1; begin null; end;"),
            "declare x number := 1; begin null; end;"
        );
    }

    #[test]
    fn test_parse_oracle_schema_and_table() {
        assert_eq!(
            parse_oracle_schema_and_table(r#""HR"."EMPLOYEES""#),
            (Some("HR"), "EMPLOYEES")
        );
        assert_eq!(
            parse_oracle_schema_and_table("CUSTOMERS"),
            (None, "CUSTOMERS")
        );
    }

    #[test]
    fn test_oracle_connector_dialect_and_invalid_identifier() {
        let conn = OracleConnector::new("oracle://u:p@localhost:1521/FREEPDB1");
        assert_eq!(conn.dialect().name(), "oracle");

        let rt = tokio::runtime::Runtime::new().unwrap();
        let err = rt.block_on(async {
            let mut stream = conn.extract_table_batches("HR.EMP; DROP TABLE EMP--", 10);
            stream.next().await.unwrap().unwrap_err()
        });
        assert!(!err.to_string().is_empty());
    }
}
