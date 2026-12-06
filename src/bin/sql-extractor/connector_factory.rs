use anyhow::Result;
use clap::ValueEnum;
use rust_sql_extractor::connectors::Connector;
use std::sync::Arc;

/// Database driver backend selection for CLI and Web UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum ConnectorKind {
    /// Automatically choose ADBC for `adbc://` or `driver=` strings, otherwise Tiberius.
    #[default]
    Auto,
    /// Pure-Rust MSSQL TDS driver (`tiberius`, requires `--features mssql`).
    Tiberius,
    /// Apache Arrow ADBC driver manager (requires `--features adbc`).
    Adbc,
}

#[cfg_attr(not(feature = "ui"), allow(dead_code))]
impl ConnectorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectorKind::Auto => "auto",
            ConnectorKind::Tiberius => "tiberius",
            ConnectorKind::Adbc => "adbc",
        }
    }

    pub fn parse_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(ConnectorKind::Auto),
            "tiberius" => Some(ConnectorKind::Tiberius),
            "adbc" => Some(ConnectorKind::Adbc),
            _ => None,
        }
    }
}

/// Detect whether a connection string targets ADBC (`adbc://...` or `driver=...`,
/// excluding ODBC Driver Manager brace names like `Driver={ODBC Driver 18 for SQL Server}`).
pub fn is_adbc_connection_string(conn_str: &str) -> bool {
    let trimmed = conn_str.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("adbc://") {
        return true;
    }
    trimmed.split(';').any(|part| {
        let Some((k, v)) = part.split_once('=') else {
            return false;
        };
        if !k.trim().eq_ignore_ascii_case("driver") {
            return false;
        }
        let val = v.trim();
        !val.is_empty() && !val.starts_with('{')
    })
}

/// Resolve [`ConnectorKind::Auto`] to a concrete driver backend.
///
/// Only auto-selects ADBC when the `adbc` feature is compiled in and the connection
/// string explicitly targets ADBC (`adbc://...` or non-ODBC `driver=...`).
pub fn resolve_connector_kind(conn_str: &str, kind: ConnectorKind) -> ConnectorKind {
    match kind {
        ConnectorKind::Auto => {
            if cfg!(feature = "adbc") && is_adbc_connection_string(conn_str) {
                ConnectorKind::Adbc
            } else {
                ConnectorKind::Tiberius
            }
        }
        explicit => explicit,
    }
}

/// Instantiate the requested [`Connector`] implementation.
pub fn create_connector(
    conn_str: &str,
    kind: ConnectorKind,
    adbc_driver: Option<&str>,
) -> Result<Arc<dyn Connector>> {
    match resolve_connector_kind(conn_str, kind) {
        ConnectorKind::Adbc => {
            #[cfg(feature = "adbc")]
            {
                let conn =
                    rust_sql_extractor::connectors::adbc_connector::AdbcConnector::from_connection_string(
                        conn_str,
                        adbc_driver,
                    )?;
                Ok(Arc::new(conn))
            }
            #[cfg(not(feature = "adbc"))]
            {
                let _ = adbc_driver;
                anyhow::bail!(
                    "ADBC connector requested, but binary was built without the 'adbc' feature. Rebuild with --features adbc"
                )
            }
        }
        ConnectorKind::Tiberius => {
            #[cfg(feature = "mssql")]
            {
                let _ = adbc_driver;
                Ok(Arc::new(
                    rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector::new(
                        conn_str,
                    ),
                ))
            }
            #[cfg(not(feature = "mssql"))]
            {
                let _ = adbc_driver;
                anyhow::bail!(
                    "Tiberius MSSQL connector requested, but binary was built without the 'mssql' feature. Rebuild with --features mssql or pass --connector adbc"
                )
            }
        }
        ConnectorKind::Auto => unreachable!("resolve_connector_kind never returns Auto"),
    }
}

/// Mask secrets across both ADO-style MSSQL strings and ADBC URIs.
#[allow(dead_code)]
pub fn mask_any_connection_string(conn_str: &str) -> String {
    if is_adbc_connection_string(conn_str) || conn_str.contains("://") {
        #[cfg(feature = "adbc")]
        {
            return rust_sql_extractor::connectors::adbc_connector::mask_adbc_connection_string(
                conn_str,
            );
        }
    }
    #[cfg(feature = "mssql")]
    {
        rust_sql_extractor::connectors::tiberius_connector::mask_connection_string(conn_str)
    }
    #[cfg(not(feature = "mssql"))]
    {
        "********".to_string()
    }
}

/// Extract database name from either ADO-style MSSQL strings or ADBC URIs.
#[allow(dead_code)]
pub fn extract_any_database_name(conn_str: &str) -> Option<String> {
    if is_adbc_connection_string(conn_str) || conn_str.contains("://") {
        #[cfg(feature = "adbc")]
        {
            if let Some(db) =
                rust_sql_extractor::connectors::adbc_connector::extract_adbc_database_name(conn_str)
            {
                return Some(db);
            }
        }
    }
    #[cfg(feature = "mssql")]
    {
        rust_sql_extractor::connectors::tiberius_connector::extract_database_name(conn_str)
    }
    #[cfg(not(feature = "mssql"))]
    {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_connector_kind_auto_and_explicit() {
        let expected_auto_adbc = if cfg!(feature = "adbc") {
            ConnectorKind::Adbc
        } else {
            ConnectorKind::Tiberius
        };

        assert_eq!(
            resolve_connector_kind("Server=localhost;Database=app;", ConnectorKind::Auto),
            ConnectorKind::Tiberius
        );
        assert_eq!(
            resolve_connector_kind(
                "Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=app;",
                ConnectorKind::Auto
            ),
            ConnectorKind::Tiberius
        );
        assert_eq!(
            resolve_connector_kind(
                "adbc://mssql?uri=sqlserver://localhost",
                ConnectorKind::Auto
            ),
            expected_auto_adbc
        );
        assert_eq!(
            resolve_connector_kind(
                "driver=postgresql;uri=postgresql://localhost/db",
                ConnectorKind::Auto
            ),
            expected_auto_adbc
        );
        assert_eq!(
            resolve_connector_kind("sqlserver://localhost:1433", ConnectorKind::Adbc),
            ConnectorKind::Adbc
        );
        assert_eq!(
            resolve_connector_kind(
                "adbc://mssql?uri=sqlserver://localhost",
                ConnectorKind::Tiberius
            ),
            ConnectorKind::Tiberius
        );
    }

    #[test]
    fn test_create_connector_supports_arrow_stream_for_adbc() {
        #[cfg(feature = "adbc")]
        {
            let conn = create_connector(
                "driver=mssql;uri=sqlserver://sa:pw@localhost:1433?database=db",
                ConnectorKind::Auto,
                None,
            )
            .unwrap();
            assert!(conn.supports_arrow_stream());
        }

        #[cfg(feature = "mssql")]
        {
            let conn = create_connector(
                "Server=localhost;Database=db;User ID=sa;Password=pw",
                ConnectorKind::Auto,
                None,
            )
            .unwrap();
            assert!(!conn.supports_arrow_stream());
        }
    }
}
