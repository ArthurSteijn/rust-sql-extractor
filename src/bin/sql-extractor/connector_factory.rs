use anyhow::Result;
use clap::ValueEnum;
use rust_sql_extractor::connectors::Connector;
use std::sync::Arc;

/// Database driver backend selection for CLI and Web UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum ConnectorKind {
    /// Automatically choose ADBC for `adbc://`/`driver=`, Postgres for `postgres://`, MySQL for `mysql://`, SQLite for `sqlite:`, Oracle for `oracle://`/`oracles://`, otherwise Tiberius.
    #[default]
    Auto,
    /// Pure-Rust MSSQL TDS driver (`tiberius`, requires `--features mssql`).
    Tiberius,
    /// Pure-Rust PostgreSQL driver (`tokio-postgres`, requires `--features postgres`).
    Postgres,
    /// Pure-Rust MySQL / MariaDB driver (`mysql_async`, requires `--features mysql`).
    Mysql,
    /// Embedded SQLite driver (`rusqlite`, requires `--features sqlite`).
    Sqlite,
    /// Pure-Rust Oracle Database Thin driver (`oracledb`, requires `--features oracle`).
    Oracle,
    /// Apache Arrow ADBC driver manager (requires `--features adbc`).
    Adbc,
}

#[cfg_attr(not(feature = "ui"), allow(dead_code))]
impl ConnectorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectorKind::Auto => "auto",
            ConnectorKind::Tiberius => "tiberius",
            ConnectorKind::Postgres => "postgres",
            ConnectorKind::Mysql => "mysql",
            ConnectorKind::Sqlite => "sqlite",
            ConnectorKind::Oracle => "oracle",
            ConnectorKind::Adbc => "adbc",
        }
    }

    pub fn parse_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(ConnectorKind::Auto),
            "tiberius" => Some(ConnectorKind::Tiberius),
            "postgres" | "postgresql" => Some(ConnectorKind::Postgres),
            "mysql" | "mariadb" => Some(ConnectorKind::Mysql),
            "sqlite" | "sqlite3" => Some(ConnectorKind::Sqlite),
            "oracle" | "oracledb" => Some(ConnectorKind::Oracle),
            "adbc" => Some(ConnectorKind::Adbc),
            _ => None,
        }
    }
}

/// Detect whether a connection string targets PostgreSQL (`postgres://...`, `postgresql://...`,
/// or a libpq key-value string containing `dbname=`), excluding ADBC connection strings.
pub fn is_postgres_connection_string(conn_str: &str) -> bool {
    if is_adbc_connection_string(conn_str) {
        return false;
    }
    let trimmed = conn_str.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
        return true;
    }
    trimmed.split_whitespace().any(|part| {
        part.split_once('=')
            .is_some_and(|(k, v)| k.trim().eq_ignore_ascii_case("dbname") && !v.trim().is_empty())
    })
}

/// Detect whether a connection string targets MySQL / MariaDB (`mysql://...` or `mariadb://...`),
/// excluding ADBC connection strings.
pub fn is_mysql_connection_string(conn_str: &str) -> bool {
    if is_adbc_connection_string(conn_str) {
        return false;
    }
    let lower = conn_str.trim().to_ascii_lowercase();
    lower.starts_with("mysql://") || lower.starts_with("mariadb://")
}

/// Detect whether a connection string targets SQLite (`sqlite://...` or `sqlite:...`),
/// excluding ADBC connection strings.
pub fn is_sqlite_connection_string(conn_str: &str) -> bool {
    if is_adbc_connection_string(conn_str) {
        return false;
    }
    let lower = conn_str.trim().to_ascii_lowercase();
    lower.starts_with("sqlite://") || lower.starts_with("sqlite:")
}

/// Detect whether a connection string targets Oracle (`oracle://...` or `oracles://...`),
/// excluding ADBC connection strings.
pub fn is_oracle_connection_string(conn_str: &str) -> bool {
    if is_adbc_connection_string(conn_str) {
        return false;
    }
    let lower = conn_str.trim().to_ascii_lowercase();
    lower.starts_with("oracle://") || lower.starts_with("oracles://")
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
/// Auto-selects ADBC for `adbc://...` / non-ODBC `driver=...`,
/// PostgreSQL for `postgres://` / `postgresql://` / `dbname=...` (when compiled with `postgres`),
/// MySQL for `mysql://` / `mariadb://` (when compiled with `mysql`),
/// SQLite for `sqlite://` / `sqlite:` (when compiled with `sqlite`),
/// Oracle for `oracle://` / `oracles://` (when compiled with `oracle`),
/// and otherwise Tiberius (MSSQL).
pub fn resolve_connector_kind(conn_str: &str, kind: ConnectorKind) -> ConnectorKind {
    match kind {
        ConnectorKind::Auto => {
            if cfg!(feature = "adbc") && is_adbc_connection_string(conn_str) {
                ConnectorKind::Adbc
            } else if cfg!(feature = "postgres") && is_postgres_connection_string(conn_str) {
                ConnectorKind::Postgres
            } else if cfg!(feature = "mysql") && is_mysql_connection_string(conn_str) {
                ConnectorKind::Mysql
            } else if cfg!(feature = "sqlite") && is_sqlite_connection_string(conn_str) {
                ConnectorKind::Sqlite
            } else if cfg!(feature = "oracle") && is_oracle_connection_string(conn_str) {
                ConnectorKind::Oracle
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
        ConnectorKind::Postgres => {
            #[cfg(feature = "postgres")]
            {
                let _ = adbc_driver;
                Ok(Arc::new(
                    rust_sql_extractor::connectors::postgres_connector::PostgresConnector::new(
                        conn_str,
                    ),
                ))
            }
            #[cfg(not(feature = "postgres"))]
            {
                let _ = adbc_driver;
                anyhow::bail!(
                    "PostgreSQL connector requested, but binary was built without the 'postgres' feature. Rebuild with --features postgres"
                )
            }
        }
        ConnectorKind::Mysql => {
            #[cfg(feature = "mysql")]
            {
                let _ = adbc_driver;
                Ok(Arc::new(
                    rust_sql_extractor::connectors::mysql_connector::MysqlConnector::new(conn_str),
                ))
            }
            #[cfg(not(feature = "mysql"))]
            {
                let _ = adbc_driver;
                anyhow::bail!(
                    "MySQL connector requested, but binary was built without the 'mysql' feature. Rebuild with --features mysql"
                )
            }
        }
        ConnectorKind::Sqlite => {
            #[cfg(feature = "sqlite")]
            {
                let _ = adbc_driver;
                Ok(Arc::new(
                    rust_sql_extractor::connectors::sqlite_connector::SqliteConnector::new(
                        conn_str,
                    ),
                ))
            }
            #[cfg(not(feature = "sqlite"))]
            {
                let _ = adbc_driver;
                anyhow::bail!(
                    "SQLite connector requested, but binary was built without the 'sqlite' feature. Rebuild with --features sqlite"
                )
            }
        }
        ConnectorKind::Oracle => {
            #[cfg(feature = "oracle")]
            {
                let _ = adbc_driver;
                Ok(Arc::new(
                    rust_sql_extractor::connectors::oracle_connector::OracleConnector::new(
                        conn_str,
                    ),
                ))
            }
            #[cfg(not(feature = "oracle"))]
            {
                let _ = adbc_driver;
                anyhow::bail!(
                    "Oracle connector requested, but binary was built without the 'oracle' feature. Rebuild with --features oracle"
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
                    "Tiberius MSSQL connector requested, but binary was built without the 'mssql' feature. Rebuild with --features mssql or pass --connector postgres / --connector mysql / --connector sqlite / --connector oracle / --connector adbc"
                )
            }
        }
        ConnectorKind::Auto => unreachable!("resolve_connector_kind never returns Auto"),
    }
}

/// Mask secrets across ADO-style MSSQL strings, PostgreSQL/MySQL/SQLite/Oracle URIs, and ADBC URIs.
#[allow(dead_code)]
pub fn mask_any_connection_string(conn_str: &str) -> String {
    if is_adbc_connection_string(conn_str) {
        #[cfg(feature = "adbc")]
        {
            return rust_sql_extractor::connectors::adbc_connector::mask_adbc_connection_string(
                conn_str,
            );
        }
    }
    if is_postgres_connection_string(conn_str) {
        #[cfg(feature = "postgres")]
        {
            return rust_sql_extractor::connectors::postgres_connector::mask_postgres_connection_string(
                conn_str,
            );
        }
    }
    if is_mysql_connection_string(conn_str) {
        #[cfg(feature = "mysql")]
        {
            return rust_sql_extractor::connectors::mysql_connector::mask_mysql_connection_string(
                conn_str,
            );
        }
    }
    if is_sqlite_connection_string(conn_str) {
        #[cfg(feature = "sqlite")]
        {
            return rust_sql_extractor::connectors::sqlite_connector::mask_sqlite_connection_string(
                conn_str,
            );
        }
    }
    if is_oracle_connection_string(conn_str) {
        #[cfg(feature = "oracle")]
        {
            return rust_sql_extractor::connectors::oracle_connector::mask_oracle_connection_string(
                conn_str,
            );
        }
    }
    if conn_str.contains("://") {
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

/// Extract database name from ADO-style MSSQL strings, PostgreSQL/MySQL/SQLite/Oracle URIs, or ADBC URIs.
#[allow(dead_code)]
pub fn extract_any_database_name(conn_str: &str) -> Option<String> {
    if is_adbc_connection_string(conn_str) {
        #[cfg(feature = "adbc")]
        {
            if let Some(db) =
                rust_sql_extractor::connectors::adbc_connector::extract_adbc_database_name(conn_str)
            {
                return Some(db);
            }
        }
    }
    if is_postgres_connection_string(conn_str) {
        #[cfg(feature = "postgres")]
        {
            if let Some(db) =
                rust_sql_extractor::connectors::postgres_connector::extract_postgres_database_name(
                    conn_str,
                )
            {
                return Some(db);
            }
        }
    }
    if is_mysql_connection_string(conn_str) {
        #[cfg(feature = "mysql")]
        {
            if let Some(db) =
                rust_sql_extractor::connectors::mysql_connector::extract_mysql_database_name(
                    conn_str,
                )
            {
                return Some(db);
            }
        }
    }
    if is_sqlite_connection_string(conn_str) {
        #[cfg(feature = "sqlite")]
        {
            if let Some(db) =
                rust_sql_extractor::connectors::sqlite_connector::extract_sqlite_database_name(
                    conn_str,
                )
            {
                return Some(db);
            }
        }
    }
    if is_oracle_connection_string(conn_str) {
        #[cfg(feature = "oracle")]
        {
            if let Some(db) =
                rust_sql_extractor::connectors::oracle_connector::extract_oracle_database_name(
                    conn_str,
                )
            {
                return Some(db);
            }
        }
    }
    if conn_str.contains("://") {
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

/// Extract server host name from ADO-style MSSQL strings, PostgreSQL/MySQL/SQLite/Oracle URIs, or ADBC URIs.
#[allow(dead_code)]
pub fn extract_any_server_name(conn_str: &str) -> String {
    if is_postgres_connection_string(conn_str) {
        #[cfg(feature = "postgres")]
        {
            return rust_sql_extractor::connectors::postgres_connector::extract_postgres_server_name(
                conn_str,
            );
        }
    }
    if is_mysql_connection_string(conn_str) {
        #[cfg(feature = "mysql")]
        {
            return rust_sql_extractor::connectors::mysql_connector::extract_mysql_server_name(
                conn_str,
            );
        }
    }
    if is_sqlite_connection_string(conn_str) {
        #[cfg(feature = "sqlite")]
        {
            return rust_sql_extractor::connectors::sqlite_connector::extract_sqlite_server_name(
                conn_str,
            );
        }
    }
    if is_oracle_connection_string(conn_str) {
        #[cfg(feature = "oracle")]
        {
            return rust_sql_extractor::connectors::oracle_connector::extract_oracle_server_name(
                conn_str,
            );
        }
    }
    if is_adbc_connection_string(conn_str) || conn_str.contains("://") {
        #[cfg(feature = "adbc")]
        {
            if let Ok(cfg) =
                rust_sql_extractor::connectors::adbc_connector::parse_adbc_connection_string(
                    conn_str,
                    Some("auto"),
                )
                && let Some(scheme_pos) = cfg.uri.find("://")
            {
                let after = &cfg.uri[scheme_pos + 3..];
                let authority = after.split(['/', '?']).next().unwrap_or("");
                let host_port = authority
                    .rsplit_once('@')
                    .map(|(_, hp)| hp)
                    .unwrap_or(authority);
                let host = host_port.split(':').next().unwrap_or("").trim();
                if !host.is_empty() {
                    return host.to_string();
                }
            }
        }
    }
    #[cfg(feature = "mssql")]
    {
        rust_sql_extractor::connectors::tiberius_connector::extract_server_name(conn_str)
    }
    #[cfg(not(feature = "mssql"))]
    {
        "localhost".to_string()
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

        let expected_auto_pg = if cfg!(feature = "postgres") {
            ConnectorKind::Postgres
        } else {
            ConnectorKind::Tiberius
        };
        assert_eq!(
            resolve_connector_kind(
                "postgresql://user:pw@localhost:5432/analytics",
                ConnectorKind::Auto
            ),
            expected_auto_pg
        );
        assert_eq!(
            resolve_connector_kind(
                "host=localhost port=5432 dbname=analytics user=pg",
                ConnectorKind::Auto
            ),
            expected_auto_pg
        );
        assert_eq!(
            resolve_connector_kind("postgres://localhost/db", ConnectorKind::Postgres),
            ConnectorKind::Postgres
        );

        let expected_auto_mysql = if cfg!(feature = "mysql") {
            ConnectorKind::Mysql
        } else {
            ConnectorKind::Tiberius
        };
        assert_eq!(
            resolve_connector_kind("mysql://root:pw@localhost:3306/app", ConnectorKind::Auto),
            expected_auto_mysql
        );
        assert_eq!(
            resolve_connector_kind("mariadb://root:pw@localhost:3306/app", ConnectorKind::Auto),
            expected_auto_mysql
        );
        assert_eq!(
            resolve_connector_kind("mysql://localhost/db", ConnectorKind::Mysql),
            ConnectorKind::Mysql
        );

        let expected_auto_sqlite = if cfg!(feature = "sqlite") {
            ConnectorKind::Sqlite
        } else {
            ConnectorKind::Tiberius
        };
        assert_eq!(
            resolve_connector_kind("sqlite:///tmp/app.db", ConnectorKind::Auto),
            expected_auto_sqlite
        );
        assert_eq!(
            resolve_connector_kind("sqlite::memory:", ConnectorKind::Auto),
            expected_auto_sqlite
        );
        assert_eq!(
            resolve_connector_kind("./local.db", ConnectorKind::Sqlite),
            ConnectorKind::Sqlite
        );

        let expected_auto_oracle = if cfg!(feature = "oracle") {
            ConnectorKind::Oracle
        } else {
            ConnectorKind::Tiberius
        };
        assert_eq!(
            resolve_connector_kind(
                "oracle://appuser:secret@db.internal:1521/FREEPDB1",
                ConnectorKind::Auto
            ),
            expected_auto_oracle
        );
        assert_eq!(
            resolve_connector_kind(
                "oracles://appuser:secret@db.internal:1522/FREEPDB1",
                ConnectorKind::Auto
            ),
            expected_auto_oracle
        );
        assert_eq!(
            resolve_connector_kind(
                "appuser/secret@db.internal:1521/FREEPDB1",
                ConnectorKind::Oracle
            ),
            ConnectorKind::Oracle
        );
        assert_eq!(
            resolve_connector_kind(
                "adbc://oracle?uri=oracle://appuser:secret@localhost:1521/FREEPDB1",
                ConnectorKind::Auto
            ),
            expected_auto_adbc
        );
        assert_eq!(
            resolve_connector_kind(
                "driver=oracle;uri=oracle://appuser:secret@localhost:1521/FREEPDB1",
                ConnectorKind::Auto
            ),
            expected_auto_adbc
        );
        assert!(!is_oracle_connection_string(
            "adbc://oracle?uri=oracle://appuser:secret@localhost:1521/FREEPDB1"
        ));
        assert!(!is_oracle_connection_string(
            "driver=oracle;uri=oracle://appuser:secret@localhost:1521/FREEPDB1"
        ));
        assert_eq!(ConnectorKind::Oracle.as_str(), "oracle");
        assert_eq!(
            ConnectorKind::parse_str("oracle"),
            Some(ConnectorKind::Oracle)
        );
        assert_eq!(
            ConnectorKind::parse_str("oracledb"),
            Some(ConnectorKind::Oracle)
        );
    }

    #[test]
    fn test_oracle_mask_and_metadata_extraction() {
        let uri = "oracle://appuser:s3cr3t@oracle.example.com:1521/FREEPDB1?wallet_password=wpw";
        let tls_uri = "oracles://appuser:s3cr3t@oracle.example.com:1522/SALESDB";

        #[cfg(feature = "oracle")]
        {
            let masked = mask_any_connection_string(uri);
            assert!(!masked.contains("s3cr3t"));
            assert!(!masked.contains("wpw"));
            assert!(masked.contains("********"));
            assert_eq!(extract_any_database_name(uri).as_deref(), Some("FREEPDB1"));
            assert_eq!(extract_any_server_name(uri), "oracle.example.com");
            assert_eq!(
                extract_any_database_name(tls_uri).as_deref(),
                Some("SALESDB")
            );
            assert_eq!(extract_any_server_name(tls_uri), "oracle.example.com");
        }
        #[cfg(not(feature = "oracle"))]
        {
            let _ = (uri, tls_uri);
        }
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
            #[cfg(any(feature = "delta", feature = "adbc"))]
            assert!(conn.supports_arrow_stream());
        }

        #[cfg(feature = "postgres")]
        {
            let conn = create_connector(
                "postgresql://postgres:pw@localhost:5432/app",
                ConnectorKind::Auto,
                None,
            )
            .unwrap();
            assert_eq!(conn.dialect().name(), "postgres");
            assert_eq!(conn.dialect().default_schema(), "public");
            #[cfg(any(feature = "delta", feature = "adbc"))]
            assert!(conn.supports_arrow_stream());
        }

        #[cfg(feature = "mysql")]
        {
            let conn = create_connector(
                "mysql://root:pw@localhost:3306/app",
                ConnectorKind::Auto,
                None,
            )
            .unwrap();
            assert_eq!(conn.dialect().name(), "mysql");
        }

        #[cfg(feature = "sqlite")]
        {
            let conn = create_connector("sqlite::memory:", ConnectorKind::Auto, None).unwrap();
            assert_eq!(conn.dialect().name(), "sqlite");
            assert_eq!(conn.dialect().default_schema(), "main");
        }

        #[cfg(feature = "oracle")]
        {
            let conn = create_connector(
                "oracle://appuser:pw@localhost:1521/FREEPDB1",
                ConnectorKind::Auto,
                None,
            )
            .unwrap();
            assert_eq!(conn.dialect().name(), "oracle");
            #[cfg(any(feature = "delta", feature = "adbc"))]
            assert!(conn.supports_arrow_stream());
        }
    }
}
