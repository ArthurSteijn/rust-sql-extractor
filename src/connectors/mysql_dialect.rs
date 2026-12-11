use crate::connectors::dialect::SqlDialect;
use crate::connectors::mssql_dialect::escape_sql_string_inner;
use crate::extraction_advisor::WatermarkType;
use anyhow::Result;

/// MySQL / MariaDB dialect implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct MysqlDialect;

/// Shared singleton instance of [`MysqlDialect`].
pub static MYSQL_DIALECT: MysqlDialect = MysqlDialect;

/// Safely quote a single MySQL identifier segment (database, table, or column name).
pub fn mysql_quote_identifier_segment(segment: &str) -> Result<String> {
    let trimmed = segment.trim();
    if trimmed.is_empty() {
        return Err(anyhow::anyhow!("SQL identifier segment cannot be empty"));
    }
    for token in &[
        ";", "--", "/*", "*/", "'", "\"", "[", "]", "\0", "\n", "\r", "\t",
    ] {
        if trimmed.contains(token) {
            return Err(anyhow::anyhow!(
                "SQL identifier segment contains illegal token: {:?}",
                token
            ));
        }
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err(anyhow::anyhow!(
            "SQL identifier segment contains control characters"
        ));
    }
    let clean = if trimmed.starts_with('`') && trimmed.ends_with('`') && trimmed.len() >= 2 {
        let inner = &trimmed[1..trimmed.len() - 1];
        if inner.trim().is_empty() {
            return Err(anyhow::anyhow!("Quoted SQL identifier cannot be empty"));
        }
        inner.replace("``", "`")
    } else {
        if trimmed.contains('`') {
            return Err(anyhow::anyhow!(
                "Unquoted SQL identifier segment contains illegal '`'"
            ));
        }
        trimmed.to_string()
    };
    Ok(format!("`{}`", clean.replace('`', "``")))
}

/// Safely quote a MySQL table identifier (`` `db`.`table` `` or `` `table` ``),
/// escaping embedded backticks and rejecting SQL injection tokens.
pub fn mysql_quote_table_identifier(table: &str) -> Result<String> {
    let trimmed = table.trim();
    if trimmed.is_empty() {
        return Err(anyhow::anyhow!("Table identifier cannot be empty"));
    }

    for token in &[
        ";", "--", "/*", "*/", "'", "\"", "[", "]", "\0", "\n", "\r", "\t",
    ] {
        if trimmed.contains(token) {
            return Err(anyhow::anyhow!(
                "Table identifier contains illegal character or token: {:?}",
                token
            ));
        }
    }

    if trimmed.chars().any(|c| c.is_control()) {
        return Err(anyhow::anyhow!(
            "Table identifier contains illegal control characters"
        ));
    }

    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let chars: Vec<char> = trimmed.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        let ch = chars[i];
        match ch {
            '`' => {
                if in_quotes && i + 1 < chars.len() && chars[i + 1] == '`' {
                    current.push('`');
                    current.push('`');
                    i += 2;
                    continue;
                }
                in_quotes = !in_quotes;
                current.push(ch);
            }
            '.' if !in_quotes => {
                let part = current.trim().to_string();
                if part.is_empty() {
                    return Err(anyhow::anyhow!("Table identifier part cannot be empty"));
                }
                parts.push(part);
                current.clear();
            }
            _ => current.push(ch),
        }
        i += 1;
    }

    if in_quotes {
        return Err(anyhow::anyhow!(
            "Unclosed backtick in table identifier: {}",
            trimmed
        ));
    }

    let last_part = current.trim().to_string();
    if last_part.is_empty() {
        return Err(anyhow::anyhow!("Table identifier part cannot be empty"));
    }
    parts.push(last_part);

    if parts.is_empty() || parts.len() > 3 {
        return Err(anyhow::anyhow!(
            "Table identifier must have between 1 and 3 dot-separated parts, found {}",
            parts.len()
        ));
    }

    let mut quoted_parts = Vec::with_capacity(parts.len());
    for part in parts {
        quoted_parts.push(mysql_quote_identifier_segment(&part)?);
    }

    Ok(quoted_parts.join("."))
}

/// Format and validate a persisted watermark value as a safe MySQL literal.
pub fn mysql_format_watermark_literal(
    watermark_type: &WatermarkType,
    last_value: &serde_json::Value,
) -> Result<String> {
    match watermark_type {
        WatermarkType::Identity => {
            if let Some(n) = last_value.as_i64() {
                return Ok(n.to_string());
            }
            if let Some(n) = last_value.as_u64() {
                return Ok(n.to_string());
            }
            if let Some(s) = last_value.as_str() {
                let trimmed = s.trim();
                let digits = trimmed.strip_prefix('-').unwrap_or(trimmed);
                if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
                    return Ok(trimmed.to_string());
                }
            }
            anyhow::bail!("Invalid Identity watermark value: {}", last_value)
        }
        WatermarkType::DateTime => {
            let val = last_value.as_str().ok_or_else(|| {
                anyhow::anyhow!("Invalid DateTime watermark value: {}", last_value)
            })?;
            let trimmed = val.trim();
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
                let utc = dt.with_timezone(&chrono::Utc);
                let base = utc.format("%Y-%m-%d %H:%M:%S");
                let subsec = format!("{:06}", utc.timestamp_subsec_micros());
                let frac = subsec.trim_end_matches('0');
                let ts = if frac.is_empty() {
                    base.to_string()
                } else {
                    format!("{}.{}", base, frac)
                };
                return Ok(format!("'{}'", ts));
            }
            if trimmed.is_empty()
                || !trimmed.chars().next().is_some_and(|c| c.is_ascii_digit())
                || !trimmed.chars().all(|c| {
                    c.is_ascii_digit() || matches!(c, '-' | ':' | '.' | 'T' | 'Z' | '+' | ' ')
                })
            {
                anyhow::bail!("Invalid DateTime watermark value: {}", last_value);
            }
            let without_tz = if let Some(rest) = trimmed.strip_suffix('Z') {
                rest
            } else if let Some(sep_idx) = trimmed.find(['T', ' ']) {
                let time_and_tz = &trimmed[sep_idx + 1..];
                if let Some(rel_idx) = time_and_tz.find(['+', '-']) {
                    &trimmed[..sep_idx + 1 + rel_idx]
                } else {
                    trimmed
                }
            } else {
                trimmed
            };

            let clean = without_tz.replace('T', " ");
            let mut parts = clean.split('.');
            let base = parts.next().unwrap_or("");
            let frac_raw = parts.next();
            if parts.next().is_some() || base.is_empty() || base.len() > 19 {
                anyhow::bail!("Invalid DateTime watermark value: {}", last_value);
            }
            let frac: String = match frac_raw {
                Some(f) => {
                    if !f.chars().all(|c| c.is_ascii_digit()) {
                        anyhow::bail!("Invalid DateTime watermark value: {}", last_value);
                    }
                    f.chars()
                        .take(6)
                        .collect::<String>()
                        .trim_end_matches('0')
                        .to_string()
                }
                None => String::new(),
            };
            let ts = if frac.is_empty() {
                base.to_string()
            } else {
                format!("{}.{}", base, frac)
            };
            Ok(format!("'{}'", ts))
        }
        WatermarkType::RowVersion => {
            anyhow::bail!("RowVersion watermarks are not supported by MySQL")
        }
    }
}

fn mysql_schema_expr(schema: &str) -> Result<String> {
    let trimmed = schema.trim();
    if trimmed.is_empty() {
        Ok("DATABASE()".to_string())
    } else {
        Ok(format!("'{}'", escape_sql_string_inner(trimmed)?))
    }
}

impl SqlDialect for MysqlDialect {
    fn name(&self) -> &'static str {
        "mysql"
    }

    fn default_schema(&self) -> &'static str {
        ""
    }

    fn supports_cdc(&self) -> bool {
        false
    }

    fn supports_change_tracking(&self) -> bool {
        false
    }

    fn quote_identifier(&self, segment: &str) -> Result<String> {
        mysql_quote_identifier_segment(segment)
    }

    fn quote_table(&self, schema: &str, table: &str) -> Result<String> {
        if schema.trim().is_empty() {
            mysql_quote_identifier_segment(table)
        } else {
            Ok(format!(
                "{}.{}",
                mysql_quote_identifier_segment(schema)?,
                mysql_quote_identifier_segment(table)?
            ))
        }
    }

    fn quote_table_identifier(&self, table: &str) -> Result<String> {
        mysql_quote_table_identifier(table)
    }

    fn escape_string_literal(&self, value: &str) -> Result<String> {
        Ok(format!("'{}'", escape_sql_string_inner(value)?))
    }

    fn format_bool_literal(&self, value: bool) -> &'static str {
        if value { "TRUE" } else { "FALSE" }
    }

    fn format_watermark_literal(
        &self,
        watermark_type: &WatermarkType,
        last_value: &serde_json::Value,
    ) -> Result<String> {
        mysql_format_watermark_literal(watermark_type, last_value)
    }

    fn build_select_all_query(
        &self,
        schema: &str,
        table: &str,
        where_clause: Option<&str>,
    ) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        match where_clause {
            Some(clause) if !clause.trim().is_empty() => {
                Ok(format!("SELECT * FROM {} {}", quoted_table, clause.trim()))
            }
            _ => Ok(format!("SELECT * FROM {}", quoted_table)),
        }
    }

    fn build_preview_query(
        &self,
        schema: &str,
        table: &str,
        where_clause: Option<&str>,
        limit: usize,
    ) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        match where_clause {
            Some(clause) if !clause.trim().is_empty() => Ok(format!(
                "SELECT * FROM {} {} LIMIT {}",
                quoted_table,
                clause.trim(),
                limit
            )),
            _ => Ok(format!("SELECT * FROM {} LIMIT {}", quoted_table, limit)),
        }
    }

    fn is_datetime_data_type(&self, data_type: &str) -> bool {
        matches!(
            data_type.trim().to_ascii_lowercase().as_str(),
            "datetime" | "timestamp" | "date"
        )
    }

    fn build_max_watermark_query(&self, schema: &str, table: &str, column: &str) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let quoted_col = self.quote_identifier(column)?;
        Ok(format!(
            "SELECT MAX({}) AS max_val FROM {}",
            quoted_col, quoted_table
        ))
    }

    fn build_watermark_extract_query(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        watermark_type: &WatermarkType,
        last_value: Option<&serde_json::Value>,
    ) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let quoted_col = self.quote_identifier(column)?;
        let where_clause = match last_value {
            Some(v) => {
                let formatted = self.format_watermark_literal(watermark_type, v)?;
                format!("WHERE {} > {} ", quoted_col, formatted)
            }
            None => String::new(),
        };
        Ok(format!(
            "SELECT * FROM {} {}ORDER BY {}",
            quoted_table, where_clause, quoted_col
        ))
    }

    fn build_cdc_max_lsn_query(&self) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by MySQL")
    }

    fn build_cdc_bounds_query(&self, _capture_instance: &str, _last_lsn: &str) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by MySQL")
    }

    fn build_cdc_changes_query(
        &self,
        _capture_instance: &str,
        _from_lsn_inclusive: &str,
        _to_lsn_inclusive: &str,
        _track_deletes: bool,
    ) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by MySQL")
    }

    fn build_ct_current_version_query(&self) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by MySQL")
    }

    fn build_ct_bounds_query(&self, _schema: &str, _table: &str) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by MySQL")
    }

    fn build_ct_changes_query(
        &self,
        _schema: &str,
        _table: &str,
        _primary_key_columns: &[String],
        _from_version: i64,
        _to_version: i64,
        _track_deletes: bool,
    ) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by MySQL")
    }

    fn build_database_metadata_query(&self) -> &'static str {
        "SELECT DATABASE() AS DatabaseName, SCHEMA_NAME AS SchemaName FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = DATABASE()"
    }

    fn build_table_metadata_query(&self) -> &'static str {
        r#"
            SELECT DISTINCT
                TABLE_SCHEMA,
                TABLE_NAME,
                TABLE_TYPE
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = DATABASE()
            ORDER BY TABLE_SCHEMA, TABLE_NAME
        "#
    }

    fn build_column_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                c.TABLE_SCHEMA,
                c.TABLE_NAME,
                c.COLUMN_NAME,
                c.DATA_TYPE,
                c.IS_NULLABLE,
                CASE WHEN c.COLUMN_KEY = 'PRI' THEN 1 ELSE 0 END AS IS_PRIMARY_KEY,
                CASE WHEN c.EXTRA LIKE '%auto_increment%' THEN 1 ELSE 0 END AS IS_IDENTITY
            FROM information_schema.COLUMNS c
            WHERE c.TABLE_SCHEMA = DATABASE()
            ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION
        "#
    }

    fn build_primary_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                TABLE_SCHEMA,
                TABLE_NAME,
                CONSTRAINT_NAME,
                COLUMN_NAME,
                CAST(ORDINAL_POSITION AS SIGNED) AS KEY_ORDINAL
            FROM information_schema.KEY_COLUMN_USAGE
            WHERE TABLE_SCHEMA = DATABASE()
              AND CONSTRAINT_NAME = 'PRIMARY'
            ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION
        "#
    }

    fn build_foreign_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                TABLE_SCHEMA AS PARENT_SCHEMA,
                TABLE_NAME AS PARENT_TABLE,
                COLUMN_NAME AS PARENT_COLUMN,
                CONSTRAINT_NAME AS FK_NAME,
                REFERENCED_TABLE_SCHEMA AS REFERENCED_SCHEMA,
                REFERENCED_TABLE_NAME AS REFERENCED_TABLE,
                REFERENCED_COLUMN_NAME AS REFERENCED_COLUMN
            FROM information_schema.KEY_COLUMN_USAGE
            WHERE TABLE_SCHEMA = DATABASE()
              AND REFERENCED_TABLE_NAME IS NOT NULL
            ORDER BY TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, ORDINAL_POSITION
        "#
    }

    fn build_indexes_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                TABLE_SCHEMA,
                TABLE_NAME,
                INDEX_NAME,
                INDEX_TYPE,
                CASE WHEN NON_UNIQUE = 0 THEN 1 ELSE 0 END AS IS_UNIQUE,
                CASE WHEN INDEX_NAME = 'PRIMARY' THEN 1 ELSE 0 END AS IS_PRIMARY_KEY,
                COLUMN_NAME,
                CAST(SEQ_IN_INDEX AS SIGNED) AS KEY_ORDINAL,
                CASE WHEN COLLATION = 'D' THEN 1 ELSE 0 END AS IS_DESCENDING
            FROM information_schema.STATISTICS
            WHERE TABLE_SCHEMA = DATABASE()
            ORDER BY TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX
        "#
    }

    fn build_cdc_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_change_tracking_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_table_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_expr = mysql_schema_expr(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT
                COLUMN_NAME,
                DATA_TYPE,
                IS_NULLABLE,
                CASE WHEN EXTRA LIKE '%auto_increment%' THEN 1 ELSE 0 END AS IS_IDENTITY
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = {} AND TABLE_NAME = '{}'
            ORDER BY ORDINAL_POSITION
            "#,
            schema_expr, table_lit
        ))
    }

    fn build_table_row_counts_query(&self) -> &'static str {
        r#"
            SELECT
                TABLE_SCHEMA AS schema_name,
                TABLE_NAME AS table_name,
                CAST(COALESCE(TABLE_ROWS, 0) AS SIGNED) AS row_count
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_TYPE = 'BASE TABLE'
        "#
    }

    fn build_single_table_row_count_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_expr = mysql_schema_expr(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT CAST(COALESCE(TABLE_ROWS, 0) AS SIGNED) AS row_count
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = {}
              AND TABLE_NAME = '{}'
              AND TABLE_TYPE = 'BASE TABLE'
            "#,
            schema_expr, table_lit
        ))
    }

    fn build_detect_watermark_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_expr = mysql_schema_expr(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT
                c.COLUMN_NAME AS column_name,
                c.DATA_TYPE AS data_type,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM information_schema.STATISTICS s
                        WHERE s.TABLE_SCHEMA = c.TABLE_SCHEMA
                          AND s.TABLE_NAME = c.TABLE_NAME
                          AND s.COLUMN_NAME = c.COLUMN_NAME
                    ) THEN 1
                    ELSE 0
                END AS is_indexed,
                CASE
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%modified%' THEN 3
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%updated%' THEN 3
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%changed%' THEN 2
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%timestamp%' THEN 2
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%date%' THEN 1
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%time%' THEN 1
                    ELSE 0
                END AS name_score
            FROM information_schema.COLUMNS c
            WHERE c.TABLE_SCHEMA = {}
              AND c.TABLE_NAME = '{}'
              AND LOWER(c.DATA_TYPE) IN ('datetime', 'timestamp', 'date')
            ORDER BY (is_indexed * 10 + name_score) DESC, c.COLUMN_NAME
            "#,
            schema_expr, table_lit
        ))
    }

    fn build_detect_all_watermark_columns_query(&self) -> &'static str {
        r#"
            SELECT
                c.TABLE_SCHEMA AS schema_name,
                c.TABLE_NAME AS table_name,
                c.COLUMN_NAME AS column_name,
                c.DATA_TYPE AS data_type,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM information_schema.STATISTICS s
                        WHERE s.TABLE_SCHEMA = c.TABLE_SCHEMA
                          AND s.TABLE_NAME = c.TABLE_NAME
                          AND s.COLUMN_NAME = c.COLUMN_NAME
                    ) THEN 1
                    ELSE 0
                END AS is_indexed,
                CASE
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%modified%' THEN 3
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%updated%' THEN 3
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%changed%' THEN 2
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%timestamp%' THEN 2
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%date%' THEN 1
                    WHEN LOWER(c.COLUMN_NAME) LIKE '%time%' THEN 1
                    ELSE 0
                END AS name_score
            FROM information_schema.COLUMNS c
            JOIN information_schema.TABLES t
              ON c.TABLE_SCHEMA = t.TABLE_SCHEMA
             AND c.TABLE_NAME = t.TABLE_NAME
            WHERE c.TABLE_SCHEMA = DATABASE()
              AND t.TABLE_TYPE = 'BASE TABLE'
              AND LOWER(c.DATA_TYPE) IN ('datetime', 'timestamp', 'date')
              AND (LOWER(c.COLUMN_NAME) LIKE '%modified%'
                   OR LOWER(c.COLUMN_NAME) LIKE '%updated%'
                   OR LOWER(c.COLUMN_NAME) LIKE '%changed%'
                   OR LOWER(c.COLUMN_NAME) LIKE '%timestamp%')
            ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, (is_indexed * 10 + name_score) DESC, c.COLUMN_NAME
        "#
    }

    fn build_list_base_tables_query(&self) -> &'static str {
        r#"
            SELECT
                TABLE_SCHEMA,
                TABLE_NAME
            FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_SCHEMA, TABLE_NAME
        "#
    }

    fn build_table_primary_keys_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_expr = mysql_schema_expr(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT COLUMN_NAME
            FROM information_schema.KEY_COLUMN_USAGE
            WHERE TABLE_SCHEMA = {}
              AND TABLE_NAME = '{}'
              AND CONSTRAINT_NAME = 'PRIMARY'
            ORDER BY ORDINAL_POSITION
            "#,
            schema_expr, table_lit
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mysql_quote_identifier_segment() {
        assert_eq!(mysql_quote_identifier_segment("id").unwrap(), "`id`");
        assert_eq!(mysql_quote_identifier_segment("`col`").unwrap(), "`col`");
        assert_eq!(
            mysql_quote_identifier_segment("`col``name`").unwrap(),
            "`col``name`"
        );
        assert!(mysql_quote_identifier_segment("").is_err());
        assert!(mysql_quote_identifier_segment("col; DROP TABLE x").is_err());
        assert!(mysql_quote_identifier_segment("col -- comment").is_err());
        assert!(mysql_quote_identifier_segment("[col]").is_err());
    }

    #[test]
    fn test_mysql_quote_table_identifier() {
        assert_eq!(
            mysql_quote_table_identifier("appdb.orders").unwrap(),
            "`appdb`.`orders`"
        );
        assert_eq!(mysql_quote_table_identifier("users").unwrap(), "`users`");
        assert_eq!(MYSQL_DIALECT.quote_table("", "users").unwrap(), "`users`");
        assert!(mysql_quote_table_identifier("appdb.users; DROP TABLE users--").is_err());
        assert!(mysql_quote_table_identifier("`unclosed").is_err());
    }

    #[test]
    fn test_mysql_bool_and_watermark_literals() {
        assert_eq!(MYSQL_DIALECT.format_bool_literal(true), "TRUE");
        assert_eq!(MYSQL_DIALECT.format_bool_literal(false), "FALSE");
        assert_eq!(
            MYSQL_DIALECT
                .format_watermark_literal(&WatermarkType::Identity, &serde_json::json!(99))
                .unwrap(),
            "99"
        );
        assert_eq!(
            MYSQL_DIALECT
                .format_watermark_literal(
                    &WatermarkType::DateTime,
                    &serde_json::json!("2026-05-01T14:34:56.123456+02:00")
                )
                .unwrap(),
            "'2026-05-01 12:34:56.123456'"
        );
        assert_eq!(
            MYSQL_DIALECT
                .format_watermark_literal(
                    &WatermarkType::DateTime,
                    &serde_json::json!("2026-05-01 12:34:56.789000")
                )
                .unwrap(),
            "'2026-05-01 12:34:56.789'"
        );
        assert!(
            MYSQL_DIALECT
                .format_watermark_literal(&WatermarkType::RowVersion, &serde_json::json!("0x1"))
                .is_err()
        );
    }

    #[test]
    fn test_mysql_preview_and_capabilities() {
        assert_eq!(MYSQL_DIALECT.name(), "mysql");
        assert!(!MYSQL_DIALECT.supports_cdc());
        assert!(!MYSQL_DIALECT.supports_change_tracking());
        assert_eq!(
            MYSQL_DIALECT
                .build_preview_query("testdb", "orders", Some("WHERE id > 5"), 25)
                .unwrap(),
            "SELECT * FROM `testdb`.`orders` WHERE id > 5 LIMIT 25"
        );
        assert!(MYSQL_DIALECT.build_cdc_max_lsn_query().is_err());
        assert!(MYSQL_DIALECT.build_ct_current_version_query().is_err());
        assert!(MYSQL_DIALECT.is_datetime_data_type("datetime"));
        assert!(MYSQL_DIALECT.is_datetime_data_type("timestamp"));
        assert!(!MYSQL_DIALECT.is_datetime_data_type("varchar"));
    }
}
