use crate::connectors::dialect::SqlDialect;
use crate::connectors::mssql_dialect::escape_sql_string_inner;
use crate::connectors::postgres_dialect::{pg_quote_identifier_segment, pg_quote_table_identifier};
use crate::extraction_advisor::WatermarkType;
use anyhow::Result;

/// SQLite dialect implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct SqliteDialect;

/// Shared singleton instance of [`SqliteDialect`].
pub static SQLITE_DIALECT: SqliteDialect = SqliteDialect;

/// Safely quote a single SQLite identifier segment (schema, table, or column name).
pub fn sqlite_quote_identifier_segment(segment: &str) -> Result<String> {
    pg_quote_identifier_segment(segment)
}

/// Safely quote a SQLite table identifier (`"main"."table"` or `"table"`).
pub fn sqlite_quote_table_identifier(table: &str) -> Result<String> {
    pg_quote_table_identifier(table)
}

/// Format and validate a persisted watermark value as a safe SQLite literal.
pub fn sqlite_format_watermark_literal(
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
            if trimmed.is_empty()
                || trimmed.len() > 64
                || !trimmed.chars().next().is_some_and(|c| c.is_ascii_digit())
                || !trimmed.chars().all(|c| {
                    c.is_ascii_digit() || matches!(c, '-' | ':' | '.' | 'T' | 'Z' | '+' | ' ')
                })
            {
                anyhow::bail!("Invalid DateTime watermark value: {}", last_value);
            }
            Ok(format!("'{}'", trimmed))
        }
        WatermarkType::RowVersion => {
            anyhow::bail!("RowVersion watermarks are not supported by SQLite")
        }
    }
}

impl SqlDialect for SqliteDialect {
    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn default_schema(&self) -> &'static str {
        "main"
    }

    fn supports_cdc(&self) -> bool {
        false
    }

    fn supports_change_tracking(&self) -> bool {
        false
    }

    fn quote_identifier(&self, segment: &str) -> Result<String> {
        sqlite_quote_identifier_segment(segment)
    }

    fn quote_table(&self, schema: &str, table: &str) -> Result<String> {
        if schema.trim().is_empty() {
            sqlite_quote_identifier_segment(table)
        } else {
            Ok(format!(
                "{}.{}",
                sqlite_quote_identifier_segment(schema)?,
                sqlite_quote_identifier_segment(table)?
            ))
        }
    }

    fn quote_table_identifier(&self, table: &str) -> Result<String> {
        sqlite_quote_table_identifier(table)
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
        sqlite_format_watermark_literal(watermark_type, last_value)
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
        let lower = data_type.trim().to_ascii_lowercase();
        lower.contains("date") || lower.contains("time")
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
        anyhow::bail!("SQL Server CDC is not supported by SQLite")
    }

    fn build_cdc_bounds_query(&self, _capture_instance: &str, _last_lsn: &str) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by SQLite")
    }

    fn build_cdc_changes_query(
        &self,
        _capture_instance: &str,
        _from_lsn_inclusive: &str,
        _to_lsn_inclusive: &str,
        _track_deletes: bool,
    ) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by SQLite")
    }

    fn build_ct_current_version_query(&self) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by SQLite")
    }

    fn build_ct_bounds_query(&self, _schema: &str, _table: &str) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by SQLite")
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
        anyhow::bail!("SQL Server Change Tracking is not supported by SQLite")
    }

    fn build_database_metadata_query(&self) -> &'static str {
        "SELECT 'sqlite' AS \"DatabaseName\", name AS \"SchemaName\" FROM pragma_database_list"
    }

    fn build_table_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                'main' AS "TABLE_SCHEMA",
                name AS "TABLE_NAME",
                CASE type WHEN 'table' THEN 'BASE TABLE' ELSE UPPER(type) END AS "TABLE_TYPE"
            FROM sqlite_master
            WHERE type IN ('table', 'view')
              AND name NOT LIKE 'sqlite_%'
            ORDER BY name
        "#
    }

    fn build_column_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                'main' AS "TABLE_SCHEMA",
                m.name AS "TABLE_NAME",
                c.name AS "COLUMN_NAME",
                CASE WHEN c.type = '' THEN 'TEXT' ELSE c.type END AS "DATA_TYPE",
                CASE WHEN c."notnull" = 0 THEN 'YES' ELSE 'NO' END AS "IS_NULLABLE",
                CASE WHEN c.pk > 0 THEN 1 ELSE 0 END AS "IS_PRIMARY_KEY",
                CASE WHEN c.pk = 1 AND UPPER(c.type) = 'INTEGER' THEN 1 ELSE 0 END AS "IS_IDENTITY"
            FROM sqlite_master m
            JOIN pragma_table_info(m.name) c
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
            ORDER BY m.name, c.cid
        "#
    }

    fn build_primary_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                'main' AS "TABLE_SCHEMA",
                m.name AS "TABLE_NAME",
                ('pk_' || m.name) AS "CONSTRAINT_NAME",
                c.name AS "COLUMN_NAME",
                c.pk AS "KEY_ORDINAL"
            FROM sqlite_master m
            JOIN pragma_table_info(m.name) c
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND c.pk > 0
            ORDER BY m.name, c.pk
        "#
    }

    fn build_foreign_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                'main' AS "PARENT_SCHEMA",
                m.name AS "PARENT_TABLE",
                fk."from" AS "PARENT_COLUMN",
                ('fk_' || m.name || '_' || fk.id) AS "FK_NAME",
                'main' AS "REFERENCED_SCHEMA",
                fk."table" AS "REFERENCED_TABLE",
                fk."to" AS "REFERENCED_COLUMN"
            FROM sqlite_master m
            JOIN pragma_foreign_key_list(m.name) fk
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
            ORDER BY m.name, fk.id, fk.seq
        "#
    }

    fn build_indexes_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                'main' AS "TABLE_SCHEMA",
                m.name AS "TABLE_NAME",
                il.name AS "INDEX_NAME",
                CASE WHEN il.origin = 'pk' THEN 'PRIMARY' ELSE 'BTREE' END AS "INDEX_TYPE",
                il."unique" AS "IS_UNIQUE",
                CASE WHEN il.origin = 'pk' THEN 1 ELSE 0 END AS "IS_PRIMARY_KEY",
                ii.name AS "COLUMN_NAME",
                (ii.seqno + 1) AS "KEY_ORDINAL",
                0 AS "IS_DESCENDING"
            FROM sqlite_master m
            JOIN pragma_index_list(m.name) il
            JOIN pragma_index_info(il.name) ii
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND ii.name IS NOT NULL
            ORDER BY m.name, il.name, ii.seqno
        "#
    }

    fn build_cdc_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_change_tracking_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_table_columns_query(&self, _schema: &str, table: &str) -> Result<String> {
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT
                name AS "COLUMN_NAME",
                CASE WHEN type = '' THEN 'TEXT' ELSE type END AS "DATA_TYPE",
                CASE WHEN "notnull" = 0 THEN 'YES' ELSE 'NO' END AS "IS_NULLABLE",
                CASE WHEN pk = 1 AND UPPER(type) = 'INTEGER' THEN 1 ELSE 0 END AS "IS_IDENTITY"
            FROM pragma_table_info('{}')
            ORDER BY cid
            "#,
            table_lit
        ))
    }

    fn build_table_row_counts_query(&self) -> &'static str {
        "SELECT 'main' AS schema_name, name AS table_name, 0 AS row_count FROM sqlite_master WHERE 1 = 0"
    }

    fn build_single_table_row_count_query(&self, _schema: &str, _table: &str) -> Result<String> {
        Ok("SELECT 0 AS row_count WHERE 1 = 0".to_string())
    }

    fn build_detect_watermark_columns_query(&self, _schema: &str, table: &str) -> Result<String> {
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT
                c.name AS column_name,
                CASE WHEN c.type = '' THEN 'TEXT' ELSE c.type END AS data_type,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM pragma_index_list('{table}') il
                        JOIN pragma_index_info(il.name) ii
                        WHERE ii.name = c.name
                    ) THEN 1
                    ELSE 0
                END AS is_indexed,
                CASE
                    WHEN LOWER(c.name) LIKE '%modified%' THEN 3
                    WHEN LOWER(c.name) LIKE '%updated%' THEN 3
                    WHEN LOWER(c.name) LIKE '%changed%' THEN 2
                    WHEN LOWER(c.name) LIKE '%timestamp%' THEN 2
                    WHEN LOWER(c.name) LIKE '%date%' THEN 1
                    WHEN LOWER(c.name) LIKE '%time%' THEN 1
                    ELSE 0
                END AS name_score
            FROM pragma_table_info('{table}') c
            WHERE UPPER(c.type) LIKE '%DATE%' OR UPPER(c.type) LIKE '%TIME%'
            ORDER BY (is_indexed * 10 + name_score) DESC, c.name
            "#,
            table = table_lit
        ))
    }

    fn build_detect_all_watermark_columns_query(&self) -> &'static str {
        r#"
            SELECT
                'main' AS schema_name,
                m.name AS table_name,
                c.name AS column_name,
                CASE WHEN c.type = '' THEN 'TEXT' ELSE c.type END AS data_type,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM pragma_index_list(m.name) il
                        JOIN pragma_index_info(il.name) ii
                        WHERE ii.name = c.name
                    ) THEN 1
                    ELSE 0
                END AS is_indexed,
                CASE
                    WHEN LOWER(c.name) LIKE '%modified%' THEN 3
                    WHEN LOWER(c.name) LIKE '%updated%' THEN 3
                    WHEN LOWER(c.name) LIKE '%changed%' THEN 2
                    WHEN LOWER(c.name) LIKE '%timestamp%' THEN 2
                    WHEN LOWER(c.name) LIKE '%date%' THEN 1
                    WHEN LOWER(c.name) LIKE '%time%' THEN 1
                    ELSE 0
                END AS name_score
            FROM sqlite_master m
            JOIN pragma_table_info(m.name) c
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND (UPPER(c.type) LIKE '%DATE%' OR UPPER(c.type) LIKE '%TIME%')
              AND (LOWER(c.name) LIKE '%modified%'
                   OR LOWER(c.name) LIKE '%updated%'
                   OR LOWER(c.name) LIKE '%changed%'
                   OR LOWER(c.name) LIKE '%timestamp%')
            ORDER BY m.name, (is_indexed * 10 + name_score) DESC, c.name
        "#
    }

    fn build_list_base_tables_query(&self) -> &'static str {
        r#"
            SELECT
                'main' AS "TABLE_SCHEMA",
                name AS "TABLE_NAME"
            FROM sqlite_master
            WHERE type = 'table'
              AND name NOT LIKE 'sqlite_%'
            ORDER BY name
        "#
    }

    fn build_table_primary_keys_query(&self, _schema: &str, table: &str) -> Result<String> {
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT name AS "COLUMN_NAME"
            FROM pragma_table_info('{}')
            WHERE pk > 0
            ORDER BY pk
            "#,
            table_lit
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sqlite_quote_and_literals() {
        assert_eq!(SQLITE_DIALECT.name(), "sqlite");
        assert_eq!(SQLITE_DIALECT.default_schema(), "main");
        assert!(!SQLITE_DIALECT.supports_cdc());
        assert!(!SQLITE_DIALECT.supports_change_tracking());
        assert_eq!(
            SQLITE_DIALECT.quote_table("main", "orders").unwrap(),
            "\"main\".\"orders\""
        );
        assert_eq!(SQLITE_DIALECT.format_bool_literal(true), "TRUE");
        assert_eq!(SQLITE_DIALECT.format_bool_literal(false), "FALSE");
        assert_eq!(
            SQLITE_DIALECT
                .format_watermark_literal(
                    &WatermarkType::DateTime,
                    &serde_json::json!("2026-05-01T12:34:56.123Z")
                )
                .unwrap(),
            "'2026-05-01T12:34:56.123Z'"
        );
        assert!(
            SQLITE_DIALECT
                .format_watermark_literal(&WatermarkType::RowVersion, &serde_json::json!("0x1"))
                .is_err()
        );
        assert_eq!(
            SQLITE_DIALECT
                .build_preview_query("main", "orders", Some("WHERE id > 1"), 10)
                .unwrap(),
            "SELECT * FROM \"main\".\"orders\" WHERE id > 1 LIMIT 10"
        );
        assert!(SQLITE_DIALECT.is_datetime_data_type("DATETIME"));
        assert!(SQLITE_DIALECT.is_datetime_data_type("TIMESTAMP"));
        assert!(!SQLITE_DIALECT.is_datetime_data_type("TEXT"));
    }
}
