use crate::connectors::dialect::{RowidBound, SqlDialect, strip_leading_where};
use crate::connectors::mssql_dialect::escape_sql_string_inner;
use crate::connectors::postgres_dialect::{pg_quote_identifier_segment, pg_quote_table_identifier};
use crate::extraction_advisor::WatermarkType;
use anyhow::Result;

/// Oracle Database dialect implementation (12c–26ai).
#[derive(Debug, Default, Clone, Copy)]
pub struct OracleDialect;

/// Shared singleton instance of [`OracleDialect`].
pub static ORACLE_DIALECT: OracleDialect = OracleDialect;

/// Safely quote a single Oracle identifier segment (schema, table, or column name).
pub fn oracle_quote_identifier_segment(segment: &str) -> Result<String> {
    pg_quote_identifier_segment(segment)
}

/// Safely quote an Oracle table identifier (`"SCHEMA"."TABLE"` or `"TABLE"`),
/// escaping embedded double quotes and rejecting SQL injection tokens.
pub fn oracle_quote_table_identifier(table: &str) -> Result<String> {
    pg_quote_table_identifier(table)
}

/// Validate an Oracle identifier segment and return its unquoted raw name
/// suitable for single-quoted dictionary lookup literals.
fn unquote_oracle_identifier(raw: &str) -> Result<String> {
    let quoted = oracle_quote_identifier_segment(raw)?;
    let inner = quoted
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(&quoted);
    Ok(inner.replace("\"\"", "\""))
}

/// Build an Oracle SQL expression resolving to either an escaped schema literal
/// or the session's current schema when `schema` is empty.
fn oracle_schema_expr(schema: &str) -> Result<String> {
    let trimmed = schema.trim();
    if trimmed.is_empty() {
        Ok("SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')".to_string())
    } else {
        let clean = unquote_oracle_identifier(trimmed)?;
        Ok(format!("'{}'", escape_sql_string_inner(&clean)?))
    }
}

/// Format and validate a persisted watermark value as a safe Oracle SQL literal.
pub fn oracle_format_watermark_literal(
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
                let base = dt.format("%Y-%m-%d %H:%M:%S");
                let subsec = format!("{:09}", dt.timestamp_subsec_nanos());
                let frac = subsec.trim_end_matches('0');
                let ts = if frac.is_empty() {
                    base.to_string()
                } else {
                    format!("{}.{}", base, frac)
                };
                return Ok(format!("TIMESTAMP '{} {}'", ts, dt.format("%:z")));
            }
            if trimmed.is_empty()
                || !trimmed.chars().next().is_some_and(|c| c.is_ascii_digit())
                || !trimmed.chars().all(|c| {
                    c.is_ascii_digit() || matches!(c, '-' | ':' | '.' | 'T' | 'Z' | '+' | ' ')
                })
            {
                anyhow::bail!("Invalid DateTime watermark value: {}", last_value);
            }

            let (without_tz, tz_suffix) = if let Some(rest) = trimmed.strip_suffix('Z') {
                (rest.trim_end(), Some("+00:00"))
            } else if let Some(sep_idx) = trimmed.find(['T', ' ']) {
                let time_and_tz = &trimmed[sep_idx + 1..];
                if let Some(rel_idx) = time_and_tz.find(['+', '-']) {
                    let abs_idx = sep_idx + 1 + rel_idx;
                    (
                        trimmed[..abs_idx].trim_end(),
                        Some(trimmed[abs_idx..].trim()),
                    )
                } else {
                    (trimmed, None)
                }
            } else {
                (trimmed, None)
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
                        .take(9)
                        .collect::<String>()
                        .trim_end_matches('0')
                        .to_string()
                }
                None => String::new(),
            };

            // Normalize date-only literals (YYYY-MM-DD) to midnight timestamp so they
            // work uniformly across Oracle DATE and TIMESTAMP columns.
            let normalized_base = if base.len() == 10 && !base.contains(' ') && frac.is_empty() {
                format!("{} 00:00:00", base)
            } else {
                base.to_string()
            };

            let ts = if frac.is_empty() {
                normalized_base
            } else {
                format!("{}.{}", normalized_base, frac)
            };

            if let Some(tz) = tz_suffix {
                if !(tz.starts_with('+') || tz.starts_with('-'))
                    || !tz[1..].chars().all(|c| c.is_ascii_digit() || c == ':')
                    || tz.len() < 4
                {
                    anyhow::bail!("Invalid DateTime watermark value: {}", last_value);
                }
                Ok(format!("TIMESTAMP '{} {}'", ts, tz))
            } else {
                Ok(format!("TIMESTAMP '{}'", ts))
            }
        }
        WatermarkType::RowVersion => {
            anyhow::bail!("RowVersion watermarks are not supported by Oracle")
        }
    }
}

impl SqlDialect for OracleDialect {
    fn name(&self) -> &'static str {
        "oracle"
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

    fn build_ping_query(&self) -> &'static str {
        "SELECT 1 FROM DUAL"
    }

    fn quote_identifier(&self, segment: &str) -> Result<String> {
        oracle_quote_identifier_segment(segment)
    }

    fn quote_table(&self, schema: &str, table: &str) -> Result<String> {
        if schema.trim().is_empty() {
            oracle_quote_identifier_segment(table)
        } else {
            Ok(format!(
                "{}.{}",
                oracle_quote_identifier_segment(schema)?,
                oracle_quote_identifier_segment(table)?
            ))
        }
    }

    fn quote_table_identifier(&self, table: &str) -> Result<String> {
        oracle_quote_table_identifier(table)
    }

    fn escape_string_literal(&self, value: &str) -> Result<String> {
        Ok(format!("'{}'", escape_sql_string_inner(value)?))
    }

    fn format_bool_literal(&self, value: bool) -> &'static str {
        if value { "1" } else { "0" }
    }

    fn format_watermark_literal(
        &self,
        watermark_type: &WatermarkType,
        last_value: &serde_json::Value,
    ) -> Result<String> {
        oracle_format_watermark_literal(watermark_type, last_value)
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
                "SELECT * FROM {} {} FETCH FIRST {} ROWS ONLY",
                quoted_table,
                clause.trim(),
                limit
            )),
            _ => Ok(format!(
                "SELECT * FROM {} FETCH FIRST {} ROWS ONLY",
                quoted_table, limit
            )),
        }
    }

    fn supports_rowid_partitioning(&self) -> bool {
        true
    }

    fn build_rowid_extents_query(&self, schema: &str, table: &str) -> Result<Option<String>> {
        let schema_expr = oracle_schema_expr(schema)?;
        let clean_table = unquote_oracle_identifier(table)?;
        let table_lit = escape_sql_string_inner(&clean_table)?;
        Ok(Some(format!(
            r#"SELECT
                o.DATA_OBJECT_ID AS data_object_id,
                e.RELATIVE_FNO AS relative_fno,
                e.BLOCK_ID AS block_id,
                e.BLOCKS AS blocks
            FROM DBA_EXTENTS e
            JOIN ALL_OBJECTS o
              ON o.OWNER = e.OWNER
             AND o.OBJECT_NAME = e.SEGMENT_NAME
             AND NVL(o.SUBOBJECT_NAME, '~') = NVL(e.PARTITION_NAME, '~')
             AND o.OBJECT_TYPE = e.SEGMENT_TYPE
            JOIN ALL_TABLES t
              ON t.OWNER = e.OWNER
             AND t.TABLE_NAME = e.SEGMENT_NAME
            WHERE e.OWNER = {schema_expr}
              AND e.SEGMENT_NAME = '{table_lit}'
              AND e.SEGMENT_TYPE IN ('TABLE', 'TABLE PARTITION', 'TABLE SUBPARTITION')
              AND o.DATA_OBJECT_ID IS NOT NULL
              AND t.IOT_TYPE IS NULL
              AND t.CLUSTER_NAME IS NULL
              AND t.DROPPED = 'NO'
              AND NOT EXISTS (
                  SELECT 1 FROM ALL_EXTERNAL_TABLES xt
                  WHERE xt.OWNER = t.OWNER AND xt.TABLE_NAME = t.TABLE_NAME
              )
            ORDER BY o.DATA_OBJECT_ID, e.RELATIVE_FNO, e.BLOCK_ID"#
        )))
    }

    fn build_rowid_range_query(
        &self,
        schema: &str,
        table: &str,
        start: RowidBound,
        end_exclusive: Option<RowidBound>,
        base_where: Option<&str>,
    ) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let start_expr = format!(
            "DBMS_ROWID.ROWID_CREATE(1, {}, {}, {}, 0)",
            start.data_object_id, start.relative_fno, start.block_id
        );
        let rowid_pred = match end_exclusive {
            Some(end) => format!(
                "ROWID >= {start_expr} AND ROWID < DBMS_ROWID.ROWID_CREATE(1, {}, {}, {}, 0)",
                end.data_object_id, end.relative_fno, end.block_id
            ),
            None => format!("ROWID >= {start_expr}"),
        };
        match strip_leading_where(base_where) {
            Some(pred) => Ok(format!(
                "SELECT * FROM {quoted_table} WHERE ({pred}) AND ({rowid_pred})"
            )),
            None => Ok(format!("SELECT * FROM {quoted_table} WHERE {rowid_pred}")),
        }
    }

    fn is_datetime_data_type(&self, data_type: &str) -> bool {
        let lower = data_type.trim().to_ascii_lowercase();
        lower == "date"
            || lower == "timestamp"
            || lower.starts_with("timestamp(")
            || lower.starts_with("timestamp ")
    }

    fn build_max_watermark_query(&self, schema: &str, table: &str, column: &str) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let quoted_col = self.quote_identifier(column)?;
        Ok(format!(
            "SELECT MAX({}) AS \"max_val\" FROM {}",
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
        anyhow::bail!("SQL Server CDC is not supported by Oracle")
    }

    fn build_cdc_bounds_query(&self, _capture_instance: &str, _last_lsn: &str) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by Oracle")
    }

    fn build_cdc_changes_query(
        &self,
        _capture_instance: &str,
        _from_lsn_inclusive: &str,
        _to_lsn_inclusive: &str,
        _track_deletes: bool,
    ) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by Oracle")
    }

    fn build_ct_current_version_query(&self) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by Oracle")
    }

    fn build_ct_bounds_query(&self, _schema: &str, _table: &str) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by Oracle")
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
        anyhow::bail!("SQL Server Change Tracking is not supported by Oracle")
    }

    // ── Metadata & Advisor Queries ──────────────────────────────────────

    fn build_database_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                SYS_CONTEXT('USERENV', 'DB_NAME') AS "DatabaseName",
                u.USERNAME AS "SchemaName"
            FROM ALL_USERS u
            WHERE u.ORACLE_MAINTAINED = 'N'
            ORDER BY u.USERNAME
        "#
    }

    fn build_table_metadata_query(&self) -> &'static str {
        r#"
            SELECT "TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE"
            FROM (
                SELECT t.OWNER AS "TABLE_SCHEMA", t.TABLE_NAME AS "TABLE_NAME", 'BASE TABLE' AS "TABLE_TYPE"
                FROM ALL_TABLES t
                JOIN ALL_USERS u ON u.USERNAME = t.OWNER
                WHERE u.ORACLE_MAINTAINED = 'N'
                  AND t.DROPPED = 'NO'
                  AND t.SECONDARY = 'N'
                UNION ALL
                SELECT v.OWNER AS "TABLE_SCHEMA", v.VIEW_NAME AS "TABLE_NAME", 'VIEW' AS "TABLE_TYPE"
                FROM ALL_VIEWS v
                JOIN ALL_USERS u ON u.USERNAME = v.OWNER
                WHERE u.ORACLE_MAINTAINED = 'N'
            )
            ORDER BY "TABLE_SCHEMA", "TABLE_NAME"
        "#
    }

    fn build_column_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                c.OWNER AS "TABLE_SCHEMA",
                c.TABLE_NAME AS "TABLE_NAME",
                c.COLUMN_NAME AS "COLUMN_NAME",
                CASE
                    WHEN c.DATA_TYPE = 'NUMBER' AND c.DATA_PRECISION IS NULL AND c.DATA_SCALE = 0 THEN 'INTEGER'
                    WHEN c.DATA_TYPE = 'NUMBER' AND c.DATA_PRECISION IS NOT NULL THEN
                        'NUMBER(' || c.DATA_PRECISION || ',' || NVL(c.DATA_SCALE, 0) || ')'
                    ELSE c.DATA_TYPE
                END AS "DATA_TYPE",
                CASE WHEN c.NULLABLE = 'Y' THEN 'YES' ELSE 'NO' END AS "IS_NULLABLE",
                CASE WHEN pk.COLUMN_NAME IS NULL THEN 0 ELSE 1 END AS "IS_PRIMARY_KEY",
                CASE WHEN c.IDENTITY_COLUMN = 'YES' THEN 1 ELSE 0 END AS "IS_IDENTITY"
            FROM ALL_TAB_COLUMNS c
            JOIN ALL_USERS u ON u.USERNAME = c.OWNER
            LEFT JOIN (
                SELECT
                    ac.OWNER,
                    ac.TABLE_NAME,
                    acc.COLUMN_NAME
                FROM ALL_CONSTRAINTS ac
                JOIN ALL_CONS_COLUMNS acc
                  ON acc.OWNER = ac.OWNER
                 AND acc.CONSTRAINT_NAME = ac.CONSTRAINT_NAME
                 AND acc.TABLE_NAME = ac.TABLE_NAME
                WHERE ac.CONSTRAINT_TYPE = 'P'
            ) pk
              ON pk.OWNER = c.OWNER
             AND pk.TABLE_NAME = c.TABLE_NAME
             AND pk.COLUMN_NAME = c.COLUMN_NAME
            WHERE u.ORACLE_MAINTAINED = 'N'
            ORDER BY c.OWNER, c.TABLE_NAME, c.COLUMN_ID
        "#
    }

    fn build_primary_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                ac.OWNER AS "TABLE_SCHEMA",
                ac.TABLE_NAME AS "TABLE_NAME",
                ac.CONSTRAINT_NAME AS "CONSTRAINT_NAME",
                acc.COLUMN_NAME AS "COLUMN_NAME",
                acc.POSITION AS "KEY_ORDINAL"
            FROM ALL_CONSTRAINTS ac
            JOIN ALL_CONS_COLUMNS acc
              ON acc.OWNER = ac.OWNER
             AND acc.CONSTRAINT_NAME = ac.CONSTRAINT_NAME
             AND acc.TABLE_NAME = ac.TABLE_NAME
            JOIN ALL_USERS u ON u.USERNAME = ac.OWNER
            WHERE ac.CONSTRAINT_TYPE = 'P'
              AND u.ORACLE_MAINTAINED = 'N'
            ORDER BY ac.OWNER, ac.TABLE_NAME, acc.POSITION
        "#
    }

    fn build_foreign_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                ac.OWNER AS "PARENT_SCHEMA",
                ac.TABLE_NAME AS "PARENT_TABLE",
                acc.COLUMN_NAME AS "PARENT_COLUMN",
                ac.CONSTRAINT_NAME AS "FK_NAME",
                rc.OWNER AS "REFERENCED_SCHEMA",
                rc.TABLE_NAME AS "REFERENCED_TABLE",
                rcc.COLUMN_NAME AS "REFERENCED_COLUMN"
            FROM ALL_CONSTRAINTS ac
            JOIN ALL_USERS u ON u.USERNAME = ac.OWNER
            JOIN ALL_CONS_COLUMNS acc
              ON acc.OWNER = ac.OWNER
             AND acc.CONSTRAINT_NAME = ac.CONSTRAINT_NAME
             AND acc.TABLE_NAME = ac.TABLE_NAME
            JOIN ALL_CONSTRAINTS rc
              ON rc.OWNER = ac.R_OWNER
             AND rc.CONSTRAINT_NAME = ac.R_CONSTRAINT_NAME
            JOIN ALL_CONS_COLUMNS rcc
              ON rcc.OWNER = rc.OWNER
             AND rcc.CONSTRAINT_NAME = rc.CONSTRAINT_NAME
             AND rcc.POSITION = acc.POSITION
            WHERE ac.CONSTRAINT_TYPE = 'R'
              AND u.ORACLE_MAINTAINED = 'N'
            ORDER BY ac.OWNER, ac.TABLE_NAME, ac.CONSTRAINT_NAME, acc.POSITION
        "#
    }

    fn build_indexes_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                i.TABLE_OWNER AS "TABLE_SCHEMA",
                i.TABLE_NAME AS "TABLE_NAME",
                i.INDEX_NAME AS "INDEX_NAME",
                i.INDEX_TYPE AS "INDEX_TYPE",
                CASE WHEN i.UNIQUENESS = 'UNIQUE' THEN 1 ELSE 0 END AS "IS_UNIQUE",
                CASE WHEN pk.CONSTRAINT_NAME IS NOT NULL THEN 1 ELSE 0 END AS "IS_PRIMARY_KEY",
                ic.COLUMN_NAME AS "COLUMN_NAME",
                ic.COLUMN_POSITION AS "KEY_ORDINAL",
                CASE WHEN ic.DESCEND = 'DESC' THEN 1 ELSE 0 END AS "IS_DESCENDING"
            FROM ALL_INDEXES i
            JOIN ALL_IND_COLUMNS ic
              ON ic.INDEX_OWNER = i.OWNER
             AND ic.INDEX_NAME = i.INDEX_NAME
             AND ic.TABLE_OWNER = i.TABLE_OWNER
             AND ic.TABLE_NAME = i.TABLE_NAME
            JOIN ALL_USERS u ON u.USERNAME = i.TABLE_OWNER
            LEFT JOIN ALL_CONSTRAINTS pk
              ON pk.OWNER = i.TABLE_OWNER
             AND pk.TABLE_NAME = i.TABLE_NAME
             AND pk.CONSTRAINT_TYPE = 'P'
             AND pk.INDEX_OWNER = i.OWNER
             AND pk.INDEX_NAME = i.INDEX_NAME
            WHERE u.ORACLE_MAINTAINED = 'N'
            ORDER BY i.TABLE_OWNER, i.TABLE_NAME, i.INDEX_NAME, ic.COLUMN_POSITION
        "#
    }

    fn build_cdc_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_change_tracking_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_table_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_expr = oracle_schema_expr(schema)?;
        let clean_table = unquote_oracle_identifier(table)?;
        let table_lit = escape_sql_string_inner(&clean_table)?;
        Ok(format!(
            r#"
            SELECT
                c.COLUMN_NAME AS "COLUMN_NAME",
                CASE
                    WHEN c.DATA_TYPE = 'NUMBER' AND c.DATA_PRECISION IS NULL AND c.DATA_SCALE = 0 THEN 'INTEGER'
                    WHEN c.DATA_TYPE = 'NUMBER' AND c.DATA_PRECISION IS NOT NULL THEN
                        'NUMBER(' || c.DATA_PRECISION || ',' || NVL(c.DATA_SCALE, 0) || ')'
                    ELSE c.DATA_TYPE
                END AS "DATA_TYPE",
                CASE WHEN c.NULLABLE = 'Y' THEN 'YES' ELSE 'NO' END AS "IS_NULLABLE",
                CASE WHEN c.IDENTITY_COLUMN = 'YES' THEN 1 ELSE 0 END AS "IS_IDENTITY"
            FROM ALL_TAB_COLUMNS c
            WHERE c.OWNER = {}
              AND c.TABLE_NAME = '{}'
            ORDER BY c.COLUMN_ID
            "#,
            schema_expr, table_lit
        ))
    }

    fn build_table_row_counts_query(&self) -> &'static str {
        r#"
            SELECT
                t.OWNER AS schema_name,
                t.TABLE_NAME AS table_name,
                NVL(t.NUM_ROWS, 0) AS row_count
            FROM ALL_TABLES t
            JOIN ALL_USERS u ON u.USERNAME = t.OWNER
            WHERE u.ORACLE_MAINTAINED = 'N'
              AND t.DROPPED = 'NO'
              AND t.SECONDARY = 'N'
        "#
    }

    fn build_single_table_row_count_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_expr = oracle_schema_expr(schema)?;
        let clean_table = unquote_oracle_identifier(table)?;
        let table_lit = escape_sql_string_inner(&clean_table)?;
        Ok(format!(
            r#"
            SELECT NVL(t.NUM_ROWS, 0) AS row_count
            FROM ALL_TABLES t
            WHERE t.OWNER = {}
              AND t.TABLE_NAME = '{}'
              AND t.DROPPED = 'NO'
            "#,
            schema_expr, table_lit
        ))
    }

    fn build_detect_watermark_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_expr = oracle_schema_expr(schema)?;
        let clean_table = unquote_oracle_identifier(table)?;
        let table_lit = escape_sql_string_inner(&clean_table)?;
        Ok(format!(
            r#"
            SELECT
                column_name,
                data_type,
                is_indexed,
                name_score
            FROM (
                SELECT
                    c.COLUMN_NAME AS column_name,
                    c.DATA_TYPE AS data_type,
                    CASE
                        WHEN EXISTS (
                            SELECT 1 FROM ALL_IND_COLUMNS ic
                            WHERE ic.TABLE_OWNER = c.OWNER
                              AND ic.TABLE_NAME = c.TABLE_NAME
                              AND ic.COLUMN_NAME = c.COLUMN_NAME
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
                FROM ALL_TAB_COLUMNS c
                WHERE c.OWNER = {}
                  AND c.TABLE_NAME = '{}'
                  AND (c.DATA_TYPE = 'DATE' OR c.DATA_TYPE LIKE 'TIMESTAMP%')
            )
            ORDER BY (is_indexed * 10 + name_score) DESC, column_name
            "#,
            schema_expr, table_lit
        ))
    }

    fn build_detect_all_watermark_columns_query(&self) -> &'static str {
        r#"
            SELECT
                schema_name,
                table_name,
                column_name,
                data_type,
                is_indexed,
                name_score
            FROM (
                SELECT
                    c.OWNER AS schema_name,
                    c.TABLE_NAME AS table_name,
                    c.COLUMN_NAME AS column_name,
                    c.DATA_TYPE AS data_type,
                    CASE
                        WHEN EXISTS (
                            SELECT 1 FROM ALL_IND_COLUMNS ic
                            WHERE ic.TABLE_OWNER = c.OWNER
                              AND ic.TABLE_NAME = c.TABLE_NAME
                              AND ic.COLUMN_NAME = c.COLUMN_NAME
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
                FROM ALL_TAB_COLUMNS c
                JOIN ALL_TABLES t
                  ON t.OWNER = c.OWNER
                 AND t.TABLE_NAME = c.TABLE_NAME
                JOIN ALL_USERS u
                  ON u.USERNAME = t.OWNER
                WHERE u.ORACLE_MAINTAINED = 'N'
                  AND t.DROPPED = 'NO'
                  AND t.SECONDARY = 'N'
                  AND (c.DATA_TYPE = 'DATE' OR c.DATA_TYPE LIKE 'TIMESTAMP%')
                  AND (LOWER(c.COLUMN_NAME) LIKE '%modified%'
                       OR LOWER(c.COLUMN_NAME) LIKE '%updated%'
                       OR LOWER(c.COLUMN_NAME) LIKE '%changed%'
                       OR LOWER(c.COLUMN_NAME) LIKE '%timestamp%')
            )
            ORDER BY schema_name, table_name, (is_indexed * 10 + name_score) DESC, column_name
        "#
    }

    fn build_list_base_tables_query(&self) -> &'static str {
        r#"
            SELECT
                t.OWNER AS "TABLE_SCHEMA",
                t.TABLE_NAME AS "TABLE_NAME"
            FROM ALL_TABLES t
            JOIN ALL_USERS u ON u.USERNAME = t.OWNER
            WHERE u.ORACLE_MAINTAINED = 'N'
              AND t.DROPPED = 'NO'
              AND t.SECONDARY = 'N'
            ORDER BY t.OWNER, t.TABLE_NAME
        "#
    }

    fn build_table_primary_keys_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_expr = oracle_schema_expr(schema)?;
        let clean_table = unquote_oracle_identifier(table)?;
        let table_lit = escape_sql_string_inner(&clean_table)?;
        Ok(format!(
            r#"
            SELECT acc.COLUMN_NAME AS "COLUMN_NAME"
            FROM ALL_CONSTRAINTS ac
            JOIN ALL_CONS_COLUMNS acc
              ON acc.OWNER = ac.OWNER
             AND acc.CONSTRAINT_NAME = ac.CONSTRAINT_NAME
             AND acc.TABLE_NAME = ac.TABLE_NAME
            WHERE ac.CONSTRAINT_TYPE = 'P'
              AND ac.OWNER = {}
              AND ac.TABLE_NAME = '{}'
            ORDER BY acc.POSITION
            "#,
            schema_expr, table_lit
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_oracle_quote_identifier_and_table() {
        assert_eq!(
            oracle_quote_identifier_segment("ORDERS").unwrap(),
            "\"ORDERS\""
        );
        assert_eq!(
            oracle_quote_identifier_segment("\"Mixed\"\"Name\"").unwrap(),
            "\"Mixed\"\"Name\""
        );
        assert_eq!(
            ORACLE_DIALECT.quote_table("APP", "ORDERS").unwrap(),
            "\"APP\".\"ORDERS\""
        );
        assert_eq!(
            ORACLE_DIALECT.quote_table("", "ORDERS").unwrap(),
            "\"ORDERS\""
        );
        assert_eq!(
            oracle_quote_table_identifier("APP.ORDERS").unwrap(),
            "\"APP\".\"ORDERS\""
        );
        assert_eq!(
            oracle_quote_table_identifier("ORDERS").unwrap(),
            "\"ORDERS\""
        );

        assert!(oracle_quote_identifier_segment("").is_err());
        assert!(oracle_quote_identifier_segment("A; DROP TABLE B").is_err());
        assert!(oracle_quote_identifier_segment("A--comment").is_err());
        assert!(oracle_quote_identifier_segment("A/*comment*/").is_err());
        assert!(oracle_quote_identifier_segment("A'B").is_err());
        assert!(oracle_quote_identifier_segment("A[B]").is_err());
        assert!(oracle_quote_identifier_segment("A\0B").is_err());
        assert!(oracle_quote_table_identifier("\"UNCLOSED").is_err());
        assert!(oracle_quote_table_identifier("A.B.C.D").is_err());
    }

    #[test]
    fn test_oracle_format_watermark_literal() {
        assert_eq!(
            oracle_format_watermark_literal(&WatermarkType::Identity, &serde_json::json!(42))
                .unwrap(),
            "42"
        );
        assert_eq!(
            oracle_format_watermark_literal(&WatermarkType::Identity, &serde_json::json!(-7))
                .unwrap(),
            "-7"
        );
        assert_eq!(
            oracle_format_watermark_literal(&WatermarkType::Identity, &serde_json::json!("999999"))
                .unwrap(),
            "999999"
        );
        assert!(
            oracle_format_watermark_literal(
                &WatermarkType::Identity,
                &serde_json::json!("1; DROP")
            )
            .is_err()
        );

        assert_eq!(
            oracle_format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2026-01-10T10:00:00.123456Z")
            )
            .unwrap(),
            "TIMESTAMP '2026-01-10 10:00:00.123456 +00:00'"
        );
        assert_eq!(
            oracle_format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2026-01-10T10:00:00+02:00")
            )
            .unwrap(),
            "TIMESTAMP '2026-01-10 10:00:00 +02:00'"
        );
        assert_eq!(
            oracle_format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2026-01-10T10:00:00.123456789999")
            )
            .unwrap(),
            "TIMESTAMP '2026-01-10 10:00:00.123456789'"
        );
        assert_eq!(
            oracle_format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2026-01-10 10:00:00.500000")
            )
            .unwrap(),
            "TIMESTAMP '2026-01-10 10:00:00.5'"
        );
        assert_eq!(
            oracle_format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2026-01-10")
            )
            .unwrap(),
            "TIMESTAMP '2026-01-10 00:00:00'"
        );
        assert!(
            oracle_format_watermark_literal(
                &WatermarkType::DateTime,
                &serde_json::json!("2026-01-10' OR '1'='1")
            )
            .is_err()
        );
        assert!(
            oracle_format_watermark_literal(&WatermarkType::RowVersion, &serde_json::json!("0x1"))
                .is_err()
        );
    }

    #[test]
    fn test_oracle_core_dialect_queries() {
        assert_eq!(ORACLE_DIALECT.name(), "oracle");
        assert_eq!(ORACLE_DIALECT.default_schema(), "");
        assert_eq!(ORACLE_DIALECT.build_ping_query(), "SELECT 1 FROM DUAL");
        assert_eq!(ORACLE_DIALECT.format_bool_literal(true), "1");
        assert_eq!(ORACLE_DIALECT.format_bool_literal(false), "0");
        assert!(!ORACLE_DIALECT.supports_cdc());
        assert!(!ORACLE_DIALECT.supports_change_tracking());

        assert_eq!(
            ORACLE_DIALECT
                .build_preview_query("APP", "ORDERS", None, 25)
                .unwrap(),
            "SELECT * FROM \"APP\".\"ORDERS\" FETCH FIRST 25 ROWS ONLY"
        );
        assert_eq!(
            ORACLE_DIALECT
                .build_preview_query("APP", "ORDERS", Some("WHERE \"STATUS\" = 'OPEN'"), 10)
                .unwrap(),
            "SELECT * FROM \"APP\".\"ORDERS\" WHERE \"STATUS\" = 'OPEN' FETCH FIRST 10 ROWS ONLY"
        );
        assert_eq!(
            ORACLE_DIALECT
                .build_watermark_extract_query(
                    "APP",
                    "ORDERS",
                    "UPDATED_AT",
                    &WatermarkType::DateTime,
                    Some(&serde_json::json!("2026-01-10T10:00:00Z")),
                )
                .unwrap(),
            "SELECT * FROM \"APP\".\"ORDERS\" WHERE \"UPDATED_AT\" > TIMESTAMP '2026-01-10 10:00:00 +00:00' ORDER BY \"UPDATED_AT\""
        );
        assert_eq!(
            ORACLE_DIALECT
                .build_max_watermark_query("APP", "ORDERS", "UPDATED_AT")
                .unwrap(),
            "SELECT MAX(\"UPDATED_AT\") AS \"max_val\" FROM \"APP\".\"ORDERS\""
        );

        assert!(ORACLE_DIALECT.is_datetime_data_type("DATE"));
        assert!(ORACLE_DIALECT.is_datetime_data_type("TIMESTAMP"));
        assert!(ORACLE_DIALECT.is_datetime_data_type("TIMESTAMP(6)"));
        assert!(ORACLE_DIALECT.is_datetime_data_type("TIMESTAMP(6) WITH TIME ZONE"));
        assert!(ORACLE_DIALECT.is_datetime_data_type("TIMESTAMP WITH LOCAL TIME ZONE"));
        assert!(!ORACLE_DIALECT.is_datetime_data_type("VARCHAR2"));
        assert!(!ORACLE_DIALECT.is_datetime_data_type("NUMBER(10,0)"));

        assert!(ORACLE_DIALECT.build_cdc_max_lsn_query().is_err());
        assert!(ORACLE_DIALECT.build_cdc_bounds_query("cap", "0x1").is_err());
        assert!(
            ORACLE_DIALECT
                .build_cdc_changes_query("cap", "0x1", "0x2", false)
                .is_err()
        );
        assert!(ORACLE_DIALECT.build_ct_current_version_query().is_err());
        assert!(ORACLE_DIALECT.build_ct_bounds_query("APP", "T").is_err());
        assert!(
            ORACLE_DIALECT
                .build_ct_changes_query("APP", "T", &["ID".to_string()], 1, 2, false)
                .is_err()
        );
    }

    #[test]
    fn test_oracle_metadata_and_advisor_queries() {
        let db_q = ORACLE_DIALECT.build_database_metadata_query();
        assert!(db_q.contains("ALL_USERS"));
        assert!(db_q.contains("ORACLE_MAINTAINED = 'N'"));

        let tbl_q = ORACLE_DIALECT.build_table_metadata_query();
        assert!(tbl_q.contains("ALL_TABLES"));
        assert!(tbl_q.contains("ALL_VIEWS"));
        assert!(tbl_q.contains("ORACLE_MAINTAINED = 'N'"));

        let col_q = ORACLE_DIALECT.build_column_metadata_query();
        assert!(col_q.contains("ALL_TAB_COLUMNS"));
        assert!(col_q.contains("'INTEGER'"));
        assert!(col_q.contains("'NUMBER(' || c.DATA_PRECISION"));
        assert!(col_q.contains("IDENTITY_COLUMN"));

        assert!(
            ORACLE_DIALECT
                .build_primary_keys_metadata_query()
                .contains("CONSTRAINT_TYPE = 'P'")
        );
        assert!(
            ORACLE_DIALECT
                .build_foreign_keys_metadata_query()
                .contains("CONSTRAINT_TYPE = 'R'")
        );
        assert!(
            ORACLE_DIALECT
                .build_indexes_metadata_query()
                .contains("ALL_INDEXES")
        );

        let cols_default = ORACLE_DIALECT
            .build_table_columns_query("", "ORDERS")
            .unwrap();
        assert!(cols_default.contains("SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"));
        assert!(cols_default.contains("c.TABLE_NAME = 'ORDERS'"));

        let cols_explicit = ORACLE_DIALECT
            .build_table_columns_query("APP", "ORDERS")
            .unwrap();
        assert!(cols_explicit.contains("c.OWNER = 'APP'"));

        let wm_q = ORACLE_DIALECT
            .build_detect_watermark_columns_query("APP", "ORDERS")
            .unwrap();
        assert!(wm_q.contains("ORDER BY (is_indexed * 10 + name_score) DESC, column_name"));
        assert!(wm_q.contains("FROM ("));

        let wm_all_q = ORACLE_DIALECT.build_detect_all_watermark_columns_query();
        assert!(wm_all_q.contains("ORACLE_MAINTAINED = 'N'"));
        assert!(wm_all_q.contains("FROM ("));

        assert!(
            ORACLE_DIALECT
                .build_table_row_counts_query()
                .contains("ALL_TABLES")
        );
        assert!(
            ORACLE_DIALECT
                .build_single_table_row_count_query("APP", "ORDERS")
                .unwrap()
                .contains("NUM_ROWS")
        );
        assert!(
            ORACLE_DIALECT
                .build_list_base_tables_query()
                .contains("ORACLE_MAINTAINED = 'N'")
        );
        assert!(
            ORACLE_DIALECT
                .build_table_primary_keys_query("", "ORDERS")
                .unwrap()
                .contains("SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')")
        );
        assert!(
            ORACLE_DIALECT
                .build_table_columns_query("APP", "ORDERS; DROP TABLE X")
                .is_err()
        );
    }

    #[test]
    fn test_oracle_rowid_partitioning_queries() {
        assert!(ORACLE_DIALECT.supports_rowid_partitioning());

        let extents_no_schema = ORACLE_DIALECT
            .build_rowid_extents_query("", "ORDERS")
            .unwrap()
            .expect("should return query");
        assert!(extents_no_schema.contains("DBA_EXTENTS"));
        assert!(extents_no_schema.contains("ALL_OBJECTS"));
        assert!(extents_no_schema.contains("ALL_TABLES"));
        assert!(extents_no_schema.contains("t.IOT_TYPE IS NULL"));
        assert!(extents_no_schema.contains("t.CLUSTER_NAME IS NULL"));
        assert!(extents_no_schema.contains("ALL_EXTERNAL_TABLES"));
        assert!(extents_no_schema.contains("e.SEGMENT_NAME = 'ORDERS'"));
        assert!(extents_no_schema.contains("e.OWNER = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"));

        let extents_with_schema = ORACLE_DIALECT
            .build_rowid_extents_query("APP", "ORDERS")
            .unwrap()
            .expect("should return query");
        assert!(extents_with_schema.contains("e.OWNER = 'APP'"));

        assert!(
            ORACLE_DIALECT
                .build_rowid_extents_query("APP", "ORDERS; DROP")
                .is_err()
        );
        assert!(
            ORACLE_DIALECT
                .build_rowid_extents_query("APP' OR '1'='1", "ORDERS")
                .is_err()
        );

        let start = RowidBound {
            data_object_id: 1001,
            relative_fno: 4,
            block_id: 128,
        };
        let end = RowidBound {
            data_object_id: 1001,
            relative_fno: 4,
            block_id: 256,
        };

        assert_eq!(
            ORACLE_DIALECT
                .build_rowid_range_query("APP", "ORDERS", start, Some(end), None)
                .unwrap(),
            "SELECT * FROM \"APP\".\"ORDERS\" WHERE ROWID >= DBMS_ROWID.ROWID_CREATE(1, 1001, 4, 128, 0) AND ROWID < DBMS_ROWID.ROWID_CREATE(1, 1001, 4, 256, 0)"
        );
        assert_eq!(
            ORACLE_DIALECT
                .build_rowid_range_query("APP", "ORDERS", start, None, None)
                .unwrap(),
            "SELECT * FROM \"APP\".\"ORDERS\" WHERE ROWID >= DBMS_ROWID.ROWID_CREATE(1, 1001, 4, 128, 0)"
        );
        assert_eq!(
            ORACLE_DIALECT
                .build_rowid_range_query(
                    "APP",
                    "ORDERS",
                    start,
                    Some(end),
                    Some("WHERE \"STATUS\" = 'OPEN'"),
                )
                .unwrap(),
            "SELECT * FROM \"APP\".\"ORDERS\" WHERE (\"STATUS\" = 'OPEN') AND (ROWID >= DBMS_ROWID.ROWID_CREATE(1, 1001, 4, 128, 0) AND ROWID < DBMS_ROWID.ROWID_CREATE(1, 1001, 4, 256, 0))"
        );
    }
}
