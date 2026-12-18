use crate::connectors::dialect::SqlDialect;
use crate::connectors::mssql_dialect::escape_sql_string_inner;
use crate::extraction_advisor::WatermarkType;
use anyhow::Result;

/// PostgreSQL dialect implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct PostgresDialect;

/// Shared singleton instance of [`PostgresDialect`].
pub static POSTGRES_DIALECT: PostgresDialect = PostgresDialect;

/// Safely quote a single PostgreSQL identifier segment (schema, table, or column name).
pub fn pg_quote_identifier_segment(segment: &str) -> Result<String> {
    let trimmed = segment.trim();
    if trimmed.is_empty() {
        return Err(anyhow::anyhow!("SQL identifier segment cannot be empty"));
    }
    for token in &[";", "--", "/*", "*/", "'", "[", "]", "\0", "\n", "\r", "\t"] {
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
    let clean = if trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2 {
        let inner = &trimmed[1..trimmed.len() - 1];
        if inner.trim().is_empty() {
            return Err(anyhow::anyhow!("Quoted SQL identifier cannot be empty"));
        }
        inner.replace("\"\"", "\"")
    } else {
        if trimmed.contains('"') {
            return Err(anyhow::anyhow!(
                "Unquoted SQL identifier segment contains illegal '\"'"
            ));
        }
        trimmed.to_string()
    };
    Ok(format!("\"{}\"", clean.replace('"', "\"\"")))
}

/// Safely quote a PostgreSQL table identifier (`"schema"."table"` or `"table"`),
/// escaping embedded double quotes and rejecting SQL injection tokens.
pub fn pg_quote_table_identifier(table: &str) -> Result<String> {
    let trimmed = table.trim();
    if trimmed.is_empty() {
        return Err(anyhow::anyhow!("Table identifier cannot be empty"));
    }

    for token in &[";", "--", "/*", "*/", "'", "[", "]", "\0", "\n", "\r", "\t"] {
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
            '"' => {
                if in_quotes && i + 1 < chars.len() && chars[i + 1] == '"' {
                    current.push('"');
                    current.push('"');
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
            "Unclosed quote in table identifier: {}",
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
        quoted_parts.push(pg_quote_identifier_segment(&part)?);
    }

    Ok(quoted_parts.join("."))
}

/// Format and validate a persisted watermark value as a safe PostgreSQL literal.
pub fn pg_format_watermark_literal(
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
                let subsec = format!("{:06}", dt.timestamp_subsec_micros());
                let frac = subsec.trim_end_matches('0');
                let ts = if frac.is_empty() {
                    base.to_string()
                } else {
                    format!("{}.{}", base, frac)
                };
                return Ok(format!("TIMESTAMPTZ '{}{}'", ts, dt.format("%:z")));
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
                (rest, Some("+00:00"))
            } else if let Some(sep_idx) = trimmed.find(['T', ' ']) {
                let time_and_tz = &trimmed[sep_idx + 1..];
                if let Some(rel_idx) = time_and_tz.find(['+', '-']) {
                    let abs_idx = sep_idx + 1 + rel_idx;
                    (&trimmed[..abs_idx], Some(&trimmed[abs_idx..]))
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
            if let Some(tz) = tz_suffix {
                Ok(format!("TIMESTAMPTZ '{}{}'", ts, tz))
            } else {
                Ok(format!("TIMESTAMP '{}'", ts))
            }
        }
        WatermarkType::RowVersion => {
            anyhow::bail!("RowVersion watermarks are not supported by PostgreSQL")
        }
    }
}

impl SqlDialect for PostgresDialect {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn default_schema(&self) -> &'static str {
        "public"
    }

    fn supports_cdc(&self) -> bool {
        false
    }

    fn supports_change_tracking(&self) -> bool {
        false
    }

    fn quote_identifier(&self, segment: &str) -> Result<String> {
        pg_quote_identifier_segment(segment)
    }

    fn quote_table(&self, schema: &str, table: &str) -> Result<String> {
        Ok(format!(
            "{}.{}",
            pg_quote_identifier_segment(schema)?,
            pg_quote_identifier_segment(table)?
        ))
    }

    fn quote_table_identifier(&self, table: &str) -> Result<String> {
        pg_quote_table_identifier(table)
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
        pg_format_watermark_literal(watermark_type, last_value)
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

    fn supports_ctid_partitioning(&self) -> bool {
        true
    }

    fn build_ctid_page_count_query(&self, schema: &str, table: &str) -> Result<Option<String>> {
        // Validate identifiers first even though metadata lookup uses escaped string literals.
        let _ = pg_quote_identifier_segment(schema)?;
        let _ = pg_quote_identifier_segment(table)?;
        let clean_schema = schema.trim().trim_matches('"').replace("\"\"", "\"");
        let clean_table = table.trim().trim_matches('"').replace("\"\"", "\"");
        Ok(Some(format!(
            "SELECT \
                 c.relkind::text AS relkind, \
                 CASE \
                     WHEN c.relkind = 'r' THEN (pg_relation_size(c.oid) / current_setting('block_size')::bigint) \
                     ELSE 0 \
                 END AS page_count \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = '{}' AND c.relname = '{}'",
            escape_sql_string_inner(&clean_schema)?,
            escape_sql_string_inner(&clean_table)?,
        )))
    }

    fn build_ctid_range_query(
        &self,
        schema: &str,
        table: &str,
        start_page: u64,
        end_page_exclusive: Option<u64>,
        base_where: Option<&str>,
    ) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let ctid_pred = match end_page_exclusive {
            Some(end_page) => {
                format!("ctid >= '({start_page},0)'::tid AND ctid < '({end_page},0)'::tid")
            }
            None => format!("ctid >= '({start_page},0)'::tid"),
        };

        match crate::connectors::dialect::strip_leading_where(base_where) {
            Some(pred) => Ok(format!(
                "SELECT * FROM {quoted_table} WHERE ({pred}) AND ({ctid_pred})"
            )),
            None => Ok(format!("SELECT * FROM {quoted_table} WHERE {ctid_pred}")),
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
            "timestamp"
                | "timestamp without time zone"
                | "timestamp with time zone"
                | "timestamptz"
                | "date"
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
        anyhow::bail!("SQL Server CDC is not supported by PostgreSQL")
    }

    fn build_cdc_bounds_query(&self, _capture_instance: &str, _last_lsn: &str) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by PostgreSQL")
    }

    fn build_cdc_changes_query(
        &self,
        _capture_instance: &str,
        _from_lsn_inclusive: &str,
        _to_lsn_inclusive: &str,
        _track_deletes: bool,
    ) -> Result<String> {
        anyhow::bail!("SQL Server CDC is not supported by PostgreSQL")
    }

    fn build_ct_current_version_query(&self) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by PostgreSQL")
    }

    fn build_ct_bounds_query(&self, _schema: &str, _table: &str) -> Result<String> {
        anyhow::bail!("SQL Server Change Tracking is not supported by PostgreSQL")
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
        anyhow::bail!("SQL Server Change Tracking is not supported by PostgreSQL")
    }

    fn build_database_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                current_database() AS "DatabaseName",
                schema_name AS "SchemaName"
            FROM information_schema.schemata
            WHERE schema_name NOT IN ('pg_catalog', 'information_schema')
              AND schema_name NOT LIKE 'pg_toast%'
              AND schema_name NOT LIKE 'pg_temp_%'
            ORDER BY schema_name
        "#
    }

    fn build_table_metadata_query(&self) -> &'static str {
        r#"
            SELECT DISTINCT
                table_schema AS "TABLE_SCHEMA",
                table_name AS "TABLE_NAME",
                table_type AS "TABLE_TYPE"
            FROM information_schema.tables
            WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
              AND table_schema NOT LIKE 'pg_toast%'
              AND table_schema NOT LIKE 'pg_temp_%'
            ORDER BY table_schema, table_name
        "#
    }

    fn build_column_metadata_query(&self) -> &'static str {
        r#"
            SELECT DISTINCT
                c.table_schema AS "TABLE_SCHEMA",
                c.table_name AS "TABLE_NAME",
                c.column_name AS "COLUMN_NAME",
                c.data_type AS "DATA_TYPE",
                c.is_nullable AS "IS_NULLABLE",
                CASE WHEN pk.column_name IS NULL THEN 0 ELSE 1 END AS "IS_PRIMARY_KEY",
                CASE
                    WHEN c.is_identity = 'YES' OR COALESCE(c.column_default, '') LIKE 'nextval(%' THEN 1
                    ELSE 0
                END AS "IS_IDENTITY"
            FROM information_schema.columns c
            LEFT JOIN (
                SELECT
                    n.nspname AS table_schema,
                    t.relname AS table_name,
                    a.attname AS column_name
                FROM pg_constraint con
                JOIN pg_class t ON con.conrelid = t.oid
                JOIN pg_namespace n ON t.relnamespace = n.oid
                JOIN LATERAL unnest(con.conkey) AS k(attnum) ON TRUE
                JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
                WHERE con.contype = 'p'
            ) pk
                ON c.table_schema = pk.table_schema
                AND c.table_name = pk.table_name
                AND c.column_name = pk.column_name
            WHERE c.table_schema NOT IN ('pg_catalog', 'information_schema')
              AND c.table_schema NOT LIKE 'pg_toast%'
              AND c.table_schema NOT LIKE 'pg_temp_%'
            ORDER BY c.table_schema, c.table_name, c.column_name
        "#
    }

    fn build_primary_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                n.nspname AS "TABLE_SCHEMA",
                t.relname AS "TABLE_NAME",
                con.conname AS "CONSTRAINT_NAME",
                a.attname AS "COLUMN_NAME",
                k.ordinality::bigint AS "KEY_ORDINAL"
            FROM pg_constraint con
            JOIN pg_class t ON con.conrelid = t.oid
            JOIN pg_namespace n ON t.relnamespace = n.oid
            JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ordinality) ON TRUE
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
            WHERE con.contype = 'p'
              AND n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%'
              AND n.nspname NOT LIKE 'pg_temp_%'
            ORDER BY n.nspname, t.relname, k.ordinality
        "#
    }

    fn build_foreign_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                pn.nspname AS "PARENT_SCHEMA",
                pt.relname AS "PARENT_TABLE",
                pa.attname AS "PARENT_COLUMN",
                con.conname AS "FK_NAME",
                rn.nspname AS "REFERENCED_SCHEMA",
                rt.relname AS "REFERENCED_TABLE",
                ra.attname AS "REFERENCED_COLUMN"
            FROM pg_constraint con
            JOIN pg_class pt ON con.conrelid = pt.oid
            JOIN pg_namespace pn ON pt.relnamespace = pn.oid
            JOIN pg_class rt ON con.confrelid = rt.oid
            JOIN pg_namespace rn ON rt.relnamespace = rn.oid
            JOIN LATERAL unnest(con.conkey, con.confkey) AS k(parent_attnum, ref_attnum) ON TRUE
            JOIN pg_attribute pa ON pa.attrelid = pt.oid AND pa.attnum = k.parent_attnum
            JOIN pg_attribute ra ON ra.attrelid = rt.oid AND ra.attnum = k.ref_attnum
            WHERE con.contype = 'f'
              AND pn.nspname NOT IN ('pg_catalog', 'information_schema')
              AND pn.nspname NOT LIKE 'pg_toast%'
              AND pn.nspname NOT LIKE 'pg_temp_%'
            ORDER BY pn.nspname, pt.relname, con.conname
        "#
    }

    fn build_indexes_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                n.nspname AS "TABLE_SCHEMA",
                t.relname AS "TABLE_NAME",
                ic.relname AS "INDEX_NAME",
                am.amname AS "INDEX_TYPE",
                ix.indisunique AS "IS_UNIQUE",
                ix.indisprimary AS "IS_PRIMARY_KEY",
                a.attname AS "COLUMN_NAME",
                k.ordinality::bigint AS "KEY_ORDINAL",
                COALESCE((k.opt & 1) = 1, FALSE) AS "IS_DESCENDING"
            FROM pg_index ix
            JOIN pg_class t ON ix.indrelid = t.oid
            JOIN pg_namespace n ON t.relnamespace = n.oid
            JOIN pg_class ic ON ix.indexrelid = ic.oid
            JOIN pg_am am ON ic.relam = am.oid
            JOIN LATERAL unnest(ix.indkey, ix.indoption) WITH ORDINALITY AS k(attnum, opt, ordinality) ON TRUE
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
              AND n.nspname NOT LIKE 'pg_toast%'
              AND n.nspname NOT LIKE 'pg_temp_%'
            ORDER BY n.nspname, t.relname, ic.relname, k.ordinality
        "#
    }

    fn build_cdc_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_change_tracking_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_table_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT
                column_name AS "COLUMN_NAME",
                data_type AS "DATA_TYPE",
                is_nullable AS "IS_NULLABLE",
                CASE
                    WHEN is_identity = 'YES' OR COALESCE(column_default, '') LIKE 'nextval(%' THEN 1
                    ELSE 0
                END AS "IS_IDENTITY"
            FROM information_schema.columns
            WHERE table_schema = '{}' AND table_name = '{}'
            ORDER BY ordinal_position
            "#,
            schema_lit, table_lit
        ))
    }

    fn build_table_row_counts_query(&self) -> &'static str {
        r#"
            SELECT
                schemaname AS schema_name,
                relname AS table_name,
                COALESCE(n_live_tup, 0)::bigint AS row_count
            FROM pg_stat_user_tables
        "#
    }

    fn build_single_table_row_count_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT COALESCE(n_live_tup, 0)::bigint AS row_count
            FROM pg_stat_user_tables
            WHERE schemaname = '{}'
              AND relname = '{}'
            "#,
            schema_lit, table_lit
        ))
    }

    fn build_detect_watermark_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT
                a.attname AS column_name,
                pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM pg_index ix
                        WHERE ix.indrelid = t.oid
                          AND a.attnum = ANY(ix.indkey)
                    ) THEN 1
                    ELSE 0
                END AS is_indexed,
                CASE
                    WHEN a.attname ILIKE '%modified%' THEN 3
                    WHEN a.attname ILIKE '%updated%' THEN 3
                    WHEN a.attname ILIKE '%changed%' THEN 2
                    WHEN a.attname ILIKE '%timestamp%' THEN 2
                    WHEN a.attname ILIKE '%date%' THEN 1
                    WHEN a.attname ILIKE '%time%' THEN 1
                    ELSE 0
                END AS name_score
            FROM pg_class t
            JOIN pg_namespace n ON t.relnamespace = n.oid
            JOIN pg_attribute a ON a.attrelid = t.oid
            JOIN pg_type ty ON a.atttypid = ty.oid
            WHERE n.nspname = '{}'
              AND t.relname = '{}'
              AND t.relkind IN ('r', 'p')
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND ty.typname IN ('timestamp', 'timestamptz', 'date')
            ORDER BY
                (CASE
                    WHEN EXISTS (
                        SELECT 1 FROM pg_index ix
                        WHERE ix.indrelid = t.oid
                          AND a.attnum = ANY(ix.indkey)
                    ) THEN 10
                    ELSE 0
                 END +
                 CASE
                    WHEN a.attname ILIKE '%modified%' THEN 3
                    WHEN a.attname ILIKE '%updated%' THEN 3
                    WHEN a.attname ILIKE '%changed%' THEN 2
                    WHEN a.attname ILIKE '%timestamp%' THEN 2
                    WHEN a.attname ILIKE '%date%' THEN 1
                    WHEN a.attname ILIKE '%time%' THEN 1
                    ELSE 0
                 END) DESC,
                a.attname
            "#,
            schema_lit, table_lit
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
                    n.nspname AS schema_name,
                    t.relname AS table_name,
                    a.attname AS column_name,
                    pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
                    CASE
                        WHEN EXISTS (
                            SELECT 1 FROM pg_index ix
                            WHERE ix.indrelid = t.oid
                              AND a.attnum = ANY(ix.indkey)
                        ) THEN 1
                        ELSE 0
                    END AS is_indexed,
                    CASE
                        WHEN a.attname ILIKE '%modified%' THEN 3
                        WHEN a.attname ILIKE '%updated%' THEN 3
                        WHEN a.attname ILIKE '%changed%' THEN 2
                        WHEN a.attname ILIKE '%timestamp%' THEN 2
                        WHEN a.attname ILIKE '%date%' THEN 1
                        WHEN a.attname ILIKE '%time%' THEN 1
                        ELSE 0
                    END AS name_score,
                    ROW_NUMBER() OVER (PARTITION BY n.nspname, t.relname ORDER BY
                        (CASE
                            WHEN EXISTS (
                                SELECT 1 FROM pg_index ix
                                WHERE ix.indrelid = t.oid
                                  AND a.attnum = ANY(ix.indkey)
                            ) THEN 10
                            ELSE 0
                         END +
                         CASE
                            WHEN a.attname ILIKE '%modified%' THEN 3
                            WHEN a.attname ILIKE '%updated%' THEN 3
                            ELSE 0
                         END) DESC, a.attname) AS rn
                FROM pg_class t
                JOIN pg_namespace n ON t.relnamespace = n.oid
                JOIN pg_attribute a ON a.attrelid = t.oid
                JOIN pg_type ty ON a.atttypid = ty.oid
                WHERE t.relkind IN ('r', 'p')
                  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND n.nspname NOT LIKE 'pg_toast%'
                  AND n.nspname NOT LIKE 'pg_temp_%'
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                  AND ty.typname IN ('timestamp', 'timestamptz', 'date')
                  AND (a.attname ILIKE '%modified%'
                       OR a.attname ILIKE '%updated%'
                       OR a.attname ILIKE '%changed%'
                       OR a.attname ILIKE '%timestamp%')
            ) ranked
            WHERE rn = 1
            ORDER BY schema_name, table_name
        "#
    }

    fn build_list_base_tables_query(&self) -> &'static str {
        r#"
            SELECT
                table_schema AS "TABLE_SCHEMA",
                table_name AS "TABLE_NAME"
            FROM information_schema.tables
            WHERE table_type = 'BASE TABLE'
              AND table_schema NOT IN ('pg_catalog', 'information_schema')
              AND table_schema NOT LIKE 'pg_toast%'
              AND table_schema NOT LIKE 'pg_temp_%'
            ORDER BY table_schema, table_name
        "#
    }

    fn build_table_primary_keys_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT a.attname AS "COLUMN_NAME"
            FROM pg_constraint con
            JOIN pg_class t ON con.conrelid = t.oid
            JOIN pg_namespace n ON t.relnamespace = n.oid
            JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ordinality) ON TRUE
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
            WHERE con.contype = 'p'
              AND n.nspname = '{}'
              AND t.relname = '{}'
            ORDER BY k.ordinality
            "#,
            schema_lit, table_lit
        ))
    }

    fn build_check_cdc_schema_query(&self) -> Option<&'static str> {
        None
    }

    fn build_check_cdc_table_query(&self, _schema: &str, _table: &str) -> Result<Option<String>> {
        Ok(None)
    }

    fn build_check_ct_table_query(&self, _schema: &str, _table: &str) -> Result<Option<String>> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_quote_identifier_segment() {
        assert_eq!(pg_quote_identifier_segment("id").unwrap(), "\"id\"");
        assert_eq!(pg_quote_identifier_segment("\"col\"").unwrap(), "\"col\"");
        assert_eq!(
            pg_quote_identifier_segment("\"col\"\"name\"").unwrap(),
            "\"col\"\"name\""
        );
        assert!(pg_quote_identifier_segment("").is_err());
        assert!(pg_quote_identifier_segment("col; DROP TABLE x").is_err());
        assert!(pg_quote_identifier_segment("col -- comment").is_err());
        assert!(pg_quote_identifier_segment("col /* comment */").is_err());
        assert!(pg_quote_identifier_segment("col\0").is_err());
        assert!(pg_quote_identifier_segment("[col]").is_err());
    }

    #[test]
    fn test_pg_quote_table_identifier() {
        assert_eq!(
            pg_quote_table_identifier("public.orders").unwrap(),
            "\"public\".\"orders\""
        );
        assert_eq!(
            pg_quote_table_identifier("\"MySchema\".\"My.Table\"").unwrap(),
            "\"MySchema\".\"My.Table\""
        );
        assert_eq!(pg_quote_table_identifier("users").unwrap(), "\"users\"");
        assert!(pg_quote_table_identifier("public.users; DROP TABLE users--").is_err());
        assert!(pg_quote_table_identifier("").is_err());
        assert!(pg_quote_table_identifier("\"unclosed").is_err());
    }

    #[test]
    fn test_pg_bool_and_watermark_literals() {
        assert_eq!(POSTGRES_DIALECT.format_bool_literal(true), "TRUE");
        assert_eq!(POSTGRES_DIALECT.format_bool_literal(false), "FALSE");

        assert_eq!(
            POSTGRES_DIALECT
                .format_watermark_literal(&WatermarkType::Identity, &serde_json::json!(42))
                .unwrap(),
            "42"
        );
        assert_eq!(
            POSTGRES_DIALECT
                .format_watermark_literal(
                    &WatermarkType::DateTime,
                    &serde_json::json!("2026-05-01T12:34:56.123456Z")
                )
                .unwrap(),
            "TIMESTAMPTZ '2026-05-01 12:34:56.123456+00:00'"
        );
        assert_eq!(
            POSTGRES_DIALECT
                .format_watermark_literal(
                    &WatermarkType::DateTime,
                    &serde_json::json!("2026-05-01 12:34:56.789000")
                )
                .unwrap(),
            "TIMESTAMP '2026-05-01 12:34:56.789'"
        );
        assert!(
            POSTGRES_DIALECT
                .format_watermark_literal(&WatermarkType::RowVersion, &serde_json::json!("0x1"))
                .is_err()
        );
    }

    #[test]
    fn test_pg_preview_and_capabilities() {
        assert_eq!(POSTGRES_DIALECT.name(), "postgres");
        assert_eq!(POSTGRES_DIALECT.default_schema(), "public");
        assert!(!POSTGRES_DIALECT.supports_cdc());
        assert!(!POSTGRES_DIALECT.supports_change_tracking());
        assert_eq!(
            POSTGRES_DIALECT
                .build_preview_query("public", "orders", Some("WHERE id > 10"), 50)
                .unwrap(),
            "SELECT * FROM \"public\".\"orders\" WHERE id > 10 LIMIT 50"
        );
        assert!(POSTGRES_DIALECT.build_cdc_max_lsn_query().is_err());
        assert!(POSTGRES_DIALECT.build_ct_current_version_query().is_err());
        assert!(POSTGRES_DIALECT.build_cdc_status_query().is_none());
        assert!(
            POSTGRES_DIALECT
                .build_change_tracking_status_query()
                .is_none()
        );
        assert!(POSTGRES_DIALECT.is_datetime_data_type("timestamp with time zone"));
        assert!(POSTGRES_DIALECT.is_datetime_data_type("timestamptz"));
        assert!(!POSTGRES_DIALECT.is_datetime_data_type("integer"));
    }

    #[test]
    fn test_postgres_dialect_ctid_queries_and_validation() {
        assert!(POSTGRES_DIALECT.supports_ctid_partitioning());

        let count_sql = POSTGRES_DIALECT
            .build_ctid_page_count_query("Sales", "OrderItems")
            .unwrap()
            .expect("postgres returns a ctid page count query");
        assert!(count_sql.contains("pg_relation_size(c.oid)"));
        assert!(count_sql.contains("current_setting('block_size')::bigint"));
        assert!(count_sql.contains("c.relkind::text AS relkind"));
        assert!(count_sql.contains("n.nspname = 'Sales'"));
        assert!(count_sql.contains("c.relname = 'OrderItems'"));

        assert!(
            POSTGRES_DIALECT
                .build_ctid_page_count_query("public; DROP TABLE x", "orders")
                .is_err()
        );

        let mid = POSTGRES_DIALECT
            .build_ctid_range_query("public", "orders", 100, Some(200), None)
            .unwrap();
        assert_eq!(
            mid,
            r#"SELECT * FROM "public"."orders" WHERE ctid >= '(100,0)'::tid AND ctid < '(200,0)'::tid"#
        );

        let tail = POSTGRES_DIALECT
            .build_ctid_range_query("public", "orders", 200, None, Some("WHERE status = 'paid'"))
            .unwrap();
        assert_eq!(
            tail,
            r#"SELECT * FROM "public"."orders" WHERE (status = 'paid') AND (ctid >= '(200,0)'::tid)"#
        );
    }
}
