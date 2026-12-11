use crate::connectors::dialect::SqlDialect;
use crate::extraction_advisor::WatermarkType;
use anyhow::Result;

/// Microsoft SQL Server (T-SQL) dialect implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct MssqlDialect;

/// Shared singleton instance of [`MssqlDialect`].
pub static MSSQL_DIALECT: MssqlDialect = MssqlDialect;

/// Safely quote a single SQL Server identifier segment (schema, table, or column name).
pub fn quote_identifier_segment(segment: &str) -> Result<String> {
    let trimmed = segment.trim();
    if trimmed.is_empty() {
        return Err(anyhow::anyhow!("SQL identifier segment cannot be empty"));
    }
    for token in &[";", "--", "/*", "*/", "'", "\"", "\0", "\n", "\r", "\t"] {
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
    let clean = if trimmed.starts_with('[') && trimmed.ends_with(']') && trimmed.len() >= 2 {
        let inner = &trimmed[1..trimmed.len() - 1];
        if inner.trim().is_empty() {
            return Err(anyhow::anyhow!("Bracketed SQL identifier cannot be empty"));
        }
        inner.replace("]]", "]")
    } else {
        trimmed.to_string()
    };
    Ok(format!("[{}]", clean.replace(']', "]]")))
}

/// Safely quote a SQL Server table identifier (`[schema].[table]` or `[table]`),
/// escaping embedded closing brackets and rejecting SQL injection tokens.
pub fn quote_table_identifier(table: &str) -> Result<String> {
    let trimmed = table.trim();
    if trimmed.is_empty() {
        return Err(anyhow::anyhow!("Table identifier cannot be empty"));
    }

    for token in &[";", "--", "/*", "*/", "'", "\"", "\0", "\n", "\r", "\t"] {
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
    let mut in_bracket = false;

    for ch in trimmed.chars() {
        match ch {
            '[' if !in_bracket => {
                in_bracket = true;
                current.push(ch);
            }
            ']' if in_bracket => {
                in_bracket = false;
                current.push(ch);
            }
            '.' if !in_bracket => {
                let part = current.trim().to_string();
                if part.is_empty() {
                    return Err(anyhow::anyhow!("Table identifier part cannot be empty"));
                }
                parts.push(part);
                current.clear();
            }
            _ => current.push(ch),
        }
    }

    if in_bracket {
        return Err(anyhow::anyhow!(
            "Unclosed bracket in table identifier: {}",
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
        let clean = if part.starts_with('[') && part.ends_with(']') && part.len() >= 2 {
            let inner = &part[1..part.len() - 1];
            if inner.trim().is_empty() {
                return Err(anyhow::anyhow!("Bracketed identifier cannot be empty"));
            }
            inner.replace("]]", "]")
        } else {
            part
        };

        let escaped = clean.replace(']', "]]");
        quoted_parts.push(format!("[{}]", escaped));
    }

    Ok(quoted_parts.join("."))
}

/// Escape a string value for safe use inside single-quoted T-SQL string literals (without surrounding quotes).
pub fn escape_sql_string_inner(value: &str) -> Result<String> {
    if value.contains('\0') {
        return Err(anyhow::anyhow!(
            "SQL string literal cannot contain null bytes"
        ));
    }
    Ok(value.replace('\'', "''"))
}

/// Validate CDC LSN format (must be `0x` followed by 1..=64 hex digits).
pub fn validate_lsn(lsn: &str) -> Result<()> {
    let trimmed = lsn.trim();
    if !trimmed.starts_with("0x") && !trimmed.starts_with("0X") {
        return Err(anyhow::anyhow!("Invalid LSN format: must start with 0x"));
    }
    let hex_part = &trimmed[2..];
    if hex_part.is_empty()
        || hex_part.len() > 64
        || !hex_part.chars().all(|c| c.is_ascii_hexdigit())
    {
        return Err(anyhow::anyhow!(
            "Invalid LSN format: contains non-hex characters or invalid length"
        ));
    }
    Ok(())
}

/// Validate a SQL Server CDC capture instance name (non-empty ASCII alphanumeric, `_`, or `-`).
pub fn validate_capture_instance(capture_instance: &str) -> Result<()> {
    let trimmed = capture_instance.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(anyhow::anyhow!(
            "Invalid CDC capture instance identifier: '{}'",
            capture_instance
        ));
    }
    Ok(())
}

/// Build the SELECT projection list and ON join condition for Change Tracking queries.
/// Explicitly projects `CT.[pk]` after `t.*` so deleted rows (`SYS_CHANGE_OPERATION = 'D'`),
/// where `t.*` columns are NULL from the RIGHT JOIN, still populate their primary key values.
pub fn build_ct_select_and_join(
    pk_cols: &[String],
    include_operation: bool,
) -> Result<(String, String)> {
    if pk_cols.is_empty() {
        return Err(anyhow::anyhow!(
            "Change Tracking requires at least one primary key column"
        ));
    }
    let mut ct_pk_proj = Vec::with_capacity(pk_cols.len());
    let mut pk_join = Vec::with_capacity(pk_cols.len());
    for c in pk_cols {
        let quoted = quote_identifier_segment(c)?;
        ct_pk_proj.push(format!("CT.{}", quoted));
        pk_join.push(format!("t.{} = CT.{}", quoted, quoted));
    }
    let op_suffix = if include_operation {
        ", CT.SYS_CHANGE_OPERATION"
    } else {
        ""
    };
    let select_cols = format!("t.*, {}{}", ct_pk_proj.join(", "), op_suffix);
    Ok((select_cols, pk_join.join(" AND ")))
}

/// Format and validate a persisted watermark value as a safe T-SQL literal.
pub fn format_watermark_literal(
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
                let frac = subsec[..7].trim_end_matches('0');
                let ts = if frac.is_empty() {
                    base.to_string()
                } else {
                    format!("{}.{}", base, frac)
                };
                if dt.offset().local_minus_utc() != 0 {
                    return Ok(format!(
                        "CAST('{}{}' AS DATETIMEOFFSET(7))",
                        ts,
                        dt.format("%:z")
                    ));
                }
                return if frac.len() > 3 {
                    Ok(format!("CAST('{}' AS DATETIME2(7))", ts))
                } else {
                    Ok(format!("'{}'", ts))
                };
            }
            if trimmed.is_empty()
                || !trimmed.chars().next().is_some_and(|c| c.is_ascii_digit())
                || !trimmed.chars().all(|c| {
                    c.is_ascii_digit() || matches!(c, '-' | ':' | '.' | 'T' | 'Z' | '+' | ' ')
                })
            {
                anyhow::bail!("Invalid DateTime watermark value: {}", last_value);
            }
            let clean = trimmed.trim_end_matches('Z').replace('T', " ");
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
                        .take(7)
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
            if frac.len() > 3 {
                Ok(format!("CAST('{}' AS DATETIME2(7))", ts))
            } else {
                Ok(format!("'{}'", ts))
            }
        }
        WatermarkType::RowVersion => {
            if let Some(n) = last_value.as_u64() {
                return Ok(n.to_string());
            }
            if let Some(s) = last_value.as_str() {
                let trimmed = s.trim();
                if let Some(hex_digits) = trimmed
                    .strip_prefix("0x")
                    .or_else(|| trimmed.strip_prefix("0X"))
                {
                    if !hex_digits.is_empty() && hex_digits.chars().all(|c| c.is_ascii_hexdigit()) {
                        return Ok(format!("0x{}", hex_digits));
                    }
                } else if !trimmed.is_empty() && trimmed.chars().all(|c| c.is_ascii_digit()) {
                    return Ok(trimmed.to_string());
                }
            }
            anyhow::bail!("Invalid RowVersion watermark value: {}", last_value)
        }
    }
}

impl SqlDialect for MssqlDialect {
    fn name(&self) -> &'static str {
        "mssql"
    }

    fn default_schema(&self) -> &'static str {
        "dbo"
    }

    fn supports_cdc(&self) -> bool {
        true
    }

    fn supports_change_tracking(&self) -> bool {
        true
    }

    fn quote_identifier(&self, segment: &str) -> Result<String> {
        quote_identifier_segment(segment)
    }

    fn quote_table(&self, schema: &str, table: &str) -> Result<String> {
        Ok(format!(
            "{}.{}",
            quote_identifier_segment(schema)?,
            quote_identifier_segment(table)?
        ))
    }

    fn quote_table_identifier(&self, table: &str) -> Result<String> {
        quote_table_identifier(table)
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
        format_watermark_literal(watermark_type, last_value)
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
                "SELECT TOP {} * FROM {} {}",
                limit,
                quoted_table,
                clause.trim()
            )),
            _ => Ok(format!("SELECT TOP {} * FROM {}", limit, quoted_table)),
        }
    }

    fn is_datetime_data_type(&self, data_type: &str) -> bool {
        matches!(
            data_type.trim().to_ascii_lowercase().as_str(),
            "datetime" | "datetime2" | "datetimeoffset" | "smalldatetime" | "date"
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
        Ok("SELECT CONVERT(VARCHAR(50), sys.fn_cdc_get_max_lsn(), 1) AS max_lsn".to_string())
    }

    fn build_cdc_bounds_query(&self, capture_instance: &str, last_lsn: &str) -> Result<String> {
        validate_capture_instance(capture_instance)?;
        validate_lsn(last_lsn)?;
        Ok(format!(
            "SELECT \
             CONVERT(VARCHAR(50), sys.fn_cdc_get_min_lsn('{}'), 1) AS min_lsn, \
             CONVERT(VARCHAR(50), sys.fn_cdc_get_max_lsn(), 1) AS max_lsn, \
             CONVERT(VARCHAR(50), sys.fn_cdc_increment_lsn(CONVERT(BINARY(10), '{}', 1)), 1) AS next_from_lsn",
            capture_instance,
            last_lsn.trim()
        ))
    }

    fn build_cdc_changes_query(
        &self,
        capture_instance: &str,
        from_lsn_inclusive: &str,
        to_lsn_inclusive: &str,
        track_deletes: bool,
    ) -> Result<String> {
        validate_capture_instance(capture_instance)?;
        validate_lsn(from_lsn_inclusive)?;
        validate_lsn(to_lsn_inclusive)?;
        let operation_cols = if track_deletes {
            ", __$operation, __$start_lsn"
        } else {
            ""
        };
        Ok(format!(
            "SELECT *{} FROM cdc.fn_cdc_get_all_changes_{}(CONVERT(BINARY(10), '{}', 1), CONVERT(BINARY(10), '{}', 1), 'all')",
            operation_cols,
            capture_instance,
            from_lsn_inclusive.trim(),
            to_lsn_inclusive.trim()
        ))
    }

    fn build_ct_current_version_query(&self) -> Result<String> {
        Ok("SELECT CHANGE_TRACKING_CURRENT_VERSION() AS current_version".to_string())
    }

    fn build_ct_bounds_query(&self, schema: &str, table: &str) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let escaped = escape_sql_string_inner(&quoted_table)?;
        Ok(format!(
            "SELECT CHANGE_TRACKING_CURRENT_VERSION() AS current_version, \
             CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('{}')) AS min_valid_version",
            escaped
        ))
    }

    fn build_ct_changes_query(
        &self,
        schema: &str,
        table: &str,
        primary_key_columns: &[String],
        from_version: i64,
        to_version: i64,
        track_deletes: bool,
    ) -> Result<String> {
        let (select_cols, pk_join) = build_ct_select_and_join(primary_key_columns, track_deletes)?;
        let quoted_table = self.quote_table(schema, table)?;
        Ok(format!(
            "SELECT {} FROM {} t RIGHT JOIN CHANGETABLE(CHANGES {}, {}) AS CT ON {} \
             WHERE CT.SYS_CHANGE_VERSION > {} AND CT.SYS_CHANGE_VERSION <= {}",
            select_cols,
            quoted_table,
            quoted_table,
            from_version,
            pk_join,
            from_version,
            to_version
        ))
    }

    fn build_database_metadata_query(&self) -> &'static str {
        "SELECT DB_NAME() AS [DatabaseName], SCHEMA_NAME AS [SchemaName] FROM INFORMATION_SCHEMA.SCHEMATA"
    }

    fn build_table_metadata_query(&self) -> &'static str {
        r#"
            SELECT DISTINCT
                TABLE_SCHEMA,
                TABLE_NAME,
                TABLE_TYPE
            FROM INFORMATION_SCHEMA.TABLES
            ORDER BY TABLE_SCHEMA, TABLE_NAME
        "#
    }

    fn build_column_metadata_query(&self) -> &'static str {
        r#"
            SELECT DISTINCT
                c.TABLE_SCHEMA,
                c.TABLE_NAME,
                c.COLUMN_NAME,
                c.DATA_TYPE,
                c.IS_NULLABLE,
                CASE WHEN u.COLUMN_NAME IS NULL THEN 0 ELSE 1 END AS IS_PRIMARY_KEY,
                COLUMNPROPERTY(OBJECT_ID(c.TABLE_SCHEMA + '.' + c.TABLE_NAME), c.COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY
            FROM INFORMATION_SCHEMA.COLUMNS c
            LEFT JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE u
                ON c.TABLE_SCHEMA = u.TABLE_SCHEMA
                AND c.TABLE_NAME = u.TABLE_NAME
                AND c.COLUMN_NAME = u.COLUMN_NAME
        "#
    }

    fn build_primary_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                s.name AS TABLE_SCHEMA,
                t.name AS TABLE_NAME,
                kc.name AS CONSTRAINT_NAME,
                c.name AS COLUMN_NAME,
                ic.key_ordinal AS KEY_ORDINAL
            FROM sys.key_constraints kc
            JOIN sys.tables t ON kc.parent_object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.index_columns ic ON kc.parent_object_id = ic.object_id AND kc.unique_index_id = ic.index_id
            JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE kc.type = 'PK'
            ORDER BY s.name, t.name, ic.key_ordinal
        "#
    }

    fn build_foreign_keys_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                ps.name AS PARENT_SCHEMA,
                pt.name AS PARENT_TABLE,
                pc.name AS PARENT_COLUMN,
                fk.name AS FK_NAME,
                rs.name AS REFERENCED_SCHEMA,
                rt.name AS REFERENCED_TABLE,
                rc.name AS REFERENCED_COLUMN
            FROM sys.foreign_keys fk
            JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id
            JOIN sys.tables pt ON fk.parent_object_id = pt.object_id
            JOIN sys.schemas ps ON pt.schema_id = ps.schema_id
            JOIN sys.columns pc ON fkc.parent_object_id = pc.object_id AND fkc.parent_column_id = pc.column_id
            JOIN sys.tables rt ON fk.referenced_object_id = rt.object_id
            JOIN sys.schemas rs ON rt.schema_id = rs.schema_id
            JOIN sys.columns rc ON fkc.referenced_object_id = rc.object_id AND fkc.referenced_column_id = rc.column_id
            ORDER BY ps.name, pt.name, fk.name
        "#
    }

    fn build_indexes_metadata_query(&self) -> &'static str {
        r#"
            SELECT
                s.name AS TABLE_SCHEMA,
                t.name AS TABLE_NAME,
                i.name AS INDEX_NAME,
                i.type_desc AS INDEX_TYPE,
                i.is_unique AS IS_UNIQUE,
                i.is_primary_key AS IS_PRIMARY_KEY,
                c.name AS COLUMN_NAME,
                ic.key_ordinal AS KEY_ORDINAL,
                ic.is_descending_key AS IS_DESCENDING
            FROM sys.indexes i
            JOIN sys.tables t ON i.object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE i.name IS NOT NULL
            ORDER BY s.name, t.name, i.name, ic.key_ordinal
        "#
    }

    fn build_cdc_status_query(&self) -> Option<&'static str> {
        Some(
            r#"
            SELECT
                DB_NAME() AS DATABASE_NAME,
                d.is_cdc_enabled AS DATABASE_CDC_ENABLED,
                s.name AS TABLE_SCHEMA,
                t.name AS TABLE_NAME,
                t.is_tracked_by_cdc AS TABLE_CDC_ENABLED
            FROM sys.databases d
            CROSS JOIN sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE d.name = DB_NAME()
            ORDER BY s.name, t.name
        "#,
        )
    }

    fn build_change_tracking_status_query(&self) -> Option<&'static str> {
        Some(
            r#"
            SELECT
                DB_NAME() AS DATABASE_NAME,
                CASE WHEN ctd.database_id IS NOT NULL THEN 1 ELSE 0 END AS DATABASE_CT_ENABLED,
                s.name AS TABLE_SCHEMA,
                t.name AS TABLE_NAME,
                CASE WHEN ctt.object_id IS NOT NULL THEN 1 ELSE 0 END AS TABLE_CT_ENABLED
            FROM sys.databases d
            LEFT JOIN sys.change_tracking_databases ctd ON d.database_id = ctd.database_id
            CROSS JOIN sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            LEFT JOIN sys.change_tracking_tables ctt ON t.object_id = ctt.object_id
            WHERE d.name = DB_NAME()
            ORDER BY s.name, t.name
        "#,
        )
    }

    fn build_table_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT
                COLUMN_NAME,
                DATA_TYPE,
                IS_NULLABLE,
                COLUMNPROPERTY(OBJECT_ID(TABLE_SCHEMA + '.' + TABLE_NAME), COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}'
            ORDER BY ORDINAL_POSITION
            "#,
            schema_lit, table_lit
        ))
    }

    fn build_table_row_counts_query(&self) -> &'static str {
        r#"
            SELECT
                s.name AS schema_name,
                t.name AS table_name,
                SUM(p.rows) AS row_count
            FROM sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.partitions p ON t.object_id = p.object_id
            WHERE p.index_id IN (0, 1)
            GROUP BY s.name, t.name
        "#
    }

    fn build_single_table_row_count_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            r#"
            SELECT SUM(p.rows) AS row_count
            FROM sys.tables t
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            JOIN sys.partitions p ON t.object_id = p.object_id
            WHERE p.index_id IN (0, 1)
              AND s.name = '{}'
              AND t.name = '{}'
            "#,
            schema_lit, table_lit
        ))
    }

    fn build_detect_watermark_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let escaped_table = escape_sql_string_inner(&quoted_table)?;
        Ok(format!(
            r#"
            SELECT
                c.name AS column_name,
                ty.name AS data_type,
                CASE WHEN ic.column_id IS NOT NULL THEN 1 ELSE 0 END AS is_indexed,
                CASE
                    WHEN c.name LIKE '%Modified%' OR c.name LIKE '%modified%' THEN 3
                    WHEN c.name LIKE '%Updated%' OR c.name LIKE '%updated%' THEN 3
                    WHEN c.name LIKE '%Changed%' OR c.name LIKE '%changed%' THEN 2
                    WHEN c.name LIKE '%Timestamp%' OR c.name LIKE '%timestamp%' THEN 2
                    WHEN c.name LIKE '%Date%' OR c.name LIKE '%date%' THEN 1
                    WHEN c.name LIKE '%Time%' OR c.name LIKE '%time%' THEN 1
                    ELSE 0
                END AS name_score
            FROM sys.columns c
            JOIN sys.types ty ON c.user_type_id = ty.user_type_id
            LEFT JOIN sys.index_columns ic
                ON c.object_id = ic.object_id
                AND c.column_id = ic.column_id
            WHERE c.object_id = OBJECT_ID('{}')
                AND ty.name IN ('datetime', 'datetime2', 'datetimeoffset', 'smalldatetime', 'date')
            ORDER BY
                (CASE WHEN ic.column_id IS NOT NULL THEN 10 ELSE 0 END +
                 CASE
                    WHEN c.name LIKE '%Modified%' OR c.name LIKE '%modified%' THEN 3
                    WHEN c.name LIKE '%Updated%' OR c.name LIKE '%updated%' THEN 3
                    WHEN c.name LIKE '%Changed%' OR c.name LIKE '%changed%' THEN 2
                    WHEN c.name LIKE '%Timestamp%' OR c.name LIKE '%timestamp%' THEN 2
                    WHEN c.name LIKE '%Date%' OR c.name LIKE '%date%' THEN 1
                    WHEN c.name LIKE '%Time%' OR c.name LIKE '%time%' THEN 1
                    ELSE 0
                 END) DESC,
                c.name
            "#,
            escaped_table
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
                    s.name AS schema_name,
                    t.name AS table_name,
                    c.name AS column_name,
                    ty.name AS data_type,
                    CASE WHEN ic.column_id IS NOT NULL THEN 1 ELSE 0 END AS is_indexed,
                    CASE
                        WHEN c.name LIKE '%Modified%' OR c.name LIKE '%modified%' THEN 3
                        WHEN c.name LIKE '%Updated%' OR c.name LIKE '%updated%' THEN 3
                        WHEN c.name LIKE '%Changed%' OR c.name LIKE '%changed%' THEN 2
                        WHEN c.name LIKE '%Timestamp%' OR c.name LIKE '%timestamp%' THEN 2
                        WHEN c.name LIKE '%Date%' OR c.name LIKE '%date%' THEN 1
                        WHEN c.name LIKE '%Time%' OR c.name LIKE '%time%' THEN 1
                        ELSE 0
                    END AS name_score,
                    ROW_NUMBER() OVER (PARTITION BY s.name, t.name ORDER BY
                        (CASE WHEN ic.column_id IS NOT NULL THEN 10 ELSE 0 END +
                         CASE
                            WHEN c.name LIKE '%Modified%' OR c.name LIKE '%modified%' THEN 3
                            WHEN c.name LIKE '%Updated%' OR c.name LIKE '%updated%' THEN 3
                            ELSE 0
                         END) DESC) AS rn
                FROM sys.tables t
                JOIN sys.schemas s ON t.schema_id = s.schema_id
                JOIN sys.columns c ON t.object_id = c.object_id
                JOIN sys.types ty ON c.user_type_id = ty.user_type_id
                LEFT JOIN sys.index_columns ic
                    ON c.object_id = ic.object_id
                    AND c.column_id = ic.column_id
                WHERE ty.name IN ('datetime', 'datetime2', 'datetimeoffset', 'smalldatetime', 'date')
                  AND (c.name LIKE '%Modified%' OR c.name LIKE '%modified%'
                       OR c.name LIKE '%Updated%' OR c.name LIKE '%updated%'
                       OR c.name LIKE '%Changed%' OR c.name LIKE '%changed%'
                       OR c.name LIKE '%Timestamp%' OR c.name LIKE '%timestamp%')
            ) ranked
            WHERE rn = 1
            ORDER BY schema_name, table_name
        "#
    }

    fn build_list_base_tables_query(&self) -> &'static str {
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE'"
    }

    fn build_table_primary_keys_query(&self, schema: &str, table: &str) -> Result<String> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(format!(
            "SELECT COLUMN_NAME \
             FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE \
             WHERE OBJECTPROPERTY(OBJECT_ID(CONSTRAINT_SCHEMA + '.' + CONSTRAINT_NAME), 'IsPrimaryKey') = 1 \
             AND TABLE_SCHEMA = '{}' AND TABLE_NAME = '{}' \
             ORDER BY ORDINAL_POSITION",
            schema_lit, table_lit
        ))
    }

    fn build_check_cdc_schema_query(&self) -> Option<&'static str> {
        Some("SELECT TOP 1 1 FROM sys.schemas WHERE name = 'cdc'")
    }

    fn build_check_cdc_table_query(&self, schema: &str, table: &str) -> Result<Option<String>> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(Some(format!(
            "SELECT ct.capture_instance \
             FROM cdc.change_tables ct \
             JOIN sys.tables t ON ct.source_object_id = t.object_id \
             JOIN sys.schemas s ON t.schema_id = s.schema_id \
             WHERE s.name = '{}' AND t.name = '{}'",
            schema_lit, table_lit
        )))
    }

    fn build_check_ct_table_query(&self, schema: &str, table: &str) -> Result<Option<String>> {
        let schema_lit = escape_sql_string_inner(schema)?;
        let table_lit = escape_sql_string_inner(table)?;
        Ok(Some(format!(
            "SELECT ctt.min_valid_version \
             FROM sys.change_tracking_tables ctt \
             JOIN sys.tables t ON ctt.object_id = t.object_id \
             JOIN sys.schemas s ON t.schema_id = s.schema_id \
             WHERE s.name = '{}' AND t.name = '{}'",
            schema_lit, table_lit
        )))
    }
}
