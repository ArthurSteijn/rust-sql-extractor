use crate::connectors::mssql_dialect::MSSQL_DIALECT;
use crate::extraction_advisor::WatermarkType;
use anyhow::Result;

/// Physical block boundary used for Oracle `ROWID` range partitioning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowidBound {
    pub data_object_id: u64,
    pub relative_fno: u64,
    pub block_id: u64,
}

/// Database-specific SQL dialect abstraction for identifier quoting,
/// literal escaping, metadata discovery, and strategy query generation.
pub trait SqlDialect: Send + Sync {
    /// Human-readable dialect name (e.g. `"mssql"`, `"postgres"`).
    fn name(&self) -> &'static str;

    /// Default schema name when none is specified (e.g. `"dbo"` for MSSQL, `"public"` for Postgres).
    fn default_schema(&self) -> &'static str {
        "dbo"
    }

    /// Whether this engine supports SQL Server-style Change Data Capture (`cdc.change_tables`).
    fn supports_cdc(&self) -> bool {
        false
    }

    /// Whether this engine supports SQL Server-style Change Tracking (`CHANGETABLE`).
    fn supports_change_tracking(&self) -> bool {
        false
    }

    /// Safely quote a single SQL identifier segment (schema, table, or column).
    fn quote_identifier(&self, segment: &str) -> Result<String>;

    /// Safely quote a qualified table identifier (`schema.table` or `table`).
    fn quote_table(&self, schema: &str, table: &str) -> Result<String>;

    /// Safely quote a raw table identifier string (1..=3 dot-separated parts).
    fn quote_table_identifier(&self, table: &str) -> Result<String> {
        let trimmed = table.trim();
        if trimmed.is_empty() {
            anyhow::bail!("Table identifier cannot be empty");
        }
        let parts: Vec<&str> = trimmed.split('.').collect();
        if parts.len() > 3 {
            anyhow::bail!(
                "Table identifier must have between 1 and 3 dot-separated parts, found {}",
                parts.len()
            );
        }
        let mut quoted = Vec::with_capacity(parts.len());
        for part in parts {
            quoted.push(self.quote_identifier(part)?);
        }
        Ok(quoted.join("."))
    }

    /// Escape a string literal (returns `'...'` including surrounding single quotes).
    fn escape_string_literal(&self, value: &str) -> Result<String>;

    /// Format a boolean literal for this SQL dialect (e.g. `"1"`/`"0"` for T-SQL, `"TRUE"`/`"FALSE"` for Postgres).
    fn format_bool_literal(&self, value: bool) -> &'static str;

    /// Format and validate a persisted watermark value as a safe SQL literal.
    fn format_watermark_literal(
        &self,
        watermark_type: &WatermarkType,
        last_value: &serde_json::Value,
    ) -> Result<String>;

    /// Lightweight connectivity check query.
    fn build_ping_query(&self) -> &'static str {
        "SELECT 1"
    }

    /// Build a `SELECT * FROM <table> [WHERE ...]` query.
    fn build_select_all_query(
        &self,
        schema: &str,
        table: &str,
        where_clause: Option<&str>,
    ) -> Result<String>;

    /// Build a bounded preview query (e.g. `SELECT TOP N` or `SELECT * ... LIMIT N`).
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

    /// Build a `SELECT MIN(<pk>) AS min_pk, MAX(<pk>) AS max_pk FROM <table> [WHERE ...]` query.
    fn build_pk_bounds_query(
        &self,
        schema: &str,
        table: &str,
        pk_column: &str,
        where_clause: Option<&str>,
    ) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let quoted_pk = self.quote_identifier(pk_column)?;
        match where_clause {
            Some(clause) if !clause.trim().is_empty() => Ok(format!(
                "SELECT MIN({quoted_pk}) AS min_pk, MAX({quoted_pk}) AS max_pk FROM {quoted_table} {}",
                clause.trim()
            )),
            _ => Ok(format!(
                "SELECT MIN({quoted_pk}) AS min_pk, MAX({quoted_pk}) AS max_pk FROM {quoted_table}"
            )),
        }
    }

    /// Build a non-overlapping range-partitioned `SELECT * FROM <table> WHERE ...` query.
    #[allow(clippy::too_many_arguments)]
    fn build_pk_range_query(
        &self,
        schema: &str,
        table: &str,
        pk_column: &str,
        lower_inclusive: i64,
        upper: i64,
        upper_inclusive: bool,
        base_where: Option<&str>,
    ) -> Result<String> {
        let quoted_table = self.quote_table(schema, table)?;
        let quoted_pk = self.quote_identifier(pk_column)?;
        let op = if upper_inclusive { "<=" } else { "<" };
        let range_pred = format!("{quoted_pk} >= {lower_inclusive} AND {quoted_pk} {op} {upper}");

        let base_predicate = strip_leading_where(base_where);

        match base_predicate {
            Some(pred) => Ok(format!(
                "SELECT * FROM {quoted_table} WHERE ({pred}) AND ({range_pred})"
            )),
            None => Ok(format!("SELECT * FROM {quoted_table} WHERE {range_pred}")),
        }
    }

    /// Whether this engine supports PostgreSQL `ctid` physical heap-page partitioning.
    fn supports_ctid_partitioning(&self) -> bool {
        false
    }

    /// Build a single-row query returning `relkind` (`TEXT`) and `page_count` (`BIGINT`)
    /// for physical `ctid` page-range splitting. Returns `Ok(None)` when unsupported.
    fn build_ctid_page_count_query(&self, _schema: &str, _table: &str) -> Result<Option<String>> {
        Ok(None)
    }

    /// Build a physical `ctid` page-range `SELECT * FROM <table> WHERE ...` query.
    fn build_ctid_range_query(
        &self,
        _schema: &str,
        _table: &str,
        _start_page: u64,
        _end_page_exclusive: Option<u64>,
        _base_where: Option<&str>,
    ) -> Result<String> {
        anyhow::bail!(
            "ctid page partitioning is not supported by dialect '{}'",
            self.name()
        )
    }

    /// Whether this engine supports Oracle physical `ROWID` extent/block range partitioning.
    fn supports_rowid_partitioning(&self) -> bool {
        false
    }

    /// Build a query returning ordered physical extent rows
    /// (`data_object_id`, `relative_fno`, `block_id`, `blocks`) for `ROWID` range splitting.
    /// Returns `Ok(None)` when unsupported.
    fn build_rowid_extents_query(&self, _schema: &str, _table: &str) -> Result<Option<String>> {
        Ok(None)
    }

    /// Build a physical `ROWID` range `SELECT * FROM <table> WHERE ...` query.
    fn build_rowid_range_query(
        &self,
        _schema: &str,
        _table: &str,
        _start: RowidBound,
        _end_exclusive: Option<RowidBound>,
        _base_where: Option<&str>,
    ) -> Result<String> {
        anyhow::bail!(
            "ROWID range partitioning is not supported by dialect '{}'",
            self.name()
        )
    }

    /// Return whether a column `DATA_TYPE` name represents a date/timestamp type suitable for datetime watermarks.
    fn is_datetime_data_type(&self, data_type: &str) -> bool {
        matches!(
            data_type.trim().to_ascii_lowercase().as_str(),
            "datetime"
                | "datetime2"
                | "datetimeoffset"
                | "smalldatetime"
                | "date"
                | "timestamp"
                | "timestamp without time zone"
                | "timestamp with time zone"
                | "timestamptz"
        )
    }

    /// Build a `SELECT MAX(<col>) AS max_val FROM <table>` query.
    fn build_max_watermark_query(&self, schema: &str, table: &str, column: &str) -> Result<String>;

    /// Build an incremental watermark extraction query.
    fn build_watermark_extract_query(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        watermark_type: &WatermarkType,
        last_value: Option<&serde_json::Value>,
    ) -> Result<String>;

    /// Build a query returning `max_lsn` as a `0x...` hex string.
    fn build_cdc_max_lsn_query(&self) -> Result<String>;

    /// Build a query returning `min_lsn`, `max_lsn`, and `next_from_lsn` (`fn_cdc_increment_lsn(last_lsn)`).
    fn build_cdc_bounds_query(&self, capture_instance: &str, last_lsn: &str) -> Result<String>;

    /// Build a bounded CDC change query using exact inclusive `[from_lsn, to_lsn]` LSN bounds.
    fn build_cdc_changes_query(
        &self,
        capture_instance: &str,
        from_lsn_inclusive: &str,
        to_lsn_inclusive: &str,
        track_deletes: bool,
    ) -> Result<String>;

    /// Build a query returning `current_version` for Change Tracking.
    fn build_ct_current_version_query(&self) -> Result<String>;

    /// Build a query returning `current_version` and `min_valid_version` for Change Tracking.
    fn build_ct_bounds_query(&self, schema: &str, table: &str) -> Result<String>;

    /// Build a bounded Change Tracking incremental query (`from_version < v <= to_version`).
    #[allow(clippy::too_many_arguments)]
    fn build_ct_changes_query(
        &self,
        schema: &str,
        table: &str,
        primary_key_columns: &[String],
        from_version: i64,
        to_version: i64,
        track_deletes: bool,
    ) -> Result<String>;

    // ── Metadata & Advisor Queries ──────────────────────────────────────

    fn build_database_metadata_query(&self) -> &'static str {
        MSSQL_DIALECT.build_database_metadata_query()
    }

    fn build_table_metadata_query(&self) -> &'static str {
        MSSQL_DIALECT.build_table_metadata_query()
    }

    fn build_column_metadata_query(&self) -> &'static str {
        MSSQL_DIALECT.build_column_metadata_query()
    }

    fn build_primary_keys_metadata_query(&self) -> &'static str {
        MSSQL_DIALECT.build_primary_keys_metadata_query()
    }

    fn build_foreign_keys_metadata_query(&self) -> &'static str {
        MSSQL_DIALECT.build_foreign_keys_metadata_query()
    }

    fn build_indexes_metadata_query(&self) -> &'static str {
        MSSQL_DIALECT.build_indexes_metadata_query()
    }

    fn build_cdc_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_change_tracking_status_query(&self) -> Option<&'static str> {
        None
    }

    fn build_table_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        MSSQL_DIALECT.build_table_columns_query(schema, table)
    }

    fn build_table_row_counts_query(&self) -> &'static str {
        MSSQL_DIALECT.build_table_row_counts_query()
    }

    fn build_single_table_row_count_query(&self, schema: &str, table: &str) -> Result<String> {
        MSSQL_DIALECT.build_single_table_row_count_query(schema, table)
    }

    fn build_detect_watermark_columns_query(&self, schema: &str, table: &str) -> Result<String> {
        MSSQL_DIALECT.build_detect_watermark_columns_query(schema, table)
    }

    fn build_detect_all_watermark_columns_query(&self) -> &'static str {
        MSSQL_DIALECT.build_detect_all_watermark_columns_query()
    }

    fn build_list_base_tables_query(&self) -> &'static str {
        MSSQL_DIALECT.build_list_base_tables_query()
    }

    fn build_table_primary_keys_query(&self, schema: &str, table: &str) -> Result<String> {
        MSSQL_DIALECT.build_table_primary_keys_query(schema, table)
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

/// Strip an optional leading `WHERE` keyword and whitespace from a filter predicate.
pub(crate) fn strip_leading_where(raw: Option<&str>) -> Option<&str> {
    raw.and_then(|s| {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return None;
        }
        let stripped = trimmed
            .strip_prefix("WHERE")
            .or_else(|| trimmed.strip_prefix("where"))
            .unwrap_or(trimmed)
            .trim();
        (!stripped.is_empty()).then_some(stripped)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::mysql_dialect::MYSQL_DIALECT;
    use crate::connectors::postgres_dialect::POSTGRES_DIALECT;
    use crate::connectors::sqlite_dialect::SQLITE_DIALECT;

    #[test]
    fn test_build_pk_bounds_query_all_dialects() {
        assert_eq!(
            MSSQL_DIALECT
                .build_pk_bounds_query("dbo", "Orders", "OrderId", None)
                .unwrap(),
            "SELECT MIN([OrderId]) AS min_pk, MAX([OrderId]) AS max_pk FROM [dbo].[Orders]"
        );
        assert_eq!(
            POSTGRES_DIALECT
                .build_pk_bounds_query(
                    "public",
                    "orders",
                    "order_id",
                    Some("WHERE status = 'open'")
                )
                .unwrap(),
            "SELECT MIN(\"order_id\") AS min_pk, MAX(\"order_id\") AS max_pk FROM \"public\".\"orders\" WHERE status = 'open'"
        );
        assert_eq!(
            MYSQL_DIALECT
                .build_pk_bounds_query("shop", "orders", "id", None)
                .unwrap(),
            "SELECT MIN(`id`) AS min_pk, MAX(`id`) AS max_pk FROM `shop`.`orders`"
        );
        assert_eq!(
            SQLITE_DIALECT
                .build_pk_bounds_query("main", "orders", "id", None)
                .unwrap(),
            "SELECT MIN(\"id\") AS min_pk, MAX(\"id\") AS max_pk FROM \"main\".\"orders\""
        );
    }

    #[test]
    fn test_build_pk_range_query_combines_filter_safely() {
        assert_eq!(
            MSSQL_DIALECT
                .build_pk_range_query("dbo", "Orders", "OrderId", 1, 100, false, None)
                .unwrap(),
            "SELECT * FROM [dbo].[Orders] WHERE [OrderId] >= 1 AND [OrderId] < 100"
        );
        assert_eq!(
            MSSQL_DIALECT
                .build_pk_range_query(
                    "dbo",
                    "Orders",
                    "OrderId",
                    100,
                    200,
                    true,
                    Some("WHERE [Status] = 'A' OR [Status] = 'B'")
                )
                .unwrap(),
            "SELECT * FROM [dbo].[Orders] WHERE ([Status] = 'A' OR [Status] = 'B') AND ([OrderId] >= 100 AND [OrderId] <= 200)"
        );
    }

    #[test]
    fn test_default_dialect_does_not_support_ctid_partitioning() {
        assert!(!MSSQL_DIALECT.supports_ctid_partitioning());
        assert_eq!(
            MSSQL_DIALECT
                .build_ctid_page_count_query("dbo", "Orders")
                .unwrap(),
            None
        );
        assert!(
            MSSQL_DIALECT
                .build_ctid_range_query("dbo", "Orders", 0, Some(10), None)
                .is_err()
        );
    }

    #[test]
    fn test_default_dialect_does_not_support_rowid_partitioning() {
        assert!(!MSSQL_DIALECT.supports_rowid_partitioning());
        assert_eq!(
            MSSQL_DIALECT
                .build_rowid_extents_query("dbo", "Orders")
                .unwrap(),
            None
        );
        let bound = RowidBound {
            data_object_id: 100,
            relative_fno: 1,
            block_id: 10,
        };
        assert!(
            MSSQL_DIALECT
                .build_rowid_range_query("dbo", "Orders", bound, None, None)
                .is_err()
        );
    }
}
