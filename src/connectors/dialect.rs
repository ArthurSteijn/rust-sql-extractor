use crate::extraction_advisor::WatermarkType;
use anyhow::Result;

/// Database-specific SQL dialect abstraction for identifier quoting,
/// literal escaping, and strategy query generation.
pub trait SqlDialect: Send + Sync {
    /// Human-readable dialect name (e.g. `"mssql"`).
    fn name(&self) -> &'static str;

    /// Safely quote a single SQL identifier segment (schema, table, or column).
    fn quote_identifier(&self, segment: &str) -> Result<String>;

    /// Safely quote a qualified table identifier (`schema.table` or `table`).
    fn quote_table(&self, schema: &str, table: &str) -> Result<String>;

    /// Escape a string literal (returns `'...'` including surrounding single quotes).
    fn escape_string_literal(&self, value: &str) -> Result<String>;

    /// Format a boolean literal for this SQL dialect (e.g. `"1"`/`"0"` for T-SQL).
    fn format_bool_literal(&self, value: bool) -> &'static str;

    /// Format and validate a persisted watermark value as a safe SQL literal.
    fn format_watermark_literal(
        &self,
        watermark_type: &WatermarkType,
        last_value: &serde_json::Value,
    ) -> Result<String>;

    /// Build a `SELECT * FROM <table> [WHERE ...]` query.
    fn build_select_all_query(
        &self,
        schema: &str,
        table: &str,
        where_clause: Option<&str>,
    ) -> Result<String>;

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
}
