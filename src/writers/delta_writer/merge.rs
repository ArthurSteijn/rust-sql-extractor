use crate::types::{CellValue, ExtractedBatch, ExtractionState, TypedRow};
use anyhow::Result;
use async_trait::async_trait;
use deltalake::DeltaTable;
use deltalake::arrow::datatypes::{Field, Schema};
use deltalake::datafusion::common::ScalarValue;
use deltalake::datafusion::logical_expr::Expr;
use deltalake::datafusion::prelude::{col, lit};
use deltalake::kernel::StructField;
use deltalake::protocol::SaveMode;
use deltalake::writer::{DeltaWriter as DeltaWriterTrait, RecordBatchWriter, WriteMode};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

use super::checkpoint::commit_actions_with_state;
use super::open_or_create_delta_table;
use super::schema::{
    DECIMAL_PRECISION, DECIMAL_SCALE, align_arrow_schema_with_delta, decimal_to_i128_scaled,
    infer_schema, rows_to_record_batch, to_delta_type,
};

/// Convert a [`CellValue`] to a DataFusion `Expr` literal.
fn cell_value_to_expr(v: &CellValue) -> Expr {
    match v {
        CellValue::Int64(i) => lit(*i),
        CellValue::Float64(f) => lit(*f),
        CellValue::Bool(b) => lit(*b),
        CellValue::Decimal(d) => match decimal_to_i128_scaled(*d) {
            Ok(scaled) => Expr::Literal(
                ScalarValue::Decimal128(Some(scaled), DECIMAL_PRECISION, DECIMAL_SCALE),
                None,
            ),
            Err(_) => lit(d.to_string()),
        },
        CellValue::Bytes(b) => lit(b.as_slice()),
        CellValue::Str(s) => lit(s.as_str()),
        CellValue::Null => Expr::Literal(ScalarValue::Null, None),
    }
}

/// Combine a list of expressions with OR using a balanced binary tree to avoid stack overflow.
fn combine_with_or(mut exprs: Vec<Expr>) -> Option<Expr> {
    if exprs.is_empty() {
        return None;
    }
    while exprs.len() > 1 {
        let mut next = Vec::with_capacity(exprs.len().div_ceil(2));
        {
            let mut drain = exprs.drain(..);
            while let Some(first) = drain.next() {
                if let Some(second) = drain.next() {
                    next.push(first.or(second));
                } else {
                    next.push(first);
                }
            }
        }
        exprs = next;
    }
    exprs.pop()
}

fn cell_dedup_key(val: &CellValue) -> String {
    match val {
        CellValue::Null => "N".to_string(),
        CellValue::Bool(b) => format!("B:{b}"),
        CellValue::Int64(n) => format!("I:{n}"),
        CellValue::Float64(f) => format!("F:{f}"),
        CellValue::Decimal(d) => format!("D:{d}"),
        CellValue::Str(s) => format!("S:{s}"),
        CellValue::Bytes(b) => format!("X:{}", hex::encode(b)),
    }
}

/// Build an exact primary key matching predicate for a set of rows.
/// For single primary keys: `col(pk).in_list(...)`.
/// For composite primary keys: `(pk1 = v1 AND pk2 = w1) OR (pk1 = v2 AND pk2 = w2) ...`
pub fn build_pk_tuple_predicate(primary_keys: &[String], rows: &[TypedRow]) -> Option<Expr> {
    if primary_keys.is_empty() || rows.is_empty() {
        return None;
    }

    if primary_keys.len() == 1 {
        let pk = &primary_keys[0];
        let mut lit_values = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for row in rows {
            if let Some(val) = row.get(pk)
                && !val.is_null()
                && seen.insert(cell_dedup_key(val))
            {
                lit_values.push(cell_value_to_expr(val));
            }
        }
        if lit_values.is_empty() {
            return None;
        }
        return Some(col(pk).in_list(lit_values, false));
    }

    let mut row_predicates = Vec::new();
    let mut seen_tuples = std::collections::HashSet::new();

    for row in rows {
        let mut tuple_key = String::new();
        let mut pk_matches = Vec::with_capacity(primary_keys.len());
        let mut missing_pk = false;

        for pk in primary_keys {
            if let Some(val) = row.get(pk)
                && !val.is_null()
            {
                tuple_key.push_str(pk);
                tuple_key.push('=');
                tuple_key.push_str(&cell_dedup_key(val));
                tuple_key.push('\x1f');
                pk_matches.push(col(pk).eq(cell_value_to_expr(val)));
            } else {
                missing_pk = true;
                break;
            }
        }

        if !missing_pk && !pk_matches.is_empty() && seen_tuples.insert(tuple_key) {
            let row_predicate = pk_matches
                .into_iter()
                .reduce(|acc, expr| acc.and(expr))
                .expect("pk_matches is non-empty");
            row_predicates.push(row_predicate);
        }
    }

    combine_with_or(row_predicates)
}

/// Operation type for CDC/CT merge operations
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ChangeOperation {
    Insert,
    Update,
    Delete,
}

/// Merge-capable Delta writer for CDC/Change Tracking and hash-based upserts.
pub struct MergeDeltaWriter {
    output_dir: String,
    primary_keys: Vec<String>,
    operation_column: String,
    storage_options: HashMap<String, String>,
    table: Option<DeltaTable>,
    first_batch_written: bool,
    cached_schema: Option<Arc<Schema>>,
    pending_state: Option<ExtractionState>,
}

impl MergeDeltaWriter {
    /// Create a new merge writer.
    pub fn new(path: impl Into<String>, primary_keys: Vec<String>, operation_column: &str) -> Self {
        Self {
            output_dir: path.into(),
            primary_keys,
            operation_column: operation_column.to_string(),
            storage_options: HashMap::new(),
            table: None,
            first_batch_written: false,
            cached_schema: None,
            pending_state: None,
        }
    }

    /// Create a merge writer with cloud storage credentials (e.g. OneLake bearer token).
    pub fn new_with_storage_options(
        path: impl Into<String>,
        primary_keys: Vec<String>,
        operation_column: &str,
        storage_options: HashMap<String, String>,
    ) -> Self {
        Self {
            output_dir: path.into(),
            primary_keys,
            operation_column: operation_column.to_string(),
            storage_options,
            table: None,
            first_batch_written: false,
            cached_schema: None,
            pending_state: None,
        }
    }

    fn parse_cdc_operation(value: &CellValue) -> Option<ChangeOperation> {
        match value.as_i64()? {
            1 => Some(ChangeOperation::Delete),
            2 => Some(ChangeOperation::Insert),
            3 | 4 => Some(ChangeOperation::Update),
            _ => None,
        }
    }

    fn parse_ct_operation(value: &CellValue) -> Option<ChangeOperation> {
        match value.as_str()? {
            "I" => Some(ChangeOperation::Insert),
            "U" => Some(ChangeOperation::Update),
            "D" => Some(ChangeOperation::Delete),
            _ => None,
        }
    }

    fn parse_operation(&self, row: &TypedRow) -> Option<ChangeOperation> {
        let op_value = row.get(&self.operation_column)?;

        if self.operation_column == "__$operation" {
            Self::parse_cdc_operation(op_value)
        } else {
            Self::parse_ct_operation(op_value)
        }
    }

    fn separate_by_operation(
        &self,
        batch: &ExtractedBatch,
    ) -> (Vec<TypedRow>, Vec<TypedRow>, Vec<TypedRow>) {
        let mut inserts = Vec::new();
        let mut updates = Vec::new();
        let mut deletes = Vec::new();

        for row in &batch.rows {
            match self.parse_operation(row) {
                Some(ChangeOperation::Insert) => inserts.push(row.clone()),
                Some(ChangeOperation::Update) => updates.push(row.clone()),
                Some(ChangeOperation::Delete) => deletes.push(row.clone()),
                None => {
                    if !self.primary_keys.is_empty() && self.operation_column == "_dummy_op" {
                        updates.push(row.clone());
                    } else {
                        inserts.push(row.clone());
                    }
                }
            }
        }

        (inserts, updates, deletes)
    }

    async fn ensure_table_initialized(
        &mut self,
        target_fields: &[Field],
        is_full_extract: bool,
    ) -> Result<Vec<Field>> {
        if self.table.is_none() {
            let delta_fields: Vec<StructField> = target_fields
                .iter()
                .map(|f| {
                    StructField::new(
                        f.name().clone(),
                        to_delta_type(f.data_type()),
                        f.is_nullable(),
                    )
                })
                .collect();
            let save_mode = if is_full_extract {
                SaveMode::Overwrite
            } else {
                SaveMode::Ignore
            };
            let table = open_or_create_delta_table(
                &self.output_dir,
                &self.storage_options,
                &delta_fields,
                save_mode,
            )
            .await?;

            let aligned = if is_full_extract {
                target_fields.to_vec()
            } else {
                align_arrow_schema_with_delta(target_fields, &table.snapshot()?.schema())
            };
            self.table = Some(table);
            return Ok(aligned);
        }
        Ok(target_fields.to_vec())
    }

    /// Write batch with proper merge handling.
    pub async fn write_batch_merge(&mut self, batch: &ExtractedBatch) -> Result<()> {
        if batch.rows.is_empty() {
            debug!("skipping empty batch for Delta merge");
            return Ok(());
        }

        let is_full_extract = !self.first_batch_written
            && batch.extraction_strategy.as_deref() == Some("FullExtract");

        let fields = if let Some(ref schema) = self.cached_schema {
            schema.fields().iter().map(|f| f.as_ref().clone()).collect()
        } else {
            infer_schema(batch)?
        };

        let raw_target_fields: Vec<Field> = fields
            .iter()
            .filter(|f| f.name() != &self.operation_column && !f.name().starts_with("__$"))
            .cloned()
            .collect();

        let target_fields = self
            .ensure_table_initialized(&raw_target_fields, is_full_extract)
            .await?;

        if self.cached_schema.is_none() {
            let mut merged_fields = target_fields.clone();
            for f in fields {
                if !merged_fields.iter().any(|tf| tf.name() == f.name()) {
                    merged_fields.push(f);
                }
            }
            self.cached_schema = Some(Arc::new(Schema::new(merged_fields)));
        }

        if !self.first_batch_written {
            self.first_batch_written = true;
        }

        let (inserts, updates, deletes) = self.separate_by_operation(batch);

        let mut table = self
            .table
            .take()
            .ok_or_else(|| anyhow::anyhow!("Delta table not initialized"))?;

        if !deletes.is_empty() {
            table = Self::apply_deletes_static(&self.primary_keys, table, &deletes).await?;
        }
        if !updates.is_empty() {
            table = Self::apply_upserts_static(&self.primary_keys, table, &updates, &target_fields)
                .await?;
        }
        if !inserts.is_empty() {
            table = Self::apply_inserts_static(table, &inserts, &target_fields).await?;
        }

        self.table = Some(table);
        Ok(())
    }

    async fn apply_deletes_static(
        primary_keys: &[String],
        table: DeltaTable,
        rows: &[TypedRow],
    ) -> Result<DeltaTable> {
        if rows.is_empty() || primary_keys.is_empty() {
            return Ok(table);
        }

        let final_predicate = match build_pk_tuple_predicate(primary_keys, rows) {
            Some(pred) => pred,
            None => return Ok(table),
        };

        let (new_table, metrics) = table.delete().with_predicate(final_predicate).await?;
        debug!(
            "Applied {} deletes with tuple predicate (single operation)",
            metrics.num_deleted_rows.unwrap_or(0)
        );
        Ok(new_table)
    }

    async fn apply_upserts_static(
        primary_keys: &[String],
        mut table: DeltaTable,
        rows: &[TypedRow],
        fields: &[Field],
    ) -> Result<DeltaTable> {
        if rows.is_empty() {
            return Ok(table);
        }

        if let Some(final_predicate) = build_pk_tuple_predicate(primary_keys, rows) {
            let table_for_delete = table.clone();
            if let Ok((new_table, metrics)) = table_for_delete
                .delete()
                .with_predicate(final_predicate)
                .await
            {
                debug!(
                    "Upsert delete removed {} rows (tuple predicate operation)",
                    metrics.num_deleted_rows.unwrap_or(0)
                );
                table = new_table;
            } else {
                debug!("Upsert delete skipped (no matching rows or error)");
                return Self::apply_inserts_static(table, rows, fields).await;
            }
        }

        let schema = Arc::new(Schema::new(fields.to_vec()));
        let batch = rows_to_record_batch(rows, schema)?;
        let mut writer = RecordBatchWriter::for_table(&table)?;
        writer.write(batch).await?;
        writer.flush_and_commit(&mut table).await?;

        debug!("Applied {} upserts (1 delete + 1 insert)", rows.len());
        Ok(table)
    }

    async fn apply_inserts_static(
        mut table: DeltaTable,
        rows: &[TypedRow],
        fields: &[Field],
    ) -> Result<DeltaTable> {
        if rows.is_empty() {
            return Ok(table);
        }

        let schema = Arc::new(Schema::new(fields.to_vec()));
        let batch = rows_to_record_batch(rows, schema)?;
        let mut writer = RecordBatchWriter::for_table(&table)?;
        writer.write(batch).await?;
        writer.flush_and_commit(&mut table).await?;

        debug!("Applied {} inserts", rows.len());
        Ok(table)
    }

    pub async fn apply_hash_based_upserts(
        primary_keys: &[String],
        mut table: DeltaTable,
        rows: &[TypedRow],
        fields: &[Field],
    ) -> Result<DeltaTable> {
        if rows.is_empty() {
            return Ok(table);
        }

        if let Some(final_predicate) = build_pk_tuple_predicate(primary_keys, rows) {
            let table_for_delete = table.clone();
            if let Ok((new_table, metrics)) = table_for_delete
                .delete()
                .with_predicate(final_predicate)
                .await
            {
                debug!(
                    "Hash-based upsert delete removed {} rows (tuple predicate operation)",
                    metrics.num_deleted_rows.unwrap_or(0)
                );
                table = new_table;
            }
        }

        let schema = Arc::new(Schema::new(fields.to_vec()));
        let batch = rows_to_record_batch(rows, schema)?;
        let mut writer = RecordBatchWriter::for_table(&table)?;
        writer
            .write_with_mode(batch, WriteMode::MergeSchema)
            .await?;
        writer.flush_and_commit(&mut table).await?;

        debug!(
            "Applied {} hash-based upserts (1 delete + 1 insert)",
            rows.len()
        );
        Ok(table)
    }

    /// Write batch using hash-based merge (for Full extracts with hashing).
    pub async fn write_batch_with_hash_merge(&mut self, batch: &ExtractedBatch) -> Result<()> {
        if batch.rows.is_empty() {
            debug!("skipping empty batch for Delta hash merge");
            return Ok(());
        }

        let has_hash = batch
            .rows
            .first()
            .map(|r| r.get("_hash").is_some())
            .unwrap_or(false);

        if !has_hash || self.primary_keys.is_empty() {
            debug!("No _hash column or primary keys - falling back to regular write");
            return self.write_batch_merge(batch).await;
        }

        let is_full_extract = !self.first_batch_written
            && batch.extraction_strategy.as_deref() == Some("FullExtract");

        let fields = if let Some(ref schema) = self.cached_schema {
            schema.fields().iter().map(|f| f.as_ref().clone()).collect()
        } else {
            infer_schema(batch)?
        };

        let raw_target_fields: Vec<Field> = fields
            .iter()
            .filter(|f| !f.name().starts_with("__$") && f.name() != "SYS_CHANGE_OPERATION")
            .cloned()
            .collect();

        let target_fields = self
            .ensure_table_initialized(&raw_target_fields, is_full_extract)
            .await?;

        if self.cached_schema.is_none() {
            let mut merged_fields = target_fields.clone();
            for f in fields {
                if !merged_fields.iter().any(|tf| tf.name() == f.name()) {
                    merged_fields.push(f);
                }
            }
            self.cached_schema = Some(Arc::new(Schema::new(merged_fields)));
        }

        if !self.first_batch_written {
            self.first_batch_written = true;
        }

        let table = self
            .table
            .take()
            .ok_or_else(|| anyhow::anyhow!("Delta table not initialized"))?;
        let table =
            Self::apply_hash_based_upserts(&self.primary_keys, table, &batch.rows, &target_fields)
                .await?;
        self.table = Some(table);

        Ok(())
    }
}

#[async_trait]
impl crate::writers::Writer for MergeDeltaWriter {
    async fn write_batch(&mut self, batch: &ExtractedBatch) -> Result<()> {
        self.write_batch_merge(batch).await
    }

    async fn write_batch_with_hash_merge(&mut self, batch: &ExtractedBatch) -> Result<()> {
        self.write_batch_with_hash_merge(batch).await
    }

    fn set_commit_state(&mut self, state: ExtractionState) {
        self.pending_state = Some(state);
    }

    async fn finish(&mut self) -> Result<()> {
        debug!("finishing merge delta writer");
        if let Some(state) = self.pending_state.take() {
            if self.table.is_none()
                && let Some(existing) =
                    super::try_open_existing_table(&self.output_dir, &self.storage_options).await?
            {
                self.table = Some(existing);
            }
            if let Some(table) = self.table.as_mut()
                && table.version().is_some()
            {
                commit_actions_with_state(table, Vec::new(), Some(state)).await?;
            }
        }
        Ok(())
    }
}
