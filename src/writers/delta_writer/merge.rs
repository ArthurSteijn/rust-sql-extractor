use crate::types::{CellValue, ExtractedBatch, ExtractionState, TypedRow};
use anyhow::Result;
use async_trait::async_trait;
use deltalake::DeltaTable;
use deltalake::arrow::datatypes::{Field, Schema};
use deltalake::datafusion::common::{Column, ScalarValue};
use deltalake::datafusion::logical_expr::Expr;
use deltalake::datafusion::prelude::lit;
use deltalake::kernel::{Action, StructField};
use deltalake::protocol::SaveMode;
use deltalake::writer::{DeltaWriter as DeltaWriterTrait, RecordBatchWriter, WriteMode};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::debug;

use super::checkpoint::commit_actions_with_state;
use super::hash_diff::{
    ExistingHashEntry, HashDiffMetrics, build_row_pk_key, load_existing_hashes,
};
use super::open_or_create_delta_table;
use super::schema::{
    DECIMAL_PRECISION, DECIMAL_SCALE, align_arrow_schema_with_delta, decimal_to_i128_scaled,
    infer_schema, rows_to_record_batch, to_delta_type,
};

/// Build a case-preserving DataFusion column reference expression.
///
/// `datafusion::prelude::col(name)` normalizes unquoted SQL identifiers to
/// lowercase, which breaks Delta tables with mixed-case columns such as `CustomerID`.
fn exact_col(name: &str) -> Expr {
    Expr::Column(Column::new_unqualified(name))
}

/// Convert a [`CellValue`] to a DataFusion `Expr` literal.
pub(crate) fn cell_value_to_expr(v: &CellValue) -> Expr {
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

pub(crate) fn cell_dedup_key(val: &CellValue) -> String {
    match val {
        CellValue::Null => "N".to_string(),
        CellValue::Bool(b) => format!("B:{b}"),
        CellValue::Int64(n) => format!("I:{n}"),
        CellValue::Float64(f) => format!("F:{f}"),
        CellValue::Decimal(d) => format!("D:{}", d.normalize()),
        CellValue::Str(s) => format!("S:{s}"),
        CellValue::Bytes(b) => format!("X:{}", hex::encode(b)),
    }
}

/// Build a primary-key matching predicate from pre-extracted PK value tuples.
pub(crate) fn build_pk_values_predicate(
    primary_keys: &[String],
    pk_tuples: &[Vec<CellValue>],
) -> Option<Expr> {
    if primary_keys.is_empty() || pk_tuples.is_empty() {
        return None;
    }

    if primary_keys.len() == 1 {
        let pk = &primary_keys[0];
        let mut lit_values = Vec::new();
        let mut seen = HashSet::new();
        for tuple in pk_tuples {
            if let Some(val) = tuple.first()
                && !val.is_null()
                && seen.insert(cell_dedup_key(val))
            {
                lit_values.push(cell_value_to_expr(val));
            }
        }
        if lit_values.is_empty() {
            return None;
        }
        return Some(exact_col(pk).in_list(lit_values, false));
    }

    let mut row_predicates = Vec::new();
    let mut seen_tuples = HashSet::new();
    for tuple in pk_tuples {
        if tuple.len() != primary_keys.len() || tuple.iter().any(CellValue::is_null) {
            continue;
        }
        let mut tuple_key = String::new();
        let mut pk_matches = Vec::with_capacity(primary_keys.len());
        for (pk, val) in primary_keys.iter().zip(tuple.iter()) {
            tuple_key.push_str(pk);
            tuple_key.push('=');
            tuple_key.push_str(&cell_dedup_key(val));
            tuple_key.push('\x1f');
            pk_matches.push(exact_col(pk).eq(cell_value_to_expr(val)));
        }
        if seen_tuples.insert(tuple_key)
            && let Some(row_predicate) = pk_matches.into_iter().reduce(|acc, e| acc.and(e))
        {
            row_predicates.push(row_predicate);
        }
    }

    combine_with_or(row_predicates)
}

/// Build an exact primary key matching predicate for a set of rows.
/// For single primary keys: `exact_col(pk).in_list(...)`.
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
        return Some(exact_col(pk).in_list(lit_values, false));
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
                pk_matches.push(exact_col(pk).eq(cell_value_to_expr(val)));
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

enum HashMergeState {
    Baseline {
        writer: Box<tokio::sync::Mutex<RecordBatchWriter>>,
        target_fields: Vec<Field>,
    },
    Incremental {
        existing_hashes: HashMap<String, ExistingHashEntry>,
        seen_keys: HashSet<String>,
        pending_rows: Vec<TypedRow>,
        pending_update_pks: Vec<Vec<CellValue>>,
        target_fields: Vec<Field>,
        metrics: HashDiffMetrics,
    },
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
    target_file_size: Option<u64>,
    parquet_compression: crate::writers::ParquetCompression,
    track_deletes: bool,
    hash_merge_state: Option<HashMergeState>,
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
            target_file_size: None,
            parquet_compression: crate::writers::ParquetCompression::default(),
            track_deletes: false,
            hash_merge_state: None,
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
            target_file_size: None,
            parquet_compression: crate::writers::ParquetCompression::default(),
            track_deletes: false,
            hash_merge_state: None,
        }
    }

    /// Configure target Parquet file size in bytes (`None` or `Some(0)` disables rotation).
    pub fn with_target_file_size(mut self, bytes: Option<u64>) -> Self {
        self.target_file_size = bytes.filter(|&b| b > 0);
        self
    }

    /// Configure Parquet column compression codec (defaults to ZSTD level 3).
    pub fn with_parquet_compression(
        mut self,
        compression: crate::writers::ParquetCompression,
    ) -> Self {
        self.parquet_compression = compression;
        self
    }

    /// Enable deleting rows from the Delta table that were removed at the source during hash-diff merge.
    pub fn with_track_deletes(mut self, track_deletes: bool) -> Self {
        self.track_deletes = track_deletes;
        self
    }

    fn build_record_batch_writer(
        table: &DeltaTable,
        target_file_size: Option<u64>,
        parquet_compression: crate::writers::ParquetCompression,
    ) -> Result<RecordBatchWriter> {
        let writer_props = parquet_compression.to_writer_properties()?;
        let mut writer = RecordBatchWriter::for_table(table)?.with_writer_properties(writer_props);
        if let Some(size) = target_file_size.filter(|&b| b > 0) {
            writer = writer.with_target_file_size(size);
        }
        Ok(writer)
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
            table = Self::apply_upserts_static(
                &self.primary_keys,
                table,
                &updates,
                &target_fields,
                self.target_file_size,
                self.parquet_compression,
            )
            .await?;
        }
        if !inserts.is_empty() {
            table = Self::apply_inserts_static(
                table,
                &inserts,
                &target_fields,
                self.target_file_size,
                self.parquet_compression,
            )
            .await?;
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
        target_file_size: Option<u64>,
        parquet_compression: crate::writers::ParquetCompression,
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
                return Self::apply_inserts_static(
                    table,
                    rows,
                    fields,
                    target_file_size,
                    parquet_compression,
                )
                .await;
            }
        }

        let schema = Arc::new(Schema::new(fields.to_vec()));
        let batch = rows_to_record_batch(rows, schema)?;
        let mut writer =
            Self::build_record_batch_writer(&table, target_file_size, parquet_compression)?;
        writer.write(batch).await?;
        writer.flush_and_commit(&mut table).await?;

        debug!("Applied {} upserts (1 delete + 1 insert)", rows.len());
        Ok(table)
    }

    async fn apply_inserts_static(
        mut table: DeltaTable,
        rows: &[TypedRow],
        fields: &[Field],
        target_file_size: Option<u64>,
        parquet_compression: crate::writers::ParquetCompression,
    ) -> Result<DeltaTable> {
        if rows.is_empty() {
            return Ok(table);
        }

        let schema = Arc::new(Schema::new(fields.to_vec()));
        let batch = rows_to_record_batch(rows, schema)?;
        let mut writer =
            Self::build_record_batch_writer(&table, target_file_size, parquet_compression)?;
        writer.write(batch).await?;
        writer.flush_and_commit(&mut table).await?;

        debug!("Applied {} inserts", rows.len());
        Ok(table)
    }

    pub async fn apply_hash_based_upserts(
        primary_keys: &[String],
        table: DeltaTable,
        rows: &[TypedRow],
        fields: &[Field],
    ) -> Result<DeltaTable> {
        Self::apply_hash_based_upserts_with_file_size(primary_keys, table, rows, fields, None).await
    }

    pub(crate) async fn apply_hash_based_upserts_with_file_size(
        primary_keys: &[String],
        mut table: DeltaTable,
        rows: &[TypedRow],
        fields: &[Field],
        target_file_size: Option<u64>,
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
        let mut writer = Self::build_record_batch_writer(
            &table,
            target_file_size,
            crate::writers::ParquetCompression::default(),
        )?;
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

    /// Write batch using incremental hash-diff merge (skips unchanged rows; commits once in `finish()`).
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

        if self.hash_merge_state.is_none() {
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

            let existing_table =
                super::try_open_existing_table(&self.output_dir, &self.storage_options).await?;

            let existing_hashes = if let Some(ref existing) = existing_table {
                load_existing_hashes(existing, &self.primary_keys).await?
            } else {
                None
            };

            if let Some(hashes) = existing_hashes {
                let table = existing_table.expect("existing_table is Some when hashes is Some");
                let aligned_fields =
                    align_arrow_schema_with_delta(&raw_target_fields, &table.snapshot()?.schema());
                let mut merged_fields = aligned_fields.clone();
                for f in fields {
                    if !merged_fields.iter().any(|tf| tf.name() == f.name()) {
                        merged_fields.push(f);
                    }
                }
                self.cached_schema = Some(Arc::new(Schema::new(merged_fields)));
                self.table = Some(table);
                self.first_batch_written = true;
                self.hash_merge_state = Some(HashMergeState::Incremental {
                    existing_hashes: hashes,
                    seen_keys: HashSet::new(),
                    pending_rows: Vec::new(),
                    pending_update_pks: Vec::new(),
                    target_fields: aligned_fields,
                    metrics: HashDiffMetrics::default(),
                });
            } else {
                let target_fields = self
                    .ensure_table_initialized(&raw_target_fields, true)
                    .await?;
                let mut merged_fields = target_fields.clone();
                for f in fields {
                    if !merged_fields.iter().any(|tf| tf.name() == f.name()) {
                        merged_fields.push(f);
                    }
                }
                self.cached_schema = Some(Arc::new(Schema::new(merged_fields)));
                self.first_batch_written = true;
                let table = self
                    .table
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Delta table not initialized"))?;
                let writer = Self::build_record_batch_writer(
                    table,
                    self.target_file_size,
                    self.parquet_compression,
                )?;
                self.hash_merge_state = Some(HashMergeState::Baseline {
                    writer: Box::new(tokio::sync::Mutex::new(writer)),
                    target_fields,
                });
            }
        }

        match self.hash_merge_state.as_mut() {
            Some(HashMergeState::Baseline {
                writer,
                target_fields,
            }) => {
                let schema = Arc::new(Schema::new(target_fields.clone()));
                let rb = rows_to_record_batch(&batch.rows, schema)?;
                let mut guard = writer.lock().await;
                guard.write_with_mode(rb, WriteMode::MergeSchema).await?;
            }
            Some(HashMergeState::Incremental {
                existing_hashes,
                seen_keys,
                pending_rows,
                pending_update_pks,
                metrics,
                ..
            }) => {
                for row in &batch.rows {
                    let Some(new_hash) = row.get("_hash").and_then(|v| v.as_str()) else {
                        pending_rows.push(row.clone());
                        metrics.inserted += 1;
                        continue;
                    };
                    let Some((pk_key, pk_vals)) = build_row_pk_key(&self.primary_keys, row) else {
                        pending_rows.push(row.clone());
                        metrics.inserted += 1;
                        continue;
                    };

                    if self.track_deletes {
                        seen_keys.insert(pk_key.clone());
                    }

                    match existing_hashes.get(&pk_key) {
                        Some(entry) if entry.hash == new_hash => {
                            metrics.unchanged += 1;
                        }
                        Some(_) => {
                            metrics.updated += 1;
                            pending_update_pks.push(pk_vals);
                            pending_rows.push(row.clone());
                        }
                        None => {
                            metrics.inserted += 1;
                            pending_rows.push(row.clone());
                        }
                    }
                }
            }
            None => unreachable!("hash_merge_state initialized above"),
        }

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
        let pending_state = self.pending_state.take();

        if let Some(hash_state) = self.hash_merge_state.take() {
            let mut table = self
                .table
                .take()
                .ok_or_else(|| anyhow::anyhow!("Delta table not initialized"))?;

            match hash_state {
                HashMergeState::Baseline { writer, .. } => {
                    let mut guard = writer.into_inner();
                    let adds: Vec<Action> =
                        guard.flush().await?.into_iter().map(Action::Add).collect();
                    commit_actions_with_state(&mut table, adds, pending_state).await?;
                    self.table = Some(table);
                    return Ok(());
                }
                HashMergeState::Incremental {
                    existing_hashes,
                    seen_keys,
                    pending_rows,
                    mut pending_update_pks,
                    target_fields,
                    mut metrics,
                } => {
                    if self.track_deletes {
                        for (k, entry) in &existing_hashes {
                            if !seen_keys.contains(k) {
                                metrics.deleted += 1;
                                pending_update_pks.push(entry.pk_values.clone());
                            }
                        }
                    }

                    tracing::info!(
                        "Hash-diff summary: {} unchanged, {} inserted, {} updated, {} deleted",
                        metrics.unchanged,
                        metrics.inserted,
                        metrics.updated,
                        metrics.deleted
                    );

                    if let Some(pred) =
                        build_pk_values_predicate(&self.primary_keys, &pending_update_pks)
                    {
                        let (new_table, _del_metrics) = table.delete().with_predicate(pred).await?;
                        table = new_table;
                    }

                    let adds: Vec<Action> = if pending_rows.is_empty() {
                        Vec::new()
                    } else {
                        let schema = Arc::new(Schema::new(target_fields));
                        let rb = rows_to_record_batch(&pending_rows, schema)?;
                        let mut writer = Self::build_record_batch_writer(
                            &table,
                            self.target_file_size,
                            self.parquet_compression,
                        )?;
                        writer.write_with_mode(rb, WriteMode::MergeSchema).await?;
                        writer.flush().await?.into_iter().map(Action::Add).collect()
                    };

                    if !adds.is_empty() || pending_state.is_some() {
                        commit_actions_with_state(&mut table, adds, pending_state).await?;
                    }
                    self.table = Some(table);
                    return Ok(());
                }
            }
        }

        if let Some(state) = pending_state {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ExtractionMetadata;
    use crate::writers::Writer;
    use chrono::Utc;
    use deltalake::arrow::util::display::array_value_to_string;
    use deltalake::datafusion::prelude::SessionContext;
    use serde_json::json;

    #[test]
    fn test_pk_predicates_preserve_mixed_case_identifiers() {
        let pks = vec!["CustomerID".to_string()];
        let expr = build_pk_values_predicate(&pks, &[vec![CellValue::Int64(42)]]).unwrap();
        match expr {
            Expr::InList(in_list) => match in_list.expr.as_ref() {
                Expr::Column(c) => assert_eq!(c.name, "CustomerID"),
                other => panic!("Expected Column expr, got {other:?}"),
            },
            other => panic!("Expected InList expr, got {other:?}"),
        }

        let composite_pks = vec!["CustomerID".to_string(), "TenantCode".to_string()];
        let row = TypedRow::from_json_value(json!({"CustomerID": 7, "TenantCode": "EU"})).unwrap();
        let tuple_expr = build_pk_tuple_predicate(&composite_pks, &[row]).unwrap();
        let rendered = format!("{tuple_expr}");
        assert!(rendered.contains("CustomerID"));
        assert!(rendered.contains("TenantCode"));
    }

    #[tokio::test]
    async fn test_hash_diff_merge_preserves_mixed_case_pk_on_incremental_delete() -> Result<()> {
        let out_dir = std::env::temp_dir().join(format!(
            "merge_mixed_case_pk_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));
        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        tokio::fs::create_dir_all(&out_dir).await?;
        let out_str = out_dir.to_string_lossy().to_string();

        let meta = |n: usize| ExtractionMetadata {
            source: "test".to_string(),
            started_at: Utc::now(),
            finished_at: None,
            batch_id: format!("b{n}"),
        };

        // Run 1: baseline with CustomerID = 1, 2
        let batch1 = ExtractedBatch::with_strategy(
            "SalesLT.Customer",
            vec![
                TypedRow::from_json_value(
                    json!({"CustomerID": 1, "Email": "a@example.com", "_hash": "h1"}),
                )?,
                TypedRow::from_json_value(
                    json!({"CustomerID": 2, "Email": "b@example.com", "_hash": "h2"}),
                )?,
            ],
            meta(2),
            "FullExtract",
        );
        let mut w1 = MergeDeltaWriter::new(&out_str, vec!["CustomerID".to_string()], "_dummy_op");
        w1.write_batch_with_hash_merge(&batch1).await?;
        w1.finish().await?;

        // Run 2: CustomerID 1 unchanged, 2 updated, 3 inserted
        let batch2 = ExtractedBatch::with_strategy(
            "SalesLT.Customer",
            vec![
                TypedRow::from_json_value(
                    json!({"CustomerID": 1, "Email": "a@example.com", "_hash": "h1"}),
                )?,
                TypedRow::from_json_value(
                    json!({"CustomerID": 2, "Email": "b2@example.com", "_hash": "h2_v2"}),
                )?,
                TypedRow::from_json_value(
                    json!({"CustomerID": 3, "Email": "c@example.com", "_hash": "h3"}),
                )?,
            ],
            meta(3),
            "FullExtract",
        );
        let mut w2 = MergeDeltaWriter::new(&out_str, vec!["CustomerID".to_string()], "_dummy_op");
        w2.write_batch_with_hash_merge(&batch2).await?;
        w2.finish().await?;

        let table = DeltaTable::try_from_url(super::super::path_to_url(&out_str)?).await?;
        let ctx = SessionContext::new();
        table.update_datafusion_session(&ctx.state())?;
        ctx.register_table("t", table.table_provider().await?)?;
        let batches = ctx
            .sql("SELECT \"CustomerID\", \"Email\" FROM t ORDER BY \"CustomerID\"")
            .await?
            .collect()
            .await?;

        let mut emails = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows() {
                emails.push(array_value_to_string(b.column(1).as_ref(), r)?);
            }
        }
        assert_eq!(
            emails,
            vec!["a@example.com", "b2@example.com", "c@example.com"]
        );

        let _ = tokio::fs::remove_dir_all(&out_dir).await;
        Ok(())
    }
}
