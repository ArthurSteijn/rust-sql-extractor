# Future Optimization Opportunities

This document tracks optional performance optimizations beyond the current implementation.

## ✅ Implemented Optimizations

- **Stack-safe IN & Balanced OR Predicates** ([`merge.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/src/writers/delta_writer/merge.rs)):
  - Single-column primary key deletes use DataFusion `col(pk).in_list(...)`.
  - Composite primary key deletes build exact tuple predicates combined into a balanced binary OR tree (`combine_with_or`), avoiding Cartesian-product false deletes and deep DataFusion recursion stack overflows without chunking into dozens of transactions.
- **Parallel Table Extraction**:
  - `DataExtractor` extracts multiple catalog tables concurrently up to `--concurrency` (default `4`, configurable `1..=64`) with reload-and-merge catalog checkpointing (`Catalog::checkpoint_extraction_state`).
- **Zero-JSON Arrow Streaming (ADBC & Native Tiberius)**:
  - Both `--connector adbc` and native `TiberiusConnector` (`--connector tiberius`, via `src/connectors/tiberius_arrow.rs` `RowBatchBuilder`) stream Apache Arrow `RecordBatch`es directly into `DeltaWriter` without intermediate `TypedRow`/`CellValue` allocations.
- **Intra-Table Parallel Range Partitioning (`--partitions`)**:
  - `DataExtractor::try_extract_full_partitioned` (`src/data_extractor/partitioning.rs`) splits large single-integer-PK tables across `N` (`1..=32`) contiguous PK ranges, streams them concurrently into parallel `RecordBatchWriter`s, and commits all `Add` actions atomically in one Delta transaction.
- **Configurable Delta Parquet File Rotation (`--target-file-size-mb`)**:
  - `DeltaWriter` and `MergeDeltaWriter` pass `.with_target_file_size(bytes)` to `deltalake::writer::RecordBatchWriter` so large extracts produce downstream-friendly multi-file Parquet outputs instead of a single multi-GB file.
- **True Incremental Hash-Diff Merge (`hash_diff.rs`)**:
  - `MergeDeltaWriter::write_batch_with_hash_merge` loads existing `(PK..., _hash)` values via DataFusion, skips unchanged rows (writing zero Parquet files on unchanged re-runs), and commits only inserted, updated, and (with `--track-deletes`) deleted rows in one commit cycle.

---

## 🔮 Future Candidates

### 1. Native Delta Lake `MERGE` API

**Current state:** Upserts (`MergeDeltaWriter`) perform 1 delete transaction + 1 insert/append transaction (2 transactions per batch), while CDC/CT deletes perform 1 transaction.

**Opportunity:** Consolidate upserts and deletes into a single atomic `DeltaTable::merge(...)` transaction via `deltalake` (`1.1+`) once the merge builder ergonomically supports streaming `RecordBatch` inputs and composite operations (`UPDATE`, `DELETE`, `INSERT`) cleanly across both local and Azure/OneLake backends.

**Expected benefit:** Reduces batch write latency by eliminating the extra Delta commit round-trip and adds single-transaction atomicity per batch.

### 2. Adaptive Batch Sizing

**Current state:** Batch size is configured statically via `--batch-size` (CLI default `1000`; library `ExtractionOptions::default()` `100000`).

**Opportunity:** Dynamically size batches based on estimated row byte width (`columns.len()`, wide `NVARCHAR(MAX)` / `VARBINARY` columns) and memory budget so wide tables never pressure RAM while narrow tables maximize throughput.

### 3. Incremental Schema Evolution Tracking

**Current state:** `catalog.refresh()` inspects all base tables during full catalog discovery.

**Opportunity:** Track database DDL / object modification timestamps (`sys.objects.modify_date`) so unchanged tables are skipped during incremental catalog refreshes on databases with thousands of tables.
