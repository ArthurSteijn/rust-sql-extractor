# Test Documentation

This document describes the unit and integration test suites in **rust-sql-extractor**.

---

## Integration Test Suites Overview

| File | Feature Flag | Tests | Description |
|------|--------------|-------|-------------|
| [`integration_metadata.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_metadata.rs) | `mssql`, `delta` | 5 | Metadata extraction, enhanced schema discovery, and `ExtractionAdvisor` |
| [`integration_extraction.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_extraction.rs) | `mssql`, `delta` | 8 | Writer formats, Delta extraction, row hashing, catalog workflow, CDC merge & force-full |
| [`integration_mssql.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_mssql.rs) | `mssql` *(+ OneLake env tests)* | 7 | Connectivity smoke tests, Arrow stream parity, schema diagnostics, all-datatypes matrix, and optional OneLake extraction tests |
| [`integration_postgres.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_postgres.rs) | `postgres`, `delta` | 7 | PostgreSQL metadata, advisor/catalog, rich types, watermark/filter/hash, binary `COPY` Arrow & `ctid` Delta E2E, infinite dates, all-datatypes parity matrix |
| [`integration_mysql.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_mysql.rs) | `mysql`, `delta` | 5 | MySQL / MariaDB metadata, advisor/catalog, rich types, watermark/filter/hash, all-datatypes matrix & Delta E2E |
| [`integration_sqlite.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_sqlite.rs) | `sqlite`, `delta` | 7 | Self-contained SQLite metadata, advisor/catalog, rich types, partitioning, hash-diff merge, storage-class edge cases & mixed affinity Delta E2E |
| [`integration_oracle.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_oracle.rs) | `oracle`, `delta` | 5 | Pure-Rust Oracle Thin metadata, types/Arrow 59 stream, advisor/watermark/Delta/writers, `ROWID` & `NUMBER(p,0)` PK partitioning, all-datatypes parity matrix |
| [`integration_adbc.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_adbc.rs) | `adbc`, `delta` | 2 | Live Arrow ADBC extraction (`mssql` and `postgresql` `ctid`) to Delta Lake |

In addition, **unit tests** run without external database dependencies across `src/lib.rs` (194 tests) and `src/bin/sql-extractor` (47 tests) — **241 tests total**.

---

## Metadata Tests (`integration_metadata.rs`)

- **`test_metadata_extraction`** — Extracts database-level and column metadata (including primary keys) to JSON Lines.
- **`test_table_metadata_extraction`** — Extracts table names/types (`TABLE_SCHEMA`, `TABLE_NAME`, `TABLE_TYPE`) cleanly without column rows.
- **`test_format_switching`** — Verifies `WriterFormat` output across **JSON Lines** and **CSV**.
- **`test_enhanced_schema_discovery`** — Verifies discovery of primary keys, foreign keys, indexes, CDC status, and Change Tracking status.
- **`test_extraction_advisor`** — Validates `ExtractionAdvisor` recommendations across database tables (`Cdc`, `ChangeTracking`, `Watermark`, `FullExtract`).

---

## Data Extraction Tests (`integration_extraction.rs`)

- **`test_extract_to_writers`** — Validates streaming extraction to CSV and JSON Lines files.
- **`test_extract_to_delta`** — End-to-end Delta Lake table creation (`_delta_log/` + Parquet output).
- **`test_data_extraction`** — Extracts `SalesLT.Address` via `DataExtractor`, validating Delta output and persisted `ExtractionState` inside `_delta_log`.
- **`test_hash_extract_via_lib`** & **`test_hash_extract_via_cli`** — Verifies `_row_hash` SHA-256 hashing and incremental upsert merging via both the Rust library and `sql-extractor` CLI.
- **`test_catalog_workflow`** — Tests `Catalog::refresh()` -> `Catalog::save()`, user overrides (disabling a table), and catalog-driven extraction.
- **`test_cdc_merge_extraction`** — Discovers CDC-enabled tables and verifies incremental upsert/delete merges with `track_deletes: true`.
- **`test_force_full_cdc_extraction`** — Tests `force_full: true` baseline extraction on a CDC-enabled table and captures the resulting `0x...` LSN cursor.

---

## MSSQL & OneLake Tests (`integration_mssql.rs`)

- **`mssql_smoke_connect`** — Establishes a Tiberius TCP/TLS connection and runs `SELECT 1 as n`.
- **`mssql_discover_and_extract`** — Discovers `SalesOrderHeader` schema and extracts typed batches.
- **`test_schema_diagnostic`** — Diagnostic check for schema/table listing queries.
- **`test_customer_extract_to_onelake`** & **`test_address_extract_to_onelake`** — Live Microsoft Fabric OneLake writes (require OneLake / Azure env vars).
- **`mssql_arrow_stream_matches_typed_rows`** — Verifies Tiberius direct Arrow `RecordBatch` streaming matches `query_batches` row counts and values.
- **`test_mssql_all_datatypes_arrow_row_parity_and_delta_e2e`** — Creates a temporary `dbo.AllTypesMatrixTest` covering integers, bit, floats, decimal/numeric, money/smallmoney, char/nchar/varchar/nvarchar/xml, binary/varbinary, guid, date/time/smalldatetime/datetime/datetime2/datetimeoffset, and `NULL`s; asserts `TypedRow` and Arrow 59 parity and writes to Delta Lake.

---

## PostgreSQL Tests (`integration_postgres.rs`)

- **`test_postgres_metadata_extraction_e2e`** — Validates database, table, column, PK/FK, index, and watermark candidate discovery against `sales` schema tables.
- **`test_postgres_advisor_and_catalog_refresh_e2e`** — Validates `ExtractionAdvisor` strategy selection (`Watermark`, `FullExtract`) and `Catalog` refresh/save/reload.
- **`test_postgres_rich_types_and_writers_e2e`** — Verifies Postgres types (`NUMERIC`, `UUID`, `BYTEA`, `JSONB`, `TEXT[]`, timestamps) through CSV and JSON Lines writers.
- **`test_postgres_delta_e2e_watermark_filter_hash_and_empty`** — End-to-end Delta extraction covering incremental watermarks, custom filters, SHA-256 hash-based merges, and empty tables.
- **`test_postgres_binary_copy_arrow_and_ctid_partitioned_delta_e2e`** — Verifies direct `PostgresConnector` binary `COPY` Arrow streaming across seeded types, empty tables, and `p=4` physical `ctid` heap-page partitioning on a UUID-only table into Delta Lake.
- **`test_postgres_infinite_dates_do_not_abort_arrow_extraction`** — Verifies PostgreSQL `DATE`, `TIMESTAMP`, and `TIMESTAMPTZ` values of `infinity` and `-infinity` map to `NULL` on the native Arrow stream without aborting extraction, while finite values decode normally.
- **`test_postgres_all_datatypes_arrow_row_parity_and_delta_e2e`** — Covers scalar, temporal, `TIMETZ`, `INTERVAL`, `INET`/`CIDR`, `MACADDR`/`MACADDR8`, `BIT`/`VARBIT`, `JSON`/`JSONB`, `ENUM`, and nullable array types across binary `COPY`, `query_raw` Arrow fallback, `TypedRow`, and Delta Lake writes (including `NULL` rows, `NaN`/`Infinity` floats/numerics, and infinite dates).

---

## MySQL / MariaDB Tests (`integration_mysql.rs`)

- **`test_mysql_metadata_extraction_e2e`** — Validates database, table, column, PK/FK, index, and watermark candidate discovery on MySQL 8+.
- **`test_mysql_advisor_and_catalog_refresh_e2e`** — Validates `ExtractionAdvisor` recommendations and `Catalog` persistence.
- **`test_mysql_rich_types_and_writers_e2e`** — Verifies MySQL text-protocol types (`DECIMAL`, `DATETIME`, `TINYINT(1)`, `BLOB`, `JSON`) through CSV and JSON Lines writers.
- **`test_mysql_delta_e2e_watermark_filter_hash_and_empty`** — End-to-end Delta extraction covering incremental watermarks, backtick-quoted filters, hash-based merges, and empty tables.
- **`test_mysql_all_datatypes_and_delta_e2e`** — Covers `BOOLEAN`/`TINYINT`..`BIGINT UNSIGNED` (including `> i64::MAX`), floats/decimal, `BIT(1)`/`BIT(8)`, `CHAR`/`VARCHAR`/`TEXT`, binary/blob, `ENUM`/`SET`/`JSON`, `YEAR`, `DATE`, negative & `>24h` `TIME`, `DATETIME`/`TIMESTAMP`, `NULL`s, and Delta Lake write.

---

## SQLite Tests (`integration_sqlite.rs`)

- **`test_sqlite_metadata_extraction_e2e`** — Creates temporary local SQLite databases and verifies schema, PK/FK, index, `AUTOINCREMENT` identity, and watermark discovery.
- **`test_sqlite_advisor_and_catalog_refresh_e2e`** — Validates `ExtractionAdvisor` and `Catalog` persistence.
- **`test_sqlite_rich_types_and_writers_e2e`** — Verifies SQLite storage classes (`INTEGER`, `REAL`, `TEXT`, `BLOB`) across CSV and JSON Lines writers.
- **`test_sqlite_delta_e2e_watermark_filter_hash_and_empty`** — End-to-end Delta extraction covering incremental watermarks, filters, hash-based merges, and empty tables.
- **`test_sqlite_partitioned_full_extract_e2e`** — Verifies intra-table parallel PK range partitioning across 4 concurrent streams into Delta Lake.
- **`test_sqlite_hash_diff_merge_incremental_e2e`** — Verifies incremental hash-diff Delta merges across inserts, updates, and soft/hard delete tracking.
- **`test_sqlite_all_storage_classes_edge_cases_and_mixed_affinity_delta_e2e`** — Verifies `i64::MIN`/`i64::MAX`, `±Inf` reals, empty `TEXT`/`BLOB`, Unicode, `NULL`s, and mixed storage classes within one `ANY` column widening cleanly to string in Delta Lake.

---

## Oracle Tests (`integration_oracle.rs`)

- **`test_oracle_metadata_extraction_e2e`** — Validates database/schema filtering (`ALL_USERS.ORACLE_MAINTAINED = 'N'`), table/column/PK/FK/index metadata, `IS_IDENTITY`, `NUMBER(10,0)` / `INTEGER` / `NUMBER(18,4)` formatting, `NUM_ROWS`, and `detect_watermark_columns`.
- **`test_oracle_data_types_and_arrow_stream_e2e`** — Verifies Oracle types (`NUMBER`, `BINARY_DOUBLE`, `RAW`, `BLOB`, `CLOB`, `DATE`, `TIMESTAMP(6)`, `TIMESTAMP(6) WITH TIME ZONE`, and `NULL`s) through both `query_batches` and native Arrow 59 `query_record_batches`.
- **`test_oracle_advisor_delta_watermark_and_writers_e2e`** — Validates `ExtractionAdvisor` (`Watermark` on `UPDATED_AT`, `FullExtract` on `PRODUCT_NOTES`), incremental Delta watermark extraction after inserts, CSV/JSONL writers, and empty-table Delta initialization.
- **`test_oracle_rowid_and_pk_partitioned_extraction_e2e`** — Verifies `p=4` physical `ROWID` block-range partitioning on a heap table with no PK (`PARTITION_HEAP_NO_PK`, 2,000 rows, zero duplicates/gaps) and `NUMBER(10,0)` PK partitioning + `WHERE` filter composition on `PARTITION_INT_PK` (200 rows).
- **`test_oracle_all_datatypes_arrow_row_parity_and_delta_e2e`** — Covers `NUMBER` (int, decimal, unconstrained), `BINARY_FLOAT`/`BINARY_DOUBLE` (incl. `Inf`/`NaN`), Oracle 23ai `BOOLEAN`/`JSON`, `CHAR`/`NCHAR`/`VARCHAR2`/`NVARCHAR2`/`CLOB`/`NCLOB`, `RAW`/`BLOB`, `DATE`/`TIMESTAMP`/`TSTZ`/`TSLTZ`, `INTERVAL YM`/`DS`, and `NULL`s across `TypedRow`, Arrow 59, and Delta Lake.

---

## ADBC Tests (`integration_adbc.rs`)

- **`adbc_live_extract_to_delta`** — Connects via an installed Arrow ADBC driver and streams `RecordBatch` data directly into `DeltaWriter`.
- **`adbc_postgres_live_extract_and_ctid_partitioning`** — Connects via the ADBC `postgresql` driver (`POSTGRES_CONN`) and runs `p=4` `ctid` partitioned extraction into Delta Lake.

---

## Running the Tests

```bash
# Run all unit tests (no database required)
cargo test --lib --bins --all-features

# Run SQLite E2E tests (self-contained, no database server required)
cargo test --test integration_sqlite --features sqlite,delta -- --nocapture

# Run PostgreSQL E2E tests (requires POSTGRES_CONN)
cargo test --test integration_postgres --features postgres,delta -- --nocapture

# Run MySQL E2E tests (requires MYSQL_CONN)
cargo test --test integration_mysql --features mysql,delta -- --nocapture

# Run Oracle E2E tests (requires ORACLE_CONN, e.g. ghcr.io/gvenzl/oracle-free:23-slim-faststart)
cargo test --test integration_oracle --features oracle,delta -- --nocapture

# Run MSSQL CI integration tests (requires MSSQL_CONN)
cargo test --test integration_mssql --test integration_metadata --test integration_extraction --features mssql,delta -- --nocapture

# Run ADBC integration test (requires ADBC_CONN / driver)
cargo test --test integration_adbc --features adbc,delta -- --nocapture
```

> [!NOTE]
> Integration tests read `MSSQL_CONN`, `POSTGRES_CONN`, `MYSQL_CONN`, `ORACLE_CONN`, or `ADBC_CONN` from your environment or `.env` file and skip gracefully when not configured (`integration_sqlite.rs` always runs without external services).
