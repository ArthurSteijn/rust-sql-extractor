# Test Documentation

This document describes the unit and integration test suites in **rust-sql-extractor**.

---

## Integration Test Suites Overview

| File | Feature Flag | Tests | Description |
|------|--------------|-------|-------------|
| [`integration_metadata.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_metadata.rs) | `mssql`, `delta` | 5 | Metadata extraction, enhanced schema discovery, and `ExtractionAdvisor` |
| [`integration_extraction.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_extraction.rs) | `mssql`, `delta` | 8 | Writer formats, Delta extraction, row hashing, catalog workflow, CDC merge & force-full |
| [`integration_mssql.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_mssql.rs) | `mssql` *(+ OneLake env tests)* | 5 | Connectivity smoke tests, schema diagnostics, and optional OneLake extraction tests |
| [`integration_adbc.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_adbc.rs) | `adbc`, `delta` | 1 | Live Arrow ADBC extraction to Delta Lake |

In addition, **unit tests** run without external database dependencies across `src/lib.rs` (68 tests) and `src/bin/sql-extractor` (33 tests).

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

---

## ADBC Tests (`integration_adbc.rs`)

- **`adbc_live_extract_to_delta`** — Connects via an installed Arrow ADBC driver and streams `RecordBatch` data directly into `DeltaWriter`.

---

## Running the Tests

```bash
# Run all unit tests (no database required)
cargo test --lib --bins --all-features

# Run CI integration tests (requires MSSQL_CONN)
cargo test --test integration_mssql --test integration_metadata --test integration_extraction --features mssql,delta -- --nocapture

# Run ADBC integration test (requires ADBC_CONN / driver)
cargo test --test integration_adbc --features adbc,delta -- --nocapture
```

> [!NOTE]
> Integration tests read `MSSQL_CONN` (or `ADBC_CONN`) from your environment or `.env` file and skip gracefully when not configured.
