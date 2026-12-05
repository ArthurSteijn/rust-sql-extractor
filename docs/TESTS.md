# Test Documentation

This document describes all integration tests in the **rust-sql-extractor** project.

---

## Test Files Overview

| File | Feature Flag | Test Count | Description |
|------|--------------|------------|-------------|
| [`integration_metadata.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_metadata.rs) | `mssql`, `delta` | 10 | Metadata extraction, schema discovery, and data extraction |
| [`integration_mssql.rs`](https://github.com/ArthurSteijn/rust-sql-extractor/blob/main/tests/integration_mssql.rs) | `mssql`, `delta` | 4 | Core MSSQL connectivity and data export |

---

## Metadata Tests (`mssql` feature)

### `test_metadata_extraction`
**Purpose**: Validates the core metadata extraction pipeline.

- Extracts database-level metadata to JSON Lines
- Extracts column metadata including primary key information
- Verifies output files contain expected fields (`DatabaseName`, `TABLE_NAME`, `IS_PRIMARY_KEY`)

---

### `test_table_metadata_extraction`
**Purpose**: Ensures table-level metadata extraction works independently of column details.

- Extracts table metadata (schema, name, type) without column information
- Validates output contains `TABLE_SCHEMA`, `TABLE_NAME`, `TABLE_TYPE`
- Confirms column details (`COLUMN_NAME`) are excluded

---

### `test_format_switching`
**Purpose**: Verifies the `WriterFormat` abstraction supports multiple output formats.

- Writes table metadata to **JSON Lines** format
- Writes table metadata to **CSV** format
- Confirms both outputs contain expected schema information

---

### `test_enhanced_schema_discovery`
**Purpose**: Tests comprehensive database schema discovery capabilities.

| Feature | Verified Fields |
|---------|-----------------|
| Primary Keys | `CONSTRAINT_NAME` |
| Foreign Keys | `FK_NAME`, `REFERENCED_TABLE` |
| Indexes | `INDEX_NAME` |
| CDC Status | `DATABASE_CDC_ENABLED`, `TABLE_CDC_ENABLED` |
| Change Tracking | `DATABASE_CT_ENABLED`, `TABLE_CT_ENABLED` |

---

### `test_extraction_advisor`
**Purpose**: Validates the `ExtractionAdvisor` recommends optimal extraction strategies.

- Analyzes all database tables
- Outputs extraction advice to JSON Lines
- Provides strategy recommendations (CDC, Change Tracking, Watermark, Full Extract)

---

## Data Extraction Tests (`mssql` + `delta` features)

### `test_data_extraction`
**Purpose**: End-to-end test for data extraction to Delta Lake.

1. Gets extraction advice for `SalesLT.Address`
2. Extracts data using `DataExtractor`
3. Verifies Delta table directory created
4. Verifies state file persisted (`_state/SalesLT.Address.json`)
5. Confirms rows extracted successfully

---

### `test_catalog_workflow`
**Purpose**: Tests the catalog-driven extraction workflow.

1. **Phase 1**: Refreshes catalog from database metadata
2. Saves catalog to `entries.json`
3. Simulates user intervention (disables `SalesLT.ProductDescription`)
4. **Phase 2**: Extracts only enabled tables with `Watermark` strategy
5. Verifies extraction completes for at least one table

---

### `test_cdc_merge_extraction`
**Purpose**: Validates CDC (Change Data Capture) extraction with merge support.

- Dynamically discovers CDC-enabled tables from `cdc.change_tables`
- Verifies `ExtractionStrategy::Cdc` is recommended
- Extracts with `track_deletes: true` (uses `MergeDeltaWriter`)
- Confirms Delta table and state file created
- Validates LSN tracking in state

---

### `test_force_full_cdc_extraction`
**Purpose**: Tests initial full load for CDC tables before incremental extraction.

- Finds a CDC-enabled table
- Extracts with `force_full: true` to load all current rows
- Captures current LSN for subsequent incremental runs
- Validates LSN format (`0x...` hex) in state

---

## MSSQL Integration Tests (`mssql` feature)

### `mssql_smoke_connect`
**Purpose**: Basic connectivity smoke test.

- Parses connection string for host/port
- Establishes TCP connection to SQL Server
- Executes `SELECT 1 as n` query
- Validates result equals `1`

---

### `mssql_discover_and_extract`
**Purpose**: Tests schema discovery and basic data extraction.

- Discovers schema for `SalesOrderHeader`
- Validates columns exist (`SalesOrderID`, `OrderDate`)
- Extracts batches from `SalesLT.SalesOrderHeader`
- Confirms batches contain data

---

### `mssql_extract_to_writers`
**Purpose**: Validates data export to multiple file formats.

| Format | Output File | Validation |
|--------|-------------|------------|
| CSV | `sales_orders.csv` | Contains `SalesOrderID` header |
| JSON Lines | `sales_orders.jsonl` | Each line is valid JSON |

---

### `mssql_extract_to_delta`
**Purpose**: End-to-end Delta Lake file generation.

- Extracts `SalesLT.SalesOrderHeader` to Delta format
- Uses `DeltaWriter` with batch size 5
- Verifies at least one `.parquet` file created

---

## Running the Tests

```bash
# All MSSQL tests (requires MSSQL_CONN environment variable)
cargo test --features mssql

# All MSSQL + Delta tests
cargo test --features mssql,delta

# Specific test with output
cargo test --features mssql,delta --test integration_metadata test_cdc_merge_extraction -- --nocapture
```

> [!NOTE]
> Tests require a valid `MSSQL_CONN` connection string in your environment or `.env` file. Tests gracefully skip if the connection string is not set.
