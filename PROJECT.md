# rust-sql-extractor — Project Description and Agent Guidance

Purpose
-------
rust-sql-extractor is a Rust library, CLI, and Web UI focused on extracting structured data from relational databases (**Microsoft SQL Server**, **PostgreSQL**, **MySQL / MariaDB**, **SQLite**, and **Oracle**, plus dynamic **Apache Arrow ADBC** drivers). Downstream use-cases include data migration, sampling, schema discovery, and exporting data into analysis-friendly formats (Delta Lake, Parquet, CSV, JSON Lines). Support for additional databases can be added cleanly behind the `Connector` and `SqlDialect` traits.

High-level idea
----------------

Metadata Extraction
- Input: a connection configuration for a supported database
- Output: exported metadata describing schema, column types, row counts, and provenance (source, timestamp, extraction parameters).
- Prioritize correctness and safe handling of production databases (transactional consistency where possible, minimal impact on source systems) before optimizing for throughput.
   - First check if Change Data Capture (CDC) or Change Tracking is enabled for tables and leverage it for incremental extraction where possible.
   - Alternatively, analyze table sizes, index presence, and update patterns to suggest efficient extraction queries and filters

Extraction Advisor
- Input: exported metadata from Metadata Extraction
- Output: recommended extraction specifications (tables, queries, filters, incremental ranges) optimized for performance
- Prioritize generating extraction plans that minimize load on source systems while ensuring completeness and correctness of extracted data.

Data Extraction
- Input: a connection configuration and extraction specification (tables, queries, filters, incremental ranges) based on the extracted metadata.
- Output:
    - Parquet output writer (via `parquet` and `arrow`).
    - Delta output writer (via `deltalake` compatible structure) locally or to cloud storage (S3, ADLS).
- Prioritize correctness and safe handling of production databases (transactional consistency where possible, minimal impact on source systems) before optimizing for throughput.
   - Support resuming interrupted extractions by persisting offsets or high-water marks.
   - Allow configurable batch sizes and parallelism to balance performance with source system load.


Feature List
------------
- **Multi-Database Connectivity**: Native async/bundled/Thin connectors behind Cargo feature flags — **MSSQL** (`tiberius`, `mssql`), **PostgreSQL** (`tokio-postgres` + `rustls`, `postgres`), **MySQL / MariaDB** (`mysql_async` + `rustls`, `mysql`), **SQLite** (bundled `rusqlite`, `sqlite`), and **Oracle** (pure-Rust `oracledb` Thin driver + `rustls`, `oracle`, zero Instant Client) — plus dynamic **Apache Arrow ADBC** streaming (`adbc`), coordinated via `SqlDialect`.
- **Schema Discovery & Metadata**: Automatic inspection of tables and columns; extraction of names, types, and nullability.
- **Enhanced Schema Discovery**: Extraction of primary keys, foreign keys, indexes, CDC status, and Change Tracking status via dedicated `MetadataExtractor` methods.
- **Reliable Data Extraction**: Streamed, batched extraction (`extract_table_batches`) to minimize memory usage and source system load.
- **Robust Type Mapping**: Comprehensive explicit mapping of SQL types (Integers, Floats, Bit, Strings, Binary, Datetime, Numeric, GUID) to JSON-compatible formats.
- **Flexible Output Formats**: Built-in support for CSV, JSON Lines (JSONL), and Delta via pluggable `Writer` trait and `WriterFormat` enum for runtime format switching.
- **Delta Lake Output**: Feature-gated `DeltaWriter` (behind `delta` feature) writes extracted batches as Parquet files in Delta Lake directory structure with proper transaction logs.
- **Extensible Architecture**: DB-agnostic design using `Connector` and `Writer` traits, including mock implementations for testing.
- **MetadataExtractor**: Dedicated module for extracting database, table, column, PK, FK, index, CDC, and Change Tracking metadata.
- **ExtractionAdvisor**: Recommends optimal extraction strategy (CDC, CT, Watermark, Full) per table based on collected metadata.
- **Catalog**: Persistent metadata + advice storage with user-editable fields (enabled, priority, custom_filter).
- **DataExtractor**: Orchestrates data extraction to Delta tables using CDC, Change Tracking, Watermark, or Full strategies.
- **Resumable Extractions**: High-water marks (offsets) persist across batch boundaries for interrupted extraction recovery.
- **Incremental Extraction**: Support for CDC (Change Data Capture) and Change Tracking for efficient delta loads.
- **Developer Friendly**: Structured logging with `tracing`, clean async API, and automated CI validation.
- **CLI Binary**: Terminal-based usage via `clap` with commands for `metadata`, `advise`, `extract`, and `ui`.
- **Web UI**: Browser-based catalog editor with connection management, table browsing, inline editing, activity logging, and extraction run tracking.
- **Scheduled Extractions**: Cron-based scheduling for recurring extraction runs with per-schedule table selection, headless CLI mode, and Web UI management.

Bugs
----------
- [x] Refreshing the metadata catalog should not reset the extraction state. *(Verified: extraction state IS preserved via clone)*
- [x] Toggleing the Enabled flag resuts in a HTTP 405 error. *(Fixed: Combined GET/PATCH routes in axum to fix method handling)*
- [x] Fix Warnings in the build *(Fixed: removed unused imports or prefixed with _, exposed duration_seconds in API)*
- [x] The UI shows table SalesOrderDetailEnlarged andSalesOrderHeaderEnlarged as Full Extracts, while the catalog says they are CDC. *(Fixed: case mismatch - UI was checking for 'CDC' but Rust serializes as 'Cdc')* 
- [x] Between the Intial Full Run and the next run, I had to 'Refresh the Catalog' to see the new high-water marks. The high-water marks should be updated automatically after a run. *(Fixed: UI auto-reloads catalog on run completion)*
- [x] When Enabling the 'Enable Row Hashing (for hash-based merge)' option, the extraction should be a Full Extract on the source and a merge to the target. Also state this in the MD docs, and add in the UI and docs that a Primary Key is required for this to work. *(Fixed: UI disables toggle without PK, API validates PK requirement, docs updated)*
- [x] Tables with hashing enabled should always perform full extract, not incremental/watermark extraction. *(Fixed: Added check in extract_table() to override strategy when use_hashing=true)*
- [x] Hash-based upsert performance is poor due to row-by-row Delta transactions. *(Fixed: Optimized to use batch delete with OR predicates - reduced from N transactions to 1 delete + 1 insert per batch)*
- [x] Hash-based upsert performance is poor due to row-by-row Delta transactions. *(Fixed: Optimized to use batch delete with IN clause predicates via datafusion Expression API - reduced from N transactions to 2 per batch (1 delete + 1 insert))*
- [x] UI extraction crashes with stack overflow: "thread 'tokio-runtime-worker' has overflowed its stack". *(Fixed: 1) Refactored duplicate Arrow builder logic to reuse single path, 2) Simplified string handling from closures to match statements, 3) Increased tokio worker stack from 2MB to 16MB, 4) Added panic recovery with catch_unwind - server stays up and shows error instead of crashing)*
- [x] UI extraction crashes with stack overflow: "thread 'tokio-runtime-worker' has overflowed its stack". *(Fixed: 1) Refactored duplicate Arrow builder logic, 2) Simplified string handling, 3) Replaced OR predicates with IN clause predicates for datafusion compatibility, 4) Increased tokio worker stack to 16MB, 5) Added panic recovery with catch_unwind - server stays up and shows error instead of crashing)*
 - [x]  the ui in the settings page closes when you click next to it, it should not close
 - [x]  in the ui the checkbox for Fabric endpoint should be derived from the connection string
 - [x] add more failure information to terminal and ui
 - [x] the Ui shows 'Watermark' as method for the tables that are extracted with the Full Hash method. Change this to 'Full - Merge with Row Hash' .
 - [x] the validation in the ui of the row count does not work with onelake


To Do List
----------
- **Connectivity & Security**
  - [ ] Support for Windows Integrated (SPNEGO/Kerberos) and Azure AD authentication.
  - [ ] TLS/Encryption configuration.
  - [ ] Connection pooling for efficient database access.
- **Advanced Extraction**
  - [x] Server-side cursor support to avoid materializing large result sets. *(Already implemented via streaming)*
  - [x] Add support for setting a local path or an ADLS path (also Microsoft Fabric)
    - [x] Fabric OneLake support, Select In the UI, specify the WorkspaceID, and the LakehouseID  - Authentication methods? 
  - [x] Add Rownumbers from the source tables to the metadata. *(Added: row_count field in CatalogEntry, populated via sys.partitions)*
  - [x] Add the Query used to extract the data to the runs.json in the catalog folder. *(Implemented: query field in ExtractionResult and TableResult)*
  - [x] Add support for Hashing columns to create a hash column for data comparison and upserting this to the delta table, if the extraction method is Full. Add this as a switch in the metadata. *(Implemented: use_hashing toggle, _hash column via SHA256, MergeDeltaWriter hash-based upserts)*
  - [x] In Watermark method look for a modified date/time and restrict to date/time range, compare with the last Run's high-water mark, if no high-water mark is found, extract Full *(Implemented: WatermarkCandidate struct, detect_watermark_columns() auto-detection, watermark_column field in catalog)*
  - [x] Store column information in the catalog, including column name, data type, and nullability.
  - [x] Add support for creating a Schedule for the extraction runs. Specific tables can be selected for the schedule. *(Implemented: ScheduleStore with CRUD, tokio-cron-scheduler, schedule CLI command, /api/schedules endpoints, schedule modals in Web UI)*
  - [ ] Add a feature to identify possible PII information based on column names and data types. And the possibility to exclude these columns from the extraction with a switch in the metadata and UI.
    - [ ] Add a feature to mask columns in the target delta table based on a switch in the metadata and UI. Do this with a randomizer to make the data unreadable. 
  - [ ] Add Support to add BusinessKeys to the catalog and use these for upserting data in the delta table. Also add this to the UI and MD docs.
- **Tooling & UX**
  - [x] Add the Extraction options as parameter to the cli and the UI. *(Implemented: CLI `--concurrency`/`--force-full`/`--track-deletes`/`--auto-reseed-on-gap`, `/api/runs/start` `options` payload, `RunOptionsPopover` in TopHeader, and option chips in `RunsView`)*
  - [x] Add UI support for enabling/disabling tables in a specific schema. *(Added: schema dropdown with bulk enable/disable buttons)*
    - [x] Filter the list of tables on the dropdown for the schema selection
  - [x] In the Extraction Runs Overview, add the method used for the extraction (Full, CDC, CT, Watermark)
  - [x] In the Extraction Runs Overview, add the duration per table *(Implemented: duration_seconds in TableResult, formatTableDuration() in UI)*
  - [x] When a Run is in progress, the dropdown view resets to collapsed, keep open, if opend
  - [x] Add support for use the column information in the catalog *(Implemented: Display columns with name, type, nullable, identity status in detail panel)*
  - [x] Add the source rowcount to the metadata view in the UI *(Implemented: Shows row count in human-readable format (e.g., "1.5M rows") in metadata section)*
  - [x] Add support for resetting the catalog extraction state and make sure the next run starts from scratch *(Implemented: reset_extraction_state() method, /catalog/reset-state API, Reset State modal in UI)*
  - [x] Add a comparison view in the UI to compare the source rowcount with the rowcount in the Delta table after extraction. *(Implemented: /api/catalog/:schema/:table/compare and /api/catalog/compare-all endpoints, UI ComparisonView component with source/delta count display and sync status indicator)*
  - [x] Add Progress tracking for extractions in the UI Runs Section. Based on the rownum of the source and the default batch size and the amount of batches processed. *(Implemented: ProgressUpdate struct in data_extractor, real-time batch progress in runs history with percentage and row count display)*
  - [x] Add a data preview feature in the UI to show a sample of the extracted data for a table. *(Implemented: /api/catalog/:schema/:table/preview endpoint, DataPreviewModal in UI showing sample rows with limit parameter, total row count context)*
  - [x] Add a table-specific extraction view (e.g., an Extractions / Run History tab in the table detail panel alongside Strategy & Filter, Schema & Columns, Data Preview, and Row Validation) showing past extraction runs, status, method, row counts, duration, and query for the selected table. *(Implemented: `GET /api/catalog/{schema}/{table}/runs` endpoint and `TableHistoryTab` in `TableInspector`)*
  - [x] Enhance Data Preview in the UI to show a `[source]` reference, add the option to preview extracted (target) data, and add filtering for the previewed data. *(Implemented: `side=source|target`, `filter`, `limit` on `/api/catalog/{schema}/{table}/preview`, `[source]`/`[target]` reference + query chip, AST-validated server-side filtering, and quick search/sort in `DataPreviewTab`)*
  - [x] Add per-table and total CLI extraction duration + throughput (`rows/s`) logging, quiet `buoyant_kernel`/`datafusion` default log filters, and Azure SQL Serverless handshake timeout retry.
  - [x] Add structured JSON logging mode (`--log-format json`) for log aggregators (Datadog, Loki, ELK), plus `--log-file`, Application Insights (`azure-logs`), Log Analytics DCE+DCR (`azure-logs`), and partitioned Azure Storage JSONL logs (`azure-storage-logs`).
  - [x] Add machine-readable CLI run summary output (`--summary-file` / Airflow XCom JSON) with per-table rows, duration, and status (supporting local paths and Azure Storage URIs).
  - [ ] Add optional Delta output stats (table size and Parquet file count) to extraction summaries.
- **Performance & Optimization**
  - [x] Upgrade deltalake to 0.30 *(Completed: Upgraded from 0.26 to 0.30, fixed breaking API changes - DeltaOps deprecated in favor of DeltaTable methods, URL type required, StructType::try_new)*
    - [x] Upgrade Cargo.toml dependency to 0.30
    - [x] Fix API changes: try_from_uri → try_from_url, DeltaOps → DeltaTable methods
    - [x] Add url crate dependency for file path handling
  - [x] Optimize Delta merge operations to use IN clause predicates *(Completed: Implemented IN clause predicates via datafusion Expression API - reduced from 21 transactions per batch to 2 (1 delete + 1 insert))*
  - [0] Migrate to native MERGE API *(Deferred: See [FUTURE_OPTIMIZATIONS.md](docs/FUTURE_OPTIMIZATIONS.md) - would reduce from 2 to 1 transaction per batch (10% further improvement), but current performance is excellent with IN clauses (90% improvement achieved))*
  - [x] See if we can speed up the cargo install --path . --features mssql,delta,ui --force
  - [x] Upgrade / pin Rust toolchain & MSRV to Rust 1.100.1 (Edition 2024) across `rust-toolchain.toml`, `Cargo.toml` (`rust-version`), `Dockerfile`, and CI workflows.
  - [x] Direct `TiberiusConnector` → Arrow column builders (`query_record_batches` / `supports_arrow_stream()`) to bypass intermediate `TypedRow` / `CellValue` allocations.
  - [x] Intra-table parallel range partitioning (`--partitions`, `ExtractionOptions.partitions`) across single integer PK ranges with atomic Delta commit.
  - [x] Configurable Delta Parquet file rotation (`--target-file-size-mb`, `target_file_size_bytes`) via `RecordBatchWriter::with_target_file_size`.
  - [x] Configurable Delta Parquet column compression (`--parquet-compression`, `ParquetCompression`, defaulting to `zstd(3)` via `WriterProperties`).
  - [x] PostgreSQL physical `ctid` heap-page parallel partitioning (`PostgresDialect` + `partitioning.rs`) shared by `PostgresConnector` and `AdbcConnector`, plus ADBC PostgreSQL Arrow batch normalization (`schema.rs`).
  - [x] Pure-Rust `PostgresConnector` binary `COPY (...) TO STDOUT (FORMAT binary)` direct-to-Arrow streaming (`postgres_arrow.rs` / `supports_arrow_stream() -> true`).
  - [x] True incremental hash-diff merge for `FullExtract` + `use_hashing: true` (`hash_diff.rs`, skipping unchanged rows and supporting `--track-deletes`).
  - [x] End-to-end 100M MSSQL Orders (`491,586 rows/s` Tiberius `p=4`, `355,187 rows/s` ADBC `p=4`), 1M Customer Hash Full Airflow, 10M PostgreSQL 17 `bench_orders` (`1,469,421 rows/s` `zstd(3)`, `1,820,773 rows/s` `snappy` via binary `COPY` + `ctid` `p=4`), and 10M Oracle 26ai Free `BENCH_ORDERS` (`1,553,632 rows/s` default / `1,593,069 rows/s` tuned `zstd(3)`, `1,606,095 rows/s` `snappy` via `oracledb` Thin + `ROWID` `p=4`) benchmarks ([docs/BENCHMARKS.md](docs/BENCHMARKS.md)).
- **CI/CD**
  - [ ] Add GitHub Actions for CI/CD.
    -[ ] CI test: test, build, install, connect to MSSQL, extract metadata, extract data, upsert demo db, extract data, compare rows
- **Expanded Database Support**
  - [x] Implement native PostgreSQL, MySQL/MariaDB, and SQLite connectors + `SqlDialect` abstraction.
  - [x] Implement connector for Oracle (`oracledb` Thin driver, `OracleDialect`, Arrow 59 fast path, `ROWID` / `NUMBER(p,0)` PK partitioning).

Project conventions and structure
---------------------------------
- **Repository layout**: `Cargo.toml`, `src/` (`catalog.rs`, `azure_storage.rs`, `connectors/` with `dialect.rs` + `mssql_dialect.rs` + `postgres_dialect.rs` + `mysql_dialect.rs` + `sqlite_dialect.rs` + `oracle_dialect.rs` + `tiberius_connector.rs` + `postgres_connector.rs` + `postgres_arrow.rs` + `mysql_connector.rs` + `sqlite_connector.rs` + `oracle_connector.rs` + `oracle_arrow.rs` + `adbc_connector.rs`, `data_extractor/` split into `full.rs`/`cdc.rs`/`change_tracking.rs`/`watermark.rs`/`hashing.rs`/`partitioning.rs`, `filter.rs`, `logging/` with `file_sink.rs`/`summary.rs`/`app_insights.rs`/`log_analytics_dcr.rs`/`azure_auth.rs`/`azure_storage_sink.rs`, `metadata_extractor.rs`, `extraction_advisor.rs`, `schedule.rs`, `storage_io.rs`, `types.rs` with `TypedRow`/`CellValue`, `writers/delta_writer/` split into `schema.rs`/`merge.rs`/`checkpoint.rs`, and `src/bin/sql-extractor/` CLI + Axum API), `ui-react/` (React 19 + TypeScript UI compiled to `ui/dist/`), `tests/` (integration tests), `docs/` (documentation), `.env.example` (sample config).
- **Edition**: 2024 (with `rust-toolchain.toml`).
- **Dependencies**: `tokio` (async runtime), `tiberius` (`0.13`, `mssql`), `tokio-postgres` (`0.7`, `postgres`), `mysql_async` (`0.37`, `mysql`), `rusqlite` (`0.43`, `sqlite`), `oracledb` (`26.0.0-beta.7`, `oracle`, default features — never enable `oracledb/arrow`), `adbc_core`/`adbc_driver_manager` (`0.25.0`, `adbc`), `deltalake` (`1.1`, `delta`), `reqwest`/`flate2` (`azure-logs`), `object_store`/`url`/`flate2` (`azure-storage-logs`), `axum` (`0.8`, `ui`), `serde_json`, `chrono`, `rust_decimal`, `anyhow`, `async-trait`, `sha2`.
- **Security & State**: Web UI / API enforces localhost `Host` header validation (DNS-rebinding protection), per-session `X-Api-Token` / `Bearer` token authentication, AST-validated `custom_filter` predicates, atomic JSON writes under `.catalog.lock`, and Delta-log state checkpoints (`rust_sql_extractor.state`).
- **Features**:
  - `mssql` — gates `TiberiusConnector` and MSSQL TDS dependencies
  - `postgres` — gates `PostgresConnector` (`tokio-postgres` + `rustls`)
  - `mysql` — gates `MysqlConnector` (`mysql_async` + `rustls`)
  - `sqlite` — gates `SqliteConnector` (bundled `rusqlite`)
  - `oracle` — gates `OracleConnector` (pure-Rust `oracledb` Thin driver + `rustls`)
  - `adbc` — gates `AdbcConnector` (`adbc_core` / `adbc_driver_manager`)
  - `delta` — gates `DeltaWriter` and `deltalake` dependencies
  - `azure-logs` — gates Azure Application Insights Track v2 and Azure Monitor Log Analytics DCE+DCR log sinks
  - `azure-storage-logs` — gates partitioned JSONL log blobs (`--log-storage-uri`) and remote Azure Storage `--summary-file` uploads via `object_store`
  - `ui` — gates the web UI, schedule API, ADBC runtime switching, and cron scheduler
- **Secrets**: never commit credentials. Use `.env` for local development (do not commit `.env`, only `.env.example`). Pass credentials via `MSSQL_CONN`, `POSTGRES_CONN`, `MYSQL_CONN`, `SQLITE_CONN`, `ORACLE_CONN`, or `DATABASE_URL` environment variables.
- **Testing**: unit tests for types and mock connector; self-contained SQLite E2E tests (`integration_sqlite.rs`); database integration tests for MSSQL (`MSSQL_CONN`), PostgreSQL (`POSTGRES_CONN`), MySQL (`MYSQL_CONN`), Oracle (`ORACLE_CONN`), and ADBC (`ADBC_CONN`).
- **CI**: runs `cargo fmt -- --check`, `cargo clippy --all-targets --all-features -- -D warnings` + per-DB feature clippy, feature matrix checks, `cargo test --lib --bins --all-features`, `cargo-deny` advisory checks, `ui-react` `npm audit` + lint + build + `ui/dist` sync check, and service-container E2E integration tests (`mssql`, `postgres`, `mysql`, `sqlite`, `oracle`).

Development workflow
-------------------
1. Make edits to source in `src/`.
2. Run `cargo fmt` to format.
3. Run `cargo clippy --all-targets --all-features -- -D warnings` to lint.
4. Run `cargo test --features mssql,delta -- --nocapture` for integration tests (requires Azure SQL access).
5. Run `cargo test` (without features) for unit tests only (no DB required).
6. Commit and push; CI will validate.

Or use the `/pre-commit` workflow for automated quality checks.

Agent workflows
---------------
This project includes workflow files in `.agent/workflows/` for AI coding agents:

| Workflow | Description |
|----------|-------------|
| `/pre-commit` | Auto-runs format, lint, and tests before committing |
| `/test-integration` | Runs MSSQL integration tests with proper feature flags |
| `/project-context` | Loads key project files before making changes |

Guidance for agents
-------------------
1. Read `Cargo.toml`, `rust-toolchain.toml`, and this file before making edits.
2. Prefer unit tests with the mock connector for TDD; integration tests run against real MSSQL.
3. Use the `Connector` trait abstraction to keep code DB-agnostic.
4. Debug output uses `println!` in integration tests; use `tracing` for production-grade code.
5. Type mapping uses explicit enum matching on `ColumnType`. New types should be added to the match arms in `src/connectors/tiberius_connector.rs`.

Usage examples
--------------
See [`docs/EXAMPLES.md`](docs/EXAMPLES.md) for code examples covering:
- Basic data extraction
- Metadata extraction
- Extraction advisor usage
- Writing to Delta Lake

Contact / workflow notes
------------------------
- Use GitHub issues and small PRs. Run local tests and linters before opening PRs. CI will run fmt/clippy/tests as configured.

