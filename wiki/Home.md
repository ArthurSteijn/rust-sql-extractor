# rust-sql-extractor Documentation

---

**Last Updated**: 2026-02-16  
**Component Type**: Library / CLI Tool  
**Scope**: Complete project documentation  
**Primary Language**: Rust (Edition 2024)  
**Repository**: rust-sql-extractor  
**Tags**: #rust #database-extraction #mssql #delta-lake #cdc #etl  
**Agent Keywords**: sql extraction, database metadata, incremental extraction, cdc, change tracking, watermark, delta lake, parquet, mssql connector, data migration

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Extract structured data from relational databases (MSSQL) to Delta Lake/Parquet/CSV/JSON |
| **Entry Points** | `src/lib.rs`, `src/bin/sql-extractor/main.rs` |
| **Config Location** | `Cargo.toml`, `.env.example`, `rust-toolchain.toml` |
| **Key Patterns** | Trait-based abstraction (Connector, Writer), Async streaming, Feature flags |
| **Main Command** | `sql-extractor metadata|advise|extract|ui|schedule` |
| **Core Dependencies** | tiberius (MSSQL), deltalake, tokio, serde, anyhow |
| **Documentation** | `/wiki`, `/docs`, `PROJECT.md`, `README.md` |

## Overview

rust-sql-extractor is a Rust library and CLI tool designed for extracting structured data from relational databases (currently Microsoft SQL Server) with multiple output formats including Delta Lake, Parquet, CSV, and JSONL.

**Core Capabilities**:
- **Metadata Extraction** - Automatic schema, table, column, primary key, foreign key, index, CDC, and Change Tracking metadata discovery
- **Intelligent Extraction Strategies** - Automatic recommendation of CDC, Change Tracking, Watermark, or Full extraction based on database capabilities
- **Catalog Management** - Persistent metadata storage with user-editable configuration
- **Data Extraction** - Streamed, batched extraction to Delta Lake with resumable state
- **Scheduled Extraction** - Cron-based recurring jobs with per-schedule table selection
- **Web UI** - Browser-based catalog editor with connection management and extraction monitoring

## Architecture Overview

:::mermaid
graph TD
    A[MSSQL Database] -->|TiberiusConnector| B[MetadataExtractor]
    B -->|Schema/CDC/CT Info| C[ExtractionAdvisor]
    C -->|Recommendations| D[Catalog]
    D -->|Enabled Tables| E[DataExtractor]
    E -->|Streaming Batches| F[Writers]
    F -->|Delta/CSV/JSONL| G[Output Storage]
    H[Web UI] -->|Manage| D
    I[Scheduler] -->|Trigger| E
:::

**Key Data Flow**:
1. **Metadata Phase**: TiberiusConnector â†’ MetadataExtractor â†’ ExtractionAdvisor â†’ Catalog (entries.json)
2. **User Configuration**: Review/Edit Catalog via Web UI or JSON
3. **Extraction Phase**: DataExtractor reads Catalog â†’ queries via Connector â†’ writes via Writers â†’ Delta Lake/CSV/JSONL
4. **Scheduling**: CronScheduler triggers extractions â†’ Updates runs.json

## Component Catalog

| Component | Path | Purpose | Documentation |
|-----------|------|---------|---------------|
| **Core Library** | [src/lib.rs](src/lib.rs) | Public API surface and module exports | [/Architecture/Core-Library](/Architecture/Core-Library) |
| **MetadataExtractor** | [src/metadata_extractor.rs](src/metadata_extractor.rs) | Extract database schema, PKs, FKs, indexes, CDC/CT status | [/Components/Metadata-Extractor](/Components/Metadata-Extractor) |
| **ExtractionAdvisor** | [src/extraction_advisor.rs](src/extraction_advisor.rs) | Recommend optimal extraction strategy per table | [/Components/Extraction-Advisor](/Components/Extraction-Advisor) |
| **Catalog** | [src/catalog.rs](src/catalog.rs) | Persistent metadata and extraction configuration | [/Components/Catalog](/Components/Catalog) |
| **DataExtractor** | [src/data_extractor.rs](src/data_extractor.rs) | Orchestrate data extraction using recommended strategies | [/Components/Data-Extractor](/Components/Data-Extractor) |
| **Connectors** | [src/connectors/](src/connectors/) | Database connectivity abstraction (Trait + MSSQL impl) | [/Components/Connectors](/Components/Connectors) |
| **Writers** | [src/writers/](src/writers/) | Output format abstraction (Delta, CSV, JSONL) | [/Components/Writers](/Components/Writers) |
| **Schedule** | [src/schedule.rs](src/schedule.rs) | Cron-based recurring extraction jobs | [/Components/Schedule](/Components/Schedule) |
| **Types** | [src/types.rs](src/types.rs) | Core data structures (TableSchema, ExtractedBatch, etc.) | [/Components/Types](/Components/Types) |
| **CLI Binary** | [src/bin/sql-extractor/main.rs](src/bin/sql-extractor/main.rs) | Command-line interface | [/CLI-and-API/CLI-Binary](/CLI-and-API/CLI-Binary) |
| **Web UI** | [src/bin/sql-extractor/main.rs](src/bin/sql-extractor/main.rs) (with `ui` feature) | Browser-based catalog editor and extraction manager | [/CLI-and-API/Web-UI](/CLI-and-API/Web-UI) |

## Extraction Strategy Catalog

| Strategy | When Used | Documentation |
|----------|-----------|---------------|
| **CDC (Change Data Capture)** | Tables with SQL Server CDC enabled | [/Strategies/CDC-Extraction](/Strategies/CDC-Extraction) |
| **Change Tracking** | Tables with SQL Server Change Tracking enabled | [/Strategies/Change-Tracking](/Strategies/Change-Tracking) |
| **Watermark** | Tables with Identity/DateTime/RowVersion columns for incremental | [/Strategies/Watermark-Extraction](/Strategies/Watermark-Extraction) |
| **Full Extract** | Initial load, no incremental metadata, or forced full | [/Strategies/Full-Extract](/Strategies/Full-Extract) |
| **Hash-based Merge** | Full extraction with row hash comparison for upserts | [/Strategies/Hash-Based-Merge](/Strategies/Hash-Based-Merge) |

## Feature Flags

| Feature | Description | Gated Components |
|---------|-------------|------------------|
| `mssql` | Enables MSSQL connectivity via `tiberius` | TiberiusConnector |
| `postgres` | Enables PostgreSQL connectivity via `tokio-postgres` + `rustls` | PostgresConnector |
| `mysql` | Enables MySQL / MariaDB connectivity via `mysql_async` + `rustls` | MysqlConnector |
| `sqlite` | Enables bundled SQLite connectivity via `rusqlite` | SqliteConnector |
| `oracle` | Enables pure-Rust Oracle Thin connectivity via `oracledb` + `rustls` | OracleConnector, OracleArrow |
| `adbc` | Enables dynamic Apache Arrow ADBC driver loading | AdbcConnector |
| `delta` | Enables Delta Lake output via `deltalake` crate | DeltaWriter, MergeDeltaWriter, DataExtractor |
| `ui` | Enables Web UI with axum, schedule API, cron scheduler | Web server, schedule endpoints, tokio-cron-scheduler |

## Configuration Reference

| Parameter | Environment Variable | Default | Purpose |
|-----------|---------------------|---------|---------|
| Connection String | `MSSQL_CONN` | *(required)* | MSSQL connection string |
| Output Directory | `--output` CLI flag | `./output` | Base directory for extracted data |
| Catalog Directory | `--catalog-dir` CLI flag | `./catalog` | Directory for persistent catalog state |
| Batch Size | `ExtractionOptions.batch_size` | `10000` | Rows per extraction batch |
| Web UI Port | `--port` CLI flag | `8080` | HTTP port for Web UI |
| Stack Size | `TOKIO_WORKER_STACK_SIZE` env | `16MB` | Tokio worker thread stack size |

## Dependencies & Relationships

### Core Dependencies
- **tokio** (v1) - Async runtime with multi-threaded executor
- **tiberius** (v0.12) - MSSQL TDS protocol driver (optional via `mssql` feature)
- **deltalake** (v0.30) - Delta Lake read/write support (optional via `delta` feature)
- **serde/serde_json** (v1.0) - Serialization for JSON and catalog storage
- **anyhow** (v1.0) - Error handling with context
- **chrono** (v0.4) - DateTime handling with serde support
- **async-trait** (v0.1) - Trait helpers for async methods

### Optional Dependencies (Feature-Gated)
- **axum** (v0.7) - Web framework for UI server (via `ui` feature)
- **tokio-cron-scheduler** (v0.13) - Cron job scheduling (via `ui` feature)
- **parquet** (v52) - Parquet file format (via `delta` feature)
- **arrow** (via parquet/deltalake) - In-memory columnar data (via `delta` feature)

### External Integrations
- **Microsoft SQL Server** - Primary data source via tiberius TDS driver
- **Delta Lake** - Target storage format (Parquet + transaction logs)
- **File System** - Local or cloud storage (S3, ADLS) for Delta tables

## Common Agent Tasks

| Task | Starting Point | Key Files | Documentation |
|------|---------------|------------|---------------|
| **Extract metadata from MSSQL** | `MetadataExtractor::new()` | [src/metadata_extractor.rs](src/metadata_extractor.rs) | [/Components/Metadata-Extractor](/Components/Metadata-Extractor) |
| **Generate extraction advice** | `ExtractionAdvisor::advise_all_tables()` | [src/extraction_advisor.rs](src/extraction_advisor.rs) | [/Components/Extraction-Advisor](/Components/Extraction-Advisor) |
| **Create/load catalog** | `Catalog::load()`, `Catalog::new()` | [src/catalog.rs](src/catalog.rs) | [/Components/Catalog](/Components/Catalog) |
| **Extract data to Delta Lake** | `DataExtractor::extract_table()` | [src/data_extractor.rs](src/data_extractor.rs) | [/Components/Data-Extractor](/Components/Data-Extractor) |
| **Add new database connector** | Implement `Connector` trait | [src/connectors/mod.rs](src/connectors/mod.rs) | [/Architecture/Connector-Pattern](/Architecture/Connector-Pattern) |
| **Add new output format** | Implement `Writer` trait | [src/writers/mod.rs](src/writers/mod.rs) | [/Architecture/Writer-Pattern](/Architecture/Writer-Pattern) |
| **Run CLI extraction** | `sql-extractor extract` command | [src/bin/sql-extractor/main.rs](src/bin/sql-extractor/main.rs) | [/CLI-and-API/CLI-Binary](/CLI-and-API/CLI-Binary) |
| **Launch Web UI** | `sql-extractor start` command (alias: `ui`) | [src/bin/sql-extractor/main.rs](src/bin/sql-extractor/main.rs) | [/CLI-and-API/Web-UI](/CLI-and-API/Web-UI) |
| **Create scheduled extraction** | `ScheduleStore::create()` | [src/schedule.rs](src/schedule.rs) | [/Components/Schedule](/Components/Schedule) |

## Search Keywords

rust sql extractor, mssql extraction, database metadata, schema discovery, primary key extraction, foreign key extraction, index extraction, cdc extraction, change data capture, change tracking, watermark extraction, incremental extraction, delta lake writer, parquet writer, csv writer, jsonl writer, catalog management, extraction advisor, data extractor, metadata extractor, tiberius connector, connector trait, writer trait, async streaming, batch extraction, resumable extraction, scheduled extraction, cron scheduler, web ui, catalog editor, extraction runs, high water mark, lsn tracking, version tracking, hash based merge, upsert, delta merge, tokio async, rust 2024 edition

## Quick Start (for Agents)

### Installation & Setup
```bash
# Clone repository
git clone https://github.com/ArthurSteijn/rust-sql-extractor.git
cd rust-sql-extractor

# Set connection string
export MSSQL_CONN="Server=tcp:your-server.database.windows.net,1433;Database=yourdb;..."

# Build with all features
cargo build --release --features mssql,delta,ui
```

### Basic Extraction Workflow
```bash
# 1. Extract metadata
sql-extractor metadata

# 2. Generate extraction recommendations
sql-extractor advise

# 3. Extract enabled tables to Delta
sql-extractor extract --format delta

# 4. Launch Web UI for management (alias: `ui`)
sql-extractor start --port 8080
```

### Library Usage
```rust
use rust_sql_extractor::*;

// Connect to MSSQL
let conn_str = std::env::var("MSSQL_CONN")?;
let connector = TiberiusConnector::connect(&conn_str).await?;

// Extract metadata & generate advice
let mut catalog = Catalog::new("./catalog");
catalog.refresh(&connector).await?;
catalog.save().await?;

// Extract enabled tables
let extractor = DataExtractor::new(&connector, "./output");
let options = ExtractionOptions::default();
for entry in catalog.enabled_entries() {
    extractor.extract_from_catalog(entry, &options).await?;
}
```

## Documentation Sections

| Section | Description |
|---------|-------------|
| [Architecture](/Architecture/Architecture) | System design, data flow, patterns |
| [Components](/Components/Components) | Individual module documentation |
| [Strategies](/Strategies/Strategies) | Extraction strategy details |
| [CLI and API](/CLI-and-API/CLI-and-API) | Command-line and Web API documentation |

## Development Workflow

1. **Format Code**: `cargo fmt --all`
2. **Lint**: `cargo clippy --all-targets --all-features -- -D warnings`
3. **Unit Tests**: `cargo test` (no DB required)
4. **Integration Tests**: `cargo test --features mssql,delta -- --nocapture` (requires `MSSQL_CONN`)
5. **Build**: `cargo build --release --features mssql,delta,ui`

## Project Status

- **Stable**: Metadata extraction, CDC/CT/Watermark extraction, Delta Lake output, CLI, Web UI, Scheduling, native connectors (**MSSQL**, **PostgreSQL**, **MySQL/MariaDB**, **SQLite**, **Oracle** Thin), and **ADBC**
- **Planned**: Native Delta MERGE API, Business Keys for upserts

## External Resources

- [Project Documentation](../PROJECT.md)
- [README](../README.md)
- [Catalog Guide](../docs/CATALOG.md)
- [Extraction Strategies](../docs/EXTRACTION_STRATEGIES.md)
- [Web UI Guide](../docs/WEB_UI.md)
- [Schedule Guide](../docs/SCHEDULES.md)
- [Examples](../docs/EXAMPLES.md)
