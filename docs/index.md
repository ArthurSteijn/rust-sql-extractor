# rust-sql-extractor

A high-performance Rust library, CLI, Web UI, and headless container for extracting structured data from **SQL Server**, **PostgreSQL**, **MySQL / MariaDB**, **SQLite**, and **Oracle** to Delta Lake, Parquet, CSV, and JSON Lines formats.

## Features

- **Metadata & Strategy Advisor** — Discovers schemas, tables, columns, primary/foreign keys, indexes, CDC, and Change Tracking status and selects optimal strategies (`Cdc`, `ChangeTracking`, `Watermark`, or `FullExtract`).
- **Native Multi-DB & ADBC Backends** — Pure-Rust / self-contained drivers for **MSSQL** (`tiberius`), **PostgreSQL** (`tokio-postgres` + `rustls`), **MySQL / MariaDB** (`mysql_async` + `rustls`), **SQLite** (`rusqlite` bundled), and **Oracle** (`oracledb` Thin driver + `rustls`, zero Instant Client, Arrow 59 fast path, `ROWID` / `NUMBER(p,0)` PK partitioning), plus dynamic **Apache Arrow ADBC** streaming, switchable via CLI, env vars, or the Web UI.
- **Resumable Delta Lake Writes** — Incremental state persisted in both the catalog (`entries.json`) and atomic Delta `_delta_log` commit metadata, with optional ADLS Gen2 / Microsoft Fabric OneLake cloud storage targets.
- **Structured Logging & Azure Telemetry** — Console `text`/`json` formats, local JSONL files, machine-readable `--summary-file` reports (local or Azure Storage), and non-blocking Azure Application Insights, Log Analytics DCE+DCR, and partitioned Azure Storage JSONL sinks.
- **Multiple Execution Modes** — Embedded Web UI (`start`), built-in headless daemon (`schedule`), orchestrator-friendly CLI (`extract`, `tables`), and headless Docker image for Apache Airflow / Kubernetes.

## Installation

### Prerequisites

- **Rust 1.100.1+** (Edition 2024; install via [rustup](https://rustup.rs/))
- Access to a supported database (**SQL Server / Azure SQL**, **PostgreSQL**, **MySQL / MariaDB**, **SQLite**, or **Oracle** — or use Docker for headless container runs)

### Pre-Built Binaries & Container Image

Download release archives (`tar.gz` / `zip`) from [GitHub Releases](https://github.com/ArthurSteijn/rust-sql-extractor/releases), or pull the headless container image:

```bash
docker pull ghcr.io/arthursteijn/sql-extractor:0.6.0
docker run --rm ghcr.io/arthursteijn/sql-extractor:0.6.0 --help
```

### Install CLI from Source

```powershell
# Clone the repository
git clone https://github.com/ArthurSteijn/rust-sql-extractor.git
cd rust-sql-extractor

# Install with all features (MSSQL, PostgreSQL, MySQL/MariaDB, SQLite, Oracle, Delta, Web UI, and ADBC)
cargo install --path . --locked --all-features

# Or build headless CLI for selected connectors (e.g. MSSQL + Postgres + Delta)
cargo build --release --locked --no-default-features --features mssql,postgres,delta
```

## Configuration

Set your connection string via environment variable (`MSSQL_CONN`, `POSTGRES_CONN`, `MYSQL_CONN`, `SQLITE_CONN`, `ORACLE_CONN`, or `DATABASE_URL`) or a local `.env` file:

```powershell
# SQL Server / Azure SQL
$env:MSSQL_CONN = "server=tcp:your-server.database.windows.net,1433;database=yourdb;user=user;password=pass;encrypt=true;trust_server_certificate=false;"

# PostgreSQL / MySQL / SQLite / Oracle
$env:POSTGRES_CONN = "postgres://user:pass@localhost:5432/mydb"
$env:MYSQL_CONN    = "mysql://user:pass@localhost:3306/mydb"
$env:SQLITE_CONN   = "sqlite:///path/to/app.sqlite"
$env:ORACLE_CONN   = "oracle://appuser:pass@localhost:1521/FREEPDB1"
```

## Quick CLI Usage

```powershell
# Inspect database metadata and recommended extraction strategies
sql-extractor metadata
sql-extractor advise

# Extract tables to Delta Lake or CSV
sql-extractor extract --tables "SalesLT.Customer,SalesLT.Product" --format delta
sql-extractor extract --tables "SalesLT.Customer" --format csv --output ./exports

# List catalog tables for orchestrators (filterable by --schedule tag)
sql-extractor tables --schedule hourly --format json

# Extract all catalog entries tagged "hourly" with 4 parallel workers, 8 partitions, 256 MB Parquet file rotation, and ZSTD compression
sql-extractor extract --schedule hourly --concurrency 4 --partitions 8 --target-file-size-mb 256 --parquet-compression zstd --track-deletes

# Launch the Web UI (alias: `ui`) or run the headless scheduler
sql-extractor start --port 8080
sql-extractor schedule --api --port 8080
```

### Global Options

| Option | Default | Description |
|--------|---------|-------------|
| `--connection` | `$MSSQL_CONN` / `$POSTGRES_CONN` / `$MYSQL_CONN` / `$SQLITE_CONN` / `$ORACLE_CONN` / `$DATABASE_URL` | Database connection string |
| `--connector` | `auto` (`$SQL_EXTRACTOR_CONNECTOR`) | Connector backend (`auto`, `tiberius`, `postgres`, `mysql`, `sqlite`, `oracle`, `adbc`) |
| `--adbc-driver` | `$ADBC_DRIVER` | Explicit ADBC driver name or shared-library path |
| `--output`, `-o` | `./output` | Output directory or `abfss://` / OneLake URL |
| `--catalog-dir` | `./catalog` | Directory for persistent catalog state |
| `--log-format` | `text` (`$SQL_EXTRACTOR_LOG_FORMAT`) | Console log format (`text`, `json`) |
| `--log-file` | unset (`$SQL_EXTRACTOR_LOG_FILE`) | Append structured JSONL `LogEvent` records to a local file |
| `--appinsights-connection-string` | `$APPLICATIONINSIGHTS_CONNECTION_STRING` | Application Insights connection string (`azure-logs` feature) |
| `--cloud-role-name` | `sql-extractor` (`$SQL_EXTRACTOR_CLOUD_ROLE_NAME`) | Cloud role name reported to Application Insights |
| `--log-analytics-dce` | `$AZURE_MONITOR_DCE_ENDPOINT` | Log Analytics Data Collection Endpoint URL (`azure-logs` feature) |
| `--log-analytics-dcr-id` | `$AZURE_MONITOR_DCR_IMMUTABLE_ID` | Log Analytics Data Collection Rule ID (`azure-logs` feature) |
| `--log-analytics-stream` | `Custom-SqlExtractorLogs_CL` (`$AZURE_MONITOR_DCR_STREAM_NAME`) | Log Analytics DCR stream name |
| `--log-storage-uri` | `$SQL_EXTRACTOR_LOG_STORAGE_URI` | Azure Storage / OneLake URI for partitioned JSONL log blobs (`azure-storage-logs` feature) |
| `--log-storage-gzip` | `false` (`$SQL_EXTRACTOR_LOG_STORAGE_GZIP`) | Gzip-compress log blobs written to `--log-storage-uri` (`*.jsonl.gz`) |

### Extract Performance & Summary Flags

| Option | Default | Description |
|--------|---------|-------------|
| `--concurrency` | `4` | Max concurrent tables (`1..=64`) |
| `--partitions` | `1` (`$SQL_EXTRACTOR_PARTITIONS`) | Parallel ranges per large table (`1..=32`): `ctid` heap pages on PostgreSQL (`relkind = 'r'`), `ROWID` block ranges on Oracle heap tables, or integer / `NUMBER(p,0)` PK ranges |
| `--target-file-size-mb` | unset (`$SQL_EXTRACTOR_TARGET_FILE_SIZE_MB`) | Target Delta Parquet file size in MB (`0` disables rotation) |
| `--parquet-compression` | `zstd(3)` (`$SQL_EXTRACTOR_PARQUET_COMPRESSION`) | Delta Parquet codec (`zstd`, `zstd(1..=22)`, `snappy`, `gzip`, `lz4`, `uncompressed`) |
| `--summary-file` | unset (`$SQL_EXTRACTOR_SUMMARY_FILE`) | Write JSON `RunSummary` locally or to Azure Storage (`azure-storage-logs` feature) |

## Where Next?

- [Usage Examples](EXAMPLES.md) — Multi-level examples for CLI, Airflow/Containers, Web UI/API, and Rust library usage
- [Logging, Run Summaries & Azure Telemetry](LOGGING.md) — Structured JSON logging, `--summary-file`, Application Insights, Log Analytics DCE+DCR, and Azure Storage JSONL sinks
- [Web UI — Catalog Editor](WEB_UI.md) — Interactive catalog, data preview, and topology switching
- [Headless Containers & Airflow Integration](AIRFLOW.md) — Docker Compose, Kubernetes `KubernetesPodOperator`, ADLS/OneLake auth, and catalog lifecycles
- [Extraction Strategies](EXTRACTION_STRATEGIES.md) & [Extraction Catalog](CATALOG.md) — Deep dives on CDC, Change Tracking, Watermarks, and `entries.json`
- [Demo Database Seeding](DEMO_SEEDING.md) — Generate ongoing incremental test traffic (`./scripts/seed-demo.ps1`)
