# rust-sql-extractor

A Rust library, CLI, and Web UI for extracting structured data from relational databases (**SQL Server**, **PostgreSQL**, **MySQL / MariaDB**, **SQLite**, and **Oracle**) to Delta Lake, Parquet, CSV, and JSON formats.

## Features

- **Metadata Extraction** — Discover schemas, tables, columns, primary/foreign keys, indexes, CDC, and Change Tracking status
- **Extraction Advisor** — Recommends optimal extraction strategy (CDC, Change Tracking, Watermark, or Full) per table
- **Data Extraction** — Stream data to Delta Lake, CSV, or JSON Lines with resumable state
- **Catalog Management** — Persistent metadata and extraction configuration
- **Scheduled Extractions** — Cron-based recurring extraction jobs with per-schedule table selection

## Installation

### Prerequisites
- Rust 1.100.1+ (Edition 2024; install via [rustup](https://rustup.rs/))
- Access to a supported database (**SQL Server / Azure SQL**, **PostgreSQL**, **MySQL / MariaDB**, **SQLite**, or **Oracle** — or use Docker for headless container runs)

### Pre-Built Binaries & Headless Container

Download pre-built binaries from [GitHub Releases](https://github.com/ArthurSteijn/rust-sql-extractor/releases), or pull the headless container image (compiled without the Web UI for Apache Airflow / Kubernetes pipelines):

```bash
docker pull ghcr.io/arthursteijn/sql-extractor:0.6.0
docker run --rm ghcr.io/arthursteijn/sql-extractor:0.6.0 --help
```

See [`docs/AIRFLOW.md`](docs/AIRFLOW.md) for Docker Compose, Kubernetes, and ADLS Gen2 / OneLake container deployment guides, and [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) for measured **100M-row SQL Server** (`491,586 rows/s` Tiberius `p=4`), **10M-row PostgreSQL 17** (**`1,469,421 rows/s`** `zstd(3)` / **`1,820,773 rows/s`** `snappy` via binary `COPY` + `ctid` `p=4`), and **10M-row Oracle 26ai Free** (**`1,553,632 rows/s`** default / **`1,593,069 rows/s`** tuned `zstd(3)` / **`1,606,095 rows/s`** `snappy` via pure-Rust `oracledb` Thin + `ROWID` `p=4`) benchmarks.

### Install CLI from Source

```powershell
# Clone the repository
git clone https://github.com/ArthurSteijn/rust-sql-extractor.git
cd rust-sql-extractor

# Install with all features (MSSQL, PostgreSQL, MySQL/MariaDB, SQLite, Oracle, Delta, Web UI, and ADBC)
cargo install --path . --locked --all-features

# Or install with only specific database connectors (e.g. PostgreSQL + Delta + Web UI)
cargo install --path . --locked --features postgres,delta,ui,adbc
```

The binary `sql-extractor` will be installed to `~/.cargo/bin/` (should be in your PATH).

### Build Without Installing

```powershell
cargo build --release --all-features
# Binary at: ./target/release/sql-extractor.exe
```

### Choosing a Connector (Native Drivers vs. ADBC)

`sql-extractor` compiles native drivers behind Cargo feature flags alongside dynamic Apache Arrow ADBC support, and lets you switch backends at runtime (CLI flags, environment variables, or the Web UI **Topology** view):

| Backend (`--connector`) | Feature Flag | Driver / Protocol | External driver needed? | Connection formats / When to use |
|-------------------------|--------------|-------------------|-------------------------|----------------------------------|
| **Auto** (`auto`, default) | — | Auto-detects from URI/string | Depends on target | Picks `adbc` (`adbc://...` or `driver=...`), `postgres` (`postgres://`, `postgresql://`, `dbname=...`), `mysql` (`mysql://`, `mariadb://`), `sqlite` (`sqlite://`, `sqlite:`), `oracle` (`oracle://`, `oracles://`), else `tiberius` |
| **Tiberius** (`tiberius`) | `mssql` | Pure-Rust TDS (`tiberius`) | **No** | SQL Server / Azure SQL (`Server=...` or `Driver={ODBC Driver ...}`) |
| **PostgreSQL** (`postgres`) | `postgres` | Pure-Rust `tokio-postgres` + `rustls` | **No** | PostgreSQL (`postgres://...`, `postgresql://...`, or libpq `host=... dbname=...`): binary `COPY` → Arrow streaming + `ctid` page partitioning |
| **MySQL / MariaDB** (`mysql`) | `mysql` | Pure-Rust `mysql_async` + `rustls` | **No** | MySQL / MariaDB (`mysql://...`, `mariadb://...`) |
| **SQLite** (`sqlite`) | `sqlite` | Bundled SQLite (`rusqlite`) | **No** — embedded C library compiled in | Local/embedded SQLite (`sqlite:///path/to/db.sqlite`, `sqlite:./local.db`, `sqlite::memory:`) |
| **Oracle** (`oracle`) | `oracle` | Pure-Rust `oracledb` Thin driver + `rustls` | **No** — zero Instant Client required | Oracle 12c–26ai (`oracle://...`, `oracles://...`, KV, Easy Connect): Arrow 59 fast path + `ROWID` / `NUMBER(p,0)` PK partitioning |
| **ADBC** (`adbc`) | `adbc` *(also in `ui`)* | Dynamic Apache Arrow ADBC driver | **Yes** — install once on host | Zero-JSON Arrow→Delta streaming, or extra databases (Snowflake, DuckDB, Flight SQL) |

#### Installing an ADBC Driver (only needed if using the ADBC backend)

1. Install Columnar's `dbc` CLI (see [columnar-tech/dbc](https://github.com/columnar-tech/dbc)) and install the driver you need:
   ```powershell
   dbc install mssql       # or: dbc install postgresql
   ```
   *(Or provide a direct `.dll` / `.so` / `.dylib` path via `--adbc-driver` / `ADBC_DRIVER`.)*
2. Select ADBC at runtime using any of:
   - **CLI flag:** `--connector adbc --adbc-driver mssql` (or `--connector tiberius` to force Tiberius)
   - **Environment variables:** `SQL_EXTRACTOR_CONNECTOR=adbc` and `ADBC_DRIVER=mssql`
   - **Connection URI (`--connector auto`):** `adbc://mssql?uri=sqlserver%3A%2F%2F...`
   - **Web UI:** **Topology** → **Connector Backend** (`Auto` / `Tiberius` / `ADBC`) + **ADBC Driver**

```powershell
# Build CLI without Web UI, with ADBC + Delta support:
cargo build --release --locked --features mssql,adbc,delta

# Run using ADBC URI or explicit driver flag:
sql-extractor extract --connector adbc --adbc-driver mssql --connection "sqlserver://user:pass@host:1433?database=mydb" --tables "SalesLT.Customer"
sql-extractor extract --connection "adbc://mssql?uri=sqlserver%3A%2F%2Fuser%3Apass%40host%3A1433%3Fdatabase%3Dmydb" --tables "SalesLT.Customer"
```

## Configuration

Set your connection string via `--connection`, a database-specific environment variable (`MSSQL_CONN`, `POSTGRES_CONN`, `MYSQL_CONN`, `SQLITE_CONN`, `ORACLE_CONN`, or `DATABASE_URL`), or a `.env` file (copy from `.env.example`):

```powershell
# SQL Server / Azure SQL
$env:MSSQL_CONN = "Server=tcp:your-server.database.windows.net,1433;Database=yourdb;User ID=user;Password=pass;TrustServerCertificate=False;Connection Timeout=30;"

# PostgreSQL
$env:POSTGRES_CONN = "postgres://user:pass@localhost:5432/mydb"

# MySQL / MariaDB
$env:MYSQL_CONN = "mysql://user:pass@localhost:3306/mydb"

# SQLite (file or :memory:)
$env:SQLITE_CONN = "sqlite:///path/to/app.sqlite"

# Oracle Database (pure-Rust Thin driver; optional TCPS/wallet query params supported)
$env:ORACLE_CONN = "oracle://appuser:pass@localhost:1521/FREEPDB1"
```

> With `--connector auto` (the default), the URI scheme automatically selects `postgres`, `mysql`, `sqlite`, `oracle`, `adbc`, or falls back to `tiberius` (MSSQL).
>
> **Oracle URI options (`oracle://` / `oracles://`):** `sid`, `service_name`, `tls` (`true`/`false`), `sslmode` (`require`, `verify-ca`, `verify-full`, `disable`), `wallet_location`, `wallet_password`, `config_dir` (for `tnsnames.ora` / `sqlnet.ora`), `connect_timeout` (seconds), `auth_mode` (`default`, `sysdba`, `sysoper`, `sysasm`, `sysbkp`, `sysdgd`, `syskmt`, `sysrac`), `fetch_array_size` (default `1000`, `1..=50000`), and `prefetch_rows` (default `1000`, `0..=50000`). `oracles://` defaults to TLS (`tcps`) on port `1522`. URIs are translated into explicit TNS connect descriptors for reliable parsing of hyphenated service names. Semicolon key-value (`User=...;Password=...;ConnectString=...`) and classic Easy Connect (`user/pass@host:1521/service`) strings are supported with explicit `--connector oracle`.

## CLI Usage

```powershell
# Show help
sql-extractor --help

# Extract metadata to JSON files
sql-extractor metadata --format json --output ./metadata

# Display metadata as tables
sql-extractor metadata

# Generate extraction recommendations
sql-extractor advise

# Extract specific tables to Delta format
sql-extractor extract --tables "SalesLT.Customer,SalesLT.Product" --format delta

# Extract to CSV
sql-extractor extract --tables "SalesLT.Customer" --format csv --output ./exports

# List catalog tables for orchestrators (optionally filtered by schedule tag)
sql-extractor tables --schedule hourly --format json

# Extract catalog tables concurrently with intra-table partitioning, Parquet rotation, ZSTD compression, and read-only catalog state recovery
sql-extractor extract --schedule hourly --concurrency 4 --partitions 8 --target-file-size-mb 256 --parquet-compression zstd --no-catalog-save

# Launch the web UI (alias: `ui`)
sql-extractor start --port 8080

# Run the headless scheduler (no browser UI)
sql-extractor schedule

# Run the headless scheduler with API access
sql-extractor schedule --api --port 8080
```

### Global Options

| Option | Default | Description |
|--------|---------|-------------|
| `--connection` | `$MSSQL_CONN` / `$POSTGRES_CONN` / `$MYSQL_CONN` / `$SQLITE_CONN` / `$ORACLE_CONN` / `$DATABASE_URL` | Database connection string |
| `--connector` | `auto` (`$SQL_EXTRACTOR_CONNECTOR`) | Connector backend (`auto`, `tiberius`, `postgres`, `mysql`, `sqlite`, `oracle`, `adbc`) |
| `--adbc-driver` | `$ADBC_DRIVER` | Explicit ADBC driver name or shared-library path |
| `--output`, `-o` | `./output` | Output directory for extracted data |
| `--catalog-dir` | `./catalog` | Directory for persistent catalog state |
| `--log-format` | `text` (`$SQL_EXTRACTOR_LOG_FORMAT`) | Console log format (`text`, `json`) |
| `--log-file` | unset (`$SQL_EXTRACTOR_LOG_FILE`) | Append structured JSONL `LogEvent` records to a local file |
| `--appinsights-connection-string` | `$APPLICATIONINSIGHTS_CONNECTION_STRING` | Azure Application Insights connection string (`azure-logs` feature) |
| `--cloud-role-name` | `sql-extractor` (`$SQL_EXTRACTOR_CLOUD_ROLE_NAME`) | Cloud role name reported to Application Insights |
| `--log-analytics-dce` | `$AZURE_MONITOR_DCE_ENDPOINT` | Azure Monitor Data Collection Endpoint URL (`azure-logs` feature) |
| `--log-analytics-dcr-id` | `$AZURE_MONITOR_DCR_IMMUTABLE_ID` | Azure Monitor Data Collection Rule immutable ID (`azure-logs` feature) |
| `--log-analytics-stream` | `Custom-SqlExtractorLogs_CL` (`$AZURE_MONITOR_DCR_STREAM_NAME`) | Azure Monitor DCR target stream name |
| `--log-storage-uri` | `$SQL_EXTRACTOR_LOG_STORAGE_URI` | Azure Blob / ADLS Gen2 / OneLake URI for partitioned JSONL log blobs (`azure-storage-logs` feature) |
| `--log-storage-gzip` | `false` (`$SQL_EXTRACTOR_LOG_STORAGE_GZIP`) | Gzip-compress log blobs written to `--log-storage-uri` (`*.jsonl.gz`) |

### Extract Command Performance & Reporting Options

| Option | Default | Description |
|--------|---------|-------------|
| `--concurrency` | `4` | Max concurrent tables extracted (`1..=64`) |
| `--partitions` | `1` (`$SQL_EXTRACTOR_PARTITIONS`) | Parallel streams per large table (`1..=32`): uses physical `ctid` heap pages on PostgreSQL (`relkind = 'r'`), physical `ROWID` block ranges on Oracle heap tables owned by the current user, or single integer / `NUMBER(p,0)` PK ranges |
| `--target-file-size-mb` | unset (`$SQL_EXTRACTOR_TARGET_FILE_SIZE_MB`) | Target Delta Parquet file size in MB for multi-file rotation (`0` disables) |
| `--parquet-compression` | `zstd(3)` (`$SQL_EXTRACTOR_PARQUET_COMPRESSION`) | Delta Parquet compression codec (`zstd`, `zstd(1..=22)`, `snappy`, `gzip`, `lz4`, `uncompressed`) |
| `--summary-file` | unset (`$SQL_EXTRACTOR_SUMMARY_FILE`) | Write machine-readable JSON `RunSummary` to a local path or Azure Storage URI (`azure-storage-logs` for remote URIs) |

## Usage Examples & Documentation

See [`docs/EXAMPLES.md`](docs/EXAMPLES.md) for progressive examples across **CLI**, **Airflow/Containers**, **Web UI/REST API**, and **Rust Library** usage, [`docs/LOGGING.md`](docs/LOGGING.md) for structured JSONL logging, `--summary-file`, Application Insights, Log Analytics DCR, and Azure Storage log sinks, or browse the full docs under [`docs/`](docs/index.md).

## Development

```powershell
# Format code
cargo fmt

# Lint
cargo clippy --all-targets --all-features -- -D warnings

# Run unit tests (no database required)
cargo test --lib --bins --all-features

# Run SQLite E2E tests (self-contained, no database server required)
cargo test --test integration_sqlite --features sqlite,delta -- --nocapture

# Run PostgreSQL E2E tests (requires POSTGRES_CONN)
cargo test --test integration_postgres --features postgres,delta -- --nocapture

# Run MySQL E2E tests (requires MYSQL_CONN)
cargo test --test integration_mysql --features mysql,delta -- --nocapture

# Run Oracle E2E tests (requires ORACLE_CONN, e.g. gvenzl/oracle-free:23-slim-faststart)
cargo test --test integration_oracle --features oracle,delta -- --nocapture

# Run MSSQL integration tests (requires MSSQL_CONN)
cargo test --test integration_mssql --test integration_metadata --test integration_extraction --features mssql,delta -- --nocapture
```

### Demo Database Seeding

To generate ongoing small `INSERT`, `UPDATE`, and `DELETE` changes in the demo `SalesLT` database (both Watermark and CDC tables) for testing incremental extraction:

```powershell
# Default: run for 30 minutes, applying small batches every 15 seconds
.\scripts\seed-demo.ps1

# Check target tables without writing
.\scripts\seed-demo.ps1 -DryRun

# Remove all seeded rows when done
.\scripts\seed-demo.ps1 -Cleanup
```

See [`docs/DEMO_SEEDING.md`](docs/DEMO_SEEDING.md) for all options and standalone T-SQL usage.

## License

MIT