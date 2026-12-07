# rust-sql-extractor

A high-performance Rust library, CLI, Web UI, and headless container for extracting SQL Server data to Delta Lake, Parquet, CSV, and JSON Lines formats.

## Features

- **Metadata & Strategy Advisor** — Discovers schemas, tables, columns, primary/foreign keys, indexes, CDC, and Change Tracking status and selects optimal strategies (`Cdc`, `ChangeTracking`, `Watermark`, or `FullExtract`).
- **Two Connector Backends** — Pure-Rust **Tiberius** (zero external drivers) or dynamic **Apache Arrow ADBC** streaming, switchable via CLI, env vars, or the Web UI.
- **Resumable Delta Lake Writes** — Incremental state persisted in both the catalog (`entries.json`) and atomic Delta `_delta_log` commit metadata, with optional ADLS Gen2 / Microsoft Fabric OneLake cloud storage targets.
- **Multiple Execution Modes** — Embedded Web UI (`start`), built-in headless daemon (`schedule`), orchestrator-friendly CLI (`extract`, `tables`), and headless Docker image for Apache Airflow / Kubernetes.

## Installation

### Prerequisites

- **Rust 1.85+** (Edition 2024; install via [rustup](https://rustup.rs/))
- Access to a SQL Server / Azure SQL database (or use Docker for headless container runs)

### Pre-Built Binaries & Container Image

Download release archives (`tar.gz` / `zip`) from [GitHub Releases](https://github.com/ArthurSteijn/rust-sql-extractor/releases), or pull the headless container image:

```bash
docker pull ghcr.io/arthursteijn/sql-extractor:0.2.0
docker run --rm ghcr.io/arthursteijn/sql-extractor:0.2.0 --help
```

### Install CLI from Source

```powershell
# Clone the repository
git clone https://github.com/ArthurSteijn/rust-sql-extractor.git
cd rust-sql-extractor

# Install with all features (MSSQL, Delta, Web UI, and ADBC runtime switching)
cargo install --path . --locked --features mssql,delta,ui,adbc

# Or build headless CLI only (MSSQL + Delta)
cargo build --release --locked --no-default-features --features mssql,delta
```

## Configuration

Set your connection string via environment variable or a local `.env` file:

```powershell
$env:MSSQL_CONN = "server=tcp:your-server.database.windows.net,1433;database=yourdb;user=user;password=pass;encrypt=true;trust_server_certificate=false;"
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

# Extract all catalog entries tagged "hourly" with 4 parallel workers
sql-extractor extract --schedule hourly --concurrency 4 --track-deletes

# Launch the Web UI (alias: `ui`) or run the headless scheduler
sql-extractor start --port 8080
sql-extractor schedule --api --port 8080
```

### Global Options

| Option | Default | Description |
|--------|---------|-------------|
| `--connection` | `$MSSQL_CONN` | Database connection string |
| `--connector` | `auto` (`$SQL_EXTRACTOR_CONNECTOR`) | Connector backend (`auto`, `tiberius`, `adbc`) |
| `--adbc-driver` | `$ADBC_DRIVER` | Explicit ADBC driver name or shared-library path |
| `--output`, `-o` | `./output` | Output directory or `abfss://` / OneLake URL |
| `--catalog-dir` | `./catalog` | Directory for persistent catalog state |

## Where Next?

- [Usage Examples](EXAMPLES.md) — Multi-level examples for CLI, Airflow/Containers, Web UI/API, and Rust library usage
- [Web UI — Catalog Editor](WEB_UI.md) — Interactive catalog, data preview, and topology switching
- [Headless Containers & Airflow Integration](AIRFLOW.md) — Docker Compose, Kubernetes `KubernetesPodOperator`, ADLS/OneLake auth, and catalog lifecycles
- [Extraction Strategies](EXTRACTION_STRATEGIES.md) & [Extraction Catalog](CATALOG.md) — Deep dives on CDC, Change Tracking, Watermarks, and `entries.json`
- [Demo Database Seeding](DEMO_SEEDING.md) — Generate ongoing incremental test traffic (`./scripts/seed-demo.ps1`)
