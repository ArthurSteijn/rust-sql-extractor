# CLI Binary

---

**Last Updated**: 2026-02-16  
**Component Type**: Command-Line Interface  
**Scope**: `sql-extractor` binary executable for all operations  
**Dependencies**: clap (CLI parsing), tokio (async runtime)  
**Entry Point**: [src/bin/sql-extractor/main.rs](src/bin/sql-extractor/main.rs)  
**Tags**: #cli #binary #commands #terminal  
**Agent Keywords**: sql-extractor, command line, metadata command, advise command, extract command, ui command, schedule command

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Binary Name** | `sql-extractor` |
| **Commands** | `metadata`, `advise`, `extract`, `start`, `schedule` |
| **Configuration** | Environment variables, command-line flags |
| **Build Command** | `cargo build --release --features mssql,delta,ui` |
| **Installation** | `cargo install --path . --features mssql,delta,ui` |

## Overview

The **sql-extractor** CLI is the primary interface for rust-sql-extractor. It provides commands for metadata discovery, extraction strategy recommendation, data extraction, and Web UI management.

**Commands**:
1. **metadata** - Discover database schema
2. **advise** - Recommend extraction strategies
3. **extract** - Extract data to files
4. **start** - Launch Web UI
5. **schedule** - Run scheduled extractions

## Global Options

Available for all commands:

```
sql-extractor [OPTIONS] <COMMAND>

Global Options:
  -c, --connection <CONNECTION>     MSSQL connection string (or set MSSQL_CONN env var)
      --catalog-dir <CATALOG_DIR>   Catalog directory [default: ./catalog]
      --output <OUTPUT>              Output directory [default: ./output]
  -h, --help                         Print help
  -V, --version                      Print version
```

### Connection String

**Environment Variable** (recommended):
```bash
export MSSQL_CONN="server=tcp:localhost,1433;database=AdventureWorksLT;IntegratedSecurity=true;TrustServerCertificate=true"
sql-extractor metadata
```

**Command-Line Flag**:
```bash
sql-extractor --connection "server=tcp:localhost,1433;..." metadata
```

**Priority**: `--connection` flag > `MSSQL_CONN` env var > Error

### Catalog Directory

Default: `./catalog`

**Custom Location**:
```bash
sql-extractor --catalog-dir /data/catalog advise
```

**Files Created**:
```
./catalog/
â”œâ”€â”€ entries.json      # Catalog entries
â”œâ”€â”€ runs.json         # Extraction history
â””â”€â”€ schedules.json    # Scheduled jobs
```

### Output Directory

Default: `./output`

**Custom Location**:
```bash
sql-extractor --output /data/lake extract
```

**Structure**:
```
./output/
â”œâ”€â”€ SalesLT.Customer/
â”‚   â”œâ”€â”€ part-*.parquet
â”‚   â””â”€â”€ _delta_log/
â”œâ”€â”€ SalesLT.Product/
â”‚   â””â”€â”€ ...
```

## Commands

### metadata - Discover Database Schema

**Purpose**: Extract metadata from all tables in the database

**Syntax**:
```bash
sql-extractor metadata [OPTIONS]

Options:
      --format <FORMAT>  Output format: table|json|csv [default: table]
  -h, --help             Print help
```

**Examples**:

**Table Format** (human-readable):
```bash
sql-extractor metadata
```
Output:
```
Schema    Table                  Columns  PK         Rows
SalesLT   Customer               10       CustomerID 847
SalesLT   Product                15       ProductID  295
SalesLT   SalesOrderHeader       24       SalesOrderID 32
```

**JSON Format** (machine-readable):
```bash
sql-extractor metadata --format json > metadata.json
```
Output:
```json
[
  {
    "schema": "SalesLT",
    "table": "Customer",
    "columns": [
      {
        "name": "CustomerID",
        "sql_type": "int",
        "nullable": false
      },
      ...
    ],
    "primary_key_columns": ["CustomerID"],
    "row_count": 847
  }
]
```

**CSV Format**:
```bash
sql-extractor metadata --format csv > metadata.csv
```
Output:
```csv
schema,table,column_name,data_type,is_nullable,is_primary_key
SalesLT,Customer,CustomerID,int,NO,YES
SalesLT,Customer,FirstName,nvarchar,NO,NO
```

**Use Cases**:
- Discover database structure
- Document schema for data catalog
- Plan extraction strategies
- Generate data dictionary

---

### advise - Recommend Extraction Strategies

**Purpose**: Analyze tables and recommend optimal extraction strategies (CDC, Change Tracking, Watermark, Full)

**Syntax**:
```bash
sql-extractor advise [OPTIONS]

Options:
      --filter <FILTER>  Regex filter for table names
  -h, --help             Print help
```

**Examples**:

**Analyze All Tables**:
```bash
sql-extractor advise
```
Output:
```
Analyzing tables...
âœ“ SalesLT.Customer: CDC [dbo_Customer] - Recommending CDC with capture instance 'dbo_Customer'
âœ“ SalesLT.Product: Watermark [ModifiedDate] - Using datetime column 'ModifiedDate' as watermark
âœ“ SalesLT.ProductCategory: Full Extract - No incremental metadata found

Catalog updated: 41 tables
Catalog saved to: ./catalog/entries.json
```

**Filter by Pattern**:
```bash
sql-extractor advise --filter "^SalesLT\.(Customer|Product)$"
```
Only analyzes `SalesLT.Customer` and `SalesLT.Product`

**Filter by Schema**:
```bash
sql-extractor advise --filter "^Sales\."
```
Only analyzes tables in `Sales` schema

**What It Does**:
1. Queries database for CDC, Change Tracking, watermark columns
2. Recommends optimal strategy per table
3. Creates/updates `catalog/entries.json` with recommendations
4. Preserves user customizations (enabled, priority, custom filters)

**After Running**:
- Review `catalog/entries.json`
- Edit `enabled`, `priority`, `custom_filter` fields as needed
- Run `extract` command to execute extractions

---

### extract - Extract Data

**Purpose**: Extract data from enabled tables according to catalog configuration

**Syntax**:
```bash
sql-extractor extract [OPTIONS]

Options:
      --tables <TABLES>        Comma-separated list of tables (Schema.Table format)
      --batch-size <SIZE>      Batch size for extraction [default: 10000]
      --format <FORMAT>        Output format: delta|csv|jsonl [default: delta]
  -h, --help                   Print help
```

**Examples**:

**Extract All Enabled Tables**:
```bash
sql-extractor extract
```
Output:
```
Loading catalog from ./catalog
Found 41 tables (15 enabled)

[1/15] Extracting SalesLT.Customer (CDC)...
  âœ“ Extracted 847 rows (1.2s)
  
[2/15] Extracting SalesLT.Product (Watermark: ModifiedDate)...
  âœ“ Extracted 23 rows (0.5s)
  
[3/15] Extracting SalesLT.SalesOrderHeader (CDC)...
  âœ“ Extracted 1,234 rows (3.2s)

Summary:
  Total tables: 15
  Successful: 15
  Failed: 0
  Total rows: 45,321
  Duration: 32.5s
```

**Extract Specific Tables**:
```bash
sql-extractor extract --tables SalesLT.Customer,SalesLT.Product
```

**Custom Batch Size**:
```bash
sql-extractor extract --batch-size 50000
```
Larger batches = fewer roundtrips, more memory

**CSV Output**:
```bash
sql-extractor extract --format csv
```
Output: `./output/SalesLT.Customer.csv`, `./output/SalesLT.Product.csv`

**JSONL Output**:
```bash
sql-extractor extract --format jsonl
```
Output: `./output/SalesLT.Customer.jsonl` (newline-delimited JSON)

**First Run Behavior**:
- Performs full table extraction
- Captures state (LSN, version, watermark) for incremental runs

**Subsequent Run Behavior**:
- Incremental extraction based on saved state
- Only extracts changed rows (CDC, Change Tracking, Watermark)
- Full extract for tables without incremental strategy

---

### start - Launch Web UI

**Purpose**: Start the Web UI server for catalog management, manual extraction, and scheduling

**Syntax**:
```bash
sql-extractor start [OPTIONS]

Options:
      --port <PORT>      HTTP port [default: 3000]
      --no-open          Don't open browser automatically
  -h, --help             Print help
```

**Requires**: `ui` feature flag
```bash
cargo build --features mssql,delta,ui
```

**Examples**:

**Start Server** (default port 3000):
```bash
sql-extractor start
```
Output:
```
Starting Web UI server...
Catalog loaded: 41 tables
Schedule loaded: 3 schedules
Server listening on http://localhost:3000
Opening browser...
```

**Custom Port**:
```bash
sql-extractor start --port 8080
```
Server on `http://localhost:8080`

**Don't Open Browser**:
```bash
sql-extractor start --no-open
```
Server starts but browser doesn't open automatically

**Web UI Features**:
- View/edit catalog entries
- Enable/disable tables
- Set extraction priority
- Add custom filters
- Trigger manual extractions
- Create/edit schedules
- View extraction history

**API Endpoints**:
- `GET /api/catalog` - List catalog entries
- `PATCH /api/catalog/:id` - Update entry
- `POST /api/extract` - Trigger extraction
- `GET /api/schedules` - List schedules
- `POST /api/schedules` - Create schedule
- `GET /api/runs` - Extraction history

See [Web-UI documentation](/CLI-and-API/Web-UI) for details.

---

### schedule - Execute Scheduled Extractions

**Purpose**: Run the scheduler daemon that monitors cron schedules and executes extractions

**Syntax**:
```bash
sql-extractor schedule [OPTIONS]

Options:
      --api              Enable API server alongside scheduler
      --port <PORT>      API port (if --api enabled) [default: 3000]
  -h, --help             Print help
```

**Requires**: `ui` feature flag
```bash
cargo build --features mssql,delta,ui
```

**Examples**:

**Run Scheduler Only**:
```bash
sql-extractor schedule
```
Output:
```
Scheduler starting...
Loaded 3 schedules
- Schedule 1: "Nightly Full Sync" (0 2 * * *) - Next run: 2024-01-16 02:00:00
- Schedule 2: "Hourly CDC" (0 * * * *) - Next run: 2024-01-15 11:00:00

Scheduler running (Ctrl+C to stop)
```

**Run Scheduler + API**:
```bash
sql-extractor schedule --api
```
Output:
```
Scheduler starting...
API server starting on http://localhost:3000...
Scheduler running (Ctrl+C to stop)
```

**How It Works**:
1. Loads `catalog/schedules.json`
2. Evaluates cron expressions every 60 seconds
3. Triggers extractions when schedule matches current time
4. Updates `last_run_at` and `next_run_at` in schedules
5. Logs execution results

**Schedule Format**:
```json
{
  "id": 1,
  "name": "Nightly Full Sync",
  "enabled": true,
  "cron_expression": "0 2 * * *",
  "tables": [
    ["SalesLT", "Customer"],
    ["SalesLT", "Product"]
  ],
  "last_run_at": "2024-01-15T02:00:00Z",
  "next_run_at": "2024-01-16T02:00:00Z"
}
```

**Production Deployment**:
```bash
# Run as systemd service
[Unit]
Description=SQL Extractor Scheduler
After=network.target

[Service]
Type=simple
User=sqlextractor
WorkingDirectory=/opt/sql-extractor
ExecStart=/usr/local/bin/sql-extractor schedule
Restart=always

[Install]
WantedBy=multi-user.target
```

## Configuration Files

### .env File

**Location**: Project root

**Example**:
```bash
# Database connection
MSSQL_CONN=server=tcp:localhost,1433;database=AdventureWorksLT;user=sa;password=YourPassword;TrustServerCertificate=true

# Logging
RUST_LOG=info

# CLI defaults (optional)
CATALOG_DIR=./catalog
OUTPUT_DIR=./output
```

### Catalog Files

**entries.json** - Table metadata and user configuration
```json
[
  {
    "schema": "SalesLT",
    "table": "Customer",
    "primary_key_columns": ["CustomerID"],
    "strategy": {"Cdc": {"capture_instance": "dbo_Customer"}},
    "enabled": true,
    "priority": 10,
    "custom_filter": null,
    "use_hashing": false,
    "last_extracted": "2024-01-15T10:00:00Z",
    "extraction_state": { ... }
  }
]
```

**schedules.json** - Cron schedules
```json
{
  "next_id": 3,
  "schedules": [
    {
      "id": 1,
      "name": "Hourly Sync",
      "enabled": true,
      "cron_expression": "0 * * * *",
      "tables": [["SalesLT", "Customer"]],
      "last_run_at": "2024-01-15T10:00:00Z",
      "next_run_at": "2024-01-15T11:00:00Z"
    }
  ]
}
```

**runs.json** - Extraction history
```json
[
  {
    "id": "run-1705320000",
    "started_at": "2024-01-15T10:00:00Z",
    "finished_at": "2024-01-15T10:05:23Z",
    "tables": [
      {
        "schema": "SalesLT",
        "table": "Customer",
        "rows_extracted": 847,
        "status": "Success"
      }
    ]
  }
]
```

## Building

### Development Build

```bash
cargo build --features mssql,delta,ui
./target/debug/sql-extractor --help
```

### Release Build

```bash
cargo build --release --features mssql,delta,ui
./target/release/sql-extractor --help
```

**Binary Size**: ~20 MB (release, stripped)

### Install Globally

```bash
cargo install --path . --features mssql,delta,ui
sql-extractor --help
```

### Cross-Platform Build

**Linux**:
```bash
cargo build --release --target x86_64-unknown-linux-gnu
```

**Windows**:
```bash
cargo build --release --target x86_64-pc-windows-msvc
```

**macOS**:
```bash
cargo build --release --target x86_64-apple-darwin
```

## Runtime Configuration

### Thread Stack Size

**Default**: 2MB per thread
**Configured**: 16MB (for wide tables with 100+ columns)

```rust
let runtime = tokio::runtime::Builder::new_multi_thread()
    .thread_stack_size(16 * 1024 * 1024) // 16MB
    .enable_all()
    .build()?;
```

**Why**: Prevents stack overflow when processing batches with many columns and large string values

### Logging

**Set Log Level**:
```bash
RUST_LOG=debug sql-extractor extract
```

**Levels**: `error`, `warn`, `info`, `debug`, `trace`

**Module-Specific**:
```bash
RUST_LOG=sql_extractor=debug,tiberius=warn sql-extractor extract
```

## Error Handling

### Connection Errors

```
Error: Connection failed
  Caused by: Failed to connect to server
```

**Fix**: Check connection string, server accessibility, credentials

### Missing Features

```
Error: Feature 'ui' not enabled
```

**Fix**: Rebuild with feature flags:
```bash
cargo build --features mssql,delta,ui
```

### Permission Errors

```
Error: Access denied on table SalesLT.Customer
```

**Fix**: Grant SELECT permission
```sql
GRANT SELECT ON SalesLT.Customer TO [user];
```

## Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Success |
| 1 | Command failed (general error) |
| 2 | Invalid arguments |
| 130 | Terminated by Ctrl+C (SIGINT) |

## Dependencies

### Build Dependencies
- **clap** v4 - CLI parsing
- **tokio** - Async runtime
- **anyhow** - Error handling
- **tracing** - Logging
- **dotenvy** - .env file loading

### Feature Dependencies
- **mssql**: tiberius, tokio-util
- **delta**: deltalake
- **ui**: axum, tower-http, tokio-cron-scheduler

## Related Documentation

- [/CLI-and-API/CLI-and-API](/CLI-and-API/CLI-and-API) - Command overview
- [/CLI-and-API/Web-UI](/CLI-and-API/Web-UI) - Web interface documentation
- [/Components/Catalog](/Components/Catalog) - Catalog file format
- [/Components/Schedule](/Components/Schedule) - Schedule configuration
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction logic
