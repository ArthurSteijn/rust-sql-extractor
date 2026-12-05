# CLI and API

---

**Last Updated**: 2026-02-09  
**Component Type**: Documentation Index  
**Scope**: Command-line interface and Web API documentation  
**Tags**: #cli #api #web-ui #rest-api  
**Agent Keywords**: cli commands, web ui, rest api, command line, sql-extractor binary

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Command-line and Web UI interfaces for rust-sql-extractor |
| **Entry Points** | [src/bin/sql-extractor/main.rs](src/bin/sql-extractor/main.rs) |
| **Binary Name** | `sql-extractor` |
| **Key Commands** | `metadata`, `advise`, `extract`, `ui`, `schedule` |

## CLI Commands Catalog

| Command | Purpose | Documentation |
|---------|---------|---------------|
| **metadata** | Extract database metadata to JSON/CSV/Delta | [CLI-Binary](/CLI-and-API/CLI-Binary) |
| **advise** | Generate extraction recommendations | [CLI-Binary](/CLI-and-API/CLI-Binary) |
| **extract** | Extract tables to Delta/CSV/JSONL | [CLI-Binary](/CLI-and-API/CLI-Binary) |
| **ui** | Launch Web UI for catalog management | [Web-UI](/CLI-and-API/Web-UI) |
| **schedule** | Run headless scheduler for recurring jobs | [CLI-Binary](/CLI-and-API/CLI-Binary) |

## CLI Command Reference

### Global Options

```bash
sql-extractor [OPTIONS] <COMMAND>
```

| Option | Environment Variable | Default | Description |
|--------|---------------------|---------|-------------|
| `--connection <CONN>` | `MSSQL_CONN` | *(required)* | MSSQL connection string |
| `--output <DIR>` | - | `./output` | Output directory for extracted data |
| `--catalog-dir <DIR>` | - | `./catalog` | Directory for persistent catalog state |

### metadata Command

Extract database metadata (tables, columns, PKs, FKs, indexes, CDC/CT status) to specified format.

```bash
sql-extractor metadata [OPTIONS]
```

**Options**:
- `--format <FORMAT>` - Output format: `json` (default), `csv`, `delta`
- `--output <DIR>` - Output directory (overrides global)

**Examples**:
```bash
# Display as tables in console
sql-extractor metadata

# Export to JSON files
sql-extractor metadata --format json --output ./metadata

# Export to Delta Lake tables
sql-extractor metadata --format delta --output ./metadata_delta
```

**Output Files** (JSON/CSV):
- `database_metadata.json`
- `table_metadata.json`
- `column_metadata.json`
- `primary_keys.json`
- `foreign_keys.json`
- `indexes.json`
- `cdc_status.json`
- `change_tracking_status.json`

### advise Command

Generate extraction recommendations for all tables.

```bash
sql-extractor advise [OPTIONS]
```

**Options**:
- `--filter <SCHEMA>` - Filter to specific schema (e.g., `SalesLT`)

**Examples**:
```bash
# Advise all tables
sql-extractor advise

# Advise only SalesLT schema
sql-extractor advise --filter SalesLT
```

**Output**: Creates/updates `catalog/entries.json` with recommendations

### extract Command

Extract enabled tables from catalog to specified format.

```bash
sql-extractor extract [OPTIONS]
```

**Options**:
- `--tables <TABLES>` - Comma-separated list (e.g., `"SalesLT.Customer,SalesLT.Product"`)
- `--batch-size <SIZE>` - Rows per batch (default: 10000)
- `--format <FORMAT>` - Output format: `delta` (default), `csv`, `jsonl`
- `--force-full` - Force full extraction, ignore incremental state

**Examples**:
```bash
# Extract all enabled tables to Delta
sql-extractor extract

# Extract specific tables to CSV
sql-extractor extract --tables "SalesLT.Customer,SalesLT.Product" --format csv

# Force full extract (ignore CDC/CT state)
sql-extractor extract --force-full

# Extract with custom batch size
sql-extractor extract --batch-size 50000
```

**Output**: `output/{schema}.{table}/` directory with data files

### start Command

Launch Web UI server and cron scheduler for interactive catalog management.

```bash
sql-extractor start [OPTIONS]
```

**Options (alias: `ui`)**:
- `--port <PORT>` - HTTP port (default: 8080)
- `--no-open` - Don't auto-open browser

**Examples**:
```bash
# Launch UI on default port (8080) and open browser
sql-extractor start

# Launch UI on custom port without opening browser
sql-extractor start --port 3000 --no-open
```

**Features**:
- Browse and edit catalog entries
- Enable/disable tables
- View extraction run history
- Manage schedules
- Trigger on-demand extractions

### schedule Command

Run headless scheduler for recurring extraction jobs.

```bash
sql-extractor schedule [OPTIONS]
```

**Options**:
- `--api` - Enable REST API endpoints (default: disabled)
- `--port <PORT>` - HTTP port for API (default: 8080, requires `--api`)

**Examples**:
```bash
# Run scheduler without API
sql-extractor schedule

# Run scheduler with API enabled
sql-extractor schedule --api --port 8080
```

**Behavior**:
- Reads `catalog/schedules.json`
- Executes enabled schedules based on cron expressions
- Updates `last_run_at` and `next_run_at` timestamps
- Appends to `catalog/runs.json`

## Web UI Features

### Connection Management

- **Connection String**: Editable in UI settings
- **Test Connection**: Validates connectivity before operations

### Catalog Browser

- **Table List**: All tables with schema, strategy, row count, enabled status
- **Search/Filter**: By schema, table name, strategy type
- **Bulk Operations**: Enable/disable all tables in schema
- **Detail Panel**: Expandable view with columns, PK, strategy details

### Extraction Management

- **Run History**: List of past extraction runs with timestamps, duration, row counts
- **On-Demand Extract**: Trigger extractions for selected tables
- **Live Progress**: Real-time updates during extraction (future feature)

### Schedule Management

- **Create Schedule**: Name, cron expression, table selection
- **Edit Schedule**: Update name, expression, tables, enabled status
- **Delete Schedule**: Remove recurring jobs
- **Next Run Time**: Shows calculated next execution time

## REST API Endpoints

### Catalog Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/catalog` | Get all catalog entries |
| GET | `/api/catalog/:schema/:table` | Get specific entry |
| PATCH | `/api/catalog/:schema/:table` | Update entry (enabled, priority, filter, use_hashing) |
| POST | `/api/catalog/refresh` | Refresh catalog from database |
| POST | `/api/catalog/reset-state` | Reset extraction state for tables |

### Extraction Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/api/extract` | Trigger extraction for selected tables |
| GET | `/api/runs` | Get extraction run history |

### Schedule Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/schedules` | List all schedules |
| POST | `/api/schedules` | Create new schedule |
| GET | `/api/schedules/:id` | Get specific schedule |
| PATCH | `/api/schedules/:id` | Update schedule |
| DELETE | `/api/schedules/:id` | Delete schedule |

## Configuration Files

### Connection String (.env)

```env
MSSQL_CONN=Server=tcp:your-server.database.windows.net,1433;Database=yourdb;User ID=user;Password=pass;TrustServerCertificate=False;Connection Timeout=30;
```

### Catalog Structure

```
catalog/
â”œâ”€â”€ entries.json    # Table metadata and configuration
â”œâ”€â”€ runs.json       # Extraction run history
â””â”€â”€ schedules.json  # Cron job definitions
```

### Example entries.json

```json
[
  {
    "schema": "SalesLT",
    "table": "Customer",
    "primary_key_columns": ["CustomerID"],
    "row_count": 847,
    "columns": [
      { "name": "CustomerID", "data_type": "int", "is_nullable": false, "is_identity": true },
      { "name": "FirstName", "data_type": "nvarchar", "is_nullable": false, "is_identity": false }
    ],
    "strategy": {
      "Watermark": {
        "column": "ModifiedDate",
        "watermark_type": "DateTime"
      }
    },
    "recommendation_summary": "Using datetime column 'ModifiedDate' as watermark.",
    "enabled": true,
    "priority": 0,
    "custom_filter": null,
    "use_hashing": false,
    "watermark_column": "ModifiedDate",
    "last_refreshed": "2024-01-15T10:30:00Z",
    "last_extracted": "2024-01-15T11:00:00Z",
    "extraction_state": {
      "schema": "SalesLT",
      "table": "Customer",
      "last_extraction": "2024-01-15T11:00:00Z",
      "strategy_state": {
        "Watermark": {
          "last_value": "2024-01-15T10:59:30Z"
        }
      }
    }
  }
]
```

### Example schedules.json

```json
{
  "next_id": 2,
  "schedules": [
    {
      "id": 1,
      "name": "Nightly Full Sync",
      "enabled": true,
      "cron_expression": "0 2 * * *",
      "tables": ["SalesLT.Customer", "SalesLT.Product", "SalesLT.SalesOrderHeader"],
      "created_at": "2024-01-10T08:00:00Z",
      "last_run_at": "2024-01-15T02:00:00Z",
      "next_run_at": "2024-01-16T02:00:00Z"
    }
  ]
}
```

## Development Commands

```bash
# Format code
cargo fmt --all

# Lint
cargo clippy --all-targets --all-features -- -D warnings

# Unit tests (no DB required)
cargo test

# Integration tests (requires MSSQL_CONN)
cargo test --features mssql,delta,ui -- --nocapture

# Build release binary
cargo build --release --features mssql,delta,ui

# Install globally
cargo install --path . --features mssql,delta,ui
```

## Environment Variables

| Variable | Purpose | Example |
|----------|---------|---------|
| `MSSQL_CONN` | Database connection string | `Server=tcp:...` |
| `RUST_LOG` | Logging level | `debug`, `info`, `warn`, `error` |
| `TOKIO_WORKER_STACK_SIZE` | Worker thread stack size (bytes) | `16777216` (16MB) |

## Error Handling

### Common Errors

| Error | Cause | Solution |
|-------|-------|----------|
| "Connection string required" | `MSSQL_CONN` not set | Set environment variable or use `--connection` |
| "Failed to connect to database" | Invalid connection string or network issue | Verify connection string and network access |
| "No CDC capture instance found" | CDC not enabled on table | Enable CDC (see [CDC-Extraction](/Strategies/CDC-Extraction)) |
| "Permission denied" | Insufficient file system permissions | Check write permissions on output directory |
| "Stack overflow" | Wide table (100+ columns) | Already fixed: stack increased to 16MB |

## Related Documentation

- [/Home](/Home) - Project overview
- [/Components/Catalog](/Components/Catalog) - Catalog structure and management
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction engine
- [/Strategies/Strategies](/Strategies/Strategies) - Extraction strategies
