# Web UI

---

**Last Updated**: 2026-02-16  
**Component Type**: Web Interface  
**Scope**: Browser-based UI for catalog management, extraction, and scheduling  
**Dependencies**: axum (web framework), tower-http (HTTP middleware), tokio-cron-scheduler  
**Entry Point**: `sql-extractor start` command  
**Tags**: #web-ui #api #browser #ui #rest-api  
**Agent Keywords**: web ui, http api, catalog editor, manual extraction, schedule management, REST endpoints

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Access** | `http://localhost:3000` (default) |
| **Start Command** | `sql-extractor start [--port PORT]` |
| **API Base** | `/api` |
| **Feature Flag** | `ui` |
| **Framework** | axum (Rust web framework) |

## Overview

The **Web UI** provides a browser-based interface for managing rust-sql-extractor operations. It offers catalog editing, manual extraction triggering, schedule management, and extraction history viewingâ€”all without needing to edit JSON files directly.

**Features**:
- ðŸ“Š Catalog Management: View, edit, enable/disable tables
- ðŸ”„ Manual Extraction: Trigger extractions on-demand
- â° Schedule Management: Create/edit cron-based schedules
- ðŸ“ˆ Extraction History: View past run summaries
- ðŸ”Œ REST API: Full programmatic access

**Architecture**:
- **Backend**: axum web server (Rust)
- **Frontend**: Static HTML/JavaScript (served from binary)
- **State**: Shared in-memory catalog with file persistence

## Starting the Web UI

### Basic Start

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

**Default Behavior**:
- Port 3000
- Auto-opens browser
- Loads catalog from `./catalog`
- Loads output config from `./output`

### Custom Port

```bash
sql-extractor start --port 8080
```
Access at: `http://localhost:8080`

### No Auto-Browser

```bash
sql-extractor start --no-open
```
Server starts but doesn't open browser automatically.

### Custom Catalog/Output

```bash
sql-extractor --catalog-dir /data/catalog --output /data/lake start
```

## Web UI Features

### 1. Catalog Browser

**URL**: `http://localhost:3000/catalog`

**Features**:
- View all tables with metadata (schema, row count, strategy)
- Filter tables by name/schema
- Sort by priority, last extraction time, row count
- Quick enable/disable toggle
- Bulk operations (enable multiple, set priority)

**Table Columns**:
- **Schema.Table**: Full table name
- **Strategy**: Recommended extraction strategy (CDC, CT, Watermark, Full)
- **Enabled**: Toggle extraction inclusion
- **Priority**: Extraction order (higher first)
- **Row Count**: Estimated rows from `sys.partitions`
- **Last Extracted**: Timestamp of last successful extraction
- **Actions**: Edit, Extract, View History

### 2. Catalog Entry Editor

**URL**: `http://localhost:3000/catalog/:id/edit`

**Editable Fields**:
- **Enabled**: Enable/disable extraction
- **Priority**: Integer (0-999, higher = earlier)
- **Custom Filter**: SQL WHERE clause (without "WHERE")
- **Use Hashing**: Enable hash-based merge
- **Watermark Column**: Override auto-detected watermark
- **Strategy Override**: Force specific strategy

**Example Form**:
```
Table: SalesLT.Customer
Primary Key: CustomerID

[x] Enabled
Priority: [  10  ]
Custom Filter: [ IsActive = 1 AND CreatedDate >= '2024-01-01'  ]
[x] Use Hashing (hash-based deduplication)
Watermark Column: [ ModifiedDate â–¼ ]
Strategy: [ CDC (dbo_Customer) â–¼ ]

[Save] [Cancel]
```

**Save Behavior**:
- Updates `catalog/entries.json`
- Preserves extraction state
- Validates SQL filter syntax (optional)

### 3. Manual Extraction

**URL**: `http://localhost:3000/extract`

**Features**:
- Select tables to extract
- Set extraction options (batch size, format)
- Real-time progress updates
- View extraction results

**Extraction Form**:
```
Select Tables:
[x] SalesLT.Customer (CDC, 847 rows)
[x] SalesLT.Product (Watermark, 295 rows)
[ ] SalesLT.ProductCategory (Full, 41 rows)

Options:
Batch Size: [ 10000 â–¼ ]
Output Format: [ Delta â–¼ ] (Delta, CSV, JSONL)

[Extract Selected]
```

**Progress Display**:
```
Extraction in progress...

[1/2] SalesLT.Customer (CDC)
  âœ“ Extracted 847 rows in 1.2s

[2/2] SalesLT.Product (Watermark: ModifiedDate)
  âœ“ Extracted 23 rows in 0.5s

Summary:
  Total: 870 rows
  Duration: 1.7s
  Status: Success

[View Output] [Back to Catalog]
```

### 4. Schedule Management

**URL**: `http://localhost:3000/schedules`

**Features**:
- List all schedules
- Create new schedules
- Edit cron expressions
- Enable/disable schedules
- View schedule history
- Manual trigger (run now)

**Schedule List**:
```
ID  Name                Cron         Tables  Next Run              Status
1   Nightly Full Sync   0 2 * * *    3       2024-01-16 02:00:00   Enabled
2   Hourly CDC          0 * * * *    12      2024-01-15 11:00:00   Enabled
3   Weekly Report       0 0 * * 0    5       2024-01-21 00:00:00   Disabled

[+ New Schedule]
```

### 5. Schedule Editor

**URL**: `http://localhost:3000/schedules/:id/edit`

**Form**:
```
Name: [ Hourly CDC Sync                    ]

Cron Expression: [ 0 * * * * â–¼ ]
  Help: min hour dom month dow
  Examples: 0 2 * * * (daily 2am), */15 * * * * (every 15 min)

Tables:
  [x] SalesLT.Customer
  [x] SalesLT.Product
  [x] Sales.Orders
  [ ] SalesLT.ProductCategory
  
[x] Enabled

Next Run: 2024-01-15 11:00:00 UTC
Last Run: 2024-01-15 10:00:00 UTC (870 rows extracted)

[Save] [Delete] [Cancel]
```

### 6. Extraction History

**URL**: `http://localhost:3000/history`

**Features**:
- View past extraction runs
- Filter by date range, table, status
- Export to CSV
- Drill-down to run details

**History List**:
```
Run ID             Started              Duration  Tables  Rows     Status
run-1705320000     2024-01-15 10:00:00  5.2s      15      45,321   Success
run-1705316400     2024-01-15 09:00:00  4.8s      15      12,456   Success
run-1705312800     2024-01-15 08:00:00  5.1s      15      8,932    Success
run-1705309200     2024-01-15 07:00:00  6.7s      15      19,234   Partial (1 failed)

[Export CSV]
```

**Run Details**:
```
Run: run-1705320000
Started: 2024-01-15 10:00:00 UTC
Finished: 2024-01-15 10:05:23 UTC
Duration: 5.2 seconds

Tables Extracted:
Schema.Table             Strategy    Rows    Duration  Status
SalesLT.Customer         CDC         847     1.2s      Success
SalesLT.Product          Watermark   23      0.5s      Success
Sales.Orders             CDC         1,234   3.2s      Success
...

[Back to History]
```

### 7. Data Preview Modal

**Trigger**: Click "Preview" on any table in catalog browser

**Features**:
- View sample rows from source table
- Configurable limit (default 10, max 1000)
- Shows column names and data types
- Displays total row count context

**Modal Content**:
```
Data Preview: SalesLT.Customer (847 rows total)

Columns: CustomerID (int), FirstName (nvarchar), LastName (nvarchar), Email (nvarchar)

[Limit: 10 â–¼] [Load More]

| CustomerID | FirstName  | LastName | Email                      |
|-----------|----------|----------|-----------------------------|
| 1         | Alice     | Smith    | alice@adventure-works.com   |
| 2         | Bob       | Jones    | bob@adventure-works.com     |
| 3         | Charlie   | Brown    | charlie@adventure-works.com |
| ...       | ...       | ...      | ...                         |

Showing 3 of 847 rows

[Export as CSV] [Close]
```

**Use Cases**:
- Quick data validation before extraction
- Verify data quality and sample content
- Check for unexpected nulls or formats

### 8. Row Count Comparison View

**Trigger**: Click "Compare" on any table or use "Compare All" button

**Individual Comparison**:
```
Row Count Comparison: SalesLT.Customer

Source (MSSQL):        847 rows
Delta Table:           847 rows

Status: âœ" IN SYNC
Extracted: 2024-01-15 10:00:00 UTC
File Size: 125 KB (3 parquet files)

[Last Extraction Details]
Duration: 1.2 seconds
Method: CDC
Batches: 1

[Refresh Comparison] [Close]
```

**Bulk Comparison View**:
```
Row Count Comparison: All Tables

Schema.Table                   Source    Delta     Status           Last Extracted
SalesLT.Customer              847       847       âœ" In Sync       2024-01-15 10:00:00
SalesLT.Product               295       295       âœ" In Sync       2024-01-15 10:05:00
SalesLT.ProductCategory       41        41        âœ" In Sync       2024-01-15 10:08:00
SalesLT.ProductDescription    3149      3149      âœ" In Sync       2024-01-15 10:15:00
Sales.Orders                  32000     31998     â"˜ Out of Sync    2024-01-15 09:30:00

Summary: 14/15 tables in sync, 1 out of sync

[Refresh All] [Export Report]
```

**Mismatch Indicators**:
- âœ" **In Sync**: Row counts match exactly
- â"˜ **Out of Sync**: Row counts differ (may require re-extraction)
- â"» **Never Extracted**: Delta table is empty

### 9. Progress Tracking in Extraction Runs

**Location**: Extraction history entries show per-table progress

**In-Progress Display**:
```
Run: run-1705324800
Status: In Progress (started 2 seconds ago)

[1/15] SalesLT.Customer (CDC)
  Progress: 45 / 847 rows (5.3%)
  Duration: 1.2s
  Batches: 1/1

[2/15] SalesLT.Product (Watermark)
  âŒ Pending (queued)

Overall: 45 / 47,321 rows extracted (0.1%)
Time Remaining: ~25 seconds estimated
```

**Completed Run Display**:
```
Run: run-1705320000
Status: Success (completed 2024-01-15 10:05:23 UTC)

[1/15] SalesLT.Customer (CDC)           847 rows    1.2s    âœ" Success
[2/15] SalesLT.Product (Watermark)      295 rows    2.1s    âœ" Success
[3/15] SalesLT.ProductCategory (Full)   41 rows     0.8s    âœ" Success
...

Summary:
  Total Rows: 45,321
  Duration: 5.2 seconds
  Success Rate: 100% (15/15 tables)
```

**Progress Tracking Details**:
- Real-time batch count updates
- Estimated time remaining based on throughput
- Per-table extraction speed (rows/sec)
- Overall completion percentage
- Failure management (retry counts for failed tables)

## REST API

### Base URL

```
http://localhost:3000/api
```

### Authentication

**Current**: None (local development)
**Future**: API key or OAuth2

### Endpoints

#### Catalog Endpoints

**GET /api/catalog** - List all catalog entries
```bash
curl http://localhost:3000/api/catalog
```
Response:
```json
[
  {
    "schema": "SalesLT",
    "table": "Customer",
    "primary_key_columns": ["CustomerID"],
    "strategy": {"Cdc": {"capture_instance": "dbo_Customer"}},
    "enabled": true,
    "priority": 10,
    "row_count": 847,
    "last_extracted": "2024-01-15T10:00:00Z"
  }
]
```

**GET /api/catalog/:schema/:table** - Get specific entry
```bash
curl http://localhost:3000/api/catalog/SalesLT/Customer
```

**PATCH /api/catalog/:schema/:table** - Update entry
```bash
curl -X PATCH http://localhost:3000/api/catalog/SalesLT/Customer \
  -H "Content-Type: application/json" \
  -d '{
    "enabled": false,
    "priority": 5,
    "custom_filter": "IsActive = 1"
  }'
```

**POST /api/catalog/refresh** - Refresh catalog from database
```bash
curl -X POST http://localhost:3000/api/catalog/refresh
```
Runs `advise` command to update recommendations.

**POST /api/catalog/reset-state** - Reset extraction state
```bash
curl -X POST http://localhost:3000/api/catalog/reset-state \
  -H "Content-Type: application/json" \
  -d '{
    "preserve_config": true
  }'
```
Clears extraction state (LSN, version, watermark) for all tables. If `preserve_config` is false, also resets enabled/priority/custom_filter.

**PATCH /api/catalog/schema/:schema** - Bulk update schema
```bash
curl -X PATCH http://localhost:3000/api/catalog/schema/SalesLT \
  -H "Content-Type: application/json" \
  -d '{
    "enabled": true
  }'
```
Bulk enable/disable all tables in a schema.

**GET /api/catalog/:schema/:table/preview** - Preview table data
```bash
curl http://localhost:3000/api/catalog/SalesLT/Customer/preview?limit=10
```
Query params:
- `limit`: Max rows to return (default 10, max 1000)

Response:
```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "columns": ["CustomerID", "FirstName", "LastName", "Email"],
  "rows": [
    [1, "Alice", "Smith", "alice@example.com"],
    [2, "Bob", "Jones", "bob@example.com"]
  ],
  "row_count": 2,
  "total_rows": 847
}
```

**GET /api/catalog/:schema/:table/compare** - Compare source vs Delta
```bash
curl http://localhost:3000/api/catalog/SalesLT/Customer/compare
```
Response:
```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "source_row_count": 847,
  "delta_row_count": 847,
  "delta_file_count": 3,
  "delta_size_bytes": 125440,
  "match": true
}
```

**GET /api/catalog/compare-all** - Compare all tables
```bash
curl http://localhost:3000/api/catalog/compare-all
```
Response:
```json
{
  "comparisons": [
    {
      "schema": "SalesLT",
      "table": "Customer",
      "source_row_count": 847,
      "delta_row_count": 847,
      "match": true
    },
    {
      "schema": "SalesLT",
      "table": "Product",
      "source_row_count": 295,
      "delta_row_count": 290,
      "match": false
    }
  ],
  "total_tables": 15,
  "matched": 14,
  "mismatched": 1
}
```

#### Extraction Endpoints

**POST /api/extract** - Trigger manual extraction
```bash
curl -X POST http://localhost:3000/api/extract \
  -H "Content-Type: application/json" \
  -d '{
    "tables": ["SalesLT.Customer", "SalesLT.Product"],
    "batch_size": 10000,
    "format": "delta"
  }'
```
Response:
```json
{
  "run_id": "run-1705320000",
  "status": "running",
  "tables": ["SalesLT.Customer", "SalesLT.Product"]
}
```

**GET /api/extract/:run_id** - Get extraction status
```bash
curl http://localhost:3000/api/extract/run-1705320000
```
Response:
```json
{
  "run_id": "run-1705320000",
  "status": "success",
  "started_at": "2024-01-15T10:00:00Z",
  "finished_at": "2024-01-15T10:05:23Z",
  "rows_extracted": 870,
  "tables": [
    {
      "schema": "SalesLT",
      "table": "Customer",
      "rows": 847,
      "status": "success"
    }
  ]
}
```

#### Schedule Endpoints

**GET /api/schedules** - List all schedules
```bash
curl http://localhost:3000/api/schedules
```

**GET /api/schedules/:id** - Get specific schedule
```bash
curl http://localhost:3000/api/schedules/1
```

**POST /api/schedules** - Create schedule
```bash
curl -X POST http://localhost:3000/api/schedules \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Daily Sync",
    "cron_expression": "0 3 * * *",
    "tables": ["SalesLT.Customer", "SalesLT.Product"]
  }'
```

**PATCH /api/schedules/:id** - Update schedule
```bash
curl -X PATCH http://localhost:3000/api/schedules/1 \
  -H "Content-Type: application/json" \
  -d '{
    "enabled": false
  }'
```

**DELETE /api/schedules/:id** - Delete schedule
```bash
curl -X DELETE http://localhost:3000/api/schedules/1
```

**POST /api/schedules/:id/run** - Trigger schedule immediately
```bash
curl -X POST http://localhost:3000/api/schedules/1/run
```

#### History Endpoints

**GET /api/runs** - List extraction history
```bash
curl http://localhost:3000/api/runs?limit=10
```
Query params:
- `limit`: Max results (default 50)
- `offset`: Pagination offset
- `status`: Filter by status (success, failed, partial)
- `table`: Filter by table name

**GET /api/runs/:id** - Get run details
```bash
curl http://localhost:3000/api/runs/run-1705320000
```

## Application State

### Shared State Structure

```rust
pub struct AppState {
    pub connection_string: Option<String>,
    pub catalog_dir: PathBuf,
    pub output_dir: PathBuf,
    pub catalog: Arc<RwLock<Catalog>>,
    pub schedule_store: Arc<RwLock<ScheduleStore>>,
    pub connector: Option<Arc<dyn Connector>>,
}
```

**Thread Safety**: `Arc<RwLock<...>>` for concurrent access

**Lifecycle**:
1. Loaded on server start
2. Shared across all HTTP handlers
3. Persisted to disk on updates
4. Reloaded on refresh operations

## CORS Configuration

**Enabled**: Yes (for frontend development)

**Allowed Origins**: `*` (development mode)

**Allowed Methods**: `GET`, `POST`, `PATCH`, `DELETE`, `OPTIONS`

**Allowed Headers**: `Content-Type`, `Authorization`

**Production**: Configure restrictive CORS for security

## Frontend Development

### Static Files

**Location**: Embedded in binary (via `include_dir!`)

**Fallback**: `ui/` directory during development

**Build Process**:
```bash
# Frontend assets bundled into binary
cargo build --release --features ui

# Frontend served from embedded resources
./target/release/sql-extractor start
```

### Frontend Structure

```
ui/
â”œâ”€â”€ index.html          # Main page
â”œâ”€â”€ catalog.html        # Catalog browser
â”œâ”€â”€ schedules.html      # Schedule manager
â”œâ”€â”€ history.html        # Extraction history
â”œâ”€â”€ css/
â”‚   â””â”€â”€ styles.css
â”œâ”€â”€ js/
â”‚   â”œâ”€â”€ catalog.js      # Catalog API client
â”‚   â”œâ”€â”€ schedules.js    # Schedule API client
â”‚   â””â”€â”€ common.js       # Shared utilities
â””â”€â”€ assets/
    â””â”€â”€ logo.png
```

### API Client Example

```javascript
// JavaScript API client (ui/js/catalog.js)
async function getCatalog() {
    const response = await fetch('/api/catalog');
    if (!response.ok) {
        throw new Error(`HTTP ${response.status}: ${response.statusText}`);
    }
    return await response.json();
}

async function updateEntry(schema, table, updates) {
    const response = await fetch(`/api/catalog/${schema}/${table}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(updates)
    });
    return await response.json();
}

async function triggerExtraction(tables, options) {
    const response = await fetch('/api/extract', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({tables, ...options})
    });
    return await response.json();
}
```

## Security Considerations

### Development Mode

**Current**:
- No authentication
- CORS allows all origins
- Local access only (`localhost`)

**Suitable For**: Development, single-user setups

### Production Recommendations

1. **Authentication**: Add API key or OAuth2
   ```rust
   async fn auth_middleware(req: Request, next: Next) -> Response {
       let api_key = req.headers().get("X-API-Key");
       match validate_api_key(api_key) {
           Ok(_) => next.run(req).await,
           Err(_) => (StatusCode::UNAUTHORIZED, "Invalid API key").into_response(),
       }
   }
   ```

2. **CORS Restriction**:
   ```rust
   let cors = CorsLayer::new()
       .allow_origin("https://yourdomain.com".parse::<HeaderValue>().unwrap())
       .allow_methods([Method::GET, Method::POST]);
   ```

3. **HTTPS**: Use reverse proxy (nginx, Caddy)
   ```
   server {
       listen 443 ssl;
       server_name sql-extractor.example.com;
       
       location / {
           proxy_pass http://localhost:3000;
       }
   }
   ```

4. **Rate Limiting**: Prevent abuse
   ```rust
   let rate_limit = tower::ServiceBuilder::new()
       .layer(RateLimitLayer::new(100, Duration::from_secs(60)));
   ```

## Monitoring & Observability

### Logging

```bash
# Enable debug logs for API
RUST_LOG=sql_extractor::api=debug sql-extractor start
```

**Log Examples**:
```
[INFO] API server starting on http://localhost:3000
[DEBUG] GET /api/catalog - 200 OK (5ms)
[INFO] Extraction triggered: SalesLT.Customer
[DEBUG] PATCH /api/catalog/SalesLT/Customer - 200 OK (12ms)
[ERROR] Failed to refresh catalog: Connection timeout
```

### Metrics (Future)

Integration with Prometheus/Grafana:
- Request count by endpoint
- Response time percentiles
- Extraction success/failure rates
- Active extractions count

## Deployment

### Systemd Service

```ini
[Unit]
Description=SQL Extractor Web UI
After=network.target

[Service]
Type=simple
User=sqlextractor
WorkingDirectory=/opt/sql-extractor
Environment="MSSQL_CONN=server=..."
Environment="RUST_LOG=info"
ExecStart=/usr/local/bin/sql-extractor start --port 3000 --no-open
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

**Commands**:
```bash
sudo systemctl enable sql-extractor-ui
sudo systemctl start sql-extractor-ui
sudo systemctl status sql-extractor-ui
```

### Docker Container

```dockerfile
FROM rust:1.75-slim AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --features mssql,delta,ui

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y libssl3 ca-certificates
COPY --from=builder /app/target/release/sql-extractor /usr/local/bin/
EXPOSE 3000
CMD ["sql-extractor", "start", "--port", "3000", "--no-open"]
```

**Run**:
```bash
docker build -t sql-extractor-ui .
docker run -p 3000:3000 \
  -e MSSQL_CONN="server=..." \
  -v ./data:/data \
  sql-extractor-ui
```

### Kubernetes Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: sql-extractor-ui
spec:
  replicas: 1
  selector:
    matchLabels:
      app: sql-extractor-ui
  template:
    metadata:
      labels:
        app: sql-extractor-ui
    spec:
      containers:
      - name: ui
        image: sql-extractor-ui:latest
        ports:
        - containerPort: 3000
        env:
        - name: MSSQL_CONN
          valueFrom:
            secretKeyRef:
              name: sql-extractor-secret
              key: connection-string
        volumeMounts:
        - name: data
          mountPath: /data
      volumes:
      - name: data
        persistentVolumeClaim:
          claimName: sql-extractor-data

---
apiVersion: v1
kind: Service
metadata:
  name: sql-extractor-ui
spec:
  selector:
    app: sql-extractor-ui
  ports:
  - port: 80
    targetPort: 3000
  type: LoadBalancer
```

## Troubleshooting

### Port Already in Use

```
Error: Address already in use (os error 48)
```

**Fix**: Use different port
```bash
sql-extractor start --port 8080
```

### Catalog Not Loading

```
[WARN] Failed to load catalog: No such file or directory
```

**Fix**: Initialize catalog
```bash
sql-extractor advise
sql-extractor start
```

### Browser Doesn't Open

**Fix**: Use `--no-open` and open manually
```bash
sql-extractor start --no-open
# In browser: http://localhost:3000
```

## Dependencies

### Backend Dependencies
- **axum** v0.7 - Web framework
- **tower-http** - HTTP middleware (CORS, logging)
- **tokio** - Async runtime
- **serde_json** - JSON serialization

### Frontend Dependencies (embedded)
- Vanilla JavaScript (no framework)
- CSS3 for styling
- Fetch API for HTTP requests

## Related Documentation

- [/CLI-and-API/CLI-and-API](/CLI-and-API/CLI-and-API) - Command overview
- [/CLI-and-API/CLI-Binary](/CLI-and-API/CLI-Binary) - CLI commands
- [/Components/Catalog](/Components/Catalog) - Catalog management
- [/Components/Schedule](/Components/Schedule) - Schedule configuration
- [/Components/Data-Extractor](/Components/Data-Extractor) - Extraction logic
