# Logging, Run Summaries & Azure Telemetry

`rust-sql-extractor` supports structured console logging, local JSONL log files, machine-readable run summaries, and three optional Azure telemetry/log sinks:

| Capability | Feature Flag | CLI Flag(s) / Env Var(s) |
|---|---|---|
| Console text/JSON logs | *(always on)* | `--log-format text\|json` (`SQL_EXTRACTOR_LOG_FORMAT`) |
| Local JSONL log file | *(always on)* | `--log-file <path>` (`SQL_EXTRACTOR_LOG_FILE`) |
| Local run summary JSON | *(always on)* | `extract --summary-file <path>` (`SQL_EXTRACTOR_SUMMARY_FILE`) |
| Remote run summary JSON (Azure) | `azure-storage-logs` | `extract --summary-file <azure-uri>` (`SQL_EXTRACTOR_SUMMARY_FILE`) |
| Azure Application Insights | `azure-logs` | `--appinsights-connection-string` (`APPLICATIONINSIGHTS_CONNECTION_STRING`), `--cloud-role-name` (`SQL_EXTRACTOR_CLOUD_ROLE_NAME`) |
| Azure Monitor Log Analytics (DCE + DCR) | `azure-logs` | `--log-analytics-dce` (`AZURE_MONITOR_DCE_ENDPOINT`), `--log-analytics-dcr-id` (`AZURE_MONITOR_DCR_IMMUTABLE_ID`), `--log-analytics-stream` (`AZURE_MONITOR_DCR_STREAM_NAME`) |
| Partitioned Azure Storage JSONL blobs | `azure-storage-logs` | `--log-storage-uri` (`SQL_EXTRACTOR_LOG_STORAGE_URI`), `--log-storage-gzip` (`SQL_EXTRACTOR_LOG_STORAGE_GZIP`) |

> **Non-blocking & non-fatal guarantee:** All file and network sinks run behind a bounded non-blocking `mpsc` channel (`4096` event capacity, `100` events or `5s` per flush, `10s` shutdown flush timeout). If an external endpoint is unreachable or returns errors, extraction still succeeds and warnings are printed to `stderr`. Internal HTTP/storage targets (`rust_sql_extractor::logging`, `reqwest`, `hyper`, `h2`, `rustls`, `object_store`) are filtered out to prevent recursive log loops.

---

## 1. Correlation ID (`run_id`)

Every CLI invocation generates a shared correlation ID (`YYYYMMDDTHHMMSSZ-<pid>-<8hex>`) that links all outputs from the same run:

- Structured `LogEvent.run_id` in `--log-file` and `--log-storage-uri`
- Application Insights `ai.operation.id` tag and `properties.run_id`
- Log Analytics `RunId` column
- Azure Storage log blob prefix (`run=<run_id>/`)
- `RunSummary.run_id` in `--summary-file`

---

## 2. Structured Console Logs & Local `--log-file`

Switch console output to JSON (for Datadog, Loki, ELK, or container log collectors) and/or write newline-delimited `LogEvent` records to disk:

```bash
sql-extractor \
  --log-format json \
  --log-file ./logs/extractor.jsonl \
  extract --tables "SalesLT.Customer" --format delta
```

Control verbosity using `RUST_LOG` (default: `info,buoyant_kernel=warn,datafusion=warn`).

Each line written to `--log-file` (and `--log-storage-uri`) is a serialized `LogEvent`:

```json
{
  "timestamp": "2026-12-18T17:00:00.123Z",
  "level": "INFO",
  "target": "sql_extractor::commands::extract",
  "message": "SalesLT.Customer: 10000 rows in 1.25s (8000 rows/s) extracted",
  "fields": {
    "event_name": "TableExtracted",
    "table": "SalesLT.Customer",
    "strategy": "Watermark",
    "rows": 10000,
    "duration_ms": 1250,
    "rows_per_sec": 8000
  },
  "run_id": "20261218T170000Z-4210-a1b2c3d4",
  "host": "airflow-worker-01",
  "service": "sql-extractor"
}
```

Extraction runs emit structured `event_name` milestones: `RunStarted`, `TableExtracted`, `TableExtractFailed`, `RunCompleted`, and `RunFailed`.

---

## 3. Machine-Readable Run Summaries (`--summary-file`)

Pass `--summary-file` to `sql-extractor extract` to emit a `RunSummary` JSON document (suitable for Apache Airflow XComs, CI checks, or lakehouse audit tables):

```bash
# Local atomic write
sql-extractor extract --schedule hourly --summary-file ./output/summary.json

# Remote Azure Storage / OneLake upload (requires --features azure-storage-logs)
# Directory-style URI (trailing '/') writes summary-<run_id>.json
sql-extractor extract \
  --output "abfss://raw@myacct.dfs.core.windows.net/saleslt" \
  --summary-file "abfss://logs@myacct.dfs.core.windows.net/summaries/"
```

Example `RunSummary` payload:

```json
{
  "run_id": "20261218T170000Z-4210-a1b2c3d4",
  "status": "succeeded",
  "connector": "tiberius",
  "format": "delta",
  "output_dir": "./output",
  "started_at": "2026-12-18T17:00:00Z",
  "completed_at": "2026-12-18T17:00:05Z",
  "duration_ms": 5000,
  "tables_succeeded": 1,
  "tables_failed": 0,
  "total_rows": 10000,
  "rows_per_sec": 2000,
  "tables": [
    {
      "table": "SalesLT.Customer",
      "strategy": "Watermark",
      "rows_extracted": 10000,
      "duration_ms": 5000,
      "rows_per_sec": 2000,
      "status": "succeeded",
      "error": null
    }
  ]
}
```

---

## 4. Azure Application Insights (`--features azure-logs`)

Configure with your Application Insights connection string (no extra Azure AD credentials needed; uses the `InstrumentationKey` and `IngestionEndpoint` from the connection string):

```bash
export APPLICATIONINSIGHTS_CONNECTION_STRING="InstrumentationKey=00000000-0000-0000-0000-000000000000;IngestionEndpoint=https://westeurope-5.in.applicationinsights.azure.com/"
export SQL_EXTRACTOR_CLOUD_ROLE_NAME="airflow-sql-extractor"

sql-extractor extract --schedule hourly --format delta
```

Events are batched and sent gzip-compressed to `<IngestionEndpoint>/v2/track`:

- Events containing `event_name` (`RunStarted`, `TableExtracted`, `RunCompleted`, etc.) -> **`AppEvents`** (`Measurements` holds numeric fields like `rows`, `duration_ms`, `rows_per_sec`; `Properties` holds string fields like `table`, `strategy`, `run_id`).
- `ERROR` events containing `error` -> **`AppExceptions`** (`ExceptionType == "ExtractionError"`).
- All other logs -> **`AppTraces`** (`SeverityLevel`: `0` Verbose, `1` Information, `2` Warning, `3` Error).

### KQL Queries (Application Insights)

```kusto
// Table extraction throughput and duration by run
AppEvents
| where AppRoleName == "sql-extractor" and Name == "TableExtracted"
| project TimeGenerated, RunId = OperationId,
          Table = tostring(Properties.table),
          Strategy = tostring(Properties.strategy),
          Rows = todouble(Measurements.rows),
          DurationMs = todouble(Measurements.duration_ms),
          RowsPerSec = todouble(Measurements.rows_per_sec)
| order by TimeGenerated desc

// Traces for a specific run_id
AppTraces
| where OperationId == "20261218T170000Z-4210-a1b2c3d4"
| project TimeGenerated, SeverityLevel, Message, Properties
| order by TimeGenerated asc

// Extraction failures
AppExceptions
| where AppRoleName == "sql-extractor"
| project TimeGenerated, OperationId, ExceptionType, OuterMessage, Properties
| order by TimeGenerated desc
```

---

## 5. Azure Monitor Log Analytics DCE + DCR (`--features azure-logs`)

Use the Azure Monitor Logs Ingestion API to stream structured rows directly into a custom Log Analytics table (`SqlExtractorLogs_CL`).

### Setup in Azure

1. Create a **Data Collection Endpoint (DCE)** in the same region as your Log Analytics workspace.
2. Create a custom table `SqlExtractorLogs_CL` in your Log Analytics workspace and a **Data Collection Rule (DCR)** linked to the DCE with stream `Custom-SqlExtractorLogs_CL` using this schema:

```json
{
  "properties": {
    "streamDeclarations": {
      "Custom-SqlExtractorLogs_CL": {
        "columns": [
          { "name": "TimeGenerated", "type": "datetime" },
          { "name": "Level", "type": "string" },
          { "name": "Target", "type": "string" },
          { "name": "Message", "type": "string" },
          { "name": "RunId", "type": "string" },
          { "name": "Host", "type": "string" },
          { "name": "Service", "type": "string" },
          { "name": "TableName", "type": "string" },
          { "name": "Strategy", "type": "string" },
          { "name": "RowsExtracted", "type": "long" },
          { "name": "DurationMs", "type": "long" },
          { "name": "RowsPerSec", "type": "long" },
          { "name": "Properties", "type": "dynamic" }
        ]
      }
    },
    "destinations": {
      "logAnalytics": [
        {
          "workspaceResourceId": "/subscriptions/<sub>/resourceGroups/<rg>/providers/Microsoft.OperationalInsights/workspaces/<ws>",
          "name": "la-workspace"
        }
      ]
    },
    "dataFlows": [
      {
        "streams": ["Custom-SqlExtractorLogs_CL"],
        "destinations": ["la-workspace"],
        "transformKql": "source",
        "outputStream": "Custom-SqlExtractorLogs_CL"
      }
    ]
  }
}
```

3. Grant your Service Principal or Managed Identity the **Monitoring Metrics Publisher** role on the DCR resource.
4. Configure environment variables (or CLI flags `--log-analytics-dce`, `--log-analytics-dcr-id`, `--log-analytics-stream`):

```bash
export AZURE_MONITOR_DCE_ENDPOINT="https://my-dce-xxxx.westeurope-1.ingest.monitor.azure.com"
export AZURE_MONITOR_DCR_IMMUTABLE_ID="dcr-00112233445566778899aabbccddeeff"
export AZURE_MONITOR_DCR_STREAM_NAME="Custom-SqlExtractorLogs_CL"

# Auth precedence for https://monitor.azure.com/.default:
# 1. AZURE_MONITOR_BEARER_TOKEN (static token)
# 2. AZURE_CLIENT_ID + AZURE_CLIENT_SECRET + AZURE_TENANT_ID (Service Principal)
# 3. `az account get-access-token` (skipped if SQL_EXTRACTOR_AZURE_AUTH=managed-identity)
# 4. Azure IMDS Managed Identity (optional AZURE_CLIENT_ID)
sql-extractor extract --schedule hourly --format delta
```

Payloads are chunked below 900 KiB uncompressed and gzip-compressed before POSTing to `<DCE>/dataCollectionRules/<DCR_ID>/streams/<STREAM>?api-version=2023-01-01`.

### KQL Query (Log Analytics)

```kusto
SqlExtractorLogs_CL
| where TimeGenerated > ago(24h)
| where Level == "ERROR" or isnotnull(RowsExtracted)
| project TimeGenerated, RunId, Level, TableName, Strategy, RowsExtracted, DurationMs, RowsPerSec, Message
| order by TimeGenerated desc
```

---

## 6. External Azure Storage JSONL Sink (`--features azure-storage-logs`)

Stream partitioned JSONL (or `.jsonl.gz`) log batches straight to Azure Blob Storage, ADLS Gen2, or Microsoft Fabric OneLake:

```bash
sql-extractor \
  --log-storage-uri "https://myacct.blob.core.windows.net/logs/sql-extractor" \
  --log-storage-gzip \
  extract --schedule hourly --format delta
```

Blobs are written with a Hive-style date and run partition layout:

```text
<base_prefix>/dt=2026-12-18/run=20261218T170000Z-4210-a1b2c3d4/part-00001.jsonl.gz
<base_prefix>/dt=2026-12-18/run=20261218T170000Z-4210-a1b2c3d4/part-00002.jsonl.gz
```

Supported URIs and credential precedence (`AZURE_STORAGE_TOKEN` / `ONELAKE_BEARER_TOKEN`, Service Principal, `AZURE_STORAGE_ACCOUNT_KEY`, `AZURE_STORAGE_SAS_TOKEN`, AKS Workload Identity, `az` CLI / Managed Identity) match [Headless Containers & Airflow Integration](AIRFLOW.md#3-azure-adls-gen2-onelake-authentication-precedence).
