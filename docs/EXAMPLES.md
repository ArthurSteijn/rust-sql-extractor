# Usage Examples

Choose the level that fits how you run `rust-sql-extractor`:

| Level | Interface | Best For |
|-------|-----------|----------|
| **Level 1** | [CLI Usage](#level-1-cli-usage) | Ad-hoc exports, cron scripts, ADBC & cloud lakehouse pipelines |
| **Level 2** | [Airflow & Container Usage](#level-2-airflow-container-usage) | Docker Compose, scheduled DAGs, Kubernetes & CI/CD workers |
| **Level 3** | [Web UI & REST API Usage](#level-3-web-ui-rest-api-usage) | Interactive catalog curation, data preview, & API automation |
| **Level 4** | [Rust Library Usage](#level-4-rust-library-usage) | Embedding discovery & extraction inside custom Rust services |

---

## Level 1 — CLI Usage

Set your source connection string once in the environment (or in a local `.env` file):

```bash
export MSSQL_CONN="server=tcp:localhost,1433;database=AdventureWorksLT;user=sa;password=Strong!Password123;encrypt=true;trust_server_certificate=true;"
```

### 1A. Quickstart: Discover Schema & Export One Table

```bash
# Inspect schemas, tables, primary keys, and CDC/CT capabilities
sql-extractor metadata

# Print extraction strategy advice for every table
sql-extractor advise

# Extract specific tables to CSV, JSON Lines, or local Delta Lake
sql-extractor extract --tables "SalesLT.Customer" --format csv --output ./exports
sql-extractor extract --tables "SalesLT.Customer,SalesLT.Product" --format delta --output ./output
```

### 1B. Intermediate: Catalog-Driven Incremental Runs

When extracting via Delta Lake with a curated catalog (`./catalog/entries.json`), `sql-extractor` tracks watermarks, CDC LSNs, and Change Tracking versions automatically and extracts up to `--concurrency` tables in parallel:

```bash
# 1. Inspect which enabled tables belong to the "hourly" schedule tag (no DB query needed)
sql-extractor tables --catalog-dir ./catalog --schedule hourly --format text

# 2. Extract only "hourly" tables concurrently, partitioning large integer-PK tables, rotating Parquet files at 256 MB, deleting CDC/CT tombstones, and reseeding if retention expired
sql-extractor extract \
  --catalog-dir ./catalog \
  --output ./output \
  --format delta \
  --schedule hourly \
  --batch-size 50000 \
  --concurrency 4 \
  --partitions 8 \
  --target-file-size-mb 256 \
  --parquet-compression zstd \
  --track-deletes \
  --auto-reseed-on-gap

# 3. Force a one-time full reload for a single table (ignoring saved incremental cursors)
sql-extractor extract --tables "SalesLT.SalesOrderHeader" --format delta --force-full
```

See [Extraction Catalog](CATALOG.md) and [Extraction Strategies](EXTRACTION_STRATEGIES.md) for catalog fields and strategy details.

### 1C. Advanced: ADBC Backend, ADLS Gen2 / OneLake & Headless Daemon

Switch from pure-Rust Tiberius to an Apache Arrow ADBC driver at runtime, write straight to Azure Data Lake Storage Gen2 or Microsoft Fabric OneLake, or run the built-in headless cron scheduler:

```bash
# High-throughput Arrow -> Delta streaming via an installed ADBC driver
sql-extractor extract \
  --connector adbc \
  --adbc-driver mssql \
  --connection "sqlserver://sa:Strong!Password123@localhost:1433?database=AdventureWorksLT" \
  --tables "SalesLT.Customer,SalesLT.SalesOrderHeader" \
  --format delta

# Write incremental Delta tables directly to ADLS Gen2 using env-var auth + read-only catalog
export AZURE_STORAGE_ACCOUNT_NAME="myadlsaccount"
export AZURE_STORAGE_ACCOUNT_KEY="<account-key>"   # or Service Principal / Bearer Token / Workload Identity
sql-extractor extract \
  --catalog-dir ./catalog \
  --output "abfss://raw@myadlsaccount.dfs.core.windows.net/saleslt" \
  --format delta \
  --batch-size 50000 \
  --no-catalog-save

# Run the built-in headless scheduler + REST API without bundling browser actions
sql-extractor schedule --api --port 8080 --catalog-dir ./catalog --output ./output
```

### 1D. Multi-Database CLI Quickstarts (PostgreSQL, MySQL/MariaDB, SQLite, Oracle)

With `--connector auto` (the default), the connection string scheme automatically picks the native backend (`postgres://`, `postgresql://`, `dbname=...`, `mysql://`, `mariadb://`, `sqlite://`, `sqlite:`, `oracle://`, `oracles://`):

```bash
# PostgreSQL (native binary COPY -> Arrow streaming + ctid heap-page partitioning for --partitions > 1)
sql-extractor metadata --connection "postgres://user:pass@localhost:5432/mydb"
sql-extractor extract  --connection "$POSTGRES_CONN" --tables "public.customers,public.orders" --partitions 4 --format delta

# PostgreSQL via ADBC driver (`dbc install postgresql`)
sql-extractor extract  --connector adbc --adbc-driver postgresql --connection "postgresql://user:pass@localhost:5432/mydb" --tables "public.orders" --partitions 4 --format delta

# MySQL / MariaDB
sql-extractor advise   --connection "mysql://user:pass@localhost:3306/mydb"
sql-extractor extract  --connection "$MYSQL_CONN" --tables "mydb.customers" --format delta

# SQLite (self-contained local file or :memory:)
sql-extractor metadata --connection "sqlite:///path/to/app.sqlite"
sql-extractor extract  --connection "sqlite:///path/to/app.sqlite" --tables "main.customers" --format delta

# Oracle Database (pure-Rust oracledb Thin driver, zero Instant Client; ROWID / NUMBER(p,0) PK partitioning for --partitions > 1)
sql-extractor metadata --connection "oracle://appuser:pass@localhost:1521/FREEPDB1"
sql-extractor extract  --connection "$ORACLE_CONN" --tables "APPUSER.CUSTOMERS,APPUSER.ORDERS" --partitions 4 --format delta

# Oracle with TCPS/TLS, wallet, SID, or explicit Easy Connect / KV format
sql-extractor extract  --connection "oracles://appuser:pass@db.example.com:1522/FREEPDB1?wallet_location=/etc/oracle/wallet&connect_timeout=15" --tables "APPUSER.ORDERS" --format delta
sql-extractor extract  --connector oracle --connection "appuser/pass@localhost:1521/FREEPDB1" --tables "APPUSER.CUSTOMERS" --format delta
```

### 1E. Structured Logging, Run Summaries & Azure Telemetry

```bash
# JSON console logs, local JSONL log file, and local RunSummary JSON
sql-extractor \
  --log-format json \
  --log-file ./logs/extractor.jsonl \
  extract --schedule hourly --summary-file ./logs/summary.json

# Stream partitioned gzipped JSONL logs + summary to Azure Storage and telemetry to Application Insights
sql-extractor \
  --log-storage-uri "https://myacct.blob.core.windows.net/logs/sql-extractor" \
  --log-storage-gzip \
  --appinsights-connection-string "$APPLICATIONINSIGHTS_CONNECTION_STRING" \
  extract --output "abfss://raw@myacct.dfs.core.windows.net/saleslt" --summary-file "abfss://logs@myacct.dfs.core.windows.net/summaries/"
```

See [Logging, Run Summaries & Azure Telemetry](LOGGING.md) for Application Insights KQL queries and Log Analytics DCE/DCR schemas.

---

## Level 2 — Airflow & Container Usage

The pre-built headless image (`ghcr.io/arthursteijn/sql-extractor:0.6.0`) compiles `--no-default-features --features mssql,postgres,mysql,sqlite,oracle,delta,azure-logs,azure-storage-logs` by default with no Node.js or UI overhead and runs as non-root `uid 10001`. To build a slimmer single-DB image or include ADBC, override `CARGO_FEATURES` at build time (e.g. `--build-arg CARGO_FEATURES="oracle,delta"`).

### 2A. Local One-Shot Docker Container

Mount your host catalog and output directories so state and Parquet/Delta files persist across container runs:

```bash
docker run --rm \
  -e MSSQL_CONN="$MSSQL_CONN" \
  -v "$(pwd)/catalog:/var/lib/sql-extractor/catalog" \
  -v "$(pwd)/output:/var/lib/sql-extractor/output" \
  ghcr.io/arthursteijn/sql-extractor:0.6.0 \
  extract --format delta --batch-size 50000 --concurrency 4
```

### 2B. Local Apache Airflow (Docker Compose + `DockerOperator`)

Spin up the bundled MSSQL 2022 + Airflow + `DockerOperator` stack (`deploy/airflow/docker-compose.yml`):

```bash
cd deploy/airflow
cp .env.example .env
# Edit .env (single-quote passwords containing special characters such as `!`), then:
docker compose up --build -d
```

Open Airflow at `http://localhost:8081` and trigger `sql_extractor_catalog` (in `per_table` mode Airflow fans out one worker container per catalog entry; in `batch` mode a single container runs `extract --concurrency 4`).

### 2C. Production Airflow on Kubernetes (`KubernetesPodOperator`)

In cluster deployments using `deploy/airflow/dags/sql_extractor_catalog_dag.py` and `deploy/k8s/`, store a GitOps-managed `entries.json` in a read-only ConfigMap (or a `ReadWriteMany` PVC) and write straight to ADLS Gen2 / OneLake:

```bash
# What the Airflow Pod task executes for read-only ConfigMap catalogs + ADLS Gen2:
sql-extractor extract \
  --catalog-dir /var/lib/sql-extractor/catalog \
  --output "abfss://raw@myadlsaccount.dfs.core.windows.net/saleslt" \
  --tables "SalesLT.SalesOrderHeader" \
  --format delta \
  --batch-size 50000 \
  --concurrency 1 \
  --no-catalog-save
```

With `--no-catalog-save`, `entries.json` stays immutable while high-water marks, LSNs, and Change Tracking versions are persisted atomically inside each Delta table's `_delta_log` and automatically recovered on the next run.

See [Headless Containers & Airflow Integration](AIRFLOW.md) for the full architecture, authentication precedence, catalog lifecycle patterns, and troubleshooting.

---

## Level 3 — Web UI & REST API Usage

Build with `--features mssql,delta,ui,adbc` (or download a pre-built release archive) when you want interactive topology configuration, visual catalog editing, data preview, and built-in schedule management.

### 3A. Interactive Web UI Walkthrough

```powershell
sql-extractor start --port 8080 --catalog-dir ./catalog --output ./output
```

1. **Topology & Connection**: Open `http://localhost:8080`, set your database connection string (or pick a Quick Connection Template such as SQL Server, PostgreSQL, MySQL, SQLite, or Oracle `oracle://appuser:YourPassword@localhost:1521/FREEPDB1`) and target path (`./output`, `abfss://...`, or OneLake), choose the **Connector Backend** (`Auto`, `Tiberius`, `PostgreSQL`, `MySQL`, `SQLite`, `Oracle`, or `ADBC`), and click **Test Connection**.
2. **Refresh Catalog**: Click **Refresh** so `ExtractionAdvisor` scans every table and selects the recommended strategy (`Cdc`, `ChangeTracking`, `Watermark`, or `FullExtract`).
3. **Curate Tables**: Toggle `enabled`, set `priority`, configure a SQL `custom_filter` (`WHERE ...`), enable row hashing, or assign a `schedule` tag (`hourly`, `daily`, etc.).
4. **Preview & Inspect**: Open a table's **Data Preview** tab to inspect Source vs. Target Delta rows (including AST-validated `WHERE` filtering) and review per-table SQL queries and durations under **Extractions**.
5. **Run & Schedule**: Trigger ad-hoc extractions or open **Schedules** to create cron jobs using standard 5-field (or 6-field) expressions.

### 3B. Automating via REST API

All `/api/*` routes require `Authorization: Bearer <token>` (set `SQL_EXTRACTOR_API_TOKEN` for predictable scripting, or copy the startup token printed by `sql-extractor start` / `sql-extractor schedule --api`):

```bash
export SQL_EXTRACTOR_API_TOKEN="my-local-dev-token"
AUTH="Authorization: Bearer $SQL_EXTRACTOR_API_TOKEN"

# 1. Refresh catalog from SQL Server
curl -sf -X POST -H "$AUTH" http://localhost:8080/api/catalog/refresh

# 2. List catalog entries
curl -sf -H "$AUTH" http://localhost:8080/api/catalog | jq '.[0:3]'

# 3. Disable a noisy table or attach a schedule tag and filter
curl -sf -X PATCH -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"enabled": true, "priority": 10, "custom_filter": "WHERE ModifiedDate >= '\''2024-01-01'\''"}' \
  http://localhost:8080/api/catalog/SalesLT/Customer

# 4. Preview extracted Delta target rows and run history
curl -sf -H "$AUTH" "http://localhost:8080/api/catalog/SalesLT/Customer/preview?side=target&limit=10"
curl -sf -H "$AUTH" http://localhost:8080/api/catalog/SalesLT/Customer/runs

# 5. Create a daily 02:00 UTC schedule and trigger it immediately
curl -sf -X POST -H "$AUTH" -H "Content-Type: application/json" \
  -d '{"name":"Nightly Customer Sync","cron_expression":"0 2 * * *","tables":["SalesLT.Customer"]}' \
  http://localhost:8080/api/schedules

curl -sf -X POST -H "$AUTH" http://localhost:8080/api/schedules/1/trigger
```

See [Web UI — Catalog Editor](WEB_UI.md) and [Scheduled Extractions](SCHEDULES.md) for all endpoints and cron formats.

---

## Level 4 — Rust Library Usage

Add `rust_sql_extractor` to your `Cargo.toml` with the features you need (for example `features = ["mssql", "delta"]`, `"postgres"`, `"mysql"`, `"sqlite"`, or `"oracle"`).

All connectors implement the same `Connector` trait (`TiberiusConnector`, `PostgresConnector`, `MysqlConnector`, `SqliteConnector`, `OracleConnector`, `AdbcConnector`), so `MetadataExtractor`, `ExtractionAdvisor`, `Catalog`, and `DataExtractor` work identically across engines (e.g., swap `TiberiusConnector::from_env()` for `PostgresConnector::from_env()`, `MysqlConnector::from_env()`, `SqliteConnector::new("sqlite:///app.db")`, or `OracleConnector::from_env()`).

### 4A. Discover Schema & Stream Batches

```rust
use futures::StreamExt;
use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
use rust_sql_extractor::connectors::Connector;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let conn = TiberiusConnector::from_env()
        .ok_or_else(|| anyhow::anyhow!("MSSQL_CONN not set"))?;

    let schema = conn.discover_schema("SalesLT.Customer").await?;
    println!("Columns: {}", schema.columns.len());

    let mut stream = conn.extract_table_batches("SalesLT.Customer", 1_000);
    while let Some(batch) = stream.next().await.transpose()? {
        println!("Batch {}: {} rows", batch.metadata.batch_id, batch.rows.len());
    }

    Ok(())
}
```

### 4B. Metadata & Strategy Advice

```rust
use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
use rust_sql_extractor::extraction_advisor::{ExtractionAdvisor, ExtractionStrategy};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let conn = TiberiusConnector::from_env()
        .ok_or_else(|| anyhow::anyhow!("MSSQL_CONN not set"))?;

    let advisor = ExtractionAdvisor::new(&conn);
    let advice = advisor.advise_table("SalesLT", "Customer").await?;

    match &advice.strategy {
        ExtractionStrategy::Cdc { capture_instance } => {
            println!("CDC capture instance: {capture_instance}");
        }
        ExtractionStrategy::ChangeTracking { min_valid_version } => {
            println!("Change Tracking (min version {min_valid_version})");
        }
        ExtractionStrategy::Watermark { column, .. } => {
            println!("Watermark column: {column}");
        }
        ExtractionStrategy::FullExtract => println!("Full extract required"),
    }

    Ok(())
}
```

### 4C. Two-Phase Catalog Refresh & Delta Extraction

```rust
use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
use rust_sql_extractor::{Catalog, DataExtractor, ExtractionOptions};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let conn = TiberiusConnector::from_env()
        .ok_or_else(|| anyhow::anyhow!("MSSQL_CONN not set"))?;

    // Phase 1: Refresh and persist catalog metadata
    let mut catalog = Catalog::new("./catalog");
    catalog.refresh(&conn).await?;
    catalog.save().await?;

    // Phase 2: Extract enabled tables to Delta Lake with default options
    let extractor = DataExtractor::new(&conn, "./output");
    let options = ExtractionOptions {
        batch_size: 50_000,
        track_deletes: true,
        auto_reseed_on_gap: true,
        ..Default::default()
    };

    for entry in catalog.enabled_entries() {
        let result = extractor.extract_from_catalog(entry, &options).await?;
        println!("Extracted {}: {} rows", entry.full_name(), result.rows_extracted);
    }

    Ok(())
}
```

### 4D. Direct `DeltaWriter` Usage

```rust
use futures::StreamExt;
use rust_sql_extractor::connectors::tiberius_connector::TiberiusConnector;
use rust_sql_extractor::connectors::Connector;
use rust_sql_extractor::writers::{DeltaWriter, Writer};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let conn = TiberiusConnector::from_env()
        .ok_or_else(|| anyhow::anyhow!("MSSQL_CONN not set"))?;

    let mut writer = DeltaWriter::new("./output/SalesLT.Customer");
    let mut stream = conn.extract_table_batches("SalesLT.Customer", 10_000);
    while let Some(batch) = stream.next().await.transpose()? {
        writer.write_batch(&batch).await?;
    }

    writer.finish().await?;
    Ok(())
}
```

### 4E. Pure-Rust `OracleConnector` Example (`--features oracle,delta`)

```rust
use rust_sql_extractor::connectors::oracle_connector::OracleConnector;
use rust_sql_extractor::{Catalog, DataExtractor, ExtractionOptions};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let conn = OracleConnector::from_env()
        .ok_or_else(|| anyhow::anyhow!("ORACLE_CONN not set"))?;

    let mut catalog = Catalog::new("./catalog");
    catalog.refresh(&conn).await?;
    catalog.save().await?;

    let extractor = DataExtractor::new(&conn, "./output");
    let options = ExtractionOptions {
        batch_size: 10_000,
        partitions: 4, // Uses physical ROWID block ranges on eligible heap tables
        ..Default::default()
    };

    for entry in catalog.enabled_entries() {
        let result = extractor.extract_from_catalog(entry, &options).await?;
        println!(
            "Extracted {}: {} rows ({})",
            entry.full_name(),
            result.rows_extracted,
            result.query
        );
    }

    Ok(())
}
```
