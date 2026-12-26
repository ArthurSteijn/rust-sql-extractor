# Headless Containers & Airflow Integration

`rust-sql-extractor` can be built as a small, headless container without the Web UI, React bundle, or built-in scheduler (`--no-default-features --features mssql,postgres,mysql,sqlite,oracle,delta,azure-logs,azure-storage-logs` by default) so external orchestrators such as Apache Airflow control scheduling, retries, concurrency, and secrets.

---

## 1. Build the Headless Container

The repository includes a multi-stage [`Dockerfile`](../Dockerfile) (`rust:1.100.1-bookworm` builder → `debian:bookworm-slim` runtime) and [`.dockerignore`](../.dockerignore):

```bash
# Default headless build (MSSQL, PostgreSQL, MySQL/MariaDB, SQLite, Oracle + Delta Lake / ADLS / OneLake)
docker build -t sql-extractor:headless .

# Build a slimmer single-database image (e.g. MSSQL Tiberius only or Oracle Thin only)
docker build --build-arg CARGO_FEATURES="mssql,delta" -t sql-extractor:headless .

# Optional: include ADBC driver manager support
docker build --build-arg CARGO_FEATURES="mssql,postgres,mysql,sqlite,oracle,delta,adbc" -t sql-extractor:headless .
```

The runtime image runs as non-root user `extractor` (`uid 10001`) with `ENTRYPOINT ["sql-extractor"]`.

---

## 2. Running Headless with Docker

### Local Delta Output

```bash
docker run --rm \
  -e MSSQL_CONN="server=tcp:myserver,1433;database=mydb;user=sa;password=...;encrypt=true;trust_server_certificate=true;" \
  -v "$(pwd)/catalog:/var/lib/sql-extractor/catalog" \
  -v "$(pwd)/output:/var/lib/sql-extractor/output" \
  sql-extractor:headless \
  extract --format delta --batch-size 50000 --concurrency 4
```

For Oracle Database (pure-Rust Thin mode, no Instant Client required in the container), pass `ORACLE_CONN` instead:

```bash
docker run --rm \
  -e ORACLE_CONN="oracle://appuser:pass@myoracle:1521/FREEPDB1" \
  -v "$(pwd)/catalog:/var/lib/sql-extractor/catalog" \
  -v "$(pwd)/output:/var/lib/sql-extractor/output" \
  sql-extractor:headless \
  extract --format delta --batch-size 10000 --partitions 4
```

### ADLS Gen2 / Fabric OneLake Output

```bash
docker run --rm \
  -e MSSQL_CONN="$MSSQL_CONN" \
  -e AZURE_CLIENT_ID="$AZURE_CLIENT_ID" \
  -e AZURE_CLIENT_SECRET="$AZURE_CLIENT_SECRET" \
  -e AZURE_TENANT_ID="$AZURE_TENANT_ID" \
  -v "$(pwd)/catalog:/var/lib/sql-extractor/catalog:ro" \
  sql-extractor:headless \
  extract \
    --catalog-dir /var/lib/sql-extractor/catalog \
    --output "abfss://raw@myaccount.dfs.core.windows.net/sql" \
    --format delta \
    --batch-size 50000 \
    --no-catalog-save
```

---

## 3. Azure ADLS Gen2 & OneLake Authentication Precedence

For cloud Delta destinations (`abfss://`, `abfs://`, `az://`, `https://*.dfs.core.windows.net`, `https://*.blob.core.windows.net`, `onelake.dfs.fabric.microsoft.com`, or `onelake.blob.fabric.microsoft.com`), `sql-extractor extract` resolves credentials in the following order:

| Priority | Environment Variable(s) | Target | Notes |
|---|---|---|---|
| 1 | `AZURE_STORAGE_TOKEN` or `ONELAKE_BEARER_TOKEN` | OneLake & ADLS | Short-lived bearer token (useful for local/CI runs) |
| 2 | `AZURE_CLIENT_ID` + `AZURE_CLIENT_SECRET` + `AZURE_TENANT_ID` | OneLake & ADLS | Service Principal (recommended for containers) |
| 3 | `AZURE_STORAGE_ACCOUNT_KEY` | ADLS only | Storage account shared key |
| 4 | `AZURE_STORAGE_SAS_TOKEN` | ADLS only | Shared Access Signature token |
| 5 | `AZURE_FEDERATED_TOKEN_FILE` + `AZURE_CLIENT_ID` + `AZURE_TENANT_ID` | OneLake & ADLS | AKS Workload Identity |
| 6 | `az` CLI → Managed Identity (IMDS) | OneLake & ADLS | Set `SQL_EXTRACTOR_AZURE_AUTH=managed-identity` in containers to skip `az` CLI lookup; optional `AZURE_CLIENT_ID` selects a user-assigned identity |

For OneLake URLs, `use_fabric_endpoint=true` and `azure_use_fabric_endpoint=true` are always injected automatically.

---

## 4. Catalog-Driven Schedules & Table Selection

Each entry in `catalog/entries.json` supports an optional `schedule` tag (e.g. `"hourly"`, `"daily"`), editable directly in JSON or via `PATCH /api/catalog/:schema/:table`:

```json
{
  "schema": "SalesLT",
  "table": "Customer",
  "strategy": "FullExtract",
  "enabled": true,
  "priority": 10,
  "schedule": "hourly"
}
```

### Useful CLI Flags & Subcommands

- **Inspect catalog tables without a DB connection** (for Airflow DAG generation or dynamic task mapping):
  ```bash
  sql-extractor tables --catalog-dir /etc/sql-extractor/catalog --schedule hourly --format json
  sql-extractor tables --catalog-dir /etc/sql-extractor/catalog --list-schedules --format text
  ```
- **Extract a single table using its catalog strategy** (`--tables` resolves CDC, Change Tracking, Watermark, hashing, and `custom_filter` from `entries.json`):
  ```bash
  sql-extractor extract --tables "SalesLT.Customer" --schedule hourly --format delta --concurrency 1
  ```
- **Extract all enabled tables in a schedule tag**:
  ```bash
  sql-extractor extract --schedule daily --format delta --concurrency 4
  ```
- **CLI tuning flags on `extract`**:
  - `--batch-size <N>` (use e.g. `50000` for container runs; default `1000`)
  - `--concurrency <1..64>` (default `4`; set to `1` when Airflow runs one pod per table)
  - `--force-full` (ignore saved incremental cursors for backfills)
  - `--track-deletes` (merge CDC/CT deletes into Delta)
  - `--auto-reseed-on-gap` (automatically run a full baseline if CDC/CT retention expired)
  - `--summary-file <path|uri>` (`SQL_EXTRACTOR_SUMMARY_FILE`; write machine-readable `RunSummary` JSON locally or to Azure Storage)
- **Global logging & Azure telemetry flags**: `--log-format json` (`SQL_EXTRACTOR_LOG_FORMAT`), `--log-file` (`SQL_EXTRACTOR_LOG_FILE`), `--appinsights-connection-string` (`APPLICATIONINSIGHTS_CONNECTION_STRING`), `--log-analytics-dce` / `--log-analytics-dcr-id`, and `--log-storage-uri` / `--log-storage-gzip` (see [Logging, Run Summaries & Azure Telemetry](LOGGING.md))

---

## 5. Catalog Lifecycle, Incremental Strategies & State Persistence

`sql-extractor` stores incremental cursors (CDC LSNs, Change Tracking versions, watermarks) atomically inside each target Delta table's `_delta_log` under `rust_sql_extractor.state`. On startup, `DataExtractor::reconcile_state()` automatically recovers the latest cursor from `_delta_log`.

### Generating & Updating the Catalog (`entries.json`)

- **Pattern A — Config-as-Code in Git *(Recommended for Kubernetes / ConfigMap)***:
  Generate and tune `catalog/entries.json` outside Airflow (via `sql-extractor start` Web UI, `sql-extractor advise`, or a CI job), commit it to your DAGs repository with `enabled`, `schedule`, `custom_filter`, and `use_hashing` set, and mount it read-only (`ConfigMap` + `--no-catalog-save`). Schema and strategy changes go through PR review while Airflow pods stay stateless.
- **Pattern B — Dynamic Refresh Inside Airflow *(Shared RWX PVC)***:
  Schedule a maintenance task running `sql-extractor:headless advise --catalog-dir /etc/sql-extractor/catalog` against a shared writable volume. `Catalog::refresh()` updates schemas, primary keys, and row counts while preserving existing `enabled`, `priority`, `schedule`, `custom_filter`, `use_hashing`, `watermark_column`, and `extraction_state` values. Newly discovered tables default to `schedule: null`, so they will not join scheduled DAGs until explicitly tagged.

### How Incremental Strategies Work in Headless Containers

1. When Airflow runs `sql-extractor extract --tables <schema.table> --schedule <tag> --format delta`, `select_tables()` resolves the table from `entries.json` and executes its configured strategy (`Cdc`, `ChangeTracking`, `Watermark`, or `FullExtract`), honoring `custom_filter` and `use_hashing`.
2. Before scanning, `DataExtractor::reconcile_state()` compares `entries.json` with the remote `_delta_log` (`rust_sql_extractor.state`) and adopts whichever checkpoint is newer — so Run 1 performs a full baseline and subsequent runs extract incrementally even in ephemeral containers with a read-only `entries.json`.
3. Passing `--tables` for a table that does **not** exist in `entries.json` logs a warning and falls back to a plain full extract with no incremental state.

### `--no-catalog-save` vs Shared PVC

| Approach | Catalog Mount | `--no-catalog-save`? | How Incremental State Persists |
|---|---|---|---|
| **Stateless / ConfigMap** *(Recommended for K8s)* | Read-only ConfigMap or baked image | Yes (`--no-catalog-save`) | Stored solely in remote Delta `_delta_log` (ADLS / OneLake). Zero shared volumes needed. |
| **Shared Catalog Volume** | ReadWriteMany PVC (e.g. Azure Files / EFS) | No (default) | Per-table reload-and-merge under `.catalog.lock` updates `entries.json` after each table finishes, **and** `_delta_log` is updated atomically. |

---

## 6. Airflow Kubernetes DAG Deployment

An example catalog-driven DAG factory is provided at [`deploy/airflow/dags/sql_extractor_catalog_dag.py`](../deploy/airflow/dags/sql_extractor_catalog_dag.py), alongside starter manifests under [`deploy/k8s/`](../deploy/k8s/).

Pre-built headless images are published to GitHub Container Registry on every `v*` release tag (plus `workflow_dispatch`) by [`.github/workflows/docker.yml`](../.github/workflows/docker.yml) (`:headless` and `:vX.Y.Z`):

```text
ghcr.io/arthursteijn/sql-extractor:headless
```

1. **Apply Namespace & RBAC** (for Airflow `KubernetesPodOperator` pods):
   ```bash
   kubectl apply -f deploy/k8s/namespace.yaml
   kubectl apply -f deploy/k8s/rbac.yaml
   ```

2. **Create the Kubernetes Secret** with DB and Azure credentials (see [`deploy/k8s/secret.example.yaml`](../deploy/k8s/secret.example.yaml)):
   ```bash
   kubectl create secret generic sql-extractor-secrets \
     -n data-pipelines \
     --from-literal=MSSQL_CONN="server=tcp:...;database=...;user=...;password=...;encrypt=true;" \
     --from-literal=AZURE_CLIENT_ID="..." \
     --from-literal=AZURE_CLIENT_SECRET="..." \
     --from-literal=AZURE_TENANT_ID="..." \
     --from-literal=SQL_EXTRACTOR_AZURE_AUTH="managed-identity"
   ```
   *(Omit `AZURE_CLIENT_SECRET` / `AZURE_TENANT_ID` if using AKS Workload Identity or Managed Identity, and set `SQL_EXTRACTOR_K8S_SERVICE_ACCOUNT=airflow-extractor`.)*

3. **Mount Catalog (`ConfigMap` or `ReadWriteMany` PVC)**:
   - *Stateless ConfigMap (default)*:
     ```bash
     kubectl create configmap sql-extractor-catalog \
       -n data-pipelines \
       --from-file=entries.json=catalog/entries.json
     ```
   - *Shared writable PVC*: apply [`deploy/k8s/pvc-catalog.example.yaml`](../deploy/k8s/pvc-catalog.example.yaml) and set `SQL_EXTRACTOR_CATALOG_PVC=sql-extractor-catalog-pvc` + `SQL_EXTRACTOR_NO_CATALOG_SAVE=false`.

4. **Configure DAG Factory Environment Variables** on the Airflow scheduler/workers:
   - `SQL_EXTRACTOR_IMAGE`: container image tag (`ghcr.io/arthursteijn/sql-extractor:headless`)
   - `SQL_EXTRACTOR_CATALOG_PATH`: path where the scheduler reads `entries.json`
   - `SQL_EXTRACTOR_OUTPUT_URI`: target ADLS / OneLake URI
   - `SQL_EXTRACTOR_EXECUTION_MODE`: `per_table` (Option 2, one pod per table) or `batch` (Option 1, one pod per schedule)
   - `SQL_EXTRACTOR_CATALOG_PVC` / `SQL_EXTRACTOR_K8S_SERVICE_ACCOUNT`: optional PVC & ServiceAccount overrides

5. **Manual Backfills**: Trigger the DAG in the Airflow UI with **Trigger DAG w/ config** and toggle `force_full: true` to append `--force-full`.

---

## 7. Local Airflow Stack (Docker Compose)

To run Airflow locally in Docker / WSL with `DockerOperator` launching `sql-extractor:headless` containers against a local SQL Server 2022 container, use [`deploy/airflow/docker-compose.yml`](../deploy/airflow/docker-compose.yml):

```bash
cd deploy/airflow
# Set DOCKER_GID to match your host Docker socket (`stat -c '%g' /var/run/docker.sock`)
DOCKER_GID=$(stat -c '%g' /var/run/docker.sock) docker compose up -d --build
```

Once `mssql` is healthy, seed `TestDb` and generate `entries.json` into the `sql_extractor_catalog` volume (setting ownership to `10001:10001` for the non-root `extractor` container user):

```bash
# Seed demo database
docker compose cp ../../.github/ci-seed.sql mssql:/tmp/ci-seed.sql
docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Strong!Password123' -C -i /tmp/ci-seed.sql

# Ensure volume permissions match UID 10001 (extractor)
docker run --rm --user root \
  -v sql_extractor_catalog:/cat -v sql_extractor_output:/out \
  debian:bookworm-slim sh -c 'chown -R 10001:10001 /cat /out && chmod 0755 /cat /out'

# Populate catalog (wrap MSSQL_CONN in single quotes so Bash does not expand `!`)
docker run --rm --network sql_extractor_airflow \
  -e 'MSSQL_CONN=server=mssql,1433;database=TestDb;user=sa;password=Strong!Password123;TrustServerCertificate=true' \
  -v sql_extractor_catalog:/var/lib/sql-extractor/catalog \
  sql-extractor:headless advise --catalog-dir /var/lib/sql-extractor/catalog

# Tag all SalesLT tables as "hourly" and refresh Airflow DAGs
docker compose exec -T --user root airflow python3 - <<'PY'
import json, os
from pathlib import Path
p = Path("/opt/airflow/catalog/entries.json")
entries = json.loads(p.read_text(encoding="utf-8"))
for e in entries:
    if e.get("schema") == "SalesLT":
        e["schedule"] = "hourly"
p.write_text(json.dumps(entries, indent=2), encoding="utf-8")
os.chown(p, 10001, 10001)
PY
docker compose exec -T airflow airflow dags reserialize

# Test the generated Airflow DAG end-to-end
docker compose exec -T airflow airflow dags list
docker compose exec -T airflow airflow dags test sql_extractor_hourly
```

Open the Airflow Web UI at `http://localhost:8080` and fetch the generated `admin` password with:

```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

To point this same Compose stack at a real Azure SQL database and ADLS Gen2 / OneLake instead of the seeded container and local `sql_extractor_output` volume, override `MSSQL_CONN`, `SQL_EXTRACTOR_OUTPUT_URI`, and your Azure credentials in `deploy/airflow/.env` (see [`.env.example`](../deploy/airflow/.env.example)).

When finished, stop and clean up the local stack and volumes with:

```bash
docker compose down -v
```

### Large-Scale Benchmark Harness (`scripts/benchmark-airflow.sh`)

To spin up this Compose stack, seed a richly differentiated AdventureWorks-style benchmark database (`200M` `SalesLT.SalesOrderDetailEnlarged` rows + `1M` `SalesLT.Customer` rows by default), time repeated Airflow Delta extractions, and benchmark `SalesLT.Customer` Hash Full before and after DML changes:

```bash
# Full 200M Orders (3 runs) + 1M Customer Hash Full (Run 1 -> Mutate -> Run 2)
./scripts/benchmark-airflow.sh --runs 3

# Match the 100M benchmark with 4 parallel PK range partitions and 256 MB Parquet rotation
SQL_EXTRACTOR_CONNECTOR=tiberius \
SQL_EXTRACTOR_PARTITIONS=4 \
SQL_EXTRACTOR_TARGET_FILE_SIZE_MB=256 \
./scripts/benchmark-airflow.sh --skip-seed --orders-rows 100000000 --customer-rows 1000000 --runs 1

# Fast end-to-end smoke test (100k Orders, 10k Customers, 2 runs + teardown)
./scripts/benchmark-airflow.sh --smoke-test --teardown
```

On Windows PowerShell (forwarding to WSL):

```powershell
.\scripts\benchmark-airflow.ps1 --smoke-test --teardown
```

The DAG and Compose definitions forward `SQL_EXTRACTOR_CONNECTOR`, `ADBC_DRIVER`, `ADBC_DRIVER_PATH`, `SQL_EXTRACTOR_PARTITIONS`, `SQL_EXTRACTOR_TARGET_FILE_SIZE_MB`, `SQL_EXTRACTOR_PARQUET_COMPRESSION`, and `SQL_EXTRACTOR_BATCH_SIZE` to each spawned extraction container, and `benchmark-airflow.sh` triggers runs via `airflow dags trigger` with `airflow tasks state` polling to avoid racing the standalone Airflow scheduler. Reports (`summary.txt`, `summary.json`, and per-run Airflow task logs) are written under `output/benchmarks/<timestamp>/`.

See [Benchmarks](BENCHMARKS.md) for measured `100M`-row Tiberius (`p=1` / `p=4`, up to `491,586 rows/s`) vs. ADBC results and `1M`-row incremental hash-diff numbers.

---

## 8. Verification Checklist

1. **Build image**: `docker build -t sql-extractor:headless .`
2. **Seed MSSQL 2022 test DB**: Use `.github/ci-seed.sql` (as in CI) and run `sql-extractor advise` to generate `catalog/entries.json`.
3. **Verify incremental recovery in stateless containers**:
   - Run `extract --no-catalog-save` once to write baseline Delta tables and `rust_sql_extractor.state`.
   - Insert/update rows in SQL Server, then run a fresh container with the same read-only `entries.json` (`--no-catalog-save`). Confirm logs report `"Recovered incremental extraction state from Delta log"` and only changed rows are extracted.
4. **Verify failure propagation**: Run with an invalid connection string or table name and confirm non-zero exit code fails the Airflow task.
