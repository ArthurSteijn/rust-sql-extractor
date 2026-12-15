#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
# Large-Scale MSSQL + Airflow Delta Extraction Benchmark
# =============================================================================
# Spins up the local Airflow + SQL Server 2022 Docker stack (deploy/airflow),
# seeds richly differentiated AdventureWorks-style tables:
#   - SalesLT.SalesOrderDetailEnlarged (default: 200,000,000 rows)
#   - SalesLT.Customer                 (default:   1,000,000 rows)
# Runs timed Airflow DAG extractions to Delta:
#   1. SalesLT.SalesOrderDetailEnlarged FullExtract x N runs (default: 3)
#   2. SalesLT.Customer Hash Full (Run 1 -> DML mutations -> Run 2)
# =============================================================================

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_DIR="${REPO_ROOT}/deploy/airflow"
SQL_DIR="${SCRIPT_DIR}/benchmark-sql"

# Defaults matching full benchmark spec
ORDERS_ROWS=200000000
ORDERS_BATCH_ROWS=2000000
CUSTOMER_ROWS=1000000
CUSTOMER_BATCH_ROWS=250000
RUNS=3
BATCH_SIZE=50000
CUSTOMER_UPDATES=5000
CUSTOMER_INSERTS=1000
CUSTOMER_DELETES=500

BENCH_DB="BenchDb"
SA_PASSWORD="${MSSQL_SA_PASSWORD:-Strong!Password123}"
MSSQL_MAX_MEM_MB=6144
IMAGE="${SQL_EXTRACTOR_IMAGE:-sql-extractor:headless}"
RESULTS_DIR=""

SKIP_SEED=0
RESEED=0
SKIP_ORDERS=0
SKIP_CUSTOMERS=0
SEED_ONLY=0
KEEP_DELTA_HISTORY=0
REBUILD=0
TEARDOWN=0
SMOKE_TEST=0

usage() {
    cat <<'EOF'
Usage: ./scripts/benchmark-airflow.sh [OPTIONS]

Spins up MSSQL 2022 + Airflow Docker Compose, seeds differentiated AdventureWorks-style
tables, and times Airflow Delta extractions:
  1) SalesLT.SalesOrderDetailEnlarged FullExtract (default 200M rows, 3 timed runs)
  2) SalesLT.Customer Hash Full (default 1M rows: Run 1 -> DML changes -> Run 2)

Options:
  --orders-rows N          Target rows for SalesLT.SalesOrderDetailEnlarged (default: 200000000)
  --orders-batch-rows N    SQL seed batch size for Orders (default: 2000000)
  --customer-rows N        Target rows for SalesLT.Customer (default: 1000000)
  --customer-batch-rows N  SQL seed batch size for Customer (default: 250000)
  --runs N                 Number of timed Airflow runs for Orders (default: 3)
  --batch-size N           sql-extractor --batch-size for Airflow runs (default: 50000)
  --customer-updates N     Customer rows to UPDATE between Hash Full runs (default: 5000)
  --customer-inserts N     Customer rows to INSERT between Hash Full runs (default: 1000)
  --customer-deletes N     Customer rows to DELETE between Hash Full runs (default: 500)
  --database NAME          Target MSSQL database name (default: BenchDb)
  --sa-password PWD        SQL Server sa password (default: Strong!Password123)
  --mssql-max-mem-mb N     SQL Server max server memory in MB (default: 6144)
  --results-dir PATH       Directory for logs, summary.txt, and summary.json
  --smoke-test             Fast E2E validation (100k orders, 10k customers, 2 runs)
  --skip-seed              Skip database seeding (use existing rows)
  --reseed                 Drop and recreate benchmark database from scratch
  --skip-orders            Skip SalesOrderDetailEnlarged benchmark
  --skip-customers         Skip Customer Hash Full benchmark
  --seed-only              Seed tables and refresh Airflow catalog/DAGs, then stop before extractions
  --keep-delta-history     Do not clear Delta output between Orders benchmark runs
  --rebuild                Rebuild sql-extractor:headless and airflow Docker images
  --teardown               Run 'docker compose down -v' after benchmark completes
  -h, --help               Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --orders-rows)        ORDERS_ROWS="$2"; shift 2 ;;
        --orders-batch-rows)  ORDERS_BATCH_ROWS="$2"; shift 2 ;;
        --customer-rows)      CUSTOMER_ROWS="$2"; shift 2 ;;
        --customer-batch-rows) CUSTOMER_BATCH_ROWS="$2"; shift 2 ;;
        --runs)               RUNS="$2"; shift 2 ;;
        --batch-size)         BATCH_SIZE="$2"; shift 2 ;;
        --customer-updates)   CUSTOMER_UPDATES="$2"; shift 2 ;;
        --customer-inserts)   CUSTOMER_INSERTS="$2"; shift 2 ;;
        --customer-deletes)   CUSTOMER_DELETES="$2"; shift 2 ;;
        --database)           BENCH_DB="$2"; shift 2 ;;
        --sa-password)        SA_PASSWORD="$2"; shift 2 ;;
        --mssql-max-mem-mb)   MSSQL_MAX_MEM_MB="$2"; shift 2 ;;
        --results-dir)        RESULTS_DIR="$2"; shift 2 ;;
        --smoke-test)         SMOKE_TEST=1; shift ;;
        --skip-seed)          SKIP_SEED=1; shift ;;
        --reseed)             RESEED=1; shift ;;
        --skip-orders)        SKIP_ORDERS=1; shift ;;
        --skip-customers)     SKIP_CUSTOMERS=1; shift ;;
        --seed-only)          SEED_ONLY=1; shift ;;
        --keep-delta-history) KEEP_DELTA_HISTORY=1; shift ;;
        --rebuild)            REBUILD=1; shift ;;
        --teardown)           TEARDOWN=1; shift ;;
        -h|--help)            usage; exit 0 ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

if [[ "$SMOKE_TEST" -eq 1 ]]; then
    ORDERS_ROWS=100000
    ORDERS_BATCH_ROWS=50000
    CUSTOMER_ROWS=10000
    CUSTOMER_BATCH_ROWS=10000
    RUNS=2
    CUSTOMER_UPDATES=200
    CUSTOMER_INSERTS=50
    CUSTOMER_DELETES=25
fi

if [[ -z "$RESULTS_DIR" ]]; then
    RESULTS_DIR="${REPO_ROOT}/output/benchmarks/$(date +%Y%m%d-%H%M%S)"
fi
mkdir -p "$RESULTS_DIR"

log() {
    printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"
}

die() {
    printf '[%s] ERROR: %s\n' "$(date +%H:%M:%S)" "$*" >&2
    exit 1
}

now_sec() {
    python3 -c 'import time; print(f"{time.monotonic():.6f}")' 2>/dev/null || date +%s.%N
}

elapsed_sec() {
    python3 -c "print(f'{float($2) - float($1):.3f}')"
}

fmt_duration() {
    python3 -c "
s = float($1)
m, rem = divmod(s, 60)
h, m = divmod(int(m), 60)
if h > 0:
    print(f'{h}h {m:02d}m {rem:05.2f}s')
elif m > 0:
    print(f'{m}m {rem:05.2f}s')
else:
    print(f'{rem:.2f}s')
"
}

compose() {
    (cd "$COMPOSE_DIR" && docker compose "$@")
}

sqlcmd_exec() {
    compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd \
        -S localhost -U sa -P "$SA_PASSWORD" -C -b "$@"
}

sqlcmd_scalar() {
    local db="$1"
    local query="$2"
    sqlcmd_exec -d "$db" -h -1 -W -Q "SET NOCOUNT ON; $query" | tr -d '\r' | awk 'NF {print; exit}'
}

inspect_delta_dir() {
    local subpath="$1"
    docker run --rm --user root \
        -v sql_extractor_output:/out:ro \
        debian:bookworm-slim \
        sh -c "
            d=\"/out/$subpath\"
            if [ ! -d \"\$d\" ]; then
                echo '0|0|0'
                exit 0
            fi
            pq=\$(find \"\$d\" -maxdepth 1 -type f -name '*.parquet' | wc -l)
            logs=0
            if [ -d \"\$d/_delta_log\" ]; then
                logs=\$(find \"\$d/_delta_log\" -maxdepth 1 -type f -name '*.json' | wc -l)
            fi
            bytes=\$(du -sb \"\$d\" | awk '{print \$1}')
            echo \"\${pq}|\${logs}|\${bytes}\"
        " | tr -d '\r'
}

clear_delta_dir() {
    local subpath="$1"
    docker run --rm --user root \
        -v sql_extractor_output:/out \
        debian:bookworm-slim \
        sh -c "rm -rf \"/out/$subpath\" && chown -R 10001:10001 /out"
}

parse_extractor_metrics() {
    local logfile="$1"
    python3 - "$logfile" <<'PY'
import re, sys
from pathlib import Path
text = Path(sys.argv[1]).read_text(encoding="utf-8", errors="replace")
m = re.findall(r"Extraction complete:.*?(\d+)\s+rows in\s+([0-9.]+)s(?:\s+\((\d+)\s+rows/s\))?", text)
if m:
    rows, secs, rate = m[-1]
    if not rate and float(secs) > 0:
        rate = str(int(round(int(rows) / float(secs))))
    print(f"{rows}|{secs}|{rate or 0}")
else:
    print("0|0|0")
PY
}

run_airflow_dag() {
    local dag_id="$1"
    local task_id="$2"
    local run_id="$3"
    local logfile="$4"

    compose exec -T airflow airflow dags trigger -r "$run_id" "$dag_id" >/dev/null

    local state=""
    while true; do
        state="$(compose exec -T airflow airflow tasks state "$dag_id" "$task_id" "$run_id" 2>/dev/null | tr -d '\r' | awk 'NF {line=$0} END {print line}' || true)"
        case "$state" in
            success|failed|up_for_retry|upstream_failed|skipped|removed)
                break
                ;;
        esac
        sleep 2
    done

    local container_log=""
    container_log="$(compose exec -T airflow sh -c "find /opt/airflow/logs -path '*${run_id}*' -type f -name '*.log' | sort | head -n 1" 2>/dev/null | tr -d '\r' || true)"
    if [[ -n "$container_log" ]]; then
        compose exec -T airflow cat "$container_log" >"$logfile" 2>/dev/null || true
    else
        printf 'Airflow task finished with state=%s, but no log file found for run_id=%s\n' "$state" "$run_id" >"$logfile"
    fi

    if [[ "$state" != "success" ]]; then
        tail -n 40 "$logfile" >&2 || true
        die "Airflow DAG ${dag_id} task ${task_id} run ${run_id} ended with state=${state}"
    fi
}

# -----------------------------------------------------------------------------
# Phase 1: Preflight & Docker Images
# -----------------------------------------------------------------------------
command -v docker >/dev/null 2>&1 || die "docker CLI not found in PATH"
docker compose version >/dev/null 2>&1 || die "docker compose v2 plugin not found"
command -v python3 >/dev/null 2>&1 || die "python3 not found in PATH"
[[ -S /var/run/docker.sock ]] || die "/var/run/docker.sock not found"

DOCKER_GID="$(stat -c '%g' /var/run/docker.sock)"
BENCH_MSSQL_CONN="${MSSQL_CONN:-server=mssql,1433;database=${BENCH_DB};user=sa;password=${SA_PASSWORD};TrustServerCertificate=true}"
BENCH_CONNECTOR="${SQL_EXTRACTOR_CONNECTOR:-}"
BENCH_ADBC_DRIVER="${ADBC_DRIVER:-}"
BENCH_ADBC_DRIVER_PATH="${ADBC_DRIVER_PATH:-}"
BENCH_PARTITIONS="${SQL_EXTRACTOR_PARTITIONS:-}"
BENCH_TARGET_FILE_SIZE_MB="${SQL_EXTRACTOR_TARGET_FILE_SIZE_MB:-}"

export DOCKER_GID
export MSSQL_SA_PASSWORD="$SA_PASSWORD"
export MSSQL_CONN="$BENCH_MSSQL_CONN"
export SQL_EXTRACTOR_IMAGE="$IMAGE"
export SQL_EXTRACTOR_BATCH_SIZE="$BATCH_SIZE"
export SQL_EXTRACTOR_NO_CATALOG_SAVE="true"
export SQL_EXTRACTOR_CONNECTOR="$BENCH_CONNECTOR"
export ADBC_DRIVER="$BENCH_ADBC_DRIVER"
export ADBC_DRIVER_PATH="$BENCH_ADBC_DRIVER_PATH"
export SQL_EXTRACTOR_PARTITIONS="$BENCH_PARTITIONS"
export SQL_EXTRACTOR_TARGET_FILE_SIZE_MB="$BENCH_TARGET_FILE_SIZE_MB"

log "Benchmark configuration:"
log "  Mode               : $( [[ "$SMOKE_TEST" -eq 1 ]] && echo 'SMOKE TEST' || echo 'FULL BENCHMARK' )"
log "  Database           : ${BENCH_DB} (MSSQL max mem: ${MSSQL_MAX_MEM_MB} MB)"
log "  Connector / Driver : ${BENCH_CONNECTOR:-auto} (adbc_driver=${BENCH_ADBC_DRIVER:-none}, partitions=${BENCH_PARTITIONS:-1}, target_file_mb=${BENCH_TARGET_FILE_SIZE_MB:-default})"
log "  Orders target      : ${ORDERS_ROWS} rows (seed batch: ${ORDERS_BATCH_ROWS})"
log "  Customer target    : ${CUSTOMER_ROWS} rows (seed batch: ${CUSTOMER_BATCH_ROWS})"
log "  Orders Airflow runs: ${RUNS} (extract batch-size: ${BATCH_SIZE})"
log "  Customer mutations : +${CUSTOMER_INSERTS} ins / ~${CUSTOMER_UPDATES} upd / -${CUSTOMER_DELETES} del"
log "  Results directory  : ${RESULTS_DIR}"

if [[ "$REBUILD" -eq 1 ]] || ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    log "Building headless image ${IMAGE}..."
    (cd "$REPO_ROOT" && docker build -t "$IMAGE" .)
else
    log "Using existing image ${IMAGE} (pass --rebuild to rebuild)"
fi

# -----------------------------------------------------------------------------
# Phase 2: Spin Up MSSQL + Airflow Stack
# -----------------------------------------------------------------------------
log "Starting MSSQL + Airflow Docker Compose stack..."
if [[ "$REBUILD" -eq 1 ]]; then
    compose up -d --build
else
    compose up -d
fi

log "Waiting for mssql container to become healthy..."
for i in $(seq 1 60); do
    health="$(docker inspect --format '{{.State.Health.Status}}' "$(compose ps -q mssql)" 2>/dev/null || echo "starting")"
    if [[ "$health" == "healthy" ]]; then
        log "mssql is healthy."
        break
    fi
    if [[ "$i" -eq 60 ]]; then
        die "Timed out waiting for mssql healthcheck (status: $health)"
    fi
    sleep 2
done

log "Waiting for Airflow metadata DB and CLI readiness..."
for i in $(seq 1 60); do
    if compose exec -T airflow airflow db check >/dev/null 2>&1; then
        log "Airflow is ready."
        break
    fi
    if [[ "$i" -eq 60 ]]; then
        die "Timed out waiting for Airflow DB readiness"
    fi
    sleep 3
done

# -----------------------------------------------------------------------------
# Phase 3: Setup & Seed MSSQL
# -----------------------------------------------------------------------------
log "Copying SQL scripts into mssql container..."
compose exec -T mssql mkdir -p /tmp/bench-sql
for f in setup-db.sql seed-orders-batch.sql seed-customers-batch.sql mutate-customers.sql; do
    compose cp "${SQL_DIR}/${f}" "mssql:/tmp/bench-sql/${f}" >/dev/null
done

log "Running setup-db.sql (Reseed=${RESEED}, MaxMemMb=${MSSQL_MAX_MEM_MB})..."
sqlcmd_exec -d master \
    -v BenchDb="$BENCH_DB" MaxMemMb="$MSSQL_MAX_MEM_MB" Reseed="$RESEED" \
    -i /tmp/bench-sql/setup-db.sql >/dev/null

CUSTOMER_SEED_SECS="0.000"
ORDERS_SEED_SECS="0.000"

if [[ "$SKIP_SEED" -eq 0 ]]; then
    # Seed Customers first so Orders CustomerID range matches
    if [[ "$SKIP_CUSTOMERS" -eq 0 ]]; then
        existing_cust="$(sqlcmd_scalar "$BENCH_DB" "SELECT COUNT(*) FROM SalesLT.Customer;")"
        max_cust_id="$(sqlcmd_scalar "$BENCH_DB" "SELECT ISNULL(MAX(CustomerID), 0) FROM SalesLT.Customer;")"
        if [[ "$existing_cust" -ge "$CUSTOMER_ROWS" ]]; then
            log "SalesLT.Customer already has ${existing_cust} rows (target ${CUSTOMER_ROWS}); skipping seed."
        else
            remaining_cust=$(( CUSTOMER_ROWS - existing_cust ))
            start_id=$(( max_cust_id + 1 ))
            total_batches=$(( (remaining_cust + CUSTOMER_BATCH_ROWS - 1) / CUSTOMER_BATCH_ROWS ))
            log "Seeding ${remaining_cust} rows into SalesLT.Customer (${total_batches} batch(es) of up to ${CUSTOMER_BATCH_ROWS})..."
            t0="$(now_sec)"
            seeded=0
            batch_idx=0
            while [[ "$seeded" -lt "$remaining_cust" ]]; do
                batch_idx=$(( batch_idx + 1 ))
                cur_batch="$CUSTOMER_BATCH_ROWS"
                if (( seeded + cur_batch > remaining_cust )); then
                    cur_batch=$(( remaining_cust - seeded ))
                fi
                bt0="$(now_sec)"
                sqlcmd_exec -d "$BENCH_DB" \
                    -v BenchDb="$BENCH_DB" StartId="$start_id" BatchRows="$cur_batch" \
                    -i /tmp/bench-sql/seed-customers-batch.sql >/dev/null
                bt1="$(now_sec)"
                b_secs="$(elapsed_sec "$bt0" "$bt1")"
                seeded=$(( seeded + cur_batch ))
                start_id=$(( start_id + cur_batch ))
                b_rate="$(python3 -c "print(f'{int($cur_batch / max(float($b_secs), 0.001)):,}')")"
                log "  [Customer] Batch ${batch_idx}/${total_batches}: +${cur_batch} rows in ${b_secs}s (${b_rate} rows/s) | total $((existing_cust + seeded))/${CUSTOMER_ROWS}"
            done
            t1="$(now_sec)"
            CUSTOMER_SEED_SECS="$(elapsed_sec "$t0" "$t1")"
            log "Customer seeding finished in $(fmt_duration "$CUSTOMER_SEED_SECS")."
        fi
    fi

    # Seed SalesOrderDetailEnlarged
    if [[ "$SKIP_ORDERS" -eq 0 ]]; then
        existing_orders="$(sqlcmd_scalar "$BENCH_DB" "SELECT COUNT(*) FROM SalesLT.SalesOrderDetailEnlarged;")"
        max_order_id="$(sqlcmd_scalar "$BENCH_DB" "SELECT ISNULL(MAX(SalesOrderDetailID), 0) FROM SalesLT.SalesOrderDetailEnlarged;")"
        cust_max_for_fk="$(sqlcmd_scalar "$BENCH_DB" "SELECT CASE WHEN ISNULL(MAX(CustomerID), 0) < 1 THEN 1 ELSE MAX(CustomerID) END FROM SalesLT.Customer;")"

        if [[ "$existing_orders" -ge "$ORDERS_ROWS" ]]; then
            log "SalesLT.SalesOrderDetailEnlarged already has ${existing_orders} rows (target ${ORDERS_ROWS}); skipping seed."
        else
            remaining_orders=$(( ORDERS_ROWS - existing_orders ))
            start_id=$(( max_order_id + 1 ))
            total_batches=$(( (remaining_orders + ORDERS_BATCH_ROWS - 1) / ORDERS_BATCH_ROWS ))
            log "Seeding ${remaining_orders} rows into SalesLT.SalesOrderDetailEnlarged (${total_batches} batch(es) of up to ${ORDERS_BATCH_ROWS})..."
            t0="$(now_sec)"
            seeded=0
            batch_idx=0
            while [[ "$seeded" -lt "$remaining_orders" ]]; do
                batch_idx=$(( batch_idx + 1 ))
                cur_batch="$ORDERS_BATCH_ROWS"
                if (( seeded + cur_batch > remaining_orders )); then
                    cur_batch=$(( remaining_orders - seeded ))
                fi
                bt0="$(now_sec)"
                sqlcmd_exec -d "$BENCH_DB" \
                    -v BenchDb="$BENCH_DB" StartId="$start_id" BatchRows="$cur_batch" CustomerMaxId="$cust_max_for_fk" \
                    -i /tmp/bench-sql/seed-orders-batch.sql >/dev/null
                bt1="$(now_sec)"
                b_secs="$(elapsed_sec "$bt0" "$bt1")"
                total_elapsed="$(elapsed_sec "$t0" "$bt1")"
                seeded=$(( seeded + cur_batch ))
                start_id=$(( start_id + cur_batch ))
                eta_info="$(python3 -c "
seeded = $seeded
rem = $remaining_orders - seeded
el = max(float($total_elapsed), 0.001)
b_rate = int($cur_batch / max(float($b_secs), 0.001))
o_rate = seeded / el
pct = ( ($existing_orders + seeded) / max($ORDERS_ROWS, 1) ) * 100.0
eta_s = rem / max(o_rate, 1.0)
m, s = divmod(int(eta_s), 60)
h, m = divmod(m, 60)
eta = f'{h}h {m:02d}m {s:02d}s' if h > 0 else f'{m}m {s:02d}s'
print(f'{b_rate:,}|{int(o_rate):,}|{pct:.1f}|{eta}')
")"
                IFS='|' read -r b_rate o_rate pct eta <<<"$eta_info"
                log "  [Orders] Batch ${batch_idx}/${total_batches}: +${cur_batch} rows in ${b_secs}s (${b_rate} rows/s, avg ${o_rate} rows/s) | $((existing_orders + seeded))/${ORDERS_ROWS} (${pct}%) | ETA ${eta}"
            done
            t1="$(now_sec)"
            ORDERS_SEED_SECS="$(elapsed_sec "$t0" "$t1")"
            log "Orders seeding finished in $(fmt_duration "$ORDERS_SEED_SECS")."
        fi
    fi
else
    log "--skip-seed specified; skipping data generation."
fi

log "Verifying row counts and value differentiation (bounded 100k sample)..."
sqlcmd_exec -d "$BENCH_DB" -Q "
SET NOCOUNT ON;
SELECT
    'SalesLT.SalesOrderDetailEnlarged' AS TableName,
    SUM(p.rows) AS ApproximateRows
FROM sys.partitions p
JOIN sys.objects o ON o.object_id = p.object_id
JOIN sys.schemas s ON s.schema_id = o.schema_id
WHERE s.name = 'SalesLT' AND o.name = 'SalesOrderDetailEnlarged' AND p.index_id IN (0, 1)
UNION ALL
SELECT
    'SalesLT.Customer' AS TableName,
    SUM(p.rows) AS ApproximateRows
FROM sys.partitions p
JOIN sys.objects o ON o.object_id = p.object_id
JOIN sys.schemas s ON s.schema_id = o.schema_id
WHERE s.name = 'SalesLT' AND o.name = 'Customer' AND p.index_id IN (0, 1);

SELECT
    COUNT(*) AS SampledOrderRows,
    COUNT(DISTINCT SalesOrderID) AS DistinctOrders,
    COUNT(DISTINCT ProductID) AS DistinctProducts,
    COUNT(DISTINCT UnitPrice) AS DistinctUnitPrices,
    COUNT(DISTINCT CarrierTrackingNumber) AS DistinctTrackingNums,
    COUNT(DISTINCT TerritoryID) AS DistinctTerritories,
    MIN(OrderDate) AS MinOrderDate,
    MAX(OrderDate) AS MaxOrderDate
FROM SalesLT.SalesOrderDetailEnlarged
WHERE SalesOrderDetailID <= 100000;

SELECT
    COUNT(*) AS SampledCustomerRows,
    COUNT(DISTINCT CompanyName) AS DistinctCompanies,
    COUNT(DISTINCT EmailAddress) AS DistinctEmails,
    COUNT(DISTINCT FirstName) AS DistinctFirstNames,
    COUNT(DISTINCT LastName) AS DistinctLastNames,
    COUNT(DISTINCT SalesPerson) AS DistinctSalesReps
FROM SalesLT.Customer
WHERE CustomerID <= 100000;
" | tee "${RESULTS_DIR}/db_stats.txt"

# -----------------------------------------------------------------------------
# Phase 4: Advise Catalog & Configure Airflow Benchmark DAGs
# -----------------------------------------------------------------------------
log "Preparing catalog & output volumes (UID/GID 10001)..."
docker run --rm --user root \
    -v sql_extractor_catalog:/cat \
    -v sql_extractor_output:/out \
    debian:bookworm-slim \
    sh -c 'rm -f /cat/entries.json /cat/.catalog.lock && chown -R 10001:10001 /cat /out && chmod 0755 /cat /out'

log "Running sql-extractor advise on SalesLT.%..."
docker run --rm --network sql_extractor_airflow \
    -e "MSSQL_CONN=$BENCH_MSSQL_CONN" \
    -e "SQL_EXTRACTOR_CONNECTOR=$BENCH_CONNECTOR" \
    -e "ADBC_DRIVER=$BENCH_ADBC_DRIVER" \
    -e "ADBC_DRIVER_PATH=$BENCH_ADBC_DRIVER_PATH" \
    -v sql_extractor_catalog:/var/lib/sql-extractor/catalog \
    "$IMAGE" advise --filter "SalesLT.%" --catalog-dir /var/lib/sql-extractor/catalog

log "Configuring benchmark catalog schedules and hash settings..."
compose exec -T --user root airflow python3 - <<'PY'
import json, os
from pathlib import Path

p = Path("/opt/airflow/catalog/entries.json")
entries = json.loads(p.read_text(encoding="utf-8"))
updated = []
for e in entries:
    schema = e.get("schema")
    table = e.get("table")
    if schema == "SalesLT" and table == "SalesOrderDetailEnlarged":
        e["enabled"] = True
        e["strategy"] = "FullExtract"
        e["use_hashing"] = False
        e["schedule"] = "bench_orders"
        e["priority"] = 100
        updated.append(e)
    elif schema == "SalesLT" and table == "Customer":
        e["enabled"] = True
        e["strategy"] = "FullExtract"
        e["use_hashing"] = True
        e["schedule"] = "bench_customer"
        e["priority"] = 100
        updated.append(e)

if not updated:
    raise SystemExit("No target SalesLT tables found in catalog/entries.json")

p.write_text(json.dumps(updated, indent=2), encoding="utf-8")
os.chown(p, 10001, 10001)
for e in updated:
    print(f"Configured {e['schema']}.{e['table']}: strategy={e['strategy']} use_hashing={e['use_hashing']} schedule={e['schedule']}")
PY

log "Reserializing Airflow DAGs..."
compose exec -T \
    -e "MSSQL_CONN=$BENCH_MSSQL_CONN" \
    -e "SQL_EXTRACTOR_BATCH_SIZE=$BATCH_SIZE" \
    -e "SQL_EXTRACTOR_CONNECTOR=$BENCH_CONNECTOR" \
    -e "ADBC_DRIVER=$BENCH_ADBC_DRIVER" \
    -e "ADBC_DRIVER_PATH=$BENCH_ADBC_DRIVER_PATH" \
    -e "SQL_EXTRACTOR_PARTITIONS=$BENCH_PARTITIONS" \
    -e "SQL_EXTRACTOR_TARGET_FILE_SIZE_MB=$BENCH_TARGET_FILE_SIZE_MB" \
    airflow airflow dags reserialize >/dev/null

DAGS_LIST="$(compose exec -T airflow airflow dags list 2>/dev/null || true)"
printf '%s\n' "$DAGS_LIST" | grep -q "sql_extractor_bench_orders" || [[ "$SKIP_ORDERS" -eq 1 ]] || die "DAG sql_extractor_bench_orders not found"
printf '%s\n' "$DAGS_LIST" | grep -q "sql_extractor_bench_customer" || [[ "$SKIP_CUSTOMERS" -eq 1 ]] || die "DAG sql_extractor_bench_customer not found"

# Ensure DAGs are unpaused and SchedulerJob is alive before triggering
compose exec -T airflow airflow dags unpause sql_extractor_bench_orders >/dev/null 2>&1 || true
compose exec -T airflow airflow dags unpause sql_extractor_bench_customer >/dev/null 2>&1 || true
for j in $(seq 1 30); do
    if compose exec -T airflow airflow jobs check --job-type SchedulerJob --local >/dev/null 2>&1; then
        break
    fi
    sleep 2
done

# -----------------------------------------------------------------------------
# Phase 5: Benchmark 1 - SalesOrderDetailEnlarged via Airflow (N runs)
# -----------------------------------------------------------------------------
ORDERS_RESULTS_FILE="${RESULTS_DIR}/orders_runs.tsv"
: > "$ORDERS_RESULTS_FILE"

if [[ "$SKIP_ORDERS" -eq 0 && "$SEED_ONLY" -eq 0 ]]; then
    log "=== Benchmark 1: SalesLT.SalesOrderDetailEnlarged -> Delta via Airflow (${RUNS} runs) ==="
    for run in $(seq 1 "$RUNS"); do
        if [[ "$KEEP_DELTA_HISTORY" -eq 0 ]]; then
            clear_delta_dir "SalesLT/SalesOrderDetailEnlarged"
        fi
        log "[Orders Run ${run}/${RUNS}] Triggering Airflow DAG sql_extractor_bench_orders..."
        logfile="${RESULTS_DIR}/orders_run_${run}.log"
        local_run_id="bench_orders_${run}_$(date +%Y%m%d_%H%M%S)"
        t0="$(now_sec)"
        run_airflow_dag "sql_extractor_bench_orders" "extract_SalesLT.SalesOrderDetailEnlarged" "$local_run_id" "$logfile"
        t1="$(now_sec)"
        wall_secs="$(elapsed_sec "$t0" "$t1")"
        IFS='|' read -r ext_rows ext_secs ext_rate <<<"$(parse_extractor_metrics "$logfile")"
        IFS='|' read -r pq_count log_count out_bytes <<<"$(inspect_delta_dir "SalesLT/SalesOrderDetailEnlarged")"
        out_mb="$(python3 -c "print(f'{int($out_bytes) / (1024*1024):.2f}')")"
        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
            "$run" "$wall_secs" "$ext_rows" "$ext_secs" "$ext_rate" "$pq_count" "$log_count" "$out_bytes" >> "$ORDERS_RESULTS_FILE"
        log "[Orders Run ${run}/${RUNS}] Wall=${wall_secs}s | Extractor=${ext_secs}s (${ext_rows} rows, ${ext_rate} rows/s) | Delta: ${pq_count} parquet, ${log_count} log(s), ${out_mb} MB"
    done
fi

# -----------------------------------------------------------------------------
# Phase 6: Benchmark 2 - Customer Hash Full (Run 1 -> Mutate -> Run 2)
# -----------------------------------------------------------------------------
CUSTOMER_RESULTS_FILE="${RESULTS_DIR}/customer_runs.tsv"
: > "$CUSTOMER_RESULTS_FILE"
MUTATION_STATS=""

if [[ "$SKIP_CUSTOMERS" -eq 0 && "$SEED_ONLY" -eq 0 ]]; then
    log "=== Benchmark 2: SalesLT.Customer Hash Full via Airflow (Run 1 -> Mutate -> Run 2) ==="
    clear_delta_dir "SalesLT/Customer"

    log "[Customer Hash Full Run 1/2] Initial baseline extract..."
    c1_log="${RESULTS_DIR}/customer_hash_run_1.log"
    c1_run_id="bench_cust_1_$(date +%Y%m%d_%H%M%S)"
    t0="$(now_sec)"
    run_airflow_dag "sql_extractor_bench_customer" "extract_SalesLT.Customer" "$c1_run_id" "$c1_log"
    t1="$(now_sec)"
    c1_wall="$(elapsed_sec "$t0" "$t1")"
    IFS='|' read -r c1_rows c1_secs c1_rate <<<"$(parse_extractor_metrics "$c1_log")"
    IFS='|' read -r c1_pq c1_logs c1_bytes <<<"$(inspect_delta_dir "SalesLT/Customer")"
    c1_mb="$(python3 -c "print(f'{int($c1_bytes) / (1024*1024):.2f}')")"
    printf '1\tbaseline\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$c1_wall" "$c1_rows" "$c1_secs" "$c1_rate" "$c1_pq" "$c1_logs" "$c1_bytes" >> "$CUSTOMER_RESULTS_FILE"
    log "[Customer Hash Full Run 1/2] Wall=${c1_wall}s | Extractor=${c1_secs}s (${c1_rows} rows, ${c1_rate} rows/s) | Delta: ${c1_pq} parquet, ${c1_logs} log(s), ${c1_mb} MB"

    log "Applying DML mutations to SalesLT.Customer (+${CUSTOMER_INSERTS} ins, ~${CUSTOMER_UPDATES} upd, -${CUSTOMER_DELETES} del)..."
    MUTATION_STATS="$(sqlcmd_exec -d "$BENCH_DB" -h -1 -W \
        -v BenchDb="$BENCH_DB" UpdateCount="$CUSTOMER_UPDATES" InsertCount="$CUSTOMER_INSERTS" DeleteCount="$CUSTOMER_DELETES" \
        -i /tmp/bench-sql/mutate-customers.sql | tr -d '\r' | awk 'NF {line=$0} END {print line}')"
    log "Customer mutation result (Before Updated Inserted Deleted After): ${MUTATION_STATS}"

    log "[Customer Hash Full Run 2/2] Post-mutation rerun (preserving Delta table)..."
    c2_log="${RESULTS_DIR}/customer_hash_run_2.log"
    c2_run_id="bench_cust_2_$(date +%Y%m%d_%H%M%S)"
    t0="$(now_sec)"
    run_airflow_dag "sql_extractor_bench_customer" "extract_SalesLT.Customer" "$c2_run_id" "$c2_log"
    t1="$(now_sec)"
    c2_wall="$(elapsed_sec "$t0" "$t1")"
    IFS='|' read -r c2_rows c2_secs c2_rate <<<"$(parse_extractor_metrics "$c2_log")"
    IFS='|' read -r c2_pq c2_logs c2_bytes <<<"$(inspect_delta_dir "SalesLT/Customer")"
    c2_mb="$(python3 -c "print(f'{int($c2_bytes) / (1024*1024):.2f}')")"
    printf '2\tpost_change\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$c2_wall" "$c2_rows" "$c2_secs" "$c2_rate" "$c2_pq" "$c2_logs" "$c2_bytes" >> "$CUSTOMER_RESULTS_FILE"
    log "[Customer Hash Full Run 2/2] Wall=${c2_wall}s | Extractor=${c2_secs}s (${c2_rows} rows, ${c2_rate} rows/s) | Delta: ${c2_pq} parquet, ${c2_logs} log(s), ${c2_mb} MB"
fi

# -----------------------------------------------------------------------------
# Phase 7: Generate Summary Report (summary.txt & summary.json)
# -----------------------------------------------------------------------------
python3 - "$RESULTS_DIR" "$BENCH_DB" "$ORDERS_ROWS" "$CUSTOMER_ROWS" "$BATCH_SIZE" "$CUSTOMER_SEED_SECS" "$ORDERS_SEED_SECS" "$MUTATION_STATS" <<'PY'
import json
import sys
from pathlib import Path

results_dir = Path(sys.argv[1])
bench_db = sys.argv[2]
orders_target = int(sys.argv[3])
customer_target = int(sys.argv[4])
batch_size = int(sys.argv[5])
cust_seed_s = float(sys.argv[6])
orders_seed_s = float(sys.argv[7])
mutation_raw = sys.argv[8].strip()

orders_runs = []
orders_tsv = results_dir / "orders_runs.tsv"
if orders_tsv.exists() and orders_tsv.read_text().strip():
    for line in orders_tsv.read_text().strip().splitlines():
        r, wall, rows, ext_s, rate, pq, logs, b = line.split("\t")
        orders_runs.append({
            "run": int(r),
            "wall_secs": float(wall),
            "rows": int(rows),
            "extractor_secs": float(ext_s),
            "rows_per_sec": int(rate),
            "parquet_files": int(pq),
            "delta_log_versions": int(logs),
            "bytes": int(b),
        })

cust_runs = []
cust_tsv = results_dir / "customer_runs.tsv"
if cust_tsv.exists() and cust_tsv.read_text().strip():
    for line in cust_tsv.read_text().strip().splitlines():
        r, phase, wall, rows, ext_s, rate, pq, logs, b = line.split("\t")
        cust_runs.append({
            "run": int(r),
            "phase": phase,
            "wall_secs": float(wall),
            "rows": int(rows),
            "extractor_secs": float(ext_s),
            "rows_per_sec": int(rate),
            "parquet_files": int(pq),
            "delta_log_versions": int(logs),
            "bytes": int(b),
        })

orders_summary = {}
if orders_runs:
    walls = [x["wall_secs"] for x in orders_runs]
    exts = [x["extractor_secs"] for x in orders_runs]
    rates = [x["rows_per_sec"] for x in orders_runs]
    orders_summary = {
        "wall_min_secs": min(walls),
        "wall_avg_secs": round(sum(walls) / len(walls), 3),
        "wall_max_secs": max(walls),
        "extractor_min_secs": min(exts),
        "extractor_avg_secs": round(sum(exts) / len(exts), 3),
        "extractor_max_secs": max(exts),
        "avg_rows_per_sec": int(round(sum(rates) / len(rates))),
    }

mutation_parsed = {}
if mutation_raw:
    parts = mutation_raw.split()
    if len(parts) >= 5:
        mutation_parsed = {
            "before_rows": int(parts[0]),
            "updated_rows": int(parts[1]),
            "inserted_rows": int(parts[2]),
            "deleted_rows": int(parts[3]),
            "after_rows": int(parts[4]),
        }

payload = {
    "database": bench_db,
    "orders_target_rows": orders_target,
    "customer_target_rows": customer_target,
    "extract_batch_size": batch_size,
    "seed_timings_secs": {
        "customer": cust_seed_s,
        "orders": orders_seed_s,
    },
    "orders_runs": orders_runs,
    "orders_summary": orders_summary,
    "customer_mutation": mutation_parsed,
    "customer_hash_full_runs": cust_runs,
}
(results_dir / "summary.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")

lines = []
lines.append("=" * 78)
lines.append("MSSQL + Airflow Delta Benchmark Summary")
lines.append("=" * 78)
lines.append(f"Database         : {bench_db}")
lines.append(f"Extract batch    : {batch_size:,} rows")
lines.append(f"Customer seeding : {cust_seed_s:.2f}s (target {customer_target:,} rows)")
lines.append(f"Orders seeding   : {orders_seed_s:.2f}s (target {orders_target:,} rows)")
lines.append("")

if orders_runs:
    lines.append("--- SalesLT.SalesOrderDetailEnlarged (FullExtract -> Delta via Airflow) ---")
    lines.append(f"{'Run':<5} {'Wall(s)':>10} {'Extract(s)':>12} {'Rows':>14} {'Rows/s':>12} {'Parquet':>8} {'Size(MB)':>10}")
    for x in orders_runs:
        mb = x["bytes"] / (1024 * 1024)
        lines.append(
            f"{x['run']:<5} {x['wall_secs']:>10.2f} {x['extractor_secs']:>12.2f} {x['rows']:>14,} {x['rows_per_sec']:>12,} {x['parquet_files']:>8} {mb:>10.2f}"
        )
    lines.append(
        f"Wall min/avg/max     : {orders_summary['wall_min_secs']:.2f}s / {orders_summary['wall_avg_secs']:.2f}s / {orders_summary['wall_max_secs']:.2f}s"
    )
    lines.append(
        f"Extractor min/avg/max: {orders_summary['extractor_min_secs']:.2f}s / {orders_summary['extractor_avg_secs']:.2f}s / {orders_summary['extractor_max_secs']:.2f}s (avg {orders_summary['avg_rows_per_sec']:,} rows/s)"
    )
    lines.append("")

if cust_runs:
    lines.append("--- SalesLT.Customer (Hash Full -> Delta via Airflow) ---")
    if mutation_parsed:
        lines.append(
            "Mutation applied : "
            f"before={mutation_parsed['before_rows']:,}, "
            f"updated={mutation_parsed['updated_rows']:,}, "
            f"inserted={mutation_parsed['inserted_rows']:,}, "
            f"deleted={mutation_parsed['deleted_rows']:,}, "
            f"after={mutation_parsed['after_rows']:,}"
        )
    lines.append(f"{'Run':<5} {'Phase':<12} {'Wall(s)':>10} {'Extract(s)':>12} {'Rows':>12} {'Rows/s':>10} {'Logs':>6} {'Size(MB)':>10}")
    for x in cust_runs:
        mb = x["bytes"] / (1024 * 1024)
        lines.append(
            f"{x['run']:<5} {x['phase']:<12} {x['wall_secs']:>10.2f} {x['extractor_secs']:>12.2f} {x['rows']:>12,} {x['rows_per_sec']:>10,} {x['delta_log_versions']:>6} {mb:>10.2f}"
        )
    lines.append("")

lines.append(f"Artifacts saved in: {results_dir}")
lines.append("=" * 78)
summary_text = "\n".join(lines) + "\n"
(results_dir / "summary.txt").write_text(summary_text, encoding="utf-8")
print(summary_text)
PY

if [[ "$TEARDOWN" -eq 1 ]]; then
    log "Tearing down Airflow + MSSQL Docker Compose stack and volumes (--teardown)..."
    compose down -v
else
    pw="$(compose exec -T airflow cat /opt/airflow/standalone_admin_password.txt 2>/dev/null | tr -d '\r' || true)"
    log "Stack remains running. Airflow UI: http://localhost:8080 (admin password: ${pw:-check /opt/airflow/standalone_admin_password.txt})"
    log "To stop and remove containers/volumes later: (cd deploy/airflow && docker compose down -v)"
fi
