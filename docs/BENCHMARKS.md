# Large-Scale Benchmark Results (MSSQL, PostgreSQL & Oracle → Delta Lake)

This page documents end-to-end throughput, scaling, and Delta Lake storage benchmarks across **SQL Server** (comparing **v0.4.0** direct Tiberius Arrow builders, parallel PK partitioning, Parquet rotation, and incremental hash-diff merge against the earlier baseline using [`scripts/benchmark-airflow.sh`](../scripts/benchmark-airflow.sh)), **PostgreSQL 17** (**v0.5.0** pure-Rust binary `COPY` Arrow streaming, `ctid` heap-page partitioning, and default `zstd(3)` Parquet compression), and **Oracle 26ai Free** (**v0.6.0** pure-Rust `oracledb` Thin driver, Arrow 59 streaming, `DBA_EXTENTS` physical `ROWID` block-range partitioning, and default `zstd(3)` compression).

---

## Test Environment & Dataset

- **Database**: `BenchDb` on Microsoft SQL Server 2022 (`mcr.microsoft.com/mssql/server:2022-latest`, `max server memory = 6144 MB`, seeded via `scripts/benchmark-sql/`).
- **Tables**:
  - `SalesLT.SalesOrderDetailEnlarged`: **100,000,000 rows** (clustered PK `SalesOrderDetailID`, 17 columns including `DATETIME2`, `MONEY`, `NUMERIC`, `UNIQUEIDENTIFIER`, `NVARCHAR`).
  - `SalesLT.Customer`: **1,000,000 rows** (clustered PK `CustomerID`, 15 columns; mutated between Hash Full runs with `+1,000` inserts, `~5,000` updates, `-500` deletes → `1,000,500` rows).
- **Orchestrator**: Apache Airflow `2.10.4` (`DockerOperator`, per-table execution mode, `--batch-size 50000`, `--target-file-size-mb 256` on new runs, `--no-catalog-save`).
- **Backends tested**:
  - **Tiberius** (`--connector tiberius`, Rust TDS + direct Arrow column builders).
  - **ADBC** (`--connector adbc --adbc-driver mssql`, Columnar `mssql` ADBC driver `v1.9.0` + Arrow→Delta schema normalization).

---

## 1. 100M `SalesLT.SalesOrderDetailEnlarged` (`FullExtract` → Delta)

| Configuration | Airflow Wall (s) | Extractor (s) | Throughput (rows/s) | Speedup vs Baseline | Parquet Files | Delta Size (MB) |
|---|---:|---:|---:|---:|---:|---:|
| **Previous Baseline** *(Tiberius, p=1, no rotation)* | 570.92 | 559.89 | 178,605 | 1.00× | 1 | 8,792.95 |
| **Previous Reset Run** *(Tiberius, p=1, no rotation)* | 601.14 | 585.68 | 170,741 | 0.96× | 1 | 8,792.94 |
| **New Tiberius (`p=1`, `256 MB` rotation)** | 413.65 | 402.35 | 248,541 | **1.39×** | 35 | 8,801.63 |
| **New Tiberius (`p=4`, `256 MB` rotation)** | **214.95** | **203.42** | **491,586** | **2.75×** | 36 | 8,802.40 |
| **ADBC (`mssql` v1.9.0, `p=1`, `256 MB` rotation)** | 499.91 | 488.66 | 204,643 | 1.15× | 26 | **6,559.65** |
| **ADBC (`mssql` v1.9.0, `p=4`, `256 MB` rotation)** | 290.45 | 281.54 | 355,187 | **1.99×** | 36 | 8,814.02 |

### Highlights (100M Rows)

- **Single-stream speedup (`p=1`)**: Direct Tiberius Arrow builders raised single-stream throughput from `178,605 rows/s` (`559.89s`) to **`248,541 rows/s` (`402.35s`)** (+39%).
- **Parallel range partitioning (`p=4`)**: Splitting `SalesOrderDetailID` into 4 concurrent PK range streams reached **`491,586 rows/s` (`203.42s`)** — a **2.75×** speedup over the previous baseline in a single atomic Delta log commit (`2` log versions total).
- **Parquet file rotation (`256 MB`)**: Instead of a single monolithic ~8.8 GB Parquet file, large extracts cleanly rotate into 26–36 downstream-friendly Parquet files.
- **ADBC (`mssql` v1.9.0)**: Single-stream ADBC produced a smaller `6,559.65 MB` Delta footprint (`26` files) by preserving compact native Arrow column types (`Int32`, `Decimal128(19, 4)`, `Timestamp`, `FixedSizeBinary(16)` → `Binary`), and scaled to **`355,187 rows/s`** at `p=4`. On a separate unhashed `1,000,000`-row `SalesLT.Customer` plain `FullExtract` preflight, ADBC completed in **`3.12s` (`320,222 rows/s`)**.

---

## 2. 1M `SalesLT.Customer` (`Hash Full` → DML Mutation → Rerun)

| Configuration & Phase | Airflow Wall (s) | Extractor (s) | Rows | Throughput (rows/s) | Total Delta Logs | Total Size (MB) | Behavior |
|---|---:|---:|---:|---:|---:|---:|---|
| **Previous Baseline Run 1** | 17.72 | 7.50 | 1,000,000 | 133,277 | 22 | 176.50 | `SaveMode::Overwrite` + 20 per-batch commits (20 parquet files) |
| **Previous Baseline Run 2 (Post-Change)** | 16.69 | 7.38 | 1,000,500 | 135,602 | **45** | **352.91** | Full overwrite + 23 new commits (41 parquet files) |
| **New Tiberius Run 1 (Baseline)** | 21.01 | 10.05 | 1,000,000 | 99,515 | **2** | 166.46 | Single atomic commit (**1 parquet file**) |
| **New Tiberius Run 2 (Post-Change)** | 20.89 | 11.23 | 1,000,500 | 89,083 | **4** | **250.94** | Incremental hash-diff: `994,500 unchanged, 1,000 inserted, 5,000 updated` (**3 parquet files**) |
| **ADBC Run 1 (Baseline)** | 20.83 | 11.47 | 1,000,000 | 87,163 | **2** | 163.48 | Single atomic commit (**1 parquet file**) |
| **ADBC Run 2 (Post-Change)** | 26.05 | 17.51 | 1,000,500 | 57,128 | **4** | **246.16** | Incremental hash-diff: `994,500 unchanged, 1,000 inserted, 5,000 updated` (**3 parquet files**) |

### Highlights (1M Hash Full)

- **Atomic commits & fewer log versions**: Baseline commits collapsed from `22` → `2` Delta log versions (`20` Parquet files → `1`).
- **True incremental hash-diff**: Post-mutation reruns skipped all **994,500 unchanged rows**, deleted only the `5,000` modified PKs (even with mixed-case `CustomerID`), and appended only the `6,000` updated/inserted rows (`4` logs total vs `45` previously, keeping Delta storage at `~246–251 MB` instead of doubling to `352.91 MB`).

---

## 3. 10M PostgreSQL 17 `public.bench_orders` (`FullExtract` → Delta)

Measured in local headless Docker containers (`postgres:17-alpine` + `sql-extractor`) on a **10,000,000-row** synthetic orders table **without an integer primary key** (`public.bench_orders`, 8 columns including `BIGINT`, `INTEGER`, `VARCHAR`, `NUMERIC(12,2)`, `NUMERIC(14,2)`, `UUID`, `DATE`, `TEXT`; `1,116 MB`, `142,858` heap pages, `SUM(order_key) = 50000005000000`, seeded in `25.24s`), using `--batch-size 100000 --target-file-size-mb 256 --force-full --no-catalog-save`:

| Configuration | Wall (s) | Extractor (s) | Throughput (rows/s) | Parquet Files | Delta Logs | Delta Size (MB) | Verified Rows |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`postgres` (`p=1`, `zstd(3)`)** | 9.70 | 9.04 | 1,105,901 | 1 | 2 | 225.84 | 10,000,000 |
| **`postgres` (`p=4` `ctid`, `zstd(3)`)** | 7.78 | **6.81** | **1,469,421** | 4 | 2 | 226.77 | 10,000,000 |
| **`postgres` (`p=4` `ctid`, `snappy`)** | **6.33** | **5.49** | **1,820,773** | 4 | 2 | 451.06 | 10,000,000 |
| **`adbc` (`postgresql` v1.13.0, `p=1`, `zstd(3)`)** | 10.43 | 9.86 | 1,014,679 | 1 | 2 | **195.82** | 10,000,000 |
| **`adbc` (`postgresql` v1.13.0, `p=4` `ctid`, `zstd(3)`)** | 15.37 | 14.69 | 680,804 | 4 | 2 | 226.81 | 10,000,000 |

### Highlights (10M PostgreSQL Rows)

- **Binary `COPY` → Arrow + `ctid` page partitioning (no PK required)**: Because `public.bench_orders` has no integer primary key, `PostgresDialect` automatically slices the `142,858` heap pages by physical `ctid` range (`p=4`). The pure-Rust `postgres` backend extracts 10M rows in **`6.81s` (`1,469,421 rows/s`)** with default `zstd(3)` compression, or **`5.49s` (`1,820,773 rows/s`)** with `snappy` (`1.65×` over single-stream ZSTD).
- **Default `zstd(3)` cuts Delta storage by ~50%**: On `postgres p=4`, `zstd(3)` reduces output size from **`451.06 MB`** (`snappy`) down to **`226.77 MB`** with zero row loss and a single atomic Delta commit (`2` log versions).
- **Why native `postgres p=4` beat `adbc p=4` (`2.16×`)**: In parallel partitioned mode, Delta schema initialization derives target Arrow column types (`Int64`, `Decimal128(38,10)`, `Utf8`) from catalog metadata. `PostgresConnector`'s binary `COPY` decoder (`PgRowBatchBuilder`) writes directly into those target Arrow arrays, hitting the zero-copy fast path, whereas ADBC `postgresql` v1.13.0 emits source-width arrays (`Int32`, `Decimal128(12,2)`, `Date32`, `FixedSizeBinary(16)` UUID) that require full-column normalization and UUID string formatting on 4 concurrent workers.

---

## 4. 10M Oracle 26ai Free `BENCH.BENCH_ORDERS` (`FullExtract` → Delta)

Measured in local headless Docker containers (`ghcr.io/gvenzl/oracle-free:23-slim-faststart`, capped at 2 server CPUs, + `sql-extractor:headless`) on a **10,000,000-row** synthetic orders table **without a primary key** (`BENCH.BENCH_ORDERS`, 8 columns: `NUMBER(18,0)`, `NUMBER(10,0)`, `VARCHAR2(16)`, `NUMBER(12,2)`, `NUMBER(14,2)`, `VARCHAR2(36)`, `DATE`, `VARCHAR2(64)`; `1,280.56 MB`, `163,912` blocks across `212` extents, `SUM(ORDER_KEY) = 50000005000000`, seeded via direct-path `INSERT /*+ APPEND */` in `25.44s`, with `SELECT ON SYS.DBA_EXTENTS` granted), using `--batch-size 100000 --target-file-size-mb 256 --force-full --no-catalog-save`:

| Configuration | Wall (s) | Extractor (s) | Throughput (rows/s) | Speedup vs `p=1` | Parquet Files | Delta Logs | Delta Size (MB) | Verified Rows |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`oracle` (`p=1`, `zstd(3)`, `fetch=1000`)** | 17.25 | 16.84 | 593,981 | 1.00× | 1 | 2 | 41.06 | 10,000,000 |
| **`oracle` (`p=2` `ROWID`, `zstd(3)`, `fetch=1000`)** | 10.94 | 10.48 | 954,118 | 1.61× | 2 | 2 | 41.25 | 10,000,000 |
| **`oracle` (`p=4` `ROWID`, `zstd(3)`, `fetch=1000`)** | 6.88 | 6.44 | **1,553,632** | **2.62×** | 4 | 2 | 42.20 | 10,000,000 |
| **`oracle` (`p=4` `ROWID`, `zstd(3)`, `fetch=10000`)** | 6.74 | **6.28** | **1,593,069** | **2.68×** | 4 | 2 | 42.20 | 10,000,000 |
| **`oracle` (`p=4` `ROWID`, `snappy`, `fetch=10000`)** | **6.68** | **6.23** | **1,606,095** | **2.70×** | 4 | 2 | 192.04 | 10,000,000 |

### Highlights (10M Oracle Rows)

- **Physical `ROWID` block-range partitioning (no PK required)**: Using `DBA_EXTENTS` + `ALL_OBJECTS` + `ALL_TABLES` + `DBMS_ROWID.ROWID_CREATE`, `OracleDialect` sliced the `163,912` blocks (`212` extents) into 4 balanced ranges producing **`2,401,688` / `2,468,275` / `2,532,410` / `2,597,627` rows** (within ±3.9% of an ideal 2.5M split), scaling **`2.62×`–`2.70×`** over `p=1` even under Oracle Free's 2-CPU server cap and committing in a single atomic Delta transaction (`2` log versions).
- **Default `fetch_array_size=1000` is already well-tuned locally**: Default URI settings reach **`1,553,632 rows/s` (`6.44s`)**; raising `fetch_array_size=10000&prefetch_rows=10000` adds **`+2.5%`** on local Docker networking (`6.28s` / `1,593,069 rows/s`) and helps more over higher-latency WAN/cloud links.
- **Compression note (`zstd(3)` vs `snappy` & dataset compressibility)**: On the same Oracle dataset, default `zstd(3)` cut Delta storage **`4.55×`** compared to `snappy` (`42.20 MB` vs `192.04 MB`) for only `0.05s` extra time. The smaller `42.20 MB` footprint compared to PostgreSQL's `226.77 MB` reflects the synthetic `ORDER_UID` values used in this run (sequential `LPAD`-formatted strings compress tighter than PostgreSQL's `md5(g::text)::uuid`).

---

## Reproducing the Benchmarks

### MSSQL + Airflow Benchmark

See [`docs/AIRFLOW.md`](AIRFLOW.md#large-scale-benchmark-harness-scriptsbenchmark-airflowsh) for Compose prerequisites. Summary commands from the repository root (Linux / WSL Ubuntu):

```bash
# 1. Seed 100M Orders + 1M Customers once
./scripts/benchmark-airflow.sh --orders-rows 100000000 --customer-rows 1000000 --seed-only

# 2. Tiberius (4 parallel PK partitions + 256 MB Parquet rotation)
SQL_EXTRACTOR_CONNECTOR=tiberius \
SQL_EXTRACTOR_PARTITIONS=4 \
SQL_EXTRACTOR_TARGET_FILE_SIZE_MB=256 \
./scripts/benchmark-airflow.sh --skip-seed --orders-rows 100000000 --customer-rows 1000000 --runs 1

# 3. ADBC mssql backend (build image with CARGO_FEATURES="mssql,adbc,delta" + dbc install --level system mssql)
MSSQL_CONN="sqlserver://sa:Strong%21Password123@mssql:1433?database=BenchDb&trustServerCertificate=true" \
SQL_EXTRACTOR_CONNECTOR=adbc \
ADBC_DRIVER=mssql \
SQL_EXTRACTOR_PARTITIONS=4 \
SQL_EXTRACTOR_TARGET_FILE_SIZE_MB=256 \
./scripts/benchmark-airflow.sh --skip-seed --orders-rows 100000000 --customer-rows 1000000 --runs 1
```

### PostgreSQL 10M Benchmark

Run the standalone PostgreSQL comparison harness (`postgres` binary `COPY` vs `adbc postgresql`, `p=1` vs `p=4` `ctid`) from the repository root:

```bash
cargo build --release --features postgres,adbc,delta
./scripts/benchmark-postgres.sh all
```

### Oracle 10M Benchmark

Start `ghcr.io/gvenzl/oracle-free:23-slim-faststart`, grant `SELECT ON SYS.DBA_EXTENTS` to the benchmark user (required for physical `ROWID` block-range partitioning; otherwise `sql-extractor` falls back cleanly), seed a 10M-row table, and run `sql-extractor` with `p=4`:

```bash
docker network create oracle-bench-net
docker run -d --name sql-extractor-oracle-bench --network oracle-bench-net \
  -e ORACLE_PASSWORD=StrongOraclePassword123 \
  -e APP_USER=bench \
  -e APP_USER_PASSWORD=StrongBenchPassword123 \
  ghcr.io/gvenzl/oracle-free:23-slim-faststart

# Grant DBA_EXTENTS read access once healthy
docker exec -i sql-extractor-oracle-bench \
  sqlplus -s sys/StrongOraclePassword123@//localhost:1521/FREEPDB1 as sysdba <<< \
  "GRANT SELECT ON SYS.DBA_EXTENTS TO bench;"

# Seed BENCH.BENCH_ORDERS (10M rows), then run advise + extract
ORACLE_URI="oracle://bench:StrongBenchPassword123@sql-extractor-oracle-bench:1521/FREEPDB1"
docker run --rm --network oracle-bench-net \
  -v /tmp/oracle-bench/catalog:/var/lib/sql-extractor/catalog \
  -v /tmp/oracle-bench/output:/var/lib/sql-extractor/output \
  sql-extractor:headless \
  --connection "${ORACLE_URI}?fetch_array_size=10000&prefetch_rows=10000" \
  --connector oracle --catalog-dir /var/lib/sql-extractor/catalog \
  --output /var/lib/sql-extractor/output \
  extract --tables BENCH.BENCH_ORDERS --batch-size 100000 \
  --force-full --no-catalog-save --partitions 4 \
  --target-file-size-mb 256 --parquet-compression zstd
```
