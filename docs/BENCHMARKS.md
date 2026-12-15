# Large-Scale Benchmark Results (MSSQL + Airflow → Delta Lake)

This page documents end-to-end throughput, scaling, and Delta Lake storage benchmarks comparing **v0.4.0** (direct Tiberius Arrow builders, parallel PK partitioning, Parquet rotation, and incremental hash-diff merge) against the earlier baseline using the local Docker + Apache Airflow Compose harness ([`scripts/benchmark-airflow.sh`](../scripts/benchmark-airflow.sh)).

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

## Reproducing the Benchmark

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
