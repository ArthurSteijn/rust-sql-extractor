#!/usr/bin/env bash
set -euo pipefail

# Reproducible PostgreSQL 16 -> Delta (ZSTD) benchmark comparing native `postgres`
# vs `adbc` (`postgresql`) at p=1 and p=4 using ctid heap-page partitioning.
PG_PORT=${PG_PORT:-15433}
PG_CONTAINER=${PG_CONTAINER:-sql-extractor-pg-bench}
PG_ROWS=${PG_ROWS:-10000000}
BATCH_SIZE=${BATCH_SIZE:-100000}
FILE_SIZE_MB=${FILE_SIZE_MB:-256}
PARQUET_COMPRESSION=${PARQUET_COMPRESSION:-zstd}
BIN=${SQL_EXTRACTOR_BIN:-./target/release/sql-extractor}
OUT_ROOT=output/benchmarks/postgres

mkdir -p "$OUT_ROOT"
SUMMARY="$OUT_ROOT/summary.txt"

log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

case "${1:-all}" in
  up)
    docker rm -f "$PG_CONTAINER" >/dev/null 2>&1 || true
    docker run -d --name "$PG_CONTAINER" -p "$PG_PORT:5432" \
      -e POSTGRES_USER=bench -e POSTGRES_PASSWORD=bench -e POSTGRES_DB=bench \
      postgres:16-alpine -c shared_buffers=1GB -c max_wal_size=2GB
    for _ in $(seq 1 30); do
      if docker exec "$PG_CONTAINER" pg_isready -U bench -d bench >/dev/null 2>&1; then break; fi
      sleep 1
    done
    ;;
  seed)
    log "Seeding $PG_ROWS rows into public.bench_orders..."
    docker exec -i "$PG_CONTAINER" psql -U bench -d bench <<SQL
DROP TABLE IF EXISTS public.bench_orders;
CREATE TABLE public.bench_orders (
  order_key BIGINT NOT NULL,
  part_key INTEGER NOT NULL,
  status VARCHAR(16) NOT NULL,
  quantity NUMERIC(12,2) NOT NULL,
  extended_price NUMERIC(14,2) NOT NULL,
  order_uid UUID NOT NULL,
  ship_date DATE NOT NULL,
  comment TEXT NOT NULL
);
INSERT INTO public.bench_orders
SELECT
  g,
  (g % 200000)::int,
  CASE (g % 3) WHEN 0 THEN 'OPEN' WHEN 1 THEN 'PAID' ELSE 'SHIPPED' END,
  ((g % 50) + 1)::numeric(12,2),
  (((g % 50) + 1) * 19.95)::numeric(14,2),
  md5(g::text)::uuid,
  DATE '2024-01-01' + ((g % 365)::int),
  'line-' || (g % 1000) || '-benchmark-payload-padding'
FROM generate_series(1, $PG_ROWS) AS g;
ANALYZE public.bench_orders;
SQL
    ;;
  run)
    PG_URI="postgresql://bench:bench@localhost:$PG_PORT/bench?sslmode=disable"
    CAT_DIR="$OUT_ROOT/catalog"
    rm -rf "$CAT_DIR" "$OUT_ROOT/out"
    mkdir -p "$CAT_DIR" "$OUT_ROOT/out"
    "$BIN" --connection "$PG_URI" --connector postgres --catalog-dir "$CAT_DIR" advise >/dev/null

    printf 'mode\tpartitions\tcompression\tseconds\tbytes\n' > "$SUMMARY"
    for spec in "postgres 1" "postgres 4" "adbc 1" "adbc 4"; do
      conn=${spec% *}
      parts=${spec#* }
      dir="$OUT_ROOT/out/${conn}_p${parts}"
      rm -rf "$dir"
      if [ "$conn" = "adbc" ]; then
        uri="driver=postgresql;uri=$PG_URI"
      else
        uri="$PG_URI"
      fi
      s=$(date +%s%3N)
      "$BIN" --connection "$uri" --connector "$conn" --catalog-dir "$CAT_DIR" --output "$dir" \
        extract --tables public.bench_orders --batch-size "$BATCH_SIZE" --force-full \
        --partitions "$parts" --target-file-size-mb "$FILE_SIZE_MB" \
        --parquet-compression "$PARQUET_COMPRESSION"
      e=$(date +%s%3N)
      secs=$(awk "BEGIN {printf \"%.2f\", ($e - $s)/1000}")
      bytes=$(du -sb "$dir" | cut -f1)
      printf '%s\t%s\t%s\t%s\t%s\n' "$conn" "$parts" "$PARQUET_COMPRESSION" "$secs" "$bytes" >> "$SUMMARY"
    done
    cat "$SUMMARY"
    ;;
  down)
    docker rm -f "$PG_CONTAINER" >/dev/null 2>&1 || true
    ;;
  all)
    "$0" up && "$0" seed && "$0" run && "$0" down
    ;;
  *)
    echo "Usage: $0 [up|seed|run|down|all]" >&2; exit 1
    ;;
esac
