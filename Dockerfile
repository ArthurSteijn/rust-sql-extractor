# syntax=docker/dockerfile:1

# Stage 1: Build headless Rust binary (no Web UI / React / Node.js)
FROM rust:1.100.1-bookworm AS builder

ARG CARGO_FEATURES="mssql,postgres,mysql,sqlite,oracle,delta,azure-logs,azure-storage-logs"

RUN apt-get update && apt-get install -y --no-install-recommends \
        pkg-config \
        libssl-dev \
        cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Cache dependency compilation separately from application source.
# Intentionally omit rust-toolchain.toml so rustup uses the image's preinstalled toolchain.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src/bin/sql-extractor \
    && printf 'pub fn _dummy() {}\n' > src/lib.rs \
    && printf 'fn main() {}\n' > src/bin/sql-extractor/main.rs \
    && cargo build --release --locked --no-default-features --features "${CARGO_FEATURES}" \
    && rm -rf src \
        target/release/sql-extractor* \
        target/release/librust_sql_extractor* \
        target/release/deps/sql_extractor* \
        target/release/deps/rust_sql_extractor* \
        target/release/.fingerprint/rust_sql_extractor-*

COPY src ./src
RUN touch src/lib.rs src/bin/sql-extractor/main.rs \
    && cargo build --release --locked --no-default-features --features "${CARGO_FEATURES}" \
    && strip /build/target/release/sql-extractor

# Stage 2: Minimal Debian Bookworm runtime image
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 extractor \
    && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin extractor \
    && mkdir -p /var/lib/sql-extractor/catalog /var/lib/sql-extractor/output \
    && chown -R extractor:extractor /var/lib/sql-extractor

COPY --from=builder /build/target/release/sql-extractor /usr/local/bin/sql-extractor

LABEL org.opencontainers.image.title="sql-extractor" \
      org.opencontainers.image.description="Headless Rust SQL (MSSQL/PostgreSQL/MySQL/SQLite/Oracle) to Delta Lake/Parquet/CSV/JSONL extractor" \
      org.opencontainers.image.source="https://github.com/ArthurSteijn/rust-sql-extractor" \
      org.opencontainers.image.licenses="MIT"

ENV RUST_LOG="info,buoyant_kernel=warn,datafusion=warn"
WORKDIR /var/lib/sql-extractor
USER extractor

ENTRYPOINT ["sql-extractor"]
CMD ["--help"]
