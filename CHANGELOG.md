# Changelog

This project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-12-31

Initial Apache-2.0 open-source release of Archway Data (`archway-data`).

### Added

- **Single-binary Rust ELT runtime & strict manifests:** `archway-data` CLI,
  strict `archway.sync-manifest/1` and `/2` validation, SQLite WAL v2
  checkpoints, IANA-timezone scheduling, resumable chunked backfills,
  loopback `/healthz`, `/readyz`, `/metrics`, and read-only `healthcheck`.
- **Zero-Python native REST engine (`rest_source`) & Connector Studio:**
  Declarative `archway.rest-source/1` connectors with 6 auth modes (including
  proactive OAuth2 refresh), 5 pagination modes, SSRF-hardened HTTP transport,
  built-in HubSpot, GitHub, Linear, TikTok Ads, and PostHog packs, and
  `init`, `new-source`, `new-destination`, and offline `test-connector`
  fixture replay commands.
- **Zero-Python native SQL & CDC engine (`sql_source`):** Read-only
  PostgreSQL `COPY TO STDOUT` and pure-Rust MySQL/MariaDB protocol v10
  extractors with `exclude_columns` PII omission, plus a pure-Rust
  PostgreSQL `pgoutput` v1 binary decoder and crash-safe CDC applier.
- **Warm persistent `dlt` Python worker pool (`archway.worker-rpc/1`):**
  Schedule-aware idle TTL, startup prewarming, background worker
  replenishment, live pool telemetry on `/metrics`, 13 built-in commerce
  adapters, and arbitrary `dlt_source` support.
- **Zero-Python compiled dbt SQL DAG transforms & parity reconciliation:**
  Single-transaction DuckDB execution (`archway.compiled-dag/1`) with
  `sql_sha256` and AST read-only enforcement, `skip_if_unchanged` fast path,
  store views, and read-only `row_count_parity`, exact `Decimal`
  `money_parity`, and `sql_equality` checks.
- **Multi-destination publication (`publish` & per-connector `publish_targets`):**
  Local DuckDB, filesystem and remote Apache Iceberg REST Catalog v1 (S3, R2,
  MinIO, GCS) with durable `0600` publish journals, SQLite and PostgreSQL
  DuckLake catalogs, PostgreSQL over TLS (`COPY` + atomic swap), BigQuery
  REST v2, ClickHouse HTTP Parquet streaming, Snowflake SQL API v2 (RS256
  key-pair JWT and OAuth), and Hive-partitioned ZSTD Parquet Lake (`file://`,
  `s3://`, `r2://`, `gs://`). Remote writes fail closed without `--live`.
- **Operational & AI surfaces:** Offline `doctor` preflight, DuckDB row and
  storage telemetry, fail-closed `schema_drift_policy` (`evolve`, `warn`,
  `freeze`), read-only web UI (`ui`), MCP `2024-11-05` server over `--stdio`
  and loopback `--http`, `archway-data-bench` benchmark suite, Docker image
  and Compose quickstart, and multi-target release packaging (Linux x86_64
  glibc 2.36+, Linux arm64, macOS arm64, `SHA256SUMS.txt`, and Homebrew
  formula).

### Security & Verification

- Upgraded bundled SQLite via `rusqlite` `0.44` (SQLite 3.54+, resolving
  `CVE-2026-119375` / `RUSTSEC-2026-0459`) and test-only `rsa` `0.10`
  (resolving `RUSTSEC-2023-0071`); verified `cargo-deny` clean across all 15
  workspace crates (`advisories ok, bans ok, licenses ok, sources ok`).
- Qualified at 110,000–138,000 rows/s for PostgreSQL `COPY`, a 30+ hour
  two-tenant shadow soak (631,000+ committed rows, zero failures), live
  zero-Python `rest_source` + Hive ZSTD Parquet Lake dogfooding, and
  623/623 Rust + 20/20 Python tests passing on Linux and macOS CI.
