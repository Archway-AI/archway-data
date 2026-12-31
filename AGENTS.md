# Archway Data (`archway-data`) — Agent & Engineering Guide

**Archway Data** is the clean-room Apache-2.0 single-binary Rust ELT orchestrator, warm `dlt` worker supervisor, and native DuckDB compiled-DAG / reconciliation engine designed as a drop-in, zero-bloat alternative to Airbyte and Fivetran's ingestion layer.

## Core Invariants

1. **Byte-compatible on-disk & wire contracts with Python `archway-sync` v2:**
   - Manifests: `archway.sync-manifest/1` and `archway.sync-manifest/2` (strict fail-closed, `<= 256 KiB`, `O_NOFOLLOW`, duplicate-key & `NaN`/`Infinity` refusal, SSRF URL allowlists, closed key sets).
   - Ledger: SQLite WAL v2 (`archway-sync-ledger.sqlite3`, `PRAGMA user_version = 2`, `backfill_chunks`, `connector_state` including `last_sync_ok_utc`, `sync_runs`, POSIX `flock` sidecar `.archway-data-runtime.lock`, `0600` perms, zero-write read-only opens).
   - Worker protocol: `archway.worker-rpc/1` (warm persistent Python `dlt` worker pool) and `archway.worker-result/1` (legacy `archway_runtime_cli` + generic `dlt_source` subprocess fallback).
   - Compiled DAG: `archway.compiled-dag/1` (`compiled-dag.json`, `0600`, `sql_sha256` + `sqlparser` read-only AST verification, `SET enable_external_access = false`, atomic staged `0600` DuckDB swap — zero Python/dbt invocation on warm ticks).
   - Receipts & Health: `archway.sync-receipt/1`, `archway.reconcile-receipt/1`, `archway.sync-health/1` (secret-scrubbed, zero `.duckdb` files, zero raw customer rows).
2. **Rust compute, Python `dlt` connectors, zero container-per-connector bloat:**
   - Rust owns manifest validation, scheduling, WAL ledger, warm worker supervision, read-only probes, DuckDB compiled-DAG transforms, store views, exact `Decimal` parity reconciliation, healthchecks, metrics, and webhook alerting.
   - Python `dlt` runs strictly inside isolated, bounded, warm worker processes (`python -I -B`, `env_clear()` + allowlisted env, zero `DOPPLER_*`).
3. **Security & Zero Unsafe Code:**
   - `#![forbid(unsafe_code)]` across workspace crates (all OS/FFI primitives go through audited crates `fs2`/`rustix`/`rusqlite`/`duckdb`).
   - Zero secrets in git, logs, error messages, receipts, or argv.
   - Zero real client credentials or customer data in tests or fixtures.

## Workspace Layout

- `crates/archway-data-core` — Frozen schemas, secret scrubber, POSIX `OperationLock`, atomic `0600` I/O, IANA cron evaluator.
- `crates/archway-data-manifest` — Fail-closed `archway.sync-manifest/1` & `/2` parser & validator for all 13 packaged providers + `dlt_source`.
- `crates/archway-data-ledger` — Byte-compatible `rusqlite` SQLite WAL v2 ledger & backfill chunk planner.
- `crates/archway-data-worker` — Warm persistent Python `dlt` worker pool (`archway.worker-rpc/1`) + legacy subprocess & `dlt_source` runner.
- `crates/archway-data-engine` — Native Rust DuckDB compiled-DAG executor (`archway.compiled-dag/1`), `store_views`, and exact `Decimal` `reconcile`.
- `crates/archway-data-cli` — Single binary `archway-data` CLI, `tokio` daemon, `/healthz`/`/readyz`/`/metrics`, webhook alerting, probes, and `new-source` scaffolder.
- `python/archway_data_worker` — Zero-dependency Python warm worker stdio server (`python -I -B`).
