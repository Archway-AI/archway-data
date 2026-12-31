# Archway Data (`archway-data`) — Agent & Engineering Guide

Archway Data is an Apache-2.0 Rust ELT orchestrator. The single
`archway-data` binary loads REST, GraphQL, and SQL sources into DuckDB,
runs compiled DAGs, reconciles results, and publishes to multiple
destinations. Python workers are optional.

## Core Invariants

1. **Preserve public file formats and wire protocols.**
   - Manifests: `archway.sync-manifest/1` and `archway.sync-manifest/2` (strict fail-closed, `<= 256 KiB`, `O_NOFOLLOW`, duplicate-key & `NaN`/`Infinity` refusal, SSRF URL allowlists, closed key sets).
   - Ledger: SQLite WAL v2 (`archway_data_ledger::LEDGER_FILENAME`, `PRAGMA user_version = 2`, `backfill_chunks`, `connector_state` including `last_sync_ok_utc`, `sync_runs`, POSIX `flock` sidecar `.archway-data-runtime.lock`, `0600` perms, zero-write read-only opens).
   - Worker protocol: `archway.worker-rpc/1` (warm persistent Python `dlt` worker pool) and `archway.worker-result/1` (structured connector results).
   - Compiled DAG: `archway.compiled-dag/1` (`compiled-dag.json`, `0600`, `sql_sha256` + `sqlparser` read-only AST verification, `SET enable_external_access = false`, atomic staged `0600` DuckDB swap without Python or dbt on cache hits).
   - Receipts & Health: `archway.sync-receipt/1`, `archway.reconcile-receipt/1`, `archway.sync-health/1` (secret-scrubbed, zero `.duckdb` files, zero raw customer rows).
2. **Keep native connectors independent of Python.**
   - Rust owns manifest validation, scheduling, WAL ledger, warm worker supervision, read-only probes, DuckDB compiled-DAG transforms, store views, exact `Decimal` parity reconciliation, healthchecks, metrics, and webhook alerting.
   - Run `dlt_source` and operator-supplied `archway_package` integrations in isolated Python workers or one-shot subprocesses (`python -I -B`, `env_clear()`, allowlisted environment, no `DOPPLER_*` variables).
3. **Security & Zero Unsafe Code:**
   - `#![forbid(unsafe_code)]` across workspace crates (all OS/FFI primitives go through audited crates `fs2`/`rustix`/`rusqlite`/`duckdb`).
   - Zero secrets in git, logs, error messages, receipts, or argv.
   - Zero real client credentials or customer data in tests or fixtures.

## Workspace Layout

- `crates/archway-data-core` defines schemas, secret scrubbing, POSIX `OperationLock`, atomic `0600` I/O, and IANA cron evaluation.
- `crates/archway-data-manifest` validates manifests for `rest_source`, `sql_source`, `dlt_source`, and `archway_package`.
- `crates/archway-data-ledger` manages the SQLite WAL v2 ledger, backfill planner, and leases backed by SQLite or PostgreSQL.
- `crates/archway-data-rest` implements declarative REST and GraphQL sources and generates ERD packs.
- `crates/archway-data-sql-source` implements PostgreSQL and MySQL snapshots and PostgreSQL CDC.
- `crates/archway-data-worker` manages the optional warm Python worker pool and subprocess fallback.
- `crates/archway-data-destinations` routes publishes to local storage and network adapters in `crates/archway-data-transports`.
- `crates/archway-data-ops` handles probes, health checks, metrics, webhook alerts, and Python source scaffolding.
- `crates/archway-data-mcp` exposes MCP tools over stdio and HTTP.
- `crates/archway-data-engine` runs compiled DAGs, builds store views, and reconciles exact decimal amounts in DuckDB.
- `crates/archway-data-cli` builds the `archway-data` binary and runs the scheduler and daemon.
- `python/archway_data_worker` implements the Python worker server over stdio.
