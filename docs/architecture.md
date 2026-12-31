# How a sync runs

The `archway-data` binary owns scheduling, state, process supervision, and
DuckDB execution. Python runs the connector code. The worker server is
embedded in the binary and also shipped as source. Operators supply the
Python interpreter, `dlt`, and the provider packages their connectors use.

1. Rust validates the manifest, resolves the schedule in the store's time
   zone, and plans due work. Live syncs take priority over backfill chunks.
2. The supervisor sends each load to an isolated Python worker. The worker
   reads a source, loads the local raw DuckDB database, and reports progress.
3. Rust checks the result. On a compiled DAG cache hit, the engine builds
   the analytics database without starting Python or dbt for the transform.
4. The runtime records state and emits receipts. Store views expose selected
   datasets. Reconciliation checks row counts, exact decimal amounts, or SQL
   equality against a reference. A successful load alone establishes no
   parity guarantee.

## Four compatibility contracts

### 1. Manifest

`archway.sync-manifest/2` describes paths, destinations, connector identity,
schedules, credential variable names, and optional transforms. The loader also
accepts v1. Closed key sets and provider-specific checks catch misspellings
before a load. The parser rejects duplicate keys, non-finite numbers, and
files larger than 256 KiB. See the [connector guide](connectors.md) for
provider selection.

### 2. Ledger

`archway-sync-ledger.sqlite3` uses SQLite WAL and `PRAGMA user_version = 2`.
`connector_state` tracks freshness including `last_sync_ok_utc`,
`sync_runs` records attempts, and `backfill_chunks` records resumable work.
Writers coordinate with a POSIX lock on `.archway-data-runtime.lock`.
Read-only inspection must leave state unchanged, even before the first run.
Keep the ledger and its WAL together when taking a consistent backup.

### 3. Worker result and RPC

A one-shot module or script writes an `archway.worker-result/1` file. The
warm pool uses `archway.worker-rpc/1` over stdio to reuse interpreters
between jobs. The pool key combines the virtual environment's Python path
and a tenant isolation key. A bad result invalidates the worker before reuse.

The default allows subprocess fallback. Use `--warm-pool` to require reuse
capability or `--subprocess` for process isolation per job. Persistent
workers save import time but retain process memory. Review connector globals
and test repeated calls. Python runs with `-I -B` and a scoped environment.

In warm-pool mode the daemon prewarms one worker per distinct interpreter and
tenant key before its first tick, so the first job does not pay the cold
spawn. Prewarming is best effort: a failure is reported as a scrubbed
`worker_prewarm_failed` event on stderr and the tick spawns or falls back as
usual. When a healthy worker is retired after a successful job (memory or job
cap), the pool starts its replacement in the background.

### 4. Compiled DAG

The `archway.compiled-dag/1` package in `compiled-dag.json` carries ordered
models and their SQL hashes. A compiler must populate the cache before a
warm run. Rust checks `sql_sha256` and parses each query into a read-only
syntax tree. The engine disables external access for model SQL. It owns the
DDL that materializes views and tables.

The engine builds a sibling database in a private directory, checkpoints
and closes it, checks for unsafe file or WAL state, then atomically renames
the `0600` file over the target. A failed build leaves the previous target
available. This requires scratch space for a second database. The rename
covers one file, not the ledger and external destinations together. All
models are created in one transaction with a single checkpoint.

After each build the engine records a stamp in `state_root/dag-stamps/`. By
default (`skip_if_unchanged`), the next run skips the rebuild when the stamp
proves that the raw database and its WAL, the verified DAG and the published
analytics database are byte-for-byte what the stamped build saw. The result
then reports `skipped_unchanged: true` and `models_executed: 0`. Only
deterministic DAGs qualify: SQL that calls clock, random, session or version
functions, or reaches non-deterministic raw views or macros, always rebuilds.
If a build publishes but its stamp cannot be written, the result carries a
`stamp_warning` and the next run rebuilds. Pass `--no-skip-unchanged` to
`sync`, `daemon` or `transform` to force a rebuild.

### DuckDB storage compatibility

The M1 interoperability run paired embedded DuckDB 2.0.1 with Python
DuckDB 1.4.4. The engine sets `storage_compatibility_version=v1.4.0` on
staged databases so the older reader can open them. This setting controls
the file format. It neither selects the engine version nor guarantees
identical SQL semantics. Rust accepts a different DuckDB version in the DAG
header while retaining SQL checks. Test both readers after an upgrade.

## Destination routing

`sync`, `daemon`, and `backfill` load DuckDB. Use `publish` for a separate
publication from a connector's local database. Remote destinations need
`publish --live`, which attaches the network transports. Without it they
stay preflight-only.

| Destination | `publish` | `publish --live` |
| --- | --- | --- |
| DuckDB | Local database | Same |
| Iceberg, `file://` catalog | v2 Parquet data, Avro manifests, local catalog | Same |
| DuckLake, SQLite catalog | Local Parquet files and catalog snapshots | Same |
| Postgres | Preflight | TLS with chain and hostname verification, `COPY` into run-scoped staging tables, one transaction with an idempotency journal |
| BigQuery | Preflight | OAuth2 token exchange, REST v2 load and copy jobs; job IDs derived from the publish make retries idempotent |
| Iceberg, `https://` REST catalog with `s3://` or `gs://` warehouse | Preflight | S3, R2 or MinIO (SigV4) or GCS (bearer) objects, Iceberg REST Catalog v1 compare-and-swap commits, durable publish journal |
| Iceberg, `https://` catalog with a local warehouse | Preflight | Preflight (exit 3, no local fallback) |
| DuckLake, PostgreSQL catalog or object storage | Preflight | Preflight (exit 3) |

Unavailable transports fail closed with exit 3. With `--live`, a missing
credential exits 3, a malformed credential document or an insecure endpoint
exits 2, and a network, conflict or unknown-commit failure exits 1. Errors
and receipts are scrubbed of every credential value.

A remote Iceberg publish keeps one journal per destination at
`state_root/publish-journals/<sha256(connector, catalog URI, warehouse)>.journal.json`.
The file is `0600` inside a `0700` directory, written atomically under a
cross-process lock, and records commits whose outcome is unknown. A restart
reads the same journal, so retrying with the same `--publish-id` reconciles
an uncertain commit instead of appending twice. Keep the journal with the
ledger in backups.

The local Iceberg catalog URI is a Rust extension that Python v2 rejects.
A Postgres or BigQuery [source](connectors.md) has a separate code path from
its destination.

## Deployment trade-offs

When evaluating Airbyte, Fivetran, and Archway Data, check the specific
source, destination, schema changes, and recovery procedure you need.
Archway Data can run on one host without a container per connector. You own
Python dependency updates, capacity, backups, and recovery. The local lock
does not coordinate independent hosts. If you need managed operations,
evaluate who handles upgrades and failed syncs under each offering. If you
need a particular connector, test incremental replay and deletion handling
on a representative fixture. The [benchmarks](benchmarks.md) compare
Archway implementations and configurations only.
