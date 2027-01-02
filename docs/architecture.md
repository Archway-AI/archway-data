# How a sync runs

The `archway-data` Rust binary schedules connectors, loads local DuckDB files, builds analytics tables, and publishes them. A store manifest names the connectors and their schedules. Each connector has its own raw database. The scheduler runs due syncs before it spends time on backfill chunks.

## Source execution

| Input | Execution path | Durable progress |
| --- | --- | --- |
| REST and GraphQL | Rust executes the request and pagination rules in a `rest_source` spec for all 31 packs, including 26 v2 ERD packs and 5 v1 raw packs. | Incremental streams track their cursors in the raw DuckDB dataset. |
| PostgreSQL, MySQL, MariaDB | `sql_source` checks database permissions and snapshots selected tables. PostgreSQL uses `COPY`. MySQL and MariaDB use the MySQL wire protocol. | A spec can select cursor columns for incremental extraction. |
| PostgreSQL logical replication | `archway-data cdc` connects to a publication and slot, applies `pgoutput` transactions, and returns a receipt after one cycle. | DuckDB commits source changes and their log sequence number in one transaction. The consumer acknowledges that position after commit. |
| Custom Python | `dlt_source` uses a Python interpreter and connector dependencies that the operator installs. | The scheduler records sync results and resumable backfill chunks in the ledger. |

The `shopify-growth`, `shopify-subs`, `shopify-plus`, and `shopify-dtc` bundles select packs from the same registry as `init --pack`. The 16-pack `shopify-dtc` bundle includes all 10 [preview packs](connectors.md#connector-certification-matrix). `migrate` generates disabled connectors from a Fivetran or Airbyte inventory. `demo` uses local fixture responses to exercise the native sync, Parquet publisher, reconciliation, and doctor checks. None of the native sources requires a Python worker. See the [connector catalog](connectors.md) and [CDC snapshot and resume protocol](sql-sources.md#snapshot-and-resume).

## Manifest and ledger

`archway.sync-manifest/2` defines paths, schedules, source specs, credential variable names, and optional transforms and publish targets. The loader also reads `archway.sync-manifest/1`. It opens regular files without following symlinks, caps a manifest at 256 KiB, and rejects unknown keys, duplicate keys, and non-finite numbers.

The SQLite ledger under `state_root` uses WAL and `PRAGMA user_version = 2`. `connector_state` tracks freshness in `last_sync_ok_utc`, `sync_runs` records attempts, and `backfill_chunks` records resumable work. Writers take a POSIX lock on the database's `.archway-data-runtime.lock` sidecar. Read-only inspection can open the ledger without creating or changing a file. Back up the database and its WAL together at a consistent point. See the [ledger definition](../crates/archway-data-ledger/src/lib.rs).

A per-connector file lock coordinates local writers. Daemons can also acquire SQLite leases on one host or PostgreSQL leases across hosts. PostgreSQL arbitrates ownership using its own clock. The daemon renews the lease while a job runs and checks ownership before recording completion. A destination write can succeed before ownership expires and the completion record fails. Choose a write mode that tolerates replay. See [lease configuration](connectors.md#coordinate-workers-and-check-fleet-health).

## Typed DuckDB tables and dbt

The REST loader maps declared columns to DuckDB types. For example, it writes a declared `decimal` as `DECIMAL(18,4)`, a `bigint` as `BIGINT`, and a `timestamptz` as `TIMESTAMPTZ`. For projected streams, `_archway_raw_json` retains the original payload. A change in a nested API field can remain in that JSON without adding an analytics column.

Native REST and SQL loaders and staged analytics builds set `storage_compatibility_version` to `v1.4.0`. This selects the on-disk format so a compatible `dbt-duckdb` reader can open the files. SQL behavior still depends on the version of DuckDB that each reader runs. The [interoperability measurement](benchmarks.md) used embedded DuckDB 2.0.1 and Python DuckDB 1.4.4.

After a successful ERD pack sync, the loader installs the pack's compatibility views over the raw dataset. For example, an upstream dbt model can read `shopify_fivetran.order_line` over the native Shopify tables. The generated `compat_views.sql` lets you inspect the mapping. See [Shopify setup for dbt](shopify-guide.md).

## Compiled transforms and reconciliation

An `archway.compiled-dag/1` file named `compiled-dag.json` contains models in dependency order and a `sql_sha256` for each query. A compiler supplies the artifact. On a cache hit, `archway-data transform` runs it without dbt or Python. Rust verifies the hashes, parses each query as read-only SQL, and disables external access for model execution. The engine creates the target views and tables.

The engine builds the analytics database in a sibling private directory. It commits the models in one transaction, checkpoints the database, closes it, and atomically replaces the target with the `0600` staged file. A failed build leaves the previous target available. Allow space for both files during the build.

For a deterministic DAG, the CLI can skip a rebuild when a stamp in `state_root/dag-stamps/` matches the raw database, its WAL, the DAG, the engine settings, and the published analytics file. A skip reports `skipped_unchanged: true` and `models_executed: 0`. Time-dependent SQL always rebuilds. A failed stamp write yields `stamp_warning` and the next run rebuilds. Pass `--no-skip-unchanged` to `transform`, `sync`, or `daemon` to force execution.

The first sync records a schema baseline. `schema_drift_policy` controls whether a later change can proceed to transforms and publishing. `reconcile` runs the manifest's configured comparisons against a reference. It can compare row counts, compare money with exact decimal arithmetic and a specified tolerance, or check SQL results for equality. A manifest needs checks before a receipt can establish parity.

## Destination routing

DuckDB holds the local working copy. Seven warehouse and lakehouse targets can publish its tables. Use a connector's `publish_targets` after sync or run `publish` against an existing raw or analytics file.

| Target | How it publishes |
| --- | --- |
| PostgreSQL (`postgres`) | Uses `COPY` to load staging tables. The commit records the publish ID in a journal. |
| BigQuery (`bigquery`) | Submits load and copy jobs. Job IDs depend on the publish ID so the adapter can look up earlier attempts. |
| ClickHouse (`clickhouse`) | Streams Parquet over HTTP. Replace mode loads a staging table and exchanges it with the target. |
| Snowflake (`snowflake`) | Submits SQL API statements. Replace mode swaps a staged table into place. |
| Iceberg (`iceberg`) | Writes Parquet data and manifests. A local catalog uses `file://`. Remote REST catalog commits use object storage and a durable publish journal. |
| Archway Parquet snapshot catalog (`ducklake`) | Writes Parquet files with a local SQLite catalog or a PostgreSQL catalog and a shared local data path. |
| Parquet Lake (`parquet_lake`) | Writes Parquet parts locally or to S3, R2, or GCS. The committed manifest identifies the parts that readers should consume. |

Manual network publishes require `--live`. Each automatic network target needs `live` set to `true`. Local files can publish offline. Targets commit independently. An uncertain result requires the original publish ID and source data to identify a replay. Remote Iceberg journals live under `state_root/publish-journals/`. Keep them with the ledger when backing up. See [destination settings and recovery](destinations.md).

## Optional Python workers

A one-shot worker writes an `archway.worker-result/1` result. The warm pool uses `archway.worker-rpc/1` over stdio to reuse interpreters between jobs. Each pool key combines an interpreter path and a tenant isolation key. Workers run with `-I -B` and a scoped environment. A bad result invalidates the worker.

The default allows a one-shot fallback when startup or the handshake fails. Use `--warm-pool` to require a persistent worker or `--subprocess` to start an interpreter per job. Persistent workers keep imports and other process state, so test repeated calls. In pool mode the daemon can prewarm a worker per key before the first tick and replenish a worker that reaches a memory or job limit. A failed prewarm emits `worker_prewarm_failed` and leaves startup to the next job.

## Operating the runtime

The daemon exposes `/healthz`, `/readyz`, and `/metrics` on loopback. `ui` reads connector health, schema drift, publish receipts, and doctor results. `fleet` summarizes multiple merchants. Running one host avoids a container per connector, but you manage storage, backups, and recovery. See [host provisioning](private-host-provisioning.md) and [measured resource use](benchmarks.md).
