# Archway Data (`archway-data`)

> **The `uv` of Airbyte:** A single-binary Apache-2.0 Rust ELT engine + warm `dlt` Python worker pool + embedded DuckDB compiled-DAG executor and reconciliation engine. Zero Docker-per-connector overhead, zero JVM/Temporal/Kubernetes sprawl, zero MAR tax.

## Why Archway Data?

- **Single binary (`< 20 ms` cold CLI startup):** Validates `archway.sync-manifest/2`, manages SQLite WAL checkpoints, schedules IANA-timezone cron + live-ahead-of-backfill syncs, serves `/healthz` + `/metrics`, and runs read-only healthchecks in milliseconds.
- **Warm persistent `dlt` worker pool (`archway.worker-rpc/1`):** Eliminates cold Python + `dlt` import overhead across ticks and chunks while keeping full compatibility with every `dlt` source and all 13 Archway Commerce Packs (`shopify`, `klaviyo`, `meta_ads`, `stripe`, `google_ads`, `postgres`, `recharge`, `gorgias`, `okendo`, `search_console`, `bigquery_export`, `judgeme`, `richpanel`) plus arbitrary `dlt_source` connectors.
- **Zero-Python warm transforms (`archway.compiled-dag/1`):** Executes pre-compiled dbt SQL DAGs natively in Rust + embedded DuckDB with `sql_sha256` and AST read-only verification (`SET enable_external_access = false`) and atomic `0600` swaps. Models build in one transaction, and a deterministic DAG whose raw inputs, DAG and published analytics database are byte-for-byte unchanged is skipped (`skip_if_unchanged`, on by default; `--no-skip-unchanged` forces a rebuild).
- **Built-in accounting-grade parity (`archway-data reconcile`):** Read-only `row_count_parity`, exact `Decimal` `money_parity`, and `sql_equality` with secret-free receipts and stateful webhook alerting.
- **Zero-migration drop-in upgrade:** Reads and writes the exact same `archway.sync-manifest/2`, SQLite WAL ledger v2, `compiled-dag.json`, and receipt files as Python `archway-sync` v2.

## Native connectors

Use [Connector Studio](docs/connectors.md) to scaffold and replay a REST source offline.

```sh
archway-data new-source sales --template hubspot --output-dir sources
archway-data test-connector --spec sources/sales/source.rest.json --fixtures sources/sales/fixtures
archway-data init --dir shop --pack hubspot --pack github
```

The Rust `rest_source` engine includes HubSpot, GitHub, Linear, TikTok Ads and PostHog packs.
The `sql_source` engine reads PostgreSQL via `COPY` and MySQL or MariaDB over protocol v10.
The [SQL library](docs/sql-sources.md) also decodes and applies PostgreSQL `pgoutput` change events.
Neither native source needs a Python interpreter.

M4 qualification recorded 110,000 to 138,000 rows per second for PostgreSQL `COPY`
and a 30+ hour shadow soak with two tenants (631,000+ committed rows, zero failures). Throughput depends on the row shape and host.
The workspace suite includes a 100,000-row loopback COPY test.

## CLI

One binary, `archway-data`. Results go to stdout as one sorted JSON line; errors go to stderr as `{"status": "error", ...}` with secrets scrubbed. Exit codes: `0` ok, `1` run/publish failure, `2` invalid input or operational error, `3` missing credentials, a disabled destination, or an unavailable transport.

| Command | What it does |
| --- | --- |
| `init` | Creates a project with a store manifest, source specs, private runtime directories and a ledger. |
| `doctor` | Checks the host, ledger, specs and credential availability offline. |
| `new-destination` | Generates a destination plugin contract. |
| `test-connector` | Probes a REST source and runs two offline fixture replays. |
| `validate` | Strictly validates an `archway.sync-manifest/1` or `/2` file. |
| `plan` | Prints the schedule and backfill chunk plan (read-only). |
| `status` | Freshness, backfill progress, parity and failure status (read-only). |
| `healthcheck` | Native drop-in for `deploy/healthcheck.py`. |
| `fleet` | Repeat `--manifest` to check multiple tenants. Override health thresholds with `--max-failures` and `--max-lag-seconds`. |
| `cdc` | Applies one PostgreSQL logical replication cycle to DuckDB. Supply `--spec`, `--duckdb` and `--dataset`. |
| `generate-source` | Use `--list` to compare 15 ERD packs. Write one with `--provider` and `--output-dir`. Add `--verify` for an offline replay. |
| `connect` | Credential checks plus optional strictly read-only live probes. |
| `sync` | Runs due connectors, then transforms, store views, receipts and alerts. `--no-skip-unchanged` rebuilds compiled DAGs even when their inputs are unchanged. |
| `backfill` | Resumable chunked backfills. |
| `reconcile` | Read-only parity checks (`row_count_parity`, `money_parity`, `sql_equality`). |
| `daemon` | Scheduler loop with loopback `/healthz`, `/readyz`, `/metrics` and SIGTERM/SIGINT drain. The pool follows the schedule. By default the daemon prewarms workers before the first tick and replaces recycled workers. Set `worker_pool.prewarm_on_start` or `worker_pool.replenish_on_recycle` to `false` to disable either behavior. Accepts `--no-skip-unchanged`. |
| `new-source` | Scaffolds `dlt` by default. Use `--template rest` or a pack name for REST. |
| `ui` | Read-only tenant dashboard on `127.0.0.1:4120` (non-loopback needs `--allow-non-loopback`). |
| `mcp` | MCP `2024-11-05` agent surface over `--stdio` (default; stdout carries JSON-RPC only) or loopback `--http <ADDR>`. Scaffolding is disabled unless `--allow-scaffold-root` is set. |
| `publish` | Publishes one connector's local DuckDB to its manifest destination and prints an `archway.destination-publish/1` receipt. `--live` turns on the network transports for remote destinations. |

Sync and backfill lock each connector at `state_root/locks/<connector>.lock`.
The daemon also uses PostgreSQL leases when the manifest names `ledger_dsn_env`.
Set `--lease-owner` to choose an ID or enable local SQLite leases.
`--lease-ttl-seconds` defaults to 300. See [connector coordination](docs/connectors.md#coordinate-workers-and-check-fleet-health).

## Destinations (`publish`)

| Kind | Without `--live` | With `--live` |
| --- | --- | --- |
| `duckdb` | Active, local. | Same. |
| `iceberg` with `catalog_uri: "file://<warehouse>"` and a local `warehouse` | Active, local: Iceberg v2 Parquet data, Avro manifests and manifest lists, filesystem catalog. | Same. |
| `ducklake` with a `sqlite:` catalog DSN and a local `data_path` | Active, local: Parquet data plus SQLite catalog snapshots. | Same. |
| `postgres` | Preflight only: exit `3`. | Active: TLS with certificate chain and hostname verification (plaintext only to loopback) and `COPY` into run-scoped staging tables, swapped in one transaction recorded in an idempotency journal. |
| `bigquery` | Preflight only: exit `3`. | Active: OAuth2 (service account, authorized user, workload identity federation, impersonation) and REST v2 load and copy jobs; the job history is the replay journal. |
| `iceberg` with an `https://` REST catalog and an `s3://` or `gs://` warehouse | Preflight only: exit `3`. | Active: S3 / Cloudflare R2 / MinIO (SigV4) or GCS (bearer) object storage plus Apache Iceberg REST Catalog v1 optimistic commits, with a durable `0600` publish journal per destination in `state_root/publish-journals/`. |
| `iceberg` with an `https://` catalog and a local `warehouse` | Preflight only: exit `3`. | Still exit `3`: never falls back to a local commit. |
| `clickhouse` or `snowflake` | Preflight only | Publish via the warehouse HTTP API. |
| `parquet_lake` | Local `file://` writes. Remote preflight only. | Partitioned files and commit manifests on S3, R2 or GCS. |
| `ducklake` with a PostgreSQL catalog and local `data_path` | Preflight only | Commit a snapshot in PostgreSQL. The files stay on shared storage. |

Supply credentials through the environment variables named by each destination. BigQuery reads a Google credential JSON document. Remote Iceberg reads a JSON document with `catalog_token`, `catalog_warehouse`, `s3_access_key_id`, `s3_secret_access_key`, `s3_session_token`, `s3_region`, `s3_endpoint`, `s3_addressing`, `gcs_token` and `gcs_endpoint` (unknown keys are refused). Every endpoint must be `https://`. `publish --live` exit codes: `0` published; `1` transport failure, unknown commit outcome (retry with the same `--publish-id`), conflict, parity or I/O failure; `2` invalid configuration or credential document, symlink or unsupported input; `3` missing credentials or no transport for this destination. Errors and receipts are scrubbed of every credential value.

`sync`, `backfill` and `daemon` still load only into `duckdb` destinations. The `file://` Iceberg catalog is an archway-data extension; Python `archway-sync` v2 rejects that manifest spelling.

Add [`publish_targets`](docs/connectors.md#publish-after-sync) to a DuckDB connector to publish after a successful sync.
DuckDB snapshots measure net row growth separately from the loaded row count.
Set `schema_drift_policy` to `freeze` to block transforms and publishing when the schema changes.
The repository hygiene test checks public files and filenames for private identifiers.

## Workspace

| Crate | Role |
| --- | --- |
| `archway-data-core` | Frozen schemas, secret scrubber, POSIX `OperationLock`, atomic `0600` I/O, IANA cron evaluator. |
| `archway-data-manifest` | Fail-closed `archway.sync-manifest/1` and `/2` parser and validator. |
| `archway-data-ledger` | Byte-compatible SQLite WAL v2 ledger and backfill chunk planner. |
| `archway-data-worker` | Warm `dlt` worker pool (`archway.worker-rpc/1`) plus the legacy subprocess and `dlt_source` runner. |
| `archway-data-engine` | Native DuckDB compiled-DAG executor, store views and exact `Decimal` reconciliation. |
| `archway-data-rest` | Declarative REST ingestion, packs and Connector Studio. |
| `archway-data-sql-source` | Native SQL snapshots and PostgreSQL change data capture. |
| `archway-data-ops` | Healthcheck, read-only live probes, webhook alerting, loopback metrics server and the `dlt_source` scaffolder. |
| `archway-data-destinations` | Destination router and [warehouse backends](docs/destinations.md). |
| `archway-data-transports` | Live database, warehouse and object storage transports. |
| `archway-data-lakehouse` | SigV4 S3 / R2 / MinIO and GCS object-store client, Iceberg REST Catalog v1 client and remote Iceberg publisher. |
| `archway-data-ui` | Read-only tenant dashboard (axum, loopback by default). |
| `archway-data-mcp` | Governed MCP server (`archway.agent-surface.v1`) over stdio and loopback HTTP. |
| `archway-data-bench` | Release benchmark suite (`cargo run --release --locked -p archway-data-bench -- --json`) with value-level parity checks. See [benchmarks](docs/benchmarks.md). |
| `archway-data-cli` | The `archway-data` binary. |

`python/archway_data_worker` is the zero-dependency Python warm-worker stdio server (`python -I -B`).

## License

Apache License 2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE).
