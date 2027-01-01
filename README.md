# Archway Data (`archway-data`)

[![CI](https://github.com/Archway-AI/archway-data/actions/workflows/ci.yml/badge.svg)](https://github.com/Archway-AI/archway-data/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Release v0.2.1](https://img.shields.io/badge/Release-v0.2.1-0f766e.svg)](https://github.com/Archway-AI/archway-data/releases/tag/v0.2.1)
[![Rust + DuckDB](https://img.shields.io/badge/Engine-Rust%20%2B%20DuckDB-dea584.svg)](Cargo.toml)

> **The `uv` of Airbyte:** A single-binary Apache-2.0 Rust ELT engine + warm `dlt` Python worker pool + embedded DuckDB compiled-DAG executor and reconciliation engine. Zero Docker-per-connector overhead, zero JVM/Temporal/Kubernetes sprawl, zero MAR tax.

```mermaid
flowchart LR
  REST["Native REST and GraphQL (rest_source)"] --> BIN["archway-data (Rust binary)"]
  SQL["Native SQL and CDC (sql_source)"] --> BIN
  DLT["Warm dlt Python Pool (worker-rpc/1)"] --> BIN
  BIN <--> LEDGER["SQLite WAL Ledger and Locks"]
  BIN --> DUCK["Embedded DuckDB (compiled-dag/1 and reconcile)"]
  DUCK --> DEST["Destinations (DuckDB, Iceberg, DuckLake, Postgres, BigQuery, ClickHouse, Snowflake, Parquet)"]
  BIN --> OPS["Read-Only UI and MCP Server (2024-11-05)"]
```

## Install

### Prebuilt binaries (`v0.2.1`)

Download a verified [v0.2.1 release archive](https://github.com/Archway-AI/archway-data/releases/tag/v0.2.1) and place `archway-data` on your `PATH`. Linux binaries require glibc 2.36 or newer (Debian 12+, Ubuntu 24.04+).

macOS (Apple Silicon, `aarch64-apple-darwin`):

```sh
curl -fsSLO https://github.com/Archway-AI/archway-data/releases/download/v0.2.1/archway-data-v0.2.1-aarch64-apple-darwin.tar.gz
tar -xzf archway-data-v0.2.1-aarch64-apple-darwin.tar.gz
./archway-data --help
```

Linux x86_64 (`x86_64-unknown-linux-gnu`):

```sh
curl -fsSLO https://github.com/Archway-AI/archway-data/releases/download/v0.2.1/archway-data-v0.2.1-x86_64-unknown-linux-gnu.tar.gz
tar -xzf archway-data-v0.2.1-x86_64-unknown-linux-gnu.tar.gz
./archway-data --help
```

Linux arm64 (`aarch64-unknown-linux-gnu`):

```sh
curl -fsSLO https://github.com/Archway-AI/archway-data/releases/download/v0.2.1/archway-data-v0.2.1-aarch64-unknown-linux-gnu.tar.gz
tar -xzf archway-data-v0.2.1-aarch64-unknown-linux-gnu.tar.gz
./archway-data --help
```

Verify archive checksums against [SHA256SUMS.txt](https://github.com/Archway-AI/archway-data/releases/download/v0.2.1/SHA256SUMS.txt). On macOS or Linux with Homebrew, download [archway-data.rb](https://github.com/Archway-AI/archway-data/releases/download/v0.2.1/archway-data.rb) and run `brew install --formula ./archway-data.rb`.

### Build with Cargo

Requires Rust stable (edition 2024) and a C++ compiler for bundled DuckDB.

```sh
cargo install --git https://github.com/Archway-AI/archway-data --tag v0.2.1 --locked archway-data-cli
```

From a local clone:

```sh
cargo install --path crates/archway-data-cli --locked
```

## Quickstart

Run the offline demo with the CLI built from this checkout.

```sh
archway-data demo --serve
```

Open [the dashboard](http://127.0.0.1:4120) to inspect connector health, schema changes, publish receipts and doctor checks. Press Ctrl+C to stop the server. Omit `--serve` to print the results and exit.

The demo syncs 30 days of synthetic orders, email and SMS activity, ads and payments for Northwind Goods. It uses the native Shopify, Klaviyo, Meta Ads, Google Ads and Stripe packs. Only the upstream APIs run on a temporary loopback server. No credentials or internet access are needed.

The CLI writes DuckDB databases, a ledger, receipts and a Parquet lake to `./archway-demo`. Run these commands to check the saved data again.

```sh
archway-data reconcile --manifest archway-demo/store-manifest.json
archway-data healthcheck --manifest archway-demo/store-manifest.json
archway-data ui --manifest archway-demo/store-manifest.json
```

The saved source URLs end in `.demo.invalid` after the run. Use `archway-data demo --force` to rebuild the sample. Use `init` for live sources.

### Run with Docker

From a local clone, run the same demo and open [the dashboard](http://127.0.0.1:4120).

```sh
docker compose -f docker-compose.quickstart.yml up
```

The container stores the sample in memory. Stopping it clears the data.

## Why Archway Data?

- **Single binary (`< 20 ms` cold CLI startup):** Validates `archway.sync-manifest/2`, manages SQLite WAL checkpoints, schedules IANA-timezone cron + live-ahead-of-backfill syncs, serves `/healthz` + `/metrics`, and runs read-only healthchecks in milliseconds.
- **Warm persistent `dlt` worker pool (`archway.worker-rpc/1`):** Eliminates cold Python + `dlt` import overhead across ticks and chunks while keeping full compatibility with every `dlt` source and all 13 Archway Commerce Packs (`shopify`, `klaviyo`, `meta_ads`, `stripe`, `google_ads`, `postgres`, `recharge`, `gorgias`, `okendo`, `search_console`, `bigquery_export`, `judgeme`, `richpanel`) plus arbitrary `dlt_source` connectors.
- **Zero-Python warm transforms (`archway.compiled-dag/1`):** Executes pre-compiled dbt SQL DAGs natively in Rust + embedded DuckDB with `sql_sha256` and AST read-only verification (`SET enable_external_access = false`) and atomic `0600` swaps. Models build in one transaction, and a deterministic DAG whose raw inputs, DAG and published analytics database are byte-for-byte unchanged is skipped (`skip_if_unchanged`, on by default; `--no-skip-unchanged` forces a rebuild).
- **Built-in accounting-grade parity (`archway-data reconcile`):** Read-only `row_count_parity`, exact `Decimal` `money_parity`, and `sql_equality` with secret-free receipts and stateful webhook alerting.
- **Stable on-disk contracts:** Reads and writes versioned `archway.sync-manifest/2` manifests, SQLite WAL v2 ledgers, `compiled-dag.json` transform graphs, and JSON receipts.

## Native connectors

Use [Connector Studio](docs/connectors.md) to scaffold and replay a REST source offline.

```sh
archway-data new-source sales --template hubspot --output-dir sources
archway-data test-connector --spec sources/sales/source.rest.json --fixtures sources/sales/fixtures
archway-data init --dir shop --bundle shopify-growth
archway-data generate-source --list
```

All 21 native REST packs work with `init`, `new-source`, `generate-source` and `migrate`. The `shopify-growth` bundle selects the five demo providers. The `shopify-subs` bundle adds Recharge.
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
| `demo` | Runs an offline commerce sync, publishes Parquet files and checks parity. Add `--serve` to open the dashboard. |
| `migrate` | Converts a Fivetran or Airbyte inventory to a disabled project for review. |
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
| `generate-source` | Use `--list` to compare the native REST packs. Write one with `--provider` and `--output-dir`. Add `--verify` for an offline replay. |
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

`sync`, `backfill`, and `daemon` load into local `duckdb` destinations. Use `publish` or `publish_targets` to write to remote warehouses and lakehouse catalogs.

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

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
