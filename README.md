# Archway Data

Archway Data loads Shopify orders, payments, and ad spend into DuckDB. One Apache-2.0 Rust binary runs 26 native REST and GraphQL packs without Python. It reconciles sales with exact decimal arithmetic and publishes tables to warehouses and object storage.

## Run the offline demo

```sh
archway-data demo --serve
```

Open [the dashboard](http://127.0.0.1:4120). Five connectors load 557 rows from 30 days of synthetic data and write 55 Parquet files. All four reconciliation checks pass. The demo uses loopback APIs and needs no credentials or internet access.

![Archway Data offline demo output](docs/assets/demo-terminal.svg)

The sample store sold $1,844.00 in merchandise. Subtract $43.00 in discounts and $162.00 in returns to get $1,639.00 in net sales. The JSON report lists shipping and tax refunds separately. [Shopify refund accounting](docs/shopify-guide.md#reconcile-shopify-net-sales)

Omit `--serve` to print the JSON report and exit. The demo keeps its files in `./archway-demo`. Run it again with a fresh `--dir` or use `--force` to reset the previous sample.

To run the demo in Docker, use the following command from the repository root. Compose keeps the sample in a temporary filesystem.

```sh
docker compose -f docker-compose.quickstart.yml up
```

## Reproduce the Shopify benchmark

The [100,000-order benchmark](docs/benchmarks.md#shopify-scale-load-benchmark) generated 315,000 rows, loaded them into DuckDB, and wrote 15.1 MiB of ZSTD Parquet. The median time across three runs on an Apple M6 Mac mini was 1,639.2 ms, or 192,166 rows/s. The timed work excludes HTTP requests and reconciliation.

After each run, the benchmark compared the generator totals with DuckDB and the Parquet files. All three matched to the cent on gross sales of $38,625,519.29 and net sales of $36,739,226.59.

```sh
cargo run --release --locked -p archway-data-bench -- --shopify-100k --markdown
```

## Connect a Shopify store

Start with read-only provider credentials and an installed binary.

- **Homebrew.** When the tap carries v0.4.0, use `brew install archway-ai/tap/archway-data`. The release workflow also builds a standalone Homebrew formula.
- **macOS or Linux.** Choose the Apple Silicon, Linux x86_64, or Linux arm64 archive. Verify the archive against `SHA256SUMS.txt` before extraction. [GitHub releases](https://github.com/Archway-AI/archway-data/releases)
- **Docker or Cargo.** Use Compose above for the demo. To install the CLI from this checkout, run `cargo install --locked --path crates/archway-data-cli`. [Installation instructions](docs/quickstart.md)

For browser setup, run `archway-data setup --dir shop`. Open the loopback URL the CLI prints. Choose a bundle or individual packs, then enter credentials and test access.

For terminal setup, start with the Growth bundle.

```sh
archway-data init --dir shop --bundle shopify-growth
cd shop
umask 077
cp .env.example .env
```

`shopify-growth` includes `shopify`, `klaviyo`, `meta_ads`, `google_ads`, and `stripe`. Use `--bundle shopify-subs` to add Recharge. Use `--bundle shopify-plus` for all six and the five preview packs, 11 connectors in total.

Fill in the scoped credentials and tenant IDs in your local `.env`. Quote values for your shell and keep the file out of Git.

```sh
set -a
. ./.env
set +a
archway-data doctor --manifest store-manifest.json
archway-data connect --manifest store-manifest.json --live-probe
archway-data sync --manifest store-manifest.json
archway-data reconcile --manifest store-manifest.json
```

Read the synced orders in `work/duckdb/shopify_raw.duckdb`. New Shopify bundles check order coverage, gross sales, and net sales. The demo manifest contains four working examples. [Quickstart](docs/quickstart.md) · [Shopify guide](docs/shopify-guide.md)

## How Archway Data compares

| Decision | Fivetran SaaS | Airbyte OSS (self-hosted Core) | Archway Data |
| --- | --- | --- | --- |
| What you run | Fivetran runs ingestion. You provide a destination. | Kubernetes platform and connector jobs. Local installs use Docker and kind. | One binary, DuckDB files, and a SQLite ledger. |
| Memory to budget | Managed connector compute. Budget for destination queries. | Platform services plus concurrent job containers. | Rust and DuckDB share a process. Only optional Python sources add workers. |
| Monthly active rows (MAR) | Usage plans meter distinct active rows per connection and table each month. | No Core license fee per row. You operate the deployment. | No license fee per row. You pay for the host, storage, and operations. |
| Upstream `dbt_shopify` | The Fivetran Shopify schema is the package's source contract. | Check the emitted schema and map source fields for the package. | Run the package with `dbt-duckdb` against `shopify_fivetran` views. |
| Exact-decimal reconciliation | Define business checks in the destination or dbt project. | Define business checks against the loaded tables. | Configure paired SQL queries, money tolerance, and a reconciliation receipt. |
| Running without Python | The managed connector needs no local interpreter. | The runtime depends on the connector image. | All 26 REST and GraphQL packs, SQL snapshots, and PostgreSQL CDC run in Rust. |
| Network access and SSRF | The SaaS runtime connects over the network path you authorize. | Set connector egress rules in your cluster. | The REST resolver filters nonpublic addresses at connection time. Local monitoring binds to loopback. |

Pick Fivetran when a fully managed service or a supported enterprise connector matters more than running the pipeline yourself. Pick Airbyte when its catalog covers a source you need and you already operate its infrastructure. Archway Data fits teams whose sources match the packs below and who want local SQL access to every load. [Fivetran pricing](https://fivetran.com/docs/core-concepts/usage-based-pricing) · [Fivetran deployment](https://fivetran.com/docs/core-concepts/deployment-models) · [Airbyte Core pricing](https://airbyte.com/pricing) · [Airbyte installation](https://github.com/airbytehq/abctl)

## Native transforms and upstream dbt packages

The Rust command `archway-data transform` executes compiled dbt `table` and `view` models directly in DuckDB. CI compared all four [Shopify commerce models](examples/dbt_commerce_smoke/check_parity.py) with `dbt run`. For each model, `EXCEPT ALL` returned zero rows in both directions.

Use `dbt-duckdb` for the full upstream `dbt_shopify` package. Its two incremental models, `shopify__orders` and `shopify__order_lines`, require dbt's incremental materialization. The [hosted CI check](examples/dbt_upstream_shopify/check_results.py) requires 103 successful models and 104 passing tests against Archway's `shopify_fivetran` views. Optional staging models can be empty. [Shopify setup and versions](docs/shopify-guide.md#run-the-upstream-shopify-dbt-package)

## Benchmarks and integration checks

| Check | Result and scope |
| --- | --- |
| Manifest load | 12.1 ms median to read and validate 500 connectors across 50 local files. Five release trials, excluding backfill planning. |
| Optional Python worker | Largest Linux `VmHWM` was 12,748 KiB (12.45 MiB) for one pooled synthetic worker. This excludes DuckDB and the supervisor. |
| Cold CLI startup | Under 20 ms median across ten fresh processes per command. Help took 9.27 ms and healthcheck took 10.39 ms. The OS file cache stayed warm. |
| PostgreSQL | CI tests lease ownership and `SKIP LOCKED` on PostgreSQL 17. The CDC suite exercises snapshots, `pgoutput`, checkpoints, and feedback against a replication protocol peer. [CI workflow](.github/workflows/ci.yml) · [CDC tests](crates/archway-data-sql-source/tests/replication.rs) |

The [benchmark report](docs/benchmarks.md) gives the host, workloads, sample counts, and reproduction commands. It includes no head-to-head ingestion timings for Fivetran or Airbyte.

## Built-in connectors

All **26 native packs** run without Python. The [certification matrix](docs/connectors.md#connector-certification-matrix) lists the checks for each pack. Run `archway-data generate-source --list` to see the installed catalog.

| Verification | Packs | Coverage |
| --- | ---: | --- |
| [Upstream dbt in hosted CI](.github/workflows/ci.yml) | 3 | `fivetran/shopify` 1.12.0 (103 models, 104 tests), `fivetran/stripe` 1.12.0 (63 models, 48 tests), and `fivetran/klaviyo` 1.6.0 (18 models, 20 tests) on demo data |
| Offline typed | 13 | Fixture replays and DuckDB view queries for `meta_ads`, `google_ads`, `recharge`, `ga4`, `shopify_bulk`, `braze`, `salesforce`, `zendesk`, `intercom`, `gong`, `jira`, `asana`, and `notion` |
| Offline raw | 5 | Repeated loads and merge checks for `hubspot`, `github`, `linear`, `tiktok_ads`, and `posthog` |
| Shopify Plus preview | 5 | Synthetic fixtures and view checks for `gorgias`, `shipbob`, `loop_returns`, `google_search_console`, and `postscript` |

The previews read the full configured range on every sync. Live merchant verification is pending. Use [`connect --live-probe`](docs/connectors.md#verify-access) with read-only credentials to check your account. Meta Ads probes the ad account with GET. Its insights job uses POST, so `--require-readonly` still exits with code 2.

To draft a pack from a local OpenAPI 3.0 or 3.1 document, run the command below. Check the generated keys, pagination, and skipped endpoints before connecting.

```sh
archway-data generate-source --from-openapi api.yaml --output-dir sources/acme --verify
```

Native SQL sources support PostgreSQL, MySQL, and MariaDB snapshots. PostgreSQL also supports logical change data capture (CDC) with `pgoutput`. For a source outside the native catalog, `dlt_source` runs your Python adapter in an optional warm worker pool. [Connector reference](docs/connectors.md) · [SQL and CDC](docs/sql-sources.md)

## Keep syncs complete

By default, a truncated REST sync fails closed. It exits with code 1, preserves the cursor and last successful sync time, and skips transforms and publishing. Rows already committed can remain in DuckDB.

For incremental root streams, [chunked backfill](docs/connectors.md#backfill-a-native-rest-source) loads one UTC date window at a time. It splits a window when a limit cuts off the response. If a single day still exceeds the limit, the chunk fails. Raise the limit and resume the backfill.

- Use `replace_by_parent` to reconcile a complete child collection atomically. An empty collection clears that parent's children. Parents outside the refresh keep their rows.
- To [keep row history](docs/fivetran-erd-packs.md#keep-row-history), finish backfill first. Set `write_disposition` to `scd2` on a keyed v2 stream. A change to projected values starts a new version. An identical replay keeps the current version.

## Migrate from Fivetran or Airbyte

Start with a read-only assessment. It lists matching packs, unsupported sources, and recommended probes and backfills. The [savings estimator](docs/benchmarks.md#estimate-savings-for-your-own-store) uses monthly active rows and configurable rates. Use your own rates to compare costs.

```sh
archway-data migrate --assess --from fivetran --input sources.yml --format text
archway-data estimate-savings --manifest store-manifest.json --format table
```

To create a project, choose the command for your inventory. Use an empty output directory.

```sh
archway-data migrate --from fivetran --input sources.yml --output-dir ./project
```

```sh
archway-data migrate --from airbyte --input connections.json --output-dir ./project
```

The importer maps source types to templates and writes disabled connectors. Supply fresh credentials, review the generated specs, and enable the sources you want. Historical data and replication checkpoints stay in the original system.

## Connect an MCP client

Run `archway-data mcp install --client claude --manifest store-manifest.json` to preview the Claude Code configuration. Add `--desktop` for Claude Desktop. Use `--client cursor` or `--client codex` for Cursor or Codex. Add `--write` to back up the existing configuration and save the change.

Release archives include [`skills/archway-data/SKILL.md`](skills/archway-data/SKILL.md). It covers schema discovery, read-only queries, and reconciliation. Homebrew installs `SKILL.md` under `share/archway-data`.

## Receive Shopify webhooks

Set `SHOPIFY_WEBHOOK_SECRET` in the receiver's environment. Run `archway-data webhook-serve --manifest store-manifest.json` behind a TLS proxy. The receiver checks the Shopify HMAC and queues deliveries on disk. Use a persistent volume with the [deployment templates](deploy/README.md).

For GDPR erasure, `customers/redact` deletes the local customer row and clears identifying fields in related records. Handle downstream copies and backups separately. Route `customers/data_request` and `shop/redact` to separate handlers. See [customer redaction](deploy/README.md#customer-redaction) for the exact fields and storage limits.

## Destinations

Sync writes to local DuckDB. Publish tables to PostgreSQL, BigQuery, ClickHouse, Snowflake, Apache Iceberg, Parquet Lake, or the Archway Parquet snapshot catalog. Use `publish_targets` after sync or `archway-data publish` for one connector. Remote writes through the standalone command require `--live`. [Destination interoperability matrix](docs/destinations.md#destination-interoperability-matrix)

For a raw REST pack with compatibility views enabled, use `publish --live --apply-compat-views` to install the views in PostgreSQL, BigQuery, or Snowflake. The default publish exports base tables only.

The `ducklake` manifest kind writes Archway's versioned Parquet snapshot catalog (`archway-parquet-snapshot/1`). Its SQLite and PostgreSQL catalogs use `ducklake_snapshots`, `ducklake_tables`, `ducklake_data_files`, and `ducklake_schema_columns`. They do not implement the upstream DuckLake SQL schema (`ducklake_metadata`, `ducklake_snapshot`, `ducklake_data_file`). Standard DuckLake attachment is unsupported. It requires the upstream schema and verification with an independent reader.

## Security model

The Rust workspace forbids unsafe code in its own crates. The native REST client requires HTTPS for provider endpoints, disables redirects, and checks the DNS addresses it actually dials. It rejects private, loopback, and link-local addresses, including the cloud metadata address. The offline demo explicitly enables loopback for its fixtures.

The runtime uses owner-only directories (`0700`), refuses symlinks on protected paths, and writes private files atomically with mode `0600`. It scrubs known secret values from logs, errors, and receipts. Receipts contain counts and checks, while the DuckDB and Parquet files hold source rows. Restrict access to those files.

The dashboard and daemon metrics default to loopback. MCP defaults to stdio and accepts loopback HTTP. The dashboard and MCP HTTP require an explicit flag for a non-loopback bind. [Architecture](docs/architecture.md) · [Security policy](SECURITY.md)

## CLI reference

Run `archway-data --help` for the command list and `archway-data <command> --help` for flags.

| Commands | Purpose |
| --- | --- |
| `demo`, `setup`, `init` | Run the offline store or create a project in the browser or terminal. |
| `migrate`, `estimate-savings` | Assess or import a connector inventory and estimate monthly costs. |
| `webhook-serve` | Verify Shopify deliveries and merge queued events into DuckDB. |
| `generate-source`, `new-source`, `test-connector` | List or export native packs, scaffold a source, or replay REST fixtures twice. |
| `new-destination`, `publish` | Scaffold a destination contract or publish a connector's DuckDB tables. |
| `validate`, `doctor`, `connect` | Validate a manifest, check the host offline, or probe source credentials. |
| `plan`, `sync`, `backfill`, `cdc` | Inspect due work, sync sources, resume chunks, or apply a logical replication cycle. |
| `transform` | Execute a compiled DAG of table and view models in DuckDB. |
| `reconcile`, `status`, `healthcheck`, `fleet` | Compare SQL results, inspect freshness, or check one or more manifests. |
| `daemon`, `ui`, `mcp` | Run the scheduler, open the read-only dashboard, or serve MCP clients. |

## Workspace crates

All 15 crates live under [crates](crates/). Each name below has the prefix `archway-data-`.

| Crates | Responsibility |
| --- | --- |
| `cli`, `core`, `manifest`, `ledger` | CLI and scheduler, file and secret handling, manifest validation, checkpoints and leases |
| `rest`, `sql-source`, `worker` | REST and GraphQL packs, SQL snapshots and CDC, optional Python workers |
| `engine`, `destinations`, `transports`, `lakehouse` | DuckDB transforms and reconciliation, publish routing, live warehouse clients, object storage and Iceberg catalogs |
| `ops`, `ui`, `mcp`, `bench` | Probes and metrics, dashboard, MCP server, reproducible benchmarks |

## License

Apache License 2.0. [License](LICENSE) · [Notice](NOTICE)
