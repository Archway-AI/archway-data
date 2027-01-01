# Archway Data

Archway Data syncs Shopify orders, payments, and ad spend into DuckDB. One Apache-2.0 Rust binary runs the native connectors, compares sales with exact decimal arithmetic, and publishes tables to warehouses and object storage.

## Run the offline demo

Start the demo from the directory where you want to keep the sample.

```sh
archway-data demo --serve
```

Open [the dashboard](http://127.0.0.1:4120). The demo uses 30 days of synthetic data and loopback APIs. It runs the real sync, DuckDB writes, Parquet Lake export, and reconciliation without credentials, internet access, or Python. Five release runs on an eight-core Linux host took 2.145 to 2.425 seconds. [Demo measurements](https://github.com/Archway-AI/archway-data/pull/18)

With Docker, run this from the repository root and open the same URL. Allow time for the first image build. Compose keeps the sample in a temporary filesystem.

```sh
docker compose -f docker-compose.quickstart.yml up
```

Omit `--serve` to print one JSON result to stdout and exit. The CLI keeps the sample in `./archway-demo`. To repeat the demo, choose a fresh directory with `--dir`, or use `--force` to reset the previous sample. The demo prints this summary to stderr.

```text
Northwind Goods   30 days   24 orders   USD
Gross sales       1844.00
Discounts           43.00
Refunds            162.00
Net sales         1639.00
Ad spend           350.31
ROAS                 3.86
MER                  4.68
5 connectors synced, 4 parity checks passed, doctor ok
```

All $162.00 in refunds in this sample are merchandise returns. Net sales subtract discounts and merchandise returns from gross sales. The JSON result reports shipping and tax refunds separately. [Shopify refund accounting](docs/shopify-guide.md#reconcile-shopify-net-sales)

Meta spent $191.25 and Google spent $159.06. Attributed ad revenue of $1,350.75 divided by combined spend gives blended return on ad spend (ROAS). Net sales divided by the same spend gives the marketing efficiency ratio (MER).

**Overview** reports five healthy connectors. **Connectors & Schema Drift** lists their Parquet targets and drift counts. **Publish Receipts** shows five successful exports, and **Doctor Preflight** reports 14 checks OK. The sync loaded 557 rows and wrote 55 Parquet files. Three exact-decimal money checks and one row count check passed.

## Connect a Shopify store

Start with read-only provider credentials and an installed binary.

- **Homebrew.** When the tap carries v0.3.0, use `brew install archway-ai/tap/archway-data`. The release workflow also builds a standalone Homebrew formula.
- **macOS or Linux.** Choose the Apple Silicon, Linux x86_64, or Linux arm64 archive. Verify the archive against `SHA256SUMS.txt` before extraction. [GitHub releases](https://github.com/Archway-AI/archway-data/releases)
- **Docker or Cargo.** Use Compose above for the demo. To install the CLI from this checkout, run `cargo install --locked --path crates/archway-data-cli`. [Installation instructions](docs/quickstart.md)

```sh
archway-data init --dir shop --bundle shopify-growth
cd shop
umask 077
cp .env.example .env
```

The bundle writes a manifest and five source directories for `shopify`, `klaviyo`, `meta_ads`, `google_ads`, and `stripe`. Each has a `source.rest.json` and a `compat_views.sql`. Fill in the scoped credentials and tenant IDs in your local `.env`. Use shell quoting for values, then export them in the shell that will run the CLI.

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
| Running without Python | The managed connector needs no local interpreter. | The runtime depends on the connector image. | All 21 REST packs, SQL snapshots, and PostgreSQL CDC run in Rust. |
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

All 21 REST and GraphQL packs run without Python. The [connector certification matrix](docs/connectors.md#connector-certification-matrix) lists the checks for each pack.

- **Upstream dbt in hosted CI (3).** [CI](.github/workflows/ci.yml) builds unmodified `fivetran/shopify` 1.12.0 (103 models, 104 tests), `fivetran/stripe` 1.12.0 (63 models, 48 tests), and `fivetran/klaviyo` 1.6.0 (18 models, 20 tests) against demo data.
- **Offline typed packs (13).** Tests replay fixtures twice and query the DuckDB compatibility views for `meta_ads`, `google_ads`, `recharge`, and 10 other packs including `ga4`.
- **Offline raw packs (5).** Tests load fixtures twice and check the merged rows for `hubspot`, `github`, `linear`, `tiktok_ads`, and `posthog`.

Use [`connect --live-probe`](docs/connectors.md#verify-access) to verify each merchant's credentials against the provider API.

Stream counts describe requests the pack makes. Table counts include child tables produced by those requests.

| Source family | Pack names and coverage |
| --- | --- |
| Commerce | `shopify` (18 tables), `shopify_bulk` (historical orders and lines), `stripe` (15 tables), `recharge` (9 tables) |
| Marketing and measurement | `klaviyo` (7 streams), `meta_ads` (6 streams), `google_ads` (9 tables), `ga4` (4 reports) |
| Sales, support, and marketing | `braze`, `salesforce`, `zendesk`, `intercom`, `gong`, `hubspot`, `tiktok_ads`, `posthog` |
| Development and project management | `jira`, `asana`, `notion`, `github`, `linear` |

Native SQL sources support PostgreSQL, MySQL, and MariaDB snapshots. PostgreSQL also supports logical change data capture (CDC) with `pgoutput`. For a source outside the native catalog, `dlt_source` runs your Python adapter in an optional warm worker pool. [Connector reference](docs/connectors.md) · [SQL and CDC](docs/sql-sources.md)

## Migrate from Fivetran or Airbyte

Choose the command for your inventory. Use an empty output directory.

```sh
archway-data migrate --from fivetran --input sources.yml --output-dir ./project
```

```sh
archway-data migrate --from airbyte --input connections.json --output-dir ./project
```

The importer maps source types to templates and writes disabled connectors. Supply fresh credentials, review the generated specs, and enable the sources you want. Historical data and replication checkpoints stay in the original system.

## Destinations

Sync writes to local DuckDB. Publish tables to PostgreSQL, BigQuery, ClickHouse, Snowflake, Apache Iceberg, Parquet Lake, or the Archway Parquet snapshot catalog. Use `publish_targets` after sync or `archway-data publish` for one connector. Remote writes through the standalone command require `--live`. [Destination interoperability matrix](docs/destinations.md#destination-interoperability-matrix)

The `ducklake` manifest kind writes Archway's versioned Parquet snapshot catalog (`archway-parquet-snapshot/1`). Its SQLite and PostgreSQL catalogs use `ducklake_snapshots`, `ducklake_tables`, `ducklake_data_files`, and `ducklake_schema_columns`. They do not implement the upstream DuckLake SQL schema (`ducklake_metadata`, `ducklake_snapshot`, `ducklake_data_file`). Standard DuckLake attachment is unsupported. It requires the upstream schema and verification with an independent reader.

## Security model

The Rust workspace forbids unsafe code in its own crates. The native REST client requires HTTPS for provider endpoints, disables redirects, and checks the DNS addresses it actually dials. It rejects private, loopback, and link-local addresses, including the cloud metadata address. The offline demo explicitly enables loopback for its fixtures.

The runtime uses owner-only directories (`0700`), refuses symlinks on protected paths, and writes private files atomically with mode `0600`. It scrubs known secret values from logs, errors, and receipts. Receipts contain counts and checks, while the DuckDB and Parquet files hold source rows. Restrict access to those files.

The dashboard and daemon metrics default to loopback. MCP defaults to stdio and accepts loopback HTTP. The dashboard and MCP HTTP require an explicit flag for a non-loopback bind. [Architecture](docs/architecture.md) · [Security policy](SECURITY.md)

## CLI reference

Run `archway-data --help` for the command list and `archway-data <command> --help` for flags.

| Commands | Purpose |
| --- | --- |
| `demo`, `init`, `migrate` | Run the offline store, create a project, or import a connector inventory. |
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
