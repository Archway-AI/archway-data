# Archway Data

Archway Data loads Shopify orders, payments, and ad spend into DuckDB. One Apache-2.0 Rust binary runs 31 native REST and GraphQL packs without Python. It reconciles sales with exact decimal arithmetic and publishes tables to warehouses and object storage.

## Run the offline demo

```sh
archway-data demo --serve
```

Open [the dashboard](http://127.0.0.1:4120). Five connectors load 557 rows from 30 days of synthetic data and write 55 Parquet files. All four reconciliation checks pass. The demo uses loopback APIs and needs no credentials or internet access.

![Archway Data offline demo output](docs/assets/demo-terminal.svg)

The sample store sold $1,844.00 in merchandise. Subtract $43.00 in discounts and $162.00 in returns to get $1,639.00 in net sales. The JSON report lists shipping and tax refunds separately. [Shopify refund accounting](docs/shopify-guide.md#check-extraction-and-reconcile-sales)

Run `archway-data demo --open` instead to serve the dashboard and open the `/studio` cockpit in your browser, because `--open` implies `--serve`. Run `archway-data demo` with neither `--serve` nor `--open` to print the JSON report and exit. Each run defaults to `./archway-demo`, so repeat runs need a fresh `--dir` or `--force` to reset the previous sample.

To run the demo in Docker, use the following command from the repository root. Compose keeps the sample in a temporary filesystem.

```sh
docker compose -f docker-compose.quickstart.yml up
```

## What v0.5.0 adds

- **31 native packs and 4 bundles.** The catalog has 26 v2 ERD packs and 5 v1 raw packs. `--bundle shopify-dtc` installs 16 of them. The [CHANGELOG](CHANGELOG.md) lists every change.
- **Immutable Shopify sales accounting.** The Shopify pack loads `order_sales_agreements` and `order_sales`. Financial events book on the agreement's immutable `happened_at`, so closed periods stay stable after order edits. Live probes check Shopify `2026-10` capabilities before a sync.
- **Strict financial verification.** Each receipt reports one of four `verification_level` values, from `financially_verified` down to `unverified`. The top grade requires period, currency, and identity parity against a fresh reference. A DuckDB reference file must also match its `reference_sha256` or `reference_sha256_env` digest; a BigQuery reference qualifies without a file digest. `reconcile --strict` fails below it.
- **Read-only Fivetran cutover proof.** `shadow-diff` compares keys and daily money totals against a Fivetran export. Any omitted table makes the verdict `incomplete` unless `--allow-partial` accepts it. The [7-day migration runbook](docs/migrating-from-fivetran.md) uses it as the cutover gate.
- **Destination content verification.** `verify-contents` writes `archway.content-verification/1`. It pins the database SHA-256 before and after reading and checks key uniqueness and SCD2 history for native and Fivetran layouts at UTC nanosecond precision. It totals money as `DECIMAL(38,6)`, fails on any missing expected table, and prints no row values.
- **Agent interface.** The MCP server has 14 tools, and the CLI adds read-only `sql`, `tables`, and `generations`. [`SKILL.md`](skills/archway-data/SKILL.md) teaches agents the workflow. [Agents and ecosystem guide](docs/agent-and-ecosystem.md)
- **Upstream dbt contract and operational soak.** [docs/upstream-dbt-contract.json](docs/upstream-dbt-contract.json) (`archway.upstream-dbt-contract/1`) pins all 51 populated Fivetran compatibility views across Shopify, Stripe, and Klaviyo under CI drift verification. `archway-data-bench --soak --extended` runs 24 cycles with HTTP 429 and 500 faults, four `SIGKILL` recoveries, disk failure drills, resource budgets, and exact dataset equality. Reports embed the commit and binary SHA-256 ([soak results](docs/benchmarks.md#operational-soak-and-sigkill-recovery---soak---markdown)).
- **Release supply chain.** Releases ship a deterministic SPDX 2.3 SBOM, checksums, and in-toto SLSA build provenance. CI reads published Iceberg tables with PyIceberg 0.12.0, runs the packaged quickstart on each target, and installs the Homebrew formula through a local tap on macOS.

## Reproduce the Shopify benchmark

The [100,000-order benchmark](docs/benchmarks.md#shopify-scale-load-benchmark) generated 315,000 rows, loaded them into DuckDB, and wrote 15.1 MiB of ZSTD Parquet. The median time across three runs on an Apple M6 Mac mini was 1,639.2 ms, or 192,166 rows/s. The timed work excludes HTTP requests and reconciliation.

After each run, the benchmark compared the generator totals with DuckDB and the Parquet files. All three matched to the cent on gross sales of $38,625,519.29 and net sales of $36,739,226.59.

```sh
cargo run --release --locked -p archway-data-bench -- --shopify-100k --markdown
```

`--shopify-100k` measures local DuckDB loading and Parquet export of generated rows. It makes no HTTP requests. To measure extraction, run `--shopify-e2e`. It starts a loopback HTTP/1.1 GraphQL server, runs `archway-data sync --force` and `archway-data reconcile`, and times both processes. The server returns HTTP 429 once on page two and requires the same cursor on retry. It has no TLS, Internet latency, real Shopify quotas or Parquet export.

```sh
cargo build --locked -p archway-data-cli -p archway-data-bench
./target/debug/archway-data-bench --shopify-e2e --quick --json
./target/debug/archway-data-bench --shopify-e2e --quick --markdown
```

The [quick run](docs/benchmarks.md#shopify-graphql-extraction-through-the-cli) serves 1,000 orders in ten pages (3,150 rows). Across five runs of an unoptimized build on a shared Linux x86-64 host, the median end-to-end time was 2,536 ms (1,242 rows/s), and all eight reconciliation checks passed. Do not compare this figure with the release-build `--shopify-100k` result: the two measure different work.

## Connect a Shopify store

Start with read-only provider credentials and an installed binary.

- **Homebrew.** When the tap carries v0.5.0, use `brew install archway-ai/tap/archway-data`. Homebrew installs formulae only from taps. To use `archway-data.rb` from a release, run `brew tap-new --no-git "$USER/local"`, copy the file into `$(brew --repository "$USER/local")/Formula/`, and run `brew install "$USER/local/archway-data"`.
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

`shopify-growth` includes `shopify`, `klaviyo`, `meta_ads`, `google_ads`, and `stripe`. Use `--bundle shopify-subs` to add Recharge. The `shopify-plus` bundle adds five previews for 11 packs. Use `--bundle shopify-dtc` for all 16 packs, including the [five additional DTC previews](docs/fivetran-erd-packs.md#shopify-dtc-previews).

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
| Running without Python | The managed connector needs no local interpreter. | The runtime depends on the connector image. | All 31 REST and GraphQL packs, SQL snapshots, and PostgreSQL CDC run in Rust. |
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

The **31 native packs** include 26 v2 ERD packs and 5 v1 raw packs. The [certification matrix](docs/connectors.md#connector-certification-matrix) lists the checks for each pack. Run `archway-data generate-source --list` to see the installed catalog.

| Verification | Packs | Coverage |
| --- | ---: | --- |
| [Upstream dbt in hosted CI](.github/workflows/ci.yml) | 3 | `fivetran/shopify` 1.12.0 (103 models, 104 tests), `fivetran/stripe` 1.12.0 (63 models, 48 tests), and `fivetran/klaviyo` 1.6.0 (18 models, 20 tests) on demo data |
| Offline typed | 13 | Fixture replays and DuckDB view queries for `meta_ads`, `google_ads`, `recharge`, `ga4`, `shopify_bulk`, `braze`, `salesforce`, `zendesk`, `intercom`, `gong`, `jira`, `asana`, and `notion` |
| Offline raw | 5 | Repeated loads and merge checks for `hubspot`, `github`, `linear`, `tiktok_ads`, and `posthog` |
| Shopify Plus preview | 5 | Synthetic fixtures and view checks for `gorgias`, `shipbob`, `loop_returns`, `google_search_console`, and `postscript` |
| Shopify DTC preview | 5 | Offline schema checks for `attentive`, `yotpo`, `okendo`, `pinterest_ads`, and `snapchat_ads` |

All 10 previews use synthetic fixtures. Verify the endpoints, authentication, pagination, and response fields against a live account before production use. Start with [`connect --live-probe`](docs/connectors.md#verify-access) and read-only credentials. Meta Ads probes the ad account with GET. Its insights job uses POST, so `--require-readonly` still exits with code 2.

The [compatibility matrix](docs/compatibility-matrix.md) ([JSON](docs/compatibility-matrix.json)) lists all 31 built-in packs. For each table and compatibility view it gives the column names, the DuckDB column types, the primary key, the delete behavior and the incremental strategy. Types come from replaying each pack's offline fixtures in DuckDB, so live data can differ for columns marked inferred. The files also list deviations from the Fivetran schema that apply to every pack. They are generated from the packs, and a test fails when the committed files drift.

To draft a pack from a local OpenAPI 3.0 or 3.1 document, run the command below. Check the generated keys, pagination, and skipped endpoints before connecting.

```sh
archway-data generate-source --from-openapi api.yaml --output-dir sources/acme --verify
```

Native SQL sources support PostgreSQL, MySQL, and MariaDB snapshots. PostgreSQL also supports logical change data capture (CDC) with `pgoutput`. For a source outside the native catalog, `dlt_source` runs your Python adapter in an optional warm worker pool. [Connector reference](docs/connectors.md) · [SQL and CDC](docs/sql-sources.md)

## Keep syncs complete

By default, a truncated REST sync fails closed. It exits with code 1, preserves the cursor and last successful sync time, and skips transforms and publishing. The previous complete raw database stays in place.

For incremental root streams, [chunked backfill](docs/connectors.md#backfill-a-native-rest-source) loads one UTC date window at a time. A window that hits a limit is split in half. A single day that still hits a limit is bisected into sub-day intervals (12 hours, 6, 3, 1, then 15 minutes and 1 minute). If a one-minute interval still exceeds the limit, the chunk fails as `chunk_truncated`.

A native REST sync never writes the production DuckDB file in place. It works on a private copy and replaces the production file only when the load is complete and accepted.

- **Fan-out resumes.** Child streams that fan out over parents with `write_disposition` `merge` or `insert_only` (including `replace_by_parent`, which is a `merge` child) and no `replace_window` keep a durable worklist in `<stem>.resume.duckdb` and commit every 250 parents. `append`, `replace` and `scd2` children load in one transaction. Shopify `replace_by_parent` streams have no `max_parents` limit, so an interrupted or failed run resumes with the unfinished parents on the next run. The copy is kept only while the production file, source spec and account are unchanged.
- **Backfill stages.** A backfill loads each chunk into `<stem>.backfill.duckdb`, bound by `<stem>.backfill.json` to the production state, spec and account. Production is replaced once, when the whole planned range is complete, with no failed or pending chunk and no gap. A stopped or failed run leaves production unchanged, and the next run continues without refetching completed chunks.
- **Promotion is durable.** Syncs and backfills write `<stem>.promote-intent.json` before they rename the staged file over production. A later sync, backfill or `publish` that finds an intent matching production records that generation in the ledger first.
- **Recover from a cap.** For a truncated sync, raise the limit and run `sync` again. A truncated sync starts failure backoff, so an immediate ordinary retry may be skipped as `not_due`: run `sync --manifest <path> --force` or wait for the backoff to expire. For a failed chunk, raise the limit and run `backfill` again.
- **Preview a partial load.** `archway-data sync --manifest <path> --allow-truncated --preview-dir <dir>` loads a copy of the raw database under `<dir>/<connector>/`. It reports `preview`. It never touches the production database, ledger, production receipts or publish targets. Choose a directory outside the raw DuckDB and receipt directories.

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

The server exposes 14 tools. Twelve are read-only, and the two draft writers need `--allow-scaffold-root`. Release archives include [`skills/archway-data/SKILL.md`](skills/archway-data/SKILL.md). It covers schema discovery, read-only queries, and reconciliation. Homebrew installs `SKILL.md` under `share/archway-data`. The [agents and ecosystem guide](docs/agent-and-ecosystem.md) lists every tool, client configuration, and file contract.

## Receive Shopify webhooks

Set `SHOPIFY_WEBHOOK_SECRET` in the receiver's environment. Run `archway-data webhook-serve --manifest store-manifest.json` behind a TLS proxy. The receiver checks the Shopify HMAC and queues deliveries on disk. Use a persistent volume with the [deployment templates](deploy/README.md).

For GDPR erasure, `customers/redact` deletes the local customer row and clears identifying fields in related records. Handle downstream copies and backups separately. Route `customers/data_request` and `shop/redact` to separate handlers. See [customer redaction](deploy/README.md#customer-redaction) for the exact fields and storage limits.

Databases with erasure receipts written by `customers/redact` in earlier versions make REST syncs fail closed until you verify the original webhook secret. Run `archway-data erasure verify-legacy-key` with a customer the legacy webhook erased. See [legacy erasure receipts](docs/connectors.md#verify-a-legacy-erasure-key).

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
| `erasure verify-legacy-key` | Verify the webhook secret that wrote legacy erasure receipts. |
| `generate-source`, `new-source`, `test-connector` | List or export native packs, scaffold a source, or replay REST fixtures twice. |
| `new-destination`, `publish` | Scaffold a destination contract or publish a connector's DuckDB tables. |
| `validate`, `doctor`, `connect` | Validate a manifest, check the host offline, or probe source credentials. |
| `plan`, `sync`, `backfill`, `cdc` | Inspect due work, sync sources, resume chunks, or apply a logical replication cycle. |
| `transform` | Execute a compiled DAG of table and view models in DuckDB. |
| `reconcile`, `status`, `healthcheck`, `fleet` | Compare SQL results, inspect freshness, or check one or more manifests. |
| `sql`, `tables`, `generations` | Query a connector's DuckDB read-only, list its tables and views, or list recorded generations. |
| `verify-contents`, `shadow-diff` | Verify stored contents or compare two DuckDB snapshots before a cutover. |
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
