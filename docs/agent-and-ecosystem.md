# Agents, the standalone app, and ecosystem interoperability

This guide covers three ways to use `archway-data`. Agents call it over MCP or through JSON CLI commands. Operators run it as a standalone commerce data app. Other tools read its versioned files and receipts.

## First-class agent interface

`archway-data mcp --manifest store-manifest.json` serves the Model Context Protocol (MCP) over stdio. Add `--http 127.0.0.1:4123` to serve `POST /mcp` on loopback instead. A non-loopback HTTP bind requires `--allow-non-loopback`.

The server pins one manifest at startup. Every tool resolves databases from that manifest. Callers pass connector names or paths inside the manifest's directories. They never pass arbitrary host paths.

### MCP tools

The server exposes 14 tools. Twelve are read-only. Two can write files, and only when `--allow-scaffold-root` is set. The dispatcher never runs a writing tool inside a JSON-RPC batch.

| Tool | Access | Arguments | Returns |
| --- | --- | --- | --- |
| `data_status` | Read-only | `connector`? | Last status, `last_sync_ok_utc`, consecutive failures, backfill progress, and last parity status from the ledger |
| `data_healthcheck` | Read-only | `max_failures`? (1 to 1,000), `max_lag_seconds`? (60 to 2,592,000) | The `archway.sync-health/1` document |
| `data_validate_manifest` | Read-only | `path`? (relative to the manifest directory) | Strict validation result for the pinned or named manifest |
| `data_plan` | Read-only | `connector`?, `as_of_date`? (`YYYY-MM-DD`), `max_chunks`? (1 to 1,000) | Schedule and backfill chunk plan |
| `data_reconcile_summary` | Read-only | `connector`? | Ledger parity status, configured checks, and sanitized metadata of the newest `summary.json` receipt |
| `data_query_analytics` | Read-only | `target`, `sql`, `limit`? | `{database, columns, rows, row_count, truncated}` for one `SELECT` |
| `data_describe_schema` | Read-only | `target` | Schemas, tables, views, columns, types, and bounded row counts |
| `data_doctor` | Read-only | none | The scrubbed `archway.doctor/1` host audit |
| `data_list_packs` | Read-only | `bundle`? | Built-in packs and named bundles |
| `data_reconcile` | Read-only | `connector`?, `strict`? | A live `archway.reconcile-receipt/1`. With `strict: true`, `mismatch` and `error` stay as they are, and `ok` or `skipped` becomes `unverified` unless `verification_level` is `financially_verified`. Configured checks below that grade list `financial_certification_gaps`; a `connector` with no configured checks returns `unverified` without them. Writes nothing to the ledger or project state; digest-bound DuckDB references copy through a private temporary snapshot cleaned up after verification. |
| `data_commerce_metrics` | Read-only | `start_date`?, `end_date`?, `currency`?, `granularity`? (`daily` or `summary`), `shopify_connector`?, `include_sql`? | `archway.commerce-metrics/1` per event date and currency with exact `DECIMAL(18,4)` Shopify totals, ad spend, and MER; when Google Ads is blended, upstream `DOUBLE` `google_ads.conversions_value` is listed in `approximate_source_fields` and `attributed_ad_revenue` and `blended_roas` inherit its precision |
| `data_shadow_diff` | Read-only | `archway_db`, `reference_db`, `preset`? (`shopify_fivetran`), `tables`?, `archway_schema`?, `reference_schema`?, `tolerance`?, `sample_limit`? (0 to 50), `allow_partial`?. Provide `preset` or explicit `tables`; without `preset`, both `archway_schema` and `reference_schema` are required. | `archway.shadow-diff/1` with a `coverage` object and verdict `ready_to_cutover`, `ready_to_cutover_partial` (only with `allow_partial`), `mismatch`, `incomplete`, or `unverified_empty` |
| `data_scaffold_source` | Writes drafts | `name`, `template`? (`rest`, `dlt`, or a pack name), `force`? | A connector starter kit under the scaffold root. Disabled without `--allow-scaffold-root`. |
| `data_generate_from_openapi` | Preview, or writes with `output_dir` | `openapi_path`, `name`?, `output_dir`?, `dialect`?, `verify`?, `force`? | A native REST pack generated from a local OpenAPI 3.0 or 3.1 file relative to the manifest directory. Without `output_dir` it writes nothing. With `output_dir`, the relative path must lie inside both the manifest directory and `--allow-scaffold-root`. |

A `?` marks an optional argument. Each tool rejects unknown arguments. `tools/list` returns the exact JSON Schema for every tool.

### Query targets

`data_query_analytics` and `data_describe_schema` take a target name, never a path.

| `target` | Database |
| --- | --- |
| `store_snapshot` | Store-wide snapshot |
| `<connector>` | The analytics DuckDB if a transform built one, otherwise the raw DuckDB |
| `raw:<connector>` | The raw DuckDB with `src_<connector>.*` tables and `<connector>_fivetran.*` views |

### Safety guarantees

- **One read-only statement.** SQL must be a single `SELECT`. The guard rejects `COPY`, `ATTACH`, DDL, DML, settings, table functions, and file or network access before it opens a database.
- **Locked DuckDB configuration.** Each query connection opens read-only with `enable_external_access = false`, extension autoload and autoinstall off, persistent secrets off, community extensions off, and `lock_configuration = true`. It uses 2 threads and at most 512 MB of memory.
- **File identity pinning.** The server pins the database file before it opens DuckDB and checks the identity again after the open. A symlinked database or WAL sidecar is refused.
- **`work_root` confinement.** `data_shadow_diff` accepts only regular files inside the manifest's `work_root`, with no `..` and no symlinks. It pins both files when it confines them and checks them again before and after the comparison. A database with an outstanding WAL is refused. The comparison engine runs with external access and extension autoload off on 1 thread.
- **Secret scrubbing.** Every reply passes through a scrubber that removes the values of credential variables named by the manifest and environment. Replies are capped at `--max-response-bytes` (default 65,536). Query results are capped at `--max-query-rows` (default 500).

### Configure an MCP client

`mcp install` writes the entry for Claude Code, Claude Desktop, Cursor, and Codex CLI. It runs as a dry run and prints the diff. Add `--write` to save. The command backs up the old file to a timestamped `0600` `.bak`, keeps other servers, and refuses symlinked paths.

```sh
archway-data mcp install --client claude --manifest "$PWD/store-manifest.json" --write
archway-data mcp install --client claude --desktop --manifest "$PWD/store-manifest.json" --write
archway-data mcp install --client cursor --manifest "$PWD/store-manifest.json" --write
archway-data mcp install --client codex --manifest "$PWD/store-manifest.json" --write
```

To edit the files by hand, replace both absolute paths below. The server inherits the client's environment, so export provider credentials there before you start the client.

**Claude Code** (`~/.claude.json`)

```json
{
  "mcpServers": {
    "archway-data": {
      "type": "stdio",
      "command": "/abs/path/archway-data",
      "args": ["mcp", "--manifest", "/abs/path/store-manifest.json"]
    }
  }
}
```

**Codex CLI** (`~/.codex/config.toml`)

```toml
[mcp_servers.archway-data]
command = "/abs/path/archway-data"
args = ["mcp", "--manifest", "/abs/path/store-manifest.json"]
```

**Cursor** (`~/.cursor/mcp.json`) and **Claude Desktop** (`claude_desktop_config.json`)

```json
{
  "mcpServers": {
    "archway-data": {
      "command": "/abs/path/archway-data",
      "args": ["mcp", "--manifest", "/abs/path/store-manifest.json"]
    }
  }
}
```

**Antigravity.** `mcp install` does not edit Antigravity settings. Open the MCP server settings in the agent panel, choose the raw config view, and add the same `mcpServers` entry that Cursor uses.

To let an agent write connector drafts, add `"--allow-scaffold-root", "/abs/path/to/project/drafts"` to `args`. For `data_generate_from_openapi` with `output_dir`, the output directory must lie inside both the manifest directory and the configured scaffold root, so choose a scaffold root that intersects the manifest directory. Restart the client after any change.

### Install the bundled skill

[`skills/archway-data/SKILL.md`](../skills/archway-data/SKILL.md) teaches an agent the ground rules, the query targets, and the commands below. Release archives include it. Homebrew installs it at `$(brew --prefix)/share/archway-data/SKILL.md`.

For Claude Code, copy it into a skill directory.

```sh
mkdir -p ~/.claude/skills/archway-data
cp "$(brew --prefix)/share/archway-data/SKILL.md" ~/.claude/skills/archway-data/
```

For other agents, place the file where the agent loads skills or reference it from the project's agent instructions.

### JSON CLI commands for agents

Agents without MCP can call the CLI. Each command in the first block is read-only and prints one JSON document (omit `--out-md` on `shadow-diff` to write nothing to disk).

```sh
archway-data sql --manifest store-manifest.json --connector shopify \
  --query 'SELECT count(*) AS orders FROM src_shopify.orders' --format json
archway-data tables --manifest store-manifest.json --format json
archway-data generations --manifest store-manifest.json --connector shopify --format json
archway-data verify-contents --manifest store-manifest.json --json
archway-data shadow-diff --preset shopify-fivetran \
  --archway-db work/duckdb/shopify_raw.duckdb --reference-db fivetran_export.duckdb --format json
archway-data estimate-savings --manifest store-manifest.json --format json
archway-data doctor --manifest store-manifest.json
```

- `sql` runs one guarded `SELECT` against a connector's raw DuckDB. Add `--analytics` for the transform output.
- `tables` lists tables and compatibility views with column and row counts.
- `generations` lists the raw DuckDB generations the ledger recorded, with digests and account IDs.
- `verify-contents` emits `archway.content-verification/1`. Its `coverage` object compares the tables found with the expected inventory from the `rest_source` spec, and a missing root or nested child table is an anomaly. It exits 0 when every table passes, 1 on anomalies, and 2 on invalid input, a missing database, or an active WAL.
- `shadow-diff` emits `archway.shadow-diff/1` with a `coverage` object. Any omitted table or one-sided money column makes the verdict `incomplete` (exit 1) unless `--allow-partial` accepts it as `ready_to_cutover_partial` (exit 0). See [the Fivetran migration runbook](migrating-from-fivetran.md).

`reconcile` also prints one JSON document, but it is not read-only.

```sh
archway-data reconcile --manifest store-manifest.json
```

CLI `reconcile` opens the SQLite ledger writable to record each connector's parity status (`ok`, `skipped`, `unverified`, `mismatch`, or `error`), and if `alert_webhook_url_env` is set in the manifest it dispatches an alert webhook. It exits 0 for `ok` or `skipped`, 1 for `mismatch` or `failed`, 2 for `unverified` or `error`, and 3 for missing required `reconcile.reference_env` variables or a disabled destination. For the DuckDB Shopify provider-count check, an absent optional `SHOPIFY_ORDERS_COUNT` does not exit 3; it falls back to local consistency checks and can return `ok` (exit 0), so inspect `verification_level` to confirm independent coverage or financial verification. Use the MCP `data_reconcile` tool when you want a read-only parity check that writes nothing to the ledger and sends no webhook.

Add `--strict` to require `financially_verified`. Below that grade, a strict run keeps `mismatch` (exit 1) and `error` (exit 2) and turns `ok` or `skipped` into `unverified` (exit 2). The receipt lists `financial_certification_gaps` for configured checks that miss the grade. The grade needs independent `period_currency_money_parity` and `identity_coverage_parity` checks and fresh `reconcile.reference_metadata`, with a `reference_sha256` or `reference_sha256_env` digest for a DuckDB reference file. A BigQuery reference has no file digest to bind.

## Standalone commerce data app

`archway-data` runs as a single binary with no service dependencies. Python is needed only for optional `dlt_source` and `archway_package` connectors.

### Try it without credentials

```sh
archway-data demo --open
```

The demo syncs 30 days of synthetic data for 5 connectors over loopback and writes local DuckDB and Parquet files. `--open` serves the dashboard on `127.0.0.1:4120` and opens the `/studio` cockpit in the default browser. Set `ARCHWAY_NO_BROWSER=1` to skip the browser. Use `--serve` to keep the dashboard running without opening it.

The `/studio` page shows event-dated sales KPIs, ad spend, the schema browser, a savings estimate, and a guarded read-only SQL box. It is one self-contained page with pinned SHA-256 script and style digests in its Content Security Policy. It makes no external requests.

### Set up a store in the browser

```sh
archway-data setup --dir shop
```

The wizard listens on `127.0.0.1:4120` by default. It offers all four bundles and every pack. Enter credentials, test access, and run the first sync from the page.

| Bundle | Packs | Contents |
| --- | ---: | --- |
| `shopify-growth` | 5 | Shopify, Klaviyo, Meta Ads, Google Ads, and Stripe |
| `shopify-subs` | 6 | Growth plus Recharge |
| `shopify-plus` | 11 | Subscriptions plus Gorgias, ShipBob, Loop Returns, Google Search Console, and Postscript |
| `shopify-dtc` | 16 | Plus with Attentive, Yotpo, Okendo, Pinterest Ads, and Snapchat Ads |

The 10 packs added by `shopify-plus` and `shopify-dtc` are previews built from synthetic fixtures. Verify each one against a live account before production use.

### Install

**Homebrew.** Homebrew installs formulae only from taps. Download `archway-data.rb` from the release, then install it through a local tap.

```sh
brew tap-new --no-git "$USER/local"
cp archway-data.rb "$(brew --repository "$USER/local")/Formula/"
brew install "$USER/local/archway-data"
```

**Docker.** From the repository root, run the read-only demo container. It keeps its files on tmpfs and publishes port 4120 on loopback.

```sh
docker compose -f docker-compose.quickstart.yml up
```

The [quickstart](quickstart.md) covers release archives with checksum verification and source builds.

## Archway Estate and open data stack interoperability

`archway-data` shares no process, database, or library with other tools. It composes with Archway Estate apps and agents and with open data tools through versioned files, receipts, and standard destinations. Each contract below has a schema string. A consumer should check that string and refuse versions it does not know.

### File and wire contracts

| Contract | Written by | Use it to |
| --- | --- | --- |
| `store-manifest.json` (`archway.sync-manifest/2`) | `init`, `setup`, `migrate` | Declare connectors, schedules, destinations, and reconciliation checks |
| `archway.rest-source/2` | Built-in packs, `generate-source` | Describe a REST or GraphQL source, its streams, keys, and ERD audit |
| `archway.sync-receipt/1` | `sync` | Read per-connector rows, tables, and outcomes after each run |
| `archway.reconcile-receipt/1` | `reconcile`, `data_reconcile` | Read parity checks and the `verification_level` |
| `archway.sync-health/1` | `healthcheck`, `data_healthcheck` | Feed monitoring with freshness and failure counts |
| `archway.content-verification/1` | `verify-contents` | Prove destination contents by row digest, key uniqueness, history integrity, and money totals |
| `archway.shadow-diff/1` | `shadow-diff`, `data_shadow_diff` | Compare Archway output with a reference export before cutover |
| `archway.destination-publish/1` | `publish`, publish targets | Read what a publish made visible and its `destination_capabilities` |
| `archway.commerce-metrics/1` | `data_commerce_metrics` | Read exact `DECIMAL(18,4)` daily sales, refunds, ad spend, and MER per currency; when Google Ads is blended, upstream `DOUBLE` `google_ads.conversions_value` appears in `approximate_source_fields` and `attributed_ad_revenue` and `blended_roas` inherit its precision |
| `archway.compatibility-matrix/1` | [compatibility-matrix.json](compatibility-matrix.json) | Look up table and view columns, types, keys, and delete behavior for all 31 packs |
| `archway.upstream-dbt-contract/1` | [upstream-dbt-contract.json](upstream-dbt-contract.json) | Inspect all 51 populated Fivetran compatibility views verified against upstream `fivetran/shopify`, `fivetran/stripe`, and `fivetran/klaviyo` dbt builds |
| `archway.soak-bench/1` | `archway-data-bench --soak --json` | Read multi-cycle Shopify soak timings, `SIGKILL` recovery metrics, RSS, storage and request amplification, and table parity |

Receipts hold counts, digests, and check results. They never hold DuckDB files, raw customer rows, or secret values.

### Destinations

| Destination | Interoperability |
| --- | --- |
| PostgreSQL | One transaction commits table changes, requested compatibility views, and the journal entry. A separate PostgreSQL 17 client verifies the result in CI. Any PostgreSQL-compatible server reachable through `dsn_env` uses the same path. Managed services are not tested separately. |
| PostgreSQL leases | Multi-host schedulers coordinate through the `archway_connector_leases` table. Setup takes `pg_advisory_xact_lock`, and claims use `FOR UPDATE SKIP LOCKED`. |
| Apache Iceberg v2 | Local catalogs follow `version-hint.text` and standard Avro manifests. A test reads the table as a standard v2 reader without any `archway.*` property. Remote REST catalogs commit per table with a durable journal. |
| BigQuery, Snowflake, ClickHouse | Each publish writes an `archway.destination-publish/1` receipt with its atomicity scope, visible steps, and recovery mode. |
| Parquet Lake | An immutable publish manifest lists the Parquet parts on local disk, S3, R2, or GCS. |

See the [destination interoperability matrix](destinations.md#destination-interoperability-matrix) for the tested evidence behind each row.

### dbt and monitoring

- **Upstream dbt packages.** `<connector>_fivetran` compatibility views follow Fivetran table and column names. Hosted CI runs `fivetran/shopify` 1.12.0, `fivetran/stripe` 1.12.0, and `fivetran/klaviyo` 1.6.0 with `dbt-duckdb` against demo data. See [the Shopify guide](shopify-guide.md#run-the-upstream-shopify-dbt-package).
- **Prometheus.** `archway-data daemon` serves `/healthz`, `/readyz`, and `/metrics` on loopback. Scrape `/metrics` with Prometheus for run counts, consecutive failures, lag, rows loaded, parity status, and worker reuse.
