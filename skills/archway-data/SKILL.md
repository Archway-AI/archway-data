---
name: archway-data
description: Use the archway-data v0.5.0 CLI or its 14-tool MCP server to load REST, GraphQL or SQL sources into DuckDB, assess and prove Fivetran migrations, verify contents and query raw tables or Fivetran views. Covers MCP setup for Claude Code, Claude Desktop, Cursor, Codex and Antigravity.
---

# archway-data

`archway-data` v0.5.0 is a single Rust binary. It loads sources into local DuckDB files, tracks runs in a SQLite ledger and reconciles money to the cent. [Agents and ecosystem guide](https://github.com/Archway-AI/archway-data/blob/v0.5.0/docs/agent-and-ecosystem.md)

## Ground rules

- Use read-only provider credentials. Export them in the shell. Never put them in JSON, argv or git.
- Run `doctor` before the first `sync`. Choose a live probe based on the source's HTTP methods.
- Agents should query through MCP or `data_query_analytics`. Do not open the DuckDB files with write access.
- Run `sync`, `backfill`, `webhook-serve` and `publish` only when the user asks.

## Quickstart

```sh
archway-data demo                                        # print JSON report and exit (no credentials)
archway-data demo --open                                 # or serve dashboard and open /studio (--open implies --serve)
archway-data init --dir shop --bundle shopify-growth     # manifest plus 5 native REST packs
archway-data init --dir crm --pack hubspot --pack linear # or pick packs one by one
```

Run `archway-data demo` or `archway-data demo --open` as alternatives. Both write to `./archway-demo` by default, so repeat runs need a fresh `--dir` or `--force`. Choose from 31 native packs that run without Python. They include 26 `archway.rest-source/2` ERD packs and 5 `archway.rest-source/1` raw packs. Use `sql_source` for PostgreSQL or MySQL and `dlt_source` or `archway_package` for optional Python connectors. For browser setup, run `archway-data setup --dir shop` instead of `init`. The wizard listens on `127.0.0.1:4120` by default.

| Bundle | Connectors | Packs |
| --- | ---: | --- |
| `shopify-growth` | 5 | Shopify, Klaviyo, Meta Ads, Google Ads and Stripe |
| `shopify-subs` | 6 | Growth plus Recharge |
| `shopify-plus` | 11 | Subscriptions plus five previews (Gorgias, ShipBob, Loop Returns, Google Search Console and Postscript) |
| `shopify-dtc` | 16 | Shopify Plus with five more previews for Attentive, Yotpo, Okendo, Pinterest Ads, and Snapchat Ads |

Verify preview endpoints, authentication, pagination, and response fields against a live account before production use.

## Assess and prove a migration

All three commands below are read-only and print to stdout. `migrate --assess` reports pack matches and cutover steps. Use `--from airbyte` for an Airbyte export. `estimate-savings` estimates costs from monthly active rows. Replace `--mar 5000000` with `--manifest store-manifest.json` to measure local data.

```sh
archway-data migrate --assess --from fivetran --input connectors.json --format text
archway-data estimate-savings --mar 5000000 --format table
archway-data shadow-diff --preset shopify-fivetran --archway-db work/duckdb/shopify_raw.duckdb \
  --reference-db fivetran_export.duckdb --format markdown
```

`shadow-diff` compares keys and daily money totals per currency against a reference export. Add `--out-md cutover-cert.md` when you want to write the Markdown cutover certificate to a file. Its `coverage` object lists requested, compared and omitted tables and one-sided money columns. Any omission makes the verdict `incomplete` unless you pass `--allow-partial`, which reports a matching comparison as `ready_to_cutover_partial`. The five verdicts are `ready_to_cutover`, `ready_to_cutover_partial`, `mismatch`, `incomplete` and `unverified_empty`. Follow the [7-day runbook](https://github.com/Archway-AI/archway-data/blob/v0.5.0/docs/migrating-from-fivetran.md).

## Author a connector without Python

```sh
archway-data generate-source --list                                       # built-in packs
archway-data generate-source --provider stripe --output-dir sources/stripe --verify
archway-data generate-source --from-openapi inventory.yaml --output-dir sources/inventory --verify
archway-data new-source acme --template rest --output-dir sources         # generic REST skeleton
archway-data test-connector --spec sources/acme/source.rest.json --fixtures sources/acme/fixtures
```

- Edit `source.rest.json` (`archway.rest-source/1` or `/2`) for the base URL, auth env name, streams, pagination and incremental cursor.
- `test-connector` replays the fixtures twice against a temporary DuckDB. The second run must load nothing new.
- For `new-source`, merge `manifest-snippet.json` into the manifest `connectors` array.
- `--from-openapi` reads a local OpenAPI 3.0 or 3.1 file in JSON or YAML. Review skipped endpoints, keys and pagination before using the generated streams.
- In a v2 spec, set `write_disposition` to `scd2` to keep row history. Give each table a primary key. Filter on `_archway_is_current` to read current rows.
- Use `replace_by_parent` for complete child collections. Each refresh atomically replaces the children of the returned parents. An empty list clears that parent's children.
- `--template dlt` writes the legacy Python `dlt_source` kit. Use it only when the source has no REST or SQL path.

## Verify credentials and data

Check read-only scopes in the provider's admin console before probing. Run these commands from the project directory. Select each connector separately in a mixed bundle.

```sh
archway-data validate  --manifest store-manifest.json
archway-data doctor    --manifest store-manifest.json
archway-data connect   --manifest store-manifest.json --connector stripe --live-probe --require-readonly
archway-data connect   --manifest store-manifest.json --connector meta_ads --live-probe
archway-data reconcile --manifest store-manifest.json
archway-data reconcile --strict --manifest store-manifest.json
archway-data status    --manifest store-manifest.json
```

- `doctor` checks roots, disk, ledger, locks and whether credentials are present. It never prints their values.
- `--require-readonly` exits 2 when a connector fails its read-only audit.
  - For `rest_source`, the probe and every stream must use GET. Meta Ads has a GET account probe but submits insights jobs by POST. Use `connect --live-probe` without `--require-readonly` for that pack after verifying read-only scopes.
  - Native SQL sources (`sql_source`) run their own database-side read-only check instead of the HTTP-method rule.
  - Some legacy provider adapters do not support a read-only audit. For those, `--require-readonly` proves nothing, so check their credentials by hand.
- `reconcile` reports receipt `status` `ok`, `skipped`, `unverified` (empty checked tables, stale or malformed reference timestamp, or strict mode without financial verification), `mismatch` or `error`. Separately, its `verification_level` enum is `financially_verified`, `coverage_verified`, `internally_consistent` or `unverified`. CLI `reconcile` opens the ledger writable to record parity status and dispatches an alert webhook if `alert_webhook_url_env` is configured. It exits 0 for `ok` or `skipped`, 1 for `mismatch` or `failed`, 2 for `unverified` or `error`, and 3 for missing required `reconcile.reference_env` variables or a disabled destination. For the DuckDB Shopify provider-count check, an absent optional `SHOPIFY_ORDERS_COUNT` falls back to local checks and can return `ok` (exit 0), so always inspect `verification_level` to confirm independent coverage. The MCP `data_reconcile` tool runs the same checks read-only, writes nothing to the ledger, and sends no webhook.
- `financially_verified` requires independent, nonempty `period_currency_money_parity` and `identity_coverage_parity` checks per connector and fresh `reconcile.reference_metadata`. For a DuckDB reference file, bind its digest with `reference_sha256` or `reference_sha256_env`. A scalar count and sum caps the grade at `coverage_verified`.
- `reconcile --strict` exits 0 only at `financially_verified`. Below that grade it keeps `mismatch` (exit 1) and `error` (exit 2), turns `ok` or `skipped` into `unverified` (exit 2), and lists `financial_certification_gaps` for configured checks that miss the grade.

## Inspect data from the CLI

These commands are read-only and print JSON.

```sh
archway-data tables          --manifest store-manifest.json --format json
archway-data sql             --manifest store-manifest.json --connector shopify --query 'SELECT count(*) FROM src_shopify.orders' --format json
archway-data generations     --manifest store-manifest.json --connector shopify --format json
archway-data verify-contents --manifest store-manifest.json --json
```

- `sql` accepts one guarded `SELECT`. Add `--analytics` to query the transform output.
- `generations` lists the raw DuckDB generations the ledger recorded.
- `verify-contents` writes `archway.content-verification/1` with row digests, key checks, SCD2 history checks and exact `DECIMAL(38,6)` money totals. It prints no row values. Its `coverage` object checks the expected table inventory from the `rest_source` spec. A missing expected root or nested child table is an anomaly. Exit 0 is ok, 1 is anomalies and 2 is invalid input, a missing database or an active WAL.

## Receive Shopify events and publish views

- `archway-data webhook-serve --manifest store-manifest.json` listens on `127.0.0.1:4122`. Set `SHOPIFY_WEBHOOK_SECRET` in the environment. The receiver verifies Shopify signatures and processes `customers/redact` in the raw database. Handle downstream copies separately.
- `archway-data publish --live --apply-compat-views --manifest store-manifest.json --connector shopify` publishes raw data and enabled Fivetran views to PostgreSQL, BigQuery or Snowflake. Confirm the manifest destination before running it.

## Connect an agent over MCP

```sh
archway-data mcp install --client claude --manifest store-manifest.json           # dry run: prints the diff
archway-data mcp install --client claude --manifest store-manifest.json --write
archway-data mcp install --client cursor --manifest store-manifest.json --write
archway-data mcp install --client codex  --manifest store-manifest.json --write
archway-data mcp install --client claude --desktop --manifest store-manifest.json --write
```

- Target files are Claude Code `~/.claude.json`, Claude Desktop `claude_desktop_config.json`, Cursor `~/.cursor/mcp.json` and Codex `~/.codex/config.toml` (`[mcp_servers.archway-data]`).
- `mcp install` does not edit Antigravity. Add the JSON entry below through its raw MCP config view.
- `--write` backs up the old file to a timestamped `0600` `.bak` and preserves other servers. Rerunning it reports `unchanged`. It refuses symlinked paths.
- Use `--name` to register several stores under different names. Use `--config-path` to edit a specific file.
- Restart the client afterwards. The server starts with the client's environment, so credentials must be exported there.

For any other MCP client, register the server by hand.

```json
{"mcpServers": {"archway-data": {"command": "/abs/path/archway-data", "args": ["mcp", "--manifest", "/abs/path/store-manifest.json"]}}}
```

Add `--allow-scaffold-root /abs/path/to/project/drafts` to the args to let `data_scaffold_source` and `data_generate_from_openapi` write drafts. For `data_generate_from_openapi` with `output_dir`, the output path must stay inside both the manifest directory and the configured scaffold root.

## Query data safely

The server exposes 14 tools. Twelve are read-only. `data_scaffold_source` and `data_generate_from_openapi` write drafts only under `--allow-scaffold-root`. Start by inspecting, then query.

1. `data_describe_schema {"target": "shopify"}` lists schemas, tables, views, columns and row counts.
2. `data_query_analytics {"target": "shopify", "sql": "SELECT ..."}` runs one query.

Query targets are names, never paths.

| target | database |
| --- | --- |
| `store_snapshot` | store-wide snapshot |
| `<connector>` | analytics DB if a transform built one, otherwise the raw DB |
| `raw:<connector>` | raw DB: `src_<connector>.*` tables and `<connector>_fivetran.*` views |

- SQL must be a single `SELECT`. It may not touch files, the network, settings or table functions. The server rejects `COPY`, `ATTACH`, `read_csv`, DDL, DML and multiple statements before it opens the database.
- Results are capped by rows and bytes (`truncated: true`), and secret values are redacted. Money columns come back as exact decimal strings.
- `<connector>_fivetran` views follow Fivetran table and column names, so dbt packages such as `dbt_shopify` can run on them. Query `src_*` tables for every raw column.

```sql
SELECT date_trunc('day', created_at) AS day, sum(total_price) AS gross
FROM shopify_fivetran."order" GROUP BY 1 ORDER BY 1 DESC LIMIT 30
```

Other tools:

- `data_commerce_metrics {"start_date"?, "end_date"?, "currency"?, "granularity"?}` returns exact `DECIMAL(18,4)` Shopify sales, refunds, ad spend and MER per event date and currency (`archway.commerce-metrics/1`). Currencies are never summed together. When a Google Ads source is blended, `attributed_ad_revenue` and `blended_roas` include upstream `DOUBLE` `conversions_value` cast per row, and the response lists `google_ads.conversions_value` in `approximate_source_fields`.
- `data_shadow_diff {"archway_db", "reference_db", "preset"? | "tables"?, "archway_schema"?, "reference_schema"?, "allow_partial"?}` returns `archway.shadow-diff/1`. `allow_partial` reports a matching comparison with omissions as `ready_to_cutover_partial`. Provide `preset` (`"shopify_fivetran"`) or explicit `tables`; without `preset`, both `archway_schema` and `reference_schema` are required. Both database paths must be regular files inside `work_root`, with no symlinks and no outstanding WAL.
- `data_generate_from_openapi {"openapi_path", "output_dir"?}` previews a native REST pack from a local OpenAPI file relative to the manifest directory. It writes only with `output_dir`, which must be a relative path inside both the manifest directory and `--allow-scaffold-root`.
- `data_scaffold_source {"name", "template"?}` takes `rest` (the default), a pack name or `dlt`.
- `data_status`, `data_healthcheck`, `data_plan`, `data_validate_manifest`, `data_reconcile_summary`, `data_doctor`, `data_list_packs {"bundle"?}` and `data_reconcile {"connector"?, "strict"?}` cover status, health, planning and parity. With `"strict": true`, `data_reconcile` returns `ok` only at `financially_verified`, keeps `mismatch` and `error`, and otherwise returns `unverified`. Configured checks below the grade list `financial_certification_gaps`; a connector with no configured checks returns `unverified` without them.

Resources are `archway://schema/<target>`, `archway://erd-audit/<connector>` and `archway://freshness`. The [agents and ecosystem guide](https://github.com/Archway-AI/archway-data/blob/v0.5.0/docs/agent-and-ecosystem.md) lists every argument and the safety guarantees.

## Troubleshooting

- `database_missing`: the connector has not synced yet. Run `status`, then ask the operator to run `sync`.
- `database_unreadable` while a sync runs: DuckDB allows one writer. Retry after the sync finishes.
- `sql_rejected`: rewrite the query as a plain `SELECT` over tables or views.
- `missing_reference_env` from reconcile: export the manifest's `reconcile.reference_env` variables before starting the server.
