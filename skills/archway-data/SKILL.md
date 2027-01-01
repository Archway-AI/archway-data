---
name: archway-data
description: Use when working with the archway-data CLI or its MCP server. Covers loading REST, GraphQL or SQL sources into DuckDB, writing zero-Python connectors, running read-only live probes, doctor and reconcile, setting up the MCP server for Claude Code, Cursor or Codex, and querying raw src_* tables or *_fivetran views.
---

# archway-data

`archway-data` is a single Rust binary. It loads sources into local DuckDB files, tracks runs in a SQLite ledger and reconciles money to the cent. Every command prints JSON. Exit code 0 means ok. Nonzero codes are listed in `archway-data <cmd> --help`.

## Ground rules

- Use read-only provider credentials. Export them in the shell. Never put them in JSON, argv or git.
- Run `doctor` and `connect --live-probe --require-readonly` before the first `sync`.
- Agents should query through MCP or `data_query_analytics`. Do not open the DuckDB files with write access.
- Treat `sync`, `backfill` and `publish --live` as operator actions. Run them only when the user asks.

## Quickstart

```sh
archway-data demo                                        # offline synthetic store, no credentials
archway-data init --dir shop --bundle shopify-growth     # manifest plus 5 native REST packs
archway-data init --dir crm --pack hubspot --pack linear # or pick packs one by one
```

Bundles: `shopify-growth` and `shopify-subs` (adds `recharge`). `archway-data setup --dir shop` opens a loopback setup wizard (default `127.0.0.1:4120`) that walks through the same steps in the browser.

## Author a connector without Python

```sh
archway-data generate-source --list                                       # built-in packs
archway-data generate-source --provider stripe --output-dir sources/stripe --verify
archway-data new-source acme --template rest --output-dir sources         # generic REST skeleton
archway-data test-connector --spec sources/acme/source.rest.json --fixtures sources/acme/fixtures
```

- Edit `source.rest.json` (`archway.rest-source/1` or `/2`) for the base URL, auth env name, streams, pagination and incremental cursor.
- `test-connector` replays the fixtures twice against a temporary DuckDB. The second run must load nothing new.
- Merge `manifest-snippet.json` into the manifest `connectors` array.
- If `generate-source --help` lists `--from-openapi`, use it to draft streams from an OpenAPI document. Review the result, then run `test-connector`.
- `--template dlt` writes the legacy Python `dlt_source` kit. Use it only when the source has no REST or SQL path.

## Verify live, read-only

```sh
archway-data validate  --manifest store-manifest.json
archway-data doctor    --manifest store-manifest.json
archway-data connect   --manifest store-manifest.json --live-probe --require-readonly
archway-data reconcile --manifest store-manifest.json
archway-data status    --manifest store-manifest.json
```

- `doctor` checks roots, disk, ledger, locks and whether credentials are present. It never prints their values.
- `--require-readonly` exits 2 unless every audited probe proves read-only access. How it proves that depends on the connector:
  - Native REST and GraphQL sources (`rest_source`): the check is GET-only. A POST probe, the GraphQL default, is refused before anything is sent, so give a GraphQL source a dedicated GET `probe`. Read-only counts as proven only when the probe and every stream use GET, so a source whose streams are all POST still exits 2.
  - Native SQL sources (`sql_source`) run their own database-side read-only check instead of the HTTP-method rule.
  - Some legacy provider adapters do not support a read-only audit. For those, `--require-readonly` proves nothing, so check their credentials by hand.
- A passing probe proves the HTTP method, not the token's permissions. Also check the token's scopes on the provider side (read-only scopes or roles in the provider's admin console) before the first `sync`.
- `reconcile` reports `ok`, `skipped`, `mismatch` or `error` and records parity in the ledger. The MCP `data_reconcile` tool runs the same checks and writes nothing.

## Connect an agent over MCP

```sh
archway-data mcp install --client claude --manifest store-manifest.json           # dry run: prints the diff
archway-data mcp install --client claude --manifest store-manifest.json --write
archway-data mcp install --client cursor --manifest store-manifest.json --write
archway-data mcp install --client codex  --manifest store-manifest.json --write
archway-data mcp install --client claude --desktop --manifest store-manifest.json --write
```

- Target files: Claude Code `~/.claude.json`, Claude Desktop `claude_desktop_config.json`, Cursor `~/.cursor/mcp.json`, Codex `~/.codex/config.toml` (`[mcp_servers.archway-data]`).
- `--write` backs up the old file to a timestamped `0600` `.bak` and preserves other servers. Rerunning it reports `unchanged`. It refuses symlinked paths.
- Use `--name` to register several stores under different names. Use `--config-path` to edit a specific file.
- Restart the client afterwards. The server starts with the client's environment, so credentials must be exported there.

For any other MCP client, register the server by hand:

```json
{"mcpServers": {"archway-data": {"command": "/abs/path/archway-data", "args": ["mcp", "--manifest", "/abs/path/store-manifest.json"]}}}
```

Add `--allow-scaffold-root /abs/drafts` to the args to enable `data_scaffold_source`.

## Query data safely

Every MCP tool is read-only except `data_scaffold_source`. Start by inspecting, then query:

1. `data_describe_schema {"target": "shopify"}` lists schemas, tables, views, columns and row counts.
2. `data_query_analytics {"target": "shopify", "sql": "SELECT ..."}` runs one query.

Query targets are names, never paths:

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

Other tools: `data_status`, `data_healthcheck`, `data_plan`, `data_validate_manifest`, `data_reconcile_summary`, `data_doctor`, `data_list_packs {"bundle"?}`, `data_reconcile {"connector"?}`. `data_scaffold_source {"name", "template"?}` takes `rest` (the default), a pack name or `dlt`. Resources: `archway://schema/<target>`, `archway://erd-audit/<connector>` and `archway://freshness`.

## Troubleshooting

- `database_missing`: the connector has not synced yet. Run `status`, then ask the operator to run `sync`.
- `database_unreadable` while a sync runs: DuckDB allows one writer. Retry after the sync finishes.
- `sql_rejected`: rewrite the query as a plain `SELECT` over tables or views.
- `missing_reference_env` from reconcile: export the manifest's `reconcile.reference_env` variables before starting the server.
