# Configure and test a connector

Archway Data ships 31 native REST and GraphQL packs. Each runs in Rust and writes to DuckDB without Python. A pack defines the requests, pagination, and keys for one provider. Choose a pack for a supported API, `sql_source` for a database snapshot, or `dlt_source` for a Python connector you maintain.

## Connector certification matrix

Both `generate-source --list` and the MCP tool `data_list_packs` report a `certification` value for each pack. Offline tests load each pack's fixtures twice. The [typed pack tests](../crates/archway-data-rest/tests/erd_packs.rs) query every DuckDB compatibility view. The [raw pack tests](../crates/archway-data-rest/tests/packs.rs) check that repeated loads merge rows without duplicates.

| Verification | Certification | Packs | What the tests check |
| --- | --- | --- | --- |
| Upstream dbt in hosted CI (3) | `upstream_dbt_ci` | `shopify`, `stripe`, `klaviyo` | `fivetran/shopify` 1.12.0 (103 models, 104 tests), `fivetran/stripe` 1.12.0 (63 models, 48 tests), and `fivetran/klaviyo` 1.6.0 (18 models, 20 tests). |
| Offline commerce packs (3) | `offline_typed` | `meta_ads`, `google_ads`, `recharge` | Typed DuckDB tables and compatibility views after two fixture loads. |
| Other offline typed packs (10) | `offline_typed` | `ga4`, `shopify_bulk`, `braze`, `salesforce`, `zendesk`, `intercom`, `gong`, `jira`, `asana`, `notion` | Typed DuckDB tables and compatibility views after two fixture loads. |
| Offline raw packs (5) | `offline_raw` | `hubspot`, `github`, `linear`, `tiktok_ads`, `posthog` | Raw DuckDB tables under `archway.rest-source/1` after two fixture loads. |
| Shopify Plus previews (5) | `preview` | `gorgias`, `shipbob`, `loop_returns`, `google_search_console`, `postscript` | [Synthetic replays](../crates/archway-data-rest/tests/shopify_plus_packs.rs) check typed tables and views. Merchant account probes are pending. |
| Shopify DTC previews (5) | `preview` | `attentive`, `yotpo`, `okendo`, `pinterest_ads`, `snapchat_ads` | [Offline fixtures](../crates/archway-data-rest/tests/shopify_dtc.rs) check the schema only. The live APIs remain unverified. |

All 10 `preview` packs merge returned rows by primary key without incremental cursor filtering. The [Pinterest and Snapchat reports](fivetran-erd-packs.md#shopify-dtc-previews) keep prior days when a response omits them. `migrate --assess` skips chunked backfill recommendations for packs without an incremental root stream.

[Hosted CI](../.github/workflows/ci.yml) builds all three unmodified upstream packages against the demo views and [checks the model and test counts](../examples/dbt_upstream_shopify/check_results.py). Optional entities can be empty. See the [Shopify dbt setup](shopify-guide.md#run-the-upstream-shopify-dbt-package).

Each operator verifies live merchant credentials with [`connect --live-probe`](#verify-access).

## Native REST and GraphQL packs

| Sources | Pack names | What they load |
| --- | --- | --- |
| Shopify | `shopify`, `shopify_bulk` | The incremental pack loads 18 tables. The bulk pack exports historical orders and line items. |
| Payments and subscriptions | `stripe`, `recharge` | Stripe loads 15 tables, including invoice lines and balance transaction fees. Recharge loads 9 tables, including subscriptions and charge lines. |
| Marketing and attribution | `klaviyo`, `meta_ads`, `google_ads`, `ga4` | Klaviyo has 7 streams, Meta Ads has 6 streams, Google Ads loads 9 tables, and GA4 reads 4 reports. |
| Customer engagement and sales | `braze`, `salesforce`, `zendesk`, `intercom`, `gong`, `hubspot` | Campaigns, CRM records, support conversations, and sales calls. |
| Projects and development | `jira`, `asana`, `notion`, `github`, `linear` | Issues, tasks, pages, repositories, and projects. |
| Ads and product analytics | `tiktok_ads`, `posthog` | Ad reports, events, people, and cohorts. |
| Shopify Plus previews | `gorgias`, `shipbob`, `loop_returns`, `google_search_console`, `postscript` | Support tickets, fulfillment, returns, organic search performance, and SMS activity. |
| Shopify DTC previews | `attentive`, `yotpo`, `okendo`, `pinterest_ads`, `snapchat_ads` | Subscriber events, product reviews, questions, ads, and daily campaign reports. |

`archway-data generate-source --list` reports stream and entity counts for each pack. One stream can produce several tables. The 31 packs include 26 v2 ERD packs and 5 v1 raw packs. Each `archway.rest-source/2` pack includes an entity relationship diagram (ERD) audit and compatibility views. The `archway.rest-source/1` packs load raw tables. See the [REST spec](declarative-rest-sources.md) and [ERD pack reference](fivetran-erd-packs.md).

The [compatibility matrix](compatibility-matrix.md) ([JSON](compatibility-matrix.json)) lists every table and compatibility view for all 31 packs. It shows DuckDB column types from offline fixture replays, keys, delete behavior, and deviations from the Fivetran schema.

## Create a native project

Repeat `--pack` to select individual sources. With no selection, `init` uses `hubspot`. The default merchant ID is `demo`.

```sh
archway-data init --dir shop --merchant-id shop --pack shopify --pack stripe
cd shop
archway-data validate --manifest store-manifest.json
```

To select a bundle, use one of these commands in the parent directory.

```sh
archway-data init --dir growth --bundle shopify-growth
archway-data init --dir subscriptions --bundle shopify-subs
archway-data init --dir plus --bundle shopify-plus
archway-data init --dir dtc --bundle shopify-dtc
```

`shopify-growth` selects `shopify`, `klaviyo`, `meta_ads`, `google_ads`, and `stripe`. `shopify-subs` adds `recharge`. The 11-pack `shopify-plus` bundle adds the [five Plus previews](fivetran-erd-packs.md#shopify-plus-previews). The 16-pack `shopify-dtc` bundle includes all 11 plus the [five DTC previews](fivetran-erd-packs.md#shopify-dtc-previews). Each bundle enables Shopify reconciliation checks for order lines, gross sales, and net sales.

Each source has a spec at `sources/<name>/source.rest.json`. For ERD packs the same directory contains `compat_views.sql` and `erd-audit.json`.

Export the settings listed in `.env.example` to the process environment. The CLI reads the environment directly. Check tenant hosts, account IDs, and stream paths. For example, the GitHub pack needs `OWNER/REPO` in its repository paths. Use a credential with the minimum read permissions for each source. See the [quickstart](quickstart.md) for the first sync and the [Shopify guide](shopify-guide.md) for app scopes and historical orders.

## Generate and verify a REST pack

To inspect a provider before setting up an account, generate a pack and replay its fixtures. For an ERD pack the verification result includes row counts for physical tables and compatibility views.

```sh
archway-data generate-source --provider stripe --output-dir sources/stripe --verify
```

The generator writes `source.rest.json` and `fixtures/`. ERD packs also include the audit and view SQL. Use `--force` to replace generated files. For a native connector, `spec_path` points to its spec relative to the manifest. Use a regular JSON file up to 256 KiB. The loader rejects symlinks and parent traversal. Set `kind` to `rest_source` and `dataset_name` to the target schema, such as `src_stripe`.

Use `new-source --template` to give a pack a connector name of your choice. `--template rest` creates a generic HTTP example. The default template is `dlt`.

```sh
archway-data new-source sales --template hubspot --output-dir connectors
archway-data test-connector --spec connectors/sales/source.rest.json --fixtures connectors/sales/fixtures
```

To test a single GraphQL stream from the checkout, run these commands at the repository root.

```sh
archway-data validate --manifest fixtures/shopify-starter-manifest.example.json
archway-data test-connector --spec fixtures/sources/shopify.rest.json --fixtures fixtures/shopify
```

This [starter spec](../fixtures/sources/shopify.rest.json) has one `orders` stream. Fixture replay loads the same synthetic order twice into a temporary DuckDB file. The stream merges on `id`, so each run leaves one order. For the full Shopify pack, select `--pack shopify` when creating the project.

## Migrate a connector inventory

Choose the command for your export.

```sh
archway-data migrate --from fivetran --input sources.yml --output-dir ./project
archway-data migrate --from airbyte --input connections.json --output-dir ./project
```

Migration imports provider types. It creates fresh source settings and leaves every connector disabled. It selects a native pack or SQL spec when one exists. An unknown provider gets a REST stub. The report identifies stubs and integrations that need an external runtime. The labels `gorgias` and `google_search_console` select native REST packs. The separate label `search_console` keeps its Python package. Review `project/README.md`, set the variables in `project/.env.example`, and edit the generated account and stream settings before you enable a connector.

Add `--assess` to print a read-only readiness report instead of writing a project. It maps every enabled upstream table to the native pack's tables and compatibility views, as listed in the [compatibility matrix](compatibility-matrix.md). Each connector reports `supported_tables`, `unsupported_tables`, `history_mode_gaps` (Fivetran `HISTORY` tables and whether the `scd2_history` profile covers them), `deletion_semantics_gaps` (no view emits `_fivetran_deleted`), and a `table_status` entry per table. Airbyte exports are read from `configurations.streams`, `syncCatalog.streams` or `configured_catalog.streams`. A stream with `selected: false` is excluded, and a namespace qualifies the table name. `readiness` is `blocked_missing_tables` while any enabled table has no Archway equivalent or has a name that is not an identifier. `blocking_gaps` names each such table with its connection, for example `shopify:shopify.metafield` or `shopify_2:shopify.payout`. A name that is not an identifier gets a positional label such as `stripe:stripe.<unnamed:1>`, so its text is never echoed. A connector with no native pack reports `needs_custom_sources` first.

Each connector also reports an `inventory` status: `verified`, `verified_no_enabled_tables`, `missing`, `empty` or `malformed`. A missing, empty or malformed table inventory is never `ready`. The report then says `blocked_incomplete_inventory` and lists `inventory_gaps` such as `shopify:inventory_missing`. The report also needs at least one verified enabled table. The order of precedence is `needs_custom_sources`, `blocked_missing_tables`, `blocked_incomplete_inventory`, `needs_python_adapters`, then `ready`. History remedies follow each stream's capabilities. A raw `archway.rest-source/1` pack and a `replace_window` report stream never get `scd2` advice. An embedded child table inherits its parent stream's lifecycle.

```sh
archway-data migrate --from fivetran --input connectors.json --assess
```

## Verify access

From the project directory, check the manifest, schedule, and local configuration for the connector. The example uses the `shopify` connector in the growth bundle.

```sh
archway-data doctor --manifest store-manifest.json
archway-data plan --manifest store-manifest.json --connector shopify
archway-data connect --manifest store-manifest.json --connector shopify --live-probe
```

`doctor` runs locally. `connect --live-probe` contacts the provider, or runs a probe for a custom Python source. For native REST, `--require-readonly` accepts read-only evidence at the HTTP method level when the probe and all streams use GET. It refuses a POST probe before transmission, including an Admin GraphQL read. Check read scopes in your provider account for those queries. For native SQL, the probe checks database permissions.

For `meta_ads`, the probe reads the configured ad account with GET. It requests only `id`, `name`, `account_status`, and `currency`. Run `connect --live-probe` and check read-only scopes in Meta. The `insights` stream submits a job with POST, so `--require-readonly` exits with code 2 even when the account probe succeeds.

For `google_search_console`, the probe lists sites with `GET /webmasters/v3/sites` after OAuth refresh. It never runs the Search Analytics report. A successful probe with `--require-readonly` still returns `readonly_scope_violation` and exit code 2 because the sync uses POST. Use a credential with the [read-only Search Console scope](https://developers.google.com/webmaster-tools/v1/searchanalytics/query#authorization) and run `connect --live-probe` without the strict flag to test access.

## Backfill a native REST source

A `rest_source` connector can set the manifest's `backfill` block (`enabled`, `start_date`, optional `end_date`, `chunk_days`, `order`). `archway-data backfill` and the daemon then load the root streams that have an `incremental` cursor, with their child streams, one UTC date window at a time.

- Windows are half-open: `[start 00:00:00Z, end + 1 day 00:00:00Z)`. The executor sends the upper bound where the API supports one and drops records outside the window.
- The window filters only root streams. Each child stream loads the complete child history of every selected parent. A child stream with its own `incremental` spec is refused before any request, because a child updated outside its parent's window would be skipped.
- Backfill accepts only `merge` and `insert_only` streams, so a retried or bisected chunk is idempotent. Opaque string cursors are refused.
- A window that hits `max_pages`, `max_records`, or `max_parents` is split in half, and each half retries with a fresh budget. `max_pages` is enforced per parent: each parent's pagination starts over and stops after `max_pages` pages, so a child stream can read more than `max_pages` pages in total across its parents. `max_records` is one budget per stream and window, shared by every parent. `max_parents` counts the distinct parents the child visits. When a parent stream truncates, its child fan-out is skipped for that window, because the narrower halves reload it.
- A single day that still hits a cap is bisected into half-open UTC sub-day intervals: 12 hours, 6, 3, 1, then 15 minutes and 1 minute. Completed intervals are recorded in the ledger and are not repeated after a restart. An interval of one minute that still truncates fails the chunk as `chunk_truncated` and stops the run. Raise that stream's cap in the source spec and rerun `backfill`.
- Chunks never move the live incremental cursor. Each chunk keeps its highest cursor in a held `backfill:<stream>` row. The cursor is promoted only when completed chunks cover every calendar day from `start_date` through the window end with no gap and no chunk left pending, running, or failed. If a shortened range leaves a completed chunk past a missing day, the run fails with `backfill_coverage_gap` and names the missing days. Widen the range to load them. The daemon finishes a promotion that was interrupted after the last chunk.

### Staging and promotion

A backfill never writes the production raw DuckDB file while it runs. Each chunk, or each sub-day interval of a bisected day, loads into a scratch copy and is committed into a durable staging database, `<stem>.backfill.duckdb`, only if it loaded cleanly. `<stem>.backfill.json` binds the staging database to the production file and WAL it was seeded from, the source spec digest and the account. `<stem>` is the raw database's file name without `.duckdb`.

- Production is replaced once, by the run that finishes the whole planned range with no failed chunk, no pending chunk, gap-free coverage and promoted cursors. A bounded run (`--max-chunks`, or the daemon's per-tick limit) promotes production too when its final permitted chunk finishes the full range with zero failed chunks and complete coverage. A bounded run that leaves chunks pending, and a yielded, gapped or failed run, leaves production unchanged.
- Before the rename, the run writes `<stem>.promote-intent.json` and syncs it to disk. After the rename it records the new raw generation in the ledger and removes the intent. A later `sync`, `backfill` or `publish` that finds an intent whose digest matches production records that generation first. An intent that production does not match is dropped. An intent that cannot be parsed strictly stays on disk and fails the run.
- If production changes while a backfill is staged, the stale staging database is discarded and the chunks only it held return to `pending`. A changed spec or account also invalidates completed chunks.
- A rerun continues from the staging database. Completed chunks are not fetched again.

### Scheduled syncs while a backfill runs

While a backfill-enabled `rest_source` has pending backfill work, a scheduled `sync` without `--force` and every daemon tick skip that connector's live sync. The result reports `"status":"skipped","reason":"backfill_in_progress"`. Backfill work is pending when the backfill was never seeded (an untouched project), when any chunk is `pending`, `running` or `failed`, or when a staged backfill (`<stem>.backfill.json`) awaits promotion. So on a fresh project the daemon runs the backfill from its first tick, instead of loading the whole history in one oversized live sync first. A range whose `start_date` falls after its effective end (`end_date`, else the end date the first open-ended backfill run persisted, else today) never defers live syncs: every backfill run refuses it with `backfill_start_after_end`, so no staged or outstanding work behind it could ever drain.

The daemon loads one backfill chunk per tick by default. The manifest's `backfill.max_chunks_per_tick` overrides that limit. Deferring keeps a live sync from invalidating the staging database. After the last chunk promotes production and the held cursors, the live incremental sync resumes from the promoted cursor when it is next due. Promotion does not force an immediate tick: a scheduled sync that is not yet due reports `"reason":"not_due"`. Each daemon tick summary lists every skipped connector with its reason under `skipped`.

`sync --force` runs immediately. Warning: during a staged backfill, a forced sync replaces production, which breaks the staging token's binding. The next backfill run discards the staging database and returns every chunk that only staging held to `pending`, so that progress is loaded again.

#### Unreadable staging token

If `<stem>.backfill.json` exists but cannot be read, scheduled syncs skip the connector with `"reason":"backfill_staging_unreadable"` and an `action` hint, instead of deferring as `backfill_in_progress`. The token may have lost its read permission, changed owner, become a symlink or non-regular file, or grown over 1 MiB. Every backfill run fails with `cannot read the backfill staging token` and keeps staging untouched. A malformed token is different: the next backfill run discards it by itself and returns its chunks to `pending`.

To recover:

1. Inspect the token and the staging database beside the raw DuckDB file: `ls -l <raw_dir>/<stem>.backfill.json <raw_dir>/<stem>.backfill.duckdb`. `<raw_dir>` is the connector's raw DuckDB directory under `work_root`.
2. If it is a regular file owned by the account that runs `archway-data`, restore its permissions with `chmod 600 <raw_dir>/<stem>.backfill.json`. The next `backfill` or daemon tick resumes from the staging database without refetching completed chunks.
3. If you cannot restore its permissions, or the token is a symlink, a non-regular file or larger than 1 MiB, it cannot be trusted. Stop the daemon and move only `<stem>.backfill.json` out of the raw directory. Never delete or move `<stem>.backfill.duckdb` alongside it: a staging database without its token makes the next `backfill` run return every staged-only chunk to `pending` before it discards that database, so no staged-only completion survives. Removing both files instead would let the ledger keep completions whose rows existed only in staging.

`sync --force` is not a recovery for an unreadable token: a same-account forced sync leaves the token in place, so scheduled syncs and backfill runs stay blocked until you fix or move aside the token.

### Resume a fan-out

A `rest_source` sync extracts into a private copy of the raw database, `<stem>.resume.duckdb`, and replaces the production file only when the load is complete and accepted. A child stream (one with `parent_stream`) whose `write_disposition` is `merge` or `insert_only`, and that sets no `replace_window`, keeps a durable worklist of parents and commits every 250 completed parents. `replace_by_parent` children are `merge` streams, so they qualify: each parent's delete and insert commit together with its worklist entry. Child streams with `append`, `replace` or `scd2`, and report streams with a `replace_window`, load in one transaction and restart from the beginning. An interrupted or failed run of a worklist child continues with the unfinished parents and converges to the result of an uninterrupted run. A resumed run does not advance cursors. The copy is kept while it holds fan-out progress and the production generation, spec and account are unchanged. Otherwise it is discarded.

The Shopify pack's `replace_by_parent` streams leave `max_parents` unset, so they visit every parent. The limit accepts 1 through 1,000,000 when you set it. `max_pages` accepts the same range. `max_pages` bounds each parent's pagination in one sync, not the stream's total across parents. `max_records` caps the stream's rows across all parents.

### Truncated syncs and previews

A regular `sync` that hits a page, record, or parent cap is `incomplete`. It exits 1, skips transforms and publishing, keeps `last_sync_ok_utc` and leaves the previous complete raw database in place. Raise the limit and run `sync` again, or run `backfill`. An incomplete sync counts as a failure for scheduling, so its next due time moves out by the failure backoff (1 minute after the first failure, doubling up to 1 hour). An immediate ordinary `sync` retry may therefore report `"reason":"not_due"`. Run `sync --manifest <path> --force`, or wait for the backoff to expire.

To look at a partial load, run `archway-data sync --manifest <path> --allow-truncated`. Each native connector loads a copy of its raw database under `<work_root>/preview/<connector>/`, or under `<dir>/<connector>/` with `archway-data sync --manifest <path> --allow-truncated --preview-dir <dir>`, and reports `preview`. A preview never touches the production database, freshness, failure counts, the ledger's run history or publish targets. It writes receipts under `<preview root>/receipts`. The command refuses a preview directory that resolves onto a raw DuckDB directory or onto the production `receipt_dir`. The daemon never sets `--allow-truncated`.

## Verify a legacy erasure key

Before the salted erasure registry, `customers/redact` stored each erased customer as `_archway_erasure_log` receipts. Each receipt is a keyed HMAC-SHA256 of the customer ID under `SHOPIFY_WEBHOOK_SECRET`. A REST sync of a database that holds such receipts fails closed until you verify the original secret. Run the command below with the secret in the environment. The command never reads the secret from an argument.

```sh
export SHOPIFY_WEBHOOK_SECRET=...   # the secret the legacy webhook used
archway-data erasure verify-legacy-key --manifest store-manifest.json \
  --connector shopify --customer-id 1234567890
```

Pass `--secret-env NAME` to read a different environment variable. `--customer-id` must name a customer that the legacy webhook erased. The command takes the connector lock and the raw database's exclusive writer lock. It checks that the secret reproduces that customer's legacy receipt, then records a key verifier (`legacy_key_check`, an HMAC of a fixed label that holds no personal data). When a verifier is already recorded, the command writes nothing, but it still succeeds only if the secret matches the verifier and reproduces the named customer's receipt. The command writes the verifier into a private staged copy, checkpoints it, and installs it like a sync promotion. It writes `<stem>.promote-intent.json`, renames the copy over the raw database, and records the new raw generation. If production was a complete-sync verified generation, the new generation stays verified, so a standalone `publish` works without `--allow-unverified-generation`. An unverified database never becomes verified. After a crash between the rename and the ledger write, the next `verify-legacy-key`, `sync`, `backfill` or `publish` records the installed generation from the intent. It prints the line below and prints neither the secret nor the customer ID.

```json
{"command":"erasure verify-legacy-key","status":"ok","connector":"shopify","verified":true}
```

A secret that does not reproduce the receipt exits 1 with an error JSON on stderr and leaves the database byte-for-byte unchanged. After verification, a REST sync with `SHOPIFY_WEBHOOK_SECRET` set migrates the legacy receipts into the salted registry and keeps the erased customer scrubbed.

## Configure a SQL snapshot

Use `sql_source` to read PostgreSQL, MySQL, or MariaDB without Python. In the [SQL source spec](sql-sources.md), set `dsn_env` to a credential variable name and list the tables to read. The CLI requires `require_readonly`. PostgreSQL uses `COPY` and MySQL streams rows over its native protocol. Scheduled sync runs snapshots. Use source cursors for incremental loads where the spec supports them. `sql_source` does not accept the manifest's chunked backfill settings. Native `rest_source` connectors do, as described in [Backfill a native REST source](#backfill-a-native-rest-source).

This connector loads a snapshot and publishes its `orders` table to local Parquet files.

```json
{
  "name": "sales",
  "kind": "sql_source",
  "spec_path": "sources/sales.sql.json",
  "dataset_name": "src_sales",
  "database_filename": "sales_raw.duckdb",
  "schedule": {"interval_seconds": 900},
  "schema_drift_policy": "freeze",
  "publish_targets": [{
    "name": "archive",
    "destination": {"kind": "parquet_lake", "base_uri": "file:///srv/warehouse"},
    "write_mode": "replace",
    "tables": ["orders"],
    "required": true
  }]
}
```

## Run a PostgreSQL CDC cycle

Set up logical WAL, a publication, and a replication role as described in the [PostgreSQL logical replication guide](sql-sources.md#postgresql-logical-replication). Save the replication spec as `orders.cdc.json` and export the variable named by `dsn_env`. Run one consumer per slot.

```sh
archway-data cdc --spec orders.cdc.json --duckdb orders.duckdb --dataset src_orders \
  --snapshot-mode auto --max-transactions 250 --idle-timeout-ms 5000
```

`cdc` locks the DuckDB file for one cycle and consumes PostgreSQL `pgoutput` messages. It commits each source transaction and its log sequence number together before acknowledging progress. The receipt includes the last committed position. `auto` takes a snapshot when there is no local checkpoint. Use `always` to rebuild the snapshot or `never` with an existing slot and prepared tables. Set `--max-wal-lag-bytes` to bound the gap between the publisher and the consumer. A stopped consumer leaves WAL on the publisher.

## Coordinate workers and check fleet health

`sync`, `backfill`, and `daemon` lock each connector at `state_root/locks/<connector>.lock`. Other connectors can run in parallel. Use a SQLite lease to coordinate local daemon instances or a PostgreSQL lease to coordinate across hosts.

```sh
archway-data daemon --manifest store-manifest.json --lease-owner worker-1 --lease-ttl-seconds 300
```

For PostgreSQL leases, set `ledger_dsn_env` in the manifest to the name of the environment variable holding the PostgreSQL DSN. TLS verifies the server certificate and hostname. Use `sslrootcert` in the DSN query to select a trusted PEM file. Each daemon needs a distinct owner ID. With PostgreSQL the default combines the hostname and process ID. Without `ledger_dsn_env`, `--lease-owner` enables SQLite leases.

The daemon renews a lease every third of its lifetime and releases it after the job. The default lifetime is 300 seconds. A contended lease skips the job. Lease checks protect the recorded sync result and backfill progress. If ownership expires after a destination write, a new worker can replay that write. Use stable primary keys with a supported merge mode for replay. An append can duplicate rows.

Supply one manifest per merchant to check fleet health.

```sh
archway-data fleet --manifest first/store-manifest.json --manifest second/store-manifest.json \
  --max-failures 3 --max-lag-seconds 3600
```

Use distinct merchant IDs. Exit 0 means every tenant is healthy, exit 1 means at least one misses a health check, and exit 2 means invalid input.

## Write a custom Python source

A `dlt_source` connector runs a Python module or script you supply. Set `venv_python` on the connector or `default_venv_python` on the manifest to an interpreter with its dependencies. Use `required_env` to list the names of credential variables. The warm worker pool reuses interpreters across jobs. Its `idle_ttl_seconds`, `prewarm_on_start`, and `replenish_on_recycle` settings live under `worker_pool`. The daemon exposes reuse and cold spawn counts on `/metrics`.

```sh
archway-data new-source orders_feed --template dlt --output-dir "$PWD/sources"
cd sources/orders_feed
python3 -I -B -m unittest discover -s . -p 'test_*.py'
```

Replace the synthetic row in `source.py`, preserve a stable merge key, and extend `test_source.py` with offline fixtures. Add `manifest-snippet.json` to the manifest's `connectors` array as an object. Review the entrypoint, schedule, and credential names. Script entrypoints need an absolute path to a regular Python file. A module entrypoint names an installed Python module. The generated probe checks credential presence. Implement a provider permission check before relying on `readonly_verified`. A one-shot script writes its result atomically to a `0600` file with schema `archway.worker-result/1`. Keep diagnostics and credentials out of that file.

For an operator-supplied integration, the manifest accepts `archway_package`. Install the corresponding runtime in the configured interpreter. The [provider bindings](../crates/archway-data-manifest/src/providers.rs) list the accepted provider names and incremental fields.

## Publish after sync

Keep DuckDB as the ingestion destination. Add one or more `publish_targets` to send tables to a warehouse or lakehouse. Each target needs a unique name and accepts `replace` or `append`. Use `tables` to limit the export. A native connector publishes raw tables from `dataset_name`, or tables from `main` after its configured transform succeeds.

Set `live` to `true` on a network target to enable remote writes. Set `required` to `true` to fail the connector if that target fails. Each target commits independently. Check `auto_publish.results` in the receipt before retrying an append. The raw DuckDB file survives a publish failure.

The ledger records row growth and file size separately from the source's row count. The first observed schema becomes the baseline. With `schema_drift_policy` set to `evolve` (the default) or `warn`, the runtime records changes in `schema_drift` and accepts the new baseline. With `freeze`, the runtime records `schema_drift_frozen` and stops transforms and publishing. The raw load remains available for inspection.

## Publish to a remote destination

For a manual publish, select a destination in a separate manifest and point `--source-db` at the existing local file. This example uses the `sales` connector from the SQL snapshot above with the default `work/duckdb` project layout.

```sh
archway-data publish --manifest publish-manifest.json --connector sales \
  --source-db work/duckdb/sales_raw.duckdb --live --publish-id sales-snapshot-01
```

To develop another destination, run `archway-data new-destination warehouse --output-dir plugins`. The command creates a configuration example, a manifest snippet, and a checklist in `plugins/warehouse/`. Register the backend before using its snippet.

A `rest_source` connector publishes only its last complete raw generation. The ledger records each generation's digest, account and spec digest when a complete sync, promoted backfill or verified webhook writes it. Before publishing, `publish` reconciles a pending promote intent, checks the recorded generation against the connector's current account and spec, refuses a raw database with a WAL sidecar, and copies the file under a shared lock into a private snapshot. It publishes that snapshot only if its digest matches the recorded generation. This applies to the raw file, to any `--source-db` and to the connector's analytics path. A missing ledger or an unrecorded database fails closed. Pass `--allow-unverified-generation` to publish a database that differs from the recorded generation. Transform outputs of other connector kinds are not checked.

A successful publish prints an `archway.destination-publish/1` receipt. If the remote commit outcome is uncertain, inspect the destination journal and reuse the same ID and input when retrying. Recovery depends on the destination and write mode. See [destination settings and recovery](destinations.md) for PostgreSQL, BigQuery, ClickHouse, Snowflake, Iceberg, the Archway Parquet snapshot catalog (`ducklake`), and Parquet Lake.
