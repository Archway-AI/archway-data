# Configure and test a connector

Use native connectors to load DuckDB without Python.

- For REST or GraphQL, use `rest_source`. Start with a built-in pack using
  `init` or use `generate-source` for a pack based on a published
  [Fivetran entity relationship diagram](fivetran-erd-packs.md). Each
  generated pack includes optional Fivetran-compatible views.
- For PostgreSQL, MySQL, or MariaDB snapshots, use `sql_source`. For
  PostgreSQL change data capture (CDC), run [`cdc`](#run-a-postgresql-cdc-cycle).

## Try the Shopify starter offline

Run these commands from the repository root. They need no credentials.

```sh
archway-data validate --manifest fixtures/shopify-starter-manifest.example.json
archway-data test-connector --spec fixtures/sources/shopify.rest.json --fixtures fixtures/shopify
```

The first command validates the manifest and the GraphQL spec. The second
loads a synthetic order twice into a temporary DuckDB database. The
`orders` stream merges on `id`, so both runs should report one row.

For live use, copy the [manifest](../fixtures/shopify-starter-manifest.example.json)
and its [source spec](../fixtures/sources/shopify.rest.json) together. Keep
the relative `sources/` path. Replace the entire `.invalid` origin with
your shop's HTTPS origin and supply `SHOPIFY_ACCESS_TOKEN` through the
environment. Use read-only access to orders. The starter pages through orders on each
run, up to the [stream limit](declarative-rest-sources.md#stream-limits-and-recovery).
It stores data under `~/archway-shopify/`.

## Create a native project

```sh
archway-data init --dir shop --merchant-id shop --pack hubspot
cd shop
archway-data validate --manifest store-manifest.json
archway-data doctor --manifest store-manifest.json
```

The default merchant is `demo` and the default pack is `hubspot`. Repeat `--pack`
to select any combination of the 21 packs shown by `generate-source --list`.
To select a bundle, use `--bundle` in place of `--pack`.

```sh
archway-data init --dir growth --bundle shopify-growth
archway-data init --dir subscriptions --bundle shopify-subs
```

Both bundles include Shopify, Klaviyo, Meta Ads, Google Ads and Stripe.
The subscriptions bundle also includes Recharge. Each source has its own
`sources/<name>/source.rest.json`. Review the compatibility views and ERD
audit in the same directory for v2 packs.

Edit the placeholders in
[the REST specs](declarative-rest-sources.md). Provide the variables listed in
`.env.example` through your process environment. The CLI does not load that file.
Run `doctor` again. It exits 0 for success or warnings, 1 for failed checks
and 2 for an invalid manifest.

Use Connector Studio to exercise a template without contacting the provider.

```sh
archway-data new-source sales --template hubspot --output-dir connectors
archway-data test-connector --spec connectors/sales/source.rest.json --fixtures connectors/sales/fixtures
archway-data new-destination warehouse --output-dir plugins
```

Use `--template rest` for a generic source. The default is `dlt`.
The destination scaffold gives you a checklist, a config and a manifest snippet.
Register the backend before using the snippet.

For native sources, `spec_path` resolves relative to the manifest. Use regular
JSON files up to 256 KiB without symlinks or parent traversal. Both `rest_source`
(alias `rest_api`) and `sql_source` run without `venv_python`. Use source cursors
for incremental reads. Native sources do not accept chunked backfills.

## Generate and verify a REST pack

```sh
archway-data generate-source --list
archway-data generate-source --provider stripe --output-dir sources/stripe --verify
```

The list shows stream, entity and improvement counts for all registered providers.
Generation writes `source.rest.json` and `fixtures/`. The 16 ERD packs also
include `erd-audit.json` and `compat_views.sql`. Use `--force` to replace files. The optional offline verification
reports row counts for the generated tables and compatibility views.

To use the generated pack, set `spec_path` to the generated
`sources/stripe/source.rest.json` and `dataset_name` to `src_stripe` in a
`rest_source` connector. Review its environment variable names and replace
any account placeholders before a live run.

## Migrate a connector inventory

Choose one command for your export.

```sh
archway-data migrate --from fivetran --input sources.yml --output-dir migrated
archway-data migrate --from airbyte --input connections.json --output-dir migrated
```

Migration reads provider names and generates fresh settings. It leaves the
connectors disabled. Review `migrated/README.md` and supply the variables in
`migrated/.env.example`. Lines marked `# optional` can stay unset. Check the
source specs and account settings before enabling connectors in the manifest.
Native REST and SQL connectors run in Rust. The report lists providers that
need an external runtime or a custom `dlt_source`.

## Check the offline demo totals

`archway-data demo` runs four parity checks against the synced tables.
It compares the orders to the distinct order IDs on lines, the line total to
the order subtotal plus discounts, and the subtotal less refunds to the
current subtotal. The fourth check compares Meta Ads spend to a monthly
control total.

Shopify subtotals already include discounts. Net sales subtract refunds
once. Average order value divides net sales by the number of orders.
Blended ROAS divides the two ad platforms' attributed revenue by total ad
spend. Blended MER uses net sales over the same spend.

## Configure a SQL snapshot

This v2 connector uses the [SQL spec](sql-sources.md) for PostgreSQL `COPY`
or MySQL and MariaDB snapshots. Set `dsn_env` in that spec and keep
`require_readonly` enabled. Both live probes and extraction check session
settings and grants. Scheduled sync runs snapshots. Use the separate
`cdc` command below to consume PostgreSQL changes.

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

Save the [logical replication spec](sql-sources.md#postgresql-logical-replication)
as `orders.cdc.json`. Set the environment variable named by `dsn_env`.
Run one consumer per replication slot.

```sh
archway-data cdc --spec orders.cdc.json --duckdb orders.duckdb --dataset src_orders \
  --snapshot-mode auto --max-transactions 250 --idle-timeout-ms 5000
```

The command locks the DuckDB file for one cycle and prints a receipt.
Flags override the spec for that cycle. `auto` takes a snapshot when there is
no local checkpoint. Use `always` to rebuild the snapshot or `never` to resume
with existing tables and a slot. Set `--max-wal-lag-bytes` to limit WAL lag.

## Coordinate workers and check fleet health

`sync`, `backfill` and `daemon` lock each connector at
`state_root/locks/<connector>.lock`. A busy lock fails that connector
immediately. Other connectors can run in parallel.

```sh
archway-data daemon --manifest store-manifest.json --lease-owner worker-1 --lease-ttl-seconds 300
archway-data fleet --manifest first/store-manifest.json --manifest second/store-manifest.json \
  --max-failures 3 --max-lag-seconds 3600
```

To coordinate daemons across hosts, set `ledger_dsn_env` to the name of an
environment variable containing the PostgreSQL control-plane DSN. Startup
fails with exit 2 if the daemon cannot open the store. Use `sslrootcert`
in the DSN query to select a trusted PEM bundle. The file must be a regular
file without symlinks. TLS verifies the certificate chain and hostname.

Use a unique `--lease-owner` for each daemon instance. The PostgreSQL lease
owner defaults to `<hostname>-<pid>`. If the daemon loses the reply to an
acquire request, recovery requires both the same owner and the original
request's nonce.

Without `ledger_dsn_env`, passing `--lease-owner` enables SQLite
leases. The lifetime must be positive and defaults to 300 seconds. The daemon
renews every third of that interval and releases the lease after each job.
It logs `lease_contended` and skips busy leases without counting a failure.

The daemon checks the lease before it records a sync result or marks a
backfill chunk complete. If the lease expires after the destination write,
another worker can replay the chunk. For multi-worker backfills, use stable
primary keys and the `merge` or `insert_only` write disposition where supported.
With `append`, a replay can duplicate rows.

Use a distinct merchant ID per fleet manifest. The command exits 0 when
all tenants are healthy, 1 for degraded or unhealthy tenants and 2 for
invalid input. Fractional lag limits round up to whole seconds.

## Custom Python & external packages

Use `dlt_source` for a Python module or script you maintain. Set
`venv_python` on the connector or `default_venv_python` on the manifest
to an interpreter with the required dependencies. In `required_env`,
list credential variable names only. Supply their values through the
process environment.

The Python pool uses the schedule to set its idle lifetime. Use the top-level
`worker_pool` settings `idle_ttl_seconds`, `prewarm_on_start` and
`replenish_on_recycle` to override pool behavior. The daemon exposes reuse
and cold spawn counts on `/metrics`.

### Scaffold a custom Python source

With the [CLI built](../CONTRIBUTING.md) and on your path, run these
commands in a disposable directory.

```sh
archway-data new-source orders_feed --template dlt --output-dir "$PWD/sources"
cd sources/orders_feed
python3 -I -B -m unittest discover -s . -p 'test_*.py'
```

The scaffold refuses an existing directory unless you pass `--force`.
It creates three files.

1. Replace the synthetic row in `source.py` with a bounded read in
   `fetch_records`. Preserve a stable primary key for merge loads. Keep
   `dlt` imports lazy so the probe and offline tests can run independently.
2. Extend `test_source.py`. Mock the HTTP client, fix the dates, and supply
   two pages with a repeated ID. Check page boundaries, an empty response,
   and repeat execution. Test missing credentials and a failed probe.
   Confirm the worker result is atomic, has mode `0600`, and conforms to
   `archway.worker-result/1`. Never use real rows or credentials.
3. Add the object in `manifest-snippet.json` to the `connectors` array of
   an `archway.sync-manifest/2` document. Set the account and consumer IDs,
   review the schedule and lookback, and check the absolute entrypoint
   path after moving the script. The snippet alone is incomplete.

For a packaged Python module, use entrypoint mode `module` with its installed
module name. Script mode requires an absolute, non-symlink Python file.
Keep the argument template in sync with the parser, including the result
path. Write diagnostics without credentials and reserve the result file
for the structured outcome.

### Use an external package

The optional `archway_package` integration requires an external Python
runtime package. Archway Data does not bundle it or publish it on PyPI.
As the operator, you must supply and install that runtime in the configured
Python environment. The two multi-connector manifests in `fixtures/` exercise
these bindings in tests. They require local Python environments to validate
outside those tests.

Use the exact provider spelling below. Each adapter validates its own
incremental fields and builds the worker arguments. The last column describes
the live check, which can be narrower than the data a sync reads.

| Provider | Source | Live check |
| --- | --- | --- |
| `shopify` | Shopify Admin | Inspect granted access scopes for write access |
| `klaviyo` | Klaviyo | Request account metrics |
| `meta_ads` | Meta ad account | Read account ID, status, and currency |
| `stripe` | Stripe | Request one balance transaction |
| `google_ads` | Google Ads | Check OAuth refresh |
| `postgres` | PostgreSQL replica | Connect over TLS, enforce read-only session settings, check recovery mode, role write grants, and per-table SELECT/write privileges |
| `recharge` | Recharge | Request one customer |
| `gorgias` | Gorgias | Request one ticket |
| `okendo` | Okendo | Read store reviews, with public access only when enabled |
| `search_console` | Google Search Console | List sites |
| `bigquery_export` | BigQuery export dataset | List tables in the configured project and dataset |
| `judgeme` | Judge.me | Request shop reviews |
| `richpanel` | Richpanel | Request one ticket |

Check [provider bindings](../crates/archway-data-manifest/src/providers.rs)
for allowed fields and [probe implementations](../crates/archway-data-ops/src/probes.rs)
for credential requirements. Keep each account's pipeline, dataset, and
database names distinct. Validate before scheduling a backfill.

## Verify access

From the manifest directory, run the local checks first. Replace
`orders_feed` with the connector's name, which can differ from its provider.

```sh
archway-data validate --manifest store-manifest.json
archway-data plan --manifest store-manifest.json --connector orders_feed
archway-data connect --manifest store-manifest.json --connector orders_feed
```

Only run a live check against an authorized account. It can contact the
provider or execute the configured probe script.

```sh
archway-data connect --manifest store-manifest.json --connector orders_feed \
  --live-probe --require-readonly
```

`--require-readonly` requires `--live-probe`. For packaged Shopify and
Postgres connectors and custom `dlt_source` jobs, a successful probe must report
`readonly_verified: true`. A failed probe or missing proof on these paths
returns exit 2. Missing credentials return exit 3. The other providers
test access only. Review their grants separately even when the command
exits zero.

For REST, a GET probe and GET-only streams prove read-only use at the HTTP method level.
Strict mode refuses POST probes, including the Shopify starter's GraphQL query,
before sending them. Use HTTPS. Only enable
`ARCHWAY_ALLOW_LOOPBACK_HTTP=1` for a local test server.

The generated Python `--probe` checks credential presence and returns
`readonly_verified: false`. Replace it with a metadata check that can
establish the absence of write grants. Print a JSON object with boolean
`ok` and `readonly_verified` fields and exit zero on success. With empty
`probe_args`, the runtime uses the manifest's `readonly_asserted` value.
That is an operator assertion. Keep it false when access is unknown.

## Publish after sync

Keep the primary destination as DuckDB. Add one or more uniquely named
`publish_targets` as shown above. Each target needs a destination and
`write_mode` of `replace` or `append`. Omit `tables` for all user tables.
Auto-publish reads raw tables from `dataset_name` or transformed tables
from `main`. If a configured transform cannot run, it skips publishing.

Set `live: true` on each remote target you want to enable.
Set `required: true` to fail the connector if that target fails.
Both flags default to false. Each target commits independently. Check
`auto_publish.results` in the receipt before retrying an append.
The raw DuckDB survives a publish failure.

The ledger records net row growth and file size separately from the source's
reported row count. The first observed schema becomes the baseline.
`schema_drift_policy` defaults to `evolve`. Both `evolve` and `warn` accept
changes and record them in `schema_drift`. With `freeze`, a change fails the
run with `schema_drift_frozen` and leaves the accepted baseline unchanged.
Transforms and automatic publishing stop before they can propagate the change.
The raw load remains available for inspection.

## Publish to a remote destination

For a separate, manual publish, select the destination in a publish manifest. `sync`,
`backfill` and `daemon` load only into local DuckDB, so the ingesting
connector sets `destination.kind: "duckdb"`. A manifest whose connector names
a Postgres, BigQuery or REST Iceberg destination is rejected by `sync` with
exit 3 (`destination_not_yet_enabled`).

To publish, write a publish manifest whose connector targets the remote
destination and run `archway-data publish --live`, with `--source-db` pointing
at the DuckDB file the ingesting connector already produced. Without `--live`,
remote destinations stop at preflight and exit 3.

| Destination | Credential variable holds | Notes |
| --- | --- | --- |
| `clickhouse` | `password_env` and optional `username_env` | Set `endpoint_url` and `database`. |
| `snowflake` | `user_env` and exactly one of `private_key_pem_env` or `oauth_token_env` | Set `account`, `warehouse`, `database` and `schema`. |
| `parquet_lake` | S3 or R2 key pair, or GCS service account | Use `file://`, `s3://`, `r2://` or `gs://` in `base_uri`. Local files need no credentials. |
| `ducklake` | PostgreSQL DSN in `catalog_dsn_env` | Keep `data_path` on shared local storage. |
| `postgres` | A `postgres://` DSN in `dsn_env` | TLS with certificate and hostname checks. Plaintext (`sslmode=disable`) only to loopback. Tables land in `{schema_prefix}_{connector}`. |
| `bigquery` | A Google credential JSON document in `credential_env` | Service account, authorized user, workload identity federation, or impersonated service account. The dataset is the connector name. |
| `iceberg` (`https://` catalog, `s3://` or `gs://` warehouse) | A JSON document in `credential_env` | Keys: `catalog_token`, `catalog_warehouse`, `s3_access_key_id`, `s3_secret_access_key`, `s3_session_token`, `s3_region`, `s3_endpoint`, `s3_addressing` (`path` or `virtual`), `gcs_token`, `gcs_endpoint`. Unknown keys are refused. |

A remote Iceberg document for Cloudflare R2 looks like this (placeholders
only):

```json
{"catalog_token": "<catalog bearer token>",
 "s3_access_key_id": "<access key id>", "s3_secret_access_key": "<secret>",
 "s3_region": "auto", "s3_endpoint": "https://<account>.r2.cloudflarestorage.com",
 "s3_addressing": "path"}
```

Publish with an idempotency key so a retry never appends twice:

```sh
archway-data publish --manifest store-manifest.json --connector orders_feed \
  --live --publish-id orders-2026-12-29
```

Exit 0 prints an `archway.destination-publish/1` receipt. Exit 1 with
`destination_commit_uncertain` means the commit may have landed: rerun with
the same `--publish-id`, which the destination's journal (Postgres journal
table, BigQuery job history, or the remote Iceberg journal in
`state_root/publish-journals/`) turns into a replay. Exit 2 is a malformed
credential document, an insecure endpoint or unsupported input. Exit 3 is a
missing credential or a destination with no transport, such as a
REST catalog over a local warehouse. See [destination settings](destinations.md).
