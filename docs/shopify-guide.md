# Sync a Shopify store and reconcile sales

Use `shopify` for recurring syncs. It reads the Shopify Admin GraphQL API at `/admin/api/2026-10/graphql.json` and writes 20 typed tables to DuckDB. Use `shopify_bulk` for a first export of more than 10,000 orders. For installation and project setup, see the [quickstart](quickstart.md).

## Authorize the Shopify app

Set `SHOPIFY_SHOP_DOMAIN` to the store's `myshopify.com` hostname. Run
`archway-data connect --manifest shop/store-manifest.json --live-probe` before the first sync.
The probe requests `GET /admin/oauth/access_scopes.json` and compares the granted handles with the Shopify `2026-10` access contract of each configured stream.
A stream can accept any one of several scopes. If `missing_shopify_scopes` appears, inspect `probe.missing_capabilities`. Each entry names the `stream`, the scopes in `required_any_of` (any one is enough), and any `admin_permission`. `probe.missing_scopes` lists the first scope of each gap for older tooling. It is empty whenever every stream has at least one granted scope. `probe.satisfied_alternatives` shows which alternative scope granted a stream.
Update the app grants and retry the probe.

| Streams | Required access (any one scope) | Admin permission |
| --- | --- | --- |
| Orders, lines, shipping, transactions, refunds, sales agreements, and their children | `read_orders` | |
| Bulk orders or order history older than 60 days | `read_all_orders` in addition to `read_orders` | |
| Customers | `read_customers` | |
| Products, variants, collections | `read_products` | |
| Inventory items and levels | `read_inventory` | |
| Locations (`name`, `address`) | `read_locations` or `read_markets_home` | |
| Abandoned checkouts | `read_orders` | `manage_abandoned_checkouts` |

Shopify has no `read_checkouts` scope for `abandonedCheckouts`. For `locations`, Shopify `2026-10` answers: "Required access: read_locations access scope or read_markets_home access scope."

`access_scopes.json` cannot show staff permissions or field-level grants. When the scopes are satisfied and the source enables `abandoned_checkouts` or `locations`, the native `shopify` probe sends one fixed, read-only GraphQL query per root to `/admin/api/2026-10/graphql.json`: `abandonedCheckouts(first: 1) { nodes { id } }` and `locations(first: 1) { nodes { legacyResourceId name } }`. It never sends a mutation. `probe.capability_checks` records each result. If every GraphQL error carries `extensions.code` `ACCESS_DENIED`, the check records `access_denied` and the probe fails closed with `shopify_capability_denied`. Grant the admin permission, for example "Manage abandoned checkouts", and retry. Any other failure fails closed with `shopify_capability_probe_failed`: throttling (`graphql_throttled`), other or mixed GraphQL errors such as `INTERNAL_SERVER_ERROR` or a schema error (`graphql_error`), an HTTP error status (`http_status`), a malformed reply, a transport failure, or a timeout. The probe reads error codes only against a fixed allowlist and never copies a GraphQL error message into its report.

The initial orders cursor defaults to 1970. Request approval for `read_all_orders` before loading this history.
If you need only recent orders, set the orders stream's `incremental.initial_value` to a recent UTC timestamp and check any configured backfill start date.
See [Shopify access scopes](https://shopify.dev/docs/api/usage/access-scopes).
A successful probe checks access. It cannot establish how many orders exist.

For an app and store in the same Shopify organization, use the OAuth2 client credentials grant. The connector posts `grant_type=client_credentials` with `SHOPIFY_CLIENT_ID` and `SHOPIFY_CLIENT_SECRET` to `/admin/oauth/access_token` on the shop domain. It sends the resulting token in `X-Shopify-Access-Token`. [Shopify client credentials grant](https://shopify.dev/docs/apps/build/authentication-authorization/access-tokens/client-credentials-grant)

The incremental `shopify` pack defaults to `SHOPIFY_ACCESS_TOKEN` for existing custom apps. To use client credentials with `shopify`, replace the `auth` object in `shop/sources/shopify/source.rest.json` with the configuration used by `shopify_bulk`.

```json
{
  "type": "oauth2_client_credentials",
  "token_url": "https://{{var.shop_domain}}/admin/oauth/access_token",
  "client_id_env": "SHOPIFY_CLIENT_ID",
  "client_secret_env": "SHOPIFY_CLIENT_SECRET",
  "token_header": "X-Shopify-Access-Token",
  "token_prefix": ""
}
```

In `shop/store-manifest.json`, replace `SHOPIFY_ACCESS_TOKEN` in the Shopify connector's `required_env` list with `SHOPIFY_CLIENT_ID` and `SHOPIFY_CLIENT_SECRET`. Keep `SHOPIFY_SHOP_DOMAIN` in the list. Export all three variables before the first live probe. Keep their values out of the source and manifest.

The pack omits `abandonedCheckoutUrl`. This URL lets a buyer resume checkout. Shopify requires access to all four protected customer fields to return it. The other streams can still read personal data, including names and email addresses. Grant access for the fields your app needs and restrict access to the raw database. [Shopify abandoned checkout fields](https://shopify.dev/docs/api/admin-graphql/2026-10/objects/AbandonedCheckout)

## Keep order queries within the cost budget

The pack fetches ten orders per page and filters on `updated_at` with a ten-minute lookback. Fetching every order, line, and refund in the same query would multiply the cost of nested selections. The pack tests each generated query against a 900-point budget. Shopify assigns the actual cost. [Query cost test](../crates/archway-data-rest/tests/shopify_pack.rs) and [Shopify pack verification](https://github.com/Archway-AI/archway-data/pull/17)

The pack pages through order lines and shipping lines independently, 50 at a time per order. It requests refunds separately for each order. Each refund has separate cursors for returned items, adjustments, and refunded shipping lines, with 100 rows per page. After the last page, each refreshed refund replaces its three child collections. An empty collection clears old rows. Other refunds retain their children.

Each child stream visits every parent and can fetch up to 10,000 pages per parent in each sync (`max_pages` is enforced per parent), so it can read more than 10,000 pages in total across parents. A `max_records` limit, when set, is shared by all parents. It keeps a durable worklist, so an interrupted sync resumes with the unfinished parents. When a child reports truncation, the executor restores the saved cursor of its ancestors. The next sync can revisit those orders. A repeat run with the same oversized window can hit the same limit.

## Backfill more than 10,000 orders

1. Run `archway-data init --dir history --pack shopify_bulk`. Export the three client credential variables. Record the UTC start time.
2. Run `archway-data connect --manifest history/store-manifest.json --live-probe`. Confirm both order scopes.
3. Run `archway-data sync --manifest history/store-manifest.json`. The pack submits `bulkOperationRunQuery` and polls `node(id: $id)`. Check the receipt for truncation or errors before using the export.
4. Set the incremental project's orders cursor to the recorded start time or earlier. Sync `shopify` to pick up changes during the export.
5. Combine the two databases in your reporting model. Prefer the incremental version of each overlapping order and its refreshed children. Merge orders by `id`, order children by `(order_id, id)`, and refund children by `(refund_id, id)`.

The [NDJSON reader](../crates/archway-data-rest/src/job/ndjson.rs) spools the bounded download to a temporary file. It resolves `__parentId` after reading all records. Children may arrive first or interleave across orders. Ambiguous parents, missing parents, and cycles fail the job.

The built-in Shopify Bulk poll query requests and requires both `objectCount` and `rootObjectCount`. Built-in and custom Shopify Bulk polls fail if a requested count is missing, null, or disagrees with the downloaded JSONL. Before applying a root limit, the reader compares `objectCount` with all nonblank records and `rootObjectCount` with all root records. A null download URL requires an explicit zero `objectCount` and no conflicting root count. These counts verify delivery of the export. They cannot detect orders the app lacks permission to read.

The bulk database contains typed `orders`, `order_line_items`, `order_shipping_lines`, `transactions`, `refunds`, `order_line_refunds`, `order_adjustments`, and `refund_shipping_lines` tables under `src_shopify_bulk`. Inline transactions and refunds belong to the order record. Shopify [restricts connections inside lists](https://community.shopify.dev/t/can-i-perform-bulk-operation-query-to-refund-line-items/27907). The job therefore pages through the three refund collections with the authenticated [refund query](https://shopify.dev/docs/api/admin-graphql/2026-10/queries/refund). Allow at least one extra request per refund. Those requests are separate from the download counts. The bulk sync installs the order and order line compatibility views. Use the generated `compat_views.sql` for all bulk views.

## Report sales by event date

Set the dbt variable `store_timezone` to the store's IANA timezone, for example
`dbt build --vars '{"store_timezone":"America/New_York"}'`. The default is UTC.
Use the same variable when compiling the native DAG. The [commerce example](../examples/dbt_commerce_smoke/README.md)
uses shop money and excludes test orders and their refunds.

* `fct_shopify_financial_events` records a sale on the order's processing date and a return on the refund's processing date. Each uses its own creation timestamp if the processing timestamp is missing. The `event_basis` column states where each event's date and amount come from: `provider_sales_agreement`, `estimated_legacy`, or `provider_refund` for refunds.
* `mart_shopify_orders` shows the lifetime balance per order, including edits and returns.
* `fct_daily_commerce` groups events by date and currency. The example's ad spend and other marketing metrics are USD only.

### Immutable sales agreements

The `shopify` pack syncs `order_sales_agreements` (one row per Shopify [SalesAgreement](https://shopify.dev/docs/api/admin-graphql/2026-10/interfaces/SalesAgreement): `id`, `order_id`, `happened_at`, `reason`, `sales_has_next_page`) and its child `order_sales` (`id`, `agreement_id`, `action_type`, `line_type`, `quantity`, `line_item_id`, `currency_code`, `total_amount`, `total_discount_before_taxes`, `total_discount_after_taxes`, `total_tax_amount`). Shopify never edits or deletes an agreement, so both tables merge on the agreement and sale IDs.

To stay within the 900-point query budget, the first request for each agreement reads up to 89 of its sales. Agreements page by cursor. When `pageInfo.hasNextPage` is true, the executor pages `SalesAgreement.sales` by agreement ID and cursor until the collection is complete, then writes the agreement and its `order_sales` rows. A failed page, a repeated cursor, a duplicate sale ID, or an exhausted page budget fails the sync closed. The model fails if a stored agreement has `sales_has_next_page = true`, has no `order_sales` rows (`incomplete sales agreement: missing order_sales children`), or has a sale with a NULL `total_amount` or `total_tax_amount` (`incomplete sales agreement: NULL order_sales amount`) or `line_type`. Because an agreement replaces the estimate for its order, an incomplete agreement fails the build instead of reporting $0.

The model looks up each table on its own beside the orders source with `adapter.get_relation`. Orders that have agreements report their sale (`ORDER`) and each edit (`ORDER_EDIT`) on the agreement's immutable `happened_at`, with `event_basis = 'provider_sales_agreement'`. An unrelated tag or note change that advances `orders.updated_at` never moves a settled period. Refund and return agreements are skipped, because refund events already come from each refund's processing date. An agreement reason the model does not recognize fails the build. Orders with no agreement rows, and databases without the tables or with empty tables, such as older projects and the offline demo, keep the estimate below with `event_basis = 'estimated_legacy'`. If `order_sales_agreements` has rows but the `order_sales` table is missing, every agreement fails the build with `incomplete sales agreement: missing order_sales children` instead of falling back to the estimate.

Sales amounts map as follows: product sales split into gross sales and `total_discount_before_taxes` discounts on an `ORDER` agreement, and into `order_edit_adjustment` on an `ORDER_EDIT` agreement. Gift card sales go to `gift_card_sales`, shipping to `shipping`, and other line types to `other_adjustments`. All amounts exclude `total_tax_amount`, which goes to `taxes`.

### Legacy estimate without agreements

When an order edit adds a line item, Shopify includes the added units in `quantity`, so `quantity == currentQuantity` on the new line. Without agreements, the model books those units once on the original sale date, with no separate `order_edit` event. Raising the quantity on an existing line item follows the same `quantity` semantics. Sync `order_sales_agreements` to report additions and other edits on their actual `happenedAt` dates.

Shopify excludes refunded and removed units from [currentQuantity](https://shopify.dev/docs/api/admin-graphql/latest/objects/LineItem#field-LineItem.fields.currentQuantity). The staging model calculates `edited_quantity_delta` as `current_quantity - quantity`. If `currentQuantity` falls below `quantity` by more than the refunded units, the model records the remaining removal as a separate `order_edit` event. It uses `order.updated_at` as an estimate of the edit date. Later updates can move that date.

The model prices the edit at the original unit price and prorates line discounts and taxes by quantity. The signed `order_edit_adjustment` changes net sales. Total sales also include the tax change. Gift card edits change `gift_card_sales` separately.

A USD 100 sale on January 31 and a USD 40 return on February 2 produce January net sales of USD 100 and February net sales of USD -40. The order's lifetime balance is USD 60. Group monthly results by currency.

```sql
SELECT event_month, currency, sum(net_sales) AS net_sales, sum(total_sales) AS total_sales
FROM fct_daily_commerce
GROUP BY event_month, currency
ORDER BY event_month, currency;
```

Gross merchandise sales exclude gift cards. The model subtracts allocated discounts and merchandise returns. For tax-inclusive prices it removes embedded tax once. Shipping refunds and tax refunds affect total sales separately. A refund without a breakdown affects the refund total only.

Shopify exposes [OrderAdjustment.reason](https://shopify.dev/docs/api/admin-graphql/2026-10/objects/OrderAdjustment). The raw table preserves this nullable value. The compatibility view derives `kind` from exact codes. The model adds signed `refund_discrepancy` and `other_adjustments` to total sales. They leave merchandise net sales unchanged. For example, a standalone discrepancy of -5.00 reduces total sales by 5.00.

The model uses the dedicated shipping refund lines and accepts explicit `shipping_refund`, `tax_refund`, `restocking_fee`, and `return_fee` codes in imported data. A retained fee has a negative signed refund amount. Check the signs on imports before combining them with Shopify data.

## Check extraction and reconcile sales

A new Shopify project includes three checks. Each receipt lists the category and the source of the reference. The two `internal_consistency` checks compare line totals and the remaining order subtotal on Shopify's original subtotal basis. The net check includes signed fee adjustments from the fully paginated `order_adjustments` table. Only a refund without any `order_adjustments` rows falls back to the embedded first-100 refund snapshot. If the `src_shopify.order_adjustments` table does not exist at all, as in a database synced before that stream existed, each money check's `fallback_if_table_missing` (`schema`, `table`, `duckdb_sql`) runs a snapshot-only query instead. The engine checks `information_schema.tables` first and never falls back when the primary query fails for any other reason. The fallback query passes the same read-only SQL guard. A fallback snapshot with more than 100 adjustments triggers an error.

The `extraction_completeness` check requires every order to have lines. Matching local counts cannot detect an order missing from both tables. To supply an independent reference, run this read-only [ordersCount query](https://shopify.dev/docs/api/admin-graphql/2026-10/queries/ordersCount) against the same store and snapshot.

The generated check counts the entire local orders table. If that table contains one window, use the same window and filters for `SHOPIFY_ORDERS_COUNT`. If several syncs have merged into the table, count distinct orders across the full coverage of the table. A count for the latest window alone can give a false mismatch. To check only one window, restrict both the local query and the Shopify query to that window.

```graphql
query OrderCoverage {
  ordersCount(query: "status:any", limit: null) { count precision }
}
```

Use only an exact count. Refresh it for each run. Enter the count in setup or supply it for a single command, replacing `24` with your result.

```sh
SHOPIFY_ORDERS_COUNT=24 archway-data reconcile --manifest shop/store-manifest.json
```

The generated manifest declares `"reference_env": ["SHOPIFY_ORDERS_COUNT"]`. The count supplements the local check. If only one of two expected orders arrived, the status is `mismatch`. Without an independent count, zero orders and zero lines produce `unverified_empty` and an overall `unverified` status. Both outcomes exit nonzero. A successful local check on a nonempty store still has `reference: local`. For `independent_parity` on money, configure a separate DuckDB reference database or BigQuery and compare the same periods and currencies.

### Verification level

Each reconcile receipt carries a `verification_level` that states what its passing checks prove.

| `verification_level` | Requires |
| --- | --- |
| `financially_verified` | Every check `ok`, and every participating connector has an independent `period_currency_money_parity` check and an independent `identity_coverage_parity` check, both nonempty, against a reference whose `reference_metadata` is fresh and, for a separate DuckDB reference file, carries a `reference_sha256` digest that matches the file |
| `coverage_verified` | Every check `ok`, and every participating connector has an independent `row_count_parity` (`SHOPIFY_ORDERS_COUNT`, a separate DuckDB reference file, BigQuery, or a runner) or an independent `identity_coverage_parity` |
| `internally_consistent` | Every check `ok`, but at least one connector has no independent count or identity check |
| `unverified` | Any other status, such as `mismatch`, `unverified`, `error`, or `skipped` |

There are exactly these four levels. Each connector is graded on its own checks, and the receipt carries the weakest connector's level, so one connector's evidence never vouches for another connector. A scalar `money_parity` sum and a scalar count cannot see swapped accounting periods, swapped currencies, or substituted order IDs with the same count and total. Such a manifest reaches `coverage_verified` at most.

Below `financially_verified` the receipt lists `financial_certification_gaps`. The values are `checks_not_ok`, `missing_period_currency_parity`, `missing_identity_coverage_parity`, `missing_reference_provenance`, `stale_reference_provenance`, `missing_reference_digest_binding`, `reference_digest_mismatch`, and `reconciliation_disabled`. A certified receipt omits the field.

A DuckDB "reference" that is the raw database file itself is never independent.

### Certify money by period, currency, and identity

Add both certification checks and describe the reference. Each check runs its `duckdb_sql` against the raw database and its `reference_sql` against the independent reference.

```json
"reconcile": {
  "enabled": true,
  "reference_kind": "duckdb",
  "reference_env": ["SHOPIFY_REFERENCE_DB"],
  "reference_metadata": {
    "reference_id": "fivetran-shopify-export",
    "scope": "example shop, all orders through the export cutoff",
    "collected_at_env": "SHOPIFY_REFERENCE_COLLECTED_AT",
    "reference_sha256_env": "SHOPIFY_REFERENCE_SHA256",
    "max_age_seconds": 86400
  },
  "checks": [
    {"name": "orders_by_month_currency", "connector": "shopify",
     "kind": "period_currency_money_parity",
     "duckdb_sql": "SELECT strftime(created_at::DATE, '%Y-%m') AS period_key, currency, sum(total_price) AS amount FROM src_shopify.orders GROUP BY 1, 2",
     "reference_sql": "SELECT strftime(created_at::DATE, '%Y-%m') AS period_key, currency, sum(total_price) AS amount FROM shopify.\"order\" GROUP BY 1, 2"},
    {"name": "order_ids", "connector": "shopify", "kind": "identity_coverage_parity",
     "duckdb_sql": "SELECT id FROM src_shopify.orders",
     "reference_sql": "SELECT id FROM shopify.\"order\""}
  ]
}
```

A `period_currency_money_parity` query returns exactly three columns, a period key (text, date, or integer), a currency (text), and an amount. The check compares every `(period_key, currency)` bucket with exact decimal arithmetic and the check's optional `tolerance` per bucket. A `tolerance` is an exact decimal, written as a JSON number or a decimal string such as `"0.01"`. It never rounds through floating point, so `0.099999999999999999` rejects a delta of `0.10`. A value that needs more than 28 decimal places is refused. A bucket on only one side is a `mismatch` at any tolerance. A NULL period, currency, or amount, or a repeated bucket, is an `error` with a `reason` such as `null_currency` or `duplicate_bucket`. The check reports `buckets` with bucket counts, the mismatched and one-sided bucket counts, and `max_abs_delta`. It never reports a bucket key.

An `identity_coverage_parity` query returns one column of entity IDs (text or integer). The check requires the two ID sets to be equal. A NULL or repeated ID is an `error`. It reports `identities` with `local_id_count`, `reference_id_count`, `local_only_count`, and `reference_only_count`. It never reports an ID. Integer IDs match their decimal text, so a numeric Fivetran `id` matches the same digits stored as text. Select the numeric part of a GraphQL ID on the side that stores `gid://` values.

For both kinds, empty results on both sides are `unverified_empty`, even against an independent reference.

`reference_metadata` names the reference (`reference_id`) and what it covers (`scope`). Give exactly one of `collected_at_utc`, an RFC 3339 UTC time in the manifest, or `collected_at_env`, the name of a variable that holds it at run time. `max_age_seconds` ranges from 1 to 604800 and defaults to 86400. The receipt records `reference_provenance` with the ID, scope, and `freshness`. Without `reference_metadata`, an independent reference proves at most `coverage_verified`. A stale or malformed collection time fails closed like a stale order count. Each independent check shows `stale_reference`, the receipt status is `unverified` with reason `stale_reference`, and the gaps include `stale_reference_provenance`.

A collection time alone does not say which file was read. To certify against a separate DuckDB reference file, bind its bytes with at most one of `reference_sha256`, 64 lowercase hex digits in the manifest, or `reference_sha256_env`, the name of a variable that holds them at run time. Only `reference_kind: "duckdb"` accepts a digest. Before any check opens the file, reconcile refuses a symlink or an active `.wal` and hashes the file through one descriptor. After the last check it requires the same device, inode, size, modification time, and SHA-256. Without a digest, a full fresh proof stops at `coverage_verified` with the gap `missing_reference_digest_binding`. A malformed, unset, or different digest, or a file that changed or could not be pinned, fails closed: each DuckDB reference check shows `stale_reference` with reason `reference_digest_mismatch`, the receipt is `unverified` with reason `stale_reference`, and the gaps include `reference_digest_mismatch`. An older export swapped in with a fresh `collected_at_utc` therefore never certifies. A verified receipt records the digest as `reference_provenance.reference_sha256`. A BigQuery reference or a caller-supplied runner reads no local file and needs no digest.

### Require financial verification

```sh
SHOPIFY_REFERENCE_DB=/private/reference.duckdb \
SHOPIFY_REFERENCE_COLLECTED_AT=2026-03-05T09:00:00Z \
SHOPIFY_REFERENCE_SHA256="$(shasum -a 256 /private/reference.duckdb | cut -d' ' -f1)" \
  archway-data reconcile --manifest shop/store-manifest.json --strict
```

With `--strict`, a receipt is `ok` and the command exits 0 only at `financially_verified`. A weaker passing result becomes `unverified` with reason `financial_verification_required`, the ledger records `unverified`, and the command exits 2. A disabled reconcile (`"enabled": false`) is `unverified` with reason `financial_verification_required`, `verification_level` `unverified`, and the gap `reconciliation_disabled`. It records `unverified` for every enabled connector, replacing any earlier `ok`, and exits 2. A `mismatch` still exits 1. The MCP `data_reconcile` tool accepts `"strict": true` with the same rule and the same receipt. It stays read-only, writes nothing to the ledger, and sends no webhook. Library callers use `run_reconcile_strict`. `run_reconcile` and `reconcile` without `--strict` are unchanged.

### Reference freshness

An `ordersCount` is a snapshot. Record when you collected it:

```sh
SHOPIFY_ORDERS_COUNT=24 SHOPIFY_ORDERS_COUNT_COLLECTED_AT=2026-03-05T09:00:00Z \
  archway-data reconcile --manifest shop/store-manifest.json
```

`SHOPIFY_ORDERS_COUNT_COLLECTED_AT` must be RFC 3339 in UTC and no more than a minute ahead of the clock. `SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS` sets the allowed age, from 1 to 604800 seconds. The default is 86400. A variable that is set but empty or only whitespace is malformed, never treated as omitted. When the collection time is supplied, the receipt records `reference_freshness` with the `source`, `status` (`fresh`, `stale` or `malformed`), normalized `collected_at_utc`, `max_age_seconds` and `age_seconds`. Rejected values are never echoed. A stale or malformed reference fails closed. The provider count check shows `stale_reference`, the receipt status is `unverified` with reason `stale_reference`, and the level is `unverified`.

The demo writes its USD query to `archway-demo/sources/shopify/sales.sql`. Run it against `archway-demo/work/duckdb/shopify_raw.duckdb`. Northwind Goods has $1,844.00 in gross sales, $43.00 in discounts, and $162.00 in merchandise returns. Net sales are $1,639.00.

## Choose the transform engine

`archway-data transform` runs compiled dbt `table` and `view` models directly in DuckDB. The [commerce comparison](../examples/dbt_commerce_smoke/check_parity.py) covers `stg_shopify_orders`, `stg_shopify_order_lines`, `stg_shopify_refunds`, `fct_shopify_financial_events`, and `mart_shopify_orders`. For each model, `EXCEPT ALL` returned zero rows in both directions between dbt and Rust.

The native engine does not run incremental materializations. The upstream `dbt_shopify` package includes two incremental models, `shopify__orders` and `shopify__order_lines`. Run the full package with `dbt-duckdb` directly against `shopify_fivetran`.

## Run the upstream Shopify dbt package

A successful `shopify` sync installs the `shopify_fivetran` views over `src_shopify`. For example, `shopify_fivetran.order_line` exposes the numeric portion of the GraphQL line ID. `shopify_fivetran.discount_allocation` expands the allocations on each line. The raw table retains the original GraphQL ID.

The [CI requirements](../examples/dbt_commerce_smoke/requirements.txt) pin `dbt-core` 1.11.17, `dbt-duckdb` 1.11.1, and DuckDB 2.0.1. Archway's [REST loader](../crates/archway-data-rest/src/loader.rs) writes DuckDB storage format `v1.4.0`. DuckDB 1.4.5 also read the resulting files. Pin the tested package in your project's `packages.yml`.

```yaml
packages:
  - package: fivetran/shopify
    version: 1.12.0
```

For a repeatable build, stop writers and copy the checkpointed `shop/work/duckdb/shopify_raw.duckdb` to a reporting file. Point your DuckDB profile at that copy. Set these variables in `dbt_project.yml` to read the REST schema exposed by the views.

```yaml
vars:
  shopify_schema: shopify_fivetran
  shopify_api: rest
```

Install the package and build it from the directory that contains `profiles.yml`.

```sh
dbt deps --profiles-dir .
dbt build --profiles-dir .
```

[PR #22](https://github.com/Archway-AI/archway-data/pull/22) added the upstream dbt builds to [hosted CI](../.github/workflows/ci.yml). The [Shopify build check](../examples/dbt_upstream_shopify/check_results.py) requires 103 successful models and 104 passing data tests from the unmodified package.

Some staging models can be empty when the source omits an optional table. The [`shopify_fivetran.order_line_refund` view](../crates/archway-data-rest/src/erd_generator/shopify.rs) converts `restock_type` to lowercase for the upstream refund model.

## Keep erased customers erased

`customers/redact` webhooks record each erased customer in a salted registry inside the raw DuckDB file. REST syncs and backfills drop those customers and scrub personal data on orders, refunds, fulfillments and abandoned checkouts before insert, so a replay does not bring them back. A database that holds receipts from an earlier version (`_archway_erasure_log`, a keyed HMAC-SHA256 of the customer ID under the webhook secret) makes REST syncs fail closed. Run [`archway-data erasure verify-legacy-key`](connectors.md#verify-a-legacy-erasure-key) with the original `SHOPIFY_WEBHOOK_SECRET`. Then a sync with that secret set migrates the receipts into the registry.

## Combine shop sales and marketing spend

`shopify-growth` adds Klaviyo, Meta Ads, Google Ads, and Stripe to Shopify. `shopify-subs` also includes Recharge. The 11-pack `shopify-plus` bundle adds five previews. The 16-pack `shopify-dtc` bundle adds [five more previews](fivetran-erd-packs.md#shopify-dtc-previews), including Pinterest Ads and Snapchat Ads.

To include GA4 in a new subscription project, pass all seven pack names to `init`.

```sh
archway-data init --dir commerce --pack shopify --pack klaviyo --pack meta_ads \
  --pack google_ads --pack ga4 --pack stripe --pack recharge
```

| Pack | Use in the shop report |
| --- | --- |
| `klaviyo` | Use revision `2026-10-15` for campaign, flow, and event data. |
| `meta_ads` | Use `v27.0` daily insights for spend and attributed purchases. |
| `google_ads` | Use `v24` campaign statistics for cost in micros and conversion value. |
| `ga4` | Use `v1beta` property reports for sessions, traffic acquisition, and ecommerce items. |
| `stripe` | Trace charges, refunds, payouts, and fees to payment activity. |
| `recharge` | Use API version `2021-11` for subscriptions, recurring charges, and orders. |

To reproduce the two blended metrics, run `archway-data demo` and start a fresh DuckDB session from the `archway-demo` directory. The three demo databases cover the same 30 days in USD. This query uses the demo's current order subtotals. It sums Meta spend before expanding purchase actions so multiple actions never multiply an ad's spend.

```sql
ATTACH 'work/duckdb/shopify_raw.duckdb' AS shop (READ_ONLY);
ATTACH 'work/duckdb/meta_ads_raw.duckdb' AS meta (READ_ONLY);
ATTACH 'work/duckdb/google_ads_raw.duckdb' AS google (READ_ONLY);

WITH sales AS (
    SELECT sum(current_subtotal_price) AS net_sales
    FROM shop.src_shopify.orders
    WHERE currency = 'USD'
), meta_totals AS (
    SELECT sum(spend) AS spend, (
        SELECT coalesce(sum(CAST(a.value->>'value' AS DECIMAL(18,2))), 0)
        FROM meta.src_meta_ads.insights AS i, json_each(i.action_values) AS a
        WHERE (a.value->>'action_type') = 'purchase'
    ) AS attributed
    FROM meta.src_meta_ads.insights
), google_totals AS (
    SELECT sum(cost_micros) / 1000000.0 AS spend,
           sum(CAST(conversions_value AS DECIMAL(18,2))) AS attributed
    FROM google.src_google_ads.campaign_stats
)
SELECT round((m.attributed + g.attributed) / nullif(m.spend + g.spend, 0), 2) AS blended_roas,
       round(s.net_sales / nullif(m.spend + g.spend, 0), 2) AS blended_mer
FROM sales AS s, meta_totals AS m, google_totals AS g;
```

The demo returns `3.86` for return on ad spend (ROAS) and `4.68` for marketing efficiency ratio (MER). ROAS uses revenue the two ad platforms attribute to their ads. Both platforms can claim the same purchase. MER uses Shopify net sales and the same combined spend. For live data, filter all sources to the same period, currency, and store. Select purchase conversion actions in Google Ads before treating conversion value as revenue.
