# Sync a Shopify store and reconcile sales

Use `shopify` for recurring syncs. It reads the Shopify Admin GraphQL API at `/admin/api/2026-10/graphql.json` and writes 18 typed tables to DuckDB. Use `shopify_bulk` for a first export of more than 10,000 orders. For installation and project setup, see the [quickstart](quickstart.md).

## Authorize the Shopify app

Set `SHOPIFY_SHOP_DOMAIN` to your store's `myshopify.com` hostname. For the full pack, grant `read_orders`, `read_customers`, `read_products`, `read_inventory`, and `read_locations`. Request approval for `read_all_orders` alongside `read_orders` if you need orders older than 60 days. The abandoned checkout stream also requires permission to manage abandoned checkouts. [Shopify access scopes](https://shopify.dev/docs/api/usage/access-scopes)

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

The pack fetches ten orders per page and filters on `updated_at` with a ten-minute lookback. Fetching every order, line, and refund in the same query would multiply the cost of nested selections. The pack tests each generated query against a 900-point budget. The highest estimate in the pack verification was 860, below Shopify's 1,000-point ceiling. Shopify assigns the actual cost. [Query cost test](../crates/archway-data-rest/tests/shopify_pack.rs) and [Shopify pack verification](https://github.com/Archway-AI/archway-data/pull/17)

The pack pages through order lines and shipping lines independently, 50 at a time per order. It requests refunds separately for each order. Each refund has separate cursors for returned items, adjustments, and refunded shipping lines, with 100 rows per page.

Each child stream can visit 10,000 distinct parents and fetch 10,000 pages per sync. A store with many lines per order can hit the page limit first. When a child reports truncation, the executor restores the saved cursor of its ancestors. The next sync can revisit those orders. A repeat run with the same oversized window can hit the same limit.

## Backfill more than 10,000 orders

Shopify defaults to ungrouped bulk results in this API version. The pack expects each line after its parent and before the next order. If the stream includes interleaved orders and lines, the loader stops with `unknown NDJSON parent`. The bulk pack requests `groupObjects: true` to keep each order and its lines together. Keep the incremental start time at the beginning of the history you still need if a bulk run fails. [Shopify bulk grouping](https://shopify.dev/changelog/posts/bulk-operations-group-objects-default-changed-to-false) and [streaming loader](../crates/archway-data-rest/src/job/ndjson.rs)

1. Run `archway-data init --dir history --pack shopify_bulk`. Export the three Shopify client credential variables described above. Record the UTC time before starting the export.
2. Run `archway-data sync --manifest history/store-manifest.json`. The pack submits `bulkOperationRunQuery` and polls `node(id: $id)` with the returned operation ID. After Shopify reports `COMPLETED`, the loader streams the NDJSON download. It matches each line's `__parentId` to its open order before it writes the order and its lines. Read the receipt and confirm the export completed without truncation.
3. Once the export completes, open a fresh incremental project. Set the `orders` stream's `incremental.initial_value` in `shop/sources/shopify/source.rest.json` to the UTC start time of the export or earlier. Run `archway-data sync --manifest shop/store-manifest.json --connector shopify`. The overlap picks up order updates during the export.
4. Combine `src_shopify_bulk` history and `src_shopify` updates in your reporting model. Merge orders on `id` and lines on `(order_id, id)`. Prefer the incremental row on overlap. The packs use separate files and cursors. Bulk history covers orders and their lines only. Plan a separate historical load if your reports also need older refunds or other order children.

## Reconcile Shopify net sales

Shopify's `subtotalPriceSet.shopMoney.amount` maps to `src_shopify.orders.subtotal_price`. It already deducts discounts.

```text
Gross sales - Discounts = Subtotal
Subtotal - Merchandise returns = Net sales
```

Separate shipping and tax refunds from returned merchandise. For a store with tax-inclusive prices, put both sides of the comparison on the same tax basis. [Shopify order subtotal](https://shopify.dev/docs/api/admin-graphql/2026-10/objects/Order#field-Order.fields.subtotalPriceSet)

Northwind Goods has $1,844.00 in gross sales and $43.00 in discounts. The demo subtracts $162.00 in merchandise returns from the $1,801.00 subtotal. It checks the resulting $1,639.00 against the sum of `current_subtotal_price` for USD orders.

The demo writes its query to `archway-demo/sources/shopify/sales.sql`. Run it against `archway-demo/work/duckdb/shopify_raw.duckdb` to inspect the amounts as decimals. The query selects USD orders and follows their IDs to lines and refunds. It sums refund lines and adjustments separately so multiple adjustments cannot duplicate a returned line.

| Demo KPI | Calculation |
| --- | --- |
| `refunds`, `total_refunded` | Sum of `refunds.total_refunded` across all refund types. |
| `merchandise_returns` | Sum of `order_line_refunds.subtotal` plus signed adjustments for merchandise. A restocking fee reduces the return. |
| `shipping_refunds` | Refunded shipping line subtotals plus shipping adjustments, excluding tax. |
| `tax_refunds` | Refunded item and shipping tax plus adjustment tax. The demo negates `tax_amount` for `REFUND_DISCREPANCY` credits. For a tax reason, use `amount` when `tax_amount` is zero or null. |
| `net_sales` | Gross line sales minus discounts minus merchandise returns. A discounted return uses the refunded line subtotal as recorded. |

The demo classifies `order_adjustments.reason` by looking for `tax` first, then `shipping`, ignoring case. It treats other adjustments as merchandise. A credit recorded only in the refund total has no line or adjustment to classify. It increases both `refunds` and `total_refunded` but leaves the three components unchanged.

Check the reasons and signs in your store before reusing this rule. Compare one shop currency at a time and match dates and test order filters on both sides.

New Shopify bundles include [three per-order checks](fivetran-erd-packs.md#shopify-setup-and-accounting). The following example shows a separate aggregate check for USD orders on the same tax basis as the demo. The check compares gross line sales with the sum of the order subtotals and discounts.

```json
{
  "enabled": true,
  "reference_kind": "duckdb",
  "checks": [{
    "name": "shopify_gross_sales",
    "connector": "shopify",
    "kind": "money_parity",
    "duckdb_sql": "SELECT sum(l.price * l.quantity) FROM src_shopify.order_line_items l JOIN src_shopify.orders o ON o.id = l.order_id WHERE o.currency = 'USD'",
    "reference_sql": "SELECT sum(subtotal_price + total_discounts) FROM src_shopify.orders WHERE currency = 'USD'",
    "tolerance": 0
  }]
}
```

Run `archway-data reconcile --manifest shop/store-manifest.json`. The engine compares the two decimal results using exact arithmetic. A tolerance of `0` requires equality. The [demo checks](../crates/archway-data-cli/src/demo.rs) use `0.01` for money and check order counts separately.

## Choose the transform engine

`archway-data transform` runs compiled dbt `table` and `view` models directly in DuckDB. The [commerce comparison](../examples/dbt_commerce_smoke/check_parity.py) covers `stg_shopify_orders`, `stg_shopify_order_lines`, `stg_shopify_refunds`, and `mart_shopify_orders`. For each model, `EXCEPT ALL` returned zero rows in both directions between dbt and Rust.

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

## Combine shop sales and marketing spend

`shopify-growth` adds Klaviyo, Meta Ads, Google Ads, and Stripe to Shopify. `shopify-subs` also includes Recharge. To include GA4 in a new subscription project, pass all seven pack names to `init`.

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

To reproduce the two blended metrics, run `archway-data demo` and start a fresh DuckDB session from the `archway-demo` directory. The three demo databases cover the same 30 days in USD. This query uses the independent net sales reference from reconciliation. It sums Meta spend before expanding purchase actions so multiple actions never multiply an ad's spend.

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
