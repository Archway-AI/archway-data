# Fivetran-informed REST packs

Archway Data has 31 native packs. `list_erd_packs()` returns the 26 v2 ERD packs. Each compiles a Fivetran schema or a provider API contract into typed tables under `archway.rest-source/2`. The 5 v1 raw packs use `archway.rest-source/1` and share the same registry. They are `hubspot`, `github`, `linear`, `tiktok_ads`, and `posthog`. See the [certification matrix](connectors.md#connector-certification-matrix) for the evidence behind each tier. The [compatibility matrix](compatibility-matrix.md) ([JSON](compatibility-matrix.json)) lists every table, view, column, key, delete rule, refresh rule, and history mode, and a test keeps it in sync with the code. Its column types come from a real DuckDB replay of each pack's offline fixtures, for canonical tables and compatibility views alike. A view column that differs from its table column, such as Klaviyo's epoch `timestamp`, carries a `compat_type`. A column with `declared: false` has no declared type, so its type follows the first values loaded.

Fivetran is a trademark of Fivetran Inc. Archway Data is an independent open-source project. Its canonical tables use normalized Archway schemas and `_archway_*` metadata. Each generated pack installs compatibility views after all streams sync successfully. Set `compat_views.enabled` to `false` in the source to disable installation.

## Generate and verify a pack

Use the public Rust API in [archway-data-rest](../crates/archway-data-rest/src/erd_generator.rs). The following example exports a pack to an empty directory and checks it without provider credentials.

```rust
use archway_data_rest::{Result, list_erd_packs, verify_erd_pack_offline, write_erd_pack};
use std::path::Path;

fn main() -> Result<()> {
    assert!(list_erd_packs().contains(&"stripe"));
    let pack = write_erd_pack("stripe", Path::new("stripe-pack"), false)?;
    let report = verify_erd_pack_offline(&pack)?;
    assert_eq!(report.table_rows["invoice_line_items"], 11);
    assert_eq!(report.view_rows["invoice_line_item"], 11);
    Ok(())
}
```

The writer rejects symlinks and non-empty directories. With `force = true`, it replaces generated files and leaves unrelated files alone. It preflights paths and writes each file atomically with mode `0600`. Use a separate directory per pack.

| File | Contents |
| --- | --- |
| `source.rest.json` | Validated v2 source with authentication environment **names**, request templates, merge keys, and projections |
| `fixtures/<stream>_page1.json` | Synthetic first response. Later responses follow in request order. Meta insights uses pages 1, 2, and 3 for submission, status, and download. |
| `erd-audit.json` | Baseline URL, design choices, and one contract per physical table |
| `compat_views.sql` | View definitions for the selected dialect. Defaults to DuckDB views in `<provider>_fivetran` over tables in `src_<provider>`. |

For in-memory use, call `generate_erd_pack("stripe")`. To adapt a source, start with `erd_blueprint("stripe")?`, edit the owned `ErdBlueprint`, and call `generate_erd_pack_from_blueprint(&blueprint)?`. A stream blueprint holds its REST request, ordered entity contracts (parent first), and fixture responses. The compiler defaults to merge mode and derives the projection watermark, fixture names, audit, and SQL. Keep the column map, keys, and contracts in sync when adding a field.

## Keep row history

Set `"write_disposition": "scd2"` on a stream in an `archway.rest-source/2` spec. Give the stream and each inline child table a primary key. For a Rust blueprint, set `stream.spec.write_disposition` to `WriteDisposition::Scd2` before compiling.

The loader keeps the last occurrence of each key in a sync. A change to projected fields closes the current version and starts a new one at extraction time. An identical replay adds no versions. A refreshed child array closes missing items, including all items when the array is empty. Parents absent from the response keep their current versions.

Use `WHERE _archway_is_current` on the table or `WHERE _fivetran_active` on its compatibility view to read current rows. The view exposes each version's start and end as `_fivetran_start` and `_fivetran_end`. Current rows have a null end.

To pre-enable history on the mutable tables of a pack, call `generate_erd_pack_with_profile(provider, HistoryProfile::Scd2History)`. `scd2_history_tables(provider)` lists the streams it switches to `scd2`. Every other stream keeps merging.

| Pack | Streams with history |
| --- | --- |
| `stripe` | `customers`, `subscriptions` |
| `recharge` | `customers`, `subscriptions` |
| `google_ads` | `campaigns`, `ad_groups`, `ads` |
| `meta_ads` | `campaigns`, `ad_sets`, `ads` |
| `pinterest_ads` | `campaigns`, `ad_groups`, `ads` |
| `snapchat_ads` | `campaigns`, `ad_squads`, `ads` |

Other providers return an error for `Scd2History`. `HistoryProfile::CurrentState` is the default and matches `generate_erd_pack`. Version bounds use extraction time, while the provider's own update column, such as `updated_at` or `updated_time`, stays a separate column. To read the state that was current at a reporting instant `t`, filter `_fivetran_start <= t AND (_fivetran_end IS NULL OR _fivetran_end > t)`.

When you change a merge table to `scd2`, keep the same primary key and projection. The next sync uses each existing row's extraction time and saved JSON to initialize its history. Replaying an unchanged row preserves that version.

## Replace a reporting window

Google Ads and GA4 replace the previous **30 complete local calendar days**. Each pack sets `lookback_days` and `exact_window_days` to 30 and `include_today` to false. The half-open interval `[local today − 30 days, local today)` excludes today and future dates, including across daylight saving changes.

| Pack | Requested dates | Configured IANA zone | Discovery |
| --- | --- | --- | --- |
| `google_ads` | GAQL `segments.date DURING LAST_30_DAYS` | `GOOGLE_ADS_TIMEZONE` | The requested customer's `accounts.time_zone` |
| `ga4` | `30daysAgo` through `yesterday` | `GA4_TIMEZONE` | The report's `metadata.timeZone`, when supplied |

Set the zone to match the account or property. Both variables default to `UTC`. Without discovery, the configured zone determines the dates. When the provider reports a different calendar, each stream's `replace_window.timezone_mismatch_policy` controls what happens before replacement.

- `fail_closed` (default) stops the report load and preserves its previous rows.
- `use_discovered` computes both date boundaries in the provider's zone.
- `warn_only` keeps the configured calendar and records a warning. This may replace a day outside the requested range.

The stream receipt's `replace_window_applied` records `configured_timezone`, `discovered_timezone`, `effective_timezone`, `mismatch_detected`, `policy`, `window_start` and `window_end`. After all pages arrive, DuckDB removes stale rows in the window and merges the returned rows in one transaction. A failed page leaves the old report intact. Google Ads scopes deletion to the requested customer, even on an empty response. Use one GA4 property per dataset.

## Read the audit before connecting

Start with the schema or API documentation in `fivetran_erd_baseline`. Compare its grain, keys, and update fields with the API response. Record each tradeoff in `improvements` using `anti_pattern`, `fivetran_behavior`, `archway_improvement`, and `compat_view_provided`. For example, a new Klaviyo event property can change a flattened schema. Archway keeps the full event payload and projects a fixed set of relationship keys. The compatibility view restores the familiar `person_id` alias. It does not flatten arbitrary properties.

Each entity records its grain, ordered primary key, local foreign keys mapped to `table.column`, cursor, promoted PII, child tables, delete semantics, view name, and aliases. These are merge and join contracts. The loader does not install database foreign key constraints. Permissions and partial provider histories can hide related records.

- **Column growth.** Projected streams load mapped fields and injected keys, up to 512 columns per table. Declare a mapped field as `json` in `column_types` to retain objects and arrays in that column. The connector's manifest-level `schema_drift_policy` still controls how the runtime treats schema changes. See [connector settings](connectors.md). The source retains unmapped response data in `_archway_raw_json`. Fields excluded from an API request never reach the loader.
- **Existing columns.** If you declare a new type for an existing `VARCHAR` column in `column_types`, the next sync alters the column in place. Clean any stored values that cannot convert to the new type before syncing.
- **Time.** Declare a column as `timestamptz` for a typed UTC timestamp. Undeclared projected timestamp columns ending in `_at` use UTC RFC 3339 text. Source dates remain reporting dates. A non-null `cursor_field` describes the row watermark. Only streams with `incremental` send a saved high-water mark to the API. Other streams replay snapshots or rolling windows. Inline child rows inherit the parent's `_archway_cursor`. Separately paginated child streams use their own projection.
- **Privacy.** Restrict access to raw tables. The audit lists promoted PII. Raw JSON can also contain unlisted personal data, including custom fields and conversation text. Views omit raw JSON but still expose selected PII. Use synthetic fixtures only.
- **Deletes.** Merge keeps unobserved parents. For inline child tables, a complete returned parent replaces its child set, including an empty array. Separately paginated child streams merge by key and retain previously loaded rows absent from a later response. Missing arrays and explicit signs of incomplete expansion fail the projected stream. Resolve the provider limit before retrying. Use provider tombstones or a separate erasure process for hard deletes.
- **Complete generations.** A `rest_source` sync replaces the raw database only after a complete, accepted load, and the ledger records that generation. Standalone `publish` verifies that the raw database is the recorded complete generation for the connector's account and spec. It refuses other files unless you pass `--allow-unverified-generation`. See [publish to a remote destination](connectors.md#publish-to-a-remote-destination).
- **Erasure.** The Shopify webhook records erased customers in a salted registry inside the raw database. Later REST syncs and backfills drop those customers and scrub personal data on orders, refunds, fulfillments and abandoned checkouts before insert. If a database holds receipts from an earlier version, run [`erasure verify-legacy-key`](connectors.md#verify-a-legacy-erasure-key) first.

## Shopify setup and accounting

Set `SHOPIFY_SHOP_DOMAIN` to the tenant host, such as `example-shop.myshopify.com`. For existing custom apps, `shopify` reads `SHOPIFY_ACCESS_TOKEN`. For eligible apps using [client credentials](https://shopify.dev/docs/apps/build/authentication-authorization/access-tokens/client-credentials-grant), set `SHOPIFY_CLIENT_ID` and `SHOPIFY_CLIENT_SECRET`. Use the `shopify_bulk` auth block in either pack. Request `read_locations` for the `locations` stream. Confirm access to protected customer fields and request `read_all_orders` for history beyond the default order window.

Both packs probe `GET /admin/oauth/access_scopes.json` and read `access_scopes`. Offline verification uses `fixtures/probe.json`. The probe never submits an export. The CLI's strict read-only check also examines the sync methods and can reject GraphQL POST streams.

The `shopify` pack filters orders by `updated_at` and reads ten orders per page. The following streams each have a cursor per parent.

| Parent | Child streams | Rows per page |
| --- | --- | --- |
| Orders | `order_line_items`, `order_shipping_lines` | 50 |
| Products | `product_variants` | 100 |
| Inventory items | `inventory_levels` | 50 |
| Refunds | `order_line_refunds`, `order_adjustments`, `refund_shipping_lines` | 100 |

The first page of each `order_sales_agreements` row includes up to 89 sales. When Shopify reports more, the executor follows the sales cursor by agreement ID before writing the agreement and its `order_sales` rows. A failed page or exhausted page budget stops the sync. Later edits add agreements in their own periods.

For a truncated refund snapshot, reconciliation requires a completed `order_adjustments` traversal and a matching distinct adjustment count above 100. Refresh older refunds that lack this completion record.

The Shopify child streams set no `max_parents` limit, so they visit every parent. Each child stream can read up to 10,000 pages per parent in each sync (`max_pages` is enforced per parent), so a child stream can read more than 10,000 pages in total across its parents. Each child keeps a durable worklist of parents. An interrupted or failed sync continues with the unfinished parents from `<stem>.resume.duckdb`, and each `replace_by_parent` parent's delete and insert commit together with its worklist entry. See [resume a fan-out](connectors.md#resume-a-fan-out). The record limit (`max_records`) is one budget for all parents in that stream and window; the page limit is per parent. During chunked backfill, a chunk that hits a page, record, or parent cap is split in half, and each half starts with a fresh budget. A truncated parent skips its child fan-out, because the narrower window reloads it. A one-day chunk is bisected into sub-day intervals. If a one-minute interval still truncates, the chunk fails as `chunk_truncated`: raise `max_pages` or `max_records` on the stream, or use `shopify_bulk` for the history. A backfill stages completed chunks in `<stem>.backfill.duckdb` and replaces the production raw database, with a durable `<stem>.promote-intent.json`, only when the whole range is complete. See [staging and promotion](connectors.md#staging-and-promotion). The executor defers the parent cursor until descendants finish. A failed or truncated child leaves the parent cursor available for retry.

For initial historical backfills over 10,000 orders, use `shopify_bulk`. The per-stream limit applies even below [Shopify's pagination limit](https://shopify.dev/docs/api/usage/limits#pagination-limits) of 25,000 objects per query. The bulk pack requests `groupObjects: true`, polls the submitted [Bulk Operation](https://shopify.dev/docs/apps/build/apis/graphql-admin/bulk-operations/queries) and loads orders and lines from NDJSON into a separate schema. To combine backfill and incremental data, merge orders on `id` and lines on `order_id, id`.

The `order_line_items` stream replaces the lines of each revisited order, keyed by `order_id, id`. The `order_line` view assigns a zero-based `index` by numeric line ID within each order. The bulk pack keeps the exported line order.

Every sync merges inventory items and pages through their levels, even when `InventoryItem.updatedAt` stays the same. A stock change can advance only `InventoryLevel.updatedAt`. Both tables keep a typed `updated_at` column. A `replace_by_parent` stream removes omitted keys when the parent refresh completes.

For the [Fivetran Shopify package](https://github.com/fivetran/dbt_shopify), set these variables in `dbt_project.yml` and point the DuckDB profile at the synced database.

```yaml
vars:
  shopify_schema: shopify_fivetran
  shopify_api: rest
```

The 20 canonical tables keep legacy IDs as `BIGINT` and GraphQL IDs as strings. The DuckDB, PostgreSQL, BigQuery, and Snowflake views expose the numeric part of each line ID as text in both `order_line.id` and `order_line_refund.order_line_id`. They lowercase enum values, including `order_line_refund.restock_type`. Seven extra views expand JSON arrays into `discount_allocation`, `tax_line`, `order_shipping_tax_line`, `inventory_quantity`, `order_tag`, `customer_tag`, and `product_tag`. The package can build empty staging models for data outside this pack, such as shop metadata and media.

Join order lines to product variants on `variant_id`, then to inventory items on `inventory_item_id`. The unit cost is the current value, so it can differ from the cost at the time of sale.

Group amounts by shop currency. Gross sales equal the sum of unit price times quantity. [Shopify's subtotal](https://shopify.dev/docs/api/admin-graphql/2026-10/objects/Order#field-Order.fields.subtotalPriceSet) already reflects discounts. The per-order checks subtract `order_line_refunds.subtotal` from the order subtotal. The [demo and commerce mart](shopify-guide.md#check-extraction-and-reconcile-sales) also account for signed merchandise adjustments. Track shipping refunds and taxes separately. Aggregate each refund component by refund ID before joining so that multiple lines cannot multiply the amounts.

Projects initialized with `shopify` enable three DuckDB reconciliation checks. The first checks that every order has a line. The next two compare gross line sales with subtotal plus discounts, and merchandise net sales with the current subtotal. Each monetary check expects the largest absolute difference per order to be zero. Differences in separate currencies cannot cancel.

## Provider catalog

The links point to the Fivetran schema for each pack. Before a live sync, set the tenant variables for your pack. For a spec with a placeholder host or path, replace it with your provider endpoint. Bind the environment names in `spec.all_env_names()` through the connector's scoped credential configuration. Keep values out of the spec and fixtures.

| Pack and baseline | Canonical tables | API choices and limits |
| --- | --- | --- |
| [stripe](https://fivetran.com/docs/connectors/applications/stripe/connector-schema.md) | customers, products, prices, balance_transactions, balance_transaction_fees, payment_intents, charges, refunds, payouts, disputes, invoices, invoice_line_items, subscriptions, subscription_items, credit_notes | Page by [last object ID](https://docs.stripe.com/api/pagination) in batches of 100. Only `balance_transactions` uses `created[gte]`, normally set 90 days before the newest creation time already loaded. Only balance transactions with `status = 'pending'` widen that window to the oldest pending creation time, up to 3,650 days behind the cursor. The REST receipt's `stripe_sweep_freshness` records the pre-run unresolved count and oldest timestamp, separate counts and oldest timestamps for payouts and disputes, the effective and last successful floors, and whether the window widened. Older pending transactions beyond the cap need a full refresh. `charges` and `subscriptions` keep Stripe's boolean `livemode`, so the `fivetran/stripe` live-mode filter keeps live rows and drops test-mode rows. Refunds, disputes, payouts, and credit notes are read in full on every sync, so late outcomes, such as a dispute won 45 days later or a payout settling, merge by ID. Refresh the other lists and their items each sync so later cancellations and payments reach the views. |
| [shopify](https://fivetran.com/docs/connectors/applications/shopify/connector-schema.md) | orders, order_line_items, order_shipping_lines, order_discount_codes, transactions, fulfillments, refunds, order_line_refunds, order_adjustments, refund_shipping_lines, customers, products, product_variants, locations, inventory_items, inventory_levels, collections, abandoned_checkouts | Admin GraphQL 2026-10. Five streams use a ten-minute lookback on `updatedAt`. Locations and inventory refresh in full. `order_line_items` and `refunds` each cover up to 10,000 orders per sync. If either truncates, `orders` keeps its previous cursor. Use `shopify_bulk` for initial backfills over 10,000 orders. |
| [shopify_bulk](https://fivetran.com/docs/connectors/applications/shopify/connector-schema.md) | orders, order_line_items | Export historical orders and lines via Bulk Operations. The loader joins NDJSON by GraphQL ID before projecting numeric order IDs. |
| [klaviyo](https://fivetran.com/docs/connectors/applications/klaviyo/connector-schema.md) | metrics, profiles, campaigns, flows, lists, segments, events | Use revision `2026-10-15` and follow JSON API links. Read all channels from `campaigns`. Revision `2026-10-15` puts campaign name, builder, color, and archive flag under `definition` and has no campaign status or send time. The campaign view keeps `status`, `sent_at`, and `scheduled_at` as NULL columns for dbt and adds `message_ids` and `audience_ids` from the campaign's relationships. `klaviyo_omnichannel_blueprint()` adds `campaign_messages` (one request per campaign, with status, send time, tracking options, and audience) and `campaign_audiences` (included and excluded list and segment IDs, sideloaded from Get Campaigns). Keep profile and event properties in raw JSON. The event view converts epoch seconds to timestamps. An event's `campaign_id` holds `$attributed_message`, which can be a campaign ID or a campaign message ID, so join it to `campaign_message.id` first. |
| [salesforce](https://fivetran.com/docs/connectors/applications/salesforce/connector-schema) | accounts, contacts, opportunities, leads | Set the instance host. SOQL `queryAll` follows `nextRecordsUrl`. It retains visible `IsDeleted` flags. Purged records can disappear. |
| [zendesk](https://fivetran.com/docs/connectors/applications/zendesk/connector-schema) | tickets, ticket_tags, users, organizations | Set the subdomain. Read tags from each ticket as scalar values. The key is ticket ID and tag. |
| [intercom](https://fivetran.com/docs/connectors/applications/intercom/connector-schema) | contacts, conversation_index, conversations, conversation_parts, companies | The list omits parts. The index supplies IDs for [detail requests](https://developers.intercom.com/docs/references/rest-api/api.intercom.io/conversations/retrieveconversation). Check the 500-part response limit. |
| [jira](https://fivetran.com/docs/connectors/applications/jira/connector-schema) | projects, issues, issue_changelogs, users | Set the site host. Page through search results, then read each issue's changelog with `startAt` and `maxResults`. Each child represents one history event. |
| [asana](https://fivetran.com/docs/connectors/applications/asana/connector-schema) | projects, tasks, users | Request `/projects/{project_gid}/tasks` per project. The project and task IDs preserve membership in multiple projects. |
| [notion](https://fivetran.com/docs/connectors/applications/notion/connector-schema) | databases, pages, users | POST search with a body cursor. A database row represents one visible data source within a database. Visibility follows integration permissions. |
| [meta_ads](https://fivetran.com/docs/connectors/applications/facebook-ads/connector-schema.md) | accounts, campaigns, ad_sets, creatives, ads, insights | Set `META_ADS_ACCOUNT_ID`. Submit, poll, and download 30 days of daily ad totals on `v27.0`. Follow same-origin result links. |
| [google_ads](https://fivetran.com/docs/connectors/applications/google-ads/connector-schema.md) | accounts, campaigns, ad_groups, ads, account_stats, campaign_stats, ad_group_stats, ad_stats, keyword_stats | Set `GOOGLE_ADS_CUSTOMER_ID` and `GOOGLE_ADS_DEVELOPER_TOKEN`. For manager access, also set `GOOGLE_ADS_LOGIN_CUSTOMER_ID` to the manager ID without dashes. GAQL search uses page tokens and revisits 30 days of statistics. |
| [ga4](https://fivetran.com/docs/connectors/applications/google-analytics-4/connector-schema.md) | property_daily_metrics, traffic_acquisition, page_performance, ecommerce_items | Set `GA4_PROPERTY_ID` and use one property per dataset. POST [runReport](https://developers.google.com/analytics/devguides/reporting/data/v1/rest/v1beta/properties/runReport) with body offsets and ordered dimensions. Revisit 30 complete days. |
| [recharge](https://fivetran.com/docs/connectors/applications/recharge/connector-schema.md) | customers, addresses, subscriptions, charges, charge_line_items, orders, order_line_items, discounts, one_times | Send `updated_at_min` only on the first page. Continue with `limit=250` and `cursor`. Store charge schedules as dates. Replace each returned charge or order's line items together. |
| [braze](https://fivetran.com/docs/connectors/applications/braze/connector-schema.md) | campaigns, canvases, segments, campaign_analytics | Select the workspace region. Refresh canvases incrementally. Each listed campaign supplies the ID for a seven-day analytics request. |
| [gong](https://fivetran.com/docs/connectors/applications/gong/connector-schema.md) | calls, call_parties, users, workspaces | Use the tenant's API host. Request parties in the extensive calls response and revisit a day of calls. |

Google Ads and GA4 exchange a refresh token for access tokens. Bind `GOOGLE_ADS_CLIENT_ID`, `GOOGLE_ADS_CLIENT_SECRET`, and `GOOGLE_ADS_REFRESH_TOKEN` for Ads. Use `GA4_CLIENT_ID`, `GA4_CLIENT_SECRET`, and `GA4_REFRESH_TOKEN` for Analytics. Ads accepts dashed customer IDs. GA4 accepts a numeric property ID or `properties/<id>`.

When replacing an older GA4 pack, sync into a fresh dataset before switching consumers. The traffic acquisition report now groups by channel and campaign as well as source and medium. Rows saved at the old grain cannot be split into those dimensions. The ecommerce items report keys each row by date, item ID, name, brand, and category. The same item can contribute revenue in several categories on one day.

## Preview packs

The 26 v2 ERD packs include 10 previews. Offline fixtures check the table and view schemas. Before production use, verify each endpoint, authentication method, response format, and pagination rule against a live account. A successful [GET probe](connectors.md#verify-access) checks only the probe endpoint.

### Shopify Plus previews

`archway-data init --dir plus --bundle shopify-plus` creates the six `shopify-subs` connectors and these five previews. Each preview has a GET probe, synthetic fixtures, and a `<provider>_fivetran` view schema. The tests execute DuckDB views and render PostgreSQL, BigQuery, and Snowflake SQL.

The five Plus previews use full-refresh `merge`. Each sync reads the entire configured range without incremental cursor filtering and merges rows by primary key. `migrate --assess` skips chunked backfill recommendations for these packs because they lack an incremental root stream.

| Pack and baseline | Canonical tables | Connection settings and limits |
| --- | --- | --- |
| [gorgias](https://fivetran.com/docs/connectors/applications/gorgias/connector-schema) | tickets, ticket_tags, customers, messages | Set `GORGIAS_SUBDOMAIN` to the tenant name. Basic auth uses `GORGIAS_EMAIL` and `GORGIAS_API_KEY`. The probe requests one ticket. Each list follows `meta.next_cursor`. |
| [shipbob](https://developer.shipbob.com/v1.0/api/orders/get-orders) | orders, order_products, shipments, inventory, products | Set `SHIPBOB_ACCESS_TOKEN`. Check channel access and support for deprecated API v1.0. Orders, inventory and products use page numbers. Shipments load per order, up to 10,000 orders per sync. Confirm that the account returns `shipping_cost`. |
| [loop_returns](https://docs.loopreturns.com/api-reference/latest/return-data/detailed-returns-list) | returns, return_line_items, return_exchanges | Set `LOOP_RETURNS_API_KEY` for `X-Authorization`. The pack uses `next_link` by default. It requests `paginate=true&pageSize=100` and follows [Loop's `nextPageUrl`](https://docs.loopreturns.com/api-reference/pagination) even after a short page. The probe requests `paginate=true&pageSize=1`. |
| [google_search_console](https://fivetran.com/docs/connectors/applications/google-search-console/connector-schema.md) | search_analytics | Set `GSC_CLIENT_ID`, `GSC_CLIENT_SECRET` and `GSC_REFRESH_TOKEN`. The [GET probe](connectors.md#verify-access) lists sites. A separate POST requests web results with numeric `startRow` and `rowLimit` in the body. |
| [postscript](https://developers.postscript.io/reference/get-subscribers) | subscribers, campaigns, automations, events | Set `POSTSCRIPT_API_KEY`. The pack requests consecutive pages starting at `page=1` until it receives an empty list. Postscript sets the page size. Verify access to the shops probe and the campaign, automation and event list endpoints with your provider. |

Use one Search Console property per dataset. Set `GSC_SITE_URL` to the property encoded as one URL segment, such as `https%3A%2F%2Fshop.example%2F` or `sc-domain%3Ashop.example`. Set `GSC_START_DATE` and `GSC_END_DATE` to inclusive Pacific dates in `YYYY-MM-DD` format. Advance these dates for later runs. The [Search Analytics API](https://developers.google.com/webmaster-tools/v1/searchanalytics/query) can omit lower-ranked rows. The loader expects a `rows` array and integer values for clicks and impressions. Google declares both counts as doubles. Check that the API returns whole numbers without a decimal point. An omitted array or a count such as `3.0` fails the sync.

The `keyword_page_report` view includes the report date, query, page, device and country. It exposes the date as both `report_date` and `date`.

### Shopify DTC previews

`archway-data init --dir dtc --bundle shopify-dtc` creates 16 connectors. It adds the five previews below to the 11 packs in `shopify-plus`.

The [DTC tests](../crates/archway-data-rest/tests/shopify_dtc.rs) use offline fixtures only. These requests remain unverified against live APIs. Set the variables listed in `.env.example` and check the generated specs against your accounts before production use.

| Pack | Required variables | What to verify on a live account |
| --- | --- | --- |
| `attentive` | `ATTENTIVE_API_KEY` | Check bearer authentication and support for the subscriber, custom attribute, and event list endpoints. The probe reads webhooks. |
| `yotpo` | `YOTPO_ACCESS_TOKEN`, `YOTPO_APP_KEY` | Check whether each endpoint accepts bearer authentication or requires `utoken`. Verify `page` and `per_page` for products, reviews, and review comments. |
| `okendo` | `OKENDO_API_KEY`, `OKENDO_SUBSCRIBER_ID` | Check the `X-Api-Key` header and API version. Test pagination through a second page, especially if `nextUrl` is relative. |
| `pinterest_ads` | `PINTEREST_ACCESS_TOKEN`, `PINTEREST_AD_ACCOUNT_ID` | Use a numeric account ID. Check which date bounds and `campaign_ids` the analytics endpoint requires. The preview sends neither. |
| `snapchat_ads` | `SNAPCHAT_ACCESS_TOKEN`, `SNAPCHAT_AD_ACCOUNT_ID` | Check the required date bounds and nested campaign breakdowns. The preview omits date bounds and expects one row per campaign and day in `timeseries_stats`. |

Pinterest and Snapchat merge daily reports by `(ad_account_id, campaign_id, date)`. A repeat sync updates matching rows and keeps days the provider omits. Neither pack deletes a reporting window. Missing days can retain stale values until the provider returns them again.

## Use the views

Sync with `RestSourceExecutor::sync` or the REST runtime. Both create the views over the dataset used for the sync. A successful receipt records the number of views applied. Query a generated Stripe view in DuckDB with

```sql
SELECT id, customer_id, _fivetran_synced FROM stripe_fivetran.invoice;
```

To export SQL for a different destination, pass `postgres`, `bigquery`, or `snowflake` to `generate-source --dialect`. Set `--source-schema` to the schema holding the destination tables. Set `--view-schema` to choose the schema for exported and runtime views. Offline verification always replays the fixtures in DuckDB.

Point the dbt source schema or BI connection at `stripe_fivetran`. The views read canonical tables without another copy or sync. They expose `_archway_extracted_at AS _fivetran_synced` plus the audit's column aliases. The physical tables also carry `_archway_pk`, `_archway_cursor`, and `_archway_raw_json`. Publish the physical tables to Parquet or Iceberg separately.

Compatibility covers the listed fields and grains. A history-named view over a current-state table cannot recreate past versions. Some APIs return metrics as strings. Check casts, optional columns, and history requirements against the downstream package before switching it over. Encoded Archway keys exposed as `_fivetran_id` can differ from historical Fivetran IDs.

## Reproduce the offline checks

```sh
cargo test --locked -p archway-data-rest --test erd_packs -- --nocapture
cargo test --locked -p archway-data-rest --test shopify_certification
cargo test --locked -p archway-data-rest --test shopify_plus_packs
cargo test --locked -p archway-data-rest --test shopify_dtc
```

The verifier validates the contracts and regenerates the expected SQL before running it. Studio probes a loopback HTTP server and replays the exported responses twice into one temporary DuckDB file. It checks stable counts and merge keys for streams and children. The verifier then checks natural keys and fixture joins, executes the exported SQL for the default DuckDB dialect, and counts rows with a non-null sync time in every view. The report contains counts and scrubbed receipts. No live account, downstream dbt model, or publishing destination participates in this test.
