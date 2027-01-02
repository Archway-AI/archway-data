# Compatibility matrix

Generated from the built-in packs (`archway.compatibility-matrix/1`). Do not edit by hand: run `ARCHWAY_UPDATE_COMPAT_MATRIX=1 cargo test -p archway-data-rest --test w6c_compat_matrix` and commit both files. Column types are the DuckDB types of a real replay of each pack's offline fixtures. The [JSON version](compatibility-matrix.json) lists every table and view column with its type and source.

## Deviations in every pack

- No compatibility view emits _fivetran_deleted. Rows a provider stops returning stay in merge tables; compare parity on _fivetran_deleted = false on the Fivetran side.
- _fivetran_synced is the Archway extraction time (_archway_extracted_at), not Fivetran's sync time, and keeps that column's varchar UTC text.
- Columns marked (inferred), declared: false in JSON, have no declared type. The loader takes the type from the first values it loads (boolean, bigint, double or varchar, widening to varchar on conflict; projected *_at text stays varchar), so the listed type is what the pack's fixtures produce and live data can differ.
- Default packs keep one current row per key. Fivetran HISTORY-mode tables need the scd2_history profile (or write_disposition "scd2" on the stream); versions start at the first scd2 sync and are bounded by extraction time.
- Google Ads LAST_30_DAYS and GA4 30daysAgo..yesterday replace [local_today - 30d, local_today), including days omitted from the response. Set GOOGLE_ADS_TIMEZONE or GA4_TIMEZONE to the account or property IANA timezone. Both default to UTC. A provider timezone mismatch stops replacement unless the stream opts into use_discovered or warn_only.

## Packs

| Pack | Certification | Schema | Compatibility views | Tables | SCD2 profile |
| --- | --- | --- | --- | --- | --- |
| [asana](#asana) | offline_typed | `archway.rest-source/2` | `asana_fivetran` | 3 | - |
| [attentive](#attentive) | preview | `archway.rest-source/2` | `attentive_fivetran` | 3 | - |
| [braze](#braze) | offline_typed | `archway.rest-source/2` | `braze_fivetran` | 4 | - |
| [ga4](#ga4) | offline_typed | `archway.rest-source/2` | `ga4_fivetran` | 4 | - |
| [github](#github) | offline_raw | `archway.rest-source/1` | - | 4 | - |
| [gong](#gong) | offline_typed | `archway.rest-source/2` | `gong_fivetran` | 4 | - |
| [google_ads](#google_ads) | offline_typed | `archway.rest-source/2` | `google_ads_fivetran` | 9 | `campaigns`, `ad_groups`, `ads` |
| [google_search_console](#google_search_console) | preview | `archway.rest-source/2` | `google_search_console_fivetran` | 1 | - |
| [gorgias](#gorgias) | preview | `archway.rest-source/2` | `gorgias_fivetran` | 4 | - |
| [hubspot](#hubspot) | offline_raw | `archway.rest-source/1` | - | 4 | - |
| [intercom](#intercom) | offline_typed | `archway.rest-source/2` | `intercom_fivetran` | 5 | - |
| [jira](#jira) | offline_typed | `archway.rest-source/2` | `jira_fivetran` | 4 | - |
| [klaviyo](#klaviyo) | upstream_dbt_ci | `archway.rest-source/2` | `klaviyo_fivetran` | 9 | - |
| [linear](#linear) | offline_raw | `archway.rest-source/1` | - | 4 | - |
| [loop_returns](#loop_returns) | preview | `archway.rest-source/2` | `loop_returns_fivetran` | 3 | - |
| [meta_ads](#meta_ads) | offline_typed | `archway.rest-source/2` | `meta_ads_fivetran` | 6 | `campaigns`, `ad_sets`, `ads` |
| [notion](#notion) | offline_typed | `archway.rest-source/2` | `notion_fivetran` | 3 | - |
| [okendo](#okendo) | preview | `archway.rest-source/2` | `okendo_fivetran` | 3 | - |
| [pinterest_ads](#pinterest_ads) | preview | `archway.rest-source/2` | `pinterest_ads_fivetran` | 4 | `campaigns`, `ad_groups`, `ads` |
| [posthog](#posthog) | offline_raw | `archway.rest-source/1` | - | 3 | - |
| [postscript](#postscript) | preview | `archway.rest-source/2` | `postscript_fivetran` | 4 | - |
| [recharge](#recharge) | offline_typed | `archway.rest-source/2` | `recharge_fivetran` | 9 | `customers`, `subscriptions` |
| [salesforce](#salesforce) | offline_typed | `archway.rest-source/2` | `salesforce_fivetran` | 4 | - |
| [shipbob](#shipbob) | preview | `archway.rest-source/2` | `shipbob_fivetran` | 5 | - |
| [shopify](#shopify) | upstream_dbt_ci | `archway.rest-source/2` | `shopify_fivetran` | 27 | - |
| [shopify_bulk](#shopify_bulk) | offline_typed | `archway.rest-source/2` | `shopify_bulk_fivetran` | 8 | - |
| [snapchat_ads](#snapchat_ads) | preview | `archway.rest-source/2` | `snapchat_ads_fivetran` | 4 | `campaigns`, `ad_squads`, `ads` |
| [stripe](#stripe) | upstream_dbt_ci | `archway.rest-source/2` | `stripe_fivetran` | 15 | `customers`, `subscriptions` |
| [tiktok_ads](#tiktok_ads) | offline_raw | `archway.rest-source/1` | - | 4 | - |
| [yotpo](#yotpo) | preview | `archway.rest-source/2` | `yotpo_fivetran` | 3 | - |
| [zendesk](#zendesk) | offline_typed | `archway.rest-source/2` | `zendesk_fivetran` | 4 | - |

## Capabilities

Schema replay covers typed DuckDB tables and views or raw fixtures. The API revision comes from the current pack. Live contract and uncapped extraction results apply only to the dated commit and streams under each pack. The v0.4.0 maintainer runs took place outside this repository. Previews without stream provenance count only as offline fixtures.

Offline convergence covers Stripe settlements (`crates/archway-data-rest/tests/stripe_convergence.rs`) and Shopify edits. Shopify recovery covers retry after child failure (`crates/archway-data-rest/tests/shopify_certification.rs`). Neither test establishes independent financial parity. Hosted CI builds each `ci_2cycle_verified` upstream dbt package over two sync cycles. SCD2 support requires opting into the history profile.

| Pack | Schema replay | Provider contract | Complete extraction | Incremental convergence | Interrupted recovery | Upstream dbt | Independent financial parity | SCD2 supported | API revision |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [asana](#asana) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `1.0` |
| [attentive](#attentive) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v1` |
| [braze](#braze) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | - |
| [ga4](#ga4) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v1beta` |
| [github](#github) | offline_raw | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `2022-11-28` |
| [gong](#gong) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v2` |
| [google_ads](#google_ads) | duckdb_verified_typed | live_verified | live_uncapped_verified | unverified | unverified | not_applicable | unverified | true | `v24` |
| [google_search_console](#google_search_console) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v3` |
| [gorgias](#gorgias) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | - |
| [hubspot](#hubspot) | offline_raw | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v3` |
| [intercom](#intercom) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `2.19` |
| [jira](#jira) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `3` |
| [klaviyo](#klaviyo) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | ci_2cycle_verified | unverified | false | `2026-10-15` |
| [linear](#linear) | offline_raw | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | - |
| [loop_returns](#loop_returns) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v1` |
| [meta_ads](#meta_ads) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | true | `v27.0` |
| [notion](#notion) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `2026-03-11` |
| [okendo](#okendo) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `2025-02-01` |
| [pinterest_ads](#pinterest_ads) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | true | `v5` |
| [posthog](#posthog) | offline_raw | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | - |
| [postscript](#postscript) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v2` |
| [recharge](#recharge) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | true | `2021-11` |
| [salesforce](#salesforce) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v63.0` |
| [shipbob](#shipbob) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `1.0` |
| [shopify](#shopify) | duckdb_verified_typed | offline_verified | offline_only | offline_verified | offline_verified | ci_2cycle_verified | unverified | false | `2026-10` |
| [shopify_bulk](#shopify_bulk) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `2026-10` |
| [snapchat_ads](#snapchat_ads) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | true | `v1` |
| [stripe](#stripe) | duckdb_verified_typed | live_verified | live_uncapped_verified | offline_verified | unverified | ci_2cycle_verified | unverified | true | `2024-10-28.acacia` |
| [tiktok_ads](#tiktok_ads) | offline_raw | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v1.3` |
| [yotpo](#yotpo) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v1` |
| [zendesk](#zendesk) | duckdb_verified_typed | offline_fixture | offline_only | unverified | unverified | not_applicable | unverified | false | `v2` |

## asana

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `projects`, `tasks`, `users`.

Baseline: <https://fivetran.com/docs/connectors/applications/asana/connector-schema>

- Accepted deviation, custom field column growth: TASK exposes custom_* columns specific to each workspace. Keep custom_fields as a JSON array in the raw task and project a stable scalar set.
- Accepted deviation, deletion inferred from missing users: Fivetran treats users absent from its collection sources after a sync as deleted. Merge the visible directory by gid and keep unseen identities to preserve project owner and task assignee references.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `projects` | `project` | `id` | owner_id → users.id | current_state_only | Track archived. Keep absent projects. | Full read every sync | archived boolean (inferred), created_at varchar (inferred), id varchar (inferred), modified_at varchar (inferred), name varchar (inferred), owner_id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `tasks` | `task` | `project_id`, `id` | assignee_id → users.id, project_id → projects.id | current_state_only | Retain absent tasks. Reconcile removals separately. | Full read for every projects row | assignee_id varchar (inferred), completed boolean (inferred), created_at varchar (inferred), due_on varchar (inferred), id varchar (inferred), modified_at varchar (inferred), name varchar (inferred), project_id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `users` | `user` | `id` | - | current_state_only | Keep absent users despite visibility changes. | Full read every sync | email varchar (inferred), id varchar (inferred), name varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |

## attentive

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `subscribers`, `custom_attributes`, `events`.

Baseline: <https://fivetran.com/docs/connectors/applications/attentive>

- Accepted deviation, separate event tables: Attentive webhooks distinguish SMS and email event types. The preview expects normalized exports. Query both channels through one event view keyed by event ID with a timestamp watermark.
- Accepted deviation, contact details in subscriber joins: Subscriber attributes can contain personal details alongside phone numbers and email addresses. Join attributes and events by subscriber ID and tag contact fields and attribute values as PII.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `subscribers` | `subscriber` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | email varchar, id varchar, phone varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `custom_attributes` | `custom_attribute` | `id` | subscriber_id → subscribers.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id varchar, name varchar, subscriber_id varchar, value varchar | _fivetran_synced varchar from _archway_extracted_at |
| `events` | `event` | `id` | subscriber_id → subscribers.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | channel varchar, event_type varchar, id varchar, message_id varchar, subscriber_id varchar, timestamp timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |

## braze

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `campaigns`, `canvases`, `segments`, `campaign_analytics`.

Baseline: <https://fivetran.com/docs/connectors/applications/braze/connector-schema.md>

- Accepted deviation, versioned dimensions multiply joins: CAMPAIGN and CANVAS key versions by ID and update time. Joining campaign metrics by ID alone can multiply rows. Merge current dimensions by ID and retain the edit time separately. Campaign-day joins have one current match.
- Accepted deviation, channel-specific schema growth: CAMPAIGN and CANVAS enumerate separate flags for message channels. Use compact list responses and stable identity fields. Keep tags in raw JSON without a detail request per dimension.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `campaigns` | `campaign` | `id` | - | current_state_only | Include archived campaigns. Retain absent campaigns without inferring deletion. | Full read every sync | id varchar (inferred), is_api_campaign boolean (inferred), updated_at varchar (inferred), name varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `canvases` | `canvas` | `id` | - | current_state_only | Include archived canvases and keep the last observed status. | Incremental on last_edited with a 60-second lookback | id varchar (inferred), updated_at varchar (inferred), name varchar (inferred), status varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `segments` | `segment` | `id` | - | current_state_only | Keep missing segments. Disabling analytics tracking does not delete a segment. | Full read every sync | analytics_tracking_enabled boolean (inferred), id varchar (inferred), name varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `campaign_analytics` | `campaign_analytics` | `campaign_id`, `report_date` | campaign_id → campaigns.id | current_state_only | Merge the rolling seven-day window and keep previous days that fall outside it. | Full read for every campaigns row | conversions bigint (inferred), revenue double (inferred), report_date varchar (inferred), unique_recipients bigint (inferred), campaign_id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, time varchar from report_date |

## ga4

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `property_daily_metrics`, `traffic_acquisition`, `page_performance`, `ecommerce_items`.

Baseline: <https://fivetran.com/docs/connectors/applications/google-analytics-4/connector-schema.md>

- Accepted deviation, opaque report identifiers: GA4 report tables include a generated _fivetran_id alongside the property and date. Use one property per dataset and merge on the visible date and dimension keys. Expose the encoded key for compatibility.
- Accepted deviation, silent gaps after inactivity: Fivetran temporarily skips a report after 30 days without data for a property. Run all four reports on every sync and replace the previous 30 complete property days to pick up late events.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `property_daily_metrics` | `property_daily_metrics` | `date` | - | current_state_only | Replace the property's previous 30 complete local days with 30daysAgo..yesterday. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) | date date, active_users bigint, new_users bigint, total_users bigint, sessions bigint, engaged_sessions bigint, screen_page_views bigint, ecommerce_purchases bigint, purchase_revenue decimal(18,4), key_events double | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk |
| `traffic_acquisition` | `traffic_acquisition_session_source_medium_report` | `date`, `session_default_channel_group`, `session_source`, `session_medium`, `session_campaign_name` | - | current_state_only | Replace the property's previous 30 complete local days with 30daysAgo..yesterday. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) | date date, session_default_channel_group varchar, session_source varchar, session_medium varchar, session_campaign_name varchar, total_users bigint, new_users bigint, sessions bigint, engaged_sessions bigint, ecommerce_purchases bigint, purchase_revenue decimal(18,4), key_events double | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk |
| `page_performance` | `pages_path_report` | `date`, `page_path` | - | current_state_only | Replace the property's previous 30 complete local days with 30daysAgo..yesterday. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) | date date, page_path varchar, screen_page_views bigint, total_users bigint, event_count bigint, bounce_rate double, engagement_rate double | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk |
| `ecommerce_items` | `ecommerce_items_report` | `date`, `item_id`, `item_name`, `item_brand`, `item_category` | - | current_state_only | Replace the property's previous 30 complete local days with 30daysAgo..yesterday. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) | date date, item_id varchar, item_name varchar, item_brand varchar, item_category varchar, items_viewed bigint, items_added_to_cart bigint, items_purchased bigint, item_revenue decimal(18,4) | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk |

## github

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `repositories`, `issues`, `pull_requests`, `commits`.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `repositories` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON | - |
| `issues` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | raw JSON | - |
| `pull_requests` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON | - |
| `commits` | - | `sha` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on commit.committer.date with a 300-second lookback | raw JSON | - |

## gong

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `workspaces`, `users`, `calls`.

Baseline: <https://fivetran.com/docs/connectors/applications/gong/connector-schema.md>

- Accepted deviation, array order as identity: CALL_PARTICIPANT includes the array index in its primary key. Batch parties with calls. Key on call and participant IDs to survive reordering.
- Accepted deviation, broad exposure of sensitive fields: CALL exposes meeting and media URLs and USERS includes phone numbers. Skip media requests and limit scalar promotion to named fields. Restrict access to raw records that may contain contact details.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `workspaces` | `workspace` | `id` | - | current_state_only | Retain absent workspaces because permissions can change. | Full read every sync | description varchar (inferred), id varchar (inferred), name varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `users` | `users` | `id` | - | current_state_only | Retain absent users. Mark inactive users with active=false. | Full read every sync | active boolean (inferred), created_at varchar (inferred), email_address varchar (inferred), first_name varchar (inferred), id varchar (inferred), last_name varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created varchar from created_at |
| `calls` | `call` | `id` | primary_user_id → users.id, workspace_id → workspaces.id | current_state_only | Retain absent calls. Reconcile privacy removals separately. | Incremental on metaData.started with a 86400-second lookback | direction varchar (inferred), duration bigint (inferred), id varchar (inferred), primary_user_id varchar (inferred), scheduled_at varchar (inferred), started_at varchar (inferred), title varchar (inferred), workspace_id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, scheduled varchar from scheduled_at, started varchar from started_at |
| `call_parties` | `call_participant` | `call_id`, `id` | call_id → calls.id, user_id → users.id | current_state_only | Replace all participants of each returned call, removing missing participants. | Replace the positions of each returned calls row | affiliation varchar (inferred), email_address varchar (inferred), id varchar (inferred), name varchar (inferred), speaker_id varchar (inferred), user_id varchar (inferred), call_id varchar (inferred), _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, index bigint from _archway_array_index |

## google_ads

Contract evidence for 2027-01-01 UTC at `8f08733` comes from `v0.4.0 maintainer uncapped run (external), recorded in 0959834:docs/compatibility-matrix.json`. Exercised streams include `accounts`, `campaigns`, `ad_groups`, `ads`, `account_stats`, `campaign_stats`, `ad_group_stats`, `ad_stats`, `keyword_stats`.

Baseline: <https://fivetran.com/docs/connectors/applications/google-ads/connector-schema.md>

- Accepted deviation, ambiguous metric grain: CAMPAIGN_STATS uses a synthetic ID with date and customer. Merge each report on its resource IDs, reporting date and selected segments.
- Accepted deviation, latest-state joins require ranking: AD_HISTORY keys include updated_at alongside ad and ad group IDs. Merge on ad group and ad ID. Expose extraction time as the snapshot date.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `accounts` | `account_history` | `id` | - | current_state_only | Keep REMOVED when returned by GAQL. Keep rows absent from later responses. | Full read every sync | currency_code varchar, descriptive_name varchar, id bigint, status varchar, time_zone varchar | _fivetran_synced varchar from _archway_extracted_at, updated_at varchar from _archway_extracted_at, account_name varchar from descriptive_name |
| `campaigns` | `campaign_history` | `id` | customer_id → accounts.id | scd2_available | Keep REMOVED when returned by GAQL. Keep rows absent from later responses. | Full read every sync | advertising_channel_sub_type varchar, advertising_channel_type varchar, end_date date, id bigint, name varchar, serving_status varchar, start_date date, status varchar, customer_id bigint | _fivetran_synced varchar from _archway_extracted_at, updated_at varchar from _archway_extracted_at |
| `ad_groups` | `ad_group_history` | `id` | campaign_id → campaigns.id | scd2_available | Keep REMOVED when returned by GAQL. Keep rows absent from later responses. | Full read every sync | id bigint, name varchar, status varchar, ad_group_type varchar, campaign_id bigint | _fivetran_synced varchar from _archway_extracted_at, updated_at varchar from _archway_extracted_at, type varchar from ad_group_type |
| `ads` | `ad_history` | `ad_group_id`, `id` | ad_group_id → ad_groups.id | scd2_available | Keep REMOVED when returned by GAQL. Keep rows absent from later responses. | Full read every sync | ad_group_id bigint, display_url varchar, final_urls json, id bigint, name varchar, ad_type varchar, status varchar | _fivetran_synced varchar from _archway_extracted_at, updated_at varchar from _archway_extracted_at, type varchar from ad_type |
| `account_stats` | `account_stats` | `customer_id`, `date`, `device`, `ad_network_type` | customer_id → accounts.id | current_state_only | Replace the customer's previous 30 complete local days with GAQL LAST_30_DAYS. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) per customer_id | customer_id bigint, clicks bigint, conversions double, conversions_value double, cost_micros bigint, impressions bigint, interactions bigint, ad_network_type varchar, date date, device varchar | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk |
| `campaign_stats` | `campaign_stats` | `customer_id`, `campaign_id`, `date`, `device`, `ad_network_type` | campaign_id → campaigns.id, customer_id → accounts.id | current_state_only | Replace the customer's previous 30 complete local days with GAQL LAST_30_DAYS. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) per customer_id | campaign_id bigint, customer_id bigint, all_conversions double, all_conversions_value double, clicks bigint, conversions double, conversions_value double, cost_micros bigint, impressions bigint, interactions bigint, view_through_conversions bigint, ad_network_type varchar, date date, device varchar | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk, id bigint from campaign_id |
| `ad_group_stats` | `ad_group_stats` | `customer_id`, `campaign_id`, `ad_group_id`, `date`, `device`, `ad_network_type` | ad_group_id → ad_groups.id, campaign_id → campaigns.id, customer_id → accounts.id | current_state_only | Replace the customer's previous 30 complete local days with GAQL LAST_30_DAYS. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) per customer_id | ad_group_id bigint, campaign_id bigint, customer_id bigint, clicks bigint, conversions double, conversions_value double, cost_micros bigint, impressions bigint, ad_network_type varchar, date date, device varchar | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk, id bigint from ad_group_id |
| `ad_stats` | `ad_stats` | `customer_id`, `campaign_id`, `ad_group_id`, `ad_id`, `date`, `device`, `ad_network_type` | ad_group_id → ad_groups.id, ad_id → ads.id, campaign_id → campaigns.id, customer_id → accounts.id | current_state_only | Replace the customer's previous 30 complete local days with GAQL LAST_30_DAYS. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) per customer_id | ad_group_id bigint, ad_id bigint, campaign_id bigint, customer_id bigint, clicks bigint, conversions double, conversions_value double, cost_micros bigint, impressions bigint, ad_network_type varchar, date date, device varchar | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk |
| `keyword_stats` | `keyword_stats` | `customer_id`, `campaign_id`, `ad_group_id`, `criterion_id`, `date` | ad_group_id → ad_groups.id, campaign_id → campaigns.id, customer_id → accounts.id | current_state_only | Replace the customer's previous 30 complete local days with GAQL LAST_30_DAYS. An empty report clears only those dates. | Replace rows with date in [local_today - 30d, local_today) per customer_id | ad_group_id bigint, criterion_id bigint, match_type varchar, keyword_text varchar, campaign_id bigint, customer_id bigint, clicks bigint, conversions double, conversions_value double, cost_micros bigint, impressions bigint, date date | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk, ad_group_criterion_criterion_id bigint from criterion_id |

## google_search_console

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `search_analytics`.

Baseline: <https://fivetran.com/docs/connectors/applications/google-search-console/connector-schema.md>

- Accepted deviation, mixed report grains: KEYWORD_PAGE_REPORT includes site and search type in the key. Use one property per dataset and web results only. Merge on the five requested dimensions.
- Accepted deviation, fractional counts: The baseline declares clicks and impressions as doubles. Require integer counts and retain double precision for CTR and average position.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `search_analytics` | `keyword_page_report` | `report_date`, `query`, `page`, `device`, `country` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | clicks bigint, ctr double, impressions bigint, report_date date, query varchar, page varchar, device varchar, country varchar, position double | _fivetran_synced varchar from _archway_extracted_at, date date from report_date |

## gorgias

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `tickets`, `customers`, `messages`.

Baseline: <https://fivetran.com/docs/connectors/applications/gorgias/connector-schema>

- Accepted deviation, tag lookup: TICKET_TAG links tickets to tags by ID. Keep each tag name on its ticket link, including tags returned without an ID.
- Accepted deviation, sensitive message content: MESSAGE includes HTML, attachments and plain text. Project the plain text only and mark it as PII alongside ticket subjects and customer details.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `tickets` | `ticket` | `id` | customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | channel varchar, created_datetime timestamp with time zone, customer_id bigint, id bigint, status varchar, subject varchar, updated_datetime timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `ticket_tags` | `ticket_tag` | `ticket_id`, `name` | ticket_id → tickets.id | current_state_only | Replace tags for each returned ticket. | Replace the positions of each returned tickets row | id bigint, name varchar, ticket_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `customers` | `customer` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | email varchar, id bigint, name varchar, updated_datetime timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `messages` | `message` | `id` | ticket_id → tickets.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | body_text varchar, channel varchar, created_datetime timestamp with time zone, id bigint, ticket_id bigint | _fivetran_synced varchar from _archway_extracted_at |

## hubspot

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `contacts`, `companies`, `deals`, `line_items`.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `contacts` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON | - |
| `companies` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON | - |
| `deals` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON | - |
| `line_items` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON | - |

## intercom

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `contacts`, `conversation_index`, `conversations`, `companies`.

Baseline: <https://fivetran.com/docs/connectors/applications/intercom/connector-schema>

- Accepted deviation, unbounded conversation fields: CONVERSATION_HISTORY includes source and statistics column families and supports custom attributes. Promote only conversation identity, status, title and timestamps. Keep the full detail response as JSON.
- Accepted deviation, version-dependent joins: CONVERSATION_PART_HISTORY links parts to a conversation id and update timestamp. Use one current conversation row per id and refresh its returned parts together. Resolve the parent by conversation_id alone.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `contacts` | `contact_history` | `id` | - | current_state_only | The list omits hard deletes. Retain absent contacts. | Full read every sync | created_at varchar (inferred), email varchar (inferred), external_id varchar (inferred), id varchar (inferred), name varchar (inferred), role varchar (inferred), updated_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `conversation_index` | `conversation_index` | `id` | - | current_state_only | Only visible ids trigger requests. Retain absent ids. | Full read every sync | id varchar (inferred), updated_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `conversations` | `conversation_history` | `id` | id → conversation_index.id | current_state_only | Keep closed conversations. No delete webhooks. | Full read for every conversation_index row | created_at varchar (inferred), id varchar (inferred), open boolean (inferred), priority varchar (inferred), state varchar (inferred), title varchar (inferred), updated_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `conversation_parts` | `conversation_part_history` | `id` | conversation_id → conversations.id | current_state_only | Replace returned parts only for a complete collection. Refuse truncated responses. | Replace the positions of each returned conversations row | author_id varchar (inferred), author_type varchar (inferred), body varchar (inferred), created_at varchar (inferred), id varchar (inferred), part_type varchar (inferred), redacted boolean (inferred), updated_at varchar (inferred), conversation_id varchar (inferred), _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, conversation_updated_at varchar from _archway_cursor |
| `companies` | `company_history` | `id` | - | current_state_only | Keep absent companies. Userless ones may be hidden. | Full read every sync | company_id varchar (inferred), created_at varchar (inferred), id varchar (inferred), industry varchar (inferred), name varchar (inferred), updated_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |

## jira

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `projects`, `issues`, `issue_changelogs`, `users`.

Baseline: <https://fivetran.com/docs/connectors/applications/jira/connector-schema>

- Accepted deviation, field history loses event grouping: ISSUE_FIELD_HISTORY uses issue, field and time as its key. Keep the stable history id and original items array together. Page through the changelog endpoint for each issue.
- Accepted deviation, variable issue width: ISSUE exposes a system_fields_* family and references status by id. Project a bounded set of core fields plus status name. Keep all returned custom fields and nested objects in raw JSON.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `projects` | `project` | `id` | lead_id → users.id | current_state_only | Missing and inaccessible projects retain their last visible state. | Full read every sync | id varchar (inferred), key varchar (inferred), lead_id varchar (inferred), name varchar (inferred), project_type_key varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `issues` | `issue` | `id` | assignee_id → users.id, project_id → projects.id | current_state_only | Search returns visible issues. Preserve rows missing from later searches. | Full read every sync | assignee_id varchar (inferred), created_at varchar (inferred), project_id varchar (inferred), status_id varchar (inferred), status_name varchar (inferred), summary varchar (inferred), updated_at varchar (inferred), id varchar (inferred), key varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created varchar from created_at, status varchar from status_id, updated varchar from updated_at |
| `issue_changelogs` | `issue_changelog` | `issue_id`, `id` | author_id → users.id, issue_id → issues.id | current_state_only | Merge retains rows absent from later responses. | Full read for every issues row | author_id varchar (inferred), created_at varchar (inferred), id varchar (inferred), issue_id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, time varchar from created_at |
| `users` | `user` | `id` | - | current_state_only | Keep absent users. Track active for deactivation. | Full read every sync | id varchar (inferred), is_active boolean (inferred), name varchar (inferred), email varchar (inferred), time_zone varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |

## klaviyo

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `metrics`, `profiles`, `campaigns`, `campaign_messages`, `campaign_audiences`, `flows`, `lists`, `segments`, `events`.

Baseline: <https://fivetran.com/docs/connectors/applications/klaviyo/connector-schema.md>

- Accepted deviation, unbounded profile and event properties: Unpacked PERSON and EVENT properties introduce new columns as properties change. Keep custom properties in JSON and project a stable set of profile and event fields.
- Accepted deviation, ambiguous campaign attribution: EVENT.campaign_id uses $message, which can identify a campaign message instead. Read $attributed_message and $attributed_flow from event properties. Keep $message in JSON.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `metrics` | `metric` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at timestamp with time zone, integration_id varchar (inferred), integration_name varchar (inferred), name varchar (inferred), updated_at timestamp with time zone, id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, updated timestamp with time zone from updated_at |
| `profiles` | `person` | `id` | - | current_state_only | Profile removal has no list tombstone. Apply erasure requests separately. | Incremental on attributes.updated with a 300-second lookback | created_at timestamp with time zone, email varchar (inferred), external_id varchar (inferred), first_name varchar (inferred), last_name varchar (inferred), city varchar (inferred), country varchar (inferred), region varchar (inferred), timezone varchar (inferred), zip varchar (inferred), organization varchar (inferred), phone_number varchar (inferred), properties json, title varchar (inferred), updated_at timestamp with time zone, id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, state varchar from region, updated timestamp with time zone from updated_at |
| `campaigns` | `campaign` | `id` | - | current_state_only | Keep the archive flag on returned campaigns. Absence does not imply deletion. | Full read every sync | created_at timestamp with time zone, archived boolean, builder varchar (inferred), color varchar (inferred), description varchar (inferred), name varchar (inferred), send_settings json, scheduled_at timestamp with time zone, sent_at timestamp with time zone, status varchar, updated_at timestamp with time zone, id varchar (inferred), audience_ids json, message_ids json | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, scheduled timestamp with time zone from scheduled_at, updated timestamp with time zone from updated_at |
| `campaign_messages` | `campaign_message` | `id` | audience_id → campaign_audiences.id, campaign_id → campaigns.id | current_state_only | Merge the messages of every returned campaign. Absence does not imply deletion. | Full read for every campaigns row | created_at timestamp with time zone, name varchar (inferred), send_strategy varchar (inferred), send_time timestamp with time zone, send_times json, status varchar (inferred), tracking_options json, updated_at timestamp with time zone, id varchar (inferred), audience_id varchar (inferred), variation_ids json, campaign_id varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, updated timestamp with time zone from updated_at |
| `campaign_audiences` | `campaign_audience` | `id` | campaign_id → campaigns.id | current_state_only | Merge audiences of returned campaigns. Absence does not imply deletion. | Full read every sync | created_at timestamp with time zone, excluded_group_ids json, included_group_ids json, name varchar (inferred), priority bigint, updated_at timestamp with time zone, id varchar (inferred), campaign_id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, updated timestamp with time zone from updated_at |
| `flows` | `flow` | `id` | - | current_state_only | Retain missing flows and surface the archive flag on returned flows. | Full read every sync | archived boolean, created_at timestamp with time zone, name varchar (inferred), status varchar (inferred), trigger_type varchar (inferred), updated_at timestamp with time zone, id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, updated timestamp with time zone from updated_at |
| `lists` | `list` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at timestamp with time zone, name varchar (inferred), opt_in_process varchar (inferred), updated_at timestamp with time zone, id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, updated timestamp with time zone from updated_at |
| `segments` | `segment` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at timestamp with time zone, is_active boolean, is_starred boolean, name varchar (inferred), updated_at timestamp with time zone, id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, updated timestamp with time zone from updated_at |
| `events` | `event` | `id` | metric_id → metrics.id, profile_id → profiles.id | current_state_only | Keep past events by ID. The feed has no deletion marker. | Incremental on attributes.datetime with a 300-second lookback | occurred_at timestamp with time zone, event_properties json, flow_id varchar (inferred), campaign_id varchar (inferred), value decimal(18,4), timestamp bigint, uuid varchar (inferred), id varchar (inferred), metric_id varchar (inferred), profile_id varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, datetime timestamp with time zone from occurred_at, person_id varchar from profile_id, property_value decimal(18,4) from value, timestamp timestamp with time zone in view |

## linear

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `issues`, `projects`, `teams`, `cycles`.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `issues` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON | - |
| `projects` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON | - |
| `teams` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON | - |
| `cycles` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON | - |

## loop_returns

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `returns`.

Baseline: <https://docs.loopreturns.com/api-reference/latest/return-data/detailed-returns-list>

- Accepted deviation, nested exchanges: Loop lists returned items and exchanges in separate arrays on the same request. Keep two child tables so exchanges do not multiply returned lines.
- Accepted deviation, money as text: Loop reports return amounts as strings. Use exact decimals for refunds, fees, upsells and item prices. Keep the currency on each return.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `returns` | `return` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | currency varchar, handling_fee decimal(18,4), id varchar, order_id varchar, refund decimal(18,4), state varchar, total decimal(18,4), updated_at timestamp with time zone, upsell decimal(18,4) | _fivetran_synced varchar from _archway_extracted_at |
| `return_line_items` | `return_line_item` | `return_id`, `line_item_id` | return_id → returns.id | current_state_only | Replace line items for each returned request. | Replace the positions of each returned returns row | line_item_id varchar, price decimal(18,4), sku varchar, return_id varchar, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `return_exchanges` | `return_exchange` | `return_id`, `exchange_id` | return_id → returns.id | current_state_only | Replace exchanges for each returned request. | Replace the positions of each returned returns row | exchange_id varchar, exchange_order_id varchar, price decimal(18,4), sku varchar, return_id varchar, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |

## meta_ads

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `accounts`, `campaigns`, `ad_sets`, `creatives`, `ads`, `insights`.

Baseline: <https://fivetran.com/docs/connectors/applications/facebook-ads/connector-schema.md>

- Accepted deviation, duplicated totals after history joins: CAMPAIGN_HISTORY and AD_HISTORY use both ID and update time in their keys. Keep one current row per ID so daily insights join to one ad. History views expose only the latest state.
- Accepted deviation, duplicated spend after action joins: Joining actions and action values can multiply rows for a single ad and day. Keep both arrays on the daily ad row. Select each conversion by action type before calculating return on ad spend.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `accounts` | `account_history` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | account_id varchar (inferred), account_status bigint, created_time timestamp with time zone, currency varchar (inferred), id varchar (inferred), name varchar (inferred), timezone_name varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `campaigns` | `campaign_history` | `id` | - | scd2_available | Merge retains rows absent from later responses. | Full read every sync | account_id varchar (inferred), buying_type varchar (inferred), created_time timestamp with time zone, daily_budget bigint, effective_status varchar (inferred), id varchar (inferred), lifetime_budget bigint, name varchar (inferred), objective varchar (inferred), start_time timestamp with time zone, status varchar (inferred), stop_time timestamp with time zone, updated_time timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `ad_sets` | `ad_set_history` | `id` | campaign_id → campaigns.id | scd2_available | Merge retains rows absent from later responses. | Full read every sync | account_id varchar (inferred), bid_strategy varchar (inferred), billing_event varchar (inferred), campaign_id varchar (inferred), daily_budget bigint, effective_status varchar (inferred), end_time timestamp with time zone, id varchar (inferred), lifetime_budget bigint, name varchar (inferred), optimization_goal varchar (inferred), start_time timestamp with time zone, status varchar (inferred), updated_time timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `creatives` | `creative_history` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | account_id varchar (inferred), body varchar (inferred), call_to_action_type varchar (inferred), id varchar (inferred), name varchar (inferred), object_url varchar (inferred), title varchar (inferred), url_tags varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `ads` | `ad_history` | `id` | ad_set_id → ad_sets.id, campaign_id → campaigns.id, creative_id → creatives.id | scd2_available | Merge retains rows absent from later responses. | Full read every sync | account_id varchar (inferred), ad_set_id varchar (inferred), campaign_id varchar (inferred), created_time timestamp with time zone, creative_id varchar (inferred), effective_status varchar (inferred), id varchar (inferred), name varchar (inferred), status varchar (inferred), updated_time timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at, adset_id varchar from ad_set_id |
| `insights` | `basic_ad` | `date`, `ad_id` | ad_id → ads.id, ad_set_id → ad_sets.id, campaign_id → campaigns.id | current_state_only | Refresh the last 30 days of returned totals. Missing days are not tombstones. | Full read every sync | account_id varchar (inferred), action_values json, actions json, ad_id varchar (inferred), ad_name varchar (inferred), ad_set_id varchar (inferred), ad_set_name varchar (inferred), campaign_id varchar (inferred), clicks bigint, cpc decimal(18,4), cpm decimal(18,4), ctr double, date date, frequency double, impressions bigint, inline_link_clicks bigint, reach bigint, spend decimal(18,4) | _fivetran_synced varchar from _archway_extracted_at, _fivetran_id varchar from _archway_pk, adset_id varchar from ad_set_id, adset_name varchar from ad_set_name |

## notion

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `databases`, `pages`, `users`.

Baseline: <https://fivetran.com/docs/connectors/applications/notion/connector-schema>

- Accepted deviation, property-driven schema growth: PAGE exposes custom_* fields for workspace properties. Promote only page identity, authorship, relationships, trash state, URL and clocks. Preserve the returned properties object in raw JSON.
- Accepted deviation, ambiguous database joins: DATABASE has a composite database and data source key while PAGE lists only parent_database_id for that relationship. Expose parent_data_source_id alongside the database id so a page can join a single source in a multi-source database.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `databases` | `database` | `database_id`, `data_source_id` | created_by → users.id, last_edited_by → users.id | current_state_only | Track in_trash if available. Retain absent records. | Full read every sync | created_by varchar (inferred), created_at varchar (inferred), data_source_id varchar (inferred), in_trash boolean (inferred), last_edited_by varchar (inferred), updated_at varchar (inferred), database_id varchar (inferred), url varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created_time varchar from created_at, id varchar from database_id, last_edited_time varchar from updated_at |
| `pages` | `page` | `id` | created_by → users.id, last_edited_by → users.id, parent_data_source_id → databases.data_source_id, parent_database_id → databases.database_id, parent_page_id → pages.id | current_state_only | Track in_trash if available. Retain absent records. | Full read every sync | created_by varchar (inferred), created_at varchar (inferred), id varchar (inferred), in_trash boolean (inferred), last_edited_by varchar (inferred), updated_at varchar (inferred), parent_data_source_id varchar (inferred), parent_database_id varchar (inferred), parent_page_id varchar (inferred), parent_type varchar (inferred), url varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created_time varchar from created_at, last_edited_time varchar from updated_at |
| `users` | `users` | `id` | - | current_state_only | Keep absent users. The list omits tombstones. | Full read every sync | id varchar (inferred), name varchar (inferred), email varchar (inferred), type varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |

## okendo

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `reviews`, `questions`.

Baseline: <https://fivetran.com/docs/connectors/applications/okendo>

- Accepted deviation, repeated media: A review may contain multiple attachments of the same type. Key each attachment by review and array position and refresh the set when the review changes.
- Accepted deviation, customer details in product feedback: Reviews and questions include customer identity and free text. Tag names, email addresses, free text and media URLs as PII while retaining product IDs for analysis.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `reviews` | `review` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | body varchar, date_created timestamp with time zone, date_updated timestamp with time zone, id varchar, product_id varchar, rating bigint, reviewer_name varchar, reviewer_email varchar, is_verified boolean, title varchar | _fivetran_synced varchar from _archway_extracted_at |
| `review_media` | `review_media` | `review_id`, `_archway_array_index` | review_id → reviews.id | current_state_only | Replace all media for each returned review. | Replace the positions of each returned reviews row | media_type varchar, url varchar, review_id varchar, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, media_index bigint from _archway_array_index |
| `questions` | `question` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | body varchar, customer_email varchar, date_created timestamp with time zone, id varchar, product_id varchar | _fivetran_synced varchar from _archway_extracted_at |

## pinterest_ads

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `campaigns`, `ad_groups`, `ads`, `campaign_analytics_daily`.

Baseline: <https://fivetran.com/docs/connectors/applications/pinterest-ads>

- Accepted deviation, campaign report grain: Campaign reports can span accounts and reporting periods. The request omits the campaign_ids filter and date bounds. Merge by account, campaign and date without window deletes until you verify these parameters against a live account.
- Accepted deviation, mixed measurement units: Campaign analytics include decimal spend and fractional conversion credit alongside integer counts. Keep spend and conversion value as exact decimals, conversion credit as a double and bids as integer microunits.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `campaigns` | `campaign_history` | `id` | - | scd2_available | Merge retains rows absent from later responses. | Full read every sync | ad_account_id varchar, daily_spend_cap bigint, id varchar, name varchar, objective_type varchar, status varchar, updated_time timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `ad_groups` | `ad_group_history` | `id` | campaign_id → campaigns.id | scd2_available | Merge retains rows absent from later responses. | Full read every sync | bid_in_micro_currency bigint, campaign_id varchar, id varchar, name varchar, status varchar, updated_time timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `ads` | `ad_history` | `id` | ad_group_id → ad_groups.id | scd2_available | Merge retains rows absent from later responses. | Full read every sync | ad_group_id varchar, creative_type varchar, id varchar, name varchar, status varchar, updated_time timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `campaign_analytics_daily` | `campaign_report` | `ad_account_id`, `campaign_id`, `date` | campaign_id → campaigns.id | current_state_only | Merge by (ad_account_id, campaign_id, date). Retain rows absent from later reports. | Full read every sync | ad_account_id varchar, campaign_id varchar, clicks bigint, date date, impressions bigint, spend_in_dollar decimal(18,4), total_conversions double, total_conversion_value decimal(18,4) | _fivetran_synced varchar from _archway_extracted_at |

## posthog

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `events`, `persons`, `cohorts`.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `events` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on timestamp with a 300-second lookback | raw JSON | - |
| `persons` | - | `uuid` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON | - |
| `cohorts` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON | - |

## postscript

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `subscribers`, `campaigns`, `automations`, `events`.

Baseline: <https://developers.postscript.io/reference/get-subscribers>

- Accepted deviation, subscriber coverage: The subscribers endpoint defaults to promotional subscriptions. Request both transactional and promotional subscribers.
- Accepted deviation, contact details in joins: Subscriber records include phone numbers and email addresses. Mark both fields as PII and join events by subscriber ID.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `subscribers` | `subscriber` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | email varchar, id varchar, phone_number varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `campaigns` | `campaign` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id varchar, name varchar, revenue decimal(18,4), status varchar | _fivetran_synced varchar from _archway_extracted_at |
| `automations` | `automation` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id varchar, name varchar, status varchar | _fivetran_synced varchar from _archway_extracted_at |
| `events` | `event` | `id` | subscriber_id → subscribers.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at timestamp with time zone, id varchar, subscriber_id varchar, type varchar | _fivetran_synced varchar from _archway_extracted_at |

## recharge

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `customers`, `addresses`, `subscriptions`, `charges`, `orders`, `discounts`, `one_times`.

Baseline: <https://fivetran.com/docs/connectors/applications/recharge/connector-schema.md>

- Accepted deviation, property columns per merchant: SUBSCRIPTION and CHARGE_LINE_ITEM define open-ended property columns. Store property arrays as JSON so new merchant properties preserve the table schema.
- Accepted deviation, address duplication on charges: CHARGE includes separate billing and shipping names, telephone numbers and address columns. Join charges to customers and addresses by ID. Keep street addresses in raw JSON.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `customers` | `customer` | `id` | - | scd2_available | A missing customer remains stored until an explicit erasure. | Incremental on updated_at with a 300-second lookback | created_at timestamp with time zone, email varchar, external_customer_id varchar, first_name varchar, hash varchar, id bigint, last_name varchar, subscriptions_active_count bigint, subscriptions_total_count bigint, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `addresses` | `address` | `id` | customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | city varchar, country_code varchar, created_at timestamp with time zone, customer_id bigint, id bigint, province varchar, updated_at timestamp with time zone, zip varchar | _fivetran_synced varchar from _archway_extracted_at |
| `subscriptions` | `subscription` | `id` | address_id → addresses.id, customer_id → customers.id | scd2_available | Keep canceled subscriptions by status. Physical deletions require reconciliation. | Incremental on updated_at with a 300-second lookback | address_id bigint, cancellation_reason varchar, cancelled_at timestamp with time zone, charge_interval_frequency bigint, created_at timestamp with time zone, customer_id bigint, external_product_id varchar, external_variant_id varchar, id bigint, next_charge_scheduled_at date, order_interval_frequency bigint, order_interval_unit varchar, price decimal(18,4), product_title varchar, properties json, quantity bigint, sku varchar, status varchar, updated_at timestamp with time zone, variant_title varchar | _fivetran_synced varchar from _archway_extracted_at |
| `charges` | `charge` | `id` | address_id → addresses.id, customer_id → customers.id | current_state_only | Update charge status on replay. Absence does not imply deletion. | Incremental on updated_at with a 300-second lookback | address_id bigint, created_at timestamp with time zone, currency varchar, customer_id bigint, external_order_id varchar, id bigint, processed_at timestamp with time zone, scheduled_at date, status varchar, subtotal_price decimal(18,4), total_discounts decimal(18,4), total_price decimal(18,4), total_refunds decimal(18,4), total_tax decimal(18,4), charge_type varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at, type varchar from charge_type |
| `charge_line_items` | `charge_line_item` | `charge_id`, `_archway_array_index` | charge_id → charges.id | current_state_only | Replace the line positions of each returned parent, including reordered items. | Replace the positions of each returned charges row | properties json, purchase_item_id bigint, purchase_item_type varchar, quantity bigint, sku varchar, taxable boolean, title varchar, total_price decimal(18,4), unit_price decimal(18,4), variant_title varchar, charge_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, index bigint from _archway_array_index |
| `orders` | `order` | `id` | address_id → addresses.id, charge_id → charges.id, customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | address_id bigint, charge_id bigint, created_at timestamp with time zone, currency varchar, customer_id bigint, external_order_id varchar, id bigint, processed_at timestamp with time zone, scheduled_at date, status varchar, subtotal_price decimal(18,4), total_discounts decimal(18,4), total_price decimal(18,4), total_tax decimal(18,4), order_type varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at, type varchar from order_type |
| `order_line_items` | `order_line_item` | `order_id`, `_archway_array_index` | order_id → orders.id | current_state_only | Replace the line positions of each returned parent, including reordered items. | Replace the positions of each returned orders row | properties json, purchase_item_id bigint, quantity bigint, sku varchar, title varchar, total_price decimal(18,4), unit_price decimal(18,4), variant_title varchar, order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, index bigint from _archway_array_index |
| `discounts` | `discount` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | applies_to_product_type varchar, code varchar, created_at timestamp with time zone, ends_at timestamp with time zone, id bigint, starts_at timestamp with time zone, status varchar, times_used bigint, updated_at timestamp with time zone, usage_limits json, value decimal(18,4), value_type varchar | _fivetran_synced varchar from _archway_extracted_at |
| `one_times` | `one_time` | `id` | address_id → addresses.id, customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | address_id bigint, created_at timestamp with time zone, customer_id bigint, id bigint, next_charge_scheduled_at date, price decimal(18,4), product_title varchar, properties json, quantity bigint, sku varchar, updated_at timestamp with time zone, variant_title varchar | _fivetran_synced varchar from _archway_extracted_at |

## salesforce

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `accounts`, `contacts`, `opportunities`, `leads`.

Baseline: <https://fivetran.com/docs/connectors/applications/salesforce/connector-schema>

- Accepted deviation, wide account projections: ACCOUNT splits compound addresses into many billing and shipping columns. Use a bounded SOQL projection for account identity and segmentation. Omit street and location fields at the source.
- Accepted deviation, ambiguous change clocks: The ERD includes both last_modified_date and system_modstamp without distinguishing their role in replay. Keep both clocks in UTC and identify SystemModstamp as the replication watermark for each object.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `accounts` | `account` | `id` | - | current_state_only | Keep queryAll IsDeleted flags. Purges are invisible. | Full read every sync | created_at varchar (inferred), id varchar (inferred), industry varchar (inferred), is_deleted boolean (inferred), updated_at varchar (inferred), name varchar (inferred), system_modstamp_at varchar (inferred), type varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created_date varchar from created_at, _fivetran_deleted boolean from is_deleted, system_modstamp varchar from system_modstamp_at, last_modified_date varchar from updated_at |
| `contacts` | `contact` | `id` | account_id → accounts.id | current_state_only | Keep queryAll IsDeleted flags. Purges are invisible. | Full read every sync | account_id varchar (inferred), created_at varchar (inferred), email varchar (inferred), first_name varchar (inferred), id varchar (inferred), is_deleted boolean (inferred), updated_at varchar (inferred), last_name varchar (inferred), name varchar (inferred), system_modstamp_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created_date varchar from created_at, _fivetran_deleted boolean from is_deleted, system_modstamp varchar from system_modstamp_at, last_modified_date varchar from updated_at |
| `opportunities` | `opportunity` | `id` | account_id → accounts.id | current_state_only | Keep queryAll IsDeleted flags. Purges are invisible. | Full read every sync | account_id varchar (inferred), amount bigint (inferred), close_date varchar (inferred), created_at varchar (inferred), id varchar (inferred), is_closed boolean (inferred), is_deleted boolean (inferred), is_won boolean (inferred), updated_at varchar (inferred), name varchar (inferred), stage_name varchar (inferred), system_modstamp_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created_date varchar from created_at, _fivetran_deleted boolean from is_deleted, system_modstamp varchar from system_modstamp_at, last_modified_date varchar from updated_at |
| `leads` | `lead` | `id` | converted_account_id → accounts.id, converted_contact_id → contacts.id, converted_opportunity_id → opportunities.id | current_state_only | Keep queryAll IsDeleted flags. Purges are invisible. | Full read every sync | company varchar (inferred), converted_account_id varchar (inferred), converted_contact_id varchar (inferred), converted_opportunity_id varchar (inferred), created_at varchar (inferred), email varchar (inferred), id varchar (inferred), is_converted boolean (inferred), is_deleted boolean (inferred), updated_at varchar (inferred), name varchar (inferred), status varchar (inferred), system_modstamp_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at, created_date varchar from created_at, _fivetran_deleted boolean from is_deleted, system_modstamp varchar from system_modstamp_at, last_modified_date varchar from updated_at |

## shipbob

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `orders`, `shipments`, `inventory`, `products`.

Baseline: <https://developer.shipbob.com/v1.0/api/orders/get-orders>

- Accepted deviation, repeated product lines: ShipBob embeds products in an order array. A SKU can appear more than once. Use the position within the order to preserve repeated lines.
- Accepted deviation, order and shipment totals: An order has one financial total and can include multiple shipment invoices. Keep exact order and shipment amounts in separate tables linked by order ID.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `orders` | `order` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_date timestamp with time zone, total_price decimal(18,4), id bigint, order_number varchar, status varchar | _fivetran_synced varchar from _archway_extracted_at |
| `order_products` | `order_product` | `order_id`, `_archway_array_index` | order_id → orders.id, product_id → products.id | current_state_only | Replace product lines for each returned order. | Replace the positions of each returned orders row | product_id bigint, quantity bigint, sku varchar, unit_price decimal(18,4), order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, line_index bigint from _archway_array_index |
| `shipments` | `shipment` | `id` | order_id → orders.id | current_state_only | Merge retains rows absent from later responses. | Full read for every orders row | id bigint, invoice_amount decimal(18,4), invoice_currency_code varchar, shipping_cost decimal(18,4), status varchar, carrier varchar, order_id bigint | _fivetran_synced varchar from _archway_extracted_at |
| `inventory` | `inventory` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id bigint, name varchar, total_fulfillable_quantity bigint, total_onhand_quantity bigint | _fivetran_synced varchar from _archway_extracted_at |
| `products` | `product` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id bigint, name varchar, sku varchar, unit_price decimal(18,4) | _fivetran_synced varchar from _archway_extracted_at |

## shopify

Contract evidence for 2027-01-02 UTC at `ef981cb` comes from `crates/archway-data-rest/tests/shopify_certification.rs`. Exercised streams include `orders`, `order_line_items`, `order_sales_agreements`, `refunds`, `order_adjustments`.

Baseline: <https://fivetran.com/docs/connectors/applications/shopify/connector-schema.md>

- Accepted deviation, repeated money representations: ORDER and ORDER_LINE expose scalar prices and nested money sets. Use shop money for all amounts. Keep presentment currency separate and store prices as DECIMAL(18,4).
- Accepted deviation, graphql line ids in rest models: The dbt_shopify REST billing model casts the line ID to a number. Preserve the GraphQL ID in source tables. Expose the numeric portion as text in order_line and order_line_refund views.
- Accepted deviation, shop connection settings: The source schema describes tables independently of the shop connection. Set SHOPIFY_SHOP_DOMAIN. Existing custom apps use SHOPIFY_ACCESS_TOKEN with shopify. To switch shopify to 2026 client credentials, use the shopify_bulk oauth2_client_credentials auth block with token_header: "X-Shopify-Access-Token" and token_prefix: "".
- Accepted deviation, using the inventory item timestamp to detect stock changes: Inventory items and inventory levels have separate update timestamps. Run a full merge refresh of inventory_items and inventory_levels on every sync. Stock changes can advance InventoryLevel.updatedAt without changing InventoryItem.updatedAt. Keep both updated_at columns as timestamps.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `orders` | `order` | `id` | customer_id → customers.id | current_state_only | Keep cancellations with cancelled_at. Missing orders have no deletion signal. | Incremental on updatedAt with a 600-second lookback | cancel_reason varchar, cancelled_at timestamp with time zone, closed_at timestamp with time zone, confirmed boolean, created_at timestamp with time zone, currency varchar, current_subtotal_price decimal(18,4), current_total_discounts decimal(18,4), current_total_price decimal(18,4), current_total_tax decimal(18,4), customer_id bigint, financial_status varchar, fulfillment_status varchar, email varchar, id bigint, name varchar, note varchar, order_number bigint, presentment_currency varchar, processed_at timestamp with time zone, source_name varchar, subtotal_price decimal(18,4), tags json, taxes_included boolean, test boolean, total_discounts decimal(18,4), total_price decimal(18,4), total_refunded decimal(18,4), total_shipping_price decimal(18,4), total_tax decimal(18,4), updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at, number bigint from order_number, total_shipping_price_set json computed |
| `order_discount_codes` | `order_discount_code` | `order_id`, `_archway_array_index` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | code varchar, order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, index bigint from _archway_array_index |
| `transactions` | `transaction` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | amount decimal(18,4), currency varchar, created_at timestamp with time zone, error_code varchar, gateway varchar, id varchar, kind varchar, parent_id varchar, processed_at timestamp with time zone, status varchar, test boolean, order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `fulfillments` | `fulfillment` | `order_id`, `id` | location_id → locations.id, order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | created_at timestamp with time zone, display_status varchar, id varchar, location_id bigint, status varchar, tracking_company varchar, tracking_number varchar, tracking_url varchar, updated_at timestamp with time zone, order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `order_line_items` | `order_line` | `order_id`, `id` | order_id → orders.id, product_id → products.id, variant_id → product_variants.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | current_quantity bigint, discount_allocations json, fulfillment_status varchar, id varchar, gift_card boolean, name varchar, price decimal(18,4), product_id bigint, quantity bigint, requires_shipping boolean, sku varchar, tax_lines json, taxable boolean, title varchar, total_discount decimal(18,4), fulfillable_quantity bigint, variant_id bigint, variant_title varchar, vendor varchar, order_id bigint | _fivetran_synced varchar from _archway_extracted_at, index bigint computed |
| `order_shipping_lines` | `order_shipping_line` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | code varchar, discounted_price decimal(18,4), id varchar, price decimal(18,4), source varchar, tax_lines json, title varchar, order_id bigint | _fivetran_synced varchar from _archway_extracted_at |
| `order_sales_agreements` | `order_sales_agreement` | `id` | order_id → orders.id | current_state_only | Shopify never edits or deletes sales agreements or their sales. Later changes add new agreements. | Full read for every orders row | happened_at timestamp with time zone, id varchar, reason varchar, sales_has_next_page boolean, order_id bigint | _fivetran_synced varchar from _archway_extracted_at |
| `order_sales` | `order_sale` | `id` | agreement_id → order_sales_agreements.id, line_item_id → order_line_items.id | current_state_only | Shopify never edits or deletes sales agreements or their sales. Later changes add new agreements. | Replace the positions of each returned order_sales_agreements row | action_type varchar, id varchar, line_item_id varchar, line_type varchar, quantity bigint, total_amount decimal(18,4), currency_code varchar, total_discount_after_taxes decimal(18,4), total_discount_before_taxes decimal(18,4), total_tax_amount decimal(18,4), agreement_id varchar, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `refunds` | `refund` | `order_id`, `id` | order_id → orders.id | current_state_only | Merge retains rows absent from later responses. | Full read for every orders row | created_at timestamp with time zone, id varchar, note varchar, processed_at timestamp with time zone, total_refunded decimal(18,4), order_id bigint | _fivetran_synced varchar from _archway_extracted_at |
| `order_line_refunds` | `order_line_refund` | `refund_id`, `id` | order_line_id → order_line_items.id, refund_id → refunds.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | id varchar, order_line_id varchar, quantity bigint, restock_type varchar, subtotal decimal(18,4), total_tax decimal(18,4), refund_id varchar | _fivetran_synced varchar from _archway_extracted_at |
| `order_adjustments` | `order_adjustment` | `refund_id`, `id` | refund_id → refunds.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | amount decimal(18,4), id varchar, reason varchar, tax_amount decimal(18,4), refund_id varchar | _fivetran_synced varchar from _archway_extracted_at, order_id bigint computed, kind varchar computed |
| `refund_shipping_lines` | `refund_shipping_line` | `refund_id`, `id` | refund_id → refunds.id, shipping_line_id → order_shipping_lines.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | created_at timestamp with time zone, id varchar, shipping_line_id varchar, subtotal decimal(18,4), total_tax decimal(18,4), refund_id varchar | _fivetran_synced varchar from _archway_extracted_at |
| `customers` | `customer` | `id` | - | current_state_only | Keep absent customers. Process customer erasure requests separately. | Incremental on updatedAt with a 600-second lookback | total_spent decimal(18,4), currency varchar, created_at timestamp with time zone, email varchar, phone varchar, email_marketing_state varchar, first_name varchar, last_name varchar, id bigint, orders_count bigint, state varchar, tags json, tax_exempt boolean, updated_at timestamp with time zone, verified_email boolean | _fivetran_synced varchar from _archway_extracted_at, email_marketing_consent_state varchar from email_marketing_state |
| `products` | `product` | `id` | - | current_state_only | Preserve archived products by status. Missing products remain stored. | Incremental on updatedAt with a 600-second lookback | created_at timestamp with time zone, handle varchar, id bigint, product_type varchar, published_at timestamp with time zone, status varchar, tags json, title varchar, updated_at timestamp with time zone, vendor varchar | _fivetran_synced varchar from _archway_extracted_at |
| `product_variants` | `product_variant` | `product_id`, `id` | inventory_item_id → inventory_items.id, product_id → products.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | barcode varchar, compare_at_price decimal(18,4), created_at timestamp with time zone, inventory_item_id bigint, inventory_quantity bigint, id bigint, position bigint, price decimal(18,4), sku varchar, taxable boolean, title varchar, updated_at timestamp with time zone, product_id bigint | _fivetran_synced varchar from _archway_extracted_at |
| `locations` | `location` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | city varchar, country_code varchar, province varchar, is_active boolean, id bigint, name varchar | _fivetran_synced varchar from _archway_extracted_at, active boolean from is_active |
| `inventory_items` | `inventory_item` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at timestamp with time zone, id bigint, requires_shipping boolean, sku varchar, tracked boolean, cost decimal(18,4), currency varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at, unit_cost_amount decimal(18,4) from cost, unit_cost_currency_code varchar from currency |
| `inventory_levels` | `inventory_level` | `inventory_item_id`, `id` | inventory_item_id → inventory_items.id, location_id → locations.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | id varchar, location_id bigint, quantities json, updated_at timestamp with time zone, inventory_item_id bigint | _fivetran_synced varchar from _archway_extracted_at |
| `collections` | `collection` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Incremental on updatedAt with a 600-second lookback | handle varchar, id bigint, title varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `abandoned_checkouts` | `abandoned_checkout` | `id` | customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Incremental on updatedAt with a 600-second lookback | completed_at timestamp with time zone, created_at timestamp with time zone, customer_id bigint, id varchar, subtotal_price decimal(18,4), total_discounts decimal(18,4), total_price decimal(18,4), currency varchar, total_tax decimal(18,4), updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `order_tag` | `order_tag` from `order` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | _fivetran_synced varchar, index bigint, order_id bigint, value varchar | - |
| `discount_allocation` | `discount_allocation` from `order_line` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | _fivetran_synced varchar, index bigint, order_line_id varchar, discount_application_index bigint, amount decimal(18,4), amount_set_shop_money_currency_code varchar | - |
| `tax_line` | `tax_line` from `order_line` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | _fivetran_synced varchar, index bigint, order_line_id varchar, title varchar, rate double, price decimal(18,4) | - |
| `order_shipping_tax_line` | `order_shipping_tax_line` from `order_shipping_line` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | _fivetran_synced varchar, index bigint, order_shipping_line_id varchar, title varchar, rate double, price decimal(18,4) | - |
| `customer_tag` | `customer_tag` from `customer` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | _fivetran_synced varchar, index bigint, customer_id bigint, value varchar | - |
| `product_tag` | `product_tag` from `product` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | _fivetran_synced varchar, index bigint, product_id bigint, value varchar | - |
| `inventory_quantity` | `inventory_quantity` from `inventory_level` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | _fivetran_synced varchar, index bigint, inventory_level_id varchar, inventory_item_id bigint, id varchar, name varchar, quantity bigint, updated_at timestamp with time zone | - |

## shopify_bulk

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `orders`.

Baseline: <https://fivetran.com/docs/connectors/applications/shopify/connector-schema.md>

- Accepted deviation, repeated money representations: ORDER and ORDER_LINE expose scalar prices and nested money sets. Use shop money for all amounts. Keep presentment currency separate and store prices as DECIMAL(18,4).
- Accepted deviation, graphql line ids in rest models: The dbt_shopify REST billing model casts the line ID to a number. Preserve the GraphQL ID in source tables. Expose the numeric portion as text in order_line and order_line_refund views.
- Accepted deviation, shop connection settings: The source schema describes tables independently of the shop connection. Set SHOPIFY_SHOP_DOMAIN. Existing custom apps use SHOPIFY_ACCESS_TOKEN with shopify. To switch shopify to 2026 client credentials, use the shopify_bulk oauth2_client_credentials auth block with token_header: "X-Shopify-Access-Token" and token_prefix: "".

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `orders` | `order` | `id` | - | current_state_only | Keep cancellations with cancelled_at. Missing orders have no deletion signal. | Full read every sync | cancel_reason varchar, cancelled_at timestamp with time zone, closed_at timestamp with time zone, confirmed boolean, created_at timestamp with time zone, currency varchar, current_subtotal_price decimal(18,4), current_total_discounts decimal(18,4), current_total_price decimal(18,4), current_total_tax decimal(18,4), customer_id bigint, financial_status varchar, fulfillment_status varchar, email varchar, id bigint, name varchar, note varchar, order_number bigint, presentment_currency varchar, processed_at timestamp with time zone, source_name varchar, subtotal_price decimal(18,4), tags json, taxes_included boolean, test boolean, total_discounts decimal(18,4), total_price decimal(18,4), total_refunded decimal(18,4), total_shipping_price decimal(18,4), total_tax decimal(18,4), updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at, number bigint from order_number, total_shipping_price_set json computed |
| `order_line_items` | `order_line` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace lines for each returned order. Reject incomplete line collections. | Replace the positions of each returned orders row | current_quantity bigint, discount_allocations json, fulfillment_status varchar, id varchar, gift_card boolean, name varchar, price decimal(18,4), product_id bigint, quantity bigint, requires_shipping boolean, sku varchar, tax_lines json, taxable boolean, title varchar, total_discount decimal(18,4), fulfillable_quantity bigint, variant_id bigint, variant_title varchar, vendor varchar, order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, index bigint from _archway_array_index |
| `order_shipping_lines` | `order_shipping_line` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | code varchar, discounted_price decimal(18,4), id varchar, price decimal(18,4), source varchar, tax_lines json, title varchar, order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `transactions` | `transaction` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | amount decimal(18,4), currency varchar, created_at timestamp with time zone, error_code varchar, gateway varchar, id varchar, kind varchar, parent_id varchar, processed_at timestamp with time zone, status varchar, test boolean, order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `refunds` | `refund` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | created_at timestamp with time zone, id varchar, note varchar, processed_at timestamp with time zone, total_refunded decimal(18,4), order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `order_line_refunds` | `order_line_refund` | `refund_id`, `id` | order_id → orders.id, order_line_id → order_line_items.id, refund_id → refunds.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | id varchar, order_line_id varchar, quantity bigint, refund_id varchar, restock_type varchar, subtotal decimal(18,4), total_tax decimal(18,4), order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `order_adjustments` | `order_adjustment` | `refund_id`, `id` | order_id → orders.id, refund_id → refunds.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | amount decimal(18,4), id varchar, reason varchar, refund_id varchar, tax_amount decimal(18,4), order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, kind varchar computed |
| `refund_shipping_lines` | `refund_shipping_line` | `refund_id`, `id` | order_id → orders.id, refund_id → refunds.id, shipping_line_id → order_shipping_lines.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | created_at timestamp with time zone, id varchar, refund_id varchar, shipping_line_id varchar, subtotal decimal(18,4), total_tax decimal(18,4), order_id bigint, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |

## snapchat_ads

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `campaigns`, `ad_squads`, `ads`, `campaign_stats_daily`.

Baseline: <https://fivetran.com/docs/connectors/applications/snapchat-ads>

- Accepted deviation, nested campaign time series: Snapchat groups daily intervals under each campaign. The preview expects flattened daily rows and omits date bounds. Merge by account, campaign and date without window deletes until you verify the date parameters against a live account.
- Accepted deviation, ambiguous spend units: Spend and purchase value use microunits alongside whole counts of purchases and swipes. Expose both amounts as integer columns with a _micro suffix so queries can convert units once after aggregation.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `campaigns` | `campaign_history` | `id` | - | scd2_available | Merge retains rows absent from later responses. | Full read every sync | ad_account_id varchar, daily_budget_micro bigint, id varchar, name varchar, objective varchar, status varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `ad_squads` | `ad_squad_history` | `id` | campaign_id → campaigns.id | scd2_available | Merge retains rows absent from later responses. | Full read every sync | bid_micro bigint, campaign_id varchar, id varchar, name varchar, status varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `ads` | `ad_history` | `id` | ad_squad_id → ad_squads.id | scd2_available | Merge retains rows absent from later responses. | Full read every sync | ad_squad_id varchar, creative_id varchar, id varchar, name varchar, status varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `campaign_stats_daily` | `campaign_daily_report` | `ad_account_id`, `campaign_id`, `date` | campaign_id → campaigns.id | current_state_only | Merge by (ad_account_id, campaign_id, date). Retain rows absent from later reports. | Full read every sync | ad_account_id varchar, campaign_id varchar, date date, conversion_purchases bigint, conversion_purchases_value_micro bigint, impressions bigint, spend_micro bigint, swipes bigint | _fivetran_synced varchar from _archway_extracted_at |

## stripe

Contract evidence for 2027-01-01 UTC at `8f08733` comes from `v0.4.0 maintainer uncapped run (external), recorded in 0959834:docs/compatibility-matrix.json`. Exercised streams include `customers`, `products`, `prices`, `balance_transactions`, `payment_intents`, `charges`, `refunds`, `payouts`, `disputes`, `invoices`, `invoice_line_items`, `subscriptions`, `subscription_items`, `credit_notes`.

Baseline: <https://fivetran.com/docs/connectors/applications/stripe/connector-schema.md>

- Accepted deviation, filtering mutable stripe objects by creation time: Invoice and subscription records include status and line items that can change after creation. Archway merges mutable objects and their items on every sync to capture later payments, refunds and cancellations. Only balance_transactions uses created[gte], with a 90-day lookback extended automatically for unresolved financial objects.
- Accepted deviation, wide billing records: CHARGE flattens billing details and shipping fields alongside payment amounts. Project payment amounts and accounting keys. Keep billing and shipping addresses in raw JSON.
- Accepted deviation, coupled invoice tables: Fivetran groups invoice, discount, tax, product and price tables for selection. Page through each invoice's lines and join prices and products by ID.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `customers` | `customer` | `id` | - | scd2_available | List results omit deleted customers. Retain the last observation. | Full read every sync | balance bigint, created_at timestamp with time zone, currency varchar, delinquent boolean, description varchar, email varchar, id varchar, metadata json, name varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at |
| `products` | `product` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | active boolean, created_at timestamp with time zone, description varchar, id varchar, metadata json, name varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, updated timestamp with time zone from updated_at |
| `prices` | `price` | `id` | product_id → products.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | active boolean, billing_scheme varchar, created_at timestamp with time zone, currency varchar, id varchar, metadata json, product_id varchar, recurring_interval varchar, recurring_interval_count bigint, price_type varchar, unit_amount bigint | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, type varchar from price_type |
| `balance_transactions` | `balance_transaction` | `id` | - | current_state_only | Revisit transactions created in the last 90 days so pending funds converge to available. Widen to the oldest unresolved financial object, up to 3650 days before the newest transaction. | Incremental on created with a 7776000-second lookback | amount bigint, available_on timestamp with time zone, created_at timestamp with time zone, currency varchar, description varchar, fee bigint, id varchar, net bigint, reporting_category varchar, source varchar, status varchar, txn_type varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, type varchar from txn_type |
| `balance_transaction_fees` | `fee` | `balance_transaction_id`, `_archway_array_index` | balance_transaction_id → balance_transactions.id | current_state_only | Replace the fee positions of each returned balance transaction. | Replace the positions of each returned balance_transactions row | amount bigint, application varchar, currency varchar, description varchar, fee_type varchar, balance_transaction_id varchar, _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at, index bigint from _archway_array_index, type varchar from fee_type |
| `payment_intents` | `payment_intent` | `id` | customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | amount bigint, amount_received bigint, capture_method varchar, created_at timestamp with time zone, currency varchar, customer_id varchar, description varchar, id varchar, metadata json, status varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at |
| `charges` | `charge` | `id` | balance_transaction_id → balance_transactions.id, customer_id → customers.id, invoice_id → invoices.id, payment_intent_id → payment_intents.id | current_state_only | Keep refunded charges and their refunded amount. | Full read every sync | amount bigint, amount_refunded bigint, balance_transaction_id varchar, captured boolean, created_at timestamp with time zone, currency varchar, customer_id varchar, description varchar, failure_code varchar, failure_message varchar, id varchar, invoice_id varchar, livemode boolean, metadata json, paid boolean, payment_intent_id varchar, refunded boolean, status varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at |
| `refunds` | `refund` | `id` | balance_transaction_id → balance_transactions.id, charge_id → charges.id, payment_intent_id → payment_intents.id | current_state_only | Read in full every sync, so pending refunds converge to succeeded or failed. | Full read every sync | amount bigint, balance_transaction_id varchar, charge_id varchar, created_at timestamp with time zone, currency varchar, id varchar, metadata json, payment_intent_id varchar, reason varchar, status varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at |
| `payouts` | `payout` | `id` | balance_transaction_id → balance_transactions.id | current_state_only | Read in full every sync, so in-transit payouts converge to paid or failed. | Full read every sync | amount bigint, arrival_date timestamp with time zone, automatic boolean, balance_transaction_id varchar, created_at timestamp with time zone, currency varchar, id varchar, metadata json, method varchar, status varchar, payout_type varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, type varchar from payout_type |
| `disputes` | `dispute` | `id` | charge_id → charges.id, payment_intent_id → payment_intents.id | current_state_only | Read in full every sync, so a dispute won or lost months after creation converges by id. | Full read every sync | amount bigint, charge_id varchar, created_at timestamp with time zone, currency varchar, id varchar, is_charge_refundable boolean, metadata json, payment_intent_id varchar, reason varchar, status varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at |
| `invoices` | `invoice` | `id` | charge_id → charges.id, customer_id → customers.id, payment_intent_id → payment_intents.id, subscription_id → subscriptions.id | current_state_only | Preserve void invoices by status. Deleted drafts have no list tombstone. | Full read every sync | amount_due bigint, amount_paid bigint, amount_remaining bigint, attempt_count bigint, attempted boolean, billing_reason varchar, charge_id varchar, collection_method varchar, created_at timestamp with time zone, currency varchar, customer_id varchar, due_date timestamp with time zone, id varchar, metadata json, number varchar, paid boolean, payment_intent_id varchar, period_end timestamp with time zone, period_start timestamp with time zone, status varchar, subscription_id varchar, subtotal bigint, tax bigint, total bigint | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at |
| `invoice_line_items` | `invoice_line_item` | `invoice_id`, `id` | invoice_id → invoices.id, price_id → prices.id | current_state_only | Merge retains rows absent from later responses. | Full read for every invoices row | amount bigint, currency varchar, description varchar, discountable boolean, id varchar, period_end timestamp with time zone, period_start timestamp with time zone, price_id varchar, proration boolean, quantity bigint, line_type varchar, invoice_id varchar | _fivetran_synced varchar from _archway_extracted_at, unique_id varchar from id, type varchar from line_type |
| `subscriptions` | `subscription_history` | `id` | customer_id → customers.id | scd2_available | Include canceled subscriptions and retain their final status when observed. | Full read every sync | cancel_at_period_end boolean, canceled_at timestamp with time zone, collection_method varchar, created_at timestamp with time zone, currency varchar, current_period_end timestamp with time zone, current_period_start timestamp with time zone, customer_id varchar, ended_at timestamp with time zone, id varchar, livemode boolean, metadata json, start_date timestamp with time zone, status varchar, trial_end timestamp with time zone, trial_start timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at |
| `subscription_items` | `subscription_item` | `subscription_id`, `id` | price_id → prices.id, subscription_id → subscriptions.id | current_state_only | Merge retains rows absent from later responses. | Full read for every subscriptions row | created_at timestamp with time zone, id varchar, metadata json, price_id varchar, quantity bigint, subscription_id varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, plan_id varchar from price_id |
| `credit_notes` | `credit_note` | `id` | customer_id → customers.id, invoice_id → invoices.id, refund_id → refunds.id | current_state_only | Read in full every sync, so voided credit notes converge by status. | Full read every sync | amount bigint, created_at timestamp with time zone, currency varchar, customer_id varchar, id varchar, invoice_id varchar, metadata json, number varchar, reason varchar, refund_id varchar, status varchar, subtotal bigint, credit_note_type varchar | _fivetran_synced varchar from _archway_extracted_at, created timestamp with time zone from created_at, type varchar from credit_note_type |

## tiktok_ads

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `campaigns`, `adgroups`, `ads`, `integrated_reports`.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `campaigns` | - | `campaign_id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON | - |
| `adgroups` | - | `adgroup_id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON | - |
| `ads` | - | `ad_id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON | - |
| `integrated_reports` | - | `dimensions.campaign_id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON | - |

## yotpo

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `products`, `reviews`, `review_comments`.

Baseline: <https://fivetran.com/docs/connectors/applications/yotpo>

- Accepted deviation, inline review replies: The review schema includes a comment on the review itself. Store each reply by ID with its timestamp and review ID so several replies do not duplicate a score.
- Accepted deviation, reviewer contact details: The review exposes user_email alongside ratings and free text. Tag reviewer email, review text and comments as PII while keeping the user_email alias for existing queries.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `products` | `product` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id bigint, name varchar, price decimal(18,4), sku varchar, updated_at timestamp with time zone | _fivetran_synced varchar from _archway_extracted_at |
| `reviews` | `review` | `id` | product_id → products.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | content varchar, created_at timestamp with time zone, id bigint, product_id bigint, score bigint, sentiment double, title varchar, updated_at timestamp with time zone, reviewer_email varchar, verified_buyer boolean | _fivetran_synced varchar from _archway_extracted_at, user_email varchar from reviewer_email |
| `review_comments` | `review_comment` | `id` | review_id → reviews.id | current_state_only | Merge retains rows absent from later responses. | Full read for every reviews row | content varchar, created_at timestamp with time zone, id bigint, review_id bigint | _fivetran_synced varchar from _archway_extracted_at |

## zendesk

Contract evidence for offline fixtures without a pinned run comes from `crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials`. Exercised streams include `tickets`, `users`, `organizations`.

Baseline: <https://fivetran.com/docs/connectors/applications/zendesk/connector-schema>

- Accepted deviation, synthetic ticket history: Fivetran creates a TICKET_FIELD_HISTORY entry when it detects a deletion without a source audit event. Keep observed ticket status and state the missing-delete limitation. Never invent an audit event or time.
- Accepted deviation, personal data in broad projections: The USER schema exposes phone, notes and other profile details as ordinary columns. Limit promoted identity fields to name and email. Mark them in the audit and restrict access to raw JSON separately.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `tickets` | `ticket` | `id` | assignee_id → users.id, organization_id → organizations.id, requester_id → users.id | current_state_only | Keep the last ticket status. Missing tickets do not imply deletion. | Full read every sync | assignee_id bigint (inferred), created_at varchar (inferred), id bigint (inferred), organization_id bigint (inferred), priority varchar (inferred), requester_id bigint (inferred), status varchar (inferred), subject varchar (inferred), updated_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `ticket_tags` | `ticket_tag` | `ticket_id`, `tag` | ticket_id → tickets.id | current_state_only | Replace tags on returned tickets. Drop missing pairs. | Replace the positions of each returned tickets row | tag varchar (inferred), ticket_id bigint (inferred), _archway_array_index bigint | _fivetran_synced varchar from _archway_extracted_at |
| `users` | `user` | `id` | organization_id → organizations.id | current_state_only | Record active when returned. Keep users absent from the list. | Full read every sync | active boolean (inferred), created_at varchar (inferred), email varchar (inferred), id bigint (inferred), name varchar (inferred), organization_id bigint (inferred), role varchar (inferred), updated_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
| `organizations` | `organization` | `id` | - | current_state_only | Retain absent organizations. | Full read every sync | created_at varchar (inferred), id bigint (inferred), name varchar (inferred), updated_at varchar (inferred) | _fivetran_synced varchar from _archway_extracted_at |
