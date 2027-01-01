# Compatibility matrix

Generated from the built-in packs (`archway.compatibility-matrix/1`). Do not edit by hand: run `ARCHWAY_UPDATE_COMPAT_MATRIX=1 cargo test -p archway-data-rest --test w6c_compat_matrix` and commit both files. The [JSON version](compatibility-matrix.json) lists every column with its type.

## Deviations in every pack

- No compatibility view emits _fivetran_deleted. Rows a provider stops returning stay in merge tables; compare parity on _fivetran_deleted = false on the Fivetran side.
- _fivetran_synced is the Archway extraction time (_archway_extracted_at), not Fivetran's sync time.
- Default packs keep one current row per key. Fivetran HISTORY-mode tables need the scd2_history profile (or write_disposition "scd2" on the stream); versions start at the first scd2 sync and are bounded by extraction time.
- Report windows delete by UTC date. Google Ads (GAQL LAST_30_DAYS) and GA4 (30daysAgo..yesterday) request 30 local days and replace the last 29 UTC days, the widest cutoff that stays inside the request for every time zone. The oldest local day is merged, not replaced, for accounts and properties at or west of UTC.

## Packs

| Pack | Certification | Schema | Compatibility views | Tables | SCD2 profile |
| --- | --- | --- | --- | --- | --- |
| [asana](#asana) | offline_typed | `archway.rest-source/2` | `asana_fivetran` | 3 | - |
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
| [klaviyo](#klaviyo) | upstream_dbt_ci | `archway.rest-source/2` | `klaviyo_fivetran` | 7 | - |
| [linear](#linear) | offline_raw | `archway.rest-source/1` | - | 4 | - |
| [loop_returns](#loop_returns) | preview | `archway.rest-source/2` | `loop_returns_fivetran` | 3 | - |
| [meta_ads](#meta_ads) | offline_typed | `archway.rest-source/2` | `meta_ads_fivetran` | 6 | `campaigns`, `ad_sets`, `ads` |
| [notion](#notion) | offline_typed | `archway.rest-source/2` | `notion_fivetran` | 3 | - |
| [posthog](#posthog) | offline_raw | `archway.rest-source/1` | - | 3 | - |
| [postscript](#postscript) | preview | `archway.rest-source/2` | `postscript_fivetran` | 4 | - |
| [recharge](#recharge) | offline_typed | `archway.rest-source/2` | `recharge_fivetran` | 9 | `customers`, `subscriptions` |
| [salesforce](#salesforce) | offline_typed | `archway.rest-source/2` | `salesforce_fivetran` | 4 | - |
| [shipbob](#shipbob) | preview | `archway.rest-source/2` | `shipbob_fivetran` | 5 | - |
| [shopify](#shopify) | upstream_dbt_ci | `archway.rest-source/2` | `shopify_fivetran` | 25 | - |
| [shopify_bulk](#shopify_bulk) | offline_typed | `archway.rest-source/2` | `shopify_bulk_fivetran` | 2 | - |
| [stripe](#stripe) | upstream_dbt_ci | `archway.rest-source/2` | `stripe_fivetran` | 15 | `customers`, `subscriptions` |
| [tiktok_ads](#tiktok_ads) | offline_raw | `archway.rest-source/1` | - | 4 | - |
| [zendesk](#zendesk) | offline_typed | `archway.rest-source/2` | `zendesk_fivetran` | 4 | - |

## asana

Baseline: <https://fivetran.com/docs/connectors/applications/asana/connector-schema>

- Accepted deviation, custom field column growth: TASK exposes custom_* columns specific to each workspace. Keep custom_fields as a JSON array in the raw task and project a stable scalar set.
- Accepted deviation, deletion inferred from missing users: Fivetran treats users absent from its collection sources after a sync as deleted. Merge the visible directory by gid and keep unseen identities to preserve project owner and task assignee references.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `projects` | `project` | `id` | owner_id → users.id | current_state_only | Track archived. Keep absent projects. | Full read every sync | archived, created_at, id, modified_at, name, owner_id |
| `tasks` | `task` | `project_id`, `id` | assignee_id → users.id, project_id → projects.id | current_state_only | Retain absent tasks. Reconcile removals separately. | Full read for every projects row | assignee_id, completed, created_at, due_on, id, modified_at, name, project_id |
| `users` | `user` | `id` | - | current_state_only | Keep absent users despite visibility changes. | Full read every sync | email, id, name |

## braze

Baseline: <https://fivetran.com/docs/connectors/applications/braze/connector-schema.md>

- Accepted deviation, versioned dimensions multiply joins: CAMPAIGN and CANVAS key versions by ID and update time. Joining campaign metrics by ID alone can multiply rows. Merge current dimensions by ID and retain the edit time separately. Campaign-day joins have one current match.
- Accepted deviation, channel-specific schema growth: CAMPAIGN and CANVAS enumerate separate flags for message channels. Use compact list responses and stable identity fields. Keep tags in raw JSON without a detail request per dimension.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `campaigns` | `campaign` | `id` | - | current_state_only | Include archived campaigns. Retain absent campaigns without inferring deletion. | Full read every sync | id, is_api_campaign, updated_at, name |
| `canvases` | `canvas` | `id` | - | current_state_only | Include archived canvases and keep the last observed status. | Incremental on last_edited with a 60-second lookback | id, updated_at, name, status |
| `segments` | `segment` | `id` | - | current_state_only | Keep missing segments. Disabling analytics tracking does not delete a segment. | Full read every sync | analytics_tracking_enabled, id, name |
| `campaign_analytics` | `campaign_analytics` | `campaign_id`, `report_date` | campaign_id → campaigns.id | current_state_only | Merge the rolling seven-day window and keep previous days that fall outside it. | Full read for every campaigns row | conversions, revenue, report_date (as time), unique_recipients, campaign_id |

## ga4

Baseline: <https://fivetran.com/docs/connectors/applications/google-analytics-4/connector-schema.md>

- Accepted deviation, opaque report identifiers: GA4 report tables include a generated _fivetran_id alongside the property and date. Use one property per dataset and merge on the visible date and dimension keys. Expose the encoded key for compatibility.
- Accepted deviation, silent gaps after inactivity: Fivetran temporarily skips a report after 30 days without data for a property. Run all four reports on every sync and replace the previous 29 UTC days to pick up late events.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `property_daily_metrics` | `property_daily_metrics` | `date` | - | current_state_only | Replace rows dated on or after the UTC date 29 days ago with the 30daysAgo..yesterday report. An empty report clears that window. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago | date, active_users, new_users, total_users, sessions, engaged_sessions, screen_page_views, ecommerce_purchases, purchase_revenue, key_events |
| `traffic_acquisition` | `traffic_acquisition_session_source_medium_report` | `date`, `session_default_channel_group`, `session_source`, `session_medium`, `session_campaign_name` | - | current_state_only | Replace rows dated on or after the UTC date 29 days ago with the 30daysAgo..yesterday report. An empty report clears that window. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago | date, session_default_channel_group, session_source, session_medium, session_campaign_name, total_users, new_users, sessions, engaged_sessions, ecommerce_purchases, purchase_revenue, key_events |
| `page_performance` | `pages_path_report` | `date`, `page_path` | - | current_state_only | Replace rows dated on or after the UTC date 29 days ago with the 30daysAgo..yesterday report. An empty report clears that window. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago | date, page_path, screen_page_views, total_users, event_count, bounce_rate, engagement_rate |
| `ecommerce_items` | `ecommerce_items_report` | `date`, `item_id`, `item_name`, `item_brand`, `item_category` | - | current_state_only | Replace rows dated on or after the UTC date 29 days ago with the 30daysAgo..yesterday report. An empty report clears that window. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago | date, item_id, item_name, item_brand, item_category, items_viewed, items_added_to_cart, items_purchased, item_revenue |

## github

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `repositories` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON |
| `issues` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | raw JSON |
| `pull_requests` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON |
| `commits` | - | `sha` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on commit.committer.date with a 300-second lookback | raw JSON |

## gong

Baseline: <https://fivetran.com/docs/connectors/applications/gong/connector-schema.md>

- Accepted deviation, array order as identity: CALL_PARTICIPANT includes the array index in its primary key. Batch parties with calls. Key on call and participant IDs to survive reordering.
- Accepted deviation, broad exposure of sensitive fields: CALL exposes meeting and media URLs and USERS includes phone numbers. Skip media requests and limit scalar promotion to named fields. Restrict access to raw records that may contain contact details.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `workspaces` | `workspace` | `id` | - | current_state_only | Retain absent workspaces because permissions can change. | Full read every sync | description, id, name |
| `users` | `users` | `id` | - | current_state_only | Retain absent users. Mark inactive users with active=false. | Full read every sync | active, created_at (as created), email_address, first_name, id, last_name |
| `calls` | `call` | `id` | primary_user_id → users.id, workspace_id → workspaces.id | current_state_only | Retain absent calls. Reconcile privacy removals separately. | Incremental on metaData.started with a 86400-second lookback | direction, duration, id, primary_user_id, scheduled_at (as scheduled), started_at (as started), title, workspace_id |
| `call_parties` | `call_participant` | `call_id`, `id` | call_id → calls.id, user_id → users.id | current_state_only | Replace all participants of each returned call, removing missing participants. | Replace the positions of each returned calls row | affiliation, email_address, id, name, speaker_id, user_id, call_id, _archway_array_index (as index) |

## google_ads

Baseline: <https://fivetran.com/docs/connectors/applications/google-ads/connector-schema.md>

- Accepted deviation, ambiguous metric grain: CAMPAIGN_STATS uses a synthetic ID with date and customer. Merge each report on its resource IDs, reporting date and selected segments.
- Accepted deviation, latest-state joins require ranking: AD_HISTORY keys include updated_at alongside ad and ad group IDs. Merge on ad group and ad ID. Expose extraction time as the snapshot date.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `accounts` | `account_history` | `id` | - | current_state_only | Keep REMOVED when returned by GAQL. Keep rows absent from later responses. | Full read every sync | currency_code, descriptive_name (as account_name), id, status, time_zone |
| `campaigns` | `campaign_history` | `id` | customer_id → accounts.id | scd2_available | Keep REMOVED when returned by GAQL. Keep rows absent from later responses. | Full read every sync | advertising_channel_sub_type, advertising_channel_type, end_date, id, name, serving_status, start_date, status, customer_id |
| `ad_groups` | `ad_group_history` | `id` | campaign_id → campaigns.id | scd2_available | Keep REMOVED when returned by GAQL. Keep rows absent from later responses. | Full read every sync | id, name, status, ad_group_type (as type), campaign_id |
| `ads` | `ad_history` | `ad_group_id`, `id` | ad_group_id → ad_groups.id | scd2_available | Keep REMOVED when returned by GAQL. Keep rows absent from later responses. | Full read every sync | ad_group_id, display_url, final_urls, id, name, ad_type (as type), status |
| `account_stats` | `account_stats` | `customer_id`, `date`, `device`, `ad_network_type` | customer_id → accounts.id | current_state_only | Replace the customer's rows dated on or after the UTC date 29 days ago with the GAQL LAST_30_DAYS result. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago per customer_id | customer_id, clicks, conversions, conversions_value, cost_micros, impressions, interactions, ad_network_type, date, device |
| `campaign_stats` | `campaign_stats` | `customer_id`, `campaign_id`, `date`, `device`, `ad_network_type` | campaign_id → campaigns.id, customer_id → accounts.id | current_state_only | Replace the customer's rows dated on or after the UTC date 29 days ago with the GAQL LAST_30_DAYS result. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago per customer_id | campaign_id (as id), customer_id, all_conversions, all_conversions_value, clicks, conversions, conversions_value, cost_micros, impressions, interactions, view_through_conversions, ad_network_type, date, device |
| `ad_group_stats` | `ad_group_stats` | `customer_id`, `campaign_id`, `ad_group_id`, `date`, `device`, `ad_network_type` | ad_group_id → ad_groups.id, campaign_id → campaigns.id, customer_id → accounts.id | current_state_only | Replace the customer's rows dated on or after the UTC date 29 days ago with the GAQL LAST_30_DAYS result. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago per customer_id | ad_group_id (as id), campaign_id, customer_id, clicks, conversions, conversions_value, cost_micros, impressions, ad_network_type, date, device |
| `ad_stats` | `ad_stats` | `customer_id`, `campaign_id`, `ad_group_id`, `ad_id`, `date`, `device`, `ad_network_type` | ad_group_id → ad_groups.id, ad_id → ads.id, campaign_id → campaigns.id, customer_id → accounts.id | current_state_only | Replace the customer's rows dated on or after the UTC date 29 days ago with the GAQL LAST_30_DAYS result. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago per customer_id | ad_group_id, ad_id, campaign_id, customer_id, clicks, conversions, conversions_value, cost_micros, impressions, ad_network_type, date, device |
| `keyword_stats` | `keyword_stats` | `customer_id`, `campaign_id`, `ad_group_id`, `criterion_id`, `date` | ad_group_id → ad_groups.id, campaign_id → campaigns.id, customer_id → accounts.id | current_state_only | Replace the customer's rows dated on or after the UTC date 29 days ago with the GAQL LAST_30_DAYS result. Older rows merge. | Replace rows with date on or after the UTC date 29 days ago per customer_id | ad_group_id, criterion_id (as ad_group_criterion_criterion_id), match_type, keyword_text, campaign_id, customer_id, clicks, conversions, conversions_value, cost_micros, impressions, date |

## google_search_console

Baseline: <https://fivetran.com/docs/connectors/applications/google-search-console/connector-schema.md>

- Accepted deviation, mixed report grains: KEYWORD_PAGE_REPORT includes site and search type in the key. Use one property per dataset and web results only. Merge on the five requested dimensions.
- Accepted deviation, fractional counts: The baseline declares clicks and impressions as doubles. Require integer counts and retain double precision for CTR and average position.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `search_analytics` | `keyword_page_report` | `report_date`, `query`, `page`, `device`, `country` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | clicks, ctr, impressions, report_date (as date), query, page, device, country, position |

## gorgias

Baseline: <https://fivetran.com/docs/connectors/applications/gorgias/connector-schema>

- Accepted deviation, tag lookup: TICKET_TAG links tickets to tags by ID. Keep each tag name on its ticket link, including tags returned without an ID.
- Accepted deviation, sensitive message content: MESSAGE includes HTML, attachments and plain text. Project the plain text only and mark it as PII alongside ticket subjects and customer details.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `tickets` | `ticket` | `id` | customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | channel, created_datetime, customer_id, id, status, subject, updated_datetime |
| `ticket_tags` | `ticket_tag` | `ticket_id`, `name` | ticket_id → tickets.id | current_state_only | Replace tags for each returned ticket. | Replace the positions of each returned tickets row | id, name, ticket_id, _archway_array_index |
| `customers` | `customer` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | email, id, name, updated_datetime |
| `messages` | `message` | `id` | ticket_id → tickets.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | body_text, channel, created_datetime, id, ticket_id |

## hubspot

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `contacts` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON |
| `companies` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON |
| `deals` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON |
| `line_items` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON |

## intercom

Baseline: <https://fivetran.com/docs/connectors/applications/intercom/connector-schema>

- Accepted deviation, unbounded conversation fields: CONVERSATION_HISTORY includes source and statistics column families and supports custom attributes. Promote only conversation identity, status, title and timestamps. Keep the full detail response as JSON.
- Accepted deviation, version-dependent joins: CONVERSATION_PART_HISTORY links parts to a conversation id and update timestamp. Use one current conversation row per id and refresh its returned parts together. Resolve the parent by conversation_id alone.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `contacts` | `contact_history` | `id` | - | current_state_only | The list omits hard deletes. Retain absent contacts. | Full read every sync | created_at, email, external_id, id, name, role, updated_at |
| `conversation_index` | `conversation_index` | `id` | - | current_state_only | Only visible ids trigger requests. Retain absent ids. | Full read every sync | id, updated_at |
| `conversations` | `conversation_history` | `id` | id → conversation_index.id | current_state_only | Keep closed conversations. No delete webhooks. | Full read for every conversation_index row | created_at, id, open, priority, state, title, updated_at |
| `conversation_parts` | `conversation_part_history` | `id` | conversation_id → conversations.id | current_state_only | Replace returned parts only for a complete collection. Refuse truncated responses. | Replace the positions of each returned conversations row | author_id, author_type, body, created_at, id, part_type, redacted, updated_at, conversation_id, _archway_array_index |
| `companies` | `company_history` | `id` | - | current_state_only | Keep absent companies. Userless ones may be hidden. | Full read every sync | company_id, created_at, id, industry, name, updated_at |

## jira

Baseline: <https://fivetran.com/docs/connectors/applications/jira/connector-schema>

- Accepted deviation, field history loses event grouping: ISSUE_FIELD_HISTORY uses issue, field and time as its key. Keep the stable history id and original items array together. Page through the changelog endpoint for each issue.
- Accepted deviation, variable issue width: ISSUE exposes a system_fields_* family and references status by id. Project a bounded set of core fields plus status name. Keep all returned custom fields and nested objects in raw JSON.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `projects` | `project` | `id` | lead_id → users.id | current_state_only | Missing and inaccessible projects retain their last visible state. | Full read every sync | id, key, lead_id, name, project_type_key |
| `issues` | `issue` | `id` | assignee_id → users.id, project_id → projects.id | current_state_only | Search returns visible issues. Preserve rows missing from later searches. | Full read every sync | assignee_id, created_at (as created), project_id, status_id (as status), status_name, summary, updated_at (as updated), id, key |
| `issue_changelogs` | `issue_changelog` | `issue_id`, `id` | author_id → users.id, issue_id → issues.id | current_state_only | Merge retains rows absent from later responses. | Full read for every issues row | author_id, created_at (as time), id, issue_id |
| `users` | `user` | `id` | - | current_state_only | Keep absent users. Track active for deactivation. | Full read every sync | id, is_active, name, email, time_zone |

## klaviyo

Baseline: <https://fivetran.com/docs/connectors/applications/klaviyo/connector-schema.md>

- Accepted deviation, unbounded profile and event properties: Unpacked PERSON and EVENT properties introduce new columns as properties change. Keep custom properties in JSON and project a stable set of profile and event fields.
- Accepted deviation, ambiguous campaign attribution: EVENT.campaign_id uses $message, which can identify a campaign message instead. Read $attributed_message and $attributed_flow from event properties. Keep $message in JSON.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `metrics` | `metric` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at (as created), integration_id, integration_name, name, updated_at (as updated), id |
| `profiles` | `person` | `id` | - | current_state_only | Profile removal has no list tombstone. Apply erasure requests separately. | Incremental on attributes.updated with a 300-second lookback | created_at (as created), email, external_id, first_name, last_name, city, country, region (as state), timezone, zip, organization, phone_number, properties, title, updated_at (as updated), id |
| `campaigns` | `campaign` | `id` | - | current_state_only | Keep the archive flag on returned campaigns. Absence does not imply deletion. | Full read every sync | created_at (as created), archived, builder, color, description, name, send_settings, scheduled_at (as scheduled), sent_at, status, updated_at (as updated), id, audience_ids, message_ids |
| `flows` | `flow` | `id` | - | current_state_only | Retain missing flows and surface the archive flag on returned flows. | Full read every sync | archived, created_at (as created), name, status, trigger_type, updated_at (as updated), id |
| `lists` | `list` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at (as created), name, opt_in_process, updated_at (as updated), id |
| `segments` | `segment` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at (as created), is_active, is_starred, name, updated_at (as updated), id |
| `events` | `event` | `id` | metric_id → metrics.id, profile_id → profiles.id | current_state_only | Keep past events by ID. The feed has no deletion marker. | Incremental on attributes.datetime with a 300-second lookback | occurred_at (as datetime), event_properties, flow_id, campaign_id, value (as property_value), timestamp, uuid, id, metric_id, profile_id (as person_id) |

Opt-in tables (`klaviyo_omnichannel_blueprint`):

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `campaign_messages` | `campaign_message` | `id` | audience_id → campaign_audiences.id, campaign_id → campaigns.id | current_state_only | Merge the messages of every returned campaign. Absence does not imply deletion. | Full read for every campaigns row | created_at (as created), name, send_strategy, send_time, send_times, status, tracking_options, updated_at (as updated), id, audience_id, variation_ids, campaign_id |
| `campaign_audiences` | `campaign_audience` | `id` | campaign_id → campaigns.id | current_state_only | Merge audiences of returned campaigns. Absence does not imply deletion. | Full read every sync | created_at (as created), excluded_group_ids, included_group_ids, name, priority, updated_at (as updated), id, campaign_id |

## linear

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `issues` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON |
| `projects` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON |
| `teams` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON |
| `cycles` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on updatedAt with a 300-second lookback | raw JSON |

## loop_returns

Baseline: <https://docs.loopreturns.com/api-reference/latest/return-data/detailed-returns-list>

- Accepted deviation, nested exchanges: Loop lists returned items and exchanges in separate arrays on the same request. Keep two child tables so exchanges do not multiply returned lines.
- Accepted deviation, money as text: Loop reports return amounts as strings. Use exact decimals for refunds, fees, upsells and item prices. Keep the currency on each return.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `returns` | `return` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | currency, handling_fee, id, order_id, refund, state, total, updated_at, upsell |
| `return_line_items` | `return_line_item` | `return_id`, `line_item_id` | return_id → returns.id | current_state_only | Replace line items for each returned request. | Replace the positions of each returned returns row | line_item_id, price, sku, return_id, _archway_array_index |
| `return_exchanges` | `return_exchange` | `return_id`, `exchange_id` | return_id → returns.id | current_state_only | Replace exchanges for each returned request. | Replace the positions of each returned returns row | exchange_id, exchange_order_id, price, sku, return_id, _archway_array_index |

## meta_ads

Baseline: <https://fivetran.com/docs/connectors/applications/facebook-ads/connector-schema.md>

- Accepted deviation, duplicated totals after history joins: CAMPAIGN_HISTORY and AD_HISTORY use both ID and update time in their keys. Keep one current row per ID so daily insights join to one ad. History views expose only the latest state.
- Accepted deviation, duplicated spend after action joins: Joining actions and action values can multiply rows for a single ad and day. Keep both arrays on the daily ad row. Select each conversion by action type before calculating return on ad spend.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `accounts` | `account_history` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | account_id, account_status, created_time, currency, id, name, timezone_name |
| `campaigns` | `campaign_history` | `id` | - | scd2_available | Merge retains rows absent from later responses. | Full read every sync | account_id, buying_type, created_time, daily_budget, effective_status, id, lifetime_budget, name, objective, start_time, status, stop_time, updated_time |
| `ad_sets` | `ad_set_history` | `id` | campaign_id → campaigns.id | scd2_available | Merge retains rows absent from later responses. | Full read every sync | account_id, bid_strategy, billing_event, campaign_id, daily_budget, effective_status, end_time, id, lifetime_budget, name, optimization_goal, start_time, status, updated_time |
| `creatives` | `creative_history` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | account_id, body, call_to_action_type, id, name, object_url, title, url_tags |
| `ads` | `ad_history` | `id` | ad_set_id → ad_sets.id, campaign_id → campaigns.id, creative_id → creatives.id | scd2_available | Merge retains rows absent from later responses. | Full read every sync | account_id, ad_set_id (as adset_id), campaign_id, created_time, creative_id, effective_status, id, name, status, updated_time |
| `insights` | `basic_ad` | `date`, `ad_id` | ad_id → ads.id, ad_set_id → ad_sets.id, campaign_id → campaigns.id | current_state_only | Refresh the last 30 days of returned totals. Missing days are not tombstones. | Full read every sync | account_id, action_values, actions, ad_id, ad_name, ad_set_id (as adset_id), ad_set_name (as adset_name), campaign_id, clicks, cpc, cpm, ctr, date, frequency, impressions, inline_link_clicks, reach, spend |

## notion

Baseline: <https://fivetran.com/docs/connectors/applications/notion/connector-schema>

- Accepted deviation, property-driven schema growth: PAGE exposes custom_* fields for workspace properties. Promote only page identity, authorship, relationships, trash state, URL and clocks. Preserve the returned properties object in raw JSON.
- Accepted deviation, ambiguous database joins: DATABASE has a composite database and data source key while PAGE lists only parent_database_id for that relationship. Expose parent_data_source_id alongside the database id so a page can join a single source in a multi-source database.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `databases` | `database` | `database_id`, `data_source_id` | created_by → users.id, last_edited_by → users.id | current_state_only | Track in_trash if available. Retain absent records. | Full read every sync | created_by, created_at (as created_time), data_source_id, in_trash, last_edited_by, updated_at (as last_edited_time), database_id (as id), url |
| `pages` | `page` | `id` | created_by → users.id, last_edited_by → users.id, parent_data_source_id → databases.data_source_id, parent_database_id → databases.database_id, parent_page_id → pages.id | current_state_only | Track in_trash if available. Retain absent records. | Full read every sync | created_by, created_at (as created_time), id, in_trash, last_edited_by, updated_at (as last_edited_time), parent_data_source_id, parent_database_id, parent_page_id, parent_type, url |
| `users` | `users` | `id` | - | current_state_only | Keep absent users. The list omits tombstones. | Full read every sync | id, name, email, type |

## posthog

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `events` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Incremental on timestamp with a 300-second lookback | raw JSON |
| `persons` | - | `uuid` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON |
| `cohorts` | - | `id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON |

## postscript

Baseline: <https://developers.postscript.io/reference/get-subscribers>

- Accepted deviation, subscriber coverage: The subscribers endpoint defaults to promotional subscriptions. Request both transactional and promotional subscribers.
- Accepted deviation, contact details in joins: Subscriber records include phone numbers and email addresses. Mark both fields as PII and join events by subscriber ID.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `subscribers` | `subscriber` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | email, id, phone_number, updated_at |
| `campaigns` | `campaign` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id, name, revenue, status |
| `automations` | `automation` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id, name, status |
| `events` | `event` | `id` | subscriber_id → subscribers.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at, id, subscriber_id, type |

## recharge

Baseline: <https://fivetran.com/docs/connectors/applications/recharge/connector-schema.md>

- Accepted deviation, property columns per merchant: SUBSCRIPTION and CHARGE_LINE_ITEM define open-ended property columns. Store property arrays as JSON so new merchant properties preserve the table schema.
- Accepted deviation, address duplication on charges: CHARGE includes separate billing and shipping names, telephone numbers and address columns. Join charges to customers and addresses by ID. Keep street addresses in raw JSON.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `customers` | `customer` | `id` | - | scd2_available | A missing customer remains stored until an explicit erasure. | Incremental on updated_at with a 300-second lookback | created_at, email, external_customer_id, first_name, hash, id, last_name, subscriptions_active_count, subscriptions_total_count, updated_at |
| `addresses` | `address` | `id` | customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | city, country_code, created_at, customer_id, id, province, updated_at, zip |
| `subscriptions` | `subscription` | `id` | address_id → addresses.id, customer_id → customers.id | scd2_available | Keep canceled subscriptions by status. Physical deletions require reconciliation. | Incremental on updated_at with a 300-second lookback | address_id, cancellation_reason, cancelled_at, charge_interval_frequency, created_at, customer_id, external_product_id, external_variant_id, id, next_charge_scheduled_at, order_interval_frequency, order_interval_unit, price, product_title, properties, quantity, sku, status, updated_at, variant_title |
| `charges` | `charge` | `id` | address_id → addresses.id, customer_id → customers.id | current_state_only | Update charge status on replay. Absence does not imply deletion. | Incremental on updated_at with a 300-second lookback | address_id, created_at, currency, customer_id, external_order_id, id, processed_at, scheduled_at, status, subtotal_price, total_discounts, total_price, total_refunds, total_tax, charge_type (as type), updated_at |
| `charge_line_items` | `charge_line_item` | `charge_id`, `_archway_array_index` | charge_id → charges.id | current_state_only | Replace the line positions of each returned parent, including reordered items. | Replace the positions of each returned charges row | properties, purchase_item_id, purchase_item_type, quantity, sku, taxable, title, total_price, unit_price, variant_title, charge_id, _archway_array_index (as index) |
| `orders` | `order` | `id` | address_id → addresses.id, charge_id → charges.id, customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | address_id, charge_id, created_at, currency, customer_id, external_order_id, id, processed_at, scheduled_at, status, subtotal_price, total_discounts, total_price, total_tax, order_type (as type), updated_at |
| `order_line_items` | `order_line_item` | `order_id`, `_archway_array_index` | order_id → orders.id | current_state_only | Replace the line positions of each returned parent, including reordered items. | Replace the positions of each returned orders row | properties, purchase_item_id, quantity, sku, title, total_price, unit_price, variant_title, order_id, _archway_array_index (as index) |
| `discounts` | `discount` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | applies_to_product_type, code, created_at, ends_at, id, starts_at, status, times_used, updated_at, usage_limits, value, value_type |
| `one_times` | `one_time` | `id` | address_id → addresses.id, customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Incremental on updated_at with a 300-second lookback | address_id, created_at, customer_id, id, next_charge_scheduled_at, price, product_title, properties, quantity, sku, updated_at, variant_title |

## salesforce

Baseline: <https://fivetran.com/docs/connectors/applications/salesforce/connector-schema>

- Accepted deviation, wide account projections: ACCOUNT splits compound addresses into many billing and shipping columns. Use a bounded SOQL projection for account identity and segmentation. Omit street and location fields at the source.
- Accepted deviation, ambiguous change clocks: The ERD includes both last_modified_date and system_modstamp without distinguishing their role in replay. Keep both clocks in UTC and identify SystemModstamp as the replication watermark for each object.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `accounts` | `account` | `id` | - | current_state_only | Keep queryAll IsDeleted flags. Purges are invisible. | Full read every sync | created_at (as created_date), id, industry, is_deleted (as _fivetran_deleted), updated_at (as last_modified_date), name, system_modstamp_at (as system_modstamp), type |
| `contacts` | `contact` | `id` | account_id → accounts.id | current_state_only | Keep queryAll IsDeleted flags. Purges are invisible. | Full read every sync | account_id, created_at (as created_date), email, first_name, id, is_deleted (as _fivetran_deleted), updated_at (as last_modified_date), last_name, name, system_modstamp_at (as system_modstamp) |
| `opportunities` | `opportunity` | `id` | account_id → accounts.id | current_state_only | Keep queryAll IsDeleted flags. Purges are invisible. | Full read every sync | account_id, amount, close_date, created_at (as created_date), id, is_closed, is_deleted (as _fivetran_deleted), is_won, updated_at (as last_modified_date), name, stage_name, system_modstamp_at (as system_modstamp) |
| `leads` | `lead` | `id` | converted_account_id → accounts.id, converted_contact_id → contacts.id, converted_opportunity_id → opportunities.id | current_state_only | Keep queryAll IsDeleted flags. Purges are invisible. | Full read every sync | company, converted_account_id, converted_contact_id, converted_opportunity_id, created_at (as created_date), email, id, is_converted, is_deleted (as _fivetran_deleted), updated_at (as last_modified_date), name, status, system_modstamp_at (as system_modstamp) |

## shipbob

Baseline: <https://developer.shipbob.com/v1.0/api/orders/get-orders>

- Accepted deviation, repeated product lines: ShipBob embeds products in an order array. A SKU can appear more than once. Use the position within the order to preserve repeated lines.
- Accepted deviation, order and shipment totals: An order has one financial total and can include multiple shipment invoices. Keep exact order and shipment amounts in separate tables linked by order ID.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `orders` | `order` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_date, total_price, id, order_number, status |
| `order_products` | `order_product` | `order_id`, `_archway_array_index` | order_id → orders.id, product_id → products.id | current_state_only | Replace product lines for each returned order. | Replace the positions of each returned orders row | product_id, quantity, sku, unit_price, order_id, _archway_array_index (as line_index) |
| `shipments` | `shipment` | `id` | order_id → orders.id | current_state_only | Merge retains rows absent from later responses. | Full read for every orders row | id, invoice_amount, invoice_currency_code, shipping_cost, status, carrier, order_id |
| `inventory` | `inventory` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id, name, total_fulfillable_quantity, total_onhand_quantity |
| `products` | `product` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | id, name, sku, unit_price |

## shopify

Baseline: <https://fivetran.com/docs/connectors/applications/shopify/connector-schema.md>

- Accepted deviation, repeated money representations: ORDER and ORDER_LINE expose scalar prices and nested money sets. Use shop money for all amounts. Keep presentment currency separate and store prices as DECIMAL(18,4).
- Accepted deviation, graphql line ids in rest models: The dbt_shopify REST billing model casts the line ID to a number. Preserve the GraphQL ID in source tables. Expose the numeric portion as text in order_line and order_line_refund views.
- Accepted deviation, shop connection settings: The source schema describes tables independently of the shop connection. Set SHOPIFY_SHOP_DOMAIN. Existing custom apps use SHOPIFY_ACCESS_TOKEN with shopify. To switch shopify to 2026 client credentials, use the shopify_bulk oauth2_client_credentials auth block with token_header: "X-Shopify-Access-Token" and token_prefix: "".
- Accepted deviation, using the inventory item timestamp to detect stock changes: Inventory items and inventory levels have separate update timestamps. Run a full merge refresh of inventory_items and inventory_levels on every sync. Stock changes can advance InventoryLevel.updatedAt without changing InventoryItem.updatedAt. Keep both updated_at columns as timestamps.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `orders` | `order` | `id` | customer_id → customers.id | current_state_only | Keep cancellations with cancelled_at. Missing orders have no deletion signal. | Incremental on updatedAt with a 600-second lookback | cancel_reason, cancelled_at, closed_at, confirmed, created_at, currency, current_subtotal_price, current_total_discounts, current_total_price, current_total_tax, customer_id, financial_status, fulfillment_status, email, id, name, note, order_number (as number), presentment_currency, processed_at, source_name, subtotal_price, tags, test, total_discounts, total_price, total_refunded, total_shipping_price, total_tax, updated_at |
| `order_discount_codes` | `order_discount_code` | `order_id`, `_archway_array_index` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | code, order_id, _archway_array_index (as index) |
| `transactions` | `transaction` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | amount, currency, created_at, error_code, gateway, id, kind, parent_id, processed_at, status, test, order_id, _archway_array_index |
| `fulfillments` | `fulfillment` | `order_id`, `id` | location_id → locations.id, order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the positions of each returned orders row | created_at, display_status, id, location_id, status, tracking_company, tracking_number, tracking_url, updated_at, order_id, _archway_array_index |
| `order_line_items` | `order_line` | `order_id`, `id` | order_id → orders.id, product_id → products.id, variant_id → product_variants.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | discount_allocations, fulfillment_status, id, gift_card, name, price, product_id, quantity, requires_shipping, sku, tax_lines, taxable, title, total_discount, fulfillable_quantity, variant_id, variant_title, vendor, order_id |
| `order_shipping_lines` | `order_shipping_line` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | code, discounted_price, id, price, source, tax_lines, title, order_id |
| `refunds` | `refund` | `order_id`, `id` | order_id → orders.id | current_state_only | Merge retains rows absent from later responses. | Full read for every orders row | created_at, id, note, processed_at, total_refunded, order_id |
| `order_line_refunds` | `order_line_refund` | `refund_id`, `id` | order_line_id → order_line_items.id, refund_id → refunds.id | current_state_only | Merge retains rows absent from later responses. | Full read for every refunds row | id, order_line_id, quantity, restock_type, subtotal, total_tax, refund_id |
| `order_adjustments` | `order_adjustment` | `refund_id`, `id` | refund_id → refunds.id | current_state_only | Merge retains rows absent from later responses. | Full read for every refunds row | amount, id, reason, tax_amount, refund_id |
| `refund_shipping_lines` | `refund_shipping_line` | `refund_id`, `id` | refund_id → refunds.id, shipping_line_id → order_shipping_lines.id | current_state_only | Merge retains rows absent from later responses. | Full read for every refunds row | created_at, id, shipping_line_id, subtotal, total_tax, refund_id |
| `customers` | `customer` | `id` | - | current_state_only | Keep absent customers. Process customer erasure requests separately. | Incremental on updatedAt with a 600-second lookback | total_spent, currency, created_at, email, phone, email_marketing_state (as email_marketing_consent_state), first_name, last_name, id, orders_count, state, tags, tax_exempt, updated_at, verified_email |
| `products` | `product` | `id` | - | current_state_only | Preserve archived products by status. Missing products remain stored. | Incremental on updatedAt with a 600-second lookback | created_at, handle, id, product_type, published_at, status, tags, title, updated_at, vendor |
| `product_variants` | `product_variant` | `product_id`, `id` | inventory_item_id → inventory_items.id, product_id → products.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | barcode, compare_at_price, created_at, inventory_item_id, inventory_quantity, id, position, price, sku, taxable, title, updated_at, product_id |
| `locations` | `location` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | city, country_code, province, is_active (as active), id, name |
| `inventory_items` | `inventory_item` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | created_at, id, requires_shipping, sku, tracked, cost (as unit_cost_amount), currency (as unit_cost_currency_code), updated_at |
| `inventory_levels` | `inventory_level` | `inventory_item_id`, `id` | inventory_item_id → inventory_items.id, location_id → locations.id | current_state_only | Replace the child set whenever the parent is refreshed. | Replace the rows of every refreshed parent | id, location_id, quantities, updated_at, inventory_item_id |
| `collections` | `collection` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Incremental on updatedAt with a 600-second lookback | handle, id, title, updated_at |
| `abandoned_checkouts` | `abandoned_checkout` | `id` | customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Incremental on updatedAt with a 600-second lookback | completed_at, created_at, customer_id, id, subtotal_price, total_discounts, total_price, currency, total_tax, updated_at |
| `order_tag` | `order_tag` from `order` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | index, order_id, value |
| `discount_allocation` | `discount_allocation` from `order_line` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | index, order_line_id, discount_application_index, amount, amount_set_shop_money_currency_code |
| `tax_line` | `tax_line` from `order_line` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | index, order_line_id, title, rate, price |
| `order_shipping_tax_line` | `order_shipping_tax_line` from `order_shipping_line` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | index, order_shipping_line_id, title, rate, price |
| `customer_tag` | `customer_tag` from `customer` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | index, customer_id, value |
| `product_tag` | `product_tag` from `product` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | index, product_id, value |
| `inventory_quantity` | `inventory_quantity` from `inventory_level` | - | - | current_state_only | Follows the parent view. | Derived from the parent view on every query | index, inventory_level_id, id, name, quantity, updated_at |

## shopify_bulk

Baseline: <https://fivetran.com/docs/connectors/applications/shopify/connector-schema.md>

- Accepted deviation, repeated money representations: ORDER and ORDER_LINE expose scalar prices and nested money sets. Use shop money for all amounts. Keep presentment currency separate and store prices as DECIMAL(18,4).
- Accepted deviation, graphql line ids in rest models: The dbt_shopify REST billing model casts the line ID to a number. Preserve the GraphQL ID in source tables. Expose the numeric portion as text in order_line and order_line_refund views.
- Accepted deviation, shop connection settings: The source schema describes tables independently of the shop connection. Set SHOPIFY_SHOP_DOMAIN. Existing custom apps use SHOPIFY_ACCESS_TOKEN with shopify. To switch shopify to 2026 client credentials, use the shopify_bulk oauth2_client_credentials auth block with token_header: "X-Shopify-Access-Token" and token_prefix: "".

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `orders` | `order` | `id` | - | current_state_only | Keep cancellations with cancelled_at. Missing orders have no deletion signal. | Full read every sync | cancel_reason, cancelled_at, closed_at, confirmed, created_at, currency, current_subtotal_price, current_total_discounts, current_total_price, current_total_tax, customer_id, financial_status, fulfillment_status, email, id, name, note, order_number (as number), presentment_currency, processed_at, source_name, subtotal_price, tags, test, total_discounts, total_price, total_refunded, total_shipping_price, total_tax, updated_at |
| `order_line_items` | `order_line` | `order_id`, `id` | order_id → orders.id | current_state_only | Replace lines for each returned order. Reject incomplete line collections. | Replace the positions of each returned orders row | discount_allocations, fulfillment_status, id, gift_card, name, price, product_id, quantity, requires_shipping, sku, tax_lines, taxable, title, total_discount, fulfillable_quantity, variant_id, variant_title, vendor, order_id, _archway_array_index (as index) |

## stripe

Baseline: <https://fivetran.com/docs/connectors/applications/stripe/connector-schema.md>

- Accepted deviation, filtering mutable stripe objects by creation time: Invoice and subscription records include status and line items that can change after creation. Archway merges mutable objects and their items on every sync to capture later payments, refunds and cancellations. Only balance_transactions uses created[gte], with a 90-day lookback for late settlement.
- Accepted deviation, wide billing records: CHARGE flattens billing details and shipping fields alongside payment amounts. Project payment amounts and accounting keys. Keep billing and shipping addresses in raw JSON.
- Accepted deviation, coupled invoice tables: Fivetran groups invoice, discount, tax, product and price tables for selection. Page through each invoice's lines and join prices and products by ID.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `customers` | `customer` | `id` | - | scd2_available | List results omit deleted customers. Retain the last observation. | Full read every sync | balance, created_at (as created), currency, delinquent, description, email, id, metadata, name |
| `products` | `product` | `id` | - | current_state_only | Merge retains rows absent from later responses. | Full read every sync | active, created_at (as created), description, id, metadata, name, updated_at (as updated) |
| `prices` | `price` | `id` | product_id → products.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | active, billing_scheme, created_at (as created), currency, id, metadata, product_id, recurring_interval, recurring_interval_count, price_type (as type), unit_amount |
| `balance_transactions` | `balance_transaction` | `id` | - | current_state_only | Revisit transactions created in the last 90 days so pending funds converge to available. A status change more than 90 days after creation needs a full resync. | Incremental on created with a 7776000-second lookback | amount, available_on, created_at (as created), currency, description, fee, id, net, reporting_category, source, status, txn_type (as type) |
| `balance_transaction_fees` | `fee` | `balance_transaction_id`, `_archway_array_index` | balance_transaction_id → balance_transactions.id | current_state_only | Replace the fee positions of each returned balance transaction. | Replace the positions of each returned balance_transactions row | amount, application, currency, description, fee_type (as type), balance_transaction_id, _archway_array_index (as index) |
| `payment_intents` | `payment_intent` | `id` | customer_id → customers.id | current_state_only | Merge retains rows absent from later responses. | Full read every sync | amount, amount_received, capture_method, created_at (as created), currency, customer_id, description, id, metadata, status |
| `charges` | `charge` | `id` | balance_transaction_id → balance_transactions.id, customer_id → customers.id, invoice_id → invoices.id, payment_intent_id → payment_intents.id | current_state_only | Keep refunded charges and their refunded amount. | Full read every sync | amount, amount_refunded, balance_transaction_id, captured, created_at (as created), currency, customer_id, description, failure_code, failure_message, id, invoice_id, metadata, paid, payment_intent_id, refunded, status |
| `refunds` | `refund` | `id` | balance_transaction_id → balance_transactions.id, charge_id → charges.id, payment_intent_id → payment_intents.id | current_state_only | Read in full every sync, so pending refunds converge to succeeded or failed. | Full read every sync | amount, balance_transaction_id, charge_id, created_at (as created), currency, id, metadata, payment_intent_id, reason, status |
| `payouts` | `payout` | `id` | balance_transaction_id → balance_transactions.id | current_state_only | Read in full every sync, so in-transit payouts converge to paid or failed. | Full read every sync | amount, arrival_date, automatic, balance_transaction_id, created_at (as created), currency, id, metadata, method, status, payout_type (as type) |
| `disputes` | `dispute` | `id` | charge_id → charges.id, payment_intent_id → payment_intents.id | current_state_only | Read in full every sync, so a dispute won or lost months after creation converges by id. | Full read every sync | amount, charge_id, created_at (as created), currency, id, is_charge_refundable, metadata, payment_intent_id, reason, status |
| `invoices` | `invoice` | `id` | charge_id → charges.id, customer_id → customers.id, payment_intent_id → payment_intents.id, subscription_id → subscriptions.id | current_state_only | Preserve void invoices by status. Deleted drafts have no list tombstone. | Full read every sync | amount_due, amount_paid, amount_remaining, attempt_count, attempted, billing_reason, charge_id, collection_method, created_at (as created), currency, customer_id, due_date, id, metadata, number, paid, payment_intent_id, period_end, period_start, status, subscription_id, subtotal, tax, total |
| `invoice_line_items` | `invoice_line_item` | `invoice_id`, `id` | invoice_id → invoices.id, price_id → prices.id | current_state_only | Merge retains rows absent from later responses. | Full read for every invoices row | amount, currency, description, discountable, id (as unique_id), period_end, period_start, price_id, proration, quantity, line_type (as type), invoice_id |
| `subscriptions` | `subscription_history` | `id` | customer_id → customers.id | scd2_available | Include canceled subscriptions and retain their final status when observed. | Full read every sync | cancel_at_period_end, canceled_at, collection_method, created_at (as created), currency, current_period_end, current_period_start, customer_id, ended_at, id, metadata, start_date, status, trial_end, trial_start |
| `subscription_items` | `subscription_item` | `subscription_id`, `id` | price_id → prices.id, subscription_id → subscriptions.id | current_state_only | Merge retains rows absent from later responses. | Full read for every subscriptions row | created_at (as created), id, metadata, price_id (as plan_id), quantity, subscription_id |
| `credit_notes` | `credit_note` | `id` | customer_id → customers.id, invoice_id → invoices.id, refund_id → refunds.id | current_state_only | Read in full every sync, so voided credit notes converge by status. | Full read every sync | amount, created_at (as created), currency, customer_id, id, invoice_id, metadata, number, reason, refund_id, status, subtotal, credit_note_type (as type) |

## tiktok_ads

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `campaigns` | - | `campaign_id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON |
| `adgroups` | - | `adgroup_id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON |
| `ads` | - | `ad_id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON |
| `integrated_reports` | - | `dimensions.campaign_id` | - | current_state_only | Raw JSON rows. Merge retains rows absent from later responses. | Full read every sync | raw JSON |

## zendesk

Baseline: <https://fivetran.com/docs/connectors/applications/zendesk/connector-schema>

- Accepted deviation, synthetic ticket history: Fivetran creates a TICKET_FIELD_HISTORY entry when it detects a deletion without a source audit event. Keep observed ticket status and state the missing-delete limitation. Never invent an audit event or time.
- Accepted deviation, personal data in broad projections: The USER schema exposes phone, notes and other profile details as ordinary columns. Limit promoted identity fields to name and email. Mark them in the audit and restrict access to raw JSON separately.

| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `tickets` | `ticket` | `id` | assignee_id → users.id, organization_id → organizations.id, requester_id → users.id | current_state_only | Keep the last ticket status. Missing tickets do not imply deletion. | Full read every sync | assignee_id, created_at, id, organization_id, priority, requester_id, status, subject, updated_at |
| `ticket_tags` | `ticket_tag` | `ticket_id`, `tag` | ticket_id → tickets.id | current_state_only | Replace tags on returned tickets. Drop missing pairs. | Replace the positions of each returned tickets row | tag, ticket_id, _archway_array_index |
| `users` | `user` | `id` | organization_id → organizations.id | current_state_only | Record active when returned. Keep users absent from the list. | Full read every sync | active, created_at, email, id, name, organization_id, role, updated_at |
| `organizations` | `organization` | `id` | - | current_state_only | Retain absent organizations. | Full read every sync | created_at, id, name, updated_at |
