use super::*;
use crate::{ReplaceWindowSpec, VarFormat, VarNormalizer};

fn google_oauth(
    prefix: &str,
    extra_headers: BTreeMap<String, String>,
    optional_extra_headers: BTreeMap<String, String>,
) -> AuthSpec {
    AuthSpec::OAuth2RefreshToken {
        token_url: "https://oauth2.googleapis.com/token".into(),
        client_id_env: format!("{prefix}_CLIENT_ID"),
        client_secret_env: format!("{prefix}_CLIENT_SECRET"),
        refresh_token_env: format!("{prefix}_REFRESH_TOKEN"),
        token_header: None,
        token_prefix: None,
        extra_headers,
        optional_extra_headers,
    }
}

// REST returns lowerCamelCase paths for GAQL's snake_case field names.
type AdField = (&'static str, &'static str, ColumnType);

fn gaql_name(path: &str) -> String {
    let mut name = String::with_capacity(path.len());
    for c in path.chars() {
        if c.is_ascii_uppercase() {
            name.push('_');
        }
        name.push(c.to_ascii_lowercase());
    }
    name
}

fn gaql(
    table: &str,
    from: &str,
    fields: &[AdField],
    contract: EntityBlueprint,
    row: Value,
) -> StreamBlueprint {
    let select = fields
        .iter()
        .map(|(path, _, _)| gaql_name(path))
        .collect::<Vec<_>>()
        .join(", ");
    let mut result = stream(
        table,
        "/v24/customers/{{var.customer_id}}/googleAds:search",
        "results",
        contract,
        json!({"results":[row]}),
    )
    .post(json!({"query":format!("SELECT {select} FROM {from}"), "pageToken":"{{pageToken}}"}))
    .pagination(body_cursor("nextPageToken", "pageToken"));
    for &(path, column, ty) in fields {
        result.spec.column_map.insert(path.into(), column.into());
        result.spec.column_types.insert(column.into(), ty);
    }
    result
}

fn ad_history() -> Vec<StreamBlueprint> {
    use ColumnType::*;
    let history = |view, grain, keys: &[&str]| {
        entity(view, grain, keys, &[])
            .alias("_archway_extracted_at", "updated_at")
            .deletes("Keep REMOVED when returned by GAQL. Keep rows absent from later responses.")
    };
    vec![
        gaql(
            "accounts",
            "customer",
            &[
                ("customer.id", "id", Bigint),
                ("customer.descriptiveName", "descriptive_name", Varchar),
                ("customer.currencyCode", "currency_code", Varchar),
                ("customer.timeZone", "time_zone", Varchar),
                ("customer.status", "status", Varchar),
            ],
            history("account_history", "Current customer account", &["id"])
                .alias("descriptive_name", "account_name")
                .pii(&["descriptive_name"]),
            json!({"customer":{"id":"1234567890","descriptiveName":"Example account",
                "currencyCode":"USD","timeZone":"Etc/UTC","status":"ENABLED"}}),
        ),
        gaql(
            "campaigns",
            "campaign",
            &[
                ("campaign.id", "id", Bigint),
                ("customer.id", "customer_id", Bigint),
                ("campaign.name", "name", Varchar),
                ("campaign.status", "status", Varchar),
                ("campaign.servingStatus", "serving_status", Varchar),
                (
                    "campaign.advertisingChannelType",
                    "advertising_channel_type",
                    Varchar,
                ),
                (
                    "campaign.advertisingChannelSubType",
                    "advertising_channel_sub_type",
                    Varchar,
                ),
                ("campaign.startDateTime", "start_date", Date),
                ("campaign.endDateTime", "end_date", Date),
            ],
            history(
                "campaign_history",
                "Current campaign in one customer account",
                &["id"],
            )
            .fk("customer_id", "accounts.id")
            .pii(&["name"]),
            json!({"customer":{"id":"1234567890"},"campaign":{"id":"20","name":"Example campaign",
                "status":"ENABLED","servingStatus":"SERVING","advertisingChannelType":"SEARCH",
                "advertisingChannelSubType":"UNSPECIFIED","startDateTime":"2026-01-01 00:00:00",
                "endDateTime":"2026-12-31 23:59:59"}}),
        ),
        gaql(
            "ad_groups",
            "ad_group",
            &[
                ("adGroup.id", "id", Bigint),
                ("campaign.id", "campaign_id", Bigint),
                ("adGroup.name", "name", Varchar),
                ("adGroup.status", "status", Varchar),
                ("adGroup.type", "ad_group_type", Varchar),
            ],
            history(
                "ad_group_history",
                "Current ad group in one customer account",
                &["id"],
            )
            .fk("campaign_id", "campaigns.id")
            .alias("ad_group_type", "type")
            .pii(&["name"]),
            json!({"campaign":{"id":"20"},"adGroup":{"id":"30","name":"Example group",
                "status":"ENABLED","type":"SEARCH_STANDARD"}}),
        ),
        gaql(
            "ads",
            "ad_group_ad",
            &[
                ("adGroupAd.ad.id", "id", Bigint),
                ("adGroup.id", "ad_group_id", Bigint),
                ("adGroupAd.status", "status", Varchar),
                ("adGroupAd.ad.name", "name", Varchar),
                ("adGroupAd.ad.type", "ad_type", Varchar),
                ("adGroupAd.ad.finalUrls", "final_urls", Json),
                ("adGroupAd.ad.displayUrl", "display_url", Varchar),
            ],
            history(
                "ad_history",
                "Current ad placement in an ad group",
                &["ad_group_id", "id"],
            )
            .fk("ad_group_id", "ad_groups.id")
            .alias("ad_type", "type")
            .pii(&["name", "display_url", "final_urls"]),
            json!({"adGroup":{"id":"30"},"adGroupAd":{"status":"ENABLED","ad":{"id":"40",
                "name":"Example ad","type":"RESPONSIVE_SEARCH_AD","finalUrls":["https://example.com/catalog"],
                "displayUrl":"example.com/catalog"}}}),
        ),
    ]
}

// The resolved GAQL endpoint still identifies the account on a zero-row report.
impl RestStreamSpec {
    pub(crate) fn ads_report_customer(&self) -> Option<&str> {
        if self.replace_window.as_ref()?.partition_columns != ["customer_id"] {
            return None;
        }
        let customer = self
            .path
            .strip_suffix("/googleAds:search")?
            .rsplit_once("/customers/")?
            .1;
        (!customer.is_empty() && customer.bytes().all(|b| b.is_ascii_digit())).then_some(customer)
    }
}

// The loader deletes by UTC date while Google reports by the account or property's local
// date, which runs from one day behind UTC (UTC-12) to one day ahead (UTC+14).
//
// Lower bound (guaranteed): GAQL `LAST_30_DAYS` and GA4 `30daysAgo`..`yesterday` cover local
// days -30..-1. Ahead of UTC that starts at UTC day -29, so a 29-day cutoff never deletes an
// older historical day that was not requested, in any time zone. At or west of UTC the local
// day -30 is merged, not replaced.
//
// Upper bound (not bounded yet): the delete is `date >= cutoff` with no end date, so rows
// dated on the local today or later, which the request excludes, are deleted too. They come
// back once a later request covers them. An account-time-zone upper limit is not wired.
const LOOKBACK_DAYS: u32 = 29;
const ADS_DATE_RANGE: &str = "LAST_30_DAYS";
const GA4_START_DATE: &str = "30daysAgo";

fn report_window(lookback_days: u32, partition_columns: Vec<String>) -> ReplaceWindowSpec {
    ReplaceWindowSpec {
        date_column: "date".into(),
        lookback_days,
        partition_columns,
        timezone: None,
        exact_window_days: None,
    }
}

fn ad_stats() -> Vec<StreamBlueprint> {
    use ColumnType::*;
    let account = ("customer.id", "customer_id", Bigint);
    let campaign = ("campaign.id", "campaign_id", Bigint);
    let group = ("adGroup.id", "ad_group_id", Bigint);
    let ad = ("adGroupAd.ad.id", "ad_id", Bigint);
    let criterion = ("adGroupCriterion.criterionId", "criterion_id", Bigint);
    let date = ("segments.date", "date", Date);
    let network = ("segments.adNetworkType", "ad_network_type", Varchar);
    let device = ("segments.device", "device", Varchar);
    let interactions = ("metrics.interactions", "interactions", Bigint);

    let stats = |table, from, grain, keys: &[AdField], extra: &[AdField], row: Value| {
        let pk = keys
            .iter()
            .map(|&(_, column, _)| column)
            .collect::<Vec<_>>();
        let mut contract = entity(table, grain, &pk, &[])
            .cursor("date")
            .alias("_archway_pk", "_fivetran_id")
            .deletes(
                "Replace the customer's rows dated on or after the UTC date 29 days ago with the GAQL LAST_30_DAYS result. Older rows merge.",
            );
        for (key, target) in [
            ("customer_id", "accounts.id"),
            ("campaign_id", "campaigns.id"),
            ("ad_group_id", "ad_groups.id"),
            ("ad_id", "ads.id"),
        ] {
            if pk.contains(&key) {
                contract = contract.fk(key, target);
            }
        }
        contract = match table {
            "campaign_stats" => contract.alias("campaign_id", "id"),
            "ad_group_stats" => contract.alias("ad_group_id", "id"),
            "keyword_stats" => contract.alias("criterion_id", "ad_group_criterion_criterion_id"),
            _ => contract,
        };
        let mut fields = keys.to_vec();
        fields.extend_from_slice(&[
            ("metrics.impressions", "impressions", Bigint),
            ("metrics.clicks", "clicks", Bigint),
            ("metrics.costMicros", "cost_micros", Bigint),
            ("metrics.conversions", "conversions", Double),
            ("metrics.conversionsValue", "conversions_value", Double),
        ]);
        fields.extend_from_slice(extra);
        let mut report = gaql(
            table,
            &format!("{from} WHERE segments.date DURING {ADS_DATE_RANGE}"),
            &fields,
            contract,
            row,
        );
        report.spec.replace_window = Some(report_window(LOOKBACK_DAYS, vec!["customer_id".into()]));
        report
    };

    let mut account_row = json!({"customer":{"id":"1234567890"},
        "segments":{"date":"2026-01-02","device":"DESKTOP","adNetworkType":"SEARCH"},
        "metrics":{"clicks":"3","impressions":"120","costMicros":"2050000",
            "conversions":1.5,"conversionsValue":15.0}});
    let mut campaign_row = account_row.clone();
    campaign_row["campaign"] = json!({"id":"20"});
    let mut group_row = campaign_row.clone();
    group_row["adGroup"] = json!({"id":"30"});
    let mut ad_row = group_row.clone();
    ad_row["adGroupAd"] = json!({"ad":{"id":"40"}});
    let mut keyword_row = group_row.clone();
    keyword_row["segments"] = json!({"date":"2026-01-02"});
    keyword_row["adGroupCriterion"] =
        json!({"criterionId":"50","keyword":{"text":"sample","matchType":"EXACT"}});
    account_row["metrics"]["interactions"] = json!("5");
    campaign_row["metrics"]["interactions"] = json!("5");
    campaign_row["metrics"]["viewThroughConversions"] = json!("2");
    campaign_row["metrics"]["allConversions"] = json!(3.5);
    campaign_row["metrics"]["allConversionsValue"] = json!(30.0);

    vec![
        stats(
            "account_stats",
            "customer",
            "One customer per day, device and network",
            &[account, date, device, network],
            &[interactions],
            account_row,
        ),
        stats(
            "campaign_stats",
            "campaign",
            "One campaign per customer, day, device and network",
            &[account, campaign, date, device, network],
            &[
                interactions,
                (
                    "metrics.viewThroughConversions",
                    "view_through_conversions",
                    Bigint,
                ),
                ("metrics.allConversions", "all_conversions", Double),
                (
                    "metrics.allConversionsValue",
                    "all_conversions_value",
                    Double,
                ),
            ],
            campaign_row,
        ),
        stats(
            "ad_group_stats",
            "ad_group",
            "One ad group per campaign, day, device and network",
            &[account, campaign, group, date, device, network],
            &[],
            group_row,
        ),
        stats(
            "ad_stats",
            "ad_group_ad",
            "One ad placement per day, device and network",
            &[account, campaign, group, ad, date, device, network],
            &[],
            ad_row,
        ),
        stats(
            "keyword_stats",
            "keyword_view",
            "One keyword criterion per ad group and day",
            &[account, campaign, group, criterion, date],
            &[
                ("adGroupCriterion.keyword.text", "keyword_text", Varchar),
                ("adGroupCriterion.keyword.matchType", "match_type", Varchar),
            ],
            keyword_row,
        ),
    ]
}

pub(super) fn google_ads() -> ErdBlueprint {
    let mut streams = ad_history();
    streams.extend(ad_stats());
    blueprint(
        "google_ads",
        "https://googleads.googleapis.com",
        "https://fivetran.com/docs/connectors/applications/google-ads/connector-schema.md",
        google_oauth(
            "GOOGLE_ADS",
            BTreeMap::from([(
                "developer-token".into(),
                "GOOGLE_ADS_DEVELOPER_TOKEN".into(),
            )]),
            BTreeMap::from([(
                "login-customer-id".into(),
                "GOOGLE_ADS_LOGIN_CUSTOMER_ID".into(),
            )]),
        ),
        streams,
        vec![
            improvement(
                "Ambiguous metric grain",
                "CAMPAIGN_STATS uses a synthetic ID with date and customer.",
                "Merge each report on its resource IDs, reporting date and selected segments.",
            ),
            improvement(
                "Latest-state joins require ranking",
                "AD_HISTORY keys include updated_at alongside ad and ad group IDs.",
                "Merge on ad group and ad ID. Expose extraction time as the snapshot date.",
            ),
        ],
    )
    .var(
        "customer_id",
        SourceVarSpec {
            env: "GOOGLE_ADS_CUSTOMER_ID".into(),
            required: true,
            default: None,
            example: Some("1234567890".into()),
            format: VarFormat::Digits,
            normalizers: vec![VarNormalizer::Trim, VarNormalizer::StripDashes],
            secret: false,
        },
    )
}

// The Data API returns values by position in each requested dimension or metric list.
type ReportFields<'a> = &'a [(&'a str, &'a str, ColumnType, &'a str)];

fn ga4_report(
    table: &str,
    view: &str,
    grain: &str,
    key: &[&str],
    dimensions: ReportFields<'_>,
    metrics: ReportFields<'_>,
    pii: &[&str],
) -> StreamBlueprint {
    let headers = |fields: ReportFields<'_>| {
        fields
            .iter()
            .map(|(api, _, _, _)| json!({"name": api}))
            .collect::<Vec<_>>()
    };
    let values = |fields: ReportFields<'_>| {
        fields
            .iter()
            .map(|(_, _, _, sample)| json!({"value": sample}))
            .collect::<Vec<_>>()
    };
    let order = dimensions
        .iter()
        .map(|(api, _, _, _)| json!({"dimension": {"dimensionName": api}}))
        .collect::<Vec<_>>();
    let mut report = stream(
        table,
        "/v1beta/properties/{{var.property_id}}:runReport",
        "rows",
        entity(view, grain, key, &[])
            .pii(pii)
            .cursor("date")
            .alias("_archway_pk", "_fivetran_id")
            .deletes(
                "Replace rows dated on or after the UTC date 29 days ago with the 30daysAgo..yesterday report. An empty report clears that window. Older rows merge.",
            ),
        json!({
            "dimensionHeaders": headers(dimensions), "metricHeaders": headers(metrics),
            "rows": [{"dimensionValues": values(dimensions), "metricValues": values(metrics)}],
            "rowCount": 1
        }),
    )
    .post(json!({
        "dateRanges": [{"startDate": GA4_START_DATE, "endDate": "yesterday"}],
        "dimensions": headers(dimensions), "metrics": headers(metrics), "orderBys": order,
        "offset": "{{offset}}", "limit": "{{limit}}"
    }))
    .pagination(PaginationSpec::Offset {
        offset_param: "offset".into(),
        limit_param: "limit".into(),
        page_size: 10_000,
        start_offset: 0,
    });
    report.spec.replace_window = Some(report_window(LOOKBACK_DAYS, vec![]));
    for (array, fields) in [("dimensionValues", dimensions), ("metricValues", metrics)] {
        for (index, &(_, column, ty, _)) in fields.iter().enumerate() {
            report
                .spec
                .column_map
                .insert(format!("{array}.{index}.value"), column.into());
            report.spec.column_types.insert(column.into(), ty);
        }
    }
    report
}

pub(super) fn ga4() -> ErdBlueprint {
    use ColumnType::{Bigint, Date, Decimal, Double, Varchar};

    let date = ("date", "date", Date, "20260102");
    let users = ("totalUsers", "total_users", Bigint, "17");
    let new_users = ("newUsers", "new_users", Bigint, "7");
    let sessions = ("sessions", "sessions", Bigint, "24");
    let engaged = ("engagedSessions", "engaged_sessions", Bigint, "16");
    let views = ("screenPageViews", "screen_page_views", Bigint, "39");
    let purchases = ("ecommercePurchases", "ecommerce_purchases", Bigint, "3");
    let revenue = ("purchaseRevenue", "purchase_revenue", Decimal, "123.4567");
    let events = ("keyEvents", "key_events", Double, "4.5");
    blueprint(
        "ga4",
        "https://analyticsdata.googleapis.com",
        "https://fivetran.com/docs/connectors/applications/google-analytics-4/connector-schema.md",
        google_oauth("GA4", BTreeMap::new(), BTreeMap::new()),
        vec![
            ga4_report(
                "property_daily_metrics",
                "property_daily_metrics",
                "One day in a single-property dataset",
                &["date"],
                &[date],
                &[
                    ("activeUsers", "active_users", Bigint, "15"),
                    new_users, users, sessions, engaged, views, purchases, revenue, events,
                ],
                &[],
            ),
            ga4_report(
                "traffic_acquisition",
                "traffic_acquisition_session_source_medium_report",
                "One session channel group, source, medium and campaign per day",
                &["date", "session_default_channel_group", "session_source", "session_medium", "session_campaign_name"],
                &[
                    date,
                    ("sessionDefaultChannelGroup", "session_default_channel_group", Varchar, "Organic Search"),
                    ("sessionSource", "session_source", Varchar, "search"),
                    ("sessionMedium", "session_medium", Varchar, "organic"),
                    ("sessionCampaignName", "session_campaign_name", Varchar, "(organic)"),
                ],
                &[users, new_users, sessions, engaged, purchases, revenue, events],
                &["session_source", "session_medium", "session_campaign_name"],
            ),
            ga4_report(
                "page_performance",
                "pages_path_report",
                "One page path per day",
                &["date", "page_path"],
                &[date, ("pagePath", "page_path", Varchar, "/catalog")],
                &[
                    views,
                    users,
                    ("eventCount", "event_count", Bigint, "77"),
                    ("bounceRate", "bounce_rate", Double, "0.25"),
                    ("engagementRate", "engagement_rate", Double, "0.75"),
                ],
                &["page_path"],
            ),
            ga4_report(
                "ecommerce_items",
                "ecommerce_items_report",
                "One item ID, name, brand and category per day",
                &["date", "item_id", "item_name", "item_brand", "item_category"],
                &[
                    date,
                    ("itemId", "item_id", Varchar, "item-1"),
                    ("itemName", "item_name", Varchar, "Sample item"),
                    ("itemBrand", "item_brand", Varchar, "Sample brand"),
                    ("itemCategory", "item_category", Varchar, "Accessories"),
                ],
                &[
                    ("itemsViewed", "items_viewed", Bigint, "11"),
                    ("itemsAddedToCart", "items_added_to_cart", Bigint, "5"),
                    ("itemsPurchased", "items_purchased", Bigint, "3"),
                    ("itemRevenue", "item_revenue", Decimal, "98.7654"),
                ],
                &[],
            ),
        ],
        vec![
            improvement(
                "Opaque report identifiers",
                "GA4 report tables include a generated _fivetran_id alongside the property and date.",
                "Use one property per dataset and merge on the visible date and dimension keys. Expose the encoded key for compatibility.",
            ),
            improvement(
                "Silent gaps after inactivity",
                "Fivetran temporarily skips a report after 30 days without data for a property.",
                "Run all four reports on every sync and replace the previous 29 UTC days to pick up late events.",
            ),
        ],
    )
    .var(
        "property_id",
        SourceVarSpec {
            env: "GA4_PROPERTY_ID".into(),
            required: true,
            default: None,
            example: Some("123456789".into()),
            format: VarFormat::Digits,
            normalizers: vec![VarNormalizer::Trim, VarNormalizer::StripPrefix("properties/".into())],
            secret: false,
        },
    )
}
