use super::*;
use crate::{ReplaceWindowSpec, VarFormat, VarNormalizer};
use ColumnType::{Bigint, Boolean, Date, Decimal, Double, Timestamptz, Varchar};

fn typed(
    view: &str,
    grain: &str,
    pk: &[&str],
    columns: &[(&str, &str, ColumnType)],
) -> EntityBlueprint {
    let (paths, types): (Vec<_>, Vec<_>) = columns
        .iter()
        .map(|&(path, name, ty)| ((path, name), (name, ty)))
        .unzip();
    entity(view, grain, pk, &paths).types(&types)
}

fn path_var(env: &str, example: &str) -> SourceVarSpec {
    SourceVarSpec {
        env: env.into(),
        required: true,
        default: None,
        example: Some(example.into()),
        format: VarFormat::PathSegment,
        normalizers: vec![VarNormalizer::Trim],
        secret: false,
    }
}

pub(super) fn attentive() -> ErdBlueprint {
    let pages = cursor("nextPageToken", "pageToken");
    let subscribers = stream(
        "subscribers",
        "/v1/subscribers",
        "subscribers",
        typed(
            "subscriber",
            "One SMS or email subscriber",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("phone", "phone", Varchar),
                ("email", "email", Varchar),
                ("updatedAt", "updated_at", Timestamptz),
            ],
        )
        .pii(&["phone", "email"])
        .cursor("updated_at"),
        json!({"subscribers":[{"id":"sub-101","phone":"+12025550123",
            "email":"subscriber@example.invalid","updatedAt":"2026-01-02T09:15:00Z"}]}),
    )
    .pagination(pages.clone());
    let attributes = stream(
        "custom_attributes",
        "/v1/attributes/custom",
        "attributes",
        typed(
            "custom_attribute",
            "One custom attribute assigned to a subscriber",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("subscriberId", "subscriber_id", Varchar),
                ("name", "name", Varchar),
                ("value", "value", Varchar),
            ],
        )
        .fk("subscriber_id", "subscribers.id")
        .pii(&["subscriber_id", "value"]),
        json!({"attributes":[{"id":"attr-201","subscriberId":"sub-101",
            "name":"favorite_color","value":"navy"}]}),
    )
    .pagination(pages.clone());
    let events = stream(
        "events",
        "/v1/events",
        "events",
        typed(
            "event",
            "One message event on a subscriber channel",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("subscriberId", "subscriber_id", Varchar),
                ("timestamp", "timestamp", Timestamptz),
                ("eventType", "event_type", Varchar),
                ("channel", "channel", Varchar),
                ("messageId", "message_id", Varchar),
            ],
        )
        .fk("subscriber_id", "subscribers.id")
        .pii(&["subscriber_id"])
        .cursor("timestamp"),
        json!({"events":[
            {"id":"evt-301","subscriberId":"sub-101","timestamp":"2026-01-02T10:00:00Z",
             "eventType":"sms.sent","channel":"SMS","messageId":"msg-401"},
            {"id":"evt-302","subscriberId":"sub-101","timestamp":"2026-01-02T10:15:00Z",
             "eventType":"email.opened","channel":"EMAIL","messageId":"msg-402"}
        ]}),
    )
    .pagination(pages);
    blueprint(
        "attentive",
        "https://api.attentivemobile.com",
        "https://fivetran.com/docs/connectors/applications/attentive",
        bearer("ATTENTIVE_API_KEY"),
        vec![subscribers, attributes, events],
        vec![
            improvement(
                "Separate event tables",
                "Attentive webhooks distinguish SMS and email event types.",
                "The preview expects normalized exports. Query both channels through one event view keyed by event ID with a timestamp watermark.",
            ),
            improvement(
                "Contact details in subscriber joins",
                "Subscriber attributes can contain personal details alongside phone numbers and email addresses.",
                "Join attributes and events by subscriber ID and tag contact fields and attribute values as PII.",
            ),
        ],
    )
    .probe("/v1/webhooks", &[], "", json!([{"id":"hook-1","events":["sms.sent"]}]))
}

pub(super) fn yotpo() -> ErdBlueprint {
    let pages = PaginationSpec::PageNumber {
        page_param: "page".into(),
        page_size_param: Some("per_page".into()),
        page_size: 100,
        start_page: 1,
    };
    let products = stream(
        "products",
        "/v1/apps/{{var.app_key}}/products",
        "response.products",
        typed(
            "product",
            "One catalog product",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("sku", "sku", Varchar),
                ("name", "name", Varchar),
                ("price", "price", Decimal),
                ("updated_at", "updated_at", Timestamptz),
            ],
        )
        .cursor("updated_at"),
        json!({"response":{"products":[{"id":101,"sku":"MUG-NAVY","name":"Travel mug",
            "price":"24.9900","updated_at":"2026-01-01T09:00:00Z"}]}}),
    )
    .pagination(pages.clone());
    let reviews = stream(
        "reviews",
        "/v1/apps/{{var.app_key}}/reviews",
        "response.reviews",
        typed(
            "review",
            "One customer review of a product",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("product_id", "product_id", Bigint),
                ("score", "score", Bigint),
                ("title", "title", Varchar),
                ("content", "content", Varchar),
                ("user_email", "reviewer_email", Varchar),
                ("verified_buyer", "verified_buyer", Boolean),
                ("sentiment", "sentiment", Double),
                ("created_at", "created_at", Timestamptz),
                ("updated_at", "updated_at", Timestamptz),
            ],
        )
        .fk("product_id", "products.id")
        .pii(&["reviewer_email", "title", "content"])
        .alias("reviewer_email", "user_email")
        .cursor("updated_at"),
        json!({"response":{"reviews":[{"id":201,"product_id":101,"score":5,"title":"Stays hot",
            "content":"Kept my coffee warm all morning.","user_email":"buyer@example.invalid",
            "verified_buyer":true,"sentiment":0.94,"created_at":"2026-01-02T12:00:00Z",
            "updated_at":"2026-01-02T12:30:00Z"}]}}),
    )
    .pagination(pages.clone());
    let comments = stream(
        "review_comments",
        "/v1/apps/{{var.app_key}}/reviews/{review_id}/comments",
        "response.comments",
        typed(
            "review_comment",
            "One reply to a product review",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("content", "content", Varchar),
                ("created_at", "created_at", Timestamptz),
            ],
        )
        .types(&[("review_id", Bigint)])
        .fk("review_id", "reviews.id")
        .pii(&["content"])
        .cursor("created_at"),
        json!({"response":{"comments":[{"id":301,"content":"Thanks for sharing!",
            "created_at":"2026-01-03T08:00:00Z"}]}}),
    )
    .parent(parent_id("reviews", "review_id"))
    .pagination(pages);
    blueprint(
        "yotpo",
        "https://api.yotpo.com",
        "https://fivetran.com/docs/connectors/applications/yotpo",
        bearer("YOTPO_ACCESS_TOKEN"),
        vec![products, reviews, comments],
        vec![
            improvement(
                "Inline review replies",
                "The review schema includes a comment on the review itself.",
                "Store each reply by ID with its timestamp and review ID so several replies do not duplicate a score.",
            ),
            improvement(
                "Reviewer contact details",
                "The review exposes user_email alongside ratings and free text.",
                "Tag reviewer email, review text and comments as PII while keeping the user_email alias for existing queries.",
            ),
        ],
    )
    .var("app_key", path_var("YOTPO_APP_KEY", "example-store"))
    .probe(
        "/v1/apps/{{var.app_key}}/products",
        &[("per_page", "1")],
        "response.products",
        json!({"response":{"products":[{"id":101}]}}),
    )
}

pub(super) fn okendo() -> ErdBlueprint {
    let pages = PaginationSpec::NextLink {
        link_path: "nextUrl".into(),
    };
    let reviews = stream(
        "reviews",
        "/v1/stores/{{var.subscriber_id}}/reviews",
        "reviews",
        typed(
            "review",
            "One review of a Shopify product",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("productId", "product_id", Varchar),
                ("rating", "rating", Bigint),
                ("title", "title", Varchar),
                ("body", "body", Varchar),
                ("reviewer.email", "reviewer_email", Varchar),
                ("reviewer.displayName", "reviewer_name", Varchar),
                ("reviewer.isVerified", "is_verified", Boolean),
                ("dateCreated", "date_created", Timestamptz),
                ("dateUpdated", "date_updated", Timestamptz),
            ],
        )
        .pii(&["reviewer_email", "reviewer_name", "title", "body"])
        .cursor("date_updated"),
        json!({"reviews":[{"id":"rev-201","productId":"shopify-101","rating":4,
            "title":"Easy to carry","body":"Fits my cup holder.",
            "reviewer":{"email":"reviewer@example.invalid","displayName":"Sample Buyer","isVerified":true},
            "dateCreated":"2026-01-02T13:30:00Z","dateUpdated":"2026-01-02T14:00:00Z",
            "media":[{"type":"image","url":"https://media.example.invalid/mug-front.jpg"},
                     {"type":"image","url":"https://media.example.invalid/mug-side.jpg"}]}],
            "nextUrl":null}),
    )
    .pagination(pages.clone())
    .child(
        "media",
        "review_id",
        typed(
            "review_media",
            "One attachment at its position in a review",
            &["review_id", "_archway_array_index"],
            &[("type", "media_type", Varchar), ("url", "url", Varchar)],
        )
        .table("review_media")
        .types(&[("review_id", Varchar)])
        .alias("_archway_array_index", "media_index")
        .pii(&["url"])
        .deletes("Replace all media for each returned review."),
    );
    let questions = stream(
        "questions",
        "/v1/stores/{{var.subscriber_id}}/questions",
        "questions",
        typed(
            "question",
            "One customer question about a Shopify product",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("productId", "product_id", Varchar),
                ("body", "body", Varchar),
                ("customer.email", "customer_email", Varchar),
                ("dateCreated", "date_created", Timestamptz),
            ],
        )
        .pii(&["customer_email", "body"])
        .cursor("date_created"),
        json!({"questions":[{"id":"q-301","productId":"shopify-101","body":"Is the lid dishwasher safe?",
            "customer":{"email":"customer@example.invalid"},"dateCreated":"2026-01-03T09:00:00Z"}],
            "nextUrl":null}),
    )
    .pagination(pages);
    blueprint(
        "okendo",
        "https://api.okendo.io",
        "https://fivetran.com/docs/connectors/applications/okendo",
        AuthSpec::ApiKeyHeader {
            header: "X-Api-Key".into(),
            env: "OKENDO_API_KEY".into(),
            prefix: None,
        },
        vec![reviews, questions],
        vec![
            improvement(
                "Repeated media",
                "A review may contain multiple attachments of the same type.",
                "Key each attachment by review and array position and refresh the set when the review changes.",
            ),
            improvement(
                "Customer details in product feedback",
                "Reviews and questions include customer identity and free text.",
                "Tag names, email addresses, free text and media URLs as PII while retaining product IDs for analysis.",
            ),
        ],
    )
    .var("subscriber_id", path_var("OKENDO_SUBSCRIBER_ID", "store-101"))
    .headers(&[("okendo-api-version", "2025-02-01")])
    .probe(
        "/v1/stores/{{var.subscriber_id}}/reviews",
        &[("limit", "1")],
        "reviews",
        json!({"reviews":[{"id":"rev-201"}],"nextUrl":null}),
    )
}

fn report_timezone(env: &str) -> SourceVarSpec {
    SourceVarSpec {
        env: env.into(),
        required: false,
        default: Some("UTC".into()),
        example: Some("UTC".into()),
        format: VarFormat::HeaderValue,
        normalizers: vec![VarNormalizer::Trim],
        secret: false,
    }
}

fn campaign_report(
    name: &str,
    view: &str,
    path: &str,
    records: &str,
    columns: &[(&str, &str, ColumnType)],
    fixture: Value,
) -> StreamBlueprint {
    let mut report = stream(
        name,
        path,
        records,
        typed(
            view,
            "One campaign per ad account and completed local day",
            &["ad_account_id", "campaign_id", "date"],
            columns,
        )
        .fk("campaign_id", "campaigns.id")
        .cursor("date")
        .deletes(
            "Replace the previous 30 complete local days for accounts in the daily report. Retain accounts absent from the report.",
        ),
        fixture,
    );
    report.spec.replace_window = Some(ReplaceWindowSpec {
        date_column: "date".into(),
        lookback_days: 30,
        partition_columns: vec!["ad_account_id".into()],
        timezone: Some("{{var.timezone}}".into()),
        exact_window_days: Some(30),
        include_today: false,
    });
    report
}

pub(super) fn pinterest_ads() -> ErdBlueprint {
    let pages = cursor("bookmark", "bookmark");
    let campaigns = stream(
        "campaigns",
        "/v5/ad_accounts/{{var.ad_account_id}}/campaigns",
        "items",
        typed(
            "campaign_history",
            "One Pinterest campaign",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("ad_account_id", "ad_account_id", Varchar),
                ("name", "name", Varchar),
                ("status", "status", Varchar),
                ("objective_type", "objective_type", Varchar),
                ("daily_spend_cap", "daily_spend_cap", Bigint),
                ("updated_time", "updated_time", Timestamptz),
            ],
        )
        .pii(&["name"])
        .cursor("updated_time"),
        json!({"items":[{"id":"201","ad_account_id":"101","name":"Winter collection",
            "status":"ACTIVE","objective_type":"CONVERSIONS","daily_spend_cap":100000000,
            "updated_time":1767355200}],"bookmark":null}),
    )
    .pagination(pages.clone());
    let ad_groups = stream(
        "ad_groups",
        "/v5/ad_accounts/{{var.ad_account_id}}/ad_groups",
        "items",
        typed(
            "ad_group_history",
            "One Pinterest ad group in a campaign",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("campaign_id", "campaign_id", Varchar),
                ("name", "name", Varchar),
                ("status", "status", Varchar),
                ("bid_in_micro_currency", "bid_in_micro_currency", Bigint),
                ("updated_time", "updated_time", Timestamptz),
            ],
        )
        .fk("campaign_id", "campaigns.id")
        .pii(&["name"])
        .cursor("updated_time"),
        json!({"items":[{"id":"301","campaign_id":"201","name":"Gift ideas",
            "status":"ACTIVE","bid_in_micro_currency":1200000,"updated_time":1767355500}],"bookmark":null}),
    )
    .pagination(pages.clone());
    let ads = stream(
        "ads",
        "/v5/ad_accounts/{{var.ad_account_id}}/ads",
        "items",
        typed(
            "ad_history",
            "One promoted pin in an ad group",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("ad_group_id", "ad_group_id", Varchar),
                ("name", "name", Varchar),
                ("status", "status", Varchar),
                ("creative_type", "creative_type", Varchar),
                ("updated_time", "updated_time", Timestamptz),
            ],
        )
        .fk("ad_group_id", "ad_groups.id")
        .pii(&["name"])
        .cursor("updated_time"),
        json!({"items":[{"id":"401","ad_group_id":"301","name":"Navy travel mug",
            "status":"ACTIVE","creative_type":"REGULAR","updated_time":1767355800}],"bookmark":null}),
    )
    .pagination(pages);
    let analytics = campaign_report(
        "campaign_analytics_daily",
        "campaign_report",
        "/v5/ad_accounts/{{var.ad_account_id}}/campaigns/analytics",
        "",
        &[
            ("AD_ACCOUNT_ID", "ad_account_id", Varchar),
            ("CAMPAIGN_ID", "campaign_id", Varchar),
            ("DATE", "date", Date),
            ("IMPRESSION_1", "impressions", Bigint),
            ("CLICKTHROUGH_1", "clicks", Bigint),
            ("SPEND_IN_DOLLAR", "spend_in_dollar", Decimal),
            ("TOTAL_CONVERSIONS", "total_conversions", Double),
            ("TOTAL_CONVERSION_VALUE", "total_conversion_value", Decimal),
        ],
        json!([{"AD_ACCOUNT_ID":"101","CAMPAIGN_ID":"201","DATE":"2026-01-02",
            "IMPRESSION_1":1320,"CLICKTHROUGH_1":43,"SPEND_IN_DOLLAR":"26.3545",
            "TOTAL_CONVERSIONS":2.5,"TOTAL_CONVERSION_VALUE":"74.9700"}]),
    )
    .query(&[
        ("granularity", "DAY"),
        ("columns", "AD_ACCOUNT_ID,CAMPAIGN_ID,IMPRESSION_1,CLICKTHROUGH_1,SPEND_IN_DOLLAR,TOTAL_CONVERSIONS,TOTAL_CONVERSION_VALUE"),
    ]);
    blueprint(
        "pinterest_ads",
        "https://api.pinterest.com",
        "https://fivetran.com/docs/connectors/applications/pinterest-ads",
        bearer("PINTEREST_ACCESS_TOKEN"),
        vec![campaigns, ad_groups, ads, analytics],
        vec![
            improvement(
                "Campaign report grain",
                "Campaign reports can span accounts and reporting periods.",
                "The preview expects a complete daily export keyed by account, campaign and date. The loader replaces 30 complete local days per returned account. The request does not supply campaign IDs or date bounds.",
            ),
            improvement(
                "Mixed measurement units",
                "Campaign analytics include decimal spend and fractional conversion credit alongside integer counts.",
                "Keep spend and conversion value as exact decimals, conversion credit as a double and bids as integer microunits.",
            ),
        ],
    )
    .var("ad_account_id", SourceVarSpec {
        format: VarFormat::Digits,
        ..path_var("PINTEREST_AD_ACCOUNT_ID", "101")
    })
    .var("timezone", report_timezone("PINTEREST_ADS_TIMEZONE"))
    .probe(
        "/v5/ad_accounts/{{var.ad_account_id}}/campaigns",
        &[("page_size", "1")],
        "items",
        json!({"items":[{"id":"201"}],"bookmark":null}),
    )
}

pub(super) fn snapchat_ads() -> ErdBlueprint {
    let pages = PaginationSpec::NextLink {
        link_path: "paging.next_link".into(),
    };
    let campaigns = stream(
        "campaigns",
        "/v1/adaccounts/{{var.ad_account_id}}/campaigns",
        "campaigns",
        typed(
            "campaign_history",
            "One Snapchat campaign",
            &["id"],
            &[
                ("campaign.id", "id", Varchar),
                ("campaign.ad_account_id", "ad_account_id", Varchar),
                ("campaign.name", "name", Varchar),
                ("campaign.status", "status", Varchar),
                ("campaign.objective", "objective", Varchar),
                ("campaign.daily_budget_micro", "daily_budget_micro", Bigint),
                ("campaign.updated_at", "updated_at", Timestamptz),
            ],
        )
        .pii(&["name"])
        .cursor("updated_at"),
        json!({"campaigns":[{"sub_request_status":"SUCCESS","campaign":{
            "id":"cmp-201","ad_account_id":"acct-101","name":"New arrivals","status":"ACTIVE",
            "objective":"WEB_CONVERSION","daily_budget_micro":150000000,
            "updated_at":"2026-01-02T09:00:00Z"}}]}),
    )
    .pagination(pages.clone());
    let squads = stream(
        "ad_squads",
        "/v1/adaccounts/{{var.ad_account_id}}/adsquads",
        "adsquads",
        typed(
            "ad_squad_history",
            "One Snapchat ad squad in a campaign",
            &["id"],
            &[
                ("adsquad.id", "id", Varchar),
                ("adsquad.campaign_id", "campaign_id", Varchar),
                ("adsquad.name", "name", Varchar),
                ("adsquad.status", "status", Varchar),
                ("adsquad.bid_micro", "bid_micro", Bigint),
                ("adsquad.updated_at", "updated_at", Timestamptz),
            ],
        )
        .fk("campaign_id", "campaigns.id")
        .pii(&["name"])
        .cursor("updated_at"),
        json!({"adsquads":[{"sub_request_status":"SUCCESS","adsquad":{
            "id":"squad-301","campaign_id":"cmp-201","name":"Prospecting","status":"ACTIVE",
            "bid_micro":975000,"updated_at":"2026-01-02T09:15:00Z"}}]}),
    )
    .pagination(pages.clone());
    let ads = stream(
        "ads",
        "/v1/adaccounts/{{var.ad_account_id}}/ads",
        "ads",
        typed(
            "ad_history",
            "One Snapchat ad in an ad squad",
            &["id"],
            &[
                ("ad.id", "id", Varchar),
                ("ad.ad_squad_id", "ad_squad_id", Varchar),
                ("ad.name", "name", Varchar),
                ("ad.status", "status", Varchar),
                ("ad.creative_id", "creative_id", Varchar),
                ("ad.updated_at", "updated_at", Timestamptz),
            ],
        )
        .fk("ad_squad_id", "ad_squads.id")
        .pii(&["name"])
        .cursor("updated_at"),
        json!({"ads":[{"sub_request_status":"SUCCESS","ad":{
            "id":"ad-401","ad_squad_id":"squad-301","name":"Travel mug video","status":"ACTIVE",
            "creative_id":"video-501","updated_at":"2026-01-02T09:30:00Z"}}]}),
    )
    .pagination(pages.clone());
    let stats = campaign_report(
        "campaign_stats_daily",
        "campaign_daily_report",
        "/v1/adaccounts/{{var.ad_account_id}}/stats",
        "timeseries_stats",
        &[
            ("ad_account_id", "ad_account_id", Varchar),
            ("campaign_id", "campaign_id", Varchar),
            ("start_time", "date", Date),
            ("stats.impressions", "impressions", Bigint),
            ("stats.swipes", "swipes", Bigint),
            ("stats.spend", "spend_micro", Bigint),
            ("stats.conversion_purchases", "conversion_purchases", Bigint),
            ("stats.conversion_purchases_value", "conversion_purchases_value_micro", Bigint),
        ],
        json!({"timeseries_stats":[{"ad_account_id":"acct-101","campaign_id":"cmp-201",
            "start_time":"2026-01-02T00:00:00Z","stats":{"impressions":1830,"swipes":55,
                "spend":32125670,"conversion_purchases":3,"conversion_purchases_value":74970000}}]}),
    )
    .query(&[
        ("granularity", "DAY"),
        ("breakdown", "campaign"),
        ("fields", "impressions,swipes,spend,conversion_purchases,conversion_purchases_value"),
    ])
    .pagination(pages);
    blueprint(
        "snapchat_ads",
        "https://adsapi.snapchat.com",
        "https://fivetran.com/docs/connectors/applications/snapchat-ads",
        bearer("SNAPCHAT_ACCESS_TOKEN"),
        vec![campaigns, squads, ads, stats],
        vec![
            improvement(
                "Nested campaign time series",
                "Snapchat groups daily intervals under each campaign.",
                "The preview expects one flattened row per account, campaign and local day. The loader replaces 30 complete local days per returned account. The request does not supply date bounds.",
            ),
            improvement(
                "Ambiguous spend units",
                "Spend and purchase value use microunits alongside whole counts of purchases and swipes.",
                "Expose both amounts as integer columns with a _micro suffix so queries can convert units once after aggregation.",
            ),
        ],
    )
    .var("ad_account_id", path_var("SNAPCHAT_AD_ACCOUNT_ID", "acct-101"))
    .var("timezone", report_timezone("SNAPCHAT_ADS_TIMEZONE"))
    .probe(
        "/v1/adaccounts/{{var.ad_account_id}}/campaigns",
        &[("limit", "1")],
        "campaigns",
        json!({"campaigns":[{"sub_request_status":"SUCCESS","campaign":{"id":"cmp-201"}}]}),
    )
}
