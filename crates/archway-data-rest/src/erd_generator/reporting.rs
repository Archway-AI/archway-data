use super::*;

fn meta_object(
    table: &str,
    edge: &str,
    view: &str,
    id: &str,
    links: &[(&str, &str, &str, &str)],
) -> StreamBlueprint {
    let mut fields = vec![
        ("id", "id"),
        ("account_id", "account_id"),
        ("name", "name"),
        ("status", "status"),
        ("effective_status", "effective_status"),
        ("created_time", "created_at"),
        ("updated_time", "updated_at"),
    ];
    let mut row = json!({
        "id":id,
        "account_id":"11","name":"Spring","status":"ACTIVE","effective_status":"ACTIVE",
        "created_time":"2026-01-01T16:00:00+0000","updated_time":"2026-01-02T08:00:00-0800"
    });
    for &(field, column, _, value) in links {
        fields.push((field, column));
        row[field] = json!(value);
    }
    let mut contract = entity(
        view,
        "One current record per Meta object ID",
        &["id"],
        &fields,
    )
    .cursor("updated_at")
    .alias("created_at", "created_time")
    .alias("updated_at", "updated_time")
    .pii(&["name"])
    .deletes("Retain archived or deleted statuses when returned. Missing IDs do not delete rows.");
    for &(_, column, target, _) in links {
        contract = contract.fk(column, target);
    }
    let select = fields
        .iter()
        .map(|(field, _)| *field)
        .collect::<Vec<_>>()
        .join(",");
    stream(
        table,
        &format!("/v27.0/act_000000000000000/{edge}"),
        "data",
        contract,
        json!({"data":[row]}),
    )
    .query(&[("fields", &select), ("limit", "100")])
    .pagination(PaginationSpec::NextLink {
        link_path: "paging.next".into(),
    })
}

pub(super) fn meta_ads() -> ErdBlueprint {
    let campaign = ("campaign_id", "campaign_id", "campaigns.id", "21");
    let ad_set = ("adset_id", "ad_set_id", "ad_sets.id", "31");
    let insights = stream(
        "insights",
        "",
        "data",
        entity(
            "basic_ad",
            "One ad per account and reporting day",
            &["account_id", "ad_id", "date"],
            &[
                ("date_start", "date"),
                ("account_id", "account_id"),
                ("campaign_id", "campaign_id"),
                ("adset_id", "ad_set_id"),
                ("ad_id", "ad_id"),
                ("ad_name", "ad_name"),
                ("adset_name", "ad_set_name"),
                ("impressions", "impressions"),
                ("clicks", "clicks"),
                ("spend", "spend"),
                ("reach", "reach"),
                ("frequency", "frequency"),
                ("inline_link_clicks", "inline_link_clicks"),
            ],
        )
        .fk("campaign_id", "campaigns.id")
        .fk("ad_set_id", "ad_sets.id")
        .fk("ad_id", "ads.id")
        .alias("_archway_pk", "_fivetran_id")
        .alias("ad_set_id", "adset_id")
        .alias("ad_set_name", "adset_name")
        .pii(&["ad_name", "ad_set_name"])
        .cursor("date")
        .deletes(
            "Refresh the last seven days of returned totals. Missing days are not tombstones.",
        ),
        json!({"data":[{"date_start":"2026-01-02","date_stop":"2026-01-02","account_id":"11",
          "campaign_id":"21","adset_id":"31","ad_id":"41","ad_name":"Spring","impressions":"120",
          "adset_name":"Spring","reach":"100","frequency":"1.2","inline_link_clicks":"1",
          "clicks":"3","spend":"2.05"}]}),
    )
    .query(&[
        ("level", "ad"),
        ("time_increment", "1"),
        ("date_preset", "last_7d"),
        (
            "fields",
            "date_start,account_id,campaign_id,adset_id,ad_id,ad_name,adset_name,\
             impressions,clicks,spend,reach,frequency,inline_link_clicks",
        ),
    ])
    .job(
        AsyncJobSpec {
            submit_path: "/v27.0/act_000000000000000/insights".into(),
            submit_method: HttpMethod::Post,
            submit_body: None,
            job_id_path: "report_run_id".into(),
            poll_path: "/v27.0/{job_id}".into(),
            poll_method: HttpMethod::Get,
            poll_body: None,
            submit_errors_path: None,
            allowed_download_hosts: Vec::new(),
            allow_empty_download: false,
            ndjson_parent_id_field: None,
            status_path: "async_status".into(),
            done_values: vec!["Job Completed".into()],
            failed_values: vec!["Job Failed".into(), "Job Skipped".into()],
            download_path: Some("/v27.0/{job_id}/insights".into()),
            download_url_path: None,
            format: AsyncDownloadFormat::Json,
            poll_interval_ms: Some(1000),
            max_polls: Some(60),
            timeout_seconds: Some(900),
        },
        json!({"report_run_id":"51"}),
        json!({"id":"51","async_status":"Job Completed","async_percent_completion":100}),
    )
    .pagination(PaginationSpec::NextLink {
        link_path: "paging.next".into(),
    });
    blueprint(
        "meta_ads",
        "https://graph.facebook.com",
        "https://fivetran.com/docs/connectors/applications/facebook-ads/connector-schema.md",
        bearer("META_ADS_ACCESS_TOKEN"),
        vec![
            meta_object("campaigns", "campaigns", "campaign_history", "21", &[]),
            meta_object("ad_sets", "adsets", "ad_set_history", "31", &[campaign]),
            meta_object("ads", "ads", "ad_history", "41", &[campaign, ad_set]),
            insights,
        ],
        vec![
            improvement(
                "Mutable column sets",
                "AD_SET_HISTORY flattens targeting and promoted object keys into families of columns.",
                "Select a fixed set of status and identity fields and keep any additional response keys in raw JSON.",
            ),
            improvement(
                "Duplicated totals after history joins",
                "CAMPAIGN_HISTORY and AD_HISTORY use both ID and update time in their keys.",
                "Keep one current row per ID so daily insights join to one ad. History views expose only the latest state.",
            ),
        ],
    )
}

fn gaql(table: &str, query: &str, contract: EntityBlueprint, row: Value) -> StreamBlueprint {
    stream(
        table,
        "/v24/customers/0000000000/googleAds:search",
        "results",
        contract,
        json!({"results":[row]}),
    )
    .post(json!({"query":query,"pageToken":"{{pageToken}}"}))
    .pagination(body_cursor("nextPageToken", "pageToken"))
}

pub(super) fn google_ads() -> ErdBlueprint {
    let metadata = |contract: EntityBlueprint| {
        contract
            .alias("_archway_extracted_at", "updated_at")
            .pii(&["name"])
            .deletes("Keep REMOVED when reported by GAQL. Do not infer deletion from absence.")
    };
    blueprint(
        "google_ads",
        "https://googleads.googleapis.com",
        "https://fivetran.com/docs/connectors/applications/google-ads/connector-schema.md",
        AuthSpec::BearerWithHeader {
            env: "GOOGLE_ADS_ACCESS_TOKEN".into(),
            header: "developer-token".into(),
            header_env: "GOOGLE_ADS_DEVELOPER_TOKEN".into(),
        },
        vec![
            gaql(
                "campaigns",
                "SELECT customer.id, campaign.id, campaign.name, campaign.status, \
                 campaign.advertising_channel_type FROM campaign",
                metadata(entity(
                    "campaign_history",
                    "Current campaign in one customer account",
                    &["id"],
                    &[
                        ("customer.id", "customer_id"),
                        ("campaign.id", "id"),
                        ("campaign.name", "name"),
                        ("campaign.status", "status"),
                        ("campaign.advertisingChannelType", "advertising_channel_type"),
                    ],
                )),
                json!({"customer":{"id":"10"},
                       "campaign":{"id":"20","name":"Test campaign","status":"ENABLED","advertisingChannelType":"SEARCH"}}),
            ),
            gaql(
                "ad_groups",
                "SELECT campaign.id, ad_group.id, ad_group.name, \
                 ad_group.status, ad_group.type FROM ad_group",
                metadata(entity("ad_group_history", "Current ad group in one customer account", &["id"],
                    &[
                        ("campaign.id", "campaign_id"),
                        ("adGroup.id", "id"),
                        ("adGroup.name", "name"),
                        ("adGroup.status", "status"),
                        ("adGroup.type", "type"),
                    ]).fk("campaign_id", "campaigns.id")),
                json!({"campaign":{"id":"20"},
                       "adGroup":{"id":"30","name":"Test group","status":"ENABLED","type":"SEARCH_STANDARD"}}),
            ),
            gaql(
                "ads",
                "SELECT ad_group.id, ad_group_ad.ad.id, ad_group_ad.ad.name, \
                 ad_group_ad.ad.type, ad_group_ad.status FROM ad_group_ad",
                metadata(entity("ad_history", "Current ad placement in an ad group", &["ad_group_id", "id"],
                    &[
                        ("adGroup.id", "ad_group_id"),
                        ("adGroupAd.ad.id", "id"),
                        ("adGroupAd.ad.name", "name"),
                        ("adGroupAd.ad.type", "type"),
                        ("adGroupAd.status", "status"),
                    ]).fk("ad_group_id", "ad_groups.id")),
                json!({"adGroup":{"id":"30"},
                       "adGroupAd":{"ad":{"id":"40","name":"Test ad","type":"RESPONSIVE_SEARCH_AD"},"status":"ENABLED"}}),
            ),
            gaql(
                "campaign_stats",
                "SELECT customer.id, campaign.id, segments.date, segments.device, \
                 segments.ad_network_type, metrics.clicks, metrics.impressions, metrics.cost_micros, \
                 metrics.conversions, metrics.conversions_value FROM campaign \
                 WHERE segments.date DURING LAST_30_DAYS",
                entity(
                    "campaign_stats",
                    "One campaign per customer, day, device and ad network",
                    &["customer_id", "campaign_id", "date", "device", "ad_network_type"],
                    &[
                        ("customer.id", "customer_id"),
                        ("campaign.id", "campaign_id"),
                        ("segments.date", "date"),
                        ("segments.adNetworkType", "ad_network_type"),
                        ("segments.device", "device"),
                        ("metrics.clicks", "clicks"),
                        ("metrics.impressions", "impressions"),
                        ("metrics.costMicros", "cost_micros"),
                        ("metrics.conversions", "conversions"),
                        ("metrics.conversionsValue", "conversions_value"),
                    ],
                )
                .fk("campaign_id", "campaigns.id")
                .cursor("date")
                .alias("_archway_pk", "_fivetran_id")
                .alias("campaign_id", "id")
                .deletes("Merge revised daily values over thirty days. Omitted zero rows do not clear old totals."),
                json!({"customer":{"id":"10"},"campaign":{"id":"20"},
                      "segments":{"date":"2026-01-02","device":"DESKTOP","adNetworkType":"SEARCH"},
                      "metrics":{"clicks":"3","impressions":"120","costMicros":"2050000","conversions":1.0,"conversionsValue":15.0}}),
            ),
        ],
        vec![
            improvement(
                "Ambiguous metric grain",
                "CAMPAIGN_STATS uses a synthetic ID with date and customer.",
                "Key rows by customer, campaign, day, device and network.",
            ),
            improvement(
                "Latest-state joins require ranking",
                "AD_HISTORY keys include updated_at alongside ad and ad group IDs.",
                "Merge on ad group and ad ID. Use extraction time as the snapshot date.",
            ),
        ],
    )
}

// GA4 returns positional value arrays. Use one ordered list for the request,
// merge key, projection and synthetic response so the positions agree.
type ReportFields<'a> = &'a [(&'a str, &'a str, &'a str)];

fn report(
    table: &str,
    view: &str,
    grain: &str,
    dimensions: ReportFields<'_>,
    metrics: ReportFields<'_>,
    pii: &[&str],
) -> StreamBlueprint {
    let headers = |fields: ReportFields<'_>| {
        fields
            .iter()
            .map(|(api, _, _)| json!({"name":api}))
            .collect::<Vec<_>>()
    };
    let values = |fields: ReportFields<'_>| {
        fields
            .iter()
            .map(|(_, _, sample)| json!({"value":sample}))
            .collect::<Vec<_>>()
    };
    let order = dimensions
        .iter()
        .map(|(api, _, _)| json!({"dimension":{"dimensionName":api}}))
        .collect::<Vec<_>>();
    let pk = dimensions
        .iter()
        .map(|(_, column, _)| *column)
        .collect::<Vec<_>>();
    let mut input = stream(
        table,
        "/v1beta/properties/000000000:runReport",
        "rows",
        entity(view, grain, &pk, &[])
            .pii(pii)
            .cursor("date")
            .alias("_archway_pk", "_fivetran_id")
            .deletes("Refresh 30 complete days. Missing or suppressed rows stay in place."),
        json!({"dimensionHeaders":headers(dimensions),"metricHeaders":headers(metrics),
          "rows":[{"dimensionValues":values(dimensions),"metricValues":values(metrics)}],"rowCount":1}),
    )
    .post(json!({"dateRanges":[{"startDate":"30daysAgo","endDate":"yesterday"}],
           "dimensions":headers(dimensions),"metrics":headers(metrics),"orderBys":order,
           "offset":"{{offset}}","limit":"{{limit}}"}))
    .pagination(PaginationSpec::Offset {
        offset_param: "offset".into(),
        limit_param: "limit".into(),
        page_size: 10000,
        start_offset: 0,
    });
    for (array, fields) in [("dimensionValues", dimensions), ("metricValues", metrics)] {
        for (i, (_, column, _)) in fields.iter().enumerate() {
            input
                .spec
                .column_map
                .insert(format!("{array}.{i}.value"), (*column).into());
        }
    }
    input
}

pub(super) fn ga4() -> ErdBlueprint {
    let date = ("date", "date", "20260102");
    let sessions = ("sessions", "sessions", "24");
    let users = ("totalUsers", "total_users", "17");
    let views = ("screenPageViews", "screen_page_views", "39");
    blueprint(
        "ga4",
        "https://analyticsdata.googleapis.com",
        "https://fivetran.com/docs/connectors/applications/google-analytics-4/connector-schema.md",
        bearer("GA4_ACCESS_TOKEN"),
        vec![
            report(
                "property_daily_metrics",
                "property_daily_metrics",
                "One day in a single-property dataset",
                &[date],
                &[
                    ("activeUsers", "active_users", "15"),
                    users,
                    sessions,
                    views,
                ],
                &[],
            ),
            report(
                "traffic_acquisition",
                "traffic_acquisition_session_source_medium_report",
                "One session source and medium per day in a single-property dataset",
                &[
                    date,
                    ("sessionSource", "session_source", "search"),
                    ("sessionMedium", "session_medium", "organic"),
                ],
                &[
                    users,
                    sessions,
                    ("engagedSessions", "engaged_sessions", "16"),
                ],
                &["session_source", "session_medium"],
            ),
            report(
                "page_performance",
                "pages_path_report",
                "One page path per day in a single-property dataset",
                &[date, ("pagePath", "page_path", "/catalog")],
                &[views, users, ("eventCount", "event_count", "77")],
                &["page_path"],
            ),
        ],
        vec![
            improvement(
                "Opaque report identifiers",
                "GA4 report tables include a generated _fivetran_id alongside the property and date.",
                "Use one property per dataset and merge on the visible date and dimension values. Expose the encoded key for compatibility.",
            ),
            improvement(
                "Silent gaps after inactivity",
                "Fivetran temporarily skips a report after 30 days without data for a property.",
                "Run all three reports on every sync and revisit the previous 30 days for late events.",
            ),
        ],
    )
}

pub(super) fn gong() -> ErdBlueprint {
    let calls = stream(
        "calls",
        "/v2/calls/extensive",
        "calls",
        entity(
            "call",
            "One Gong call by ID across workspaces",
            &["id"],
            &[
                ("metaData.id", "id"),
                ("metaData.workspaceId", "workspace_id"),
                ("metaData.primaryUserId", "primary_user_id"),
                ("metaData.title", "title"),
                ("metaData.started", "started_at"),
                ("metaData.scheduled", "scheduled_at"),
                ("metaData.duration", "duration"),
                ("metaData.direction", "direction"),
            ],
        )
        .fk("workspace_id", "workspaces.id")
        .fk("primary_user_id", "users.id")
        .pii(&["title", "primary_user_id"])
        .cursor("started_at")
        .alias("started_at", "started")
        .alias("scheduled_at", "scheduled")
        .deletes("Retain absent calls. Reconcile privacy removals separately."),
        json!({"calls":[{
           "metaData":{"id":"301","workspaceId":"101","primaryUserId":"201","title":"Demo",
                       "started":"2026-01-02T09:01:00-08:00","scheduled":"2026-01-02T09:00:00-08:00",
                       "duration":600,"direction":"Conference"},
           "parties":[{"id":"401","userId":"201","name":"Sample host","emailAddress":"host@example.invalid",
                       "speakerId":"1","affiliation":"Internal"},
                      {"id":"402","name":"Sample visitor","emailAddress":"visitor@example.invalid",
                       "speakerId":"2","affiliation":"External"}]
        }],"records":{"totalRecords":1,"currentPageSize":1,"currentPageNumber":0}}),
    )
    .post(json!({"filter":{"fromDateTime":"{{fromDateTime}}"},"cursor":"{{cursor}}",
                 "contentSelector":{"exposedFields":{"parties":true}}}))
    .incremental(IncrementalSpec {
        cursor_field: "metaData.started".into(),
        cursor_param: "fromDateTime".into(),
        cursor_location: CursorLocation::JsonBodyPlaceholder,
        cursor_template: None,
        cursor_format: CursorFormat::Iso8601,
        lookback_seconds: 86400,
        initial_value: None,
    })
    .pagination(body_cursor("records.cursor", "cursor"))
    .child(
        "parties",
        "call_id",
        entity("call_participant", "One participant ID per call", &["call_id", "id"],
            &[
                ("id", "id"),
                ("userId", "user_id"),
                ("name", "name"),
                ("emailAddress", "email_address"),
                ("speakerId", "speaker_id"),
                ("affiliation", "affiliation"),
            ])
            .table("call_parties")
            .fk("user_id", "users.id")
            .pii(&["id", "user_id", "name", "email_address", "speaker_id"])
            .alias("_archway_array_index", "index")
            .deletes("Replace all participants of each returned call, removing missing participants."),
    );
    blueprint(
        "gong",
        "https://api.gong.io",
        "https://fivetran.com/docs/connectors/applications/gong/connector-schema.md",
        AuthSpec::Basic {
            username_env: "GONG_ACCESS_KEY".into(),
            password_env: "GONG_ACCESS_KEY_SECRET".into(),
        },
        vec![
            stream(
                "workspaces",
                "/v2/workspaces",
                "workspaces",
                entity("workspace", "One company workspace", &["id"],
                    &[
                        ("id", "id"),
                        ("name", "name"),
                        ("description", "description"),
                    ]).pii(&["name", "description"]).deletes("Retain absent workspaces because permissions can change."),
                json!({"workspaces":[{"id":"101","name":"Test workspace","description":"Synthetic calls"}]}),
            ),
            stream(
                "users",
                "/v2/users",
                "users",
                entity("users", "One Gong user", &["id"],
                    &[
                        ("id", "id"),
                        ("emailAddress", "email_address"),
                        ("firstName", "first_name"),
                        ("lastName", "last_name"),
                        ("created", "created_at"),
                        ("active", "active"),
                    ])
                    .pii(&["id", "email_address", "first_name", "last_name"])
                    .cursor("created_at")
                    .alias("created_at", "created")
                    .deletes("Retain absent users. Mark inactive users with active=false."),
                json!({"users":[{"id":"201","emailAddress":"host@example.invalid","firstName":"Sample",
                    "lastName":"Host","created":"2025-08-01T12:00:00Z","active":true}],
                    "records":{"totalRecords":1,"currentPageSize":1,"currentPageNumber":0}}),
            )
            .pagination(cursor("records.cursor", "cursor")),
            calls,
        ],
        vec![
            improvement(
                "Array order as identity",
                "CALL_PARTICIPANT includes the array index in its primary key.",
                "Batch parties with calls. Key on call and participant IDs to survive reordering.",
            ),
            improvement(
                "Broad exposure of sensitive fields",
                "CALL exposes meeting and media URLs and USERS includes phone numbers.",
                "Skip media requests and limit scalar promotion to named fields. Restrict access to raw records that may contain contact details.",
            ),
        ],
    )
}
