use super::*;

fn klaviyo_stream(
    name: &str,
    path: &str,
    contract: EntityBlueprint,
    row: Value,
) -> StreamBlueprint {
    stream(
        name,
        path,
        "data",
        contract,
        json!({"data":[row],"links":{"next":null}}),
    )
    .pagination(PaginationSpec::NextLink {
        link_path: "links.next".into(),
    })
}

fn klaviyo_entity(view: &str, grain: &str, columns: &[(&str, &str)]) -> EntityBlueprint {
    entity(view, grain, &["id"], columns)
        .types(&[
            ("created_at", ColumnType::Timestamptz),
            ("updated_at", ColumnType::Timestamptz),
        ])
        .cursor("updated_at")
        .alias("created_at", "created")
        .alias("updated_at", "updated")
}

fn klaviyo_incremental(
    stream: StreamBlueprint,
    field: &str,
    operator: &str,
    initial_value: Option<&str>,
) -> StreamBlueprint {
    stream
        .query(&[("sort", field)])
        .incremental(IncrementalSpec {
            cursor_field: format!("attributes.{field}"),
            cursor_param: "filter".into(),
            cursor_template: Some(format!("{operator}({field},{})", "{{cursor}}")),
            cursor_location: CursorLocation::QueryParam,
            cursor_format: CursorFormat::Iso8601,
            lookback_seconds: 300,
            initial_value: initial_value.map(str::to_owned),
        })
}

// Revision 2026-10-15 models a campaign as a container: name, builder and archive flag
// sit under `definition`, while status and send times belong to each campaign message.
// `status`, `sent_at` and `scheduled_at` stay as NULL dbt-facing columns; the opt-in
// `campaign_messages` stream carries the real values.
fn klaviyo_campaigns() -> StreamBlueprint {
    klaviyo_stream(
        "campaigns",
        "/api/campaigns",
        klaviyo_entity(
            "campaign",
            "One campaign container for one or more channel messages",
            &[
                ("id", "id"),
                ("attributes.created_at", "created_at"),
                ("attributes.updated_at", "updated_at"),
                ("attributes.definition.name", "name"),
                ("attributes.definition.archived", "archived"),
                ("attributes.definition.builder", "builder"),
                ("attributes.definition.color", "color"),
                ("attributes.definition.description", "description"),
                ("attributes.definition.send_settings", "send_settings"),
                ("attributes.status", "status"),
                ("attributes.sent_at", "sent_at"),
                ("attributes.scheduled_at", "scheduled_at"),
                ("relationships.campaign-messages.data", "message_ids"),
                ("relationships.campaign-audiences.data", "audience_ids"),
            ],
        )
        .types(&[
            ("archived", ColumnType::Boolean),
            ("send_settings", ColumnType::Json),
            ("message_ids", ColumnType::Json),
            ("audience_ids", ColumnType::Json),
            ("status", ColumnType::Varchar),
            ("sent_at", ColumnType::Timestamptz),
            ("scheduled_at", ColumnType::Timestamptz),
        ])
        .alias("scheduled_at", "scheduled")
        .deletes("Keep the archive flag on returned campaigns. Absence does not imply deletion."),
        json!({"type":"campaign","id":"campaign_demo","attributes":{
            "created_at":"2025-01-01T00:00:00+00:00","updated_at":"2025-01-02T08:00:00+00:00",
            "definition":{"name":"Summer","builder":"canvas","archived":false,"color":"2f6fde",
                          "description":"Summer launch","send_settings":{"send_timezone":"UTC",
                          "send_strategy":"static","send_passed_rltz_immediately":false,
                          "exit_condition_enabled":false,"exit_condition_conversion_metric_id":null}}},
            "relationships":{
                "campaign-audiences":{"data":[{"type":"campaign-audience","id":"audience_demo"}]},
                "campaign-messages":{"data":[{"type":"campaign-message","id":"message_demo"}]},
                "tags":{"data":[]}}}),
    )
    .query(&[("include", "campaign-messages,campaign-audiences")])
}

// One message per audience and channel. One request per campaign.
fn klaviyo_campaign_messages() -> StreamBlueprint {
    let mut messages = klaviyo_stream(
        "campaign_messages",
        "/api/campaigns/{campaign_id}/campaign-messages",
        klaviyo_entity(
            "campaign_message",
            "One message of a campaign, sent to one audience on one channel",
            &[
                ("id", "id"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
                ("attributes.definition.name", "name"),
                ("attributes.definition.status", "status"),
                ("attributes.definition.send_options.send_time", "send_time"),
                ("attributes.definition.send_options.send_times", "send_times"),
                ("attributes.definition.send_options.send_strategy", "send_strategy"),
                ("attributes.definition.tracking_options", "tracking_options"),
                ("relationships.campaign-audience.data.id", "audience_id"),
                ("relationships.campaign-variations.data", "variation_ids"),
            ],
        )
        .types(&[
            ("campaign_id", ColumnType::Varchar),
            ("send_time", ColumnType::Timestamptz),
            ("send_times", ColumnType::Json),
            ("tracking_options", ColumnType::Json),
            ("variation_ids", ColumnType::Json),
        ])
        .fk("campaign_id", "campaigns.id")
        .fk("audience_id", "campaign_audiences.id")
        .deletes("Merge the messages of every returned campaign. Absence does not imply deletion."),
        json!({"type":"campaign-message","id":"message_demo","attributes":{
            "created":"2025-01-01T00:00:00+00:00","updated":"2025-01-02T09:00:00+00:00",
            "definition":{"name":"Summer email","status":"sent",
                "tracking_options":{"is_add_utm":true,"is_tracking_clicks":true,"is_tracking_opens":true,
                    "tracking_params":[{"type":"static","name":"utm_campaign","value":"summer"}]},
                "send_options":{"send_time":"2025-01-03T00:00:00+00:00","send_times":{},
                    "send_strategy":"static","recipient_percentage":null,"throttling_type":"none",
                    "throttle_unit":null,"throttle_interval":null,"is_ignoring_unsubscribes":false},
                "ab_test":{"winner_metric":null,"winner_percentage":null,"winner_wait_hours":null}}},
            "relationships":{
                "campaign":{"data":{"type":"campaign","id":"campaign_demo"}},
                "campaign-audience":{"data":{"type":"campaign-audience","id":"audience_demo"}},
                "campaign-variations":{"data":[{"type":"campaign-variation","id":"variation_demo"}]}}}),
    )
    .parent(parent_id("campaigns", "campaign_id"));
    messages.spec.max_pages = 10_000;
    messages
}

// Audiences arrive only as sideloaded `included` resources of Get Campaigns.
fn klaviyo_campaign_audiences() -> StreamBlueprint {
    let audience = json!({"type":"campaign-audience","id":"audience_demo","attributes":{
        "created":"2025-01-01T00:00:00+00:00","updated":"2025-01-02T08:00:00+00:00",
        "definition":{"name":"Newsletter minus recent buyers","included":["list_demo"],
                      "excluded":["segment_demo"],"priority":1}},
        "relationships":{"campaign":{"data":{"type":"campaign","id":"campaign_demo"}},
            "campaign-messages":{"data":[{"type":"campaign-message","id":"message_demo"}]}}});
    let mut audiences = stream(
        "campaign_audiences",
        "/api/campaigns",
        "included",
        klaviyo_entity(
            "campaign_audience",
            "One audience of included and excluded lists or segments",
            &[
                ("id", "id"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
                ("attributes.definition.name", "name"),
                ("attributes.definition.included", "included_group_ids"),
                ("attributes.definition.excluded", "excluded_group_ids"),
                ("attributes.definition.priority", "priority"),
                ("relationships.campaign.data.id", "campaign_id"),
            ],
        )
        .types(&[
            ("included_group_ids", ColumnType::Json),
            ("excluded_group_ids", ColumnType::Json),
            ("priority", ColumnType::Bigint),
        ])
        .fk("campaign_id", "campaigns.id")
        .deletes("Merge audiences of returned campaigns. Absence does not imply deletion."),
        json!({"data":[],"included":[audience],"links":{"next":null}}),
    )
    .query(&[
        ("include", "campaign-audiences"),
        ("fields[campaign]", "id"),
    ])
    .pagination(PaginationSpec::NextLink {
        link_path: "links.next".into(),
    });
    audiences.spec.max_pages = 10_000;
    audiences
}

pub(super) fn klaviyo() -> ErdBlueprint {
    let metrics = klaviyo_stream(
        "metrics",
        "/api/metrics",
        klaviyo_entity(
            "metric",
            "One event metric",
            &[
                ("id", "id"),
                ("attributes.name", "name"),
                ("attributes.integration.id", "integration_id"),
                ("attributes.integration.name", "integration_name"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
            ],
        ),
        json!({"type":"metric","id":"metric_demo","attributes":{
            "name":"Placed Order","integration":{"id":"integration_demo","name":"Store"},
            "created":"2025-01-01T00:00:00Z","updated":"2025-01-02T00:00:00Z"}}),
    );
    let profiles = klaviyo_stream(
        "profiles",
        "/api/profiles",
        klaviyo_entity(
            "person",
            "One Klaviyo profile",
            &[
                ("id", "id"),
                ("attributes.email", "email"),
                ("attributes.phone_number", "phone_number"),
                ("attributes.external_id", "external_id"),
                ("attributes.first_name", "first_name"),
                ("attributes.last_name", "last_name"),
                ("attributes.organization", "organization"),
                ("attributes.title", "title"),
                ("attributes.location.city", "city"),
                ("attributes.location.region", "region"),
                ("attributes.location.country", "country"),
                ("attributes.location.zip", "zip"),
                ("attributes.location.timezone", "timezone"),
                ("attributes.properties", "properties"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
            ],
        )
        .types(&[("properties", ColumnType::Json)])
        .pii(&["email", "phone_number", "first_name", "last_name"])
        .alias("region", "state")
        .deletes("Profile removal has no list tombstone. Apply erasure requests separately."),
        json!({"type":"profile","id":"profile_demo","attributes":{
            "email":null,"phone_number":null,"external_id":"external_demo","first_name":null,
            "last_name":null,"organization":null,"title":null,
            "location":{"city":"Portland","region":"OR","country":"US","zip":"97201",
                        "timezone":"America/Los_Angeles"},
            "properties":{"preferred_categories":["stationery"]},
            "created":"2025-01-01T00:00:00Z","updated":"2025-01-02T04:00:00+04:00"}}),
    );
    let flows = klaviyo_stream(
        "flows",
        "/api/flows",
        klaviyo_entity(
            "flow",
            "One automation flow",
            &[
                ("id", "id"),
                ("attributes.name", "name"),
                ("attributes.status", "status"),
                ("attributes.archived", "archived"),
                ("attributes.trigger_type", "trigger_type"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
            ],
        )
        .types(&[("archived", ColumnType::Boolean)])
        .deletes("Retain missing flows and surface the archive flag on returned flows."),
        json!({"type":"flow","id":"flow_demo","attributes":{"name":"Welcome","status":"live",
            "archived":false,"trigger_type":"Added to List","created":"2025-01-01T00:00:00Z",
            "updated":"2025-01-02T00:00:00Z"}}),
    );
    let lists = klaviyo_stream(
        "lists",
        "/api/lists",
        klaviyo_entity(
            "list",
            "One subscriber list",
            &[
                ("id", "id"),
                ("attributes.name", "name"),
                ("attributes.opt_in_process", "opt_in_process"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
            ],
        ),
        json!({"type":"list","id":"list_demo","attributes":{
            "name":"Newsletter","opt_in_process":"double_opt_in",
            "created":"2025-01-01T00:00:00Z","updated":"2025-01-02T00:00:00Z"}}),
    );
    let segments = klaviyo_stream(
        "segments",
        "/api/segments",
        klaviyo_entity(
            "segment",
            "One audience segment",
            &[
                ("id", "id"),
                ("attributes.name", "name"),
                ("attributes.is_active", "is_active"),
                ("attributes.is_starred", "is_starred"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
            ],
        )
        .types(&[
            ("is_active", ColumnType::Boolean),
            ("is_starred", ColumnType::Boolean),
        ]),
        json!({"type":"segment","id":"segment_demo","attributes":{
            "name":"Recent buyers","is_active":true,"is_starred":false,
            "created":"2025-01-01T00:00:00Z","updated":"2025-01-02T00:00:00Z"}}),
    );
    let events = klaviyo_stream(
        "events",
        "/api/events",
        entity(
            "event",
            "One recorded profile event",
            &["id"],
            &[
                ("id", "id"),
                ("attributes.uuid", "uuid"),
                ("attributes.datetime", "occurred_at"),
                ("attributes.timestamp", "timestamp"),
                ("relationships.profile.data.id", "profile_id"),
                ("relationships.metric.data.id", "metric_id"),
                ("attributes.event_properties.$value", "value"),
                (
                    "attributes.event_properties.$attributed_message",
                    "campaign_id",
                ),
                ("attributes.event_properties.$attributed_flow", "flow_id"),
                ("attributes.event_properties", "event_properties"),
            ],
        )
        .types(&[
            ("occurred_at", ColumnType::Timestamptz),
            ("timestamp", ColumnType::Bigint),
            ("value", ColumnType::Decimal),
            ("event_properties", ColumnType::Json),
        ])
        .fk("profile_id", "profiles.id")
        .fk("metric_id", "metrics.id")
        .pii(&["profile_id"])
        .cursor("occurred_at")
        .alias("profile_id", "person_id")
        .alias("occurred_at", "datetime")
        .alias("value", "property_value")
        .deletes("Keep past events by ID. The feed has no deletion marker."),
        json!({"type":"event","id":"event_demo","attributes":{"uuid":"event_unique",
            "datetime":"2025-01-03T00:00:00Z","timestamp":1735862400,
            "event_properties":{"$value":42.75,"$attributed_message":"campaign_demo",
                                "$attributed_flow":"flow_demo","$message":"message_demo"}},
            "relationships":{"profile":{"data":{"type":"profile","id":"profile_demo"}},
                             "metric":{"data":{"type":"metric","id":"metric_demo"}}}}),
    );
    blueprint(
        "klaviyo",
        "https://a.klaviyo.com",
        "https://fivetran.com/docs/connectors/applications/klaviyo/connector-schema.md",
        AuthSpec::ApiKeyHeader {
            header: "Authorization".into(),
            env: "KLAVIYO_PRIVATE_KEY".into(),
            prefix: Some("Klaviyo-API-Key ".into()),
        },
        vec![
            metrics,
            klaviyo_incremental(profiles, "updated", "greater-than", Some("1970-01-01T00:00:00Z")),
            klaviyo_campaigns(),
            flows,
            lists,
            segments,
            klaviyo_incremental(events, "datetime", "greater-or-equal", None),
        ],
        vec![
            improvement(
                "Unbounded profile and event properties",
                "Unpacked PERSON and EVENT properties introduce new columns as properties change.",
                "Keep custom properties in JSON and project a stable set of profile and event fields.",
            ),
            improvement(
                "Ambiguous campaign attribution",
                "EVENT.campaign_id uses $message, which can identify a campaign message instead.",
                "Read $attributed_message and $attributed_flow from event properties. Keep $message in JSON.",
            ),
        ],
    )
    .headers(&[("revision", "2026-10-15"), ("Accept", "application/vnd.api+json")])
}

/// `klaviyo` plus per-campaign messages and sideloaded audiences. Each sync makes one
/// extra request per campaign.
pub(super) fn klaviyo_omnichannel() -> ErdBlueprint {
    let mut pack = klaviyo();
    let at = pack
        .streams
        .iter()
        .position(|s| s.spec.name == "campaigns")
        .map_or(pack.streams.len(), |i| i + 1);
    pack.streams.splice(
        at..at,
        [klaviyo_campaign_messages(), klaviyo_campaign_audiences()],
    );
    pack
}

const AD_ACCOUNT: &str = "/v27.0/{{var.ad_account_id}}";

fn meta_list(name: &str, path: &str, table: EntityBlueprint, row: Value) -> StreamBlueprint {
    let list = stream(name, path, "data", table, json!({"data":[row]}));
    let fields = list
        .spec
        .column_map
        .keys()
        .map(|field| match field.as_str() {
            "creative.id" => "creative{id}",
            field => field,
        })
        .collect::<Vec<_>>()
        .join(",");
    list.query(&[("fields", &fields), ("limit", "100")])
        .pagination(PaginationSpec::NextLink {
            link_path: "paging.next".into(),
        })
}

fn meta_insights() -> StreamBlueprint {
    use ColumnType::{Bigint, Date, Decimal, Double, Json};

    let fields = [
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
        ("cpc", "cpc"),
        ("cpm", "cpm"),
        ("ctr", "ctr"),
        ("actions", "actions"),
        ("action_values", "action_values"),
    ];
    let select = fields.map(|(source, _)| source).join(",");
    stream(
        "insights",
        "",
        "data",
        entity("basic_ad", "One ad per reporting day", &["date", "ad_id"], &fields)
        .types(&[
            ("date", Date),
            ("impressions", Bigint),
            ("clicks", Bigint),
            ("spend", Decimal),
            ("reach", Bigint),
            ("frequency", Double),
            ("inline_link_clicks", Bigint),
            ("cpc", Decimal),
            ("cpm", Decimal),
            ("ctr", Double),
            ("actions", Json),
            ("action_values", Json),
        ])
        .fk("campaign_id", "campaigns.id")
        .fk("ad_set_id", "ad_sets.id")
        .fk("ad_id", "ads.id")
        .alias("_archway_pk", "_fivetran_id")
        .alias("ad_set_id", "adset_id")
        .alias("ad_set_name", "adset_name")
        .pii(&["ad_name", "ad_set_name"])
        .cursor("date")
        .deletes("Refresh the last 30 days of returned totals. Missing days are not tombstones."),
        json!({"data":[{
            "date_start":"2026-01-02","date_stop":"2026-01-02","account_id":"1234567890",
            "campaign_id":"21","adset_id":"31","ad_id":"41","ad_name":"Spring ad",
            "adset_name":"Spring audience","impressions":"1000","clicks":"20","spend":"12.50",
            "reach":"800","frequency":"1.25","inline_link_clicks":"10",
            "cpc":"0.625","cpm":"12.50","ctr":"2.0",
            "actions":[{"action_type":"link_click","value":"10"},{"action_type":"purchase","value":"2"}],
            "action_values":[{"action_type":"purchase","value":"50.00"}]
        }]}),
    )
    .query(&[
        ("level", "ad"),
        ("time_increment", "1"),
        ("date_preset", "last_30d"),
        ("fields", &select),
    ])
    .job(
        AsyncJobSpec {
            submit_path: format!("{AD_ACCOUNT}/insights"),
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
            object_count_path: None,
            root_object_count_path: None,
        },
        json!({"report_run_id":"51"}),
        json!({"id":"51","async_status":"Job Completed","async_percent_completion":100}),
    )
    .pagination(PaginationSpec::NextLink { link_path: "paging.next".into() })
}

pub(super) fn meta_ads() -> ErdBlueprint {
    use crate::{VarFormat, VarNormalizer};
    use ColumnType::{Bigint, Timestamptz};

    let accounts = meta_list(
        "accounts",
        "/v27.0/me/adaccounts",
        entity(
            "account_history",
            "One current ad account",
            &["id"],
            &[
                ("id", "id"),
                ("account_id", "account_id"),
                ("name", "name"),
                ("currency", "currency"),
                ("timezone_name", "timezone_name"),
                ("account_status", "account_status"),
                ("created_time", "created_time"),
            ],
        )
        .types(&[("account_status", Bigint), ("created_time", Timestamptz)])
        .pii(&["name"]),
        json!({"id":"act_1234567890","account_id":"1234567890","name":"Demo account",
            "currency":"USD","timezone_name":"Etc/UTC","account_status":1,
            "created_time":"2025-01-01T00:00:00+0000"}),
    );
    let campaigns = meta_list(
        "campaigns",
        &format!("{AD_ACCOUNT}/campaigns"),
        entity(
            "campaign_history",
            "One current campaign",
            &["id"],
            &[
                ("id", "id"),
                ("account_id", "account_id"),
                ("name", "name"),
                ("status", "status"),
                ("effective_status", "effective_status"),
                ("objective", "objective"),
                ("buying_type", "buying_type"),
                ("daily_budget", "daily_budget"),
                ("lifetime_budget", "lifetime_budget"),
                ("start_time", "start_time"),
                ("stop_time", "stop_time"),
                ("created_time", "created_time"),
                ("updated_time", "updated_time"),
            ],
        )
        .types(&[
            ("daily_budget", Bigint),
            ("lifetime_budget", Bigint),
            ("start_time", Timestamptz),
            ("stop_time", Timestamptz),
            ("created_time", Timestamptz),
            ("updated_time", Timestamptz),
        ])
        .pii(&["name"])
        .cursor("updated_time"),
        json!({"id":"21","account_id":"1234567890","name":"Spring","status":"ACTIVE",
            "effective_status":"ACTIVE","objective":"OUTCOME_SALES","buying_type":"AUCTION",
            "daily_budget":"5000","lifetime_budget":"0","start_time":"2026-01-01T00:00:00+0000",
            "stop_time":"2026-01-31T00:00:00+0000","created_time":"2025-12-30T16:00:00+0000",
            "updated_time":"2026-01-02T08:00:00-0800"}),
    );
    let ad_sets = meta_list(
        "ad_sets",
        &format!("{AD_ACCOUNT}/adsets"),
        entity(
            "ad_set_history",
            "One current ad set",
            &["id"],
            &[
                ("id", "id"),
                ("account_id", "account_id"),
                ("campaign_id", "campaign_id"),
                ("name", "name"),
                ("status", "status"),
                ("effective_status", "effective_status"),
                ("optimization_goal", "optimization_goal"),
                ("billing_event", "billing_event"),
                ("bid_strategy", "bid_strategy"),
                ("daily_budget", "daily_budget"),
                ("lifetime_budget", "lifetime_budget"),
                ("start_time", "start_time"),
                ("end_time", "end_time"),
                ("updated_time", "updated_time"),
            ],
        )
        .types(&[
            ("daily_budget", Bigint),
            ("lifetime_budget", Bigint),
            ("start_time", Timestamptz),
            ("end_time", Timestamptz),
            ("updated_time", Timestamptz),
        ])
        .fk("campaign_id", "campaigns.id")
        .pii(&["name"])
        .cursor("updated_time"),
        json!({"id":"31","account_id":"1234567890","campaign_id":"21","name":"Spring audience",
            "status":"ACTIVE","effective_status":"ACTIVE","optimization_goal":"OFFSITE_CONVERSIONS",
            "billing_event":"IMPRESSIONS","bid_strategy":"LOWEST_COST_WITHOUT_CAP",
            "daily_budget":"1000","lifetime_budget":"0","start_time":"2026-01-01T00:00:00+0000",
            "end_time":"2026-01-31T00:00:00+0000","updated_time":"2026-01-02T08:00:00-0800"}),
    );
    let creatives = meta_list(
        "creatives",
        &format!("{AD_ACCOUNT}/adcreatives"),
        entity(
            "creative_history",
            "One current ad creative",
            &["id"],
            &[
                ("id", "id"),
                ("account_id", "account_id"),
                ("name", "name"),
                ("title", "title"),
                ("body", "body"),
                ("call_to_action_type", "call_to_action_type"),
                ("object_url", "object_url"),
                ("url_tags", "url_tags"),
            ],
        )
        .pii(&["name"]),
        json!({"id":"61","account_id":"1234567890","name":"Spring creative","title":"Spring sale",
             "body":"See the spring collection","call_to_action_type":"SHOP_NOW",
             "object_url":null,"url_tags":"utm_campaign=spring"}),
    );
    let ads = meta_list(
        "ads",
        &format!("{AD_ACCOUNT}/ads"),
        entity(
            "ad_history",
            "One current ad",
            &["id"],
            &[
                ("id", "id"),
                ("account_id", "account_id"),
                ("campaign_id", "campaign_id"),
                ("adset_id", "ad_set_id"),
                ("creative.id", "creative_id"),
                ("name", "name"),
                ("status", "status"),
                ("effective_status", "effective_status"),
                ("created_time", "created_time"),
                ("updated_time", "updated_time"),
            ],
        )
        .types(&[("created_time", Timestamptz), ("updated_time", Timestamptz)])
        .fk("campaign_id", "campaigns.id")
        .fk("ad_set_id", "ad_sets.id")
        .fk("creative_id", "creatives.id")
        .alias("ad_set_id", "adset_id")
        .pii(&["name"])
        .cursor("updated_time"),
        json!({"id":"41","account_id":"1234567890","campaign_id":"21","adset_id":"31",
            "creative":{"id":"61"},"name":"Spring ad","status":"ACTIVE","effective_status":"ACTIVE",
            "created_time":"2026-01-01T16:00:00+0000","updated_time":"2026-01-02T08:00:00-0800"}),
    );
    blueprint(
        "meta_ads",
        "https://graph.facebook.com",
        "https://fivetran.com/docs/connectors/applications/facebook-ads/connector-schema.md",
        bearer("META_ADS_ACCESS_TOKEN"),
        vec![accounts, campaigns, ad_sets, creatives, ads, meta_insights()],
        vec![
            improvement(
                "Duplicated totals after history joins",
                "CAMPAIGN_HISTORY and AD_HISTORY use both ID and update time in their keys.",
                "Keep one current row per ID so daily insights join to one ad. History views expose only the latest state.",
            ),
            improvement(
                "Duplicated spend after action joins",
                "Joining actions and action values can multiply rows for a single ad and day.",
                "Keep both arrays on the daily ad row. Select each conversion by action type before calculating return on ad spend.",
            ),
        ],
    )
    .probe(
        AD_ACCOUNT,
        &[("fields", crate::http::META_ACCOUNT_FIELDS)],
        "",
        json!({"id":"act_1234567890","name":"Demo account","account_status":1,"currency":"USD"}),
    )
    .var("ad_account_id", SourceVarSpec {
        env: "META_ADS_ACCOUNT_ID".into(),
        required: true,
        default: None,
        example: Some("act_1234567890".into()),
        format: VarFormat::PrefixedDigits,
        normalizers: vec![VarNormalizer::Trim, VarNormalizer::EnsurePrefix("act_".into())],
        secret: false,
    })
}
