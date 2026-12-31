use super::*;

pub(super) fn braze() -> ErdBlueprint {
    let pages = PaginationSpec::PageNumber {
        page_param: "page".into(),
        page_size_param: None,
        page_size: 100,
        start_page: 0,
    };
    let campaigns = stream(
        "campaigns",
        "/campaigns/list",
        "campaigns",
        entity(
            "campaign",
            "Latest observation of one Braze campaign",
            &["id"],
            &[("id", "id"), ("name", "name"), ("last_edited", "updated_at"), ("is_api_campaign", "is_api_campaign")],
        )
        .cursor("updated_at")
        .deletes("Include archived campaigns. Retain absent campaigns without inferring deletion."),
        json!({"campaigns":[{"id":"campaign_demo","name":"Welcome","last_edited":"2025-01-01T00:00:00Z",
                            "is_api_campaign":false,"tags":["onboarding"]}],"message":"success"}),
    )
    .query(&[("include_archived", "true")])
    .pagination(pages.clone());
    let canvases = stream(
        "canvases",
        "/canvas/list",
        "canvases",
        entity(
            "canvas",
            "Latest observation of one Canvas",
            &["id"],
            &[("id", "id"), ("name", "name"), ("last_edited", "updated_at"), ("status", "status")],
        )
        .cursor("updated_at")
        .deletes("Include archived canvases and keep the last observed status."),
        json!({"canvases":[{"id":"canvas_demo","name":"New users","last_edited":"2025-01-03T00:00:00Z",
                           "tags":[],"status":"active"}],"message":"success"}),
    )
    .query(&[("include_archived", "true")])
    .pagination(pages.clone())
    .incremental(IncrementalSpec {
        cursor_field: "last_edited".into(),
        cursor_param: "last_edit.time[gt]".into(),
        cursor_location: CursorLocation::QueryParam,
        cursor_template: None,
        cursor_format: CursorFormat::Iso8601,
        lookback_seconds: 60,
        initial_value: None,
    });
    let segments = stream(
        "segments",
        "/segments/list",
        "segments",
        entity(
            "segment",
            "One audience segment",
            &["id"],
            &[
                ("id", "id"),
                ("name", "name"),
                ("analytics_tracking_enabled", "analytics_tracking_enabled"),
            ],
        )
        .deletes("Keep missing segments. Disabling analytics tracking does not delete a segment."),
        json!({"segments":[{"id":"segment_demo","name":"New","analytics_tracking_enabled":true,
                            "tags":[]}],"message":"success"}),
    )
    .pagination(pages);
    let analytics = stream(
        "campaign_analytics",
        "/campaigns/data_series",
        "data",
        entity(
            "campaign_analytics",
            "One campaign and reporting day",
            &["campaign_id", "report_date"],
            &[
                ("time", "report_date"),
                ("conversions", "conversions"),
                ("unique_recipients", "unique_recipients"),
                ("revenue", "revenue"),
            ],
        )
        .fk("campaign_id", "campaigns.id")
        .cursor("report_date")
        .alias("report_date", "time")
        .deletes("Merge the rolling seven-day window and keep previous days that fall outside it."),
        json!({"data":[{"time":"2025-01-02","conversions":4,"unique_recipients":35,"revenue":36.0}],
               "message":"success"}),
    )
    .query(&[("campaign_id", "{campaign_id}"), ("length", "7")])
    .parent(ParentStreamSpec {
        stream: "campaigns".into(),
        parent_key: "id".into(),
        placeholder: "campaign_id".into(),
        inject_field: Some("campaign_id".into()),
        max_parents: None,
    });
    blueprint(
        "braze",
        "https://rest.iad-01.braze.com",
        "https://fivetran.com/docs/connectors/applications/braze/connector-schema.md",
        bearer("BRAZE_REST_API_KEY"),
        vec![campaigns, canvases, segments, analytics],
        vec![
            improvement(
                "Versioned dimensions multiply joins",
                "CAMPAIGN and CANVAS key versions by ID and update time. Joining campaign metrics by ID alone can multiply rows.",
                "Merge current dimensions by ID and retain the edit time separately. Campaign-day joins have one current match.",
            ),
            improvement(
                "Channel-specific schema growth",
                "CAMPAIGN and CANVAS enumerate separate flags for message channels.",
                "Use compact list responses and stable identity fields. Keep tags in raw JSON without a detail request per dimension.",
            ),
        ],
    )
}
