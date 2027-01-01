use super::*;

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
