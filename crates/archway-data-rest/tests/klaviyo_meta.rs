use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
};

use archway_data_rest::{
    ExecutionOptions, RestSourceExecutor, generate_erd_pack, generate_erd_pack_from_blueprint,
    klaviyo_omnichannel_blueprint, verify_erd_pack_offline,
};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, Method, Uri},
    routing::get,
};
use serde_json::{Value, json};

type Params = BTreeMap<String, String>;
type Fixtures = Arc<BTreeMap<String, Value>>;

async fn sync_pack(provider: &str, app: Router<Fixtures>, env: Params, path: &Path, runs: usize) {
    let mut pack = generate_erd_pack(provider).unwrap();
    let app = app.with_state(Arc::new(pack.fixtures));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    pack.spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for _ in 0..runs {
        RestSourceExecutor::sync(
            &pack.spec,
            &env,
            path,
            &pack.compat_view_options.source_schema,
            ExecutionOptions {
                allow_loopback_http: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    server.abort();
}

#[tokio::test]
async fn klaviyo_reads_all_campaigns_and_resumes_each_cursor_with_lookback() {
    let filters = Arc::new(Mutex::new(BTreeMap::<String, Vec<Option<String>>>::new()));
    let seen = filters.clone();
    let app = Router::new().route(
        "/api/{resource}",
        get(
            move |State(fixtures): State<Fixtures>,
                  uri: Uri,
                  Query(q): Query<Params>,
                  headers: HeaderMap| async move {
                assert_eq!(headers["revision"], "2026-10-15");
                assert_eq!(headers["accept"], "application/vnd.api+json");
                assert!(
                    headers["authorization"]
                        .as_bytes()
                        .starts_with(b"Klaviyo-API-Key ")
                );
                let name = uri.path().strip_prefix("/api/").unwrap();
                match name {
                    "campaigns" if q["include"] == "campaign-audiences" => {
                        assert_eq!(q["fields[campaign]"], "id");
                        // This JSON:API page has campaign data but omits `included`.
                        return Json(fixtures["campaigns_page1.json"].clone());
                    }
                    "campaigns" => assert_eq!(
                        q,
                        Params::from([(
                            "include".into(),
                            "campaign-messages,campaign-audiences".into()
                        )])
                    ),
                    "profiles" | "events" => {
                        assert_eq!(
                            q["sort"],
                            if name == "profiles" {
                                "updated"
                            } else {
                                "datetime"
                            }
                        );
                    }
                    "metrics" | "flows" | "lists" | "segments" => (),
                    _ => panic!("unexpected Klaviyo route"),
                }
                seen.lock()
                    .unwrap()
                    .entry(name.to_owned())
                    .or_default()
                    .push(q.get("filter").cloned());
                Json(fixtures[&format!("{name}_page1.json")].clone())
            },
        ),
    );
    let app = app.route(
        "/api/campaigns/campaign_demo/campaign-messages",
        get(|State(fixtures): State<Fixtures>| async move {
            Json(fixtures["campaign_messages_page1.json"].clone())
        }),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("marketing.duckdb");
    sync_pack(
        "klaviyo",
        app,
        Params::from([("KLAVIYO_PRIVATE_KEY".into(), "offline-placeholder".into())]),
        &path,
        2,
    )
    .await;
    let filters = filters.lock().unwrap();
    assert_eq!(filters["campaigns"], [None, None]);
    assert_eq!(
        filters["profiles"],
        [
            Some("greater-than(updated,1970-01-01T00:00:00Z)".into()),
            Some("greater-than(updated,2025-01-02T03:55:00+04:00)".into()),
        ]
    );
    assert_eq!(
        filters["events"],
        [
            None,
            Some("greater-or-equal(datetime,2025-01-02T23:55:00Z)".into()),
        ]
    );
    let db = duckdb::Connection::open(path).unwrap();
    let audiences: i64 = db
        .query_row(
            "SELECT count(*) FROM klaviyo_fivetran.campaign_audience",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(audiences, 0);
    let matches: i64 = db
        .query_row(
            "SELECT count(*) FROM klaviyo_fivetran.event e
         JOIN src_klaviyo.events raw ON raw.id = e.id
         JOIN klaviyo_fivetran.person p ON e.person_id = p.id
         JOIN klaviyo_fivetran.metric m ON e.metric_id = m.id
         JOIN klaviyo_fivetran.campaign c ON e.campaign_id = c.id
         JOIN klaviyo_fivetran.flow f ON e.flow_id = f.id
         CROSS JOIN klaviyo_fivetran.list l
         CROSS JOIN klaviyo_fivetran.segment g
         WHERE p.state = 'OR' AND typeof(p.properties) = 'JSON'
           AND l.opt_in_process = 'double_opt_in' AND g.is_active AND NOT g.is_starred
           AND m.integration_id = 'integration_demo'
           AND c.name = 'Summer' AND c.builder = 'canvas' AND NOT c.archived
           AND c.color = '2f6fde' AND c.status IS NULL AND c.sent_at IS NULL
           AND (c.message_ids->>'$[0].id') = 'message_demo'
           AND (c.audience_ids->>'$[0].id') = 'audience_demo'
           AND c.updated = TIMESTAMPTZ '2025-01-02 08:00:00+00' AND c.created < c.updated
           AND typeof(c.send_settings) = 'JSON' AND (c.send_settings->>'send_strategy') = 'static'
           AND typeof(c.archived) = 'BOOLEAN' AND typeof(e.datetime) = 'TIMESTAMP WITH TIME ZONE'
           AND typeof(raw.timestamp) = 'BIGINT' AND raw.timestamp = 1735862400
           AND typeof(e.timestamp) = 'TIMESTAMP WITH TIME ZONE' AND epoch(e.timestamp) = raw.timestamp
           AND typeof(e.event_properties) = 'JSON'
           AND typeof(e.property_value) = 'DECIMAL(18,4)' AND e.property_value = 42.75",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(matches, 1);
}

// Revision 2026-10-15 JSON:API shapes from Klaviyo's published OpenAPI documents.
fn omni_campaign(id: &str, name: &str, messages: &[&str], audiences: &[&str]) -> Value {
    let refs = |kind: &str, ids: &[&str]| -> Vec<Value> {
        ids.iter().map(|id| json!({"type":kind,"id":id})).collect()
    };
    json!({"type":"campaign","id":id,"attributes":{
        "created_at":"2026-01-01T00:00:00+00:00","updated_at":"2026-01-02T00:00:00+00:00",
        "definition":{"name":name,"builder":"canvas","archived":false,"color":null,"description":null,
            "send_settings":{"send_timezone":"UTC","send_strategy":"static",
                "send_passed_rltz_immediately":false,"exit_condition_enabled":false,
                "exit_condition_conversion_metric_id":null}}},
        "relationships":{
            "campaign-audiences":{"data":refs("campaign-audience", audiences),
                "links":{"self":"https://a.klaviyo.com/api/campaigns/x/relationships/campaign-audiences"}},
            "campaign-messages":{"data":refs("campaign-message", messages),
                "links":{"self":"https://a.klaviyo.com/api/campaigns/x/relationships/campaign-messages"}},
            "tags":{"data":[]}},
        "links":{"self":format!("https://a.klaviyo.com/api/campaigns/{id}/")}})
}

fn omni_audience(
    id: &str,
    campaign: &str,
    included: &[&str],
    excluded: &[&str],
    priority: i64,
) -> Value {
    json!({"type":"campaign-audience","id":id,"attributes":{
        "created":"2026-01-01T00:00:00+00:00","updated":"2026-01-02T00:00:00+00:00",
        "definition":{"name":null,"included":included,"excluded":excluded,"priority":priority}},
        "relationships":{"campaign":{"data":{"type":"campaign","id":campaign}}},
        "links":{"self":format!("https://a.klaviyo.com/api/campaign-audiences/{id}/")}})
}

fn omni_message(
    id: &str,
    name: &str,
    campaign: &str,
    audience: &str,
    status: &str,
    send_time: &str,
) -> Value {
    json!({"type":"campaign-message","id":id,"attributes":{
        "created":"2026-01-01T00:00:00+00:00","updated":"2026-01-03T00:00:00+00:00",
        "definition":{"name":name,"status":status,
            "tracking_options":{"is_add_utm":true,"is_tracking_clicks":true,"is_tracking_opens":true,
                "tracking_params":[{"type":"dynamic","name":"utm_campaign","value":"campaign_name"}]},
            "send_options":{"send_time":send_time,"send_times":null,"send_strategy":"static",
                "recipient_percentage":null,"throttling_type":"none","throttle_unit":null,
                "throttle_interval":null,"is_ignoring_unsubscribes":false},
            "ab_test":{"winner_metric":null,"winner_percentage":null,"winner_wait_hours":null}}},
        "relationships":{
            "campaign":{"data":{"type":"campaign","id":campaign}},
            "campaign-audience":{"data":{"type":"campaign-audience","id":audience}},
            "campaign-variations":{"data":[{"type":"campaign-variation","id":format!("{id}_v")}]}},
        "links":{"self":format!("https://a.klaviyo.com/api/campaign-messages/{id}/")}})
}

/// `attributed` is a 2026-10-15 message ID, a legacy campaign ID, or absent.
fn omni_event(id: &str, attributed: Option<&str>, value: f64) -> Value {
    let mut properties = json!({"$value": value});
    if let Some(attributed) = attributed {
        properties["$attributed_message"] = json!(attributed);
    }
    json!({"type":"event","id":id,"attributes":{"uuid":id,"datetime":"2026-01-04T00:00:00+00:00",
        "timestamp":1767484800,"event_properties":properties},
        "relationships":{"profile":{"data":{"type":"profile","id":"profile_demo"}},
                         "metric":{"data":{"type":"metric","id":"metric_demo"}}}})
}

/// Campaign list, sideloaded audience pages (linked by `links.next`), the messages of each
/// campaign and one page of events.
struct Omni {
    campaigns: Value,
    audience_pages: Vec<Vec<Value>>,
    messages: BTreeMap<String, Vec<Value>>,
    events: Vec<Value>,
}

/// Sync the omnichannel pack twice against `omni` and return the campaigns whose messages
/// were requested.
async fn sync_omni(omni: Omni, path: &Path) -> Vec<String> {
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = requests.clone();
    let Omni {
        campaigns,
        audience_pages,
        messages,
        events,
    } = omni;
    let pages = audience_pages.len();
    let app = Router::new()
        .route(
            "/api/campaigns",
            get(move |Query(q): Query<Params>| {
                let (campaigns, audience_pages) = (campaigns.clone(), audience_pages.clone());
                async move {
                    Json(match q["include"].as_str() {
                        "campaign-audiences" => {
                            assert_eq!(q["fields[campaign]"], "id");
                            let page: usize = q.get("page[cursor]").map_or(0, |p| p.parse().unwrap());
                            let next = (page + 1 < pages).then(|| {
                                format!(
                                    "/api/campaigns?include=campaign-audiences&fields%5Bcampaign%5D=id&page%5Bcursor%5D={}",
                                    page + 1
                                )
                            });
                            json!({"data":[],"included":audience_pages[page],
                                   "links":{"self":"https://a.klaviyo.com/api/campaigns/","next":next}})
                        }
                        "campaign-messages,campaign-audiences" => campaigns,
                        _ => panic!("unexpected include"),
                    })
                }
            }),
        )
        .route(
            "/api/campaigns/{id}/campaign-messages",
            get(
                move |axum::extract::Path(id): axum::extract::Path<String>| {
                    let data = messages[&id].clone();
                    seen.lock().unwrap().push(id);
                    async move { Json(json!({"data":data,"links":{"next":null}})) }
                },
            ),
        )
        .route(
            "/api/events",
            get(move || {
                let events = events.clone();
                async move { Json(json!({"data":events,"links":{"next":null}})) }
            }),
        )
        .fallback(|State(fixtures): State<Fixtures>, uri: Uri| async move {
            let name = uri.path().strip_prefix("/api/").unwrap().to_owned();
            Json(fixtures[&format!("{name}_page1.json")].clone())
        });
    let mut pack = generate_erd_pack("klaviyo").unwrap();
    let app = app.with_state(Arc::new(pack.fixtures.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    pack.spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let env = Params::from([("KLAVIYO_PRIVATE_KEY".into(), "offline-placeholder".into())]);
    for _ in 0..2 {
        RestSourceExecutor::sync(
            &pack.spec,
            &env,
            path,
            "src_klaviyo",
            ExecutionOptions {
                allow_loopback_http: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    server.abort();
    let mut fanout = requests.lock().unwrap().clone();
    fanout.sort();
    fanout
}

fn query_rows<T>(
    db: &duckdb::Connection,
    sql: &str,
    row: impl FnMut(&duckdb::Row<'_>) -> duckdb::Result<T>,
) -> Vec<T> {
    db.prepare(sql)
        .unwrap()
        .query_map([], row)
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap()
}

/// Attribute each event to the exact message it names. Only an event that names the legacy
/// campaign ID (no matching message) falls back to the campaign, and it never joins the
/// campaign's messages, so sibling email and SMS messages cannot multiply it.
const ATTRIBUTED_EVENTS: &str = "
    SELECT e.id AS event_id, m.id AS message_id, m.audience_id, c.id AS campaign_id,
           CASE WHEN m.id IS NULL THEN 'campaign_fallback' ELSE 'message' END AS attribution,
           e.property_value
      FROM klaviyo_fivetran.event e
      LEFT JOIN klaviyo_fivetran.campaign_message m ON m.id = e.campaign_id
      JOIN klaviyo_fivetran.campaign c ON c.id = coalesce(m.campaign_id, e.campaign_id)";

#[test]
fn klaviyo_default_pack_includes_messages_and_audiences() {
    let pack = generate_erd_pack("klaviyo").unwrap();
    let names: Vec<_> = pack.spec.streams.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "metrics",
            "profiles",
            "campaigns",
            "campaign_messages",
            "campaign_audiences",
            "flows",
            "lists",
            "segments",
            "events"
        ]
    );
    let messages = &pack.spec.streams[3];
    assert_eq!(
        messages.path,
        "/api/campaigns/{campaign_id}/campaign-messages"
    );
    let parent = messages.parent_stream.as_ref().unwrap();
    assert_eq!(
        (parent.stream.as_str(), parent.inject_field.as_deref()),
        ("campaigns", Some("campaign_id"))
    );
    let report = verify_erd_pack_offline(&pack).unwrap();
    assert_eq!(report.view_rows["campaign_message"], 1);
    assert_eq!(report.view_rows["campaign_audience"], 1);
    let alias = generate_erd_pack_from_blueprint(&klaviyo_omnichannel_blueprint()).unwrap();
    assert_eq!(alias.compat_views_sql, pack.compat_views_sql);
}

#[tokio::test]
async fn omnichannel_campaigns_join_messages_audiences_and_attributed_events() {
    let campaigns = json!({"data":[
        omni_campaign("01CAMPAIGNEMAIL", "Winter launch", &["01MSGEMAIL"], &["01AUDEMAIL"]),
        omni_campaign("01CAMPAIGNSMS", "Flash sale", &["01MSGSMS"], &["01AUDSMS"])],
        "links":{"self":"https://a.klaviyo.com/api/campaigns/","next":null}});
    let omni = Omni {
        campaigns,
        audience_pages: vec![vec![
            omni_audience(
                "01AUDEMAIL",
                "01CAMPAIGNEMAIL",
                &["01LISTNEWS"],
                &["01SEGBUYERS"],
                1,
            ),
            omni_audience("01AUDSMS", "01CAMPAIGNSMS", &["01SEGBUYERS"], &[], 1),
        ]],
        messages: BTreeMap::from([
            (
                "01CAMPAIGNEMAIL".to_owned(),
                vec![omni_message(
                    "01MSGEMAIL",
                    "Email",
                    "01CAMPAIGNEMAIL",
                    "01AUDEMAIL",
                    "sent",
                    "2026-01-03T15:00:00+00:00",
                )],
            ),
            (
                "01CAMPAIGNSMS".to_owned(),
                vec![omni_message(
                    "01MSGSMS",
                    "SMS",
                    "01CAMPAIGNSMS",
                    "01AUDSMS",
                    "scheduled",
                    "2026-01-05T18:00:00+00:00",
                )],
            ),
        ]),
        events: vec![
            // Attributed by the legacy campaign ID and by a 2026-10-15 message ID.
            omni_event("01EVTA", Some("01CAMPAIGNEMAIL"), 40.0),
            omni_event("01EVTB", Some("01MSGSMS"), 12.5),
        ],
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("omni.duckdb");
    assert_eq!(
        sync_omni(omni, &path).await,
        [
            "01CAMPAIGNEMAIL",
            "01CAMPAIGNEMAIL",
            "01CAMPAIGNSMS",
            "01CAMPAIGNSMS"
        ]
    );
    let db = duckdb::Connection::open(path).unwrap();
    let rows = query_rows(
        &db,
        &format!(
            "SELECT a.event_id, c.name, a.attribution, m.status, a.property_value::VARCHAR
               FROM ({ATTRIBUTED_EVENTS}) a
               JOIN klaviyo_fivetran.campaign c ON c.id = a.campaign_id
               LEFT JOIN klaviyo_fivetran.campaign_message m ON m.id = a.message_id
              ORDER BY a.event_id"
        ),
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, String>(4)?,
            ))
        },
    );
    let row = |e: &str, c: &str, a: &str, s: Option<&str>, v: &str| {
        (e.into(), c.into(), a.into(), s.map(str::to_owned), v.into())
    };
    assert_eq!(
        rows,
        [
            row(
                "01EVTA",
                "Winter launch",
                "campaign_fallback",
                None,
                "40.0000"
            ),
            row(
                "01EVTB",
                "Flash sale",
                "message",
                Some("scheduled"),
                "12.5000"
            ),
        ]
    );
    // Each message, its campaign and its audience join one to one.
    let messages = query_rows(
        &db,
        "SELECT m.id, c.name, m.status, m.send_time::VARCHAR, a.included_group_ids->>'$[0]'
           FROM klaviyo_fivetran.campaign_message m
           JOIN klaviyo_fivetran.campaign c ON c.id = m.campaign_id
           JOIN klaviyo_fivetran.campaign_audience a ON a.id = m.audience_id AND a.campaign_id = c.id
          WHERE c.status IS NULL AND typeof(m.send_time) = 'TIMESTAMP WITH TIME ZONE'
            AND typeof(m.tracking_options) = 'JSON' AND typeof(a.excluded_group_ids) = 'JSON'
            AND (m.variation_ids->>'$[0].id') = m.id || '_v'
            AND (c.message_ids->>'$[0].id') = m.id AND (c.audience_ids->>'$[0].id') = a.id
          ORDER BY m.id",
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        },
    );
    assert_eq!(
        messages,
        [
            (
                "01MSGEMAIL".into(),
                "Winter launch".into(),
                "sent".into(),
                "2026-01-03 15:00:00+00".into(),
                "01LISTNEWS".into(),
            ),
            (
                "01MSGSMS".into(),
                "Flash sale".into(),
                "scheduled".into(),
                "2026-01-05 18:00:00+00".into(),
                "01SEGBUYERS".into(),
            ),
        ]
    );
    // Replays merge: one row per message and audience.
    let counts: (i64, i64) = db
        .query_row(
            "SELECT (SELECT count(*) FROM src_klaviyo.campaign_messages),
                    (SELECT count(*) FROM src_klaviyo.campaign_audiences)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (2, 2));
}

// One campaign sends an email and an SMS message to different audiences. Joining events
// through the campaign would count every event once per sibling message.
#[tokio::test]
async fn multi_message_campaign_attributes_each_event_exactly_once() {
    let campaign = "01CAMPAIGN";
    let audiences = ["01AUDEMAIL", "01AUDSMS", "01AUDHOLDOUT"];
    let omni = Omni {
        campaigns: json!({"data":[omni_campaign(campaign, "Winter launch",
            &["01MSGEMAIL", "01MSGSMS"], &audiences)],
            "links":{"self":"https://a.klaviyo.com/api/campaigns/","next":null}}),
        // Klaviyo sideloads per page, so the email audience appears on both pages; the later
        // copy (priority 2) is the one kept.
        audience_pages: vec![
            vec![
                omni_audience("01AUDEMAIL", campaign, &["01LISTNEWS"], &["01SEGBUYERS"], 1),
                // Both group arrays empty.
                omni_audience("01AUDSMS", campaign, &[], &[], 1),
            ],
            vec![
                omni_audience("01AUDEMAIL", campaign, &["01LISTNEWS"], &["01SEGBUYERS"], 2),
                // Empty included groups with an exclusion.
                omni_audience("01AUDHOLDOUT", campaign, &[], &["01SEGBUYERS"], 3),
            ],
        ],
        messages: BTreeMap::from([(
            campaign.to_owned(),
            vec![
                omni_message(
                    "01MSGEMAIL",
                    "Email",
                    campaign,
                    "01AUDEMAIL",
                    "sent",
                    "2026-01-03T15:00:00+00:00",
                ),
                omni_message(
                    "01MSGSMS",
                    "SMS",
                    campaign,
                    "01AUDSMS",
                    "sent",
                    "2026-01-03T16:00:00+00:00",
                ),
            ],
        )]),
        events: vec![
            omni_event("01EVTEMAIL", Some("01MSGEMAIL"), 40.0),
            omni_event("01EVTSMS", Some("01MSGSMS"), 12.5),
            omni_event("01EVTLEGACY", Some(campaign), 7.25),
            omni_event("01EVTNONE", None, 100.0),
        ],
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("multi.duckdb");
    assert_eq!(sync_omni(omni, &path).await, [campaign, campaign]);
    let db = duckdb::Connection::open(path).unwrap();

    let rows = query_rows(
        &db,
        &format!(
            "SELECT event_id, message_id, audience_id, campaign_id, attribution,
                    property_value::VARCHAR
               FROM ({ATTRIBUTED_EVENTS}) ORDER BY event_id"
        ),
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        },
    );
    let some = |s: &str| Some(s.to_owned());
    assert_eq!(
        rows,
        [
            (
                "01EVTEMAIL".into(),
                some("01MSGEMAIL"),
                some("01AUDEMAIL"),
                campaign.into(),
                "message".into(),
                "40.0000".into()
            ),
            (
                "01EVTLEGACY".into(),
                None,
                None,
                campaign.into(),
                "campaign_fallback".into(),
                "7.2500".into()
            ),
            (
                "01EVTSMS".into(),
                some("01MSGSMS"),
                some("01AUDSMS"),
                campaign.into(),
                "message".into(),
                "12.5000".into()
            ),
        ]
    );
    // One row per attributed event and the exact attributed revenue; the unattributed event
    // is excluded.
    let (rows, events, revenue, by_message): (i64, i64, String, String) = db
        .query_row(
            &format!(
                "SELECT count(*), count(DISTINCT event_id), sum(property_value)::VARCHAR,
                        sum(property_value) FILTER (WHERE attribution = 'message')::VARCHAR
                   FROM ({ATTRIBUTED_EVENTS})"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(
        (rows, events, revenue.as_str(), by_message.as_str()),
        (3, 3, "59.7500", "52.5000")
    );
    // The campaign-level join this replaces doubles every event across the two messages.
    let naive: i64 = db
        .query_row(
            "SELECT count(*) FROM klaviyo_fivetran.event e
               JOIN klaviyo_fivetran.campaign_message m
                 ON m.campaign_id = coalesce(
                      (SELECT x.campaign_id FROM klaviyo_fivetran.campaign_message x
                        WHERE x.id = e.campaign_id), e.campaign_id)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(naive, 6);

    // Audiences: one row per ID across pages, the last copy wins, and empty group arrays
    // stay empty JSON arrays rather than NULL or phantom members.
    let audiences = query_rows(
        &db,
        "SELECT id, campaign_id, priority, json_array_length(included_group_ids),
                json_array_length(excluded_group_ids), included_group_ids->>'$[0]',
                excluded_group_ids->>'$[0]'
           FROM klaviyo_fivetran.campaign_audience ORDER BY id",
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
            ))
        },
    );
    let audience = |id: &str, p, inc, exc, first_inc: Option<&str>, first_exc: Option<&str>| {
        (
            id.to_owned(),
            campaign.to_owned(),
            p,
            inc,
            exc,
            first_inc.map(str::to_owned),
            first_exc.map(str::to_owned),
        )
    };
    assert_eq!(
        audiences,
        [
            audience(
                "01AUDEMAIL",
                2,
                1,
                1,
                Some("01LISTNEWS"),
                Some("01SEGBUYERS")
            ),
            audience("01AUDHOLDOUT", 3, 0, 1, None, Some("01SEGBUYERS")),
            audience("01AUDSMS", 1, 0, 0, None, None),
        ]
    );
    let raw: (i64, i64) = db
        .query_row(
            "SELECT count(*), count(DISTINCT id) FROM src_klaviyo.campaign_audiences",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(raw, (3, 3));
    // Every message reaches exactly one audience of its own campaign.
    let joined: i64 = db
        .query_row(
            "SELECT count(*) FROM klaviyo_fivetran.campaign_message m
               JOIN klaviyo_fivetran.campaign_audience a
                 ON a.id = m.audience_id AND a.campaign_id = m.campaign_id",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(joined, 2);
}

fn meta_env() -> Params {
    Params::from([
        ("META_ADS_ACCOUNT_ID".into(), " 42 ".into()),
        ("META_ADS_ACCESS_TOKEN".into(), "offline-placeholder".into()),
    ])
}

#[tokio::test]
async fn meta_ads_probe_reads_only_the_configured_account() {
    let mut pack = generate_erd_pack("meta_ads").unwrap();
    assert_eq!(
        pack.fixtures["probe.json"],
        json!({"id":"act_1234567890","name":"Demo account","account_status":1,"currency":"USD"})
    );
    let app = Router::new()
        .route(
            "/v27.0/act_42",
            get(|Query(query): Query<Params>| async move {
                assert_eq!(
                    query,
                    Params::from([("fields".into(), "id,name,account_status,currency".into())])
                );
                Json(json!({"id":"act_42","name":"Demo account","account_status":1,"currency":"USD"}))
            }),
        )
        .route("/v27.0/act_43", get(|| async { Json(json!({"id":"act_42"})) }))
        .route("/v27.0/act_44", get(|| async { Json(json!({"error":{"code":100}})) }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    pack.spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let options = ExecutionOptions {
        allow_loopback_http: true,
        ..Default::default()
    };
    let mut env = meta_env();
    let report = RestSourceExecutor::probe(&pack.spec, &env, options)
        .await
        .unwrap();
    assert_eq!(report.requests_made, 1);
    assert_eq!(report.records_found, 1);
    for account in ["43", "44"] {
        env.insert("META_ADS_ACCOUNT_ID".into(), account.into());
        assert!(matches!(
            RestSourceExecutor::probe(&pack.spec, &env, options).await,
            Err(archway_data_rest::RestError::Response(_))
        ));
    }
    server.abort();
}

#[tokio::test]
async fn meta_ads_requests_the_selected_account_and_preserves_purchase_roas() {
    let app = Router::new().fallback(
        |State(fixtures): State<Fixtures>,
         method: Method,
         uri: Uri,
         Query(q): Query<Params>,
         headers: HeaderMap| async move {
            assert!(headers["authorization"].as_bytes().starts_with(b"Bearer "));
            let page = match uri.path() {
                "/v27.0/me/adaccounts" => "accounts_page1",
                "/v27.0/act_42/campaigns" => "campaigns_page1",
                "/v27.0/act_42/adsets" => "ad_sets_page1",
                "/v27.0/act_42/adcreatives" => "creatives_page1",
                "/v27.0/act_42/ads" => {
                    assert!(q["fields"].split(',').any(|f| f == "creative{id}"));
                    "ads_page1"
                }
                "/v27.0/act_42/insights" => {
                    assert_eq!(method, Method::POST);
                    assert_eq!(q["level"], "ad");
                    assert_eq!(q["time_increment"], "1");
                    assert_eq!(q["date_preset"], "last_30d");
                    assert_eq!(
                        q["fields"],
                        "date_start,account_id,campaign_id,adset_id,ad_id,ad_name,adset_name,\
                         impressions,clicks,spend,reach,frequency,inline_link_clicks,cpc,cpm,ctr,\
                         actions,action_values"
                    );
                    "insights_page1"
                }
                "/v27.0/51" => "insights_page2",
                "/v27.0/51/insights" => "insights_page3",
                _ => panic!("unexpected Meta route"),
            };
            Json(fixtures[&format!("{page}.json")].clone())
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("marketing.duckdb");
    sync_pack("meta_ads", app, meta_env(), &path, 1).await;
    let db = duckdb::Connection::open(path).unwrap();
    let (purchases, roas): (i64, f64) = db
        .query_row(
            "SELECT (SELECT CAST(value->>'value' AS BIGINT) FROM json_each(b.actions)
                 WHERE (value->>'action_type') = 'purchase'),
                (SELECT CAST(value->>'value' AS DECIMAL(18,4)) FROM json_each(b.action_values)
                 WHERE (value->>'action_type') = 'purchase') / NULLIF(b.spend, 0)
         FROM meta_ads_fivetran.basic_ad b
         JOIN meta_ads_fivetran.ad_history a ON b.ad_id = a.id AND b.adset_id = a.adset_id
         JOIN meta_ads_fivetran.creative_history c ON a.creative_id = c.id
         JOIN meta_ads_fivetran.account_history acct ON b.account_id = acct.account_id
         JOIN meta_ads_fivetran.ad_set_history s ON a.adset_id = s.id
         JOIN meta_ads_fivetran.campaign_history p ON s.campaign_id = p.id
         WHERE acct.account_status = 1 AND p.daily_budget = 5000 AND s.daily_budget = 1000
           AND b.date = DATE '2026-01-02' AND b.adset_name = 'Spring audience'
           AND typeof(b.date) = 'DATE' AND typeof(b.clicks) = 'BIGINT'
           AND typeof(b.spend) = 'DECIMAL(18,4)' AND typeof(b.frequency) = 'DOUBLE'
           AND typeof(b.actions) = 'JSON' AND typeof(b.action_values) = 'JSON'
           AND typeof(a.updated_time) = 'TIMESTAMP WITH TIME ZONE'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((purchases, roas), (2, 4.0));
}
