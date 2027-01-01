use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
};

use archway_data_rest::{ExecutionOptions, RestSourceExecutor, generate_erd_pack};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, Method, Uri},
    routing::get,
};
use serde_json::Value;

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
async fn klaviyo_filters_both_channels_and_resumes_each_cursor_with_lookback() {
    let filters = Arc::new(Mutex::new(BTreeMap::<String, Vec<String>>::new()));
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
                let stream = match name {
                    "campaigns" => match q["filter"].as_str() {
                        "equals(messages.channel,'email')" => "campaigns",
                        "equals(messages.channel,'sms')" => "sms_campaigns",
                        _ => panic!("unexpected campaign filter"),
                    },
                    "profiles" | "events" => {
                        assert_eq!(
                            q["sort"],
                            if name == "profiles" {
                                "updated"
                            } else {
                                "datetime"
                            }
                        );
                        seen.lock()
                            .unwrap()
                            .entry(name.to_owned())
                            .or_default()
                            .push(q["filter"].clone());
                        name
                    }
                    "metrics" | "flows" | "lists" | "segments" => name,
                    _ => panic!("unexpected Klaviyo route"),
                };
                Json(fixtures[&format!("{stream}_page1.json")].clone())
            },
        ),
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
    assert_eq!(
        filters["profiles"],
        [
            "greater-than(updated,1970-01-01T00:00:00Z)",
            "greater-than(updated,2025-01-02T03:55:00+04:00)",
        ]
    );
    assert_eq!(
        filters["events"],
        [
            "greater-or-equal(datetime,1970-01-01T00:00:00Z)",
            "greater-or-equal(datetime,2025-01-02T23:55:00Z)",
        ]
    );
    let db = duckdb::Connection::open(path).unwrap();
    let matches: i64 = db
        .query_row(
            "SELECT count(*) FROM klaviyo_fivetran.event e
         JOIN klaviyo_fivetran.person p ON e.person_id = p.id
         JOIN klaviyo_fivetran.metric m ON e.metric_id = m.id
         JOIN klaviyo_fivetran.campaign c ON e.campaign_id = c.id
         JOIN klaviyo_fivetran.flow f ON e.flow_id = f.id
         CROSS JOIN klaviyo_fivetran.sms_campaign s
         CROSS JOIN klaviyo_fivetran.list l
         CROSS JOIN klaviyo_fivetran.segment g
         WHERE p.state = 'OR' AND typeof(p.properties) = 'JSON'
           AND l.opt_in_process = 'double_opt_in' AND g.is_active AND NOT g.is_starred
           AND m.integration_id = 'integration_demo' AND s.id = 'sms_campaign_demo'
           AND c.name = 'Summer' AND c.status = 'Sent' AND NOT c.archived
           AND c.sent_at = TIMESTAMPTZ '2025-01-02 08:00:00+00' AND c.scheduled_at < c.sent_at
           AND typeof(c.archived) = 'BOOLEAN' AND typeof(e.datetime) = 'TIMESTAMP WITH TIME ZONE'
           AND typeof(e.timestamp) = 'BIGINT' AND typeof(e.event_properties) = 'JSON'
           AND typeof(e.property_value) = 'DECIMAL(18,4)' AND e.property_value = 42.75",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(matches, 1);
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
    let env = Params::from([
        ("META_ADS_ACCOUNT_ID".into(), " 42 ".into()),
        ("META_ADS_ACCESS_TOKEN".into(), "offline-placeholder".into()),
    ]);
    sync_pack("meta_ads", app, env, &path, 1).await;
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
