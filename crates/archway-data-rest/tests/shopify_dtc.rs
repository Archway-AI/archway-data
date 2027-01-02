#![forbid(unsafe_code)]

use archway_data_rest::{
    AuthSpec, ErdEntityContract, GeneratedPack, HistoryProfile, HttpMethod, WriteDisposition,
    builtin_pack_names, generate_erd_pack, generate_erd_pack_with_profile, init_project,
    list_erd_packs, resolve_bundle, scd2_history_tables, verify_erd_pack_offline,
};
use serde_json::Value;

#[test]
fn shopify_dtc_initializes_sixteen_native_sources() {
    assert_eq!(builtin_pack_names().count(), 31);
    assert_eq!(list_erd_packs().len(), 26);
    let bundle = resolve_bundle("shopify-dtc").unwrap();
    assert_eq!(
        bundle,
        [
            "shopify",
            "klaviyo",
            "meta_ads",
            "google_ads",
            "stripe",
            "recharge",
            "gorgias",
            "shipbob",
            "loop_returns",
            "google_search_console",
            "postscript",
            "attentive",
            "yotpo",
            "okendo",
            "pinterest_ads",
            "snapchat_ads",
        ]
    );
    let dir = tempfile::tempdir().unwrap();
    let project = init_project(&dir.path().canonicalize().unwrap(), "shop", bundle, false).unwrap();
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(project.manifest_path).unwrap()).unwrap();
    let sources = manifest["connectors"].as_array().unwrap();
    assert_eq!(sources.len(), bundle.len());
    for (source, &provider) in sources.iter().zip(bundle) {
        assert_eq!(source["kind"], "rest_source");
        assert_eq!(source["provider"], provider);
    }
    assert_eq!(manifest["reconcile"]["enabled"], true);
}

#[test]
fn dtc_sources_use_scoped_auth_and_read_only_probes() {
    for (provider, host, credential) in [
        ("attentive", "api.attentivemobile.com", "ATTENTIVE_API_KEY"),
        ("yotpo", "api.yotpo.com", "YOTPO_ACCESS_TOKEN"),
        ("okendo", "api.okendo.io", "OKENDO_API_KEY"),
        (
            "pinterest_ads",
            "api.pinterest.com",
            "PINTEREST_ACCESS_TOKEN",
        ),
        (
            "snapchat_ads",
            "adsapi.snapchat.com",
            "SNAPCHAT_ACCESS_TOKEN",
        ),
    ] {
        let pack = generate_erd_pack(provider).unwrap();
        let spec = &pack.spec;
        assert_eq!(spec.base_url, format!("https://{host}"));
        if provider == "okendo" {
            assert!(
                matches!(&spec.auth, AuthSpec::ApiKeyHeader { header, env, prefix: None }
                if header == "X-Api-Key" && env == credential)
            );
        } else {
            assert!(matches!(&spec.auth, AuthSpec::Bearer { env } if env == credential));
        }
        let probe = spec.probe.as_ref().unwrap();
        assert_eq!(probe.method, HttpMethod::Get);
        assert!(probe.body.is_none());
        assert!(pack.fixtures.contains_key("probe.json"));
    }
}

fn entity<'a>(pack: &'a GeneratedPack, table: &str) -> &'a ErdEntityContract {
    pack.erd_audit
        .entities
        .iter()
        .find(|e| e.table_name == table)
        .unwrap_or_else(|| panic!("missing {}.{table}", pack.spec.name))
}

#[test]
fn subscriber_and_review_audits_identify_contacts_and_parent_keys() {
    let attentive = generate_erd_pack("attentive").unwrap();
    let yotpo = generate_erd_pack("yotpo").unwrap();
    let okendo = generate_erd_pack("okendo").unwrap();
    assert_eq!(yotpo.spec.vars["app_key"].env, "YOTPO_APP_KEY");
    assert_eq!(
        okendo.spec.vars["subscriber_id"].env,
        "OKENDO_SUBSCRIBER_ID"
    );
    for (pack, table, fields) in [
        (&attentive, "subscribers", "phone email"),
        (&yotpo, "reviews", "reviewer_email"),
        (&okendo, "reviews", "reviewer_email reviewer_name"),
        (&okendo, "questions", "customer_email"),
    ] {
        let pii = &entity(pack, table).pii_columns;
        for field in fields.split_whitespace() {
            assert!(
                pii.iter().any(|c| c == field),
                "{}.{table}.{field}",
                pack.spec.name
            );
        }
    }
    for (pack, table, key, parent) in [
        (
            &attentive,
            "custom_attributes",
            "subscriber_id",
            "subscribers.id",
        ),
        (&attentive, "events", "subscriber_id", "subscribers.id"),
        (&yotpo, "reviews", "product_id", "products.id"),
        (&yotpo, "review_comments", "review_id", "reviews.id"),
        (&okendo, "review_media", "review_id", "reviews.id"),
    ] {
        assert_eq!(entity(pack, table).foreign_keys[key], parent);
    }
    for (table, cursor) in [("subscribers", "updated_at"), ("events", "timestamp")] {
        assert_eq!(
            entity(&attentive, table).cursor_field.as_deref(),
            Some(cursor)
        );
    }
    let reviews = okendo
        .spec
        .streams
        .iter()
        .find(|s| s.name == "reviews")
        .unwrap();
    let media = reviews
        .child_tables
        .iter()
        .find(|t| t.name == "review_media")
        .unwrap();
    assert_eq!(media.array_path, "media");
    assert_eq!(media.primary_key, ["review_id", "_archway_array_index"]);
}

#[test]
fn ads_replace_exactly_thirty_complete_local_days_per_account() {
    for (provider, daily, account_env, timezone_env) in [
        (
            "pinterest_ads",
            "campaign_analytics_daily",
            "PINTEREST_AD_ACCOUNT_ID",
            "PINTEREST_ADS_TIMEZONE",
        ),
        (
            "snapchat_ads",
            "campaign_stats_daily",
            "SNAPCHAT_AD_ACCOUNT_ID",
            "SNAPCHAT_ADS_TIMEZONE",
        ),
    ] {
        let pack = generate_erd_pack(provider).unwrap();
        assert_eq!(pack.spec.vars["ad_account_id"].env, account_env);
        let timezone = &pack.spec.vars["timezone"];
        assert_eq!(timezone.env, timezone_env);
        assert!(!timezone.required);
        assert_eq!(timezone.default.as_deref(), Some("UTC"));
        let stream = pack.spec.streams.iter().find(|s| s.name == daily).unwrap();
        assert_eq!(stream.primary_key, ["ad_account_id", "campaign_id", "date"]);
        let mut window = stream.replace_window.clone().unwrap();
        assert_eq!(window.date_column, "date");
        assert_eq!(window.partition_columns, ["ad_account_id"]);
        assert_eq!(window.timezone.as_deref(), Some("{{var.timezone}}"));
        assert_eq!(window.lookback_days, 30);
        assert_eq!(window.exact_window_days, Some(30));
        assert!(!window.include_today);

        // Local midnight after the spring DST change is 07:00 UTC in Los Angeles.
        window.timezone = Some("America/Los_Angeles".into());
        for (instant, start, end) in [
            ("2026-03-09T06:59:59Z", "2026-02-06", "2026-03-08"),
            ("2026-03-09T07:00:00Z", "2026-02-07", "2026-03-09"),
        ] {
            assert_eq!(
                window.date_range(instant.parse().unwrap()).unwrap(),
                (start.parse().unwrap(), end.parse().unwrap()),
                "{provider} at {instant}"
            );
        }
    }
}

#[test]
fn ad_history_replays_without_new_versions_and_keeps_daily_reports_on_merge() {
    for (provider, group, group_key, daily) in [
        (
            "pinterest_ads",
            "ad_groups",
            "ad_group_id",
            "campaign_analytics_daily",
        ),
        (
            "snapchat_ads",
            "ad_squads",
            "ad_squad_id",
            "campaign_stats_daily",
        ),
    ] {
        assert_eq!(scd2_history_tables(provider), ["campaigns", group, "ads"]);
        let current = generate_erd_pack(provider).unwrap();
        for table in [group, daily] {
            assert_eq!(
                entity(&current, table).foreign_keys["campaign_id"],
                "campaigns.id"
            );
        }
        assert_eq!(
            entity(&current, "ads").foreign_keys[group_key],
            format!("{group}.id")
        );
        assert!(
            current
                .spec
                .streams
                .iter()
                .all(|s| s.write_disposition == WriteDisposition::Merge)
        );
        let history =
            generate_erd_pack_with_profile(provider, HistoryProfile::Scd2History).unwrap();
        for stream in &history.spec.streams {
            if stream.name == daily {
                assert_eq!(stream.write_disposition, WriteDisposition::Merge);
                assert!(stream.replace_window.is_some());
            } else {
                assert_eq!(stream.write_disposition, WriteDisposition::Scd2);
            }
        }
        verify_erd_pack_offline(&history).unwrap();
    }
}

#[tokio::test]
async fn daily_refresh_only_clears_completed_days_of_the_returned_account() {
    use archway_data_rest::{ExecutionOptions, RestSourceExecutor};
    use axum::{Json, Router, routing::get};
    use chrono::{Days, Timelike, Utc};
    use serde_json::json;
    use std::collections::BTreeMap;

    // Keep both syncs well away from local midnight, on a different day from UTC.
    let now = Utc::now();
    let zone = if now.hour() < 10 {
        "Etc/GMT+12"
    } else {
        "Pacific/Kiritimati"
    };
    let tz = archway_data_core::parse_iana_timezone(zone).unwrap();
    let today = now.with_timezone(&tz).date_naive();
    for (provider, daily) in [
        ("pinterest_ads", "campaign_analytics_daily"),
        ("snapchat_ads", "campaign_stats_daily"),
    ] {
        let mut spec = generate_erd_pack(provider).unwrap().spec;
        spec.auth = AuthSpec::None;
        spec.streams.retain(|s| s.name == daily);
        let env = BTreeMap::from([
            (spec.vars["ad_account_id"].env.clone(), "101".into()),
            (spec.vars["timezone"].env.clone(), zone.into()),
        ]);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("report.duckdb");
        let row = |account: &str, days, impressions| {
            let date = (today - Days::new(days)).to_string();
            if provider == "pinterest_ads" {
                json!({"AD_ACCOUNT_ID":account, "CAMPAIGN_ID":"201", "DATE":date,
                    "IMPRESSION_1":impressions})
            } else {
                json!({"ad_account_id":account, "campaign_id":"201", "start_time":date,
                    "stats":{"impressions":impressions}})
            }
        };
        let mut history: Vec<_> = (0..=31).map(|day| row("101", day, 1)).collect();
        history.push(row("102", 1, 1));
        for rows in [history, vec![row("101", 15, 2)]] {
            let page = if provider == "pinterest_ads" {
                json!(rows)
            } else {
                json!({"timeseries_stats":rows})
            };
            let app = Router::new().fallback(get(move || async move { Json(page) }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            spec.base_url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            RestSourceExecutor::sync(
                &spec,
                &env,
                &path,
                "raw",
                ExecutionOptions {
                    allow_loopback_http: true,
                    max_retries: 0,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            server.abort();
        }
        let db = duckdb::Connection::open(path).unwrap();
        let rows = db
            .prepare(&format!(
                "SELECT ad_account_id, date::VARCHAR, impressions FROM raw.{daily} ORDER BY 1, 2"
            ))
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })
            .unwrap()
            .collect::<duckdb::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            rows,
            [
                ("101".into(), (today - Days::new(31)).to_string(), 1),
                ("101".into(), (today - Days::new(15)).to_string(), 2),
                ("101".into(), today.to_string(), 1),
                ("102".into(), (today - Days::new(1)).to_string(), 1),
            ],
            "{provider}"
        );
    }
}
