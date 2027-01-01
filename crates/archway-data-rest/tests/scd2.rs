use std::{collections::BTreeMap, fs, path::Path};

use archway_data_rest::{
    AuthSpec, CompatViewOptions, ExecutionOptions, HistoryProfile, RestSourceExecutor,
    RestSourceSpec, SOURCE_SCHEMA, SOURCE_SCHEMA_V2, SqlDialect, WriteDisposition, erd_blueprint,
    generate_erd_pack, generate_erd_pack_from_blueprint, generate_erd_pack_with_profile,
    render_source_compat_view_statements, render_source_compat_views, scd2_history_tables,
    test_rest_source_offline, verify_erd_pack_offline,
};
use axum::{Json, Router, routing::get};
use duckdb::Connection;
use serde_json::{Value, json};

fn source() -> RestSourceSpec {
    serde_json::from_value(json!({
        "schema": SOURCE_SCHEMA_V2, "name":"store", "base_url":"https://api.invalid",
        "compat_views":{"enabled":true},
        "streams":[{
            "name":"orders", "path":"/orders", "write_disposition":"scd2", "primary_key":["id"],
            "projection":{}, "column_map":{"id":"id", "status":"status", "details":"details"},
            "column_types":{"details":"json"}, "compat_view":"orders",
            "child_tables":[{
                "name":"items", "array_path":"items", "parent_fk_column":"order_id",
                "primary_key":["order_id","sku"], "column_map":{"sku":"sku","qty":"qty"},
                "compat_view":"items"
            }]
        }]
    }))
    .unwrap()
}

#[test]
fn history_requires_v2_and_keys_on_both_tables() {
    let mut spec = source();
    spec.validate().unwrap();
    spec.streams[0].child_tables[0].primary_key.clear();
    assert!(spec.validate().is_err());

    let mut minimal: RestSourceSpec = serde_json::from_value(json!({
        "schema":SOURCE_SCHEMA_V2, "name":"store", "base_url":"https://api.invalid",
        "streams":[{"name":"orders","path":"/orders","write_disposition":"scd2"}]
    }))
    .unwrap();
    assert!(minimal.validate().is_err());
    minimal.streams[0].primary_key.push("id".into());
    minimal.validate().unwrap();
    minimal.schema = SOURCE_SCHEMA.into();
    assert!(minimal.validate().is_err());
}

async fn sync(path: &Path, rows: Value) -> u64 {
    sync_as(path, rows, WriteDisposition::Scd2).await
}

async fn sync_as(path: &Path, rows: Value, disposition: WriteDisposition) -> u64 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut spec = source();
    spec.streams[0].write_disposition = disposition;
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route("/orders", get(move || async move { Json(rows) }));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let options = ExecutionOptions {
        allow_loopback_http: true,
        ..Default::default()
    };
    let receipt = RestSourceExecutor::sync(&spec, &BTreeMap::new(), path, "src_store", options)
        .await
        .unwrap();
    server.abort();
    assert_eq!(receipt.compat_views_applied, 2);
    receipt.rows_loaded
}

fn check_history(path: &Path, expected: &str) {
    let db = Connection::open(path).unwrap();
    let sql = "WITH history AS (
        SELECT *, lead(_archway_valid_from) OVER (ORDER BY _archway_valid_from::TIMESTAMPTZ) AS next_start
        FROM src_store.orders
    )
    SELECT string_agg(status, ',' ORDER BY _archway_valid_from::TIMESTAMPTZ),
           count(*) FILTER (WHERE _archway_is_current),
           bool_and(coalesce(_archway_valid_from = _archway_extracted_at
               AND _archway_valid_to IS NOT DISTINCT FROM next_start
               AND _archway_is_current = (next_start IS NULL)
               AND regexp_full_match(_archway_row_hash, '[0-9a-fA-F]{64}'), false))
    FROM history";
    let (statuses, active, valid): (String, u64, bool) = db
        .query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    assert_eq!(statuses, expected);
    assert_eq!(active, 1);
    assert!(valid);
}

#[tokio::test]
async fn replay_keeps_one_current_row_and_changes_make_contiguous_versions() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("history.duckdb");
    let mut rows = json!([{
        "id":1,"status":"open","details":{"nested":{"a":1,"b":2}},"items":[],"ignored":1
    }]);
    assert_eq!(sync(&path, rows.clone()).await, 1);
    check_history(&path, "open");
    assert_eq!(sync(&path, rows.clone()).await, 0);
    check_history(&path, "open");

    rows[0]["ignored"] = json!(2);
    rows[0]["details"] = json!({"nested":{"b":2,"a":1}});
    assert_eq!(sync(&path, rows.clone()).await, 0);
    rows[0]["status"] = json!("paid");
    assert_eq!(sync(&path, rows.clone()).await, 1);
    check_history(&path, "open,paid");
    rows[0]["status"] = json!("open");
    assert_eq!(sync(&path, rows).await, 1);
    check_history(&path, "open,paid,open");

    let db = Connection::open(path).unwrap();
    let result: (u64, u64, u64) = db
        .query_row(
            "SELECT count(*), count(_fivetran_end),
                count(*) FILTER (WHERE _fivetran_active AND _fivetran_end IS NULL
                    AND _fivetran_start = _fivetran_synced::TIMESTAMPTZ AND status = 'open')
         FROM store_fivetran.orders",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(result, (3, 2, 1));
}

#[tokio::test]
async fn last_snapshot_wins_and_only_refreshed_parents_lose_missing_children() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("children.duckdb");
    let rows = json!([
        {"id":1,"status":"old","items":[{"sku":"discard"}]},
        {"id":1,"status":"new","items":[{"sku":"a","qty":1},{"sku":"a","qty":2},{"sku":"b","qty":3}]},
        {"id":2,"status":"other","items":[{"sku":"a","qty":4}]}
    ]);
    assert_eq!(sync(&path, rows).await, 2);

    let mut refresh = json!([{"id":1,"status":"new","items":[{"sku":"a","qty":5}]}]);
    assert_eq!(sync(&path, refresh.clone()).await, 0);
    assert_eq!(sync(&path, refresh.clone()).await, 0);
    refresh[0]["items"] = json!([]);
    assert_eq!(sync(&path, refresh).await, 0);

    let db = Connection::open(path).unwrap();
    let result: (u64, u64, u64, u64) = db
        .query_row(
            "SELECT count(*),
                count(DISTINCT qty) FILTER (WHERE order_id = 1 AND qty IN (2,3,5)
                    AND NOT _fivetran_active AND _fivetran_end > _fivetran_start),
                count(*) FILTER (WHERE order_id = 2 AND qty = 4 AND _fivetran_active),
                count(DISTINCT _fivetran_end)
         FROM store_fivetran.items",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(result, (4, 3, 1, 2));
}

#[test]
fn parent_and_child_views_cast_history_columns_for_each_dialect() {
    let spec = source();
    let schema = spec.compat_views.as_ref().unwrap().view_schema(&spec.name);
    for (dialect, quote, timestamp) in [
        (SqlDialect::DuckDb, '"', "TIMESTAMPTZ"),
        (SqlDialect::Postgres, '"', "TIMESTAMPTZ"),
        (SqlDialect::BigQuery, '`', "TIMESTAMP"),
        (SqlDialect::Snowflake, '"', "TIMESTAMP_TZ"),
    ] {
        let options = CompatViewOptions {
            dialect,
            ..CompatViewOptions::for_provider("store")
        };
        let ddl = render_source_compat_view_statements(&spec, &options).unwrap();
        assert_eq!(ddl.view_schema, schema);
        assert!(ddl.schema_ddl.contains(&format!(
            "CREATE SCHEMA IF NOT EXISTS {quote}{schema}{quote}"
        )));
        assert_eq!(ddl.view_count, 2);
        if dialect == SqlDialect::Postgres {
            assert_eq!(ddl.view_statements.len(), 4);
            for pair in ddl.view_statements.as_chunks::<2>().0 {
                assert!(pair[0].starts_with("DROP VIEW IF EXISTS "));
                assert!(pair[1].starts_with("CREATE VIEW "));
            }
        } else {
            assert_eq!(ddl.view_statements.len(), 2);
        }
        let (sql, count) = render_source_compat_views(&spec, &options).unwrap();
        assert_eq!(count, 2);
        for expr in [
            format!(
                "CAST({quote}_archway_valid_from{quote} AS {timestamp}) AS {quote}_fivetran_start{quote}"
            ),
            format!(
                "CAST({quote}_archway_valid_to{quote} AS {timestamp}) AS {quote}_fivetran_end{quote}"
            ),
            format!("{quote}_archway_is_current{quote} AS {quote}_fivetran_active{quote}"),
            format!("{quote}_archway_extracted_at{quote} AS {quote}_fivetran_synced{quote}"),
        ] {
            assert_eq!(
                ddl.view_statements
                    .iter()
                    .filter(|stmt| stmt.contains(&expr))
                    .count(),
                2,
                "{expr}"
            );
            assert_eq!(sql.matches(&expr).count(), 2, "{expr}");
        }
    }
}

#[tokio::test]
async fn studio_replays_history_without_new_versions() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let spec = root.join("source.rest.json");
    fs::write(&spec, serde_json::to_vec(&source()).unwrap()).unwrap();
    fs::write(
        root.join("orders_page1.json"),
        r#"[{"id":1,"status":"open","items":[{"sku":"a","qty":1}]}]"#,
    )
    .unwrap();
    let report = test_rest_source_offline(&spec, &root).await.unwrap();
    assert!(report.passed);
    assert_eq!(report.streams[0].rows_after_first, 1);
    assert_eq!(report.streams[0].rows_after_second, 1);
    assert_eq!(report.streams[0].duplicate_merge_keys, 0);
    assert_eq!(report.second_sync.rows_loaded, 0);
}

#[test]
fn history_blueprint_round_trips_through_the_pack_verifier() {
    let mut blueprint = erd_blueprint("shopify_bulk").unwrap();
    blueprint.streams[0].spec.write_disposition = WriteDisposition::Scd2;
    let pack = generate_erd_pack_from_blueprint(&blueprint).unwrap();
    assert_eq!(
        pack.spec.streams[0].write_disposition,
        WriteDisposition::Scd2
    );
    let report = verify_erd_pack_offline(&pack).unwrap();
    assert_eq!(report.offline.second_sync.rows_loaded, 0);
    assert_eq!(report.view_rows["order"], 1);
    assert_eq!(report.view_rows["order_line"], 1);
}

#[tokio::test]
async fn enabling_history_seeds_existing_parent_and_child_hashes_before_merging() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("migration.duckdb");
    let original = json!([
        {"id":1,"status":"open","details":{"z":2,"a":1},"items":[{"sku":"a","qty":1}]},
        {"id":2,"status":"open","items":[{"sku":"b","qty":1}]},
        {"id":3,"status":"open","items":[{"sku":"c","qty":1}]}
    ]);
    assert_eq!(sync_as(&path, original, WriteDisposition::Merge).await, 3);
    let changed = json!([
        {"id":1,"status":"open","details":{"a":1,"z":2},"items":[{"sku":"a","qty":1}]},
        {"id":2,"status":"paid","items":[{"sku":"b","qty":2}]}
    ]);
    assert_eq!(sync(&path, changed.clone()).await, 1);
    assert_eq!(sync(&path, changed).await, 0);
    let db = Connection::open(path).unwrap();
    for table in ["orders", "items"] {
        let state: (u64, u64, u64, u64) = db
            .query_row(
                &format!(
                    "SELECT count(*), count(*) FILTER (WHERE _archway_is_current),
                count(DISTINCT _archway_pk) FILTER (WHERE _archway_is_current),
                count(*) FILTER (WHERE length(_archway_row_hash) = 64
                       AND _archway_valid_from = _archway_extracted_at
                       AND (_archway_valid_to IS NULL) = _archway_is_current)
             FROM src_store.{table}"
                ),
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(state, (4, 3, 3, 4), "{table}");
    }
}

#[test]
fn history_profiles_enable_scd2_only_on_mutable_history_tables() {
    for (provider, tables) in [
        ("stripe", &["customers", "subscriptions"][..]),
        ("recharge", &["customers", "subscriptions"]),
        ("google_ads", &["campaigns", "ad_groups", "ads"]),
        ("meta_ads", &["campaigns", "ad_sets", "ads"]),
    ] {
        assert_eq!(scd2_history_tables(provider), tables);
        let current =
            generate_erd_pack_with_profile(provider, HistoryProfile::CurrentState).unwrap();
        assert_eq!(
            current.compat_views_sql,
            generate_erd_pack(provider).unwrap().compat_views_sql
        );
        let pack = generate_erd_pack_with_profile(provider, HistoryProfile::Scd2History).unwrap();
        for stream in &pack.spec.streams {
            let expected = if tables.contains(&stream.name.as_str()) {
                WriteDisposition::Scd2
            } else {
                WriteDisposition::Merge
            };
            assert_eq!(
                stream.write_disposition, expected,
                "{provider}.{}",
                stream.name
            );
        }
        for table in tables {
            let view = &pack
                .erd_audit
                .entities
                .iter()
                .find(|e| e.table_name == *table)
                .unwrap()
                .compat_view;
            for column in ["_fivetran_start", "_fivetran_end", "_fivetran_active"] {
                assert!(
                    pack.compat_views_sql
                        .split(";\n")
                        .any(|stmt| stmt.contains(&format!("\"{view}\" AS"))
                            && stmt.contains(column)),
                    "{provider}.{view} {column}"
                );
            }
        }
        // The verifier requires each scd2 stream to add no version on an unchanged replay.
        verify_erd_pack_offline(&pack).unwrap();
    }
    assert!(generate_erd_pack_with_profile("klaviyo", HistoryProfile::Scd2History).is_err());
    assert!(generate_erd_pack_with_profile("klaviyo", HistoryProfile::CurrentState).is_ok());
}

// Serve one page per sync and record a reporting instant between syncs.
async fn history_syncs(
    spec: &RestSourceSpec,
    env: &BTreeMap<String, String>,
    path: &Path,
    route: &str,
    pages: Vec<Value>,
) -> Vec<String> {
    let mut instants = Vec::new();
    for page in pages {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut spec = spec.clone();
        spec.base_url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().route(route, get(move || async move { Json(page) }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        RestSourceExecutor::sync(
            &spec,
            env,
            path,
            &format!("src_{}", spec.name),
            ExecutionOptions {
                allow_loopback_http: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        server.abort();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        instants.push(chrono::Utc::now().to_rfc3339());
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    instants
}

fn as_of<T: duckdb::types::FromSql>(path: &Path, sql: &str, instant: &str) -> T {
    Connection::open(path)
        .unwrap()
        .query_row(sql, [instant], |r| r.get(0))
        .unwrap()
}

#[tokio::test]
async fn subscription_price_history_answers_each_earlier_reporting_instant() {
    let mut spec = generate_erd_pack_with_profile("recharge", HistoryProfile::Scd2History)
        .unwrap()
        .spec;
    spec.auth = AuthSpec::None;
    spec.streams.retain(|s| s.name == "subscriptions");
    let sub = |price: &str, updated: &str| {
        json!({"subscriptions":[{"id":402,"customer_id":401,"address_id":404,"status":"active",
            "price":price,"quantity":1,"order_interval_frequency":1,"order_interval_unit":"month",
            "created_at":"2026-01-01T00:00:00Z","updated_at":updated}],"next_cursor":null})
    };
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp
        .path()
        .canonicalize()
        .unwrap()
        .join("subscriptions.duckdb");
    let at = history_syncs(
        &spec,
        &BTreeMap::new(),
        &path,
        "/subscriptions",
        vec![
            sub("9.00", "2026-01-02T00:00:00Z"),
            sub("9.00", "2026-01-02T00:00:00Z"),
            sub("12.00", "2026-02-01T00:00:00Z"),
            sub("10.50", "2026-03-01T00:00:00Z"),
        ],
    )
    .await;
    let price = "SELECT price::VARCHAR FROM recharge_fivetran.subscription
        WHERE id = 402 AND _fivetran_start <= ?::TIMESTAMPTZ
          AND coalesce(_fivetran_end > $1::TIMESTAMPTZ, true)";
    let history: Vec<String> = at.iter().map(|t| as_of(&path, price, t)).collect();
    assert_eq!(history, ["9.0000", "9.0000", "12.0000", "10.5000"]);
    // The source's own update time is kept apart from the version bounds.
    let (versions, distinct, separate): (i64, i64, bool) = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT count(*), count(DISTINCT updated_at),
                    bool_and(updated_at < _fivetran_start AND _fivetran_start = _fivetran_synced::TIMESTAMPTZ)
             FROM recharge_fivetran.subscription",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!((versions, distinct, separate), (3, 3, true));
}

#[tokio::test]
async fn campaign_history_joins_return_the_name_and_status_active_at_each_instant() {
    let mut spec = generate_erd_pack_with_profile("meta_ads", HistoryProfile::Scd2History)
        .unwrap()
        .spec;
    spec.auth = AuthSpec::None;
    spec.streams.retain(|s| s.name == "campaigns");
    let env = BTreeMap::from([("META_ADS_ACCOUNT_ID".to_owned(), "42".to_owned())]);
    let campaign = |name: &str, status: &str, updated: &str| {
        json!({"data":[{"id":"21","account_id":"42","name":name,"status":status,
            "effective_status":status,"objective":"OUTCOME_SALES","daily_budget":"5000",
            "updated_time":updated}],"paging":{}})
    };
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("campaigns.duckdb");
    let at = history_syncs(
        &spec,
        &env,
        &path,
        "/v27.0/act_42/campaigns",
        vec![
            campaign("Spring", "ACTIVE", "2026-01-02T08:00:00-0800"),
            campaign("Spring sale", "ACTIVE", "2026-01-05T08:00:00-0800"),
            campaign("Spring sale", "PAUSED", "2026-01-09T08:00:00-0800"),
        ],
    )
    .await;
    let state = "SELECT name || '/' || status FROM meta_ads_fivetran.campaign_history
        WHERE id = '21' AND _fivetran_start <= ?::TIMESTAMPTZ
          AND coalesce(_fivetran_end > $1::TIMESTAMPTZ, true)";
    let history: Vec<String> = at.iter().map(|t| as_of(&path, state, t)).collect();
    assert_eq!(
        history,
        ["Spring/ACTIVE", "Spring sale/ACTIVE", "Spring sale/PAUSED"]
    );
    let current: (i64, String) = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT count(*) FILTER (WHERE _fivetran_active),
                    max(name || '/' || status) FILTER (WHERE _fivetran_active)
             FROM meta_ads_fivetran.campaign_history",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(current, (1, "Spring sale/PAUSED".into()));
}
