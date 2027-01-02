use std::collections::BTreeMap;

use archway_data_rest::{
    ExecutionOptions, RestSourceExecutor, RestSourceSpec, WriteDisposition, builtin_pack,
    builtin_pack_with_base_url, list_builtin_packs,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::Query,
    http::{HeaderMap, Method, Uri},
};
use duckdb::Connection;
use serde_json::{Value, json};
use tokio::net::TcpListener;

const UPDATED: &str = "2025-01-01T00:10:00Z";
const RESUMED: &str = "2025-01-01T00:05:00Z";

#[test]
fn packs_round_trip_and_expose_scoped_credentials() {
    let summaries = list_builtin_packs();
    let names: std::collections::BTreeSet<_> = summaries.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names.len(), 31);
    assert_eq!(summaries.len(), names.len());
    for name in ["hubspot", "github", "linear", "tiktok_ads", "posthog"]
        .into_iter()
        .chain(archway_data_rest::list_erd_packs().iter().copied())
    {
        assert!(names.contains(name));
    }
    for summary in summaries {
        let expected = match summary.name.as_str() {
            "shopify" | "stripe" | "klaviyo" => "upstream_dbt_ci",
            "hubspot" | "github" | "linear" | "tiktok_ads" | "posthog" => "offline_raw",
            "gorgias"
            | "shipbob"
            | "loop_returns"
            | "google_search_console"
            | "postscript"
            | "attentive"
            | "yotpo"
            | "okendo"
            | "pinterest_ads"
            | "snapchat_ads" => "preview",
            _ => "offline_typed",
        };
        assert_eq!(summary.certification, expected, "{}", summary.name);
        let spec = builtin_pack(&summary.name).unwrap();
        let decoded: RestSourceSpec =
            serde_json::from_value(serde_json::to_value(spec).unwrap()).unwrap();
        decoded.validate().unwrap();
        assert_eq!(summary.base_url, decoded.base_url);
        assert_eq!(summary.secret_env_names, decoded.all_env_names());
        assert_eq!(summary.streams.len(), decoded.streams.len());
        if decoded.schema == archway_data_rest::SOURCE_SCHEMA {
            assert_eq!(
                summary.streams.len(),
                if summary.name == "posthog" { 3 } else { 4 }
            );
        }
        for (name, stream) in summary.streams.iter().zip(decoded.streams) {
            assert_eq!(*name, stream.name);
            assert_eq!(stream.write_disposition, WriteDisposition::Merge);
        }
    }
    assert!(builtin_pack("unknown").is_none());
    assert!(builtin_pack_with_base_url("github", "https://192.168.1.1").is_none());
}

fn search_response(path: &str, body: &Value) -> Value {
    if path == "/graphql" {
        let query = body["query"].as_str().unwrap();
        let entity = ["issues", "projects", "teams", "cycles"]
            .into_iter()
            .find(|name| query.contains(&format!("{name}(first:")))
            .unwrap();
        assert!(query.contains("gte: $since"));
        let vars = &body["variables"];
        assert!(matches!(
            vars["since"].as_str(),
            Some("1970-01-01T00:00:00Z" | RESUMED)
        ));
        let first = vars["after"].is_null();
        if !first {
            assert_eq!(vars["after"], "continue");
        }
        json!({"data":{(entity):{
            "nodes":[{"id":if first {1} else {2},"updatedAt":UPDATED}],
            "pageInfo":{"endCursor":if first {"continue"} else {"done"},"hasNextPage":first}
        }}})
    } else {
        assert!(path.starts_with("/crm/v3/objects/") && path.ends_with("/search"));
        let filter = &body["filterGroups"][0]["filters"][0];
        assert_eq!(
            filter["propertyName"],
            if path.contains("contacts") {
                "lastmodifieddate"
            } else {
                "hs_lastmodifieddate"
            }
        );
        assert!(matches!(
            filter["value"].as_str(),
            Some("1970-01-01T00:00:00Z" | RESUMED)
        ));
        if body["after"].is_null() {
            json!({"results":[{"id":1,"updatedAt":UPDATED}],"paging":{"next":{"after":"200"}}})
        } else {
            assert_eq!(body["after"], "200");
            json!({"results":[{"id":2,"updatedAt":UPDATED}]})
        }
    }
}

async fn fixture(
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Query(query): Query<BTreeMap<String, String>>,
    body: Bytes,
) -> (HeaderMap, Json<Value>) {
    let path = uri.path();
    let mut response_headers = HeaderMap::new();
    let is_tiktok = path.starts_with("/open_api/v1.3/");
    let auth = if is_tiktok {
        "access-token"
    } else {
        "authorization"
    };
    let expected = if is_tiktok || path == "/graphql" {
        "test-bearer-placeholder-001"
    } else {
        "Bearer test-bearer-placeholder-001"
    };
    assert!(headers[auth] == expected);
    let first = !query.contains_key("page");
    let id = if first { 1 } else { 2 };
    let response = if method == Method::POST {
        search_response(path, &serde_json::from_slice(&body).unwrap())
    } else if is_tiktok {
        assert_eq!(query["advertiser_id"], "ADVERTISER_ID");
        assert_eq!(query["page"], "1");
        assert_eq!(query["page_size"], "100");
        let item = match path {
            "/open_api/v1.3/campaign/get/" => json!({"campaign_id":1}),
            "/open_api/v1.3/adgroup/get/" => json!({"adgroup_id":2}),
            "/open_api/v1.3/ad/get/" => json!({"ad_id":3}),
            "/open_api/v1.3/report/integrated/get/" => {
                assert_eq!(query["dimensions"], r#"["campaign_id"]"#);
                assert_eq!(query["query_lifetime"], "true");
                json!({"dimensions":{"campaign_id":1}, "metrics":{"spend":"42.50"}})
            }
            _ => panic!("unexpected marketing endpoint"),
        };
        json!({"code":0,"data":{"list":[item]}})
    } else if path.starts_with("/api/projects/PROJECT_ID/") {
        let item = match path {
            "/api/projects/PROJECT_ID/events/" => json!({"id":id,"timestamp":UPDATED}),
            "/api/projects/PROJECT_ID/persons/" => json!({"uuid":id.to_string()}),
            "/api/projects/PROJECT_ID/cohorts/" => json!({"id":id}),
            _ => panic!("unexpected analytics endpoint"),
        };
        json!({"results":[item],"next":first.then_some("?page=2")})
    } else {
        assert_eq!(headers["x-github-api-version"], "2022-11-28");
        if first {
            let next = format!("<{path}?page=2>; rel=\"next\"");
            response_headers.insert("link", next.parse().unwrap());
        }
        match path {
            "/user/repos" | "/repos/OWNER/REPO/pulls" => {
                assert!(!query.contains_key("since"));
                json!([{"id":id}])
            }
            "/repos/OWNER/REPO/issues" => json!([{"id":id,"updated_at":UPDATED}]),
            "/repos/OWNER/REPO/commits" => {
                json!([{"sha":id.to_string(),"commit":{"committer":{"date":UPDATED}}}])
            }
            _ => panic!("unexpected repository endpoint"),
        }
    };
    (response_headers, Json(response))
}

#[tokio::test]
async fn every_pack_probes_paginates_and_merges_into_duckdb_twice() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let db = root.join("packs.duckdb");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(fixture);
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for name in ["hubspot", "github", "linear", "tiktok_ads", "posthog"] {
        let spec = builtin_pack_with_base_url(name, &base).unwrap();
        let env = BTreeMap::from([(
            spec.secret_env_names()[0].to_owned(),
            "test-bearer-placeholder-001".into(),
        )]);
        let options = || ExecutionOptions {
            allow_loopback_http: true,
            ..Default::default()
        };
        RestSourceExecutor::probe(&spec, &env, options())
            .await
            .unwrap();
        let rows_per_stream = if name == "tiktok_ads" { 1 } else { 2 };
        for _ in 0..2 {
            let receipt = RestSourceExecutor::sync(&spec, &env, &db, name, options())
                .await
                .unwrap();
            assert_eq!(
                receipt.rows_loaded,
                rows_per_stream * spec.streams.len() as u64
            );
            assert_eq!(receipt.streams.len(), spec.streams.len());
        }
        let conn = Connection::open(&db).unwrap();
        for stream in spec.streams {
            let count: u64 = conn
                .query_row(
                    &format!("SELECT count(*) FROM {name}.\"{}\"", stream.name),
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, rows_per_stream);
            if stream.incremental.is_some() {
                let sql = format!(
                    "SELECT cursor_value FROM {name}._archway_rest_state WHERE stream_name = ?"
                );
                let cursor: String = conn
                    .query_row(&sql, [stream.name], |row| row.get(0))
                    .unwrap();
                assert_eq!(cursor, UPDATED);
            }
        }
    }
    server.abort();
}

#[tokio::test]
async fn http_success_with_provider_errors_fails_the_probe() {
    let app = Router::new()
        .route(
            "/graphql",
            axum::routing::post(|| async {
                Json(json!({"errors":[{"message":"test error"}],"data":{"issues":{"nodes":[]}}}))
            }),
        )
        .route(
            "/open_api/v1.3/campaign/get/",
            axum::routing::get(|| async { Json(json!({"code":40001, "data":{"list":[]}})) }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for name in ["linear", "tiktok_ads"] {
        let spec = builtin_pack_with_base_url(name, &base).unwrap();
        let env = BTreeMap::from([(
            spec.secret_env_names()[0].to_owned(),
            "test-bearer-placeholder-001".into(),
        )]);
        let options = ExecutionOptions {
            allow_loopback_http: true,
            ..Default::default()
        };
        assert!(matches!(
            RestSourceExecutor::probe(&spec, &env, options).await,
            Err(archway_data_rest::RestError::Response(_))
        ));
    }
    server.abort();
}
