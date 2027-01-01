//! Wave 6A completeness: generated Shopify child streams past 10,000 parents with a
//! resumable per-parent replacement, worklist commits that never empty a `replace`
//! child, multi-level fan-out resume, and replay-safe customer erasure.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use archway_data_rest::{
    AuthSpec, ExecutionOptions, LegacyErasureKey, LoadOutcome, RestError, RestSourceExecutor,
    RestSourceSpec, generate_erd_pack,
};
use axum::{
    Json, Router,
    extract::{Path as UrlPath, State},
    http::StatusCode,
    routing::{get, post},
};
use duckdb::Connection;
use serde_json::{Value, json};

type Params = BTreeMap<String, String>;

const GRAPHQL: &str = "/admin/api/2026-10/graphql.json";
const DATASET: &str = "src_shopify";

fn options() -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: true,
        max_retries: 0,
        ..Default::default()
    }
}

fn database(dir: &tempfile::TempDir, name: &str) -> PathBuf {
    dir.path().canonicalize().unwrap().join(name)
}

fn rows(path: &Path, sql: &str) -> Vec<String> {
    let db = Connection::open(path).unwrap();
    let mut stmt = db.prepare(sql).unwrap();
    stmt.query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap()
}

fn count(path: &Path, sql: &str) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(sql, [], |r| r.get(0))
        .unwrap()
}

fn shop_env() -> Params {
    Params::from([(
        "SHOPIFY_SHOP_DOMAIN".into(),
        "example-shop.myshopify.com".into(),
    )])
}

/// The generated Shopify pack, exactly as the CLI builds it, pointed at `base` and cut
/// down to `keep` (in pack order).
fn shopify(base: &str, keep: &[&str]) -> RestSourceSpec {
    let mut spec = generate_erd_pack("shopify").unwrap().spec;
    spec.base_url = base.to_owned();
    spec.auth = AuthSpec::None;
    spec.streams.retain(|s| keep.contains(&s.name.as_str()));
    assert_eq!(spec.streams.len(), keep.len());
    spec
}

async fn serve_graphql<S: Clone + Send + Sync + 'static>(
    state: S,
    handler: fn(S, Value) -> Result<Json<Value>, StatusCode>,
) -> String {
    let app = Router::new().route(
        GRAPHQL,
        post(move |Json(body): Json<Value>| {
            let state = state.clone();
            async move { handler(state, body) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}

fn gid_tail(vars: &Value, key: &str) -> i64 {
    vars[key]
        .as_str()
        .unwrap()
        .rsplit('/')
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

// ---------------------------------------------------------------------------------------
// P0-2: generated `inventory_items -> inventory_levels` past 10,000 parents, resumable.

struct Inventory {
    items: i64,
    /// Serve only a few items (ids in [`SEED_ITEMS`]) for a cheap generation 0.
    seed: std::sync::atomic::AtomicBool,
    /// Locations stocked per item: `1..=locations`.
    locations: AtomicI64,
    /// Level requests for items at or above this id fail with HTTP 500.
    fail_from: AtomicI64,
    level_requests: AtomicU64,
}

fn inventory(api: Arc<Inventory>, body: Value) -> Result<Json<Value>, StatusCode> {
    const ITEMS_PER_PAGE: i64 = 1000;
    let query = body["query"].as_str().unwrap();
    let vars = &body["variables"];
    if query.contains("inventoryItems(") {
        let page: i64 = vars["after"]
            .as_str()
            .map_or(0, |s| s.strip_prefix("page-").unwrap().parse().unwrap());
        let first = page * ITEMS_PER_PAGE + 1;
        let mut last = api.items.min(first + ITEMS_PER_PAGE - 1);
        let ids: Vec<i64> = if api.seed.load(Ordering::SeqCst) {
            last = api.items;
            SEED_ITEMS.to_vec()
        } else {
            (first..=last).collect()
        };
        let nodes: Vec<Value> = ids
            .into_iter()
            .map(|id| {
                json!({"id":id.to_string(),"legacyResourceId":id.to_string(),"sku":format!("SKU-{id}"),
                       "tracked":true,"updatedAt":"2026-01-05T12:00:00Z"})
            })
            .collect();
        return Ok(Json(json!({"data":{"inventoryItems":{
            "nodes":nodes,
            "pageInfo":{"hasNextPage":last < api.items,"endCursor":format!("page-{}", page + 1)}
        }}})));
    }
    assert!(query.contains("inventoryLevels(first: 50, after: $after)"));
    api.level_requests.fetch_add(1, Ordering::SeqCst);
    let item = gid_tail(vars, "inventory_item_id");
    if item >= api.fail_from.load(Ordering::SeqCst) {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    let levels: Vec<Value> = (1..=api.locations.load(Ordering::SeqCst))
        .map(|loc| {
            json!({
                "id":format!("gid://shopify/InventoryLevel/{loc}?inventory_item_id={item}"),
                "location":{"legacyResourceId":loc.to_string()},
                "updatedAt":"2026-01-05T12:00:00Z",
                "quantities":[{"id":format!("gid://shopify/InventoryQuantity/{item}-{loc}"),
                               "name":"available","quantity":item + loc,"updatedAt":"2026-01-05T12:00:00Z"}]
            })
        })
        .collect();
    Ok(Json(json!({"data":{"inventoryItem":{"inventoryLevels":{
        "nodes":levels,"pageInfo":{"hasNextPage":false,"endCursor":"end"}
    }}}})))
}

/// Items stocked in generation 0, on both sides of the failure at item 8,001.
const SEED_ITEMS: [i64; 5] = [1, 2, 8_000, 8_001, 12_001];

async fn inventory_shop(items: i64, locations: i64) -> (Arc<Inventory>, RestSourceSpec) {
    let api = Arc::new(Inventory {
        items,
        seed: std::sync::atomic::AtomicBool::new(false),
        locations: AtomicI64::new(locations),
        fail_from: AtomicI64::new(i64::MAX),
        level_requests: AtomicU64::new(0),
    });
    let base = serve_graphql(Arc::clone(&api), inventory).await;
    let spec = shopify(&base, &["inventory_items", "inventory_levels"]);
    let levels = spec.streams.iter().find(|s| s.name == "inventory_levels");
    let levels = levels.unwrap();
    // The generated shape under test: a per-parent replacement with the Shopify page cap.
    assert!(levels.replace_by_parent);
    assert_eq!(levels.max_pages, 10_000);
    assert_eq!(levels.parent_stream.as_ref().unwrap().max_parents, None);
    (api, spec)
}

fn inventory_dump(path: &Path) -> Vec<String> {
    rows(
        path,
        "SELECT concat_ws('|', inventory_item_id, id, location_id, CAST(quantities AS VARCHAR),
                _archway_pk, _archway_raw_json)
         FROM src_shopify.inventory_levels ORDER BY inventory_item_id, id",
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn generated_inventory_levels_complete_12001_items_across_an_http_500_and_resume() {
    const ITEMS: i64 = 12_001;
    const FAIL_AT: i64 = 8_001;
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir, "shop.duckdb");
    let fresh = database(&dir, "fresh.duckdb");
    let (api, spec) = inventory_shop(ITEMS, 3).await;
    let (reference, reference_spec) = inventory_shop(ITEMS, 2).await;
    let env = shop_env();

    // An uninterrupted run of the current shop (two locations per item) loads a separate
    // database for comparison, alongside generation 0 and the interrupted run.
    let interrupted = async {
        // Generation 0 stocked a third location for a few items.
        api.seed.store(true, Ordering::SeqCst);
        let seed = RestSourceExecutor::sync(&spec, &env, &path, DATASET, options()).await;
        assert_eq!(seed.unwrap().outcome, LoadOutcome::Complete);
        assert_eq!(
            count(&path, "SELECT count(*) FROM src_shopify.inventory_levels"),
            3 * SEED_ITEMS.len() as i64
        );
        // Location 3 closes. The level request for item 8,001 fails after 8,000 items
        // replaced their levels.
        api.seed.store(false, Ordering::SeqCst);
        api.locations.store(2, Ordering::SeqCst);
        api.fail_from.store(FAIL_AT, Ordering::SeqCst);
        api.level_requests.store(0, Ordering::SeqCst);
        RestSourceExecutor::sync(&spec, &env, &path, DATASET, options()).await
    };
    let (failed, uninterrupted) = tokio::join!(
        interrupted,
        RestSourceExecutor::sync(&reference_spec, &env, &fresh, DATASET, options()),
    );
    let uninterrupted = uninterrupted.unwrap();
    assert_eq!(uninterrupted.outcome, LoadOutcome::Complete);
    // More child pages than the generated 10,000-page cap, none truncated.
    let levels = &uninterrupted.streams[1];
    assert_eq!(
        (levels.pages_fetched, levels.truncated),
        (ITEMS as u64, false)
    );
    assert_eq!(
        reference.level_requests.load(Ordering::SeqCst),
        ITEMS as u64
    );

    assert!(matches!(failed, Err(RestError::Http(500))), "{failed:?}");
    assert_eq!(api.level_requests.load(Ordering::SeqCst), FAIL_AT as u64);
    assert!(RestSourceExecutor::has_resume_progress(&path, DATASET).unwrap());
    assert_eq!(
        RestSourceExecutor::pending_parent_count(&path, DATASET).unwrap(),
        (ITEMS - FAIL_AT + 1) as u64
    );
    // Each completed item's delete, insert and completion committed together: items
    // before 8,001 lost location 3, the unfinished ones still hold it.
    assert_eq!(
        rows(
            &path,
            "SELECT CAST(inventory_item_id AS VARCHAR) FROM src_shopify.inventory_levels
             WHERE location_id = 3 ORDER BY 1"
        ),
        ["12001", "8001"]
    );
    assert_eq!(
        count(
            &path,
            "SELECT count(DISTINCT inventory_item_id) FROM src_shopify.inventory_levels"
        ),
        FAIL_AT + 1
    );

    // Resume against the same database: only the 4,001 unfinished items are requested.
    api.fail_from.store(i64::MAX, Ordering::SeqCst);
    api.level_requests.store(0, Ordering::SeqCst);
    let resumed = RestSourceExecutor::sync(&spec, &shop_env(), &path, DATASET, options())
        .await
        .unwrap();
    assert_eq!(resumed.outcome, LoadOutcome::Complete);
    assert_eq!(
        api.level_requests.load(Ordering::SeqCst),
        (ITEMS - FAIL_AT + 1) as u64
    );
    assert!(!RestSourceExecutor::has_resume_progress(&path, DATASET).unwrap());
    assert_eq!(
        count(
            &path,
            "SELECT count(DISTINCT inventory_item_id) FROM src_shopify.inventory_levels"
        ),
        ITEMS
    );
    assert_eq!(
        count(&path, "SELECT count(*) FROM src_shopify.inventory_levels"),
        2 * ITEMS
    );
    let dump = inventory_dump(&path);
    assert_eq!(dump.len(), 2 * ITEMS as usize);
    assert_eq!(dump, inventory_dump(&fresh));
}

// ---------------------------------------------------------------------------------------
// P0-3: a `replace` child never checkpoints at worklist boundaries.

async fn replace_child_shop(parents: i64) -> RestSourceSpec {
    let router = Router::new()
        .route(
            "/api/groups",
            get(move || async move {
                Json(Value::Array(
                    (1..=parents).map(|id| json!({"id": id})).collect(),
                ))
            }),
        )
        .route(
            "/api/groups/{id}/members",
            get(|UrlPath(id): UrlPath<i64>| async move {
                Json(json!([{"id": id * 10, "role": "owner"}]))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    serde_json::from_value(json!({
        "schema": "archway.rest-source/2", "name": "groups", "base_url": base,
        "streams": [
            {"name": "groups", "path": "groups", "primary_key": ["id"], "write_disposition": "merge"},
            {"name": "members", "path": "groups/{group_id}/members", "primary_key": ["id"],
             "write_disposition": "replace",
             "parent_stream": {"stream": "groups", "parent_key": "id",
                               "placeholder": "group_id", "inject_field": "group_id"}}
        ]
    }))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn replace_child_keeps_every_row_at_worklist_commit_boundaries() {
    for parents in [250, 251, 500] {
        let spec = replace_child_shop(parents).await;
        let dir = tempfile::tempdir().unwrap();
        let path = database(&dir, "groups.duckdb");
        for checkpoint in [None, Some(1)] {
            let receipt = RestSourceExecutor::sync(
                &spec,
                &Params::new(),
                &path,
                "raw",
                ExecutionOptions {
                    checkpoint_every_pages: checkpoint,
                    ..options()
                },
            )
            .await
            .unwrap();
            assert_eq!(receipt.outcome, LoadOutcome::Complete);
            assert_eq!(
                count(&path, "SELECT count(*) FROM raw.members"),
                parents,
                "{parents} parents, checkpoint {checkpoint:?}"
            );
            assert_eq!(
                count(&path, "SELECT count(DISTINCT group_id) FROM raw.members"),
                parents
            );
        }
        assert!(!RestSourceExecutor::has_resume_progress(&path, "raw").unwrap());
    }
}

// ---------------------------------------------------------------------------------------
// P1-11: `orders -> refunds -> order_line_refunds` resumes without losing grandchildren.

struct Refunds {
    orders: i64,
    /// Refund requests for orders at or above this id fail with HTTP 500.
    fail_from: AtomicI64,
    refund_requests: AtomicU64,
}

async fn refunds_shop(orders: i64) -> (Arc<Refunds>, RestSourceSpec) {
    let api = Arc::new(Refunds {
        orders,
        fail_from: AtomicI64::new(i64::MAX),
        refund_requests: AtomicU64::new(0),
    });
    let router = Router::new()
        .route(
            "/api/orders",
            get(|State(api): State<Arc<Refunds>>| async move {
                Json(Value::Array(
                    (1..=api.orders)
                        .map(|id| json!({"id": id, "updated_at": 100 + id}))
                        .collect(),
                ))
            }),
        )
        .route(
            "/api/orders/{id}/refunds",
            get(
                |State(api): State<Arc<Refunds>>, UrlPath(id): UrlPath<i64>| async move {
                    api.refund_requests.fetch_add(1, Ordering::SeqCst);
                    if id >= api.fail_from.load(Ordering::SeqCst) {
                        return Err(StatusCode::INTERNAL_SERVER_ERROR);
                    }
                    Ok(Json(json!([{"id": id * 10 + 1}, {"id": id * 10 + 2}])))
                },
            ),
        )
        .route(
            "/api/refunds/{id}/lines",
            get(|UrlPath(id): UrlPath<i64>| async move {
                Json(json!([{"id": id * 10 + 1, "quantity": 1}]))
            }),
        )
        .with_state(Arc::clone(&api));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let spec = serde_json::from_value(json!({
        "schema": "archway.rest-source/2", "name": "shop", "base_url": base,
        "streams": [
            {"name": "orders", "path": "orders", "primary_key": ["id"], "write_disposition": "merge",
             "incremental": {"cursor_field": "updated_at", "cursor_param": "since",
                             "cursor_format": "epoch_seconds"}},
            {"name": "refunds", "path": "orders/{order_id}/refunds", "primary_key": ["id"],
             "write_disposition": "merge",
             "parent_stream": {"stream": "orders", "parent_key": "id",
                               "placeholder": "order_id", "inject_field": "order_id"}},
            {"name": "order_line_refunds", "path": "refunds/{refund_id}/lines",
             "primary_key": ["id"], "write_disposition": "merge",
             "parent_stream": {"stream": "refunds", "parent_key": "id",
                               "placeholder": "refund_id", "inject_field": "refund_id"}}
        ]
    }))
    .unwrap();
    (api, spec)
}

fn refunds_dump(path: &Path) -> Vec<String> {
    rows(
        path,
        "SELECT 'o|' || id FROM raw.orders
         UNION ALL SELECT 'r|' || id || '|' || order_id FROM raw.refunds
         UNION ALL SELECT 'l|' || id || '|' || refund_id FROM raw.order_line_refunds
         ORDER BY 1",
    )
}

fn orders_cursor(path: &Path) -> Option<String> {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT cursor_value FROM raw._archway_rest_state WHERE stream_name = 'orders'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn three_level_resume_fetches_grandchildren_of_committed_parents_and_holds_the_root_cursor() {
    const ORDERS: i64 = 600;
    const FAIL_AT: i64 = 401;
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir, "shop.duckdb");
    let fresh = database(&dir, "fresh.duckdb");
    let (api, spec) = refunds_shop(ORDERS).await;
    let (_, reference_spec) = refunds_shop(ORDERS).await;
    let uninterrupted =
        RestSourceExecutor::sync(&reference_spec, &Params::new(), &fresh, "raw", options())
            .await
            .unwrap();
    assert_eq!(uninterrupted.outcome, LoadOutcome::Complete);
    assert_eq!(orders_cursor(&fresh).as_deref(), Some("700"));

    // Refunds of order 401 fail: orders 1..=250 committed their refunds (and queued those
    // refunds for the grandchild), orders 251..=400 rolled back.
    api.fail_from.store(FAIL_AT, Ordering::SeqCst);
    let failed = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options()).await;
    assert!(matches!(failed, Err(RestError::Http(500))), "{failed:?}");
    assert_eq!(
        orders_cursor(&path),
        None,
        "interrupted run moved the root cursor"
    );
    assert_eq!(count(&path, "SELECT count(*) FROM raw.refunds"), 500);
    // Their 500 refunds wait in the grandchild's durable worklist.
    assert_eq!(
        count(
            &path,
            "SELECT count(*) FROM raw._archway_pending_parents
             WHERE stream_name = 'order_line_refunds' AND NOT completed"
        ),
        500
    );
    assert!(RestSourceExecutor::has_resume_progress(&path, "raw").unwrap());

    // The resume skips the 250 finished orders yet still fans out below their refunds.
    api.fail_from.store(i64::MAX, Ordering::SeqCst);
    api.refund_requests.store(0, Ordering::SeqCst);
    let resumed = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
        .await
        .unwrap();
    assert_eq!(resumed.outcome, LoadOutcome::Complete);
    assert_eq!(api.refund_requests.load(Ordering::SeqCst), 350);
    assert_eq!(refunds_dump(&path), refunds_dump(&fresh));
    assert_eq!(
        count(&path, "SELECT count(*) FROM raw.order_line_refunds"),
        2 * ORDERS
    );
    assert!(!RestSourceExecutor::has_resume_progress(&path, "raw").unwrap());
    // Orders updated between the two runs were not revisited below the skipped parents,
    // so the resumed run holds the root cursor too. The next full run advances it.
    assert_eq!(
        orders_cursor(&path),
        None,
        "resumed run moved the root cursor"
    );
    let next = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
        .await
        .unwrap();
    assert_eq!(next.outcome, LoadOutcome::Complete);
    assert_eq!(orders_cursor(&path).as_deref(), Some("700"));
    assert_eq!(refunds_dump(&path), refunds_dump(&fresh));
}

// ---------------------------------------------------------------------------------------
// P1-6, P1-7, P1-8: erasure against the generated Shopify GraphQL payloads.

fn store((): (), body: Value) -> Result<Json<Value>, StatusCode> {
    let query = body["query"].as_str().unwrap();
    let page = |root: &str, nodes: Value| json!({"data":{(root):{"nodes":nodes,"pageInfo":{"hasNextPage":false,"endCursor":"end"}}}});
    let tracking = |n: &str| {
        json!([{"company":"Carrier","number":format!("1Z-{n}"),
                                     "url":format!("https://track.example.invalid/1Z-{n}")}])
    };
    let order = |id: &str, customer: &str, email: &str| {
        json!({
            "id":id,"legacyResourceId":id,"customer":{"legacyResourceId":customer},
            "name":format!("#{id}"),"email":email,"note":format!("deliver to {email} at 12 Elm St"),
            "updatedAt":"2026-01-05T12:00:00Z","createdAt":"2026-01-05T12:00:00Z",
            "discountCodes":[],"transactions":[],
            "fulfillments":[{"id":format!("gid://shopify/Fulfillment/{id}"),"status":"SUCCESS",
                             "createdAt":"2026-01-05T12:00:00Z","location":{"legacyResourceId":"401"},
                             "trackingInfo":tracking(id)}]
        })
    };
    let data = if query.contains("customers(") {
        page(
            "customers",
            json!([
                {"legacyResourceId":"201","defaultEmailAddress":{"emailAddress":"jane@example.invalid"},
                 "firstName":"Jane","lastName":"Doe","defaultPhoneNumber":{"phoneNumber":"+15550100"},
                 "updatedAt":"2026-01-05T12:00:00Z"},
                {"legacyResourceId":"202","defaultEmailAddress":{"emailAddress":"keep@example.invalid"},
                 "firstName":"Kept","lastName":"Customer","updatedAt":"2026-01-05T12:00:00Z"}
            ]),
        )
    } else if query.contains("orders(") {
        page(
            "orders",
            json!([
                order("101", "201", "jane@example.invalid"),
                order("102", "202", "keep@example.invalid"),
                order("103", "203", "order-redacted@example.invalid")
            ]),
        )
    } else if query.contains("abandonedCheckouts(") {
        page(
            "abandonedCheckouts",
            json!([
                {"id":"gid://shopify/AbandonedCheckout/701","customer":{"legacyResourceId":"201"},
                 "email":"jane@example.invalid","updatedAt":"2026-01-05T12:00:00Z"},
                {"id":"gid://shopify/AbandonedCheckout/702","customer":{"legacyResourceId":"202"},
                 "email":"keep@example.invalid","updatedAt":"2026-01-05T12:00:00Z"}
            ]),
        )
    } else {
        panic!("unexpected query {query}");
    };
    Ok(Json(data))
}

async fn erasure_shop() -> RestSourceSpec {
    let base = serve_graphql((), store).await;
    shopify(&base, &["orders", "customers", "abandoned_checkouts"])
}

fn everything(path: &Path) -> String {
    rows(
        path,
        "SELECT CAST(t AS VARCHAR) FROM src_shopify.customers t
         UNION ALL SELECT CAST(t AS VARCHAR) FROM src_shopify.orders t
         UNION ALL SELECT CAST(t AS VARCHAR) FROM src_shopify.fulfillments t
         UNION ALL SELECT CAST(t AS VARCHAR) FROM src_shopify.abandoned_checkouts t",
    )
    .join("\n")
}

fn assert_erased(path: &Path, stage: &str) {
    let all = everything(path);
    for pii in [
        "jane@example.invalid",
        "Jane",
        "Doe",
        "+15550100",
        "1Z-101",
        "1Z-103",
        "order-redacted@example.invalid",
    ] {
        assert!(!all.contains(pii), "{pii} survived {stage}");
    }
    // Everyone else keeps their data, including shipment tracking.
    for kept in ["keep@example.invalid", "Kept", "1Z-102"] {
        assert!(all.contains(kept), "{kept} lost in {stage}");
    }
    assert_eq!(
        count(
            path,
            "SELECT count(*) FROM src_shopify.customers WHERE id = 201"
        ),
        0,
        "{stage}"
    );
    // Redacted records stay; only their PII is gone, raw JSON and projected columns alike.
    assert_eq!(
        count(
            path,
            "SELECT count(*) FROM src_shopify.fulfillments
             WHERE order_id IN (101, 103) AND tracking_number IS NULL AND tracking_url IS NULL
               AND tracking_company IS NULL"
        ),
        2,
        "{stage}"
    );
    assert_eq!(
        count(
            path,
            "SELECT count(*) FROM src_shopify.fulfillments
             WHERE order_id = 102 AND tracking_number = '1Z-102'"
        ),
        1,
        "{stage}"
    );
    assert_eq!(
        count(
            path,
            "SELECT count(*) FROM src_shopify.orders WHERE id IN (101, 102, 103)"
        ),
        3
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn generated_shopify_replay_keeps_erased_customers_and_tracking_out() {
    let spec = erasure_shop().await;
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir, "shop.duckdb");
    {
        // Customer 201 and order 103 were erased by `customers/redact` before this replay.
        let db = Connection::open(&path).unwrap();
        archway_data_rest::record_erasure(&db, DATASET, &["201".into()], &["103".into()]).unwrap();
    }
    for stage in ["a snapshot replay", "a second replay"] {
        let receipt = RestSourceExecutor::sync(&spec, &shop_env(), &path, DATASET, options())
            .await
            .unwrap();
        assert_eq!(receipt.outcome, LoadOutcome::Complete);
        assert_erased(&path, stage);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn customers_erased_only_in_the_legacy_log_stay_erased_and_migrate() {
    let spec = erasure_shop().await;
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir, "shop.duckdb");
    let key = LegacyErasureKey::new(b"webhook-signing-secret").unwrap();
    {
        // Before v0.4.1, `customers/redact` kept only a keyed receipt of customer 201
        // (and order 103 as a raw ID).
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE SCHEMA src_shopify;
             CREATE TABLE src_shopify._archway_erasure_log(
                customer_id_hash VARCHAR PRIMARY KEY, erased_at TIMESTAMPTZ NOT NULL);
             CREATE TABLE src_shopify._archway_redacted_orders(order_id BIGINT);
             INSERT INTO src_shopify._archway_redacted_orders VALUES (103);",
        )
        .unwrap();
        db.execute(
            "INSERT INTO src_shopify._archway_erasure_log VALUES (?, current_timestamp)",
            [key.receipt("201")],
        )
        .unwrap();
    }
    let with_key = ExecutionOptions {
        legacy_erasure_key: Some(key),
        ..options()
    };
    RestSourceExecutor::sync(&spec, &shop_env(), &path, DATASET, with_key)
        .await
        .unwrap();
    assert_erased(&path, "a replay with the webhook key");
    // The match recorded the salted digest, so a later load without the key still erases.
    assert_eq!(
        count(
            &path,
            "SELECT count(*) FROM src_shopify._archway_redacted_customers"
        ),
        1
    );
    RestSourceExecutor::sync(&spec, &shop_env(), &path, DATASET, options())
        .await
        .unwrap();
    assert_erased(&path, "a replay without the key after migration");
    // Every receipt is resolved now, so even a different key no longer matters.
    let other_key = ExecutionOptions {
        legacy_erasure_key: LegacyErasureKey::new(b"another-secret"),
        ..options()
    };
    RestSourceExecutor::sync(&spec, &shop_env(), &path, DATASET, other_key)
        .await
        .unwrap();
    assert_erased(&path, "a replay with another key after migration");

    // An unresolved legacy receipt without the original secret fails closed: a missing
    // key or a wrong one never reinserts customer 201.
    let other = tempfile::tempdir().unwrap();
    let plain = database(&other, "shop.duckdb");
    {
        let db = Connection::open(&plain).unwrap();
        db.execute_batch(
            "CREATE SCHEMA src_shopify;
             CREATE TABLE src_shopify._archway_erasure_log(
                customer_id_hash VARCHAR PRIMARY KEY, erased_at TIMESTAMPTZ NOT NULL);",
        )
        .unwrap();
        db.execute(
            "INSERT INTO src_shopify._archway_erasure_log VALUES (?, current_timestamp)",
            [key.receipt("201")],
        )
        .unwrap();
    }
    let customer_201 = |path: &Path| {
        count(
            path,
            "SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'src_shopify' \
             AND table_name = 'customers'",
        ) > 0
            && count(
                path,
                "SELECT count(*) FROM src_shopify.customers WHERE id = 201",
            ) > 0
    };
    let refused = |result: Result<archway_data_rest::RestSyncReceipt, RestError>| {
        let error = result.unwrap_err().to_string();
        assert!(
            error.contains(
                "unmigrated legacy customer erasure receipts require the original \
                 SHOPIFY_WEBHOOK_SECRET to prevent GDPR replay"
            ),
            "{error}"
        );
    };
    refused(RestSourceExecutor::sync(&spec, &shop_env(), &plain, DATASET, options()).await);
    assert!(
        !customer_201(&plain),
        "a missing key reinserted customer 201"
    );
    // The first key seen records a verifier (an HMAC of a fixed label, no customer ID).
    let original = ExecutionOptions {
        legacy_erasure_key: Some(key),
        ..options()
    };
    let wrong = ExecutionOptions {
        legacy_erasure_key: LegacyErasureKey::new(b"another-secret"),
        ..options()
    };
    let third = tempfile::tempdir().unwrap();
    let verified = database(&third, "shop.duckdb");
    fs_copy(&plain, &verified);
    {
        let db = Connection::open(&verified).unwrap();
        db.execute_batch(
            "CREATE TABLE src_shopify._archway_erasure_meta(key VARCHAR PRIMARY KEY, value VARCHAR NOT NULL)",
        )
        .unwrap();
        db.execute(
            "INSERT INTO src_shopify._archway_erasure_meta VALUES ('legacy_key_check', ?)",
            [key.key_check()],
        )
        .unwrap();
    }
    refused(RestSourceExecutor::sync(&spec, &shop_env(), &verified, DATASET, wrong).await);
    assert!(
        !customer_201(&verified),
        "a wrong key reinserted customer 201"
    );
    assert!(
        !rows(
            &verified,
            "SELECT value FROM src_shopify._archway_erasure_meta"
        )
        .iter()
        .any(|v| v.contains("201"))
    );
    // The original secret passes the verifier, migrates the receipt and keeps 201 out.
    RestSourceExecutor::sync(&spec, &shop_env(), &verified, DATASET, original)
        .await
        .unwrap();
    assert!(!customer_201(&verified));
    RestSourceExecutor::sync(&spec, &shop_env(), &verified, DATASET, options())
        .await
        .unwrap();
    assert!(
        !customer_201(&verified),
        "migrated receipts keep 201 erased"
    );
}

fn fs_copy(from: &Path, to: &Path) {
    std::fs::copy(from, to).unwrap();
    let wal = |p: &Path| PathBuf::from(format!("{}.wal", p.display()));
    if wal(from).exists() {
        std::fs::copy(wal(from), wal(to)).unwrap();
    }
}

// ---------------------------------------------------------------------------------------
// P1-10 support: resume progress and held backfill cursors.

#[test]
fn resume_progress_counts_completed_rows_and_held_cursors_clear() {
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir, "shop.duckdb");
    assert!(!RestSourceExecutor::has_resume_progress(&path, "raw").unwrap());
    assert_eq!(
        RestSourceExecutor::clear_held_backfill_cursors(&path, "raw").unwrap(),
        0
    );
    assert!(!path.exists(), "a missing database is not created");
    {
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE SCHEMA raw;
             CREATE TABLE raw._archway_pending_parents (
               stream_name VARCHAR, parent_key VARCHAR, completed BOOLEAN NOT NULL, seq BIGINT,
               PRIMARY KEY (stream_name, parent_key));
             INSERT INTO raw._archway_pending_parents VALUES ('lines', '1', true, 1);
             CREATE TABLE raw._archway_rest_state (
               stream_name VARCHAR PRIMARY KEY, cursor_value VARCHAR,
               updated_at_utc VARCHAR, rows_total BIGINT);
             INSERT INTO raw._archway_rest_state VALUES
               ('orders', '5', NULL, NULL), ('backfill:orders', 'sec:9', NULL, NULL),
               ('backfill:refunds', '2026-01-01T00:00:00Z', NULL, NULL);",
        )
        .unwrap();
    }
    // Every queued parent completed, yet the worklist is still resume progress.
    assert_eq!(
        RestSourceExecutor::pending_parent_count(&path, "raw").unwrap(),
        0
    );
    assert!(RestSourceExecutor::has_resume_progress(&path, "raw").unwrap());
    assert!(RestSourceExecutor::has_held_backfill_cursors(&path, "raw").unwrap());
    assert_eq!(
        RestSourceExecutor::clear_held_backfill_cursors(&path, "raw").unwrap(),
        2
    );
    assert!(!RestSourceExecutor::has_held_backfill_cursors(&path, "raw").unwrap());
    assert_eq!(
        rows(
            &path,
            "SELECT stream_name || '=' || cursor_value FROM raw._archway_rest_state"
        ),
        ["orders=5"]
    );
}

// ---------------------------------------------------------------------------------------
// P1-13 support: account stamps and fresh databases that keep only the erasure registry.

#[test]
fn a_fresh_database_keeps_only_the_erasure_registry_and_stamps_read_nothing_back() {
    let dir = tempfile::tempdir().unwrap();
    let prod = database(&dir, "prod.duckdb");
    let fresh = database(&dir, "fresh.duckdb");
    let key = LegacyErasureKey::new(b"webhook-signing-secret").unwrap();
    {
        let db = Connection::open(&prod).unwrap();
        db.execute_batch(
            "CREATE SCHEMA raw;
             CREATE TABLE raw.orders AS SELECT 1 AS id, 'a@example.invalid' AS email;
             CREATE TABLE raw._archway_rest_state (
               stream_name VARCHAR PRIMARY KEY, cursor_value VARCHAR,
               updated_at_utc VARCHAR, rows_total BIGINT);
             INSERT INTO raw._archway_rest_state VALUES
               ('orders', '5', NULL, NULL), ('backfill:orders', '9', NULL, NULL);
             CREATE TABLE raw._archway_erasure_log(
               customer_id_hash VARCHAR PRIMARY KEY, erased_at TIMESTAMPTZ NOT NULL);",
        )
        .unwrap();
        archway_data_rest::record_erasure(&db, "raw", &["201".into()], &["103".into()]).unwrap();
        db.execute(
            "INSERT INTO raw._archway_erasure_log VALUES (?, current_timestamp)",
            [key.receipt("301")],
        )
        .unwrap();
        archway_data_rest::resolve_legacy_receipts(&db, "raw", &[key.receipt("301")]).unwrap();
    }
    RestSourceExecutor::stamp_meta(&prod, "raw", &[("account_id", "shop-a")]).unwrap();
    let bytes = std::fs::read(&prod).unwrap();
    assert_eq!(
        RestSourceExecutor::recorded_meta(&prod, "raw", "account_id")
            .unwrap()
            .as_deref(),
        Some("shop-a")
    );
    assert_eq!(
        std::fs::read(&prod).unwrap(),
        bytes,
        "reading the stamp wrote"
    );
    assert_eq!(
        RestSourceExecutor::recorded_meta(&fresh, "raw", "account_id").unwrap(),
        None
    );

    RestSourceExecutor::seed_fresh(&prod, &fresh, "raw").unwrap();
    assert_eq!(
        std::fs::read(&prod).unwrap(),
        bytes,
        "seeding wrote to its source"
    );
    let tables = rows(
        &fresh,
        "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'raw' ORDER BY 1",
    );
    assert_eq!(
        tables,
        [
            "_archway_erasure_log",
            "_archway_erasure_log_resolved",
            "_archway_erasure_meta",
            "_archway_redacted_customers",
            "_archway_redacted_orders",
            "_archway_rest_state",
        ]
    );
    // No business row, live or held cursor, or provenance stamp of the old database.
    assert_eq!(
        count(&fresh, "SELECT count(*) FROM raw._archway_rest_state"),
        0
    );
    for table in [
        "_archway_erasure_meta",
        "_archway_redacted_customers",
        "_archway_redacted_orders",
        "_archway_erasure_log",
        "_archway_erasure_log_resolved",
    ] {
        let sql = format!("SELECT count(*) FROM raw.{table}");
        assert_eq!(count(&fresh, &sql), count(&prod, &sql), "{table}");
    }
    // Primary keys survive, so registry upserts keep working in the fresh database.
    let db = Connection::open(&fresh).unwrap();
    archway_data_rest::record_erasure(&db, "raw", &["201".into()], &[]).unwrap();
    drop(db);
    assert_eq!(
        count(
            &fresh,
            "SELECT count(*) FROM raw._archway_redacted_customers"
        ),
        1
    );
}
