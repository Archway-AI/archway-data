//! Date-window backfill semantics of `RestSourceExecutor::sync`: half-open windows,
//! idempotent dispositions, held cursors and fresh-database compatibility views.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use archway_data_rest::{
    AuthSpec, DateWindow, ExecutionOptions, RestError, RestSourceExecutor, RestSourceSpec,
    RestSyncReceipt, generate_erd_pack,
};
use axum::{
    Json, Router,
    extract::{Path as UrlPath, RawQuery, State},
    http::{HeaderMap, StatusCode},
    routing::get,
};
use chrono::NaiveDate;
use duckdb::Connection;
use serde_json::{Value, json};

type Log = Arc<Mutex<Vec<(String, String)>>>;
type Mock = (
    Arc<BTreeMap<&'static str, Value>>,
    Arc<BTreeMap<&'static str, u16>>,
    Log,
);

/// Serves `rows[name]` at `/<name>` (filtered by nothing: the API ignores upper bounds)
/// and records every request. `status[name]` overrides the response status.
async fn serve(
    rows: BTreeMap<&'static str, Value>,
    status: BTreeMap<&'static str, u16>,
) -> (String, Log) {
    let log: Log = Arc::default();
    let state = (Arc::new(rows), Arc::new(status), log.clone());
    let app = Router::new()
        .route(
            "/{name}",
            get(
                |State((rows, status, log)): State<Mock>,
                 UrlPath(name): UrlPath<String>,
                 RawQuery(query): RawQuery| async move {
                    log.lock()
                        .unwrap()
                        .push((name.clone(), query.unwrap_or_default()));
                    if let Some(code) = status.get(name.as_str()) {
                        return Err(StatusCode::from_u16(*code).unwrap());
                    }
                    Ok(Json(rows.get(name.as_str()).cloned().unwrap_or(json!([]))))
                },
            ),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, log)
}

fn stream(name: &str, param: &str, disposition: &str) -> Value {
    json!({
        "name": name, "path": name, "primary_key": ["id"], "write_disposition": disposition,
        "incremental": {"cursor_field": "updated", "cursor_param": param, "cursor_format": "iso8601"}
    })
}

fn source(base: &str, streams: Vec<Value>) -> RestSourceSpec {
    serde_json::from_value(json!({
        "schema": "archway.rest-source/2", "name": "shop", "base_url": base, "streams": streams
    }))
    .unwrap()
}

fn day(d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 1, d).unwrap()
}

fn options(window: Option<(u32, u32)>) -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: true,
        max_retries: 0,
        backfill_window: window.map(|(start, end)| DateWindow {
            start: day(start),
            end: day(end),
        }),
        ..Default::default()
    }
}

fn database() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("shop.duckdb");
    (temp, path)
}

async fn sync(
    spec: &RestSourceSpec,
    path: &Path,
    window: Option<(u32, u32)>,
) -> Result<RestSyncReceipt, RestError> {
    RestSourceExecutor::sync(spec, &BTreeMap::new(), path, "raw", options(window)).await
}

fn cursor(path: &Path, stream: &str) -> Option<String> {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT cursor_value FROM raw._archway_rest_state WHERE stream_name = ?",
            [stream],
            |r| r.get(0),
        )
        .ok()
        .flatten()
}

fn ids(path: &Path, table: &str) -> Vec<i64> {
    let db = Connection::open(path).unwrap();
    let mut stmt = db
        .prepare(&format!("SELECT id FROM raw.{table} ORDER BY id"))
        .unwrap();
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[tokio::test]
async fn adjacent_day_windows_are_half_open_so_no_instant_falls_between_them() {
    let rows = json!([
        {"id": 1, "updated": "2026-01-01T00:00:00Z"},
        {"id": 2, "updated": "2026-01-01T23:59:59.500Z"},
        {"id": 3, "updated": "2026-01-02T00:00:00Z"},
        {"id": 4, "updated": "2026-01-02T23:59:59.999Z"},
        {"id": 5, "updated": "2026-01-03T00:00:00Z"},
    ]);
    let (base, log) = serve(BTreeMap::from([("items", rows)]), BTreeMap::new()).await;
    let spec = source(&base, vec![stream("items", "since", "merge")]);
    let (_temp, path) = database();

    sync(&spec, &path, Some((1, 1))).await.unwrap();
    // 23:59:59.500Z belongs to Jan 1; Jan 2 midnight does not.
    assert_eq!(ids(&path, "items"), [1, 2]);
    sync(&spec, &path, Some((2, 2))).await.unwrap();
    assert_eq!(ids(&path, "items"), [1, 2, 3, 4]);
    let queries: Vec<String> = log.lock().unwrap().iter().map(|r| r.1.clone()).collect();
    assert_eq!(
        queries,
        [
            "since=2026-01-01T00%3A00%3A00Z",
            "since=2026-01-02T00%3A00%3A00Z"
        ]
    );
}

#[tokio::test]
async fn klaviyo_greater_than_filters_keep_records_at_exact_midnight() {
    let rows = json!([
        {"id": 1, "updated": "2026-01-01T23:59:59.999Z"},
        {"id": 2, "updated": "2026-01-02T00:00:00Z"},
        {"id": 3, "updated": "2026-01-02T12:00:00+00:00"},
        {"id": 4, "updated": "2026-01-03T00:00:00Z"},
    ]);
    let (base, log) = serve(BTreeMap::from([("profiles", rows)]), BTreeMap::new()).await;
    let mut profiles = stream("profiles", "filter", "merge");
    profiles["incremental"]["cursor_template"] = json!("greater-than(updated,{{cursor}})");
    let spec = source(&base, vec![profiles]);
    let (_temp, path) = database();
    sync(&spec, &path, Some((2, 2))).await.unwrap();
    assert_eq!(ids(&path, "profiles"), [2, 3]);
    let (_, query) = log.lock().unwrap()[0].clone();
    let filter: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    assert_eq!(
        filter["filter"],
        "and(greater-or-equal(updated,2026-01-02T00:00:00Z),less-than(updated,2026-01-03T00:00:00Z))"
    );
}

#[tokio::test]
async fn opaque_string_cursors_and_non_idempotent_dispositions_are_refused_before_any_request() {
    let (base, log) = serve(BTreeMap::new(), BTreeMap::new()).await;
    let (_temp, path) = database();
    let mut opaque = stream("items", "since", "merge");
    opaque["incremental"]["cursor_format"] = json!("string");
    let err = sync(&source(&base, vec![opaque]), &path, Some((1, 2)))
        .await
        .unwrap_err();
    assert!(
        matches!(err, RestError::Invalid(reason) if reason.contains("opaque")),
        "{err:?}"
    );

    let child = |disposition: &str| {
        json!({
            "name": "lines", "path": "items/{item_id}/lines", "primary_key": ["id"],
            "write_disposition": disposition,
            "parent_stream": {"stream": "items", "parent_key": "id", "placeholder": "item_id"}
        })
    };
    for disposition in ["append", "scd2", "replace"] {
        let root = vec![stream("items", "since", disposition)];
        let with_child = vec![stream("items", "since", "merge"), child(disposition)];
        // A `replace` child of an incremental parent is already an invalid spec.
        let cases = if disposition == "replace" {
            vec![root]
        } else {
            vec![root, with_child]
        };
        for streams in cases {
            let spec = source(&base, streams);
            let err = sync(&spec, &path, Some((1, 2))).await.unwrap_err();
            assert!(
                matches!(err, RestError::Invalid(reason) if reason.contains("merge or insert_only")),
                "{disposition}: {err:?}"
            );
        }
    }
    // `merge` and `insert_only` are idempotent across retried chunks.
    for disposition in ["merge", "insert_only"] {
        let spec = source(&base, vec![stream("items", "since", disposition)]);
        sync(&spec, &path, Some((1, 2))).await.unwrap();
    }
    assert_eq!(log.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn no_cursor_advances_unless_every_stream_completes() {
    let row = |id: i64| json!({"id": id, "updated": format!("2026-01-0{id}T00:00:00Z")});
    let (base, _) = serve(
        BTreeMap::from([
            ("first", json!([row(1)])),
            ("second", json!([row(2), row(3)])),
        ]),
        BTreeMap::from([("broken", 500)]),
    )
    .await;
    let (_temp, path) = database();

    // Stream two fails outright.
    let failing = source(
        &base,
        vec![
            stream("first", "since", "merge"),
            stream("broken", "since", "merge"),
        ],
    );
    assert!(sync(&failing, &path, None).await.is_err());
    assert_eq!(cursor(&path, "first"), None);

    // Stream two truncates at its record cap.
    let mut capped = stream("second", "since", "merge");
    capped["max_records"] = json!(1);
    let truncating = source(&base, vec![stream("first", "since", "merge"), capped]);
    let receipt = sync(&truncating, &path, None).await.unwrap();
    assert!(!receipt.streams[0].truncated && receipt.streams[1].truncated);
    assert_eq!(cursor(&path, "first"), None);

    // Both complete: both cursors commit together.
    let complete = source(
        &base,
        vec![
            stream("first", "since", "merge"),
            stream("second", "since", "merge"),
        ],
    );
    sync(&complete, &path, None).await.unwrap();
    assert_eq!(
        cursor(&path, "first").as_deref(),
        Some("2026-01-01T00:00:00Z")
    );
    assert_eq!(
        cursor(&path, "second").as_deref(),
        Some("2026-01-03T00:00:00Z")
    );
}

#[tokio::test]
async fn backfill_chunks_hold_their_cursor_until_promotion() {
    let rows = json!([
        {"id": 1, "updated": "2026-01-05T08:00:00Z"},
        {"id": 2, "updated": "2026-01-31T08:00:00Z"},
    ]);
    let (base, _) = serve(BTreeMap::from([("items", rows)]), BTreeMap::new()).await;
    let spec = source(&base, vec![stream("items", "since", "merge")]);
    let (_temp, path) = database();
    // A regular sync of nothing leaves no cursor; seed one at Jan 1.
    {
        RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", jan(31)).unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO raw._archway_rest_state VALUES ('items', '2026-01-01T00:00:00Z', 'seed', 0)",
            [],
        )
        .unwrap();
    }
    sync(&spec, &path, Some((31, 31))).await.unwrap();
    assert_eq!(
        cursor(&path, "items").as_deref(),
        Some("2026-01-01T00:00:00Z")
    );
    assert_eq!(
        cursor(&path, "backfill:items").as_deref(),
        Some("2026-01-31T08:00:00Z")
    );
    // An older chunk never lowers the held high-water mark.
    sync(&spec, &path, Some((1, 30))).await.unwrap();
    assert_eq!(
        cursor(&path, "backfill:items").as_deref(),
        Some("2026-01-31T08:00:00Z")
    );
    assert_eq!(
        cursor(&path, "items").as_deref(),
        Some("2026-01-01T00:00:00Z")
    );

    assert_eq!(
        RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", jan(31)).unwrap(),
        1
    );
    assert_eq!(
        cursor(&path, "items").as_deref(),
        Some("2026-01-31T08:00:00Z")
    );
    assert_eq!(cursor(&path, "backfill:items"), None);
    // Promotion is idempotent and never moves a newer live cursor backwards.
    assert_eq!(
        RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", jan(31)).unwrap(),
        0
    );
}

fn jan(day: u32) -> chrono::NaiveDate {
    chrono::NaiveDate::from_ymd_opt(2026, 1, day).unwrap()
}

#[tokio::test]
async fn a_held_cursor_past_the_completed_coverage_is_never_promoted() {
    let rows = json!([{"id": 1, "updated": "2026-01-04T08:00:00Z"}]);
    let (base, _) = serve(BTreeMap::from([("items", rows)]), BTreeMap::new()).await;
    let spec = source(&base, vec![stream("items", "since", "merge")]);
    let (_temp, path) = database();
    sync(&spec, &path, Some((4, 4))).await.unwrap();
    {
        let db = Connection::open(&path).unwrap();
        db.execute(
            "INSERT OR REPLACE INTO raw._archway_rest_state VALUES ('items', '2026-01-01T00:00:00Z', 'seed', 0)",
            [],
        )
        .unwrap();
    }
    // Coverage ends Jan 2 (exclusive bound Jan 3 00:00Z), Jan 3 included: both refuse.
    for through in [jan(2), jan(3)] {
        let err =
            RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", through).unwrap_err();
        assert!(matches!(err, RestError::CoverageGap), "{err:?}");
        assert!(
            err.to_string().starts_with("backfill_coverage_gap"),
            "{err}"
        );
    }
    assert_eq!(
        cursor(&path, "items").as_deref(),
        Some("2026-01-01T00:00:00Z")
    );
    assert_eq!(
        cursor(&path, "backfill:items").as_deref(),
        Some("2026-01-04T08:00:00Z")
    );
    // Once coverage reaches Jan 4, the held cursor lies inside it and is promoted.
    assert_eq!(
        RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", jan(4)).unwrap(),
        1
    );
    assert_eq!(
        cursor(&path, "items").as_deref(),
        Some("2026-01-04T08:00:00Z")
    );
    assert_eq!(cursor(&path, "backfill:items"), None);
}

/// `items` holds a Jan 2 backfill cursor over a Jan 1 live cursor; `held` adds more held
/// rows for streams that are no longer incremental in the spec (`plain`) or were removed.
async fn held_beside_orphans(
    held: &[(&str, &str)],
) -> (RestSourceSpec, tempfile::TempDir, PathBuf) {
    let rows = json!([{"id": 1, "updated": "2026-01-02T08:00:00Z"}]);
    let (base, _) = serve(BTreeMap::from([("items", rows)]), BTreeMap::new()).await;
    let mut plain = stream("plain", "since", "merge");
    plain.as_object_mut().unwrap().remove("incremental");
    let spec = source(&base, vec![stream("items", "since", "merge"), plain]);
    let (temp, path) = database();
    sync(&spec, &path, Some((2, 2))).await.unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute(
        "INSERT OR REPLACE INTO raw._archway_rest_state VALUES ('items', '2026-01-01T00:00:00Z', 'seed', 0)",
        [],
    )
    .unwrap();
    for (key, value) in held {
        db.execute(
            "INSERT OR REPLACE INTO raw._archway_rest_state VALUES (?, ?, 'seed', 0)",
            [key, value],
        )
        .unwrap();
    }
    (spec, temp, path)
}

fn held_rows(path: &Path) -> Vec<(String, Option<String>)> {
    let db = Connection::open(path).unwrap();
    let mut stmt = db
        .prepare(
            "SELECT stream_name, cursor_value FROM raw._archway_rest_state \
             WHERE starts_with(stream_name, 'backfill:') ORDER BY stream_name",
        )
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[tokio::test]
async fn a_held_cursor_outside_the_spec_past_coverage_blocks_every_promotion() {
    for (key, value) in [
        ("backfill:removed", "2026-01-04T08:00:00Z"),
        ("backfill:plain", "2026-01-04T08:00:00Z"),
        ("backfill:removed", "1767513600"),
        ("backfill:removed", "1767513600000"),
        ("backfill:removed", "not a cursor"),
    ] {
        let (spec, _temp, path) = held_beside_orphans(&[(key, value)]).await;
        let before = held_rows(&path);
        let err =
            RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", jan(2)).unwrap_err();
        assert!(matches!(err, RestError::CoverageGap), "{value}: {err:?}");
        assert_eq!(
            cursor(&path, "items").as_deref(),
            Some("2026-01-01T00:00:00Z"),
            "{value}"
        );
        assert_eq!(held_rows(&path), before, "{value}");
        assert!(RestSourceExecutor::has_held_backfill_cursors(&path, "raw").unwrap());
    }
}

#[tokio::test]
async fn held_cursors_outside_the_spec_inside_coverage_are_cleared_on_promotion() {
    let (spec, _temp, path) = held_beside_orphans(&[
        ("backfill:removed", "2026-01-02T23:59:59Z"),
        ("backfill:plain", "1767312000"),
        ("backfill:gone_millis", "ms:1767398399999"),
    ])
    .await;
    assert_eq!(held_rows(&path).len(), 4);
    assert_eq!(
        RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", jan(2)).unwrap(),
        1
    );
    assert_eq!(
        cursor(&path, "items").as_deref(),
        Some("2026-01-02T08:00:00Z")
    );
    assert_eq!(cursor(&path, "removed"), None);
    assert_eq!(cursor(&path, "plain"), None);
    assert!(held_rows(&path).is_empty());
    assert!(!RestSourceExecutor::has_held_backfill_cursors(&path, "raw").unwrap());
}

/// A database whose only held cursor is `value`, for a stream no longer in the spec.
fn held_for_a_removed_stream(value: &str) -> (RestSourceSpec, tempfile::TempDir, PathBuf) {
    let spec = source(
        "http://127.0.0.1:9",
        vec![stream("items", "since", "merge")],
    );
    let (temp, path) = database();
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    assert_eq!(
        RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", epoch).unwrap(),
        0
    );
    Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO raw._archway_rest_state VALUES ('backfill:removed', ?, 'seed', 0)",
            [value],
        )
        .unwrap();
    (spec, temp, path)
}

#[test]
fn a_removed_streams_held_epoch_cursor_is_read_by_its_tag_near_1970() {
    let refuse = |value: &str, through: NaiveDate| {
        let (spec, _temp, path) = held_for_a_removed_stream(value);
        let err =
            RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", through).unwrap_err();
        assert!(matches!(err, RestError::CoverageGap), "{value}: {err:?}");
        assert_eq!(cursor(&path, "backfill:removed").as_deref(), Some(value));
    };
    let ymd = |y, m, d| NaiveDate::from_ymd_opt(y, m, d).unwrap();
    // 1969-12-31T00:00:00Z in milliseconds lies past coverage ending 1969-12-30.
    refuse("ms:-86400000", ymd(1969, 12, 30));
    // Untagged, it is also a 1967 instant in seconds; either reading past coverage refuses.
    refuse("-86400000", ymd(1969, 12, 30));
    refuse("sec:not-a-number", ymd(1970, 1, 2));

    // 1970-01-02T00:00:00Z in milliseconds lies inside coverage ending 1970-01-02.
    let (spec, _temp, path) = held_for_a_removed_stream("ms:86400000");
    assert_eq!(
        RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", ymd(1970, 1, 2)).unwrap(),
        0
    );
    assert!(held_rows(&path).is_empty());
    assert_eq!(cursor(&path, "removed"), None);
}

#[tokio::test]
async fn epoch_cursors_are_held_with_their_unit_and_promoted_raw() {
    // 2026-01-02T08:00:00Z in milliseconds.
    let rows = json!([{"id": 1, "updated": 1_767_340_800_000_i64}]);
    let (base, _) = serve(BTreeMap::from([("items", rows)]), BTreeMap::new()).await;
    let mut items = stream("items", "since", "merge");
    items["incremental"]["cursor_format"] = json!("epoch_millis");
    let spec = source(&base, vec![items]);
    let (_temp, path) = database();
    sync(&spec, &path, Some((2, 2))).await.unwrap();
    assert_eq!(
        cursor(&path, "backfill:items").as_deref(),
        Some("ms:1767340800000")
    );
    assert_eq!(
        RestSourceExecutor::promote_backfill_cursors(&spec, &path, "raw", day(2)).unwrap(),
        1
    );
    assert_eq!(cursor(&path, "items").as_deref(), Some("1767340800000"));
    assert!(held_rows(&path).is_empty());
}

#[tokio::test]
async fn a_fresh_generated_pack_backfills_without_compat_views_over_missing_tables() {
    let pack = generate_erd_pack("stripe").unwrap();
    let mut spec = pack.spec;
    assert!(spec.compat_views.as_ref().is_some_and(|v| v.enabled));
    assert!(spec.streams.iter().any(|s| s.incremental.is_none()));
    spec.auth = AuthSpec::None;
    for stream in &mut spec.streams {
        stream
            .headers
            .insert("x-fixture-stream".into(), stream.name.clone());
    }
    let fixtures = Arc::new(pack.fixtures);
    let app = Router::new()
        .fallback(
            |State(pages): State<Arc<BTreeMap<String, Value>>>,
             headers: HeaderMap,
             RawQuery(query): RawQuery| async move {
                let stream = headers["x-fixture-stream"].to_str().unwrap();
                let next = query.is_some_and(|q| q.contains("starting_after"));
                let page = match pages.get(&format!("{stream}_page2.json")) {
                    Some(page) if next => page,
                    _ => &pages[&format!("{stream}_page1.json")],
                };
                Json(page.clone())
            },
        )
        .with_state(fixtures);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (_temp, path) = database();
    let env = BTreeMap::new();

    let receipt =
        RestSourceExecutor::sync(&spec, &env, &path, "src_stripe", options(Some((1, 31))))
            .await
            .unwrap();
    assert_eq!(receipt.compat_views_applied, 0);
    assert!(receipt.streams.len() < spec.streams.len());

    // The next regular sync loads every table and installs the views.
    let receipt = RestSourceExecutor::sync(&spec, &env, &path, "src_stripe", options(None))
        .await
        .unwrap();
    assert!(receipt.compat_views_applied > 0);
}

fn lines(incremental: bool) -> Value {
    let mut child = json!({
        "name": "lines", "path": "lines_{item_id}", "primary_key": ["id"],
        "write_disposition": "merge",
        "parent_stream": {"stream": "items", "parent_key": "id", "placeholder": "item_id",
                          "inject_field": "item_id"}
    });
    if incremental {
        child["incremental"] =
            json!({"cursor_field": "updated", "cursor_param": "since", "cursor_format": "iso8601"});
    }
    child
}

#[tokio::test]
async fn a_windowed_parent_loads_its_children_complete_history() {
    // The parent changed on Jan 2; one of its children last changed on Jan 1.
    let (base, log) = serve(
        BTreeMap::from([
            (
                "items",
                json!([{"id": 1, "updated": "2026-01-02T09:00:00Z"}]),
            ),
            (
                "lines_1",
                json!([
                    {"id": 10, "updated": "2026-01-01T09:00:00Z"},
                    {"id": 11, "updated": "2026-01-02T09:00:00Z"},
                    {"id": 12, "updated": "2026-01-03T09:00:00Z"},
                ]),
            ),
        ]),
        BTreeMap::new(),
    )
    .await;
    let spec = source(&base, vec![stream("items", "since", "merge"), lines(false)]);
    let (_temp, path) = database();

    // Jan 1 excludes the parent, so none of its children are requested then.
    sync(&spec, &path, Some((1, 1))).await.unwrap();
    assert!(log.lock().unwrap().iter().all(|r| r.0 == "items"));
    sync(&spec, &path, Some((2, 2))).await.unwrap();
    assert_eq!(ids(&path, "items"), [1]);
    // The Jan 2 window applies only to the parent: every child row is kept.
    assert_eq!(ids(&path, "lines"), [10, 11, 12]);
    let child_queries: Vec<String> = log
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.0 == "lines_1")
        .map(|r| r.1.clone())
        .collect();
    assert_eq!(
        child_queries,
        [""],
        "children are requested without a window"
    );
}

#[tokio::test]
async fn an_independently_incremental_child_is_refused_before_any_request() {
    let (base, log) = serve(BTreeMap::new(), BTreeMap::new()).await;
    let spec = source(&base, vec![stream("items", "since", "merge"), lines(true)]);
    let (_temp, path) = database();
    let err = sync(&spec, &path, Some((1, 2))).await.unwrap_err();
    assert!(
        matches!(err, RestError::Invalid(reason) if reason.contains("child stream with its own incremental cursor")),
        "{err:?}"
    );
    let preflight = RestSourceExecutor::validate_backfill_spec(&spec).unwrap_err();
    assert_eq!(preflight.to_string(), err.to_string());
    assert!(log.lock().unwrap().is_empty());
    assert!(!path.exists(), "refused before the database is opened");
    // A regular sync of the same source is unaffected.
    sync(&spec, &path, None).await.unwrap();
    assert_eq!(log.lock().unwrap().len(), 1);
}
