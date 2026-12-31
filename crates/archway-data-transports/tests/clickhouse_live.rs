#![forbid(unsafe_code)]
use archway_data_destinations::{
    ClickHouseConfig, ClickHouseDestination, DestinationBackend, DestinationError,
    DestinationPublishRequest, TransportErrorCode, WriteMode,
};
use archway_data_transports::LiveClickHouseTransport;
use axum::{
    Router,
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::post,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Warehouse {
    journal: BTreeMap<String, String>,
    statements: Vec<String>,
    uploads: Vec<Vec<u8>>,
    failure: Option<StatusCode>,
}

type Shared = Arc<Mutex<Warehouse>>;

async fn query(
    State(state): State<Shared>,
    Query(params): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, String) {
    let mut state = state.lock().unwrap();
    assert!(
        headers
            .get("authorization")
            .is_some_and(|h| h == &format!("Basic {}", STANDARD.encode("writer:synthetic")))
    );
    assert_eq!(params["database"], "data");
    assert_eq!(params["wait_end_of_query"], "1");
    let sql = &params["query"];
    assert!(!sql.contains("synthetic"));
    state.statements.push(sql.clone());
    if let Some(status) = state.failure {
        return (status, "synthetic: private row".into());
    }
    if sql.starts_with("SELECT ") {
        let id = sql.split('\'').nth(1).unwrap();
        return (
            StatusCode::OK,
            state.journal.get(id).cloned().unwrap_or_default(),
        );
    }
    if sql.ends_with("FORMAT Parquet") {
        state.uploads.push(body.to_vec());
    } else if sql.starts_with("INSERT INTO") {
        assert!(sql.contains("_archway_publish_journal"));
        let mut parts = sql.split('\'').skip(1).step_by(2);
        let id = parts.next().unwrap();
        assert_eq!(parts.next(), Some("shop"));
        let table = parts.next().unwrap();
        let digest = parts.next().unwrap();
        state
            .journal
            .insert(id.into(), format!("{table}\t{digest}\n"));
    }
    (StatusCode::OK, String::new())
}

async fn setup() -> (Shared, ClickHouseDestination) {
    let state = Shared::default();
    let router = Router::new()
        .route("/", post(query))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let backend = ClickHouseDestination::new(
        ClickHouseConfig {
            endpoint_url,
            database: "data".into(),
            username_env: Some("CH_USER".into()),
            password_env: "CH_PASSWORD".into(),
            compression: Some("zstd".into()),
            table_engine: None,
        },
        &BTreeMap::from([
            ("CH_USER".into(), "writer".into()),
            ("CH_PASSWORD".into(), "synthetic".into()),
        ]),
        Some(Box::new(LiveClickHouseTransport::new().unwrap())),
    )
    .unwrap();
    (state, backend)
}

fn source() -> (tempfile::TempDir, DestinationPublishRequest) {
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let path = root.join("source.duckdb");
    duckdb::Connection::open(&path).unwrap().execute_batch(
        "CREATE TABLE events(id BIGINT NOT NULL, amount DECIMAL(12,2), active BOOLEAN, happened TIMESTAMP, big HUGEINT);
         INSERT INTO events VALUES (2,99.00,true,NULL,'170141183460469231731687303715884105727'), (3,NULL,NULL,NULL,NULL)"
    ).unwrap();
    (
        dir,
        DestinationPublishRequest::new("shop", path).with_publish_id("initial"),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streams_real_parquet_and_exchanges_only_once() {
    let (state, mut backend) = setup().await;
    let (_dir, req) = source();
    let path = req.source_duckdb.with_file_name("out.parquet");
    let receipt = backend.publish(&req).unwrap();
    assert_eq!(receipt.rows_exported, 2);
    assert!(backend.publish(&req).unwrap().replayed);
    let append = req
        .with_publish_id("append")
        .with_write_mode(WriteMode::Append);
    backend.publish(&append).unwrap();
    assert!(backend.publish(&append).unwrap().replayed);
    let state = state.lock().unwrap();
    assert_eq!(state.uploads.len(), 2);
    assert_eq!(state.journal.len(), 2);
    let ddl = state
        .statements
        .iter()
        .find(|s| s.contains("`id` Int64"))
        .unwrap();
    assert!(
        ddl.contains("`amount` Nullable(Decimal(12,2))")
            && ddl.contains("Nullable(Bool)")
            && ddl.contains("Nullable(DateTime64(6, 'UTC'))")
    );
    assert!(
        state
            .statements
            .iter()
            .any(|s| s.starts_with("INSERT INTO `data`.`events__stage_"))
    );
    assert!(
        state
            .statements
            .iter()
            .any(|s| s == "INSERT INTO `data`.`events` FORMAT Parquet")
    );
    assert_eq!(
        state
            .statements
            .iter()
            .filter(|s| s.starts_with("EXCHANGE TABLES"))
            .count(),
        1
    );
    assert!(
        state
            .statements
            .iter()
            .any(|s| s.starts_with("DROP TABLE `data`.`events__stage_"))
    );
    for bytes in &state.uploads {
        std::fs::write(&path, bytes).unwrap();
        let conn = duckdb::Connection::open_in_memory().unwrap();
        let row: (i64, i64, String) = conn
            .query_row(
                "SELECT count(*), sum(id)::BIGINT, max(big)::VARCHAR FROM read_parquet(?)",
                [path.to_str().unwrap()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(row, (2, 5, i128::MAX.to_string()));
        let codec: String = conn
            .query_row(
                "SELECT compression FROM parquet_metadata(?) LIMIT 1",
                [path.to_str().unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(codec, "ZSTD");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_http_errors_and_never_exposes_response() {
    let (state, mut backend) = setup().await;
    let (_dir, req) = source();
    for (status, code) in [
        (401, TransportErrorCode::AuthFailed),
        (403, TransportErrorCode::PermissionDenied),
        (500, TransportErrorCode::TransportFailed),
        (302, TransportErrorCode::TransportFailed),
    ] {
        state.lock().unwrap().failure = Some(StatusCode::from_u16(status).unwrap());
        let err = backend.publish(&req).unwrap_err();
        assert!(!format!("{err:?} {err}").contains("synthetic"));
        assert!(matches!(err, DestinationError::Transport(e) if e.code == code));
    }
    assert!(state.lock().unwrap().uploads.is_empty());
}
