#![forbid(unsafe_code)]
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use archway_data_destinations::{
    CompatViewsPlan, DestinationBackend, DestinationError, DestinationPublishRequest,
    SnowflakeConfig, SnowflakeDestination, TransportErrorCode, WriteMode,
};
use archway_data_transports::LiveSnowflakeTransport;
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use ring::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use rsa::{
    PrivateKey, PublicKey,
    pkcs1::EncodeRsaPublicKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

struct Mock {
    key: Option<PublicKey>,
    journal: BTreeMap<String, String>,
    batches: usize,
    polls: Vec<Instant>,
    swaps: usize,
    appends: usize,
    checked_ddl: bool,
    failure: Option<StatusCode>,
    lose_ack: bool,
    drops: usize,
}
type Shared = Arc<Mutex<Mock>>;

fn authorize(state: &Mock, headers: &HeaderMap) {
    let kind = headers["x-snowflake-authorization-token-type"]
        .to_str()
        .unwrap();
    let token = headers["authorization"]
        .to_str()
        .unwrap()
        .strip_prefix("Bearer ")
        .unwrap();
    let Some(key) = &state.key else {
        assert_eq!(kind, "OAUTH");
        assert!(token == "synthetic");
        return;
    };
    assert_eq!(kind, "KEYPAIR_JWT");
    let (input, signature) = token.rsplit_once('.').unwrap();
    let public = key.to_pkcs1_der().unwrap();
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, public.as_bytes())
        .verify(
            input.as_bytes(),
            &URL_SAFE_NO_PAD.decode(signature).unwrap(),
        )
        .unwrap();
    let (header, claims) = input.split_once('.').unwrap();
    let parse =
        |s: &str| serde_json::from_slice::<Value>(&URL_SAFE_NO_PAD.decode(s).unwrap()).unwrap();
    assert_eq!(parse(header)["alg"], "RS256");
    let claims = parse(claims);
    let digest = STANDARD.encode(Sha256::digest(key.to_public_key_der().unwrap().as_bytes()));
    assert_eq!(claims["iss"], format!("ORG-ACCOUNT.WRITER.SHA256:{digest}"));
    assert_eq!(claims["sub"], "ORG-ACCOUNT.WRITER");
    let iat = claims["iat"].as_i64().unwrap();
    assert!((chrono::Utc::now().timestamp() - iat).abs() < 60);
    assert!((1..=3600).contains(&(claims["exp"].as_i64().unwrap() - iat)));
}

async fn submit(
    State(state): State<Shared>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let mut state = state.lock().unwrap();
    authorize(&state, &headers);
    if let Some(status) = state.failure {
        return (
            status,
            Json(json!({"message":"synthetic","statementHandle":"wait"})),
        );
    }
    assert_eq!(body["warehouse"], "WH");
    assert_eq!(body["role"], "LOADER");
    let sql = body["statement"].as_str().unwrap();
    assert!(!sql.contains("customer"));
    let mut data = json!([]);
    if sql.starts_with("SELECT REQUEST_FINGERPRINT") {
        let id = sql.split('\'').nth(1).unwrap();
        if let Some(fingerprint) = state.journal.get(id) {
            data = json!([[fingerprint]]);
        }
    } else if sql.starts_with("CREATE OR REPLACE TRANSIENT") {
        assert!(sql.contains(r#""id" NUMBER(38,0) NOT NULL"#));
        assert!(sql.contains(r#""label" VARCHAR"#));
        state.checked_ddl = true;
    } else if sql.starts_with("INSERT INTO") {
        assert!(sql.contains("VALUES (?,?)"));
        assert_eq!(body["bindings"]["1"]["value"], "1");
        assert_eq!(body["bindings"]["2"]["value"], "customer's data");
        state.batches += 1;
        return (
            StatusCode::ACCEPTED,
            Json(json!({"statementHandle":"wait"})),
        );
    } else if sql.starts_with("DROP TABLE") {
        state.drops += 1;
    } else if sql.ends_with("COMMIT") {
        assert_eq!(
            body["parameters"]["MULTI_STATEMENT_COUNT"],
            sql.split(';').count().to_string()
        );
        assert!(sql.contains("BEGIN TRANSACTION; SELECT REQUEST_FINGERPRINT"));
        if sql.contains("SWAP WITH") {
            state.swaps += 1;
        } else {
            assert!(sql.contains("INSERT INTO \"DB\".\"RAW\".\"events\""));
            assert!(sql.contains("WHERE NOT EXISTS"));
            state.appends += 1;
        }
        let record = sql
            .split("; ")
            .find(|s| s.starts_with("INSERT INTO") && s.contains("_ARCHWAY_PUBLISH_JOURNAL SELECT"))
            .unwrap();
        let fields = record.split('\'').collect::<Vec<_>>();
        assert_eq!(fields[5].len(), 64);
        assert!(
            state
                .journal
                .insert(fields[1].into(), fields[5].into())
                .is_none()
        );
        if std::mem::take(&mut state.lose_ack) {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"message":"synthetic"})),
            );
        }
        let handles: Vec<String> = sql
            .split(';')
            .enumerate()
            .map(|(n, _)| format!("stmt-{n}"))
            .collect();
        return (
            StatusCode::OK,
            Json(json!({"statementHandles":handles,"sqlState":"00000"})),
        );
    }
    (
        StatusCode::OK,
        Json(json!({"data":data,"sqlState":"00000"})),
    )
}

async fn poll(State(state): State<Shared>, headers: HeaderMap) -> (StatusCode, Json<Value>) {
    let mut state = state.lock().unwrap();
    authorize(&state, &headers);
    state.polls.push(Instant::now());
    if state.polls.len() == 1 {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({"statementHandle":"wait"})),
        );
    }
    (StatusCode::OK, Json(json!({"data":[["1"]]})))
}

async fn publish(key: Option<PrivateKey>) {
    let state = Arc::new(Mutex::new(Mock {
        key: key.as_ref().map(PrivateKey::to_public_key),
        journal: BTreeMap::new(),
        batches: 0,
        polls: Vec::new(),
        swaps: 0,
        appends: 0,
        checked_ddl: false,
        failure: None,
        lose_ack: false,
        drops: 0,
    }));
    let router = Router::new()
        .route("/api/v2/statements", post(submit))
        .route("/api/v2/statements/wait", get(poll))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap();
    let path = root.join("src.duckdb");
    duckdb::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE events(id BIGINT NOT NULL, label VARCHAR);
             INSERT INTO events VALUES (1, 'customer''s data')",
        )
        .unwrap();
    let config = SnowflakeConfig {
        account: "org-account".into(),
        warehouse: "WH".into(),
        database: "DB".into(),
        schema: "RAW".into(),
        role: Some("LOADER".into()),
        user_env: "SF_USER".into(),
        private_key_pem_env: key.as_ref().map(|_| "KEY".into()),
        oauth_token_env: key.is_none().then(|| "OAUTH".into()),
        endpoint_override: Some(endpoint),
    };
    let mut env = BTreeMap::from([
        ("SF_USER".into(), "writer".into()),
        ("OAUTH".into(), "synthetic".into()),
    ]);
    if let Some(key) = key {
        let pem = key.to_pkcs8_pem(Default::default()).unwrap();
        env.insert("KEY".into(), pem.to_string());
    }
    let mut dest = SnowflakeDestination::new(
        config.clone(),
        &env,
        Some(Box::new(
            LiveSnowflakeTransport::new()
                .unwrap()
                .with_poll_timeout(Duration::from_secs(3)),
        )),
    )
    .unwrap();
    let request = DestinationPublishRequest::new("shop", path).with_publish_id("first");
    for req in [
        &request,
        &request
            .clone()
            .with_publish_id("next")
            .with_write_mode(WriteMode::Append),
    ] {
        let receipt = dest.publish(req).unwrap();
        assert!(!receipt.replayed);
        let text = serde_json::to_string(&receipt).unwrap();
        assert!(
            !text.contains("writer")
                && !text.contains("synthetic")
                && !text.contains("customer")
                && !text.contains("PRIVATE KEY")
        );
        assert!(dest.publish(req).unwrap().replayed);
    }
    {
        let state = state.lock().unwrap();
        assert_eq!(
            (state.swaps, state.appends, state.batches, state.polls.len()),
            (1, 1, 2, 3)
        );
        assert!(state.polls[1] - state.polls[0] >= Duration::from_millis(200));
        assert!(state.checked_ddl);
    }
    let uncertain = request
        .clone()
        .with_publish_id("lost_ack")
        .with_write_mode(WriteMode::Append);
    state.lock().unwrap().lose_ack = true;
    assert!(matches!(
        dest.publish(&uncertain),
        Err(DestinationError::CommitUncertain { .. })
    ));
    assert!(dest.publish(&uncertain).unwrap().replayed);
    assert_eq!(state.lock().unwrap().appends, 2);
    let replace = request.clone().with_publish_id("swap_ack");
    let drops = state.lock().unwrap().drops;
    state.lock().unwrap().lose_ack = true;
    assert!(matches!(
        dest.publish(&replace),
        Err(DestinationError::CommitUncertain { .. })
    ));
    assert_eq!(state.lock().unwrap().drops, drops);
    assert!(dest.publish(&replace).unwrap().replayed);
    for (status, code) in [
        (StatusCode::UNAUTHORIZED, TransportErrorCode::AuthFailed),
        (StatusCode::FORBIDDEN, TransportErrorCode::PermissionDenied),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            TransportErrorCode::TransportFailed,
        ),
    ] {
        state.lock().unwrap().failure = Some(status);
        let error = dest.publish(&request).unwrap_err();
        assert!(!format!("{error:?}").contains("synthetic"));
        assert!(matches!(error,DestinationError::Transport(failure) if failure.code == code));
    }
    state.lock().unwrap().failure = Some(StatusCode::ACCEPTED);
    let polls = state.lock().unwrap().polls.len();
    let mut bounded = SnowflakeDestination::new(
        config,
        &env,
        Some(Box::new(
            LiveSnowflakeTransport::new()
                .unwrap()
                .with_poll_timeout(Duration::from_millis(25)),
        )),
    )
    .unwrap();
    assert!(
        matches!(bounded.publish(&request), Err(DestinationError::Transport(failure)) if failure.code == TransportErrorCode::Timeout)
    );
    assert_eq!(state.lock().unwrap().polls.len(), polls);
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oauth_and_async_statements() {
    publish(None).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_jwt_and_async_statements() {
    publish(Some(
        PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap(),
    ))
    .await;
}

/// Answers lookups, stage loads and commits. `handle_sql` statements are accepted with a
/// statement handle whose poll answers `poll`; compatibility view statements fail.
struct Accepting {
    handle_sql: &'static str,
    poll: StatusCode,
    initial: Option<StatusCode>,
    drops: usize,
    polls: usize,
}
type SharedAccepting = Arc<Mutex<Accepting>>;

async fn accepting_submit(
    State(state): State<SharedAccepting>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let mut state = state.lock().unwrap();
    if let Some(status) = state.initial {
        return (status, Json(json!({"message":"synthetic"})));
    }
    let sql = body["statement"].as_str().unwrap();
    if sql.starts_with("DROP TABLE") {
        state.drops += 1;
    }
    if sql.starts_with(state.handle_sql) {
        return (
            StatusCode::ACCEPTED,
            Json(json!({"statementHandle":"accepted-1"})),
        );
    }
    if sql.starts_with("CREATE SCHEMA") {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"message":"synthetic"})),
        );
    }
    if sql.ends_with("COMMIT") {
        return (
            StatusCode::OK,
            Json(json!({"statementHandles":["stmt-0"],"sqlState":"00000"})),
        );
    }
    (StatusCode::OK, Json(json!({"data":[],"sqlState":"00000"})))
}

async fn accepting_poll(State(state): State<SharedAccepting>) -> (StatusCode, Json<Value>) {
    let mut state = state.lock().unwrap();
    state.polls += 1;
    (state.poll, Json(json!({"message":"synthetic"})))
}

async fn accepting_destination(
    handle_sql: &'static str,
    poll: StatusCode,
) -> (
    SharedAccepting,
    SnowflakeDestination,
    DestinationPublishRequest,
    tempfile::TempDir,
    tokio::task::JoinHandle<()>,
) {
    let state = Arc::new(Mutex::new(Accepting {
        handle_sql,
        poll,
        initial: None,
        drops: 0,
        polls: 0,
    }));
    let router = Router::new()
        .route("/api/v2/statements", post(accepting_submit))
        .route("/api/v2/statements/accepted-1", get(accepting_poll))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let temp = tempfile::tempdir().unwrap();
    let path = std::fs::canonicalize(temp.path())
        .unwrap()
        .join("src.duckdb");
    duckdb::Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE events(id BIGINT NOT NULL); INSERT INTO events VALUES (1)")
        .unwrap();
    let config = SnowflakeConfig {
        account: "org-account".into(),
        warehouse: "WH".into(),
        database: "DB".into(),
        schema: "RAW".into(),
        role: None,
        user_env: "SF_USER".into(),
        private_key_pem_env: None,
        oauth_token_env: Some("OAUTH".into()),
        endpoint_override: Some(endpoint),
    };
    let env = BTreeMap::from([
        ("SF_USER".into(), "writer".into()),
        ("OAUTH".into(), "synthetic".into()),
    ]);
    let dest = SnowflakeDestination::new(
        config,
        &env,
        Some(Box::new(
            LiveSnowflakeTransport::new()
                .unwrap()
                .with_poll_timeout(Duration::from_secs(5)),
        )),
    )
    .unwrap();
    let request = DestinationPublishRequest::new("shop", path).with_publish_id("accepted");
    (state, dest, request, temp, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submission_rejection_is_pre_execution_but_poll_rejection_is_uncertain() {
    for (status, rejected) in [
        (StatusCode::UNAUTHORIZED, TransportErrorCode::AuthFailed),
        (StatusCode::FORBIDDEN, TransportErrorCode::PermissionDenied),
    ] {
        let (state, mut dest, request, _temp, task) =
            accepting_destination("SELECT REQUEST_FINGERPRINT", status).await;
        let error = dest.publish(&request).unwrap_err();
        assert!(
            matches!(&error, DestinationError::Transport(f) if f.code == TransportErrorCode::CommitUncertain),
            "a {status} poll of an accepted statement cannot prove it never ran: {error:?}"
        );
        assert_eq!(state.lock().unwrap().polls, 1);
        state.lock().unwrap().initial = Some(status);
        let error = dest.publish(&request).unwrap_err();
        assert!(
            matches!(&error, DestinationError::Transport(f) if f.code == rejected),
            "a {status} submission is refused before execution: {error:?}"
        );
        assert_eq!(state.lock().unwrap().polls, 1);
        task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stage_drop_rejected_while_polling_never_promises_previous_data() {
    for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
        let (state, mut dest, request, _temp, task) =
            accepting_destination("DROP TABLE", status).await;
        let request = request.with_compat_views(Some(CompatViewsPlan {
            view_schema: "SHOP_FIVETRAN".into(),
            schema_statement: "CREATE SCHEMA IF NOT EXISTS DB.SHOP_FIVETRAN".into(),
            drop_statements: Vec::new(),
            create_statements: vec![
                "CREATE OR REPLACE VIEW DB.SHOP_FIVETRAN.EVENTS AS SELECT * FROM DB.RAW.EVENTS"
                    .into(),
            ],
            view_count: 1,
        }));
        assert!(matches!(
            dest.publish(&request),
            Err(DestinationError::Transport(f)) if f.code == TransportErrorCode::TransportFailed
        ));
        let (drops, polls) = {
            let state = state.lock().unwrap();
            (state.drops, state.polls)
        };
        assert_eq!((drops, polls), (1, 1));
        let v = dest.post_publish_verification().unwrap();
        assert!(
            v.recovery_steps.iter().any(|s| s.starts_with(
                "DROP TABLE cleanup of the stages for events had an uncertain outcome"
            )),
            "{status}: {:?}",
            v.recovery_steps
        );
        assert!(
            !v.recovery_steps
                .iter()
                .any(|s| s.contains("stages are retained")
                    || s.contains("swap the retained stages back")
                    || s.contains("retained stage holds the previous data")),
            "{status}: no step promises a stage that Snowflake may have dropped: {:?}",
            v.recovery_steps
        );
        task.abort();
    }
}
