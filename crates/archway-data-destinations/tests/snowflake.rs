#![forbid(unsafe_code)]
mod common;

use archway_data_destinations::{
    DestinationBackend, DestinationCapability, DestinationError, DestinationPublishRequest,
    InMemorySnowflakeTransport, SnowflakeConfig, SnowflakeDestination, TransportErrorCode,
    WriteMode, snowflake::snowflake_type,
};
use std::collections::BTreeMap;

fn config() -> SnowflakeConfig {
    serde_json::from_value(serde_json::json!({
        "account":"org-account","warehouse":"WH","database":"DATA","schema":"STAGE",
        "user_env":"SF_USER","oauth_token_env":"SF_BEARER"
    }))
    .unwrap()
}

fn environment() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("SF_USER".into(), "publisher".into()),
        ("SF_BEARER".into(), "synthetic".into()),
    ])
}

#[test]
fn type_mapping_and_preflight() {
    for (input, expected) in [
        ("BIGINT", "NUMBER(38,0)"),
        ("DECIMAL(38,18)", "NUMBER(38,18)"),
        ("DOUBLE", "FLOAT"),
        ("BOOLEAN", "BOOLEAN"),
        ("DATE", "DATE"),
        ("TIMESTAMP", "TIMESTAMP_NTZ"),
        ("TIMESTAMP WITH TIME ZONE", "TIMESTAMP_TZ"),
        ("JSON", "VARCHAR"),
        ("VARCHAR", "VARCHAR"),
    ] {
        assert_eq!(snowflake_type(input).unwrap(), expected);
    }
    assert!(snowflake_type("DECIMAL(1,9)").is_err());
    let mut dest = SnowflakeDestination::new(config(), &environment(), None).unwrap();
    assert_eq!(dest.capability(), DestinationCapability::PreflightOnly);
    dest.preflight().unwrap();
    assert!(matches!(
        dest.publish(&DestinationPublishRequest::new("c", "missing")),
        Err(DestinationError::TransportUnavailable(_))
    ));
    let mut bad = config();
    bad.account = "account.example.invalid".into();
    assert!(bad.validate().is_err());
    bad = config();
    bad.schema = "schema;".into();
    assert!(bad.validate().is_err());
    bad = config();
    bad.endpoint_override = Some("http://host.invalid".into());
    assert!(bad.validate().is_err());
    bad = config();
    bad.oauth_token_env = None;
    assert!(bad.validate().is_err());
    let mut env = environment();
    env.remove("SF_BEARER");
    assert!(matches!(
        SnowflakeDestination::new(config(), &env, None)
            .unwrap()
            .preflight(),
        Err(DestinationError::MissingEnv(_))
    ));
}

#[test]
fn staged_batches_are_replaced_or_appended_once() {
    let scratch = common::scratch();
    let source = scratch.root.join("data.duckdb");
    duckdb::Connection::open(&source)
        .unwrap()
        .execute_batch(
            "CREATE TABLE events AS SELECT i AS id FROM range(501) t(i);
             CREATE TABLE empty_table (amount DECIMAL(12,2))",
        )
        .unwrap();
    let transport = InMemorySnowflakeTransport::new();
    let mut dest =
        SnowflakeDestination::new(config(), &environment(), Some(Box::new(transport.clone())))
            .unwrap();
    let req = DestinationPublishRequest::new("store", &source).with_publish_id("initial");
    let receipt = dest.publish(&req).unwrap();
    assert_eq!(receipt.rows_exported, 501);
    assert!(!receipt.replayed);
    assert_eq!(transport.batches(), 2);
    assert_eq!(
        transport.tables().values().copied().collect::<Vec<_>>(),
        [0, 501]
    );
    assert!(dest.publish(&req).unwrap().replayed);
    assert_eq!(transport.batches(), 2);
    let append = req.clone().with_write_mode(WriteMode::Append);
    assert!(matches!(
        dest.publish(&append),
        Err(DestinationError::InvalidConfig(_))
    ));
    let append = append.with_publish_id("append");
    transport.fail_next_insert(TransportErrorCode::PermissionDenied);
    assert!(matches!(
        dest.publish(&append),
        Err(DestinationError::Transport(_))
    ));
    assert_eq!(transport.tables().values().sum::<u64>(), 501);
    assert!(!dest.publish(&append).unwrap().replayed);
    assert!(dest.publish(&append).unwrap().replayed);
    assert_eq!(transport.tables().values().sum::<u64>(), 1002);
    dest.publish(&req.clone().with_publish_id("replace"))
        .unwrap();
    assert_eq!(transport.tables().values().sum::<u64>(), 501);
    duckdb::Connection::open(&source)
        .unwrap()
        .execute_batch("UPDATE events SET id = 501 WHERE id = 0")
        .unwrap();
    assert!(matches!(
        dest.publish(&req),
        Err(DestinationError::InvalidConfig(_))
    ));
    assert_eq!(transport.batches(), 6);
}
