#![forbid(unsafe_code)]
mod common;
use archway_data_destinations::{
    ClickHouseConfig, ClickHouseDestination, ClickHouseTransport, DestinationBackend,
    DestinationCapability, DestinationError, DestinationPublishRequest,
    InMemoryClickHouseTransport, SourceColumn, TransportError, TransportErrorCode, WriteMode,
    clickhouse::{ClickHouseJournal, ClickHouseOp, ClickHouseSession, clickhouse_type},
};
use std::collections::BTreeMap;

fn config() -> ClickHouseConfig {
    serde_json::from_value(serde_json::json!({
        "database":"sales", "password_env":"CH_PASS", "endpoint_url":"https://warehouse.invalid"
    }))
    .unwrap()
}

fn environment() -> BTreeMap<String, String> {
    BTreeMap::from([("CH_PASS".into(), "synthetic".into())])
}

#[test]
fn validates_endpoints_ddl_and_no_transport() {
    for url in [
        "http://warehouse.invalid",
        "https://user@warehouse.invalid",
        "https://warehouse.invalid/?x=y",
        "file:///tmp",
    ] {
        let mut cfg = config();
        cfg.endpoint_url = url.into();
        assert!(cfg.validate().is_err());
    }
    let mut cfg = config();
    cfg.table_engine = Some("MergeTree(); SELECT 1".into());
    assert!(cfg.validate().is_err());
    let mut backend = ClickHouseDestination::new(config(), &environment(), None).unwrap();
    backend.preflight().unwrap();
    assert_eq!(backend.capability(), DestinationCapability::PreflightOnly);
    assert!(matches!(
        backend.publish(&DestinationPublishRequest::new("store", "missing")),
        Err(DestinationError::TransportUnavailable(_))
    ));
    for (source, expected) in [
        ("HUGEINT", "Int128"),
        ("BIGINT", "Int64"),
        ("DOUBLE", "Float64"),
        ("DECIMAL(38, 7)", "Decimal(38,7)"),
        ("TIMESTAMP", "DateTime64(6, 'UTC')"),
        ("TIMESTAMP WITH TIME ZONE", "DateTime64(6, 'UTC')"),
        ("BOOLEAN", "Bool"),
        ("DATE", "Date32"),
        ("VARCHAR", "String"),
        ("JSON", "String"),
    ] {
        let mut column = SourceColumn {
            name: "value".into(),
            duckdb_type: source.into(),
            nullable: false,
        };
        assert_eq!(clickhouse_type(&column).unwrap(), expected);
        column.nullable = true;
        assert_eq!(
            clickhouse_type(&column).unwrap(),
            format!("Nullable({expected})")
        );
    }
}

#[test]
fn pinned_replace_and_append_replay_are_fingerprinted() {
    let tmp = common::scratch();
    let db = tmp.root.join("test.duckdb");
    common::shop_db(&db);
    let memory = InMemoryClickHouseTransport::new();
    let mut dest =
        ClickHouseDestination::new(config(), &environment(), Some(Box::new(memory.clone())))
            .unwrap();
    let req = DestinationPublishRequest::new("shop", &db).with_publish_id("initial");
    memory.fail_next_insert(TransportError::from_driver("synthetic"));
    let err = dest.publish(&req).unwrap_err();
    assert!(!format!("{err:?}").contains("synthetic"));
    let receipt = dest.publish(&req).unwrap();
    assert_eq!(receipt.rows_exported, 10);
    assert_eq!(memory.inserts(), 2);
    let replay = dest.publish(&req).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.bytes_written, 0);
    assert_eq!(memory.inserts(), 2);
    let append = req.clone().with_write_mode(WriteMode::Append);
    assert!(dest.publish(&append).is_err());
    let append = append.with_publish_id("append").with_tables(["orders"]);
    dest.publish(&append).unwrap();
    assert!(dest.publish(&append).unwrap().replayed);
    assert_eq!(memory.row_count("sales", "orders"), Some(8));
    let next = req
        .clone()
        .with_publish_id("next")
        .with_after_snapshot_hook(|path| common::exec(path, "DELETE FROM orders"));
    dest.publish(&next).unwrap();
    assert_eq!(memory.row_count("sales", "orders"), Some(4));
    assert!(dest.publish(&req).is_err());
}

#[test]
fn refused_append_releases_the_reservation_for_retry() {
    let tmp = common::scratch();
    let db = tmp.root.join("test.duckdb");
    common::shop_db(&db);
    let memory = InMemoryClickHouseTransport::new();
    let mut backend =
        ClickHouseDestination::new(config(), &environment(), Some(Box::new(memory.clone())))
            .unwrap();
    let req = DestinationPublishRequest::new("shop", &db)
        .with_write_mode(WriteMode::Append)
        .with_tables(["orders"]);
    for code in [
        TransportErrorCode::AuthFailed,
        TransportErrorCode::PermissionDenied,
    ] {
        memory.fail_next_insert(TransportError::new(code));
        assert!(matches!(
            backend.publish(&req),
            Err(DestinationError::Transport(failure))
                if failure.operation == "insert" && failure.code == code
        ));
    }
    assert_eq!(memory.inserts(), 0);
    backend.publish(&req).unwrap();
    assert_eq!(memory.inserts(), 1);
    assert_eq!(memory.row_count("sales", "orders"), Some(4));
}

struct Interrupted(InMemoryClickHouseTransport);
impl ClickHouseTransport for Interrupted {
    fn execute(
        &mut self,
        session: &ClickHouseSession<'_>,
        op: ClickHouseOp<'_>,
    ) -> Result<ClickHouseJournal, TransportError> {
        if matches!(op, ClickHouseOp::Record { .. }) {
            return Err(TransportError::new(TransportErrorCode::ConnectionFailed));
        }
        self.0.execute(session, op)
    }
}

#[test]
fn missing_journal_ack_never_causes_another_append() {
    assert_append_fenced(|memory| Box::new(Interrupted(memory)));
}

struct LostInsertAck(InMemoryClickHouseTransport);

impl ClickHouseTransport for LostInsertAck {
    fn execute(
        &mut self,
        session: &ClickHouseSession<'_>,
        op: ClickHouseOp<'_>,
    ) -> Result<ClickHouseJournal, TransportError> {
        let insert = matches!(op, ClickHouseOp::Insert { .. });
        let result = self.0.execute(session, op)?;
        if insert {
            return Err(TransportError::new(TransportErrorCode::Timeout));
        }
        Ok(result)
    }
}

#[test]
fn lost_insert_ack_never_causes_another_append() {
    assert_append_fenced(|memory| Box::new(LostInsertAck(memory)));
}

fn assert_append_fenced(
    interrupt: impl FnOnce(InMemoryClickHouseTransport) -> Box<dyn ClickHouseTransport>,
) {
    let tmp = common::scratch();
    let db = tmp.root.join("test.duckdb");
    common::shop_db(&db);
    let memory = InMemoryClickHouseTransport::new();
    let mut backend =
        ClickHouseDestination::new(config(), &environment(), Some(interrupt(memory.clone())))
            .unwrap();
    let req = DestinationPublishRequest::new("shop", &db)
        .with_publish_id("append")
        .with_write_mode(WriteMode::Append)
        .with_tables(["orders"]);
    assert_eq!(
        backend.publish(&req).unwrap_err(),
        DestinationError::CommitUncertain {
            publish_id: "append".into(),
        }
    );
    assert!(matches!(
        backend.publish(&req),
        Err(DestinationError::Transport(failure))
            if failure.operation == "reserve_stage"
                && failure.code == TransportErrorCode::ConstraintViolation
    ));
    assert_eq!(memory.inserts(), 1);
    assert_eq!(memory.row_count("sales", "orders"), Some(4));
}

struct LostLookup {
    inner: InMemoryClickHouseTransport,
    reads: usize,
}

impl ClickHouseTransport for LostLookup {
    fn execute(
        &mut self,
        session: &ClickHouseSession<'_>,
        op: ClickHouseOp<'_>,
    ) -> Result<ClickHouseJournal, TransportError> {
        if matches!(op, ClickHouseOp::Lookup) {
            self.reads += 1;
            if self.reads == 2 {
                return Err(TransportError::new(TransportErrorCode::Timeout));
            }
        }
        self.inner.execute(session, op)
    }
}

#[test]
fn failed_journal_recheck_releases_its_stage() {
    let tmp = common::scratch();
    let db = tmp.root.join("test.duckdb");
    common::shop_db(&db);
    let memory = InMemoryClickHouseTransport::new();
    let transport = LostLookup {
        inner: memory.clone(),
        reads: 0,
    };
    let mut backend =
        ClickHouseDestination::new(config(), &environment(), Some(Box::new(transport))).unwrap();
    let req = DestinationPublishRequest::new("shop", &db)
        .with_write_mode(WriteMode::Append)
        .with_tables(["orders"]);
    assert!(backend.publish(&req).is_err());
    assert_eq!(memory.inserts(), 0);
    backend.publish(&req).unwrap();
    assert_eq!(memory.inserts(), 1);
}
