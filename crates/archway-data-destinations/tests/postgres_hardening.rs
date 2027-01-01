//! Postgres replay fingerprinting and strict DSN validation (synthetic fixtures only).

mod common;

use std::collections::{BTreeMap, BTreeSet};

use archway_data_destinations::postgres::{JOURNAL_TABLE, JournalEntry};
use archway_data_destinations::{
    DestinationBackend, DestinationError, DestinationPublishReceipt, DestinationPublishRequest,
    DestinationRouter, InMemoryPostgresTransport, PostgresDestination, PostgresStatement,
    PostgresTransport, PostgresTransportError, WriteMode,
};
use archway_data_manifest::DestinationSpec;
use common::{scratch, shop_db};

const PG_ENV: &str = "HARDENING_PG_DSN";
const PG_PASSWORD: &str = "Synthetic-Hardening-Pw-7q2m";
const SCHEMA: &str = "analytics_shop";

fn pg_dsn() -> String {
    format!("postgresql://loader:{PG_PASSWORD}@db.example.invalid:5432/analytics?sslmode=require")
}

fn pg_spec() -> DestinationSpec {
    DestinationSpec::Postgres {
        dsn_env: PG_ENV.into(),
        schema_prefix: "analytics".into(),
    }
}

fn env(dsn: &str) -> BTreeMap<String, String> {
    BTreeMap::from([(PG_ENV.to_string(), dsn.to_string())])
}

fn dest_with(transport: Box<dyn PostgresTransport>) -> PostgresDestination {
    PostgresDestination::from_spec(&pg_spec(), &env(&pg_dsn()), Some(transport)).unwrap()
}

fn row_count(pg: &InMemoryPostgresTransport, table: &str) -> Option<u64> {
    pg.committed_tables()
        .get(&(SCHEMA.to_string(), table.to_string()))
        .map(|t| t.row_count())
}

/// Run `f` and assert it performed no writes: only `BEGIN` / `CREATE .. IF NOT EXISTS` /
/// `ROLLBACK` ran, no table was created, and committed state and journal are unchanged.
fn assert_no_writes<T>(pg: &InMemoryPostgresTransport, f: impl FnOnce() -> T) -> T {
    let tables = pg.committed_tables();
    let journal = pg.journal(SCHEMA);
    let verbs_before = pg.executed_verbs().len();
    let created_before = pg.created_tables().len();
    let out = f();
    let verbs: BTreeSet<String> = pg.executed_verbs()[verbs_before..]
        .iter()
        .cloned()
        .collect();
    let allowed: BTreeSet<String> = ["BEGIN", "CREATE", "ROLLBACK"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert!(
        verbs.is_subset(&allowed),
        "unexpected statements: {verbs:?}"
    );
    assert_eq!(
        pg.created_tables().len(),
        created_before,
        "no table created"
    );
    assert_eq!(pg.committed_tables(), tables, "committed tables untouched");
    assert_eq!(pg.journal(SCHEMA), journal, "journal untouched");
    assert!(!pg.in_transaction());
    out
}

fn assert_mismatch(err: &DestinationError) {
    assert!(
        matches!(err, DestinationError::InvalidConfig(m) if m.contains("different request")),
        "{err}"
    );
    assert_eq!(err.diagnostic_code(), "destination_config_invalid");
    let text = format!("{err} {err:?}");
    assert!(
        !text.contains(PG_PASSWORD) && !text.contains("synthetic-a"),
        "{text}"
    );
}

fn assert_same_outcome(replay: &DestinationPublishReceipt, original: &DestinationPublishReceipt) {
    assert!(replay.replayed);
    assert_eq!(replay.publish_id, original.publish_id);
    assert_eq!(replay.tables_published, original.tables_published);
    assert_eq!(replay.rows_exported, original.rows_exported);
    assert_eq!(replay.bytes_written, original.bytes_written);
    assert_eq!(replay.checksums, original.checksums);
    assert_eq!(
        replay.table_outcomes.keys().collect::<Vec<_>>(),
        original.table_outcomes.keys().collect::<Vec<_>>()
    );
    assert!(
        replay
            .table_outcomes
            .values()
            .all(|o| o == "already_committed")
    );
}

#[test]
fn replay_with_changed_table_selection_fails_closed_without_writes() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = dest_with(Box::new(pg.clone()));
    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("pid-selection");
    dest.publish(&req).unwrap();

    let err = assert_no_writes(&pg, || {
        dest.publish(&req.clone().with_tables(["orders"]))
            .unwrap_err()
    });
    assert_mismatch(&err);
}

#[test]
fn replay_with_changed_source_content_fails_closed_without_writes() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = dest_with(Box::new(pg.clone()));
    let req = DestinationPublishRequest::new("shop", &source)
        .with_tables(["orders"])
        .with_publish_id("pid-content");
    dest.publish(&req).unwrap();
    assert_eq!(row_count(&pg, "orders"), Some(4));

    common::exec(
        &source,
        "INSERT INTO orders VALUES (5, 'synthetic-e', 1.25, NULL)",
    );
    let err = assert_no_writes(&pg, || dest.publish(&req).unwrap_err());
    assert_mismatch(&err);
    assert_eq!(row_count(&pg, "orders"), Some(4));

    // Same row count, different content is also refused.
    common::exec(
        &source,
        "DELETE FROM orders WHERE order_id = 5; UPDATE orders SET customer = 'synthetic-z' WHERE order_id = 1",
    );
    let err = assert_no_writes(&pg, || dest.publish(&req).unwrap_err());
    assert_mismatch(&err);
}

#[test]
fn replay_with_changed_write_mode_fails_closed_without_writes() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = dest_with(Box::new(pg.clone()));
    let req = DestinationPublishRequest::new("shop", &source)
        .with_tables(["orders"])
        .with_publish_id("pid-mode");
    dest.publish(&req).unwrap();

    let err = assert_no_writes(&pg, || {
        dest.publish(&req.clone().with_write_mode(WriteMode::Append))
            .unwrap_err()
    });
    assert_mismatch(&err);
    assert_eq!(row_count(&pg, "orders"), Some(4), "nothing appended");
}

#[test]
fn identical_replay_returns_original_committed_metrics_without_writes() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = dest_with(Box::new(pg.clone()));
    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("pid-identical");
    let original = dest.publish(&req).unwrap();
    assert!(!original.replayed);
    assert_eq!(original.rows_exported, 10);
    assert_eq!(original.table_outcomes["orders"], "committed");

    let entry = pg.committed_journal_entry(SCHEMA, "pid-identical").unwrap();
    let fingerprint = entry.request_fingerprint.as_deref().unwrap();
    assert_eq!(fingerprint.len(), 64);
    assert!(fingerprint.bytes().all(|b| b.is_ascii_hexdigit()));
    let outcome: serde_json::Value =
        serde_json::from_str(entry.outcome.as_deref().unwrap()).unwrap();
    assert_eq!(outcome["rows_exported"], 10);
    assert!(
        !entry.outcome.unwrap().contains("synthetic-a"),
        "no row data journaled"
    );

    let replay = assert_no_writes(&pg, || dest.publish(&req).unwrap());
    assert_same_outcome(&replay, &original);
    assert_eq!(row_count(&pg, "orders"), Some(4));

    // Table order in the request does not change the fingerprint.
    let reordered = req.clone().with_tables(["orders", "line_items"]);
    let replay = assert_no_writes(&pg, || dest.publish(&reordered).unwrap());
    assert_same_outcome(&replay, &original);
}

#[test]
fn lost_commit_ack_replay_reports_the_metrics_the_commit_recorded() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = dest_with(Box::new(pg.clone()));
    let req = DestinationPublishRequest::new("shop", &source)
        .with_tables(["orders"])
        .with_write_mode(WriteMode::Append)
        .with_publish_id("pid-lost-ack");
    pg.lose_next_commit_ack();
    assert!(matches!(
        dest.publish(&req),
        Err(DestinationError::CommitUncertain { .. })
    ));
    let replay = assert_no_writes(&pg, || dest.publish(&req).unwrap());
    assert!(replay.replayed);
    assert_eq!(replay.rows_exported, 4);
    assert_eq!(replay.tables_published, vec!["orders"]);
    assert_eq!(replay.table_outcomes["orders"], "already_committed");
    assert_eq!(replay.checksums.len(), 1);
    assert!(replay.bytes_written > 0);
    assert_eq!(row_count(&pg, "orders"), Some(4), "no double append");
}

#[test]
fn legacy_journal_is_migrated_explicitly_and_its_rows_never_replay() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    pg.seed_legacy_journal(SCHEMA, "pid-legacy");
    let mut dest = dest_with(Box::new(pg.clone()));
    let legacy_req = DestinationPublishRequest::new("shop", &source).with_publish_id("pid-legacy");

    // The migration runs inside the publish transaction, so a refused replay rolls it back.
    let tables = pg.committed_tables();
    let err = dest.publish(&legacy_req).unwrap_err();
    assert!(
        matches!(&err, DestinationError::InvalidConfig(m) if m.contains("before request fingerprints")),
        "{err}"
    );
    assert_eq!(pg.committed_tables(), tables);
    assert!(!pg.executed_verbs().contains(&"INSERT".to_string()));
    assert!(!pg.in_transaction());
    let mut probe = pg.clone();
    assert_eq!(
        probe.table_columns(SCHEMA, JOURNAL_TABLE).unwrap().len(),
        4,
        "rolled-back migration left the legacy layout"
    );

    // A new publish migrates the journal explicitly and journals its fingerprint.
    let fresh = DestinationPublishRequest::new("shop", &source).with_publish_id("pid-new");
    dest.publish(&fresh).unwrap();
    assert!(pg.executed_verbs().contains(&"ALTER".to_string()));
    assert_eq!(probe.table_columns(SCHEMA, JOURNAL_TABLE).unwrap().len(), 6);
    assert!(
        pg.committed_journal_entry(SCHEMA, "pid-new")
            .unwrap()
            .request_fingerprint
            .is_some()
    );
    assert_eq!(
        pg.committed_journal_entry(SCHEMA, "pid-legacy"),
        Some(JournalEntry {
            request_fingerprint: None,
            outcome: None
        })
    );
    assert!(dest.publish(&fresh).unwrap().replayed);

    // Legacy rows still refuse to replay after the migration.
    let err = assert_no_writes(&pg, || dest.publish(&legacy_req).unwrap_err());
    assert!(matches!(err, DestinationError::InvalidConfig(_)), "{err}");
}

/// Delegates to the simulator but reports a journal layout neither current nor legacy.
struct ForeignJournal(InMemoryPostgresTransport);

impl PostgresTransport for ForeignJournal {
    fn execute_batch(
        &mut self,
        statements: &[PostgresStatement],
    ) -> Result<(), PostgresTransportError> {
        self.0.execute_batch(statements)
    }
    fn table_row_count(
        &mut self,
        schema: &str,
        table: &str,
    ) -> Result<u64, PostgresTransportError> {
        self.0.table_row_count(schema, table)
    }
    fn list_tables(&mut self, schema: &str) -> Result<BTreeSet<String>, PostgresTransportError> {
        self.0.list_tables(schema)
    }
    fn table_columns(
        &mut self,
        schema: &str,
        table: &str,
    ) -> Result<Vec<(String, String)>, PostgresTransportError> {
        if table == JOURNAL_TABLE {
            return Ok(vec![("publish_id".into(), "text".into())]);
        }
        self.0.table_columns(schema, table)
    }
    fn journal_entry(
        &mut self,
        schema: &str,
        publish_id: &str,
    ) -> Result<Option<JournalEntry>, PostgresTransportError> {
        self.0.journal_entry(schema, publish_id)
    }
    fn stale_compat_views(
        &mut self,
        query: &PostgresStatement,
    ) -> Result<Vec<(String, Option<String>)>, PostgresTransportError> {
        self.0.stale_compat_views(query)
    }
}

#[test]
fn unrecognised_journal_layout_fails_closed() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = dest_with(Box::new(ForeignJournal(pg.clone())));
    let err = assert_no_writes(&pg, || {
        dest.publish(&DestinationPublishRequest::new("shop", &source))
            .unwrap_err()
    });
    assert!(
        matches!(&err, DestinationError::Catalog(m) if m.contains("unrecognised")),
        "{err}"
    );
}

#[test]
fn invalid_dsns_are_invalid_config_before_transport_unavailable() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let auth = format!("loader:{PG_PASSWORD}@");
    let bad = [
        format!("postgres://{auth}[abc]/db"),
        format!("postgres://{auth}h:0/db"),
        format!("postgres://{auth}h:70000/db"),
        format!("postgres://{auth}h/db?port=abc"),
        format!("postgres://{auth}h/db?port=0"),
        format!("postgres://{auth}/db?host="),
        format!("postgres://{auth}/db?host=[zz]"),
        format!("postgres://{auth}/db?host=h1,h2&port=1,2,3"),
    ];
    for dsn in &bad {
        // Direct, with no transport: config refusal wins over TransportUnavailable.
        let mut direct = PostgresDestination::from_spec(&pg_spec(), &env(dsn), None).unwrap();
        let err = direct
            .publish(&DestinationPublishRequest::new("shop", &source))
            .unwrap_err();
        assert!(
            matches!(err, DestinationError::InvalidConfig(_)),
            "{dsn}: {err}"
        );
        assert_eq!(err.diagnostic_code(), "destination_config_invalid");
        for text in [err.to_string(), format!("{err:?}")] {
            assert!(
                !text.contains(PG_PASSWORD) && !text.contains(dsn.as_str()),
                "{text}"
            );
        }

        // Routed, with no transport configured.
        let mut router = DestinationRouter::new(env(dsn));
        let mut routed = router.route(&pg_spec()).unwrap();
        let err = routed.preflight().unwrap_err();
        assert!(
            matches!(err, DestinationError::InvalidConfig(_)),
            "{dsn}: {err}"
        );
        let err = routed
            .publish(&DestinationPublishRequest::new("shop", &source))
            .unwrap_err();
        assert!(
            matches!(err, DestinationError::InvalidConfig(_)),
            "{dsn}: {err}"
        );
    }

    for dsn in [
        format!("postgres://{auth}[::1]/db"),
        format!("postgres://{auth}[::1]:5432/db"),
        format!("postgres://{auth}/db?host=/var/run/postgresql"),
        format!("postgres://{auth}db.example.invalid/db"),
    ] {
        let mut d = PostgresDestination::from_spec(&pg_spec(), &env(&dsn), None).unwrap();
        d.preflight().unwrap();
        assert_eq!(
            d.publish(&DestinationPublishRequest::new("shop", &source))
                .unwrap_err(),
            DestinationError::TransportUnavailable("postgres".into()),
            "{dsn}"
        );
    }
}
