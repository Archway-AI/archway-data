mod common;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use archway_data_destinations::bigquery::{
    BigQueryJobJournal, BigQueryJobOutcome, BigQueryJobPhase, BigQueryJobRecord, BigQueryJobTarget,
    CredentialSource, MAX_CREDENTIAL_BYTES, is_valid_location, is_valid_project_id,
};
use archway_data_destinations::postgres::{
    plan_columns, plan_staging_ddl, plan_stale_compat_view_query, plan_swap, validate_postgres_dsn,
};
use archway_data_destinations::snowflake::{SnowflakeAuth, SnowflakeStatement};
use archway_data_destinations::{
    BigQueryCopyJob, BigQueryDestination, BigQueryLoadJob, BigQueryTransport, CompatViewsPlan,
    DESTINATION_KINDS, DestinationBackend, DestinationCapabilities, DestinationCapability,
    DestinationError, DestinationPublishReceipt, DestinationPublishRequest, DestinationRouter,
    ExtendedDestinationSpec, IcebergFaultPoint, IcebergParquetDestination,
    InMemoryBigQueryTransport, InMemoryPostgresTransport, InMemorySnowflakeTransport,
    PostgresDestination, PostgresOp, PostgresTableNames, PublishTarget, RoutedDestination,
    SnowflakeConfig, SnowflakeTransport, TransportError, TransportErrorCode, TransportFailure,
    WriteDisposition, WriteMode, auto_publish::TargetPublisher, capabilities_for_kind,
    capabilities_for_spec, inspect_source, publish_to_targets, remote_iceberg_capabilities,
};
use archway_data_manifest::DestinationSpec;
use common::{scratch, shop_db};
use serde_json::{Value, json};

const PG_ENV: &str = "WAREHOUSE_PG_DSN";
const PG_PASSWORD: &str = "Synthetic-Pg-Pw-9f3k";
const BQ_ENV: &str = "WAREHOUSE_BQ_CREDENTIALS";
const FAKE_KEY_LINE: &str = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCSyntheticFakeKeyLine7Qx2";
const FAKE_KEY_LINE_2: &str = "SyntheticFakeKeyBodyLineTwoNotARealCredential0000000";
const CUSTOMER: &str = "alice@example.com";

const PEM_DASH: &str = "-----";

fn synthetic_pem(label: &str, body: &str, footer: &str) -> String {
    format!("{PEM_DASH}BEGIN {label}{PEM_DASH}\n{body}\n{footer}")
}

fn fake_key() -> String {
    synthetic_pem(
        "PRIVATE KEY",
        &format!("{FAKE_KEY_LINE}\n{FAKE_KEY_LINE_2}"),
        &format!("{PEM_DASH}END PRIVATE KEY{PEM_DASH}\n"),
    )
}

fn pg_dsn() -> String {
    format!("postgresql://loader:{PG_PASSWORD}@db.example.invalid:5432/analytics?sslmode=require")
}

fn pg_spec(prefix: &str) -> DestinationSpec {
    DestinationSpec::Postgres {
        dsn_env: PG_ENV.into(),
        schema_prefix: prefix.into(),
    }
}

fn bq_spec(project: &str, location: &str) -> DestinationSpec {
    DestinationSpec::BigQuery {
        project: project.into(),
        location: location.into(),
        credential_env: BQ_ENV.into(),
    }
}

fn key_json() -> String {
    serde_json::json!({
        "type": "service_account",
        "project_id": "synthetic-proj",
        "client_email": "loader@synthetic-proj.iam.gserviceaccount.com",
        "private_key": fake_key(),
    })
    .to_string()
}

fn env1(name: &str, value: &str) -> BTreeMap<String, String> {
    BTreeMap::from([(name.to_string(), value.to_string())])
}

fn assert_clean(text: &str, secrets: &[&str]) {
    for s in secrets {
        assert!(!text.contains(s), "secret {s:?} leaked into: {text}");
    }
}

fn assert_error_clean(err: &DestinationError, secrets: &[&str]) {
    assert_clean(&err.to_string(), secrets);
    assert_clean(&format!("{err:?}"), secrets);
}

fn pg_count(pg: &InMemoryPostgresTransport, schema: &str, table: &str) -> Option<u64> {
    pg.committed_tables()
        .get(&(schema.to_string(), table.to_string()))
        .map(|t| t.row_count())
}

// ---------------------------------------------------------------- Postgres

#[test]
fn postgres_preflight_refusals_never_echo_the_dsn() {
    let empty =
        PostgresDestination::from_spec(&pg_spec("analytics"), &BTreeMap::new(), None).unwrap();
    assert_eq!(
        empty.preflight().unwrap_err(),
        DestinationError::MissingEnv(PG_ENV.into())
    );
    let blank =
        PostgresDestination::from_spec(&pg_spec("analytics"), &env1(PG_ENV, "   "), None).unwrap();
    assert_eq!(
        blank.preflight().unwrap_err(),
        DestinationError::MissingEnv(PG_ENV.into())
    );

    let bad_dsns = [
        format!("mysql://loader:{PG_PASSWORD}@db.example.invalid/x"),
        format!("postgresql://loader:{PG_PASSWORD}@db.example.invalid/x extra"),
        format!("postgresql://loader:{PG_PASSWORD}@db.example.invalid/x\n"),
        format!("postgresql://loader:{PG_PASSWORD}@/x"),
        format!("postgresql://loader:{PG_PASSWORD}@/x?host="),
        format!("postgresql://loader:{PG_PASSWORD}@db.example.invalid:notaport/x"),
        format!("postgresql://loader:{PG_PASSWORD}@db.example.invalid/x?sslmode"),
        "postgres://".to_string(),
        "postgres:///x?host=&password=abc".to_string(),
    ];
    for dsn in &bad_dsns {
        let mut router = DestinationRouter::new(env1(PG_ENV, dsn));
        let dest = router.route(&pg_spec("analytics")).unwrap();
        let err = dest.preflight().unwrap_err();
        assert!(
            matches!(err, DestinationError::InvalidConfig(_)),
            "{dsn}: {err}"
        );
        assert_error_clean(&err, &[PG_PASSWORD, dsn.trim()]);
    }
    validate_postgres_dsn(PG_ENV, &pg_dsn()).unwrap();
    validate_postgres_dsn(PG_ENV, "postgres:///analytics?host=/var/run/postgresql").unwrap();

    let bad_prefix =
        PostgresDestination::from_spec(&pg_spec("bad-prefix"), &env1(PG_ENV, &pg_dsn()), None)
            .unwrap();
    assert!(matches!(
        bad_prefix.preflight(),
        Err(DestinationError::InvalidConfig(_))
    ));

    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let mut router = DestinationRouter::new(env1(PG_ENV, &pg_dsn()));
    let mut dest = router.route(&pg_spec("analytics")).unwrap();
    assert_eq!(dest.capability(), DestinationCapability::PreflightOnly);
    dest.preflight().unwrap();
    assert_eq!(
        dest.publish(&DestinationPublishRequest::new("shop", &source))
            .unwrap_err(),
        DestinationError::TransportUnavailable("postgres".into())
    );
}

#[test]
fn postgres_plan_is_deterministic_run_scoped_and_explicit() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    common::exec(&source, "CREATE TABLE big (h HUGEINT)");
    let tables = inspect_source(
        &source,
        "main",
        Some(&["orders".to_string(), "big".to_string()]),
    )
    .unwrap();
    let orders = tables.iter().find(|t| t.name == "orders").unwrap();
    let names = PostgresTableNames::new("orders", "publish-1").unwrap();
    assert_eq!(
        names,
        PostgresTableNames::new("orders", "publish-1").unwrap()
    );
    assert_ne!(
        names.stage,
        PostgresTableNames::new("orders", "publish-2")
            .unwrap()
            .stage,
        "distinct runs, distinct names"
    );
    assert!(names.stage.starts_with("orders__as_") && names.backup.starts_with("orders__ao_"));
    let cols = plan_columns(orders).unwrap();
    let ddl = plan_staging_ddl("analytics_shop", &names, &cols).unwrap();
    assert_eq!(ddl.len(), 1, "no DROP of anything this run did not create");
    assert_eq!(
        ddl[0].sql,
        format!(
            r#"CREATE TABLE "analytics_shop"."{}" ("order_id" integer NOT NULL, "customer" text, "amount" numeric(12,2) NOT NULL, "ordered_at" timestamp)"#,
            names.stage
        )
    );
    let big = tables.iter().find(|t| t.name == "big").unwrap();
    assert_eq!(plan_columns(big).unwrap()[0].pg_type, "numeric(39,0)");

    let colnames: Vec<String> = cols.iter().map(|c| c.name.clone()).collect();
    let swap: Vec<String> = plan_swap(
        "analytics_shop",
        &names,
        &colnames,
        WriteMode::Replace,
        true,
    )
    .into_iter()
    .map(|s| s.sql)
    .collect();
    assert_eq!(
        swap,
        vec![
            format!(
                r#"ALTER TABLE "analytics_shop"."orders" RENAME TO "{}""#,
                names.backup
            ),
            format!(
                r#"ALTER TABLE "analytics_shop"."{}" RENAME TO "orders""#,
                names.stage
            ),
            format!(r#"DROP TABLE "analytics_shop"."{}""#, names.backup),
        ]
    );
    let append: Vec<String> =
        plan_swap("analytics_shop", &names, &colnames, WriteMode::Append, true)
            .into_iter()
            .map(|s| s.sql)
            .collect();
    assert_eq!(
        append[0],
        format!(
            r#"INSERT INTO "analytics_shop"."orders" ("order_id", "customer", "amount", "ordered_at") SELECT "order_id", "customer", "amount", "ordered_at" FROM "analytics_shop"."{}""#,
            names.stage
        )
    );
    assert!(append.iter().all(|s| !s.contains("SELECT *")));
    assert!(plan_staging_ddl("bad schema", &names, &cols).is_err());
    // Debug never prints SQL (which carries row literals).
    assert!(!format!("{:?}", ddl[0]).contains("CREATE TABLE"));
}

#[test]
fn postgres_publish_rollback_and_retry_without_leaks() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut router = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(pg.clone()));
    let mut dest = router.route(&pg_spec("Analytics")).unwrap();
    assert_eq!(
        dest.capability(),
        DestinationCapability::ActiveWithTransport
    );

    let r1 = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_eq!(r1.destination_kind, "postgres");
    assert_eq!(r1.tables_published, vec!["line_items", "orders"]);
    assert_eq!(r1.rows_exported, 10);
    assert!(r1.bytes_written > 0);
    assert_eq!(r1.checksums.len(), 2);
    assert_eq!(pg_count(&pg, "analytics_shop", "orders"), Some(4));
    assert_eq!(pg_count(&pg, "analytics_shop", "line_items"), Some(6));
    assert_eq!(
        pg.committed_tables().len(),
        2,
        "no staging or backup tables remain"
    );
    assert_eq!(pg.journal("analytics_shop"), vec![r1.publish_id.clone()]);
    assert!(!pg.in_transaction());
    assert_clean(
        &serde_json::to_string(&r1).unwrap(),
        &[PG_PASSWORD, "synthetic-a"],
    );

    let r2 = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_eq!(
        r2.checksums, r1.checksums,
        "same pinned source → same streamed checksum"
    );
    assert_eq!(pg_count(&pg, "analytics_shop", "orders"), Some(4));

    // Mid-batch failure whose driver text echoes the DSN, the password and row data.
    common::exec(
        &source,
        &format!("INSERT INTO orders VALUES (5, '{CUSTOMER}', 1.25, NULL)"),
    );
    let committed = pg.committed_tables();
    pg.fail_on_insert(
        2,
        format!(
            "connection to {} lost (password {PG_PASSWORD}) at row ({CUSTOMER})",
            pg_dsn()
        ),
    );
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert_eq!(
        err,
        DestinationError::Transport(TransportFailure {
            operation: "insert",
            code: TransportErrorCode::ConnectionFailed
        })
    );
    assert_error_clean(&err, &[PG_PASSWORD, &pg_dsn(), "loader", CUSTOMER]);
    assert_eq!(
        pg.committed_tables(),
        committed,
        "rollback left committed tables untouched"
    );
    assert!(!pg.in_transaction());
    assert_eq!(
        pg.executed_verbs().last().map(String::as_str),
        Some("ROLLBACK")
    );

    pg.clear_failure();
    let r3 = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_eq!(r3.rows_exported, 11);
    assert_eq!(pg_count(&pg, "analytics_shop", "orders"), Some(5));
    assert_eq!(pg.committed_tables().len(), 2);

    dest.publish(
        &DestinationPublishRequest::new("shop", &source)
            .with_tables(["orders"])
            .with_write_mode(WriteMode::Append),
    )
    .unwrap();
    assert_eq!(pg_count(&pg, "analytics_shop", "orders"), Some(10));
}

#[test]
fn postgres_never_touches_preexisting_user_tables_or_overlong_names() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let user_row = vec![vec![Some("user data".to_string())]];
    pg.seed_table(
        "analytics_shop",
        "orders__archway_old",
        &[("note", "text")],
        user_row.clone(),
    );
    pg.seed_table(
        "analytics_shop",
        "orders__archway_stage",
        &[("note", "text")],
        user_row.clone(),
    );
    let mut dest = PostgresDestination::from_spec(
        &pg_spec("analytics"),
        &env1(PG_ENV, &pg_dsn()),
        Some(Box::new(pg.clone())),
    )
    .unwrap();

    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    dest.publish(
        &DestinationPublishRequest::new("shop", &source).with_write_mode(WriteMode::Append),
    )
    .unwrap();
    let tables = pg.committed_tables();
    for t in ["orders__archway_old", "orders__archway_stage"] {
        assert_eq!(
            tables[&("analytics_shop".to_string(), t.to_string())].rows,
            user_row,
            "{t} survives untouched"
        );
    }
    assert_eq!(pg_count(&pg, "analytics_shop", "orders"), Some(8));
    assert_eq!(tables.len(), 4);

    // Distinct runs used distinct run-scoped staging names.
    let created = pg.created_tables();
    let stages: Vec<&String> = created
        .iter()
        .filter(|t| t.starts_with("orders__as_"))
        .collect();
    assert_eq!(stages.len(), 3);
    assert!(
        stages[0] != stages[1] && stages[1] != stages[2] && stages[0] != stages[2],
        "{stages:?}"
    );

    // A user table that happens to carry this run's generated name is never dropped/overwritten.
    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("fixed-publish-id");
    let names = PostgresTableNames::new("orders", "fixed-publish-id").unwrap();
    pg.seed_table(
        "analytics_shop",
        &names.backup,
        &[("note", "text")],
        user_row.clone(),
    );
    let before = pg.committed_tables();
    let err = dest.publish(&req).unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_)) && err.to_string().contains("collides"),
        "{err}"
    );
    assert_eq!(pg.committed_tables(), before);
    assert!(!pg.in_transaction());

    // Identifiers whose generated names exceed 63 bytes are refused before any SQL runs.
    let long = "t".repeat(55);
    common::exec(&source, &format!("CREATE TABLE {long} (id INTEGER)"));
    let fresh = InMemoryPostgresTransport::new();
    let mut d2 = PostgresDestination::from_spec(
        &pg_spec("analytics"),
        &env1(PG_ENV, &pg_dsn()),
        Some(Box::new(fresh.clone())),
    )
    .unwrap();
    let err = d2
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables([long.as_str()]))
        .unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_)) && err.to_string().contains("63"),
        "{err}"
    );
    assert!(
        fresh.executed_verbs().is_empty(),
        "no DDL ran: {:?}",
        fresh.executed_verbs()
    );
}

#[test]
fn postgres_lost_commit_ack_is_uncertain_and_retry_is_idempotent() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = PostgresDestination::from_spec(
        &pg_spec("analytics"),
        &env1(PG_ENV, &pg_dsn()),
        Some(Box::new(pg.clone())),
    )
    .unwrap();
    dest.publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
        .unwrap();
    assert_eq!(pg_count(&pg, "analytics_shop", "orders"), Some(4));

    let req = DestinationPublishRequest::new("shop", &source)
        .with_tables(["orders"])
        .with_write_mode(WriteMode::Append);
    pg.lose_next_commit_ack();
    let err = dest.publish(&req).unwrap_err();
    assert_eq!(
        err,
        DestinationError::CommitUncertain {
            publish_id: req.publish_id.clone()
        }
    );
    assert_eq!(err.diagnostic_code(), "destination_commit_uncertain");
    assert_eq!(
        pg_count(&pg, "analytics_shop", "orders"),
        Some(8),
        "the commit did land"
    );

    let replay = dest.publish(&req).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.table_outcomes["orders"], "already_committed");
    assert_eq!(
        pg_count(&pg, "analytics_shop", "orders"),
        Some(8),
        "retry with the same publish_id does not double-append"
    );
    assert!(pg.journal("analytics_shop").contains(&req.publish_id));
    assert!(!pg.in_transaction());
}

#[test]
fn postgres_append_uses_explicit_columns_and_verifies_types() {
    let s = scratch();
    let source = s.root.join("pairs.duckdb");
    common::exec(
        &source,
        "CREATE TABLE pairs (a VARCHAR, b VARCHAR); INSERT INTO pairs VALUES ('A', 'B');",
    );
    let pg = InMemoryPostgresTransport::new();
    // Destination has the same columns in reversed physical order.
    pg.seed_table(
        "analytics_shop",
        "pairs",
        &[("b", "text"), ("a", "text")],
        vec![],
    );
    let mut dest = PostgresDestination::from_spec(
        &pg_spec("analytics"),
        &env1(PG_ENV, &pg_dsn()),
        Some(Box::new(pg.clone())),
    )
    .unwrap();
    dest.publish(
        &DestinationPublishRequest::new("shop", &source).with_write_mode(WriteMode::Append),
    )
    .unwrap();
    let t = &pg.committed_tables()[&("analytics_shop".to_string(), "pairs".to_string())];
    assert_eq!(
        t.rows,
        vec![vec![Some("B".to_string()), Some("A".to_string())]],
        "values land in their named columns"
    );

    // Type drift is refused before promotion.
    let pg2 = InMemoryPostgresTransport::new();
    pg2.seed_table(
        "analytics_shop",
        "pairs",
        &[("a", "integer"), ("b", "text")],
        vec![],
    );
    let mut d2 = PostgresDestination::from_spec(
        &pg_spec("analytics"),
        &env1(PG_ENV, &pg_dsn()),
        Some(Box::new(pg2.clone())),
    )
    .unwrap();
    let err = d2
        .publish(
            &DestinationPublishRequest::new("shop", &source).with_write_mode(WriteMode::Append),
        )
        .unwrap_err();
    assert!(matches!(err, DestinationError::Unsupported(_)), "{err}");
    assert!(
        pg2.committed_tables()[&("analytics_shop".to_string(), "pairs".to_string())]
            .rows
            .is_empty()
    );
    assert!(!pg2.in_transaction());
}

#[test]
fn transport_errors_never_leak_credentials_or_rows_direct_or_routed() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    common::exec(
        &source,
        &format!("INSERT INTO orders VALUES (5, '{CUSTOMER}', 1.25, NULL)"),
    );
    let raw = format!(
        "ERROR at row ({CUSTOMER}): connect failed postgres://db.example.invalid/x?password=abc&sslmode=require \
         private_key={FAKE_KEY_LINE} password abc"
    );
    let secrets = [
        "abc",
        CUSTOMER,
        FAKE_KEY_LINE,
        "password=",
        "db.example.invalid",
    ];

    // Postgres: query-parameter password and a 3-char password.
    let dsn = "postgres://loader@db.example.invalid/x?password=abc&sslmode=require";
    let pg = InMemoryPostgresTransport::new();
    pg.fail_on_insert(1, raw.clone());
    let mut direct = PostgresDestination::from_spec(
        &pg_spec("analytics"),
        &env1(PG_ENV, dsn),
        Some(Box::new(pg.clone())),
    )
    .unwrap();
    let err = direct
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert!(matches!(err, DestinationError::Transport(_)), "{err}");
    assert_error_clean(&err, &secrets);
    pg.fail_on_insert(1, raw.clone());
    let mut routed = DestinationRouter::new(env1(PG_ENV, dsn))
        .with_postgres_transport(Box::new(pg.clone()))
        .route(&pg_spec("analytics"))
        .unwrap();
    let err = routed
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert_error_clean(&err, &secrets);
    // "abc" is below the scrubber's 4-char floor: it stays out of errors only because
    // transport failures carry no driver text at all.
    assert!(
        !DestinationRouter::new(env1(PG_ENV, dsn))
            .secrets_for(&pg_spec("analytics"))
            .contains(&"abc".to_string())
    );

    // BigQuery: inline and file-backed service-account keys.
    let key_file = s.root.join("key.json");
    fs::write(&key_file, key_json()).unwrap();
    for cred in [key_json(), key_file.to_str().unwrap().to_string()] {
        let bq = InMemoryBigQueryTransport::new();
        bq.fail_on_load(1, raw.clone());
        let mut direct = BigQueryDestination::from_spec(
            &bq_spec("synthetic-proj", "US"),
            &env1(BQ_ENV, &cred),
            Some(Box::new(bq.clone())),
        )
        .unwrap();
        assert!(
            direct.secrets().iter().any(|x| x.contains(FAKE_KEY_LINE)),
            "key material is scrub-listed"
        );
        let err = direct
            .publish(&DestinationPublishRequest::new("shop", &source))
            .unwrap_err();
        assert!(
            matches!(
                err,
                DestinationError::Transport(TransportFailure {
                    operation: "load_job",
                    ..
                })
            ),
            "{err}"
        );
        assert_error_clean(&err, &secrets);
        assert_error_clean(&err, &[&fake_key(), "private_key"]);

        bq.fail_on_load(1, raw.clone());
        let mut routed = DestinationRouter::new(env1(BQ_ENV, &cred))
            .with_bigquery_transport(Box::new(bq.clone()))
            .with_bigquery_staging_root(&s.root)
            .route(&bq_spec("synthetic-proj", "US"))
            .unwrap();
        let err = routed
            .publish(&DestinationPublishRequest::new("shop", &source))
            .unwrap_err();
        assert_error_clean(&err, &secrets);
        assert_clean(
            &format!("{routed:?} {direct:?}"),
            &[FAKE_KEY_LINE, CUSTOMER],
        );
    }
}

// ---------------------------------------------------------------- BigQuery

#[test]
fn bigquery_preflight_refusals() {
    let s = scratch();
    assert!(is_valid_project_id("synthetic-proj-01"));
    for bad in [
        "Bad_Project",
        "short",
        "1abcdef",
        "trailing-",
        &"a".repeat(31),
    ] {
        assert!(!is_valid_project_id(bad), "{bad}");
    }
    assert!(
        is_valid_location("US")
            && is_valid_location("us-central1")
            && is_valid_location("EU")
            && is_valid_location("europe-west4")
    );
    for bad in [
        "us central",
        "-us",
        "u",
        "moon-central1",
        "us-central",
        "us-up1",
    ] {
        assert!(!is_valid_location(bad), "{bad}");
    }

    let route = |spec: &DestinationSpec, env: BTreeMap<String, String>| {
        DestinationRouter::new(env).route(spec).unwrap()
    };

    let err = route(&bq_spec("synthetic-proj", "US"), BTreeMap::new())
        .preflight()
        .unwrap_err();
    assert_eq!(err, DestinationError::MissingEnv(BQ_ENV.into()));
    let err = route(&bq_spec("Bad_Project", "US"), env1(BQ_ENV, &key_json()))
        .preflight()
        .unwrap_err();
    assert!(matches!(err, DestinationError::InvalidConfig(_)));
    let err = route(
        &bq_spec("synthetic-proj", "mars-north1"),
        env1(BQ_ENV, &key_json()),
    )
    .preflight()
    .unwrap_err();
    assert!(matches!(err, DestinationError::InvalidConfig(_)));
    route(&bq_spec("synthetic-proj", "US"), env1(BQ_ENV, &key_json()))
        .preflight()
        .unwrap();

    // Per-type required fields, without echoing contents.
    let cases = [
        serde_json::json!({"type": "not_a_credential", "private_key": fake_key()}),
        serde_json::json!({"type": "service_account", "project_id": "p", "private_key": fake_key()}),
        serde_json::json!({"type": "authorized_user", "client_id": "c", "client_secret": FAKE_KEY_LINE}),
        serde_json::json!({"type": "external_account", "audience": "a", "token_url": "https://sts.example.invalid"}),
    ];
    for case in cases {
        let err = route(
            &bq_spec("synthetic-proj", "US"),
            env1(BQ_ENV, &case.to_string()),
        )
        .preflight()
        .unwrap_err();
        assert!(
            matches!(err, DestinationError::InvalidConfig(_)),
            "{case}: {err}"
        );
        assert_error_clean(&err, &[FAKE_KEY_LINE]);
    }
    let au = serde_json::json!({"type": "authorized_user", "client_id": "c", "client_secret": "s", "refresh_token": "r"});
    route(
        &bq_spec("synthetic-proj", "US"),
        env1(BQ_ENV, &au.to_string()),
    )
    .preflight()
    .unwrap();

    // 256 KiB cap on inline and file-backed credentials.
    let huge = serde_json::json!({"type": "service_account", "project_id": "p", "client_email": "e", "private_key": "k".repeat(MAX_CREDENTIAL_BYTES)}).to_string();
    assert!(
        route(&bq_spec("synthetic-proj", "US"), env1(BQ_ENV, &huge))
            .preflight()
            .is_err()
    );
    let huge_file = s.root.join("huge.json");
    fs::write(&huge_file, &huge).unwrap();
    assert!(
        route(
            &bq_spec("synthetic-proj", "US"),
            env1(BQ_ENV, huge_file.to_str().unwrap())
        )
        .preflight()
        .is_err()
    );

    let key = s.root.join("key.json");
    fs::write(&key, key_json()).unwrap();
    let dest = BigQueryDestination::from_spec(
        &bq_spec("synthetic-proj", "US"),
        &env1(BQ_ENV, key.to_str().unwrap()),
        None,
    )
    .unwrap();
    assert_eq!(dest.check_credential().unwrap(), CredentialSource::KeyFile);
    symlink(&key, s.root.join("key_link.json")).unwrap();
    let err = route(
        &bq_spec("synthetic-proj", "US"),
        env1(BQ_ENV, s.root.join("key_link.json").to_str().unwrap()),
    )
    .preflight()
    .unwrap_err();
    assert!(err.to_string().contains("symlink"), "{err}");
    assert_error_clean(&err, &[FAKE_KEY_LINE]);
    fs::create_dir(s.root.join("real_keys")).unwrap();
    fs::write(s.root.join("real_keys/key.json"), key_json()).unwrap();
    symlink(s.root.join("real_keys"), s.root.join("keys_link")).unwrap();
    let err = route(
        &bq_spec("synthetic-proj", "US"),
        env1(BQ_ENV, s.root.join("keys_link/key.json").to_str().unwrap()),
    )
    .preflight()
    .unwrap_err();
    assert!(err.to_string().contains("symlink"), "{err}");
    let err = route(
        &bq_spec("synthetic-proj", "US"),
        env1(BQ_ENV, "relative/key.json"),
    )
    .preflight()
    .unwrap_err();
    assert!(matches!(err, DestinationError::InvalidConfig(_)));
    let garbage = s.root.join("garbage.json");
    fs::write(&garbage, format!("not json {FAKE_KEY_LINE}")).unwrap();
    let err = route(
        &bq_spec("synthetic-proj", "US"),
        env1(BQ_ENV, garbage.to_str().unwrap()),
    )
    .preflight()
    .unwrap_err();
    assert_error_clean(&err, &[FAKE_KEY_LINE]);
    let err = route(
        &bq_spec("synthetic-proj", "US"),
        env1(BQ_ENV, s.root.to_str().unwrap()),
    )
    .preflight()
    .unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_)),
        "directories are not key files"
    );

    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let mut dest = route(&bq_spec("synthetic-proj", "US"), env1(BQ_ENV, &key_json()));
    assert_eq!(dest.capability(), DestinationCapability::PreflightOnly);
    assert_eq!(
        dest.publish(&DestinationPublishRequest::new("shop", &source))
            .unwrap_err(),
        DestinationError::TransportUnavailable("bigquery".into())
    );
}

fn bq_dest(
    s: &common::Scratch,
    bq: &(impl BigQueryTransport + Clone + 'static),
) -> RoutedDestination {
    let staging = s.root.join("staging");
    fs::create_dir_all(&staging).unwrap();
    DestinationRouter::new(env1(BQ_ENV, &key_json()))
        .with_bigquery_transport(Box::new(bq.clone()))
        .with_bigquery_staging_root(&staging)
        .route(&bq_spec("synthetic-proj", "us-central1"))
        .unwrap()
}

fn bq_rows(bq: &InMemoryBigQueryTransport, table: &str) -> u64 {
    bq.tables()[&("shop".to_string(), table.to_string())]
}

#[test]
fn bigquery_publish_with_staged_loads_and_rollback() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);
    assert_eq!(
        dest.capability(),
        DestinationCapability::ActiveWithTransport
    );

    let req = DestinationPublishRequest::new("shop", &source);
    let r1 = dest.publish(&req).unwrap();
    assert_eq!(r1.tables_published, vec!["line_items", "orders"]);
    assert_eq!(r1.rows_exported, 10);
    let tables = bq.tables();
    assert_eq!((bq_rows(&bq, "orders"), bq_rows(&bq, "line_items")), (4, 6));
    assert_eq!(tables.len(), 2, "staging tables are dropped: {tables:?}");
    assert_eq!(
        bq.datasets().get("shop").map(String::as_str),
        Some("us-central1")
    );
    let token = &BigQueryDestination::staging_table("orders", &req.publish_id).unwrap()
        ["orders__archway_stage_".len()..];
    for job in bq.jobs() {
        assert_eq!(
            (
                job.source_format,
                job.write_disposition,
                job.create_disposition
            ),
            ("PARQUET", WriteDisposition::WriteTruncate, "CREATE_NEVER")
        );
        let table = job.table.split("__archway_stage_").next().unwrap();
        assert_eq!(job.table, format!("{table}__archway_stage_{token}"));
        assert_eq!(
            job.job_id,
            BigQueryDestination::job_id(
                "synthetic-proj",
                "us-central1",
                "shop",
                table,
                &req.publish_id,
                BigQueryJobPhase::Load,
                0
            )
        );
    }
    for job in bq.copy_jobs() {
        assert_eq!(
            job.job_id,
            BigQueryDestination::job_id(
                "synthetic-proj",
                "us-central1",
                "shop",
                &job.destination_table,
                &req.publish_id,
                BigQueryJobPhase::Copy,
                0
            )
        );
    }
    // Receipt checksums are the export-time hashes (no re-read after the final write).
    for job in bq.jobs() {
        let table = job.table.split("__archway_stage_").next().unwrap();
        assert_eq!(r1.checksums[&format!("shop.{table}")], job.source_sha256);
    }
    assert_eq!(
        fs::read_dir(s.root.join("staging")).unwrap().count(),
        0,
        "staging directory removed"
    );
    assert_clean(&serde_json::to_string(&r1).unwrap(), &[FAKE_KEY_LINE]);

    // Load failure: final tables untouched, this run's staging tables deleted.
    common::exec(
        &source,
        "INSERT INTO line_items VALUES (16, 4, 'SKU-6', 1, 1.00)",
    );
    bq.fail_on_load(2, format!("auth failed for credential {}", key_json()));
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert!(
        matches!(
            err,
            DestinationError::Transport(TransportFailure {
                code: TransportErrorCode::AuthFailed,
                ..
            })
        ),
        "{err}"
    );
    assert_error_clean(&err, &[FAKE_KEY_LINE, &key_json()]);
    assert_eq!(bq.tables(), tables);

    bq.clear_failure();
    let r3 = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_eq!(r3.rows_exported, 11);
    assert_eq!(bq_rows(&bq, "line_items"), 7);
    dest.publish(
        &DestinationPublishRequest::new("shop", &source)
            .with_tables(["orders"])
            .with_write_mode(WriteMode::Append),
    )
    .unwrap();
    assert_eq!(bq_rows(&bq, "orders"), 8);
    assert_eq!(bq.tables().len(), 2);
}

#[test]
fn bigquery_mid_copy_failure_retry_with_same_publish_id_never_duplicates_appends() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();

    let req = DestinationPublishRequest::new("shop", &source).with_write_mode(WriteMode::Append);
    bq.fail_on_copy(2, "backendError: internal");
    let err = dest.publish(&req).unwrap_err();
    assert!(
        matches!(
            err,
            DestinationError::Transport(TransportFailure {
                operation: "copy_job",
                ..
            })
        ),
        "{err}"
    );
    // line_items (first) committed; orders not.
    assert_eq!(
        (bq_rows(&bq, "line_items"), bq_rows(&bq, "orders")),
        (12, 4)
    );

    bq.clear_failure();
    let retry = dest.publish(&req).unwrap();
    assert_eq!(retry.table_outcomes["line_items"], "already_committed");
    assert_eq!(retry.table_outcomes["orders"], "committed");
    assert_eq!(
        (bq_rows(&bq, "line_items"), bq_rows(&bq, "orders")),
        (12, 8),
        "zero duplicate rows"
    );
    assert_eq!(bq.tables().len(), 2, "staging cleaned");

    // A third run with the same publish_id is a pure no-op.
    let again = dest.publish(&req).unwrap();
    assert!(
        again
            .table_outcomes
            .values()
            .all(|o| o == "already_committed")
    );
    assert_eq!(
        (bq_rows(&bq, "line_items"), bq_rows(&bq, "orders")),
        (12, 8)
    );
}

#[test]
fn bigquery_lost_copy_ack_is_reconciled_and_cleanup_failures_are_warnings() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();

    // Lost acknowledgement on the first copy: reconciled via the job history.
    let req = DestinationPublishRequest::new("shop", &source).with_write_mode(WriteMode::Append);
    bq.lose_copy_ack(1);
    let r = dest.publish(&req).unwrap();
    assert!(
        r.warnings.iter().any(|w| w.contains("acknowledgement")),
        "{:?}",
        r.warnings
    );
    assert_eq!(
        (bq_rows(&bq, "line_items"), bq_rows(&bq, "orders")),
        (12, 8)
    );
    bq.clear_failure();
    dest.publish(&req).unwrap();
    assert_eq!(
        (bq_rows(&bq, "line_items"), bq_rows(&bq, "orders")),
        (12, 8),
        "retry after lost ACK is idempotent"
    );

    // Staging cleanup failure after the commit is a warning, not a failed publish.
    bq.fail_deletes(true);
    let r = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_eq!(r.table_outcomes["orders"], "committed");
    assert_eq!(r.warnings.len(), 2, "{:?}", r.warnings);
    assert!(
        r.warnings
            .iter()
            .all(|w| w.contains("cleanup failed") && w.contains("permission_denied"))
    );
    assert_eq!((bq_rows(&bq, "line_items"), bq_rows(&bq, "orders")), (6, 4));
    assert_eq!(
        bq.tables().len(),
        4,
        "only this run's staging tables linger"
    );
}

#[test]
fn bigquery_refuses_to_touch_foreign_tables_with_generated_names() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    bq.seed_table("shop", "orders__archway_stage", 99);
    let mut dest = bq_dest(&s, &bq);
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_eq!(
        bq_rows(&bq, "orders__archway_stage"),
        99,
        "legacy-named user table untouched"
    );

    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("fixed-id");
    let stage = BigQueryDestination::staging_table("orders", "fixed-id").unwrap();
    bq.seed_table("shop", &stage, 7);
    let jobs_before = bq.jobs().len();
    let err = dest.publish(&req).unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_))
            && err.to_string().contains("not created by this publish"),
        "{err}"
    );
    assert_eq!(bq.jobs().len(), jobs_before, "no job ran");
    assert_eq!(bq_rows(&bq, &stage), 7);
}

#[test]
fn router_dispatches_every_kind_without_fallback() {
    use serde_json::from_value;

    let temp = scratch();
    let mut router = DestinationRouter::new(BTreeMap::new());
    let specs = [
        (
            DestinationSpec::ClickHouse(from_value(json!({
                "endpoint_url":"https://warehouse.invalid", "database":"shop", "password_env":"CH_PASS"
            })).unwrap()),
            "clickhouse",
            DestinationCapability::PreflightOnly,
        ),
        (
            DestinationSpec::Snowflake(from_value(json!({
                "account":"org-shop", "warehouse":"WH", "database":"shop", "schema":"public",
                "user_env":"SF_USER", "oauth_token_env":"SF_OAUTH"
            })).unwrap()),
            "snowflake",
            DestinationCapability::PreflightOnly,
        ),
        (
            DestinationSpec::ParquetLake(from_value(json!({
                "base_uri":format!("file://{}/lake", temp.root.display())
            })).unwrap()),
            "parquet_lake",
            DestinationCapability::ActiveLocal,
        ),
        (
            DestinationSpec::ParquetLake(from_value(json!({
                "base_uri":"s3://shop/lake", "access_key_env":"S3_ACCESS", "secret_key_env":"S3_SECRET"
            })).unwrap()),
            "parquet_lake",
            DestinationCapability::PreflightOnly,
        ),
        (
            DestinationSpec::default(),
            "duckdb",
            DestinationCapability::ActiveLocal,
        ),
        (
            DestinationSpec::Iceberg {
                catalog_uri: String::new(),
                warehouse: "/tmp/wh".into(),
                credential_env: "X".into(),
            },
            "iceberg",
            DestinationCapability::ActiveLocal,
        ),
        (
            DestinationSpec::Iceberg {
                catalog_uri: "https://c.example.invalid".into(),
                warehouse: "/tmp/wh".into(),
                credential_env: "X".into(),
            },
            "iceberg",
            DestinationCapability::PreflightOnly,
        ),
        (
            DestinationSpec::DuckLake {
                catalog_dsn_env: "LAKE".into(),
                data_path: "/tmp/lake".into(),
            },
            "ducklake",
            DestinationCapability::PreflightOnly,
        ),
        (
            pg_spec("analytics"),
            "postgres",
            DestinationCapability::PreflightOnly,
        ),
        (
            bq_spec("synthetic-proj", "US"),
            "bigquery",
            DestinationCapability::PreflightOnly,
        ),
    ];
    for (spec, kind, cap) in specs {
        let d = router.route(&spec).unwrap();
        assert_eq!(d.kind(), kind);
        assert_eq!(d.capability(), cap, "{kind}");
    }
    let r = DestinationRouter::new(env1(PG_ENV, &pg_dsn()));
    let secrets = r.secrets_for(&pg_spec("analytics"));
    assert!(secrets.contains(&pg_dsn()));
    assert!(secrets.contains(&PG_PASSWORD.to_string()));
}

// ---------------------------------------------------------------- BigQuery: review regressions

fn bq_stage(table: &str, publish_id: &str) -> String {
    BigQueryDestination::staging_table(table, publish_id).unwrap()
}

/// A copy failure deletes this run's staging tables; another writer then recreates the
/// `orders` staging name. Retrying the same publish_id must leave that table untouched.
fn assert_recreated_stage_untouched(foreign_rows: u64) {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();

    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("stage-gen");
    bq.fail_on_copy(2, "backendError: internal");
    dest.publish(&req).unwrap_err();
    let stage = bq_stage("orders", "stage-gen");
    assert_eq!(bq.generation_of("shop", &stage), None, "stage cleaned up");
    bq.clear_failure();

    bq.seed_table("shop", &stage, foreign_rows);
    let generation = bq.generation_of("shop", &stage);
    let (loads, copies) = (bq.jobs().len(), bq.copy_jobs().len());
    let err = dest.publish(&req).unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_))
            && err.to_string().contains("not created by this publish"),
        "{err}"
    );
    assert_eq!(
        bq.generation_of("shop", &stage),
        generation,
        "not recreated"
    );
    assert_eq!(bq_rows(&bq, &stage), foreign_rows, "replacement untouched");
    assert_eq!(bq_rows(&bq, "orders"), 4, "final table untouched");
    assert_eq!((bq.jobs().len(), bq.copy_jobs().len()), (loads, copies));
}

#[test]
fn bigquery_recreated_stage_with_equal_row_count_is_left_untouched() {
    assert_recreated_stage_untouched(4);
}

#[test]
fn bigquery_recreated_stage_with_unequal_row_count_is_left_untouched() {
    assert_recreated_stage_untouched(99);
}

#[test]
fn bigquery_failed_stage_create_leaves_replacement_untouched() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);
    let stage = bq_stage("orders", "race-id");
    bq.foreign_table_on_next_create("shop", &stage, 4);
    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("race-id");
    let err = dest.publish(&req).unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_))
            && err.to_string().contains("not created by this publish"),
        "{err}"
    );
    let generation = bq.generation_of("shop", &stage);
    assert!(generation.is_some());
    assert_eq!(
        bq.tables(),
        BTreeMap::from([(("shop".to_string(), stage.clone()), 4)]),
        "our line_items stage is cleaned, the replacement survives, no final table exists"
    );
    assert!(bq.copy_jobs().is_empty());

    // Retrying the same publish_id still refuses to touch the replacement.
    bq.clear_failure();
    let err = dest.publish(&req).unwrap_err();
    assert!(
        err.to_string().contains("not created by this publish"),
        "{err}"
    );
    assert_eq!(bq.generation_of("shop", &stage), generation);
    assert_eq!(bq_rows(&bq, &stage), 4);
    assert!(bq.copy_jobs().is_empty());
}

#[test]
fn bigquery_job_ids_and_targets_disambiguate_dataset_table_boundaries() {
    let s = scratch();
    let shop = s.root.join("shop.duckdb");
    shop_db(&shop);
    let other = s.root.join("other.duckdb");
    common::exec(
        &other,
        "CREATE TABLE b_orders (id INTEGER NOT NULL); INSERT INTO b_orders VALUES (1), (2), (3);",
    );
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);

    // `a_b.orders` then `a.b_orders` with the same publish_id: both really commit.
    let r1 = dest
        .publish(
            &DestinationPublishRequest::new("a_b", &shop)
                .with_tables(["orders"])
                .with_publish_id("same-id"),
        )
        .unwrap();
    assert_eq!(r1.table_outcomes["orders"], "committed");
    let r2 = dest
        .publish(&DestinationPublishRequest::new("a", &other).with_publish_id("same-id"))
        .unwrap();
    assert!(!r2.replayed);
    assert_eq!(r2.table_outcomes["b_orders"], "committed");
    assert_eq!(bq.tables()[&("a".to_string(), "b_orders".to_string())], 3);
    assert_eq!(bq.tables()[&("a_b".to_string(), "orders".to_string())], 4);

    // A historical job under the requested id that names another target is never
    // accepted as already_committed.
    let id = BigQueryDestination::job_id(
        "synthetic-proj",
        "us-central1",
        "c",
        "orders",
        "forged-id",
        BigQueryJobPhase::Copy,
        0,
    );
    bq.seed_job(
        &id,
        BigQueryJobRecord {
            outcome: BigQueryJobOutcome::Succeeded,
            target: BigQueryJobTarget {
                project: "synthetic-proj".into(),
                location: "us-central1".into(),
                dataset: "c_x".into(),
                table: "orders".into(),
            },
            journal: BigQueryJobJournal {
                publish_id: "forged-id".into(),
                fingerprint: "0".repeat(64),
                stage_generation: 1,
                committed_rows: 4,
                content_sha256: "0".repeat(64),
                source_bytes: 1,
            },
        },
    );
    let err = dest
        .publish(
            &DestinationPublishRequest::new("c", &shop)
                .with_tables(["orders"])
                .with_publish_id("forged-id"),
        )
        .unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_))
            && err.to_string().contains("different destination"),
        "{err}"
    );
    assert!(!bq.datasets().contains_key("c"), "nothing written");
}

#[test]
fn bigquery_replay_is_fingerprinted_and_reports_original_metrics() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);

    let req = DestinationPublishRequest::new("shop", &source)
        .with_tables(["orders"])
        .with_publish_id("fp-id");
    let r1 = dest.publish(&req).unwrap();
    assert!(!r1.replayed);
    assert_eq!((r1.rows_exported, bq_rows(&bq, "orders")), (4, 4));
    let jobs = (bq.jobs().len(), bq.copy_jobs().len());

    // Identical replay: nothing written, original metrics.
    let r2 = dest.publish(&req).unwrap();
    assert!(r2.replayed);
    assert_eq!(r2.table_outcomes["orders"], "already_committed");
    assert_eq!(
        (
            &r2.tables_published,
            r2.rows_exported,
            r2.bytes_written,
            &r2.checksums
        ),
        (
            &r1.tables_published,
            r1.rows_exported,
            r1.bytes_written,
            &r1.checksums
        )
    );
    assert_eq!((bq.jobs().len(), bq.copy_jobs().len()), jobs);

    // The source grows to 5 rows: the same publish_id must not certify 5 rows.
    common::exec(
        &source,
        "INSERT INTO orders VALUES (5, 'synthetic-e', 1.25, NULL)",
    );
    let err = dest.publish(&req).unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_))
            && err.to_string().contains("different request"),
        "{err}"
    );
    assert_error_clean(&err, &[FAKE_KEY_LINE, "synthetic-e"]);
    // A changed write mode or table selection is a different request too.
    for changed in [
        req.clone().with_write_mode(WriteMode::Append),
        req.clone().with_tables(["orders", "line_items"]),
    ] {
        let err = dest.publish(&changed).unwrap_err();
        assert!(err.to_string().contains("different request"), "{err}");
    }
    assert_eq!(bq_rows(&bq, "orders"), 4, "destination unchanged");
    assert_eq!((bq.jobs().len(), bq.copy_jobs().len()), jobs, "no new jobs");
    assert_eq!(bq.tables().len(), 1);

    // Partial retry with a matching fingerprint resumes and reports every committed table.
    let both = DestinationPublishRequest::new("shop", &source).with_publish_id("fp-partial");
    bq.fail_on_copy(2, "backendError: internal");
    dest.publish(&both).unwrap_err();
    bq.clear_failure();
    let r3 = dest.publish(&both).unwrap();
    assert!(!r3.replayed);
    assert_eq!(r3.table_outcomes["line_items"], "already_committed");
    assert_eq!(r3.table_outcomes["orders"], "committed");
    assert_eq!(r3.rows_exported, 11);
    assert_eq!((bq_rows(&bq, "line_items"), bq_rows(&bq, "orders")), (6, 5));
    let r4 = dest.publish(&both).unwrap();
    assert!(r4.replayed);
    assert_eq!(
        (r4.rows_exported, &r4.checksums),
        (r3.rows_exported, &r3.checksums)
    );
}

#[test]
fn bigquery_malformed_config_is_invalid_config_before_transport_checks() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let sa_bad_key = serde_json::json!({
        "type": "service_account",
        "project_id": "synthetic-proj",
        "client_email": "loader@synthetic-proj.iam.gserviceaccount.com",
        "private_key": "x",
    });
    let impersonated = |source_credentials: serde_json::Value, url: &str| {
        serde_json::json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": url,
            "source_credentials": source_credentials,
        })
    };
    let good_url = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/x@synthetic-proj.iam.gserviceaccount.com:generateAccessToken";
    let key: serde_json::Value = serde_json::from_str(&key_json()).unwrap();
    let au = serde_json::json!({"type": "authorized_user", "client_id": "c", "client_secret": "s", "refresh_token": "r"});
    let external = |url: &str| serde_json::json!({"type": "external_account", "audience": "a", "subject_token_type": "b", "token_url": url});
    let sa_key = |private_key: &str| {
        let mut v = key.clone();
        v["private_key"] = private_key.into();
        v
    };
    // Controls: the same shapes with well-formed values pass.
    for good in [
        impersonated(au.clone(), good_url),
        external("https://sts.example.invalid:443/v1/token"),
        external("https://[2001:db8::1]:8443/token"),
    ] {
        DestinationRouter::new(env1(BQ_ENV, &good.to_string()))
            .route(&bq_spec("synthetic-proj", "US"))
            .unwrap()
            .preflight()
            .unwrap();
    }
    let bad_creds = [
        sa_bad_key.clone(),
        impersonated(sa_bad_key, good_url),
        impersonated(serde_json::json!({}), good_url),
        impersonated(key.clone(), "http://iamcredentials.example.invalid/x"),
        serde_json::json!({"type": "external_account", "audience": "a", "subject_token_type": "b", "token_url": "c"}),
        // Malformed authorities: empty host, non-numeric / empty / out-of-range port, bad IPv6.
        impersonated(au.clone(), "https://:badport/token"),
        external("https://:badport/token"),
        external("https:///token"),
        external("https://host:/token"),
        external("https://host:99999/token"),
        external("https://host:abc/token"),
        external("https://[bad]/token"),
        // Incomplete or malformed PEM envelopes and bodies.
        sa_key(&synthetic_pem(
            "PRIVATE KEY",
            &"=".repeat(256),
            &format!("{PEM_DASH}END"),
        )),
        sa_key(&synthetic_pem(
            "RSA PRIVATE KEY",
            &format!("{FAKE_KEY_LINE}\n{FAKE_KEY_LINE_2}"),
            &format!("{PEM_DASH}END PRIVATE KEY{PEM_DASH}\n"),
        )),
        sa_key(&synthetic_pem(
            "PRIVATE KEY",
            &format!("{FAKE_KEY_LINE}!!!!\n{FAKE_KEY_LINE_2}"),
            &format!("{PEM_DASH}END PRIVATE KEY{PEM_DASH}\n"),
        )),
        impersonated(
            sa_key(&synthetic_pem(
                "PRIVATE KEY",
                &"=".repeat(256),
                &format!("{PEM_DASH}END"),
            )),
            good_url,
        ),
    ];
    for (i, cred) in bad_creds.iter().enumerate() {
        let file = s.root.join(format!("bad-{i}.json"));
        fs::write(&file, cred.to_string()).unwrap();
        for value in [cred.to_string(), file.to_str().unwrap().to_string()] {
            let mut dest = DestinationRouter::new(env1(BQ_ENV, &value))
                .route(&bq_spec("synthetic-proj", "US"))
                .unwrap();
            let err = dest.preflight().unwrap_err();
            assert!(
                matches!(err, DestinationError::InvalidConfig(_)),
                "{cred}: {err}"
            );
            assert_error_clean(&err, &[FAKE_KEY_LINE]);
            let err = dest
                .publish(&DestinationPublishRequest::new("shop", &source))
                .unwrap_err();
            assert!(
                matches!(err, DestinationError::InvalidConfig(_)),
                "publish without a transport must report the config error first: {err}"
            );
        }
    }
    let good = impersonated(key, good_url).to_string();
    DestinationRouter::new(env1(BQ_ENV, &good))
        .route(&bq_spec("synthetic-proj", "US"))
        .unwrap()
        .preflight()
        .unwrap();

    let mut dest = DestinationRouter::new(env1(BQ_ENV, &key_json()))
        .route(&bq_spec("synthetic-proj", "us-central99"))
        .unwrap();
    assert!(matches!(
        dest.preflight().unwrap_err(),
        DestinationError::InvalidConfig(_)
    ));
    assert!(matches!(
        dest.publish(&DestinationPublishRequest::new("shop", &source))
            .unwrap_err(),
        DestinationError::InvalidConfig(_)
    ));
    let mut dest = DestinationRouter::new(env1(BQ_ENV, &key_json()))
        .route(&bq_spec("synthetic-proj", "US"))
        .unwrap();
    assert!(matches!(
        dest.publish(&DestinationPublishRequest::new("shop", &source).with_publish_id("bad id!"))
            .unwrap_err(),
        DestinationError::InvalidConfig(_)
    ));
}

// ---------------------------------------------------------------- BigQuery: publish-level replay lock

#[test]
fn bigquery_disjoint_table_set_under_a_committed_publish_id_fails_closed() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);

    let orders = DestinationPublishRequest::new("shop", &source)
        .with_tables(["orders"])
        .with_publish_id("one-id");
    let r1 = dest.publish(&orders).unwrap();
    assert_eq!(r1.table_outcomes["orders"], "committed");
    let jobs = (bq.jobs().len(), bq.copy_jobs().len());
    let tables = bq.tables();

    let line_items = DestinationPublishRequest::new("shop", &source)
        .with_tables(["line_items"])
        .with_publish_id("one-id");
    let err = dest.publish(&line_items).unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_))
            && err.to_string().contains("different request"),
        "{err}"
    );
    assert_error_clean(&err, &[FAKE_KEY_LINE]);
    assert_eq!(
        (bq.jobs().len(), bq.copy_jobs().len()),
        jobs,
        "zero additional load/copy jobs"
    );
    assert_eq!(bq.tables(), tables, "no stage or final table created");

    // The original request still replays with its original metrics.
    let again = dest.publish(&orders).unwrap();
    assert!(again.replayed);
    assert_eq!(again.rows_exported, r1.rows_exported);
}

#[test]
fn bigquery_disjoint_retry_after_partial_publish_fails_closed() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    common::exec(
        &source,
        "CREATE TABLE customers (id INTEGER NOT NULL); INSERT INTO customers VALUES (1), (2);",
    );
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);

    // First table commits, the second table's copy fails.
    let both = DestinationPublishRequest::new("shop", &source)
        .with_tables(["line_items", "orders"])
        .with_publish_id("partial-id");
    bq.fail_on_copy(2, "backendError: internal");
    dest.publish(&both).unwrap_err();
    bq.clear_failure();
    assert_eq!(bq_rows(&bq, "line_items"), 6);
    assert!(!bq.tables().contains_key(&("shop".into(), "orders".into())));
    let jobs = (bq.jobs().len(), bq.copy_jobs().len());
    let tables = bq.tables();

    // A retry with a table set sharing no job with the first attempt must not commit.
    let customers = DestinationPublishRequest::new("shop", &source)
        .with_tables(["customers"])
        .with_publish_id("partial-id");
    let err = dest.publish(&customers).unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_))
            && err.to_string().contains("different request"),
        "{err}"
    );
    assert_eq!(
        (bq.jobs().len(), bq.copy_jobs().len()),
        jobs,
        "zero additional load/copy jobs"
    );
    assert_eq!(bq.tables(), tables);

    // The original request still resumes.
    let resumed = dest.publish(&both).unwrap();
    assert_eq!(resumed.table_outcomes["line_items"], "already_committed");
    assert_eq!(resumed.table_outcomes["orders"], "committed");
}

#[test]
fn bigquery_lost_ack_with_mismatched_journal_fingerprint_fails_closed() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);

    let req = DestinationPublishRequest::new("shop", &source)
        .with_tables(["orders"])
        .with_publish_id("lost-ack-fp");
    bq.lose_copy_ack_with_fingerprint(1, "f".repeat(64));
    let err = dest.publish(&req).unwrap_err();
    assert_eq!(
        err,
        DestinationError::CommitUncertain {
            publish_id: "lost-ack-fp".into()
        },
        "a succeeded job with another request's journal is never reconciled as ours"
    );
    bq.clear_failure();

    // The retry reads that journal entry and refuses it rather than certifying the commit.
    let copies = bq.copy_jobs().len();
    let err = dest.publish(&req).unwrap_err();
    assert!(
        matches!(err, DestinationError::InvalidConfig(_))
            && err.to_string().contains("different request"),
        "{err}"
    );
    assert_eq!(bq.copy_jobs().len(), copies);
}

fn replay_with_views(
    dest: &mut impl DestinationBackend,
    source: &std::path::Path,
    plan: &CompatViewsPlan,
) {
    let req = DestinationPublishRequest::new("shop", source);
    let empty = req.clone().with_compat_views(Some(CompatViewsPlan {
        view_schema: "empty_views".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS empty_views".into(),
        drop_statements: vec![],
        create_statements: vec![],
        view_count: 0,
    }));
    let published = dest.publish(&empty).unwrap();
    assert!(!published.replayed);
    assert_eq!(published.compat_views_applied, 0);
    assert_eq!(published.tables_published, ["line_items", "orders"]);
    assert_eq!(published.rows_exported, 10);
    assert!(published.bytes_written > 0);
    assert_eq!(published.checksums.len(), 2);

    let repair = req.clone().with_compat_views(Some(plan.clone()));
    for (replay, count) in [
        (&repair, plan.view_count),
        (&repair, plan.view_count),
        (&empty, 0),
        (&req, 0),
    ] {
        let receipt = dest.publish(replay).unwrap();
        assert!(receipt.replayed);
        assert_eq!(receipt.publish_id, published.publish_id);
        assert_eq!(receipt.tables_published, published.tables_published);
        assert_eq!(receipt.rows_exported, published.rows_exported);
        assert_eq!(receipt.bytes_written, published.bytes_written);
        assert_eq!(receipt.checksums, published.checksums);
        assert_eq!(receipt.compat_views_applied, count);
        let json = serde_json::to_value(&receipt).unwrap();
        assert_eq!(json["schema"], "archway.destination-publish/1");
        if count == 0 {
            assert!(json.get("compat_views_applied").is_none());
        } else {
            assert_eq!(json["compat_views_applied"], count);
        }
        assert_eq!(
            serde_json::from_value::<DestinationPublishReceipt>(json).unwrap(),
            receipt
        );
    }
}

#[test]
fn postgres_repairs_views_on_replay_and_commits_replacement_in_one_transaction() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(pg.clone()))
        .route(&pg_spec("Analytics"))
        .unwrap();
    let plan = CompatViewsPlan {
        view_schema: "shop_fivetran".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS shop_fivetran".into(),
        drop_statements: vec!["DROP VIEW IF EXISTS shop_fivetran.orders".into()],
        create_statements: vec![
            "CREATE VIEW shop_fivetran.orders AS SELECT order_id FROM analytics_shop.orders".into(),
        ],
        view_count: 1,
    };
    replay_with_views(&mut dest, &source, &plan);
    assert!(!pg.committed_schemas().contains("empty_views"));
    let ddl = pg.committed_compat_views();
    assert_eq!(
        ddl.iter().map(|s| &s.sql).collect::<Vec<_>>(),
        [
            &plan.schema_statement,
            &plan.drop_statements[0],
            &plan.create_statements[0]
        ]
        .repeat(2)
    );
    let before = pg.executed_verbs().len();
    let replace =
        DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan.clone()));
    assert_eq!(dest.publish(&replace).unwrap().compat_views_applied, 1);
    let verbs = pg.executed_verbs();
    let commits = verbs[before..].iter().filter(|v| *v == "COMMIT").count();
    assert_eq!(commits, 1);
    assert!(!pg.in_transaction());
    // A view renamed since the last publish is found by dependency before the plan's own
    // drops (a stale view may read a kept one) and before the swap drops the backups.
    let ddl = pg.committed_compat_views();
    let fresh = &ddl[ddl.len() - 4..];
    assert_eq!(
        fresh[0].op,
        PostgresOp::FindStaleCompatViews {
            view_schema: "shop_fivetran".into(),
            schema: "analytics_shop".into(),
            tables: vec!["line_items".into(), "orders".into()],
        }
    );
    assert_eq!(fresh[1].sql, plan.drop_statements[0]);
    assert_eq!(fresh[2].sql, plan.schema_statement);
    assert_eq!(fresh[3].sql, plan.create_statements[0]);
}

#[test]
fn postgres_dependent_view_cleanup_is_scoped_to_the_compat_schema() {
    let tables = vec!["orders".to_string(), "line_items".to_string()];
    let sql = plan_stale_compat_view_query("shop_fivetran", "analytics_shop", &tables)
        .unwrap()
        .unwrap()
        .sql;
    for fragment in [
        "vn.nspname = 'shop_fivetran'",
        "tn.nspname = 'analytics_shop'",
        "t.relname IN ('orders', 'line_items')",
        "vc.relkind = 'v'",
    ] {
        assert!(sql.contains(fragment), "{fragment}");
    }
    assert!(!sql.contains("CASCADE"));
    // Views beside the data tables may be the user's own, so they are never swept.
    for (views, schema, tables) in [
        ("analytics_shop", "analytics_shop", tables.clone()),
        ("shop_fivetran", "analytics_shop", vec![]),
    ] {
        assert!(
            plan_stale_compat_view_query(views, schema, &tables)
                .unwrap()
                .is_none()
        );
    }
    for (views, schema, table) in [
        ("shop'; --", "analytics_shop", "orders"),
        ("shop_fivetran", "analytics shop", "orders"),
        ("shop_fivetran", "analytics_shop", "orders$archway$"),
    ] {
        assert!(plan_stale_compat_view_query(views, schema, &[table.to_string()]).is_err());
    }
    // One read-only query: deduplicated view edges, and a set-union reachability walk
    // that visits each view once, so wide or diamond view graphs stay O(V + E). The drop
    // order is computed from its rows, never with CASCADE and with no hop limit.
    for fragment in [
        "WITH RECURSIVE compat_edges(parent_oid, child_oid) AS ( SELECT DISTINCT d.refobjid, r.ev_class",
        "reachable(oid) AS (",
        " UNION SELECT e.child_oid FROM reachable r JOIN compat_edges e ON e.parent_oid = r.oid)",
        "LEFT JOIN compat_edges e ON e.child_oid = r.oid",
    ] {
        assert!(sql.contains(fragment), "{fragment}");
    }
    for absent in ["UNION ALL", "DROP", "DO $", "path", "depth", "64"] {
        assert!(!sql.contains(absent), "{absent}: {sql}");
    }
    // PostgreSQL truncates a 64-byte name to another schema's 63-byte name.
    let long = "v".repeat(64);
    let limit = "v".repeat(63);
    for (views, schema, table) in [
        (long.as_str(), "analytics_shop", "orders"),
        ("shop_fivetran", long.as_str(), "orders"),
        ("shop_fivetran", "analytics_shop", long.as_str()),
    ] {
        let err = plan_stale_compat_view_query(views, schema, &[table.to_string()]);
        assert!(
            matches!(&err, Err(DestinationError::InvalidConfig(m)) if m.contains("63-byte")),
            "{err:?}"
        );
    }
    assert!(plan_stale_compat_view_query(&limit, "analytics_shop", &tables).is_ok());
}

#[test]
fn postgres_refuses_a_long_compat_schema_before_any_statement() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(pg.clone()))
        .route(&pg_spec("Analytics"))
        .unwrap();
    let long = format!("shop_fivetran_{}", "x".repeat(50));
    assert_eq!(long.len(), 64);
    for view_count in [0, 1] {
        let plan = CompatViewsPlan {
            view_schema: long.clone(),
            schema_statement: format!("CREATE SCHEMA IF NOT EXISTS {long}"),
            drop_statements: vec![],
            create_statements: vec![],
            view_count,
        };
        let req = DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan));
        let err = dest.publish(&req).unwrap_err();
        assert!(
            matches!(&err, DestinationError::InvalidConfig(m) if m.contains("63-byte")),
            "{err:?}"
        );
    }
    assert!(pg.executed_verbs().is_empty());
    assert!(pg.committed_compat_views().is_empty());
}

#[test]
fn postgres_refuses_a_long_compat_view_name_before_any_statement() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(pg.clone()))
        .route(&pg_spec("Analytics"))
        .unwrap();
    let long = format!("orders_{}", "x".repeat(57));
    assert_eq!(long.len(), 64);
    let valid = CompatViewsPlan {
        view_schema: "shop_fivetran".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS shop_fivetran".into(),
        drop_statements: vec!["DROP VIEW IF EXISTS shop_fivetran.orders".into()],
        create_statements: vec![
            "CREATE VIEW shop_fivetran.orders AS SELECT order_id FROM analytics_shop.orders".into(),
        ],
        view_count: 1,
    };
    let plans = [
        CompatViewsPlan {
            drop_statements: vec![format!(r#"DROP VIEW IF EXISTS "shop_fivetran"."{long}""#)],
            ..valid.clone()
        },
        CompatViewsPlan {
            create_statements: vec![format!(
                "CREATE VIEW shop_fivetran.{long} AS SELECT order_id FROM analytics_shop.orders"
            )],
            ..valid.clone()
        },
        CompatViewsPlan {
            create_statements: vec![format!(
                r#"CREATE OR REPLACE VIEW "shop_fivetran"."{long}" AS SELECT 1"#
            )],
            ..valid.clone()
        },
        CompatViewsPlan {
            schema_statement: format!("CREATE SCHEMA IF NOT EXISTS {long}"),
            ..valid.clone()
        },
    ];
    for plan in plans {
        let req = DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan));
        let err = dest.publish(&req).unwrap_err();
        assert!(
            matches!(&err, DestinationError::InvalidConfig(m) if m.contains("63-byte")),
            "{err:?}"
        );
    }
    assert!(pg.executed_verbs().is_empty());
    assert!(pg.committed_compat_views().is_empty());
    let req = DestinationPublishRequest::new("shop", &source).with_compat_views(Some(valid));
    assert_eq!(dest.publish(&req).unwrap().compat_views_applied, 1);
}

#[test]
fn postgres_refuses_hidden_statements_before_any_sql() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(pg.clone()))
        .route(&pg_spec("Analytics"))
        .unwrap();
    // PostgreSQL would truncate each hidden 64-byte name to another view's 63-byte name.
    let long = "v".repeat(64);
    let valid = CompatViewsPlan {
        view_schema: "compat".into(),
        schema_statement: r#"CREATE SCHEMA IF NOT EXISTS "compat""#.into(),
        drop_statements: vec![r#"DROP VIEW IF EXISTS "compat"."v""#.into()],
        create_statements: vec![
            r#"CREATE VIEW "compat"."v" AS SELECT order_id FROM analytics_shop.orders"#.into(),
        ],
        view_count: 1,
    };
    let plans = [
        // (a) `batch_execute` would run a second statement after the `;`.
        CompatViewsPlan {
            drop_statements: vec![format!(
                r#"DROP VIEW "compat"."v"; CREATE VIEW "compat"."{long}" AS SELECT 1"#
            )],
            ..valid.clone()
        },
        CompatViewsPlan {
            create_statements: vec![format!(
                r#"CREATE VIEW "compat"."v" AS SELECT ';'; DROP VIEW "compat"."{long}""#
            )],
            ..valid.clone()
        },
        // (b) `CREATE SCHEMA` creates its embedded schema elements.
        CompatViewsPlan {
            schema_statement: format!(r#"CREATE SCHEMA "compat" CREATE VIEW "{long}" AS SELECT 1"#),
            ..valid.clone()
        },
        CompatViewsPlan {
            schema_statement: r#"CREATE SCHEMA "compat" GRANT USAGE ON SCHEMA "compat" TO public"#
                .into(),
            ..valid.clone()
        },
        // (c) Several targets, or CASCADE, drop more than the one named view.
        CompatViewsPlan {
            drop_statements: vec![format!(r#"DROP VIEW "compat"."a", "compat"."{long}""#)],
            ..valid.clone()
        },
        CompatViewsPlan {
            drop_statements: vec![r#"DROP VIEW IF EXISTS "compat"."v" CASCADE"#.into()],
            ..valid.clone()
        },
    ];
    for plan in plans {
        let req =
            DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan.clone()));
        let err = dest.publish(&req).unwrap_err();
        assert!(
            matches!(&err, DestinationError::InvalidConfig(m) if m.contains("compat view")),
            "{plan:?}: {err:?}"
        );
    }
    assert!(pg.executed_verbs().is_empty());
    assert!(pg.committed_compat_views().is_empty());
    let req = DestinationPublishRequest::new("shop", &source).with_compat_views(Some(valid));
    assert_eq!(dest.publish(&req).unwrap().compat_views_applied, 1);
}

#[test]
fn postgres_refuses_blank_entries_nbsp_names_and_non_query_bodies_before_any_sql() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(pg.clone()))
        .route(&pg_spec("Analytics"))
        .unwrap();
    let valid = CompatViewsPlan {
        view_schema: "compat".into(),
        schema_statement: r#"CREATE SCHEMA IF NOT EXISTS "compat""#.into(),
        drop_statements: vec![r#"DROP VIEW IF EXISTS "compat"."v""#.into()],
        create_statements: vec![r#"CREATE VIEW "compat"."v" AS SELECT 1"#.into()],
        view_count: 1,
    };
    // PostgreSQL lexes U+00A0 as two identifier bytes, so this is one 64-byte name that
    // the server would truncate, not whitespace before a 62-byte one.
    let nbsp = format!("\u{a0}{}", "v".repeat(62));
    let mut plans = Vec::new();
    for blank in ["", "   ", "-- comment"] {
        plans.push(CompatViewsPlan {
            create_statements: vec![blank.into()],
            ..valid.clone()
        });
        plans.push(CompatViewsPlan {
            drop_statements: vec![blank.into()],
            ..valid.clone()
        });
    }
    plans.extend([
        CompatViewsPlan {
            create_statements: vec![r#"CREATE VIEW "compat"."v" AS 42"#.into()],
            ..valid.clone()
        },
        CompatViewsPlan {
            schema_statement: String::new(),
            ..valid.clone()
        },
        CompatViewsPlan {
            view_count: 2,
            ..valid.clone()
        },
        CompatViewsPlan {
            drop_statements: vec![format!(r#"DROP VIEW "compat".{nbsp}"#)],
            ..valid.clone()
        },
        CompatViewsPlan {
            create_statements: vec![format!(r#"CREATE VIEW "compat".{nbsp} AS SELECT 1"#)],
            ..valid.clone()
        },
        CompatViewsPlan {
            view_schema: "v".repeat(62),
            schema_statement: format!("CREATE SCHEMA {nbsp}"),
            drop_statements: vec![],
            create_statements: vec![],
            view_count: 0,
        },
    ]);
    for plan in plans {
        let req =
            DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan.clone()));
        let err = dest.publish(&req).unwrap_err();
        assert!(
            matches!(&err, DestinationError::InvalidConfig(m) if m.contains("compat view")),
            "{plan:?}: {err:?}"
        );
    }
    assert!(pg.executed_verbs().is_empty());
    assert!(pg.committed_compat_views().is_empty());
    for (id, body) in [
        ("paren", "(SELECT 1)"),
        ("cte", "WITH cte AS (SELECT 1) SELECT * FROM cte"),
    ] {
        let plan = CompatViewsPlan {
            create_statements: vec![format!(r#"CREATE VIEW "compat"."v" AS {body}"#)],
            ..valid.clone()
        };
        let req = DestinationPublishRequest::new("shop", &source)
            .with_publish_id(id)
            .with_compat_views(Some(plan));
        assert_eq!(dest.publish(&req).unwrap().compat_views_applied, 1);
    }
}

#[test]
fn postgres_skips_a_plain_drop_of_a_view_the_stale_sweep_dropped() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(pg.clone()))
        .route(&pg_spec("Analytics"))
        .unwrap();
    let req = DestinationPublishRequest::new("shop", &source);
    dest.publish(&req).unwrap();
    pg.seed_stale_compat_views(&[
        ("v_parent", None),
        ("v_child", Some("v_parent")),
        ("v_other", None),
    ]);
    let plan = CompatViewsPlan {
        view_schema: "compat".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS compat".into(),
        drop_statements: vec![
            r#"DROP VIEW "compat"."v_parent""#.into(),
            "DROP VIEW compat.never_existed".into(),
        ],
        create_statements: vec![
            "CREATE VIEW compat.v_parent AS SELECT order_id FROM analytics_shop.orders".into(),
        ],
        view_count: 1,
    };
    let receipt = dest
        .publish(
            &req.with_publish_id("second")
                .with_compat_views(Some(plan.clone())),
        )
        .unwrap();
    assert_eq!(receipt.compat_views_applied, 1);
    let ddl = pg.committed_compat_views();
    let dropped: Vec<_> = ddl
        .iter()
        .filter_map(|s| match &s.op {
            PostgresOp::DropStaleCompatView { view, .. } => Some(view.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(dropped, ["v_child", "v_other", "v_parent"]);
    assert_eq!(ddl[3].sql, r#"DROP VIEW IF EXISTS "compat"."v_parent""#);
    // The plan's plain drop of `v_parent` is skipped; an unrelated drop still runs.
    let plan_sql: Vec<_> = ddl[4..].iter().map(|s| s.sql.as_str()).collect();
    assert_eq!(
        plan_sql,
        [
            plan.drop_statements[1].as_str(),
            &plan.schema_statement,
            &plan.create_statements[0]
        ]
    );
}

#[test]
fn postgres_zero_view_plan_still_drops_stale_compat_views_before_the_swap() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(pg.clone()))
        .route(&pg_spec("Analytics"))
        .unwrap();
    let req = DestinationPublishRequest::new("shop", &source);
    dest.publish(&req).unwrap();
    let empty = CompatViewsPlan {
        view_schema: "shop_fivetran".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS shop_fivetran".into(),
        drop_statements: vec![],
        create_statements: vec![],
        view_count: 0,
    };
    let receipt = dest
        .publish(
            &req.clone()
                .with_publish_id("second")
                .with_compat_views(Some(empty.clone())),
        )
        .unwrap();
    assert_eq!(receipt.compat_views_applied, 0);
    // No view remains, so the schema is not created, yet stale views are still swept.
    assert_eq!(
        pg.committed_compat_views()
            .into_iter()
            .map(|s| s.op)
            .collect::<Vec<_>>(),
        [PostgresOp::FindStaleCompatViews {
            view_schema: "shop_fivetran".into(),
            schema: "analytics_shop".into(),
            tables: vec!["line_items".into(), "orders".into()],
        }]
    );
    assert!(!pg.committed_schemas().contains("shop_fivetran"));
    // Views beside the data tables may be the user's own, so a shared schema sweeps nothing.
    let shared = CompatViewsPlan {
        view_schema: "analytics_shop".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS analytics_shop".into(),
        ..empty
    };
    dest.publish(&req.with_publish_id("third").with_compat_views(Some(shared)))
        .unwrap();
    assert_eq!(pg.committed_compat_views().len(), 1);
}

fn bigquery_views() -> CompatViewsPlan {
    let statements: Vec<_> = ["orders", "line_items"].into_iter().map(|t| format!(
        "CREATE OR REPLACE VIEW `synthetic-proj.shop_fivetran.{t}` AS SELECT order_id FROM `synthetic-proj.shop.{t}`"
    )).collect();
    CompatViewsPlan {
        view_schema: "shop_fivetran".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS `synthetic-proj.shop_fivetran`".into(),
        drop_statements: vec![],
        create_statements: statements,
        view_count: 2,
    }
}

#[test]
fn bigquery_applies_regional_views_on_replay_and_fresh_publish() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_dest(&s, &bq);
    let plan = bigquery_views();
    replay_with_views(&mut dest, &source, &plan);
    assert!(!bq.datasets().contains_key("empty_views"));
    assert_eq!(bq.copy_jobs().len(), 2);
    let expected = [
        &plan.schema_statement,
        &plan.create_statements[0],
        &plan.create_statements[1],
    ]
    .repeat(3);
    let replace =
        DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan.clone()));
    assert_eq!(dest.publish(&replace).unwrap().compat_views_applied, 2);
    assert_eq!(bq.datasets()["shop_fivetran"], "us-central1");
    let queries = bq.ddl_queries();
    assert_eq!(queries.len(), expected.len());
    for ((project, location, sql), statement) in queries.iter().zip(expected) {
        assert_eq!(project, "synthetic-proj");
        assert_eq!(location, "us-central1");
        assert_eq!(sql, statement);
    }
}

fn snowflake_dest(snow: impl SnowflakeTransport + 'static) -> RoutedDestination {
    let config = serde_json::from_value(serde_json::json!({
        "account":"org-account","warehouse":"WH","database":"DATA","schema":"STAGE",
        "user_env":"SF_USER","oauth_token_env":"SF_BEARER"
    }))
    .unwrap();
    DestinationRouter::new(BTreeMap::from([
        ("SF_USER".into(), "publisher".into()),
        ("SF_BEARER".into(), "synthetic".into()),
    ]))
    .with_snowflake_transport(Box::new(snow))
    .route(&DestinationSpec::Snowflake(config))
    .unwrap()
}

#[test]
fn snowflake_applies_schema_then_view_on_replay_and_fresh_publish() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let snow = InMemorySnowflakeTransport::new();
    let mut dest = snowflake_dest(snow.clone());
    let plan = CompatViewsPlan {
        view_schema: "shop_fivetran".into(),
        schema_statement: r#"CREATE SCHEMA IF NOT EXISTS "DATA"."shop_fivetran""#.into(),
        drop_statements: vec![],
        create_statements: vec![r#"CREATE OR REPLACE VIEW "DATA"."shop_fivetran"."orders" AS SELECT "order_id" FROM "DATA"."STAGE"."orders""#.into()],
        view_count: 1,
    };
    replay_with_views(&mut dest, &source, &plan);
    assert_eq!(snow.batches(), 2);
    let replace =
        DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan.clone()));
    assert_eq!(dest.publish(&replace).unwrap().compat_views_applied, 1);
    assert_eq!(
        snow.compat_view_statements().iter().collect::<Vec<_>>(),
        [&plan.schema_statement, &plan.create_statements[0]].repeat(3)
    );
}

#[derive(Clone)]
struct FailViewOnce<T> {
    inner: T,
    sql: Option<String>,
}

impl<T> FailViewOnce<T> {
    fn check(&mut self, sql: &str) -> Result<(), TransportError> {
        if self.sql.as_deref() == Some(sql) {
            self.sql = None;
            return Err(TransportError::from_driver(&format!(
                "permission denied: {CUSTOMER} {sql}"
            )));
        }
        Ok(())
    }
}

impl SnowflakeTransport for FailViewOnce<InMemorySnowflakeTransport> {
    fn connect(
        &mut self,
        config: &SnowflakeConfig,
        auth: SnowflakeAuth<'_>,
    ) -> Result<(), TransportError> {
        self.inner.connect(config, auth)
    }

    fn execute(
        &mut self,
        statement: SnowflakeStatement<'_>,
    ) -> Result<Option<String>, TransportError> {
        if statement.is_commit() {
            assert_eq!(statement.sql.matches(" SWAP WITH ").count(), 2);
        }
        self.check(statement.sql)?;
        self.inner.execute(statement)
    }
}

impl BigQueryTransport for FailViewOnce<InMemoryBigQueryTransport> {
    fn run_ddl_query(
        &mut self,
        project: &str,
        location: &str,
        sql: &str,
    ) -> Result<(), TransportError> {
        self.check(sql)?;
        self.inner.run_ddl_query(project, location, sql)
    }

    fn ensure_dataset(
        &mut self,
        project: &str,
        location: &str,
        dataset: &str,
    ) -> Result<(), TransportError> {
        self.inner.ensure_dataset(project, location, dataset)
    }

    fn job(
        &mut self,
        project: &str,
        location: &str,
        id: &str,
    ) -> Result<Option<BigQueryJobRecord>, TransportError> {
        self.inner.job(project, location, id)
    }

    fn register_publish(
        &mut self,
        project: &str,
        location: &str,
        id: &str,
        record: &BigQueryJobRecord,
    ) -> Result<(), TransportError> {
        self.inner.register_publish(project, location, id, record)
    }

    fn create_table(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
    ) -> Result<u64, TransportError> {
        self.inner.create_table(project, dataset, table)
    }

    fn table_generation(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
    ) -> Result<Option<u64>, TransportError> {
        self.inner.table_generation(project, dataset, table)
    }

    fn run_load_job(&mut self, job: &BigQueryLoadJob, file: &Path) -> Result<u64, TransportError> {
        self.inner.run_load_job(job, file)
    }

    fn run_copy_job(&mut self, job: &BigQueryCopyJob) -> Result<(), TransportError> {
        self.inner.run_copy_job(job)
    }

    fn delete_table(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
        generation: u64,
    ) -> Result<(), TransportError> {
        self.inner.delete_table(project, dataset, table, generation)
    }

    fn table_row_count(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
    ) -> Result<u64, TransportError> {
        self.inner.table_row_count(project, dataset, table)
    }
}

fn verify_view_recovery(
    mut dest: RoutedDestination,
    req: DestinationPublishRequest,
    check_tables_and_read_ddl: impl Fn() -> Vec<String>,
) {
    let plan = req.compat_views.as_ref().unwrap();
    let err = dest.publish(&req).unwrap_err();
    assert_eq!(
        err,
        DestinationError::Transport(TransportFailure {
            operation: "apply_compat_views",
            code: TransportErrorCode::PermissionDenied,
        })
    );
    assert_error_clean(&err, &[CUSTOMER, "CREATE OR REPLACE VIEW", FAKE_KEY_LINE]);
    let mut ddl = vec![
        plan.schema_statement.clone(),
        plan.create_statements[0].clone(),
    ];
    assert_eq!(check_tables_and_read_ddl(), ddl);

    let replay = dest.publish(&req).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.publish_id, req.publish_id);
    assert_eq!(replay.rows_exported, 10);
    assert_eq!(
        replay.table_outcomes,
        BTreeMap::from([
            ("line_items".into(), "already_committed".into()),
            ("orders".into(), "already_committed".into()),
        ])
    );
    assert_eq!(replay.compat_views_applied, 2);
    ddl.push(plan.schema_statement.clone());
    ddl.extend_from_slice(&plan.create_statements);
    assert_eq!(check_tables_and_read_ddl(), ddl);
}

#[test]
fn bigquery_second_view_failure_replays_ddl_without_repeating_appends() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let plan = bigquery_views();
    let dest = bq_dest(
        &s,
        &FailViewOnce {
            inner: bq.clone(),
            sql: Some(plan.create_statements[1].clone()),
        },
    );
    let req = DestinationPublishRequest::new("shop", &source)
        .with_write_mode(WriteMode::Append)
        .with_compat_views(Some(plan));
    verify_view_recovery(dest, req, || {
        assert_eq!((bq.jobs().len(), bq.copy_jobs().len()), (2, 2));
        assert_eq!(bq.tables().len(), 2);
        assert_eq!((bq_rows(&bq, "orders"), bq_rows(&bq, "line_items")), (4, 6));
        bq.ddl_queries()
            .into_iter()
            .map(|(_, _, sql)| sql)
            .collect()
    });
}

#[test]
fn snowflake_second_view_failure_replays_ddl_after_table_swaps() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let snow = InMemorySnowflakeTransport::new();
    let plan = CompatViewsPlan {
        view_schema: "shop_fivetran".into(),
        schema_statement: r#"CREATE SCHEMA IF NOT EXISTS "DATA"."shop_fivetran""#.into(),
        drop_statements: vec![],
        create_statements: ["orders", "line_items"].into_iter().map(|table| format!(
            r#"CREATE OR REPLACE VIEW "DATA"."shop_fivetran"."{table}" AS SELECT "order_id" FROM "DATA"."STAGE"."{table}""#
        )).collect(),
        view_count: 2,
    };
    let dest = snowflake_dest(FailViewOnce {
        inner: snow.clone(),
        sql: Some(plan.create_statements[1].clone()),
    });
    let req = DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan));
    verify_view_recovery(dest, req, || {
        assert_eq!(snow.batches(), 2);
        assert_eq!(
            snow.tables(),
            BTreeMap::from([
                (r#""DATA"."STAGE"."line_items""#.into(), 6),
                (r#""DATA"."STAGE"."orders""#.into(), 4),
            ])
        );
        snow.compat_view_statements()
    });
}

fn read_json(path: impl AsRef<Path>) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn verify_orders_part(path: &Path, rows: i64, amount: &str) {
    let reader = duckdb::Connection::open_in_memory().unwrap();
    let part = format!(
        "read_parquet({}, hive_partitioning = false)",
        common::sql_path(path)
    );
    let columns = reader
        .prepare(&format!("DESCRIBE SELECT * FROM {part}"))
        .unwrap()
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        columns,
        [
            ("order_id".into(), "INTEGER".into()),
            ("customer".into(), "VARCHAR".into()),
            ("amount".into(), "DECIMAL(12,2)".into()),
            ("ordered_at".into(), "TIMESTAMP".into()),
        ]
    );
    let totals: (i64, i64, String) = reader
        .query_row(
            &format!("SELECT count(*), count(DISTINCT order_id), sum(amount)::VARCHAR FROM {part}"),
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(totals, (rows, rows, amount.into()));
}

#[test]
fn independent_parquet_reader_checks_manifest_part_schema_rows_and_money() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let lake = s.root.join("lake");
    let config =
        serde_json::from_value(json!({"base_uri": format!("file://{}", lake.display())})).unwrap();
    let mut dest = DestinationRouter::new(BTreeMap::new())
        .route(&DestinationSpec::ParquetLake(config))
        .unwrap();
    let req = DestinationPublishRequest::new("shop", &source)
        .with_tables(["orders"])
        .with_publish_id("batch-1");
    dest.publish(&req).unwrap();

    let manifest = read_json(lake.join("shop/_archway_manifests/batch-1.json"));
    assert_eq!(manifest["schema"], "archway.parquet-manifest/1");
    assert_eq!(manifest["publish_id"], "batch-1");
    assert_eq!(manifest["tables"].as_array().unwrap().len(), 1);
    let part = &manifest["tables"][0];
    assert_eq!(part["table"], "orders");
    assert_eq!(part["rows"], 4);
    let path = Path::new(
        part["uri"]
            .as_str()
            .unwrap()
            .strip_prefix("file://")
            .unwrap(),
    );
    assert!(path.starts_with(lake.join("shop/orders")));
    verify_orders_part(path, 4, "153.75");
}

/// Avro object container reader written from the Avro 1.11 spec. It decodes every record
/// against the writer schema embedded in the file header and rejects malformed input.
struct AvroCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

type AvroResult<T> = Result<T, String>;

impl<'a> AvroCursor<'a> {
    fn take(&mut self, n: usize) -> AvroResult<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|end| *end <= self.bytes.len());
        let end = end.ok_or_else(|| format!("Avro data truncated at byte {}", self.pos))?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn long(&mut self) -> AvroResult<i64> {
        let mut zigzag = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.take(1)?[0];
            // The tenth byte holds bit 63 only: more payload or a continuation overflows.
            if shift == 63 && byte > 0x01 {
                return Err("Avro varint overflows 64 bits".into());
            }
            zigzag |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok((zigzag >> 1) as i64 ^ -((zigzag & 1) as i64));
            }
        }
        Err("Avro varint overflows 64 bits".into())
    }

    fn len(&mut self) -> AvroResult<usize> {
        let n = self.long()?;
        usize::try_from(n).map_err(|_| format!("negative Avro length {n}"))
    }

    fn string(&mut self) -> AvroResult<String> {
        let n = self.len()?;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|e| e.to_string())
    }

    fn block_count(&mut self) -> AvroResult<usize> {
        let count = self.long()?;
        if count < 0 {
            self.long()?;
        }
        usize::try_from(count.unsigned_abs()).map_err(|e| e.to_string())
    }

    fn blocks(&mut self, mut item: impl FnMut(&mut Self) -> AvroResult<()>) -> AvroResult<()> {
        loop {
            let count = self.block_count()?;
            if count == 0 {
                return Ok(());
            }
            for _ in 0..count {
                item(self)?;
            }
        }
    }

    fn datum(&mut self, schema: &Value) -> AvroResult<Value> {
        let unsupported = || format!("unsupported Avro schema {schema}");
        let ty = match schema {
            Value::Array(branches) => {
                let branch = self.len()?;
                let branch = branches
                    .get(branch)
                    .ok_or("Avro union branch out of range")?;
                return self.datum(branch);
            }
            Value::Object(object) => object.get("type").ok_or_else(unsupported)?,
            primitive => primitive,
        };
        Ok(match ty.as_str() {
            Some("null") => Value::Null,
            Some("boolean") => match self.take(1)?[0] {
                0 => json!(false),
                1 => json!(true),
                other => return Err(format!("Avro boolean byte {other}")),
            },
            Some("int" | "long") => json!(self.long()?),
            Some("float") => json!(f32::from_le_bytes(self.take(4)?.try_into().unwrap())),
            Some("double") => json!(f64::from_le_bytes(self.take(8)?.try_into().unwrap())),
            Some("string") => json!(self.string()?),
            Some("bytes") => {
                let n = self.len()?;
                json!(self.take(n)?)
            }
            Some("fixed") => {
                let size = schema["size"].as_u64().ok_or_else(unsupported)?;
                json!(self.take(size as usize)?)
            }
            Some("enum") => {
                let symbol = self.len()?;
                let symbol = schema["symbols"].get(symbol);
                symbol.ok_or("Avro enum symbol out of range")?.clone()
            }
            Some("record") => {
                let mut record = serde_json::Map::new();
                for field in schema["fields"].as_array().ok_or_else(unsupported)? {
                    let name = field["name"].as_str().ok_or_else(unsupported)?;
                    record.insert(name.into(), self.datum(&field["type"])?);
                }
                Value::Object(record)
            }
            Some("array") => {
                let mut items = Vec::new();
                self.blocks(|r| {
                    items.push(r.datum(&schema["items"])?);
                    Ok(())
                })?;
                Value::Array(items)
            }
            Some("map") => {
                let mut entries = serde_json::Map::new();
                self.blocks(|r| {
                    let key = r.string()?;
                    entries.insert(key, r.datum(&schema["values"])?);
                    Ok(())
                })?;
                Value::Object(entries)
            }
            _ if !ty.is_string() => self.datum(ty)?,
            _ => return Err(unsupported()),
        })
    }
}

fn decode_avro_ocf(bytes: &[u8]) -> AvroResult<(BTreeMap<String, String>, Vec<Value>)> {
    let mut r = AvroCursor { bytes, pos: 0 };
    if r.take(4)? != b"Obj\x01" {
        return Err("not an Avro object container file".into());
    }
    let mut meta = BTreeMap::new();
    r.blocks(|r| {
        let key = r.string()?;
        let value = r.string()?;
        meta.insert(key, value);
        Ok(())
    })?;
    let sync = r.take(16)?;
    let codec = meta.get("avro.codec").map_or("null", String::as_str);
    if codec != "null" {
        return Err(format!("unsupported Avro codec {codec}"));
    }
    let schema = meta
        .get("avro.schema")
        .ok_or("Avro file without a schema")?;
    let schema: Value = serde_json::from_str(schema).map_err(|e| e.to_string())?;
    let mut records = Vec::new();
    while r.pos < bytes.len() {
        let count = r.len()?;
        let size = r.len()?;
        // Decode inside the declared block only, so a wrong size cannot borrow bytes
        // from the sync marker or the next block.
        let mut block = AvroCursor {
            bytes: r.take(size)?,
            pos: 0,
        };
        for _ in 0..count {
            records.push(block.datum(&schema)?);
        }
        if block.pos != size {
            return Err(format!(
                "Avro block declares {size} bytes but its {count} records use {}",
                block.pos
            ));
        }
        if r.take(16)? != sync {
            return Err("Avro sync marker mismatch".into());
        }
    }
    Ok((meta, records))
}

fn read_avro_ocf(path: &Path) -> (BTreeMap<String, String>, Vec<Value>) {
    decode_avro_ocf(&fs::read(path).unwrap()).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn local_path(uri: &Value) -> PathBuf {
    let path = uri.as_str().unwrap().strip_prefix("file://").unwrap();
    assert!(!path.contains('%'), "percent-encoded URI {path}");
    path.into()
}

/// One snapshot as a standard Iceberg v2 reader resolves it, with no Archway metadata.
#[derive(Debug)]
struct StandardSnapshot {
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    operation: String,
    field_ids: String,
    data_files: Vec<PathBuf>,
    manifest_records: i64,
}

fn metadata_versions(table: &Path) -> Vec<u64> {
    let mut versions: Vec<u64> = fs::read_dir(table.join("metadata"))
        .unwrap()
        .filter_map(|e| {
            let name = e.unwrap().file_name().into_string().unwrap();
            name.strip_prefix('v')?
                .strip_suffix(".metadata.json")?
                .parse()
                .ok()
        })
        .collect();
    versions.sort_unstable();
    versions
}

fn version_hint(table: &Path) -> u64 {
    fs::read_to_string(table.join("metadata/version-hint.text"))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

/// The data files one manifest contributes to its snapshot: entries that are `EXISTING`
/// (0) or `ADDED` (1). A `DELETED` (2) entry names a file the snapshot no longer holds.
fn live_data_files(manifest: &Path) -> Vec<Value> {
    let (_, entries) = read_avro_ocf(manifest);
    entries
        .into_iter()
        .filter(|entry| entry["status"] != 2)
        .map(|mut entry| entry["data_file"].take())
        .collect()
}

fn standard_snapshot(table: &Path, version: u64, snapshot_id: Option<i64>) -> StandardSnapshot {
    let metadata = read_json(table.join(format!("metadata/v{version}.metadata.json")));
    assert_eq!(metadata["format-version"], 2);
    let snapshot_id =
        snapshot_id.unwrap_or_else(|| metadata["current-snapshot-id"].as_i64().unwrap());
    let snapshot = metadata["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == snapshot_id)
        .unwrap();
    let schema = metadata["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["schema-id"] == snapshot["schema-id"])
        .unwrap();
    let field_ids = schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| format!("{}={}", f["id"], f["name"].as_str().unwrap()))
        .collect::<Vec<_>>()
        .join(",");
    let (_, manifests) = read_avro_ocf(&local_path(&snapshot["manifest-list"]));
    let mut data_files = Vec::new();
    let mut manifest_records = 0;
    for manifest in &manifests {
        assert_eq!(
            manifest["content"], 0,
            "this reader applies no delete files"
        );
        for file in live_data_files(&local_path(&manifest["manifest_path"])) {
            assert_eq!(file["content"], 0);
            assert!(
                file["file_format"]
                    .as_str()
                    .unwrap()
                    .eq_ignore_ascii_case("parquet")
            );
            data_files.push(local_path(&file["file_path"]));
            manifest_records += file["record_count"].as_i64().unwrap();
        }
    }
    StandardSnapshot {
        snapshot_id,
        parent_snapshot_id: snapshot["parent-snapshot-id"].as_i64(),
        operation: snapshot["summary"]["operation"].as_str().unwrap().into(),
        field_ids,
        data_files,
        manifest_records,
    }
}

fn parquet_field_ids(path: &Path) -> String {
    common::scalar_string(&format!(
        "SELECT string_agg(field_id || '=' || name, ',' ORDER BY field_id)
         FROM parquet_schema({}) WHERE field_id IS NOT NULL",
        common::sql_path(path)
    ))
}

fn assert_orders_snapshot(snap: &StandardSnapshot, table: &Path, rows: i64, amount: &str) {
    const FIELD_IDS: &str = "1=order_id,2=customer,3=amount,4=ordered_at";
    assert_eq!(snap.field_ids, FIELD_IDS);
    assert_eq!(snap.manifest_records, rows);
    let [part] = snap.data_files.as_slice() else {
        panic!("one data file per snapshot: {:?}", snap.data_files);
    };
    assert!(part.starts_with(table.join("data")), "{}", part.display());
    assert_eq!(parquet_field_ids(part), FIELD_IDS);
    verify_orders_part(part, rows, amount);
}

fn avro_long(out: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    while zigzag >= 0x80 {
        out.push(zigzag as u8 | 0x80);
        zigzag >>= 7;
    }
    out.push(zigzag as u8);
}

fn avro_string(out: &mut Vec<u8>, value: &str) {
    avro_long(out, value.len() as i64);
    out.extend_from_slice(value.as_bytes());
}

const SYNTHETIC_SYNC: [u8; 16] = *b"synthetic-sync-0";

/// One manifest entry as the Iceberg v2 `manifest_entry` fields this reader uses:
/// `(status, file_path, record_count)`.
type SyntheticEntry = (i64, &'static str, i64);

const SYNTHETIC_ENTRIES: [SyntheticEntry; 3] = [
    (0, "file:///synthetic/data/existing.parquet", 4),
    (1, "file:///synthetic/data/added.parquet", 1),
    (2, "file:///synthetic/data/deleted.parquet", 100),
];

fn synthetic_entry(out: &mut Vec<u8>, (status, file_path, record_count): SyntheticEntry) {
    avro_long(out, status);
    avro_long(out, 1); // snapshot_id: the `long` branch of ["null", "long"]
    avro_long(out, 7_001);
    avro_long(out, 0); // data_file.content
    avro_string(out, file_path);
    avro_string(out, "PARQUET");
    avro_long(out, record_count);
}

/// A manifest as an Avro object container file, one block per slice of `blocks`. Built
/// with its own encoder, not the publisher's.
fn synthetic_manifest(blocks: &[&[SyntheticEntry]]) -> Vec<u8> {
    let schema = json!({"type": "record", "name": "manifest_entry", "fields": [
        {"name": "status", "type": "int", "field-id": 0},
        {"name": "snapshot_id", "type": ["null", "long"], "field-id": 1},
        {"name": "data_file", "field-id": 2, "type": {"type": "record", "name": "r2", "fields": [
            {"name": "content", "type": "int", "field-id": 134},
            {"name": "file_path", "type": "string", "field-id": 100},
            {"name": "file_format", "type": "string", "field-id": 101},
            {"name": "record_count", "type": "long", "field-id": 103},
        ]}},
    ]});
    let mut out = b"Obj\x01".to_vec();
    avro_long(&mut out, 2);
    avro_string(&mut out, "avro.schema");
    avro_string(&mut out, &schema.to_string());
    avro_string(&mut out, "avro.codec");
    avro_string(&mut out, "null");
    avro_long(&mut out, 0);
    out.extend_from_slice(&SYNTHETIC_SYNC);
    for entries in blocks {
        let mut block = Vec::new();
        entries.iter().for_each(|e| synthetic_entry(&mut block, *e));
        avro_long(&mut out, entries.len() as i64);
        avro_long(&mut out, block.len() as i64);
        out.extend_from_slice(&block);
        out.extend_from_slice(&SYNTHETIC_SYNC);
    }
    out
}

#[test]
fn manifest_reader_keeps_existing_and_added_entries_and_drops_deleted_ones() {
    let [existing, added, deleted] = SYNTHETIC_ENTRIES;
    let bytes = synthetic_manifest(&[&[existing], &[added, deleted]]);
    let (meta, entries) = decode_avro_ocf(&bytes).unwrap();
    assert_eq!(meta["avro.codec"], "null");
    assert_eq!(
        entries
            .iter()
            .map(|e| (
                e["status"].as_i64().unwrap(),
                e["snapshot_id"].as_i64().unwrap()
            ))
            .collect::<Vec<_>>(),
        [(0, 7_001), (1, 7_001), (2, 7_001)]
    );

    let s = scratch();
    let manifest = s.root.join("synthetic-m0.avro");
    fs::write(&manifest, &bytes).unwrap();
    let live = live_data_files(&manifest);
    let paths: Vec<&str> = live
        .iter()
        .map(|f| f["file_path"].as_str().unwrap())
        .collect();
    assert_eq!(paths, [existing.1, added.1]);
    let records: i64 = live
        .iter()
        .map(|f| f["record_count"].as_i64().unwrap())
        .sum();
    assert_eq!(
        records, 5,
        "the deleted entry's 100 records are not counted"
    );
    assert!(live.iter().all(|f| f["file_format"] == "PARQUET"));
}

#[test]
fn avro_varints_reject_an_overflowing_tenth_byte() {
    let long = |bytes: &[u8]| AvroCursor { bytes, pos: 0 }.long();
    let nine = [0xff; 9];
    // Ten bytes reach bit 63: i64::MIN and i64::MAX are the two largest encodings.
    let min = [&nine[..], &[0x01]].concat();
    let max = [&[0xfe][..], &nine[1..], &[0x01]].concat();
    for (bytes, value) in [(&min, i64::MIN), (&max, i64::MAX)] {
        assert_eq!(long(bytes), Ok(value));
        let mut encoded = Vec::new();
        avro_long(&mut encoded, value);
        assert_eq!(&encoded, bytes);
    }
    for tenth in [0x02, 0x7f, 0x80, 0x81, 0xff] {
        let result = long(&[&nine[..], &[tenth, 0x00]].concat());
        assert_eq!(
            result,
            Err("Avro varint overflows 64 bits".into()),
            "{tenth:#04x}"
        );
    }
    assert!(long(&nine).unwrap_err().contains("truncated"));

    // The same check guards a block header inside a container file.
    let mut file = synthetic_manifest(&[]);
    file.extend_from_slice(&[&nine[..], &[0x02]].concat());
    assert_eq!(
        decode_avro_ocf(&file).unwrap_err(),
        "Avro varint overflows 64 bits"
    );
}

#[test]
fn avro_container_rejects_a_corrupt_sync_marker_and_an_inconsistent_block_size() {
    let [existing, added, deleted] = SYNTHETIC_ENTRIES;
    let valid = synthetic_manifest(&[&[existing], &[added, deleted]]);
    assert_eq!(decode_avro_ocf(&valid).unwrap().1.len(), 3);

    // Flip one bit of the marker that closes the last block, then of the first block's.
    let mut corrupt = valid.clone();
    *corrupt.last_mut().unwrap() ^= 0x01;
    assert_eq!(
        decode_avro_ocf(&corrupt).unwrap_err(),
        "Avro sync marker mismatch"
    );
    let one_block = synthetic_manifest(&[&[existing]]);
    let mut corrupt = valid.clone();
    corrupt[one_block.len() - 16] ^= 0x80;
    assert_eq!(
        decode_avro_ocf(&corrupt).unwrap_err(),
        "Avro sync marker mismatch"
    );

    // A block whose declared byte size disagrees with its records, in both directions.
    let mut record = Vec::new();
    synthetic_entry(&mut record, existing);
    let header = synthetic_manifest(&[]);
    for (declared, extra) in [(record.len() + 3, 3), (record.len() - 3, 0)] {
        let mut file = header.clone();
        avro_long(&mut file, 1);
        avro_long(&mut file, declared as i64);
        file.extend_from_slice(&record);
        file.extend_from_slice(&vec![0; extra]);
        file.extend_from_slice(&SYNTHETIC_SYNC);
        let error = decode_avro_ocf(&file).unwrap_err();
        assert!(
            error.contains("Avro block declares") || error.contains("truncated"),
            "{declared}: {error}"
        );
    }
    // A declared size larger than the file is refused before any record is read.
    let mut file = header.clone();
    avro_long(&mut file, 1);
    avro_long(&mut file, i64::MAX);
    file.extend_from_slice(&record);
    assert!(decode_avro_ocf(&file).unwrap_err().contains("truncated"));

    let mut truncated = valid.clone();
    truncated.truncate(valid.len() - 1);
    assert!(
        decode_avro_ocf(&truncated)
            .unwrap_err()
            .contains("truncated")
    );
    assert_eq!(
        decode_avro_ocf(b"Obj\x02rest").unwrap_err(),
        "not an Avro object container file"
    );
}

#[test]
fn standard_iceberg_reader_traverses_avro_manifests_with_time_travel_and_a_faulted_publish() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let warehouse = s.root.join("warehouse");
    let mut dest = DestinationRouter::new(BTreeMap::new())
        .route(&DestinationSpec::Iceberg {
            catalog_uri: String::new(),
            warehouse: format!("file://{}", warehouse.display()),
            credential_env: "ICEBERG_TOKEN".into(),
        })
        .unwrap();
    let req = DestinationPublishRequest::new("shop", &source).with_tables(["orders"]);
    let receipt = dest.publish(&req).unwrap();
    let local = capabilities_for_spec(&local_iceberg_spec(&warehouse));
    assert_eq!(receipt.destination_capabilities, Some(local.clone()));
    assert_eq!(
        (local.atomicity_scope, local.supports_idempotent_retry),
        ("per_table_version_hint_and_namespace_commit", false)
    );
    common::exec(&source, "INSERT INTO orders VALUES (5, NULL, 1.25, NULL)");
    let second = dest
        .publish(&req.clone().with_publish_id("batch-2"))
        .unwrap();
    assert_eq!(second.destination_capabilities, Some(local));

    let orders = warehouse.join("shop/orders");
    assert_eq!(metadata_versions(&orders), [1, 2]);
    assert_eq!(version_hint(&orders), 2);
    let current = standard_snapshot(&orders, 2, None);
    assert_eq!(current.operation, "overwrite");
    assert_orders_snapshot(&current, &orders, 5, "155.00");
    // Time travel: the first snapshot through the current metadata, then through the
    // first metadata file, where it is the current snapshot.
    let first_id = current.parent_snapshot_id.unwrap();
    let first = standard_snapshot(&orders, 2, Some(first_id));
    assert_eq!(
        (first.operation.as_str(), first.parent_snapshot_id),
        ("append", None)
    );
    assert_orders_snapshot(&first, &orders, 4, "153.75");
    assert_ne!(first.data_files, current.data_files);
    let historical = standard_snapshot(&orders, 1, None);
    assert_eq!(historical.snapshot_id, first_id);
    assert_eq!(historical.data_files, first.data_files);
    assert_orders_snapshot(&historical, &orders, 4, "153.75");

    // A publish interrupted before its commit point leaves the version hint on the
    // committed metadata, so a reader that follows the hint still sees batch-2 intact.
    common::exec(
        &source,
        "INSERT INTO orders VALUES (6, 'synthetic-f', 2.00, NULL)",
    );
    let faulted = IcebergParquetDestination::local(&warehouse)
        .unwrap()
        .with_fault_point(IcebergFaultPoint::BeforeNamespaceCommit)
        .publish(&req.clone().with_publish_id("batch-3"));
    assert!(faulted.is_err());
    assert_eq!(version_hint(&orders), 2);
    let after_fault = standard_snapshot(&orders, version_hint(&orders), None);
    assert_eq!(after_fault.snapshot_id, current.snapshot_id);
    assert_eq!(after_fault.data_files, current.data_files);
    assert_orders_snapshot(&after_fault, &orders, 5, "155.00");
    // The interrupted publish does leave its uncommitted metadata file behind. A reader
    // that takes the highest metadata version instead of the hint would read it.
    assert_eq!(metadata_versions(&orders), [1, 2, 3]);
    let orphan = standard_snapshot(&orders, 3, None);
    assert_eq!(orphan.parent_snapshot_id, Some(current.snapshot_id));
    assert_eq!(orphan.manifest_records, 6);

    // The next publish commits past the orphan and the hint follows it.
    dest.publish(&req.with_publish_id("batch-4")).unwrap();
    assert_eq!(metadata_versions(&orders), [1, 2, 3, 4]);
    assert_eq!(version_hint(&orders), 4);
    let recovered = standard_snapshot(&orders, 4, None);
    assert_eq!(recovered.parent_snapshot_id, Some(current.snapshot_id));
    assert_orders_snapshot(&recovered, &orders, 6, "157.00");
}

/// `(kind, atomicity_scope, visible_steps, recovery_mode, idempotent retry, compat views)`
/// as the atomicity matrix in docs/destinations.md describes each destination.
type Capabilities = (
    &'static str,
    &'static str,
    &'static [&'static str],
    &'static str,
    bool,
    bool,
);

/// `(atomicity_scope, visible_steps, recovery_mode)` of an Iceberg REST catalog.
const REMOTE_ICEBERG: (&str, &[&str], &str) = (
    "per_table_rest_commit_with_journal",
    &[
        "namespace_created_if_missing",
        "empty_table_created_if_missing",
        "parquet_and_manifest_upload_per_table",
        "durable_journal_entry_per_table",
        "rest_catalog_commit_per_table",
    ],
    "journal_and_snapshot_history_reconciliation",
);

fn local_iceberg_spec(warehouse: &Path) -> DestinationSpec {
    DestinationSpec::Iceberg {
        catalog_uri: String::new(),
        warehouse: format!("file://{}", warehouse.display()),
        credential_env: "ICEBERG_TOKEN".into(),
    }
}

fn remote_iceberg_spec(catalog_uri: &str) -> DestinationSpec {
    DestinationSpec::Iceberg {
        catalog_uri: catalog_uri.into(),
        warehouse: "s3://synthetic-lake/warehouse".into(),
        credential_env: "ICEBERG_TOKEN".into(),
    }
}

const CAPABILITIES: [Capabilities; 8] = [
    (
        "duckdb",
        "resident_database_no_swap",
        &["resident_tables_reported"],
        "rerun_publish",
        true,
        false,
    ),
    (
        "postgres",
        "single_transaction_tables_and_views",
        &["tables_views_and_journal_commit"],
        "rolled_back_retry_same_publish_id",
        true,
        true,
    ),
    (
        "bigquery",
        "per_table_load_then_views",
        &["table_copy_per_table", "dataset_and_view_statements"],
        "retry_same_publish_id",
        true,
        true,
    ),
    (
        "snowflake",
        "staged_copy_then_views",
        &[
            "replacement_swap_per_table",
            "append_and_journal_transaction",
            "view_statements",
        ],
        "retry_same_publish_id",
        true,
        true,
    ),
    (
        "clickhouse",
        "data_and_journal_separate_commits",
        &["table_exchange_or_insert", "journal_entry_per_table"],
        "inspect_destination_then_retry_same_publish_id",
        false,
        false,
    ),
    (
        "iceberg",
        "per_table_version_hint_and_namespace_commit",
        &[
            "data_and_metadata_files",
            "namespace_commit_pointer",
            "version_hint_per_table",
        ],
        "next_publish_rolls_forward_version_hints",
        false,
        false,
    ),
    (
        "ducklake",
        "single_catalog_transaction",
        &["immutable_data_files", "catalog_snapshot_transaction"],
        "retry_publish",
        false,
        false,
    ),
    (
        "parquet_lake",
        "immutable_publish_manifest",
        &["parquet_parts", "publish_manifest"],
        "retry_same_publish_id_unreferenced_parts_may_remain",
        true,
        false,
    ),
];

#[test]
fn every_destination_kind_reports_its_documented_capabilities() {
    let docs = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/destinations.md"),
    )
    .unwrap();
    assert_eq!(CAPABILITIES.map(|c| c.0), DESTINATION_KINDS);
    for (kind, atomicity_scope, visible_steps, recovery_mode, retry, views) in CAPABILITIES {
        let capabilities = capabilities_for_kind(kind);
        assert_eq!(
            capabilities,
            DestinationCapabilities {
                atomicity_scope,
                visible_steps: visible_steps.to_vec(),
                recovery_mode,
                supports_idempotent_retry: retry,
                supports_compat_views: views,
            },
            "{kind}"
        );
        assert_eq!(
            serde_json::to_value(&capabilities).unwrap(),
            json!({"atomicity_scope": atomicity_scope, "visible_steps": visible_steps,
                   "recovery_mode": recovery_mode, "supports_idempotent_retry": retry,
                   "supports_compat_views": views}),
            "{kind}"
        );
        let steps: Vec<String> = visible_steps.iter().map(|s| format!("`{s}`")).collect();
        let label = match kind {
            "iceberg" => "`iceberg` (local filesystem catalog)".to_owned(),
            kind => format!("`{kind}`"),
        };
        let row = format!(
            "| {label} | `{atomicity_scope}` | {} | `{recovery_mode}` | {retry} | {views} |",
            steps.join(", ")
        );
        assert!(docs.contains(&row), "docs/destinations.md lacks {row}");
    }
    assert_eq!(
        capabilities_for_kind("parquet"),
        capabilities_for_kind("parquet_lake")
    );
    let (atomicity_scope, visible_steps, recovery_mode) = REMOTE_ICEBERG;
    let remote = remote_iceberg_capabilities();
    assert_eq!(
        remote,
        DestinationCapabilities {
            atomicity_scope,
            visible_steps: visible_steps.to_vec(),
            recovery_mode,
            supports_idempotent_retry: true,
            supports_compat_views: false,
        }
    );
    let steps: Vec<String> = visible_steps.iter().map(|s| format!("`{s}`")).collect();
    let row = format!(
        "| `iceberg` (remote REST catalog) | `{atomicity_scope}` | {} | `{recovery_mode}` | true | false |",
        steps.join(", ")
    );
    assert!(docs.contains(&row), "docs/destinations.md lacks {row}");
    assert!(docs.contains(
        "| `iceberg` (local filesystem catalog) | `per_table_version_hint_and_namespace_commit` |"
    ));
    // Only the publishers that take `apply_compat_views` claim compatibility views.
    let with_views: Vec<&str> = DESTINATION_KINDS
        .into_iter()
        .filter(|kind| capabilities_for_kind(kind).supports_compat_views)
        .collect();
    assert_eq!(with_views, ["postgres", "bigquery", "snowflake"]);
    let unknown = capabilities_for_kind("mystery");
    assert_eq!(
        (unknown.atomicity_scope, unknown.supports_idempotent_retry),
        ("unknown", false)
    );
    assert!(unknown.visible_steps.is_empty() && !unknown.supports_compat_views);
}

#[test]
fn iceberg_capabilities_follow_the_catalog_the_spec_names() {
    let local = capabilities_for_kind("iceberg");
    let remote = remote_iceberg_capabilities();
    assert_ne!(local, remote);
    for spec in [
        local_iceberg_spec(Path::new("/synthetic/warehouse")),
        DestinationSpec::Iceberg {
            catalog_uri: "file:///synthetic/warehouse".into(),
            warehouse: "/synthetic/warehouse".into(),
            credential_env: "ICEBERG_TOKEN".into(),
        },
    ] {
        assert_eq!(capabilities_for_spec(&spec), local, "{spec:?}");
    }
    for catalog in [
        "https://catalog.example.invalid/api",
        "http://127.0.0.1:8181",
        // URL schemes are case-insensitive, and manifest validation keeps the URI as written.
        "HTTPS://catalog.example.com/api",
        "HttpS://catalog.example.com/api",
        "HTTP://127.0.0.1:8181",
    ] {
        let capabilities = capabilities_for_spec(&remote_iceberg_spec(catalog));
        assert_eq!(capabilities, remote, "{catalog}");
        assert!(capabilities.supports_idempotent_retry);
    }
    // Every other spec reports its kind.
    for spec in [pg_spec("analytics"), bq_spec("synthetic-proj", "US")] {
        assert_eq!(
            capabilities_for_spec(&spec),
            capabilities_for_kind(spec.kind())
        );
    }
}

#[test]
fn publish_receipts_carry_the_capabilities_of_their_destination() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let req = DestinationPublishRequest::new("shop", &source).with_tables(["orders"]);
    let mut router = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(InMemoryPostgresTransport::new()));
    let duckdb = DestinationSpec::DuckDb {
        raw_subdir: "duckdb".into(),
        analytics_subdir: "analytics".into(),
    };
    let iceberg = local_iceberg_spec(&s.root.join("warehouse"));
    let receipts = [duckdb, pg_spec("analytics"), iceberg].map(|spec| {
        let receipt = router.route(&spec).unwrap().publish(&req).unwrap();
        assert_eq!(receipt.destination_kind, spec.kind());
        (spec, receipt)
    });

    for (spec, receipt) in receipts {
        let kind = receipt.destination_kind.clone();
        let expected = capabilities_for_spec(&spec);
        assert_eq!(expected, capabilities_for_kind(&kind), "{kind}");
        assert_eq!(
            receipt.destination_capabilities,
            Some(expected.clone()),
            "{kind}"
        );
        let json = serde_json::to_value(&receipt).unwrap();
        assert_eq!(json["schema"], "archway.destination-publish/1");
        assert_eq!(
            json["destination_capabilities"],
            serde_json::to_value(&expected).unwrap()
        );
        // A journaled receipt reads back unchanged.
        let journaled: DestinationPublishReceipt = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(journaled, receipt);

        // A receipt journaled before capabilities existed still reads, and is completed
        // from its destination.
        let mut legacy = json.clone();
        legacy
            .as_object_mut()
            .unwrap()
            .remove("destination_capabilities");
        let legacy: DestinationPublishReceipt = serde_json::from_value(legacy).unwrap();
        assert_eq!(legacy.destination_capabilities, None);
        assert_eq!(legacy.with_capabilities_for_spec(&spec), receipt);

        // Capabilities this version does not define are dropped, not trusted.
        let mut foreign = json.clone();
        foreign["destination_capabilities"]["atomicity_scope"] = json!("fully_atomic");
        let foreign: DestinationPublishReceipt = serde_json::from_value(foreign).unwrap();
        assert_eq!(foreign.destination_capabilities, None);

        // A remote Iceberg receipt keeps its own capabilities through a journal.
        if kind == "iceberg" {
            let remote = remote_iceberg_spec("https://catalog.example.invalid/api");
            let remote = receipt.clone().with_capabilities_for_spec(&remote);
            assert_eq!(
                remote.destination_capabilities,
                Some(remote_iceberg_capabilities())
            );
            let journaled: DestinationPublishReceipt =
                serde_json::from_value(serde_json::to_value(&remote).unwrap()).unwrap();
            assert_eq!(journaled, remote);
        }
    }
}

/// Replays receipts journaled before capabilities were recorded: every receipt it
/// returns has `destination_capabilities: None`.
struct LegacyJournalReplay;

impl TargetPublisher for LegacyJournalReplay {
    type Spec = DestinationSpec;

    fn secrets(&self, _: &DestinationSpec) -> Vec<String> {
        Vec::new()
    }

    fn capabilities(&self, spec: &DestinationSpec) -> DestinationCapabilities {
        capabilities_for_spec(spec)
    }

    fn publish_target(
        &mut self,
        spec: &DestinationSpec,
        request: DestinationPublishRequest,
    ) -> archway_data_destinations::Result<DestinationPublishReceipt> {
        let legacy = json!({
            "schema": "archway.destination-publish/1", "destination_kind": spec.kind(),
            "connector_name": request.connector_name, "snapshot_id": "7001",
            "publish_id": request.publish_id, "replayed": true,
            "tables_published": ["orders"], "rows_exported": 4, "bytes_written": 0,
            "manifest_path": null, "wall_ms": 0, "checksums": {},
            "table_outcomes": {"orders": "replayed"}, "warnings": [],
        });
        let receipt: DestinationPublishReceipt = serde_json::from_value(legacy).unwrap();
        assert_eq!(receipt.destination_capabilities, None);
        Ok(receipt)
    }
}

fn target<S>(name: &str, spec: S) -> PublishTarget<S> {
    PublishTarget {
        name: name.into(),
        spec,
        write_mode: WriteMode::Replace,
        tables: Some(vec!["orders".into()]),
        required: true,
    }
}

#[test]
fn automatic_publish_receipts_carry_the_capabilities_of_each_target() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let local = local_iceberg_spec(&s.root.join("warehouse"));
    let remote = remote_iceberg_spec("https://catalog.example.invalid/api");

    // Routed targets: each nested receipt reports its own destination.
    let specs = [
        DestinationSpec::DuckDb {
            raw_subdir: "duckdb".into(),
            analytics_subdir: "analytics".into(),
        },
        pg_spec("analytics"),
        local.clone(),
    ];
    let targets: Vec<_> = specs
        .iter()
        .map(|spec| target(spec.kind(), ExtendedDestinationSpec::Manifest(spec.clone())))
        .collect();
    let mut router = DestinationRouter::new(env1(PG_ENV, &pg_dsn()))
        .with_postgres_transport(Box::new(InMemoryPostgresTransport::new()));
    {
        let report = publish_to_targets("shop", &source, "run-1", &targets, &mut router);
        assert!(report.all_required_ok, "{report:?}");
        let json = serde_json::to_value(&report).unwrap();
        for (i, spec) in specs.iter().enumerate() {
            let expected = capabilities_for_spec(spec);
            let receipt = report.results[i].receipt.as_ref().unwrap();
            assert_eq!(receipt.destination_capabilities, Some(expected.clone()));
            let nested = &json["results"][i]["receipt"]["destination_capabilities"];
            assert!(!nested.is_null(), "{}", spec.kind());
            assert_eq!(*nested, serde_json::to_value(&expected).unwrap());
        }
        assert_eq!(
            json["results"][2]["receipt"]["destination_capabilities"]["atomicity_scope"],
            "per_table_version_hint_and_namespace_commit"
        );
    }

    // A publisher that replays legacy journal entries returns no capabilities: the
    // report completes them from each target's spec, local and remote Iceberg alike.
    let targets = [
        target("lake_local", local),
        target("lake_remote", remote),
        target("warehouse", pg_spec("analytics")),
    ];
    let report = publish_to_targets("shop", &source, "run-2", &targets, &mut LegacyJournalReplay);
    assert_eq!((report.targets_ok, report.targets_failed), (3, 0));
    let json = serde_json::to_value(&report).unwrap();
    let nested = |i: usize| json["results"][i]["receipt"]["destination_capabilities"].clone();
    assert_eq!(
        nested(0),
        serde_json::to_value(capabilities_for_kind("iceberg")).unwrap()
    );
    assert_eq!(
        nested(1),
        json!({"atomicity_scope": REMOTE_ICEBERG.0, "visible_steps": REMOTE_ICEBERG.1,
               "recovery_mode": REMOTE_ICEBERG.2, "supports_idempotent_retry": true,
               "supports_compat_views": false})
    );
    assert_eq!(
        nested(2),
        serde_json::to_value(capabilities_for_kind("postgres")).unwrap()
    );
    for outcome in &report.results {
        let receipt = outcome.receipt.as_ref().unwrap();
        assert!(receipt.replayed && receipt.destination_capabilities.is_some());
    }
    // The report reads back with every nested capability intact.
    let read: archway_data_destinations::AutoPublishReport = serde_json::from_value(json).unwrap();
    assert_eq!(read, report);
}
