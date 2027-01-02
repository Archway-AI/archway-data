//! Live `publish --live` paths against loopback mock servers (BigQuery + OAuth2, S3 +
//! Iceberg REST). Every credential below is synthetic.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use archway_data_manifest::{DestinationSpec, StoreManifest, load_manifest};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, Method, Uri};
use axum::response::Response;
use serde_json::{Value, json};

use super::{
    AutoPublisher, LiveTestOverrides, PublishArgs, auto_publish_with,
    recovery::publish_journal_path, run_publish, source_paths,
};

#[path = "bigquery_tests.rs"]
mod bigquery;
#[path = "iceberg_tests.rs"]
mod iceberg;

const BQ_PROJECT: &str = "synthetic-proj";
const BQ_CLIENT_SECRET: &str = "synthetic-oauth-client-secret-71c2";
const BQ_REFRESH_TOKEN: &str = "synthetic-oauth-refresh-token-0b9e";
const BQ_ACCESS_TOKEN: &str = "synthetic-oauth-access-token-5d4a";
const S3_ACCESS_KEY: &str = "TESTACCESSKEY0001";
const S3_SECRET_KEY: &str = "synthetic-s3-secret-value-e3f1";
const S3_SESSION_TOKEN: &str = "synthetic-s3-session-token-2a7c";
const CATALOG_TOKEN: &str = "synthetic-catalog-bearer-token-9d0b";
const WAREHOUSE: &str = "s3://lake-bucket/warehouse";
const PREFIX: &str = "wh-prefix";

fn resp(status: u16, body: impl Into<Body>) -> Response {
    Response::builder()
        .status(status)
        .body(body.into())
        .unwrap()
}

fn json_resp(status: u16, v: &Value) -> Response {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(v.to_string()))
        .unwrap()
}

/// Serve `router` on a loopback port from its own thread and runtime.
fn serve(router: Router) -> String {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            tx.send(listener.local_addr().unwrap()).unwrap();
            axum::serve(listener, router).await.unwrap();
        });
    });
    format!(
        "http://{}",
        rx.recv_timeout(Duration::from_secs(10)).unwrap()
    )
}

/// A synthetic tenant whose manifest names one connector per live destination.
struct Tenant {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    manifest: StoreManifest,
}

impl Tenant {
    fn new() -> Tenant {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let python = root.join("stub-python");
        fs::write(&python, "#!/bin/sh\nexit 9\n").unwrap();
        fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
        fs::create_dir_all(root.join("sources")).unwrap();
        fs::write(root.join("sources/source.py"), "raise SystemExit(9)\n").unwrap();
        let connector = |name: &str, destination: Value| {
            json!({
                "name": name, "kind": "dlt_source", "provider": "dlt_source", "consumer_id": "m3-live",
                "account_id": format!("{name}-1"), "pipeline_name": format!("p_{name}"), "dataset_name": "src_m3",
                "database_filename": format!("{name}.duckdb"), "required_env": [],
                "schedule": {"interval_seconds": 900}, "timeout_seconds": 60,
                "source": {"entrypoint": {"mode": "script", "path": root.join("sources/source.py")},
                           "args_template": ["--db", "{database_path}", "--result", "{result_path}"],
                           "probe_args": ["--probe"], "readonly_asserted": true},
                "destination": destination,
            })
        };
        let doc = json!({
            "schema": "archway.sync-manifest/2", "merchant_id": "m3-live", "store_timezone": "UTC",
            "work_root": root.join("work"), "state_root": root.join("state"), "receipt_dir": root.join("receipts"),
            "default_venv_python": python, "max_parallel_connectors": 1,
            "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
            "connectors": [
                connector("bq_live", json!({"kind": "bigquery", "project": BQ_PROJECT, "location": "US",
                                            "credential_env": "M3_BQ_CREDENTIALS"})),
                connector("lake_live", json!({"kind": "iceberg", "catalog_uri": "https://catalog.example.com/api",
                                              "warehouse": WAREHOUSE, "credential_env": "M3_ICEBERG_CREDENTIALS"})),
            ],
        });
        let path = root.join("manifest.json");
        fs::write(&path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let manifest = load_manifest(&path).unwrap();
        Tenant {
            _tmp: tmp,
            root,
            manifest,
        }
    }

    fn source_db(&self) -> PathBuf {
        let path = self.root.join("source.duckdb");
        let conn = duckdb::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE orders (id INTEGER NOT NULL, amount DECIMAL(12,2), sku VARCHAR);
                 INSERT INTO orders VALUES (1, 10.50, 'sku-a'), (2, 3.25, NULL);",
        )
        .unwrap();
        path
    }

    fn set_destination(&mut self, connector: &str, spec: DestinationSpec) {
        let c = self
            .manifest
            .connectors
            .iter_mut()
            .find(|c| c.name == connector)
            .unwrap();
        c.destination = spec;
    }
}

fn args(connector: &str, source: &Path) -> PublishArgs {
    PublishArgs {
        connector: connector.into(),
        source_db: Some(source.to_path_buf()),
        publish_id: Some("m3-live-0001".into()),
        live: true,
        apply_compat_views: false,
        allow_unverified_generation: false,
    }
}

fn assert_no_secrets(text: &str) {
    for secret in [
        BQ_CLIENT_SECRET,
        BQ_REFRESH_TOKEN,
        BQ_ACCESS_TOKEN,
        S3_SECRET_KEY,
        S3_SESSION_TOKEN,
        CATALOG_TOKEN,
    ] {
        assert!(!text.contains(secret), "secret leaked: {text}");
    }
}

#[test]
fn compatibility_views_use_published_names_for_each_warehouse() {
    use super::{ViewSpec, capabilities::build_compat_views_plan};
    let mut t = Tenant::new();
    let connector = &mut t.manifest.connectors[0];
    let pg = DestinationSpec::Postgres {
        schema_prefix: "Raw".into(),
        dsn_env: "PG_DSN".into(),
    };
    assert!(
        build_compat_views_plan(connector, &pg, ViewSpec::Load)
            .unwrap()
            .is_none()
    );
    connector.kind = archway_data_manifest::ConnectorKind::RestSource;
    connector.provider = "notion".into();
    let path = t.root.join("sources/notion.json");
    connector.spec_path = Some(path.clone());
    let mut spec = archway_data_rest::generate_erd_pack("notion").unwrap().spec;
    fs::write(&path, serde_json::to_vec(&spec).unwrap()).unwrap();

    let plan = build_compat_views_plan(connector, &pg, ViewSpec::Load)
        .unwrap()
        .unwrap();
    assert_eq!(plan.view_schema, "notion_fivetran");
    assert_eq!(plan.view_count, 3);
    assert_eq!(plan.drop_statements.len(), 3);
    assert_eq!(plan.create_statements.len(), 3);
    assert_eq!(
        plan.drop_statements[0],
        r#"DROP VIEW IF EXISTS "notion_fivetran"."database""#
    );
    assert!(plan.create_statements[0].contains(r#"FROM "raw_bq_live"."databases""#));

    let oversized = DestinationSpec::Postgres {
        schema_prefix: "x".repeat(63 - connector.name.len()),
        dsn_env: "PG_DSN".into(),
    };
    let err = build_compat_views_plan(connector, &oversized, ViewSpec::Load).unwrap_err();
    assert!(err.message.contains("63-byte"));

    let snow = DestinationSpec::Snowflake(
        serde_json::from_value(json!({
            "account":"org-account", "warehouse":"WH", "database":"Shop", "schema":"Raw",
            "user_env":"SF_USER","oauth_token_env":"SF_BEARER"
        }))
        .unwrap(),
    );
    spec.compat_views.as_mut().unwrap().view_schema = Some("custom_views".into());
    fs::write(&path, serde_json::to_vec(&spec).unwrap()).unwrap();
    let plan = build_compat_views_plan(connector, &snow, ViewSpec::Load)
        .unwrap()
        .unwrap();
    assert_eq!(
        plan.schema_statement,
        r#"CREATE SCHEMA IF NOT EXISTS "SHOP"."custom_views""#
    );
    assert_eq!(plan.view_count, 3);
    assert!(plan.create_statements[0].contains(r#"FROM "SHOP"."RAW"."databases""#));

    connector.provider = "custom_source".into();
    assert!(
        build_compat_views_plan(connector, &pg, ViewSpec::Load)
            .unwrap()
            .is_none()
    );
    connector.provider = "notion".into();
    spec.compat_views.as_mut().unwrap().enabled = false;
    fs::write(&path, serde_json::to_vec(&spec).unwrap()).unwrap();
    assert!(
        build_compat_views_plan(connector, &pg, ViewSpec::Load)
            .unwrap()
            .is_none()
    );
    connector.spec_path = None;
    assert!(
        build_compat_views_plan(connector, &t.manifest.destination, ViewSpec::Load)
            .unwrap()
            .is_none()
    );
    connector.transform = Some(archway_data_manifest::TransformSpec {
        dbt_package: "analytics".into(),
        analytics_database_filename: "analytics.duckdb".into(),
        dbt_select: None,
        dbt_vars: Default::default(),
        use_compiled_dag: false,
        raw_attach_alias: "raw_db".into(),
    });
    assert!(
        build_compat_views_plan(connector, &pg, ViewSpec::Load)
            .unwrap()
            .is_none()
    );
}

#[test]
fn auto_publish_only_loads_view_specs_for_opted_in_targets() {
    use archway_data_manifest::{ConnectorKind, PublishTargetSpec};

    let mut t = Tenant::new();
    let connector = &mut t.manifest.connectors[0];
    connector.kind = ConnectorKind::RestSource;
    connector.spec_path = None;
    let target = |name: &str, apply_compat_views| PublishTargetSpec {
        name: name.into(),
        destination: connector.destination.clone(),
        write_mode: Default::default(),
        tables: None,
        required: true,
        live: true,
        apply_compat_views,
    };
    connector.publish_targets = vec![target("tables", false), target("views", true)];
    let report = super::auto_publish(
        &t.manifest,
        &t.manifest.connectors[0],
        &HashMap::new(),
        "run",
        None,
    );
    let spec_error = "invalid REST source for compatibility views";
    assert!(
        !report.results[0]
            .error
            .as_ref()
            .unwrap()
            .contains(spec_error)
    );
    assert!(
        report.results[1]
            .error
            .as_ref()
            .unwrap()
            .contains(spec_error)
    );
}

#[test]
fn auto_publish_isolates_live_and_offline_clickhouse_targets() {
    use archway_data_manifest::PublishTargetSpec;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let uploads = Arc::new(AtomicUsize::new(0));
    let received = uploads.clone();
    let origin = serve(Router::new().fallback(move |body: Bytes| {
        let received = received.clone();
        async move {
            if body.starts_with(b"PAR1") {
                received.fetch_add(1, Ordering::Relaxed);
            }
            resp(200, "")
        }
    }));
    let destination = DestinationSpec::ClickHouse(
        serde_json::from_value(json!({
            "endpoint_url": origin, "database":"shop",
            "username_env":"CH_USER", "password_env":"CH_PASS"
        }))
        .unwrap(),
    );
    let target = |name: &str, live| PublishTargetSpec {
        name: name.into(),
        live,
        required: live,
        apply_compat_views: false,
        destination: destination.clone(),
        write_mode: Default::default(),
        tables: Some(vec!["orders".into()]),
    };
    let mut t = Tenant::new();
    let source = t.source_db();
    t.manifest.connectors[0].publish_targets =
        vec![target("online", true), target("offline", false)];
    let connector = &t.manifest.connectors[0];
    let (raw, _) = super::source_paths(&t.manifest, connector);
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    duckdb::Connection::open(&source)
        .unwrap()
        .execute_batch("CREATE SCHEMA src_m3; CREATE TABLE src_m3.orders AS FROM main.orders; DROP TABLE main.orders;")
        .unwrap();
    fs::rename(source, raw).unwrap();

    let marker = "synthetic_marker";
    let env = HashMap::from([
        ("CH_USER".into(), "orders".into()),
        ("CH_PASS".into(), marker.into()),
    ]);
    let report = super::auto_publish(&t.manifest, connector, &env, marker, None);
    assert!(report.all_required_ok);
    assert_eq!((report.targets_ok, report.targets_failed), (1, 1));
    assert_eq!(uploads.load(Ordering::Relaxed), 1);
    assert_eq!(
        report.results[0].receipt.as_ref().unwrap().tables_published,
        ["orders"]
    );
    assert!(
        report.results[1]
            .error
            .as_ref()
            .unwrap()
            .contains("requires a configured transport")
    );
    assert!(!serde_json::to_string(&report).unwrap().contains(marker));
}

#[test]
fn snowflake_and_remote_parquet_only_contact_the_server_with_live() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hits = Arc::new(AtomicUsize::new(0));
    let received = hits.clone();
    let origin = serve(Router::new().fallback(move || {
        received.fetch_add(1, Ordering::Relaxed);
        async { resp(403, "synthetic_marker") }
    }));
    let mut t = Tenant::new();
    let source = t.source_db();
    let env = HashMap::from([
        ("SF_USER".into(), "loader".into()),
        ("SF_TOKEN".into(), "synthetic_marker".into()),
        ("S3_KEY".into(), "synthetic_key".into()),
        ("S3_SECRET".into(), "synthetic_marker".into()),
    ]);
    let specs = [
        DestinationSpec::Snowflake(
            serde_json::from_value(json!({
                "account":"org-account", "warehouse":"WH", "database":"DATA", "schema":"STAGE",
                "user_env":"SF_USER", "oauth_token_env":"SF_TOKEN", "endpoint_override":origin
            }))
            .unwrap(),
        ),
        DestinationSpec::ParquetLake(
            serde_json::from_value(json!({
                "base_uri":"s3://bucket/lake", "endpoint_url":origin,
                "access_key_env":"S3_KEY", "secret_key_env":"S3_SECRET"
            }))
            .unwrap(),
        ),
    ];
    for spec in specs {
        t.set_destination("bq_live", spec);
        for live in [false, true] {
            let before = hits.load(Ordering::Relaxed);
            let mut options = args("bq_live", &source);
            options.live = live;
            let out =
                run_publish(&t.manifest, &env, options, &LiveTestOverrides::default()).unwrap();
            assert_eq!(out.code, if live { 1 } else { 3 });
            assert_eq!(hits.load(Ordering::Relaxed) > before, live);
            assert!(!out.error.unwrap().to_string().contains("synthetic_marker"));
        }
    }
}

#[test]
fn live_ducklake_validates_postgres_options_and_keeps_sqlite_local() {
    let mut t = Tenant::new();
    let source = t.source_db();
    t.set_destination(
        "lake_live",
        DestinationSpec::DuckLake {
            catalog_dsn_env: "CATALOG".into(),
            data_path: t.root.join("lake").display().to_string(),
        },
    );
    let run = |dsn: &str, live| {
        let env = HashMap::from([("CATALOG".into(), dsn.into())]);
        let mut options = args("lake_live", &source);
        options.live = live;
        run_publish(&t.manifest, &env, options, &LiveTestOverrides::default()).unwrap()
    };
    let invalid = "postgres://localhost/db?sslmode=invalid";
    assert_eq!(run(invalid, false).code, 3);
    assert_eq!(run(invalid, true).code, 2);
    assert_eq!(run("sqlite:", true).code, 0);
}

const PG_PASSWORD: &str = "Synthetic-Pg-Pw-4c1e";

/// The production `AutoPublisher` on a live PostgreSQL target whose COMMIT acknowledgement
/// is lost: the target reports an uncertain commit that needs an operator, never a rollback.
#[test]
fn auto_publish_reports_a_lost_postgres_commit_ack_as_uncertain_and_manual() {
    use archway_data_destinations::InMemoryPostgresTransport;
    use archway_data_manifest::PublishTargetSpec;
    let mut t = Tenant::new();
    let connector = &mut t.manifest.connectors[0];
    connector.publish_targets = vec![PublishTargetSpec {
        name: "warehouse".into(),
        live: true,
        required: true,
        apply_compat_views: false,
        destination: DestinationSpec::Postgres {
            dsn_env: "M3_PG_DSN".into(),
            schema_prefix: "analytics".into(),
        },
        write_mode: Default::default(),
        tables: None,
    }];
    let (raw, _) = source_paths(&t.manifest, &t.manifest.connectors[0]);
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    duckdb::Connection::open(&raw)
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA src_m3;
             CREATE TABLE src_m3.customers AS SELECT * FROM range(2) t(id);
             CREATE TABLE src_m3.orders AS SELECT * FROM range(2) t(id);",
        )
        .unwrap();
    let pg = InMemoryPostgresTransport::new();
    pg.lose_next_commit_ack();
    let seams = LiveTestOverrides {
        postgres_transport: Some(pg.clone()),
        ..Default::default()
    };
    let env = HashMap::from([(
        "M3_PG_DSN".to_string(),
        format!("postgres://loader:{PG_PASSWORD}@db.internal:5432/warehouse?sslmode=require"),
    )]);
    let mut publisher = AutoPublisher {
        manifest: &t.manifest,
        connector: &t.manifest.connectors[0],
        seams: &seams,
        last_verification: None,
    };
    let report = auto_publish_with(&env, "run-1", None, &mut publisher);
    let json = serde_json::to_string(&report).unwrap();
    assert!(!json.contains(PG_PASSWORD), "{json}");
    let outcome = &report.results[0];
    assert!(!outcome.ok, "{outcome:?}");
    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|e| e.contains("commit outcome unknown")),
        "{outcome:?}"
    );
    let v = outcome
        .post_publish_verification
        .as_ref()
        .expect("a failed target reports its verification");
    assert_eq!(v.verification_mode, "unverified_partial");
    assert!(v.verified_tables.is_empty());
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, ["customers", "orders"]);
    assert!(v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        [
            "the commit outcome of customers, orders is unknown; inspect the destination before any other publish",
            "the COMMIT acknowledgement was lost: the transaction applied every table, view and journal change or none of them",
            "look up this publish_id in _archway_publish_journal before retrying or rolling back; a retry with the same publish_id replays a committed publish",
        ]
    );
}
