//! M3: verified-once DAGs, single-transaction staged builds and the skip-if-unchanged stamp.
use archway_data_engine::{
    DagExecutionOptions, DagExecutionReport, EngineError, VerifiedCompiledDag, dag_stamp_path,
    execute_compiled_dag, execute_compiled_dag_with_options,
    execute_verified_compiled_dag_with_options, load_verified_compiled_dag,
};
use archway_data_manifest::{ConnectorSpec, StoreManifest};
use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
};

mod common;

fn digest(sql: &str) -> String {
    hex::encode(Sha256::digest(sql.as_bytes()))
}

fn model(name: &str, materialized: &str, sql: &str, promote: bool) -> Value {
    json!({
        "unique_id":format!("model.shop.{name}"),"name":name,"alias":name,
        "schema": if name.starts_with("stg") { "staging" } else { "marts" },
        "materialized":materialized,"compiled_sql":sql,"sql_sha256":digest(sql),
        "promote_to_table":promote
    })
}

fn artifact(cache_key: &str, package_sha: &str) -> Value {
    json!({
        "schema":"archway.compiled-dag/1","cache_key":cache_key,"dbt_package":"test",
        "dbt_package_sha256":digest(package_sha),"duckdb_version":"1",
        "standalone_analytics_db":true,"raw_attach_alias":"raw_db",
        "nodes":[
            model("stg_orders","view","SELECT id, total FROM raw_db.main.orders",true),
            model("stg_ids","view","SELECT DISTINCT id FROM staging.stg_orders",false),
            model("revenue","table","SELECT id, sum(total) AS revenue FROM staging.stg_orders GROUP BY id",false),
            model("total","view","SELECT sum(revenue) AS total FROM marts.revenue",false),
        ]
    })
}

struct Fixture {
    _dir: tempfile::TempDir,
    root: PathBuf,
    manifest: StoreManifest,
    raw: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let manifest = common::manifest(&root);
        let raw = root.join("raw.duckdb");
        Connection::open(&raw)
            .unwrap()
            .execute_batch(
                "CREATE TABLE orders AS SELECT * FROM (VALUES (1,20),(1,22),(2,90)) t(id,total)",
            )
            .unwrap();
        Self {
            _dir: dir,
            root,
            manifest,
            raw,
        }
    }

    fn connector(&self) -> &ConnectorSpec {
        self.manifest.connector("first").unwrap()
    }

    fn verified(&self, cache_key: &str, package_sha: &str) -> VerifiedCompiledDag {
        let path = self
            .root
            .join(format!("dag-{cache_key}-{package_sha}.json"));
        fs::write(
            &path,
            serde_json::to_vec(&artifact(cache_key, package_sha)).unwrap(),
        )
        .unwrap();
        load_verified_compiled_dag(&path, cache_key, "test").unwrap()
    }

    fn run(
        &self,
        dag: &VerifiedCompiledDag,
        options: &DagExecutionOptions,
    ) -> Result<DagExecutionReport, EngineError> {
        execute_verified_compiled_dag_with_options(
            &self.manifest,
            self.connector(),
            dag,
            &self.raw,
            options,
        )
    }

    fn total(&self, path: &Path) -> i64 {
        Connection::open(path)
            .unwrap()
            .query_row("SELECT total FROM marts.total", [], |r| r.get(0))
            .unwrap()
    }

    fn stamp(&self) -> PathBuf {
        dag_stamp_path(&self.manifest, self.connector()).unwrap()
    }

    fn exec_raw(&self, sql: &str) {
        Connection::open(&self.raw)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }
}

fn skip() -> DagExecutionOptions {
    DagExecutionOptions {
        skip_if_unchanged: true,
        ..DagExecutionOptions::default()
    }
}

fn assert_sp1_readable(path: &Path) {
    let bytes = fs::read(path).unwrap();
    assert_eq!(&bytes[8..12], b"DUCK");
    let version = u64::from_le_bytes(bytes[12..20].try_into().unwrap());
    assert!((64..=67).contains(&version), "storage version {version}");
    assert_eq!(
        fs::metadata(path).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

fn staging_leftovers(dir: &Path) -> Vec<String> {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(".archway-"))
        .collect()
}

#[test]
fn verified_dag_matches_legacy_profile_and_stays_sp1_compatible() {
    let f = Fixture::new();
    let dag = f.verified("key", "package");
    assert_eq!(dag.models(), 4);
    assert_eq!(dag.dag_sha256().len(), 64);
    let mut totals = Vec::new();
    for options in [
        DagExecutionOptions::legacy(),
        DagExecutionOptions::default(),
        DagExecutionOptions {
            threads: 1,
            ..DagExecutionOptions::default()
        },
        DagExecutionOptions {
            threads: 4,
            single_transaction: false,
            ..DagExecutionOptions::default()
        },
    ] {
        let report = f.run(&dag, &options).unwrap();
        assert!(!report.skipped_unchanged);
        assert_eq!(
            (
                report.models_executed,
                report.tables_created,
                report.views_created
            ),
            (4, 2, 2)
        );
        assert_sp1_readable(&report.analytics_db_path);
        totals.push(f.total(&report.analytics_db_path));
    }
    // The compatibility entry points re-verify and produce the same output.
    let plain = dag.dag().clone();
    let report = execute_compiled_dag(&f.manifest, f.connector(), &plain, &f.raw).unwrap();
    totals.push(f.total(&report.analytics_db_path));
    let report = execute_compiled_dag_with_options(
        &f.manifest,
        f.connector(),
        &plain,
        &f.raw,
        &DagExecutionOptions::legacy(),
    )
    .unwrap();
    totals.push(f.total(&report.analytics_db_path));
    assert_eq!(totals, vec![132; 6]);
    // Verification still refuses tampered SQL when the plain DAG is mutated after loading.
    let mut bad = plain.clone();
    bad.nodes[2].compiled_sql = "SELECT 1 AS id, 2 AS revenue".into();
    assert!(matches!(
        execute_compiled_dag(&f.manifest, f.connector(), &bad, &f.raw),
        Err(EngineError::InvalidDag)
    ));
    bad.nodes[2].sql_sha256 = digest(&bad.nodes[2].compiled_sql);
    bad.nodes[2].compiled_sql = "DELETE FROM marts.revenue".into();
    bad.nodes[2].sql_sha256 = digest(&bad.nodes[2].compiled_sql);
    assert!(VerifiedCompiledDag::verify(bad).is_err());
}

#[test]
fn single_transaction_failure_rolls_back_and_preserves_published_file() {
    let f = Fixture::new();
    let dag = f.verified("key", "package");
    let report = f.run(&dag, &skip()).unwrap();
    let target = report.analytics_db_path;
    let before = fs::read(&target).unwrap();
    // A later node fails at execution time, after earlier CTAS statements succeeded
    // inside the open transaction.
    let mut doc = artifact("key", "package");
    let sql = "SELECT * FROM raw_db.main.missing_table";
    doc["nodes"][3] = model("total", "view", sql, true);
    let path = f.root.join("broken.json");
    fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    let broken = load_verified_compiled_dag(&path, "key", "test").unwrap();
    for options in [
        DagExecutionOptions::default(),
        skip(),
        DagExecutionOptions::legacy(),
    ] {
        assert!(matches!(
            f.run(&broken, &options),
            Err(EngineError::Database)
        ));
        assert_eq!(before, fs::read(&target).unwrap());
        // A failed rebuild never leaves a stamp vouching for the new inputs.
        assert!(!f.stamp().exists());
        assert!(staging_leftovers(target.parent().unwrap()).is_empty());
    }
    assert_eq!(f.total(&target), 132);
}

#[test]
fn skip_if_unchanged_fast_path_and_every_invalidation() {
    let f = Fixture::new();
    let dag = f.verified("key", "package");
    let first = f.run(&dag, &skip()).unwrap();
    assert!(!first.skipped_unchanged);
    let target = first.analytics_db_path.clone();
    let stamp = f.stamp();
    assert_eq!(
        fs::metadata(&stamp).unwrap().permissions().mode() & 0o777,
        0o600
    );
    // The stamp lives in the engine-owned 0700 state directory, never beside a database.
    let stamp_dir = f.manifest.state_root.join("dag-stamps");
    assert_eq!(stamp.parent().unwrap(), stamp_dir);
    assert_eq!(
        fs::metadata(&stamp_dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_ne!(stamp.parent(), target.parent());
    assert_ne!(stamp.parent(), f.raw.parent());
    assert!(
        fs::read_dir(target.parent().unwrap()).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains("stamp"))
    );
    let stamp_text = fs::read_to_string(&stamp).unwrap();
    assert!(stamp_text.contains("archway.dag-stamp/3"));
    assert!(!stamp_text.contains(f.root.to_str().unwrap()), "no paths");

    let warm = f.run(&dag, &skip()).unwrap();
    assert!(warm.skipped_unchanged);
    assert_eq!(
        (
            warm.models_executed,
            warm.tables_created,
            warm.views_created
        ),
        (0, 0, 0)
    );
    eprintln!(
        "DAG rebuild {:.3} ms, skip-if-unchanged {:.3} ms",
        first.wall_ms, warm.wall_ms
    );

    let rebuilt = |options: &DagExecutionOptions, dag: &VerifiedCompiledDag| {
        let report = f.run(dag, options).unwrap();
        assert!(!report.skipped_unchanged);
        assert_eq!(report.models_executed, 4);
        report
    };

    // 1. Raw DB bytes change.
    f.exec_raw("INSERT INTO orders VALUES (3, 8)");
    rebuilt(&skip(), &dag);
    assert_eq!(f.total(&target), 140);
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);

    // 2. Uncheckpointed raw changes that live only in the raw WAL.
    f.exec_raw(
        "PRAGMA disable_checkpoint_on_shutdown; SET checkpoint_threshold = '1TB';
         INSERT INTO orders VALUES (4, 10)",
    );
    let raw_wal = f.root.join("raw.duckdb.wal");
    assert!(raw_wal.exists());
    rebuilt(&skip(), &dag);
    assert_eq!(f.total(&target), 150);
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);
    f.exec_raw("CHECKPOINT");
    assert!(!raw_wal.exists());
    rebuilt(&skip(), &dag);
    assert_eq!(f.total(&target), 150);
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);

    // 3. DAG cache key and 4. dbt package hash.
    rebuilt(&skip(), &f.verified("other-key", "package"));
    rebuilt(&skip(), &f.verified("other-key", "package-v2"));
    rebuilt(&skip(), &dag);
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);

    // 5. Tampered analytics DB (still a valid DuckDB file).
    Connection::open(&target)
        .unwrap()
        .execute_batch("CREATE TABLE marts.injected AS SELECT 1 AS x; CHECKPOINT")
        .unwrap();
    rebuilt(&skip(), &dag);
    assert!(
        Connection::open(&target)
            .unwrap()
            .execute_batch("SELECT * FROM marts.injected")
            .is_err()
    );
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);

    // 6. Missing analytics DB.
    fs::remove_file(&target).unwrap();
    rebuilt(&skip(), &dag);
    assert_eq!(f.total(&target), 150);
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);

    // 7. Corrupt, foreign-schema or missing stamp.
    for body in [
        &b"{not json"[..],
        br#"{"schema":"archway.dag-stamp/1"}"#,
        br#"{"schema":"archway.dag-stamp/2"}"#,
        br#"{"schema":"archway.dag-stamp/3"}"#,
    ] {
        fs::write(&stamp, body).unwrap();
        rebuilt(&skip(), &dag);
    }
    fs::remove_file(&stamp).unwrap();
    rebuilt(&skip(), &dag);
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);

    // 8. A run without skip rebuilds and invalidates the stamp.
    rebuilt(&DagExecutionOptions::default(), &dag);
    assert!(!stamp.exists());
    rebuilt(&skip(), &dag);
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);

    // 9. A symlinked stamp is refused, never followed or replaced.
    let elsewhere = f.root.join("elsewhere.json");
    fs::rename(&stamp, &elsewhere).unwrap();
    symlink(&elsewhere, &stamp).unwrap();
    assert!(matches!(f.run(&dag, &skip()), Err(EngineError::File)));
    assert!(stamp.is_symlink());
    fs::remove_file(&stamp).unwrap();

    // 10. An outstanding analytics WAL still fails closed.
    rebuilt(&skip(), &dag);
    let wal = target.with_extension("duckdb.wal");
    fs::write(&wal, b"active").unwrap();
    assert!(matches!(f.run(&dag, &skip()), Err(EngineError::ActiveWal)));
    assert_eq!(fs::read(&wal).unwrap(), b"active");
}

fn clock_artifact() -> Value {
    let mut doc = artifact("clock", "package");
    doc["nodes"].as_array_mut().unwrap().push(model(
        "built",
        "table",
        "SELECT CURRENT_TIMESTAMP AS built_at",
        false,
    ));
    doc
}

#[test]
fn nondeterministic_sql_is_never_skipped_or_stamped() {
    let f = Fixture::new();
    let path = f.root.join("clock.json");
    fs::write(&path, serde_json::to_vec(&clock_artifact()).unwrap()).unwrap();
    let clock = load_verified_compiled_dag(&path, "clock", "test").unwrap();
    assert!(!clock.is_deterministic());
    assert!(f.verified("key", "package").is_deterministic());

    let built_at = |report: &DagExecutionReport| -> String {
        Connection::open(&report.analytics_db_path)
            .unwrap()
            .query_row(
                "SELECT CAST(built_at AS VARCHAR) FROM marts.built",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    let first = f.run(&clock, &skip()).unwrap();
    assert!(!first.skipped_unchanged);
    assert!(
        !f.stamp().exists(),
        "a non-deterministic build records no stamp"
    );
    let a = built_at(&first);
    std::thread::sleep(std::time::Duration::from_millis(5));
    let second = f.run(&clock, &skip()).unwrap();
    assert!(
        !second.skipped_unchanged,
        "SELECT CURRENT_TIMESTAMP must be re-evaluated every run"
    );
    assert_eq!(second.models_executed, 5);
    assert_ne!(a, built_at(&second));

    // A deterministic DAG's stamp is invalidated by a non-deterministic build.
    let dag = f.verified("key", "package");
    f.run(&dag, &skip()).unwrap();
    assert!(f.stamp().exists());
    f.run(&clock, &skip()).unwrap();
    assert!(!f.stamp().exists());
}

#[test]
fn raw_path_colliding_with_the_stamp_is_refused_before_any_unlink() {
    let f = Fixture::new();
    let dag = f.verified("key", "package");
    let stamp = f.stamp();
    fs::create_dir_all(stamp.parent().unwrap()).unwrap();
    fs::copy(&f.raw, &stamp).unwrap();
    let before = fs::read(&stamp).unwrap();
    for options in [skip(), DagExecutionOptions::default()] {
        let err = execute_verified_compiled_dag_with_options(
            &f.manifest,
            f.connector(),
            &dag,
            &stamp,
            &options,
        )
        .unwrap_err();
        assert!(matches!(err, EngineError::InvalidInput), "{err}");
        assert_eq!(fs::read(&stamp).unwrap(), before, "raw DB never unlinked");
    }
    // A raw DB *beside* the analytics DB is never touched by stamp maintenance either.
    let target = f.run(&dag, &skip()).unwrap().analytics_db_path;
    let sibling = PathBuf::from(format!("{}.archway-dag-stamp.json", target.display()));
    fs::copy(&f.raw, &sibling).unwrap();
    let sibling_bytes = fs::read(&sibling).unwrap();
    f.run(&dag, &DagExecutionOptions::default()).unwrap();
    f.run(&dag, &skip()).unwrap();
    assert_eq!(fs::read(&sibling).unwrap(), sibling_bytes);
}

// ---- Round 3: quoted clock identifiers, raw views and raw macros ----

/// The base DAG plus one `marts.probe` table computed by `sql`.
fn probe_dag(f: &Fixture, key: &str, sql: &str) -> VerifiedCompiledDag {
    let mut doc = artifact(key, "package");
    doc["nodes"]
        .as_array_mut()
        .unwrap()
        .push(model("probe", "table", sql, false));
    let path = f.root.join(format!("{key}.json"));
    fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    load_verified_compiled_dag(&path, key, "test").unwrap()
}

fn probe_value(report: &DagExecutionReport) -> String {
    Connection::open(&report.analytics_db_path)
        .unwrap()
        .query_row(
            "SELECT string_agg(CAST(x AS VARCHAR), ',') FROM marts.probe",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// Three stamped runs: none may skip and no stamp may ever exist.
fn assert_never_skipped(f: &Fixture, dag: &VerifiedCompiledDag, what: &str) {
    for _ in 0..3 {
        let report = f.run(dag, &skip()).unwrap();
        assert!(!report.skipped_unchanged, "{what}: skipped");
        assert_eq!(report.models_executed, 5, "{what}");
        assert!(!f.stamp().exists(), "{what}: stamped");
    }
}

#[test]
fn quoted_clock_identifier_is_never_skipped_or_stamped() {
    let f = Fixture::new();
    let dag = probe_dag(&f, "quoted", r#"SELECT "current_timestamp" AS x"#);
    assert!(!dag.is_deterministic());
    let first = probe_value(&f.run(&dag, &skip()).unwrap());
    std::thread::sleep(std::time::Duration::from_millis(5));
    let second = f.run(&dag, &skip()).unwrap();
    assert!(!second.skipped_unchanged);
    assert_ne!(
        first,
        probe_value(&second),
        "DuckDB binds the quoted keyword to the clock"
    );
    assert_never_skipped(&f, &dag, "quoted current_timestamp");
}

#[test]
fn volatile_raw_view_is_never_skipped_or_stamped() {
    let f = Fixture::new();
    f.exec_raw("CREATE VIEW v AS SELECT random() AS x; CHECKPOINT");
    let dag = probe_dag(&f, "rawview", "SELECT * FROM raw_db.main.v");
    // Only the outer name is visible in the compiled SQL.
    assert!(dag.is_deterministic());
    let first = probe_value(&f.run(&dag, &skip()).unwrap());
    let second = f.run(&dag, &skip()).unwrap();
    assert!(!second.skipped_unchanged);
    assert_ne!(first, probe_value(&second));
    assert_never_skipped(&f, &dag, "raw view calling random()");
}

#[test]
fn raw_macro_call_is_never_skipped_or_stamped() {
    let f = Fixture::new();
    f.exec_raw("CREATE MACRO tick() AS current_timestamp; CHECKPOINT");
    let dag = probe_dag(&f, "rawmacro", "SELECT raw_db.main.tick() AS x");
    assert!(!dag.is_deterministic(), "qualified calls are never proven");
    let first = probe_value(&f.run(&dag, &skip()).unwrap());
    std::thread::sleep(std::time::Duration::from_millis(5));
    let second = f.run(&dag, &skip()).unwrap();
    assert_ne!(first, probe_value(&second));
    assert_never_skipped(&f, &dag, "raw macro returning current_timestamp");
}

#[test]
fn raw_views_are_fail_closed_transitively_and_deterministic_ones_still_skip() {
    // A deterministic raw view, and raw tables, still skip.
    let f = Fixture::new();
    f.exec_raw(
        "CREATE VIEW v_det AS SELECT id, total FROM orders; \
         CREATE VIEW v_rand AS SELECT random() AS x; CHECKPOINT",
    );
    let tables_only = f.verified("key", "package");
    assert!(!f.run(&tables_only, &skip()).unwrap().skipped_unchanged);
    assert!(
        f.run(&tables_only, &skip()).unwrap().skipped_unchanged,
        "a DAG reading only raw tables ignores unrelated raw views"
    );

    let f = Fixture::new();
    f.exec_raw("CREATE VIEW v_det AS SELECT id, total FROM orders; CHECKPOINT");
    let det = probe_dag(&f, "vdet", "SELECT sum(total) AS x FROM raw_db.main.v_det");
    assert!(!f.run(&det, &skip()).unwrap().skipped_unchanged);
    assert!(f.stamp().exists());
    let again = f.run(&det, &skip()).unwrap();
    assert!(again.skipped_unchanged, "deterministic raw view skips");

    // A deterministic-looking view over a volatile one is never proven.
    let f = Fixture::new();
    f.exec_raw(
        "CREATE VIEW v_rand AS SELECT random() AS x; \
         CREATE VIEW v_wrap AS SELECT x FROM v_rand; CHECKPOINT",
    );
    let wrap = probe_dag(&f, "vwrap", "SELECT x FROM raw_db.main.v_wrap");
    assert_never_skipped(&f, &wrap, "view over a volatile view");

    // A view calling any raw macro is never proven, even a pure one.
    let f = Fixture::new();
    f.exec_raw(
        "CREATE MACRO add1(a) AS a + 1; \
         CREATE VIEW v_m AS SELECT add1(id) AS x FROM orders; CHECKPOINT",
    );
    let viamacro = probe_dag(&f, "vmacro", "SELECT x FROM raw_db.main.v_m");
    assert_never_skipped(&f, &viamacro, "view calling a raw macro");
}

// ---- Round 4: dynamic SQL in raw views, Unicode names, DuckDB stability oracle ----

/// A fresh fixture whose raw DB first runs `ddl`, then the probe DAG reading `sql`.
fn never_stamped(ddl: &str, sql: &str, what: &str) {
    let f = Fixture::new();
    if !ddl.is_empty() {
        f.exec_raw(&format!("{ddl}; CHECKPOINT"));
    }
    let dag = probe_dag(&f, "r4", sql);
    assert_never_skipped(&f, &dag, what);
    // A forced rebuild must still evaluate (no stamp leaks in either direction).
    f.run(&dag, &DagExecutionOptions::default()).unwrap();
    assert_never_skipped(&f, &dag, what);
}

#[test]
fn bypass_a_dynamic_sql_inside_raw_views_is_never_stamped() {
    for (ddl, what) in [
        (
            "CREATE VIEW v AS SELECT * FROM query('SELECT random() AS x')",
            "query() calling random()",
        ),
        (
            "CREATE VIEW v AS SELECT * FROM query('SELECT current_timestamp AS x')",
            "query() calling current_timestamp",
        ),
        (
            "CREATE MACRO tick() AS random(); \
             CREATE VIEW v AS SELECT * FROM query('SELECT tick() AS x')",
            "query() calling a raw macro",
        ),
    ] {
        never_stamped(ddl, "SELECT * FROM raw_db.main.v", what);
    }
    // The values really change between builds: the skip would have been a stale result.
    let f = Fixture::new();
    f.exec_raw("CREATE VIEW v AS SELECT * FROM query('SELECT random() AS x'); CHECKPOINT");
    let dag = probe_dag(&f, "r4a", "SELECT * FROM raw_db.main.v");
    let first = probe_value(&f.run(&dag, &skip()).unwrap());
    assert_ne!(first, probe_value(&f.run(&dag, &skip()).unwrap()));
}

#[test]
fn bypass_b_unicode_view_and_macro_names_are_never_stamped() {
    never_stamped(
        r#"CREATE VIEW "É" AS SELECT random() AS x"#,
        r#"SELECT * FROM raw_db.main."É""#,
        "volatile view named É",
    );
    never_stamped(
        r#"CREATE MACRO "É"() AS random(); CREATE VIEW v AS SELECT "É"() AS x"#,
        "SELECT * FROM raw_db.main.v",
        "view calling a macro named É",
    );
}

#[test]
fn bypass_c_volatile_and_session_builtins_are_never_stamped() {
    never_stamped(
        "CREATE VIEW v AS SELECT current_query_id() AS x",
        "SELECT * FROM raw_db.main.v",
        "view calling current_query_id()",
    );
    never_stamped(
        "",
        "SELECT current_query_id() AS x",
        "direct current_query_id()",
    );
    // Not on the static denylist: only DuckDB's own stability column rejects these.
    never_stamped(
        "CREATE VIEW v AS SELECT vector_type(id) AS x FROM orders",
        "SELECT * FROM raw_db.main.v",
        "view calling VOLATILE vector_type()",
    );
    never_stamped(
        "",
        "SELECT vector_type(id) AS x FROM raw_db.main.orders",
        "direct VOLATILE vector_type()",
    );
    for f in [
        "current_database()",
        "current_schemas(false)",
        "txid_current()",
    ] {
        never_stamped(
            &format!("CREATE VIEW v AS SELECT {f} AS x"),
            "SELECT * FROM raw_db.main.v",
            f,
        );
    }
}

#[test]
fn deterministic_analytics_functions_still_stamp_and_skip() {
    let f = Fixture::new();
    f.exec_raw(
        "CREATE VIEW v_orders AS SELECT id, total, lower(upper('Shop')) AS shop, \
         coalesce(nullif(total, 0), 0) AS t FROM orders; CHECKPOINT",
    );
    let sql = "SELECT round(avg(total), 2) + sum(total) + count(*) + min(total) + max(total) \
                  + max(rn) + max(hash(shop)) % 7 + max(epoch_ms(day)) % 3 AS x \
               FROM (SELECT total, shop, row_number() OVER (ORDER BY id, total) AS rn, \
                            date_trunc('day', TIMESTAMP '2026-01-01 10:00:00') AS day, \
                            greatest(t, 1) AS g \
                     FROM raw_db.main.v_orders)";
    let dag = probe_dag(&f, "analytics", sql);
    assert!(dag.is_deterministic());
    let first = f.run(&dag, &skip()).unwrap();
    assert!(!first.skipped_unchanged);
    assert!(
        f.stamp().exists(),
        "deterministic analytics model is stamped"
    );
    let warm = f.run(&dag, &skip()).unwrap();
    assert!(
        warm.skipped_unchanged,
        "deterministic analytics model skips"
    );
    eprintln!(
        "analytics DAG rebuild {:.3} ms, skip {:.3} ms",
        first.wall_ms, warm.wall_ms
    );
}

/// A valid current stamp rewritten to an older schema version is refused, every model
/// rebuilds, the stamp is replaced with v3, and the next run skips again.
#[test]
fn older_stamp_schemas_are_refused_rebuilt_and_replaced_with_v3() {
    for old in ["archway.dag-stamp/1", "archway.dag-stamp/2"] {
        let f = Fixture::new();
        let dag = f.verified("key", "package");
        f.run(&dag, &skip()).unwrap();
        let stamp = f.stamp();
        let v3 = fs::read_to_string(&stamp).unwrap();
        assert!(v3.contains("\"archway.dag-stamp/3\""));
        fs::write(
            &stamp,
            v3.replace("\"archway.dag-stamp/3\"", &format!("\"{old}\"")),
        )
        .unwrap();
        let rebuilt = f.run(&dag, &skip()).unwrap();
        assert!(!rebuilt.skipped_unchanged, "{old} stamp must never vouch");
        assert_eq!(rebuilt.models_executed, 4);
        let text = fs::read_to_string(&stamp).unwrap();
        assert!(text.contains("\"archway.dag-stamp/3\""));
        assert!(!text.contains(old));
        assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);
    }
}

// ---- Round 5: generated (virtual) columns on raw tables ----

/// Run `sql` over a raw DB prepared with `ddl`: skip-enabled twice, then forced. No run may
/// stamp or skip, and with a volatile column every rebuild must see a fresh value.
fn generated_column_never_stamped(ddl: &str, sql: &str, fresh: bool, what: &str) {
    let f = Fixture::new();
    f.exec_raw(&format!("{ddl}; CHECKPOINT"));
    let dag = probe_dag(&f, "r5", sql);
    assert!(
        dag.is_deterministic(),
        "{what}: the call is invisible in the DAG"
    );
    let mut values = Vec::new();
    for options in [skip(), skip(), DagExecutionOptions::default()] {
        let report = f.run(&dag, &options).unwrap();
        assert!(!report.skipped_unchanged, "{what}: skipped");
        assert_eq!(report.models_executed, 5, "{what}");
        assert!(!f.stamp().exists(), "{what}: stamped");
        values.push(probe_value(&report));
    }
    if fresh {
        assert_ne!(values[0], values[1], "{what}: stale value");
        assert_ne!(values[1], values[2], "{what}: stale value");
    }
    assert_never_skipped(&f, &dag, what);
}

#[test]
fn volatile_virtual_column_is_never_stamped_directly_or_through_a_view() {
    let ddl = "CREATE TABLE t(i INT, x DOUBLE GENERATED ALWAYS AS (random()) VIRTUAL); \
               INSERT INTO t(i) VALUES (1); CREATE VIEW v AS SELECT x FROM t";
    generated_column_never_stamped(
        ddl,
        r#"SELECT x FROM raw_db.main."t""#,
        true,
        "random() direct",
    );
    generated_column_never_stamped(
        ddl,
        r#"SELECT * FROM raw_db.main."v""#,
        true,
        "random() via view",
    );
}

#[test]
fn session_virtual_column_is_never_stamped_directly_or_through_a_view() {
    let ddl = "CREATE TABLE t(i INT, x BIGINT GENERATED ALWAYS AS (current_query_id()) VIRTUAL); \
               INSERT INTO t(i) VALUES (1); CREATE VIEW v AS SELECT x FROM t";
    // The query id can repeat across fresh connections, so only stamping is asserted.
    generated_column_never_stamped(
        ddl,
        r#"SELECT x FROM raw_db.main."t""#,
        false,
        "query id direct",
    );
    generated_column_never_stamped(
        ddl,
        r#"SELECT * FROM raw_db.main."v""#,
        false,
        "query id via view",
    );
}

#[test]
fn unicode_table_with_virtual_column_is_never_stamped() {
    let ddl = r#"CREATE TABLE "É"(i INT, x DOUBLE GENERATED ALWAYS AS (random()) VIRTUAL); INSERT INTO "É"(i) VALUES (1)"#;
    generated_column_never_stamped(ddl, r#"SELECT x FROM raw_db.main."É""#, true, "É direct");
}

#[test]
fn unrelated_virtual_column_does_not_block_stamping_clean_tables() {
    let f = Fixture::new();
    f.exec_raw(
        "CREATE TABLE noisy(i INT, x DOUBLE GENERATED ALWAYS AS (random()) VIRTUAL); \
         INSERT INTO noisy(i) VALUES (1); CHECKPOINT",
    );
    let dag = f.verified("key", "package");
    assert!(!f.run(&dag, &skip()).unwrap().skipped_unchanged);
    assert!(f.stamp().exists(), "a DAG reading only orders is stamped");
    assert!(f.run(&dag, &skip()).unwrap().skipped_unchanged);
}

#[test]
fn deterministic_generated_column_is_conservatively_never_stamped() {
    generated_column_never_stamped(
        "CREATE TABLE t(i INT, x BIGINT GENERATED ALWAYS AS (i + 1) VIRTUAL); \
         INSERT INTO t(i) VALUES (1)",
        "SELECT x FROM raw_db.main.t",
        false,
        "i + 1 generated column",
    );
}
