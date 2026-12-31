use archway_data_engine::{
    CompiledDag, EngineError, execute_compiled_dag, load_and_verify_compiled_dag,
};

use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};

mod common;

fn digest(sql: &str) -> String {
    hex::encode(Sha256::digest(sql.as_bytes()))
}

fn artifact() -> Value {
    let model = |name: &str, sql: &str, promote: bool| {
        json!({
            "unique_id":format!("model.shop.{name}"),"name":name,"alias":name,"schema":"sales",
            "materialized":"view","compiled_sql":sql,"sql_sha256":digest(sql),"promote_to_table":promote
        })
    };
    json!({
        "schema":"archway.compiled-dag/1","cache_key":"key","dbt_package":"test",
        "dbt_package_sha256":digest("package"),"duckdb_version":"1","standalone_analytics_db":true,"raw_attach_alias":"raw_db",
        "nodes":[model("staging","SELECT 1 AS id;",false),
            model("mart","SELECT sum(total) AS revenue FROM raw_db.main.orders JOIN sales.staging USING (id)",true)]
    })
}

fn load(path: &Path, doc: &Value) -> Result<CompiledDag, EngineError> {
    fs::write(path, serde_json::to_vec(doc).unwrap()).unwrap();
    load_and_verify_compiled_dag(path, "key", "test")
}

#[test]
fn validates_header_integrity_and_promotion() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let path = root.join("compiled-dag.json");
    let doc = artifact();
    load(&path, &doc).unwrap();
    assert!(load_and_verify_compiled_dag(&path, "other", "test").is_err());
    assert!(load_and_verify_compiled_dag(&path, "key", "other").is_err());
    for key in ["schema", "standalone_analytics_db"] {
        let mut bad = doc.clone();
        bad.as_object_mut().unwrap().remove(key);
        assert!(load(&path, &bad).is_err());
    }
    for (field, value) in [
        ("alias", json!("STAGING")),
        ("unique_id", json!("model.shop.staging")),
        ("name", json!("staging")),
        ("promote_to_table", json!(false)),
        ("sql_sha256", json!("bad")),
    ] {
        let mut bad = doc.clone();
        bad["nodes"][1][field] = value;
        assert!(load(&path, &bad).is_err(), "{field}");
    }
    let mut bad = doc.clone();
    let sql = "DROP TABLE orders";
    bad["nodes"][1]["compiled_sql"] = json!(sql);
    bad["nodes"][1]["sql_sha256"] = json!(digest(sql));
    assert!(matches!(load(&path, &bad), Err(EngineError::InvalidSql)));
    load(&path, &doc).unwrap();
    let link = root.join("alias");
    symlink(&root, &link).unwrap();
    assert!(load_and_verify_compiled_dag(&link.join("compiled-dag.json"), "key", "test").is_err());
    let link = root.join("file-link");
    symlink(&path, &link).unwrap();
    assert!(load_and_verify_compiled_dag(&link, "key", "test").is_err());
}

#[test]
fn standalone_warm_tick_and_atomic_failure() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let manifest = common::manifest(&root);
    let connector = manifest.connector("first").unwrap();
    let raw = root.join("shop's raw.duckdb");
    Connection::open(&raw)
        .unwrap()
        .execute_batch(
            "CREATE TABLE orders AS SELECT * FROM (VALUES (1,20),(1,22),(2,90)) t(id,total)",
        )
        .unwrap();
    let mut dag = load(&root.join("compiled-dag.json"), &artifact()).unwrap();
    let execute =
        |dag: &CompiledDag, raw: &Path| execute_compiled_dag(&manifest, connector, dag, raw);
    let cold = execute(&dag, &raw).unwrap();
    let warm = execute(&dag, &raw).unwrap();
    eprintln!(
        "DAG first {:.3} ms, warm {:.3} ms",
        cold.wall_ms, warm.wall_ms
    );
    assert!(warm.wall_ms > 0. && warm.wall_ms < 5000.);
    assert_eq!(
        (
            warm.models_executed,
            warm.views_created,
            warm.tables_created
        ),
        (2, 1, 1)
    );
    let path = warm.analytics_db_path;
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let before = fs::read(&path).unwrap();
    // SP1 Python archway-sync (duckdb 1.4.x) can only open storage versions 64..=67.
    assert_eq!(&before[8..12], b"DUCK");
    let version = u64::from_le_bytes(before[12..20].try_into().unwrap());
    assert!(
        (64..=67).contains(&version),
        "analytics DB storage version {version} is unreadable by SP1"
    );
    let link = root.join("raw-link");
    symlink(&raw, &link).unwrap();
    assert!(execute(&dag, &link).is_err());
    let node = &mut dag.nodes[1];
    node.compiled_sql = "SELECT * FROM raw_db.main.missing".into();
    node.sql_sha256 = digest(&node.compiled_sql);
    assert!(matches!(execute(&dag, &raw), Err(EngineError::Database)));
    assert_eq!(before, fs::read(&path).unwrap());
    fs::remove_file(raw).unwrap();
    let db = Connection::open(&path).unwrap();
    assert_eq!(
        db.query_row("SELECT revenue FROM sales.mart", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        42
    );
    drop(db);
    let wal = path.with_extension("duckdb.wal");
    fs::write(&wal, b"active").unwrap();
    assert!(matches!(execute(&dag, &path), Err(EngineError::ActiveWal)));
    assert_eq!(fs::read(wal).unwrap(), b"active");
}

#[test]
fn rejects_unsafe_destinations_and_mutated_dags_before_publication() {
    use archway_data_manifest::DestinationSpec;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let manifest = common::manifest(&root);
    let connector = manifest.connector("first").unwrap();
    let mut unsupported = connector.clone();
    unsupported.destination = DestinationSpec::Postgres {
        dsn_env: "TEST_DSN".into(),
        schema_prefix: "shop".into(),
    };
    let raw = root.join("input.duckdb");
    let mut dag = load(&root.join("compiled-dag.json"), &artifact()).unwrap();
    assert!(matches!(
        execute_compiled_dag(&manifest, &unsupported, &dag, &raw),
        Err(EngineError::Destination)
    ));
    Connection::open(&raw)
        .unwrap()
        .execute_batch("CREATE TABLE orders(id INT, total INT)")
        .unwrap();
    let target = manifest.work_root.join("analytics/first.duckdb");
    let run = |dag: &CompiledDag| execute_compiled_dag(&manifest, connector, dag, &raw);
    dag.nodes[0].compiled_sql = "SELECT 2 AS id".into();
    assert!(matches!(run(&dag), Err(EngineError::InvalidDag)));
    assert!(!target.exists());
    dag.nodes[0].sql_sha256 = digest(&dag.nodes[0].compiled_sql);
    dag.nodes[0].materialized = "table".into();
    assert_eq!(run(&dag).unwrap().tables_created, 2);
    let saved = target.with_extension("saved");
    fs::rename(&target, &saved).unwrap();
    symlink(&saved, &target).unwrap();
    assert!(matches!(run(&dag), Err(EngineError::File)));
    assert!(target.is_symlink());
    let directory = target.parent().unwrap();
    let moved = root.join("moved");
    fs::rename(directory, &moved).unwrap();
    symlink(&moved, directory).unwrap();
    fs::remove_file(moved.join("first.duckdb")).unwrap();
    assert!(matches!(run(&dag), Err(EngineError::File)));
    assert!(!target.exists());
}
