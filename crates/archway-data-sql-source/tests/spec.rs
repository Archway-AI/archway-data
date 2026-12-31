use archway_data_sql_source::{SqlSourceError, SqlSourceSpec, SqlWriteDisposition};
use serde_json::{Value, json};

fn document() -> Value {
    json!({
        "schema":"archway.sql-source/1", "name":"east-1", "engine":"postgres", "dsn_env":"EAST_DB",
        "tables":[{"table":"items", "primary_key":["id"], "write_disposition":"merge"}]
    })
}

fn parse(raw: Value) -> SqlSourceSpec {
    serde_json::from_value(raw).unwrap()
}

#[test]
fn declarative_defaults() {
    let spec = parse(document());
    spec.validate().unwrap();
    assert!(spec.require_readonly);
    assert_eq!(spec.connect_timeout_secs, 15);
    assert_eq!(spec.query_timeout_secs, 600);
    let table = &spec.tables[0];
    assert_eq!(table.batch_rows, 50_000);
    assert_eq!(table.target(), "items");
    assert_eq!(table.write_disposition, SqlWriteDisposition::Merge);
}

#[test]
fn rejects_unknown_fields_and_empty_explicit_schema() {
    for field in ["dsn", "ignored"] {
        let mut raw = document();
        raw[field] = json!(true);
        assert!(serde_json::from_value::<SqlSourceSpec>(raw).is_err());
    }
    for (key, value) in [("require_readonly", json!(false)), ("schema", json!(""))] {
        let mut raw = document();
        raw["tables"][0][key] = value;
        assert!(serde_json::from_value::<SqlSourceSpec>(raw).is_err());
    }
}

#[test]
fn validates_global_fields_and_case_insensitive_target_uniqueness() {
    for (field, value) in [
        ("connect_timeout_secs", json!(0)),
        ("connect_timeout_secs", json!(121)),
        ("query_timeout_secs", json!(0)),
        ("query_timeout_secs", json!(7201)),
        ("schema", json!("archway.sql-source/2")),
        ("dsn_env", json!("LD_PRELOAD")),
        ("name", json!("_east")),
        ("tables", json!([])),
    ] {
        let mut raw = document();
        raw[field] = value;
        assert_eq!(parse(raw).validate(), Err(SqlSourceError::InvalidSpec));
    }
    let mut raw = document();
    let mut second = raw["tables"][0].clone();
    second["target_table"] = json!("ITEMS");
    raw["tables"].as_array_mut().unwrap().push(second);
    assert!(parse(raw).validate().is_err());
}

#[test]
fn validates_names_bounds_and_exclusions() {
    for (field, value) in [
        ("table", json!("bad.table")),
        ("target_table", json!("x\"")),
        ("target_table", json!("_ARCHWAY_sql_state")),
        ("batch_rows", json!(0)),
        ("batch_rows", json!(1_000_001)),
        ("cursor_column", json!("é")),
        ("table", json!("a".repeat(64))),
        ("primary_key", json!([])),
        ("primary_key", json!(["id", "Id"])),
        ("exclude_columns", json!(["secret/data"])),
        ("exclude_columns", json!(["ID"])),
    ] {
        let mut raw = document();
        raw["tables"][0][field] = value;
        assert_eq!(parse(raw).validate(), Err(SqlSourceError::InvalidSpec));
    }
    let mut raw = document();
    raw["tables"][0]["cursor_column"] = json!("changed");
    raw["tables"][0]["exclude_columns"] = json!(["changed"]);
    assert!(parse(raw).validate().is_err());
}

#[test]
fn cdc_defaults_and_bounds() {
    use archway_data_sql_source::{CdcSnapshotMode, PgCdcSpec};
    let config = json!({
        "dsn_env":"EAST_DB",
        "slot_name":"orders_1",
        "publication_name":"_publication",
        "tables":document()["tables"],
    });
    let parse = |v| serde_json::from_value::<PgCdcSpec>(v).unwrap();
    let spec = parse(config.clone());
    spec.validate().unwrap();
    assert!(spec.require_readonly_role);
    assert!(!spec.allow_loopback_plaintext);
    assert_eq!(spec.max_wal_lag_bytes, 512 << 20);
    assert_eq!(spec.status_interval_ms, 10_000);
    assert_eq!(spec.idle_timeout_ms, 5_000);
    assert_eq!(spec.snapshot_mode, CdcSnapshotMode::InitialIfNoLsn);
    assert_eq!(spec.max_transactions, None);
    for (field, min, max) in [
        ("max_wal_lag_bytes", 1u64 << 20, 64u64 << 30),
        ("status_interval_ms", 100, 60_000),
        ("idle_timeout_ms", 50, 300_000),
        ("max_transactions", 1, 1_000_000),
    ] {
        for n in [min - 1, min, max, max + 1] {
            let mut raw = config.clone();
            raw[field] = json!(n);
            assert_eq!(parse(raw).validate().is_ok(), (min..=max).contains(&n));
        }
    }
    for field in ["slot_name", "publication_name"] {
        for name in ["", "UPPER", "2leading", "x'y", "a.b", &"a".repeat(64)] {
            let mut raw = config.clone();
            raw[field] = json!(name);
            assert_eq!(parse(raw).validate(), Err(SqlSourceError::InvalidSpec));
        }
    }
    for (field, value) in [
        ("max_rows", json!(1)),
        ("target_table", json!("_archway_cdc_state")),
        ("exclude_columns", json!(["id"])),
    ] {
        let mut raw = config.clone();
        raw["tables"][0][field] = value;
        assert_eq!(parse(raw).validate(), Err(SqlSourceError::InvalidSpec));
    }
    let mut unknown = config;
    unknown["dsn"] = json!(true);
    assert!(serde_json::from_value::<PgCdcSpec>(unknown).is_err());
}
