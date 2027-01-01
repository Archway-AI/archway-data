mod common;

use archway_data_manifest::{ConnectorKind, DestinationSpec, PublishWriteMode, load_manifest};
use common::{read_json, repo_fixture, stage_doc, temp_root};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::symlink};

fn native() -> Value {
    json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "shop",
        "work_root": "/var/lib/archway-sync/work",
        "state_root": "/var/lib/archway-sync/state",
        "receipt_dir": "/var/lib/archway-sync/receipts",
        "connectors": [{
            "kind": "rest_source", "provider": "hubspot", "name": "hubspot",
            "spec_path": "sources/hubspot.rest.json", "dataset_name": "src_hubspot",
            "database_filename": "hubspot_raw.duckdb", "schedule":{"interval_seconds":3600}
        }]
    })
}

#[test]
fn studio_paths_are_relative_to_manifest_and_native_jobs_omit_python() {
    let (_dir, root) = temp_root();
    let expected = root.join("sources/hubspot.rest.json");
    fs::create_dir(root.join("sources")).unwrap();
    fs::write(&expected, "{}").unwrap();
    for (kind, expected_kind) in [
        ("rest_source", ConnectorKind::RestSource),
        ("rest_api", ConnectorKind::RestSource),
        ("sql_source", ConnectorKind::SqlSource),
    ] {
        let mut doc = native();
        doc["connectors"][0]["kind"] = json!(kind);
        let m = load_manifest(&stage_doc(&doc, &root)).unwrap();
        let c = &m.connectors[0];
        assert_eq!(c.kind, expected_kind);
        assert_eq!(c.spec_path.as_ref(), Some(&expected));
        assert!(c.venv_python.as_os_str().is_empty());
        let rendered = serde_json::to_value(c).unwrap();
        assert_eq!(rendered["kind"], expected_kind.as_str());
        assert!(rendered.get("venv_python").is_none());
        assert!(rendered.get("publish_targets").is_none());
    }
}

#[test]
fn existing_workers_serialize_without_any_native_fields() {
    let (_dir, root) = temp_root();
    let mut doc = read_json(&repo_fixture("ecommerce-full-shadow.example.json"));
    let m = load_manifest(&stage_doc(&doc, &root)).unwrap();
    for connector in &m.connectors {
        let rendered = serde_json::to_value(connector).unwrap();
        assert!(rendered.get("venv_python").is_some());
        assert!(rendered.get("spec_path").is_none());
        assert!(rendered.get("publish_targets").is_none());
    }
    doc["connectors"][0]["spec_path"] = json!("spec.json");
    assert!(load_manifest(&stage_doc(&doc, &root)).is_err());
}

#[test]
fn native_paths_refuse_links_traversal_and_non_files() {
    let (_dir, root) = temp_root();
    fs::create_dir(root.join("actual")).unwrap();
    fs::write(root.join("actual/spec.json"), "{}").unwrap();
    symlink("actual", root.join("alias")).unwrap();
    symlink("actual/spec.json", root.join("link.json")).unwrap();
    for path in [
        "",
        "alias/spec.json",
        "link.json",
        "actual",
        "../spec.json",
        "https://example.com/spec",
    ] {
        let mut doc = native();
        doc["connectors"][0]["spec_path"] = json!(path);
        assert!(load_manifest(&stage_doc(&doc, &root)).is_err(), "{path}");
    }
}

fn clickhouse() -> Value {
    json!({"kind":"clickhouse", "endpoint_url":"https://db.example.com",
        "database":"shop","username_env":"CH_USER","password_env":"CH_PASS"})
}

fn snowflake() -> Value {
    json!({"kind":"snowflake", "account":"org-shop","warehouse":"WH",
        "database":"shop","schema":"public","user_env":"SF_USER","oauth_token_env":"SF_OAUTH"})
}

#[test]
fn destination_credentials_exclude_plain_users_and_cover_publish_targets() {
    let (_dir, root) = temp_root();
    let mut doc = native();
    doc["destination"] = clickhouse();
    doc["connectors"][0]["publish_targets"] = json!([
        {"name":"snow","destination":snowflake(),"write_mode":"append","tables":["contacts"]},
        {"name":"lake","destination":{"kind":"parquet_lake","base_uri":"s3://bucket/prefix",
            "access_key_env":"S3_ACCESS","secret_key_env":"S3_SECRET"},
            "write_mode":"replace","live":true,"required":true}
    ]);
    let m = load_manifest(&stage_doc(&doc, &root)).unwrap();
    assert_eq!(m.destination.env_names(), ["CH_PASS", "CH_USER"]);
    assert_eq!(m.destination.secret_env_names(), ["CH_PASS"]);
    assert_eq!(
        serde_json::to_value(&m.destination).unwrap()["kind"],
        "clickhouse"
    );
    let targets = &m.connectors[0].publish_targets;
    assert_eq!(targets[0].write_mode, PublishWriteMode::Append);
    assert!(!targets[0].required && !targets[0].live);
    assert_eq!(targets[0].destination.env_names(), ["SF_OAUTH", "SF_USER"]);
    assert_eq!(targets[1].write_mode, PublishWriteMode::Replace);
    assert!(targets[1].required && targets[1].live);
    assert!(
        matches!(&targets[1].destination, DestinationSpec::ParquetLake(c) if c.partition_by_date)
    );
    assert_eq!(
        m.secret_env_names(),
        [
            "CH_PASS",
            "DOPPLER_TOKEN",
            "S3_ACCESS",
            "S3_SECRET",
            "SF_OAUTH"
        ]
    );
}

#[test]
fn publish_target_compat_views_are_opt_in_and_strictly_boolean() {
    let (_dir, root) = temp_root();
    let mut doc = native();
    doc["connectors"][0]["publish_targets"] = json!([
        {"name":"warehouse","destination":snowflake(),"write_mode":"replace"}
    ]);
    let path = stage_doc(&doc, &root);
    let m = load_manifest(&path).unwrap();
    let target = &m.connectors[0].publish_targets[0];
    assert!(!target.apply_compat_views);
    assert!(
        serde_json::to_value(target)
            .unwrap()
            .get("apply_compat_views")
            .is_none()
    );

    for value in [
        json!(true),
        json!(false),
        json!("true"),
        json!(1),
        json!(null),
    ] {
        doc["connectors"][0]["publish_targets"][0]["apply_compat_views"] = value.clone();
        let result = load_manifest(&stage_doc(&doc, &root));
        match value.as_bool() {
            Some(expected) => assert_eq!(
                result.unwrap().connectors[0].publish_targets[0].apply_compat_views,
                expected
            ),
            None => assert!(result.is_err()),
        }
    }
}

#[test]
fn closed_publish_targets_reject_invalid_or_unsafe_fields() {
    let (_dir, root) = temp_root();
    let mut doc = native();
    let good = json!({"name":"warehouse","destination":clickhouse(),"write_mode":"replace"});
    for invalid in [
        json!([]),
        json!([good, good]),
        json!([{"name":"x","destination":clickhouse(),"write_mode":"upsert"}]),
    ] {
        doc["connectors"][0]["publish_targets"] = invalid;
        assert!(load_manifest(&stage_doc(&doc, &root)).is_err());
    }
    for (key, value) in [
        ("tables", json!([])),
        ("tables", json!(["items", "ITEMS"])),
        ("tables", json!(["a.b"])),
        ("required", json!(1)),
        ("live", json!("true")),
        ("extra", json!(false)),
    ] {
        let mut bad = good.clone();
        bad[key] = value;
        doc["connectors"][0]["publish_targets"] = json!([bad]);
        assert!(load_manifest(&stage_doc(&doc, &root)).is_err(), "{key}");
    }
}

#[test]
fn destination_validation_runs_before_routing() {
    let (_dir, root) = temp_root();
    let mut doc = native();
    for (mut config, key, value) in [
        (clickhouse(), "database", "a.b"),
        (clickhouse(), "username_env", "PYTHONPATH"),
        (clickhouse(), "endpoint_url", "http://example.org"),
        (clickhouse(), "endpoint_url", "https:example.org"),
        (clickhouse(), "endpoint_url", "https://example.org/?q=1"),
        (clickhouse(), "unknown", "unsupported"),
        (snowflake(), "role", "a;b"),
        (snowflake(), "private_key_pem_env", "KEY_ENV"),
        (snowflake(), "endpoint_override", "https://example.org/api"),
        (
            json!({"kind":"parquet_lake"}),
            "base_uri",
            "file:///data/../lake",
        ),
        (
            json!({"kind":"parquet_lake"}),
            "base_uri",
            "s3://bucket/unsafe",
        ),
    ] {
        config[key] = json!(value);
        doc["destination"] = config;
        assert!(load_manifest(&stage_doc(&doc, &root)).is_err(), "{key}");
    }
}

#[test]
fn rest_sources_accept_date_window_backfill_but_sql_sources_refuse_it() {
    let (_dir, root) = temp_root();
    fs::create_dir(root.join("sources")).unwrap();
    fs::write(root.join("sources/hubspot.rest.json"), "{}").unwrap();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "chunk_days": 7});
    for (kind, accepted) in [("rest_source", true), ("sql_source", false)] {
        let mut doc = native();
        doc["connectors"][0]["kind"] = json!(kind);
        doc["connectors"][0]["backfill"] = backfill.clone();
        let loaded = load_manifest(&stage_doc(&doc, &root));
        assert_eq!(loaded.is_ok(), accepted, "{kind}");
        if let Ok(m) = loaded {
            let spec = &m.connectors[0].backfill;
            assert!(spec.enabled);
            assert_eq!(spec.chunk_days, 7);
        }
    }
}
