#![forbid(unsafe_code)]
mod common;
use archway_data_destinations::{
    DestinationRouter, ExtendedDestinationSpec, InMemoryClickHouseTransport,
    InMemorySnowflakeTransport, PublishTarget, WriteMode, auto_publish::target_publish_id,
    is_valid_publish_id, publish_to_targets,
};
use serde_json::json;
use std::collections::BTreeMap;

fn target(name: &str, spec: ExtendedDestinationSpec, required: bool) -> PublishTarget {
    PublishTarget {
        name: name.into(),
        spec,
        required,
        tables: Some(vec!["orders".into()]),
        write_mode: WriteMode::Replace,
    }
}

#[test]
fn isolated_targets_can_be_retried_on_the_same_router() {
    let tmp = common::scratch();
    let path = tmp.root.join("source.duckdb");
    common::shop_db(&path);
    let original = std::fs::read(&path).unwrap();
    let clickhouse = ExtendedDestinationSpec::ClickHouse(
        serde_json::from_value(json!({
            "endpoint_url":"https://warehouse.invalid", "database":"shop", "password_env":"CH_PASS"
        }))
        .unwrap(),
    );
    let lake = ExtendedDestinationSpec::ParquetLake(
        serde_json::from_value(json!({
            "base_uri":format!("file://{}/lake",tmp.root.display())
        }))
        .unwrap(),
    );
    let mut failing = target("optional", clickhouse.clone(), false);
    failing.tables = Some(vec!["synthetic".into()]);
    let mut targets = vec![
        target("lake", lake, true),
        failing,
        target("ch", clickhouse.clone(), true),
        target("another", clickhouse, true),
    ];
    let transport = InMemoryClickHouseTransport::new();
    let mut router =
        DestinationRouter::new(BTreeMap::from([("CH_PASS".into(), "synthetic".into())]))
            .with_clickhouse_transport(Box::new(transport.clone()));
    let report = publish_to_targets("shop", &path, "run1", &targets, &mut router);
    assert_eq!(report.schema, "archway.auto-publish/1");
    assert!(report.all_required_ok);
    assert_eq!((report.targets_ok, report.targets_failed), (3, 1));
    assert_eq!(
        report.results[2].publish_id,
        "run1_ch_ea16e06279e82e41ddeb950a39513ad9"
    );
    assert_eq!(report.results[0].receipt.as_ref().unwrap().rows_exported, 4);
    assert!(
        report.results[1]
            .error
            .as_ref()
            .unwrap()
            .contains("[REDACTED]")
    );
    assert!(
        !serde_json::to_string(&report)
            .unwrap()
            .contains("synthetic")
    );
    targets[1].required = true;
    let retry = publish_to_targets("shop", &path, "run1", &targets, &mut router);
    assert!(!retry.all_required_ok);
    assert_eq!(retry.targets_ok, 3);
    assert!(
        retry
            .results
            .iter()
            .filter_map(|r| r.receipt.as_ref())
            .all(|r| r.replayed)
    );
    assert_eq!(transport.inserts(), 2);
    assert_eq!(std::fs::read(&path).unwrap(), original);
}

#[test]
fn bounded_keys_retain_distinct_suffixes_and_reject_ambiguous_targets() {
    let run = "a".repeat(200);
    let id = target_publish_id(&run, "one/two");
    assert!(is_valid_publish_id(&id));
    assert_eq!(id, target_publish_id(&run, "one/two"));
    assert_ne!(id, target_publish_id(&run, "one two"));
    assert_ne!(id, target_publish_id(&run, "other"));
    let dup = target(
        "same",
        ExtendedDestinationSpec::Manifest(Default::default()),
        true,
    );
    let report = publish_to_targets(
        "shop",
        "missing",
        "run",
        &[dup.clone(), dup],
        &mut DestinationRouter::new(BTreeMap::new()),
    );
    assert_eq!(report.targets_failed, 2);
    assert!(
        report
            .results
            .iter()
            .all(|r| r.error.as_ref().unwrap().contains("unique"))
    );
}

#[test]
fn batch_preserves_usernames_in_receipt_keys_and_scrubs_credentials() {
    let tmp = common::scratch();
    let source = tmp.root.join("source.duckdb");
    common::exec(&source, "CREATE TABLE default_loader AS SELECT 1 AS id");
    let clickhouse = ExtendedDestinationSpec::ClickHouse(
        serde_json::from_value(json!({
            "endpoint_url":"https://warehouse.invalid", "database":"shop",
            "username_env":"CH_USER", "password_env":"CH_PASS"
        }))
        .unwrap(),
    );
    let snowflake = ExtendedDestinationSpec::Snowflake(
        serde_json::from_value(json!({
            "account":"org-account", "warehouse":"WH", "database":"DATA", "schema":"STAGE",
            "user_env":"SF_USER", "oauth_token_env":"SF_BEARER"
        }))
        .unwrap(),
    );
    let mut router = DestinationRouter::new(BTreeMap::from([
        ("CH_USER".into(), "default".into()),
        ("SF_USER".into(), "loader".into()),
        ("CH_PASS".into(), "synthetic_ch".into()),
        ("SF_BEARER".into(), "synthetic_sf".into()),
    ]))
    .with_clickhouse_transport(Box::new(InMemoryClickHouseTransport::new()))
    .with_snowflake_transport(Box::new(InMemorySnowflakeTransport::new()));
    let mut targets = [
        target("ch", clickhouse, true),
        target("sf", snowflake, true),
    ];
    for target in &mut targets {
        target.tables = Some(vec!["default_loader".into()]);
    }
    let report = publish_to_targets(
        "shop",
        &source,
        "synthetic_ch_synthetic_sf",
        &targets,
        &mut router,
    );
    assert!(report.all_required_ok);
    assert!(
        !serde_json::to_string(&report)
            .unwrap()
            .contains("synthetic")
    );
    for result in report.results {
        let receipt = result.receipt.unwrap();
        assert_eq!(receipt.tables_published, ["default_loader"]);
        assert!(receipt.checksums.contains_key("default_loader"));
        assert!(receipt.table_outcomes.contains_key("default_loader"));
    }
}

#[test]
fn batch_scrubs_nested_credential_fields_from_other_targets() {
    let tmp = common::scratch();
    let source = tmp.root.join("source.duckdb");
    common::shop_db(&source);
    let marker = "synthetic_field";
    let config = serde_json::from_value(json!({
        "base_uri": "gs://bucket/lake", "gcs_credential_env": "GCS"
    }))
    .unwrap();
    let credentials = json!({
        "type":"service_account", "private_key_id":marker, "client_email":"test@example.invalid",
        "private_key":"invalid"
    });
    let mut router =
        DestinationRouter::new(BTreeMap::from([("GCS".into(), credentials.to_string())]));
    let local = ExtendedDestinationSpec::Manifest(Default::default());
    let mut bad = target("bad", local.clone(), false);
    bad.tables = Some(vec![marker.into()]);
    let targets = [
        target(
            "remote",
            ExtendedDestinationSpec::ParquetLake(config),
            false,
        ),
        bad,
        target("native", local, true),
    ];
    let report = publish_to_targets("shop", &source, marker, &targets, &mut router);
    assert!(report.all_required_ok);
    assert_eq!((report.targets_ok, report.targets_failed), (1, 2));
    assert!(report.results[2].receipt.is_some());
    assert!(!serde_json::to_string(&report).unwrap().contains(marker));
}
