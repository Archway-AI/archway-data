//! Golden fixture + Python SP1 differential parity tests.

mod common;

use archway_data_manifest::{
    ConnectorKind, DestinationSpec, InvocationParams, StoreViewsMode, build_cli_args,
    canonical_connector_scope, connector_db_path, ensure_destination_enabled, load_manifest,
};
use chrono::{NaiveDate, TimeZone, Utc};
use serde_json::Value;

use common::*;

fn now() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 28, 10, 11, 12).unwrap()
        + chrono::Duration::microseconds(345_678)
}

fn load_fixture(
    path: &std::path::Path,
) -> (tempfile::TempDir, archway_data_manifest::StoreManifest) {
    let (dir, root) = temp_root();
    let mpath = stage_doc(&read_json(path), &root);
    let m = load_manifest(&mpath).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    (dir, m)
}

#[test]
fn example_store_golden_fixture_loads() {
    let (_d, m) = load_fixture(&repo_fixture("ecommerce-full-shadow.example.json"));
    assert!(m.is_v2());
    assert_eq!(m.merchant_id, "example-store");
    assert_eq!(m.store_timezone, "America/Los_Angeles");
    assert_eq!(m.connectors.len(), 10);
    let enabled: Vec<_> = m.enabled_connectors().map(|c| c.name.as_str()).collect();
    assert_eq!(
        enabled,
        [
            "shopify_main",
            "klaviyo_main",
            "meta_ads_main",
            "google_ads_main"
        ]
    );
    let ga4 = m.connector("ga4_events_shadow").unwrap();
    assert_eq!(ga4.provider, "bigquery_export");
    let custom = m.connector("custom_reviews_feed").unwrap();
    assert_eq!(custom.kind, ConnectorKind::DltSource);
    assert!(custom.source.is_some());
    assert!(m.store_views.enabled);
    assert_eq!(m.store_views.mode, StoreViewsMode::BootstrapSql);
    assert!(
        m.store_views
            .schema_map
            .iter()
            .any(|(k, v)| k == "shopify_main" && v == "shopify")
    );
    assert!(m.reconcile.enabled);
    assert_eq!(m.reconcile.checks.len(), 3);
    assert!(matches!(m.destination, DestinationSpec::DuckDb { .. }));
    ensure_destination_enabled(&m.destination).unwrap();
    for c in &m.connectors {
        let db = connector_db_path(&m, c).unwrap();
        assert!(
            db.starts_with(&m.state_root) || db.starts_with(&m.work_root),
            "{}",
            db.display()
        );
        assert!(db.ends_with(&c.database_filename));
    }
}

#[test]
fn tenant2_golden_fixture_loads() {
    let (_d, m) = load_fixture(&repo_fixture("tenant2-internal.example.json"));
    assert_eq!(m.merchant_id, "tenant2-internal");
    assert_eq!(m.connectors.len(), 3);
    assert_eq!(m.enabled_connectors().count(), 2);
    assert!(!m.reconcile.enabled);
    assert_eq!(m.store_views.schema_map.len(), 3);
}

#[test]
fn canonical_scopes_match_fixture_pipeline_names() {
    for f in [
        "ecommerce-full-shadow.example.json",
        "tenant2-internal.example.json",
    ] {
        let (_d, m) = load_fixture(&repo_fixture(f));
        for c in m
            .connectors
            .iter()
            .filter(|c| c.kind == ConnectorKind::ArchwayPackage)
        {
            let shard = c.incremental.get("shard_id").and_then(Value::as_str);
            let scope =
                canonical_connector_scope(&c.provider, &c.consumer_id, &c.account_id, shard)
                    .unwrap();
            let (pipeline, dataset) = scope;
            assert_eq!(pipeline, c.pipeline_name, "{f}:{}", c.name);
            if let Some(ds) = dataset {
                assert_eq!(ds, c.dataset_name, "{f}:{}", c.name);
            }
        }
    }
}

#[test]
fn python_sp1_differential_parity_vectors() {
    let vectors = read_json(&crate_fixture("python-parity-vectors.json"));
    let vectors = vectors.as_object().unwrap();
    assert_eq!(vectors.len(), 3);
    let mut checked = 0;
    for (fname, per) in vectors {
        let path = if fname == "all-providers.example.json" {
            crate_fixture(fname)
        } else {
            repo_fixture(fname)
        };
        let (_d, m) = load_fixture(&path);
        let per = per.as_object().unwrap();
        assert_eq!(per.len(), m.connectors.len(), "{fname}");
        for c in &m.connectors {
            let exp = &per[&c.name];
            let ctx = format!("{fname}:{}", c.name);
            assert_eq!(
                Value::Object(c.incremental.clone()),
                exp["incremental"],
                "{ctx} incremental"
            );

            let mut inc = InvocationParams::incremental(Some(now()));
            inc.history_cursor_date = Some("2026-12-20".into());
            let got = build_cli_args(c, &inc).unwrap_or_else(|e| panic!("{ctx}: {e}"));
            assert_eq!(
                serde_json::to_value(&got).unwrap(),
                exp["inc_args"],
                "{ctx} inc_args"
            );

            let mut bf = InvocationParams::backfill(
                NaiveDate::from_ymd_opt(2025, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2025, 1, 30).unwrap(),
                Some(now()),
            );
            bf.history_cursor_date = Some("2026-12-20".into());
            match (
                build_cli_args(c, &bf),
                exp.get("bf_args"),
                exp.get("bf_error"),
            ) {
                (Ok(got), Some(want), None) => {
                    assert_eq!(serde_json::to_value(&got).unwrap(), *want, "{ctx} bf_args")
                }
                (Err(e), None, Some(Value::String(want))) => {
                    assert_eq!(e.to_string(), *want, "{ctx} bf_error")
                }
                (got, want, err) => {
                    panic!("{ctx}: backfill mismatch got={got:?} want={want:?} err={err:?}")
                }
            }

            let mut rf = InvocationParams::incremental(Some(now()));
            rf.phase = Some("reference".into());
            let got = build_cli_args(c, &rf).unwrap_or_else(|e| panic!("{ctx}: {e}"));
            assert_eq!(
                serde_json::to_value(&got).unwrap(),
                exp["ref_args"],
                "{ctx} ref_args"
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 27);
}
