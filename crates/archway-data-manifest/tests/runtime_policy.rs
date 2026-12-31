mod common;

use archway_data_manifest::{
    MANIFEST_SCHEMA_V1, MANIFEST_SCHEMA_V2, ManifestError, SchemaDriftPolicy, StoreManifest,
    WorkerPoolSpec, load_manifest,
};
use common::{crate_fixture, read_json, stage_doc, temp_root};
use serde_json::{Value, json};

fn base() -> Value {
    let mut doc = read_json(&crate_fixture("all-providers.example.json"));
    doc["connectors"].as_array_mut().unwrap().truncate(3);
    doc
}

fn load(doc: &Value) -> Result<StoreManifest, ManifestError> {
    let (_dir, root) = temp_root();
    load_manifest(&stage_doc(doc, &root))
}

#[test]
fn both_manifest_versions_default_to_evolve_and_keep_their_serialized_shape() {
    for schema in [MANIFEST_SCHEMA_V1, MANIFEST_SCHEMA_V2] {
        let mut doc = base();
        doc["schema"] = json!(schema);
        let manifest = load(&doc).unwrap();
        assert_eq!(manifest.worker_pool, WorkerPoolSpec::default());
        assert_eq!(
            manifest.connectors[0].schema_drift_policy,
            SchemaDriftPolicy::Evolve
        );
        let serialized = serde_json::to_value(&manifest).unwrap();
        assert!(serialized.get("worker_pool").is_none());
        assert!(
            serialized["connectors"][0]
                .get("schema_drift_policy")
                .is_none()
        );

        for pool in [
            json!({"replenish_on_recycle": false}),
            json!({"prewarm_on_start": false}),
        ] {
            doc["worker_pool"] = pool;
            let serialized = serde_json::to_value(load(&doc).unwrap()).unwrap();
            assert_eq!(serialized["worker_pool"], doc["worker_pool"]);
        }

        doc["worker_pool"] = json!({
            "idle_ttl_seconds": 86400,
            "max_workers_per_venv": 16,
            "max_rss_mb": 16384,
            "max_jobs_per_worker": 10000,
            "replenish_on_recycle": false,
            "prewarm_on_start": true
        });
        for (i, policy) in ["evolve", "warn", "freeze"].into_iter().enumerate() {
            doc["connectors"][i]["schema_drift_policy"] = json!(policy);
        }
        let manifest = load(&doc).unwrap();
        assert_eq!(manifest.recommended_idle_ttl_seconds(), 86400);
        assert_eq!(
            serde_json::to_value(manifest.worker_pool).unwrap(),
            doc["worker_pool"]
        );
        assert_eq!(
            manifest.connectors[0].schema_drift_policy,
            SchemaDriftPolicy::Evolve
        );
        assert_eq!(
            manifest.connectors[1].schema_drift_policy,
            SchemaDriftPolicy::Warn
        );
        assert_eq!(
            manifest.connectors[2].schema_drift_policy,
            SchemaDriftPolicy::Freeze
        );
    }
}

#[test]
fn auto_ttl_uses_only_enabled_fixed_intervals_and_clamps_only_the_auto_value() {
    let mut doc = base();
    doc["connectors"][0]["schedule"] = json!({"interval_seconds": 1800});
    doc["connectors"][1]["schedule"] = json!({"interval_seconds": 3600});
    doc["connectors"][2]["schedule"] = json!({"interval_seconds": 86400});
    assert_eq!(load(&doc).unwrap().recommended_idle_ttl_seconds(), 7200);
    doc["connectors"][2]["enabled"] = json!(false);
    assert_eq!(load(&doc).unwrap().recommended_idle_ttl_seconds(), 3900);
    doc["connectors"][1]["schedule"] = json!({"cron": "0 0 * * *"});
    assert_eq!(load(&doc).unwrap().recommended_idle_ttl_seconds(), 2100);
    doc["connectors"][0]["enabled"] = json!(false);
    assert_eq!(load(&doc).unwrap().recommended_idle_ttl_seconds(), 300);
    doc["worker_pool"] = json!({"idle_ttl_seconds": 60});
    assert_eq!(load(&doc).unwrap().recommended_idle_ttl_seconds(), 60);
}

#[test]
fn pool_limits_are_inclusive_and_strictly_typed() {
    let mut doc = base();
    for (field, lo, hi) in [
        ("idle_ttl_seconds", 60, 86400),
        ("max_workers_per_venv", 1, 16),
        ("max_rss_mb", 64, 16384),
        ("max_jobs_per_worker", 1, 10000),
    ] {
        for limit in [lo, hi] {
            doc["worker_pool"] = json!({field: limit});
            load(&doc).unwrap();
        }
        for invalid in [
            json!(lo - 1),
            json!(hi + 1),
            json!(true),
            json!("90"),
            json!(90.0),
            Value::Null,
        ] {
            doc["worker_pool"] = json!({field: invalid});
            assert!(load(&doc).unwrap_err().to_string().contains(field));
        }
    }
    for invalid in [
        json!([]),
        Value::Null,
        json!({"unknown": 1}),
        json!({"prewarm_on_start": 1}),
        json!({"prewarm_on_start": null}),
        json!({"replenish_on_recycle": "true"}),
    ] {
        doc["worker_pool"] = invalid;
        assert!(load(&doc).unwrap_err().to_string().contains("worker_pool"));
    }
    doc["worker_pool"] = json!({});
    for invalid in [json!("ignore"), json!("Freeze"), json!(true), Value::Null] {
        doc["connectors"][0]["schema_drift_policy"] = invalid;
        assert!(
            load(&doc)
                .unwrap_err()
                .to_string()
                .contains("schema_drift_policy")
        );
    }
}
