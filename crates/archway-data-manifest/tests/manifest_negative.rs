//! Fail-closed negative / security tests for the manifest loader.

mod common;

use std::fs;
use std::os::unix::fs::symlink;

use archway_data_manifest::{
    DestinationSpec, MAX_MANIFEST_BYTES, ManifestError, ensure_destination_enabled, load_manifest,
    parse_manifest_bytes, validate_service_url,
};
use serde_json::{Value, json};

use common::*;

/// Synthetic all-providers manifest, staged into a fresh temp root.
fn base() -> Value {
    read_json(&crate_fixture("all-providers.example.json"))
}

fn conn<'a>(doc: &'a mut Value, name: &str) -> &'a mut Value {
    doc["connectors"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|c| c["name"] == name)
        .unwrap()
}

fn load(doc: &Value) -> Result<archway_data_manifest::StoreManifest, ManifestError> {
    let (_dir, root) = temp_root();
    let path = stage_doc(doc, &root);
    load_manifest(&path)
}

#[track_caller]
fn expect_invalid(doc: &Value, needle: &str) -> String {
    match load(doc) {
        Ok(_) => panic!("manifest unexpectedly accepted (wanted error containing {needle:?})"),
        Err(ManifestError::Invalid(msg)) => {
            assert!(
                msg.contains(needle),
                "error {msg:?} does not contain {needle:?}"
            );
            msg
        }
        Err(other) => panic!("unexpected error variant: {other:?}"),
    }
}

#[test]
fn baseline_synthetic_manifest_is_valid() {
    let m = load(&base()).unwrap();
    assert_eq!(m.connectors.len(), 14);
}

#[test]
fn rejects_duplicate_keys_at_any_depth() {
    let err = parse_manifest_bytes(br#"{"schema": "archway.sync-manifest/2", "schema": "x"}"#)
        .unwrap_err();
    assert!(err.to_string().contains("duplicate"), "{err}");
    let text = serde_json::to_string(&base()).unwrap().replacen(
        "\"lookback_days\": 40",
        "\"lookback_days\": 40, \"lookback_days\": 41",
        1,
    );
    let text = text.replacen(
        "\"lookback_days\":40",
        "\"lookback_days\":40,\"lookback_days\":41",
        1,
    );
    let err = parse_manifest_bytes(text.as_bytes()).unwrap_err();
    assert!(err.to_string().contains("duplicate"), "{err}");
}

#[test]
fn rejects_nan_infinity_and_bom() {
    for bad in [
        &b"{\"a\": NaN}"[..],
        b"{\"a\": Infinity}",
        b"{\"a\": -Infinity}",
        b"\xef\xbb\xbf{}",
    ] {
        assert!(
            parse_manifest_bytes(bad).is_err(),
            "{:?}",
            String::from_utf8_lossy(bad)
        );
    }
}

#[test]
fn rejects_symlinked_manifest() {
    let (_dir, root) = temp_root();
    let real = stage_doc(&base(), &root);
    let link = root.join("link.json");
    symlink(&real, &link).unwrap();
    assert!(load_manifest(&real).is_ok());
    let err = load_manifest(&link).unwrap_err();
    assert!(err.to_string().contains("symlink"), "{err}");
}

#[test]
fn rejects_oversized_manifest() {
    let (_dir, root) = temp_root();
    let path = root.join("big.json");
    let mut body = b"{\"pad\": \"".to_vec();
    body.resize(MAX_MANIFEST_BYTES + 16, b'a');
    body.extend_from_slice(b"\"}");
    fs::write(&path, body).unwrap();
    let err = load_manifest(&path).unwrap_err();
    assert!(err.to_string().contains("exceeds"), "{err}");
}

#[test]
fn rejects_unknown_keys() {
    let mut doc = base();
    doc["surprise"] = json!(1);
    expect_invalid(&doc, "surprise");
    let mut doc = base();
    conn(&mut doc, "stripe_main")["surprise"] = json!(1);
    expect_invalid(&doc, "surprise");
    let mut doc = base();
    conn(&mut doc, "stripe_main")["incremental"]["surprise"] = json!(1);
    expect_invalid(&doc, "surprise");
}

#[test]
fn rejects_forbidden_required_env() {
    for name in [
        "DOPPLER_TOKEN",
        "PYTHONPATH",
        "LD_PRELOAD",
        "DYLD_INSERT_LIBRARIES",
    ] {
        let mut doc = base();
        conn(&mut doc, "stripe_main")["required_env"] = json!(["STRIPE_API_KEY", name]);
        expect_invalid(&doc, name);
    }
}

#[test]
fn rejects_ssrf_urls() {
    let cases = [
        ("jm", "base_url", "https://api.judge.me.evil.com/api/v1"),
        ("jm", "base_url", "https://judge.me.evil.com/api/v1"),
        ("gg", "base_url", "http://169.254.169.254/"),
        ("gg", "base_url", "https://169.254.169.254/"),
        ("rc", "base_url", "https://user@api.rechargeapps.com/"),
        ("rc", "base_url", "http://api.rechargeapps.com/"),
    ];
    for (name, key, url) in cases {
        let mut doc = base();
        conn(&mut doc, name)["incremental"][key] = json!(url);
        assert!(load(&doc).is_err(), "{name}.{key}={url} accepted");
    }
    let stripe: &[&str] = &["api.stripe.com"];
    assert!(
        validate_service_url("stripe", "https://api.stripe.com/v1", Some(stripe), None).is_ok()
    );
    for bad in [
        "https://user@api.stripe.com/v1",
        "https://user:pw@api.stripe.com/v1",
        "https://api.stripe.com.evil.com/v1",
        "https://169.254.169.254/latest/meta-data",
        "http://api.stripe.com/v1",
        "https://api.stripe.com/v1/../admin",
        "https://api.stripe.com:/v1",
        "https://api.stripe.com/v1#frag",
    ] {
        assert!(
            validate_service_url("stripe", bad, Some(stripe), None).is_err(),
            "{bad} accepted"
        );
    }
}

#[test]
fn rejects_unsafe_dlt_source_templates() {
    let cases: [(&str, Value); 3] = [
        ("shell metacharacter", json!(["--x", "a;rm -rf /"])),
        ("unknown placeholder", json!(["--x", "{nope}"])),
        ("--config override", json!(["--config", "/etc/evil.toml"])),
    ];
    for (label, tmpl) in cases {
        let mut doc = base();
        conn(&mut doc, "custom")["source"]["args_template"] = tmpl;
        assert!(
            matches!(load(&doc), Err(ManifestError::Invalid(_))),
            "{label} accepted"
        );
    }
    let mut doc = base();
    conn(&mut doc, "custom")["source"]["probe_args"] = json!(["$(id)"]);
    assert!(load(&doc).is_err(), "probe_args metachar accepted");
}

#[test]
fn rejects_search_console_list_data_state() {
    let mut doc = base();
    conn(&mut doc, "gsc")["incremental"]["data_state"] = json!([]);
    expect_invalid(&doc, "data_state");
}

#[test]
fn rejects_invalid_account_id() {
    for bad in ["", " padded", "has\nnewline", "a\u{0}b"] {
        let mut doc = base();
        conn(&mut doc, "rp")["account_id"] = json!(bad);
        expect_invalid(&doc, "account_id");
    }
}

#[test]
fn rejects_noncanonical_pipeline_name() {
    let mut doc = base();
    conn(&mut doc, "stripe_main")["pipeline_name"] = json!("stripe_custom");
    expect_invalid(&doc, "pipeline_name");
}

#[test]
fn non_duckdb_destinations_parse_but_are_not_enabled() {
    let dests = [
        json!({"kind": "bigquery", "project": "acme-proj", "location": "US", "credential_env": "GOOGLE_APPLICATION_CREDENTIALS"}),
        json!({"kind": "postgres", "dsn_env": "WAREHOUSE_DSN", "schema_prefix": "acme"}),
    ];
    for d in dests {
        let mut doc = base();
        doc["destination"] = d.clone();
        let m = load(&doc).unwrap_or_else(|e| panic!("{d}: {e}"));
        assert!(!matches!(m.destination, DestinationSpec::DuckDb { .. }));
        let err = ensure_destination_enabled(&m.destination).unwrap_err();
        assert!(
            matches!(err, ManifestError::DestinationNotEnabled { .. }),
            "{err:?}"
        );
        assert!(
            err.to_string().starts_with("destination_not_yet_enabled"),
            "{err}"
        );
    }
    let m = load(&base()).unwrap();
    ensure_destination_enabled(&m.destination).unwrap();
}

#[test]
fn iceberg_file_catalog_must_name_the_absolute_warehouse() {
    let iceberg = |catalog_uri: &str, warehouse: &str| {
        let mut doc = base();
        doc["destination"] = json!({"kind": "iceberg", "catalog_uri": catalog_uri, "warehouse": warehouse,
                                    "credential_env": "ICEBERG_TOKEN"});
        doc
    };
    for (uri, wh) in [
        ("file:///srv/lake", "/srv/lake"),
        ("file:///srv/lake", "/srv/lake/"),
        ("https://catalog.example.com/api", "/srv/lake"),
    ] {
        let m = load(&iceberg(uri, wh)).unwrap_or_else(|e| panic!("{uri} {wh}: {e}"));
        assert!(
            matches!(&m.destination, DestinationSpec::Iceberg { catalog_uri, .. } if catalog_uri == uri)
        );
        assert!(ensure_destination_enabled(&m.destination).is_err());
    }
    for (uri, wh) in [
        ("file:///srv/other", "/srv/lake"),
        ("file://relative/lake", "relative/lake"),
        ("file:///srv/../lake", "/srv/../lake"),
        ("file:///srv/lake?x=1", "/srv/lake?x=1"),
        ("file:///srv/l%61ke", "/srv/l%61ke"),
        ("file:///srv/lake", "s3://bucket/lake"),
    ] {
        expect_invalid(&iceberg(uri, wh), "catalog_uri file://");
    }
    expect_invalid(
        &iceberg("ftp://catalog.example.com", "/srv/lake"),
        "destination.catalog_uri must use https",
    );
}

#[test]
fn rejects_unknown_provider_and_schema() {
    let mut doc = base();
    doc["schema"] = json!("archway.sync-manifest/9");
    assert!(load(&doc).is_err());
    let mut doc = base();
    conn(&mut doc, "rp")["provider"] = json!("evil_provider");
    assert!(load(&doc).is_err());
}
