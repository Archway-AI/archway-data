//! The committed compatibility matrix must match the packs that generate it.
use std::{fs, path::PathBuf};

use archway_data_rest::{
    COMPATIBILITY_MATRIX_SCHEMA, builtin_pack_names, compatibility_matrix, pack_compatibility,
};

fn docs() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docs")
}

#[test]
fn committed_matrix_matches_the_generated_packs() {
    let matrix = compatibility_matrix().unwrap();
    let (json, markdown) = (matrix.to_json().unwrap(), matrix.to_markdown());
    let again = compatibility_matrix().unwrap();
    assert_eq!(
        again.to_json().unwrap(),
        json,
        "generation must be deterministic"
    );
    let files = [
        ("compatibility-matrix.json", json),
        ("compatibility-matrix.md", markdown),
    ];
    if std::env::var_os("ARCHWAY_UPDATE_COMPAT_MATRIX").is_some() {
        for (name, text) in &files {
            fs::write(docs().join(name), text).unwrap();
        }
    }
    for (name, text) in files {
        let committed = fs::read_to_string(docs().join(name)).unwrap_or_default();
        assert!(
            committed == text,
            "docs/{name} is stale: run ARCHWAY_UPDATE_COMPAT_MATRIX=1 cargo test -p archway-data-rest --test w6c_compat_matrix"
        );
    }
}

#[test]
fn matrix_covers_every_pack_with_keys_views_and_resolvable_references() {
    let matrix = compatibility_matrix().unwrap();
    assert_eq!(matrix.schema, COMPATIBILITY_MATRIX_SCHEMA);
    let mut names: Vec<_> = builtin_pack_names().collect();
    names.sort_unstable();
    assert_eq!(
        matrix
            .packs
            .iter()
            .map(|p| p.provider.as_str())
            .collect::<Vec<_>>(),
        names
    );
    for pack in &matrix.packs {
        assert!(!pack.tables.is_empty(), "{}", pack.provider);
        let typed = pack.view_schema.is_some();
        assert_eq!(typed, pack.fivetran_erd_baseline.is_some());
        for table in pack.tables.iter().chain(&pack.opt_in_tables) {
            assert!(!table.delete_semantics.is_empty() && !table.refresh.is_empty());
            if table.derived_from.is_some() {
                assert!(pack.supports(table.derived_from.as_deref().unwrap()));
                continue;
            }
            assert!(
                !table.primary_key.is_empty(),
                "{}.{}",
                pack.provider,
                table.table
            );
            if !typed {
                continue;
            }
            assert!(table.compat_view.is_some());
            let columns: Vec<_> = table.columns.iter().map(|c| c.name.as_str()).collect();
            for key in table.primary_key.iter().chain(table.foreign_keys.keys()) {
                assert!(
                    columns.contains(&key.as_str()),
                    "{}.{} {key}",
                    pack.provider,
                    table.table
                );
            }
            for target in table.foreign_keys.values() {
                let (parent, column) = target.split_once('.').unwrap();
                let parent = pack
                    .tables
                    .iter()
                    .chain(&pack.opt_in_tables)
                    .find(|t| t.table == parent)
                    .unwrap_or_else(|| panic!("{}: {target}", pack.provider));
                assert!(parent.columns.iter().any(|c| c.name == column), "{target}");
            }
        }
    }
}

#[test]
fn shopify_mapping_names_supported_and_missing_fivetran_tables() {
    let shopify = pack_compatibility("shopify").unwrap();
    for table in [
        "order",
        "order_line",
        "customer",
        "product",
        "refund",
        "order_tag",
        "orders",
    ] {
        assert!(shopify.supports(table), "{table}");
    }
    for table in ["payout", "metafield", "balance_transaction"] {
        assert!(!shopify.supports(table), "{table}");
    }
    assert_eq!(shopify.certification, "upstream_dbt_ci");
    let tag = shopify.table("order_tag").unwrap();
    assert_eq!(tag.derived_from.as_deref(), Some("order"));
    assert!(tag.columns.iter().any(|c| c.name == "order_id"));

    let klaviyo = pack_compatibility("klaviyo").unwrap();
    let opt_in: Vec<_> = klaviyo
        .opt_in_tables
        .iter()
        .map(|t| t.table.as_str())
        .collect();
    assert_eq!(opt_in, ["campaign_messages", "campaign_audiences"]);
    assert!(!klaviyo.supports("campaign_message"));

    let stripe = pack_compatibility("stripe").unwrap();
    assert_eq!(stripe.scd2_history_tables, ["customers", "subscriptions"]);
    assert_eq!(
        stripe.table("subscription_history").unwrap().history_mode,
        "scd2_available"
    );
    assert_eq!(
        stripe.table("charge").unwrap().history_mode,
        "current_state_only"
    );
    let ads = pack_compatibility("google_ads").unwrap();
    assert!(
        ads.table("campaign_stats")
            .unwrap()
            .refresh
            .contains("29 days ago")
    );
}
