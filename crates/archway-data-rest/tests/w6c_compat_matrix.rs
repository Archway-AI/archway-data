//! The committed compatibility matrix must match the packs that generate it, and every
//! column type it lists must be the type a real DuckDB database gives that column.
use std::{collections::BTreeMap, fs, path::PathBuf};

use archway_data_rest::{
    COMPATIBILITY_MATRIX_SCHEMA, CompatibilityMatrix, GeneratedPack, PackCompatibility,
    TableCompatibility, WriteDisposition, builtin_pack_names, compatibility_matrix,
    generate_erd_pack, list_erd_packs, materialize_erd_pack_offline, pack_compatibility,
    pack_table_mapping,
};
use serde_json::Value;

fn docs() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docs")
}

/// Generating the matrix replays every pack, so share one copy per test process.
fn matrix() -> &'static CompatibilityMatrix {
    static MATRIX: std::sync::OnceLock<CompatibilityMatrix> = std::sync::OnceLock::new();
    MATRIX.get_or_init(|| compatibility_matrix().unwrap())
}

fn entry(provider: &str) -> &'static PackCompatibility {
    matrix()
        .packs
        .iter()
        .find(|p| p.provider == provider)
        .unwrap()
}

#[test]
fn committed_matrix_matches_the_generated_packs() {
    let (json, markdown) = (matrix().to_json().unwrap(), matrix().to_markdown());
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
    let matrix = matrix();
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
            for column in &table.columns {
                assert!(
                    !column.column_type.is_empty() && column.column_type != "derived",
                    "{}.{}.{}",
                    pack.provider,
                    table.table,
                    column.name
                );
            }
            if typed {
                assert!(!table.view_columns.is_empty(), "{}", table.table);
                let synced = table
                    .view_columns
                    .iter()
                    .find(|c| c.name == "_fivetran_synced")
                    .unwrap_or_else(|| panic!("{}.{}", pack.provider, table.table));
                if table.derived_from.is_none() {
                    assert_eq!(synced.source.as_deref(), Some("_archway_extracted_at"));
                }
            }
            if table.derived_from.is_some() {
                assert!(pack.supports(table.derived_from.as_deref().unwrap()));
                assert!(table.columns.is_empty());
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
    let shopify = entry("shopify");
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
    let order_id = tag.view_columns.iter().find(|c| c.name == "order_id");
    assert_eq!(order_id.unwrap().column_type, "bigint");
    let index = tag.view_columns.iter().find(|c| c.name == "index");
    assert_eq!(index.unwrap().column_type, "bigint");

    let klaviyo = entry("klaviyo");
    assert!(klaviyo.opt_in_tables.is_empty());
    for table in [
        "campaign_messages",
        "campaign_message",
        "campaign_audiences",
        "campaign_audience",
    ] {
        assert!(klaviyo.supports(table), "{table}");
    }

    let stripe = pack_compatibility("stripe").unwrap();
    assert_eq!(
        serde_json::to_value(&stripe).unwrap(),
        serde_json::to_value(entry("stripe")).unwrap()
    );
    assert_eq!(stripe.scd2_history_tables, ["customers", "subscriptions"]);
    assert_eq!(
        stripe.table("subscription_history").unwrap().history_mode,
        "scd2_available"
    );
    assert_eq!(
        stripe.table("charge").unwrap().history_mode,
        "current_state_only"
    );
    for (pack, table) in [
        ("google_ads", "campaign_stats"),
        ("ga4", "property_daily_metrics"),
    ] {
        assert!(
            entry(pack)
                .table(table)
                .unwrap()
                .refresh
                .contains("[local_today - 30d, local_today)")
        );
    }
}

#[test]
fn dtc_preview_packs_publish_declared_types() {
    for (provider, table, column, expected) in [
        (
            "attentive",
            "events",
            "timestamp",
            "timestamp with time zone",
        ),
        ("yotpo", "products", "price", "decimal(18,4)"),
        ("okendo", "reviews", "is_verified", "boolean"),
        (
            "pinterest_ads",
            "campaign_analytics_daily",
            "spend_in_dollar",
            "decimal(18,4)",
        ),
        (
            "snapchat_ads",
            "campaign_stats_daily",
            "spend_micro",
            "bigint",
        ),
    ] {
        let pack = entry(provider);
        assert_eq!(pack.certification, "preview");
        for t in &pack.tables {
            for c in &t.columns {
                assert!(c.declared, "{provider}.{}.{}", t.table, c.name);
            }
        }
        let columns = canonical(pack.table(table).unwrap());
        assert_eq!(columns[column], expected, "{provider}.{table}.{column}");
    }
}

#[test]
fn dtc_campaign_reports_merge_without_window_deletes() {
    for (provider, daily, group) in [
        ("pinterest_ads", "campaign_analytics_daily", "ad_groups"),
        ("snapchat_ads", "campaign_stats_daily", "ad_squads"),
    ] {
        let pack = pack_table_mapping(provider).unwrap();
        assert_eq!(pack.scd2_history_tables, ["campaigns", group, "ads"]);
        for table in &pack.scd2_history_tables {
            assert_eq!(pack.table(table).unwrap().history_mode, "scd2_available");
        }
        let report = pack.table(daily).unwrap();
        assert_eq!(report.history_mode, "current_state_only");
        assert_eq!(report.primary_key, ["ad_account_id", "campaign_id", "date"]);
        assert_eq!(report.write_disposition, WriteDisposition::Merge);
        assert_eq!(report.refresh, "Full read every sync");
        assert!(report.delete_semantics.contains("Retain rows absent"));
    }
}

/// `(name, lowercased type)` of every column DuckDB's `DESCRIBE` reports, in order.
fn describe(db: &duckdb::Connection, schema: &str, relation: &str) -> Vec<(String, String)> {
    db.prepare(&format!("DESCRIBE \"{schema}\".\"{relation}\""))
        .unwrap_or_else(|e| panic!("{schema}.{relation}: {e}"))
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?.to_lowercase(),
            ))
        })
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap()
}

fn canonical(table: &TableCompatibility) -> BTreeMap<String, String> {
    table
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.column_type.clone()))
        .collect()
}

fn view(table: &TableCompatibility) -> Vec<(String, String)> {
    table
        .view_columns
        .iter()
        .map(|c| (c.name.clone(), c.column_type.clone()))
        .collect()
}

fn typed_packs(matrix: &[PackCompatibility]) -> Vec<(GeneratedPack, Vec<TableCompatibility>)> {
    let entry = |name: &str| matrix.iter().find(|p| p.provider == name).unwrap();
    list_erd_packs()
        .iter()
        .map(|name| (generate_erd_pack(name).unwrap(), entry(name).tables.clone()))
        .collect()
}

/// Replay every typed pack into a real DuckDB database and compare DESCRIBE output for each
/// canonical table and compatibility view with the generated and the committed matrix.
#[test]
fn every_matrix_column_type_matches_a_real_duckdb_replay() {
    let matrix = matrix();
    let committed: Value = serde_json::from_str(
        &fs::read_to_string(docs().join("compatibility-matrix.json")).unwrap(),
    )
    .unwrap();
    let committed_columns = |provider: &str, table: &str, key: &str| -> Vec<(String, String)> {
        let pack = committed["packs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["provider"] == provider)
            .unwrap_or_else(|| panic!("committed {provider}"));
        let entry = pack["tables"]
            .as_array()
            .unwrap()
            .iter()
            .chain(pack["opt_in_tables"].as_array().unwrap())
            .find(|t| t["table"] == table)
            .unwrap_or_else(|| panic!("committed {provider}.{table}"));
        entry[key]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| {
                (
                    c["name"].as_str().unwrap().to_owned(),
                    c["type"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    for (pack, tables) in typed_packs(&matrix.packs) {
        let provider = pack.spec.name.clone();
        let temp = tempfile::tempdir().unwrap();
        let (path, _) =
            materialize_erd_pack_offline(&pack, &temp.path().canonicalize().unwrap()).unwrap();
        let db = duckdb::Connection::open(&path).unwrap();
        let (source, views) = (
            &pack.compat_view_options.source_schema,
            &pack.compat_view_options.view_schema,
        );
        let created: Vec<String> = db
            .prepare("SELECT view_name FROM duckdb_views() WHERE schema_name = ? ORDER BY 1")
            .unwrap()
            .query_map([views], |r| r.get(0))
            .unwrap()
            .collect::<duckdb::Result<_>>()
            .unwrap();
        let mut listed: Vec<String> = tables
            .iter()
            .filter_map(|t| t.compat_view.clone())
            .collect();
        listed.sort();
        assert_eq!(listed, created, "{provider}: every view is listed");
        for table in &tables {
            let label = format!("{provider}.{}", table.table);
            let view_name = table.compat_view.as_deref().unwrap();
            let real_view = describe(&db, views, view_name);
            assert_eq!(view(table), real_view, "{label} view {view_name}");
            assert_eq!(
                committed_columns(&provider, &table.table, "view_columns"),
                real_view,
                "committed {label}"
            );
            if table.derived_from.is_some() {
                continue;
            }
            let child = pack
                .spec
                .streams
                .iter()
                .any(|s| s.child_tables.iter().any(|c| c.name == table.table));
            let real: BTreeMap<String, String> = describe(&db, source, &table.table)
                .into_iter()
                .filter(|(name, _)| {
                    !name.starts_with("_archway_") || (child && name == "_archway_array_index")
                })
                .collect();
            assert_eq!(canonical(table), real, "{label}");
            let committed: BTreeMap<_, _> = committed_columns(&provider, &table.table, "columns")
                .into_iter()
                .collect();
            assert_eq!(committed, real, "committed {label}");
        }
    }
}

/// Independently of the fixtures: tables created from the matrix's canonical types plus the
/// loader's metadata columns yield exactly the matrix's view types through the view SQL.
#[test]
fn view_types_follow_from_canonical_types_through_the_view_sql() {
    let matrix = matrix();
    for (pack, tables) in typed_packs(&matrix.packs) {
        let db = duckdb::Connection::open_in_memory().unwrap();
        let source = &pack.compat_view_options.source_schema;
        db.execute_batch(&format!("CREATE SCHEMA \"{source}\""))
            .unwrap();
        for stream in &pack.spec.streams {
            let scd2 = stream.write_disposition == WriteDisposition::Scd2;
            let names = std::iter::once((&stream.name, false))
                .chain(stream.child_tables.iter().map(|c| (&c.name, true)));
            for (name, child) in names {
                let table = tables.iter().find(|t| &t.table == name).unwrap();
                let mut ddl = vec![
                    "_archway_pk VARCHAR".to_owned(),
                    "_archway_cursor VARCHAR".into(),
                    "_archway_extracted_at VARCHAR".into(),
                    "_archway_raw_json VARCHAR".into(),
                ];
                if child {
                    ddl.push("_archway_parent_pk VARCHAR".into());
                }
                if scd2 {
                    ddl.extend([
                        "_archway_valid_from VARCHAR".into(),
                        "_archway_valid_to VARCHAR".into(),
                        "_archway_is_current BOOLEAN".into(),
                    ]);
                }
                ddl.extend(
                    table
                        .columns
                        .iter()
                        .map(|c| format!("\"{}\" {}", c.name, c.column_type)),
                );
                db.execute_batch(&format!(
                    "CREATE TABLE \"{source}\".\"{name}\" ({})",
                    ddl.join(", ")
                ))
                .unwrap();
            }
        }
        db.execute_batch(&pack.compat_views_sql)
            .unwrap_or_else(|e| panic!("{}: {e}", pack.spec.name));
        for table in &tables {
            let name = table.compat_view.as_deref().unwrap();
            assert_eq!(
                view(table),
                describe(&db, &pack.compat_view_options.view_schema, name),
                "{}.{name}",
                pack.spec.name
            );
        }
    }
}

#[test]
fn matrix_types_fix_child_indexes_metadata_and_retyped_view_columns() {
    let matrix = matrix();
    for pack in &matrix.packs {
        for table in pack.tables.iter().chain(&pack.opt_in_tables) {
            for column in &table.view_columns {
                assert!(!column.column_type.is_empty(), "{}", table.table);
            }
            if let Some(index) = table
                .columns
                .iter()
                .find(|c| c.name == "_archway_array_index")
            {
                assert_eq!(
                    index.column_type, "bigint",
                    "{}.{}",
                    pack.provider, table.table
                );
                assert!(index.declared);
            }
        }
    }
    let stripe = entry("stripe");
    let fees = stripe.table("fee").unwrap();
    let index = fees
        .view_columns
        .iter()
        .find(|c| c.name == "index")
        .unwrap();
    assert_eq!(
        (index.column_type.as_str(), index.source.as_deref()),
        ("bigint", Some("_archway_array_index"))
    );
    for view in ["charge", "subscription_history"] {
        let table = stripe.table(view).unwrap();
        let canonical = table.columns.iter().find(|c| c.name == "livemode").unwrap();
        assert_eq!(
            (canonical.column_type.as_str(), canonical.declared),
            ("boolean", true)
        );
        let compat = table
            .view_columns
            .iter()
            .find(|c| c.name == "livemode")
            .unwrap();
        assert_eq!(compat.column_type, "boolean", "{view}");
    }
    // Metadata aliases such as _fivetran_id read an _archway_ column with its real type.
    let metadata: Vec<_> = matrix
        .packs
        .iter()
        .flat_map(|p| p.tables.iter())
        .flat_map(|t| t.view_columns.iter())
        .filter(|c| {
            c.source
                .as_deref()
                .is_some_and(|s| s.starts_with("_archway_"))
        })
        .filter(|c| c.name != "_fivetran_synced")
        .collect();
    assert!(
        metadata.iter().any(|c| c.name == "_fivetran_id"),
        "{metadata:?}"
    );
    assert!(metadata.iter().all(|c| !c.column_type.is_empty()));
    // Klaviyo keeps epoch seconds in the table and exposes a timestamp in the view.
    let klaviyo = entry("klaviyo");
    let events = klaviyo.table("event").unwrap();
    let timestamp = events
        .columns
        .iter()
        .find(|c| c.name == "timestamp")
        .unwrap();
    assert_eq!(
        (
            timestamp.column_type.as_str(),
            timestamp.compat_type.as_deref()
        ),
        ("bigint", Some("timestamp with time zone"))
    );
    // The mapping used by migration readiness needs no replay and claims no column types.
    let mapping = pack_table_mapping("stripe").unwrap();
    assert_eq!(mapping.tables.len(), stripe.tables.len());
    assert!(
        mapping
            .tables
            .iter()
            .all(|t| t.columns.is_empty() && t.view_columns.is_empty())
    );
}
