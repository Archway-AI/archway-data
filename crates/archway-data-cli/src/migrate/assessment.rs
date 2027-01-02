//! A read-only readiness report for moving an export to archway-data. It reads only the
//! input file and reports identifier-shaped names; any other user text is counted, never
//! echoed.
use std::collections::{BTreeMap, BTreeSet};

use archway_data_rest::{
    HttpMethod, PackCompatibility, ProjectPack, RestSourceSpec, RestStreamSpec, SOURCE_SCHEMA_V2,
    WriteDisposition, pack_table_mapping, project_pack,
};
use serde_json::{Value, json};

use super::inventory::{Tables, classify, document, entries};
use super::{Args, Result, Source};

const SCHEMA: &str = "archway.migration-assessment/1";

fn deletion_semantics(source: Source) -> &'static str {
    match source {
        Source::Rest("shopify" | "shopify_bulk") => {
            "Orders and products merge by id. Deleted products and cancelled orders stay as rows; Fivetran's _fivetran_deleted flag has no equivalent, so filter parity queries on status instead."
        }
        Source::Rest("stripe") => {
            "Stripe objects merge by id. Stripe deletes few objects, and deleted customers stay in raw tables until a full re-sync; compare on _fivetran_deleted = false."
        }
        Source::Rest(_) => {
            "Streams merge by primary key. Rows deleted at the source stay until a full re-sync, where Fivetran soft-deletes them with _fivetran_deleted. Compare parity on _fivetran_deleted = false."
        }
        Source::Sql("postgres") => {
            "PostgreSQL snapshots merge by key and retain keys absent from the snapshot, so hard deletes are not removed. Logical-replication CDC propagates hard deletes; use CDC where Fivetran used soft deletes."
        }
        Source::Sql(_) => {
            "MySQL snapshots merge by key and retain keys absent from the snapshot, so hard deletes are not removed and are not soft-deleted either."
        }
        Source::Package(_) => {
            "The dlt adapter decides delete handling per resource. Verify it against _fivetran_deleted before cutover."
        }
        Source::Stub => {
            "No native connector. Define primary keys and a delete strategy in a custom rest_source or dlt_source."
        }
    }
}

/// The connector's built-in native pack, if it has one.
fn native_pack(source: Source) -> Option<ProjectPack> {
    match source {
        Source::Rest(provider) => project_pack(provider, "assess_probe").ok(),
        _ => None,
    }
}

const SCD2_INITIALIZATION: &str = "Switching an already-populated merge table to scd2 leaves its existing rows with NULL history metadata, so unchanged rows drop out of active-row views: backfill that metadata, or load scd2 streams into a fresh table (or re-sync) instead.";

/// Only the streams in `history_mode_gaps` that accept scd2 may take it. Report-window
/// and replace-by-parent streams require merge, and embedded child tables follow their
/// parent stream.
const CAPABILITY: &str = "Follow each table's history_mode_gaps remedy: report-window and replace-by-parent streams require merge, and embedded child tables follow their parent stream.";

fn history(source: Source, tables: &Tables, map: &TableMap) -> String {
    let n = tables.modes.get("history").copied().unwrap_or(0);
    let pack = native_pack(source);
    let v2 = pack.is_some_and(|p| p.spec.schema == SOURCE_SCHEMA_V2);
    // Every mapped history table lives on a stream that cannot take scd2.
    let blocked = !map.history_gaps.is_empty() && map.scd2_streams.is_empty();
    match (n, source) {
        (0, _) => "No Fivetran history-mode tables. Merge disposition matches.".to_owned(),
        (_, Source::Rest(_)) if v2 && blocked => format!(
            "{n} history-mode table(s): none of the matching Archway streams accepts write_disposition \"scd2\". {CAPABILITY} Snapshot those tables or keep Fivetran for their history."
        ),
        (_, Source::Rest(_)) if v2 && !backfill(source).is_null() => {
            format!(
                "{n} history-mode table(s): chunked backfill supports only merge and insert_only, so backfill first and set write_disposition \"scd2\" on the matching streams only after the backfill completes. {CAPABILITY} Row versions start from that point. {SCD2_INITIALIZATION}"
            )
        }
        (_, Source::Rest(_)) if v2 => {
            format!(
                "{n} history-mode table(s): set write_disposition \"scd2\" on the matching streams. {CAPABILITY} This pack has no incremental root stream and so no chunked backfill, so row versions start from the first sync with scd2 enabled. {SCD2_INITIALIZATION}"
            )
        }
        (_, Source::Rest(_)) => format!(
            "{n} history-mode table(s): this connector's native pack uses archway.rest-source/1, which rejects write_disposition \"scd2\". Port the source to archway.rest-source/2 before enabling scd2, snapshot the raw tables, or keep Fivetran for those tables. {SCD2_INITIALIZATION}"
        ),
        _ => format!(
            "{n} history-mode table(s): this connector has no native SCD2 mode. Snapshot the raw tables or keep Fivetran for those tables."
        ),
    }
}

const STRICT: &str = "connect --live-probe --require-readonly";
const SCOPES: &str = "connect --live-probe (without --require-readonly because the source uses POST), then confirm the credential has only read-only scopes in the provider's admin console";

fn rest_probe(spec: &RestSourceSpec) -> &'static str {
    if spec.probe.is_none() && spec.streams.iter().any(|s| s.async_job.is_some()) {
        return "connect --live-probe refuses this source with async_job_probe_unsafe. Add an explicit probe to the spec to avoid starting an export job. Confirm read-only scopes in the provider's admin console.";
    }
    let effective = |s: &RestStreamSpec| {
        s.async_job
            .as_ref()
            .map_or(s.method, |job| job.submit_method)
    };
    let get_only = spec
        .probe
        .as_ref()
        .is_none_or(|probe| probe.method == HttpMethod::Get)
        && spec.streams.iter().all(|s| effective(s) == HttpMethod::Get);
    if get_only { STRICT } else { SCOPES }
}

fn live_probe(source: Source) -> Value {
    match source {
        Source::Sql(_) => json!(STRICT),
        Source::Rest(_) => {
            json!(native_pack(source).map_or(SCOPES, |pack| rest_probe(&pack.spec)))
        }
        Source::Package(_) => json!(
            "connect --live-probe, then confirm the credential has only read-only scopes in the provider's admin console"
        ),
        Source::Stub => Value::Null,
    }
}

/// Chunked backfill windows root streams by their incremental cursor, so a provider whose
/// built-in pack has no incremental root stream gets no recommendation.
fn backfill(source: Source) -> Value {
    let has_incremental_root = native_pack(source).is_some_and(|p| {
        p.spec
            .streams
            .iter()
            .any(|s| s.parent_stream.is_none() && s.incremental.is_some())
    });
    let (Source::Rest(provider), true) = (source, has_incremental_root) else {
        return Value::Null;
    };
    let chunk_days = match provider {
        "shopify" | "stripe" | "klaviyo" | "recharge" => 14,
        _ => 30,
    };
    json!({
        "enabled": true, "order": "newest_first", "chunk_days": chunk_days,
        "start_date": "<first day of the Fivetran historical sync>",
    })
}

const BACKFILL_NOTE: &str = "Windows that hit a page, record or parent cap bisect automatically down to one day, and each half starts with a fresh budget. A child stream's page and record caps are one budget shared by every parent in the window, so a one-day window that still truncates needs higher caps. Use merge or insert_only dispositions while backfill is enabled.";

/// `history_mode_gaps[].coverage`: an scd2 profile keeps row versions from cutover on,
/// but versions Fivetran already holds are not migrated.
const PROSPECTIVE_ONLY: &str = "prospective_only";
/// `history_mode_gaps[].coverage`: nothing generated keeps row versions for the table.
const UNSUPPORTED_HISTORY: &str = "unsupported";

/// Per-table status of every enabled upstream table against the native pack.
#[derive(Default)]
struct TableMap {
    supported: Vec<String>,
    unsupported: Vec<String>,
    history_gaps: Vec<Value>,
    /// `(table, coverage)` of every history gap, in `history_gaps` order.
    history_coverage: Vec<(String, &'static str)>,
    /// Streams a history gap's remedy puts on scd2 (directly or through the profile).
    scd2_streams: BTreeSet<String>,
    /// History-mode tables whose Archway table already keeps row versions (scd2).
    history_preserved: usize,
    /// Enabled tables the Python adapter maps.
    adapter_defined: usize,
    /// Enabled tables with a DuckDB-verified compatibility view.
    compat_views: usize,
    /// Enabled tables whose deletes do not behave as they did upstream.
    deletion_divergent: usize,
    deletion_gaps: Vec<Value>,
    statuses: BTreeMap<String, Value>,
}

/// The history remedy for a stream, from what the stream can actually do, and the
/// stream the remedy switches to scd2, if any.
fn stream_remedy(
    stream: &RestStreamSpec,
    pack: Option<&PackCompatibility>,
) -> (String, Option<String>) {
    let name = &stream.name;
    if stream.replace_window.is_some() {
        return (
            format!(
                "{name} replaces a trailing report window and requires write_disposition \"merge\", so it cannot keep row versions. Keep merge (restated days are replaced, older days stay), snapshot the table, or keep Fivetran for its history."
            ),
            None,
        );
    }
    if stream.replace_by_parent {
        return (
            format!(
                "{name} replaces the rows of each refreshed parent and requires write_disposition \"merge\", so it cannot keep row versions. Snapshot the table or keep Fivetran for its history."
            ),
            None,
        );
    }
    let profile = pack
        .and_then(|p| p.table(name))
        .is_some_and(|t| t.history_mode == "scd2_available");
    let remedy = if profile {
        format!(
            "Generate the pack with the scd2_history profile, which sets write_disposition \"scd2\" on {name}."
        )
    } else {
        format!(
            "No history profile covers {name}. Set write_disposition \"scd2\" on that stream before cutover, or keep Fivetran for this table."
        )
    };
    (remedy, Some(name.clone()))
}

/// The history remedy for an Archway table. Raw v1 packs reject scd2, and an embedded
/// child table has no disposition of its own.
fn history_remedy(
    spec: Option<&RestSourceSpec>,
    pack: Option<&PackCompatibility>,
    table: &str,
) -> (String, Option<String>) {
    let Some(spec) = spec else {
        return (
            format!(
                "No native pack defines {table}. Snapshot the raw table or keep Fivetran for its history."
            ),
            None,
        );
    };
    if spec.schema != SOURCE_SCHEMA_V2 {
        return (
            format!(
                "{table} comes from a raw {} pack, which rejects write_disposition \"scd2\". Port the source to archway.rest-source/2, snapshot the raw table, or keep Fivetran for this table.",
                spec.schema
            ),
            None,
        );
    }
    let same = |name: &str| name.eq_ignore_ascii_case(table);
    if let Some(parent) = spec
        .streams
        .iter()
        .find(|s| s.child_tables.iter().any(|c| same(&c.name)))
    {
        let (remedy, stream) = stream_remedy(parent, pack);
        return (
            format!(
                "{table} is embedded in {} rows and inherits their lifecycle, so it takes no write_disposition of its own. {remedy}",
                parent.name
            ),
            stream,
        );
    }
    match spec.streams.iter().find(|s| same(&s.name)) {
        Some(stream) => stream_remedy(stream, pack),
        None => (
            format!(
                "No stream defines {table}. Snapshot the raw table or keep Fivetran for its history."
            ),
            None,
        ),
    }
}

fn map_tables(source: Source, connector: &str, tables: &Tables) -> TableMap {
    let pack: Option<PackCompatibility> = match source {
        Source::Rest(provider) => pack_table_mapping(provider).ok(),
        _ => None,
    };
    let spec = native_pack(source).map(|p| p.spec);
    let mut out = TableMap::default();
    for ((schema, name), &mode) in &tables.enabled_modes {
        // An unqualified table takes the connector name as its schema unless an
        // explicitly namespaced table already has that label.
        let qualified = if schema.is_empty() {
            if tables
                .enabled_modes
                .contains_key(&(connector.to_owned(), name.clone()))
            {
                format!("{connector}.<default>.{name}")
            } else {
                format!("{connector}.{name}")
            }
        } else {
            format!("{schema}.{name}")
        };
        let mapped = pack.as_ref().and_then(|p| p.table(name));
        let status = match (source, mapped) {
            (Source::Rest(_), Some(_)) | (Source::Sql(_), _) => "supported",
            (Source::Package(_), _) => "adapter_defined",
            _ => "unsupported",
        };
        match status {
            "supported" => out.supported.push(qualified.clone()),
            "unsupported" => out.unsupported.push(qualified.clone()),
            _ => out.adapter_defined += 1,
        }
        let mut entry = json!({"status": status, "fivetran_sync_mode": mode});
        if let Some(&label) = tables.source_modes.get(&(schema.clone(), name.clone())) {
            entry["source_sync_mode"] = json!(label);
        }
        if let Some(t) = mapped {
            let stream = t.derived_from.as_deref().map_or(t.table.as_str(), |view| {
                pack.as_ref()
                    .and_then(|p| p.table(view))
                    .map_or(view, |parent| parent.table.as_str())
            });
            entry["archway_table"] = json!(stream);
            entry["compat_view"] = json!(t.compat_view);
            entry["history_mode"] = json!(t.history_mode);
            if mode == "history" && t.history_mode != "scd2" {
                let (remedy, scd2) = history_remedy(spec.as_ref(), pack.as_ref(), stream);
                // Only a profile-backed scd2 stream keeps row versions without a
                // hand-edited spec, and even then only from cutover on.
                let profiled = scd2.as_deref().is_some_and(|s| {
                    pack.as_ref()
                        .and_then(|p| p.table(s))
                        .is_some_and(|t| t.history_mode == "scd2_available")
                });
                let coverage = if profiled {
                    PROSPECTIVE_ONLY
                } else {
                    UNSUPPORTED_HISTORY
                };
                out.scd2_streams.extend(scd2);
                out.history_coverage.push((qualified.clone(), coverage));
                out.history_gaps.push(json!({
                    "table": qualified, "archway_table": stream, "remedy": remedy,
                    "coverage": coverage,
                }));
            }
            out.history_preserved += usize::from(mode == "history" && t.history_mode == "scd2");
            out.compat_views += usize::from(t.compat_view.is_some());
            // A replaced table drops rows deleted upstream, as Fivetran's live mode
            // does. Every other pairing keeps or flags deleted rows differently.
            let replaces = mode == "live" && t.write_disposition == WriteDisposition::Replace;
            out.deletion_divergent += usize::from(!replaces);
            out.deletion_gaps.push(json!({
                "table": qualified,
                "fivetran_sync_mode": mode,
                "archway_delete_semantics": t.delete_semantics,
            }));
        } else {
            // No verified pack table: the delete behaviour is not established.
            out.deletion_divergent += 1;
            if mode == "history" && status != "unsupported" {
                out.history_coverage
                    .push((qualified.clone(), UNSUPPORTED_HISTORY));
                out.history_gaps.push(json!({
                    "table": qualified, "archway_table": name,
                    "remedy": format!(
                        "This connector has no native SCD2 mode for {name}. Snapshot the raw table or keep Fivetran for its history."
                    ),
                    "coverage": UNSUPPORTED_HISTORY,
                }));
            }
        }
        out.statuses.insert(qualified, entry);
    }
    out
}

pub(super) fn report(args: &Args) -> Result<Value> {
    let (doc, scrubbed) = document(args)?;
    let items = entries(&doc, &args.from)?;
    let mut counts = BTreeMap::new();
    let mut connectors = Vec::new();
    let mut totals: BTreeMap<&str, usize> = BTreeMap::new();
    let mut blocking = Vec::new();
    let mut inventory_gaps = Vec::new();
    let mut history_gaps: Vec<(String, &'static str)> = Vec::new();
    for (i, item) in items.iter().enumerate() {
        let source = classify(&doc, item)?;
        let provider = source.provider();
        let n = counts.entry(provider).or_insert(0);
        *n += 1;
        let name = if *n == 1 {
            provider.to_owned()
        } else {
            format!("{provider}_{n}")
        };
        let (classification, kind) = match source {
            Source::Rest(_) => ("native_rust", "rest_source"),
            Source::Sql(_) => ("native_rust", "sql_source"),
            Source::Package(_) => ("dlt_adapter", "archway_package"),
            Source::Stub => ("unsupported", "custom_rest_source"),
        };
        let streams: Vec<String> = match source {
            Source::Rest(pack) => project_pack(pack, &name)
                .map(|p| p.spec.streams.into_iter().map(|s| s.name).collect())
                .unwrap_or_default(),
            _ => Vec::new(),
        };
        let tables = Tables::collect(item);
        let mut map = map_tables(source, &name, &tables);
        // A name that is not an identifier cannot be matched to any Archway table. It
        // stays a blocker under a positional label, so free text is never echoed.
        let unnamed_gap = if !matches!(source, Source::Package(_)) {
            map.unsupported
                .extend(tables.unnamed_enabled_refs.iter().map(|label| {
                    if label.starts_with('<') {
                        format!("{name}.{label}")
                    } else {
                        label.clone()
                    }
                }));
            tables.unnamed_enabled
        } else {
            0
        };
        // `connector:schema.table`, so equal tables in two connections stay distinct.
        blocking.extend(map.unsupported.iter().map(|t| format!("{name}:{t}")));
        let inventory = tables.inventory_status();
        if !tables.inventory_complete() {
            inventory_gaps.push(format!("{name}:inventory_{inventory}"));
            // Each conflict names its table and every mode declared for it.
            inventory_gaps.extend(tables.conflicts.iter().map(|(table, modes)| {
                let modes: Vec<&str> = modes.iter().copied().collect();
                format!("{name}:sync_mode_conflict:{table}({})", modes.join("|"))
            }));
            *totals.entry("incomplete_inventories").or_default() += 1;
        } else if tables.enabled_count() == 0 {
            *totals
                .entry("connectors_without_enabled_tables")
                .or_default() += 1;
        }
        *totals.entry("tables_supported").or_default() += map.supported.len();
        *totals.entry("tables_unsupported").or_default() += map.unsupported.len();
        *totals.entry("unnamed_unmapped_tables").or_default() += unnamed_gap;
        *totals.entry("history_mode_gaps").or_default() += map.history_gaps.len();
        *totals.entry("tables_adapter_defined").or_default() += map.adapter_defined;
        *totals.entry("compat_views").or_default() += map.compat_views;
        *totals.entry("history_preserved").or_default() += map.history_preserved;
        *totals.entry("deletion_divergent").or_default() += map.deletion_divergent;
        history_gaps.extend(
            map.history_coverage
                .iter()
                .map(|(table, coverage)| (format!("{name}:{table}"), *coverage)),
        );
        let paused = item.get("paused").and_then(Value::as_bool).unwrap_or(false);
        *totals.entry(classification).or_default() += 1;
        *totals.entry("paused").or_default() += usize::from(paused);
        *totals.entry("tables_enabled").or_default() += tables.enabled_count();
        *totals.entry("tables_excluded").or_default() += tables.excluded_count();
        *totals.entry("history_mode_tables").or_default() +=
            tables.modes.get("history").copied().unwrap_or(0);
        connectors.push(json!({
            "input_index": i, "name": name, "provider": provider,
            "classification": classification, "archway_kind": kind, "paused": paused,
            "native_streams": streams,
            "schemas": {"enabled": tables.schemas_enabled, "excluded": tables.schemas_excluded},
            "tables": {
                "enabled": tables.enabled, "excluded": tables.excluded,
                "unnamed_enabled": tables.unnamed_enabled,
                "unnamed_excluded": tables.unnamed_excluded,
            },
            "inventory": {
                "status": inventory,
                "sources": tables.inventory.sources,
                "table_entries": tables.inventory.entries,
                "malformed_entries": tables.inventory.malformed,
            },
            "fivetran_sync_modes": tables.modes,
            "supported_tables": map.supported,
            "unsupported_tables": map.unsupported,
            "unnamed_unmapped_tables": unnamed_gap,
            "history_mode_gaps": map.history_gaps,
            "deletion_semantics_gaps": map.deletion_gaps,
            "table_status": map.statuses,
            "deletion_semantics": deletion_semantics(source),
            "history_mode_recommendation": history(source, &tables, &map),
            "live_probe_recommendation": live_probe(source),
            "recommended_backfill": backfill(source),
            "recommended_backfill_note": if backfill(source).is_null() {
                Value::Null
            } else {
                json!(BACKFILL_NOTE)
            },
        }));
    }
    let count = |key: &str| totals.get(key).copied().unwrap_or(0);
    // Never "ready" while any enabled upstream table has no Archway table or view, or
    // while any table inventory is missing, empty or malformed. Precedence: custom
    // sources, then named missing tables (both actionable from the report), then
    // unverifiable inventories, then Python adapters. A well-formed inventory that
    // disables every table is explicit and does not block its connector, but the report
    // needs at least one verified enabled table before it can be ready.
    blocking.sort();
    blocking.dedup();
    if inventory_gaps.is_empty() && count("tables_enabled") == 0 {
        inventory_gaps.push("report:no_enabled_tables".to_owned());
    }
    // History gaps: a profile-backed (prospective-only) gap blocks until the operator
    // accepts the loss of earlier row versions; a gap nothing covers always blocks.
    let accept = args.accept_prospective_history;
    let prospective = history_gaps
        .iter()
        .filter(|(_, coverage)| *coverage == PROSPECTIVE_ONLY)
        .count();
    let mut history_blockers: Vec<String> = history_gaps
        .iter()
        .filter(|(_, coverage)| !(accept && *coverage == PROSPECTIVE_ONLY))
        .map(|(table, coverage)| format!("{table} ({coverage})"))
        .collect();
    history_blockers.sort();
    let accepted_history_loss = accept && prospective > 0;
    // Every history-mode table is preserved, prospective-only or uncovered. A table
    // with no Archway table at all is a missing table first, and uncovered here.
    let history_tables = count("history_mode_tables");
    let historical_coverage = if history_tables == 0 {
        "not_required"
    } else if history_tables > count("history_preserved") + prospective {
        "unsupported_blocked"
    } else if prospective == 0 {
        "preserved"
    } else if accept {
        "prospective_only_accepted"
    } else {
        "prospective_only_blocked"
    };
    // Precedence: custom sources, then named missing tables, then unverifiable
    // inventories, then unresolved history, then Python adapters.
    let readiness = if count("unsupported") > 0 {
        "needs_custom_sources"
    } else if count("tables_unsupported") > 0 {
        "blocked_missing_tables"
    } else if !inventory_gaps.is_empty() {
        "blocked_incomplete_inventory"
    } else if historical_coverage.ends_with("_blocked") {
        "blocked_history_gaps"
    } else if count("dlt_adapter") > 0 {
        "needs_python_adapters"
    } else {
        "ready"
    };
    // The same verdict in the conclusions' own vocabulary.
    let cutover_readiness = match readiness {
        "needs_custom_sources" => "blocked_unsupported_connectors",
        "needs_python_adapters" => "ready_with_python_adapter",
        other => other,
    };
    let mapped = count("tables_supported") + count("tables_adapter_defined");
    let table_mapping_coverage = match (mapped, count("tables_unsupported")) {
        (0, _) => "unsupported",
        (_, 0) => "complete",
        _ => "partial",
    };
    let deletion_compatibility = if count("tables_enabled") == 0 {
        "not_applicable"
    } else if count("deletion_divergent") > 0 {
        "divergent"
    } else {
        "compatible"
    };
    // Only compatibility-view availability is checked: no downstream model is ever
    // executed, so this never claims the transformations are verified. Every mapped
    // table having a view still leaves the models to be run against them.
    let views = count("compat_views");
    let transformation_compatibility = if mapped == 0 {
        "unknown"
    } else if views == 0 {
        "none"
    } else if views == mapped && count("tables_unsupported") == 0 {
        "compat_views_available"
    } else {
        "partial_compat_views"
    };
    let conclusions = json!({
        "inventory_completeness": if inventory_gaps.is_empty() { "complete" } else { "incomplete" },
        "table_mapping_coverage": table_mapping_coverage,
        "historical_coverage": historical_coverage,
        "deletion_compatibility": deletion_compatibility,
        "transformation_compatibility": transformation_compatibility,
        "cutover_readiness": cutover_readiness,
    });
    let checklist = [
        "Generate the project: archway-data migrate --from <platform> --input <export> --output-dir <dir>. Connectors start disabled.",
        "Set credentials and enable each connector. The connect --live-probe command skips disabled connectors. Run doctor and follow each connector's live_probe_recommendation.",
        "Add the recommended backfill block where one is given and rerun backfill until it exits 0 with status \"ok\" (no backfill_coverage_gap or other error) and progress.completed equals progress.total. Equal counts alone are not enough: a run can report every retained chunk completed and still fail on a coverage gap. Providers without an incremental root stream get no chunked backfill.",
        "Dual-run for 7 days. Days 1 and 2 connect and backfill. Days 3 through 6 run four consecutive daily shadow-diff parity gates. Day 7 is cutover. Keep the Fivetran connector active and schedule archway-data sync into a separate schema.",
        "Gate cutover on four consecutive daily shadow-diff ready_to_cutover certificates with coverage.complete true, plus a reconcile with exact decimal parity for revenue tables, excluding _fivetran_deleted rows. Restart the four-day count after any failed day.",
        "Repoint BI and dbt sources, pause (do not delete) the Fivetran connector, and keep it 14 days for rollback.",
    ];
    Ok(json!({
        "schema": SCHEMA,
        "source_platform": args.from,
        "read_only": true,
        "files_written": 0,
        "readiness": readiness,
        "conclusions": conclusions,
        "accepted_history_loss": accepted_history_loss,
        "blocking_gaps": blocking,
        "inventory_gaps": inventory_gaps,
        "history_blockers": history_blockers,
        "summary": {
            "connectors": connectors.len(),
            "native_rust": count("native_rust"),
            "dlt_adapter": count("dlt_adapter"),
            "unsupported": count("unsupported"),
            "paused": count("paused"),
            "tables_enabled": count("tables_enabled"),
            "tables_excluded": count("tables_excluded"),
            "history_mode_tables": count("history_mode_tables"),
            "tables_supported": count("tables_supported"),
            "tables_unsupported": count("tables_unsupported"),
            "unnamed_unmapped_tables": count("unnamed_unmapped_tables"),
            "history_mode_gaps": count("history_mode_gaps"),
            "incomplete_inventories": count("incomplete_inventories"),
            "connectors_without_enabled_tables": count("connectors_without_enabled_tables"),
        },
        "connectors": connectors,
        "cutover_checklist": checklist,
        "scrubbed_secret_fields": scrubbed,
    }))
}

#[test]
fn custom_async_source_without_a_probe_requires_one_before_connecting() {
    let spec = serde_json::from_value(json!({
        "schema": SOURCE_SCHEMA_V2,
        "name": "custom_export",
        "base_url": "https://api.example.com",
        "streams": [{
            "name": "sales",
            "async_job": {
                "submit_path": "/reports", "submit_method": "POST",
                "job_id_path": "id", "poll_path": "/reports/{job_id}",
                "status_path": "status", "done_values": ["ready"], "failed_values": ["failed"],
                "download_url_path": "result.url", "format": "csv"
            }
        }]
    }))
    .unwrap();
    let advice = rest_probe(&spec);
    assert!(advice.contains("async_job_probe_unsafe"), "{advice}");
    assert!(
        !advice.starts_with("connect --live-probe (without"),
        "{advice}"
    );
    assert!(!advice.contains("--require-readonly"), "{advice}");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn history_gap(provider: &'static str, schema: &str, table: &str) -> (String, TableMap) {
        let item = json!({"schemas": {schema: {"tables": {table: {"sync_mode": "HISTORY"}}}}});
        let tables = Tables::collect(&item);
        let map = map_tables(Source::Rest(provider), provider, &tables);
        assert_eq!(map.history_gaps.len(), 1, "{provider}.{table}");
        let remedy = map.history_gaps[0]["remedy"].as_str().unwrap().to_owned();
        let text = history(Source::Rest(provider), &tables, &map);
        // The connector summary never contradicts the table remedy.
        if map.scd2_streams.is_empty() {
            assert!(!text.contains("set write_disposition"), "{text}");
        }
        (remedy, map)
    }

    #[test]
    fn v1_raw_packs_never_get_scd2_advice() {
        for (provider, table) in [("github", "issues"), ("tiktok_ads", "campaigns")] {
            let Some(stream) = pack_table_mapping(provider)
                .unwrap()
                .tables
                .iter()
                .map(|t| t.table.clone())
                .find(|t| t == table)
            else {
                panic!("{provider} has no {table}");
            };
            let (remedy, map) = history_gap(provider, "main", &stream);
            assert!(
                remedy.contains("rejects write_disposition \"scd2\""),
                "{remedy}"
            );
            assert!(remedy.contains("archway.rest-source/2"), "{remedy}");
            assert!(!remedy.contains("Set write_disposition"), "{remedy}");
            assert!(!remedy.contains("scd2_history profile"), "{remedy}");
            assert!(map.scd2_streams.is_empty());
        }
    }

    #[test]
    fn report_window_streams_keep_merge_and_never_get_scd2() {
        for (provider, table) in [
            ("google_ads", "campaign_stats"),
            ("ga4", "property_daily_metrics"),
        ] {
            let (remedy, map) = history_gap(provider, provider, table);
            assert!(
                remedy.contains("requires write_disposition \"merge\""),
                "{remedy}"
            );
            assert!(!remedy.contains("Set write_disposition"), "{remedy}");
            assert!(!remedy.contains("scd2_history profile"), "{remedy}");
            assert!(map.scd2_streams.is_empty());
        }
    }

    #[test]
    fn embedded_child_tables_follow_their_parent_stream() {
        for table in ["balance_transaction_fees", "fee"] {
            let (remedy, map) = history_gap("stripe", "stripe", table);
            assert!(
                remedy.starts_with(
                    "balance_transaction_fees is embedded in balance_transactions rows"
                ),
                "{remedy}"
            );
            assert!(
                remedy.contains("takes no write_disposition of its own"),
                "{remedy}"
            );
            assert!(!remedy.contains("on balance_transaction_fees"), "{remedy}");
            assert!(
                remedy.contains("No history profile covers balance_transactions"),
                "{remedy}"
            );
            assert_eq!(
                map.scd2_streams.iter().collect::<Vec<_>>(),
                ["balance_transactions"]
            );
        }
        // A profile-covered stream points at the profile.
        let spec = native_pack(Source::Rest("stripe")).unwrap().spec;
        let pack = pack_table_mapping("stripe").unwrap();
        let (remedy, stream) = history_remedy(Some(&spec), Some(&pack), "subscriptions");
        assert!(remedy.contains("scd2_history profile"), "{remedy}");
        assert_eq!(stream.as_deref(), Some("subscriptions"));
    }
}
