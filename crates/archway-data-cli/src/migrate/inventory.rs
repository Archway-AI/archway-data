//! Parse exports and normalize source identities, table selections and sync modes.
use std::collections::{BTreeMap, BTreeSet};

use archway_data_core::read_regular_file_bounded;
use archway_data_manifest::{Provider, parse_strict_json};
use archway_data_rest::builtin_pack_names;
use serde_json::Value;

use super::{Args, MAX_BYTES, Result, Source, yaml};

impl Source {
    fn identify(label: &str) -> Self {
        let label = label.split_once("->").map_or(label, |(source, _)| source);
        let normalized = label
            .trim()
            .to_ascii_lowercase()
            .replace([' ', '-', '.'], "_");
        let mut label = normalized.as_str();
        for prefix in ["airbyte/", "airbyte_", "fivetran_", "source_"] {
            label = label.strip_prefix(prefix).unwrap_or(label);
        }
        let label = label
            .split([':', '→'])
            .next()
            .unwrap_or_default()
            .trim_end_matches('_');
        let label = match label {
            "hub_spot" => "hubspot",
            "git_hub" => "github",
            "post_hog" => "posthog",
            "tiktok" | "tik_tok_ads" | "tiktok_marketing" => "tiktok_ads",
            "facebook_ads" | "facebook_marketing" | "facebook" => "meta_ads",
            "google_adwords" | "adwords" => "google_ads",
            "google_analytics_4" | "google_analytics" | "google_analytics_data_api" => "ga4",
            other => other,
        };
        if let Some(pack) = builtin_pack_names().find(|name| *name == label) {
            return Self::Rest(pack);
        }
        match label {
            "postgres" | "postgresql" | "postgre_sql" | "postgres_rds" => Self::Sql("postgres"),
            "mysql" | "my_sql" => Self::Sql("mysql"),
            "mariadb" | "maria_db" => Self::Sql("mariadb"),
            "google_search_console" => Self::Package(Provider::SearchConsole),
            "bigquery" | "google_bigquery" => Self::Package(Provider::BigQueryExport),
            "judge_me" => Self::Package(Provider::Judgeme),
            other => match Provider::parse(other) {
                Some(Provider::DltSource) | None => Self::Stub,
                Some(p) => Self::Package(p),
            },
        }
    }
}

fn scrub_fields(value: &mut Value) -> usize {
    match value {
        Value::Array(values) => values.iter_mut().map(scrub_fields).sum(),
        Value::Object(fields) => fields
            .iter_mut()
            .map(|(key, value)| {
                let nested = scrub_fields(value);
                let key = key.to_ascii_lowercase().replace(['_', '-', ' '], "");
                if [
                    "token",
                    "secret",
                    "password",
                    "passwd",
                    "apikey",
                    "privatekey",
                    "credential",
                    "authorization",
                    "accesskey",
                    "dsn",
                ]
                .iter()
                .any(|pattern| key.contains(pattern))
                {
                    *value = Value::Null;
                    nested + 1
                } else {
                    nested
                }
            })
            .sum(),
        _ => 0,
    }
}

fn source_id(item: &Value) -> Option<&str> {
    item.get("sourceId")
        .or_else(|| item.get("source_id"))?
        .as_str()
}

fn identify(item: &Value) -> Result<Source> {
    if let Some(label) = item.as_str().filter(|s| !s.trim().is_empty()) {
        return Ok(Source::identify(label));
    }
    let mut found = false;
    for path in [
        "/sourceDefinition/name",
        "/sourceDefinition/dockerRepository",
        "/sourceDefinition",
        "/source_definition",
        "/definition/name",
        "/definition",
        "/source_definition/name",
        "/sourceDefinitionName",
        "/source_definition_name",
        "/dockerRepository",
        "/docker_repository",
        "/service",
        "/sourceType",
        "/source_type",
        "/sourceConnector",
        "/source_connector",
        "/connectorType",
        "/connector_type",
        "/provider",
        "/sourceName",
        "/source_name",
        "/connector",
        "/connectorName",
        "/connector_name",
        "/type",
        "/name",
        "/schema",
    ] {
        if let Some(label) = item
            .pointer(path)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            found = true;
            let source = Source::identify(label);
            if !matches!(source, Source::Stub) {
                return Ok(source);
            }
        }
    }
    if found || source_id(item).is_some() {
        Ok(Source::Stub)
    } else {
        Err("each inventory entry needs a source name or type")
    }
}

pub(super) fn sources(args: &Args) -> Result<(Vec<Source>, usize)> {
    let (doc, count) = document(args)?;
    let sources = entries(&doc, &args.from)?
        .iter()
        .map(|item| classify(&doc, item))
        .collect::<Result<_>>()?;
    Ok((sources, count))
}

/// The export with every secret-like field nulled, and how many fields were nulled.
pub(super) fn document(args: &Args) -> Result<(Value, usize)> {
    let bytes = read_regular_file_bounded(&args.input, MAX_BYTES)
        .map_err(|_| "expected a regular export file of at most 1 MiB")?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "expected UTF-8 export")?;
    let mut doc = if text.trim_start().starts_with(['[', '{']) {
        parse_strict_json(text).map_err(|_| "invalid inventory JSON")?
    } else {
        yaml::parse(text)?
    };
    let count = scrub_fields(&mut doc);
    Ok((doc, count))
}

pub(super) fn entries<'d>(doc: &'d Value, from: &str) -> Result<&'d [Value]> {
    let paths: &[&str] = match from {
        "airbyte" => &[
            "/connections",
            "/connection",
            "/sources",
            "/connectors",
            "/data",
        ],
        _ => &[
            "/connectors",
            "/data/items",
            "/data/connectors",
            "/items",
            "/sources",
            "/data",
        ],
    };
    let entries = paths
        .iter()
        .find_map(|path| doc.pointer(path))
        .unwrap_or(doc);
    let items = match entries {
        Value::Array(items) => items.as_slice(),
        Value::Object(_) => std::slice::from_ref(entries),
        _ => return Err("expected an inventory object or list"),
    };
    if !(1..=64).contains(&items.len()) {
        return Err("expected 1 to 64 connectors");
    }
    Ok(items)
}

pub(super) fn classify(doc: &Value, item: &Value) -> Result<Source> {
    let reference = source_id(item).and_then(|id| {
        doc.get("sources")?
            .as_array()?
            .iter()
            .find(|s| source_id(s) == Some(id))
    });
    let nested = item
        .get("source")
        .or(reference)
        .and_then(|s| identify(s).ok());
    Ok(match nested {
        Some(Source::Stub) => identify(item).unwrap_or(Source::Stub),
        Some(template) => template,
        None => identify(item)?,
    })
}

/// Keep source-defined names such as `order_line`; count anything else.
fn identifier(text: &str) -> Option<&str> {
    let first = text.chars().next()?;
    (text.len() <= 64
        && (first.is_ascii_alphabetic() || first == '_')
        && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
    .then_some(text)
}

/// Which upstream table inventories an entry carried and whether each parsed cleanly.
/// Presence and parse completeness are tracked apart from enabled-table counts, so a
/// missing or unreadable inventory can never pass as a verified empty selection.
#[derive(Default)]
pub(super) struct Inventory {
    /// Recognized inventory locations present on the entry, well-formed or not.
    pub(super) sources: usize,
    /// Table or stream entries read from those locations.
    pub(super) entries: usize,
    /// Locations or entries of the wrong shape. Any makes the inventory incomplete.
    pub(super) malformed: usize,
}

#[derive(Default)]
pub(super) struct Tables {
    /// `schema.table` (or `table` without a schema), so equal names never collapse.
    pub(super) enabled: Vec<String>,
    pub(super) excluded: Vec<String>,
    /// `(schema, table)` pairs; the same table name in two schemas is two tables.
    enabled_pairs: BTreeSet<(String, String)>,
    excluded_pairs: BTreeSet<(String, String)>,
    /// Sync-mode bucket of each enabled, named table.
    pub(super) enabled_modes: BTreeMap<(String, String), &'static str>,
    /// Airbyte `syncMode[_destinationSyncMode]` of each enabled, named stream.
    pub(super) source_modes: BTreeMap<(String, String), &'static str>,
    pub(super) unnamed_enabled: usize,
    pub(super) unnamed_excluded: usize,
    /// Safe positional labels (`schema.<unnamed:N>`) for enabled non-identifier names.
    pub(super) unnamed_enabled_refs: Vec<String>,
    pub(super) schemas_enabled: Vec<String>,
    pub(super) schemas_excluded: Vec<String>,
    pub(super) modes: BTreeMap<&'static str, usize>,
    /// Enabled tables that two recognized inventory locations declare with different
    /// sync modes, by qualified name. Any makes the inventory incomplete.
    pub(super) conflicts: BTreeMap<String, BTreeSet<&'static str>>,
    pub(super) inventory: Inventory,
}

/// How much a sync mode demands of the destination: history keeps every row version,
/// soft delete keeps deleted rows, live keeps neither. A conflict keeps the highest.
fn mode_rank(mode: &str) -> u8 {
    match mode {
        "history" => 2,
        "live" => 0,
        _ => 1,
    }
}

/// Fivetran `sync_mode` to its bucket.
fn fivetran_mode(mode: Option<&str>) -> &'static str {
    match mode.map(str::to_ascii_uppercase).as_deref() {
        Some("HISTORY") => "history",
        Some("LIVE") => "live",
        _ => "soft_delete",
    }
}

/// Airbyte sync modes to a bucket and a fixed label. Airbyte has no history mode:
/// overwrite drops rows the source stops returning (`live`); dedup and append keep them
/// (`soft_delete`). Unknown text is never echoed.
fn airbyte_mode(sync: Option<&str>, destination: Option<&str>) -> (&'static str, &'static str) {
    let norm = |s: Option<&str>| s.map(|s| s.trim().to_ascii_lowercase().replace('-', "_"));
    match (norm(sync).as_deref(), norm(destination).as_deref()) {
        (Some("full_refresh"), Some("overwrite")) | (Some("full_refresh_overwrite"), _) => {
            ("live", "full_refresh_overwrite")
        }
        (Some("full_refresh"), Some("overwrite_dedup")) => ("live", "full_refresh_overwrite_dedup"),
        (Some("full_refresh"), Some("append")) | (Some("full_refresh_append"), _) => {
            ("soft_delete", "full_refresh_append")
        }
        (Some("incremental"), Some("append_dedup"))
        | (Some("incremental_deduped_history" | "incremental_append_dedup"), _) => {
            ("soft_delete", "incremental_append_dedup")
        }
        (Some("incremental"), Some("append")) | (Some("incremental_append"), _) => {
            ("soft_delete", "incremental_append")
        }
        (Some("full_refresh"), None) => ("live", "full_refresh"),
        (Some("incremental"), None) => ("soft_delete", "incremental"),
        _ => ("soft_delete", "unknown"),
    }
}

impl Tables {
    fn add(&mut self, schema: &str, name: &str, enabled: bool, mode: &'static str) {
        self.inventory.entries += 1;
        let qualified = match (schema, identifier(name)) {
            (_, None) => None,
            ("", Some(n)) => Some(n.to_owned()),
            (schema, Some(n)) => identifier(schema).map(|s| format!("{s}.{n}")),
        };
        match (qualified, enabled) {
            (Some(q), true) => {
                let pair = (schema.to_owned(), name.to_owned());
                if !self.enabled_pairs.insert(pair.clone()) {
                    // Declared again by another location. Equal modes agree; unequal
                    // ones are never resolved by declaration order: the inventory is
                    // conflicting, and the most demanding mode (history over soft
                    // delete over live) stays, so no requirement is suppressed.
                    let recorded = self.enabled_modes.get(&pair).copied().unwrap_or(mode);
                    if recorded != mode {
                        self.conflicts
                            .entry(q)
                            .or_default()
                            .extend([recorded, mode]);
                        if mode_rank(mode) > mode_rank(recorded) {
                            self.enabled_modes.insert(pair, mode);
                            if let Some(n) = self.modes.get_mut(recorded) {
                                *n -= 1;
                            }
                            *self.modes.entry(mode).or_default() += 1;
                        }
                    }
                    return;
                }
                self.enabled.push(q);
                self.enabled_modes.insert(pair, mode);
            }
            (Some(q), false) => {
                if !self
                    .excluded_pairs
                    .insert((schema.to_owned(), name.to_owned()))
                {
                    return;
                }
                self.excluded.push(q);
            }
            (None, true) => {
                self.unnamed_enabled += 1;
                let label = format!("<unnamed:{}>", self.unnamed_enabled);
                self.unnamed_enabled_refs.push(match identifier(schema) {
                    Some(s) => format!("{s}.{label}"),
                    None => label,
                });
            }
            (None, false) => self.unnamed_excluded += 1,
        }
        if !enabled {
            return;
        }
        *self.modes.entry(mode).or_default() += 1;
    }

    /// An absent `enabled` defaults to true; anything but a boolean, including an
    /// explicit null, is malformed.
    fn flag(&mut self, value: &Value, key: &str) -> Option<bool> {
        match value.get(key) {
            None => Some(true),
            Some(Value::Bool(b)) => Some(*b),
            Some(_) => {
                self.inventory.malformed += 1;
                None
            }
        }
    }

    // Fivetran schema config: {"schemas": {schema: {"enabled", "tables": {table: {...}}}}},
    // dbt sources.yml: {"tables": [{"name": table}]}, and Airbyte configured streams.
    // Every recognized location is read, so an empty map never hides a populated one.
    pub(super) fn collect(item: &Value) -> Self {
        let mut out = Self::default();
        for path in ["/schemas", "/schema_config/schemas", "/config/schemas"] {
            let Some(found) = item.pointer(path) else {
                continue;
            };
            out.inventory.sources += 1;
            let Some(schemas) = found.as_object() else {
                out.inventory.malformed += 1;
                continue;
            };
            for (schema, config) in schemas {
                out.fivetran_schema(schema, config);
            }
        }
        if let Some(found) = item.get("tables") {
            out.inventory.sources += 1;
            match found.as_array() {
                Some(tables) => {
                    for table in tables {
                        match table.get("name").and_then(Value::as_str) {
                            Some(name) => {
                                if let Some(enabled) = out.flag(table, "enabled") {
                                    out.add("", name, enabled, "soft_delete");
                                }
                            }
                            None => out.inventory.malformed += 1,
                        }
                    }
                }
                None => out.inventory.malformed += 1,
            }
        }
        for path in [
            "/configurations/streams",
            "/syncCatalog/streams",
            "/sync_catalog/streams",
            "/configured_catalog/streams",
            "/configuredCatalog/streams",
        ] {
            let Some(found) = item.pointer(path) else {
                continue;
            };
            out.inventory.sources += 1;
            let Some(streams) = found.as_array() else {
                out.inventory.malformed += 1;
                continue;
            };
            for stream in streams {
                out.airbyte_stream(stream);
            }
        }
        for list in [
            &mut out.enabled,
            &mut out.excluded,
            &mut out.schemas_enabled,
            &mut out.schemas_excluded,
        ] {
            list.sort();
            list.dedup();
        }
        out
    }

    fn fivetran_schema(&mut self, schema: &str, config: &Value) {
        if !config.is_object() {
            self.inventory.malformed += 1;
            return;
        }
        let Some(enabled) = self.flag(config, "enabled") else {
            return;
        };
        if let Some(name) = identifier(schema) {
            if enabled {
                self.schemas_enabled.push(name.to_owned());
            } else {
                self.schemas_excluded.push(name.to_owned());
            }
        }
        let tables = match config.get("tables") {
            None | Some(Value::Null) => return,
            Some(Value::Object(tables)) => tables,
            Some(_) => {
                self.inventory.malformed += 1;
                return;
            }
        };
        for (table, spec) in tables {
            if !spec.is_object() {
                self.inventory.malformed += 1;
                continue;
            }
            let Some(table_enabled) = self.flag(spec, "enabled") else {
                continue;
            };
            let mode = match spec.get("sync_mode") {
                None => fivetran_mode(None),
                Some(Value::String(mode)) => fivetran_mode(Some(mode)),
                Some(_) => {
                    self.inventory.malformed += 1;
                    continue;
                }
            };
            self.add(schema, table, enabled && table_enabled, mode);
        }
    }

    // {"stream": {"name", "namespace"}, "config": {"selected", "syncMode", ...}} or the
    // flat public-API and protocol shapes.
    fn airbyte_stream(&mut self, entry: &Value) {
        fn text(value: Option<&Value>) -> Option<&str> {
            value.and_then(Value::as_str)
        }
        let pick = |keys: &[&str]| {
            keys.iter()
                .find_map(|k| entry.pointer(k).filter(|v| !v.is_null()))
        };
        let name = text(pick(&["/stream/name", "/name"]));
        let namespace = pick(&["/stream/namespace", "/namespace"]);
        let (Some(name), true) = (name, namespace.is_none_or(Value::is_string)) else {
            self.inventory.malformed += 1;
            return;
        };
        // Every present spelling must have the expected type. An explicit null is
        // malformed, never a default.
        let typed = |keys: &[&str], ok: fn(&Value) -> bool| {
            let mut found = None;
            for value in keys.iter().filter_map(|k| entry.pointer(k)) {
                if !ok(value) {
                    return Err(());
                }
                found.get_or_insert(value);
            }
            Ok(found)
        };
        let (Ok(selected), Ok(sync), Ok(destination)) = (
            typed(&["/config/selected", "/selected"], Value::is_boolean),
            typed(
                &["/config/syncMode", "/syncMode", "/sync_mode"],
                Value::is_string,
            ),
            typed(
                &[
                    "/config/destinationSyncMode",
                    "/destinationSyncMode",
                    "/destination_sync_mode",
                ],
                Value::is_string,
            ),
        ) else {
            self.inventory.malformed += 1;
            return;
        };
        let selected = selected.and_then(Value::as_bool).unwrap_or(true);
        let (sync, destination) = (text(sync), text(destination));
        let (bucket, label) = airbyte_mode(sync, destination);
        let schema = text(namespace).unwrap_or_default();
        self.add(schema, name, selected, bucket);
        if selected {
            self.source_modes
                .insert((schema.to_owned(), name.to_owned()), label);
        }
    }

    /// `missing`, `empty`, `malformed` and `conflicting` (one table declared with two
    /// sync modes) are incomplete. A well-formed inventory that disables every table is
    /// `verified_no_enabled_tables`.
    pub(super) fn inventory_status(&self) -> &'static str {
        let inv = &self.inventory;
        if inv.sources == 0 {
            "missing"
        } else if inv.malformed > 0 {
            "malformed"
        } else if !self.conflicts.is_empty() {
            "conflicting"
        } else if inv.entries == 0 {
            "empty"
        } else if self.enabled_count() == 0 {
            "verified_no_enabled_tables"
        } else {
            "verified"
        }
    }

    pub(super) fn inventory_complete(&self) -> bool {
        self.inventory_status().starts_with("verified")
    }

    pub(super) fn enabled_count(&self) -> usize {
        self.enabled_pairs.len() + self.unnamed_enabled
    }

    pub(super) fn excluded_count(&self) -> usize {
        self.excluded_pairs.len() + self.unnamed_excluded
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn status(item: Value) -> &'static str {
        Tables::collect(&item).inventory_status()
    }

    #[test]
    fn inventory_status_separates_missing_empty_and_malformed_from_verified() {
        assert_eq!(status(json!({"service": "shopify"})), "missing");
        assert_eq!(status(json!({"schemas": {}})), "empty");
        assert_eq!(status(json!({"tables": []})), "empty");
        assert_eq!(status(json!({"syncCatalog": {"streams": []}})), "empty");
        assert_eq!(
            status(json!({"schemas": {"s": {"enabled": true}}})),
            "empty"
        );
        for malformed in [
            json!({"schemas": "shopify"}),
            json!({"schemas": {"s": "enabled"}}),
            json!({"schemas": {"s": {"tables": "order"}}}),
            json!({"schemas": {"s": {"tables": 3}}}),
            json!({"schemas": {"s": {"tables": {"order": 1}}}}),
            json!({"schemas": {"s": {"tables": {"order": {"enabled": "yes"}}}}}),
            json!({"schemas": {"s": {"tables": {"order": {"sync_mode": 1}}}}}),
            json!({"tables": [{"name": 5}]}),
            json!({"tables": {"name": "order"}}),
            json!({"syncCatalog": {"streams": [{"stream": {}}]}}),
            json!({"syncCatalog": {"streams": [{"stream": {"name": "orders", "namespace": 1}}]}}),
            json!({"syncCatalog": {"streams": [{"stream": {"name": "orders"}, "config": {"selected": "no"}}]}}),
            json!({"configured_catalog": {"streams": {"name": "orders"}}}),
        ] {
            assert_eq!(status(malformed.clone()), "malformed", "{malformed}");
        }
        // One malformed entry makes the whole inventory incomplete.
        let partial = Tables::collect(&json!({"schemas": {"s": {"tables": {
            "order": {}, "customer": "yes"}}}}));
        assert_eq!(partial.enabled, ["s.order"]);
        assert!(!partial.inventory_complete());
        assert_eq!(
            status(json!({"schemas": {"s": {"tables": {"order": {"enabled": false}}}}})),
            "verified_no_enabled_tables"
        );
        assert_eq!(
            status(json!({"schemas": {"s": {"tables": {"order": {}}}}})),
            "verified"
        );
    }

    #[test]
    fn an_empty_schema_map_never_hides_a_populated_alternative() {
        for item in [
            json!({"schemas": {}, "config": {"schemas": {"shopify": {"tables": {"order": {}}}}}}),
            json!({"schemas": {}, "schema_config": {"schemas": {"shopify": {"tables": {"order": {}}}}}}),
            json!({"configurations": {"streams": []},
                   "syncCatalog": {"streams": [{"stream": {"name": "order", "namespace": "shopify"}}]}}),
        ] {
            let tables = Tables::collect(&item);
            assert_eq!(tables.enabled, ["shopify.order"], "{item}");
            assert_eq!(tables.inventory_status(), "verified", "{item}");
        }
    }
}
