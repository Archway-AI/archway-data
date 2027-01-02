//! Compile a provider blueprint into an executable v2 source and its review artifacts.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    AsyncDownloadFormat, AsyncJobSpec, AuthSpec, ChildTableSpec, ColumnType, CompatViewsSpec,
    CursorFormat, CursorLocation, HttpMethod, IncrementalSpec, OfflineTestReport, PaginationSpec,
    ParentStreamSpec, ProjectionSpec,
    RestError::{self, Invalid},
    RestSourceSpec, RestStreamSpec, Result, SOURCE_SCHEMA_V2, SourceVarSpec, WriteDisposition,
    loader,
    spec::identifier,
    studio,
};

pub mod builder;
mod business;
mod commerce;
mod google_ga4;
mod klaviyo_meta;
mod reporting;
mod shopify;
pub(crate) use shopify::agreement_sales_query;
mod shopify_dtc;
mod shopify_plus;
mod stripe_recharge;
use builder::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErdBlueprint {
    pub provider: String,
    pub base_url: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vars: BTreeMap<String, SourceVarSpec>,
    pub auth: AuthSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe: Option<crate::ProbeSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_fixture: Option<Value>,
    pub default_headers: BTreeMap<String, String>,
    pub fivetran_erd_baseline: String,
    pub improvements: Vec<ErdImprovement>,
    pub streams: Vec<StreamBlueprint>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamBlueprint {
    pub spec: RestStreamSpec,
    pub entities: Vec<ErdEntityContract>,
    /// In request order, including job submission and polling responses.
    pub pages: Vec<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErdImprovement {
    pub anti_pattern: String,
    pub fivetran_behavior: String,
    pub archway_improvement: String,
    pub compat_view_provided: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErdEntityContract {
    pub table_name: String,
    pub grain: String,
    pub primary_key: Vec<String>,
    /// Local column to canonical table.column.
    pub foreign_keys: BTreeMap<String, String>,
    pub cursor_field: Option<String>,
    pub pii_columns: Vec<String>,
    pub child_tables: Vec<String>,
    pub delete_semantics: String,
    pub compat_view: String,
    pub column_aliases: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErdPackAudit {
    pub provider: String,
    pub fivetran_erd_baseline: String,
    pub improvements: Vec<ErdImprovement>,
    pub entities: Vec<ErdEntityContract>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SqlDialect {
    #[default]
    DuckDb,
    Postgres,
    BigQuery,
    Snowflake,
}

impl std::str::FromStr for SqlDialect {
    type Err = &'static str;
    fn from_str(input: &str) -> std::result::Result<Self, Self::Err> {
        match input {
            "duckdb" => Ok(Self::DuckDb),
            "postgres" => Ok(Self::Postgres),
            "bigquery" => Ok(Self::BigQuery),
            "snowflake" => Ok(Self::Snowflake),
            _ => Err("expected duckdb, postgres, bigquery or snowflake"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct CompatViewOptions {
    pub dialect: SqlDialect,
    pub source_schema: String,
    pub view_schema: String,
    pub catalog: Option<String>,
}

/// Executable DDL without statement terminators. Apply the schema first.
#[derive(Clone, Debug)]
pub struct CompatViewStatements {
    pub view_schema: String,
    pub schema_ddl: String,
    /// In execution order, including PostgreSQL's separate DROP statements.
    pub view_statements: Vec<String>,
    /// Number of views created, excluding DROP statements.
    pub view_count: usize,
}

impl CompatViewOptions {
    pub fn for_provider(provider: &str) -> Self {
        Self {
            dialect: SqlDialect::DuckDb,
            source_schema: format!("src_{provider}"),
            view_schema: format!("{provider}_fivetran"),
            catalog: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct GeneratedPack {
    pub spec: RestSourceSpec,
    /// OpenAPI GET paths omitted from this pack and the reason for each omission.
    pub skipped_endpoints: BTreeMap<String, String>,
    /// Keys are file names relative to fixtures/.
    pub fixtures: BTreeMap<String, Value>,
    pub erd_audit: ErdPackAudit,
    pub compat_views_sql: String,
    pub compat_view_options: CompatViewOptions,
}

#[derive(Debug, Serialize)]
pub struct ErdVerificationReport {
    pub provider: String,
    pub offline: OfflineTestReport,
    pub table_rows: BTreeMap<String, u64>,
    pub view_rows: BTreeMap<String, u64>,
}

macro_rules! registry {
    ($($module:ident :: $name:ident),+ $(,)?) => {
        pub fn list_erd_packs() -> &'static [&'static str] {
            &[$(stringify!($name)),+]
        }

        pub fn erd_blueprint(provider: &str) -> Result<ErdBlueprint> {
            match provider {
                $(stringify!($name) => Ok($module::$name()),)+
                _ => Err(Invalid("unknown ERD provider")),
            }
        }
    };
}

registry!(
    stripe_recharge::stripe,
    shopify::shopify,
    shopify::shopify_bulk,
    klaviyo_meta::klaviyo,
    business::salesforce,
    business::zendesk,
    business::intercom,
    business::jira,
    business::asana,
    business::notion,
    klaviyo_meta::meta_ads,
    google_ga4::google_ads,
    google_ga4::ga4,
    stripe_recharge::recharge,
    commerce::braze,
    reporting::gong,
    shopify_plus::gorgias,
    shopify_plus::shipbob,
    shopify_plus::loop_returns,
    shopify_plus::google_search_console,
    shopify_plus::postscript,
    shopify_dtc::attentive,
    shopify_dtc::yotpo,
    shopify_dtc::okendo,
    shopify_dtc::pinterest_ads,
    shopify_dtc::snapchat_ads,
);

pub fn generate_erd_pack(provider: &str) -> Result<GeneratedPack> {
    generate_erd_pack_from_blueprint(&erd_blueprint(provider)?)
}

/// Compatibility alias for the default Klaviyo pack, including messages and audiences.
pub fn klaviyo_omnichannel_blueprint() -> ErdBlueprint {
    klaviyo_meta::klaviyo()
}

/// How a generated pack stores mutable entities.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryProfile {
    /// One current row per key (`merge`).
    #[default]
    CurrentState,
    /// `scd2` on the provider's mutable history tables. Each change adds a version with
    /// `_archway_valid_from`, `_archway_valid_to` and `_archway_is_current`. Versions are
    /// bounded by extraction time, and the source's own update time stays a separate column.
    Scd2History,
}

/// Streams that [`HistoryProfile::Scd2History`] switches to `scd2`. Empty when the provider
/// has no history profile.
pub fn scd2_history_tables(provider: &str) -> &'static [&'static str] {
    match provider {
        "stripe" | "recharge" => &["customers", "subscriptions"],
        "google_ads" | "pinterest_ads" => &["campaigns", "ad_groups", "ads"],
        "meta_ads" => &["campaigns", "ad_sets", "ads"],
        "snapchat_ads" => &["campaigns", "ad_squads", "ads"],
        _ => &[],
    }
}

pub fn generate_erd_pack_with_profile(
    provider: &str,
    profile: HistoryProfile,
) -> Result<GeneratedPack> {
    let mut blueprint = erd_blueprint(provider)?;
    if profile == HistoryProfile::Scd2History {
        let tables = scd2_history_tables(provider);
        if tables.is_empty() {
            return Err(Invalid("provider has no SCD2 history profile"));
        }
        for stream in &mut blueprint.streams {
            if tables.contains(&stream.spec.name.as_str()) {
                stream.spec.write_disposition = WriteDisposition::Scd2;
            }
        }
    }
    generate_erd_pack_from_blueprint(&blueprint)
}

pub fn generate_erd_pack_from_blueprint(blueprint: &ErdBlueprint) -> Result<GeneratedPack> {
    generate_with_view_options(
        blueprint,
        CompatViewOptions::for_provider(&blueprint.provider),
    )
}

pub fn generate_with_view_options(
    blueprint: &ErdBlueprint,
    options: CompatViewOptions,
) -> Result<GeneratedPack> {
    let mut spec = RestSourceSpec {
        schema: SOURCE_SCHEMA_V2.into(),
        name: blueprint.provider.clone(),
        base_url: blueprint.base_url.clone(),
        default_headers: blueprint.default_headers.clone(),
        auth: blueprint.auth.clone(),
        vars: blueprint.vars.clone(),
        compat_views: Some(CompatViewsSpec {
            enabled: true,
            view_schema: Some(options.view_schema.clone()),
        }),
        probe: blueprint.probe.clone(),
        streams: Vec::new(),
    };
    let mut fixtures = BTreeMap::new();
    if let Some(page) = &blueprint.probe_fixture {
        fixtures.insert("probe.json".into(), page.clone());
    }
    let mut erd_audit = ErdPackAudit {
        provider: blueprint.provider.clone(),
        fivetran_erd_baseline: blueprint.fivetran_erd_baseline.clone(),
        improvements: blueprint.improvements.clone(),
        entities: Vec::new(),
    };
    for input in &blueprint.streams {
        let mut stream = input.spec.clone();
        if input.entities.len() != 1 + stream.child_tables.len() {
            return Err(Invalid("missing or excess stream contracts"));
        }
        let entity = &input.entities[0];
        stream.compat_view = Some(entity.compat_view.clone());
        stream.compat_column_aliases = entity.column_aliases.clone();
        for (child, entity) in stream.child_tables.iter_mut().zip(&input.entities[1..]) {
            child.compat_view = Some(entity.compat_view.clone());
            child.compat_column_aliases = entity.column_aliases.clone();
        }
        stream.projection = Some(ProjectionSpec {
            cursor_field: entity.cursor_field.clone(),
        });
        if stream.write_disposition != WriteDisposition::Scd2 {
            stream.write_disposition = WriteDisposition::Merge;
        }
        for (i, page) in input.pages.iter().enumerate() {
            fixtures.insert(format!("{}_page{}.json", stream.name, i + 1), page.clone());
        }
        spec.streams.push(stream);
        erd_audit.entities.extend(input.entities.iter().cloned());
    }
    spec.bind_window_timezones().map_err(Invalid)?;
    let compat_views_sql = compile_views(&spec, &erd_audit, &fixtures, &options)?;
    Ok(GeneratedPack {
        spec,
        skipped_endpoints: BTreeMap::new(),
        fixtures,
        erd_audit,
        compat_views_sql,
        compat_view_options: options,
    })
}

fn compile_views(
    spec: &RestSourceSpec,
    audit: &ErdPackAudit,
    fixtures: &BTreeMap<String, Value>,
    options: &CompatViewOptions,
) -> Result<String> {
    spec.validate()?;
    let baseline = &audit.fivetran_erd_baseline;
    let documented = baseline.starts_with("https://fivetran.com/docs/")
        || match audit.provider.as_str() {
            "shipbob" => baseline.starts_with("https://developer.shipbob.com/"),
            "loop_returns" => baseline.starts_with("https://docs.loopreturns.com/"),
            "postscript" => baseline.starts_with("https://developers.postscript.io/"),
            _ => false,
        };
    if spec.schema != SOURCE_SCHEMA_V2 || spec.name != audit.provider || !documented {
        return Err(Invalid("ERD source or baseline"));
    }
    let mut patterns = BTreeSet::new();
    if audit.improvements.len() < 2
        || audit.improvements.iter().any(|fix| {
            fix.anti_pattern.trim().is_empty()
                || fix.fivetran_behavior.trim().is_empty()
                || fix.archway_improvement.trim().is_empty()
                || fix.fivetran_behavior.trim() == fix.archway_improvement.trim()
                || !patterns.insert(fix.anti_pattern.trim().to_lowercase())
        })
    {
        return Err(Invalid("incomplete ERD improvements"));
    }
    validate_contracts(spec, audit, fixtures)?;
    render_compat_views_sql(spec, audit, options)
}

fn validate_contracts(
    spec: &RestSourceSpec,
    audit: &ErdPackAudit,
    fixtures: &BTreeMap<String, Value>,
) -> Result<()> {
    let mut expected_files =
        usize::from(spec.probe.is_some() && fixtures.contains_key("probe.json"));
    let mut columns = BTreeMap::new();
    let mut entities = audit.entities.iter();
    for s in &spec.streams {
        let projection = s.projection.as_ref().ok_or(Invalid("missing projection"))?;
        let mut pages = 0;
        while fixtures.contains_key(&format!("{}_page{}.json", s.name, pages + 1)) {
            pages += 1;
        }
        expected_files += pages;
        let minimum_pages = if s.async_job.is_some() { 3 } else { 1 };
        if pages < minimum_pages || !s.write_disposition.requires_primary_key() {
            return Err(Invalid("missing fixture or unkeyed disposition"));
        }
        let parent = entities.next().ok_or(Invalid("missing stream contract"))?;
        if s.compat_view.as_ref() != Some(&parent.compat_view)
            || s.compat_column_aliases != parent.column_aliases
            || parent.table_name != s.name
            || parent.primary_key != s.primary_key
            || parent.cursor_field != projection.cursor_field
            || parent
                .child_tables
                .iter()
                .ne(s.child_tables.iter().map(|c| &c.name))
        {
            return Err(Invalid("stream contract mismatch"));
        }
        let mut fields: BTreeSet<_> = s.column_map.values().map(String::as_str).collect();
        if let Some(p) = &s.parent_stream
            && let Some(injected) = &p.inject_field
        {
            fields.insert(injected);
            if parent
                .foreign_keys
                .get(injected)
                .and_then(|reference| reference.split_once('.'))
                .is_none_or(|(table, _)| table != p.stream)
            {
                return Err(Invalid("missing parent reference"));
            }
        }
        columns.insert(s.name.as_str(), fields);
        for child in &s.child_tables {
            let contract = entities.next().ok_or(Invalid("missing child contract"))?;
            if child.compat_view.as_ref() != Some(&contract.compat_view)
                || child.compat_column_aliases != contract.column_aliases
                || contract.table_name != child.name
                || contract.primary_key != child.primary_key
                || !contract.child_tables.is_empty()
                || contract
                    .foreign_keys
                    .get(&child.parent_fk_column)
                    .is_none_or(|v| {
                        v != &format!("{}.{}", s.name, s.primary_key[s.child_fk_index()])
                    })
            {
                return Err(Invalid("child contract mismatch"));
            }
            let mut fields: BTreeSet<_> = child.column_map.values().map(String::as_str).collect();
            fields.insert(&child.parent_fk_column);
            fields.insert("_archway_array_index");
            columns.insert(child.name.as_str(), fields);
        }
    }
    if entities.next().is_some() || fixtures.len() != expected_files {
        return Err(Invalid("unexpected contract or fixture"));
    }
    for entity in &audit.entities {
        let fields = &columns[entity.table_name.as_str()];
        if entity.grain.trim().is_empty()
            || entity.delete_semantics.trim().is_empty()
            || entity.primary_key.iter().collect::<BTreeSet<_>>().len() != entity.primary_key.len()
            || entity
                .primary_key
                .iter()
                .chain(&entity.pii_columns)
                .chain(entity.cursor_field.iter())
                .chain(entity.foreign_keys.keys())
                .any(|k| !fields.contains(k.as_str()))
        {
            return Err(Invalid("invalid entity contract"));
        }
        for reference in entity.foreign_keys.values() {
            let (table, column) = reference
                .split_once('.')
                .ok_or(Invalid("invalid foreign key"))?;
            if !columns
                .get(table)
                .is_some_and(|fields| fields.contains(column))
            {
                return Err(Invalid("unknown foreign key target"));
            }
        }
    }
    Ok(())
}

mod compat_views;
pub use compat_views::{
    render_compat_views_sql, render_source_compat_view_statements, render_source_compat_views,
};
pub use matrix::{
    COMPATIBILITY_MATRIX_SCHEMA, ColumnCompatibility, CompatibilityMatrix, PackCompatibility,
    TableCompatibility, ViewColumnCompatibility, compatibility_matrix, pack_compatibility,
    pack_table_mapping,
};

impl GeneratedPack {
    pub(crate) fn review_files(&self) -> Result<Vec<(String, String)>> {
        Ok(vec![
            ("erd-audit.json".into(), studio::pretty(&self.erd_audit)?),
            ("compat_views.sql".into(), self.compat_views_sql.clone()),
        ])
    }
}

pub(crate) fn fixture_files(fixtures: &BTreeMap<String, Value>) -> Result<Vec<(String, String)>> {
    let mut files = Vec::new();
    for (name, value) in fixtures {
        if Path::new(name).file_name() != Some(std::ffi::OsStr::new(name)) {
            return Err(Invalid("invalid fixture file name"));
        }
        files.push((format!("fixtures/{name}"), studio::pretty(value)?));
    }
    Ok(files)
}

pub fn write_generated_pack(pack: &GeneratedPack, out_dir: &Path, force: bool) -> Result<()> {
    crate::private_dir(out_dir)?;
    if !force && std::fs::read_dir(out_dir)?.next().is_some() {
        return Err(RestError::Exists);
    }
    let mut files = pack.review_files()?;
    files.push(("source.rest.json".into(), studio::pretty(&pack.spec)?));
    files.extend(fixture_files(&pack.fixtures)?);
    studio::write_all(out_dir, files, force)?;
    Ok(())
}

pub fn write_erd_pack(provider: &str, out_dir: &Path, force: bool) -> Result<GeneratedPack> {
    let pack = generate_erd_pack(provider)?;
    write_generated_pack(&pack, out_dir, force)?;
    Ok(pack)
}

/// Replay the exported source through Studio. Run a private Tokio runtime even
/// when called by an application that already has a runtime on the caller thread.
pub fn verify_erd_pack_offline(pack: &GeneratedPack) -> Result<ErdVerificationReport> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let (path, offline) = materialize_erd_pack_offline(pack, &root)?;
    let dataset = &pack.compat_view_options.source_schema;
    let db = loader::open(&path, dataset)?;
    let view_schema = &pack.compat_view_options.view_schema;
    let mut table_rows = BTreeMap::new();
    let mut view_rows = BTreeMap::new();
    for entity in &pack.erd_audit.entities {
        let table = &entity.table_name;
        let keys = entity
            .primary_key
            .iter()
            .map(|k| format!("\"{k}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let (rows, unique, natural): (u64, u64, u64) = db.query_row(
            &format!("SELECT count(*), count(DISTINCT _archway_pk), count(DISTINCT ({keys})) FROM \"{dataset}\".\"{table}\""),
            [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        for (column, target) in &entity.foreign_keys {
            let (parent, key) = target.split_once('.').ok_or(Invalid("foreign key"))?;
            let missing: u64 = db.query_row(
                &format!(
                    "SELECT count(*) FROM \"{dataset}\".\"{table}\" a
                    ANTI JOIN \"{dataset}\".\"{parent}\" b ON a.\"{column}\" = b.\"{key}\"
                    WHERE a.\"{column}\" IS NOT NULL"
                ),
                [],
                |r| r.get(0),
            )?;
            if missing != 0 {
                return Err(RestError::Response("unmatched fixture foreign key"));
            }
        }
        let view = &entity.compat_view;
        let visible: u64 = db.query_row(
            &format!("SELECT count(*) FROM \"{view_schema}\".\"{view}\" WHERE _fivetran_synced IS NOT NULL"),
            [], |r| r.get(0))?;
        if rows == 0 || rows != unique || rows != natural || rows != visible {
            return Err(RestError::Response(
                "empty or duplicate entity or incomplete view",
            ));
        }
        table_rows.insert(table.clone(), rows);
        view_rows.insert(view.clone(), visible);
    }
    Ok(ErdVerificationReport {
        provider: pack.spec.name.clone(),
        offline,
        table_rows,
        view_rows,
    })
}

/// Replay the pack's fixtures into `_archway_offline.duckdb` inside the empty private
/// directory `root`, create its DuckDB compatibility views, and return the database path.
/// The canonical tables and views then carry the exact types a first sync produces.
pub fn materialize_erd_pack_offline(
    pack: &GeneratedPack,
    root: &Path,
) -> Result<(std::path::PathBuf, OfflineTestReport)> {
    // GeneratedPack is mutable. Never execute arbitrary SQL or write unvalidated paths.
    if pack.compat_views_sql
        != compile_views(
            &pack.spec,
            &pack.erd_audit,
            &pack.fixtures,
            &pack.compat_view_options,
        )?
    {
        return Err(Invalid("compatibility SQL differs from contract"));
    }
    let root = root.canonicalize()?;
    write_generated_pack(pack, &root, false)?;
    // Source and view schema names cannot use the reserved prefix.
    let path = root.join("_archway_offline.duckdb");
    let offline = std::thread::scope(|scope| {
        scope
            .spawn(|| -> Result<_> {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(studio::test_rest_source_offline_at(
                        &root.join("source.rest.json"),
                        &root.join("fixtures"),
                        &path,
                        &pack.compat_view_options.source_schema,
                    ))
            })
            .join()
            .map_err(|_| RestError::Database)?
    })?;
    if !offline.passed
        || offline
            .first_sync
            .streams
            .iter()
            .any(|s| s.truncated || s.rows_loaded == 0)
        || offline
            .second_sync
            .streams
            .iter()
            .zip(&pack.spec.streams)
            .any(|(receipt, stream)| {
                receipt.truncated
                    || match stream.write_disposition {
                        WriteDisposition::Scd2 => receipt.rows_loaded != 0,
                        _ => receipt.rows_loaded == 0,
                    }
            })
    {
        return Err(RestError::Response("ERD replay failed"));
    }
    let db = loader::open(&path, &pack.compat_view_options.source_schema)?;
    if pack.compat_view_options.dialect == SqlDialect::DuckDb
        && pack.compat_view_options.catalog.is_none()
    {
        db.execute_batch(&pack.compat_views_sql)?;
    }
    Ok((path, offline))
}

/// The versioned, machine-readable compatibility matrix of every built-in pack. Its JSON
/// and Markdown renderings are committed under `docs/` and checked by a test.
mod matrix {
    use super::*;
    use crate::{builtin_pack, builtin_pack_certification, builtin_pack_names};

    pub const COMPATIBILITY_MATRIX_SCHEMA: &str = "archway.compatibility-matrix/1";

    const GLOBAL_DEVIATIONS: &[&str] = &[
        "No compatibility view emits _fivetran_deleted. Rows a provider stops returning stay in merge tables; compare parity on _fivetran_deleted = false on the Fivetran side.",
        "_fivetran_synced is the Archway extraction time (_archway_extracted_at), not Fivetran's sync time, and keeps that column's varchar UTC text.",
        "Columns marked (inferred), declared: false in JSON, have no declared type. The loader takes the type from the first values it loads (boolean, bigint, double or varchar, widening to varchar on conflict; projected *_at text stays varchar), so the listed type is what the pack's fixtures produce and live data can differ.",
        "Default packs keep one current row per key. Fivetran HISTORY-mode tables need the scd2_history profile (or write_disposition \"scd2\" on the stream); versions start at the first scd2 sync and are bounded by extraction time.",
        "Google Ads LAST_30_DAYS and GA4 30daysAgo..yesterday replace [local_today - 30d, local_today), including days omitted from the response. Set GOOGLE_ADS_TIMEZONE or GA4_TIMEZONE to the account or property IANA timezone. Both default to UTC. A provider timezone mismatch stops replacement unless the stream opts into use_discovered or warn_only.",
    ];

    #[derive(Clone, Debug, Serialize)]
    pub struct CompatibilityMatrix {
        pub schema: &'static str,
        pub global_deviations: Vec<&'static str>,
        pub packs: Vec<PackCompatibility>,
    }

    #[derive(Clone, Debug, Serialize)]
    pub struct PackCompatibility {
        pub provider: String,
        pub certification: &'static str,
        pub capabilities: PackCapabilities,
        pub source_schema: String,
        pub fivetran_erd_baseline: Option<String>,
        /// `None` for raw `archway.rest-source/1` packs without compatibility views.
        pub view_schema: Option<String>,
        pub scd2_history_tables: Vec<String>,
        pub accepted_deviations: Vec<ErdImprovement>,
        pub tables: Vec<TableCompatibility>,
        /// Tables generated only by an opt-in blueprint.
        pub opt_in_tables: Vec<TableCompatibility>,
    }

    #[derive(Clone, Debug, Serialize)]
    pub struct TableCompatibility {
        /// Archway table, or the compatibility view itself for a derived view.
        pub table: String,
        pub compat_view: Option<String>,
        /// The compatibility view a derived array view expands.
        pub derived_from: Option<String>,
        pub grain: Option<String>,
        pub primary_key: Vec<String>,
        pub foreign_keys: BTreeMap<String, String>,
        /// Canonical table columns: every mapped or injected column, plus
        /// `_archway_array_index` for embedded child tables. Empty for a derived view.
        pub columns: Vec<ColumnCompatibility>,
        /// Every column of the compatibility view, in view order, with its DuckDB type.
        pub view_columns: Vec<ViewColumnCompatibility>,
        pub write_disposition: WriteDisposition,
        /// `current_state`, `scd2_available` (opt-in profile) or `current_state_only`.
        pub history_mode: &'static str,
        pub delete_semantics: String,
        pub refresh: String,
    }

    /// A canonical table column. Types are DuckDB `information_schema` spellings, lowercased,
    /// read from a real replay of the pack's offline fixtures.
    #[derive(Clone, Debug, Serialize)]
    pub struct ColumnCompatibility {
        pub name: String,
        #[serde(rename = "type")]
        pub column_type: String,
        /// `false` when the pack declares no type, so the loader infers one from the values
        /// it loads (BOOLEAN, BIGINT, DOUBLE or VARCHAR, widening to VARCHAR on conflict).
        pub declared: bool,
        /// Type of the same-named compatibility view column when it differs.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub compat_type: Option<String>,
    }

    /// A compatibility view column.
    #[derive(Clone, Debug, Serialize)]
    pub struct ViewColumnCompatibility {
        pub name: String,
        #[serde(rename = "type")]
        pub column_type: String,
        /// The canonical or `_archway_` metadata column the view reads, or `None` for a
        /// computed column or a column of a derived view.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub source: Option<String>,
    }

    #[derive(Clone, Debug, Serialize)]
    pub struct PackCapabilities {
        pub schema_replay: SchemaReplay,
        pub provider_contract: ProviderContract,
        pub complete_extraction: CompleteExtraction,
        pub incremental_convergence: Verification,
        pub interrupted_recovery: Verification,
        pub upstream_dbt: UpstreamDbt,
        pub independent_financial_parity: Verification,
        pub scd2_supported: bool,
        // Retain the original /1 history label for existing consumers.
        pub scd2_history: Scd2History,
        /// The provider API version the pack's requests send, or `None` when it pins none.
        pub api_revision: Option<String>,
        pub evidence: ContractEvidence,
    }

    /// Scope of provider-contract and extraction evidence. Dates have day precision.
    /// A reproducible offline test without a pinned run leaves both run fields null.
    #[derive(Clone, Debug, Serialize)]
    pub struct ContractEvidence {
        pub verified_at_utc: Option<&'static str>,
        pub verified_commit: Option<&'static str>,
        pub exercised_streams: Vec<String>,
        pub evidence_ref: &'static str,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Verification {
        OfflineVerified,
        Unverified,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum SchemaReplay {
        DuckdbVerifiedTyped,
        OfflineRaw,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ProviderContract {
        LiveVerified,
        OfflineVerified,
        OfflineFixture,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum CompleteExtraction {
        LiveUncappedVerified,
        OfflineOnly,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum UpstreamDbt {
        #[serde(rename = "ci_2cycle_verified")]
        Ci2CycleVerified,
        NotApplicable,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Scd2History {
        OptInAvailable,
        CurrentStateOnly,
    }

    /// Where a pack's requests pin the provider API version.
    #[derive(Clone, Copy)]
    enum Pin {
        Header(&'static str),
        /// This segment of every stream request path, counting the base URL's path.
        Segment(usize),
    }

    const API_PINS: &[(&str, Pin)] = &[
        ("asana", Pin::Segment(1)),
        ("attentive", Pin::Segment(0)),
        ("ga4", Pin::Segment(0)),
        ("github", Pin::Header("X-GitHub-Api-Version")),
        ("gong", Pin::Segment(0)),
        ("google_ads", Pin::Segment(0)),
        ("google_search_console", Pin::Segment(1)),
        ("hubspot", Pin::Segment(1)),
        ("intercom", Pin::Header("Intercom-Version")),
        ("jira", Pin::Segment(2)),
        ("klaviyo", Pin::Header("revision")),
        ("loop_returns", Pin::Segment(1)),
        ("meta_ads", Pin::Segment(0)),
        ("notion", Pin::Header("Notion-Version")),
        ("okendo", Pin::Header("okendo-api-version")),
        ("pinterest_ads", Pin::Segment(0)),
        ("postscript", Pin::Segment(1)),
        ("recharge", Pin::Header("X-Recharge-Version")),
        ("salesforce", Pin::Segment(2)),
        ("shipbob", Pin::Segment(0)),
        ("shopify", Pin::Segment(2)),
        ("shopify_bulk", Pin::Segment(2)),
        ("snapchat_ads", Pin::Segment(0)),
        ("stripe", Pin::Header("Stripe-Version")),
        ("tiktok_ads", Pin::Segment(1)),
        ("yotpo", Pin::Segment(0)),
        ("zendesk", Pin::Segment(1)),
    ];

    /// The pinned version, read from the spec. Fails when the spec no longer carries it.
    fn api_revision(spec: &RestSourceSpec) -> Result<Option<String>> {
        let Some(&(_, pin)) = API_PINS.iter().find(|(name, _)| *name == spec.name) else {
            return Ok(None);
        };
        let pinned = match pin {
            Pin::Header(name) => spec.default_headers.get(name).cloned(),
            Pin::Segment(index) => {
                let base = spec
                    .base_url
                    .split_once("://")
                    .and_then(|(_, rest)| rest.find('/').map(|i| &rest[i..]))
                    .unwrap_or_default();
                let mut segments = spec
                    .streams
                    .iter()
                    .flat_map(|s| {
                        [
                            Some(&s.path).filter(|p| !p.is_empty()),
                            s.async_job.as_ref().map(|j| &j.submit_path),
                        ]
                    })
                    .flatten()
                    .map(|path| {
                        format!("{base}{path}")
                            .split('/')
                            .filter(|s| !s.is_empty())
                            .nth(index)
                            .map(str::to_owned)
                    });
                let first = segments.next().flatten();
                first.filter(|v| segments.all(|s| s.as_ref() == Some(v)))
            }
        };
        pinned
            .map(Some)
            .ok_or(Invalid("pack does not pin its API revision"))
    }

    /// Freeze historical scope. A new stream or API revision must never inherit
    /// live evidence simply by appearing in the generated pack.
    fn contract_evidence(
        spec: &RestSourceSpec,
        revision: Option<&str>,
    ) -> (ProviderContract, CompleteExtraction, ContractEvidence) {
        let historical: &[&str] = match (spec.name.as_str(), revision) {
            ("google_ads", Some("v24")) => &[
                "accounts",
                "campaigns",
                "ad_groups",
                "ads",
                "account_stats",
                "campaign_stats",
                "ad_group_stats",
                "ad_stats",
                "keyword_stats",
            ],
            ("stripe", Some("2024-10-28.acacia")) => &[
                "customers",
                "products",
                "prices",
                "balance_transactions",
                "payment_intents",
                "charges",
                "refunds",
                "payouts",
                "disputes",
                "invoices",
                "invoice_line_items",
                "subscriptions",
                "subscription_items",
                "credit_notes",
            ],
            _ => &[],
        };
        let exercised_streams = spec
            .streams
            .iter()
            .map(|s| s.name.clone())
            .collect::<Vec<_>>();
        if !historical.is_empty()
            && exercised_streams.len() == historical.len()
            && historical
                .iter()
                .all(|name| exercised_streams.iter().any(|s| s == name))
        {
            return (
                ProviderContract::LiveVerified,
                CompleteExtraction::LiveUncappedVerified,
                ContractEvidence {
                    verified_at_utc: Some("2027-01-01"),
                    verified_commit: Some("8f08733"),
                    exercised_streams,
                    evidence_ref: "v0.4.0 maintainer uncapped run (external), recorded in 0959834:docs/compatibility-matrix.json",
                },
            );
        }
        if spec.name == "shopify" && revision == Some("2026-10") {
            return (
                ProviderContract::OfflineVerified,
                CompleteExtraction::OfflineOnly,
                ContractEvidence {
                    verified_at_utc: Some("2027-01-02"),
                    verified_commit: Some("ef981cb"),
                    exercised_streams: [
                        "orders",
                        "order_line_items",
                        "order_sales_agreements",
                        "refunds",
                        "order_adjustments",
                    ]
                    .map(str::to_owned)
                    .to_vec(),
                    evidence_ref: "crates/archway-data-rest/tests/shopify_certification.rs",
                },
            );
        }
        (
            ProviderContract::OfflineFixture,
            CompleteExtraction::OfflineOnly,
            ContractEvidence {
                verified_at_utc: None,
                verified_commit: None,
                exercised_streams,
                evidence_ref: "crates/archway-data-rest/tests/studio.rs#every_generated_template_replays_with_no_external_credentials",
            },
        )
    }

    fn capabilities(
        spec: &RestSourceSpec,
        schema_replay: SchemaReplay,
    ) -> Result<PackCapabilities> {
        let provider = spec.name.as_str();
        let api_revision = api_revision(spec)?;
        let (provider_contract, complete_extraction, evidence) =
            contract_evidence(spec, api_revision.as_deref());
        let scd2_supported = !scd2_history_tables(provider).is_empty();
        Ok(PackCapabilities {
            schema_replay,
            provider_contract,
            complete_extraction,
            incremental_convergence: match provider {
                "stripe" | "shopify" => Verification::OfflineVerified,
                _ => Verification::Unverified,
            },
            interrupted_recovery: if provider == "shopify" {
                Verification::OfflineVerified
            } else {
                Verification::Unverified
            },
            independent_financial_parity: Verification::Unverified,
            upstream_dbt: if builtin_pack_certification(provider) == "upstream_dbt_ci" {
                UpstreamDbt::Ci2CycleVerified
            } else {
                UpstreamDbt::NotApplicable
            },
            scd2_supported,
            scd2_history: if scd2_supported {
                Scd2History::OptInAvailable
            } else {
                Scd2History::CurrentStateOnly
            },
            api_revision,
            evidence,
        })
    }

    impl PackCompatibility {
        /// Whether an upstream table name resolves to a default-pack table or view.
        pub fn supports(&self, upstream: &str) -> bool {
            self.table(upstream).is_some()
        }

        pub fn table(&self, upstream: &str) -> Option<&TableCompatibility> {
            self.tables.iter().find(|t| {
                t.table.eq_ignore_ascii_case(upstream)
                    || t.compat_view
                        .as_deref()
                        .is_some_and(|v| v.eq_ignore_ascii_case(upstream))
            })
        }
    }

    /// Canonical columns before typing: `column_type` stays empty until [`typed`].
    fn columns(
        names: impl IntoIterator<Item = String>,
        types: &BTreeMap<String, ColumnType>,
    ) -> Vec<ColumnCompatibility> {
        let mut seen = BTreeSet::new();
        names
            .into_iter()
            .filter(|name| seen.insert(name.to_ascii_lowercase()))
            .map(|name| ColumnCompatibility {
                declared: types.contains_key(&name) || name == "_archway_array_index",
                column_type: String::new(),
                compat_type: None,
                name,
            })
            .collect()
    }

    /// Which column each compatibility view column reads, keyed by lowercased view column.
    /// Mirrors the select list of `compat_views::ViewTable::select`.
    fn view_sources(
        fields: impl IntoIterator<Item = String>,
        aliases: &BTreeMap<String, String>,
        disposition: WriteDisposition,
    ) -> BTreeMap<String, String> {
        let mut sources = BTreeMap::from([(
            "_fivetran_synced".to_owned(),
            "_archway_extracted_at".to_owned(),
        )]);
        if disposition == WriteDisposition::Scd2 {
            for (alias, column) in [
                ("_fivetran_start", "_archway_valid_from"),
                ("_fivetran_end", "_archway_valid_to"),
                ("_fivetran_active", "_archway_is_current"),
            ] {
                sources.insert(alias.into(), column.into());
            }
        }
        for field in fields {
            sources.insert(field.to_ascii_lowercase(), field);
        }
        for (column, alias) in aliases {
            sources.insert(alias.to_ascii_lowercase(), column.clone());
        }
        sources
    }

    fn refresh(stream: &RestStreamSpec) -> String {
        if let Some(window) = &stream.replace_window {
            let by = if window.partition_columns.is_empty() {
                String::new()
            } else {
                format!(" per {}", window.partition_columns.join(", "))
            };
            let end = if window.include_today {
                "local_today + 1d"
            } else {
                "local_today"
            };
            return format!(
                "Replace rows with {} in [local_today - {}d, {end}){by}",
                window.date_column,
                window.days_before_today().expect("validated report window")
            );
        }
        if stream.replace_by_parent {
            return "Replace the rows of every refreshed parent".into();
        }
        match (&stream.incremental, &stream.parent_stream) {
            (Some(inc), _) => format!(
                "Incremental on {} with a {}-second lookback",
                inc.cursor_field, inc.lookback_seconds
            ),
            (None, Some(parent)) => format!("Full read for every {} row", parent.stream),
            (None, None) => "Full read every sync".into(),
        }
    }

    fn history_mode(provider: &str, table: &str, disposition: WriteDisposition) -> &'static str {
        match disposition {
            WriteDisposition::Scd2 => "scd2",
            _ if scd2_history_tables(provider).contains(&table) => "scd2_available",
            _ => "current_state_only",
        }
    }

    /// Entity tables and, for each, the source of every view column it selects.
    fn entity_tables(
        pack: &GeneratedPack,
        entities: &[ErdEntityContract],
        sources: &mut Vec<BTreeMap<String, String>>,
    ) -> Result<Vec<TableCompatibility>> {
        let provider = pack.spec.name.as_str();
        let mut out = Vec::new();
        for stream in &pack.spec.streams {
            let contract = |name: &str| {
                entities
                    .iter()
                    .find(|e| e.table_name == name)
                    .ok_or(Invalid("missing entity contract"))
            };
            let entity = contract(&stream.name)?;
            let names: Vec<String> = stream
                .column_map
                .values()
                .cloned()
                .chain(
                    stream
                        .parent_stream
                        .as_ref()
                        .and_then(|p| p.inject_field.clone()),
                )
                .collect();
            let table = |entity: &ErdEntityContract, columns, disposition| TableCompatibility {
                table: entity.table_name.clone(),
                compat_view: Some(entity.compat_view.clone()),
                derived_from: None,
                grain: Some(entity.grain.clone()),
                primary_key: entity.primary_key.clone(),
                foreign_keys: entity.foreign_keys.clone(),
                columns,
                view_columns: Vec::new(),
                write_disposition: disposition,
                history_mode: history_mode(provider, &entity.table_name, disposition),
                delete_semantics: entity.delete_semantics.clone(),
                refresh: refresh(stream),
            };
            let fields = names
                .iter()
                .cloned()
                .chain(stream.column_types.keys().cloned());
            sources.push(view_sources(
                fields,
                &entity.column_aliases,
                stream.write_disposition,
            ));
            out.push(table(
                entity,
                columns(names, &stream.column_types),
                stream.write_disposition,
            ));
            for child in &stream.child_tables {
                let entity = contract(&child.name)?;
                let names: Vec<String> = child
                    .column_map
                    .values()
                    .cloned()
                    .chain([
                        child.parent_fk_column.clone(),
                        "_archway_array_index".to_owned(),
                    ])
                    .collect();
                let fields = names[..names.len() - 1]
                    .iter()
                    .cloned()
                    .chain(child.column_types.keys().cloned());
                sources.push(view_sources(
                    fields,
                    &entity.column_aliases,
                    stream.write_disposition,
                ));
                let mut t = table(
                    entity,
                    columns(names, &child.column_types),
                    stream.write_disposition,
                );
                t.refresh = format!("Replace the positions of each returned {} row", stream.name);
                out.push(t);
            }
        }
        Ok(out)
    }

    /// Views rendered beside the entity views, such as Shopify's tag and tax arrays.
    fn derived_views(
        pack: &GeneratedPack,
        known: &BTreeSet<String>,
    ) -> Result<Vec<TableCompatibility>> {
        let statements =
            render_source_compat_view_statements(&pack.spec, &pack.compat_view_options)?;
        let prefix = format!("\"{}\".\"", pack.compat_view_options.view_schema);
        let mut out = Vec::new();
        for statement in &statements.view_statements {
            let Some(rest) = statement.strip_prefix("CREATE OR REPLACE VIEW ") else {
                continue;
            };
            let name = rest
                .strip_prefix(&prefix)
                .and_then(|r| r.split_once('"'))
                .map(|(name, _)| name.to_owned())
                .ok_or(Invalid("unexpected compatibility view statement"))?;
            if known.contains(&name) {
                continue;
            }
            let derived_from = statement
                .split_once(&format!(" FROM {prefix}"))
                .and_then(|(_, r)| r.split_once('"'))
                .map(|(parent, _)| parent.to_owned());
            out.push(TableCompatibility {
                table: name.clone(),
                compat_view: Some(name),
                derived_from,
                grain: None,
                primary_key: Vec::new(),
                foreign_keys: BTreeMap::new(),
                columns: Vec::new(),
                view_columns: Vec::new(),
                write_disposition: WriteDisposition::Merge,
                history_mode: "current_state_only",
                delete_semantics: "Follows the parent view.".into(),
                refresh: "Derived from the parent view on every query".into(),
            });
        }
        Ok(out)
    }

    /// Matrix tables before typing, and the view column sources of each entity table.
    type Structure = (Vec<TableCompatibility>, Vec<BTreeMap<String, String>>);

    /// Tables, keys and views of an ERD pack, with each entity's view column sources.
    fn erd_pack(pack: &GeneratedPack) -> Result<Structure> {
        let mut sources = Vec::new();
        let mut tables = entity_tables(pack, &pack.erd_audit.entities, &mut sources)?;
        let known = tables
            .iter()
            .filter_map(|t| t.compat_view.clone())
            .collect();
        tables.extend(derived_views(pack, &known)?);
        Ok((tables, sources))
    }

    fn describe(
        db: &duckdb::Connection,
        schema: &str,
        relation: &str,
    ) -> Result<Vec<(String, String)>> {
        Ok(db
            .prepare(
                "SELECT column_name, lower(data_type) FROM information_schema.columns
                 WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ?
                 ORDER BY ordinal_position",
            )?
            .query_map([schema, relation], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<duckdb::Result<_>>()?)
    }

    /// Fill every column type from a real DuckDB replay of the pack's fixtures.
    fn typed(
        pack: &GeneratedPack,
        (mut tables, sources): Structure,
    ) -> Result<Vec<TableCompatibility>> {
        let temp = tempfile::tempdir()?;
        let (path, _) = materialize_erd_pack_offline(pack, &temp.path().canonicalize()?)?;
        let db = duckdb::Connection::open(&path)?;
        let (source_schema, view_schema) = (
            &pack.compat_view_options.source_schema,
            &pack.compat_view_options.view_schema,
        );
        let mut sources = sources.into_iter();
        for table in &mut tables {
            let view = table
                .compat_view
                .as_deref()
                .ok_or(Invalid("missing view"))?;
            let described = describe(&db, view_schema, view)?;
            if described.is_empty() {
                return Err(Invalid("compatibility view not materialized"));
            }
            let entity_sources = if table.derived_from.is_none() {
                sources.next().ok_or(Invalid("missing view sources"))?
            } else {
                BTreeMap::new()
            };
            table.view_columns = described
                .into_iter()
                .map(|(name, column_type)| ViewColumnCompatibility {
                    source: entity_sources.get(&name.to_ascii_lowercase()).cloned(),
                    name,
                    column_type,
                })
                .collect();
            if table.derived_from.is_some() {
                continue;
            }
            let actual: BTreeMap<String, String> = describe(&db, source_schema, &table.table)?
                .into_iter()
                .map(|(name, ty)| (name.to_ascii_lowercase(), ty))
                .collect();
            for column in &mut table.columns {
                column.column_type = actual
                    .get(&column.name.to_ascii_lowercase())
                    .cloned()
                    .ok_or(Invalid("fixture replay left a mapped column absent"))?;
                column.compat_type = table
                    .view_columns
                    .iter()
                    .find(|v| {
                        v.name.eq_ignore_ascii_case(&column.name)
                            && v.source.as_deref() == Some(column.name.as_str())
                    })
                    .filter(|v| v.column_type != column.column_type)
                    .map(|v| v.column_type.clone());
            }
        }
        Ok(tables)
    }

    /// Tables, keys, views and lifecycle of a built-in pack without column types, and
    /// without replaying its fixtures. [`pack_compatibility`] adds DuckDB-verified columns.
    pub fn pack_table_mapping(provider: &str) -> Result<PackCompatibility> {
        pack_entry(provider, false)
    }

    /// The matrix entry of a built-in pack. Replays the pack's offline fixtures
    /// into a temporary DuckDB database and reads every canonical
    /// table and compatibility view column type from `information_schema`.
    pub fn pack_compatibility(provider: &str) -> Result<PackCompatibility> {
        pack_entry(provider, true)
    }

    fn pack_entry(provider: &str, with_columns: bool) -> Result<PackCompatibility> {
        let build = |pack: &GeneratedPack| -> Result<Vec<TableCompatibility>> {
            let structure = erd_pack(pack)?;
            if with_columns {
                typed(pack, structure)
            } else {
                Ok(structure
                    .0
                    .into_iter()
                    .map(|mut t| {
                        t.columns.clear();
                        t
                    })
                    .collect())
            }
        };
        let certification = builtin_pack_certification(provider);
        let scd2 = scd2_history_tables(provider)
            .iter()
            .map(|&s| s.to_owned())
            .collect();
        if list_erd_packs().contains(&provider) {
            let pack = generate_erd_pack(provider)?;
            return Ok(PackCompatibility {
                provider: provider.into(),
                certification,
                capabilities: capabilities(&pack.spec, SchemaReplay::DuckdbVerifiedTyped)?,
                source_schema: pack.spec.schema.clone(),
                fivetran_erd_baseline: Some(pack.erd_audit.fivetran_erd_baseline.clone()),
                view_schema: Some(pack.compat_view_options.view_schema.clone()),
                scd2_history_tables: scd2,
                accepted_deviations: pack.erd_audit.improvements.clone(),
                tables: build(&pack)?,
                opt_in_tables: Vec::new(),
            });
        }
        let spec = builtin_pack(provider).ok_or(Invalid("unknown pack"))?;
        let capabilities = capabilities(&spec, SchemaReplay::OfflineRaw)?;
        let tables = spec
            .streams
            .iter()
            .map(|s| TableCompatibility {
                table: s.name.clone(),
                compat_view: None,
                derived_from: None,
                grain: None,
                primary_key: s.primary_key.clone(),
                foreign_keys: BTreeMap::new(),
                columns: Vec::new(),
                view_columns: Vec::new(),
                write_disposition: s.write_disposition,
                history_mode: "current_state_only",
                delete_semantics: "Raw JSON rows. Merge retains rows absent from later responses."
                    .into(),
                refresh: refresh(s),
            })
            .collect();
        Ok(PackCompatibility {
            provider: provider.into(),
            certification,
            capabilities,
            source_schema: spec.schema,
            fivetran_erd_baseline: None,
            view_schema: None,
            scd2_history_tables: scd2,
            accepted_deviations: Vec::new(),
            tables,
            opt_in_tables: Vec::new(),
        })
    }

    pub fn compatibility_matrix() -> Result<CompatibilityMatrix> {
        let mut names: Vec<_> = builtin_pack_names().collect();
        names.sort_unstable();
        Ok(CompatibilityMatrix {
            schema: COMPATIBILITY_MATRIX_SCHEMA,
            global_deviations: GLOBAL_DEVIATIONS.to_vec(),
            packs: names
                .into_iter()
                .map(pack_compatibility)
                .collect::<Result<_>>()?,
        })
    }

    impl CompatibilityMatrix {
        pub fn to_json(&self) -> Result<String> {
            studio::pretty(self)
        }

        pub fn to_markdown(&self) -> String {
            let cell = |s: &str| s.replace('|', "\\|");
            let code = |items: &[String]| {
                if items.is_empty() {
                    "-".to_owned()
                } else {
                    items
                        .iter()
                        .map(|i| format!("`{i}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                }
            };
            let mut out = vec![
                "# Compatibility matrix".to_owned(),
                String::new(),
                format!(
                    "Generated from the built-in packs (`{}`). Do not edit by hand: run `ARCHWAY_UPDATE_COMPAT_MATRIX=1 cargo test -p archway-data-rest --test w6c_compat_matrix` and commit both files. Column types are the DuckDB types of a real replay of each pack's offline fixtures. The [JSON version](compatibility-matrix.json) lists every table and view column with its type and source.",
                    self.schema
                ),
                String::new(),
                "## Deviations in every pack".to_owned(),
                String::new(),
            ];
            out.extend(self.global_deviations.iter().map(|d| format!("- {d}")));
            out.extend([
                String::new(),
                "## Packs".to_owned(),
                String::new(),
                "| Pack | Certification | Schema | Compatibility views | Tables | SCD2 profile |"
                    .to_owned(),
                "| --- | --- | --- | --- | --- | --- |".to_owned(),
            ]);
            for p in &self.packs {
                out.push(format!(
                    "| [{0}](#{0}) | {1} | `{2}` | {3} | {4} | {5} |",
                    p.provider,
                    p.certification,
                    p.source_schema,
                    p.view_schema
                        .as_deref()
                        .map_or("-".to_owned(), |v| format!("`{v}`")),
                    p.tables.len(),
                    code(&p.scd2_history_tables),
                ));
            }
            fn tag(value: impl Serialize) -> String {
                serde_json::to_value(value)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default()
            }
            out.extend([
                String::new(),
                "## Capabilities".to_owned(),
                String::new(),
                "Schema replay covers typed DuckDB tables and views or raw fixtures. The API revision comes from the current pack. Live contract and uncapped extraction results apply only to the dated commit and streams under each pack. The v0.4.0 maintainer runs took place outside this repository. Previews without stream provenance count only as offline fixtures.".to_owned(),
                String::new(),
                "Offline convergence covers Stripe settlements (`crates/archway-data-rest/tests/stripe_convergence.rs`) and Shopify edits. Shopify recovery covers retry after child failure (`crates/archway-data-rest/tests/shopify_certification.rs`). Neither test establishes independent financial parity. Hosted CI builds each `ci_2cycle_verified` upstream dbt package over two sync cycles. SCD2 support requires opting into the history profile.".to_owned(),
                String::new(),
                "| Pack | Schema replay | Provider contract | Complete extraction | Incremental convergence | Interrupted recovery | Upstream dbt | Independent financial parity | SCD2 supported | API revision |".to_owned(),
                "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |".to_owned(),
            ]);
            for p in &self.packs {
                let c = &p.capabilities;
                out.push(format!(
                    "| [{0}](#{0}) | {1} | {2} | {3} | {4} | {5} | {6} | {7} | {8} | {9} |",
                    p.provider,
                    tag(c.schema_replay),
                    tag(c.provider_contract),
                    tag(c.complete_extraction),
                    tag(c.incremental_convergence),
                    tag(c.interrupted_recovery),
                    tag(c.upstream_dbt),
                    tag(c.independent_financial_parity),
                    c.scd2_supported,
                    c.api_revision
                        .as_deref()
                        .map_or("-".to_owned(), |v| format!("`{v}`")),
                ));
            }
            for p in &self.packs {
                out.extend([String::new(), format!("## {}", p.provider), String::new()]);
                let evidence = &p.capabilities.evidence;
                let run = match (evidence.verified_at_utc, evidence.verified_commit) {
                    (Some(date), Some(commit)) => format!("{date} UTC at `{commit}`"),
                    _ => "offline fixtures without a pinned run".to_owned(),
                };
                out.push(format!(
                    "Contract evidence for {run} comes from `{}`. Exercised streams include {}.",
                    evidence.evidence_ref,
                    code(&evidence.exercised_streams)
                ));
                out.push(String::new());
                if let Some(baseline) = &p.fivetran_erd_baseline {
                    out.push(format!("Baseline: <{baseline}>"));
                    out.push(String::new());
                }
                for d in &p.accepted_deviations {
                    out.push(format!(
                        "- Accepted deviation, {}: {} {}",
                        d.anti_pattern.to_lowercase(),
                        d.fivetran_behavior,
                        d.archway_improvement
                    ));
                }
                if !p.accepted_deviations.is_empty() {
                    out.push(String::new());
                }
                let mut section = |title: &str, tables: &[TableCompatibility]| {
                    if tables.is_empty() {
                        return;
                    }
                    if !title.is_empty() {
                        out.extend([title.to_owned(), String::new()]);
                    }
                    out.push("| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns | View-only and retyped columns |".to_owned());
                    out.push("| --- | --- | --- | --- | --- | --- | --- | --- | --- |".to_owned());
                    for t in tables {
                        let fks: Vec<String> = t
                            .foreign_keys
                            .iter()
                            .map(|(k, v)| format!("{k} → {v}"))
                            .collect();
                        let cols: Vec<String> = if t.derived_from.is_some() {
                            t.view_columns
                                .iter()
                                .map(|c| format!("{} {}", c.name, c.column_type))
                                .collect()
                        } else {
                            t.columns
                                .iter()
                                .map(|c| {
                                    let inferred = if c.declared { "" } else { " (inferred)" };
                                    format!("{} {}{inferred}", c.name, c.column_type)
                                })
                                .collect()
                        };
                        let extra: Vec<String> = if t.derived_from.is_some() {
                            Vec::new()
                        } else {
                            t.view_columns
                                .iter()
                                .filter(|v| v.source.as_deref() != Some(v.name.as_str()))
                                .map(|v| match &v.source {
                                    Some(source) => {
                                        format!("{} {} from {source}", v.name, v.column_type)
                                    }
                                    None => format!("{} {} computed", v.name, v.column_type),
                                })
                                .chain(t.columns.iter().filter_map(|c| {
                                    let compat = c.compat_type.as_ref()?;
                                    Some(format!("{} {} in view", c.name, compat))
                                }))
                                .collect()
                        };
                        let view = match (&t.compat_view, &t.derived_from) {
                            (Some(v), Some(parent)) => format!("`{v}` from `{parent}`"),
                            (Some(v), None) => format!("`{v}`"),
                            _ => "-".into(),
                        };
                        out.push(format!(
                            "| `{}` | {} | {} | {} | {} | {} | {} | {} | {} |",
                            t.table,
                            view,
                            code(&t.primary_key),
                            if fks.is_empty() {
                                "-".into()
                            } else {
                                cell(&fks.join(", "))
                            },
                            t.history_mode,
                            cell(&t.delete_semantics),
                            cell(&t.refresh),
                            if cols.is_empty() {
                                "raw JSON".into()
                            } else {
                                cell(&cols.join(", "))
                            },
                            if extra.is_empty() {
                                "-".into()
                            } else {
                                cell(&extra.join(", "))
                            },
                        ));
                    }
                    out.push(String::new());
                };
                section("", &p.tables);
                section("Opt-in tables:", &p.opt_in_tables);
                if out.last().is_some_and(String::is_empty) {
                    out.pop();
                }
            }
            out.push(String::new());
            out.join("\n")
        }
    }
}
