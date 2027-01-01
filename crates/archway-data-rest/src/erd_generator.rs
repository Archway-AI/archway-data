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
);

pub fn generate_erd_pack(provider: &str) -> Result<GeneratedPack> {
    generate_erd_pack_from_blueprint(&erd_blueprint(provider)?)
}

/// `klaviyo` plus `campaign_messages` (one request per campaign) and `campaign_audiences`
/// (sideloaded from Get Campaigns). Revision `2026-10-15` keeps message status, send time
/// and audience membership off the campaign itself.
pub fn klaviyo_omnichannel_blueprint() -> ErdBlueprint {
    klaviyo_meta::klaviyo_omnichannel()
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
        "google_ads" => &["campaigns", "ad_groups", "ads"],
        "meta_ads" => &["campaigns", "ad_sets", "ads"],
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
    TableCompatibility, compatibility_matrix, pack_compatibility,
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
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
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
    let dataset = &pack.compat_view_options.source_schema;
    let db = loader::open(&path, dataset)?;
    if pack.compat_view_options.dialect == SqlDialect::DuckDb
        && pack.compat_view_options.catalog.is_none()
    {
        db.execute_batch(&pack.compat_views_sql)?;
    }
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

/// The versioned, machine-readable compatibility matrix of every built-in pack. Its JSON
/// and Markdown renderings are committed under `docs/` and checked by a test.
mod matrix {
    use super::*;
    use crate::{builtin_pack, builtin_pack_certification, builtin_pack_names};

    pub const COMPATIBILITY_MATRIX_SCHEMA: &str = "archway.compatibility-matrix/1";

    const GLOBAL_DEVIATIONS: &[&str] = &[
        "No compatibility view emits _fivetran_deleted. Rows a provider stops returning stay in merge tables; compare parity on _fivetran_deleted = false on the Fivetran side.",
        "_fivetran_synced is the Archway extraction time (_archway_extracted_at), not Fivetran's sync time.",
        "Default packs keep one current row per key. Fivetran HISTORY-mode tables need the scd2_history profile (or write_disposition \"scd2\" on the stream); versions start at the first scd2 sync and are bounded by extraction time.",
        "Report windows delete by UTC date. Google Ads (GAQL LAST_30_DAYS) and GA4 (30daysAgo..yesterday) request 30 local days and replace the last 29 UTC days, the widest cutoff that stays inside the request for every time zone. The oldest local day is merged, not replaced, for accounts and properties at or west of UTC.",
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
        pub source_schema: String,
        pub fivetran_erd_baseline: Option<String>,
        /// `None` for raw `archway.rest-source/1` packs without compatibility views.
        pub view_schema: Option<String>,
        pub scd2_history_tables: Vec<String>,
        pub accepted_deviations: Vec<ErdImprovement>,
        pub tables: Vec<TableCompatibility>,
        /// Tables generated only by an opt-in blueprint such as
        /// [`super::klaviyo_omnichannel_blueprint`].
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
        pub columns: Vec<ColumnCompatibility>,
        pub write_disposition: WriteDisposition,
        /// `current_state`, `scd2_available` (opt-in profile) or `current_state_only`.
        pub history_mode: &'static str,
        pub delete_semantics: String,
        pub refresh: String,
    }

    #[derive(Clone, Debug, Serialize)]
    pub struct ColumnCompatibility {
        pub name: String,
        /// Column name in the compatibility view when it differs.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub view_name: Option<String>,
        #[serde(rename = "type")]
        pub column_type: String,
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

    fn type_name(ty: Option<&ColumnType>) -> String {
        ty.map_or("varchar", |ty| ty.duckdb_ddl())
            .to_ascii_lowercase()
    }

    fn columns(
        names: impl IntoIterator<Item = String>,
        types: &BTreeMap<String, ColumnType>,
        aliases: &BTreeMap<String, String>,
    ) -> Vec<ColumnCompatibility> {
        let mut seen = BTreeSet::new();
        names
            .into_iter()
            .filter(|name| seen.insert(name.clone()))
            .map(|name| ColumnCompatibility {
                view_name: aliases.get(&name).cloned(),
                column_type: type_name(types.get(&name)),
                name,
            })
            .collect()
    }

    fn refresh(stream: &RestStreamSpec) -> String {
        if let Some(window) = &stream.replace_window {
            let by = if window.partition_columns.is_empty() {
                String::new()
            } else {
                format!(" per {}", window.partition_columns.join(", "))
            };
            return format!(
                "Replace rows with {} on or after the UTC date {} days ago{by}",
                window.date_column, window.lookback_days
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

    fn entity_tables(
        pack: &GeneratedPack,
        entities: &[ErdEntityContract],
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
            let names = stream.column_map.values().cloned().chain(
                stream
                    .parent_stream
                    .as_ref()
                    .and_then(|p| p.inject_field.clone()),
            );
            let table = |entity: &ErdEntityContract, columns, disposition| TableCompatibility {
                table: entity.table_name.clone(),
                compat_view: Some(entity.compat_view.clone()),
                derived_from: None,
                grain: Some(entity.grain.clone()),
                primary_key: entity.primary_key.clone(),
                foreign_keys: entity.foreign_keys.clone(),
                columns,
                write_disposition: disposition,
                history_mode: history_mode(provider, &entity.table_name, disposition),
                delete_semantics: entity.delete_semantics.clone(),
                refresh: refresh(stream),
            };
            out.push(table(
                entity,
                columns(names, &stream.column_types, &entity.column_aliases),
                stream.write_disposition,
            ));
            for child in &stream.child_tables {
                let entity = contract(&child.name)?;
                let names = child.column_map.values().cloned().chain([
                    child.parent_fk_column.clone(),
                    "_archway_array_index".to_owned(),
                ]);
                let mut t = table(
                    entity,
                    columns(names, &child.column_types, &entity.column_aliases),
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
            let body = statement.split_once(" AS\n").map_or("", |(_, b)| b);
            let names = body
                .match_indices(" AS \"")
                .filter_map(|(i, m)| body[i + m.len()..].split_once('"'))
                .map(|(name, _)| name.to_owned());
            let cols = columns(names, &BTreeMap::new(), &BTreeMap::new())
                .into_iter()
                .map(|mut c| {
                    c.column_type = "derived".into();
                    c
                })
                .collect();
            out.push(TableCompatibility {
                table: name.clone(),
                compat_view: Some(name),
                derived_from,
                grain: None,
                primary_key: Vec::new(),
                foreign_keys: BTreeMap::new(),
                columns: cols,
                write_disposition: WriteDisposition::Merge,
                history_mode: "current_state_only",
                delete_semantics: "Follows the parent view.".into(),
                refresh: "Derived from the parent view on every query".into(),
            });
        }
        Ok(out)
    }

    fn erd_pack(pack: &GeneratedPack) -> Result<Vec<TableCompatibility>> {
        let mut tables = entity_tables(pack, &pack.erd_audit.entities)?;
        let known = tables
            .iter()
            .filter_map(|t| t.compat_view.clone())
            .collect();
        tables.extend(derived_views(pack, &known)?);
        Ok(tables)
    }

    pub fn pack_compatibility(provider: &str) -> Result<PackCompatibility> {
        let certification = builtin_pack_certification(provider);
        let scd2 = scd2_history_tables(provider)
            .iter()
            .map(|&s| s.to_owned())
            .collect();
        if list_erd_packs().contains(&provider) {
            let pack = generate_erd_pack(provider)?;
            let opt_in_tables = if provider == "klaviyo" {
                let full = generate_erd_pack_from_blueprint(&klaviyo_omnichannel_blueprint())?;
                let default: BTreeSet<_> = pack.spec.streams.iter().map(|s| &s.name).collect();
                erd_pack(&full)?
                    .into_iter()
                    .filter(|t| !default.contains(&t.table))
                    .collect()
            } else {
                Vec::new()
            };
            return Ok(PackCompatibility {
                provider: provider.into(),
                certification,
                source_schema: pack.spec.schema.clone(),
                fivetran_erd_baseline: Some(pack.erd_audit.fivetran_erd_baseline.clone()),
                view_schema: Some(pack.compat_view_options.view_schema.clone()),
                scd2_history_tables: scd2,
                accepted_deviations: pack.erd_audit.improvements.clone(),
                tables: erd_pack(&pack)?,
                opt_in_tables,
            });
        }
        let spec = builtin_pack(provider).ok_or(Invalid("unknown pack"))?;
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
                    "Generated from the built-in packs (`{}`). Do not edit by hand: run `ARCHWAY_UPDATE_COMPAT_MATRIX=1 cargo test -p archway-data-rest --test w6c_compat_matrix` and commit both files. The [JSON version](compatibility-matrix.json) lists every column with its type.",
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
            for p in &self.packs {
                out.extend([String::new(), format!("## {}", p.provider), String::new()]);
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
                    out.push("| Table | View | Primary key | Foreign keys | History | Deletes | Refresh | Columns |".to_owned());
                    out.push("| --- | --- | --- | --- | --- | --- | --- | --- |".to_owned());
                    for t in tables {
                        let fks: Vec<String> = t
                            .foreign_keys
                            .iter()
                            .map(|(k, v)| format!("{k} → {v}"))
                            .collect();
                        let cols: Vec<String> = t
                            .columns
                            .iter()
                            .map(|c| match &c.view_name {
                                Some(v) => format!("{} (as {v})", c.name),
                                None => c.name.clone(),
                            })
                            .collect();
                        let view = match (&t.compat_view, &t.derived_from) {
                            (Some(v), Some(parent)) => format!("`{v}` from `{parent}`"),
                            (Some(v), None) => format!("`{v}`"),
                            _ => "-".into(),
                        };
                        out.push(format!(
                            "| `{}` | {} | {} | {} | {} | {} | {} | {} |",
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
                        ));
                    }
                    out.push(String::new());
                };
                section("", &p.tables);
                section(
                    "Opt-in tables (`klaviyo_omnichannel_blueprint`):",
                    &p.opt_in_tables,
                );
                if out.last().is_some_and(String::is_empty) {
                    out.pop();
                }
            }
            out.push(String::new());
            out.join("\n")
        }
    }
}
