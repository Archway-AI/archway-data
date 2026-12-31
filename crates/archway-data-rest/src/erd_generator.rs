//! Compile a provider blueprint into an executable v2 source and its review artifacts.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    AsyncDownloadFormat, AsyncJobSpec, AuthSpec, ChildTableSpec, CursorFormat, CursorLocation,
    HttpMethod, IncrementalSpec, OfflineTestReport, PaginationSpec, ParentStreamSpec,
    ProjectionSpec,
    RestError::{self, Invalid},
    RestSourceSpec, RestStreamSpec, Result, SOURCE_SCHEMA_V2, WriteDisposition, loader,
    spec::identifier,
    studio,
};

mod builder;
mod business;
mod commerce;
mod reporting;
use builder::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErdBlueprint {
    pub provider: String,
    pub base_url: String,
    pub auth: AuthSpec,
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

#[derive(Clone, Debug)]
pub struct GeneratedPack {
    pub spec: RestSourceSpec,
    /// Keys are file names relative to fixtures/.
    pub fixtures: BTreeMap<String, Value>,
    pub erd_audit: ErdPackAudit,
    pub compat_views_sql: String,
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
    commerce::stripe,
    commerce::shopify,
    commerce::klaviyo,
    business::salesforce,
    business::zendesk,
    business::intercom,
    business::jira,
    business::asana,
    business::notion,
    reporting::meta_ads,
    reporting::google_ads,
    reporting::ga4,
    commerce::recharge,
    commerce::braze,
    reporting::gong,
);

pub fn generate_erd_pack(provider: &str) -> Result<GeneratedPack> {
    generate_erd_pack_from_blueprint(&erd_blueprint(provider)?)
}

pub fn generate_erd_pack_from_blueprint(blueprint: &ErdBlueprint) -> Result<GeneratedPack> {
    let mut spec = RestSourceSpec {
        schema: SOURCE_SCHEMA_V2.into(),
        name: blueprint.provider.clone(),
        base_url: blueprint.base_url.clone(),
        default_headers: blueprint.default_headers.clone(),
        auth: blueprint.auth.clone(),
        probe: None,
        streams: Vec::new(),
    };
    let mut fixtures = BTreeMap::new();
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
        stream.projection = Some(ProjectionSpec {
            cursor_field: entity.cursor_field.clone(),
        });
        stream.write_disposition = WriteDisposition::Merge;
        for (i, page) in input.pages.iter().enumerate() {
            fixtures.insert(format!("{}_page{}.json", stream.name, i + 1), page.clone());
        }
        spec.streams.push(stream);
        erd_audit.entities.extend(input.entities.iter().cloned());
    }
    let compat_views_sql = compile_views(&spec, &erd_audit, &fixtures)?;
    Ok(GeneratedPack {
        spec,
        fixtures,
        erd_audit,
        compat_views_sql,
    })
}

fn compile_views(
    spec: &RestSourceSpec,
    audit: &ErdPackAudit,
    fixtures: &BTreeMap<String, Value>,
) -> Result<String> {
    spec.validate()?;
    if spec.schema != SOURCE_SCHEMA_V2
        || spec.name != audit.provider
        || !audit
            .fivetran_erd_baseline
            .starts_with("https://fivetran.com/docs/")
    {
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
    let columns = validate_contracts(spec, audit, fixtures)?;
    let schema = format!("{}_fivetran", spec.name);
    let mut sql = format!(
        "-- Optional migration adapter. Apply these views to expose compatibility aliases.\n\
         -- Archway Data is independent. Fivetran is a trademark of Fivetran Inc.\n\
         CREATE SCHEMA IF NOT EXISTS \"{schema}\";\n"
    );
    let mut views = BTreeSet::new();
    for entity in &audit.entities {
        let fields = &columns[entity.table_name.as_str()];
        identifier(&entity.compat_view)?;
        if !views.insert(entity.compat_view.to_ascii_lowercase()) {
            return Err(Invalid("duplicate compatibility view"));
        }
        let select = compatibility_columns(entity, fields)?;
        sql.push_str(&format!(
            "CREATE OR REPLACE VIEW \"{schema}\".\"{}\" AS\n  SELECT {}\n  FROM \"{}\".\"{}\";\n",
            entity.compat_view,
            select.join(", "),
            spec.name,
            entity.table_name
        ));
    }
    Ok(sql)
}

fn validate_contracts<'a>(
    spec: &'a RestSourceSpec,
    audit: &ErdPackAudit,
    fixtures: &BTreeMap<String, Value>,
) -> Result<BTreeMap<&'a str, BTreeSet<&'a str>>> {
    let mut expected_files = 0;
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
        if pages < minimum_pages || s.write_disposition != WriteDisposition::Merge {
            return Err(Invalid("missing fixture or non-merge stream"));
        }
        let parent = entities.next().ok_or(Invalid("missing stream contract"))?;
        if parent.table_name != s.name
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
            if contract.table_name != child.name
                || contract.primary_key != child.primary_key
                || !contract.child_tables.is_empty()
                || contract
                    .foreign_keys
                    .get(&child.parent_fk_column)
                    .is_none_or(|v| v != &format!("{}.{}", s.name, s.primary_key[0]))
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
    Ok(columns)
}

fn compatibility_columns(
    entity: &ErdEntityContract,
    fields: &BTreeSet<&str>,
) -> Result<Vec<String>> {
    let mut names = BTreeSet::from(["_fivetran_synced".to_owned()]);
    let mut select = vec!["_archway_extracted_at AS _fivetran_synced".to_owned()];
    for &column in fields.iter().filter(|k| !k.starts_with("_archway_")) {
        if !names.insert(column.to_ascii_lowercase()) {
            return Err(Invalid("duplicate compatibility column"));
        }
        select.push(format!("\"{column}\""));
    }
    for (column, alias) in &entity.column_aliases {
        identifier(alias)?;
        if (!fields.contains(column.as_str())
            && !matches!(
                column.as_str(),
                "_archway_pk" | "_archway_extracted_at" | "_archway_cursor"
            ))
            || !names.insert(alias.to_ascii_lowercase())
        {
            return Err(Invalid("invalid compatibility alias"));
        }
        select.push(format!("\"{column}\" AS \"{alias}\""));
    }
    Ok(select)
}

pub fn write_generated_pack(pack: &GeneratedPack, out_dir: &Path, force: bool) -> Result<()> {
    crate::private_dir(out_dir)?;
    if !force && std::fs::read_dir(out_dir)?.next().is_some() {
        return Err(RestError::Exists);
    }
    let mut files = vec![
        ("source.rest.json".into(), studio::pretty(&pack.spec)?),
        ("erd-audit.json".into(), studio::pretty(&pack.erd_audit)?),
        ("compat_views.sql".into(), pack.compat_views_sql.clone()),
    ];
    for (name, value) in &pack.fixtures {
        if Path::new(name).file_name() != Some(std::ffi::OsStr::new(name)) {
            return Err(Invalid("invalid fixture file name"));
        }
        files.push((format!("fixtures/{name}"), studio::pretty(value)?));
    }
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
    if pack.compat_views_sql != compile_views(&pack.spec, &pack.erd_audit, &pack.fixtures)? {
        return Err(Invalid("compatibility SQL differs from contract"));
    }
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    write_generated_pack(pack, &root, false)?;
    let path = root.join("offline.duckdb");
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
                        &pack.spec.name,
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
            .chain(&offline.second_sync.streams)
            .any(|s| s.truncated || s.rows_loaded == 0)
    {
        return Err(RestError::Response("ERD replay failed"));
    }
    let dataset = &pack.spec.name;
    let db = loader::open(&path, dataset)?;
    db.execute_batch(&pack.compat_views_sql)?;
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
            &format!("SELECT count(*) FROM \"{}_fivetran\".\"{view}\" WHERE _fivetran_synced IS NOT NULL", pack.spec.name),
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
