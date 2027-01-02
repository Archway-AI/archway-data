//! `data_shadow_diff`: the read-only `archway.shadow-diff/1` cutover comparison, with both
//! databases confined inside the pinned manifest's `work_root`.

use std::path::{Path, PathBuf};

use archway_data_engine::{
    EngineError, FileIdentity, ShadowDiffOptions, ShadowDiffPreset, ShadowTableSpec, shadow_diff,
};
use archway_data_manifest::StoreManifest;
use serde_json::{Value, json};

use crate::paths::confine;
use crate::tools::{Args, ToolError};

const MAX_PATH_LEN: usize = 1024;
const MAX_NAME_LEN: usize = 128;
const MAX_TABLES: usize = 64;
const MAX_COLUMNS: usize = 32;

pub(crate) fn descriptor() -> Value {
    let name = json!({"type": "string", "minLength": 1, "maxLength": MAX_NAME_LEN});
    let names = json!({"type": "array", "maxItems": MAX_COLUMNS, "items": name});
    json!({
        "name": "data_shadow_diff",
        "description": "Strictly read-only shadow comparison of two DuckDB snapshots (Archway vs a reference such as a Fivetran export): row counts, duplicate and one-sided keys (as SHA-256 hashes only), and exact money totals per date and currency. Both database paths must be relative to (or absolute inside) the pinned manifest's work_root, with no '..' and no symlinks; databases with an outstanding WAL are refused. Never writes files. Returns the exact archway.shadow-diff/1 report, whose verdict is ready_to_cutover, ready_to_cutover_partial (only with allow_partial), mismatch, incomplete or unverified_empty, and whose coverage object lists requested, compared and omitted tables and one-sided money columns. Any omission makes the verdict incomplete unless allow_partial is true.",
        "inputSchema": {"type": "object", "properties": {
            "archway_db": {"type": "string", "minLength": 1, "maxLength": MAX_PATH_LEN, "description": "Archway DuckDB path inside work_root."},
            "reference_db": {"type": "string", "minLength": 1, "maxLength": MAX_PATH_LEN, "description": "Reference DuckDB path inside work_root."},
            "archway_schema": {"type": "string", "minLength": 1, "maxLength": MAX_NAME_LEN, "description": "Archway schema (default shopify_fivetran with the preset)."},
            "reference_schema": {"type": "string", "minLength": 1, "maxLength": MAX_NAME_LEN, "description": "Reference schema (default shopify with the preset)."},
            "preset": {"type": "string", "enum": ["shopify_fivetran"], "description": "Built-in table, key and money-column preset."},
            "tables": {"type": "array", "maxItems": MAX_TABLES, "description": "Explicit tables to compare.", "items": {
                "type": "object", "additionalProperties": false, "required": ["name", "primary_key"],
                "properties": {
                    "name": name, "reference_name": name,
                    "primary_key": {"type": "array", "minItems": 1, "maxItems": MAX_COLUMNS, "items": name},
                    "money_columns": names, "date_column": name, "currency_column": name
                }
            }},
            "tolerance": {"type": "string", "pattern": "^[0-9]+(\\.[0-9]+)?$", "description": "Largest absolute money difference per date, currency and column (default 0)."},
            "sample_limit": {"type": "integer", "minimum": 0, "maximum": 50, "description": "Key hashes per side and table (default 10)."},
            "allow_partial": {"type": "boolean", "description": "Report a matching comparison with omitted tables or one-sided money columns as ready_to_cutover_partial instead of incomplete (default false)."}
        }, "required": ["archway_db", "reference_db"], "additionalProperties": false}
    })
}

fn invalid(message: &str) -> ToolError {
    ToolError::new("invalid_arguments", message)
}

fn string_list(value: Option<&Value>, key: &str) -> Result<Vec<String>, ToolError> {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    let items = value
        .as_array()
        .filter(|items| items.len() <= MAX_COLUMNS)
        .ok_or_else(|| invalid(&format!("{key} must be an array of column names")))?;
    items
        .iter()
        .map(|item| {
            item.as_str()
                .filter(|s| !s.is_empty() && s.len() <= MAX_NAME_LEN)
                .map(str::to_owned)
                .ok_or_else(|| invalid(&format!("{key} must be an array of column names")))
        })
        .collect()
}

fn table_spec(value: &Value) -> Result<ShadowTableSpec, ToolError> {
    let allowed = [
        "name",
        "reference_name",
        "primary_key",
        "money_columns",
        "date_column",
        "currency_column",
    ];
    let args = Args::new(value, &allowed)?;
    let name = args.str("name", MAX_NAME_LEN)?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid("table must be an object"))?;
    let primary_key = string_list(object.get("primary_key"), "primary_key")?;
    if primary_key.is_empty() {
        return Err(invalid("primary_key must name at least one column"));
    }
    let mut spec = ShadowTableSpec::new(name, primary_key);
    if let Some(reference) = args.opt_str("reference_name", MAX_NAME_LEN)? {
        spec.reference_name = reference.to_owned();
    }
    spec.money_columns = string_list(object.get("money_columns"), "money_columns")?;
    spec.date_column = args
        .opt_str("date_column", MAX_NAME_LEN)?
        .map(str::to_owned);
    spec.currency_column = args
        .opt_str("currency_column", MAX_NAME_LEN)?
        .map(str::to_owned);
    Ok(spec)
}

pub(crate) fn data_shadow_diff(
    manifest: &StoreManifest,
    arguments: &Value,
) -> Result<Value, ToolError> {
    let args = Args::new(
        arguments,
        &[
            "archway_db",
            "reference_db",
            "archway_schema",
            "reference_schema",
            "preset",
            "tables",
            "tolerance",
            "sample_limit",
            "allow_partial",
        ],
    )?;
    let preset = match args.opt_str("preset", MAX_NAME_LEN)? {
        None => None,
        Some("shopify_fivetran") => Some(ShadowDiffPreset::ShopifyFivetran),
        Some(_) => return Err(invalid("preset must be \"shopify_fivetran\"")),
    };
    let tables = match arguments.get("tables").filter(|v| !v.is_null()) {
        None => Vec::new(),
        Some(Value::Array(items)) if items.len() <= MAX_TABLES => {
            items.iter().map(table_spec).collect::<Result<_, _>>()?
        }
        Some(_) => return Err(invalid("tables must be an array of table objects")),
    };
    if preset.is_none() && tables.is_empty() {
        return Err(invalid("provide preset or at least one table"));
    }
    let schema = |key: &str, default: &str| -> Result<String, ToolError> {
        match args.opt_str(key, MAX_NAME_LEN)? {
            Some(value) => Ok(value.to_owned()),
            None if preset.is_some() => Ok(default.to_owned()),
            None => Err(invalid(&format!("{key} is required without a preset"))),
        }
    };
    // Resolve every caller path against the canonical work_root; `confine` refuses `..`,
    // absolute paths outside it and any symlinked component.
    let root = archway_data_core::trusted_system_root(&manifest.work_root)
        .canonicalize()
        .map_err(|_| ToolError::new("database_missing", "work_root does not exist yet"))?;
    let archway = pin(&root, "archway_db", args.str("archway_db", MAX_PATH_LEN)?)?;
    let reference = pin(
        &root,
        "reference_db",
        args.str("reference_db", MAX_PATH_LEN)?,
    )?;
    let mut options = ShadowDiffOptions {
        archway_schema: schema("archway_schema", "shopify_fivetran")?,
        reference_schema: schema("reference_schema", "shopify")?,
        preset,
        tables,
        sample_limit: args.opt_int("sample_limit", 0, 50)?.unwrap_or(10) as usize,
        allow_partial: args.opt_bool("allow_partial")?.unwrap_or(false),
        ..Default::default()
    };
    if let Some(tolerance) = args.opt_str("tolerance", 64)? {
        options
            .set_tolerance(tolerance)
            .map_err(|_| invalid("tolerance must be a nonnegative decimal"))?;
    }
    run(&root, options, &archway, &reference)
}

/// A confined database path and the identity pinned for it at confinement.
#[derive(Debug)]
struct Pinned {
    key: &'static str,
    path: PathBuf,
    identity: FileIdentity,
}

fn changed() -> ToolError {
    ToolError::new(
        "database_changed",
        "a database was modified, replaced or moved during the comparison",
    )
}

/// Confine `raw` inside the canonical `root` and pin the file's device, inode, length,
/// timestamps and full SHA-256.
fn pin(root: &Path, key: &'static str, raw: &str) -> Result<Pinned, ToolError> {
    let path = confine(root, raw)?;
    let missing = || {
        ToolError::new(
            "database_missing",
            format!("{key} is not an existing regular file inside work_root"),
        )
    };
    if !path.symlink_metadata().is_ok_and(|m| m.is_file()) {
        return Err(missing());
    }
    let identity = FileIdentity::capture(&path).map_err(|_| missing())?;
    Ok(Pinned {
        key,
        path,
        identity,
    })
}

/// The pinned file is still inside the canonical root, unlinked and unchanged.
fn still_pinned(root: &Path, pinned: &Pinned) -> Result<(), ToolError> {
    let relative = pinned.path.strip_prefix(root).map_err(|_| changed())?;
    let again = confine(root, relative.to_str().ok_or_else(changed)?).map_err(|_| changed())?;
    let canonical = again.canonicalize().map_err(|_| changed())?;
    if canonical != pinned.path || !canonical.starts_with(root) {
        return Err(changed());
    }
    match FileIdentity::capture(&canonical) {
        Ok(identity) if identity == pinned.identity => Ok(()),
        _ => Err(changed()),
    }
}

/// Run the engine against both pinned files. Each pin is re-checked here before and
/// after the run (still confined, unlinked and byte-identical), the engine re-checks it
/// around its own read, and the report's digests must be the pinned ones.
fn run(
    root: &Path,
    mut options: ShadowDiffOptions,
    archway: &Pinned,
    reference: &Pinned,
) -> Result<Value, ToolError> {
    debug_assert_eq!((archway.key, reference.key), ("archway_db", "reference_db"));
    still_pinned(root, archway)?;
    still_pinned(root, reference)?;
    options.archway_db = archway.path.clone();
    options.reference_db = reference.path.clone();
    options.pinned_archway = Some(archway.identity.clone());
    options.pinned_reference = Some(reference.identity.clone());
    let report = shadow_diff(&options).map_err(|e| match e {
        EngineError::ActiveWal => {
            ToolError::new("active_wal", "refusing a database with an outstanding WAL")
        }
        EngineError::Changed => changed(),
        EngineError::InvalidInput => ToolError::new(
            "invalid_arguments",
            "invalid schema, table or column, or a key column holds NULL",
        ),
        _ => ToolError::new("shadow_diff_failed", "databases could not be compared"),
    })?;
    if report.archway_db_sha256 != archway.identity.sha256
        || report.reference_db_sha256 != reference.identity.sha256
    {
        return Err(changed());
    }
    still_pinned(root, archway)?;
    still_pinned(root, reference)?;
    serde_json::to_value(&report)
        .map_err(|_| ToolError::new("shadow_diff_failed", "report could not be rendered"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn snapshot(path: &Path, total: &str) {
        duckdb::Connection::open(path)
            .unwrap()
            .execute_batch(&format!(
                "CREATE SCHEMA s; CREATE TABLE s.p AS SELECT 'k' AS id, {total}::DECIMAL(18,4) AS amount;
                 CHECKPOINT;"
            ))
            .unwrap();
    }

    fn options() -> ShadowDiffOptions {
        let mut spec = ShadowTableSpec::new("p", vec!["id".into()]);
        spec.money_columns = vec!["amount".into()];
        ShadowDiffOptions {
            archway_schema: "s".into(),
            reference_schema: "s".into(),
            tables: vec![spec],
            ..Default::default()
        }
    }

    fn fixture() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        snapshot(&root.join("a.duckdb"), "1.0");
        snapshot(&root.join("b.duckdb"), "1.0");
        snapshot(&root.join("evil.duckdb"), "2.0");
        (tmp, root)
    }

    #[test]
    fn pinned_files_compare_and_a_swap_on_either_side_is_refused() {
        for side in ["archway_db", "reference_db"] {
            let (_tmp, root) = fixture();
            let a = pin(&root, "archway_db", "a.duckdb").unwrap();
            let b = pin(&root, "reference_db", "b.duckdb").unwrap();
            let report = run(&root, options(), &a, &b).unwrap();
            assert_eq!(report["verdict"], "ready_to_cutover", "{report}");

            // Swap the pinned file after confinement, before the engine reads it.
            let victim = if side == "archway_db" {
                "a.duckdb"
            } else {
                "b.duckdb"
            };
            fs::rename(root.join("evil.duckdb"), root.join(victim)).unwrap();
            let error = run(&root, options(), &a, &b).unwrap_err();
            assert_eq!(error.code, "database_changed", "{side}");
        }
    }

    #[test]
    fn a_pinned_file_that_moved_behind_a_symlink_is_refused() {
        for side in ["archway_db", "reference_db"] {
            let (_tmp, root) = fixture();
            fs::create_dir(root.join("real")).unwrap();
            let a = pin(&root, "archway_db", "a.duckdb").unwrap();
            let b = pin(&root, "reference_db", "b.duckdb").unwrap();
            let victim = if side == "archway_db" { &a } else { &b };
            let moved = root.join("real").join(victim.path.file_name().unwrap());
            fs::rename(&victim.path, &moved).unwrap();
            std::os::unix::fs::symlink(&moved, &victim.path).unwrap();
            let error = run(&root, options(), &a, &b).unwrap_err();
            assert_eq!(error.code, "database_changed", "{side}");
        }
    }
}
