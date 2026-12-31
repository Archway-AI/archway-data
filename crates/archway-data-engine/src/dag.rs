//! The SP1 artifact is topologically ordered by its exporter. It carries no dependency edges.
//!
//! [`load_verified_compiled_dag`] parses and verifies every model's SQL exactly once and
//! returns a [`VerifiedCompiledDag`] that [`execute_verified_compiled_dag`] runs without
//! re-parsing. The older [`load_and_verify_compiled_dag`] / [`execute_compiled_dag`] pair
//! is kept for callers that hold a plain [`CompiledDag`]; it re-verifies on execute because
//! such a DAG may have been constructed or mutated after loading.
//!
//! # The skip-if-unchanged stamp (`archway.dag-stamp/3`)
//!
//! With [`DagExecutionOptions::skip_if_unchanged`], a successful build records a stamp in
//! the engine-owned `0700` directory `<state_root>/dag-stamps/` (never beside the raw or
//! analytics database), named by the SHA-256 of `(connector name, analytics path)`. The
//! stamp lists every build input (engine and storage versions, catalog, attach alias, DAG
//! cache key, dbt package and its hash, canonical DAG hash, raw DB path hash, raw DB and
//! raw WAL hashes) plus the hash of the published analytics DB. A later tick skips the
//! rebuild only when all of them match byte for byte.
//!
//! **Guarantee.** The stamp makes skipping sound against *divergence*: any change to the
//! raw DB or its WAL (including a replacement racing the hash, detected by a
//! `(dev, ino, size, mtime, ctime)` generation check), to the DAG, the dbt package, the
//! engine, or the published analytics DB forces a rebuild, and so does a missing, torn,
//! malformed or incomplete stamp. DAGs whose SQL calls clock, random, session or
//! version functions (including quoted clock keywords and any catalog- or
//! schema-qualified call) are never skipped. Before a stamp is recorded, the catalog of
//! the build's own connection is inspected: every raw view body (when the DAG reads any
//! raw view) must parse and pass the full read-only guard (no `query()`, file readers,
//! ...), and every function the DAG or those views call must be a special form or a
//! built-in whose every overload `duckdb_functions()` reports as `CONSISTENT`; any user
//! macro, `VOLATILE` / `CONSISTENT_WITHIN_QUERY` function, table function, built-in macro
//! or unknown name means no stamp is written (`raw_catalog_verified`). So does any generated
//! (virtual) column, evaluated on every read, on a raw table the DAG reaches (every raw
//! table once the DAG reads any raw view), per both its stored DDL and `duckdb_columns()`. Names on both sides
//! are folded with the same Unicode lowercase. A skip needs such a stamp with byte-identical raw DB,
//! raw WAL and DAG hashes, so it never needs to re-inspect. A raw DB replaced while the
//! staged DB is hashed or after the publishing rename (a writer without the lock sidecar)
//! is caught by generation re-checks before the rename and before the stamp write, and
//! then no stamp is recorded (`stamp_warning`). It is **not** a defence against a deliberate
//! forger running as root or as the engine's own UID: such a principal can rewrite the
//! state directory, and no unkeyed record can prove a build happened. Authenticating the
//! stamp against that threat needs a MAC key held outside the state directory.
use crate::{
    EngineError, StageOptions, analytics_path, catalog_name, check_source, check_target,
    default_stage_threads, ident, literal,
    sql_guard::{
        Dialect, FunctionCatalog, called_functions, deterministic_view_calls, fold_ident,
        is_deterministic_query, parse_readonly_query, table_has_generated_column,
    },
    stage_database_prepublish, valid_catalog, valid_identifier, wal_path,
};
pub use archway_data_core::{CompiledDag, CompiledDagNode};
use archway_data_core::{
    OperationLock, read_regular_file_bounded, refuse_symlink, refuse_symlink_components,
};
use archway_data_manifest::{
    ConnectorSpec, StoreManifest, ensure_destination_enabled, parse_strict_json,
};
use sha2::{Digest, Sha256};
use sqlparser::ast::visit_relations;
use std::{
    collections::{BTreeSet, HashSet},
    fs::{self, DirBuilder, OpenOptions},
    io::{Read, Write},
    ops::ControlFlow,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[derive(Debug, serde::Serialize)]
pub struct DagExecutionReport {
    pub models_executed: usize,
    pub tables_created: usize,
    pub views_created: usize,
    pub wall_ms: f64,
    pub cache_key: String,
    pub analytics_db_path: PathBuf,
    /// The stamp proved the published analytics DB already reflects these exact inputs,
    /// so nothing was rebuilt (`models_executed == 0`). Only possible with
    /// [`DagExecutionOptions::skip_if_unchanged`].
    pub skipped_unchanged: bool,
    /// The build was published, but its skip stamp could not be recorded (for example
    /// the stamp directory is unwritable or the disk is full). The published analytics
    /// DB is correct; the next stamped tick simply rebuilds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stamp_warning: Option<String>,
}

/// Execution knobs for [`execute_verified_compiled_dag_with_options`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DagExecutionOptions {
    /// DuckDB threads for the staged build. Default `min(4, available_parallelism)`.
    pub threads: usize,
    /// Skip the rebuild when the engine-owned stamp ([`dag_stamp_path`]) proves the raw
    /// DB (and its WAL), the verified DAG and the published analytics DB are byte-for-byte
    /// what the last stamped build produced. Ignored (always rebuild, never stamp) for a
    /// DAG that is not [`VerifiedCompiledDag::is_deterministic`]. See the module docs for
    /// the exact guarantee. Default `false`.
    pub skip_if_unchanged: bool,
    /// Create every schema and relation inside one explicit transaction (one commit, then
    /// one `CHECKPOINT`). Default `true`; `false` reproduces the pre-M3 per-statement
    /// auto-commit build and exists for benchmarking against that baseline.
    pub single_transaction: bool,
}

impl Default for DagExecutionOptions {
    fn default() -> Self {
        Self {
            threads: default_stage_threads(),
            skip_if_unchanged: false,
            single_transaction: true,
        }
    }
}

impl DagExecutionOptions {
    /// The pre-M3 execution profile: one DuckDB thread, per-statement auto-commit, no skip.
    pub fn legacy() -> Self {
        Self {
            threads: 1,
            skip_if_unchanged: false,
            single_transaction: false,
        }
    }
}

struct PreparedNode {
    /// SQL reconstructed from the verified AST (never the raw artifact text).
    sql: String,
    table: bool,
}

/// A compiled DAG whose header, per-node integrity and SQL have been verified once.
///
/// It can only be built by verification, and its DAG is not mutable from outside, so the
/// pre-verified statements always correspond to the DAG they were derived from.
pub struct VerifiedCompiledDag {
    dag: CompiledDag,
    nodes: Vec<PreparedNode>,
    /// Distinct node schemas in first-use order.
    schemas: Vec<String>,
    /// SHA-256 of the canonical serialization of the whole verified DAG.
    dag_sha256: String,
    /// No node calls a clock, random, session or version function.
    deterministic: bool,
    /// Unicode-folded unqualified names of every function the DAG calls (checked against
    /// the build connection's `duckdb_functions()` before any stamp).
    calls: BTreeSet<String>,
    /// Unicode-folded relation names the DAG reads through the raw attach alias.
    raw_relations: BTreeSet<String>,
}

impl std::fmt::Debug for VerifiedCompiledDag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerifiedCompiledDag")
            .field("cache_key", &self.dag.cache_key)
            .field("dbt_package", &self.dag.dbt_package)
            .field("models", &self.nodes.len())
            .field("dag_sha256", &self.dag_sha256)
            .field("deterministic", &self.deterministic)
            .finish()
    }
}

impl VerifiedCompiledDag {
    /// Verify a DAG (structure, integrity digests, read-only SQL, promotion rules).
    pub fn verify(dag: CompiledDag) -> Result<Self, EngineError> {
        let Prepared {
            queries,
            deterministic,
            calls,
            raw_relations,
        } = prepare(&dag)?;
        let mut seen = HashSet::new();
        let schemas = dag
            .nodes
            .iter()
            .filter(|n| seen.insert(n.schema.clone()))
            .map(|n| n.schema.clone())
            .collect();
        let nodes = dag
            .nodes
            .iter()
            .zip(queries)
            .map(|(node, sql)| PreparedNode {
                sql,
                table: node.materialized == "table" || node.promote_to_table,
            })
            .collect();
        let canonical = serde_json::to_vec(&dag).map_err(|_| EngineError::InvalidDag)?;
        Ok(Self {
            dag_sha256: hex(&Sha256::digest(&canonical)),
            dag,
            nodes,
            schemas,
            deterministic,
            calls,
            raw_relations,
        })
    }

    /// Whether every node's SQL is free of clock, random, session and version functions
    /// and of qualified (possibly macro) calls. Only deterministic DAGs are eligible for
    /// [`DagExecutionOptions::skip_if_unchanged`], and even then each run also requires
    /// the raw views and macros the DAG reaches to be provably deterministic.
    pub fn is_deterministic(&self) -> bool {
        self.deterministic
    }

    pub fn dag(&self) -> &CompiledDag {
        &self.dag
    }

    pub fn into_inner(self) -> CompiledDag {
        self.dag
    }

    /// SHA-256 over the canonical serialization of the verified DAG.
    pub fn dag_sha256(&self) -> &str {
        &self.dag_sha256
    }

    pub fn models(&self) -> usize {
        self.nodes.len()
    }
}

/// Load, strictly parse and verify `compiled-dag.json` once.
pub fn load_verified_compiled_dag(
    dag_path: &Path,
    expected_cache_key: &str,
    expected_dbt_package: &str,
) -> Result<VerifiedCompiledDag, EngineError> {
    refuse_symlink_components(dag_path)?;
    let bytes = read_regular_file_bounded(dag_path, 32 * 1024 * 1024)?;
    let doc = parse_strict_json(std::str::from_utf8(&bytes).map_err(|_| EngineError::InvalidDag)?)
        .map_err(|_| EngineError::InvalidDag)?;
    // Core has serialization defaults. Neither key is optional at this trust boundary.
    if doc.get("schema").is_none() || doc.get("standalone_analytics_db").is_none() {
        return Err(EngineError::InvalidDag);
    }
    let dag: CompiledDag = serde_json::from_value(doc).map_err(|_| EngineError::InvalidDag)?;
    if dag.cache_key != expected_cache_key || dag.dbt_package != expected_dbt_package {
        return Err(EngineError::InvalidDag);
    }
    VerifiedCompiledDag::verify(dag)
}

pub fn load_and_verify_compiled_dag(
    dag_path: &Path,
    expected_cache_key: &str,
    expected_dbt_package: &str,
) -> Result<CompiledDag, EngineError> {
    load_verified_compiled_dag(dag_path, expected_cache_key, expected_dbt_package)
        .map(VerifiedCompiledDag::into_inner)
}

struct Prepared {
    queries: Vec<String>,
    deterministic: bool,
    calls: BTreeSet<String>,
    raw_relations: BTreeSet<String>,
}

fn prepare(dag: &CompiledDag) -> Result<Prepared, EngineError> {
    dag.validate().map_err(|_| EngineError::InvalidDag)?;
    if !valid_catalog(&dag.raw_attach_alias) || dag.nodes.is_empty() {
        return Err(EngineError::InvalidDag);
    }
    let mut targets = HashSet::new();
    let mut deterministic = true;
    let mut calls = BTreeSet::new();
    let mut raw_relations = BTreeSet::new();
    let mut queries = Vec::with_capacity(dag.nodes.len());
    for node in &dag.nodes {
        if node.name.trim().is_empty()
            || node.unique_id.trim().is_empty()
            || !valid_identifier(&node.schema)
            || !valid_identifier(&node.alias)
            || !targets.insert((
                node.schema.to_ascii_lowercase(),
                node.alias.to_ascii_lowercase(),
            ))
        {
            return Err(EngineError::InvalidDag);
        }
        let query = parse_readonly_query(&node.compiled_sql, Dialect::DuckDb)?;
        let mut touches_raw = false;
        let _ = visit_relations(&query, |name| {
            if name.0.len() >= 2 && name.0[0].value.eq_ignore_ascii_case(&dag.raw_attach_alias) {
                touches_raw = true;
                if let Some(last) = name.0.last() {
                    raw_relations.insert(fold_ident(&last.value));
                }
            }
            ControlFlow::<()>::Continue(())
        });
        if node.promote_to_table != (node.materialized == "view" && touches_raw) {
            return Err(EngineError::InvalidDag);
        }
        deterministic &= is_deterministic_query(&query);
        calls.extend(called_functions(&query));
        queries.push(query.to_string());
    }
    Ok(Prepared {
        queries,
        deterministic,
        calls,
        raw_relations,
    })
}

/// Whether everything the DAG reaches inside the raw DB is provably deterministic, so a
/// stamp can rest on the raw file bytes alone. `con` is the staged build's connection with
/// the raw DB already attached `READ_ONLY` under `alias`, so the catalog inspected is
/// exactly the one the build binds against. Fails closed (`false`) on any error; when the
/// DAG reads any raw view while any raw view (the set is closed under view-to-view
/// references) is unparseable, not read-only or volatile; or when any function called by
/// the DAG or by those views is not provably `CONSISTENT` per DuckDB's own
/// `duckdb_functions()` (see [`FunctionCatalog`]); or when any reachable raw table (every
/// one once the DAG reads a raw view) has unparseable DDL or a generated column. Catalog
/// names and AST names are folded with the same [`fold_ident`].
///
/// Only stamping needs this: a skip requires a stamp whose raw DB, raw WAL and DAG hashes
/// equal the current ones, i.e. a byte-identical raw catalog that already passed here.
fn raw_catalog_deterministic(
    con: &duckdb::Connection,
    alias: &str,
    verified: &VerifiedCompiledDag,
) -> bool {
    let inspect = || -> Result<bool, EngineError> {
        // Original (unfolded) names: folding happens in Rust, identically on both sides.
        let mut stmt = con.prepare(
            "SELECT view_name, sql FROM duckdb_views() \
             WHERE database_name = ? AND NOT internal",
        )?;
        let views = stmt
            .query_map([alias], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let reads_view = views
            .iter()
            .any(|(name, _)| verified.raw_relations.contains(&fold_ident(name)));
        let mut calls = verified.calls.clone();
        if reads_view {
            // A read view may reach any other raw view; require all of them to be proven.
            for (_, sql) in &views {
                let Some(view_calls) = sql.as_deref().and_then(deterministic_view_calls) else {
                    return Ok(false);
                };
                calls.extend(view_calls);
            }
        }
        // Generated (virtual) columns are evaluated on every read, so the raw file bytes
        // do not determine their values. Reject any on a reachable raw table: every table
        // when the DAG reads a raw view (views may reach any table), else the tables the
        // DAG names. Both the stored DDL and DuckDB's own column flags must be clean.
        let reachable =
            |name: &str| reads_view || verified.raw_relations.contains(&fold_ident(name));
        let mut stmt = con.prepare(
            "SELECT table_name, sql FROM duckdb_tables() \
             WHERE database_name = ? AND NOT internal",
        )?;
        let tables = stmt
            .query_map([alias], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        for (name, sql) in &tables {
            if reachable(name) && sql.as_deref().and_then(table_has_generated_column) != Some(false)
            {
                return Ok(false);
            }
        }
        let mut stmt = con.prepare(
            "SELECT table_name, is_generated FROM duckdb_columns() \
             WHERE database_name = ? AND NOT internal",
        )?;
        let columns = stmt
            .query_map([alias], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<bool>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if columns
            .iter()
            .any(|(table, generated)| reachable(table) && *generated != Some(false))
        {
            return Ok(false);
        }
        let mut stmt = con.prepare(
            "SELECT function_name, function_type, stability, internal FROM duckdb_functions()",
        )?;
        let catalog = FunctionCatalog::from_rows(
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                .collect::<Result<Vec<_>, _>>()?,
        );
        Ok(catalog.all_consistent(&calls))
    };
    inspect().unwrap_or(false)
}

/// Re-verifies `dag` (it may have been mutated since loading), then runs it with the
/// default [`DagExecutionOptions`].
pub fn execute_compiled_dag(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    dag: &CompiledDag,
    raw_db_path: &Path,
) -> Result<DagExecutionReport, EngineError> {
    execute_compiled_dag_with_options(
        manifest,
        connector,
        dag,
        raw_db_path,
        &DagExecutionOptions::default(),
    )
}

/// [`execute_compiled_dag`] with explicit options. Always re-verifies `dag`.
pub fn execute_compiled_dag_with_options(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    dag: &CompiledDag,
    raw_db_path: &Path,
    options: &DagExecutionOptions,
) -> Result<DagExecutionReport, EngineError> {
    ensure_destination_enabled(&connector.destination)?;
    let start = Instant::now();
    // Callers can construct or mutate a core DAG without going through the file loader.
    let verified = VerifiedCompiledDag::verify(dag.clone())?;
    run(manifest, connector, &verified, raw_db_path, options, start)
}

/// Execute a pre-verified DAG with the default [`DagExecutionOptions`] (no SQL re-parse).
pub fn execute_verified_compiled_dag(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    dag: &VerifiedCompiledDag,
    raw_db_path: &Path,
) -> Result<DagExecutionReport, EngineError> {
    execute_verified_compiled_dag_with_options(
        manifest,
        connector,
        dag,
        raw_db_path,
        &DagExecutionOptions::default(),
    )
}

/// Execute a pre-verified DAG (no SQL re-parse) with explicit options.
pub fn execute_verified_compiled_dag_with_options(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    dag: &VerifiedCompiledDag,
    raw_db_path: &Path,
    options: &DagExecutionOptions,
) -> Result<DagExecutionReport, EngineError> {
    let start = Instant::now();
    run(manifest, connector, dag, raw_db_path, options, start)
}

/// Engine-owned directory holding every connector's skip stamp.
pub const DAG_STAMP_DIR: &str = "dag-stamps";

/// Where the skip stamp for `connector`'s analytics DB lives:
/// `<state_root>/dag-stamps/<sha256(connector name \0 analytics path)>.json`.
///
/// The path is derived only from engine-owned state, never from the raw or analytics
/// database locations, so a stamp can never alias an unrelated sibling file.
pub fn dag_stamp_path(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
) -> Result<PathBuf, EngineError> {
    let target = analytics_path(manifest, connector)?;
    let target = target.to_str().ok_or(EngineError::InvalidInput)?;
    let mut key = Sha256::new();
    key.update(connector.name.as_bytes());
    key.update([0u8]);
    key.update(target.as_bytes());
    Ok(manifest
        .state_root
        .join(DAG_STAMP_DIR)
        .join(format!("{}.json", hex(&key.finalize()))))
}

/// Create (or tighten) the `0700` stamp directory, refusing symlinked components.
fn ensure_stamp_dir(stamp_path: &Path) -> Result<(), EngineError> {
    let dir = stamp_path.parent().ok_or(EngineError::InvalidInput)?;
    refuse_symlink_components(dir)?;
    DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    let meta = fs::symlink_metadata(dir)?;
    if !meta.is_dir() {
        return Err(EngineError::InvalidInput);
    }
    if meta.permissions().mode() & 0o777 != 0o700 {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Refuse a stamp path that names the raw DB, the analytics DB or either WAL, before
/// anything is unlinked or written.
fn refuse_stamp_collision(stamp: &Path, raw: &Path, target: &Path) -> Result<(), EngineError> {
    // Resolve the (existing) parent so `..`, symlinked ancestors and case aliases of
    // existing directories compare equal; the file itself may not exist yet.
    let resolve = |p: &Path| -> Result<PathBuf, EngineError> {
        let parent = p.parent().ok_or(EngineError::InvalidInput)?;
        let name = p.file_name().ok_or(EngineError::InvalidInput)?;
        Ok(match parent.canonicalize() {
            Ok(parent) => parent.join(name),
            Err(_) => p.to_path_buf(),
        })
    };
    let stamp = resolve(stamp)?;
    for protected in [raw, target] {
        for candidate in [protected.to_path_buf(), wal_path(protected)] {
            let candidate = resolve(&candidate)?;
            if candidate == stamp
                || candidate
                    .to_string_lossy()
                    .eq_ignore_ascii_case(&stamp.to_string_lossy())
            {
                return Err(EngineError::InvalidInput);
            }
        }
    }
    Ok(())
}

/// `/2`: stamps written before raw view bodies were held to the read-only guard and the
/// DuckDB function-stability oracle (`/1`) may certify a volatile raw catalog, so they are
/// refused and rebuilt.
const DAG_STAMP_SCHEMA: &str = "archway.dag-stamp/3";
const MAX_STAMP_BYTES: usize = 64 * 1024;

/// A nullable field that must still be present in the JSON (`null` or a value).
fn required_nullable<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <Option<String> as serde::Deserialize>::deserialize(deserializer)
}

/// Everything a build's output depends on. `None` hashes mean "file absent". Every field
/// is required on read; `raw_wal_sha256` must be present as `null` or a hex string.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StampInputs {
    engine_version: String,
    storage_compatibility_version: String,
    catalog: String,
    raw_attach_alias: String,
    cache_key: String,
    dbt_package: String,
    dbt_package_sha256: String,
    dag_sha256: String,
    raw_db_path_sha256: String,
    raw_db_sha256: String,
    #[serde(deserialize_with = "required_nullable")]
    raw_wal_sha256: Option<String>,
}

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DagStamp {
    schema: String,
    inputs: StampInputs,
    /// The raw views and macros the DAG reaches were proven deterministic for exactly
    /// these raw bytes. Required: stamps that predate the check are refused.
    raw_catalog_verified: bool,
    analytics_db_sha256: String,
    tables_created: usize,
    views_created: usize,
}

fn hex(bytes: &[u8]) -> String {
    archway_data_core::pyfmt::hex_lower(bytes)
}

/// Streaming SHA-256 of a regular file opened with `O_NOFOLLOW`; `None` when absent.
fn file_sha256(path: &Path) -> Result<Option<String>, EngineError> {
    refuse_symlink(path)?;
    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(EngineError::File),
    };
    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Err(EngineError::InvalidInput);
    }
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1 << 20];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
    }
    Ok(Some(hex(&hasher.finalize())))
}

/// Identity of one on-disk file generation: a rename-replacement changes `ino`, an
/// in-place write changes `size`/`mtime`/`ctime`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileGeneration {
    dev: u64,
    ino: u64,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}

/// Generations of the raw DB and its WAL (`None` = absent).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RawGeneration {
    db: Option<FileGeneration>,
    wal: Option<FileGeneration>,
}

fn file_generation(path: &Path) -> Result<Option<FileGeneration>, EngineError> {
    match fs::symlink_metadata(path) {
        Ok(m) => Ok(Some(FileGeneration {
            dev: m.dev(),
            ino: m.ino(),
            size: m.size(),
            mtime: (m.mtime(), m.mtime_nsec()),
            ctime: (m.ctime(), m.ctime_nsec()),
        })),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(EngineError::File),
    }
}

fn raw_generation(raw: &Path) -> Result<RawGeneration, EngineError> {
    Ok(RawGeneration {
        db: file_generation(raw)?,
        wal: file_generation(&wal_path(raw))?,
    })
}

fn stamp_inputs(
    dag: &VerifiedCompiledDag,
    catalog: &str,
    raw_db_path: &Path,
    raw_db_sha256: String,
) -> Result<StampInputs, EngineError> {
    let canonical = raw_db_path.canonicalize()?;
    let canonical = canonical.to_str().ok_or(EngineError::InvalidInput)?;
    Ok(StampInputs {
        engine_version: env!("CARGO_PKG_VERSION").into(),
        storage_compatibility_version: crate::STORAGE_COMPATIBILITY_VERSION.into(),
        catalog: catalog.into(),
        raw_attach_alias: dag.dag.raw_attach_alias.clone(),
        cache_key: dag.dag.cache_key.clone(),
        dbt_package: dag.dag.dbt_package.clone(),
        dbt_package_sha256: dag.dag.dbt_package_sha256.clone(),
        dag_sha256: dag.dag_sha256.clone(),
        raw_db_path_sha256: hex(&Sha256::digest(canonical.as_bytes())),
        raw_db_sha256,
        raw_wal_sha256: file_sha256(&wal_path(raw_db_path))?,
    })
}

/// The stored stamp, if it exists, parses strictly and completely and is a regular
/// non-symlink file. Any unreadable, malformed or incomplete stamp is treated as absent
/// (forcing a rebuild).
fn read_stamp(path: &Path) -> Option<DagStamp> {
    let bytes = read_regular_file_bounded(path, MAX_STAMP_BYTES).ok()?;
    let doc = parse_strict_json(std::str::from_utf8(&bytes).ok()?).ok()?;
    let stamp: DagStamp = serde_json::from_value(doc).ok()?;
    (stamp.schema == DAG_STAMP_SCHEMA).then_some(stamp)
}

/// Replace the stamp atomically: a `0600` `O_EXCL | O_NOFOLLOW` temp file in the same
/// directory, then `rename`. Unlike `atomic_write_0600` this does not `fsync` (a full
/// flush on macOS costs tens of milliseconds). Soundness never depends on the stamp being
/// durable: a skip also requires the stamp's recorded analytics-DB hash to equal the file
/// on disk, so a lost, torn or resurrected stamp can only force a rebuild.
fn write_stamp(path: &Path, body: &[u8]) -> Result<(), EngineError> {
    #[cfg(test)]
    if hooks::stamp_write_fails(path) {
        return Err(EngineError::File);
    }
    refuse_symlink(path)?;
    let parent = path.parent().ok_or(EngineError::InvalidInput)?;
    let tmp = tempfile::Builder::new()
        .prefix(".archway-dag-stamp-")
        .permissions(fs::Permissions::from_mode(0o600))
        .tempfile_in(parent)?;
    tmp.as_file().write_all(body)?;
    tmp.persist(path).map_err(|_| EngineError::File)?;
    Ok(())
}

/// Hash the raw DB and the published analytics DB concurrently.
fn hash_pair(a: &Path, b: &Path) -> Result<(Option<String>, Option<String>), EngineError> {
    std::thread::scope(|scope| {
        let other = scope.spawn(|| file_sha256(b));
        let first = file_sha256(a);
        let second = other.join().map_err(|_| EngineError::File)?;
        Ok((first?, second?))
    })
}

/// Remove a stale stamp before any rebuild so a failed build can never leave behind a
/// stamp that vouches for inputs the published file does not reflect.
fn invalidate_stamp(path: &Path) -> Result<(), EngineError> {
    refuse_symlink(path)?;
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(EngineError::File),
    }
}

/// Test-only fault injection, keyed by path so parallel tests never interfere.
#[cfg(test)]
pub(crate) mod hooks {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex, OnceLock};

    type Hook = Arc<dyn Fn() + Send + Sync>;

    /// Where a hook fires, keyed together with the raw DB path.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(crate) enum Point {
        /// After the raw DB has been hashed, before the skip decision.
        AfterRawHash,
        /// After the staged DB has been hashed and the stamp serialized, before rename.
        AfterStagedHash,
        /// After the publishing rename, right before the stamp is written.
        BeforeStampWrite,
    }

    fn hooks() -> &'static Mutex<HashMap<(Point, PathBuf), Hook>> {
        static HOOKS: OnceLock<Mutex<HashMap<(Point, PathBuf), Hook>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    pub(crate) fn set(point: Point, raw: &Path, hook: impl Fn() + Send + Sync + 'static) {
        hooks()
            .lock()
            .unwrap()
            .insert((point, raw.to_path_buf()), Arc::new(hook));
    }

    pub(crate) fn clear(point: Point, raw: &Path) {
        hooks().lock().unwrap().remove(&(point, raw.to_path_buf()));
    }

    pub(crate) fn fire(point: Point, raw: &Path) {
        let hook = hooks()
            .lock()
            .unwrap()
            .get(&(point, raw.to_path_buf()))
            .cloned();
        if let Some(hook) = hook {
            hook();
        }
    }

    fn failing_stamps() -> &'static Mutex<Vec<PathBuf>> {
        static PATHS: OnceLock<Mutex<Vec<PathBuf>>> = OnceLock::new();
        PATHS.get_or_init(Default::default)
    }

    /// Run `hook` after the raw DB of `raw` has been hashed, before the skip decision.
    pub(crate) fn set_after_raw_hash(raw: &Path, hook: impl Fn() + Send + Sync + 'static) {
        set(Point::AfterRawHash, raw, hook);
    }

    pub(crate) fn clear_after_raw_hash(raw: &Path) {
        clear(Point::AfterRawHash, raw);
    }

    pub(crate) fn fail_stamp_write(stamp: &Path, fail: bool) {
        let mut paths = failing_stamps().lock().unwrap();
        paths.retain(|p| p != stamp);
        if fail {
            paths.push(stamp.to_path_buf());
        }
    }

    pub(crate) fn stamp_write_fails(stamp: &Path) -> bool {
        failing_stamps().lock().unwrap().iter().any(|p| p == stamp)
    }
}

fn run(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    verified: &VerifiedCompiledDag,
    raw_db_path: &Path,
    options: &DagExecutionOptions,
    start: Instant,
) -> Result<DagExecutionReport, EngineError> {
    ensure_destination_enabled(&connector.destination)?;
    let dag = &verified.dag;
    let target = analytics_path(manifest, connector)?;
    let catalog = catalog_name(&target)?;
    let transform = connector
        .transform
        .as_ref()
        .ok_or(EngineError::InvalidInput)?;
    if dag.dbt_package != transform.dbt_package
        || dag.raw_attach_alias != transform.raw_attach_alias
        || catalog.eq_ignore_ascii_case(&dag.raw_attach_alias)
    {
        return Err(EngineError::InvalidDag);
    }
    check_source(raw_db_path)?;
    check_target(&target)?;
    if target.try_exists()? && target.canonicalize()? == raw_db_path.canonicalize()? {
        return Err(EngineError::InvalidInput);
    }
    let stamp_path = dag_stamp_path(manifest, connector)?;
    fs::create_dir_all(target.parent().ok_or(EngineError::InvalidInput)?)?;
    ensure_stamp_dir(&stamp_path)?;
    refuse_symlink_components(&stamp_path)?;
    // Before any unlink: the stamp may never alias the raw or analytics DB or a WAL.
    refuse_stamp_collision(&stamp_path, raw_db_path, &target)?;

    // Lock order: the analytics target (exclusive), then the raw DB (shared, never
    // creating its sidecar). Cooperating raw writers hold the raw lock exclusively, so
    // the raw generation is stable from hashing through attach and staged build.
    let _lock = OperationLock::acquire_exclusive(&target, Duration::from_secs(60))?;
    let _raw_lock = OperationLock::acquire_shared_readonly(raw_db_path, Duration::from_secs(60))?;
    // Writers that do not take the lock are caught by the generation check: the raw DB
    // and its WAL must be the same files, unmodified, before hashing and after hashing
    // (for a skip) or after the staged build (for a stamp).
    let generation = raw_generation(raw_db_path)?;
    // Set when the raw generation moved at any checkpoint; such a build records no stamp.
    let mut raw_moved = false;

    let cacheable = options.skip_if_unchanged && verified.deterministic;
    let inputs = if cacheable {
        let stamp = read_stamp(&stamp_path);
        let (raw_sha, target_sha) = if stamp.is_some() && target.try_exists()? {
            check_target(&target)?;
            hash_pair(raw_db_path, &target)?
        } else {
            (file_sha256(raw_db_path)?, None)
        };
        let raw_sha = raw_sha.ok_or(EngineError::InvalidInput)?;
        let inputs = stamp_inputs(verified, catalog, raw_db_path, raw_sha)?;
        #[cfg(test)]
        hooks::fire(hooks::Point::AfterRawHash, raw_db_path);
        let stable = raw_generation(raw_db_path)? == generation;
        if stable
            && let Some(stamp) = stamp
            && stamp.raw_catalog_verified
            && stamp.inputs == inputs
            && target_sha.as_deref() == Some(stamp.analytics_db_sha256.as_str())
        {
            return Ok(DagExecutionReport {
                models_executed: 0,
                tables_created: 0,
                views_created: 0,
                wall_ms: start.elapsed().as_secs_f64() * 1000.,
                cache_key: dag.cache_key.clone(),
                analytics_db_path: target,
                skipped_unchanged: true,
                stamp_warning: None,
            });
        }
        // A raw generation that moved while hashing never vouches for anything: rebuild
        // from whatever is attached, but record no stamp.
        raw_moved |= !stable;
        stable.then_some(inputs)
    } else {
        None
    };
    invalidate_stamp(&stamp_path)?;

    let tables = verified.nodes.iter().filter(|n| n.table).count();
    let views = dag.nodes.len() - tables;
    let stage = StageOptions {
        threads: options.threads,
        single_transaction: options.single_transaction,
    };
    let mut stamp_body = None;
    // Raw views and macros the DAG reaches are part of its SQL: proven (on the build's own
    // attached raw catalog) before any stamp is recorded.
    let raw_catalog_ok = std::cell::Cell::new(false);
    let wants_stamp = inputs.is_some();
    stage_database_prepublish(
        &target,
        stage,
        |con| {
            check_source(raw_db_path)?;
            con.execute_batch(&format!(
                "ATTACH {} AS {} (READ_ONLY)",
                literal(raw_db_path)?,
                ident(&dag.raw_attach_alias)
            ))?;
            con.execute_batch("SET enable_external_access = false")?;
            if wants_stamp {
                raw_catalog_ok.set(raw_catalog_deterministic(
                    con,
                    &dag.raw_attach_alias,
                    verified,
                ));
            }
            Ok(())
        },
        |con| {
            let qualified = |schema: &str| format!("{}.{}", ident(catalog), ident(schema));
            if options.single_transaction {
                for schema in &verified.schemas {
                    con.execute_batch(&format!(
                        "CREATE SCHEMA IF NOT EXISTS {}",
                        qualified(schema)
                    ))?;
                }
            }
            let mut created = HashSet::new();
            for (node, prepared) in dag.nodes.iter().zip(&verified.nodes) {
                let schema = qualified(&node.schema);
                // Legacy profile: interleave schema creation exactly as before M3.
                if !options.single_transaction && created.insert(schema.clone()) {
                    con.execute_batch(&format!("CREATE SCHEMA IF NOT EXISTS {schema}"))?;
                }
                let kind = if prepared.table { "TABLE" } else { "VIEW" };
                con.execute(
                    &format!(
                        "CREATE OR REPLACE {kind} {schema}.{} AS (\n{}\n)",
                        ident(&node.alias),
                        prepared.sql
                    ),
                    [],
                )?;
            }
            Ok(())
        },
        |staged| {
            // Runs on the closed staged file, before the commit rename: everything the
            // stamp needs is computed here so nothing fallible follows publication
            // except the stamp write itself.
            let Some(inputs) = inputs else {
                return Ok(());
            };
            if !raw_catalog_ok.get() {
                return Ok(());
            }
            // Cheap early exit before the expensive staged hash.
            if raw_generation(raw_db_path)? != generation {
                raw_moved = true;
                return Ok(());
            }
            let stamp = DagStamp {
                schema: DAG_STAMP_SCHEMA.into(),
                inputs,
                raw_catalog_verified: true,
                analytics_db_sha256: file_sha256(staged)?.ok_or(EngineError::File)?,
                tables_created: tables,
                views_created: views,
            };
            let body = serde_json::to_vec(&stamp).map_err(|_| EngineError::File)?;
            #[cfg(test)]
            hooks::fire(hooks::Point::AfterStagedHash, raw_db_path);
            // Without coordinated writer exclusion (no raw lock sidecar), a writer may
            // have replaced the raw DB during the staged hash: re-check right before the
            // rename and vouch for nothing if it moved.
            if raw_generation(raw_db_path)? != generation {
                raw_moved = true;
                return Ok(());
            }
            stamp_body = Some(body);
            Ok(())
        },
    )?;

    // `stage_database_prepublish` returned after the rename: the build is committed.
    let mut stamp_warning = None;
    if let Some(body) = stamp_body {
        #[cfg(test)]
        hooks::fire(hooks::Point::BeforeStampWrite, raw_db_path);
        // Last checkpoint: the raw generation must still be the one the build attached.
        let still_stable = raw_generation(raw_db_path).is_ok_and(|g| g == generation);
        if !still_stable {
            raw_moved = true;
        } else if write_stamp(&stamp_path, &body).is_err() {
            let _ = invalidate_stamp(&stamp_path);
            stamp_warning = Some(
                "analytics DB published, but the skip stamp could not be written; the next stamped run rebuilds"
                    .to_string(),
            );
        }
    }
    if raw_moved {
        let _ = invalidate_stamp(&stamp_path);
        stamp_warning = Some(
            "analytics DB published, but the raw DB changed during the build; no skip stamp was recorded and the next stamped run rebuilds"
                .to_string(),
        );
    }
    Ok(DagExecutionReport {
        models_executed: dag.nodes.len(),
        tables_created: tables,
        views_created: views,
        wall_ms: start.elapsed().as_secs_f64() * 1000.,
        cache_key: dag.cache_key.clone(),
        analytics_db_path: target,
        skipped_unchanged: false,
        stamp_warning,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use archway_data_manifest::parse_manifest_bytes;
    use duckdb::Connection;
    use serde_json::{Value, json};

    fn digest(sql: &str) -> String {
        hex(&Sha256::digest(sql.as_bytes()))
    }

    fn node(name: &str, schema: &str, materialized: &str, sql: &str, promote: bool) -> Value {
        json!({
            "unique_id":format!("model.t.{name}"),"name":name,"alias":name,"schema":schema,
            "materialized":materialized,"compiled_sql":sql,"sql_sha256":digest(sql),
            "promote_to_table":promote
        })
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        root: PathBuf,
        manifest: StoreManifest,
        raw: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().canonicalize().unwrap();
            let exe = std::env::current_exe().unwrap();
            let doc = json!({
                "schema":"archway.sync-manifest/2","merchant_id":"test",
                "work_root":root.join("work"),"state_root":root.join("state"),"receipt_dir":root.join("receipts"),
                "dbt_packages_repo":root,"dbt_python":exe,"default_venv_python":exe,
                "connectors":[{
                    "name":"first", "provider":"dlt_source","kind":"dlt_source",
                    "source":{"entrypoint":{"mode":"module","module":"mock"},"args_template":[],"readonly_asserted":true},
                    "consumer_id":"test","account_id":"synthetic","pipeline_name":"first","dataset_name":"src",
                    "database_filename":"raw_first.duckdb","schedule":{"interval_seconds":600},
                    "incremental":{"lookback_days":1},
                    "transform":{"dbt_package":"test","analytics_database_filename":"first.duckdb"}
                }]
            });
            let manifest = parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap();
            let raw = root.join("raw.duckdb");
            write_raw(&raw, "(1, 20), (1, 22), (2, 90)");
            Self {
                _dir: dir,
                root,
                manifest,
                raw,
            }
        }

        fn connector(&self) -> &ConnectorSpec {
            self.manifest.connector("first").unwrap()
        }

        fn dag(&self) -> VerifiedCompiledDag {
            let dag: CompiledDag = serde_json::from_value(json!({
                "schema":"archway.compiled-dag/1","cache_key":"key","dbt_package":"test",
                "dbt_package_sha256":digest("pkg"),"duckdb_version":"1",
                "standalone_analytics_db":true,"raw_attach_alias":"raw_db",
                "nodes":[
                    node("stg_orders","staging","view","SELECT id, total FROM raw_db.main.orders",true),
                    node("total","marts","table","SELECT sum(total) AS total FROM staging.stg_orders",false),
                ]
            }))
            .unwrap();
            VerifiedCompiledDag::verify(dag).unwrap()
        }

        fn run(&self, dag: &VerifiedCompiledDag) -> DagExecutionReport {
            let options = DagExecutionOptions {
                skip_if_unchanged: true,
                ..DagExecutionOptions::default()
            };
            execute_verified_compiled_dag_with_options(
                &self.manifest,
                self.connector(),
                dag,
                &self.raw,
                &options,
            )
            .unwrap()
        }

        fn total(&self, report: &DagExecutionReport) -> i64 {
            Connection::open(&report.analytics_db_path)
                .unwrap()
                .query_row("SELECT total FROM marts.total", [], |r| r.get(0))
                .unwrap()
        }

        fn stamp(&self) -> PathBuf {
            dag_stamp_path(&self.manifest, self.connector()).unwrap()
        }
    }

    fn write_raw(path: &Path, values: &str) {
        Connection::open(path)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE orders AS SELECT * FROM (VALUES {values}) t(id, total); CHECKPOINT"
            ))
            .unwrap();
    }

    #[test]
    fn raw_replaced_between_hashing_and_skip_decision_never_skips_stale_output() {
        let f = Fixture::new();
        let dag = f.dag();
        let first = f.run(&dag);
        assert!(!first.skipped_unchanged);
        assert_eq!(f.total(&first), 132);
        assert!(f.run(&dag).skipped_unchanged, "unchanged inputs skip");

        // 1. A writer that ignores the lock atomically replaces the raw DB right after
        //    its digest was taken (old digest still matches the stamp).
        let replacement = f.root.join("replacement.duckdb");
        write_raw(&replacement, "(1, 1000), (2, 1)");
        let (from, to) = (replacement.clone(), f.raw.clone());
        hooks::set_after_raw_hash(&f.raw, move || {
            if from.exists() {
                fs::rename(&from, &to).unwrap();
            }
        });
        let racing = f.run(&dag);
        hooks::clear_after_raw_hash(&f.raw);
        assert!(
            !racing.skipped_unchanged,
            "stale output must never be returned"
        );
        assert_eq!(f.total(&racing), 1001, "rebuilt from the replaced raw DB");
        assert!(
            !f.stamp().exists(),
            "a moving generation never records a stamp"
        );
        assert!(!f.run(&dag).skipped_unchanged, "no stamp: rebuild");
        assert!(
            f.run(&dag).skipped_unchanged,
            "re-stamped from a stable generation"
        );

        // 2. An in-place mutation (same inode) between hashing and the decision.
        let raw = f.raw.clone();
        hooks::set_after_raw_hash(&f.raw, move || {
            Connection::open(&raw)
                .unwrap()
                .execute_batch("INSERT INTO orders VALUES (3, 5); CHECKPOINT")
                .unwrap();
        });
        let racing = f.run(&dag);
        hooks::clear_after_raw_hash(&f.raw);
        assert!(!racing.skipped_unchanged);
        assert_eq!(f.total(&racing), 1006);
        assert!(!f.stamp().exists());

        // 3. A WAL appearing mid-hash also forces a rebuild.
        assert!(!f.run(&dag).skipped_unchanged);
        let wal = wal_path(&f.raw);
        let w = wal.clone();
        hooks::set_after_raw_hash(&f.raw, move || fs::write(&w, b"").unwrap());
        let racing = f.run(&dag);
        hooks::clear_after_raw_hash(&f.raw);
        assert!(!racing.skipped_unchanged);
        fs::remove_file(&wal).unwrap();
    }

    #[test]
    fn raw_replaced_during_staged_hash_or_after_rename_never_publishes_a_stamp() {
        for point in [
            hooks::Point::AfterStagedHash,
            hooks::Point::BeforeStampWrite,
        ] {
            let f = Fixture::new();
            let dag = f.dag();
            assert!(!f.run(&dag).skipped_unchanged);
            assert!(f.run(&dag).skipped_unchanged, "stable inputs skip");
            // Force a rebuild (new raw contents) and, while it is publishing, let a writer
            // that ignores the lock replace the raw DB again.
            write_raw_replacing(&f, "(1, 5)");
            let replacement = f.root.join("late.duckdb");
            write_raw(&replacement, "(1, 1000), (2, 1)");
            let (from, to) = (replacement.clone(), f.raw.clone());
            hooks::set(point, &f.raw, move || {
                if from.exists() {
                    fs::rename(&from, &to).unwrap();
                }
            });
            let racing = f.run(&dag);
            hooks::clear(point, &f.raw);
            assert!(!racing.skipped_unchanged, "{point:?}");
            assert!(racing.stamp_warning.is_some(), "{point:?}: {racing:?}");
            assert!(!f.stamp().exists(), "{point:?}: stale stamp published");
            let next = f.run(&dag);
            assert!(!next.skipped_unchanged, "{point:?}: next run rebuilds");
            assert_eq!(f.total(&next), 1001);
            assert!(next.stamp_warning.is_none());
            assert!(f.run(&dag).skipped_unchanged, "{point:?}: re-stamped");
        }
    }

    fn write_raw_replacing(f: &Fixture, values: &str) {
        let tmp = f.root.join("swap.duckdb");
        write_raw(&tmp, values);
        fs::rename(&tmp, &f.raw).unwrap();
    }

    #[test]
    fn stamp_write_failure_after_commit_reports_success_with_warning() {
        let f = Fixture::new();
        let dag = f.dag();
        let stamp = f.stamp();
        hooks::fail_stamp_write(&stamp, true);
        let report = f.run(&dag);
        hooks::fail_stamp_write(&stamp, false);
        assert!(!report.skipped_unchanged);
        assert!(report.stamp_warning.is_some(), "{report:?}");
        // The new build is published and intact.
        assert_eq!(f.total(&report), 132);
        let published = fs::read(&report.analytics_db_path).unwrap();
        assert_eq!(&published[8..12], b"DUCK");
        assert!(!stamp.exists(), "no stale stamp survives");
        // The next stamped tick rebuilds, then stamps, then skips.
        let next = f.run(&dag);
        assert!(!next.skipped_unchanged && next.stamp_warning.is_none());
        assert!(f.run(&dag).skipped_unchanged);
        assert_eq!(
            fs::read(&report.analytics_db_path).unwrap().len(),
            published.len()
        );
    }

    #[test]
    fn stamp_requires_every_field_including_raw_wal() {
        let f = Fixture::new();
        let dag = f.dag();
        f.run(&dag);
        let stamp = f.stamp();
        let text = fs::read_to_string(&stamp).unwrap();
        let mut doc: Value = serde_json::from_str(&text).unwrap();
        assert!(doc["inputs"]["raw_wal_sha256"].is_null());
        assert!(read_stamp(&stamp).is_some());
        doc["inputs"]
            .as_object_mut()
            .unwrap()
            .remove("raw_wal_sha256");
        fs::write(&stamp, serde_json::to_vec(&doc).unwrap()).unwrap();
        assert!(
            read_stamp(&stamp).is_none(),
            "omitted raw_wal_sha256 refused"
        );
        assert!(!f.run(&dag).skipped_unchanged);
        assert!(f.run(&dag).skipped_unchanged);

        // A stamp without (or with a false) raw-catalog proof, e.g. one written before
        // raw views and macros were inspected, never vouches for a skip.
        let mut doc: Value = serde_json::from_str(&fs::read_to_string(&stamp).unwrap()).unwrap();
        assert_eq!(doc["raw_catalog_verified"], true);
        doc["raw_catalog_verified"] = Value::Bool(false);
        fs::write(&stamp, serde_json::to_vec(&doc).unwrap()).unwrap();
        assert!(!f.run(&dag).skipped_unchanged, "unproven raw catalog");
        assert!(f.run(&dag).skipped_unchanged);
        let mut doc: Value = serde_json::from_str(&fs::read_to_string(&stamp).unwrap()).unwrap();
        doc.as_object_mut().unwrap().remove("raw_catalog_verified");
        fs::write(&stamp, serde_json::to_vec(&doc).unwrap()).unwrap();
        assert!(read_stamp(&stamp).is_none(), "pre-check stamp refused");
        assert!(!f.run(&dag).skipped_unchanged);
    }
}
