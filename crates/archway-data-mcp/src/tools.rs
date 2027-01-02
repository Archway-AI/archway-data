//! The fourteen governed agent tools of `archway.agent-surface.v1`.
//!
//! Every tool resolves its files from the pinned manifest only. Read-only tools open the
//! ledger with [`SyncLedger::open_read_only`] and never create or modify a file. Every
//! result is scrubbed against the manifest's credential values (plus configured extra
//! secrets) and budgeted so the whole serialized JSON-RPC response frame (caller `id`,
//! MCP wrapper and JSON-escaped text) stays within `max_response_bytes`.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use archway_data_core::{
    read_regular_file_bounded, refuse_symlink, refuse_symlink_components, scrub_json,
    secret_variants,
};
use archway_data_engine::{EngineError, VerificationLevel, run_reconcile, run_reconcile_strict};
use archway_data_ledger::{
    ConnectorState, LEDGER_FILENAME, SyncLedger, parse_iso_utc, plan_backfill_chunks,
};
use archway_data_manifest::{ConnectorSpec, ScheduleSpec, StoreManifest, load_manifest};
use archway_data_ops::{
    HealthOptions, collect_secret_values, healthcheck, run_doctor, scaffold_new_source_with,
};
use archway_data_rest::{
    CompatViewOptions, GeneratedPack, OfflineTestReport, SqlDialect as ViewDialect, builtin_pack,
    builtin_pack_names, generate_openapi_pack_with_views, list_bundles, list_erd_packs,
    resolve_bundle, scaffold_rest_source, studio::test_rest_source_offline_in_dir,
    write_generated_pack,
};
use chrono::{NaiveDate, Utc};
use serde_json::{Map, Value, json};

use crate::paths::{confine, is_plain_file_name};
use crate::{AGENT_SURFACE_CONTRACT, McpServerConfig, commerce, query, shadow};

/// A tool failure: a stable code and a message free of secret values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolError {
    /// Stable machine-readable code.
    pub code: &'static str,
    /// Human-readable message.
    pub message: String,
}

impl ToolError {
    /// Build an error.
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        ToolError {
            code,
            message: message.into(),
        }
    }
}

type ToolResult = Result<Value, ToolError>;

/// Names of every tool, in `tools/list` order.
pub const TOOL_NAMES: &[&str] = &[
    "data_status",
    "data_healthcheck",
    "data_validate_manifest",
    "data_plan",
    "data_reconcile_summary",
    "data_query_analytics",
    "data_describe_schema",
    "data_doctor",
    "data_list_packs",
    "data_reconcile",
    "data_scaffold_source",
    "data_commerce_metrics",
    "data_generate_from_openapi",
    "data_shadow_diff",
];

/// Largest `summary.json` receipt read (256 KiB, matching manifest reads).
const MAX_RECEIPT_BYTES: usize = 256 * 1024;
/// Receipt directory entries inspected at most.
const MAX_RECEIPT_ENTRIES: usize = 4096;
/// Default / hard cap on chunks listed by `data_plan`.
const DEFAULT_PLAN_CHUNKS: u64 = 100;
const MAX_PLAN_CHUNKS: u64 = 1000;
/// Longest caller string accepted for names.
const MAX_NAME_LEN: usize = 128;

fn connector_arg_schema() -> Value {
    json!({"type": "string", "minLength": 1, "maxLength": MAX_NAME_LEN, "description": "Optional connector name from the manifest."})
}

fn target_arg_schema() -> Value {
    json!({"type": "string", "minLength": 1, "maxLength": MAX_NAME_LEN, "description": "\"store_snapshot\", a connector name, or \"raw:<connector>\"."})
}

/// Exact JSON Schema descriptors for `tools/list`.
pub fn descriptors(config: &McpServerConfig) -> Vec<Value> {
    vec![
        json!({
            "name": "data_status",
            "description": "Read-only connector status from the pinned manifest and the read-only sync ledger: last status, last_sync_ok_utc, consecutive_failures, backfill progress and last parity status. Never writes to disk.",
            "inputSchema": {"type": "object", "properties": {"connector": connector_arg_schema()}, "additionalProperties": false}
        }),
        json!({
            "name": "data_healthcheck",
            "description": "Read-only tenant healthcheck. Returns the exact archway.sync-health/1 document.",
            "inputSchema": {"type": "object", "properties": {
                "max_failures": {"type": "integer", "minimum": 1, "maximum": 1000, "description": "Consecutive failures that mark a connector unhealthy (default 3)."},
                "max_lag_seconds": {"type": "integer", "minimum": 60, "maximum": 2_592_000, "description": "Optional freshness ceiling in seconds."}
            }, "additionalProperties": false}
        }),
        json!({
            "name": "data_validate_manifest",
            "description": "Strictly validate the pinned manifest, or another manifest file inside the pinned manifest's directory (relative path, no '..', no symlinks, <= 256 KiB).",
            "inputSchema": {"type": "object", "properties": {
                "path": {"type": "string", "minLength": 1, "maxLength": 1024, "description": "Optional path relative to the pinned manifest's directory."}
            }, "additionalProperties": false}
        }),
        json!({
            "name": "data_plan",
            "description": "Read-only deterministic schedule and backfill chunk plan for all connectors or one connector.",
            "inputSchema": {"type": "object", "properties": {
                "connector": connector_arg_schema(),
                "as_of_date": {"type": "string", "pattern": "^\\d{4}-\\d{2}-\\d{2}$", "description": "Anchor date (YYYY-MM-DD) for rolling backfills without a ledger anchor (default: today UTC)."},
                "max_chunks": {"type": "integer", "minimum": 1, "maximum": MAX_PLAN_CHUNKS, "description": "Chunks listed per connector (default 100)."}
            }, "additionalProperties": false}
        }),
        json!({
            "name": "data_reconcile_summary",
            "description": "Read-only reconciliation summary: per-connector parity status from the ledger, configured checks, and sanitized metadata of the newest summary.json receipt.",
            "inputSchema": {"type": "object", "properties": {"connector": connector_arg_schema()}, "additionalProperties": false}
        }),
        json!({
            "name": "data_query_analytics",
            "description": format!("Strictly read-only SQL query. target is \"store_snapshot\", a connector name (its analytics DuckDB when a transform has built one, else its raw DuckDB holding src_<connector>.* tables and <connector>_fivetran.* compatibility views) or \"raw:<connector>\" for the raw DuckDB explicitly; never a path. sql must be exactly one SELECT that touches no files, network, settings or table functions. Returns {{database, columns, rows, row_count, truncated}} capped at {} rows and {} bytes.", config.max_query_rows, config.max_response_bytes),
            "inputSchema": {"type": "object", "properties": {
                "target": target_arg_schema(),
                "sql": {"type": "string", "minLength": 1, "maxLength": query::MAX_SQL_BYTES, "description": "One read-only DuckDB SELECT statement."},
                "limit": {"type": "integer", "minimum": 1, "maximum": config.max_query_rows, "description": "Row cap for this query."}
            }, "required": ["target", "sql"], "additionalProperties": false}
        }),
        json!({
            "name": "data_describe_schema",
            "description": "Read-only catalog of one DuckDB target: every schema, base table and view (including <connector>_fivetran compatibility views) with column names, types and bounded row counts. Runs only fixed catalog SQL; never executes caller SQL.",
            "inputSchema": {"type": "object", "properties": {"target": target_arg_schema()}, "required": ["target"], "additionalProperties": false}
        }),
        json!({
            "name": "data_doctor",
            "description": "Read-only host audit of the pinned manifest (roots, disk, ledger quick_check, locks, interpreters and credential presence, never values). Returns the scrubbed archway.doctor/1 document.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false}
        }),
        json!({
            "name": "data_list_packs",
            "description": "List the built-in zero-Python REST packs (streams, credential env names, ERD-generated, compatibility-view support) and the named bundles. Optionally restrict to one bundle.",
            "inputSchema": {"type": "object", "properties": {
                "bundle": {"type": "string", "minLength": 1, "maxLength": MAX_NAME_LEN, "description": "Optional bundle name, e.g. shopify-growth."}
            }, "additionalProperties": false}
        }),
        json!({
            "name": "data_reconcile",
            "description": "Run the manifest's configured parity checks live against read-only DuckDB (or the configured reference) and return the archway.reconcile-receipt/1 document. With strict true, the receipt is ok only at verification_level financially_verified (independent period_currency_money_parity and identity_coverage_parity against a reference with fresh reference_metadata); anything weaker is unverified with reason financial_verification_required and financial_certification_gaps. Never records results in the ledger, never sends a webhook and never writes files.",
            "inputSchema": {"type": "object", "properties": {
                "connector": connector_arg_schema(),
                "strict": {"type": "boolean", "description": "Require financially_verified for an ok receipt (default false)."}
            }, "additionalProperties": false}
        }),
        json!({
            "name": "data_scaffold_source",
            "description": "Draft-only: generate a connector starter kit under the configured scaffold root. template \"rest\" (default) writes a zero-Python native REST source (source.rest.json, fixtures, manifest-snippet.json, README.md); a built-in pack name (e.g. \"shopify\", \"stripe\") writes that pack renamed; \"dlt\" writes the legacy Python dlt_source kit. Disabled unless allow_scaffold_root is configured. Never edits the live manifest.",
            "inputSchema": {"type": "object", "properties": {
                "name": {"type": "string", "pattern": "^[a-z][a-z0-9_]{1,48}$", "description": "snake_case connector name."},
                "template": {"type": "string", "minLength": 1, "maxLength": MAX_NAME_LEN, "description": "\"rest\" (default), \"dlt\", or a built-in pack name from data_list_packs."},
                "force": {"type": "boolean", "description": "Overwrite the generated files in an existing draft directory."}
            }, "required": ["name"], "additionalProperties": false}
        }),
        commerce::descriptor(),
        json!({
            "name": "data_generate_from_openapi",
            "description": "Generate a zero-Python native REST source pack (source.rest.json, fixtures, erd-audit.json, compat_views.sql) from a local OpenAPI 3.0/3.1 JSON or YAML document inside the pinned manifest's directory (relative path, no '..', no symlinks, <= 2 MiB). Without output_dir this is a read-only preview: it writes nothing and returns the stream inventory, entity summary and, by default, an offline fixture replay into an ephemeral DuckDB. With output_dir (relative, inside both the manifest directory and the configured allow_scaffold_root) it writes the pack; writing is disabled unless allow_scaffold_root is configured. Never edits the live manifest.",
            "inputSchema": {"type": "object", "properties": {
                "openapi_path": {"type": "string", "minLength": 1, "maxLength": 1024, "description": "OpenAPI document path relative to the pinned manifest's directory."},
                "name": {"type": "string", "pattern": "^[a-z][a-z0-9_]{1,48}$", "description": "Optional snake_case connector name (default: inferred from the document)."},
                "output_dir": {"type": "string", "minLength": 1, "maxLength": 1024, "description": "Optional output directory relative to the pinned manifest's directory; omit for a dry-run preview."},
                "dialect": {"type": "string", "enum": ["duckdb", "postgres", "bigquery", "snowflake"], "description": "SQL dialect of compat_views.sql (default duckdb)."},
                "verify": {"type": "boolean", "description": "Replay the generated fixtures offline into an ephemeral DuckDB (default true)."},
                "force": {"type": "boolean", "description": "Replace the generated files in a non-empty output_dir (never the input document)."}
            }, "required": ["openapi_path"], "additionalProperties": false}
        }),
        shadow::descriptor(),
    ]
}

/// Validated tool arguments (closed key set).
pub(crate) struct Args<'a>(&'a Map<String, Value>);

impl<'a> Args<'a> {
    pub(crate) fn new(value: &'a Value, allowed: &[&str]) -> Result<Self, ToolError> {
        let map = value
            .as_object()
            .ok_or_else(|| ToolError::new("invalid_arguments", "arguments must be an object"))?;
        if let Some(key) = map.keys().find(|k| !allowed.contains(&k.as_str())) {
            let shown: String = key.chars().take(64).collect();
            return Err(ToolError::new(
                "invalid_arguments",
                format!("unknown argument {shown:?}"),
            ));
        }
        Ok(Args(map))
    }

    pub(crate) fn opt_str(&self, key: &str, max_len: usize) -> Result<Option<&'a str>, ToolError> {
        match self.0.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) if !s.is_empty() && s.len() <= max_len => Ok(Some(s.as_str())),
            Some(_) => Err(ToolError::new(
                "invalid_arguments",
                format!("{key} must be a non-empty string of at most {max_len} bytes"),
            )),
        }
    }

    pub(crate) fn str(&self, key: &str, max_len: usize) -> Result<&'a str, ToolError> {
        self.opt_str(key, max_len)?
            .ok_or_else(|| ToolError::new("invalid_arguments", format!("{key} is required")))
    }

    pub(crate) fn opt_int(&self, key: &str, lo: u64, hi: u64) -> Result<Option<u64>, ToolError> {
        match self.0.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Number(n)) if n.as_u64().is_some_and(|v| (lo..=hi).contains(&v)) => {
                Ok(n.as_u64())
            }
            Some(_) => Err(ToolError::new(
                "invalid_arguments",
                format!("{key} must be an integer in [{lo}, {hi}]"),
            )),
        }
    }

    pub(crate) fn opt_bool(&self, key: &str) -> Result<Option<bool>, ToolError> {
        match self.0.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Bool(b)) => Ok(Some(*b)),
            Some(_) => Err(ToolError::new(
                "invalid_arguments",
                format!("{key} must be a boolean"),
            )),
        }
    }
}

/// Tools that write files. The dispatcher never runs them inside a batch.
const MUTATING_TOOLS: &[&str] = &["data_scaffold_source", "data_generate_from_openapi"];

/// Whether `name` is a tool that writes files.
pub fn is_mutating(name: &str) -> bool {
    MUTATING_TOOLS.contains(&name)
}

/// Dispatch `name` for the JSON-RPC request `id`. Returns `None` for an unknown tool;
/// otherwise an MCP `CallToolResult` sized so `{"jsonrpc":"2.0","id":id,"result":...}`
/// serializes to at most `max_frame_bytes` (falling back to a `response_too_large`
/// error result; the dispatcher handles the case where even that cannot fit).
pub fn call_tool(
    config: &McpServerConfig,
    name: &str,
    arguments: &Value,
    id: &Value,
    max_frame_bytes: usize,
) -> Option<Value> {
    if !TOOL_NAMES.contains(&name) {
        return None;
    }
    let manifest = load_manifest(&config.manifest_path);
    let env: HashMap<String, String> = std::env::vars().collect();
    let secrets = secret_set(config, manifest.as_ref().ok(), &env);
    let pinned = || {
        manifest.as_ref().map_err(|e| {
            ToolError::new(
                "manifest_invalid",
                format!("pinned manifest failed validation: {e}"),
            )
        })
    };
    let budget = FrameBudget {
        id,
        secrets: &secrets,
        max: max_frame_bytes,
    };
    let result = match name {
        "data_status" => pinned().and_then(|m| data_status(m, arguments)),
        "data_healthcheck" => data_healthcheck(config, arguments),
        "data_validate_manifest" => data_validate_manifest(config, arguments),
        "data_plan" => pinned().and_then(|m| data_plan(m, arguments)),
        "data_reconcile_summary" => pinned().and_then(|m| data_reconcile_summary(m, arguments)),
        "data_query_analytics" => {
            pinned().and_then(|m| query::data_query_analytics(config, m, &budget, arguments))
        }
        "data_describe_schema" => {
            pinned().and_then(|m| data_describe_schema(m, &budget, arguments))
        }
        "data_doctor" => pinned().and_then(|m| data_doctor(m, &env, arguments)),
        "data_list_packs" => data_list_packs(arguments),
        "data_reconcile" => pinned().and_then(|m| data_reconcile(m, &env, arguments)),
        "data_scaffold_source" => data_scaffold_source(config, &budget, arguments),
        "data_commerce_metrics" => {
            pinned().and_then(|m| commerce::data_commerce_metrics(m, &budget, arguments))
        }
        "data_generate_from_openapi" => data_generate_from_openapi(config, &budget, arguments),
        "data_shadow_diff" => pinned().and_then(|m| shadow::data_shadow_diff(m, arguments)),
        _ => return None,
    };
    Some(finish(&budget, name, result))
}

/// Every literal secret scrubbed from results: configured extras plus the values of the
/// manifest's credential environment variables, with their encoded variants.
pub(crate) fn secret_set(
    config: &McpServerConfig,
    manifest: Option<&StoreManifest>,
    env: &HashMap<String, String>,
) -> Vec<String> {
    let mut secrets: Vec<String> = config
        .secret_values
        .iter()
        .filter(|s| !s.is_empty())
        .flat_map(|s| secret_variants(s))
        .collect();
    if let Some(m) = manifest {
        secrets.extend(collect_secret_values(m, env));
    }
    secrets.sort();
    secrets.dedup();
    secrets
}

/// Serialized length of a JSON value (used for coarse pre-budgeting of query rows).
pub(crate) fn serialized_len(payload: &Value) -> usize {
    serde_json::to_vec(payload).map_or(usize::MAX, |s| s.len())
}

/// The byte budget of one `tools/call` response frame.
pub(crate) struct FrameBudget<'a> {
    /// The caller's exact JSON-RPC request `id`.
    pub(crate) id: &'a Value,
    /// Secret values scrubbed from every result.
    pub(crate) secrets: &'a [String],
    /// Most bytes the serialized frame may take (`max_response_bytes`, or less inside a
    /// batch).
    pub(crate) max: usize,
}

impl FrameBudget<'_> {
    /// Scrub `payload` and wrap it as an MCP `CallToolResult`.
    pub(crate) fn wrap(&self, mut payload: Value, is_error: bool) -> Value {
        scrub_json(&mut payload, self.secrets);
        let text = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".into());
        json!({"content": [{"type": "text", "text": text}], "isError": is_error})
    }

    /// Exact byte length of the JSON-RPC response frame carrying `result`.
    pub(crate) fn frame_len(&self, result: &Value) -> usize {
        serialized_len(&json!({"jsonrpc": "2.0", "id": self.id, "result": result}))
    }

    /// Whether `payload`, wrapped as a successful result, fits the frame budget.
    pub(crate) fn fits(&self, payload: &Value) -> bool {
        self.frame_len(&self.wrap(payload.clone(), false)) <= self.max
    }
}

fn finish(budget: &FrameBudget<'_>, tool: &str, result: ToolResult) -> Value {
    let (payload, is_error) = match result {
        Ok(v) => (v, false),
        Err(e) => (
            json!({"contract": AGENT_SURFACE_CONTRACT, "tool": tool, "error": e.code, "message": e.message}),
            true,
        ),
    };
    let wrapped = budget.wrap(payload, is_error);
    if budget.frame_len(&wrapped) <= budget.max {
        return wrapped;
    }
    budget.wrap(
        json!({
            "contract": AGENT_SURFACE_CONTRACT, "tool": tool, "error": "response_too_large",
            "message": format!("result exceeds max_response_bytes ({}); narrow the request", budget.max)
        }),
        true,
    )
}

fn select_connectors<'m>(
    manifest: &'m StoreManifest,
    selected: Option<&str>,
) -> Result<Vec<&'m ConnectorSpec>, ToolError> {
    match selected {
        None => Ok(manifest.connectors.iter().collect()),
        Some(name) => manifest.connector(name).map(|c| vec![c]).ok_or_else(|| {
            ToolError::new(
                "unknown_connector",
                "connector is not declared in the pinned manifest",
            )
        }),
    }
}

fn open_ledger(
    manifest: &StoreManifest,
) -> Result<(SyncLedger, BTreeMap<String, ConnectorState>), ToolError> {
    let ledger = SyncLedger::open_read_only(&manifest.state_root).map_err(|e| {
        ToolError::new(
            "ledger_unavailable",
            format!("cannot open ledger read-only: {e}"),
        )
    })?;
    let states = ledger
        .list_connector_states()
        .map_err(|e| ToolError::new("ledger_unavailable", format!("cannot read ledger: {e}")))?
        .into_iter()
        .map(|s| (s.connector_name.clone(), s))
        .collect();
    Ok((ledger, states))
}

fn schedule_json(schedule: &ScheduleSpec, tz: &str) -> Value {
    json!({
        "interval_seconds": schedule.interval_seconds,
        "cron": schedule.cron,
        "jitter_seconds": schedule.jitter_seconds,
        "timezone": tz,
    })
}

fn data_status(manifest: &StoreManifest, arguments: &Value) -> ToolResult {
    let args = Args::new(arguments, &["connector"])?;
    let selected = select_connectors(manifest, args.opt_str("connector", MAX_NAME_LEN)?)?;
    let (ledger, states) = open_ledger(manifest)?;
    let mut rows = Vec::with_capacity(selected.len());
    for c in selected {
        let progress = ledger.backfill_progress(&c.name, None).map_err(|e| {
            ToolError::new(
                "ledger_unavailable",
                format!("cannot read backfill progress: {e}"),
            )
        })?;
        let s = states.get(&c.name);
        rows.push(json!({
            "name": c.name,
            "provider": c.provider,
            "kind": c.kind.as_str(),
            "enabled": c.enabled,
            "destination": c.destination.kind(),
            "schedule": schedule_json(&c.schedule, &manifest.store_timezone),
            "last_sync_status": s.and_then(|s| s.last_sync_status.clone()),
            "last_sync_started_utc": s.and_then(|s| s.last_sync_started_utc.clone()),
            "last_sync_completed_utc": s.and_then(|s| s.last_sync_completed_utc.clone()),
            "last_sync_ok_utc": s.and_then(|s| s.last_sync_ok_utc.clone()),
            "consecutive_failures": s.map_or(0, |s| s.consecutive_failures),
            "next_due_utc": s.and_then(|s| s.next_due_utc.clone()),
            "initialized": s.is_some_and(|s| s.initialized),
            "last_rows_loaded": s.and_then(|s| s.last_rows_loaded),
            "last_worker_wall_ms": s.and_then(|s| s.last_worker_wall_ms),
            "last_transform_completed_utc": s.and_then(|s| s.last_transform_completed_utc.clone()),
            "last_parity_status": s.and_then(|s| s.last_parity_status.clone()),
            "last_parity_checked_utc": s.and_then(|s| s.last_parity_checked_utc.clone()),
            "backfill_enabled": c.backfill.enabled,
            "backfill_progress": progress,
        }));
    }
    Ok(json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_status",
        "schema": manifest.schema,
        "merchant_id": manifest.merchant_id,
        "ledger_present": manifest.state_root.join(LEDGER_FILENAME).is_file(),
        "connectors": rows,
    }))
}

fn data_healthcheck(config: &McpServerConfig, arguments: &Value) -> ToolResult {
    let args = Args::new(arguments, &["max_failures", "max_lag_seconds"])?;
    let mut opts = HealthOptions::default();
    if let Some(v) = args.opt_int("max_failures", 1, 1000)? {
        opts.max_failures = v as u32;
    }
    opts.max_lag_seconds = args.opt_int("max_lag_seconds", 60, 2_592_000)?;
    let (_code, report) = healthcheck(&config.manifest_path, &opts);
    Ok(report.to_value())
}

/// The pinned manifest's directory, canonical: the confinement root of caller paths.
fn manifest_dir(config: &McpServerConfig) -> Result<PathBuf, ToolError> {
    let parent = config
        .manifest_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::canonicalize(parent).map_err(|_| {
        ToolError::new(
            "path_refused",
            "pinned manifest directory cannot be resolved",
        )
    })
}

fn data_validate_manifest(config: &McpServerConfig, arguments: &Value) -> ToolResult {
    let args = Args::new(arguments, &["path"])?;
    let target = match args.opt_str("path", 1024)? {
        None => config.manifest_path.clone(),
        Some(raw) => confine(&manifest_dir(config)?, raw)?,
    };
    let shown = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    Ok(match load_manifest(&target) {
        Ok(m) => json!({
            "contract": AGENT_SURFACE_CONTRACT,
            "tool": "data_validate_manifest",
            "file": shown,
            "valid": true,
            "schema": m.schema,
            "merchant_id": m.merchant_id,
            "store_timezone": m.store_timezone,
            "connector_count": m.connectors.len(),
            "connectors": m.connectors.iter().map(|c| json!({
                "name": c.name, "provider": c.provider, "kind": c.kind.as_str(), "enabled": c.enabled,
                "destination": c.destination.kind(), "has_transform": c.transform.is_some(),
            })).collect::<Vec<_>>(),
            "store_views_enabled": m.store_views.enabled,
            "reconcile_enabled": m.reconcile.enabled,
        }),
        Err(e) => json!({
            "contract": AGENT_SURFACE_CONTRACT,
            "tool": "data_validate_manifest",
            "file": shown,
            "valid": false,
            "diagnostic_code": e.diagnostic_code(),
            "message": e.to_string(),
        }),
    })
}

fn data_plan(manifest: &StoreManifest, arguments: &Value) -> ToolResult {
    let args = Args::new(arguments, &["connector", "as_of_date", "max_chunks"])?;
    let selected = select_connectors(manifest, args.opt_str("connector", MAX_NAME_LEN)?)?;
    let now = Utc::now();
    let as_of = match args.opt_str("as_of_date", 10)? {
        Some(raw) => NaiveDate::parse_from_str(raw, "%Y-%m-%d")
            .map_err(|_| ToolError::new("invalid_arguments", "as_of_date must be YYYY-MM-DD"))?,
        None => now.date_naive(),
    };
    let max_chunks = args
        .opt_int("max_chunks", 1, MAX_PLAN_CHUNKS)?
        .unwrap_or(DEFAULT_PLAN_CHUNKS) as usize;
    let (ledger, states) = open_ledger(manifest)?;
    let mut rows = Vec::with_capacity(selected.len());
    for c in selected {
        let state = states.get(&c.name);
        let due_now = ledger.is_due(&c.name, now).ok();
        let next_cron_utc = c
            .schedule
            .cron
            .as_deref()
            .and_then(|expr| {
                archway_data_core::next_cron_utc(expr, &manifest.store_timezone, now).ok()
            })
            .map(|t| archway_data_core::pyfmt::py_isoformat_utc(&t));
        let backfill = if c.backfill.enabled {
            let anchor = state
                .and_then(|s| s.backfill_anchor_end_date.as_deref())
                .and_then(|raw| {
                    NaiveDate::parse_from_str(raw, "%Y-%m-%d")
                        .ok()
                        .or_else(|| parse_iso_utc(raw).map(|t| t.date_naive()))
                });
            let (end, end_source) = match (c.backfill.end_date, anchor) {
                (Some(end), _) => (end, "manifest"),
                (None, Some(anchor)) => (anchor, "ledger_anchor"),
                (None, None) => (as_of, "as_of_date"),
            };
            let progress = ledger.backfill_progress(&c.name, None).map_err(|e| {
                ToolError::new(
                    "ledger_unavailable",
                    format!("cannot read backfill progress: {e}"),
                )
            })?;
            match c.backfill.start_date {
                Some(start) if start <= end => {
                    let chunks = plan_backfill_chunks(
                        start,
                        end,
                        i64::from(c.backfill.chunk_days),
                        c.backfill.order,
                    )
                    .map_err(|e| ToolError::new("plan_invalid", e.to_string()))?;
                    json!({
                        "enabled": true,
                        "start_date": start.to_string(),
                        "end_date": end.to_string(),
                        "end_date_source": end_source,
                        "chunk_days": c.backfill.chunk_days,
                        "order": c.backfill.order.as_str(),
                        "max_chunks_per_tick": c.backfill.max_chunks_per_tick,
                        "chunk_count": chunks.len(),
                        "chunks": chunks.iter().take(max_chunks).map(|(s, e)| json!([s.to_string(), e.to_string()])).collect::<Vec<_>>(),
                        "chunks_listed_truncated": chunks.len() > max_chunks,
                        "progress": progress,
                    })
                }
                start => json!({
                    "enabled": true,
                    "start_date": start.map(|d| d.to_string()),
                    "end_date": end.to_string(),
                    "end_date_source": end_source,
                    "chunk_count": 0,
                    "chunks": [],
                    "chunks_listed_truncated": false,
                    "progress": progress,
                }),
            }
        } else {
            json!({"enabled": false})
        };
        rows.push(json!({
            "name": c.name,
            "enabled": c.enabled,
            "schedule": schedule_json(&c.schedule, &manifest.store_timezone),
            "next_due_utc": state.and_then(|s| s.next_due_utc.clone()),
            "due_now": due_now,
            "next_cron_utc": next_cron_utc,
            "backfill": backfill,
        }));
    }
    Ok(json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_plan",
        "merchant_id": manifest.merchant_id,
        "as_of_date": as_of.to_string(),
        "max_parallel_connectors": manifest.max_parallel_connectors,
        "connectors": rows,
    }))
}

/// Allowlisted scalar fields of a receipt object (nested values are never copied).
fn pick(obj: &Map<String, Value>, keys: &[&str]) -> Map<String, Value> {
    keys.iter()
        .filter_map(|k| {
            obj.get(*k)
                .filter(|v| !v.is_object() && !v.is_array())
                .map(|v| ((*k).to_string(), v.clone()))
        })
        .collect()
}

/// Result of scanning `receipt_dir`.
#[derive(Debug, Default)]
struct ReceiptScan {
    /// Newest `(run, summary.json path)` among the inspected entries.
    newest: Option<(String, PathBuf)>,
    /// More than `limit` directory entries exist, so `newest` may not be the newest.
    truncated: bool,
}

/// Newest `<receipt_dir>/<run>/summary.json` by mtime (ties by run name) among at most
/// `limit` directory entries, never following symlinks and never leaving `receipt_dir`.
/// Reads `limit + 1` entries to report an incomplete scan.
fn newest_receipt(receipt_dir: &Path, limit: usize) -> Result<ReceiptScan, ToolError> {
    let unsafe_dir = || {
        ToolError::new(
            "receipt_dir_unsafe",
            "receipt_dir must be a real directory without symlinks",
        )
    };
    match std::fs::symlink_metadata(receipt_dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(ReceiptScan::default()),
        Err(_) => return Err(unsafe_dir()),
        Ok(m) if m.file_type().is_symlink() || !m.is_dir() => return Err(unsafe_dir()),
        Ok(_) => {}
    }
    refuse_symlink_components(receipt_dir).map_err(|_| unsafe_dir())?;
    let entries = std::fs::read_dir(receipt_dir).map_err(|_| unsafe_dir())?;
    let mut best: Option<(std::time::SystemTime, String, PathBuf)> = None;
    let mut seen = 0usize;
    let mut truncated = false;
    for entry in entries.take(limit.saturating_add(1)) {
        seen += 1;
        if seen > limit {
            truncated = true;
            break;
        }
        let Ok(entry) = entry else { continue };
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !is_plain_file_name(&name) {
            continue;
        }
        let run_dir = receipt_dir.join(&name);
        match std::fs::symlink_metadata(&run_dir) {
            Ok(m) if m.is_dir() && !m.file_type().is_symlink() => {}
            _ => continue,
        }
        let summary = run_dir.join("summary.json");
        let Ok(meta) = std::fs::symlink_metadata(&summary) else {
            continue;
        };
        if !meta.is_file() || meta.file_type().is_symlink() {
            continue;
        }
        let Ok(mtime) = meta.modified() else { continue };
        if best
            .as_ref()
            .is_none_or(|(t, n, _)| (mtime, &name) > (*t, n))
        {
            best = Some((mtime, name, summary));
        }
    }
    Ok(ReceiptScan {
        newest: best.map(|(_, name, path)| (name, path)),
        truncated,
    })
}

fn receipt_metadata(run: &str, path: &Path) -> Value {
    let parsed = refuse_symlink(path)
        .ok()
        .and_then(|()| read_regular_file_bounded(path, MAX_RECEIPT_BYTES).ok())
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
    let Some(Value::Object(obj)) = parsed else {
        return json!({"run": run, "readable": false});
    };
    let mut out = pick(
        &obj,
        &[
            "schema",
            "run_id",
            "mode",
            "status",
            "merchant_id",
            "started_at_utc",
            "finished_at_utc",
            "total_wall_seconds",
            "connectors_ok",
            "connectors_failed",
            "connectors_skipped",
        ],
    );
    out.insert("run".into(), json!(run));
    out.insert("readable".into(), json!(true));
    let rows = |key: &str, fields: &[&str]| -> Option<Value> {
        obj.get(key).and_then(Value::as_array).map(|items| {
            Value::Array(
                items
                    .iter()
                    .take(256)
                    .filter_map(Value::as_object)
                    .map(|o| Value::Object(pick(o, fields)))
                    .collect(),
            )
        })
    };
    if let Some(v) = rows(
        "connectors",
        &["name", "provider", "status", "parity_status", "rows_loaded"],
    ) {
        out.insert("connectors".into(), v);
    }
    if let Some(v) = rows("checks", &["name", "connector", "kind", "status"]) {
        out.insert("checks".into(), v);
    }
    Value::Object(out)
}

fn data_reconcile_summary(manifest: &StoreManifest, arguments: &Value) -> ToolResult {
    let args = Args::new(arguments, &["connector"])?;
    let selected = select_connectors(manifest, args.opt_str("connector", MAX_NAME_LEN)?)?;
    let (_ledger, states) = open_ledger(manifest)?;
    let names: Vec<&str> = selected.iter().map(|c| c.name.as_str()).collect();
    let connectors: Vec<Value> = selected
        .iter()
        .map(|c| {
            let s = states.get(&c.name);
            json!({
                "name": c.name,
                "last_parity_status": s.and_then(|s| s.last_parity_status.clone()),
                "last_parity_checked_utc": s.and_then(|s| s.last_parity_checked_utc.clone()),
            })
        })
        .collect();
    let rc = &manifest.reconcile;
    let checks: Vec<Value> = rc
        .checks
        .iter()
        .filter(|c| names.contains(&c.connector.as_str()))
        .map(|c| json!({"name": c.name, "connector": c.connector, "kind": c.kind.as_str(), "tolerance": c.tolerance}))
        .collect();
    let scan = newest_receipt(&manifest.receipt_dir, MAX_RECEIPT_ENTRIES)?;
    let latest = scan
        .newest
        .as_ref()
        .map(|(run, path)| receipt_metadata(run, path));
    Ok(json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_reconcile_summary",
        "merchant_id": manifest.merchant_id,
        "reconcile_enabled": rc.enabled,
        "reference_kind": rc.reference_kind,
        "checks": checks,
        "connectors": connectors,
        "latest_receipt": latest,
        "receipt_scan_truncated": scan.truncated,
        "receipt_scan_limit": MAX_RECEIPT_ENTRIES,
    }))
}

fn data_describe_schema(
    manifest: &StoreManifest,
    budget: &FrameBudget<'_>,
    arguments: &Value,
) -> ToolResult {
    let args = Args::new(arguments, &["target"])?;
    let target = args.str("target", MAX_NAME_LEN)?;
    query::describe_schema(
        manifest,
        target,
        "data_describe_schema",
        budget.secrets,
        &|payload| budget.fits(payload),
    )
}

fn data_doctor(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    arguments: &Value,
) -> ToolResult {
    Args::new(arguments, &[])?;
    let report = run_doctor(manifest, env);
    serde_json::to_value(&report)
        .map_err(|_| ToolError::new("doctor_failed", "cannot encode the doctor report"))
}

/// One built-in pack as listed by `data_list_packs`.
pub(crate) fn pack_summary(name: &str) -> Option<Value> {
    let spec = builtin_pack(name)?;
    let compat_views = spec.compat_views.as_ref().is_some_and(|v| v.enabled);
    let streams: Vec<&str> = spec.streams.iter().map(|s| s.name.as_str()).collect();
    Some(json!({
        "name": name,
        "certification": archway_data_rest::builtin_pack_certification(name),
        "base_url": spec.base_url,
        "erd_generated": list_erd_packs().contains(&name),
        "compat_views": compat_views,
        "compat_view_schema": compat_views.then(|| format!("{name}{}", query::COMPAT_SCHEMA_SUFFIX)),
        "stream_count": streams.len(),
        "streams": streams,
        "secret_env_names": spec.all_env_names(),
        "bundles": list_bundles()
            .into_iter()
            .filter(|b| resolve_bundle(b).is_some_and(|members| members.contains(&name)))
            .collect::<Vec<_>>(),
    }))
}

fn data_list_packs(arguments: &Value) -> ToolResult {
    let args = Args::new(arguments, &["bundle"])?;
    let bundle = args.opt_str("bundle", MAX_NAME_LEN)?;
    let members: Option<&[&str]> = match bundle {
        None => None,
        Some(b) => Some(resolve_bundle(b).ok_or_else(|| {
            ToolError::new(
                "unknown_bundle",
                format!("bundle must be one of: {}", list_bundles().join(", ")),
            )
        })?),
    };
    let packs: Vec<Value> = builtin_pack_names()
        .filter(|name| members.is_none_or(|m| m.contains(name)))
        .filter_map(pack_summary)
        .collect();
    let bundles: Vec<Value> = list_bundles()
        .into_iter()
        .map(|b| json!({"name": b, "packs": resolve_bundle(b).unwrap_or_default()}))
        .collect();
    Ok(json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_list_packs",
        "bundle": bundle,
        "pack_count": packs.len(),
        "packs": packs,
        "bundles": bundles,
        "templates": ["rest", "dlt"],
    }))
}

fn data_reconcile(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    arguments: &Value,
) -> ToolResult {
    let args = Args::new(arguments, &["connector", "strict"])?;
    let selected = args.opt_str("connector", MAX_NAME_LEN)?;
    let strict = args.opt_bool("strict")?.unwrap_or(false);
    let mut scoped = manifest.clone();
    if let Some(name) = selected {
        select_connectors(manifest, Some(name))?;
        scoped.reconcile.checks.retain(|c| c.connector == name);
        if scoped.reconcile.enabled && scoped.reconcile.checks.is_empty() {
            return Ok(json!({
                "contract": AGENT_SURFACE_CONTRACT,
                "tool": "data_reconcile",
                "connector": name,
                "receipt": {"schema": "archway.reconcile-receipt/1", "status": if strict { "unverified" } else { "skipped" }, "reason": "no_checks_for_connector", "checked_at_utc": null, "verification_level": "unverified", "checks": []},
                "strict": strict,
                "ledger_written": false,
            }));
        }
    }
    // `ledger: None`: results are returned only, never recorded.
    let run = if strict {
        run_reconcile_strict
    } else {
        run_reconcile
    };
    let receipt = run(&scoped, env, None, None).map_err(|e| match e {
        EngineError::MissingReferenceEnv => ToolError::new(
            "missing_reference_env",
            "a reconcile reference_env variable is missing or empty in the server environment",
        ),
        EngineError::Destination => ToolError::new(
            "destination_disabled",
            "a reconciled connector's destination is not enabled",
        ),
        other => ToolError::new("reconcile_failed", other.to_string()),
    })?;
    let certified = receipt.verification_level == VerificationLevel::FinanciallyVerified;
    let mut receipt = serde_json::to_value(&receipt)
        .map_err(|_| ToolError::new("reconcile_failed", "cannot encode the reconcile receipt"))?;
    // A disabled reconcile is `skipped` even in strict mode; strict never reports it passing.
    if strict && !certified && receipt["status"] == "skipped" {
        receipt["status"] = json!("unverified");
    }
    Ok(json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_reconcile",
        "connector": selected,
        "strict": strict,
        "receipt": receipt,
        "ledger_written": false,
    }))
}

fn valid_scaffold_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (2..=49).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

/// Default `data_scaffold_source` template: a zero-Python native REST source.
const DEFAULT_SCAFFOLD_TEMPLATE: &str = "rest";
/// Legacy Python `dlt_source` template.
const DLT_TEMPLATE: &str = "dlt";

fn relative_to(path: &Path, roots: &[&Path]) -> String {
    roots
        .iter()
        .find_map(|root| path.strip_prefix(root).ok())
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned()
}

/// A drafted scaffold's report, or a compact success receipt when the full report would
/// not fit the frame: the files already exist, so a successful write never turns into a
/// tool error.
fn scaffold_receipt(budget: &FrameBudget<'_>, full: Value) -> Value {
    if budget.fits(&full) {
        return full;
    }
    let files: Vec<Value> = full["files"].as_array().cloned().unwrap_or_default();
    let mut receipt = json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_scaffold_source",
        "status": "drafted",
        "compact": true,
        "connector": full["name"],
        "template": full["template"],
        "dir": full["dir"],
        "files_created": files.len(),
        "files": [],
        "files_truncated": false,
    });
    // Keep as many relative paths as fit, in order.
    let mut shown = Vec::new();
    for file in &files {
        shown.push(file.clone());
        receipt["files"] = Value::Array(shown.clone());
        if !budget.fits(&receipt) {
            shown.pop();
            break;
        }
    }
    receipt["files_truncated"] = json!(shown.len() < files.len());
    receipt["files"] = Value::Array(shown);
    if budget.fits(&receipt) {
        return receipt;
    }
    minimal_scaffold_receipt(&full["name"], &full["template"], files.len())
}

/// The smallest success receipt `data_scaffold_source` can return; the last resort of
/// [`scaffold_receipt`] and the shape preflighted before any file is written.
fn minimal_scaffold_receipt(name: &Value, template: &Value, files_created: usize) -> Value {
    json!({
        "status": "drafted",
        "connector": name,
        "template": template,
        "files_created": files_created,
    })
}

fn unsafe_scaffold_root() -> ToolError {
    ToolError::new(
        "scaffold_root_unsafe",
        "scaffold root must be an existing real directory without symlinks",
    )
}

/// The canonical form of the configured scaffold root, the write boundary of every
/// drafting tool: absolute, an existing real directory, no symlinked component.
fn canonical_scaffold_root(root: &Path) -> Result<PathBuf, ToolError> {
    if !root.is_absolute() {
        return Err(unsafe_scaffold_root());
    }
    refuse_symlink_components(root).map_err(|_| unsafe_scaffold_root())?;
    match std::fs::symlink_metadata(root) {
        Ok(m) if m.is_dir() && !m.file_type().is_symlink() => {}
        _ => return Err(unsafe_scaffold_root()),
    }
    std::fs::canonicalize(root).map_err(|_| unsafe_scaffold_root())
}

fn data_scaffold_source(
    config: &McpServerConfig,
    budget: &FrameBudget<'_>,
    arguments: &Value,
) -> ToolResult {
    let Some(root) = config.allow_scaffold_root.as_ref() else {
        return Err(ToolError::new(
            "scaffold_disabled",
            "data_scaffold_source is disabled: the server has no allow_scaffold_root configured",
        ));
    };
    let args = Args::new(arguments, &["name", "template", "force"])?;
    let name = args.str("name", 64)?;
    let force = args.opt_bool("force")?.unwrap_or(false);
    let template = args
        .opt_str("template", MAX_NAME_LEN)?
        .unwrap_or(DEFAULT_SCAFFOLD_TEMPLATE);
    if !valid_scaffold_name(name) {
        return Err(ToolError::new(
            "invalid_arguments",
            "name must match ^[a-z][a-z0-9_]{1,48}$",
        ));
    }
    if template != DEFAULT_SCAFFOLD_TEMPLATE
        && template != DLT_TEMPLATE
        && !builtin_pack_names().any(|p| p == template)
    {
        return Err(ToolError::new(
            "invalid_arguments",
            "template must be \"rest\", \"dlt\" or a built-in pack name (see data_list_packs)",
        ));
    }
    // Preflight the smallest success receipt (with the widest possible file count) before
    // writing anything: if even that cannot be delivered for this request id, no reply
    // could report the drafted files, so refuse while the disk is still untouched.
    if !budget.fits(&minimal_scaffold_receipt(
        &json!(name),
        &json!(template),
        usize::MAX,
    )) {
        return Err(ToolError::new(
            "response_too_large",
            format!(
                "a scaffold receipt would exceed max_response_bytes ({}) for this request id; \
                 nothing was written",
                budget.max
            ),
        ));
    }
    let canonical_root = canonical_scaffold_root(root)?;
    let target = root.join(name);
    refuse_symlink(&target)
        .map_err(|_| ToolError::new("symlink_refused", "scaffold target must not be a symlink"))?;
    let roots = [root.as_path(), canonical_root.as_path()];
    let confined =
        |dir: &Path| std::fs::canonicalize(dir).is_ok_and(|d| d.starts_with(&canonical_root));
    if template == DLT_TEMPLATE {
        let report = scaffold_new_source_with(name, root, force)
            .map_err(|e| ToolError::new("scaffold_refused", e.to_string()))?;
        if !confined(&report.dir) {
            return Err(unsafe_scaffold_root());
        }
        return Ok(scaffold_receipt(
            budget,
            json!({
                "contract": AGENT_SURFACE_CONTRACT,
                "tool": "data_scaffold_source",
                "status": "drafted",
                "template": template,
                "name": report.name,
                "dir": relative_to(&report.dir, &roots),
                "files": report.files.iter().map(|f| relative_to(f, &roots)).collect::<Vec<_>>(),
                "api_key_env": report.api_key_env,
                "manifest_snippet": report.manifest_snippet,
                "note": "Draft only: review the generated files, then add the connector to the manifest through the normal change process.",
            }),
        ));
    }
    let report = scaffold_rest_source(name, Some(template), root, force)
        .map_err(|e| ToolError::new("scaffold_refused", e.to_string()))?;
    if !confined(&report.directory) {
        return Err(unsafe_scaffold_root());
    }
    let required_env = report
        .manifest_snippet
        .get("required_env")
        .cloned()
        .unwrap_or(Value::Array(Vec::new()));
    Ok(scaffold_receipt(
        budget,
        json!({
            "contract": AGENT_SURFACE_CONTRACT,
            "tool": "data_scaffold_source",
            "status": "drafted",
            "template": template,
            "name": name,
            "dir": relative_to(&report.directory, &roots),
            "files": report.files.iter().map(|f| relative_to(f, &roots)).collect::<Vec<_>>(),
            "required_env": required_env,
            "manifest_snippet": report.manifest_snippet,
            "next_steps": [
                "archway-data test-connector --spec source.rest.json --fixtures fixtures",
                "add manifest-snippet.json to the manifest through the normal change process",
                "archway-data connect --manifest <manifest> --live-probe --require-readonly",
            ],
            "note": "Draft only: review the generated files, then add the connector to the manifest through the normal change process.",
        }),
    ))
}

/// Largest OpenAPI document `data_generate_from_openapi` reads (2 MiB).
const MAX_OPENAPI_BYTES: u64 = 2 * 1024 * 1024;

/// Every file a pack writes, relative to its output directory.
fn pack_files(pack: &GeneratedPack) -> Vec<String> {
    ["source.rest.json", "erd-audit.json", "compat_views.sql"]
        .into_iter()
        .map(str::to_owned)
        .chain(pack.fixtures.keys().map(|k| format!("fixtures/{k}")))
        .collect()
}

fn dialect_name(dialect: ViewDialect) -> Value {
    serde_json::to_value(dialect).unwrap_or(Value::Null)
}

/// A private (`0700`) staging directory under the system temp dir, removed on drop.
struct Staging(PathBuf);

impl Staging {
    fn new() -> Result<Self, ToolError> {
        use std::os::unix::fs::DirBuilderExt;
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let failed = || {
            ToolError::new(
                "verification_failed",
                "cannot create a private staging directory",
            )
        };
        let base = std::fs::canonicalize(std::env::temp_dir()).map_err(|_| failed())?;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = base.join(format!(
            "archway-mcp-openapi-{}-{nanos}-{n}",
            std::process::id()
        ));
        // `create` (not `create_all`) fails on any pre-existing path, so nothing planted
        // there is ever reused.
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .map_err(|_| failed())?;
        Ok(Staging(dir))
    }
}

impl Staging {
    /// Remove the directory now and report whether that worked. `Drop` stays as the
    /// fallback for an unwind, where nobody can be told.
    fn close(mut self) -> std::io::Result<()> {
        // Taking the path leaves `Drop` nothing to remove a second time.
        std::fs::remove_dir_all(std::mem::take(&mut self.0))
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        if !self.0.as_os_str().is_empty() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

/// Replay the pack's fixtures twice into an ephemeral DuckDB (the same check as
/// `archway-data generate-source --from-openapi --verify`). The staged pack and the
/// replay's DuckDB both live in one private staging directory, which is removed before
/// this returns, whether the replay passed or failed; a directory that cannot be removed
/// is an error.
fn replay_openapi_pack(pack: &GeneratedPack) -> Result<OfflineTestReport, ToolError> {
    let staging = Staging::new()?;
    let replayed = replay_staged_pack(pack, &staging.0);
    match (replayed, staging.close()) {
        (replayed, Ok(())) => replayed,
        (Ok(_), Err(_)) => Err(ToolError::new(
            "verification_cleanup_failed",
            "the replay passed but its private staging directory could not be removed; \
             nothing was written",
        )),
        (Err(e), Err(_)) => Err(ToolError::new(
            e.code,
            format!(
                "{}; its private staging directory could not be removed",
                e.message
            ),
        )),
    }
}

fn replay_staged_pack(
    pack: &GeneratedPack,
    staging: &Path,
) -> Result<OfflineTestReport, ToolError> {
    let failed = |message: &str| ToolError::new("verification_failed", message);
    let root = staging.join("pack");
    write_generated_pack(pack, &root, false)
        .map_err(|_| failed("cannot stage the generated pack"))?;
    // The replay's DuckDB is staged next to the pack, so the one staging directory
    // holds everything the replay writes.
    let replay = staging.join("replay");
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&replay)
            .map_err(|_| failed("cannot stage the offline replay database"))?;
    }
    // A dedicated thread and runtime: this may run inside the HTTP transport's runtime.
    let report = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|_| failed("cannot start the offline replay runtime"))?
                    .block_on(test_rest_source_offline_in_dir(
                        &root.join("source.rest.json"),
                        &root.join("fixtures"),
                        &replay,
                    ))
                    .map_err(|e| failed(&e.to_string()))
            })
            .join()
            .map_err(|_| failed("offline replay panicked"))?
    })?;
    let incomplete = report
        .first_sync
        .streams
        .iter()
        .chain(&report.second_sync.streams)
        .any(|stream| stream.truncated || stream.rows_loaded == 0);
    if !report.passed || incomplete {
        return Err(failed(
            "offline fixture replay of the generated pack failed",
        ));
    }
    Ok(report)
}

fn verification_json(report: &OfflineTestReport) -> Value {
    json!({
        "passed": report.passed,
        "dialect": "duckdb",
        "database": "ephemeral",
        // Only reported once the private staging directory of the replay is gone.
        "staging_removed": true,
        "table_rows": report.streams.iter()
            .map(|s| (s.stream_name.clone(), json!(s.rows_after_second)))
            .collect::<Map<String, Value>>(),
        "compat_views_applied": report.first_sync.compat_views_applied,
        "streams": report.streams.iter().map(|s| json!({
            "stream": s.stream_name,
            "rows_after_first": s.rows_after_first,
            "rows_after_second": s.rows_after_second,
            "duplicate_merge_keys": s.duplicate_merge_keys,
            "passed": s.passed,
        })).collect::<Vec<_>>(),
        "secrets_scrubbed": report.secrets_scrubbed,
    })
}

fn pack_report(pack: &GeneratedPack, dialect: ViewDialect) -> Value {
    json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_generate_from_openapi",
        "provider": pack.spec.name,
        "dialect": dialect_name(dialect),
        "source_schema": pack.compat_view_options.source_schema,
        "view_schema": pack.compat_view_options.view_schema,
        "streams": pack.spec.streams.iter().map(|s| json!({"name": s.name, "path": s.path})).collect::<Vec<_>>(),
        "entities": pack.erd_audit.entities.iter().map(|e| json!({
            "table_name": e.table_name,
            "grain": e.grain,
            "primary_key": e.primary_key,
            "foreign_keys": e.foreign_keys,
            "cursor_field": e.cursor_field,
            "compat_view": e.compat_view,
            "pii_columns": e.pii_columns,
        })).collect::<Vec<_>>(),
        "improvements": pack.erd_audit.improvements.len(),
        "skipped_endpoints": pack.skipped_endpoints,
        "files": pack_files(pack),
        "secret_env_names": pack.spec.all_env_names(),
    })
}

/// Refuse an output directory in which a generated file would replace the input.
fn protect_input(input: &Path, dir: &Path, pack: &GeneratedPack) -> Result<(), ToolError> {
    use std::os::unix::fs::MetadataExt;
    let refused = || {
        ToolError::new(
            "generate_refused",
            "a generated file would replace the OpenAPI input document",
        )
    };
    let source = std::fs::metadata(input).map_err(|_| refused())?;
    for file in pack_files(pack) {
        match std::fs::symlink_metadata(dir.join(&file)) {
            Ok(m) if (m.dev(), m.ino()) == (source.dev(), source.ino()) => return Err(refused()),
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(refused()),
        }
    }
    Ok(())
}

fn data_generate_from_openapi(
    config: &McpServerConfig,
    budget: &FrameBudget<'_>,
    arguments: &Value,
) -> ToolResult {
    let args = Args::new(
        arguments,
        &[
            "openapi_path",
            "name",
            "output_dir",
            "dialect",
            "verify",
            "force",
        ],
    )?;
    let raw_input = args.str("openapi_path", 1024)?;
    let name = args.opt_str("name", 64)?;
    if name.is_some_and(|n| !valid_scaffold_name(n)) {
        return Err(ToolError::new(
            "invalid_arguments",
            "name must match ^[a-z][a-z0-9_]{1,48}$",
        ));
    }
    let dialect = match args.opt_str("dialect", 16)? {
        None => ViewDialect::DuckDb,
        Some(raw) => raw.parse().map_err(|_| {
            ToolError::new(
                "invalid_arguments",
                "dialect must be duckdb, postgres, bigquery or snowflake",
            )
        })?,
    };
    let verify = args.opt_bool("verify")?.unwrap_or(true);
    let force = args.opt_bool("force")?.unwrap_or(false);
    let raw_output = args.opt_str("output_dir", 1024)?;
    if raw_output.is_some() && config.allow_scaffold_root.is_none() {
        return Err(ToolError::new(
            "scaffold_disabled",
            "writing a pack requires allow_scaffold_root; omit output_dir for a read-only preview",
        ));
    }
    let base = manifest_dir(config)?;
    let input = confine(&base, raw_input)?;
    match std::fs::symlink_metadata(&input) {
        Ok(m) if m.is_file() && m.len() <= MAX_OPENAPI_BYTES => {}
        _ => {
            return Err(ToolError::new(
                "openapi_unreadable",
                "openapi_path must name a regular file of at most 2 MiB",
            ));
        }
    }
    let output = raw_output.map(|raw| confine(&base, raw)).transpose()?;
    // A written pack has two boundaries: the manifest directory (`confine`) and, like
    // every drafting tool, the configured scaffold root. Both hold before generation.
    let scaffold_root = match (&output, config.allow_scaffold_root.as_ref()) {
        (Some(dir), Some(root)) => {
            let canonical_root = canonical_scaffold_root(root)?;
            if !inside_scaffold_root(dir, &canonical_root) {
                return Err(outside_scaffold_root());
            }
            Some(canonical_root)
        }
        _ => None,
    };
    // Preflight the compact receipt (longest provider name, widest file count) before
    // writing: if even that cannot be delivered, refuse while the disk is untouched.
    let widest_name = "x".repeat(49);
    if let Some(raw) = raw_output
        && !budget.fits(&compact_generation_receipt(
            name.unwrap_or(&widest_name),
            raw,
            usize::MAX,
        ))
    {
        return Err(ToolError::new(
            "response_too_large",
            format!(
                "a generation receipt would exceed max_response_bytes ({}) for this request id; \
                 nothing was written",
                budget.max
            ),
        ));
    }
    let pack = generate_openapi_pack_with_views(&input, name, |provider| CompatViewOptions {
        dialect,
        ..CompatViewOptions::for_provider(provider)
    })
    .map_err(|e| ToolError::new("openapi_invalid", e.to_string()))?;
    // The replay loads source.rest.json and its fixtures, which do not depend on the
    // compatibility-view dialect.
    let verification = if verify {
        Some(verification_json(&replay_openapi_pack(&pack)?))
    } else {
        None
    };
    let mut report = pack_report(&pack, dialect);
    report["verification"] = json!(verification);
    let (Some(dir), Some(raw_output), Some(scaffold_root)) = (output, raw_output, scaffold_root)
    else {
        report["status"] = json!("preview");
        report["dry_run"] = json!(true);
        return Ok(report);
    };
    let occupied = std::fs::read_dir(&dir).is_ok_and(|mut entries| entries.next().is_some());
    if occupied && !force {
        return Err(ToolError::new(
            "generate_refused",
            "output_dir is not empty; pass force to replace the generated files",
        ));
    }
    if force {
        protect_input(&input, &dir, &pack)?;
    }
    write_generated_pack(&pack, &dir, force)
        .map_err(|e| ToolError::new("generate_refused", e.to_string()))?;
    let written = std::fs::canonicalize(&dir).map_err(|_| outside_scaffold_root())?;
    if !written.starts_with(&base) {
        return Err(ToolError::new(
            "path_refused",
            "output_dir left the pinned manifest directory",
        ));
    }
    if !inside_scaffold_root(&written, &scaffold_root) {
        return Err(outside_scaffold_root());
    }
    report["status"] = json!("generated");
    report["dry_run"] = json!(false);
    report["output_dir"] = json!(relative_to(&dir, &[base.as_path()]));
    if budget.fits(&report) {
        return Ok(report);
    }
    // The files exist, so a successful write never turns into a tool error.
    Ok(compact_generation_receipt(
        &pack.spec.name,
        raw_output,
        pack_files(&pack).len(),
    ))
}

/// Whether `dir` is a directory strictly below the canonical scaffold root.
fn inside_scaffold_root(dir: &Path, canonical_root: &Path) -> bool {
    dir != canonical_root && dir.starts_with(canonical_root)
}

fn outside_scaffold_root() -> ToolError {
    ToolError::new(
        "path_refused",
        "output_dir must be a directory inside allow_scaffold_root",
    )
}

/// The smallest success receipt of a written OpenAPI pack.
fn compact_generation_receipt(provider: &str, output_dir: &str, files: usize) -> Value {
    json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_generate_from_openapi",
        "status": "generated",
        "compact": true,
        "provider": provider,
        "output_dir": output_dir,
        "files_written": files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt_of_size(dir: &Path, size: usize) -> PathBuf {
        let head = r#"{"schema":"archway.sync-receipt/1","status":"ok","pad":""#;
        let tail = r#""}"#;
        let pad = "a".repeat(size - head.len() - tail.len());
        let path = dir.join(format!("summary-{size}.json"));
        std::fs::write(&path, format!("{head}{pad}{tail}")).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), size as u64);
        path
    }

    #[test]
    fn receipt_reads_are_capped_at_exactly_256_kib() {
        assert_eq!(MAX_RECEIPT_BYTES, 262_144);
        let tmp = tempfile::tempdir().unwrap();
        let at_cap = receipt_of_size(tmp.path(), 262_144);
        let meta = receipt_metadata("run-a", &at_cap);
        assert_eq!(meta["readable"], true, "{meta}");
        assert_eq!(meta["status"], "ok");
        let over = receipt_of_size(tmp.path(), 262_145);
        assert_eq!(
            receipt_metadata("run-b", &over),
            json!({"run": "run-b", "readable": false})
        );
    }

    fn run_with_summary(dir: &Path, name: &str) {
        let run = dir.join(name);
        std::fs::create_dir(&run).unwrap();
        std::fs::write(run.join("summary.json"), "{}").unwrap();
    }

    #[test]
    fn receipt_scan_reports_overflow_past_the_entry_limit() {
        let tmp = tempfile::tempdir().unwrap();
        // Canonical root: the scan refuses symlinked components (macOS /var -> /private/var).
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let dir = root.join("receipts");
        std::fs::create_dir(&dir).unwrap();
        for name in ["r1", "r2", "r3"] {
            run_with_summary(&dir, name);
        }
        let exact = newest_receipt(&dir, 3).unwrap();
        assert!(!exact.truncated);
        assert!(exact.newest.is_some());

        run_with_summary(&dir, "r4");
        let over = newest_receipt(&dir, 3).unwrap();
        assert!(over.truncated);
        assert!(over.newest.is_some());
        assert!(!newest_receipt(&dir, 4).unwrap().truncated);

        let missing = newest_receipt(&root.join("absent"), 3).unwrap();
        assert!(!missing.truncated && missing.newest.is_none());
    }

    /// This process's replay staging directories still on disk.
    fn staging_dirs() -> Vec<PathBuf> {
        let prefix = format!("archway-mcp-openapi-{}-", std::process::id());
        std::fs::read_dir(std::fs::canonicalize(std::env::temp_dir()).unwrap())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
            .map(|e| e.path())
            .collect()
    }

    // One test owns every staging directory of this test binary, so the counts are exact.
    #[test]
    fn replay_staging_is_removed_after_passed_and_failed_verification() {
        let tmp = tempfile::tempdir().unwrap();
        let openapi = std::fs::canonicalize(tmp.path())
            .unwrap()
            .join("catalog.json");
        let document = json!({
            "openapi": "3.1.0", "info": {"title": "Catalog", "version": "1"},
            "servers": [{"url": "https://catalog.example.com"}],
            "paths": {"/parts": {"get": {"responses": {"200": {"description": "Parts",
                "content": {"application/json": {"schema": {"type": "array", "items": {
                    "type": "object", "properties": {"id": {"type": "integer"}}}}}}}}}}}
        });
        std::fs::write(&openapi, document.to_string()).unwrap();
        let mut pack =
            generate_openapi_pack_with_views(&openapi, None, CompatViewOptions::for_provider)
                .unwrap();

        assert!(replay_openapi_pack(&pack).is_ok_and(|report| report.passed));
        assert_eq!(staging_dirs(), Vec::<PathBuf>::new());

        // The replay's DuckDB lives inside the one staging directory, next to the staged
        // pack, so closing that directory removes both.
        let staged_replay = |pack: &GeneratedPack| {
            let staging = Staging::new().unwrap();
            let dir = staging.0.clone();
            let replayed = replay_staged_pack(pack, &dir);
            assert!(dir.join("pack/source.rest.json").is_file());
            assert!(dir.join("replay/offline.duckdb").is_file());
            staging.close().unwrap();
            assert!(!dir.exists());
            assert_eq!(staging_dirs(), Vec::<PathBuf>::new());
            replayed
        };
        assert!(staged_replay(&pack).is_ok_and(|report| report.passed));

        // No input the generator accepts fails its own replay, so break the pack here:
        // with empty fixture pages the replay creates its database and loads nothing.
        for page in pack.fixtures.values_mut() {
            *page = json!([]);
        }
        let Err(failure) = replay_openapi_pack(&pack) else {
            panic!("a pack with empty fixtures passed verification");
        };
        assert_eq!(failure.code, "verification_failed");
        assert_eq!(staging_dirs(), Vec::<PathBuf>::new());
        assert!(staged_replay(&pack).is_err_and(|e| e.code == "verification_failed"));

        // Without fixtures the replay fails before it creates a database.
        pack.fixtures.clear();
        let Err(failure) = replay_openapi_pack(&pack) else {
            panic!("a pack without fixtures passed verification");
        };
        assert_eq!(failure.code, "verification_failed");
        assert_eq!(staging_dirs(), Vec::<PathBuf>::new());

        // A staging directory that cannot be removed is reported, not swallowed.
        let staging = Staging::new().unwrap();
        let dir = staging.0.clone();
        assert!(dir.is_dir());
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(staging.close().is_err());
        let staging = Staging::new().unwrap();
        let dir = staging.0.clone();
        staging.close().unwrap();
        assert!(!dir.exists());
        assert_eq!(staging_dirs(), Vec::<PathBuf>::new());
    }
}
