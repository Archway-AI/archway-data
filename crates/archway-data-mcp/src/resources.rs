//! Read-only MCP resources (`resources/list`, `resources/read`).
//!
//! * `archway://schema/<target>` — [`query::describe_schema`] of `store_snapshot`, a
//!   connector, or `raw:<connector>` (same pinned, read-only DuckDB chain as the tools);
//! * `archway://erd-audit/<connector>` — the `erd-audit.json` beside the connector's spec
//!   file (symlink-refusing, bounded read), else a summary generated from the built-in
//!   ERD blueprint of its provider;
//! * `archway://freshness` — the read-only `archway.sync-health/1` healthcheck snapshot.
//!
//! Every payload is scrubbed and sized so the whole JSON-RPC frame fits the caller's budget.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use archway_data_core::{
    read_regular_file_bounded, refuse_symlink_components, scrub_json, scrub_str,
};
use archway_data_manifest::{StoreManifest, load_manifest};
use archway_data_ops::{HealthOptions, healthcheck};
use archway_data_rest::{generate_erd_pack, list_erd_packs};
use serde_json::{Value, json};

use crate::protocol::{INTERNAL_ERROR, INVALID_PARAMS};
use crate::tools::{ToolError, secret_set, serialized_len};
use crate::{AGENT_SURFACE_CONTRACT, McpServerConfig, query};

/// MCP "resource not found" error code.
pub const RESOURCE_NOT_FOUND: i64 = -32002;
/// URI scheme prefix of every resource.
pub const URI_PREFIX: &str = "archway://";
const SCHEMA_PREFIX: &str = "archway://schema/";
const ERD_PREFIX: &str = "archway://erd-audit/";
const FRESHNESS_URI: &str = "archway://freshness";
/// Longest accepted resource URI.
const MAX_URI_BYTES: usize = 512;
/// Largest `erd-audit.json` read (256 KiB, matching manifest reads).
const MAX_ERD_AUDIT_BYTES: usize = 256 * 1024;
const JSON_MIME: &str = "application/json";

type RpcResult = Result<Value, (i64, String)>;

fn resource(uri: String, name: String, description: String) -> Value {
    json!({"uri": uri, "name": name, "description": description, "mimeType": JSON_MIME})
}

/// Where `resources/read` takes a connector's ERD audit from. `resources/list` and
/// `resources/read` both decide through [`erd_audit_source`], so they always agree.
enum ErdSource {
    /// A regular `erd-audit.json` (at most 256 KiB, no symlinks) beside the spec file.
    File(PathBuf),
    /// No `erd-audit.json` on disk; the provider's built-in ERD blueprint.
    Blueprint,
    /// An `erd-audit.json` exists but is not a safe regular file (a directory, a symlink,
    /// oversized): refused, never masked by the blueprint.
    Refused(ToolError),
    /// Neither a file nor a built-in blueprint.
    Missing,
}

fn erd_audit_source(connector: &archway_data_manifest::ConnectorSpec) -> ErdSource {
    let path = connector
        .spec_path
        .as_deref()
        .and_then(Path::parent)
        .map(|dir| dir.join("erd-audit.json"));
    if let Some(path) = path
        && let Ok(meta) = std::fs::symlink_metadata(&path)
    {
        if meta.file_type().is_symlink() || refuse_symlink_components(&path).is_err() {
            return ErdSource::Refused(ToolError::new(
                "symlink_refused",
                "erd-audit.json must not be or traverse a symlink",
            ));
        }
        if !meta.is_file() || meta.len() > MAX_ERD_AUDIT_BYTES as u64 {
            return ErdSource::Refused(erd_unreadable());
        }
        return ErdSource::File(path);
    }
    if list_erd_packs().contains(&connector.provider.as_str()) {
        ErdSource::Blueprint
    } else {
        ErdSource::Missing
    }
}

fn erd_unreadable() -> ToolError {
    ToolError::new(
        "erd_audit_unreadable",
        "erd-audit.json must be a regular file of at most 256 KiB",
    )
}

/// `resources/list`: every resource of the pinned manifest. An invalid manifest still
/// lists `archway://freshness`, whose healthcheck reports the failure.
pub(crate) fn list(config: &McpServerConfig) -> RpcResult {
    let mut out = Vec::new();
    if let Ok(m) = load_manifest(&config.manifest_path) {
        out.push(resource(
            format!("{SCHEMA_PREFIX}{}", query::STORE_SNAPSHOT_TARGET),
            "schema: store_snapshot".into(),
            "Schemas, tables and views of the store-wide snapshot DuckDB.".into(),
        ));
        for c in &m.connectors {
            out.push(resource(
                format!("{SCHEMA_PREFIX}{}", c.name),
                format!("schema: {}", c.name),
                format!(
                    "Schemas, tables, views (including {}{} compatibility views), columns and row counts of connector {}.",
                    c.name,
                    query::COMPAT_SCHEMA_SUFFIX,
                    c.name
                ),
            ));
        }
        for c in m.connectors.iter().filter(|c| {
            matches!(
                erd_audit_source(c),
                ErdSource::File(_) | ErdSource::Blueprint
            )
        }) {
            out.push(resource(
                format!("{ERD_PREFIX}{}", c.name),
                format!("erd-audit: {}", c.name),
                format!(
                    "ERD audit (grain, keys, PII columns, compatibility views) of connector {}.",
                    c.name
                ),
            ));
        }
    }
    out.push(resource(
        FRESHNESS_URI.into(),
        "freshness".into(),
        "Read-only healthcheck snapshot (archway.sync-health/1): last successful sync, lag and failures per connector.".into(),
    ));
    Ok(json!({"resources": out}))
}

/// `resources/templates/list`.
pub(crate) fn templates() -> Value {
    json!({"resourceTemplates": [
        {"uriTemplate": format!("{SCHEMA_PREFIX}{{target}}"), "name": "schema", "description": "Catalog of \"store_snapshot\", a connector, or \"raw:<connector>\".", "mimeType": JSON_MIME},
        {"uriTemplate": format!("{ERD_PREFIX}{{connector}}"), "name": "erd-audit", "description": "ERD audit of one connector.", "mimeType": JSON_MIME},
    ]})
}

/// Sizes a resource payload against one JSON-RPC frame budget.
struct ResourceFrame<'a> {
    id: &'a Value,
    uri: &'a str,
    secrets: &'a [String],
    max: usize,
}

impl ResourceFrame<'_> {
    fn wrap(&self, mut payload: Value) -> Value {
        scrub_json(&mut payload, self.secrets);
        let text = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".into());
        json!({"contents": [{"uri": self.uri, "mimeType": JSON_MIME, "text": text}]})
    }

    fn fits(&self, payload: &Value) -> bool {
        let result = self.wrap(payload.clone());
        serialized_len(&json!({"jsonrpc": "2.0", "id": self.id, "result": result})) <= self.max
    }
}

fn tool_error(e: ToolError, secrets: &[String]) -> (i64, String) {
    let code = match e.code {
        "unknown_target" | "unknown_connector" => RESOURCE_NOT_FOUND,
        _ => INTERNAL_ERROR,
    };
    (
        code,
        scrub_str(&format!("{}: {}", e.code, e.message), secrets),
    )
}

/// `resources/read` for `params.uri`, sized to `max_frame_bytes` for request `id`.
pub(crate) fn read(
    config: &McpServerConfig,
    params: &Value,
    id: &Value,
    max_frame_bytes: usize,
) -> RpcResult {
    let uri = params
        .as_object()
        .and_then(|o| o.get("uri"))
        .and_then(Value::as_str)
        .filter(|u| !u.is_empty() && u.len() <= MAX_URI_BYTES)
        .ok_or_else(|| {
            (
                INVALID_PARAMS,
                format!("resources/read requires a string uri of at most {MAX_URI_BYTES} bytes"),
            )
        })?;
    let not_found = || (RESOURCE_NOT_FOUND, "resource not found".to_string());
    if !uri.starts_with(URI_PREFIX) {
        return Err(not_found());
    }
    let manifest = load_manifest(&config.manifest_path);
    let env: HashMap<String, String> = std::env::vars().collect();
    let secrets = secret_set(config, manifest.as_ref().ok(), &env);
    let frame = ResourceFrame {
        id,
        uri,
        secrets: &secrets,
        max: max_frame_bytes,
    };
    let pinned = || {
        manifest.as_ref().map_err(|e| {
            (
                INTERNAL_ERROR,
                scrub_str(
                    &format!("manifest_invalid: pinned manifest failed validation: {e}"),
                    &secrets,
                ),
            )
        })
    };
    let payload = if uri == FRESHNESS_URI {
        let (_code, report) = healthcheck(&config.manifest_path, &HealthOptions::default());
        report.to_value()
    } else if let Some(target) = uri.strip_prefix(SCHEMA_PREFIX) {
        let m = pinned()?;
        query::describe_schema(m, target, "resource:schema", &secrets, &|p| frame.fits(p))
            .map_err(|e| tool_error(e, &secrets))?
    } else if let Some(name) = uri.strip_prefix(ERD_PREFIX) {
        erd_audit(pinned()?, name, &frame).map_err(|e| tool_error(e, &secrets))?
    } else {
        return Err(not_found());
    };
    if !frame.fits(&payload) {
        return Err((
            INTERNAL_ERROR,
            format!("resource exceeds max_response_bytes ({max_frame_bytes})"),
        ));
    }
    Ok(frame.wrap(payload))
}

/// `erd-audit.json` beside the connector's spec file, else the built-in blueprint audit.
fn erd_audit(
    manifest: &StoreManifest,
    name: &str,
    frame: &ResourceFrame<'_>,
) -> Result<Value, ToolError> {
    let connector = manifest.connector(name).ok_or_else(|| {
        ToolError::new(
            "unknown_connector",
            "connector is not declared in the pinned manifest",
        )
    })?;
    match erd_audit_source(connector) {
        ErdSource::File(path) => {
            let bytes = read_regular_file_bounded(&path, MAX_ERD_AUDIT_BYTES)
                .map_err(|_| erd_unreadable())?;
            let audit: Value = serde_json::from_slice(&bytes).map_err(|_| {
                ToolError::new("erd_audit_unreadable", "erd-audit.json is not valid JSON")
            })?;
            return Ok(json!({
                "contract": AGENT_SURFACE_CONTRACT,
                "connector": name,
                "source": "file",
                "audit": audit,
            }));
        }
        ErdSource::Refused(e) => return Err(e),
        ErdSource::Missing => {
            return Err(ToolError::new(
                "erd_audit_missing",
                "no erd-audit.json beside the connector spec and no built-in ERD blueprint for its provider",
            ));
        }
        ErdSource::Blueprint => {}
    }
    let provider = connector.provider.as_str();
    let pack = generate_erd_pack(provider).map_err(|_| {
        ToolError::new(
            "erd_audit_missing",
            "built-in ERD blueprint failed to generate",
        )
    })?;
    let audit = serde_json::to_value(&pack.erd_audit)
        .map_err(|_| ToolError::new("erd_audit_missing", "cannot encode the ERD audit"))?;
    let full = json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "connector": name,
        "source": "generated_blueprint",
        "provider": provider,
        "audit": audit,
    });
    if frame.fits(&full) {
        return Ok(full);
    }
    // Compact summary: one line per entity instead of the full contract.
    let entities: Vec<Value> = pack
        .erd_audit
        .entities
        .iter()
        .map(|e| json!({"table": e.table_name, "primary_key": e.primary_key, "compat_view": e.compat_view, "pii_columns": e.pii_columns.len()}))
        .collect();
    Ok(json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "connector": name,
        "source": "generated_blueprint_summary",
        "provider": provider,
        "fivetran_erd_baseline": pack.erd_audit.fivetran_erd_baseline,
        "improvement_count": pack.erd_audit.improvements.len(),
        "entity_count": entities.len(),
        "entities": entities,
    }))
}
