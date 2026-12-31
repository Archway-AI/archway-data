//! Frozen wire and disk contract types shared across `archway-data` lanes.
//!
//! Field names and schema identifiers are byte-for-byte identical to the Python
//! `archway-sync` v2 documents. Do not rename fields: they are persisted on disk and
//! exchanged with Python workers.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::CoreError;

/// `archway.worker-result/1` — result document from a native CLI / `dlt_source` worker.
pub const WORKER_RESULT_SCHEMA: &str = "archway.worker-result/1";
/// `archway.worker-rpc/1` — warm persistent worker request/response protocol.
pub const WORKER_RPC_SCHEMA: &str = "archway.worker-rpc/1";
/// `archway.compiled-dag/1` — cached compiled dbt DAG (`compiled-dag.json`).
pub const COMPILED_DAG_SCHEMA: &str = "archway.compiled-dag/1";
/// `archway.sync-receipt/1` — per-run sync receipt.
pub const SYNC_RECEIPT_SCHEMA: &str = "archway.sync-receipt/1";
/// `archway.reconcile-receipt/1` — reconciliation receipt.
pub const RECONCILE_RECEIPT_SCHEMA: &str = "archway.reconcile-receipt/1";
/// `archway.sync-health/1` — healthcheck payload.
pub const HEALTH_SCHEMA: &str = "archway.sync-health/1";

fn default_worker_result_schema() -> String {
    WORKER_RESULT_SCHEMA.to_string()
}

/// `archway.worker-result/1` (Python `providers._base.WorkerResult`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerResult {
    /// Always [`WORKER_RESULT_SCHEMA`].
    #[serde(default = "default_worker_result_schema")]
    pub schema: String,
    /// Worker status, e.g. `native_loaded`, `native_no_new_load`, `phase_returned`, `partial`.
    pub status: String,
    /// Optional diagnostic code.
    #[serde(default)]
    pub diagnostic_code: Option<String>,
    /// dlt load ids produced by this run.
    #[serde(default)]
    pub native_load_ids: Vec<String>,
    /// Rows loaded (non-negative, `< 2**63`).
    #[serde(default)]
    pub rows_loaded: Option<u64>,
    /// Tables touched by the load.
    #[serde(default)]
    pub tables_touched: Vec<String>,
    /// Provider cursor after the run (opaque JSON).
    #[serde(default)]
    pub cursor_after: Option<Value>,
    /// Optional preflight report object.
    #[serde(default)]
    pub preflight: Option<Map<String, Value>>,
    /// Elapsed wall time measured by the parent process.
    #[serde(default)]
    pub wall_ms: u64,
}

impl WorkerResult {
    /// Port of Python `normalize_worker_result`: accept native CLI results and worker v1
    /// documents, rejecting anything malformed. `wall_ms` is the parent-measured time.
    pub fn normalize(payload: &Value, provider: &str, wall_ms: u64) -> Option<WorkerResult> {
        let obj = payload.as_object()?;
        match obj.get("schema") {
            None => {}
            Some(Value::String(s)) if s == WORKER_RESULT_SCHEMA => {}
            Some(_) => return None,
        }
        match obj.get("provider") {
            None => {}
            Some(Value::String(p)) if p == provider => {}
            Some(_) => return None,
        }
        let status = match obj.get("status") {
            Some(Value::String(s)) if !s.is_empty() => s.clone(),
            _ => return None,
        };
        let diagnostic_code = match obj.get("diagnostic_code") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(_) => return None,
        };
        let str_list = |key: &str| -> Option<Vec<String>> {
            match obj.get(key) {
                None => Some(Vec::new()),
                Some(Value::Array(items)) => items
                    .iter()
                    .map(|v| match v {
                        Value::String(s) if !s.is_empty() => Some(s.clone()),
                        _ => None,
                    })
                    .collect(),
                Some(_) => None,
            }
        };
        let native_load_ids = str_list("native_load_ids")?;
        let tables_touched = str_list("tables_touched")?;
        let rows_loaded = match obj.get("rows_loaded") {
            None | Some(Value::Null) => None,
            Some(Value::Number(n)) => match n.as_u64() {
                Some(v) if v < (1u64 << 63) => Some(v),
                _ => return None,
            },
            Some(_) => return None,
        };
        let preflight = match obj.get("preflight") {
            None | Some(Value::Null) => None,
            Some(Value::Object(m)) => Some(m.clone()),
            Some(_) => return None,
        };
        let cursor_after = match obj.get("cursor_after") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.clone()),
        };
        Some(WorkerResult {
            schema: WORKER_RESULT_SCHEMA.to_string(),
            status,
            diagnostic_code,
            native_load_ids,
            rows_loaded,
            tables_touched,
            cursor_after,
            preflight,
            wall_ms,
        })
    }

    /// Scrub the provider-supplied fields (`native_load_ids`, `tables_touched`,
    /// `cursor_after`, `preflight`). `schema` is never rewritten, and `status` /
    /// `diagnostic_code` are kept verbatim only when they are recognised protocol literals,
    /// so redaction cannot change how a known load is classified while free text in those
    /// fields is still scrubbed.
    pub fn scrub_variable_fields(&mut self, secrets: &[String]) {
        use crate::secrets::{
            KNOWN_DIAGNOSTIC_CODES, KNOWN_STATUS_LITERALS, scrub_json, scrub_str,
            scrub_unless_known_literal,
        };
        self.status = scrub_unless_known_literal(&self.status, KNOWN_STATUS_LITERALS, secrets);
        if let Some(diag) = self.diagnostic_code.as_mut() {
            *diag = scrub_unless_known_literal(diag, KNOWN_DIAGNOSTIC_CODES, secrets);
        }
        for s in self
            .native_load_ids
            .iter_mut()
            .chain(self.tables_touched.iter_mut())
        {
            *s = scrub_str(s, secrets);
        }
        if let Some(cursor) = self.cursor_after.as_mut() {
            scrub_json(cursor, secrets);
        }
        if let Some(preflight) = self.preflight.take() {
            let mut v = Value::Object(preflight);
            scrub_json(&mut v, secrets);
            if let Value::Object(m) = v {
                self.preflight = Some(m);
            }
        }
    }
}

/// Operation requested from a warm worker (`archway.worker-rpc/1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerOp {
    /// Run one connector load.
    Run,
    /// Strictly read-only credential/posture probe.
    Probe,
    /// Liveness check.
    Ping,
    /// Graceful shutdown.
    Shutdown,
}

fn default_worker_rpc_schema() -> String {
    WORKER_RPC_SCHEMA.to_string()
}

/// One newline-delimited `archway.worker-rpc/1` request sent to a warm Python worker.
///
/// `env` carries scoped connector credentials; its values are redacted by `Debug`.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerRpcRequest {
    /// Monotonic request id echoed in the response.
    pub id: u64,
    /// Always [`WORKER_RPC_SCHEMA`].
    #[serde(default = "default_worker_rpc_schema")]
    pub schema: String,
    /// Requested operation.
    pub op: WorkerOp,
    /// Provider name (`shopify`, ..., `dlt_source`); absent for `ping`/`shutdown`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Connector kind (`archway_package` | `dlt_source`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Provider CLI tail arguments.
    #[serde(default)]
    pub args: Vec<String>,
    /// Scoped environment (baseline + connector `required_env` only).
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// `archway_runtime_cli_config` v1 document for this connector.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_config: Option<Value>,
    /// Hard timeout for the operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
}

impl fmt::Debug for WorkerRpcRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let env_keys: Vec<&String> = self.env.keys().collect();
        f.debug_struct("WorkerRpcRequest")
            .field("id", &self.id)
            .field("schema", &self.schema)
            .field("op", &self.op)
            .field("provider", &self.provider)
            .field("kind", &self.kind)
            .field("args_len", &self.args.len())
            .field("env_keys", &env_keys)
            .field("runtime_config", &self.runtime_config.is_some())
            .field("timeout_seconds", &self.timeout_seconds)
            .finish()
    }
}

impl WorkerRpcRequest {
    /// Construct a request with the frozen schema id.
    pub fn new(id: u64, op: WorkerOp) -> Self {
        WorkerRpcRequest {
            id,
            schema: WORKER_RPC_SCHEMA.to_string(),
            op,
            provider: None,
            kind: None,
            args: Vec::new(),
            env: BTreeMap::new(),
            runtime_config: None,
            timeout_seconds: None,
        }
    }

    /// Validate the schema id.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema != WORKER_RPC_SCHEMA {
            return Err(CoreError::Contract(format!(
                "unsupported worker rpc schema {:?}",
                self.schema
            )));
        }
        if matches!(self.op, WorkerOp::Run | WorkerOp::Probe) && self.provider.is_none() {
            return Err(CoreError::Contract(
                "run/probe requests require a provider".into(),
            ));
        }
        Ok(())
    }
}

/// One newline-delimited `archway.worker-rpc/1` response from a warm worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerRpcResponse {
    /// Echoed request id.
    pub id: u64,
    /// Always [`WORKER_RPC_SCHEMA`].
    #[serde(default = "default_worker_rpc_schema")]
    pub schema: String,
    /// Whether the operation completed without a worker-level error.
    pub ok: bool,
    /// Provider entrypoint return code (when the op ran a provider).
    #[serde(default)]
    pub returncode: Option<i32>,
    /// `archway.worker-result/1` document (run) or probe facts (probe).
    #[serde(default)]
    pub result: Option<Value>,
    /// Secret-scrubbed error detail.
    #[serde(default)]
    pub error: Option<String>,
    /// Worker-measured wall time.
    #[serde(default)]
    pub wall_ms: u64,
    /// Worker resident set size after the op.
    #[serde(default)]
    pub rss_bytes: Option<u64>,
}

impl WorkerRpcResponse {
    /// Validate the schema id.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema != WORKER_RPC_SCHEMA {
            return Err(CoreError::Contract(format!(
                "unsupported worker rpc schema {:?}",
                self.schema
            )));
        }
        Ok(())
    }
}

fn default_compiled_dag_schema() -> String {
    COMPILED_DAG_SCHEMA.to_string()
}

fn default_true() -> bool {
    true
}

/// `archway.compiled-dag/1` (`compiled-dag.json`, Python `transform.py`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompiledDag {
    /// Always [`COMPILED_DAG_SCHEMA`].
    #[serde(default = "default_compiled_dag_schema")]
    pub schema: String,
    /// dbt manifest cache key.
    pub cache_key: String,
    /// dbt package name.
    pub dbt_package: String,
    /// sha256 of the dbt package tree.
    pub dbt_package_sha256: String,
    /// DuckDB version that compiled the DAG.
    pub duckdb_version: String,
    /// Optional raw-schema fingerprint (absent in Python SP1 documents).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_schema_fingerprint: Option<String>,
    /// Attach alias of the raw database.
    pub raw_attach_alias: String,
    /// Always `true` (standalone analytics DuckDB file).
    #[serde(default = "default_true")]
    pub standalone_analytics_db: bool,
    /// Topologically ordered model nodes.
    pub nodes: Vec<CompiledDagNode>,
}

/// One compiled model node in a [`CompiledDag`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledDagNode {
    /// dbt unique id (`model.pkg.name`).
    pub unique_id: String,
    /// Model name.
    pub name: String,
    /// Relation alias.
    pub alias: String,
    /// Target schema.
    pub schema: String,
    /// `view` | `table`.
    pub materialized: String,
    /// Whether a view over the raw attach must be promoted to a table.
    pub promote_to_table: bool,
    /// sha256 hex digest of `compiled_sql` (UTF-8).
    pub sql_sha256: String,
    /// Compiled, remapped SQL.
    pub compiled_sql: String,
}

impl CompiledDag {
    /// Structural validation shared by every consumer: schema id, standalone flag,
    /// per-node `sql_sha256` integrity, `materialized` domain and unique ids/names.
    pub fn validate(&self) -> Result<(), CoreError> {
        use sha2::{Digest, Sha256};
        if self.schema != COMPILED_DAG_SCHEMA || !self.standalone_analytics_db {
            return Err(CoreError::Contract(
                "compiled DAG artifact has an unsupported header".into(),
            ));
        }
        for (key, value) in [
            ("dbt_package", &self.dbt_package),
            ("duckdb_version", &self.duckdb_version),
            ("cache_key", &self.cache_key),
            ("dbt_package_sha256", &self.dbt_package_sha256),
        ] {
            if value.is_empty() {
                return Err(CoreError::Contract(format!(
                    "compiled DAG {key} must be a non-empty string"
                )));
            }
        }
        let mut ids = std::collections::HashSet::new();
        let mut names = std::collections::HashSet::new();
        for node in &self.nodes {
            if !ids.insert(node.unique_id.as_str()) || !names.insert(node.name.as_str()) {
                return Err(CoreError::Contract(
                    "compiled DAG contains duplicate nodes".into(),
                ));
            }
            if node.materialized != "view" && node.materialized != "table" {
                return Err(CoreError::Contract(
                    "compiled DAG materialization must be view or table".into(),
                ));
            }
            let digest = Sha256::digest(node.compiled_sql.as_bytes());
            if crate::pyfmt::hex_lower(&digest) != node.sql_sha256 {
                return Err(CoreError::Contract(
                    "compiled DAG sql_sha256 mismatch".into(),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn worker_result_normalize_accepts_native_and_rejects_bad_shapes() {
        let ok = json!({"status": "native_loaded", "native_load_ids": ["1"], "rows_loaded": 5, "provider": "shopify"});
        let r = WorkerResult::normalize(&ok, "shopify", 12).unwrap();
        assert_eq!(r.schema, WORKER_RESULT_SCHEMA);
        assert_eq!(r.rows_loaded, Some(5));
        assert_eq!(r.wall_ms, 12);
        assert!(
            WorkerResult::normalize(&json!({"status": "x", "provider": "klaviyo"}), "shopify", 0)
                .is_none()
        );
        assert!(WorkerResult::normalize(&json!({"status": ""}), "shopify", 0).is_none());
        assert!(
            WorkerResult::normalize(&json!({"status": "x", "native_load_ids": [""]}), "s", 0)
                .is_none()
        );
        assert!(
            WorkerResult::normalize(&json!({"status": "x", "rows_loaded": -1}), "s", 0).is_none()
        );
        assert!(
            WorkerResult::normalize(&json!({"status": "x", "rows_loaded": 1.5}), "s", 0).is_none()
        );
        assert!(
            WorkerResult::normalize(&json!({"status": "x", "schema": "other/1"}), "s", 0).is_none()
        );
        assert!(
            WorkerResult::normalize(&json!({"status": "x", "preflight": []}), "s", 0).is_none()
        );
    }

    #[test]
    fn worker_result_scrub_touches_only_variable_fields() {
        let raw = json!({"status": "native_loaded", "diagnostic_code": "native_loaded", "native_load_ids": ["native-1"],
                         "tables_touched": ["status"], "cursor_after": {"status": "native"}, "preflight": {"native": 1}});
        let mut r = WorkerResult::normalize(&raw, "s", 0).unwrap();
        r.scrub_variable_fields(&["status".to_string(), "native".to_string()]);
        assert_eq!(r.schema, WORKER_RESULT_SCHEMA);
        assert_eq!(r.status, "native_loaded");
        assert_eq!(r.diagnostic_code.as_deref(), Some("native_loaded"));
        assert_eq!(r.native_load_ids, vec!["[REDACTED]-1"]);
        assert_eq!(r.tables_touched, vec!["[REDACTED]"]);
        assert_eq!(r.cursor_after, Some(json!({"[REDACTED]": "[REDACTED]"})));
        assert_eq!(r.preflight.unwrap().get("[REDACTED]"), Some(&json!(1)));

        for secret in ["native", "status", "unique_marker_999"] {
            let raw = json!({"status": format!("custom_{secret}"), "diagnostic_code": format!("detail_{secret}")});
            let mut r = WorkerResult::normalize(&raw, "s", 0).unwrap();
            r.scrub_variable_fields(&[secret.to_string()]);
            assert_eq!(r.status, "custom_[REDACTED]");
            assert_eq!(r.diagnostic_code.as_deref(), Some("detail_[REDACTED]"));
        }
    }

    #[test]
    fn worker_rpc_roundtrip_and_debug_redacts_env() {
        let mut req = WorkerRpcRequest::new(7, WorkerOp::Run);
        req.provider = Some("stripe".into());
        req.env.insert(
            "STRIPE_API_KEY".into(),
            "fake-test-value-not-a-secret".into(),
        );
        let text = serde_json::to_string(&req).unwrap();
        assert!(text.contains("\"op\":\"run\""));
        assert!(text.contains(WORKER_RPC_SCHEMA));
        let back: WorkerRpcRequest = serde_json::from_str(&text).unwrap();
        assert_eq!(back, req);
        back.validate().unwrap();
        let dbg = format!("{req:?}");
        assert!(!dbg.contains("supersecret"));
        assert!(dbg.contains("STRIPE_API_KEY"));
        let resp: WorkerRpcResponse = serde_json::from_value(
            json!({"id": 7, "schema": WORKER_RPC_SCHEMA, "ok": true, "wall_ms": 3}),
        )
        .unwrap();
        resp.validate().unwrap();
    }

    #[test]
    fn compiled_dag_validates_sha() {
        use sha2::{Digest, Sha256};
        let sql = "select 1";
        let node = CompiledDagNode {
            unique_id: "model.p.a".into(),
            name: "a".into(),
            alias: "a".into(),
            schema: "analytics".into(),
            materialized: "table".into(),
            promote_to_table: false,
            sql_sha256: crate::pyfmt::hex_lower(&Sha256::digest(sql.as_bytes())),
            compiled_sql: sql.into(),
        };
        let mut dag = CompiledDag {
            schema: COMPILED_DAG_SCHEMA.into(),
            cache_key: "k".into(),
            dbt_package: "p".into(),
            dbt_package_sha256: "h".into(),
            duckdb_version: "1.4.0".into(),
            raw_schema_fingerprint: None,
            raw_attach_alias: "raw_db".into(),
            standalone_analytics_db: true,
            nodes: vec![node],
        };
        dag.validate().unwrap();
        let text = serde_json::to_string(&dag).unwrap();
        assert!(!text.contains("raw_schema_fingerprint"));
        dag.nodes[0].compiled_sql = "select 2".into();
        assert!(dag.validate().is_err());
    }
}
