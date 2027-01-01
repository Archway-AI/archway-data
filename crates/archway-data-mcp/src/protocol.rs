//! JSON-RPC 2.0 / MCP `2024-11-05` dispatcher shared by every transport.

use std::panic::{AssertUnwindSafe, catch_unwind};

use serde_json::{Map, Value, json};

use crate::{
    AGENT_SURFACE_CONTRACT, MAX_REQUEST_BYTES, MIN_RESPONSE_BYTES, McpError, McpServerConfig,
    PROTOCOL_VERSION, SERVER_NAME, SERVER_VERSION,
};
use crate::{resources, tools};

/// JSON-RPC parse error.
pub const PARSE_ERROR: i64 = -32700;
/// JSON-RPC invalid request.
pub const INVALID_REQUEST: i64 = -32600;
/// JSON-RPC method not found.
pub const METHOD_NOT_FOUND: i64 = -32601;
/// JSON-RPC invalid params.
pub const INVALID_PARAMS: i64 = -32602;
/// JSON-RPC internal error.
pub const INTERNAL_ERROR: i64 = -32603;

/// Most messages accepted in one JSON-RPC batch.
const MAX_BATCH: usize = 64;

/// Per-request dispatch context.
struct Call<'a> {
    /// The caller's request `id`.
    id: &'a Value,
    /// Most bytes the serialized response may take on the wire.
    budget: usize,
    /// Whether the request arrived inside a batch.
    in_batch: bool,
}

/// A configured MCP server. Stateless between requests; safe to share across threads.
#[derive(Debug, Clone)]
pub struct McpServer {
    config: McpServerConfig,
}

fn error_response(id: Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn result_response(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// Message of the compact `-32603` error sent when a response cannot fit `max_response_bytes`.
const RESPONSE_TOO_LARGE: &str = "response exceeds max_response_bytes";

/// Wire bytes of the last-resort oversize error, sent when even the compact error carrying
/// the caller's `id` would not fit (or for an oversized batch, which has no single `id`).
const OVERSIZE_NULL_FRAME: &str = r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"response exceeds max_response_bytes"}}"#;

// The config floor (`MIN_RESPONSE_BYTES`) guarantees the last-resort frame always fits, so
// every reply the server emits is within `max_response_bytes`.
const _: () = assert!(OVERSIZE_NULL_FRAME.len() <= MIN_RESPONSE_BYTES);

fn non_empty_str(obj: &Map<String, Value>, key: &str) -> bool {
    obj.get(key)
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
}

/// Required MCP `2024-11-05` `InitializeRequest` params.
fn validate_initialize(params: &Value) -> Result<(), (i64, String)> {
    let invalid = |msg: &str| Err((INVALID_PARAMS, msg.to_string()));
    let Some(obj) = params.as_object() else {
        return invalid("initialize params must be an object");
    };
    if !non_empty_str(obj, "protocolVersion") {
        return invalid("initialize requires a non-empty string protocolVersion");
    }
    if !obj.get("capabilities").is_some_and(Value::is_object) {
        return invalid("initialize requires a capabilities object");
    }
    let client_ok = obj
        .get("clientInfo")
        .and_then(Value::as_object)
        .is_some_and(|c| non_empty_str(c, "name") && non_empty_str(c, "version"));
    if !client_ok {
        return invalid("initialize requires clientInfo with non-empty string name and version");
    }
    Ok(())
}

impl McpServer {
    /// Validate `config` and build a server.
    pub fn new(config: McpServerConfig) -> Result<Self, McpError> {
        config.validate()?;
        Ok(McpServer { config })
    }

    /// The pinned configuration.
    pub fn config(&self) -> &McpServerConfig {
        &self.config
    }

    /// Handle one raw frame and return the exact reply bytes both transports send (the
    /// stdio line before its `\n`, or the HTTP body), or `None` when the frame held only
    /// notifications.
    ///
    /// Every reply, for every method, error and batch, is at most `max_response_bytes`:
    ///
    /// * a single response that does not fit becomes a compact `-32603` error with the
    ///   caller's `id`, or with `id: null` when even that would not fit;
    /// * a batch is accumulated as its exact serialized array (`[`, items, `,`, `]`); each
    ///   `tools/call` in it is budgeted to the bytes still free, and if the array cannot fit
    ///   the whole reply becomes one `id: null` `-32603` error;
    /// * mutating tools (`data_scaffold_source`) are refused inside batches, so a mutation
    ///   never runs when a later item could still turn the batch reply into that error. As a
    ///   single request, a mutating tool is refused before it runs when even the compact
    ///   error carrying the caller's `id` cannot fit, since no reply could then report it.
    pub fn handle_frame(&self, frame: &[u8]) -> Option<String> {
        if frame.len() > MAX_REQUEST_BYTES {
            return Some(Self::too_large().to_string());
        }
        match serde_json::from_slice::<Value>(frame) {
            Ok(value) => self.respond(value),
            Err(_) => Some(error_response(Value::Null, PARSE_ERROR, "parse error").to_string()),
        }
    }

    /// The response sent for a frame over [`MAX_REQUEST_BYTES`].
    pub fn too_large() -> Value {
        error_response(Value::Null, INVALID_REQUEST, "request frame exceeds 1 MiB")
    }

    /// Handle one parsed JSON-RPC message or batch. Returns exactly the reply
    /// [`handle_frame`](Self::handle_frame) would send, parsed back into a value.
    pub fn handle_value(&self, value: Value) -> Option<Value> {
        self.respond(value).map(|text| {
            serde_json::from_str(&text).expect("the server only emits serialized JSON values")
        })
    }

    /// Dispatch `value` and serialize the bounded reply.
    fn respond(&self, value: Value) -> Option<String> {
        match value {
            Value::Array(items) => self.respond_batch(items),
            other => {
                let budget = self.config.max_response_bytes;
                Some(self.fit(self.handle_message(other, budget, false)?))
            }
        }
    }

    /// Serialize a single response within `max_response_bytes`.
    fn fit(&self, response: Value) -> String {
        let max = self.config.max_response_bytes;
        let text = response.to_string();
        if text.len() <= max {
            return text;
        }
        let id = response.get("id").cloned().unwrap_or(Value::Null);
        let compact = error_response(id, INTERNAL_ERROR, RESPONSE_TOO_LARGE).to_string();
        if compact.len() <= max {
            compact
        } else {
            OVERSIZE_NULL_FRAME.to_string()
        }
    }

    fn respond_batch(&self, items: Vec<Value>) -> Option<String> {
        if items.is_empty() || items.len() > MAX_BATCH {
            return Some(error_response(Value::Null, INVALID_REQUEST, "invalid batch").to_string());
        }
        let max = self.config.max_response_bytes;
        // Exact bytes of the reply array so far, closing `]` included.
        let mut out = String::from("[");
        for item in items {
            let separator = usize::from(out.len() > 1);
            let free = max.saturating_sub(out.len() + separator + 1);
            let Some(response) = self.handle_message(item, free, true) else {
                continue;
            };
            let text = response.to_string();
            if text.len() > free {
                // The remaining items are not run: the reply is already undeliverable, and
                // every item that could still run is read-only (mutations are refused here).
                return Some(OVERSIZE_NULL_FRAME.to_string());
            }
            if separator == 1 {
                out.push(',');
            }
            out.push_str(&text);
        }
        if out.len() == 1 {
            return None; // notifications only: no reply at all
        }
        out.push(']');
        Some(out)
    }

    /// Handle one message. `budget` is the most bytes its serialized response may take on
    /// the wire; `tools/call` results are sized to it.
    fn handle_message(&self, message: Value, budget: usize, in_batch: bool) -> Option<Value> {
        let Value::Object(obj) = message else {
            return Some(error_response(
                Value::Null,
                INVALID_REQUEST,
                "invalid request",
            ));
        };
        let id = match obj.get("id") {
            None => None,
            Some(v @ (Value::String(_) | Value::Number(_) | Value::Null)) => Some(v.clone()),
            Some(_) => {
                return Some(error_response(
                    Value::Null,
                    INVALID_REQUEST,
                    "invalid request id",
                ));
            }
        };
        let valid_envelope = obj.get("jsonrpc").and_then(Value::as_str) == Some("2.0")
            && matches!(
                obj.get("params"),
                None | Some(Value::Object(_) | Value::Array(_))
            );
        let method = obj.get("method").and_then(Value::as_str);
        let (Some(method), true) = (method, valid_envelope) else {
            // JSON-RPC 2.0 §4-6: only a *valid* request without `id` is a notification, so an
            // invalid request object always gets `-32600` (with `id: null` when it has none).
            return Some(error_response(
                id.unwrap_or(Value::Null),
                INVALID_REQUEST,
                "invalid request",
            ));
        };
        // Valid notifications (no `id`) never receive a response, whatever the method.
        let id = id?;
        let params = obj.get("params").cloned().unwrap_or_else(|| json!({}));
        let call = Call {
            id: &id,
            budget,
            in_batch,
        };
        let outcome = catch_unwind(AssertUnwindSafe(|| self.dispatch(method, &params, &call)));
        Some(match outcome {
            Ok(Ok(result)) => result_response(id, result),
            Ok(Err((code, message))) => error_response(id, code, &message),
            Err(_) => error_response(id, INTERNAL_ERROR, "internal error"),
        })
    }

    fn dispatch(
        &self,
        method: &str,
        params: &Value,
        call: &Call<'_>,
    ) -> Result<Value, (i64, String)> {
        match method {
            "initialize" => {
                validate_initialize(params)?;
                Ok(Self::initialize_result())
            }
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({"tools": tools::descriptors(&self.config)})),
            "tools/call" => {
                let Some(obj) = params.as_object() else {
                    return Err((INVALID_PARAMS, "tools/call params must be an object".into()));
                };
                let Some(name) = obj.get("name").and_then(Value::as_str) else {
                    return Err((INVALID_PARAMS, "tools/call requires a string name".into()));
                };
                // MCP: `arguments` is an optional object; omitted means `{}`, `null` is invalid.
                let arguments = match obj.get("arguments") {
                    None => Value::Object(Map::new()),
                    Some(v @ Value::Object(_)) => v.clone(),
                    Some(_) => {
                        return Err((
                            INVALID_PARAMS,
                            "tools/call arguments must be an object".into(),
                        ));
                    }
                };
                if tools::is_mutating(name) {
                    if call.in_batch {
                        return Err((
                            INVALID_REQUEST,
                            format!(
                                "{name} writes files and must be sent as a single request, not in a batch"
                            ),
                        ));
                    }
                    let compact =
                        error_response(call.id.clone(), INTERNAL_ERROR, RESPONSE_TOO_LARGE);
                    if compact.to_string().len() > call.budget {
                        return Err((
                            INVALID_REQUEST,
                            "request id too large to report a result".into(),
                        ));
                    }
                }
                tools::call_tool(&self.config, name, &arguments, call.id, call.budget)
                    .ok_or_else(|| (INVALID_PARAMS, "unknown tool".to_string()))
            }
            "resources/list" => resources::list(&self.config),
            "resources/templates/list" => Ok(resources::templates()),
            "resources/read" => resources::read(&self.config, params, call.id, call.budget),
            _ => Err((METHOD_NOT_FOUND, "method not found".into())),
        }
    }

    fn initialize_result() -> Value {
        json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {"tools": {}, "resources": {}},
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            "instructions": format!(
                "{AGENT_SURFACE_CONTRACT}: governed archway-data tools pinned to one tenant manifest. \
                 Every tool and resource is strictly read-only except data_scaffold_source, which \
                 only drafts files when an allow_scaffold_root is configured. Query targets are \
                 \"store_snapshot\", a connector name, or \"raw:<connector>\"; call \
                 data_describe_schema first to see src_* tables and *_fivetran compatibility views."
            ),
            "_meta": {"archway/contract": AGENT_SURFACE_CONTRACT},
        })
    }
}
