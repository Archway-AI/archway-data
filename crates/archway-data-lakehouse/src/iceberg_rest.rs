//! Apache Iceberg REST Catalog (OpenAPI v1) client.
//!
//! Implements the subset needed to publish Iceberg v2 tables against any spec-compliant
//! catalog (Tabular, Polaris, Lakekeeper, Cloudflare R2 Data Catalog, Nessie, ...):
//!
//! * `GET  /v1/config?warehouse=…` → `prefix`, `defaults`, `overrides`
//! * `GET  /v1/{prefix}/namespaces/{ns}` and `POST /v1/{prefix}/namespaces` (idempotent ensure)
//! * `GET  /v1/{prefix}/namespaces/{ns}/tables/{table}` (load table)
//! * `POST /v1/{prefix}/namespaces/{ns}/tables` (create table)
//! * `POST /v1/{prefix}/namespaces/{ns}/tables/{table}` (optimistic CAS commit)
//!
//! Commit semantics: `409` → [`LakehouseError::CommitConflict`] (fail closed, never
//! retried); any `5xx`, a lost response, or a `2xx` whose body cannot be read or parsed as
//! table metadata → [`LakehouseError::CommitStateUnknown`] (the commit may have been
//! persisted). Only `GET`s are retried (on `429` / `503`). Error bodies are never read.
//!
//! Table creation always requests `format-version = 2` and an unpartitioned spec.
//!
//! Authentication is a static OAuth2 bearer token. The catalog-supplied `uri` override is
//! ignored (the configured, validated base URI is always used).

use reqwest::Method;
use reqwest::blocking::RequestBuilder;
use serde_json::{Map, Value, json};
use url::Url;

use crate::error::{LakehouseError, Result, SecretString};
use crate::http::{Http, HttpOptions, read_json, status_error};
use crate::location::validate_endpoint;
use crate::sigv4::uri_encode;

/// Bound on catalog JSON responses (table metadata can be large).
pub const MAX_CATALOG_RESPONSE_BYTES: u64 = 32 * 1024 * 1024;

/// Catalog connection settings.
#[derive(Debug, Clone)]
pub struct CatalogConfig {
    /// Catalog base URI (the part before `/v1`).
    pub uri: String,
    /// `warehouse` query parameter for `/v1/config` (catalog-specific identifier).
    pub warehouse: Option<String>,
    /// OAuth2 bearer token.
    pub token: Option<SecretString>,
    /// HTTP options.
    pub http: HttpOptions,
}

/// Parsed `/v1/config` response.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CatalogSettings {
    /// Effective path prefix (from `overrides.prefix`, else `defaults.prefix`).
    pub prefix: Option<String>,
    /// Server defaults.
    pub defaults: Map<String, Value>,
    /// Server overrides.
    pub overrides: Map<String, Value>,
}

/// Outcome of [`IcebergRestCatalog::ensure_namespace`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamespaceOutcome {
    /// Namespace already existed.
    Existing,
    /// Namespace was created by this call.
    Created,
    /// A concurrent creator won the race (`409`); the namespace exists.
    CreatedConcurrently,
}

/// A loaded table (`LoadTableResult`).
#[derive(Debug, Clone, PartialEq)]
pub struct LoadedTable {
    /// `metadata-location`, when the catalog reports one.
    pub metadata_location: Option<String>,
    /// Full table metadata.
    pub metadata: Value,
    /// `table-uuid`.
    pub table_uuid: String,
    /// `location`.
    pub location: String,
    /// `format-version`.
    pub format_version: i64,
    /// Snapshot id the `main` branch points at (`None` for an empty table).
    pub main_snapshot_id: Option<i64>,
    /// `last-sequence-number` (0 when absent).
    pub last_sequence_number: i64,
    /// `current-schema-id`.
    pub current_schema_id: i64,
    /// `last-column-id`.
    pub last_column_id: i64,
    /// `default-spec-id`, when present.
    pub default_spec_id: Option<i64>,
}

impl LoadedTable {
    fn parse(operation: &'static str, v: Value) -> Result<Self> {
        let bad = |reason: &'static str| LakehouseError::InvalidResponse { operation, reason };
        let metadata = v
            .get("metadata")
            .filter(|m| m.is_object())
            .cloned()
            .ok_or_else(|| bad("LoadTableResult lacks metadata"))?;
        let metadata_location = v
            .get("metadata-location")
            .and_then(Value::as_str)
            .map(str::to_string);
        let table_uuid = metadata["table-uuid"]
            .as_str()
            .ok_or_else(|| bad("metadata lacks table-uuid"))?
            .to_string();
        let location = metadata["location"]
            .as_str()
            .ok_or_else(|| bad("metadata lacks location"))?
            .to_string();
        let format_version = metadata["format-version"]
            .as_i64()
            .ok_or_else(|| bad("metadata lacks format-version"))?;
        let main_snapshot_id = match metadata.get("refs").and_then(|r| r.get("main")) {
            Some(r) => Some(
                r["snapshot-id"]
                    .as_i64()
                    .ok_or_else(|| bad("main ref lacks snapshot-id"))?,
            ),
            None => metadata
                .get("current-snapshot-id")
                .and_then(Value::as_i64)
                .filter(|id| *id >= 0),
        };
        let last_sequence_number = metadata
            .get("last-sequence-number")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let current_schema_id = metadata["current-schema-id"]
            .as_i64()
            .ok_or_else(|| bad("metadata lacks current-schema-id"))?;
        let last_column_id = metadata["last-column-id"]
            .as_i64()
            .ok_or_else(|| bad("metadata lacks last-column-id"))?;
        let default_spec_id = match metadata.get("default-spec-id") {
            None | Some(Value::Null) => None,
            Some(v) => Some(
                v.as_i64()
                    .ok_or_else(|| bad("default-spec-id is not an integer"))?,
            ),
        };
        Ok(LoadedTable {
            default_spec_id,
            metadata_location,
            metadata,
            table_uuid,
            location,
            format_version,
            main_snapshot_id,
            last_sequence_number,
            current_schema_id,
            last_column_id,
        })
    }

    /// The current schema object.
    pub fn current_schema(&self) -> Option<&Value> {
        self.metadata["schemas"]
            .as_array()?
            .iter()
            .find(|s| s["schema-id"].as_i64() == Some(self.current_schema_id))
    }

    /// Every snapshot recorded in the table metadata (catalog history).
    pub fn snapshots(&self) -> impl Iterator<Item = &Value> {
        self.metadata["snapshots"]
            .as_array()
            .map(|a| a.as_slice())
            .unwrap_or_default()
            .iter()
    }

    /// The active default partition spec id, provided that spec is unpartitioned.
    ///
    /// Fails closed with [`LakehouseError::Unsupported`] when the default spec has any
    /// partition field, and with [`LakehouseError::InvalidResponse`] when the metadata does
    /// not describe its default spec.
    pub fn unpartitioned_spec_id(&self, table: &str) -> Result<i32> {
        let bad = |reason: &'static str| LakehouseError::InvalidResponse {
            operation: "catalog_load_table",
            reason,
        };
        let spec_id = self
            .default_spec_id
            .ok_or_else(|| bad("metadata lacks default-spec-id"))?;
        let spec = self.metadata["partition-specs"]
            .as_array()
            .ok_or_else(|| bad("metadata lacks partition-specs"))?
            .iter()
            .find(|s| s["spec-id"].as_i64() == Some(spec_id))
            .ok_or_else(|| bad("default partition spec is missing from partition-specs"))?;
        let fields = spec["fields"]
            .as_array()
            .ok_or_else(|| bad("partition spec lacks fields"))?;
        if !fields.is_empty() {
            return Err(LakehouseError::Unsupported(format!(
                "table {table} has a partitioned default spec; only unpartitioned Iceberg tables are supported"
            )));
        }
        i32::try_from(spec_id).map_err(|_| bad("default-spec-id is out of range"))
    }

    /// Highest schema id in the metadata.
    pub fn max_schema_id(&self) -> i64 {
        self.metadata["schemas"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|s| s["schema-id"].as_i64())
                    .max()
                    .unwrap_or(-1)
            })
            .unwrap_or(-1)
    }
}

/// Validate a namespace level or table name (ASCII identifier).
pub fn validate_identifier(name: &str) -> Result<()> {
    let mut chars = name.chars();
    let ok = name.len() <= 128
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if ok {
        Ok(())
    } else {
        Err(LakehouseError::InvalidConfig(
            "namespace and table names must be ASCII identifiers [A-Za-z_][A-Za-z0-9_]{0,127}",
        ))
    }
}

/// Iceberg REST catalog client.
#[derive(Debug, Clone)]
pub struct IcebergRestCatalog {
    base: Url,
    warehouse: Option<String>,
    token: Option<SecretString>,
    http: Http,
    settings: CatalogSettings,
}

impl IcebergRestCatalog {
    /// Validate the configuration and fetch `/v1/config`.
    pub fn connect(config: CatalogConfig) -> Result<Self> {
        let base = validate_endpoint(&config.uri, config.http.allow_insecure_loopback_for_tests)?;
        if let Some(w) = &config.warehouse
            && (w.is_empty() || w.len() > 512 || w.chars().any(char::is_control))
        {
            return Err(LakehouseError::InvalidConfig("invalid catalog warehouse"));
        }
        let mut catalog = IcebergRestCatalog {
            base,
            warehouse: config.warehouse,
            token: config.token,
            http: Http::new(&config.http)?,
            settings: CatalogSettings::default(),
        };
        catalog.settings = catalog.fetch_config()?;
        Ok(catalog)
    }

    /// Effective settings from `/v1/config`.
    pub fn settings(&self) -> &CatalogSettings {
        &self.settings
    }

    /// Base URI with no credentials (safe for receipts).
    pub fn base_uri(&self) -> String {
        self.base.as_str().trim_end_matches('/').to_string()
    }

    fn url(&self, segments: &[&str], query: &[(&str, &str)]) -> Url {
        let mut path = self.base.path().trim_end_matches('/').to_string();
        for s in segments {
            path.push('/');
            path.push_str(s);
        }
        let mut url = self.base.clone();
        url.set_path(&path);
        if query.is_empty() {
            url.set_query(None);
        } else {
            let q = query
                .iter()
                .map(|(k, v)| format!("{}={}", uri_encode(k, false), uri_encode(v, false)))
                .collect::<Vec<_>>()
                .join("&");
            url.set_query(Some(&q));
        }
        url
    }

    fn req(&self, method: Method, url: Url, body: Option<&Value>) -> Result<RequestBuilder> {
        let mut b = self
            .http
            .client
            .request(method, url)
            .header("accept", "application/json");
        if let Some(t) = &self.token {
            b = b.bearer_auth(t.expose());
        }
        if let Some(v) = body {
            let bytes = serde_json::to_vec(v)
                .map_err(|_| LakehouseError::Local("cannot encode catalog request"))?;
            b = b.header("content-type", "application/json").body(bytes);
        }
        Ok(b)
    }

    fn prefixed(&self, rest: &[&str]) -> Vec<String> {
        let mut segs = vec!["v1".to_string()];
        if let Some(p) = &self.settings.prefix {
            segs.extend(
                p.split('/')
                    .filter(|s| !s.is_empty())
                    .map(|s| uri_encode(s, false)),
            );
        }
        segs.extend(rest.iter().map(|s| s.to_string()));
        segs
    }

    fn encode_namespace(namespace: &[String]) -> Result<String> {
        if namespace.is_empty() {
            return Err(LakehouseError::InvalidConfig("namespace must not be empty"));
        }
        for level in namespace {
            validate_identifier(level)?;
        }
        Ok(namespace.join("%1F"))
    }

    fn fetch_config(&self) -> Result<CatalogSettings> {
        const OP: &str = "catalog_config";
        let query: Vec<(&str, &str)> = self
            .warehouse
            .as_deref()
            .map(|w| vec![("warehouse", w)])
            .unwrap_or_default();
        let url = self.url(&["v1", "config"], &query);
        let resp = self
            .http
            .send(OP, true, &|| self.req(Method::GET, url.clone(), None))?;
        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(status_error(OP, status));
        }
        let v = read_json(OP, resp, MAX_CATALOG_RESPONSE_BYTES)?;
        let obj = |k: &str| -> Result<Map<String, Value>> {
            match v.get(k) {
                None | Some(Value::Null) => Ok(Map::new()),
                Some(Value::Object(m)) => Ok(m.clone()),
                Some(_) => Err(LakehouseError::InvalidResponse {
                    operation: OP,
                    reason: "config defaults/overrides must be objects",
                }),
            }
        };
        let defaults = obj("defaults")?;
        let overrides = obj("overrides")?;
        let prefix = overrides
            .get("prefix")
            .or_else(|| defaults.get("prefix"))
            .and_then(Value::as_str)
            .map(str::to_string);
        if let Some(p) = &prefix
            && (p
                .chars()
                .any(|c| c.is_control() || c == '\\' || c == '?' || c == '#')
                || p.split('/').any(|s| s == ".." || s == "."))
        {
            return Err(LakehouseError::InvalidResponse {
                operation: OP,
                reason: "catalog prefix is unsafe",
            });
        }
        Ok(CatalogSettings {
            prefix,
            defaults,
            overrides,
        })
    }

    /// Whether `namespace` exists.
    pub fn namespace_exists(&self, namespace: &[String]) -> Result<bool> {
        const OP: &str = "catalog_load_namespace";
        let ns = Self::encode_namespace(namespace)?;
        let segs = self.prefixed(&["namespaces", &ns]);
        let url = self.url(&segs.iter().map(String::as_str).collect::<Vec<_>>(), &[]);
        let resp = self
            .http
            .send(OP, true, &|| self.req(Method::GET, url.clone(), None))?;
        match resp.status().as_u16() {
            200..=299 => Ok(true),
            404 => Ok(false),
            s => Err(status_error(OP, s)),
        }
    }

    /// Create `namespace` unless it exists (`409` from a concurrent creator is success).
    pub fn ensure_namespace(&self, namespace: &[String]) -> Result<NamespaceOutcome> {
        const OP: &str = "catalog_create_namespace";
        if self.namespace_exists(namespace)? {
            return Ok(NamespaceOutcome::Existing);
        }
        let segs = self.prefixed(&["namespaces"]);
        let url = self.url(&segs.iter().map(String::as_str).collect::<Vec<_>>(), &[]);
        let body = json!({"namespace": namespace, "properties": {}});
        let resp = self.http.send(OP, false, &|| {
            self.req(Method::POST, url.clone(), Some(&body))
        })?;
        match resp.status().as_u16() {
            200..=299 => Ok(NamespaceOutcome::Created),
            409 => Ok(NamespaceOutcome::CreatedConcurrently),
            s => Err(status_error(OP, s)),
        }
    }

    fn table_url(&self, namespace: &[String], table: Option<&str>) -> Result<Url> {
        let ns = Self::encode_namespace(namespace)?;
        let mut rest = vec!["namespaces", ns.as_str(), "tables"];
        if let Some(t) = table {
            validate_identifier(t)?;
            rest.push(t);
        }
        let segs = self.prefixed(&rest);
        Ok(self.url(&segs.iter().map(String::as_str).collect::<Vec<_>>(), &[]))
    }

    /// Load a table; `None` when it does not exist.
    pub fn load_table(&self, namespace: &[String], table: &str) -> Result<Option<LoadedTable>> {
        const OP: &str = "catalog_load_table";
        let url = self.table_url(namespace, Some(table))?;
        let resp = self
            .http
            .send(OP, true, &|| self.req(Method::GET, url.clone(), None))?;
        match resp.status().as_u16() {
            200..=299 => {
                LoadedTable::parse(OP, read_json(OP, resp, MAX_CATALOG_RESPONSE_BYTES)?).map(Some)
            }
            404 => Ok(None),
            s => Err(status_error(OP, s)),
        }
    }

    /// Create an unpartitioned Iceberg v2 table with `schema` at `location`.
    pub fn create_table(
        &self,
        namespace: &[String],
        table: &str,
        schema: &Value,
        location: Option<&str>,
        properties: &Map<String, Value>,
    ) -> Result<LoadedTable> {
        const OP: &str = "catalog_create_table";
        validate_identifier(table)?;
        let url = self.table_url(namespace, None)?;
        let mut properties = properties.clone();
        properties.insert("format-version".into(), Value::String("2".into()));
        let mut body = json!({
            "name": table,
            "schema": schema,
            "partition-spec": {"spec-id": 0, "fields": []},
            "write-order": {"order-id": 0, "fields": []},
            "stage-create": false,
            "properties": properties,
        });
        if let Some(loc) = location {
            body["location"] = Value::String(loc.to_string());
        }
        let resp = self.http.send(OP, false, &|| {
            self.req(Method::POST, url.clone(), Some(&body))
        })?;
        match resp.status().as_u16() {
            200..=299 => LoadedTable::parse(OP, read_json(OP, resp, MAX_CATALOG_RESPONSE_BYTES)?),
            s => Err(status_error(OP, s)),
        }
    }

    /// Atomic optimistic-concurrency commit (`CommitTableRequest`).
    pub fn commit_table(
        &self,
        namespace: &[String],
        table: &str,
        requirements: &[Value],
        updates: &[Value],
    ) -> Result<LoadedTable> {
        const OP: &str = "catalog_commit_table";
        let url = self.table_url(namespace, Some(table))?;
        let qualified = format!("{}.{table}", namespace.join("."));
        let body = json!({
            "identifier": {"namespace": namespace, "name": table},
            "requirements": requirements,
            "updates": updates,
        });
        let resp = match self.http.send(OP, false, &|| {
            self.req(Method::POST, url.clone(), Some(&body))
        }) {
            Ok(r) => r,
            Err(LakehouseError::Transport { .. }) => {
                return Err(LakehouseError::CommitStateUnknown { table: qualified });
            }
            Err(e) => return Err(e),
        };
        match resp.status().as_u16() {
            // The request was accepted: an unreadable or unparseable body cannot prove the
            // commit did *not* land, so it is never reported as a plain invalid response.
            200..=299 => read_json(OP, resp, MAX_CATALOG_RESPONSE_BYTES)
                .and_then(|v| LoadedTable::parse(OP, v))
                .map_err(|_| LakehouseError::CommitStateUnknown { table: qualified }),
            409 => Err(LakehouseError::CommitConflict { table: qualified }),
            500..=599 => Err(LakehouseError::CommitStateUnknown { table: qualified }),
            s => Err(status_error(OP, s)),
        }
    }
}

/// `assert-table-uuid` requirement.
pub fn assert_table_uuid(uuid: &str) -> Value {
    json!({"type": "assert-table-uuid", "uuid": uuid})
}

/// `assert-ref-snapshot-id` requirement (`None` asserts the ref does not exist).
pub fn assert_ref_snapshot_id(reference: &str, snapshot_id: Option<i64>) -> Value {
    json!({"type": "assert-ref-snapshot-id", "ref": reference, "snapshot-id": snapshot_id})
}

/// `assert-current-schema-id` requirement.
pub fn assert_current_schema_id(schema_id: i64) -> Value {
    json!({"type": "assert-current-schema-id", "current-schema-id": schema_id})
}

/// `assert-default-spec-id` requirement.
pub fn assert_default_spec_id(spec_id: i32) -> Value {
    json!({"type": "assert-default-spec-id", "default-spec-id": spec_id})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_and_requirements() {
        assert!(validate_identifier("orders_v2").is_ok());
        for bad in ["", "1abc", "a-b", "a.b", "a/b", "a%1F", "../x"] {
            assert!(validate_identifier(bad).is_err(), "{bad}");
        }
        assert_eq!(
            assert_ref_snapshot_id("main", None),
            json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null})
        );
        assert_eq!(
            IcebergRestCatalog::encode_namespace(&["a".into(), "b".into()]).unwrap(),
            "a%1Fb"
        );
    }

    #[test]
    fn loaded_table_parsing() {
        let v = json!({
            "metadata-location": "s3://b/wh/ns/t/metadata/1.json",
            "metadata": {
                "format-version": 2, "table-uuid": "u-1", "location": "s3://b/wh/ns/t",
                "last-sequence-number": 3, "current-schema-id": 1, "last-column-id": 4,
                "schemas": [{"schema-id": 0, "type": "struct", "fields": []}, {"schema-id": 1, "type": "struct", "fields": []}],
                "refs": {"main": {"snapshot-id": 77, "type": "branch"}},
                "current-snapshot-id": 77
            }
        });
        let t = LoadedTable::parse("t", v).unwrap();
        assert_eq!(t.main_snapshot_id, Some(77));
        assert_eq!(t.last_sequence_number, 3);
        assert_eq!(t.max_schema_id(), 1);
        assert!(t.current_schema().is_some());
        assert_eq!(t.snapshots().count(), 0);
        assert!(matches!(
            t.unpartitioned_spec_id("t"),
            Err(LakehouseError::InvalidResponse { .. })
        ));
        assert!(LoadedTable::parse("t", json!({"metadata": {}})).is_err());

        let mut spec = t.clone();
        spec.default_spec_id = Some(3);
        spec.metadata["partition-specs"] =
            json!([{"spec-id": 0, "fields": [{"name": "x"}]}, {"spec-id": 3, "fields": []}]);
        assert_eq!(spec.unpartitioned_spec_id("t").unwrap(), 3);
        spec.default_spec_id = Some(0);
        assert!(matches!(
            spec.unpartitioned_spec_id("t"),
            Err(LakehouseError::Unsupported(_))
        ));
    }
}
