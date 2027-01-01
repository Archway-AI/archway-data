//! Infer a projected v2 source from OpenAPI collection response schemas.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use serde_json::{Value, json};

use crate::{
    AuthSpec, ColumnType, CompatViewOptions, CompatViewsSpec, CursorFormat, CursorLocation,
    ErdEntityContract, ErdPackAudit, GeneratedPack, IncrementalSpec, PaginationSpec, ProbeSpec,
    ProjectionSpec, RestError::Invalid, RestSourceSpec, RestStreamSpec, Result, SOURCE_SCHEMA_V2,
    SourceVarSpec, VarFormat, WriteDisposition, render_compat_views_sql,
};

const MAX_SOURCE_BYTES: usize = 256 * 1024;
const SOURCE_TOO_LARGE: crate::RestError = Invalid("generated OpenAPI source exceeds 256 KiB");
const SCHEMA_VISITS: usize = 65_536;

fn snake_case(text: &str) -> String {
    let mut name = String::new();
    let mut previous_lower = false;
    let mut boundary = false;
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            if !name.is_empty() && (boundary || (ch.is_ascii_uppercase() && previous_lower)) {
                name.push('_');
            }
            name.push(ch.to_ascii_lowercase());
            previous_lower = ch.is_ascii_lowercase() || ch.is_ascii_digit();
            boundary = false;
        } else {
            previous_lower = false;
            boundary = true;
        }
    }
    name
}

fn server(document: &Value, prefix: &str) -> Result<(String, BTreeMap<String, SourceVarSpec>)> {
    let raw = document
        .pointer("/servers/0/url")
        .and_then(Value::as_str)
        .ok_or(Invalid("missing OpenAPI server URL"))?;
    let authority = raw
        .split_once("://")
        .ok_or(Invalid("OpenAPI server must be absolute"))?
        .1;
    let host_end = raw.len() - authority.len() + authority.find('/').unwrap_or(authority.len());
    let mut vars = BTreeMap::new();
    let mut env_names = BTreeMap::new();
    let mut url = String::new();
    let mut rest = raw;
    while let Some((literal, tail)) = rest.split_once('{') {
        let (name, next) = tail
            .split_once('}')
            .ok_or(Invalid("unclosed OpenAPI server variable"))?;
        crate::spec::identifier(name)?;
        if literal.contains('}') {
            return Err(Invalid("invalid OpenAPI server template"));
        }
        let env = format!("{prefix}_VAR_{}", name.to_ascii_uppercase());
        if env_names
            .insert(env.clone(), name)
            .is_some_and(|prior| prior != name)
        {
            return Err(Invalid("duplicate OpenAPI variable environment name"));
        }
        let in_host = raw.len() - tail.len() <= host_end;
        vars.entry(name.to_owned()).or_insert(SourceVarSpec {
            env,
            required: true,
            default: None,
            example: None,
            secret: false,
            normalizers: Vec::new(),
            format: if in_host {
                VarFormat::Hostname
            } else {
                VarFormat::PathSegment
            },
        });
        url.push_str(literal);
        url.push_str(&format!("{{{{var.{name}}}}}"));
        rest = next;
    }
    if rest.contains('}') {
        return Err(Invalid("invalid OpenAPI server template"));
    }
    url.push_str(rest);
    Ok((url, vars))
}

// Keep only the schema attributes needed for row types. Charge every visit to bound
// expansion even for acyclic graphs where each allOf includes the same schema twice.
#[derive(Default)]
struct Shape<'a> {
    kind: Option<&'a str>,
    format: Option<&'a str>,
    properties: BTreeMap<&'a str, Shape<'a>>,
    items: Option<Box<Shape<'a>>>,
}

impl<'a> Shape<'a> {
    fn merge(&mut self, other: Self) -> Result<()> {
        if self.kind.zip(other.kind).is_some_and(|(a, b)| a != b) {
            return Err(Invalid("conflicting OpenAPI schema types"));
        }
        self.kind = self.kind.or(other.kind);
        if self.format.zip(other.format).is_some_and(|(a, b)| a != b) {
            return Err(Invalid("conflicting OpenAPI schema formats"));
        }
        self.format = self.format.or(other.format);
        for (name, field) in other.properties {
            use std::collections::btree_map::Entry;
            match self.properties.entry(name) {
                Entry::Vacant(entry) => {
                    entry.insert(field);
                }
                Entry::Occupied(mut entry) => entry.get_mut().merge(field)?,
            }
        }
        if let Some(items) = other.items {
            match &mut self.items {
                Some(existing) => existing.merge(*items)?,
                None => self.items = Some(items),
            }
        }
        Ok(())
    }

    fn column_type(&self, name: &str) -> ColumnType {
        match (self.kind, self.format) {
            (Some("string"), Some("date-time")) => ColumnType::Timestamptz,
            (Some("string"), Some("date")) => ColumnType::Date,
            (Some("integer"), _) => ColumnType::Bigint,
            (Some("number"), _)
                if name.split('_').any(|s| {
                    matches!(
                        s,
                        "amount"
                            | "price"
                            | "total"
                            | "subtotal"
                            | "tax"
                            | "fee"
                            | "cost"
                            | "discount"
                            | "refund"
                            | "balance"
                    )
                }) =>
            {
                ColumnType::Decimal
            }
            (Some("number"), _) => ColumnType::Double,
            (Some("boolean"), _) => ColumnType::Boolean,
            (Some("object" | "array"), _) => ColumnType::Json,
            _ if !self.properties.is_empty() || self.items.is_some() => ColumnType::Json,
            _ => ColumnType::Varchar,
        }
    }

    fn sample(&self, name: &str, nested_budget: &mut usize) -> Value {
        match self.column_type(name) {
            ColumnType::Bigint => json!(1),
            ColumnType::Double | ColumnType::Decimal => json!(12.5),
            ColumnType::Boolean => json!(true),
            ColumnType::Date => json!("2000-01-01"),
            ColumnType::Timestamptz => json!("2000-01-01T00:00:00Z"),
            ColumnType::Json if self.kind == Some("array") || self.items.is_some() => json!([]),
            ColumnType::Json => {
                // Nested JSON values are illustrative. Always emit the projected column,
                // even after the pack's allowance for optional fixture fields runs out.
                let mut fields = serde_json::Map::new();
                for (&key, shape) in &self.properties {
                    let Some(left) = nested_budget.checked_sub(1 + key.len().div_ceil(64)) else {
                        break;
                    };
                    *nested_budget = left;
                    fields.insert(key.into(), shape.sample(key, nested_budget));
                }
                Value::Object(fields)
            }
            ColumnType::Varchar => json!("sample"),
        }
    }
}

struct Resolver<'a> {
    document: &'a Value,
    budget: usize,
}

impl<'a> Resolver<'a> {
    fn component(&self, reference: &str, section: &str) -> Result<&'a Value> {
        let pointer = reference
            .strip_prefix('#')
            .ok_or(Invalid("OpenAPI reference must be local"))?;
        let name = pointer
            .strip_prefix("/components/")
            .and_then(|s| s.strip_prefix(section))
            .and_then(|s| s.strip_prefix('/'))
            .filter(|s| !s.is_empty() && !s.contains('/'));
        if name.is_none() {
            return Err(Invalid("invalid OpenAPI component reference"));
        }
        self.document
            .pointer(pointer)
            .ok_or(Invalid("unresolved OpenAPI reference"))
    }

    fn shape(
        &mut self,
        node: &'a Value,
        refs: &mut Vec<&'a str>,
        depth: usize,
    ) -> Result<Shape<'a>> {
        if depth > 64 || self.budget == 0 {
            return Err(Invalid("OpenAPI schema expansion limit"));
        }
        self.budget -= 1;
        if !node.is_object() {
            return Err(Invalid("invalid OpenAPI response schema"));
        }
        let mut shape = Shape::default();
        if let Some(reference) = node.get("$ref") {
            let reference = reference
                .as_str()
                .ok_or(Invalid("invalid OpenAPI reference"))?;
            if refs.contains(&reference) {
                return Err(Invalid("OpenAPI schema reference cycle"));
            }
            if refs.len() >= 16 {
                return Err(Invalid("OpenAPI reference depth limit"));
            }
            refs.push(reference);
            shape = self.shape(self.component(reference, "schemas")?, refs, depth + 1)?;
            refs.pop();
        }
        if let Some(parts) = node.get("allOf") {
            for part in parts.as_array().ok_or(Invalid("invalid OpenAPI allOf"))? {
                shape.merge(self.shape(part, refs, depth + 1)?)?;
            }
        }
        let kind = match node.get("type") {
            Some(Value::Array(types)) => types
                .iter()
                .filter_map(Value::as_str)
                .find(|&t| t != "null"),
            other => other.and_then(Value::as_str),
        };
        let mut own = Shape {
            kind,
            format: node["format"].as_str(),
            ..Default::default()
        };
        if let Some(properties) = node.get("properties") {
            for (key, value) in properties
                .as_object()
                .ok_or(Invalid("invalid OpenAPI properties"))?
            {
                // Referenced property names are copied into fixtures, even when nested.
                self.budget = self
                    .budget
                    .checked_sub(key.len().div_ceil(64))
                    .ok_or(Invalid("OpenAPI schema expansion limit"))?;
                own.properties
                    .insert(key, self.shape(value, refs, depth + 1)?);
            }
        }
        if let Some(items) = node.get("items") {
            own.items = Some(Box::new(self.shape(items, refs, depth + 1)?));
        }
        shape.merge(own)?;
        Ok(shape)
    }

    fn deref(&self, mut node: &'a Value, section: &str) -> Result<&'a Value> {
        let mut seen = BTreeSet::new();
        while let Some(reference) = node.get("$ref") {
            let reference = reference
                .as_str()
                .ok_or(Invalid("invalid OpenAPI reference"))?;
            if !seen.insert(reference) || seen.len() > 16 {
                return Err(Invalid("OpenAPI reference cycle or depth limit"));
            }
            node = self.component(reference, section)?;
        }
        Ok(node)
    }

    fn response(&mut self, get: &'a Value) -> Result<Option<Shape<'a>>> {
        let Some(responses) = get["responses"].as_object() else {
            return Ok(None);
        };
        let mut success: Vec<_> = responses
            .iter()
            .filter(|(status, _)| {
                status.as_str() == "2XX"
                    || status.parse::<u16>().is_ok_and(|n| (200..300).contains(&n))
            })
            .collect();
        success.sort_unstable_by_key(|(code, _)| *code);
        for (_, response) in success {
            let response = self.deref(response, "responses")?;
            let Some(content) = response["content"].as_object() else {
                continue;
            };
            let schema = content
                .iter()
                .filter_map(|(key, media)| {
                    let mime = key.split(';').next()?.trim().to_ascii_lowercase();
                    let subtype = mime.strip_prefix("application/")?;
                    let preferred = subtype == "json";
                    if preferred || subtype.strip_suffix("+json").is_some_and(|s| !s.is_empty()) {
                        Some((!preferred, key, media.get("schema")?))
                    } else {
                        None
                    }
                })
                .min_by_key(|(vendor, key, _)| (*vendor, *key));
            if let Some((_, _, schema)) = schema {
                return self.shape(schema, &mut Vec::new(), 0).map(Some);
            }
        }
        Ok(None)
    }
}

fn supported_security_scheme(scheme: &Value) -> bool {
    match scheme["type"].as_str() {
        Some("http") => scheme["scheme"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("basic") || s.eq_ignore_ascii_case("bearer")),
        Some("apiKey") => scheme["in"] == "header",
        Some("oauth2") => ["clientCredentials", "authorizationCode", "refreshToken"]
            .iter()
            .any(|&flow| scheme["flows"].get(flow).is_some()),
        _ => false,
    }
}

fn implicit_security(doc: &Value) -> Result<Option<&str>> {
    let Some(schemes) = doc.pointer("/components/securitySchemes") else {
        return Ok(None);
    };
    let schemes = schemes
        .as_object()
        .ok_or(Invalid("invalid OpenAPI security schemes"))?;
    let operations = [
        "get", "put", "post", "delete", "options", "head", "patch", "trace",
    ];
    if doc.get("security").is_some()
        || doc["paths"].as_object().is_some_and(|paths| {
            paths.values().any(|item| {
                operations
                    .iter()
                    .any(|&method| item[method].get("security").is_some())
            })
        })
    {
        return Ok(None);
    }
    let mut entries = schemes.iter();
    match (entries.next(), entries.next()) {
        (None, _) => Ok(None),
        (Some((name, scheme)), None) if supported_security_scheme(scheme) => Ok(Some(name)),
        (Some(_), None) => Err(Invalid("unsupported implicit OpenAPI security scheme")),
        _ => Err(Invalid("ambiguous OpenAPI security schemes")),
    }
}

// Security requirements within an array are alternatives. Within an object they
// are cumulative; a v2 source can represent one credential scheme.
fn security_requirement<'a>(
    doc: &'a Value,
    get: &'a Value,
    implicit: Option<&'a str>,
) -> Result<Option<(&'a str, &'a [Value])>> {
    let schemes = doc.pointer("/components/securitySchemes");
    let Some(requirements) = get.get("security").or_else(|| doc.get("security")) else {
        return Ok(implicit.map(|name| (name, &[][..])));
    };
    let requirements = requirements
        .as_array()
        .ok_or(Invalid("invalid OpenAPI security"))?;
    if requirements.is_empty() {
        return Ok(None);
    }
    for alternative in requirements {
        let names = alternative
            .as_object()
            .ok_or(Invalid("invalid OpenAPI security requirement"))?;
        if names.is_empty() {
            return Ok(None);
        }
        if names.len() == 1
            && let Some((name, scopes)) = names.iter().next()
            && let Some(scheme) = schemes.and_then(|s| s.get(name))
            && supported_security_scheme(scheme)
        {
            let scopes = scopes
                .as_array()
                .ok_or(Invalid("invalid OpenAPI security scopes"))?;
            return Ok(Some((name, scopes.as_slice())));
        }
    }
    Err(Invalid("unsupported OpenAPI security requirements"))
}

fn token_endpoint(base: &str, raw: &str) -> Result<String> {
    if raw.is_empty()
        || raw.starts_with("//")
        || raw.chars().any(char::is_whitespace)
        || raw.contains(['?', '#', '\\', '{', '}'])
    {
        return Err(Invalid("unsafe OpenAPI OAuth2 token URL"));
    }
    match url::Url::parse(raw) {
        Ok(_) => return Ok(raw.into()),
        Err(url::ParseError::RelativeUrlWithoutBase) => (),
        Err(_) => return Err(Invalid("invalid OpenAPI OAuth2 token URL")),
    }

    // RFC 3986 section 5.2. A server template can contain case-sensitive
    // variables in its authority and path, so preserve literal segments here.
    let (_, tail) = base
        .split_once("://")
        .ok_or(Invalid("invalid OpenAPI server"))?;
    let origin_len = base.len() - tail.len() + tail.find('/').unwrap_or(tail.len());
    let (origin, base_path) = base.split_at(origin_len);
    let directory = base_path.rsplit_once('/').map_or("", |(dir, _)| dir);
    let path = if raw.starts_with('/') {
        raw.to_owned()
    } else {
        format!("{directory}/{raw}")
    };
    let mut segments = Vec::new();
    for segment in path[1..].split('/') {
        match segment {
            "." => (),
            ".." => {
                segments.pop();
            }
            _ => segments.push(segment),
        }
    }
    if path.ends_with("/.") || path.ends_with("/..") {
        segments.push("");
    }
    Ok(format!("{origin}/{}", segments.join("/")))
}

fn authentication(
    doc: &Value,
    name: Option<&str>,
    prefix: &str,
    base: &str,
    scopes: BTreeSet<&str>,
) -> Result<AuthSpec> {
    let Some(name) = name else {
        return Ok(AuthSpec::None);
    };
    let scheme = &doc["components"]["securitySchemes"][name];
    let env = |suffix| format!("{prefix}_{suffix}");
    let http = scheme["scheme"]
        .as_str()
        .unwrap_or_default()
        .to_ascii_lowercase();
    Ok(match (scheme["type"].as_str(), http.as_str()) {
        (Some("http"), "bearer") => AuthSpec::Bearer { env: env("TOKEN") },
        (Some("http"), "basic") => AuthSpec::Basic {
            username_env: env("USERNAME"),
            password_env: env("PASSWORD"),
        },
        (Some("apiKey"), _) if scheme["in"] == "header" => AuthSpec::ApiKeyHeader {
            header: scheme["name"]
                .as_str()
                .ok_or(Invalid("missing OpenAPI API key header"))?
                .into(),
            env: env("API_KEY"),
            prefix: None,
        },
        (Some("oauth2"), _) => {
            let flows = &scheme["flows"];
            let client = flows.get("clientCredentials");
            let refresh = flows
                .get("authorizationCode")
                .or_else(|| flows.get("refreshToken"));
            let flow = client
                .or(refresh)
                .ok_or(Invalid("unsupported OpenAPI OAuth2 flow"))?;
            let token_url = (if client.is_some() {
                flow.get("tokenUrl")
            } else {
                flow.get("refreshUrl").or_else(|| flow.get("tokenUrl"))
            })
            .and_then(Value::as_str)
            .ok_or(Invalid("missing OpenAPI OAuth2 token URL"))?;
            let token_url = token_endpoint(base, token_url)?;
            if client.is_some() {
                AuthSpec::OAuth2ClientCredentials {
                    token_url,
                    client_id_env: env("CLIENT_ID"),
                    client_secret_env: env("CLIENT_SECRET"),
                    scope: (!scopes.is_empty())
                        .then(|| scopes.into_iter().collect::<Vec<_>>().join(" ")),
                    token_header: None,
                    token_prefix: None,
                    extra_headers: BTreeMap::new(),
                    optional_extra_headers: BTreeMap::new(),
                }
            } else {
                AuthSpec::OAuth2RefreshToken {
                    token_url,
                    client_id_env: env("CLIENT_ID"),
                    client_secret_env: env("CLIENT_SECRET"),
                    refresh_token_env: env("REFRESH_TOKEN"),
                    token_header: None,
                    token_prefix: None,
                    extra_headers: BTreeMap::new(),
                    optional_extra_headers: BTreeMap::new(),
                }
            }
        }
        _ => return Err(Invalid("unsupported OpenAPI security scheme")),
    })
}

type Parameters<'a> = BTreeMap<&'a str, &'a Value>;

fn query_parameters<'a>(
    resolver: &Resolver<'a>,
    item: &'a Value,
    get: &'a Value,
) -> Result<Parameters<'a>> {
    let mut params = BTreeMap::new();
    for value in [item, get] {
        if let Some(parameters) = value.get("parameters") {
            for parameter in parameters
                .as_array()
                .ok_or(Invalid("invalid OpenAPI parameters"))?
            {
                let parameter = resolver.deref(parameter, "parameters")?;
                if parameter["in"] == "query" {
                    let name = parameter["name"]
                        .as_str()
                        .ok_or(Invalid("missing OpenAPI parameter name"))?;
                    params.insert(name, parameter);
                } else if parameter["required"] == true {
                    return Err(Invalid("required OpenAPI parameter cannot be bound"));
                }
            }
        }
    }
    Ok(params)
}

fn known_param<'a>(params: &Parameters<'_>, names: &[&'a str]) -> Option<&'a str> {
    names.iter().copied().find(|name| params.contains_key(name))
}

const LIMIT_PARAMS: &[&str] = &["limit", "per_page", "page_size"];
const CURSOR_PARAMS: &[&str] = &["cursor", "after", "starting_after", "next_page_token"];
const SINCE_PARAMS: &[&str] = &["updated_since", "since", "updated_at_min", "modified_since"];

fn cursor_path(response: &Shape<'_>, param: &str) -> String {
    let fields = [
        "next_cursor",
        "nextCursor",
        "next_page_token",
        "nextPageToken",
        "end_cursor",
        "endCursor",
        "next",
        param,
    ];
    for prefix in ["", "pagination", "meta", "pageInfo"] {
        let Some(parent) = (if prefix.is_empty() {
            Some(response)
        } else {
            response.properties.get(prefix)
        }) else {
            continue;
        };
        for field in fields {
            if parent
                .properties
                .get(field)
                .is_some_and(|field| !matches!(field.kind, Some("object" | "array")))
            {
                return if prefix.is_empty() {
                    field.into()
                } else {
                    format!("{prefix}.{field}")
                };
            }
        }
    }
    if param == "next_page_token" {
        param.into()
    } else {
        "next_cursor".into()
    }
}

struct PageLimit {
    param: &'static str,
    probe: u32,
    sync: u32,
}

impl PageLimit {
    fn infer(params: &Parameters<'_>) -> Result<Option<Self>> {
        let Some(param) = known_param(params, LIMIT_PARAMS) else {
            return Ok(None);
        };
        let schema = &params[param]["schema"];
        let invalid = Invalid("unsupported OpenAPI page size bounds");
        let mut min = schema["minimum"].as_f64().unwrap_or(1.0).ceil().max(1.0);
        let mut max = schema["maximum"]
            .as_f64()
            .unwrap_or(u32::MAX as f64)
            .floor()
            .min(u32::MAX as f64);
        // OpenAPI 3.0 uses boolean exclusivity flags. OpenAPI 3.1 uses numeric bounds.
        for (exclusive, inclusive, lower) in [
            ("exclusiveMinimum", "minimum", true),
            ("exclusiveMaximum", "maximum", false),
        ] {
            let bound = if schema[exclusive] == true {
                schema[inclusive].as_f64()
            } else {
                schema[exclusive].as_f64()
            };
            if let Some(n) = bound {
                if lower {
                    min = min.max(n.floor() + 1.0);
                } else {
                    max = max.min(n.ceil() - 1.0);
                }
            }
        }
        if min > max {
            return Err(invalid);
        }
        let (min, max) = (min as u32, max as u32);
        let default = schema["default"]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(100)
            .clamp(min, max);
        let step = match schema.get("multipleOf") {
            Some(n) => n
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .filter(|&n| n > 0)
                .ok_or(Invalid("invalid OpenAPI page size multiple"))?,
            None => 1,
        };
        let probe = min
            .checked_next_multiple_of(step)
            .filter(|&n| n <= max)
            .ok_or(Invalid("no supported OpenAPI page size"))?;
        let sync = (default / step * step).max(probe);
        if let Some(values) = schema.get("enum") {
            let allowed: BTreeSet<_> = values
                .as_array()
                .ok_or(Invalid("invalid OpenAPI page size enum"))?
                .iter()
                .filter_map(|n| u32::try_from(n.as_u64()?).ok())
                .filter(|&n| (min..=max).contains(&n) && n.is_multiple_of(step))
                .collect();
            let probe = *allowed.first().ok_or(invalid)?;
            let sync = allowed
                .range(..=default)
                .next_back()
                .copied()
                .unwrap_or(probe);
            return Ok(Some(Self { param, probe, sync }));
        }
        Ok(Some(Self { param, probe, sync }))
    }
}

fn pagination(
    params: &Parameters<'_>,
    response: &Shape<'_>,
    limit: Option<&PageLimit>,
) -> PaginationSpec {
    if let Some(param) = known_param(params, CURSOR_PARAMS) {
        return PaginationSpec::Cursor {
            next_path: cursor_path(response, param),
            param: param.into(),
            location: CursorLocation::QueryParam,
            omit_incremental_on_next_page: false,
        };
    }
    // Without a size parameter the server chooses page length. Continue until an empty page.
    let page_size = limit.map_or(1, |limit| limit.sync);
    if params.contains_key("page") {
        PaginationSpec::PageNumber {
            page_param: "page".into(),
            page_size_param: limit.map(|limit| limit.param.to_owned()),
            page_size,
            start_page: if params["page"]["schema"]["default"].as_u64() == Some(0) {
                0
            } else {
                1
            },
        }
    } else if params.contains_key("offset") && params.contains_key("limit") {
        PaginationSpec::Offset {
            offset_param: "offset".into(),
            limit_param: "limit".into(),
            page_size,
            start_offset: 0,
        }
    } else {
        PaginationSpec::None
    }
}

fn incremental(
    params: &Parameters<'_>,
    stream: &RestStreamSpec,
) -> Result<Option<IncrementalSpec>> {
    let Some(param) = known_param(params, SINCE_PARAMS) else {
        return Ok(None);
    };
    for target in [
        "updated_at",
        "modified_at",
        "updated",
        "modified",
        "last_updated",
        "last_modified",
        "updated_on",
        "modified_on",
        param,
    ] {
        if let Some((source, _)) = stream.column_map.iter().find(|(_, t)| t.as_str() == target) {
            let format = match stream.column_types[target] {
                ColumnType::Timestamptz => CursorFormat::Iso8601,
                ColumnType::Bigint => CursorFormat::EpochSeconds,
                ColumnType::Date | ColumnType::Varchar => CursorFormat::String,
                _ => continue,
            };
            return Ok(Some(IncrementalSpec {
                cursor_field: source.clone(),
                cursor_param: param.into(),
                cursor_template: None,
                cursor_location: CursorLocation::QueryParam,
                cursor_format: format,
                lookback_seconds: 0,
                initial_value: None,
            }));
        }
    }
    // An optional filter with no corresponding watermark cannot drive a checkpoint.
    if params[param]["required"] == true {
        return Err(Invalid("required OpenAPI filter has no response watermark"));
    }
    Ok(None)
}

fn collection<'a, 'b>(response: &'a Shape<'b>) -> Option<(&'static str, &'a Shape<'b>)> {
    if let Some(items) = &response.items {
        return Some(("", items));
    }
    ["data", "items", "results", "records", "entries"]
        .into_iter()
        .find_map(|path| Some((path, response.properties.get(path)?.items.as_deref()?)))
}

struct Collection {
    stream: RestStreamSpec,
    page: Value,
    limit: Option<PageLimit>,
}

impl Collection {
    fn from_get(
        document: &Value,
        path: &str,
        item: &Value,
        get: &Value,
        nested_budget: &mut usize,
    ) -> Result<Self> {
        // Charge expansions within this response, including repeated references in allOf.
        let mut resolver = Resolver {
            document,
            budget: SCHEMA_VISITS,
        };
        let response = resolver
            .response(get)?
            .ok_or(Invalid("no supported OpenAPI JSON response schema"))?;
        let (records_path, row) =
            collection(&response).ok_or(Invalid("OpenAPI response is not a collection"))?;
        let params = query_parameters(&resolver, item, get)?;
        let endpoint =
            Self::from_schema(path, &params, &response, records_path, row, nested_budget)?;
        endpoint.stream.validate(true)?;
        Ok(endpoint)
    }

    fn from_schema(
        path: &str,
        params: &Parameters<'_>,
        response: &Shape<'_>,
        records_path: &str,
        row: &Shape<'_>,
        nested_budget: &mut usize,
    ) -> Result<Self> {
        if row.properties.is_empty() {
            return Err(Invalid(
                "OpenAPI collection requires object item properties",
            ));
        }
        let name = snake_case(path.trim_end_matches('/').rsplit('/').next().unwrap_or(""));
        crate::spec::identifier(&name)
            .map_err(|_| Invalid("OpenAPI path has no valid stream name"))?;
        let limit = PageLimit::infer(params)?;
        let mut stream = RestStreamSpec {
            compat_view: Some(name.clone()),
            name,
            path: path.into(),
            records_path: records_path.into(),
            pagination: pagination(params, response, limit.as_ref()),
            ..Default::default()
        };
        let mut record = serde_json::Map::new();
        for (&key, shape) in &row.properties {
            // A dot is the v2 field-path separator and cannot address a literal property.
            if key.contains('.') {
                return Err(Invalid(
                    "OpenAPI property cannot be addressed as a REST field",
                ));
            }
            let column = snake_case(key);
            crate::spec::identifier(&column)?;
            if stream
                .column_types
                .insert(column.clone(), shape.column_type(&column))
                .is_some()
            {
                return Err(Invalid("OpenAPI column name collision"));
            }
            record.insert(key.into(), shape.sample(&column, nested_budget));
            stream.column_map.insert(key.into(), column);
        }
        let candidate = format!("{}_id", stream.name.trim_end_matches('s'));
        if let Some(key) = ["id", "uuid", &candidate, "key"].into_iter().find(|key| {
            matches!(
                stream.column_types.get(*key),
                Some(ColumnType::Bigint | ColumnType::Varchar)
            )
        }) {
            stream.primary_key.push(key.into());
        }
        stream.write_disposition = if stream.primary_key.is_empty() {
            WriteDisposition::Replace
        } else {
            WriteDisposition::Merge
        };
        stream.incremental = incremental(params, &stream)?;
        if stream.primary_key.is_empty() && stream.incremental.is_some() {
            return Err(Invalid(
                "OpenAPI incremental collection requires an identifiable primary key",
            ));
        }
        stream.projection = Some(ProjectionSpec {
            cursor_field: stream
                .incremental
                .as_ref()
                .map(|inc| stream.column_map[&inc.cursor_field].clone()),
        });
        for (&param, def) in params {
            if def["required"] == true {
                let bound = match &stream.pagination {
                    PaginationSpec::PageNumber {
                        page_param,
                        page_size_param,
                        ..
                    } => param == page_param || page_size_param.as_deref() == Some(param),
                    PaginationSpec::Offset {
                        offset_param,
                        limit_param,
                        ..
                    } => param == offset_param || param == limit_param,
                    _ => false,
                };
                if !bound {
                    let limit = limit
                        .as_ref()
                        .filter(|limit| limit.param == param)
                        .ok_or(Invalid("required OpenAPI query parameter cannot be bound"))?;
                    stream
                        .query_params
                        .insert(param.into(), limit.sync.to_string());
                }
            }
        }
        let page = if records_path.is_empty() {
            json!([record])
        } else {
            json!({(records_path): [record]})
        };
        Ok(Self {
            stream,
            page,
            limit,
        })
    }

    fn audit(&self) -> ErdEntityContract {
        let stream = &self.stream;
        ErdEntityContract {
            table_name: stream.name.clone(),
            compat_view: stream.name.clone(),
            primary_key: stream.primary_key.clone(),
            cursor_field: stream
                .projection
                .as_ref()
                .and_then(|p| p.cursor_field.clone()),
            foreign_keys: BTreeMap::new(),
            child_tables: Vec::new(),
            column_aliases: BTreeMap::new(),
            grain: format!("One record returned by GET {}.", stream.path),
            delete_semantics: if stream.primary_key.is_empty() {
                "Replace the snapshot on each complete sync."
            } else {
                "Merge retains records absent from later responses."
            }
            .into(),
            pii_columns: stream
                .column_types
                .keys()
                .filter(|name| {
                    name.split('_').any(|word| {
                        matches!(
                            word,
                            "email"
                                | "phone"
                                | "name"
                                | "address"
                                | "firstname"
                                | "lastname"
                                | "username"
                                | "surname"
                        )
                    })
                })
                .cloned()
                .collect(),
        }
    }

    fn probe_rank(&self) -> (u64, usize, &str) {
        (
            self.limit
                .as_ref()
                .map_or(u64::MAX, |limit| u64::from(limit.probe)),
            self.stream.column_map.len(),
            &self.stream.path,
        )
    }

    fn probe(&self) -> ProbeSpec {
        let mut query_params = self.stream.query_params.clone();
        if let Some(limit) = &self.limit {
            query_params.insert(limit.param.into(), limit.probe.to_string());
        }
        match &self.stream.pagination {
            PaginationSpec::PageNumber {
                page_param,
                start_page,
                ..
            } => {
                query_params.insert(page_param.clone(), start_page.to_string());
            }
            PaginationSpec::Offset {
                offset_param,
                start_offset,
                ..
            } => {
                query_params.insert(offset_param.clone(), start_offset.to_string());
            }
            _ => (),
        }
        ProbeSpec {
            path: self.stream.path.clone(),
            records_path: self.stream.records_path.clone(),
            query_params,
            ..Default::default()
        }
    }
}

/// Compile one bounded OpenAPI 3.0/3.1 document without contacting the API.
pub fn generate_openapi_pack(path: &Path, name: Option<&str>) -> Result<GeneratedPack> {
    generate_openapi_pack_with_views(path, name, CompatViewOptions::for_provider)
}

/// Choose compatibility schemas and dialect after resolving the connector name.
pub fn generate_openapi_pack_with_views(
    path: &Path,
    name: Option<&str>,
    view_options: impl FnOnce(&str) -> CompatViewOptions,
) -> Result<GeneratedPack> {
    let document = read_document(path)?;
    let version = document["openapi"]
        .as_str()
        .ok_or(Invalid("missing OpenAPI version"))?;
    if !version.starts_with("3.0.") && !version.starts_with("3.1.") {
        return Err(Invalid("expected OpenAPI version 3.0 or 3.1"));
    }
    let name = name.map(str::to_owned).unwrap_or_else(|| {
        snake_case(
            document
                .pointer("/info/title")
                .and_then(Value::as_str)
                .unwrap_or("openapi"),
        )
    });
    crate::spec::source_name(&name)?;
    let prefix = name.to_ascii_uppercase();
    let (base_url, vars) = server(&document, &prefix)?;
    let paths = document["paths"]
        .as_object()
        .ok_or(Invalid("missing OpenAPI paths"))?;
    let implicit = implicit_security(&document)?;
    let mut collections = Vec::new();
    let mut stream_names = BTreeSet::new();
    let mut skipped_endpoints = BTreeMap::new();
    let mut stream_bytes_left = MAX_SOURCE_BYTES;
    let mut nested_budget = SCHEMA_VISITS;
    let mut selected = None;
    let mut scopes = BTreeSet::new();
    for (path, item) in paths {
        let Some(get) = item.get("get") else { continue };
        if !path.starts_with('/') {
            return Err(Invalid("OpenAPI paths must start with a slash"));
        }
        crate::spec::validate_path(path)?;
        if item.get("servers").is_some() || get.get("servers").is_some() {
            return Err(Invalid("per-operation OpenAPI servers are unsupported"));
        }
        let security = security_requirement(&document, get, implicit)?;
        let scheme = security.map(|(name, _)| name);
        if selected
            .replace(scheme)
            .is_some_and(|previous| previous != scheme)
        {
            return Err(Invalid(
                "collections require different OpenAPI security schemes",
            ));
        }
        let required_scopes = security
            .into_iter()
            .flat_map(|(_, required)| required)
            .map(|value| {
                value
                    .as_str()
                    .filter(|s| {
                        !s.is_empty()
                            && s.bytes()
                                .all(|b| matches!(b, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))
                    })
                    .ok_or(Invalid("invalid OpenAPI scope name"))
            })
            .collect::<Result<Vec<_>>>()?;
        if path.contains(['{', '}']) {
            skipped_endpoints.insert(path.clone(), "OpenAPI path requires parameters".into());
            continue;
        }
        let mut sample_budget = nested_budget;
        match Collection::from_get(&document, path, item, get, &mut sample_budget) {
            Ok(endpoint) if stream_names.insert(endpoint.stream.name.clone()) => {
                // An individual stream takes at least this much space in the source.
                stream_bytes_left = stream_bytes_left
                    .checked_sub(crate::studio::pretty(&endpoint.stream)?.len())
                    .ok_or(SOURCE_TOO_LARGE)?;
                nested_budget = sample_budget;
                collections.push(endpoint);
                scopes.extend(required_scopes);
            }
            Ok(_) => {
                skipped_endpoints.insert(path.clone(), "OpenAPI stream name collision".into());
            }
            Err(Invalid(reason)) => {
                skipped_endpoints.insert(path.clone(), reason.into());
            }
            Err(error) => return Err(error),
        }
    }
    // Put the probe first so offline Studio serves its response envelope before replay.
    collections.sort_by(|a, b| a.probe_rank().cmp(&b.probe_rank()));
    let probe = collections
        .first()
        .ok_or(Invalid("no OpenAPI GET collection endpoints"))?
        .probe();
    let options = view_options(&name);
    // Each compatibility view has the same name as its source table.
    if options
        .view_schema
        .eq_ignore_ascii_case(&options.source_schema)
    {
        return Err(Invalid("OpenAPI view schema conflicts with source tables"));
    }
    let auth = authentication(&document, selected.flatten(), &prefix, &base_url, scopes)?;
    let mut spec = RestSourceSpec {
        schema: SOURCE_SCHEMA_V2.into(),
        name: name.clone(),
        base_url,
        vars,
        probe: Some(probe),
        auth,
        default_headers: BTreeMap::new(),
        compat_views: Some(CompatViewsSpec {
            enabled: true,
            view_schema: Some(options.view_schema.clone()),
        }),
        streams: Vec::new(),
    };
    let mut audit = ErdPackAudit {
        provider: name,
        fivetran_erd_baseline: String::new(),
        improvements: Vec::new(),
        entities: Vec::new(),
    };
    let mut fixtures = BTreeMap::new();
    for endpoint in collections {
        audit.entities.push(endpoint.audit());
        let stream = endpoint.stream;
        fixtures.insert(format!("{}_page1.json", stream.name), endpoint.page);
        if matches!(
            stream.pagination,
            PaginationSpec::PageNumber { page_size: 1, .. }
                | PaginationSpec::Offset { page_size: 1, .. }
        ) {
            let empty = if stream.records_path.is_empty() {
                json!([])
            } else {
                json!({(&stream.records_path):[]})
            };
            fixtures.insert(format!("{}_page2.json", stream.name), empty);
        }
        spec.streams.push(stream);
    }
    spec.validate()?;
    if crate::studio::pretty(&spec)?.len() > MAX_SOURCE_BYTES {
        return Err(SOURCE_TOO_LARGE);
    }
    let compat_views_sql = render_compat_views_sql(&spec, &audit, &options)?;
    Ok(GeneratedPack {
        spec,
        skipped_endpoints,
        fixtures,
        erd_audit: audit,
        compat_views_sql,
        compat_view_options: options,
    })
}

fn read_document(path: &Path) -> Result<Value> {
    use archway_data_core::{read_regular_file_bounded, refuse_symlink_components};
    refuse_symlink_components(path).map_err(|_| Invalid("unsafe OpenAPI path"))?;
    let bytes = read_regular_file_bounded(path, 2 * 1024 * 1024)
        .map_err(|_| Invalid("OpenAPI input must be a regular file of at most 2 MiB"))?;
    let text = std::str::from_utf8(&bytes).map_err(|_| Invalid("OpenAPI input must be UTF-8"))?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    if text.trim_start().starts_with(['{', '[']) {
        use archway_data_core::json_strict::{StrictJsonError, parse_unique_json};
        match parse_unique_json(text) {
            Ok(document) => return Ok(document),
            Err(StrictJsonError::DuplicateKey(_)) => {
                return Err(Invalid("duplicate OpenAPI JSON key"));
            }
            Err(_)
                if !matches!(
                    path.extension().and_then(|ext| ext.to_str()),
                    Some("yaml" | "yml")
                ) =>
            {
                return Err(Invalid("invalid OpenAPI JSON"));
            }
            Err(_) => (),
        }
    }
    yaml::parse(text).map_err(Invalid)
}

// Bounded single-document YAML, using the same block/flow subset as inventory migration.
mod yaml {
    use serde_json::{Map, Value};

    type Result<T> = std::result::Result<T, &'static str>;
    const INVALID: &str = "invalid or unsupported OpenAPI YAML";
    const LIMIT: &str = "OpenAPI YAML exceeds nesting or line limit";
    const MAX_DEPTH: usize = 32;

    #[derive(Clone, Copy)]
    struct Line<'a> {
        indent: usize,
        text: &'a str,
    }

    pub(super) fn parse(input: &str) -> Result<Value> {
        let mut lines = Vec::new();
        let mut started = false;
        let mut ended = false;
        let mut block_indent = None;
        for (number, raw) in input.lines().enumerate() {
            if number >= 32_768 {
                return Err(LIMIT);
            }
            let indent = raw.len() - raw.trim_start_matches(' ').len();
            // Ignore the body of block-style documentation.
            if block_indent.is_some_and(|n| indent > n || raw.trim().is_empty()) {
                continue;
            }
            block_indent = None;
            let (raw, _) = split(raw, '#')?;
            let text = raw.trim_matches(' ');
            if text.is_empty() {
                continue;
            }
            if ended || raw.chars().any(char::is_control) {
                return Err(INVALID);
            }
            if text == "---" && !started {
                started = true;
                continue;
            }
            started = true;
            if text == "..." {
                ended = true;
                continue;
            }
            if text == "---" {
                return Err(INVALID);
            }
            // Treat "- name: x" as a dash followed by an indented map.
            let mut line = if let Some(item) = text.strip_prefix("- ") {
                lines.push(Line { indent, text: "-" });
                let item = item.trim_start();
                Line {
                    indent: indent + text.len() - item.len(),
                    text: item,
                }
            } else {
                Line { indent, text }
            };
            if let (_, Some("|" | "|-" | "|+" | ">" | ">-" | ">+")) = split(line.text, ':')? {
                let (key, _) = split(line.text, ':')?;
                if !matches!(scalar(key)?.as_str(), "description" | "summary") {
                    return Err(INVALID);
                }
                block_indent = Some(line.indent);
                line.text = line.text.trim_end_matches(['|', '>', '-', '+', ' ']);
            }
            lines.push(line);
            if lines.len() > 32_768 {
                return Err(LIMIT);
            }
        }
        let mut rest = lines.as_slice();
        let value = block(&mut rest, 0)?;
        if !rest.is_empty() {
            return Err(INVALID);
        }
        Ok(value)
    }

    fn block(lines: &mut &[Line<'_>], depth: usize) -> Result<Value> {
        if depth > MAX_DEPTH {
            return Err(LIMIT);
        }
        let Line { indent, text } = *lines.first().ok_or(INVALID)?;
        if text == "-" {
            let mut items = Vec::new();
            while lines
                .first()
                .is_some_and(|l| l.indent == indent && l.text == "-")
            {
                *lines = &lines[1..];
                if lines.first().is_none_or(|l| l.indent <= indent) {
                    return Err(INVALID);
                }
                items.push(block(lines, depth + 1)?);
            }
            return Ok(Value::Array(items));
        }
        let mut map = Map::new();
        while let Some(line) = lines
            .first()
            .filter(|l| l.indent == indent && l.text != "-")
        {
            let (key, tail) = split(line.text, ':')?;
            *lines = &lines[1..];
            let Some(tail) = tail else {
                if !map.is_empty() {
                    return Err(INVALID);
                }
                return inline(key, depth);
            };
            let value = if !tail.is_empty() {
                inline(tail, depth + 1)?
            } else if lines
                .first()
                .is_some_and(|l| l.indent > indent || (l.indent == indent && l.text == "-"))
            {
                block(lines, depth + 1)?
            } else {
                Value::Null
            };
            insert(&mut map, key, value)?;
        }
        Ok(Value::Object(map))
    }

    fn insert(map: &mut Map<String, Value>, key: &str, value: Value) -> Result<()> {
        let key = scalar(key)?;
        if key.is_empty() || key == "<<" || map.insert(key, value).is_some() {
            return Err(INVALID);
        }
        Ok(())
    }

    fn inline(text: &str, depth: usize) -> Result<Value> {
        if depth > MAX_DEPTH {
            return Err(LIMIT);
        }
        let object = text.starts_with('{');
        if !object && !text.starts_with('[') {
            let value = scalar(text)?;
            return Ok(match text {
                "null" | "Null" | "NULL" | "~" => Value::Null,
                "true" | "True" | "TRUE" => Value::Bool(true),
                "false" | "False" | "FALSE" => Value::Bool(false),
                _ => text
                    .parse::<serde_json::Number>()
                    .map(Value::Number)
                    .unwrap_or(Value::String(value)),
            });
        }
        let mut rest = text[1..]
            .strip_suffix(if object { '}' } else { ']' })
            .ok_or(INVALID)?
            .trim();
        let mut fields = Map::new();
        let mut items = Vec::new();
        while !rest.is_empty() {
            let (item, more) = split(rest, ',')?;
            if object {
                let (key, tail) = split(item, ':')?;
                insert(&mut fields, key, inline(tail.ok_or(INVALID)?, depth + 1)?)?;
            } else {
                items.push(inline(item, depth + 1)?);
            }
            rest = more.unwrap_or_default();
        }
        Ok(if object {
            Value::Object(fields)
        } else {
            Value::Array(items)
        })
    }

    fn scalar(text: &str) -> Result<String> {
        if text.starts_with('"') {
            return serde_json::from_str(text).map_err(|_| INVALID);
        }
        if let Some(inner) = text.strip_prefix('\'') {
            let inner = inner.strip_suffix('\'').ok_or(INVALID)?;
            if inner.replace("''", "").contains('\'') {
                return Err(INVALID);
            }
            return Ok(inner.replace("''", "'"));
        }
        if text.is_empty()
            || text.starts_with(['&', '*', '!', '|', '>', '%', '?', '`', '@', '[', '{'])
            || text.contains(": ")
        {
            return Err(INVALID);
        }
        Ok(text.to_owned())
    }

    // Ignore delimiters inside quoted text and nested flow collections.
    fn split(text: &str, delim: char) -> Result<(&str, Option<&str>)> {
        let mut quote = None;
        let mut closing = Vec::new();
        let mut chars = text.char_indices().peekable();
        while let Some((i, ch)) = chars.next() {
            if let Some(q) = quote {
                if q == '"' && ch == '\\' {
                    chars.next().ok_or(INVALID)?;
                } else if ch == q {
                    if q == '\'' && chars.next_if(|(_, c)| *c == q).is_some() {
                        continue;
                    }
                    quote = None;
                }
                continue;
            }
            if ch == delim && closing.is_empty() {
                let before = &text[..i];
                let after = &text[i + 1..];
                if (ch != '#' || before.is_empty() || before.ends_with(' '))
                    && (ch != ':'
                        || after.is_empty()
                        || after.starts_with(' ')
                        || before.ends_with(['"', '\'']))
                {
                    return Ok((before.trim_end_matches(' '), Some(after.trim())));
                }
            }
            match ch {
                '"' | '\'' if i == 0 || text[..i].ends_with([' ', ',', '[', '{', ':']) => {
                    quote = Some(ch)
                }
                '[' => closing.push(']'),
                '{' => closing.push('}'),
                ']' | '}' if closing.pop() != Some(ch) => return Err(INVALID),
                _ => {}
            }
            if closing.len() > MAX_DEPTH {
                return Err(LIMIT);
            }
        }
        if quote.is_some() || !closing.is_empty() {
            return Err(INVALID);
        }
        Ok((text.trim_end_matches(' '), None))
    }
}
