use std::{borrow::Cow, collections::BTreeMap};

use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use reqwest::header::{HeaderMap, LINK};
use serde_json::Value;
use url::Url;

use crate::{
    CursorLocation, PaginationSpec,
    RestError::{Invalid, Response},
    RestStreamSpec, Result,
    spec::{field, placeholder, scalar},
};

pub(crate) struct Page {
    pub url: Url,
    pub body: Option<Value>,
}

type Variables = BTreeMap<String, Value>;

/// Incremental bounds for one request sequence. `end` is set only for a backfill date
/// window and is formatted like the stream's cursor.
#[derive(Clone, Copy, Default)]
pub(crate) struct Bounds<'a> {
    pub start: Option<&'a str>,
    pub end: Option<&'a str>,
}

/// Query parameter for the exclusive upper bound matching a lower-bound parameter.
/// `_max` parameters are inclusive, so the record filter drops the boundary instant.
fn upper_param(lower: &str) -> Option<String> {
    [("[gte]", "[lt]"), ("[gt]", "[lt]"), ("_min", "_max")]
        .into_iter()
        .find_map(|(lo, hi)| Some(format!("{}{hi}", lower.strip_suffix(lo)?)))
}

/// A window starts at midnight inclusive, so a strict `[gt]` lower bound becomes `[gte]`.
fn inclusive_param(lower: &str) -> Cow<'_, str> {
    match lower.strip_suffix("[gt]") {
        Some(head) => Cow::Owned(format!("{head}[gte]")),
        None => Cow::Borrowed(lower),
    }
}

/// Rewrite each `field:>since` search term to `field:>=since field:<end` (Shopify search
/// syntax), so a window is the half-open interval `[start, end)`.
fn bound_search(value: &mut Value, token: &str, end_token: &str) {
    match value {
        Value::Array(items) => items
            .iter_mut()
            .for_each(|v| bound_search(v, token, end_token)),
        Value::Object(obj) => obj
            .values_mut()
            .for_each(|v| bound_search(v, token, end_token)),
        Value::String(text) => {
            let mut out = String::new();
            let mut rest = text.as_str();
            while let Some(at) = rest.find(token) {
                let (head, tail) = rest.split_at(at + token.len());
                out.push_str(head);
                rest = tail;
                let term = &head[..at];
                let strict = !term.ends_with(":>=") && term.ends_with(":>");
                let Some(term) = term.strip_suffix(":>=").or_else(|| term.strip_suffix(":>"))
                else {
                    continue;
                };
                if strict {
                    out.truncate(out.len() - token.len() - 1);
                    out.push_str(">=");
                    out.push_str(token);
                }
                let field = term
                    .rsplit(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '('))
                    .next()
                    .unwrap_or_default();
                if !field.is_empty() && !rest.contains(&format!("{field}:<")) {
                    out.push_str(&format!(" {field}:<{end_token}"));
                }
            }
            out.push_str(rest);
            *text = out;
        }
        _ => (),
    }
}

/// Rewrite a Klaviyo-style `greater-than(field,value)` or `greater-or-equal(field,value)`
/// filter to the half-open `and(greater-or-equal(field,start),less-than(field,end))`.
fn bound_filter(filter: &str, end: &str) -> Option<String> {
    let args = filter
        .strip_prefix("greater-or-equal(")
        .or_else(|| filter.strip_prefix("greater-than("))?;
    let (field, _) = args.split_once(',')?;
    Some(format!(
        "and(greater-or-equal({args},less-than({field},{end}))"
    ))
}

pub(crate) fn endpoint(base: &str, path: &str) -> Result<Url> {
    Url::parse(&format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    ))
    .map_err(|_| Invalid("endpoint"))
}

fn substitute(text: &str, token: &str, replacement: &str) -> String {
    text.replace(&format!("{{{token}}}"), token)
        .replace(token, replacement)
}

pub(crate) fn substitute_path(path: &str, token: &str, value: &str) -> Result<String> {
    const ENCODE: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    let path = substitute(path, token, &utf8_percent_encode(value, ENCODE).to_string());
    if path.split('/').any(|segment| {
        matches!(
            percent_decode_str(segment).decode_utf8().as_deref(),
            Ok("." | "..")
        )
    }) {
        return Err(Response("invalid path segment"));
    }
    Ok(path)
}

fn render(value: &mut Value, vars: &Variables, parent_token: Option<&str>) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(|v| render(v, vars, parent_token)),
        Value::Object(obj) => obj.values_mut().for_each(|v| render(v, vars, parent_token)),
        Value::String(text) => {
            // Normalize the parent template before binding any values. IDs and cursors are opaque.
            if let Some(token) = parent_token {
                *text = substitute(text, token, &format!("{{{token}}}"));
            }
            if let Some(replacement) = vars.get(text) {
                *value = replacement.clone();
                return;
            }
            let mut rest = text.as_str();
            let mut out = String::new();
            while let Some((prefix, tail)) = rest.split_once("{{") {
                let Some((key, suffix)) = tail.split_once("}}") else {
                    break;
                };
                out.push_str(prefix);
                let key = placeholder(key);
                match vars.get(&key) {
                    Some(Value::Null) => (),
                    Some(v) => out.push_str(&scalar(v).unwrap_or_default()),
                    None => out.push_str(&key),
                }
                rest = suffix;
            }
            out.push_str(rest);
            *text = out;
        }
        _ => (),
    }
}

pub(crate) fn poll_body(job: &crate::AsyncJobSpec, id: &str) -> Result<Option<Value>> {
    let mut body = job.poll_body.clone();
    if let Some(value) = &mut body {
        let vars = Variables::from([(placeholder("job_id"), Value::from(id))]);
        render(value, &vars, None);
        crate::spec::read_only_query(value)?;
    }
    Ok(body)
}

fn bind(
    stream: &RestStreamSpec,
    query: &mut BTreeMap<String, String>,
    vars: &mut Variables,
    location: CursorLocation,
    name: &str,
    value: Option<&str>,
) -> Result<()> {
    match location {
        CursorLocation::QueryParam => {
            if let Some(v) = value {
                query.insert(name.to_owned(), v.to_owned());
            }
        }
        CursorLocation::JsonBodyPlaceholder => {
            vars.insert(stream.body_key(name)?, Value::from(value));
        }
    }
    Ok(())
}

impl Page {
    pub fn new(
        base: &str,
        stream: &RestStreamSpec,
        bounds: Bounds<'_>,
        index: u32,
        cursor: Option<&str>,
        parent: Option<&Value>,
    ) -> Result<Self> {
        let resume = bounds.start;
        let (path, mut body) = match &stream.async_job {
            Some(job) => (&job.submit_path, job.submit_body.clone()),
            None => (&stream.path, stream.body.clone()),
        };
        let mut query = stream.request_query();
        let mut vars = Variables::new();
        let mut parent_token = None;
        let mut url = if let (Some(spec), Some(key)) = (&stream.parent_stream, parent) {
            let raw = scalar(key).ok_or(Response("invalid parent key"))?;
            let token = format!("{{{}}}", spec.placeholder);
            for value in query.values_mut() {
                *value = substitute(value, &token, &raw);
            }
            vars.insert(placeholder(&spec.placeholder), key.clone());
            let rendered = substitute_path(path, &token, &raw)?;
            parent_token = Some(token);
            endpoint(base, &rendered)?
        } else {
            endpoint(base, path)?
        };
        if let Some(i) = &stream.incremental
            && !(cursor.is_some()
                && stream.pagination.omit_incremental_on_next_page()
                && i.cursor_location == CursorLocation::QueryParam)
        {
            let formatted = i
                .cursor_template
                .as_ref()
                .zip(resume)
                .map(|(template, value)| template.replace("{{cursor}}", value));
            let lower = formatted.as_deref().or(resume);
            match (bounds.end, i.cursor_location) {
                (Some(end), CursorLocation::QueryParam) => {
                    let closed = lower
                        .zip(i.cursor_template.as_ref())
                        .and_then(|(v, _)| bound_filter(v, end));
                    let param = match closed {
                        Some(_) => Cow::Borrowed(i.cursor_param.as_str()),
                        None => inclusive_param(&i.cursor_param),
                    };
                    bind(
                        stream,
                        &mut query,
                        &mut vars,
                        i.cursor_location,
                        &param,
                        closed.as_deref().or(lower),
                    )?;
                    if closed.is_none()
                        && let Some(upper) = upper_param(&i.cursor_param)
                    {
                        query.entry(upper).or_insert_with(|| end.to_owned());
                    }
                }
                (Some(_), CursorLocation::JsonBodyPlaceholder) => {
                    let token = stream.body_key(&i.cursor_param)?;
                    if let Some(value) = &mut body {
                        bound_search(value, &token, &placeholder("window_end"));
                    }
                    bind(
                        stream,
                        &mut query,
                        &mut vars,
                        i.cursor_location,
                        &i.cursor_param,
                        lower,
                    )?;
                }
                (None, _) => bind(
                    stream,
                    &mut query,
                    &mut vars,
                    i.cursor_location,
                    &i.cursor_param,
                    lower,
                )?,
            }
        }
        if let (Some(start), Some(end)) = (bounds.start, bounds.end) {
            for (token, value) in [("window_start", start), ("window_end", end)] {
                let key = placeholder(token);
                for param in query.values_mut() {
                    *param = param.replace(&key, value);
                }
                vars.insert(key, Value::from(value));
            }
        }
        let mut numeric = |key: Option<&String>, token: &str, n: u64| {
            if let Some(key) = key {
                query.insert(key.clone(), n.to_string());
            }
            vars.insert(placeholder(token), Value::from(n));
        };
        match &stream.pagination {
            PaginationSpec::Stripe => {
                if let Some(id) = cursor {
                    query.insert("starting_after".into(), id.into());
                }
            }
            PaginationSpec::Cursor {
                param, location, ..
            } => bind(stream, &mut query, &mut vars, *location, param, cursor)?,
            PaginationSpec::Offset {
                offset_param,
                limit_param,
                page_size,
                start_offset,
            } => {
                let offset = start_offset
                    .checked_add(u64::from(index) * u64::from(*page_size))
                    .ok_or(Invalid("offset overflow"))?;
                let in_body = stream.projection.is_some()
                    && body.as_ref().is_some_and(|b| {
                        b.get(offset_param) == Some(&Value::from("{{offset}}"))
                            && b.get(limit_param) == Some(&Value::from("{{limit}}"))
                    });
                numeric((!in_body).then_some(offset_param), "offset", offset);
                numeric(
                    (!in_body).then_some(limit_param),
                    "limit",
                    (*page_size).into(),
                );
            }
            PaginationSpec::PageNumber {
                page_param,
                page_size_param,
                page_size,
                start_page,
            } => {
                numeric(
                    Some(page_param),
                    "page",
                    u64::from(*start_page) + u64::from(index),
                );
                numeric(page_size_param.as_ref(), "limit", (*page_size).into());
            }
            _ => (),
        }
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        if let Some(value) = &mut body {
            if stream.projection.is_some()
                && cursor.is_none()
                && let PaginationSpec::Cursor {
                    param,
                    location: CursorLocation::JsonBodyPlaceholder,
                    ..
                } = &stream.pagination
                && let Some(obj) = value.as_object_mut()
                && obj.get(param) == Some(&Value::from(placeholder(param)))
            {
                obj.remove(param);
            }
            render(value, &vars, parent_token.as_deref());
            if stream.async_job.is_some() {
                crate::spec::validate_submit_body(value)?;
            } else {
                crate::spec::read_only_query(value)?;
            }
        }
        Ok(Self { url, body })
    }

    pub fn next(
        &self,
        base: &str,
        stream: &RestStreamSpec,
        bounds: Bounds<'_>,
        index: u32,
        reply: &Reply,
        parent: Option<&Value>,
    ) -> Result<Option<Self>> {
        let follow = |link: &str| {
            let url = self
                .url
                .join(link)
                .map_err(|_| Response("invalid next link"))?;
            if url.origin() != self.url.origin() {
                return Err(Response("cross-origin pagination"));
            }
            Ok(Self {
                url,
                body: self.body.clone(),
            })
        };
        let next = match &stream.pagination {
            PaginationSpec::None => None,
            PaginationSpec::Stripe => {
                if reply
                    .json
                    .get("has_more")
                    .and_then(Value::as_bool)
                    .ok_or(Response("missing list pagination flag"))?
                {
                    let id = reply
                        .records
                        .last()
                        .and_then(|row| row.get("id"))
                        .and_then(Value::as_str)
                        .ok_or(Response("missing last object ID"))?;
                    Some(Self::new(base, stream, bounds, index, Some(id), parent)?)
                } else {
                    None
                }
            }
            PaginationSpec::NextLink { .. }
                if stream.projection.is_some()
                    && reply.json.pointer("/meta/has_more") == Some(&Value::Bool(false)) =>
            {
                None
            }
            PaginationSpec::Cursor { next_path, .. } => {
                // A GraphQL connection states whether more pages exist. Without that flag a
                // partial reply looks complete and lets `replace_by_parent` delete children.
                let page_info = next_path.strip_suffix(".endCursor");
                if let Some(info) = page_info {
                    match field(&reply.json, info, reply.v2).and_then(|i| i.get("hasNextPage")) {
                        Some(Value::Bool(false)) => return Ok(None),
                        Some(Value::Bool(true)) => {}
                        _ => return Err(Response("missing pagination pageInfo.hasNextPage")),
                    }
                }
                let token = match field(&reply.json, next_path, reply.v2) {
                    None | Some(Value::Null) => None,
                    Some(value) => Some(scalar(value).ok_or(Response("invalid page cursor"))?),
                }
                .filter(|token| !token.is_empty());
                // Stopping here would mark unfetched pages as removed upstream.
                let Some(token) = token else {
                    if page_info.is_some() {
                        return Err(Response("missing cursor for the next page"));
                    }
                    return Ok(None);
                };
                Some(Self::new(
                    base,
                    stream,
                    bounds,
                    index,
                    Some(&token),
                    parent,
                )?)
            }
            PaginationSpec::LinkHeader { rel } => {
                link_header(&reply.headers, rel)?.map(follow).transpose()?
            }
            PaginationSpec::NextLink { link_path } => match field(&reply.json, link_path, reply.v2)
            {
                None | Some(Value::Null) => None,
                Some(Value::String(link)) if link.is_empty() => None,
                Some(Value::String(link)) => Some(follow(link)?),
                _ => return Err(Response("invalid next link")),
            },
            PaginationSpec::Offset { page_size, .. }
            | PaginationSpec::PageNumber { page_size, .. } => {
                if reply.records.len() < *page_size as usize {
                    return Ok(None);
                }
                Some(Self::new(base, stream, bounds, index, None, parent)?)
            }
        };
        if next
            .as_ref()
            .is_some_and(|p| p.url == self.url && p.body == self.body)
        {
            return Err(Response("pagination did not advance"));
        }
        Ok(next)
    }
}

/// Classify a GraphQL `errors` value by its `extensions.code` values against a static
/// allowlist. Returns a fixed label, never a message, so no raw response text or customer
/// data reaches the error. Only errors that all carry one allowlisted code get its label.
fn graphql_error_class(errors: &Value) -> &'static str {
    let codes: Option<Vec<&str>> = errors.as_array().and_then(|errors| {
        errors
            .iter()
            .map(|error| error.pointer("/extensions/code").and_then(Value::as_str))
            .collect()
    });
    let all = |allowed: &[&str]| {
        codes.as_ref().is_some_and(|codes| {
            !codes.is_empty()
                && codes
                    .iter()
                    .all(|code| allowed.iter().any(|name| code.eq_ignore_ascii_case(name)))
        })
    };
    if all(&["ACCESS_DENIED"]) {
        "GraphQL ACCESS_DENIED"
    } else if all(&["THROTTLED", "RATELIMITED", "RATE_LIMITED"]) {
        "GraphQL THROTTLED"
    } else {
        "API returned errors"
    }
}

pub(crate) struct Reply {
    headers: HeaderMap,
    json: Value,
    v2: bool,
    pub records: Vec<Value>,
    pub truncated: bool,
}

impl Reply {
    pub fn property_timezone(&self) -> Result<Option<&str>> {
        self.json
            .pointer("/metadata/timeZone")
            .map(|z| z.as_str().ok_or(Response("invalid property timezone")))
            .transpose()
    }

    pub fn extract(headers: HeaderMap, mut json: Value, path: &str, v2: bool) -> Result<Self> {
        if crate::http::has_errors(&json) {
            return Err(Response(graphql_error_class(&json["errors"])));
        }
        if json
            .get("code")
            .and_then(Value::as_i64)
            .is_some_and(|n| n != 0 && path == "data.list")
        {
            return Err(Response("API returned errors"));
        }
        // Klaviyo can omit the JSON:API sideload on pages with no campaign audiences.
        if v2
            && path == "included"
            && json.get("included").is_none()
            && json
                .get("data")
                .and_then(Value::as_array)
                .is_some_and(|data| {
                    if data.is_empty() {
                        return json["links"].get("next").is_some();
                    }
                    data.iter()
                        .all(|row| row["type"] == "campaign" && row["id"].is_string())
                })
        {
            json["included"] = Value::Array(Vec::new());
        }
        let mut records = &mut json;
        if !path.is_empty() {
            for part in path.split('.') {
                records = match records {
                    Value::Array(items) if v2 => part
                        .parse::<usize>()
                        .ok()
                        .and_then(|index| items.get_mut(index)),
                    Value::Object(object) => object.get_mut(part),
                    _ => None,
                }
                .ok_or(Response("missing records path"))?;
            }
        }
        let Value::Array(records) = records.take() else {
            return Err(Response("expected array"));
        };
        if !records.iter().all(Value::is_object) {
            return Err(Response("expected record objects"));
        }
        Ok(Self {
            headers,
            json,
            v2,
            records,
            truncated: false,
        })
    }
}

fn link_header<'a>(headers: &'a HeaderMap, rel: &str) -> Result<Option<&'a str>> {
    for value in headers.get_all(LINK) {
        let mut remaining = value
            .to_str()
            .map_err(|_| Response("invalid Link header"))?;
        while let Some(link) = remaining.trim_start().strip_prefix('<') {
            let (url, params) = link
                .split_once('>')
                .ok_or(Response("invalid Link target"))?;
            let mut quoted = false;
            let mut escaped = false;
            let end = params
                .find(|c| {
                    if escaped {
                        escaped = false
                    } else if quoted && c == '\\' {
                        escaped = true
                    } else if c == '"' {
                        quoted = !quoted
                    } else if !quoted && c == ',' {
                        return true;
                    }
                    false
                })
                .unwrap_or(params.len());
            for param in params[..end].split(';') {
                if let Some((key, value)) = param.split_once('=')
                    && key.trim().eq_ignore_ascii_case("rel")
                    && value
                        .trim()
                        .trim_matches('"')
                        .split_ascii_whitespace()
                        .any(|s| s.eq_ignore_ascii_case(rel))
                {
                    return Ok(Some(url));
                }
            }
            remaining = params[end..].trim_start_matches(',');
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{Bounds, Page, Reply};
    use crate::{CursorFormat, CursorLocation, HttpMethod, IncrementalSpec, RestStreamSpec};

    fn stream(param: &str, location: CursorLocation, template: Option<&str>) -> RestStreamSpec {
        RestStreamSpec {
            name: "items".into(),
            path: "/items".into(),
            incremental: Some(IncrementalSpec {
                cursor_field: "updated".into(),
                cursor_param: param.into(),
                cursor_template: template.map(str::to_owned),
                cursor_location: location,
                cursor_format: CursorFormat::Iso8601,
                lookback_seconds: 0,
                initial_value: None,
            }),
            ..Default::default()
        }
    }

    const WINDOW: Bounds<'static> = Bounds {
        start: Some("LO"),
        end: Some("HI"),
    };

    fn query(stream: &RestStreamSpec, bounds: Bounds<'_>) -> Vec<(String, String)> {
        let page = Page::new("https://api.example.com", stream, bounds, 0, None, None).unwrap();
        page.url.query_pairs().into_owned().collect()
    }

    #[test]
    fn backfill_windows_add_the_matching_upper_bound() {
        let q = CursorLocation::QueryParam;
        for (lower, sent, upper) in [
            ("created[gte]", "created[gte]", "created[lt]"),
            // A strict lower bound would drop records at exactly midnight.
            (
                "last_edit.time[gt]",
                "last_edit.time[gte]",
                "last_edit.time[lt]",
            ),
            ("updated_at_min", "updated_at_min", "updated_at_max"),
        ] {
            let pairs = query(&stream(lower, q, None), WINDOW);
            assert!(pairs.contains(&(sent.into(), "LO".into())), "{pairs:?}");
            assert!(!pairs.iter().any(|(k, _)| k == lower && lower != sent));
            assert!(pairs.contains(&(upper.into(), "HI".into())), "{pairs:?}");
            // Regular syncs never add an upper bound.
            let open = query(
                &stream(lower, q, None),
                Bounds {
                    start: Some("LO"),
                    end: None,
                },
            );
            assert_eq!(open, [(lower.to_owned(), "LO".to_owned())]);
        }
        // An operator-pinned upper bound wins.
        let mut pinned = stream("updated_at_min", q, None);
        pinned
            .query_params
            .insert("updated_at_max".into(), "FIXED".into());
        assert!(query(&pinned, WINDOW).contains(&("updated_at_max".into(), "FIXED".into())));
        // Unknown parameter shapes rely on record filtering only.
        assert_eq!(
            query(&stream("since", q, None), WINDOW),
            [("since".into(), "LO".into())]
        );
    }

    #[test]
    fn klaviyo_campaign_without_sideloaded_audiences_has_no_rows() {
        let page = json!({"data":[{"type":"campaign","id":"c"}],"links":{"next":"/page2"}});
        let reply = Reply::extract(Default::default(), page.clone(), "included", true).unwrap();
        assert!(reply.records.is_empty());
        assert_eq!(reply.json["links"]["next"], "/page2");

        let empty = json!({"data":[],"links":{"next":null}});
        assert!(
            Reply::extract(Default::default(), empty, "included", true)
                .unwrap()
                .records
                .is_empty()
        );
        for invalid in [
            json!({}),
            json!({"data":[]}),
            json!({"data":[{"id":"other"}]}),
            json!({"data":[],"included":null}),
            json!({"data":[],"included":{}}),
            json!({"data":[],"errors":[{"status":"403"}]}),
        ] {
            assert!(Reply::extract(Default::default(), invalid, "included", true).is_err());
        }
        assert!(Reply::extract(Default::default(), page.clone(), "other", true).is_err());
        assert!(Reply::extract(Default::default(), page, "included", false).is_err());
    }

    #[test]
    fn klaviyo_filters_become_half_open() {
        // `greater-than` would drop a profile updated at exactly midnight.
        for op in ["greater-or-equal", "greater-than"] {
            let s = stream(
                "filter",
                CursorLocation::QueryParam,
                Some(&format!("{op}(updated,{{{{cursor}}}})")),
            );
            assert_eq!(
                query(&s, WINDOW),
                [(
                    "filter".into(),
                    "and(greater-or-equal(updated,LO),less-than(updated,HI))".into()
                )]
            );
        }
    }

    #[test]
    fn graphql_search_terms_and_window_variables_are_bound() {
        let mut s = stream("since", CursorLocation::JsonBodyPlaceholder, None);
        s.method = HttpMethod::Post;
        s.body = Some(json!({
            "query": "{ orders(query: \"status:any updated_at:>={{since}}\") { id } }",
            "variables": {"from": "{{window_start}}", "to": "{{window_end}}"}
        }));
        let page = Page::new("https://api.example.com", &s, WINDOW, 0, None, None).unwrap();
        let body = page.body.unwrap();
        assert_eq!(
            body["query"],
            "{ orders(query: \"status:any updated_at:>=LO updated_at:<HI\") { id } }"
        );
        assert_eq!(body["variables"], json!({"from": "LO", "to": "HI"}));
        let mut strict = s.clone();
        strict.body = Some(json!({"query": "{ orders(query: \"created_at:>{{since}}\") { id } }"}));
        let page = Page::new("https://api.example.com", &strict, WINDOW, 0, None, None).unwrap();
        assert_eq!(
            page.body.unwrap()["query"],
            "{ orders(query: \"created_at:>=LO created_at:<HI\") { id } }"
        );
        let open = Page::new(
            "https://api.example.com",
            &s,
            Bounds {
                start: Some("LO"),
                end: None,
            },
            0,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            open.body.unwrap()["query"],
            "{ orders(query: \"status:any updated_at:>=LO\") { id } }"
        );
    }
}
