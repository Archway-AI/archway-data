//! Typed tenant settings for version 2 REST templates.
use std::collections::BTreeMap;

use reqwest::header::HeaderValue;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{AuthSpec, RestError::Invalid, RestSourceSpec, Result, spec::identifier};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceVarSpec {
    pub env: String,
    #[serde(default = "default_true")]
    pub required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub example: Option<String>,
    #[serde(default)]
    pub format: VarFormat,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub normalizers: Vec<VarNormalizer>,
    #[serde(default)]
    pub secret: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VarFormat {
    Hostname,
    Digits,
    PrefixedDigits,
    #[default]
    PathSegment,
    EncodedPathSegment,
    HeaderValue,
    ApiVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VarNormalizer {
    Trim,
    StripHttps,
    StripTrailingSlash,
    StripDashes,
    EnsurePrefix(String),
    StripPrefix(String),
    Lowercase,
}

fn valid_path_segment(value: &str, encoded: bool) -> bool {
    if matches!(value, "" | "." | "..") {
        return false;
    }
    let mut bytes = value.as_bytes();
    while !bytes.is_empty() {
        bytes = match bytes {
            [b'%', hi, lo, rest @ ..]
                if encoded && hi.is_ascii_hexdigit() && lo.is_ascii_hexdigit() =>
            {
                rest
            }
            [b, rest @ ..]
                if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'~') =>
            {
                rest
            }
            _ => return false,
        };
    }
    true
}

impl SourceVarSpec {
    fn normalize(&self, raw: &str) -> Result<String> {
        let mut value = raw.to_owned();
        for normalizer in &self.normalizers {
            match normalizer {
                VarNormalizer::Trim => value = value.trim().to_owned(),
                VarNormalizer::StripHttps => {
                    if let Some(rest) = value.strip_prefix("https://") {
                        value = rest.to_owned();
                    }
                }
                VarNormalizer::StripTrailingSlash => {
                    value.truncate(value.trim_end_matches('/').len())
                }
                VarNormalizer::StripDashes => value.retain(|c| c != '-'),
                VarNormalizer::EnsurePrefix(prefix) => {
                    if !value.starts_with(prefix) {
                        value.insert_str(0, prefix);
                    }
                }
                VarNormalizer::StripPrefix(prefix) => {
                    if let Some(rest) = value.strip_prefix(prefix) {
                        value = rest.to_owned();
                    }
                }
                VarNormalizer::Lowercase => value.make_ascii_lowercase(),
            }
        }
        fn digits(s: &str) -> bool {
            !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
        }
        let valid = match self.format {
            VarFormat::Hostname => {
                value.len() <= 253
                    && value.split('.').all(|label| {
                        !label.is_empty()
                            && label.len() <= 63
                            && !label.starts_with('-')
                            && !label.ends_with('-')
                            && label
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                    })
            }
            VarFormat::Digits => digits(&value),
            VarFormat::PrefixedDigits => {
                let i = value
                    .find(|c: char| c.is_ascii_digit())
                    .unwrap_or(value.len());
                let (prefix, suffix) = value.split_at(i);
                prefix.starts_with(|c: char| c.is_ascii_alphabetic())
                    && prefix
                        .bytes()
                        .all(|b| b.is_ascii_alphabetic() || matches!(b, b'_' | b'-'))
                    && digits(suffix)
            }
            VarFormat::PathSegment => valid_path_segment(&value, false),
            VarFormat::EncodedPathSegment => valid_path_segment(&value, true),
            VarFormat::HeaderValue => {
                !value.trim().is_empty() && HeaderValue::from_str(&value).is_ok()
            }
            VarFormat::ApiVersion => value
                .strip_prefix('v')
                .unwrap_or(&value)
                .split(['.', '-'])
                .all(digits),
        };
        if valid && !value.contains("{{") && !value.contains(char::is_control) {
            Ok(value)
        } else {
            Err(Invalid("source variable value"))
        }
    }

    fn sample(&self) -> &str {
        self.example
            .as_deref()
            .or(self.default.as_deref())
            .unwrap_or_else(|| match self.format {
                VarFormat::Hostname => "example.com",
                VarFormat::Digits => "12345",
                VarFormat::PrefixedDigits
                    if self
                        .normalizers
                        .iter()
                        .any(|n| matches!(n, VarNormalizer::EnsurePrefix(_))) =>
                {
                    "12345"
                }
                VarFormat::PrefixedDigits => "act_12345",
                VarFormat::ApiVersion => "v1",
                VarFormat::PathSegment | VarFormat::EncodedPathSegment | VarFormat::HeaderValue => {
                    "example"
                }
            })
    }

    fn value(&self, env: &BTreeMap<String, String>) -> Result<Option<String>> {
        let raw = env
            .get(&self.env)
            .map(String::as_str)
            .filter(|v| !v.trim().is_empty())
            .or(self.default.as_deref());
        match raw {
            Some(raw) => self.normalize(raw).map(Some),
            None if self.required => Err(Invalid("missing required source variable")),
            None => Ok(None),
        }
    }
}

pub(crate) fn secret_env(
    spec: &RestSourceSpec,
    env: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut secrets: BTreeMap<_, _> = spec
        .secret_env_names()
        .into_iter()
        .chain(spec.optional_env_names())
        .filter_map(|key| env.get(key).map(|v| (key.to_owned(), v.clone())))
        .collect();
    // Keep both representations for scrubbing. A dotted key cannot be a credential env name.
    for (name, var) in &spec.vars {
        if var.secret
            && let Some(value) = var.value(env)?
        {
            if env.get(&var.env).is_none_or(|v| v.trim().is_empty())
                && let Some(raw) = &var.default
            {
                secrets.insert(format!("var.{name}.default"), raw.clone());
            }
            secrets.insert(format!("var.{name}"), value);
        }
    }
    Ok(secrets)
}

pub(crate) fn sample_env(spec: &RestSourceSpec) -> BTreeMap<String, String> {
    spec.vars
        .values()
        .map(|var| (var.env.clone(), var.sample().to_owned()))
        .collect()
}

struct Variables(BTreeMap<String, Option<String>>);

impl Variables {
    // Return false when an optional variable is unset. Only header values may be dropped.
    fn substitute(&self, text: &mut String) -> Result<bool> {
        const START: &str = "{{var.";
        if !text.contains(START) {
            return Ok(true);
        }
        let mut remaining = text.as_str();
        let mut result = String::new();
        let mut present = true;
        while let Some((before, tail)) = remaining.split_once(START) {
            let (name, after) = tail
                .split_once("}}")
                .ok_or(Invalid("unclosed source variable"))?;
            result.push_str(before);
            match self.0.get(name).ok_or(Invalid("unknown source variable"))? {
                Some(value) => result.push_str(value),
                None => present = false,
            }
            remaining = after;
        }
        result.push_str(remaining);
        *text = result;
        Ok(present)
    }

    fn required(&self, text: &mut String) -> Result<()> {
        if self.substitute(text)? {
            Ok(())
        } else {
            Err(Invalid("unset source variable outside a header"))
        }
    }

    fn headers(&self, headers: &mut BTreeMap<String, String>) -> Result<()> {
        for (key, mut value) in std::mem::take(headers) {
            if self.substitute(&mut value)? {
                headers.insert(key, value);
            }
        }
        Ok(())
    }

    fn query(&self, params: &mut BTreeMap<String, String>) -> Result<()> {
        for (mut key, mut value) in std::mem::take(params) {
            self.required(&mut key)?;
            self.required(&mut value)?;
            if params.insert(key, value).is_some() {
                return Err(Invalid("duplicate resolved query key"));
            }
        }
        Ok(())
    }

    fn body(&self, json: &mut Value) -> Result<()> {
        match json {
            Value::String(text) => self.required(text)?,
            Value::Array(items) => items.iter_mut().try_for_each(|item| self.body(item))?,
            Value::Object(map) => {
                for (mut key, mut value) in std::mem::take(map) {
                    self.required(&mut key)?;
                    self.body(&mut value)?;
                    if map.insert(key, value).is_some() {
                        return Err(Invalid("duplicate resolved body key"));
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }
}

pub(crate) fn resolve(
    spec: &RestSourceSpec,
    env: Option<&BTreeMap<String, String>>,
) -> Result<RestSourceSpec> {
    let mut values = BTreeMap::new();
    for (name, var) in &spec.vars {
        identifier(name)?;
        archway_data_core::validate_env_var_name(&var.env)
            .map_err(|_| Invalid("source variable environment name"))?;
        for raw in var.example.iter().chain(&var.default) {
            var.normalize(raw)?;
        }
        let value = match env {
            Some(env) => var.value(env)?,
            None => Some(var.normalize(var.sample())?),
        };
        values.insert(name.clone(), value);
    }
    let vars = Variables(values);
    let mut out = spec.clone();
    vars.required(&mut out.base_url)?;
    if let AuthSpec::OAuth2ClientCredentials { token_url, .. }
    | AuthSpec::OAuth2RefreshToken { token_url, .. } = &mut out.auth
    {
        vars.required(token_url)?;
    }
    vars.headers(&mut out.default_headers)?;
    if let Some(probe) = &mut out.probe {
        vars.required(&mut probe.path)?;
        vars.query(&mut probe.query_params)?;
        if let Some(body) = &mut probe.body {
            vars.body(body)?;
        }
    }
    for stream in &mut out.streams {
        vars.required(&mut stream.path)?;
        vars.headers(&mut stream.headers)?;
        vars.query(&mut stream.query_params)?;
        if let Some(body) = &mut stream.body {
            vars.body(body)?;
        }
        if let Some(job) = &mut stream.async_job {
            vars.required(&mut job.submit_path)?;
            vars.required(&mut job.poll_path)?;
            if let Some(path) = &mut job.download_path {
                vars.required(path)?;
            }
            for body in job.submit_body.iter_mut().chain(&mut job.poll_body) {
                vars.body(body)?;
            }
        }
    }
    // A token left in an unsupported field (for example records_path) would otherwise
    // silently look up a literal field name and could produce an empty sync.
    if env.is_none()
        && serde_json::to_string(&out)
            .map_err(|_| Invalid("source encoding"))?
            .contains("{{var.")
    {
        return Err(Invalid("source variable outside a request template"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_encoded_path_segments_without_changing_escapes() {
        let spec: RestSourceSpec = serde_json::from_value(json!({
            "schema":"archway.rest-source/2","name":"sales","base_url":"https://example.com",
            "vars":{"site":{"env":"GSC_SITE_URL","format":"encoded_path_segment"}},
            "streams":[{"name":"reports","path":"sites/{{var.site}}/reports"}]
        }))
        .unwrap();
        spec.validate().unwrap();
        let resolve_site = |site: &str| {
            let env = BTreeMap::from([("GSC_SITE_URL".into(), site.into())]);
            resolve(&spec, Some(&env))
        };
        for site in [
            "sc-domain%3Aexample.com",
            "https%3A%2F%2Fexample.com%2F",
            "a_0.~-%2f",
        ] {
            let resolved = resolve_site(site).unwrap();
            assert_eq!(resolved.streams[0].path, format!("sites/{site}/reports"));
        }
        for site in [
            "",
            ".",
            "..",
            "https://shop.example/",
            "sc-domain:example.com",
            "a/b",
            "a?b",
            "a#b",
            "a b",
            "café",
            "foo%",
            "foo%2",
            "foo%ZZ",
            "foo%0x",
        ] {
            assert!(matches!(resolve_site(site), Err(Invalid(_))), "{site:?}");
        }
    }

    #[test]
    fn resolves_tenant_settings_in_requests_and_preserves_paging_placeholders() {
        let spec: RestSourceSpec = serde_json::from_value(json!({
            "schema":"archway.rest-source/2","name":"sales","base_url":"https://{{var.shop}}",
            "vars":{
                "shop":{"env":"SHOP_DOMAIN","format":"hostname","normalizers":["trim","strip_https","strip_trailing_slash","lowercase"]},
                "account":{"env":"ACCOUNT_ID","format":"prefixed_digits","normalizers":["strip_dashes",{"ensure_prefix":"act_"}]},
                "property":{"env":"PROPERTY_ID","format":"digits","normalizers":[{"strip_prefix":"properties/"}]},
                "version":{"env":"API_VERSION","format":"api_version","default":"v1.0"},
                "optional":{"env":"OPTIONAL_HEADER","required":false,"format":"header_value"}
            },
            "auth":{"type":"oauth2_refresh_token","token_url":"https://{{var.shop}}/token","client_id_env":"CLIENT_ID","client_secret_env":"CLIENT_SECRET","refresh_token_env":"REFRESH"},
            "default_headers":{"x-optional":"optional {{var.optional}}","x-version":"{{var.version}}"},
            "probe":{"path":"/{{var.account}}","method":"post","query_params":{"id":"{{var.property}}"},"body":{"ids":["{{var.account}}"]}},
            "streams":[{"name":"reports","path":"{{var.version}}/reports","method":"post",
                "query_params":{"id":"{{var.property}}"},"body":{"ids":["{{var.account}}"]},"headers":{"x-account":"{{var.account}}","x-optional":"{{var.optional}}"}},
                {"name":"jobs","async_job":{"submit_method":"post","submit_path":"jobs/{{var.account}}","submit_body":{"ids":["{{var.property}}"]},
                    "job_id_path":"id","status_path":"status","poll_path":"{{var.version}}/{job_id}","poll_method":"post","poll_body":{"account":"{{var.account}}","job":"{{job_id}}"},"done_values":["done"],"failed_values":["failed"],
                    "download_path":"{{var.version}}/{job_id}/download","format":"json"}}]
        })).unwrap();
        spec.validate().unwrap();
        let env = BTreeMap::from([
            ("SHOP_DOMAIN".into(), " https://EXAMPLE.COM/ ".into()),
            ("ACCOUNT_ID".into(), "12-34".into()),
            ("PROPERTY_ID".into(), "properties/6789".into()),
        ]);
        let resolved = resolve(&spec, Some(&env)).unwrap();
        assert_eq!(resolved.base_url, "https://example.com");
        let AuthSpec::OAuth2RefreshToken { token_url, .. } = &resolved.auth else {
            panic!()
        };
        assert_eq!(token_url, "https://example.com/token");
        assert_eq!(resolved.default_headers.len(), 1);
        assert_eq!(resolved.default_headers["x-version"], "v1.0");
        let probe = resolved.probe.unwrap();
        assert_eq!(probe.path, "/act_1234");
        assert_eq!(probe.query_params["id"], "6789");
        assert_eq!(probe.body.unwrap()["ids"][0], "act_1234");
        let stream = &resolved.streams[0];
        assert_eq!(stream.path, "v1.0/reports");
        assert_eq!(stream.query_params["id"], "6789");
        assert_eq!(stream.body.as_ref().unwrap()["ids"][0], "act_1234");
        assert_eq!(stream.headers.len(), 1);
        assert_eq!(stream.headers["x-account"], "act_1234");
        let job = resolved.streams[1].async_job.as_ref().unwrap();
        assert_eq!(job.submit_path, "jobs/act_1234");
        assert_eq!(job.submit_body.as_ref().unwrap()["ids"][0], "6789");
        assert_eq!(job.poll_path, "v1.0/{job_id}");
        assert_eq!(
            job.poll_body,
            Some(json!({"account":"act_1234","job":"{{job_id}}"}))
        );
        assert_eq!(job.download_path.as_deref(), Some("v1.0/{job_id}/download"));
        assert!(resolve(&spec, Some(&BTreeMap::new())).is_err());
    }

    #[test]
    fn validates_each_example_default_format_and_reference() {
        let spec: RestSourceSpec = serde_json::from_value(json!({
            "schema":"archway.rest-source/2","name":"sales","base_url":"https://example.com",
            "streams":[{"name":"reports","path":"{{var.tenant}}/reports"}]
        }))
        .unwrap();
        assert!(spec.validate().is_err());
        let mut unsupported = spec.clone();
        unsupported.streams[0].path = "reports".into();
        unsupported.streams[0].records_path = "{{var.unknown}}".into();
        assert!(unsupported.validate().is_err());
        for definition in [
            json!({"env":"HOME"}),
            json!({"env":"TENANT","format":"hostname","example":"example.com/path"}),
            json!({"env":"TENANT","format":"digits","example":"123","default":"none"}),
            json!({"env":"TENANT","format":"prefixed_digits","example":"act_X"}),
            json!({"env":"TENANT","format":"path_segment","example":".."}),
            json!({"env":"TENANT","format":"path_segment","example":"a%2Fb"}),
            json!({"env":"TENANT","format":"encoded_path_segment","example":"%2e."}),
            json!({"env":"TENANT","format":"api_version","example":"v1/next"}),
            json!({"env":"TENANT","format":"header_value","example":"invalid\r\nvalue"}),
        ] {
            let mut candidate = spec.clone();
            candidate
                .vars
                .insert("tenant".into(), serde_json::from_value(definition).unwrap());
            assert!(candidate.validate().is_err());
        }
    }
}
