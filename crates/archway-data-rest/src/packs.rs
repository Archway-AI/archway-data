use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::json;

use crate::spec::{
    AuthSpec, CursorFormat, CursorLocation, HttpMethod, IncrementalSpec, PaginationSpec,
    RestSourceSpec, RestStreamSpec, SOURCE_SCHEMA, WriteDisposition,
};
use crate::{generate_erd_pack, list_erd_packs};

#[derive(Clone, Debug, Serialize)]
pub struct PackSummary {
    pub name: String,
    pub certification: &'static str,
    pub base_url: String,
    pub streams: Vec<String>,
    pub secret_env_names: Vec<String>,
}

struct Pack {
    name: &'static str,
    base_url: &'static str,
    env: &'static str,
    api_key_header: Option<&'static str>,
    streams: fn() -> Vec<RestStreamSpec>,
}

const V1_PACKS: &[Pack] = &[
    Pack {
        name: "hubspot",
        base_url: "https://api.hubapi.com",
        env: "HUBSPOT_ACCESS_TOKEN",
        api_key_header: None,
        streams: hubspot,
    },
    Pack {
        name: "github",
        base_url: "https://api.github.com",
        env: "GITHUB_TOKEN",
        api_key_header: None,
        streams: github,
    },
    Pack {
        name: "linear",
        base_url: "https://api.linear.app",
        env: "LINEAR_API_KEY",
        api_key_header: Some("Authorization"),
        streams: linear,
    },
    Pack {
        name: "tiktok_ads",
        base_url: "https://business-api.tiktok.com",
        env: "TIKTOK_ADS_ACCESS_TOKEN",
        api_key_header: Some("Access-Token"),
        streams: tiktok_ads,
    },
    Pack {
        name: "posthog",
        base_url: "https://us.posthog.com",
        env: "POSTHOG_API_KEY",
        api_key_header: None,
        streams: posthog,
    },
];

pub fn builtin_pack_names() -> impl Iterator<Item = &'static str> {
    V1_PACKS
        .iter()
        .map(|pack| pack.name)
        .chain(list_erd_packs().iter().copied())
}

/// Evidence tier for a built-in pack. New ERD packs stay in preview until reviewed.
pub fn builtin_pack_certification(name: &str) -> &'static str {
    match name {
        "shopify" | "stripe" | "klaviyo" => "upstream_dbt_ci",
        "meta_ads" | "google_ads" | "recharge" | "ga4" | "shopify_bulk" | "braze"
        | "salesforce" | "zendesk" | "intercom" | "gong" | "jira" | "asana" | "notion" => {
            "offline_typed"
        }
        _ if V1_PACKS.iter().any(|pack| pack.name == name) => "offline_raw",
        _ => "preview",
    }
}

pub fn list_builtin_packs() -> Vec<PackSummary> {
    builtin_pack_names()
        .map(|name| {
            let spec = builtin_pack(name).expect("registered pack must generate");
            PackSummary {
                certification: builtin_pack_certification(name),
                secret_env_names: spec
                    .all_env_names()
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                name: spec.name,
                base_url: spec.base_url,
                streams: spec.streams.into_iter().map(|s| s.name).collect(),
            }
        })
        .collect()
}

pub fn builtin_pack(name: &str) -> Option<RestSourceSpec> {
    let Some(pack) = V1_PACKS.iter().find(|pack| pack.name == name) else {
        return Some(generate_erd_pack(name).ok()?.spec);
    };
    let env = pack.env.into();
    let auth = match pack.api_key_header {
        Some(header) => AuthSpec::ApiKeyHeader {
            header: header.into(),
            env,
            prefix: None,
        },
        None => AuthSpec::Bearer { env },
    };
    let mut default_headers = BTreeMap::new();
    if name == "github" {
        default_headers.insert("Accept".into(), "application/vnd.github+json".into());
        default_headers.insert("X-GitHub-Api-Version".into(), "2022-11-28".into());
    }
    Some(RestSourceSpec {
        schema: SOURCE_SCHEMA.into(),
        name: name.into(),
        base_url: pack.base_url.into(),
        vars: BTreeMap::new(),
        compat_views: None,
        default_headers,
        auth,
        probe: None,
        streams: (pack.streams)(),
    })
}

pub fn builtin_pack_with_base_url(name: &str, base_url: &str) -> Option<RestSourceSpec> {
    let mut spec = builtin_pack(name)?;
    spec.base_url = base_url.into();
    spec.validate().ok()?;
    Some(spec)
}

fn merge(name: &str, path: String, records: &str, key: &str) -> RestStreamSpec {
    RestStreamSpec {
        name: name.into(),
        path,
        records_path: records.into(),
        primary_key: vec![key.into()],
        write_disposition: WriteDisposition::Merge,
        ..Default::default()
    }
}

fn incremental(field: &str, param: &str, location: CursorLocation) -> IncrementalSpec {
    IncrementalSpec {
        cursor_field: field.into(),
        cursor_param: param.into(),
        cursor_location: location,
        cursor_template: None,
        cursor_format: CursorFormat::Iso8601,
        lookback_seconds: 300,
        initial_value: (location == CursorLocation::JsonBodyPlaceholder)
            .then(|| "1970-01-01T00:00:00Z".into()),
    }
}

fn search(stream: RestStreamSpec, next_path: String, body: serde_json::Value) -> RestStreamSpec {
    RestStreamSpec {
        method: HttpMethod::Post,
        body: Some(body),
        incremental: Some(incremental(
            "updatedAt",
            "since",
            CursorLocation::JsonBodyPlaceholder,
        )),
        pagination: PaginationSpec::Cursor {
            next_path,
            param: "after".into(),
            location: CursorLocation::JsonBodyPlaceholder,
            omit_incremental_on_next_page: false,
        },
        ..stream
    }
}

fn hubspot() -> Vec<RestStreamSpec> {
    ["contacts", "companies", "deals", "line_items"]
        .into_iter()
        .map(|name| {
            let modified = if name == "contacts" {
                "lastmodifieddate"
            } else {
                "hs_lastmodifieddate"
            };
            search(
                merge(
                    name,
                    format!("/crm/v3/objects/{name}/search"),
                    "results",
                    "id",
                ),
                "paging.next.after".into(),
                json!({
                    "filterGroups": [{"filters": [{
                        "propertyName": modified, "operator": "GTE", "value": "{{since}}"
                    }]}],
                    "sorts": [modified],
                    "limit": 200,
                    "after": "{{after}}"
                }),
            )
        })
        .collect()
}

fn github() -> Vec<RestStreamSpec> {
    [
        ("repositories", "/user/repos", "id", None),
        (
            "issues",
            "/repos/OWNER/REPO/issues",
            "id",
            Some("updated_at"),
        ),
        ("pull_requests", "/repos/OWNER/REPO/pulls", "id", None),
        (
            "commits",
            "/repos/OWNER/REPO/commits",
            "sha",
            Some("commit.committer.date"),
        ),
    ]
    .into_iter()
    .map(|(name, path, key, field)| {
        let mut stream = merge(name, path.into(), "", key);
        stream.query_params.insert("per_page".into(), "100".into());
        if matches!(name, "issues" | "pull_requests") {
            stream.query_params.insert("state".into(), "all".into());
        }
        stream.pagination = PaginationSpec::LinkHeader { rel: "next".into() };
        stream.incremental =
            field.map(|field| incremental(field, "since", CursorLocation::QueryParam));
        stream
    })
    .collect()
}

fn linear() -> Vec<RestStreamSpec> {
    [
        ("issues", "identifier title priority state { id name }"),
        ("projects", "name description url"),
        ("teams", "key name description"),
        ("cycles", "number name startsAt endsAt"),
    ]
    .into_iter()
    .map(|(name, fields)| {
        let query = format!(
            "query Sync($after: String, $since: DateTimeOrDuration!) {{
                {name}(first: 50, after: $after, filter: {{ updatedAt: {{ gte: $since }} }}) {{
                    nodes {{ id updatedAt {fields} }}
                    pageInfo {{ endCursor hasNextPage }}
                }}
            }}"
        );
        search(
            merge(name, "/graphql".into(), &format!("data.{name}.nodes"), "id"),
            format!("data.{name}.pageInfo.endCursor"),
            json!({"query": query, "variables": {"after": "{{after}}", "since": "{{since}}"}}),
        )
    })
    .collect()
}

fn tiktok_ads() -> Vec<RestStreamSpec> {
    [
        ("campaigns", "campaign", "campaign_id"),
        ("adgroups", "adgroup", "adgroup_id"),
        ("ads", "ad", "ad_id"),
        (
            "integrated_reports",
            "report/integrated",
            "dimensions.campaign_id",
        ),
    ]
    .into_iter()
    .map(|(name, endpoint, key)| {
        let mut stream = merge(
            name,
            format!("/open_api/v1.3/{endpoint}/get/"),
            "data.list",
            key,
        );
        stream
            .query_params
            .insert("advertiser_id".into(), "ADVERTISER_ID".into());
        if name == "integrated_reports" {
            for (param, value) in [
                ("service_type", "AUCTION"),
                ("report_type", "BASIC"),
                ("data_level", "AUCTION_CAMPAIGN"),
                ("dimensions", r#"["campaign_id"]"#),
                ("metrics", r#"["spend","impressions","clicks"]"#),
                ("query_lifetime", "true"),
            ] {
                stream.query_params.insert(param.into(), value.into());
            }
        }
        stream.pagination = PaginationSpec::PageNumber {
            page_param: "page".into(),
            page_size_param: Some("page_size".into()),
            page_size: 100,
            start_page: 1,
        };
        stream
    })
    .collect()
}

fn posthog() -> Vec<RestStreamSpec> {
    [("events", "id"), ("persons", "uuid"), ("cohorts", "id")]
        .into_iter()
        .map(|(name, key)| {
            let mut stream = merge(
                name,
                format!("/api/projects/PROJECT_ID/{name}/"),
                "results",
                key,
            );
            stream.pagination = PaginationSpec::NextLink {
                link_path: "next".into(),
            };
            if name == "events" {
                stream.incremental = Some(incremental(
                    "timestamp",
                    "after",
                    CursorLocation::QueryParam,
                ));
            }
            stream
        })
        .collect()
}

const BUNDLES: &[(&str, &[&str])] = &[
    (
        "shopify-growth",
        &["shopify", "klaviyo", "meta_ads", "google_ads", "stripe"],
    ),
    (
        "shopify-subs",
        &[
            "shopify",
            "klaviyo",
            "meta_ads",
            "google_ads",
            "stripe",
            "recharge",
        ],
    ),
    (
        "shopify-plus",
        &[
            "shopify",
            "klaviyo",
            "meta_ads",
            "google_ads",
            "stripe",
            "recharge",
            "gorgias",
            "shipbob",
            "loop_returns",
            "google_search_console",
            "postscript",
        ],
    ),
    (
        "shopify-dtc",
        &[
            "shopify",
            "klaviyo",
            "meta_ads",
            "google_ads",
            "stripe",
            "recharge",
            "gorgias",
            "shipbob",
            "loop_returns",
            "google_search_console",
            "postscript",
            "attentive",
            "yotpo",
            "okendo",
            "pinterest_ads",
            "snapchat_ads",
        ],
    ),
];

pub fn list_bundles() -> Vec<&'static str> {
    BUNDLES.iter().map(|(name, _)| *name).collect()
}

pub fn resolve_bundle(name: &str) -> Option<&'static [&'static str]> {
    BUNDLES
        .iter()
        .find(|(key, _)| *key == name)
        .map(|(_, packs)| *packs)
}
