#![forbid(unsafe_code)]

use std::{fs, os::unix::fs::symlink, path::Path};

use archway_data_rest::{
    AuthSpec, ColumnType, GeneratedPack, HttpMethod, PaginationSpec, SOURCE_SCHEMA_V2,
    generate_openapi_pack, test_rest_source_offline, write_generated_pack,
};
use serde_json::{Value, json};

fn document() -> Value {
    json!({
        "openapi": "3.1.0",
        "info": {"title":"Sample", "version":"1"},
        "servers": [{"url":"https://{region}.example.org/{version}", "variables":{
            "region":{"default":"east"}, "version":{"default":"v1"}
        }}],
        "components": {
            "securitySchemes":{"auth":{"type":"http", "scheme":"bearer"}},
            "schemas":{
                "Identity":{"type":"object","properties":{"id":{"type":"integer"}}},
                "Invoice":{"allOf":[{"$ref":"#/components/schemas/Identity"},
                    {"type":"object","properties":{
                        "amount":{"type":"number"},"ratio":{"type":"number"},
                        "email":{"type":"string"}, "paid":{"type":"boolean"},
                        "lines":{"type":"array","items":{"type":"integer"}},
                        "metadata":{"type":"object"},"issued":{"type":"string","format":"date"},
                        "updated_at":{"type":"string","format":"date-time"}
                    }}
                ]},
                "Page":{"type":"object","properties":{
                    "results":{"type":"array","items":{"$ref":"#/components/schemas/Invoice"}},
                    "next_cursor":{"type":"string"}
                }}
            }
        },
        "security":[{"auth":[]}],
        "paths": {
            "/invoices": {
                "parameters":[{"in":"query","name":"limit","schema":{"type":"integer"}}],
                "get":{
                    "parameters":[
                        {"in":"query","name":"cursor","schema":{"type":"string"}},
                        {"in":"query","name":"updated_since","schema":{"type":"string"}}
                    ],
                    "responses":{"200":{"description":"list","content":{"application/json":{
                        "schema":{"$ref":"#/components/schemas/Page"}
                    }}}}
                }
            },
            "/other":{"post":{"responses":{}}}
        }
    })
}

fn generate(dir: &Path, document: &Value) -> archway_data_rest::Result<GeneratedPack> {
    let file = dir.join("api.json");
    fs::write(&file, document.to_string()).unwrap();
    generate_openapi_pack(&file, Some("sample"))
}

fn canonical_temp() -> (tempfile::TempDir, std::path::PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap();
    (temp, path)
}

#[tokio::test]
async fn referenced_collections_generate_typed_artifacts_and_replay_twice() {
    let (_temp, root) = canonical_temp();
    let pack = generate(&root, &document()).unwrap();
    assert_eq!(pack.spec.schema, SOURCE_SCHEMA_V2);
    assert_eq!(
        pack.spec.base_url,
        "https://{{var.region}}.example.org/{{var.version}}"
    );
    assert_eq!(
        pack.spec.vars.keys().collect::<Vec<_>>(),
        ["region", "version"]
    );
    assert!(matches!(pack.spec.auth, AuthSpec::Bearer { .. }));
    assert_eq!(pack.spec.streams.len(), 1);
    let stream = &pack.spec.streams[0];
    assert_eq!(stream.name, "invoices");
    assert_eq!(stream.primary_key, ["id"]);
    assert_eq!(stream.records_path, "results");
    let fields = &stream.column_types;
    for (name, ty) in [
        ("amount", ColumnType::Decimal),
        ("ratio", ColumnType::Double),
        ("id", ColumnType::Bigint),
        ("email", ColumnType::Varchar),
        ("paid", ColumnType::Boolean),
        ("lines", ColumnType::Json),
        ("metadata", ColumnType::Json),
        ("issued", ColumnType::Date),
        ("updated_at", ColumnType::Timestamptz),
    ] {
        assert_eq!(fields.get(name), Some(&ty), "{name}");
    }
    assert!(
        matches!(&stream.pagination, PaginationSpec::Cursor{param, next_path,..}
        if param == "cursor" && next_path == "next_cursor")
    );
    let incremental = stream.incremental.as_ref().unwrap();
    assert_eq!(incremental.cursor_param, "updated_since");
    assert_eq!(incremental.cursor_field, "updated_at");
    let probe = pack.spec.probe.as_ref().unwrap();
    assert_eq!(probe.method, HttpMethod::Get);
    assert_eq!(probe.path.trim_start_matches('/'), "invoices");
    assert_eq!(probe.query_params["limit"], "1");
    assert_eq!(pack.erd_audit.entities[0].pii_columns, ["email"]);
    assert_eq!(pack.erd_audit.entities[0].primary_key, ["id"]);
    assert!(pack.compat_views_sql.contains("DECIMAL"));
    assert!(pack.fixtures["invoices_page1.json"]["results"][0].is_object());
    let out = root.join("out");
    write_generated_pack(&pack, &out, false).unwrap();
    let offline = test_rest_source_offline(&out.join("source.rest.json"), &out.join("fixtures"))
        .await
        .unwrap();
    assert!(offline.passed);
    let replay = &offline.streams[0];
    assert!(replay.rows_after_first > 0);
    assert_eq!(replay.rows_after_second, replay.rows_after_first);
    assert_eq!(replay.duplicate_merge_keys, 0);
    assert_eq!(replay.cursor_persisted, Some(true));
}

const YAML: &str = r#"---
openapi: 3.0.3
info: {title: Sample, version: '1'}
servers:
- url: https://api.example.org
paths:
  /invoices:
    get:
      parameters:
        - {in: query, name: offset, schema: {type: integer}}
        - {in: query, name: limit, schema: {type: integer}}
      responses:
        '200':
          description: |
            A multiline description can contain brackets [ and #.
          content:
            application/json:
              schema: {type: array, items: {$ref: '#/components/schemas/Invoice'}}
components:
  schemas:
    Invoice:
      type: object
      properties: {id: {type: integer}, total: {type: number}}
...
"#;

#[test]
fn yaml_and_json_generate_identical_files() {
    let (_temp, root) = canonical_temp();
    let input = root.join("openapi.yaml");
    fs::write(&input, YAML).unwrap();
    let yaml = generate_openapi_pack(&input, Some("sample")).unwrap();
    let mut doc = document();
    doc["openapi"] = json!("3.0.3");
    doc["servers"] = json!([{"url":"https://api.example.org"}]);
    doc.as_object_mut().unwrap().remove("security");
    doc["components"] = json!({"schemas":{"Invoice":{"type":"object","properties":{
        "total":{"type":"number"},"id":{"type":"integer"}
    }}}});
    let array = json!({"type":"array","items":{"$ref":"#/components/schemas/Invoice"}});
    doc["paths"] = json!({"/invoices":{"get":{
        "responses":{"200":{"content":{"application/json":{"schema":array}}}},
        "parameters":[{"name":"limit","in":"query","schema":{"type":"integer"}},
            {"name":"offset","in":"query","schema":{"type":"integer"}}]
    }}});
    let other = generate(&root, &doc).unwrap();
    assert_eq!(yaml.spec.streams[0].records_path, "");
    assert!(matches!(&yaml.spec.streams[0].pagination,
        PaginationSpec::Offset {offset_param, limit_param, ..} if offset_param == "offset" && limit_param == "limit"));
    let left = root.join("yaml");
    let right = root.join("json");
    write_generated_pack(&yaml, &left, false).unwrap();
    write_generated_pack(&other, &right, false).unwrap();
    for name in [
        "source.rest.json",
        "erd-audit.json",
        "compat_views.sql",
        "fixtures/invoices_page1.json",
    ] {
        assert_eq!(
            fs::read(left.join(name)).unwrap(),
            fs::read(right.join(name)).unwrap(),
            "{name}"
        );
    }
}

#[test]
fn security_schemes_reference_credentials_only_by_environment_name() {
    let (_temp, root) = canonical_temp();
    for (scheme, expected, vars) in [
        (json!({"type":"http","scheme":"basic"}), "basic", 2),
        (
            json!({"type":"apiKey","in":"header","name":"X-Api-Key"}),
            "api_key_header",
            1,
        ),
        (
            json!({"type":"oauth2","flows":{"clientCredentials":{
                "tokenUrl":"https://api.example.org/token", "scopes":{}
            }}}),
            "oauth2_client_credentials",
            2,
        ),
        (
            json!({"type":"oauth2","flows":{"authorizationCode":{
                "authorizationUrl":"https://api.example.org/authorize",
                "tokenUrl":"https://api.example.org/token","scopes":{}
            }}}),
            "oauth2_refresh_token",
            3,
        ),
    ] {
        let mut doc = document();
        doc["components"]["securitySchemes"]["auth"] = scheme;
        doc["components"]["securitySchemes"]["auth"]["example"] = json!("ignored-example");
        let pack = generate(&root, &doc).unwrap();
        let auth = serde_json::to_value(&pack.spec.auth).unwrap();
        assert_eq!(auth["type"], expected);
        assert_eq!(pack.spec.secret_env_names().len(), vars);
        assert!(!auth.to_string().contains("ignored-example"));
    }
}

#[test]
fn invalid_documents_and_unresolvable_schemas_fail_closed() {
    let (_temp, root) = canonical_temp();
    let input = root.join("invalid");
    for text in [
        "[]".into(),
        "{malformed".into(),
        "openapi: &spec 3.0.1".into(),
        YAML.replace("3.0.3", "*version"),
        YAML.replace("3.0.3", "!tag version"),
        YAML.replace("3.0.3", "3.0.3\nopenapi: 3.1.0"),
        YAML.replace("3.0.3", "2.0.0"),
        YAML.replace("3.0.3", "3.2.0"),
        format!("{}{}", "\n".repeat(32769), YAML),
        format!("{YAML}{}", " ".repeat(2 * 1024 * 1024)),
        format!(
            "extra: {}x{}\n{}",
            "[".repeat(34),
            "]".repeat(34),
            YAML.trim_start_matches("---\n")
        ),
    ] {
        fs::write(&input, text).unwrap();
        assert!(generate_openapi_pack(&input, None).is_err());
    }
    let file = root.join("api.json");
    fs::write(&file, document().to_string()).unwrap();
    for name in ["UpperCase", "with-hyphen", "../escape"] {
        assert!(generate_openapi_pack(&file, Some(name)).is_err());
    }
    let link = root.join("link");
    symlink(&file, &link).unwrap();
    assert!(generate_openapi_pack(&link, None).is_err());
    let alias = root.join("alias");
    symlink(&root, &alias).unwrap();
    assert!(generate_openapi_pack(&alias.join("api.json"), None).is_err());
    for invalid_ref in [
        "#/components/schemas/Invoice",
        "#/components/schemas/Missing",
        "https://api.example.org/schema.json",
    ] {
        let mut doc = document();
        doc["components"]["schemas"]["Identity"] = json!({"$ref":invalid_ref});
        assert!(generate(&root, &doc).is_err(), "{invalid_ref}");
    }
    let mut doc = document();
    for i in 0..18 {
        doc["components"]["schemas"][format!("S{i}")] =
            json!({"$ref":format!("#/components/schemas/S{}",i+1)});
    }
    doc["components"]["schemas"]["S18"] =
        json!({"type":"object","properties":{"id":{"type":"integer"}}});
    doc["components"]["schemas"]["Identity"] = json!({"$ref":"#/components/schemas/S0"});
    assert!(generate(&root, &doc).is_err());
}

#[test]
fn page_number_streams_and_probes_use_the_declared_query_parameters() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    let paths = doc["paths"].as_object_mut().unwrap();
    let mut smaller = paths["/invoices"].clone();
    smaller["get"]["parameters"] =
        json!([{"name":"page","in":"query","schema":{"type":"integer"}}]);
    smaller["get"]["responses"]["200"]["content"]["application/json"]["schema"] = json!({"type":"object","properties":{"entries":{"type":"array","items":{"$ref":"#/components/schemas/Identity"}}}});
    paths.insert("/regions".into(), smaller);
    let mut wider_page = doc.clone();
    wider_page["paths"]["/regions"]["parameters"][0]["schema"]["minimum"] = json!(20);
    let generated = generate(&root, &wider_page).unwrap();
    assert_eq!(generated.spec.probe.unwrap().path, "/invoices");
    wider_page["paths"]
        .as_object_mut()
        .unwrap()
        .remove("/invoices");
    let generated = generate(&root, &wider_page).unwrap();
    assert_eq!(generated.spec.probe.unwrap().query_params["limit"], "20");

    let generated = generate(&root, &doc).unwrap();
    let probe = generated.spec.probe.as_ref().unwrap();
    assert_eq!(probe.path.trim_start_matches('/'), "regions");
    assert_eq!(probe.records_path, "entries");
    assert_eq!(probe.query_params["limit"], "1");
    let stream = generated
        .spec
        .streams
        .iter()
        .find(|s| s.name == "regions")
        .unwrap();
    assert!(
        matches!(&stream.pagination, PaginationSpec::PageNumber{page_param, page_size_param:Some(size),..}
        if page_param == "page" && size == "limit")
    );
    assert!(
        generated
            .spec
            .streams
            .iter()
            .all(|s| s.method == HttpMethod::Get)
    );
}

#[test]
fn inputs_with_credentials_in_urls_are_rejected() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    for url in [
        "https://user@example.org",
        "https://example.org/?api_key=example",
    ] {
        doc["servers"][0]["url"] = json!(url);
        assert!(generate(&root, &doc).is_err());
    }
    let mut doc = document();
    doc["components"]["securitySchemes"]["auth"] = json!({"type":"oauth2","flows":{"clientCredentials":{
        "tokenUrl":"https://example.org/token?key=example", "scopes":{}
    }}});
    assert!(generate(&root, &doc).is_err());
}

#[tokio::test]
async fn a_collection_without_a_natural_key_replaces_its_snapshot() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    let invoices = &mut doc["paths"]["/invoices"];
    invoices.as_object_mut().unwrap().remove("parameters");
    invoices["get"]["parameters"] =
        json!([{"in":"query","name":"page","schema":{"type":"integer"}}]);
    invoices["get"]["responses"]["200"]["content"]["application/json"]["schema"] = json!({"type":"array","items":{"type":"object","properties":{"balance":{"type":"number"}}}});
    let pack = generate(&root, &doc).unwrap();
    assert!(pack.erd_audit.entities[0].primary_key.is_empty());
    assert_eq!(
        pack.spec.streams[0].write_disposition,
        archway_data_rest::WriteDisposition::Replace
    );
    assert_eq!(pack.fixtures.get("invoices_page2.json"), Some(&json!([])));
    let out = root.join("snapshot");
    write_generated_pack(&pack, &out, false).unwrap();
    let offline = test_rest_source_offline(&out.join("source.rest.json"), &out.join("fixtures"))
        .await
        .unwrap();
    assert!(offline.passed);
    assert_eq!(offline.streams[0].rows_after_first, 1);
    assert_eq!(offline.streams[0].rows_after_second, 1);
}

#[test]
fn oauth_client_credentials_request_only_the_collection_scopes() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    doc["servers"] = json!([{"url":"https://api.example.org/v1"}]);
    doc["components"]["securitySchemes"]["auth"] = json!({"type":"oauth2","flows":{"clientCredentials":{
        "tokenUrl":"/token", "scopes":{"invoices.read":"Read invoices","regions.read":"Read regions","other":"Other"}
    }}});
    doc["security"] = json!([{"auth":["invoices.read"]}]);
    doc["paths"]["/regions"] = doc["paths"]["/invoices"].clone();
    doc["paths"]["/regions"]["get"]["security"] =
        json!([{"auth":["regions.read","invoices.read"]}]);
    let pack = generate(&root, &doc).unwrap();
    assert!(
        matches!(&pack.spec.auth, AuthSpec::OAuth2ClientCredentials{token_url,scope:Some(scopes),..}
        if token_url == "https://api.example.org/token" && scopes == "invoices.read regions.read")
    );
}
