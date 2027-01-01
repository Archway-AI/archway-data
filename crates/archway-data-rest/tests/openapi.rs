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
        - name: offset
          in: query
          schema: {type: integer}
        - name: limit
          in: query
          schema:
            type: integer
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
fn json_and_yaml_allow_a_leading_bom_but_reject_duplicate_json_keys() {
    let (_temp, root) = canonical_temp();
    let mut document = document();
    // Legal JSON numbers in extensions can exceed the machine float range.
    document["x-example"] = serde_json::from_str("1e400").unwrap();
    let doc = document.to_string();
    for (name, contents) in [("bom.json", doc.as_str()), ("bom.yaml", YAML)] {
        let file = root.join(name);
        fs::write(&file, format!("\u{feff}{contents}")).unwrap();
        let pack = generate_openapi_pack(&file, Some("sample")).unwrap();
        assert_eq!(pack.spec.streams[0].name, "invoices");
    }
    for file in ["duplicate.json", "duplicate.yaml"] {
        let file = root.join(file);
        // These spellings decode to the same key inside the servers array.
        let duplicate = doc.replacen(
            r#""url":"#,
            r#""u\u0072l":"https://other.example.org","url":"#,
            1,
        );
        fs::write(&file, duplicate).unwrap();
        let error = generate_openapi_pack(&file, Some("sample")).unwrap_err();
        assert!(error.to_string().contains("duplicate OpenAPI JSON key"));
    }
}

#[test]
fn parameterized_and_vendor_json_media_types_describe_collections() {
    let (_temp, root) = canonical_temp();
    for (mime, supported) in [
        ("application/json; charset=utf-8", true),
        ("Application/Vnd.Sample+JSON; version=1", true),
        ("text/sample+json", false),
    ] {
        let mut doc = document();
        let content = &mut doc["paths"]["/invoices"]["get"]["responses"]["200"]["content"];
        *content = json!({mime: content["application/json"]});
        let pack = generate(&root, &doc);
        if supported {
            assert_eq!(pack.unwrap().spec.streams[0].name, "invoices");
        } else {
            assert!(pack.is_err());
        }
    }
}

#[test]
fn unsupported_collections_report_their_paths_and_preserve_usable_streams() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    doc["components"]["schemas"]["Recursive"] = json!({"$ref": "#/components/schemas/Recursive"});
    let valid = doc["paths"]["/invoices"].clone();
    for (path, schema) in [
        (
            "/recursive",
            json!({"$ref": "#/components/schemas/Recursive"}),
        ),
        ("/boolean", json!(true)),
        (
            "/conflict",
            json!({"allOf":[{"type":"array"},{"type":"string"}]}),
        ),
        (
            "/dotted",
            json!({"type":"array","items":{"type":"object","properties":{"line.id":{"type":"integer"}}}}),
        ),
        (
            "/colliding",
            json!({"type":"array","items":{"type":"object","properties":{"lineId":{"type":"integer"},"line_id":{"type":"integer"}}}}),
        ),
    ] {
        let mut item = valid.clone();
        item["get"]["responses"]["200"]["content"]["application/json"]["schema"] = schema;
        doc["paths"][path] = item;
    }
    for path in ["/", "/required", "/v2/invoices"] {
        doc["paths"][path] = valid.clone();
    }
    doc["paths"]["/required"]["get"]["parameters"] =
        json!([{"name":"tenant","in":"query","required":true,"schema":{"type":"string"}}]);
    let pack = generate(&root, &doc).unwrap();
    assert_eq!(pack.spec.streams.len(), 1);
    assert_eq!(pack.spec.streams[0].path, "/invoices");
    assert_eq!(pack.skipped_endpoints.len(), 8);
    for (path, reason) in [
        ("/recursive", "cycle"),
        ("/boolean", "schema"),
        ("/conflict", "type"),
        ("/dotted", "property"),
        ("/colliding", "collision"),
        ("/", "name"),
        ("/required", "parameter"),
        ("/v2/invoices", "collision"),
    ] {
        assert!(pack.skipped_endpoints[path].contains(reason), "{path}");
    }
    doc["paths"].as_object_mut().unwrap().remove("/invoices");
    doc["paths"].as_object_mut().unwrap().remove("/v2/invoices");
    assert!(generate(&root, &doc).is_err());
}

#[test]
fn collections_have_independent_budgets_for_shared_schema_references() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    let mut shared = json!({"$ref":"#/components/schemas/Identity"});
    for i in 1..=11 {
        doc["components"]["schemas"][format!("S{i}")] = json!({"allOf":[shared, shared]});
        shared = json!({"$ref": format!("#/components/schemas/S{i}")});
    }
    doc["paths"] = json!({});
    for i in 0..7 {
        doc["paths"][format!("/collection_{i}")] = json!({"get":{"responses":{"200":{"content":{
            "application/json":{"schema":{"type":"array","items":shared}}
        }}}}});
    }
    let pack = generate(&root, &doc).unwrap();
    assert_eq!(pack.spec.streams.len(), 7);
    assert!(pack.skipped_endpoints.is_empty());

    let mut large = doc["paths"]["/collection_0"].clone();
    large["get"]["responses"]["200"]["content"]["application/json"]["schema"]["items"] =
        json!({"allOf": vec![shared; 8]});
    doc["paths"]["/large"] = large;
    let pack = generate(&root, &doc).unwrap();
    assert_eq!(pack.spec.streams.len(), 7);
    assert_eq!(
        pack.skipped_endpoints["/large"],
        "OpenAPI schema expansion limit"
    );
}

#[test]
fn shared_schemas_bound_generated_sources_and_nested_fixture_samples() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    let properties: serde_json::Map<_, _> = (0..400)
        .map(|i| (format!("field_{i}"), json!({"type":"string"})))
        .collect();
    doc["components"]["schemas"]["Wide"] = json!({"type":"object","properties":properties});
    doc["components"]["schemas"]["Row"] = json!({"type":"object","properties":{
        "id":{"type":"integer"}, "metadata":{"$ref":"#/components/schemas/Wide"}
    }});
    doc["paths"] = json!({});
    for i in 0..100 {
        doc["paths"][format!("/stream_{i}")] = json!({"get":{"responses":{"200":{"content":{
            "application/json":{"schema":{"type":"array","items":{"$ref":"#/components/schemas/Row"}}}
        }}}}});
    }
    let pack = generate(&root, &doc).unwrap();
    assert_eq!(pack.spec.streams.len(), 100);
    assert_eq!(
        pack.fixtures["stream_0_page1.json"][0]["metadata"]["field_0"],
        "sample"
    );
    let last = &pack.fixtures["stream_99_page1.json"][0];
    assert_eq!(last["id"], 1);
    assert!(last["metadata"].as_object().unwrap().is_empty());

    doc["components"]["schemas"]["Row"] = json!({"$ref":"#/components/schemas/Wide"});
    let err = generate(&root, &doc).unwrap_err();
    assert!(err.to_string().contains("source exceeds 256 KiB"));
}

#[test]
fn page_sizes_respect_exclusive_bounds_and_enumerated_values() {
    let (_temp, root) = canonical_temp();
    for (version, schema, probe, sync) in [
        (
            "3.0.3",
            json!({"minimum":5,"exclusiveMinimum":true,"maximum":20,"exclusiveMaximum":true}),
            6,
            19,
        ),
        (
            "3.1.0",
            json!({"exclusiveMinimum":5,"exclusiveMaximum":20,"enum":[5,7,12,20],"default":18}),
            7,
            12,
        ),
    ] {
        let mut doc = document();
        doc["openapi"] = json!(version);
        let endpoint = &mut doc["paths"]["/invoices"];
        endpoint["parameters"][0]["schema"] = schema;
        endpoint["get"]["parameters"] =
            json!([{"name":"page","in":"query","schema":{"type":"integer"}}]);
        let pack = generate(&root, &doc).unwrap();
        assert_eq!(
            pack.spec.probe.unwrap().query_params["limit"],
            probe.to_string()
        );
        assert!(matches!(pack.spec.streams[0].pagination,
            PaginationSpec::PageNumber {page_size, ..} if page_size == sync));
    }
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

#[test]
fn relative_oauth_token_urls_follow_server_path_resolution() {
    let (_temp, root) = canonical_temp();
    for (base, reference, expected) in [
        ("https://h/v1", "oauth/token", "https://h/oauth/token"),
        ("https://h/v1/", "oauth/token", "https://h/v1/oauth/token"),
        ("https://h/v1/", "/oauth/token", "https://h/oauth/token"),
        (
            "https://{region}.example.org/{version}/api/",
            "../oauth/token",
            "https://{{var.region}}.example.org/{{var.version}}/oauth/token",
        ),
    ] {
        let mut doc = document();
        doc["servers"][0]["url"] = json!(base);
        doc["components"]["securitySchemes"]["auth"] = json!({
            "type":"oauth2","flows":{"clientCredentials":{"tokenUrl":reference, "scopes":{}}}
        });
        let pack = generate(&root, &doc).unwrap();
        assert!(
            matches!(&pack.spec.auth, AuthSpec::OAuth2ClientCredentials { token_url, .. }
            if token_url == expected),
            "{base} + {reference}"
        );
    }
}

#[test]
fn implicit_auth_requires_one_supported_scheme_and_no_security_declarations() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    doc.as_object_mut().unwrap().remove("security");
    assert!(matches!(
        generate(&root, &doc).unwrap().spec.auth,
        AuthSpec::Bearer { .. }
    ));
    doc["components"]["securitySchemes"]["auth"] =
        json!({"type":"apiKey","in":"cookie","name":"session"});
    let err = generate(&root, &doc).err().unwrap().to_string();
    assert!(
        err.contains("unsupported implicit OpenAPI security scheme"),
        "{err}"
    );

    // Credentials declared only on a POST must never be attached to the public GET.
    doc["paths"]["/other"]["post"]["security"] = json!([{"auth":[]}]);
    assert!(matches!(
        generate(&root, &doc).unwrap().spec.auth,
        AuthSpec::None
    ));
}

#[test]
fn skipping_a_get_cannot_bypass_url_or_security_validation() {
    let (_temp, root) = canonical_temp();
    let mut doc = document();
    doc["paths"]["/unusable"] = json!({"get":{"responses":{"200":{"content":{
        "application/json":{"schema":false}
    }}}}});
    doc["components"]["securitySchemes"]["cookieAuth"] =
        json!({"type":"apiKey","in":"cookie","name":"session"});
    doc["paths"]["/unusable"]["get"]["security"] = json!([{"cookieAuth":[]}]);
    assert!(generate(&root, &doc).is_err());
    doc["paths"]["/unusable"]["get"]["security"] = json!([]);
    assert!(generate(&root, &doc).is_err());
    doc["paths"]["/unusable"]["get"]
        .as_object_mut()
        .unwrap()
        .remove("security");
    doc["paths"]["/unusable"]["get"]["servers"] = json!([{"url":"https://10.0.0.1"}]);
    assert!(generate(&root, &doc).is_err());
}
