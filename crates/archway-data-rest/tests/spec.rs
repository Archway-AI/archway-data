use archway_data_rest::{RestSourceSpec, builtin_pack};
use serde_json::{Value, json};

fn valid() -> Value {
    json!({"schema":"archway.rest-source/1","name":"source_1","base_url":"https://api.example.com","streams":[{"name":"orders","path":"/orders"}]})
}

fn rejected(v: Value) -> bool {
    match serde_json::from_value::<RestSourceSpec>(v) {
        Ok(spec) => spec.validate().is_err(),
        Err(_) => true,
    }
}

#[test]
fn closed_schema_rejects_invalid_streams_and_headers() {
    let spec: RestSourceSpec = serde_json::from_value(valid()).unwrap();
    spec.validate().unwrap();
    assert_eq!(spec.streams[0].max_pages, 1000);
    for (name, value) in [
        ("name", json!("A")),
        ("name", json!("a")),
        ("name", json!("a".repeat(50))),
        ("schema", json!("other")),
        ("streams", json!([])),
        ("unknown", json!(false)),
        ("auth", json!({"type":"bearer","env":"DOPPLER_ACCESS"})),
        (
            "auth",
            json!({"type":"api_key_header","header":"host","env":"ACCESS"}),
        ),
        ("default_headers", json!({"Authorization":"literal"})),
        ("base_url", json!("https://user@example.com")),
        ("base_url", json!("https://example.com#fragment")),
    ] {
        let mut value_spec = valid();
        value_spec[name] = value;
        assert!(rejected(value_spec), "{name}");
    }
    for (key, value) in [
        ("name", json!("bad\"sql")),
        ("name", json!("_ARCHWAY_REST_STATE")),
        ("path", json!("//wrong.example.com")),
        ("path", json!("https://wrong.example.com")),
        ("max_pages", json!(0)),
        ("max_pages", json!(10001)),
        ("max_records", json!(0)),
        ("headers", json!({"X-Test":"x\r\nother"})),
        ("write_disposition", json!("merge")),
        ("records_path", json!("data..nodes")),
        ("unknown", json!(0)),
        (
            "pagination",
            json!({"type":"offset","offset_param":"a","limit_param":"a","page_size":10}),
        ),
        (
            "pagination",
            json!({"type":"cursor","param":"after","location":"json_body_placeholder","next_path":"next"}),
        ),
    ] {
        let mut s = valid();
        s["streams"][0][key] = value;
        assert!(rejected(s), "{key}");
    }
    let mut s = valid();
    s["streams"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"Orders","path":"other"}));
    assert!(rejected(s));
}

#[test]
fn rejects_graphql_writes_and_invalid_auth_names() {
    let mut source = builtin_pack("linear").unwrap();
    source.streams[0].body = Some(json!({"query":"mutation Write { change }"}));
    assert!(source.validate().is_err());
    let mut s = valid();
    s["auth"] = json!({"type":"oauth2_refresh_token","client_id_env":"CLIENT_ID","client_secret_env":"CLIENT_SECRET","token_url":"https://example.com/token","refresh_token_env":"REFRESH"});
    let spec: RestSourceSpec = serde_json::from_value(s.clone()).unwrap();
    spec.validate().unwrap();
    assert_eq!(
        spec.secret_env_names(),
        ["CLIENT_ID", "CLIENT_SECRET", "REFRESH"]
    );
    s["auth"]["refresh_token_env"] = json!("not a valid env name");
    assert!(rejected(s));
}
