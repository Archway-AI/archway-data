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
        ("max_pages", json!(1_000_001)),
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

fn v2(streams: Value) -> Value {
    let mut s = valid();
    s["schema"] = json!("archway.rest-source/2");
    s["streams"] = streams;
    s
}

#[test]
fn v1_rejects_v2_fields_even_when_empty_or_null() {
    for (key, value) in [
        ("parent_stream", Value::Null),
        ("async_job", Value::Null),
        ("child_tables", json!([])),
        ("column_map", json!({})),
        ("column_map", json!({"id":"order_id"})),
    ] {
        let mut s = valid();
        s["streams"][0][key] = value;
        assert!(rejected(s.clone()), "{key}");
        s["schema"] = json!("archway.rest-source/2");
        assert!(!rejected(s), "{key}");
    }
    let mut spec: RestSourceSpec = serde_json::from_value(valid()).unwrap();
    for key in ["parent_stream", "async_job", "child_tables", "column_map"] {
        assert!(
            serde_json::to_value(&spec).unwrap()["streams"][0]
                .get(key)
                .is_none()
        );
    }
    spec.streams[0]
        .column_map
        .insert("id".into(), "order_id".into());
    assert!(spec.validate().is_err());
    let duplicate = r#"{"schema":"archway.rest-source/1","name":"store","base_url":"https://api.example.com","streams":[{"name":"items","path":"first","path":"second"}]}"#;
    assert!(serde_json::from_str::<RestSourceSpec>(duplicate).is_err());
}

#[test]
fn parent_must_be_an_earlier_stream_with_an_unambiguous_placeholder() {
    let source = v2(json!([
        {"name":"projects", "path":"/projects"},
        {"name":"tasks", "path":"/projects/{project_id}/tasks",
         "parent_stream":{"stream":"projects", "parent_key":"project.id", "placeholder":"project_id", "inject_field":"project_id", "max_parents":10000}}
    ]));
    assert!(!rejected(source.clone()));
    for (key, value) in [
        ("stream", json!("tasks")),
        ("stream", json!("unknown")),
        ("parent_key", json!("project..id")),
        ("placeholder", json!("missing")),
        ("placeholder", json!("bad-id")),
        ("max_parents", json!(0)),
        ("max_parents", json!(1_000_001)),
        ("inject_field", json!("_archway_id")),
        ("unknown", json!(1)),
    ] {
        let mut s = source.clone();
        s["streams"][1]["parent_stream"][key] = value;
        assert!(rejected(s), "{key}");
    }
    let mut forward = source.clone();
    forward["streams"].as_array_mut().unwrap().reverse();
    assert!(rejected(forward));
    let mut cycle = source.clone();
    cycle["streams"][0]["path"] = json!("/{task_id}/projects");
    cycle["streams"][0]["parent_stream"] =
        json!({"stream":"tasks","parent_key":"id","placeholder":"task_id"});
    assert!(rejected(cycle));
    let mut ambiguous = source;
    let child = &mut ambiguous["streams"][1];
    child["method"] = json!("post");
    child["body"] = json!({"project":"{{project_id}}"});
    child["pagination"] = json!({"type":"cursor","param":"project_id","location":"json_body_placeholder","next_path":"next"});
    assert!(rejected(ambiguous));
}

#[test]
fn child_table_names_and_promoted_aliases_share_duckdb_case_rules() {
    let source = v2(json!([
        {"name":"orders", "path":"/orders","primary_key":["id"],"write_disposition":"merge",
         "column_map":{"customer.id":"customer_id"},
         "child_tables":[{"name":"items","array_path":"data.items","parent_fk_column":"order_id",
         "primary_key":["order_id","_archway_array_index"],"column_map":{"item.id":"item_id"}}]},
        {"name":"payments","path":"/payments"}
    ]));
    assert!(!rejected(source.clone()));
    for (key, value) in [
        ("name", json!("ORDERS")),
        ("name", json!("Payments")),
        ("name", json!("_Archway_reserved")),
        ("array_path", json!(".items")),
        ("parent_fk_column", json!("bad column")),
        ("primary_key", json!([])),
        ("primary_key", json!(["_archway_raw_json"])),
        ("column_map", json!({"a":"ORDER_ID"})),
        ("column_map", json!({"order_id":"other"})),
        ("column_map", json!({"a":"b","c":"B"})),
        ("unknown", json!({})),
    ] {
        let mut s = source.clone();
        s["streams"][0]["child_tables"][0][key] = value;
        assert!(rejected(s), "{key}");
    }
    let mut missing_parent_key = source.clone();
    missing_parent_key["streams"][0]["primary_key"] = json!([]);
    missing_parent_key["streams"][0]["write_disposition"] = json!("append");
    assert!(rejected(missing_parent_key));
    for map in [
        json!({"id":"_ARCHWAY_pk"}),
        json!({"a":"c","b":"C"}),
        json!({"a..b":"id"}),
    ] {
        let mut s = source.clone();
        s["streams"][0]["column_map"] = map;
        assert!(rejected(s));
    }
    let mut s = source;
    let map = &mut s["streams"][0]["column_map"];
    for n in 0..511 {
        map[format!("k{n}")] = json!(format!("v{n}"));
    }
    assert!(!rejected(s.clone()));
    s["streams"][0]["column_map"]["extra"] = json!("extra");
    assert!(rejected(s));
}

#[test]
fn jobs_require_safe_paths_disjoint_statuses_and_bounded_polling() {
    let source = v2(json!([{
        "name":"reports","async_job":{
            "submit_path":"reports","submit_method":"POST","submit_body":{"since":"{{since}}"},
            "job_id_path":"job.id","poll_path":"jobs/{job_id}","status_path":"job.status",
            "done_values":["ready"],"failed_values":["error"],"download_path":"download/{job_id}",
            "format":"json","poll_interval_ms":60000,"timeout_seconds":3600,"max_polls":600
        },
        "incremental":{"cursor_location":"json_body_placeholder","cursor_param":"since","cursor_field":"updated","cursor_format":"iso8601"}
    }]));
    assert!(!rejected(source.clone()));
    for (key, value) in [
        ("submit_method", json!("GET")),
        (
            "submit_body",
            json!({"query":"mutation Write { change }","since":"{{since}}"}),
        ),
        ("submit_path", json!("https://other.example.com")),
        ("job_id_path", json!("")),
        ("poll_path", json!("//other.example.com/jobs")),
        ("status_path", json!("job..status")),
        ("done_values", json!([])),
        ("failed_values", json!(["ready"])),
        ("download_path", Value::Null),
        ("download_path", json!("/../file")),
        ("download_url_path", json!("url")),
        ("format", json!("xml")),
        ("poll_interval_ms", json!(60001)),
        ("max_polls", json!(0)),
        ("max_polls", json!(601)),
        ("timeout_seconds", json!(0)),
        ("timeout_seconds", json!(3601)),
        ("unknown", json!(1)),
    ] {
        let mut s = source.clone();
        s["streams"][0]["async_job"][key] = value;
        assert!(rejected(s), "{key}");
    }
    let mut combination = source.clone();
    let stream = &mut combination["streams"][0];
    stream["parent_stream"] =
        json!({"stream":"accounts","parent_key":"id","placeholder":"account_id"});
    stream["query_params"] = json!({"account":"{account_id}"});
    combination["streams"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"name":"accounts", "path":"accounts"}));
    assert!(rejected(combination));
    let mut s = source;
    s["streams"][0]["pagination"] = json!({"type":"next_link","link_path":"next"});
    assert!(rejected(s));
}

#[test]
fn only_bulk_export_submissions_can_use_a_read_only_mutation() {
    let mut source = bulk_source();
    let job = &mut source["streams"][0]["async_job"];
    job["submit_body"] = json!({"query":r#"mutation Start {
        bulkOperationRunQuery(query: """{ orders(query: "status:open") { nodes { id } } }""") {
          bulkOperation { id } userErrors { field message }
        }
    }"#});
    assert!(!rejected(source.clone()));
    let variable =
        "mutation Start($q: String!) { bulkOperationRunQuery(query: $q) { bulkOperation { id } } }";
    for (args, valid) in [
        ("groupObjects:true, query:$q", true),
        ("query:$q, groupObjects:false", true),
        ("groupObjects:true", false),
        ("query:$q, query:$q", false),
        ("query:$q, groupObjects:true, groupObjects:false", false),
        ("groupObjects:1, query:$q", false),
        ("groupObjects:TRUE, query:$q", false),
        ("groupObjects:$q, query:$q", false),
        ("query:$q, other:true", false),
        ("query:$qExtra", false),
    ] {
        let mut case = source.clone();
        case["streams"][0]["async_job"]["submit_body"] = json!({
            "query": variable.replace("query: $q", args),
            "variables":{"q":"{ orders { nodes { id } } }"}
        });
        assert_eq!(!rejected(case), valid, "{args}");
    }
    for body in [
        json!({"query":r#"mutation { bulkOperationRunQuery(query: "{ orders(query: \"status:open\") { nodes { id } } }") { bulkOperation { id } } }"#}),
        json!({"query":variable, "variables":{"q":"query { orders { nodes { id } } }"}}),
    ] {
        let mut valid = source.clone();
        valid["streams"][0]["async_job"]["submit_body"] = body;
        assert!(!rejected(valid));
    }
    for body in [
        json!({"query":"mutation { orderCancel(id: 1) { id } }"}),
        json!({"query":r#"mutation { bulkOperationRunQuery: orderCancel(id: 1) { id } }"#}),
        json!({"query":r#"mutation { bulkOperationRunQuery(query: "mutation { orderCancel }") { id } }"#}),
        json!({"query":r#"mutation { bulkOperationRunQuery(query: "\u006dutation { orderCancel }") { id } }"#}),
        json!({"query":r#"mutation { bulkOperationRunQuery(query: """subscription { events }""") { id } }"#}),
        json!({"query":r#"mutation { bulkOperationRunQuery(query: "{ orders { id } }") { id } orderCancel { id } }"#}),
        json!({"query":r#"mutation { bulkOperationRunQuery(query: "{ orders { id } }") { id } } mutation { orderCancel }"#}),
        json!({"query":variable, "variables":{"q":"mutation { orderCancel }"}}),
        json!({"query":variable}),
    ] {
        let mut invalid = source.clone();
        invalid["streams"][0]["async_job"]["submit_body"] = body;
        assert!(rejected(invalid));
    }
    let stream = &mut source["streams"][0];
    stream["async_job"]["poll_body"] = stream["async_job"]["submit_body"].clone();
    assert!(rejected(source.clone()));
    let stream = &mut source["streams"][0];
    stream["body"] = stream["async_job"]["submit_body"].clone();
    stream["method"] = json!("post");
    stream["path"] = json!("graphql");
    stream["async_job"] = Value::Null;
    assert!(rejected(source));
}

fn bulk_source() -> Value {
    v2(json!([{
        "name":"orders","primary_key":["id"],"async_job":{
            "submit_path":"graphql","submit_method":"post","job_id_path":"job.id",
            "poll_path":"graphql","poll_method":"post","poll_body":{"query":"query { currentBulkOperation { id status } }"},
            "status_path":"job.status","done_values":["done"],"failed_values":["failed"],
            "format":"ndjson","download_url_path":"job.url","allowed_download_hosts":["files.example.com"],
            "ndjson_parent_id_field":"__parentId"
        }
    }]))
}

#[test]
fn bulk_jobs_validate_exact_hosts_polling_and_child_routing() {
    let mut source = bulk_source();
    source["streams"][0]["child_tables"] = json!([{
        "name":"items", "array_path":"items.nodes","parent_fk_column":"order_id","primary_key":["id"],
        "ndjson_id_prefix":"gid://shopify/LineItem/","ndjson_type_field":"__typename","ndjson_type_value":"LineItem"
    }]);
    assert!(!rejected(source.clone()));
    for host in [
        "https://files.example.com",
        "files.example.com:443",
        "*.example.com",
        "files.example.com/",
        "Files.example.com",
        "files..example.com",
        "-bad.example.com",
        "files.localhost",
        "192.0.2.1",
        "127.1",
        "[2001:db8::1]",
    ] {
        let mut s = source.clone();
        s["streams"][0]["async_job"]["allowed_download_hosts"] = json!([host]);
        assert!(rejected(s), "{host}");
    }
    for (key, value) in [
        ("poll_method", json!("get")),
        ("poll_body", json!({"query":"mutation { orderCancel }"})),
        ("submit_errors_path", json!("data..errors")),
        ("format", json!("csv")),
        ("ndjson_parent_id_field", Value::Null),
    ] {
        let mut s = source.clone();
        s["streams"][0]["async_job"][key] = value;
        assert!(rejected(s), "{key}");
    }
    for (key, value) in [
        ("ndjson_id_prefix", json!("")),
        ("ndjson_type_field", Value::Null),
        ("ndjson_type_value", Value::Null),
    ] {
        let mut s = source.clone();
        s["streams"][0]["child_tables"][0][key] = value;
        assert!(rejected(s), "{key}");
    }
}

#[test]
fn insert_only_is_v2_only() {
    let mut source = valid();
    source["streams"][0]["write_disposition"] = json!("insert_only");
    assert!(rejected(source.clone()));
    source["schema"] = json!("archway.rest-source/2");
    assert!(!rejected(source));
}

#[test]
fn replace_child_requires_a_full_refresh_parent() {
    let mut spec: RestSourceSpec = serde_json::from_value(v2(json!([
        {"name":"projects", "path":"/projects"},
        {"name":"tasks","path":"/projects/{id}/tasks", "write_disposition":"replace","primary_key":["id"],
        "parent_stream":{"stream":"projects","parent_key":"id","placeholder":"id"}}
    ]))).unwrap();
    spec.validate().unwrap();
    spec.streams[0].incremental = Some(
        serde_json::from_value(json!({
            "cursor_field":"updated", "cursor_param":"since", "cursor_format":"epoch_seconds"
        }))
        .unwrap(),
    );
    assert!(matches!(
        spec.validate(),
        Err(archway_data_rest::RestError::Invalid(
            "replace child stream cannot depend on incremental parent"
        ))
    ));
    spec.streams[1].write_disposition = archway_data_rest::WriteDisposition::Merge;
    spec.validate().unwrap();
}

#[test]
fn replace_grandchild_requires_a_full_refresh_root() {
    let mut spec: RestSourceSpec = serde_json::from_value(v2(json!([
        {"name":"projects", "path":"/projects",
         "incremental":{"cursor_field":"updated", "cursor_param":"since", "cursor_format":"epoch_seconds"}},
        {"name":"tasks", "path":"/projects/{id}/tasks", "write_disposition":"merge", "primary_key":["id"],
         "parent_stream":{"stream":"projects", "parent_key":"id", "placeholder":"id"}},
        {"name":"comments", "path":"/tasks/{id}/comments", "write_disposition":"replace",
         "parent_stream":{"stream":"tasks", "parent_key":"id", "placeholder":"id"}}
    ]))).unwrap();
    assert!(matches!(
        spec.validate(),
        Err(archway_data_rest::RestError::Invalid(
            "replace child stream cannot depend on incremental parent"
        ))
    ));
    spec.streams[0].incremental = None;
    spec.validate().unwrap();
}

#[test]
fn declarative_types_vars_and_views_are_v2_only() {
    for (key, empty) in [("vars", json!({})), ("compat_views", Value::Null)] {
        let mut s = valid();
        s[key] = empty;
        assert!(
            serde_json::from_value::<RestSourceSpec>(s).is_err(),
            "{key}"
        );
    }
    for (key, empty) in [
        ("column_types", json!({})),
        ("compat_view", Value::Null),
        ("compat_column_aliases", json!({})),
    ] {
        let mut s = valid();
        s["streams"][0][key] = empty;
        assert!(
            serde_json::from_value::<RestSourceSpec>(s).is_err(),
            "{key}"
        );
    }
    let source = v2(json!([{
        "name":"orders", "path":"orders", "projection":{}, "primary_key":["id"],
        "column_map":{"orderId":"id"}, "column_types":{"id":"bigint"}, "compat_view":"orders",
        "child_tables":[{"name":"items", "array_path":"items", "parent_fk_column":"order_id",
        "primary_key":["order_id"], "column_map":{"itemId":"id"}, "column_types":{"order_id":"bigint"},
        "compat_view":"items", "compat_column_aliases":{"order_id":"parent_id"}}]
    }]));
    assert!(!rejected(source.clone()));
    for (key, value) in [
        ("column_types", json!({"unknown":"bigint"})),
        ("column_types", json!({"id":"bigint","ID":"double"})),
        ("column_types", json!({"invalid-key":"date"})),
        ("compat_view", json!("bad name")),
        ("compat_column_aliases", json!({"missing":"alias"})),
        ("compat_column_aliases", json!({"id":"bad name"})),
    ] {
        for child in [true, false] {
            let mut s = source.clone();
            let table = if child {
                &mut s["streams"][0]["child_tables"][0]
            } else {
                &mut s["streams"][0]
            };
            table[key] = value.clone();
            assert!(rejected(s), "{key}, child {child}");
        }
    }
    let mut s = source.clone();
    s["streams"][0]["child_tables"][0]["compat_view"] = json!("ORDERS");
    assert!(rejected(s));
    let mut s = source;
    s["compat_views"] = json!({"enabled":true,"view_schema":"bad schema"});
    assert!(rejected(s));
}

#[test]
fn compatibility_views_and_aliases_require_stream_projection() {
    let mut source = v2(json!([{
        "name":"orders", "path":"orders", "primary_key":["id"], "column_map":{"id":"id"},
        "child_tables":[{"name":"items", "array_path":"items", "parent_fk_column":"order_id",
            "primary_key":["order_id"], "column_map":{"id":"id"}}]
    }]));
    source["compat_views"] = json!({"enabled":true});
    let spec: RestSourceSpec = serde_json::from_value(source.clone()).unwrap();
    spec.validate().unwrap();
    for (key, value) in [
        ("compat_view", json!("orders_view")),
        ("compat_column_aliases", json!({"id":"external_id"})),
    ] {
        for table in ["/streams/0", "/streams/0/child_tables/0"] {
            let mut s = source.clone();
            s.pointer_mut(table).unwrap()[key] = value.clone();
            let mut spec: RestSourceSpec = serde_json::from_value(s).unwrap();
            assert!(spec.validate().is_err(), "{table}/{key}");
            spec.compat_views = None;
            assert!(
                spec.validate().is_err(),
                "{table}/{key} without automatic views"
            );
        }
    }
}

#[test]
fn default_view_schema_accepts_the_longest_source_name() {
    let mut source = v2(json!([{"name":"orders", "path":"orders"}]));
    source["compat_views"] = json!({"enabled":true});
    source["name"] = json!("a".repeat(49));
    let mut spec: RestSourceSpec = serde_json::from_value(source).unwrap();
    spec.validate().unwrap();
    spec.name = "a".repeat(56);
    assert!(spec.validate().is_err());
}

#[test]
fn omitting_incremental_filters_on_cursor_pages_is_opt_in_and_v2_only() {
    let mut source = valid();
    let flag = "omit_incremental_on_next_page";
    source["streams"][0]["pagination"] = json!({
        "type":"cursor", "next_path":"next", "param":"cursor", "location":"query_param"
    });
    let original = source["streams"][0]["pagination"].clone();
    for explicit_false in [false, true] {
        if explicit_false {
            source["streams"][0]["pagination"][flag] = json!(false);
        }
        let spec: RestSourceSpec = serde_json::from_value(source.clone()).unwrap();
        spec.validate().unwrap();
        assert_eq!(
            serde_json::to_value(&spec.streams[0].pagination).unwrap(),
            original
        );
    }
    source["streams"][0]["pagination"][flag] = json!(true);
    assert!(serde_json::from_value::<RestSourceSpec>(source.clone()).is_err());
    source["schema"] = json!("archway.rest-source/2");
    let mut spec: RestSourceSpec = serde_json::from_value(source).unwrap();
    spec.validate().unwrap();
    assert_eq!(
        serde_json::to_value(&spec.streams[0].pagination).unwrap()[flag],
        true
    );
    spec.schema = "archway.rest-source/1".into();
    assert!(spec.validate().is_err());
}

#[test]
fn cursor_templates_require_v2_a_placeholder_and_no_control_characters() {
    let mut spec = valid();
    spec["streams"][0]["incremental"] = json!({
        "cursor_field":"datetime","cursor_param":"filter","cursor_format":"iso8601",
        "cursor_template":"greater-or-equal(datetime,{{cursor}})"
    });
    assert!(rejected(spec.clone()));
    let mut null_template = spec.clone();
    null_template["streams"][0]["incremental"]["cursor_template"] = Value::Null;
    assert!(rejected(null_template));
    spec["schema"] = json!("archway.rest-source/2");
    assert!(!rejected(spec.clone()));
    for template in [
        "",
        "{cursor}",
        "{{cursor}}\r",
        "\n{{cursor}}",
        "{{cursor}}\0",
    ] {
        spec["streams"][0]["incremental"]["cursor_template"] = json!(template);
        assert!(rejected(spec.clone()));
    }
}

#[test]
fn replace_windows_require_complete_typed_v2_merge_reports() {
    let source = v2(json!([{
        "name":"spend","path":"daily","write_disposition":"merge","primary_key":["day","account"],
        "column_types":{"day":"date","account":"bigint"},
        "replace_window":{"date_column":"day","lookback_days":30,"partition_columns":["account"]}
    }]));
    assert!(!rejected(source.clone()));
    for (key, value) in [
        ("date_column", json!("account")),
        ("date_column", json!("day'")),
        ("lookback_days", json!(0)),
        ("partition_columns", json!(["day"])),
        ("partition_columns", json!(["account", "account"])),
        ("partition_columns", json!(["unknown"])),
        ("unknown", json!(true)),
    ] {
        let mut bad = source.clone();
        bad["streams"][0]["replace_window"][key] = value;
        assert!(rejected(bad), "{key}");
    }
    for (key, value) in [
        ("write_disposition", json!("scd2")),
        ("max_records", json!(5)),
        (
            "incremental",
            json!({"cursor_field":"day","cursor_param":"since","cursor_format":"string"}),
        ),
    ] {
        let mut bad = source.clone();
        bad["streams"][0][key] = value;
        assert!(rejected(bad), "{key}");
    }
    let mut legacy = valid();
    legacy["streams"][0]["replace_window"] = Value::Null;
    assert!(rejected(legacy));
}

#[test]
fn replace_by_parent_requires_a_typed_v2_merge_child() {
    let source = v2(json!([
        {"name":"products", "path":"/products", "write_disposition":"merge", "primary_key":["id"]},
        {"name":"variants", "path":"/products/{product_id}/variants",
         "write_disposition":"merge", "primary_key":["product_id","id"],
         "column_types":{"product_id":"bigint"}, "replace_by_parent":true,
         "parent_stream":{"stream":"products", "parent_key":"id", "placeholder":"product_id",
                          "inject_field":"product_id"}}
    ]));
    assert!(!rejected(source.clone()));
    let spec: RestSourceSpec = serde_json::from_value(source.clone()).unwrap();
    assert!(spec.streams[1].replace_by_parent);
    let wire = serde_json::to_value(&spec).unwrap();
    assert_eq!(wire["streams"][1]["replace_by_parent"], true);
    assert!(wire["streams"][0].get("replace_by_parent").is_none());

    let mut v1 = source.clone();
    v1["schema"] = json!("archway.rest-source/1");
    assert!(rejected(v1));
    for value in [json!(true), json!(false), Value::Null] {
        let mut legacy = valid();
        legacy["streams"][0]["replace_by_parent"] = value.clone();
        assert!(rejected(legacy), "v1 replace_by_parent {value}");
    }
    let mut varchar = source.clone();
    varchar["streams"][1]["column_types"] = json!({"product_id":"varchar"});
    assert!(!rejected(varchar), "varchar parent key");
    let mut disabled = source.clone();
    disabled["streams"][1]["replace_by_parent"] = json!(false);
    disabled["streams"][1]["primary_key"] = json!(["id"]);
    assert!(!rejected(disabled), "explicit false on v2");
    let mut root = source.clone();
    root["streams"][0]["replace_by_parent"] = json!(true);
    assert!(rejected(root), "root stream");
    for (key, value) in [
        ("write_disposition", json!("append")),
        ("write_disposition", json!("replace")),
        ("write_disposition", json!("insert_only")),
        ("column_types", json!({})),
        ("column_types", json!({"product_id":"json"})),
        ("column_types", json!({"product_id":"double"})),
        ("column_types", json!({"product_id":"decimal"})),
        ("column_types", json!({"product_id":"boolean"})),
        ("column_types", json!({"product_id":"date"})),
        ("column_types", json!({"product_id":"timestamptz"})),
        ("column_types", json!({"id":"bigint"})),
        ("primary_key", json!(["id"])),
        ("max_records", json!(5)),
        (
            "incremental",
            json!({"cursor_field":"updated_at","cursor_param":"since","cursor_format":"iso8601"}),
        ),
        (
            "child_tables",
            json!([{"name":"variant_images","array_path":"images","parent_fk_column":"variant_id",
                    "primary_key":["variant_id","_archway_array_index"]}]),
        ),
    ] {
        let mut bad = source.clone();
        bad["streams"][1][key] = value;
        assert!(rejected(bad), "{key}");
    }
    let mut no_fk = source;
    no_fk["streams"][1]["parent_stream"]
        .as_object_mut()
        .unwrap()
        .remove("inject_field");
    assert!(rejected(no_fk), "missing parent key column");
}

#[test]
fn fan_out_limits_reach_a_million_parents_and_pages() {
    let source = json!({"schema":"archway.rest-source/2","name":"source_1","base_url":"https://api.example.com","streams":[
        {"name":"projects", "path":"/projects"},
        {"name":"tasks", "path":"/projects/{project_id}/tasks", "max_pages": 1_000_000,
         "parent_stream":{"stream":"projects", "parent_key":"id", "placeholder":"project_id",
                          "max_parents": 1_000_000}}
    ]});
    assert!(!rejected(source.clone()));
    let mut unlimited = source.clone();
    unlimited["streams"][1]["parent_stream"]
        .as_object_mut()
        .unwrap()
        .remove("max_parents");
    assert!(!rejected(unlimited));
    let mut pages = source;
    pages["streams"][1]["max_pages"] = json!(1_000_001);
    assert!(rejected(pages));
}

#[test]
fn async_job_count_paths_and_window_timezone_round_trip_and_validate() {
    use archway_data_rest::ReplaceWindowSpec;
    let window: ReplaceWindowSpec = serde_json::from_value(json!({
        "date_column":"date", "lookback_days":28, "timezone":"America/New_York",
        "exact_window_days":28
    }))
    .unwrap();
    // 02:00 UTC on Jan 2 is still Jan 1 in New York: 28 days ending Jan 1 start Dec 5.
    let now = chrono::DateTime::parse_from_rfc3339("2027-01-02T02:00:00Z")
        .unwrap()
        .to_utc();
    assert_eq!(
        window.start_date(now).unwrap(),
        chrono::NaiveDate::from_ymd_opt(2026, 12, 5).unwrap()
    );
    let utc: ReplaceWindowSpec =
        serde_json::from_value(json!({"date_column":"date", "lookback_days":28})).unwrap();
    assert_eq!(
        utc.start_date(now).unwrap(),
        chrono::NaiveDate::from_ymd_opt(2026, 12, 5).unwrap()
    );
    assert!(
        serde_json::to_value(&utc)
            .unwrap()
            .get("timezone")
            .is_none()
    );
    let bad: ReplaceWindowSpec = serde_json::from_value(
        json!({"date_column":"date", "lookback_days":28, "timezone":"Mars/Olympus"}),
    )
    .unwrap();
    assert!(bad.start_date(now).is_err());

    let job: archway_data_rest::AsyncJobSpec = serde_json::from_value(json!({
        "submit_path":"/bulk", "submit_method":"post", "job_id_path":"id", "poll_path":"/bulk",
        "status_path":"status", "done_values":["COMPLETED"], "failed_values":["FAILED"],
        "format":"ndjson", "object_count_path":"data.node.objectCount",
        "root_object_count_path":"data.node.rootObjectCount"
    }))
    .unwrap();
    assert_eq!(
        job.object_count_path.as_deref(),
        Some("data.node.objectCount")
    );
    assert_eq!(
        job.root_object_count_path.as_deref(),
        Some("data.node.rootObjectCount")
    );
}
