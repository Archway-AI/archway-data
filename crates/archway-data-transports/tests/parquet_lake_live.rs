#![forbid(unsafe_code)]
use archway_data_destinations::{
    DestinationBackend, DestinationError, DestinationPublishRequest, ParquetLakeConfig,
    ParquetLakeDestination, TransportErrorCode, parquet_lake::ParquetManifest,
};
use archway_data_transports::LiveParquetObjectTransport;
use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use ring::{
    hmac,
    signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey},
};
use rsa::{PrivateKey, pkcs1::EncodeRsaPublicKey, pkcs8::EncodePrivateKey};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock, Mutex},
};

static KEY: LazyLock<PrivateKey> =
    LazyLock::new(|| PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap());

#[derive(Default)]
struct Bucket {
    region: String,
    objects: BTreeMap<String, Bytes>,
    puts: usize,
    grants: usize,
    reject: bool,
    lose_commit_ack: bool,
}
type Shared = Arc<Mutex<Bucket>>;

fn verify_signature(region: &str, method: &Method, uri: &Uri, headers: &HeaderMap, body: &[u8]) {
    let hash = format!("{:x}", Sha256::digest(body));
    assert_eq!(headers["x-amz-content-sha256"], hash);
    let timestamp = headers["x-amz-date"].to_str().unwrap();
    let date = &timestamp[..8];
    let scope = format!("{date}/{region}/s3/aws4_request");
    let signed = if method == Method::PUT {
        "content-type;host;if-none-match;x-amz-content-sha256;x-amz-date"
    } else {
        "host;x-amz-content-sha256;x-amz-date"
    };
    let auth = headers["authorization"].to_str().unwrap();
    let signature = auth
        .strip_prefix(&format!(
            "AWS4-HMAC-SHA256 Credential=example/{scope}, SignedHeaders={signed}, Signature="
        ))
        .unwrap();
    let signed_fields = signed
        .split(';')
        .map(|name| format!("{name}:{}", headers[name].to_str().unwrap()))
        .collect::<Vec<_>>()
        .join("\n");
    let canonical = [
        method.as_str(),
        uri.path(),
        "",
        &signed_fields,
        "",
        signed,
        &hash,
    ]
    .join("\n");
    let signed_bytes = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{:x}",
        Sha256::digest(canonical.as_bytes())
    );
    let key = scope.split('/').fold(
        hmac::Key::new(hmac::HMAC_SHA256, b"AWS4mock-only"),
        |key, item| {
            hmac::Key::new(
                hmac::HMAC_SHA256,
                hmac::sign(&key, item.as_bytes()).as_ref(),
            )
        },
    );
    hmac::verify(
        &key,
        signed_bytes.as_bytes(),
        &data_encoding::HEXLOWER
            .decode(signature.as_bytes())
            .unwrap(),
    )
    .unwrap();
}

fn grant(body: &[u8]) -> Response {
    let form = url::form_urlencoded::parse(body).collect::<BTreeMap<_, _>>();
    assert_eq!(
        form["grant_type"],
        "urn:ietf:params:oauth:grant-type:jwt-bearer"
    );
    let (message, signature) = form["assertion"].rsplit_once('.').unwrap();
    let public = KEY.to_public_key().to_pkcs1_der().unwrap();
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, public.as_bytes())
        .verify(
            message.as_bytes(),
            &URL_SAFE_NO_PAD.decode(signature).unwrap(),
        )
        .unwrap();
    let (_, payload) = message.split_once('.').unwrap();
    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap();
    assert_eq!(
        claims["scope"],
        "https://www.googleapis.com/auth/devstorage.read_write"
    );
    Json(json!({"access_token":"mock-only","expires_in":3600})).into_response()
}

async fn serve(
    State(shared): State<Shared>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut bucket = shared.lock().unwrap();
    let path = uri.path();
    let key = if path == "/token" {
        bucket.grants += 1;
        return grant(&body);
    } else if let Some(name) = path.strip_prefix("/bucket/") {
        verify_signature(&bucket.region, &method, &uri, &headers, &body);
        if method != Method::GET {
            assert_eq!(method, Method::PUT);
            assert_eq!(headers["if-none-match"], "*");
        }
        name.replace("%3D", "=")
    } else {
        assert!(headers["authorization"] == "Bearer mock-only");
        if method == Method::GET {
            assert_eq!(uri.query(), Some("alt=media"));
            path.strip_prefix("/storage/v1/b/bucket/o/")
                .unwrap()
                .replace("%2F", "/")
                .replace("%3D", "=")
        } else {
            assert_eq!(method, Method::POST);
            assert_eq!(path, "/upload/storage/v1/b/bucket/o");
            let query = url::form_urlencoded::parse(uri.query().unwrap().as_bytes())
                .collect::<BTreeMap<_, _>>();
            assert_eq!(query["uploadType"], "media");
            assert_eq!(query["ifGenerationMatch"], "0");
            query["name"].to_string()
        }
    };
    if bucket.reject {
        return (StatusCode::FORBIDDEN, "mock-only").into_response();
    }
    if method == Method::GET {
        return match bucket.objects.get(&key) {
            Some(value) => value.clone().into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        };
    }
    bucket.puts += 1;
    if bucket.objects.contains_key(&key) {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    if key.ends_with(".json") {
        assert_eq!(key, "prefix/shop/_archway_manifests/run.json");
        let manifest: ParquetManifest = serde_json::from_slice(&body).unwrap();
        assert_eq!(manifest.tables.len(), 1);
        let part = &manifest.tables[0];
        assert_eq!(part.rows, 3);
        let (name, content) = bucket.objects.first_key_value().unwrap();
        assert!(part.uri.ends_with(name));
        assert_eq!(part.sha256, format!("{:x}", Sha256::digest(content)));
    } else {
        assert!(key.starts_with("prefix/shop/orders/dt="));
        assert!(key.ends_with("/publish_id=run/part-0000.parquet"));
        assert!(body.starts_with(b"PAR1") && body.ends_with(b"PAR1"));
    }
    let lose_ack = key.ends_with(".json") && bucket.lose_commit_ack;
    bucket.objects.insert(key, body);
    if lose_ack {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    StatusCode::OK.into_response()
}

async fn round_trip(scheme: &str) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let bucket = Shared::default();
    let app = Router::new().fallback(serve).with_state(bucket.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().canonicalize().unwrap().join("orders.duckdb");
    duckdb::Connection::open(&source)
        .unwrap()
        .execute_batch("CREATE TABLE orders AS SELECT * FROM range(3)")
        .unwrap();
    let mut config: ParquetLakeConfig = serde_json::from_value(
        json!({"base_uri":format!("{scheme}://bucket/prefix"),"endpoint_url":origin}),
    )
    .unwrap();
    let env = if scheme == "gs" {
        config.gcs_credential_env = Some("CREDENTIAL".into());
        let body = STANDARD.encode(KEY.to_pkcs8_der().unwrap().as_bytes());
        let dash = "-----";
        let pem = format!("{dash}BEGIN PRIVATE KEY{dash}\n{body}\n{dash}END PRIVATE KEY{dash}\n");
        let doc = json!({"type":"service_account","client_email":"example@example.invalid","private_key":pem,"token_uri":format!("{origin}/token")});
        BTreeMap::from([("CREDENTIAL".into(), doc.to_string())])
    } else {
        config.access_key_env = Some("ACCESS".into());
        config.secret_key_env = Some("SECRET".into());
        bucket.lock().unwrap().region = if scheme == "s3" { "us-east-1" } else { "auto" }.into();
        BTreeMap::from([
            ("ACCESS".into(), "example".into()),
            ("SECRET".into(), "mock-only".into()),
        ])
    };
    let mut dest = ParquetLakeDestination::new(
        config,
        &env,
        Some(Box::new(LiveParquetObjectTransport::new())),
    )
    .unwrap();
    let request = DestinationPublishRequest::new("shop", source).with_publish_id("run");
    if scheme == "r2" {
        bucket.lock().unwrap().lose_commit_ack = true;
        assert!(matches!(
            dest.publish(&request),
            Err(DestinationError::CommitUncertain { .. })
        ));
    }
    let first = dest.publish(&request).unwrap();
    assert_eq!(first.replayed, scheme == "r2");
    assert_eq!(first.rows_exported, 3);
    assert!(!format!("{first:?}").contains("mock-only"));
    let second = dest.publish(&request).unwrap();
    assert!(second.replayed);
    assert_eq!(second.bytes_written, 0);
    {
        let mut mock = bucket.lock().unwrap();
        assert_eq!(mock.puts, 2);
        assert_eq!(mock.objects.len(), 2);
        if scheme == "gs" {
            assert_eq!(mock.grants, 2);
        }
        let part = mock
            .objects
            .iter_mut()
            .find(|(name, _)| name.ends_with(".parquet"))
            .unwrap();
        *part.1 = Bytes::from_static(b"changed");
    }
    assert!(matches!(
        dest.publish(&request),
        Err(DestinationError::Parity(_))
    ));
    bucket.lock().unwrap().reject = true;
    let failure = dest.publish(&request).unwrap_err();
    assert!(!format!("{failure:?}").contains("mock-only"));
    assert!(
        matches!(failure,DestinationError::Transport(t) if t.code==TransportErrorCode::PermissionDenied)
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_and_r2_verify_sigv4_and_replay() {
    round_trip("s3").await;
    round_trip("r2").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gcs_verifies_jwt_and_replays_without_uploads() {
    round_trip("gs").await;
}
