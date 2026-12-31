//! Conditional, streaming object writes for S3-compatible stores and GCS.

use crate::{Error, Result, block_on, gcp_auth::Auth, http_error};
use archway_data_destinations::{TransportErrorCode::*, parquet_lake::*};
use chrono::Utc;
use data_encoding::HEXLOWER;
use reqwest::{Body, Client, Method, RequestBuilder, Response, header};
use ring::hmac;
use sha2::{Digest, Sha256};
use std::{path::Path, time::Duration};
use tokio_util::io::ReaderStream;
use url::{Position, Url};

/// The destination configures this transport with one target's credentials per publish.
#[derive(Default)]
pub struct LiveParquetObjectTransport {
    session: Option<Session>,
}

struct Session {
    client: Client,
    origin: String,
    root: String,
    bucket: String,
    auth: Access,
}

enum Access {
    Aws(Signer),
    Google(Box<Auth>),
}

struct Signer {
    region: String,
    access_key: String,
    secret: String,
}

fn mac(key: &[u8], data: &str) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data.as_bytes())
}

impl Signer {
    fn sign(
        &self,
        client: &Client,
        method: Method,
        url: Url,
        hash: &str,
        upload_type: Option<&str>,
    ) -> Result<RequestBuilder> {
        let timestamp = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let date = &timestamp[..8];
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let host = &url[Position::BeforeHost..Position::AfterPort];
        let mut fields = std::collections::BTreeMap::from([
            ("host", host),
            ("x-amz-content-sha256", hash),
            ("x-amz-date", timestamp.as_str()),
        ]);
        if let Some(mime) = upload_type {
            fields.insert("content-type", mime);
            fields.insert("if-none-match", "*");
        }
        let headers = fields.keys().copied().collect::<Vec<_>>().join(";");
        let mut canonical = format!("{method}\n{}\n\n", url.path());
        for (name, value) in fields {
            canonical.push_str(&format!("{name}:{value}\n"));
        }
        canonical.push_str(&format!("\n{headers}\n{hash}"));
        let digest = HEXLOWER.encode(&Sha256::digest(canonical.as_bytes()));
        let input = format!("AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{digest}");
        let date_key = mac(format!("AWS4{}", self.secret).as_bytes(), date);
        let region_key = mac(date_key.as_ref(), &self.region);
        let service_key = mac(region_key.as_ref(), "s3");
        let signing_key = mac(service_key.as_ref(), "aws4_request");
        let signature = HEXLOWER.encode(mac(signing_key.as_ref(), &input).as_ref());
        let mut auth = header::HeaderValue::from_str(&format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={headers}, Signature={signature}",
            self.access_key
        )).map_err(|_|Error::new(AuthFailed))?;
        auth.set_sensitive(true);
        Ok(client
            .request(method, url)
            .header("x-amz-content-sha256", hash)
            .header("x-amz-date", timestamp)
            .header(header::AUTHORIZATION, auth))
    }
}

fn denied() -> Error {
    Error::new(PermissionDenied)
}
fn io(_: std::io::Error) -> Error {
    Error::new(IoFailed)
}

impl Session {
    fn new(config: &ParquetLakeConfig, credentials: ParquetCredentials<'_>) -> Result<Self> {
        config.validate().map_err(|_| denied())?;
        let (scheme, rest) = config.base_uri.split_once("://").ok_or_else(denied)?;
        let bucket = rest.split('/').next().ok_or_else(denied)?.to_owned();
        let (origin, auth) = match (scheme, credentials) {
            (
                "s3" | "r2",
                ParquetCredentials::S3 {
                    access_key,
                    secret_key,
                },
            ) => {
                if access_key.is_empty()
                    || !access_key
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
                    || secret_key.is_empty()
                {
                    return Err(Error::new(AuthFailed));
                }
                let region = config.region.as_deref().unwrap_or(if scheme == "r2" {
                    "auto"
                } else {
                    "us-east-1"
                });
                let signer = Signer {
                    region: region.into(),
                    access_key: access_key.into(),
                    secret: secret_key.into(),
                };
                (
                    format!("https://s3.{region}.amazonaws.com"),
                    Access::Aws(signer),
                )
            }
            ("gs", ParquetCredentials::Gcs { service_account }) => {
                let value =
                    serde_json::from_str(service_account).map_err(|_| Error::new(AuthFailed))?;
                let local = config
                    .endpoint_url
                    .as_ref()
                    .is_some_and(|s| s.starts_with("http://"));
                let auth = Auth::for_storage(value, local)?;
                (
                    "https://storage.googleapis.com".to_string(),
                    Access::Google(Box::new(auth)),
                )
            }
            _ => return Err(denied()),
        };
        let origin = config
            .endpoint_url
            .as_ref()
            .unwrap_or(&origin)
            .trim_end_matches('/')
            .to_owned();
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .resolve("localhost", std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(3600))
            .build()
            .map_err(|_| Error::new(ConnectionFailed))?;
        Ok(Self {
            client,
            origin,
            root: format!("{scheme}://{bucket}/"),
            bucket,
            auth,
        })
    }

    async fn request(&mut self, uri: &str, upload: Option<(&Path, &str)>) -> Result<Response> {
        let key = uri.strip_prefix(&self.root).ok_or_else(denied)?;
        if key.split('/').any(|s| {
            matches!(s, "" | "." | "..")
                || !s
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-._~=".contains(&c))
        }) {
            return Err(denied());
        }
        // The validated key alphabet leaves '=' as the only reserved character within a segment.
        let encoded = key.replace('=', "%3D");
        let client = &self.client;
        let origin = &self.origin;
        let bucket = &self.bucket;
        let mime = if key.ends_with(".json") {
            "application/json"
        } else {
            "application/vnd.apache.parquet"
        };
        let mut request = match &mut self.auth {
            Access::Aws(signer) => {
                let url =
                    Url::parse(&format!("{origin}/{bucket}/{encoded}")).map_err(|_| denied())?;
                if let Some((_, hash)) = upload {
                    signer
                        .sign(client, Method::PUT, url, hash, Some(mime))?
                        .header(header::IF_NONE_MATCH, "*")
                } else {
                    signer.sign(
                        client,
                        Method::GET,
                        url,
                        &HEXLOWER.encode(&Sha256::digest([])),
                        None,
                    )?
                }
            }
            Access::Google(auth) => {
                let req = if upload.is_some() {
                    client
                        .post(format!("{origin}/upload/storage/v1/b/{bucket}/o"))
                        .query(&[
                            ("uploadType", "media"),
                            ("name", key),
                            ("ifGenerationMatch", "0"),
                        ])
                } else {
                    let name = encoded.replace('/', "%2F");
                    client.get(format!("{origin}/storage/v1/b/{bucket}/o/{name}?alt=media"))
                };
                req.bearer_auth(auth.token(client).await?)
            }
        };
        if let Some((path, _)) = upload {
            let file = tokio::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(path)
                .await
                .map_err(io)?;
            let metadata = file.metadata().await.map_err(io)?;
            if !metadata.is_file() {
                return Err(Error::new(IoFailed));
            }
            request = request
                .header(header::CONTENT_TYPE, mime)
                .header(header::CONTENT_LENGTH, metadata.len())
                .body(Body::wrap_stream(ReaderStream::new(file)));
        }
        let response = request.send().await.map_err(http_error)?;
        match response.status().as_u16() {
            200 | 201 => Ok(response),
            404 if upload.is_none() => Err(Error::new(TableNotFound)),
            412 if upload.is_some() => Err(Error::new(ConstraintViolation)),
            401 => Err(Error::new(AuthFailed)),
            403 => Err(denied()),
            408 | 504 => Err(Error::new(Timeout)),
            _ => Err(Error::new(TransportFailed)),
        }
    }
}

impl LiveParquetObjectTransport {
    pub fn new() -> Self {
        Self::default()
    }

    fn session(&mut self) -> Result<&mut Session> {
        self.session.as_mut().ok_or_else(denied)
    }
}

impl ParquetObjectTransport for LiveParquetObjectTransport {
    fn configure(
        &mut self,
        config: &ParquetLakeConfig,
        credentials: ParquetCredentials<'_>,
    ) -> Result<()> {
        self.session = None;
        self.session = Some(Session::new(config, credentials)?);
        Ok(())
    }

    fn read_manifest(&mut self, uri: &str) -> Result<Option<Vec<u8>>> {
        block_on(async {
            let mut response = match self.session()?.request(uri, None).await {
                Err(e) if e.code == TableNotFound => return Ok(None),
                other => other?,
            };
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(http_error)? {
                if chunk.len() > MAX_MANIFEST_BYTES - bytes.len() {
                    return Err(Error::new(InvalidResponse));
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(Some(bytes))
        })
    }

    fn create(&mut self, uri: &str, file: &Path, sha256: &str) -> Result<bool> {
        block_on(async {
            match self.session()?.request(uri, Some((file, sha256))).await {
                Err(e) if e.code == ConstraintViolation => Ok(false),
                result => result.map(|_| true),
            }
        })
    }

    fn checksum(&mut self, uri: &str) -> Result<(String, u64)> {
        block_on(async {
            let mut response = self.session()?.request(uri, None).await?;
            let mut hash = Sha256::new();
            let mut size = 0;
            while let Some(chunk) = response.chunk().await.map_err(http_error)? {
                hash.update(&chunk);
                size += chunk.len() as u64;
            }
            Ok((HEXLOWER.encode(&hash.finalize()), size))
        })
    }
}
