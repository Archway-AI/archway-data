//! Immutable Parquet parts. The manifest is the commit point and the only source
//! of published file lists. A failed attempt can leave unreferenced parts.

use crate::{
    DestinationBackend, DestinationCapability, DestinationError, DestinationPublishReceipt,
    DestinationPublishRequest, PostPublishVerification, PublishProgress, Result, SharedTransport,
    TransportError, TransportErrorCode, WriteMode,
    error::{io_err, transport},
    export::{ExportPlan, ExportedFile, export_parquet_compressed},
    inspect_source, settle_verification,
    util::{
        create_dir_0700_all, fsync_dir, open_nofollow, path_from_file_uri, require_env,
        require_identifier, sha256_file, sha256_hex,
    },
};
use archway_data_core::{read_regular_file_bounded, refuse_symlink_components};
use chrono::{NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::Permissions,
    io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Instant,
};

pub const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;

pub use archway_data_manifest::{ParquetCompression, ParquetLakeConfig};

fn invalid(message: &str) -> DestinationError {
    DestinationError::InvalidConfig(message.into())
}

/// Credentials scoped to this target. The transport must never render these in diagnostics.
pub enum ParquetCredentials<'a> {
    Local,
    S3 {
        access_key: &'a str,
        secret_key: &'a str,
    },
    Gcs {
        service_account: &'a str,
    },
}

type ObjectResult<T> = Result<T, TransportError>;

pub trait ParquetObjectTransport: Send {
    fn configure(
        &mut self,
        config: &ParquetLakeConfig,
        credentials: ParquetCredentials<'_>,
    ) -> ObjectResult<()>;
    /// Return None only for a missing object. Bound the read to MAX_MANIFEST_BYTES.
    fn read_manifest(&mut self, uri: &str) -> ObjectResult<Option<Vec<u8>>>;
    /// Create only if absent. False means another attempt already created this key.
    fn create(&mut self, uri: &str, file: &Path, sha256: &str) -> ObjectResult<bool>;
    /// Hash the actual bytes, including on retries following an interrupted upload.
    fn checksum(&mut self, uri: &str) -> ObjectResult<(String, u64)>;
}

#[derive(Default)]
pub struct LocalParquetObjectTransport;

fn io_failed<T>(_: T) -> TransportError {
    TransportError::new(TransportErrorCode::IoFailed)
}

impl LocalParquetObjectTransport {
    pub fn new() -> Self {
        Self
    }
    fn path(uri: &str) -> ObjectResult<PathBuf> {
        let path = path_from_file_uri(uri).map_err(io_failed)?;
        refuse_symlink_components(&path).map_err(io_failed)?;
        Ok(path)
    }
}

impl ParquetObjectTransport for LocalParquetObjectTransport {
    fn configure(
        &mut self,
        _: &ParquetLakeConfig,
        credentials: ParquetCredentials<'_>,
    ) -> ObjectResult<()> {
        match credentials {
            ParquetCredentials::Local => Ok(()),
            _ => Err(TransportError::new(TransportErrorCode::PermissionDenied)),
        }
    }

    fn read_manifest(&mut self, uri: &str) -> ObjectResult<Option<Vec<u8>>> {
        let path = Self::path(uri)?;
        if !path.try_exists().map_err(io_failed)? {
            return Ok(None);
        }
        read_regular_file_bounded(&path, MAX_MANIFEST_BYTES)
            .map(Some)
            .map_err(io_failed)
    }

    fn create(&mut self, uri: &str, file: &Path, _: &str) -> ObjectResult<bool> {
        let path = Self::path(uri)?;
        let dir = path.parent().ok_or_else(|| io_failed(()))?;
        create_dir_0700_all(dir).map_err(io_failed)?;
        let mut temp = tempfile::NamedTempFile::new_in(dir).map_err(io_failed)?;
        let mut input = open_nofollow(file).map_err(io_failed)?;
        io::copy(&mut input, &mut temp).map_err(io_failed)?;
        temp.as_file()
            .set_permissions(Permissions::from_mode(0o600))
            .map_err(io_failed)?;
        temp.as_file().sync_all().map_err(io_failed)?;
        match temp.persist_noclobber(&path) {
            Ok(_) => {
                fsync_dir(dir).map_err(io_failed)?;
                Ok(true)
            }
            Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
            Err(e) => Err(io_failed(e)),
        }
    }

    fn checksum(&mut self, uri: &str) -> ObjectResult<(String, u64)> {
        sha256_file(&Self::path(uri)?).map_err(io_failed)
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ParquetPart {
    pub table: String,
    pub uri: String,
    pub rows: u64,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ParquetManifest {
    pub schema: String,
    pub connector_name: String,
    pub publish_id: String,
    pub write_mode: WriteMode,
    pub compression: ParquetCompression,
    pub date: Option<String>,
    pub tables: Vec<ParquetPart>,
}

impl ParquetManifest {
    // On a retry only the date may come from storage. Recompute every key and
    // checksum from the request, so a manifest cannot redirect our reads.
    fn plan(
        config: &ParquetLakeConfig,
        request: &DestinationPublishRequest,
        root: &str,
        files: &[ExportedFile],
        previous: Option<&Self>,
    ) -> Result<Self> {
        let id = &request.publish_id;
        let date = if config.partition_by_date {
            let date = match previous.and_then(|m| m.date.as_deref()) {
                Some(s) => NaiveDate::parse_from_str(s, "%Y-%m-%d")
                    .map_err(|_| DestinationError::Catalog("invalid partition date".into()))?,
                None => Utc::now().date_naive(),
            };
            Some(date.to_string())
        } else {
            None
        };
        let partition = date
            .as_ref()
            .map(|s| format!("dt={s}/"))
            .unwrap_or_default();
        Ok(Self {
            schema: "archway.parquet-manifest/1".into(),
            connector_name: request.connector_name.clone(),
            publish_id: id.clone(),
            write_mode: request.write_mode,
            compression: config.compression,
            date,
            tables: files
                .iter()
                .map(|file| ParquetPart {
                    table: file.table.clone(),
                    uri: format!(
                        "{root}/{}/{partition}publish_id={id}/part-0000.parquet",
                        file.table
                    ),
                    rows: file.rows,
                    bytes: file.bytes,
                    sha256: file.sha256.clone(),
                })
                .collect(),
        })
    }
}

pub struct ParquetLakeDestination {
    config: ParquetLakeConfig,
    env: BTreeMap<String, String>,
    transport: Option<SharedTransport<dyn ParquetObjectTransport>>,
    last_verification: Option<PostPublishVerification>,
}

impl ParquetLakeDestination {
    pub fn new(
        config: ParquetLakeConfig,
        env: &BTreeMap<String, String>,
        transport: Option<Box<dyn ParquetObjectTransport>>,
    ) -> Result<Self> {
        Self::from_shared(config, env, transport.map(crate::share))
    }

    pub(crate) fn from_shared(
        config: ParquetLakeConfig,
        env: &BTreeMap<String, String>,
        transport: Option<SharedTransport<dyn ParquetObjectTransport>>,
    ) -> Result<Self> {
        config.validate()?;
        let env = config
            .env_names()
            .filter_map(|name| env.get(name).map(|v| (name.clone(), v.clone())))
            .collect();
        let transport = if config.base_uri.starts_with("file://") {
            Some(crate::share(
                Box::new(LocalParquetObjectTransport) as Box<dyn ParquetObjectTransport>
            ))
        } else {
            transport
        };
        Ok(Self {
            config,
            env,
            transport,
            last_verification: None,
        })
    }

    fn credentials(&self) -> Result<ParquetCredentials<'_>> {
        if let Some(name) = &self.config.gcs_credential_env {
            let service_account = require_env(&self.env, name)?;
            if service_account.len() > crate::bigquery::MAX_CREDENTIAL_BYTES {
                return Err(invalid("oversized GCS credential"));
            }
            let value: serde_json::Value = serde_json::from_str(service_account)
                .map_err(|_| invalid("expected GCS credential JSON"))?;
            if value["type"] != "service_account"
                || ["client_email", "private_key"]
                    .iter()
                    .any(|k| value[*k].as_str().is_none_or(|s| s.trim().is_empty()))
            {
                return Err(invalid("expected GCS service account"));
            }
            Ok(ParquetCredentials::Gcs { service_account })
        } else if let (Some(access), Some(secret)) =
            (&self.config.access_key_env, &self.config.secret_key_env)
        {
            Ok(ParquetCredentials::S3 {
                access_key: require_env(&self.env, access)?,
                secret_key: require_env(&self.env, secret)?,
            })
        } else {
            Ok(ParquetCredentials::Local)
        }
    }

    fn publish_inner(
        &self,
        request: &DestinationPublishRequest,
        progress: &mut PublishProgress,
    ) -> Result<DestinationPublishReceipt> {
        let started = Instant::now();
        request.validate()?;
        let credentials = self.credentials()?;
        let store = self
            .transport
            .as_ref()
            .ok_or_else(|| DestinationError::TransportUnavailable(self.kind().into()))?;
        let source = request.pin_source()?;
        let mut tables = inspect_source(
            source.path(),
            &request.source_schema,
            request.tables.as_deref(),
        )?;
        for table in &tables {
            for column in &table.columns {
                require_identifier("column", &column.name)?;
            }
        }
        tables.sort_by(|a, b| a.name.cmp(&b.name));
        progress.plan(tables.iter().map(|t| t.name.as_str()));
        let staging = tempfile::Builder::new()
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in(crate::util::canonical_temp_root()?)
            .map_err(|e| io_err("cannot stage Parquet", &e))?;
        let files = export_parquet_compressed(
            source.path(),
            &request.source_schema,
            &tables.iter().map(ExportPlan::plain).collect::<Vec<_>>(),
            staging.path(),
            self.config.compression,
        )?;
        let root = format!(
            "{}/{}",
            self.config.base_uri.trim_end_matches('/'),
            request.connector_name
        );
        let id = &request.publish_id;
        let uri = format!("{root}/_archway_manifests/{id}.json");
        let mut store = store
            .lock()
            .map_err(|_| DestinationError::Lock("object transport lock poisoned".into()))?;
        store
            .configure(&self.config, credentials)
            .map_err(transport("configure"))?;
        let previous_bytes = store
            .read_manifest(&uri)
            .map_err(transport("read_manifest"))?;
        let previous = previous_bytes
            .as_deref()
            .map(|bytes| {
                serde_json::from_slice::<ParquetManifest>(bytes)
                    .map_err(|_| DestinationError::Catalog("invalid Parquet manifest".into()))
            })
            .transpose()?;
        let manifest =
            ParquetManifest::plan(&self.config, request, &root, &files, previous.as_ref())?;
        let bytes =
            serde_json::to_vec(&manifest).map_err(|_| invalid("cannot encode Parquet manifest"))?;
        if previous_bytes.as_ref().is_some_and(|raw| raw != &bytes) {
            return Err(DestinationError::Parity(
                "publish_id conflicts with Parquet manifest".into(),
            ));
        }
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(invalid("Parquet manifest too large"));
        }
        let mut receipt = DestinationPublishReceipt::new(self.kind(), request, id.clone());
        receipt.replayed = previous.is_some();
        if receipt.replayed {
            progress.all_visible();
        }
        for (part, file) in manifest.tables.iter().zip(&files) {
            if !receipt.replayed
                && store
                    .create(&part.uri, &file.path, &file.sha256)
                    .map_err(transport("create_part"))?
            {
                receipt.bytes_written += part.bytes;
            } else {
                let (hash, size) = store
                    .checksum(&part.uri)
                    .map_err(transport("verify_part"))?;
                if hash != part.sha256 || size != part.bytes {
                    return Err(DestinationError::Parity(
                        "immutable Parquet part is corrupt".into(),
                    ));
                }
            }
            receipt.tables_published.push(part.table.clone());
            receipt.rows_exported += part.rows;
            receipt
                .checksums
                .insert(part.uri.clone(), part.sha256.clone());
        }
        let hash = sha256_hex(&bytes);
        if !receipt.replayed {
            let path = staging.path().join("manifest.json");
            crate::util::write_new_0600(&path, &bytes)?;
            if store
                .create(&uri, &path, &hash)
                .map_err(|error| match error.code {
                    TransportErrorCode::CommitUncertain
                    | TransportErrorCode::Timeout
                    | TransportErrorCode::IoFailed
                    | TransportErrorCode::TransportFailed => {
                        for table in progress.planned().to_vec() {
                            progress.uncertain(&table);
                        }
                        DestinationError::CommitUncertain {
                            publish_id: id.clone(),
                        }
                    }
                    _ => transport("commit_manifest")(error),
                })?
            {
                receipt.bytes_written += bytes.len() as u64;
            } else if store
                .read_manifest(&uri)
                .map_err(transport("verify_manifest"))?
                .as_ref()
                == Some(&bytes)
            {
                receipt.replayed = true;
            } else {
                return Err(DestinationError::Parity(
                    "concurrent Parquet manifest conflict".into(),
                ));
            }
        }
        progress.all_visible();
        for table in &receipt.tables_published {
            let status = if receipt.replayed {
                "already_committed"
            } else {
                "committed"
            };
            receipt.table_outcomes.insert(table.clone(), status.into());
        }
        receipt.checksums.insert(uri.clone(), hash);
        if self.capability() == DestinationCapability::ActiveLocal {
            receipt.manifest_path = Some(path_from_file_uri(&uri)?.to_string_lossy().into_owned());
        }
        receipt.wall_ms = started.elapsed().as_millis() as u64;
        Ok(receipt)
    }
}

impl DestinationBackend for ParquetLakeDestination {
    fn kind(&self) -> &'static str {
        "parquet_lake"
    }
    fn capability(&self) -> DestinationCapability {
        if self.config.base_uri.starts_with("file://") {
            DestinationCapability::ActiveLocal
        } else if self.transport.is_some() {
            DestinationCapability::ActiveWithTransport
        } else {
            DestinationCapability::PreflightOnly
        }
    }
    fn preflight(&self) -> Result<()> {
        self.config.validate()?;
        self.credentials().map(|_| ())
    }
    fn publish(
        &mut self,
        request: &DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt> {
        let mut progress = PublishProgress::default();
        let mut result = self.publish_inner(request, &mut progress);
        let verification = settle_verification("parquet_lake", &progress, &mut result);
        self.last_verification = Some(crate::util::scrub_verification(
            verification,
            self.env.values(),
        ));
        crate::util::scrub_publish(result, self.env.values())
    }

    fn post_publish_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}
