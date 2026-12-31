use crate::{
    ManifestError,
    util::{err, is_ascii_identifier},
};
use serde::{Deserialize, Serialize};

/// SQL identifier accepted by the destination publishers.
pub fn is_safe_identifier(name: &str) -> bool {
    name.len() <= 128 && is_ascii_identifier(name)
}

fn require_identifier(field: &str, value: &str) -> Result<(), ManifestError> {
    if !is_safe_identifier(value) {
        return Err(err(format!(
            "destination.{field} must be an ASCII SQL identifier"
        )));
    }
    Ok(())
}

fn require_env_name(name: &str) -> Result<(), ManifestError> {
    archway_data_core::validate_env_var_name(name)
        .map_err(|_| err("invalid or forbidden destination environment variable name"))
}

/// Replace or append semantics for a publish.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishWriteMode {
    /// Each published table replaces the destination table's contents.
    #[default]
    Replace,
    /// Append rows. Iceberg and native DuckDB refuse this mode.
    Append,
}

fn validate_endpoint(raw: &str) -> Result<url::Url, ManifestError> {
    let invalid = || {
        ManifestError::Invalid(
            "expected HTTPS endpoint or loopback HTTP without credentials, query or fragment"
                .into(),
        )
    };
    if raw.len() > 4096
        || !raw
            .split_once("://")
            .is_some_and(|(_, rest)| !rest.is_empty() && !rest.starts_with('/'))
        || raw.contains(['\\', '@'])
        || raw.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(invalid());
    }
    let url = url::Url::parse(raw).map_err(|_| invalid())?;
    let local = match url.host() {
        Some(url::Host::Domain("localhost")) => true,
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    if !(url.scheme() == "https" || (local && url.scheme() == "http"))
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(url)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClickHouseConfig {
    pub endpoint_url: String,
    pub database: String,
    pub username_env: Option<String>,
    pub password_env: String,
    pub compression: Option<String>,
    pub table_engine: Option<String>,
}

impl ClickHouseConfig {
    pub fn validate(&self) -> Result<(), ManifestError> {
        validate_endpoint(&self.endpoint_url)?;
        require_identifier("database", &self.database)?;
        for key in self.username_env.iter().chain([&self.password_env]) {
            require_env_name(key)?;
        }
        if !matches!(self.compression.as_deref(), None | Some("none" | "zstd")) {
            return Err(ManifestError::Invalid("expected zstd or none".into()));
        }
        if !matches!(
            self.engine(),
            "MergeTree()" | "Log()" | "TinyLog()" | "StripeLog()"
        ) {
            return Err(ManifestError::Invalid(
                "unsupported ClickHouse engine".into(),
            ));
        }
        Ok(())
    }

    pub fn engine(&self) -> &str {
        self.table_engine.as_deref().unwrap_or("MergeTree()")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnowflakeConfig {
    pub account: String,
    pub warehouse: String,
    pub database: String,
    pub schema: String,
    pub role: Option<String>,
    pub user_env: String,
    pub private_key_pem_env: Option<String>,
    pub oauth_token_env: Option<String>,
    pub endpoint_override: Option<String>,
}

impl SnowflakeConfig {
    pub fn secret_env_names(&self) -> [Option<&String>; 2] {
        [
            self.oauth_token_env.as_ref(),
            self.private_key_pem_env.as_ref(),
        ]
    }

    pub fn validate(&self) -> Result<(), ManifestError> {
        if self.account.len() > 63
            || self.account.split('-').any(|part| {
                !part.starts_with(|c: char| c.is_ascii_alphanumeric())
                    || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            })
        {
            return Err(ManifestError::Invalid("invalid Snowflake account".into()));
        }
        for (name, value) in [
            ("warehouse", Some(&self.warehouse)),
            ("database", Some(&self.database)),
            ("schema", Some(&self.schema)),
            ("role", self.role.as_ref()),
        ] {
            if let Some(value) = value {
                require_identifier(name, value)?;
            }
        }
        for name in self
            .private_key_pem_env
            .iter()
            .chain(&self.oauth_token_env)
            .chain([&self.user_env])
        {
            require_env_name(name)?;
        }
        if self.private_key_pem_env.is_some() == self.oauth_token_env.is_some() {
            return Err(ManifestError::Invalid(
                "configure exactly one Snowflake authentication method".into(),
            ));
        }
        if let Some(raw) = &self.endpoint_override
            && validate_endpoint(raw)?.path() != "/"
        {
            return Err(ManifestError::Invalid(
                "expected Snowflake API origin".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParquetCompression {
    #[default]
    Zstd,
    Snappy,
    Uncompressed,
}

fn partitioned() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParquetLakeConfig {
    pub base_uri: String,
    #[serde(default = "partitioned")]
    pub partition_by_date: bool,
    #[serde(default)]
    pub compression: ParquetCompression,
    pub endpoint_url: Option<String>,
    pub region: Option<String>,
    pub access_key_env: Option<String>,
    pub secret_key_env: Option<String>,
    pub gcs_credential_env: Option<String>,
}

impl ParquetLakeConfig {
    pub fn validate(&self) -> Result<(), ManifestError> {
        let (scheme, rest) = self
            .base_uri
            .split_once("://")
            .ok_or_else(|| err("invalid lake URI"))?;
        if rest.contains(['?', '#', '\\']) || rest.chars().any(char::is_control) {
            return Err(err("invalid lake URI"));
        }
        if scheme == "file" {
            if !rest.starts_with('/') || rest.trim_matches('/').is_empty() {
                return Err(err("expected file:///absolute/path"));
            }
            let decoded = archway_data_core::pyfmt::py_unquote(rest);
            if decoded.trim_matches('/').is_empty()
                || decoded.split('/').any(|s| matches!(s, "." | ".."))
                || decoded.chars().any(char::is_control)
            {
                return Err(err("invalid local lake path"));
            }
            archway_data_core::refuse_symlink_components(std::path::Path::new(&decoded))
                .map_err(|_| err("expected a local lake path without symlinks"))?;
            if self.endpoint_url.is_some()
                || self.region.is_some()
                || self.env_names().next().is_some()
            {
                return Err(err("local lake cannot specify remote settings"));
            }
            return Ok(());
        }
        let mut components = rest.trim_end_matches('/').split('/');
        let bucket = components.next().unwrap_or_default();
        if bucket.is_empty()
            || bucket.starts_with(['.', '-'])
            || bucket.ends_with(['.', '-'])
            || bucket.contains("..")
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
            || components.any(|s| {
                matches!(s, "" | "." | "..")
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-._~=".contains(&b))
            })
        {
            return Err(err("invalid lake bucket or prefix"));
        }
        if let Some(endpoint) = &self.endpoint_url {
            let url = validate_endpoint(endpoint)?;
            if url.path() != "/" {
                return Err(err("object store endpoint must be an origin"));
            }
        }
        if let Some(region) = &self.region
            && (region.is_empty()
                || !region
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'))
        {
            return Err(err("invalid object store region"));
        }
        for name in self.env_names() {
            require_env_name(name)?;
        }
        match scheme {
            "r2" if self.endpoint_url.is_none() => Err(err("R2 requires endpoint_url")),
            "s3" | "r2"
                if self.access_key_env.is_some()
                    && self.secret_key_env.is_some()
                    && self.gcs_credential_env.is_none() =>
            {
                Ok(())
            }
            "gs" if self.gcs_credential_env.is_some()
                && self.access_key_env.is_none()
                && self.secret_key_env.is_none()
                && self.region.is_none() =>
            {
                Ok(())
            }
            _ => Err(err(
                "expected s3/r2 with access and secret key env names, or gs with a service account env name",
            )),
        }
    }

    pub fn env_names(&self) -> impl Iterator<Item = &String> {
        [
            &self.access_key_env,
            &self.secret_key_env,
            &self.gcs_credential_env,
        ]
        .into_iter()
        .flatten()
    }
}
