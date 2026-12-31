//! Remote lakehouse publishing for `archway-data`.
//!
//! * [`sigv4`] — pure-Rust AWS Signature Version 4 signer (pinned to official AWS vectors).
//! * [`object_store`] — lean S3 / Cloudflare R2 / MinIO (SigV4) and GCS (bearer) client with
//!   conditional creates, SHA-256 verification, strict key guards and bounded read retries.
//! * [`iceberg_rest`] — Apache Iceberg REST Catalog v1 client with optimistic CAS commits.
//! * [`publisher`] — DuckDB → Parquet (Iceberg field ids) → Avro manifests → object store →
//!   REST commit, returning an `archway.destination-publish/1`-compatible receipt, plus the
//!   [`RemoteIcebergBackend`] [`archway_data_destinations::DestinationBackend`] adapter.
//!
//! No error value ever carries an HTTP body, a header value or a credential.
#![forbid(unsafe_code)]

pub mod avro;
pub mod error;
mod export;
pub mod http;
pub mod iceberg_rest;
pub mod location;
pub mod object_store;
pub mod publisher;
pub mod schema;
pub mod sigv4;

pub use error::{LakehouseError, Result, SecretString, TransportKind};
pub use http::{HttpOptions, RetryPolicy};
pub use iceberg_rest::{
    CatalogConfig, CatalogSettings, IcebergRestCatalog, LoadedTable, NamespaceOutcome,
};
pub use location::{StorageUri, StoreScheme};
pub use object_store::{GcsConfig, ObjectMeta, ObjectStore, PutOutcome, S3Addressing, S3Config};
pub use publisher::{
    ICEBERG_REQUEST_FINGERPRINT_SCHEMA, PendingCommit, PublishJournal, RemoteIcebergBackend,
    RemoteIcebergCredentials, RemoteIcebergPublishReceipt, RemoteIcebergPublisher,
    RemoteTableCommit, iceberg_request_fingerprint,
};
pub use sigv4::Credentials;
