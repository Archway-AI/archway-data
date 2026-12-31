#![forbid(unsafe_code)]
//! Synchronous destination adapters. Each instance owns its connection or credential cache.
//! Endpoints and credential documents must come from trusted operator configuration.

pub mod clickhouse_live;
pub mod ducklake_pg;
pub mod parquet_lake_live;
pub mod snowflake_live;

pub use clickhouse_live::LiveClickHouseTransport;
pub use ducklake_pg::LivePostgresDuckLakeCatalog;
pub use parquet_lake_live::LiveParquetObjectTransport;
pub use snowflake_live::LiveSnowflakeTransport;

pub mod bigquery_live;
mod gcp_auth;
pub mod postgres_live;

pub use bigquery_live::{BigQueryBuilder, LiveBigQueryTransport};
pub use postgres_live::{LivePostgresTransport, PostgresLiveConfig};

use archway_data_destinations::{TransportError as Error, TransportErrorCode::*};
use reqwest::{RequestBuilder, Response};
use serde_json::Value;
use std::{sync::OnceLock, time::Duration};
use tokio::runtime::{Builder, Runtime};

type Result<T> = std::result::Result<T, Error>;

// Keep connection tasks alive between trait calls. A scoped thread permits borrowed
// inputs and avoids entering a second runtime on an existing Tokio worker.
fn block_on<T: Send>(work: impl Future<Output = Result<T>> + Send) -> Result<T> {
    static RT: OnceLock<Result<Runtime>> = OnceLock::new();
    let rt = RT
        .get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(|_| Error::new(IoFailed))
        })
        .as_ref()
        .map_err(|e| *e)?;
    if tokio::runtime::Handle::try_current().is_err() {
        return rt.block_on(work);
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .spawn_scoped(scope, || rt.block_on(work))
            .map_err(|_| Error::new(IoFailed))?
            .join()
            .map_err(|_| Error::new(TransportFailed))?
    })
}

fn http_error(e: reqwest::Error) -> Error {
    Error::new(if e.is_timeout() {
        Timeout
    } else if e.is_connect() {
        ConnectionFailed
    } else {
        TransportFailed
    })
}

#[derive(Clone, Copy, PartialEq)]
enum RequestKind {
    Auth,
    Metadata,
    CreateTable,
    Load,
    Copy,
}

async fn send_auth(mut build: impl FnMut() -> RequestBuilder) -> Result<Response> {
    send_checked(
        || Ok(build().timeout(Duration::from_secs(60))),
        RequestKind::Auth,
    )
    .await
}

async fn send_checked(
    mut build: impl FnMut() -> Result<RequestBuilder>,
    kind: RequestKind,
) -> Result<Response> {
    for attempt in 0..3 {
        let response = build()?.send().await.map_err(|e| {
            if kind == RequestKind::Copy {
                Error::new(CommitUncertain)
            } else {
                http_error(e)
            }
        })?;
        match response.status().as_u16() {
            200..=299 => return Ok(response),
            409 if matches!(kind, RequestKind::Load | RequestKind::Copy) => return Ok(response),
            429 | 500..=599 if attempt < 2 && kind != RequestKind::CreateTable => {
                drop(response);
                tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
            }
            status => {
                return Err(Error::new(match status {
                    // A later rejection cannot disprove acceptance of an earlier attempt.
                    _ if kind == RequestKind::Copy
                        && (attempt > 0 || !matches!(status, 400 | 401 | 403 | 404)) =>
                    {
                        CommitUncertain
                    }
                    400 | 404 if kind == RequestKind::Auth => AuthFailed,
                    401 => AuthFailed,
                    403 => PermissionDenied,
                    404 => TableNotFound,
                    409 | 412 => ConstraintViolation,
                    408 => Timeout,
                    _ => TransportFailed,
                }));
            }
        }
    }
    Err(Error::new(TransportFailed))
}

async fn json_response(mut response: Response) -> Result<Value> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(http_error)? {
        if bytes.len() + chunk.len() > 4 * 1024 * 1024 {
            return Err(Error::new(InvalidResponse));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| Error::new(InvalidResponse))
}
