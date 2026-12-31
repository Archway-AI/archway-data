//! ClickHouse HTTP transport. Never repeat a mutating query after an HTTP error.
use crate::{Error, Result, block_on, http_error};
use archway_data_destinations::{
    TransportErrorCode::*,
    clickhouse::{ClickHouseJournal, ClickHouseOp, ClickHouseSession, ClickHouseTransport},
    is_safe_identifier,
};
use reqwest::{Body, Client};
use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt, time::Duration};
use tokio_util::io::ReaderStream;

pub struct LiveClickHouseTransport {
    client: Client,
}

impl LiveClickHouseTransport {
    pub fn new() -> Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .resolve("localhost", ([127, 0, 0, 1], 0).into())
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(3600))
            .build()
            .map_err(http_error)?;
        Ok(Self { client })
    }

    async fn run(
        &self,
        session: &ClickHouseSession<'_>,
        op: ClickHouseOp<'_>,
    ) -> Result<ClickHouseJournal> {
        session
            .config
            .validate()
            .map_err(|_| Error::new(PermissionDenied))?;
        let sql = op.sql(session);
        let mut request = self
            .client
            .post(&session.config.endpoint_url)
            .basic_auth(session.username, Some(session.password))
            .query(&[
                ("database", session.config.database.as_str()),
                ("query", sql.as_str()),
                ("wait_end_of_query", "1"),
            ]);
        if let ClickHouseOp::Insert { file, .. } = &op {
            let input = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(&file.path)
                .map_err(|_| Error::new(IoFailed))?;
            let meta = input.metadata().map_err(|_| Error::new(IoFailed))?;
            if !meta.is_file() || meta.len() != file.bytes {
                return Err(Error::new(IoFailed));
            }
            request = request
                .header("Content-Type", "application/octet-stream")
                .header("Content-Length", file.bytes)
                .body(Body::wrap_stream(ReaderStream::new(
                    tokio::fs::File::from_std(input),
                )));
        }
        let mut response = request.send().await.map_err(http_error)?;
        match response.status().as_u16() {
            200 if !response
                .headers()
                .contains_key("x-clickhouse-exception-code") => {}
            401 => return Err(Error::new(AuthFailed)),
            403 => return Err(Error::new(PermissionDenied)),
            408 | 504 => return Err(Error::new(Timeout)),
            _ => return Err(Error::new(TransportFailed)),
        }
        let invalid = || Error::new(InvalidResponse);
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(http_error)? {
            if bytes.len() + chunk.len() > 4 * 1024 * 1024 {
                return Err(invalid());
            }
            bytes.extend_from_slice(&chunk);
        }
        let mut journal = ClickHouseJournal::new();
        let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
        for line in text.lines() {
            let (table, snapshot) = line.split_once('\t').ok_or_else(invalid)?;
            if !matches!(op, ClickHouseOp::Lookup)
                || !is_safe_identifier(table)
                || snapshot.len() != 64
                || !snapshot.bytes().all(|v| v.is_ascii_hexdigit())
                || journal.insert(table.into(), snapshot.into()).is_some()
            {
                return Err(invalid());
            }
        }
        Ok(journal)
    }
}

impl ClickHouseTransport for LiveClickHouseTransport {
    fn execute(
        &mut self,
        session: &ClickHouseSession<'_>,
        op: ClickHouseOp<'_>,
    ) -> Result<ClickHouseJournal> {
        block_on(self.run(session, op))
    }
}
