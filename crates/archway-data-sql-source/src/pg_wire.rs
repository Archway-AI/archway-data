//! PostgreSQL v3 framing for logical replication and its snapshot connection.
use std::sync::Arc;

use rustls::pki_types::ServerName;
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, DuplexStream,
};
use tokio::net::TcpStream;
use tokio_postgres::{
    Config, NoTls,
    config::{Host, SslMode},
};
use tokio_rustls::TlsConnector;

use crate::{SqlSourceError as Error, postgres};

type Result<T> = std::result::Result<T, Error>;
const MAX_FRAME: usize = 64 << 20;
const MAX_STARTUP: usize = 64 << 10;
const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];

trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}

pub struct PgWireReplicationStream {
    io: BufReader<Box<dyn Socket>>,
    partial: Vec<u8>,
}

fn source(_: std::io::Error) -> Error {
    Error::Source
}

impl PgWireReplicationStream {
    pub(crate) async fn connect(cfg: &Config, replication: bool) -> Result<Self> {
        let [Host::Tcp(host)] = cfg.get_hosts() else {
            return Err(Error::InvalidDsn);
        };
        let port = cfg.get_ports().first().copied().unwrap_or(5432);
        let tls = cfg.get_ssl_mode() != SslMode::Disable;
        let socket: Box<dyn Socket> = if tls {
            let name = ServerName::try_from(host.clone()).map_err(|_| Error::InvalidDsn)?;
            let mut tcp = TcpStream::connect((host.as_str(), port))
                .await
                .map_err(source)?;
            tcp.set_nodelay(true).map_err(source)?;
            tcp.write_all(&SSL_REQUEST).await.map_err(source)?;
            if tcp.read_u8().await.map_err(source)? != b'S' {
                return Err(Error::Source);
            }
            let connector = TlsConnector::from(Arc::new(postgres::tls_config()?));
            Box::new(connector.connect(name, tcp).await.map_err(source)?)
        } else {
            // The DSN parser pins localhost to a loopback address before dialing.
            let [ip] = cfg.get_hostaddrs() else {
                return Err(Error::InvalidDsn);
            };
            if !ip.is_loopback() {
                return Err(Error::InvalidDsn);
            }
            let tcp = TcpStream::connect((*ip, port)).await.map_err(source)?;
            tcp.set_nodelay(true).map_err(source)?;
            Box::new(tcp)
        };
        let mut wire = Self {
            io: BufReader::new(socket),
            partial: Vec::new(),
        };

        // Use tokio-postgres for SCRAM proof and server signature verification,
        // MD5, and password messages. Only the in-process pipe skips TLS.
        let mut auth = cfg.clone();
        auth.ssl_mode(SslMode::Disable);
        let (driver, relay) = tokio::io::duplex(MAX_STARTUP);
        tokio::try_join!(
            async {
                auth.connect_raw(driver, NoTls)
                    .await
                    .map(drop)
                    .map_err(|_| Error::Source)
            },
            wire.startup(relay, replication, tls)
        )?;
        Ok(wire)
    }

    async fn startup(
        &mut self,
        mut relay: DuplexStream,
        replication: bool,
        tls: bool,
    ) -> Result<()> {
        // The driver does not expose the replication startup parameter or CopyBoth.
        // Extend its startup packet and relay just the handshake through ReadyForQuery.
        let mut startup = read_packet(&mut relay).await?;
        if replication {
            startup.pop();
            startup.extend_from_slice(b"replication\0database\0\0");
        }
        self.io
            .write_u32((startup.len() + 4) as u32)
            .await
            .map_err(source)?;
        self.io.write_all(&startup).await.map_err(source)?;
        self.io.flush().await.map_err(source)?;

        let mut remaining = MAX_STARTUP;
        loop {
            let (tag, body) = self.frame(remaining).await?;
            remaining = remaining
                .checked_sub(body.len() + 5)
                .ok_or(Error::Protocol)?;
            let respond = match tag {
                b'R' => match body.as_slice() {
                    [0, 0, 0, 3, ..] if !tls => return Err(Error::Source),
                    [0, 0, 0, 3 | 5 | 10 | 11, ..] => true,
                    [0, 0, 0, 0 | 12, ..] => false,
                    _ => return Err(Error::Protocol),
                },
                b'S' | b'K' | b'N' | b'Z' => false,
                b'E' => return Err(Error::Source),
                _ => return Err(Error::Protocol),
            };
            write_packet(&mut relay, tag, &body).await?;
            if tag == b'Z' {
                return Ok(());
            }
            if respond {
                if relay.read_u8().await.map_err(source)? != b'p' {
                    return Err(Error::Protocol);
                }
                let response = read_packet(&mut relay).await?;
                self.send(b'p', &response).await?;
            }
        }
    }

    // A status timer can interrupt either the header or the payload. Retain all
    // consumed bytes on the stream so the next read resumes the same frame.
    async fn fill(&mut self, end: usize) -> Result<()> {
        while self.partial.len() < end {
            let bytes = self.io.fill_buf().await.map_err(source)?;
            if bytes.is_empty() {
                return Err(Error::Source);
            }
            let n = bytes.len().min(end - self.partial.len());
            self.partial.extend_from_slice(&bytes[..n]);
            self.io.consume(n);
        }
        Ok(())
    }

    async fn frame(&mut self, limit: usize) -> Result<(u8, Vec<u8>)> {
        self.fill(5).await?;
        let len = u32::from_be_bytes(self.partial[1..5].try_into().unwrap()) as usize;
        if !(4..=limit).contains(&len) {
            return Err(Error::Protocol);
        }
        self.fill(len + 1).await?;
        let mut frame = std::mem::take(&mut self.partial);
        let tag = frame[0];
        frame.drain(..5);
        Ok((tag, frame))
    }

    pub(crate) fn has_partial_frame(&self) -> bool {
        !self.partial.is_empty()
    }

    pub(crate) async fn read(&mut self) -> Result<(u8, Vec<u8>)> {
        loop {
            match self.frame(MAX_FRAME).await? {
                (b'N' | b'S', _) => continue,
                (b'E', _) => return Err(Error::Source),
                frame => return Ok(frame),
            }
        }
    }

    pub(crate) async fn send(&mut self, tag: u8, body: &[u8]) -> Result<()> {
        write_packet(&mut self.io, tag, body).await
    }

    pub(crate) async fn send_query(&mut self, sql: &str) -> Result<()> {
        if sql.contains('\0') {
            return Err(Error::InvalidSpec);
        }
        self.send(b'Q', format!("{sql}\0").as_bytes()).await
    }

    pub(crate) async fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        self.send_query(sql).await?;
        let mut rows = Vec::new();
        let mut remaining = MAX_FRAME;
        let mut complete = false;
        loop {
            let (tag, body) = self.read().await?;
            remaining = remaining
                .checked_sub(body.len() + 5)
                .ok_or(Error::Protocol)?;
            match tag {
                b'T' => complete = false,
                b'D' if !complete && rows.len() < 65_536 => rows.push(data_row(&body)?),
                b'C' => complete = true,
                b'Z' if complete && matches!(body.as_slice(), b"I" | b"T") => return Ok(rows),
                _ => return Err(Error::Protocol),
            }
        }
    }
}

async fn read_packet(relay: &mut DuplexStream) -> Result<Vec<u8>> {
    let len = relay.read_u32().await.map_err(source)? as usize;
    if !(4..=MAX_STARTUP).contains(&len) {
        return Err(Error::Protocol);
    }
    let mut body = vec![0; len - 4];
    relay.read_exact(&mut body).await.map_err(source)?;
    Ok(body)
}

async fn write_packet(io: &mut (impl AsyncWrite + Unpin), tag: u8, body: &[u8]) -> Result<()> {
    if body.len() > MAX_FRAME - 4 {
        return Err(Error::Protocol);
    }
    let mut packet = Vec::with_capacity(body.len() + 5);
    packet.push(tag);
    packet.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    packet.extend_from_slice(body);
    io.write_all(&packet).await.map_err(source)?;
    io.flush().await.map_err(source)
}

fn data_row(body: &[u8]) -> Result<Vec<Option<String>>> {
    let (count, mut rest) = body.split_first_chunk().ok_or(Error::Protocol)?;
    let mut values = Vec::new();
    for _ in 0..u16::from_be_bytes(*count) {
        let (len, tail) = rest.split_first_chunk().ok_or(Error::Protocol)?;
        let len = i32::from_be_bytes(*len);
        if len == -1 {
            values.push(None);
            rest = tail;
        } else {
            let (field, tail) = tail.split_at_checked(len as usize).ok_or(Error::Protocol)?;
            values.push(Some(
                std::str::from_utf8(field)
                    .map_err(|_| Error::Protocol)?
                    .to_owned(),
            ));
            rest = tail;
        }
    }
    if !rest.is_empty() {
        return Err(Error::Protocol);
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn cleartext_challenge_on_loopback_sends_no_password_message() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let mut cfg = postgres::config(&format!(
            "postgres://reader@{}/db?sslmode=disable",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        cfg.password([b'x'; 8]);
        let (result, _) = tokio::join!(PgWireReplicationStream::connect(&cfg, true), async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let size = socket.read_u32().await.unwrap();
            let mut startup = vec![0; size as usize - 4];
            socket.read_exact(&mut startup).await.unwrap();
            write_packet(&mut socket, b'R', &3_u32.to_be_bytes())
                .await
                .unwrap();
            assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
        });
        assert!(matches!(result, Err(Error::Source)));
    }

    #[tokio::test]
    async fn fragmented_copy_data_survives_concurrent_status_send() {
        let (socket, mut peer) = tokio::io::duplex(128);
        let mut wire = PgWireReplicationStream {
            io: BufReader::new(Box::new(socket)),
            partial: Vec::new(),
        };
        for bytes in [b"d\0\0".as_slice(), b"\0\x06w"] {
            peer.write_all(bytes).await.unwrap();
            assert!(futures_util::FutureExt::now_or_never(wire.read()).is_none());
            wire.send(b'd', b"r").await.unwrap();
            let mut status = [0; 6];
            peer.read_exact(&mut status).await.unwrap();
            assert_eq!(&status, b"d\0\0\0\x05r");
        }
        peer.write_all(b"B").await.unwrap();
        assert_eq!(wire.read().await.unwrap(), (b'd', b"wB".to_vec()));
    }
}
