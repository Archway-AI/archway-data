use std::net::IpAddr;
use std::sync::Arc;

use crate::url_component;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use url::Url;

use super::{Error, Result, auth};

const LONG_PASSWORD: u32 = 1;
const CONNECT_WITH_DB: u32 = 8;
const PROTOCOL_41: u32 = 0x200;
const SSL: u32 = 0x800;
const SECURE_CONNECTION: u32 = 0x8000;
const PLUGIN_AUTH: u32 = 0x80000;
const MAX_FRAGMENT: usize = 0xff_ffff;
const MAX_PACKET: usize = 64 << 20;

trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}

pub(super) struct Wire {
    io: BufReader<Box<dyn Socket>>,
    seq: u8,
}

struct Fields<'a>(&'a [u8]);
impl<'a> Fields<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (field, rest) = self.0.split_at_checked(n).ok_or(Error::Protocol)?;
        self.0 = rest;
        Ok(field)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn nul(&mut self) -> Result<&'a [u8]> {
        let n = self.0.iter().position(|&b| b == 0).ok_or(Error::Protocol)?;
        let value = self.take(n)?;
        self.take(1)?;
        Ok(value)
    }
    fn le(&mut self, n: usize) -> Result<u64> {
        let mut buf = [0; 8];
        buf[..n].copy_from_slice(self.take(n)?);
        Ok(u64::from_le_bytes(buf))
    }
    fn size(&mut self) -> Result<usize> {
        let n = match self.byte()? {
            0xfc => self.le(2)?,
            0xfd => self.le(3)?,
            0xfe => self.le(8)?,
            0xfb | 0xff => return Err(Error::Protocol),
            small => u64::from(small),
        };
        usize::try_from(n).map_err(|_| Error::Protocol)
    }
    fn string(&mut self) -> Result<&'a [u8]> {
        let n = self.size()?;
        self.take(n)
    }
}

struct Greeting<'a> {
    flags: u32,
    salt: Vec<u8>,
    plugin: &'a [u8],
}
fn greeting(buf: &[u8]) -> Result<Greeting<'_>> {
    let mut f = Fields(buf);
    if f.byte()? != 10 {
        return Err(Error::Protocol);
    }
    f.nul()?; // server version
    f.take(4)?;
    let mut salt = f.take(8)?.to_vec();
    if f.byte()? != 0 {
        return Err(Error::Protocol);
    }
    let low = f.le(2)? as u32;
    f.take(3)?; // charset and status
    let flags = low | (f.le(2)? as u32) << 16;
    let len = f.byte()? as usize;
    f.take(10)?;
    let rest = f.take(len.saturating_sub(8).max(13))?;
    salt.extend_from_slice(rest.strip_suffix(&[0]).unwrap_or(rest));
    let plugin = if flags & PLUGIN_AUTH != 0 {
        f.0.strip_suffix(&[0]).unwrap_or(f.0)
    } else {
        b"mysql_native_password"
    };
    Ok(Greeting {
        flags,
        salt,
        plugin,
    })
}

impl Wire {
    pub(super) async fn connect(dsn: &str) -> Result<Self> {
        let url = Url::parse(dsn).map_err(|_| Error::InvalidDsn)?;
        let mut tls = None;
        for (key, value) in url.query_pairs() {
            if key != "sslmode" || tls.is_some() {
                return Err(Error::InvalidDsn);
            }
            tls = Some(match value.as_ref() {
                "disable" => false,
                "require" | "verify-full" | "verify-ca" | "prefer" => true,
                _ => return Err(Error::InvalidDsn),
            });
        }
        let tls = tls.unwrap_or(true);
        let host = match url.host().ok_or(Error::InvalidDsn)? {
            url::Host::Domain(name) => name.to_owned(),
            url::Host::Ipv4(ip) => ip.to_string(),
            url::Host::Ipv6(ip) => ip.to_string(),
        };
        if !matches!(url.scheme(), "mysql" | "mariadb") || url.fragment().is_some() {
            return Err(Error::InvalidDsn);
        }
        let db = url_component(url.path().strip_prefix('/').ok_or(Error::InvalidDsn)?)?;
        crate::ident(&db).map_err(|_| Error::InvalidDsn)?;
        let user = url_component(url.username())?;
        let password = url_component(url.password().unwrap_or_default())?;
        let port = url.port().unwrap_or(3306);
        // Connect plaintext only to an actual loopback IP, including when the URI says localhost.
        let endpoint = if tls {
            host.as_str()
        } else if host.eq_ignore_ascii_case("localhost") {
            "127.0.0.1"
        } else if host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) {
            &host
        } else {
            return Err(Error::InvalidDsn);
        };
        let tcp = TcpStream::connect((endpoint, port))
            .await
            .map_err(|_| Error::Source)?;
        tcp.set_nodelay(true).map_err(|_| Error::Source)?;
        let mut wire = Self {
            io: BufReader::new(Box::new(tcp)),
            seq: 0,
        };
        let packet = wire.read().await?;
        let greeting = greeting(&packet)?;
        let required =
            PROTOCOL_41 | SECURE_CONNECTION | CONNECT_WITH_DB | if tls { SSL } else { 0 };
        if greeting.flags & required != required {
            return Err(Error::Protocol);
        }
        let flags = required | (greeting.flags & (LONG_PASSWORD | PLUGIN_AUTH));
        let mut response = Vec::from(flags.to_le_bytes());
        response.extend_from_slice(&(MAX_PACKET as u32).to_le_bytes());
        response.push(45); // utf8mb4_general_ci
        response.resize(32, 0);
        if tls {
            wire.write(&response).await?;
            let roots =
                rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let config = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(|_| Error::Source)?
            .with_root_certificates(roots)
            .with_no_client_auth();
            let name = ServerName::try_from(host).map_err(|_| Error::InvalidDsn)?;
            let secured = tokio_rustls::TlsConnector::from(Arc::new(config))
                .connect(name, wire.io)
                .await
                .map_err(|_| Error::Source)?;
            wire.io = BufReader::new(Box::new(secured));
        }
        let mut plugin = greeting.plugin.to_vec();
        let scramble = auth::response(&plugin, &greeting.salt, password.as_bytes())?;
        response.extend_from_slice(user.as_bytes());
        response.push(0);
        response.push(u8::try_from(scramble.len()).map_err(|_| Error::InvalidDsn)?);
        response.extend_from_slice(&scramble);
        response.extend_from_slice(db.as_bytes());
        response.push(0);
        if flags & PLUGIN_AUTH != 0 {
            response.extend_from_slice(&plugin);
            response.push(0);
        }
        wire.write(&response).await?;
        for _ in 0..5 {
            let packet = wire.read().await?;
            match packet.as_slice() {
                [0, ..] => {
                    check_ok(&packet)?;
                    return Ok(wire);
                }
                [0xff, ..] => return Err(Error::Source),
                [0xfe, data @ ..] => {
                    let mut fields = Fields(data);
                    plugin = fields.nul()?.to_vec();
                    let salt = fields.0.strip_suffix(&[0]).unwrap_or(fields.0);
                    wire.write(&auth::response(&plugin, salt, password.as_bytes())?)
                        .await?;
                }
                [1, 3] if plugin == b"caching_sha2_password" => (),
                [1, 4] if plugin == b"caching_sha2_password" => {
                    wire.write(&[password.as_bytes(), &[0]].concat()).await?;
                }
                _ => return Err(Error::Protocol),
            }
        }
        Err(Error::Protocol)
    }

    async fn read(&mut self) -> Result<Vec<u8>> {
        let mut data = Vec::new();
        loop {
            let mut header = [0; 4];
            self.io
                .read_exact(&mut header)
                .await
                .map_err(|_| Error::Source)?;
            if header[3] != self.seq {
                return Err(Error::Protocol);
            }
            self.seq = self.seq.wrapping_add(1);
            let n = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
            let start = data.len();
            if start + n > MAX_PACKET {
                return Err(Error::Protocol);
            }
            data.resize(start + n, 0);
            self.io
                .read_exact(&mut data[start..])
                .await
                .map_err(|_| Error::Source)?;
            if n < MAX_FRAGMENT {
                return Ok(data);
            }
        }
    }
    async fn write(&mut self, data: &[u8]) -> Result<()> {
        if data.len() >= MAX_FRAGMENT {
            return Err(Error::Protocol);
        }
        let mut header = (data.len() as u32).to_le_bytes();
        header[3] = self.seq;
        self.seq = self.seq.wrapping_add(1);
        self.io
            .write_all(&header)
            .await
            .map_err(|_| Error::Source)?;
        self.io.write_all(data).await.map_err(|_| Error::Source)?;
        self.io.flush().await.map_err(|_| Error::Source)
    }

    // None means a single command OK. Some contains validated resultset column names.
    pub(super) async fn query(&mut self, sql: &str) -> Result<Option<Vec<String>>> {
        self.seq = 0;
        self.write(&[&[3], sql.as_bytes()].concat()).await?;
        let packet = self.read().await?;
        let mut f = Fields(&packet);
        match packet.first() {
            Some(0) => {
                check_ok(&packet)?;
                return Ok(None);
            }
            Some(0xff) => return Err(Error::Source),
            _ => (),
        }
        let count = f.size()?;
        if !f.0.is_empty() || !(1..=4096).contains(&count) {
            return Err(Error::Protocol);
        }
        let mut names = Vec::with_capacity(count);
        for _ in 0..count {
            let definition = self.read().await?;
            let mut f = Fields(&definition);
            for _ in 0..4 {
                f.string()?;
            }
            let name = f.string()?;
            if name.len() > 1024 {
                return Err(Error::Protocol);
            }
            names.push(
                std::str::from_utf8(name)
                    .map_err(|_| Error::Protocol)?
                    .to_owned(),
            );
            f.string()?;
            if f.byte()? != 12 {
                return Err(Error::Protocol);
            }
            f.take(12)?;
            if !f.0.is_empty() {
                return Err(Error::Protocol);
            }
        }
        if !is_eof(&self.read().await?)? {
            return Err(Error::Protocol);
        }
        Ok(Some(names))
    }
    pub(super) async fn command(&mut self, sql: &str) -> Result<()> {
        if self.query(sql).await?.is_some() {
            return Err(Error::Protocol);
        }
        Ok(())
    }
    pub(super) async fn row(&mut self) -> Result<Option<Vec<u8>>> {
        let packet = self.read().await?;
        if packet.first() == Some(&0xff) {
            return Err(Error::Source);
        }
        Ok(if is_eof(&packet)? { None } else { Some(packet) })
    }
    pub(super) async fn metadata(&mut self, sql: &str, count: usize) -> Result<Vec<Vec<String>>> {
        if self
            .query(sql)
            .await?
            .is_none_or(|names| names.len() != count)
        {
            return Err(Error::Protocol);
        }
        let mut rows = Vec::new();
        let mut bytes = 0;
        while let Some(packet) = self.row().await? {
            bytes += packet.len();
            if rows.len() >= 4096 || bytes > 4 << 20 {
                return Err(Error::Protocol);
            }
            let values = fields(&packet, count)?
                .into_iter()
                .map(|v| {
                    std::str::from_utf8(v.ok_or(Error::Protocol)?)
                        .map(str::to_owned)
                        .map_err(|_| Error::Protocol)
                })
                .collect::<Result<_>>()?;
            rows.push(values);
        }
        Ok(rows)
    }
}
fn check_ok(packet: &[u8]) -> Result<()> {
    let mut f = Fields(packet);
    if f.byte()? != 0 {
        return Err(Error::Protocol);
    }
    f.size()?;
    f.size()?;
    let status = f.le(2)?;
    f.take(2)?;
    if status & 8 != 0 {
        return Err(Error::Protocol);
    }
    Ok(())
}
fn is_eof(packet: &[u8]) -> Result<bool> {
    if packet.first() != Some(&0xfe) || packet.len() >= 9 {
        return Ok(false);
    }
    if packet.len() != 5 || packet[3] & 8 != 0 {
        return Err(Error::Protocol);
    }
    Ok(true)
}
pub(super) fn fields(packet: &[u8], count: usize) -> Result<Vec<Option<&[u8]>>> {
    let mut f = Fields(packet);
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        row.push(if f.0.first() == Some(&0xfb) {
            f.take(1)?;
            None
        } else {
            Some(f.string()?)
        });
    }
    if !f.0.is_empty() {
        return Err(Error::Protocol);
    }
    Ok(row)
}
