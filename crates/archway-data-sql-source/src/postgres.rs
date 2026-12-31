//! Snapshot extraction through PostgreSQL COPY OUT.
use std::io::{BufWriter, Write};
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use duckdb::Connection;
use futures_util::{StreamExt, pin_mut};
use tokio::time::timeout;
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::{Client, Config, SimpleQueryMessage, SimpleQueryRow};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::{
    Column, SqlSourceError as Error, SqlSourceSpec, SqlTableSpec, SqlWriteDisposition, TableLoad,
    TableReceipt, ident, quote, select_columns,
};

pub(crate) fn config(dsn: &str) -> Result<Config, Error> {
    if dsn.len() > 16_384 || dsn.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(Error::InvalidDsn);
    }
    let mut url = url::Url::parse(dsn).map_err(|_| Error::InvalidDsn)?;
    if !matches!(url.scheme(), "postgres" | "postgresql")
        || url.fragment().is_some()
        || url.username().is_empty()
        || url.path().trim_matches('/').is_empty()
        || url.port() == Some(0)
    {
        return Err(Error::InvalidDsn);
    }
    let mut mode = None;
    for (key, value) in url.query_pairs() {
        if key != "sslmode" || mode.is_some() {
            return Err(Error::InvalidDsn);
        }
        mode = Some(match value.as_ref() {
            "disable" => SslMode::Disable,
            "prefer" | "require" | "verify-ca" | "verify-full" => SslMode::Require,
            _ => return Err(Error::InvalidDsn),
        });
    }
    url.set_query(None);
    let mut cfg = url
        .as_str()
        .parse::<Config>()
        .map_err(|_| Error::InvalidDsn)?;
    let [Host::Tcp(host)] = cfg.get_hosts() else {
        return Err(Error::InvalidDsn);
    };
    if mode == Some(SslMode::Disable) {
        let ip: IpAddr = if host.eq_ignore_ascii_case("localhost") {
            Ipv4Addr::LOCALHOST.into()
        } else {
            host.parse().map_err(|_| Error::InvalidDsn)?
        };
        if !ip.is_loopback() {
            return Err(Error::InvalidDsn);
        }
        cfg.hostaddr(ip);
    }
    cfg.ssl_mode(mode.unwrap_or(SslMode::Require));
    Ok(cfg)
}

fn pg_error(err: tokio_postgres::Error) -> Error {
    if err.code().is_some_and(|code| code.code() == "57014") {
        Error::Timeout
    } else {
        Error::Source
    }
}

struct Session {
    client: Client,
    driver: tokio::task::JoinHandle<()>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

pub(crate) fn tls_config() -> Result<rustls::ClientConfig, Error> {
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| Error::Source)?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(tls)
}

async fn connect(dsn: &str) -> Result<Session, Error> {
    let cfg = config(dsn)?;
    let tls = tls_config()?;
    let (client, connection) = cfg
        .connect(MakeRustlsConnect::new(tls))
        .await
        .map_err(pg_error)?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(Session { client, driver })
}

async fn rows(client: &Client, sql: &str) -> Result<Vec<SimpleQueryRow>, Error> {
    Ok(client
        .simple_query(sql)
        .await
        .map_err(pg_error)?
        .into_iter()
        .filter_map(|msg| {
            if let SimpleQueryMessage::Row(row) = msg {
                Some(row)
            } else {
                None
            }
        })
        .collect())
}

fn flag(row: &SimpleQueryRow, i: usize) -> Result<bool, Error> {
    match row.try_get(i).ok().flatten() {
        Some("on" | "true" | "t") => Ok(true),
        Some("off" | "false" | "f") => Ok(false),
        _ => Err(Error::NotReadOnly),
    }
}

pub(crate) const ELEVATED_ROLE: &str = "EXISTS (
    SELECT 1 FROM pg_roles r
    WHERE (r.rolsuper OR r.rolbypassrls OR r.rolname IN
           ('pg_write_all_data', 'pg_read_server_files', 'pg_write_server_files', 'pg_execute_server_program'))
      AND pg_has_role(current_user, r.oid, 'MEMBER'))";

pub(crate) fn table_grants_sql(table: &SqlTableSpec, include_views: bool) -> String {
    let kinds = if include_views {
        "'r','p','v','m'"
    } else {
        "'r','p'"
    };
    format!(
        "SELECT has_table_privilege(current_user, c.oid, 'SELECT'),
                (has_table_privilege(current_user, c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE')
                 OR has_any_column_privilege(current_user, c.oid, 'INSERT, UPDATE')
                 OR pg_has_role(current_user, c.relowner, 'MEMBER')
                 OR has_schema_privilege(current_user, n.oid, 'CREATE'))
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = '{}' AND c.relname = '{}' AND c.relkind IN ({kinds})",
        table.schema, table.table
    )
}

async fn setup(client: &Client, spec: &SqlSourceSpec) -> Result<(), Error> {
    if spec.require_readonly {
        client
            .batch_execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            .await
            .map_err(pg_error)?;
    }
    let limit = spec.query_timeout_secs * 1000;
    client
        .batch_execute(&format!(
            "SET statement_timeout = {limit}; SET search_path = pg_catalog; \
         SET DateStyle = 'ISO, YMD'; SET TIME ZONE 'UTC'; SET extra_float_digits = 3; \
         BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
        ))
        .await
        .map_err(pg_error)?;
    if !spec.require_readonly {
        return Ok(());
    }
    let posture = rows(client, &format!(
        "SELECT current_setting('default_transaction_read_only'), current_setting('transaction_read_only'),
                pg_is_in_recovery(), {ELEVATED_ROLE}"
    )).await?;
    let [role] = posture.as_slice() else {
        return Err(Error::NotReadOnly);
    };
    flag(role, 2)?; // Primaries and standbys must both pass the role and grant checks.
    if !flag(role, 0)? || !flag(role, 1)? || flag(role, 3)? {
        return Err(Error::NotReadOnly);
    }
    for table in &spec.tables {
        let grants = rows(client, &table_grants_sql(table, true)).await?;
        let [grant] = grants.as_slice() else {
            return Err(Error::NotReadOnly);
        };
        if !flag(grant, 0)? || flag(grant, 1)? {
            return Err(Error::NotReadOnly);
        }
    }
    Ok(())
}

fn duck_type(udt: &str, precision: Option<&str>, scale: Option<&str>) -> Option<String> {
    Some(
        match udt {
            "int2" => "SMALLINT",
            "int4" => "INTEGER",
            "int8" => "BIGINT",
            "float4" => "FLOAT",
            "float8" => "DOUBLE",
            "bool" => "BOOLEAN",
            "date" => "DATE",
            "timestamp" => "TIMESTAMP",
            "timestamptz" => "TIMESTAMPTZ",
            "uuid" => "UUID",
            "json" | "jsonb" => "JSON",
            "text" | "varchar" | "bpchar" => "VARCHAR",
            "numeric" => {
                if let (Some(p), Some(s)) = (
                    precision.and_then(|v| v.parse::<u8>().ok()),
                    scale.and_then(|v| v.parse::<u8>().ok()),
                ) && (1..=38).contains(&p)
                    && s <= p
                {
                    return Some(format!("DECIMAL({p},{s})"));
                }
                "VARCHAR"
            }
            _ => return None,
        }
        .to_owned(),
    )
}

pub(crate) fn discovery_sql(table: &SqlTableSpec) -> String {
    format!(
        "SELECT column_name, udt_schema, udt_name, numeric_precision, numeric_scale \
         FROM information_schema.columns WHERE table_schema = '{}' AND table_name = '{}' \
         ORDER BY ordinal_position",
        table.schema, table.table
    )
}

async fn discover(client: &Client, table: &SqlTableSpec) -> Result<Vec<Column>, Error> {
    let mut columns = Vec::new();
    for row in rows(client, &discovery_sql(table)).await? {
        if row.len() != 5 {
            return Err(Error::Protocol);
        }
        let mut fields = [None; 5];
        for (i, field) in fields.iter_mut().enumerate() {
            *field = row.try_get(i).map_err(|_| Error::Protocol)?;
        }
        columns.push(discovered_column(table, fields)?);
    }
    select_columns(table, columns)
}

pub(crate) fn discovered_column(
    table: &SqlTableSpec,
    fields: [Option<&str>; 5],
) -> Result<Column, Error> {
    let name = fields[0].ok_or(Error::Protocol)?.to_owned();
    ident(&name)?;
    // Exclusion also works for types that the destination cannot represent.
    let excluded = table.exclude_columns.contains(&name);
    let udt = fields[2].ok_or(Error::Protocol)?;
    let ty = if excluded {
        String::new()
    } else {
        if fields[1] != Some("pg_catalog") {
            return Err(Error::InvalidSpec);
        }
        duck_type(udt, fields[3], fields[4]).ok_or(Error::InvalidSpec)?
    };
    if table.cursor_column.as_ref() == Some(&name)
        && (matches!(udt, "json" | "jsonb" | "bpchar") || (udt == "numeric" && ty == "VARCHAR"))
    {
        return Err(Error::InvalidSpec);
    }
    Ok(Column { name, ty })
}

pub(crate) fn copy_sql(
    table: &SqlTableSpec,
    columns: &[Column],
    cursor: Option<&str>,
) -> Result<String, Error> {
    let projection = columns
        .iter()
        .map(|c| quote(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let mut sql = format!(
        "COPY (SELECT {projection} FROM {}.{}",
        quote(&table.schema),
        quote(&table.table)
    );
    let mut order = Vec::new();
    if let Some(name) = &table.cursor_column {
        let text_cursor = columns.iter().any(|c| c.name == *name && c.ty == "VARCHAR");
        // DuckDB stores the watermark in UTF-8 even when the server uses another encoding.
        let ordering = |expression: String| {
            if text_cursor {
                format!("convert_to({expression}, 'UTF8')")
            } else {
                expression
            }
        };
        let field = ordering(quote(name));
        if let Some(value) =
            cursor.filter(|_| table.write_disposition != SqlWriteDisposition::Replace)
        {
            if value.contains('\0') {
                return Err(Error::InvalidSpec);
            }
            let escaped = value.replace('\\', "\\\\").replace('\'', "''");
            let bound = ordering(format!("E'{escaped}'"));
            sql.push_str(&format!(" WHERE {field} >= {bound}"));
        }
        order.push(field);
    }
    order.extend(
        table
            .primary_key
            .iter()
            .filter(|k| Some(*k) != table.cursor_column.as_ref())
            .map(|k| quote(k)),
    );
    if !order.is_empty() {
        sql.push_str(&format!(" ORDER BY {}", order.join(", ")));
    }
    if let Some(limit) = table.max_rows {
        let limit = limit.min(i64::MAX as u64); // PostgreSQL LIMIT accepts bigint.
        sql.push_str(&format!(" LIMIT {limit}"));
    }
    sql.push_str(") TO STDOUT (FORMAT CSV, HEADER false, NULL E'\\\\N', FORCE_QUOTE *)");
    Ok(sql)
}

async fn load_table(
    client: &Client,
    spec: &SqlSourceSpec,
    db: &mut Connection,
    dataset: &str,
    table: &SqlTableSpec,
    staging: &Path,
) -> Result<TableReceipt, Error> {
    let started = Instant::now();
    let columns = discover(client, table).await?;
    let load = TableLoad::begin(db, dataset, &spec.name, table, &columns)?;
    let sql = copy_sql(table, &columns, load.cursor_before.as_deref())?;
    let stream = client.copy_out(&*sql).await.map_err(pg_error)?;
    pin_mut!(stream);
    let temp = tempfile::NamedTempFile::new_in(staging).map_err(|_| Error::Io)?;
    let mut out = BufWriter::with_capacity(128 * 1024, temp.as_file());
    let mut bytes = 0;
    let mut largest_frame = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(pg_error)?;
        out.write_all(&chunk).map_err(|_| Error::Io)?;
        bytes += chunk.len() as u64;
        largest_frame = largest_frame.max(chunk.len());
    }
    // CopyOutStream ends on CopyDone, before CommandComplete. Confirm that the
    // source transaction survived the COPY before committing local data.
    client.batch_execute("SELECT 1").await.map_err(pg_error)?;
    out.flush().map_err(|_| Error::Io)?;
    insert_csv(
        load.tx(),
        "temp.main.stage_sql_rows",
        columns.as_slice(),
        temp.path(),
        bytes,
        largest_frame,
    )?;
    load.finish(bytes, started)
}

pub(crate) fn insert_csv(
    db: &Connection,
    target: &str,
    columns: &[Column],
    path: &Path,
    bytes: u64,
    largest_frame: usize,
) -> Result<usize, Error> {
    if bytes > 0 {
        let fields = columns
            .iter()
            .map(|c| format!("'{}': '{}'", c.name, c.ty))
            .collect::<Vec<_>>()
            .join(", ");
        let path = path.to_str().ok_or(Error::Io)?;
        // A PostgreSQL backend emits one CSV record per CopyData frame. Size the
        // reader for wide records without reserving a large buffer for narrow ones.
        let buffer_size = largest_frame.saturating_add(2).max(1024 * 1024);
        let insert = format!(
            "INSERT INTO {target} SELECT * FROM read_csv(?, columns={{{fields}}}, auto_detect=false, header=false, delim=',', quote='\"', escape='\"', nullstr='\\N', allow_quoted_nulls=false, parallel=false, max_line_size={buffer_size}, buffer_size={buffer_size})"
        );
        return Ok(db.execute(&insert, [path])?);
    }
    Ok(0)
}

async fn open(spec: &SqlSourceSpec, dsn: &str) -> Result<Session, Error> {
    let session = timeout(Duration::from_secs(spec.connect_timeout_secs), connect(dsn))
        .await
        .map_err(|_| Error::Timeout)??;
    let deadline = Duration::from_secs(spec.query_timeout_secs);
    timeout(deadline, setup(&session.client, spec))
        .await
        .map_err(|_| Error::Timeout)??;
    Ok(session)
}

pub(crate) async fn probe(spec: &SqlSourceSpec, dsn: &str) -> Result<(), Error> {
    open(spec, dsn).await.map(drop)
}

pub(crate) async fn run(
    spec: &SqlSourceSpec,
    dsn: &str,
    db: &mut Connection,
    dataset: &str,
    staging: &Path,
) -> Result<Vec<TableReceipt>, Error> {
    let session = open(spec, dsn).await?;
    let deadline = Duration::from_secs(spec.query_timeout_secs);
    let mut receipts = Vec::new();
    for table in &spec.tables {
        receipts.push(
            timeout(
                deadline,
                load_table(&session.client, spec, db, dataset, table, staging),
            )
            .await
            .map_err(|_| Error::Timeout)??,
        );
    }
    Ok(receipts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_modes_verify_the_peer_except_for_explicit_loopback_plaintext() {
        for mode in [
            "",
            "?sslmode=prefer",
            "?sslmode=require",
            "?sslmode=verify-ca",
            "?sslmode=verify-full",
        ] {
            let dsn = format!("postgres://reader@db.invalid/app{mode}");
            assert_eq!(config(&dsn).unwrap().get_ssl_mode(), SslMode::Require);
        }
        for dsn in [
            "postgres://reader@db.invalid/app?sslmode=disable",
            "postgres://reader@localhost/app?hostaddr=192.0.2.1&sslmode=disable",
            "postgres://reader@localhost/app?sslmode=disable&sslmode=require",
        ] {
            assert!(matches!(config(dsn), Err(Error::InvalidDsn)));
        }
        let cfg = config("postgres://reader@localhost/app?sslmode=disable").unwrap();
        assert_eq!(cfg.get_hostaddrs(), &[IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    }

    #[test]
    fn text_watermarks_use_ordered_escaped_literals_and_reject_nul() {
        let table: SqlTableSpec = serde_json::from_value(serde_json::json!({
            "schema": "public", "table":"labels", "write_disposition":"append",
            "cursor_column":"label"
        }))
        .unwrap();
        let columns = [Column {
            name: "label".into(),
            ty: "VARCHAR".into(),
        }];
        let sql = copy_sql(&table, &columns, Some(r"l'o\z")).unwrap();
        assert!(
            sql.contains(
                r#" WHERE convert_to("label", 'UTF8') >= convert_to(E'l''o\\z', 'UTF8') ORDER BY convert_to("label", 'UTF8')"#
            )
        );
        assert!(matches!(
            copy_sql(&table, &columns, Some("label\0")),
            Err(Error::InvalidSpec)
        ));
    }

    #[test]
    fn numeric_metadata_controls_precision_without_silent_rounding() {
        assert_eq!(
            duck_type("numeric", Some("20"), Some("6")).as_deref(),
            Some("DECIMAL(20,6)")
        );
        for (p, s) in [
            (None, None),
            (Some("39"), Some("0")),
            (Some("20"), Some("-1")),
        ] {
            assert_eq!(duck_type("numeric", p, s).as_deref(), Some("VARCHAR"));
        }
    }
}
