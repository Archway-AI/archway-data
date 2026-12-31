//! Keep the exporter idle until the read-only connection has imported its snapshot.
use std::io::{BufWriter, Write};
use std::time::Duration;

use tokio::time::{Instant, interval_at, timeout};

use super::{
    COMMAND_TIMEOUT, Config, Connection, Error, PgCdcSpec, PgLsn, PgWireReplicationStream, Result,
    WalLagGuard, cdc, field, parse, postgres, quote, single,
};
use crate::{SqlTableSpec, current_catalog, select_columns};

pub(super) async fn bootstrap(
    stream: &mut PgWireReplicationStream,
    cfg: &Config,
    spec: &PgCdcSpec,
    db: &mut Connection,
    dataset: &str,
    existing: bool,
) -> Result<PgLsn> {
    // A previous export cannot be imported again. Leave the permanent slot
    // intact and obtain a new consistent point from a temporary slot instead.
    let (slot, modifier) = if existing {
        (
            format!(
                "archway_snap_{}_{}",
                std::process::id(),
                chrono::Utc::now().timestamp_micros()
            ),
            "TEMPORARY ",
        )
    } else {
        (spec.slot_name.clone(), "")
    };
    let rows = stream
        .query(&format!(
            "CREATE_REPLICATION_SLOT {slot} {modifier}LOGICAL pgoutput EXPORT_SNAPSHOT"
        ))
        .await?;
    let row = single(&rows)?;
    let point = parse(row, 1)?;
    let snapshot = field(row, 2)?;
    if field(row, 0)? != slot
        || field(row, 3)? != "pgoutput"
        || snapshot.is_empty()
        || snapshot.len() > 128
        || !snapshot
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        return Err(Error::Protocol);
    }
    let mut reader = PgWireReplicationStream::connect(cfg, false).await?;
    reader
        .query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    reader
        .query(&format!("SET TRANSACTION SNAPSHOT '{snapshot}'"))
        .await?;
    if existing {
        stream
            .query(&format!("DROP_REPLICATION_SLOT {slot}"))
            .await?;
    }
    let tx = db.transaction()?;
    let dataset = format!("{}.{}", current_catalog(&tx)?, quote(dataset));
    tx.execute_batch(&format!("CREATE SCHEMA IF NOT EXISTS {dataset}"))?;
    let guard = WalLagGuard {
        limit_bytes: spec.max_wal_lag_bytes,
    };
    let interval = Duration::from_millis(spec.status_interval_ms);
    let mut lag_check = interval_at(Instant::now() + interval, interval);
    lag_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    for table in &spec.tables {
        let copying = copy_table(&mut reader, &tx, &dataset, table);
        tokio::pin!(copying);
        loop {
            tokio::select! {
                result = &mut copying => break result?,
                _ = lag_check.tick() => {
                    let flushed = timeout(COMMAND_TIMEOUT, stream.slot(&spec.slot_name, guard))
                        .await.map_err(|_| Error::Timeout)??
                        .ok_or(Error::CheckpointMismatch)?;
                    if flushed > point {return Err(Error::CheckpointMismatch)}
                }
            }
        }
    }
    reader.query("COMMIT").await?;
    cdc::save_checkpoint(&tx, &spec.slot_name, point)?;
    tx.commit()?;
    Ok(point)
}

async fn copy_table(
    reader: &mut PgWireReplicationStream,
    tx: &Connection,
    dataset: &str,
    table: &SqlTableSpec,
) -> Result<()> {
    let rows = reader.query(&postgres::discovery_sql(table)).await?;
    let mut discovered = Vec::with_capacity(rows.len());
    for row in &rows {
        let fields: &[_; 5] = row.as_slice().try_into().map_err(|_| Error::Protocol)?;
        discovered.push(postgres::discovered_column(
            table,
            fields.each_ref().map(Option::as_deref),
        )?);
    }
    let columns = select_columns(table, discovered)?;
    let target = format!("{dataset}.{}", quote(table.target()));
    let mut definitions = columns
        .iter()
        .map(|c| format!("{} {}", quote(&c.name), c.ty))
        .collect::<Vec<_>>()
        .join(", ");
    if !table.primary_key.is_empty() {
        definitions.push_str(&format!(", PRIMARY KEY ({})", crate::load::keys(table)));
    }
    tx.execute_batch(&format!("CREATE OR REPLACE TABLE {target} ({definitions})"))?;

    reader
        .send_query(&postgres::copy_sql(table, &columns, None)?)
        .await?;
    let (tag, header) = reader.read().await?;
    if tag != b'H'
        || header.len() != 3 + 2 * columns.len()
        || header[0] != 0
        || u16::from_be_bytes([header[1], header[2]]) as usize != columns.len()
        || header[3..].iter().any(|b| *b != 0)
    {
        return Err(Error::Protocol);
    }
    let temp = tempfile::NamedTempFile::new().map_err(|_| Error::Io)?;
    let mut out = BufWriter::with_capacity(128 * 1024, temp.as_file());
    let mut bytes = 0;
    let mut largest_frame = 0;
    loop {
        let (tag, body) = reader.read().await?;
        match tag {
            b'd' => {
                out.write_all(&body).map_err(|_| Error::Io)?;
                bytes += body.len() as u64;
                largest_frame = largest_frame.max(body.len());
            }
            b'c' if body.is_empty() => break,
            _ => return Err(Error::Protocol),
        }
    }
    let (tag, command) = reader.read().await?;
    let count: usize = std::str::from_utf8(&command)
        .ok()
        .and_then(|s| s.strip_prefix("COPY "))
        .and_then(|s| s.strip_suffix('\0'))
        .and_then(|n| n.parse().ok())
        .ok_or(Error::Protocol)?;
    if tag != b'C' || reader.read().await? != (b'Z', vec![b'T']) {
        return Err(Error::Protocol);
    }
    out.flush().map_err(|_| Error::Io)?;
    let path = temp.path().canonicalize().map_err(|_| Error::Io)?;
    let loaded = postgres::insert_csv(tx, &target, &columns, &path, bytes, largest_frame)?;
    if loaded != count {
        return Err(Error::Destination);
    }
    Ok(())
}
