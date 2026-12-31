//! A pgoutput v1 run starts and ends at durable DuckDB transaction boundaries.
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use archway_data_core::scrub_str;
use duckdb::Connection;
use serde::Serialize;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_postgres::{Config, config::SslMode};

use crate::cdc::{self, CdcApplier, CdcError, DeleteMode};
pub use crate::pg_wire::PgWireReplicationStream;
use crate::pgoutput::{self, Message, PgLsn};
pub use crate::spec::{CdcSnapshotMode, PgCdcSpec};
use crate::{SqlSourceError as Error, ident, postgres, quote, spec};

mod snapshot;

type Result<T> = std::result::Result<T, Error>;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Serialize)]
pub struct PgCdcReceipt {
    pub slot_name: String,
    pub publication_name: String,
    pub snapshot_performed: bool,
    pub start_lsn: PgLsn,
    pub committed_lsn: PgLsn,
    pub transactions_applied: usize,
    pub rows_inserted: u64,
    pub rows_updated: u64,
    pub rows_deleted: u64,
    pub tables_truncated: u64,
    pub wal_lag_bytes: u64,
    pub status_updates_sent: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct WalLagGuard {
    pub limit_bytes: u64,
}

impl WalLagGuard {
    pub fn check(self, server_wal_end: PgLsn, committed_lsn: PgLsn) -> Result<u64> {
        self.check_bytes(server_wal_end.0.saturating_sub(committed_lsn.0))
    }

    fn check_bytes(self, lag_bytes: u64) -> Result<u64> {
        if lag_bytes > self.limit_bytes {
            return Err(Error::WalLagExceeded {
                lag_bytes,
                limit_bytes: self.limit_bytes,
            });
        }
        Ok(lag_bytes)
    }
}

impl From<CdcError> for Error {
    fn from(value: CdcError) -> Error {
        match value {
            CdcError::Destination | CdcError::Identity => Error::Destination,
            _ => Error::Protocol,
        }
    }
}

struct System {
    system_id: u64,
    timeline: u32,
    xlogpos: PgLsn,
}

type Row = Vec<Option<String>>;

fn single(rows: &[Row]) -> Result<&Row> {
    match rows {
        [row] => Ok(row),
        _ => Err(Error::Protocol),
    }
}

fn field(row: &Row, i: usize) -> Result<&str> {
    row.get(i).and_then(Option::as_deref).ok_or(Error::Protocol)
}

fn parse<T: std::str::FromStr>(row: &Row, i: usize) -> Result<T> {
    field(row, i)?.parse().map_err(|_| Error::Protocol)
}

impl PgWireReplicationStream {
    async fn identify_system(&mut self) -> Result<System> {
        let rows = self.query("IDENTIFY_SYSTEM").await?;
        let row = single(&rows)?;
        let system = System {
            system_id: parse(row, 0)?,
            timeline: parse(row, 1)?,
            xlogpos: parse(row, 2)?,
        };
        if system.system_id == 0 || system.timeline == 0 {
            return Err(Error::Protocol);
        }
        Ok(system)
    }

    async fn audit_role(&mut self, spec: &PgCdcSpec) -> Result<()> {
        let rows = self
            .query(&format!(
                "SELECT rolreplication AND NOT {} FROM pg_roles WHERE rolname = current_user",
                postgres::ELEVATED_ROLE
            ))
            .await?;
        if field(single(&rows)?, 0)? != "t" {
            return Err(Error::NotReadOnly);
        }
        for table in &spec.tables {
            let grants = self
                .query(&postgres::table_grants_sql(table, false))
                .await?;
            let [row] = grants.as_slice() else {
                return Err(Error::NotReadOnly);
            };
            if field(row, 0)? != "t" || field(row, 1)? != "f" {
                return Err(Error::NotReadOnly);
            }
        }
        Ok(())
    }

    async fn slot(&mut self, name: &str, guard: WalLagGuard) -> Result<Option<PgLsn>> {
        let rows = self
            .query(&format!(
                "SELECT plugin, database = current_database(), active, confirmed_flush_lsn,
                    pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)
             FROM pg_catalog.pg_replication_slots WHERE slot_name = '{name}'"
            ))
            .await?;
        if rows.is_empty() {
            return Ok(None);
        }
        let row = single(&rows)?;
        if field(row, 0)? != "pgoutput" || field(row, 1)? != "t" || field(row, 2)? != "f" {
            return Err(Error::CheckpointMismatch);
        }
        guard.check_bytes(parse(row, 4)?)?;
        Ok(Some(parse(row, 3)?))
    }

    async fn start(&mut self, spec: &PgCdcSpec, start: PgLsn) -> Result<()> {
        self.send_query(&format!(
            "START_REPLICATION SLOT {} LOGICAL {start} (proto_version '1', publication_names '{}')",
            spec.slot_name, spec.publication_name
        ))
        .await?;
        match self.read().await? {
            (b'W', body) if body == [0, 0, 0] => Ok(()),
            _ => Err(Error::Protocol),
        }
    }

    async fn feedback(&mut self, receipt: &mut PgCdcReceipt) -> Result<()> {
        let mut data = [0; 34];
        data[0] = b'r';
        for position in data[1..25].as_chunks_mut::<8>().0 {
            position.copy_from_slice(&receipt.committed_lsn.0.to_be_bytes());
        }
        let now = chrono::Utc::now().timestamp_micros() - 946_684_800_000_000;
        data[25..33].copy_from_slice(&now.to_be_bytes());
        timeout(COMMAND_TIMEOUT, self.send(b'd', &data))
            .await
            .map_err(|_| Error::Timeout)??;
        receipt.status_updates_sent += 1;
        Ok(())
    }
}

async fn preflight(
    cfg: &Config,
    spec: &PgCdcSpec,
    guard: WalLagGuard,
) -> Result<(PgWireReplicationStream, System, Option<PgLsn>)> {
    let mut stream = PgWireReplicationStream::connect(cfg, true).await?;
    let system = stream.identify_system().await?;
    if spec.require_readonly_role {
        stream.audit_role(spec).await?;
    }
    for table in &spec.tables {
        let rows = stream
            .query(&format!(
                "SELECT a.attname FROM pg_catalog.pg_attribute a
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = '{}' AND c.relname = '{}' AND a.attnum > 0 AND NOT a.attisdropped",
                table.schema, table.table
            ))
            .await?;
        let columns = rows
            .iter()
            .map(|row| field(row, 0))
            .collect::<Result<HashSet<_>>>()?;
        if table
            .exclude_columns
            .iter()
            .any(|name| !columns.contains(name.as_str()))
        {
            return Err(Error::InvalidSpec);
        }
    }
    let slot = stream.slot(&spec.slot_name, guard).await?;
    Ok((stream, system, slot))
}

/// Run one CDC tick under the caller's exclusive destination and slot ownership.
/// Use a persistent DuckDB connection with local CSV reads enabled for snapshots.
pub async fn sync_pg_cdc(
    spec: &PgCdcSpec,
    env: &BTreeMap<String, String>,
    db: &mut Connection,
    dataset: &str,
) -> Result<PgCdcReceipt> {
    spec.validate()?;
    ident(dataset)?;
    if spec::reserved_schema(dataset) {
        return Err(Error::InvalidSpec);
    }
    let dsn = env.get(&spec.dsn_env).ok_or(Error::InvalidDsn)?;
    let mut cfg = postgres::config(dsn)?;
    if cfg.get_ssl_mode() == SslMode::Disable && !spec.allow_loopback_plaintext {
        return Err(Error::InvalidDsn);
    }
    cfg.options("-c search_path=pg_catalog -c datestyle=ISO -c timezone=UTC -c extra_float_digits=3 -c bytea_output=hex");
    let secrets = crate::redactions(dsn, &url::Url::parse(dsn).map_err(|_| Error::InvalidDsn)?)?;
    let mut spec = spec.clone();
    let mut applier = CdcApplier::new(&spec.slot_name, DeleteMode::HardDelete)?;
    for table in &mut spec.tables {
        if table.schema.is_empty() {
            table.schema = "public".into();
        }
        applier.map_table_excluding(
            &table.schema,
            &table.table,
            dataset,
            table.target(),
            &table.exclude_columns,
        )?;
    }
    let guard = WalLagGuard {
        limit_bytes: spec.max_wal_lag_bytes,
    };
    let (mut stream, system, slot) = timeout(COMMAND_TIMEOUT, preflight(&cfg, &spec, guard))
        .await
        .map_err(|_| Error::Timeout)??;
    let local = cdc::checkpoint(db, &spec.slot_name)?;
    let snapshot_performed = match spec.snapshot_mode {
        CdcSnapshotMode::Never => false,
        CdcSnapshotMode::InitialIfNoLsn => local.is_none(),
        CdcSnapshotMode::Always => true,
    };
    let start_lsn = if snapshot_performed {
        timeout(
            Duration::from_secs(7200),
            snapshot::bootstrap(&mut stream, &cfg, &spec, db, dataset, slot.is_some()),
        )
        .await
        .map_err(|_| Error::Timeout)??
    } else {
        // PostgreSQL silently starts at the greater of the requested and flushed LSN.
        // A slot ahead of our checkpoint means WAL needed by DuckDB is already gone.
        let flushed = slot.ok_or(Error::CheckpointMismatch)?;
        let start = local.unwrap_or(flushed);
        if start < flushed || start > system.xlogpos {
            return Err(Error::CheckpointMismatch);
        }
        if local.is_none() {
            let tx = db.transaction()?;
            let catalog = crate::current_catalog(&tx)?;
            for table in &spec.tables {
                tx.prepare(&format!(
                    "SELECT * FROM {catalog}.{}.{} LIMIT 0",
                    quote(dataset),
                    quote(table.target())
                ))?;
            }
            cdc::save_checkpoint(&tx, &spec.slot_name, start)?;
            tx.commit()?;
        }
        start
    };
    let mut receipt = PgCdcReceipt {
        slot_name: scrub_str(&spec.slot_name, &secrets),
        publication_name: scrub_str(&spec.publication_name, &secrets),
        snapshot_performed,
        start_lsn,
        committed_lsn: start_lsn,
        transactions_applied: 0,
        rows_inserted: 0,
        rows_updated: 0,
        rows_deleted: 0,
        tables_truncated: 0,
        wal_lag_bytes: guard.check(system.xlogpos, start_lsn)?,
        status_updates_sent: 0,
    };
    timeout(COMMAND_TIMEOUT, stream.start(&spec, start_lsn))
        .await
        .map_err(|_| Error::Timeout)??;
    stream
        .consume(&spec, db, applier, &mut receipt, system.xlogpos)
        .await?;
    // Recover a lost acknowledgement even on quiet slots with a short idle timeout.
    if receipt.status_updates_sent == 0 && slot.is_some_and(|lsn| lsn < start_lsn) {
        stream.feedback(&mut receipt).await?;
    }
    Ok(receipt)
}

enum CopyData<'a> {
    Wal {
        start: PgLsn,
        end: PgLsn,
        _server_time: i64,
        payload: &'a [u8],
    },
    Keepalive {
        end: PgLsn,
        _server_time: i64,
        reply: bool,
    },
}

fn copy_data(body: &[u8]) -> Result<CopyData<'_>> {
    let number = |offset| {
        let bytes = body.get(offset..offset + 8).ok_or(Error::Protocol)?;
        Ok::<_, Error>(u64::from_be_bytes(
            bytes.try_into().map_err(|_| Error::Protocol)?,
        ))
    };
    match body.first() {
        Some(b'w') if body.len() > 25 => Ok(CopyData::Wal {
            start: PgLsn(number(1)?),
            end: PgLsn(number(9)?),
            _server_time: number(17)? as i64,
            payload: &body[25..],
        }),
        Some(b'k') if body.len() == 18 && body[17] <= 1 => Ok(CopyData::Keepalive {
            end: PgLsn(number(1)?),
            _server_time: number(9)? as i64,
            reply: body[17] == 1,
        }),
        _ => Err(Error::Protocol),
    }
}

#[derive(Default)]
struct Changes {
    inserted: u64,
    updated: u64,
    deleted: u64,
    truncated: u64,
}

impl Changes {
    fn observe(&mut self, message: &Message) {
        match message {
            Message::Insert { .. } => self.inserted += 1,
            Message::Update { .. } => self.updated += 1,
            Message::Delete { .. } => self.deleted += 1,
            Message::Truncate { rel_ids, .. } => self.truncated += rel_ids.len() as u64,
            _ => {}
        }
    }

    fn finish(&mut self, receipt: &mut PgCdcReceipt, commit: &cdc::CommitReceipt) {
        if !commit.replayed {
            receipt.transactions_applied += 1;
            receipt.rows_inserted += self.inserted;
            receipt.rows_updated += self.updated;
            receipt.rows_deleted += self.deleted;
            receipt.tables_truncated += self.truncated;
        }
        *self = Self::default();
        receipt.committed_lsn = commit.confirmed_lsn;
    }
}

impl PgWireReplicationStream {
    async fn consume(
        &mut self,
        spec: &PgCdcSpec,
        db: &mut Connection,
        mut applier: CdcApplier,
        receipt: &mut PgCdcReceipt,
        mut wal_end: PgLsn,
    ) -> Result<()> {
        let guard = WalLagGuard {
            limit_bytes: spec.max_wal_lag_bytes,
        };
        let interval = Duration::from_millis(spec.status_interval_ms);
        let idle = Duration::from_millis(spec.idle_timeout_ms);
        let mut next_update = Instant::now() + interval;
        let mut deadline = Instant::now() + idle;
        let mut changes = Changes::default();
        loop {
            let (tag, body) = tokio::select! {
                biased;
                _ = sleep_until(deadline) => {
                    return if applier.in_transaction() || self.has_partial_frame() {
                        Err(Error::Timeout)
                    } else {
                        Ok(())
                    };
                }
                _ = sleep_until(next_update) => {
                    self.feedback(receipt).await?;
                    next_update = Instant::now() + interval;
                    continue;
                }
                frame = self.read() => frame?,
            };
            if tag != b'd' {
                return Err(Error::Protocol);
            }
            let reply = match copy_data(&body)? {
                CopyData::Keepalive { end, reply, .. } => {
                    wal_end = wal_end.max(end);
                    guard.check(wal_end, receipt.committed_lsn)?;
                    // A quiet publication may send only keepalives. The WAL end
                    // from an earlier data frame can be ahead of decoded changes.
                    let advance = end > receipt.committed_lsn
                        && !applier.in_transaction()
                        && !self.has_partial_frame();
                    if advance {
                        let tx = db.transaction()?;
                        cdc::save_checkpoint(&tx, &spec.slot_name, end)?;
                        tx.commit()?;
                        receipt.committed_lsn = end;
                    }
                    receipt.wal_lag_bytes = guard.check(wal_end, receipt.committed_lsn)?;
                    reply || advance
                }
                CopyData::Wal {
                    start,
                    end,
                    payload,
                    ..
                } => {
                    wal_end = wal_end.max(end).max(start);
                    guard.check(wal_end, receipt.committed_lsn)?;
                    let msg = pgoutput::decode(payload).map_err(|_| Error::Protocol)?;
                    // pgoutput supplies transaction boundaries even when an intermediate
                    // XLogData frame has no WAL position. Check before buffering or committing.
                    if let Message::Begin {
                        final_lsn: boundary,
                        ..
                    }
                    | Message::Commit {
                        end_lsn: boundary, ..
                    } = &msg
                    {
                        wal_end = wal_end.max(*boundary);
                        guard.check(wal_end, receipt.committed_lsn)?;
                    }
                    changes.observe(&msg);
                    let commit = applier.apply(db, msg)?;
                    if let Some(commit) = &commit {
                        changes.finish(receipt, commit);
                    }
                    receipt.wal_lag_bytes = guard.check(wal_end, receipt.committed_lsn)?;
                    deadline = Instant::now() + idle;
                    commit.is_some()
                }
            };
            if reply {
                self.feedback(receipt).await?;
                if spec.max_transactions == Some(receipt.transactions_applied) {
                    return Ok(());
                }
                next_update = Instant::now() + interval;
            }
        }
    }
}
