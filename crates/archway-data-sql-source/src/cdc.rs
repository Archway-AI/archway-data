//! Atomic application of pgoutput transactions to explicitly mapped DuckDB tables.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use duckdb::{Connection, Transaction, params, params_from_iter, types::Value};

use crate::pgoutput::{self, Message, PgLsn, Relation, TupleData, TupleValue};
use crate::{ident, quote};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteMode {
    HardDelete,
    SoftDelete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitReceipt {
    pub confirmed_lsn: PgLsn,
    pub replayed: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum CdcError {
    #[error(transparent)]
    Decode(#[from] pgoutput::PgOutputError),
    #[error("invalid replication transaction sequence")]
    Sequence,
    #[error("invalid or unmapped replication relation")]
    Relation,
    #[error("invalid or unsupported replication tuple value")]
    Tuple,
    #[error("replication identity did not match exactly one destination row")]
    Identity,
    #[error("DuckDB replication transaction failed")]
    Destination,
}

impl From<duckdb::Error> for CdcError {
    fn from(_: duckdb::Error) -> Self {
        Self::Destination
    }
}

type Result<T> = std::result::Result<T, CdcError>;
type Relations = BTreeMap<u32, TargetRelation>;

struct TargetRelation {
    name: String,
    relation: Relation,
}

struct Pending {
    final_lsn: PgLsn,
    messages: Vec<Message>,
}

pub struct CdcApplier {
    slot: String,
    mode: DeleteMode,
    mapping: BTreeMap<(String, String), String>,
    relations: Relations,
    pending: Option<Pending>,
}

impl CdcApplier {
    pub fn new(slot_name: &str, mode: DeleteMode) -> Result<Self> {
        ident(slot_name).map_err(|_| CdcError::Relation)?;
        Ok(Self {
            slot: slot_name.to_owned(),
            mode,
            mapping: BTreeMap::new(),
            relations: Relations::new(),
            pending: None,
        })
    }

    /// Register an existing target table before reading the replication stream.
    pub fn map_table(
        &mut self,
        source_schema: &str,
        source_table: &str,
        target_schema: &str,
        target_table: &str,
    ) -> Result<()> {
        if self.pending.is_some() || !self.relations.is_empty() {
            return Err(CdcError::Sequence);
        }
        for value in [source_schema, source_table, target_schema, target_table] {
            ident(value).map_err(|_| CdcError::Relation)?;
        }
        let target = format!("{}.{}", quote(target_schema), quote(target_table));
        let source = (source_schema.to_owned(), source_table.to_owned());
        if crate::spec::reserved_schema(target_schema)
            || crate::spec::reserved_table(target_table)
            || self.mapping.contains_key(&source)
            || self
                .mapping
                .values()
                .any(|other| other.eq_ignore_ascii_case(&target))
        {
            return Err(CdcError::Relation);
        }
        self.mapping.insert(source, target);
        Ok(())
    }

    /// Drop all stream-local state. The next stream must resend relation metadata.
    pub fn disconnect(&mut self) {
        self.pending = None;
        self.relations.clear();
    }

    pub fn apply_bytes(
        &mut self,
        db: &mut Connection,
        payload: &[u8],
    ) -> Result<Option<CommitReceipt>> {
        match pgoutput::decode(payload) {
            Ok(message) => self.apply(db, message),
            Err(error) => {
                self.disconnect();
                Err(error.into())
            }
        }
    }

    pub fn apply(
        &mut self,
        db: &mut Connection,
        message: Message,
    ) -> Result<Option<CommitReceipt>> {
        let result = self.receive(db, message);
        if result.is_err() {
            self.disconnect();
        }
        result
    }

    fn receive(&mut self, db: &mut Connection, message: Message) -> Result<Option<CommitReceipt>> {
        match message {
            Message::Begin { final_lsn, .. } if self.pending.is_none() => {
                self.pending = Some(Pending {
                    final_lsn,
                    messages: Vec::new(),
                });
            }
            Message::Begin { .. } => return Err(CdcError::Sequence),
            Message::Commit {
                flags,
                commit_lsn,
                end_lsn,
                commit_timestamp_us,
            } => {
                let pending = self.pending.take().ok_or(CdcError::Sequence)?;
                if flags != 0 || pending.final_lsn != commit_lsn || end_lsn < commit_lsn {
                    return Err(CdcError::Sequence);
                }
                return self
                    .commit(db, pending, end_lsn, commit_timestamp_us)
                    .map(Some);
            }
            Message::Relation(relation) if self.pending.is_none() => {
                let rel_id = relation.rel_id;
                let mapped = self.target(relation)?;
                self.relations.insert(rel_id, mapped);
            }
            Message::Type { .. } => {}
            Message::Origin { .. } if self.pending.is_some() => {}
            msg => self
                .pending
                .as_mut()
                .ok_or(CdcError::Sequence)?
                .messages
                .push(msg),
        }
        Ok(None)
    }

    fn target(&self, relation: Relation) -> Result<TargetRelation> {
        let schema = if relation.namespace.is_empty() {
            "pg_catalog"
        } else {
            &relation.namespace
        };
        let key = (schema.to_string(), relation.name.clone());
        let name = self.mapping.get(&key).ok_or(CdcError::Relation)?.clone();
        if relation.columns.is_empty() {
            return Err(CdcError::Relation);
        }
        let mut seen = BTreeSet::new();
        for col in &relation.columns {
            ident(&col.name).map_err(|_| CdcError::Relation)?;
            if col.flags > 1
                || (self.mode == DeleteMode::SoftDelete
                    && col.name.eq_ignore_ascii_case("_archway_deleted_at"))
                || !seen.insert(col.name.to_ascii_lowercase())
            {
                return Err(CdcError::Relation);
            }
        }
        Ok(TargetRelation { name, relation })
    }

    fn commit(
        &mut self,
        db: &mut Connection,
        pending: Pending,
        end: PgLsn,
        timestamp: i64,
    ) -> Result<CommitReceipt> {
        let tx = db.transaction()?;
        let catalog = crate::current_catalog(&tx).map_err(|_| CdcError::Destination)?;
        let checkpoint = format!("{catalog}.main._archway_cdc_checkpoints");
        tx.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {checkpoint} (slot_name VARCHAR PRIMARY KEY, confirmed_lsn BIGINT NOT NULL, updated_at_utc VARCHAR NOT NULL)"))?;
        let stored: Option<i64> = tx.query_row(
            &format!("SELECT max(confirmed_lsn) FROM {checkpoint} WHERE slot_name = ?"),
            [&self.slot],
            |row| row.get(0),
        )?;
        // BIGINT holds all 64 LSN bits. Compare unsigned values in Rust.
        let stored = stored.map(|value| PgLsn(value as u64));
        let replayed = stored.is_some_and(|lsn| end <= lsn);
        let deleted_at = timestamp
            .checked_add(946_684_800_000_000)
            .and_then(DateTime::<Utc>::from_timestamp_micros)
            .ok_or(CdcError::Sequence)?
            .to_rfc3339();
        let mut relations = std::mem::take(&mut self.relations);
        let mut mutations = Mutations {
            tx: &tx,
            catalog,
            mode: self.mode,
            deleted_at,
            prepared: BTreeSet::new(),
        };
        for message in pending.messages {
            if let Message::Relation(relation) = message {
                relations.insert(relation.rel_id, self.target(relation)?);
            } else if !replayed {
                mutations.apply(&relations, message)?;
            }
        }
        if !replayed {
            tx.execute(&format!("INSERT INTO {checkpoint} VALUES (?, ?, ?) ON CONFLICT (slot_name) DO UPDATE SET confirmed_lsn=excluded.confirmed_lsn, updated_at_utc=excluded.updated_at_utc"), params![self.slot, end.0 as i64, Utc::now().to_rfc3339()])?;
        }
        tx.commit()?;
        self.relations = relations;
        Ok(CommitReceipt {
            confirmed_lsn: stored.map_or(end, |lsn| lsn.max(end)),
            replayed,
        })
    }
}

struct Mutations<'a, 'db> {
    tx: &'a Transaction<'db>,
    catalog: String,
    mode: DeleteMode,
    deleted_at: String,
    prepared: BTreeSet<String>,
}

impl Mutations<'_, '_> {
    fn prepare<'a>(
        &mut self,
        relations: &'a Relations,
        id: u32,
    ) -> Result<(&'a TargetRelation, String)> {
        let rel = relations.get(&id).ok_or(CdcError::Relation)?;
        let table = format!("{}.{}", self.catalog, rel.name);
        if self.mode == DeleteMode::SoftDelete && self.prepared.insert(table.clone()) {
            self.tx.execute_batch(&format!(
                "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS _archway_deleted_at VARCHAR"
            ))?;
        }
        Ok((rel, table))
    }

    fn apply(&mut self, relations: &Relations, message: Message) -> Result<()> {
        match message {
            Message::Insert { rel_id, tuple } => {
                let (rel, table) = self.prepare(relations, rel_id)?;
                rel.check_width(&tuple)?;
                self.remove_tombstone(&table, rel, &tuple)?;
                let columns = rel
                    .relation
                    .columns
                    .iter()
                    .map(|col| quote(&col.name))
                    .collect::<Vec<_>>()
                    .join(",");
                let placeholders = vec!["?"; tuple.len()].join(",");
                let values = rel
                    .relation
                    .columns
                    .iter()
                    .zip(tuple)
                    .map(|(col, value)| to_value(value, col.type_oid))
                    .collect::<Result<Vec<_>>>()?;
                self.tx.execute(
                    &format!("INSERT INTO {table} ({columns}) VALUES ({placeholders})"),
                    params_from_iter(values),
                )?;
            }
            Message::Update {
                rel_id,
                old_key,
                old_tuple,
                new_tuple,
            } => {
                let (rel, table) = self.prepare(relations, rel_id)?;
                if old_key.is_some() && old_tuple.is_some() {
                    return Err(CdcError::Tuple);
                }
                let full = old_tuple.is_some();
                let identity = old_key
                    .as_ref()
                    .or(old_tuple.as_ref())
                    .unwrap_or(&new_tuple);
                let (predicate, keys) = rel.predicate(identity, full)?;
                rel.check_width(&new_tuple)?;
                if old_key.is_some() || full {
                    self.remove_tombstone(&table, rel, &new_tuple)?;
                }
                let mut assignments = Vec::new();
                let mut values = Vec::new();
                for (col, value) in rel.relation.columns.iter().zip(new_tuple) {
                    if value != TupleValue::UnchangedToast {
                        assignments.push(format!("{} = ?", quote(&col.name)));
                        values.push(to_value(value, col.type_oid)?);
                    }
                }
                if assignments.is_empty() {
                    return Err(CdcError::Tuple);
                }
                values.extend(keys);
                let sql = format!(
                    "UPDATE {table} SET {} WHERE {predicate}{}",
                    assignments.join(","),
                    self.live_filter()
                );
                self.one(&sql, values)?;
            }
            Message::Delete {
                rel_id,
                key_or_old,
                is_full_old,
            } => {
                let (rel, table) = self.prepare(relations, rel_id)?;
                let (predicate, keys) = rel.predicate(&key_or_old, is_full_old)?;
                let (sql, values) = self.delete_sql(&table, &predicate, keys);
                self.one(&sql, values)?;
            }
            Message::Truncate { rel_ids, options } => {
                if rel_ids.is_empty() || options > 3 {
                    return Err(CdcError::Relation);
                }
                for id in rel_ids {
                    let (_, table) = self.prepare(relations, id)?;
                    let (sql, values) = self.delete_sql(&table, "TRUE", Vec::new());
                    self.tx.execute(&sql, params_from_iter(values))?;
                }
            }
            _ => return Err(CdcError::Sequence),
        }
        Ok(())
    }

    fn remove_tombstone(&self, table: &str, rel: &TargetRelation, tuple: &TupleData) -> Result<()> {
        if self.mode == DeleteMode::SoftDelete
            && rel.relation.columns.iter().any(|col| col.flags == 1)
        {
            let (predicate, keys) = rel.predicate(tuple, false)?;
            self.tx.execute(
                &format!(
                    "DELETE FROM {table} WHERE _archway_deleted_at IS NOT NULL AND {predicate}"
                ),
                params_from_iter(keys),
            )?;
        }
        Ok(())
    }

    fn live_filter(&self) -> &'static str {
        match self.mode {
            DeleteMode::HardDelete => "",
            DeleteMode::SoftDelete => " AND _archway_deleted_at IS NULL",
        }
    }

    fn delete_sql(
        &self,
        table: &str,
        predicate: &str,
        mut keys: Vec<Value>,
    ) -> (String, Vec<Value>) {
        match self.mode {
            DeleteMode::HardDelete => (format!("DELETE FROM {table} WHERE {predicate}"), keys),
            DeleteMode::SoftDelete => {
                keys.insert(0, Value::Text(self.deleted_at.clone()));
                (
                    format!(
                        "UPDATE {table} SET _archway_deleted_at = ? WHERE {predicate}{}",
                        self.live_filter()
                    ),
                    keys,
                )
            }
        }
    }

    fn one(&self, sql: &str, values: Vec<Value>) -> Result<()> {
        if self.tx.execute(sql, params_from_iter(values))? != 1 {
            return Err(CdcError::Identity);
        }
        Ok(())
    }
}

impl TargetRelation {
    fn check_width(&self, tuple: &TupleData) -> Result<()> {
        (tuple.len() == self.relation.columns.len())
            .then_some(())
            .ok_or(CdcError::Tuple)
    }

    fn predicate(&self, tuple: &TupleData, full: bool) -> Result<(String, Vec<Value>)> {
        self.check_width(tuple)?;
        let mut conditions = Vec::new();
        let mut values = Vec::new();
        for (col, value) in self.relation.columns.iter().zip(tuple) {
            if full || col.flags == 1 {
                conditions.push(format!("{} IS NOT DISTINCT FROM ?", quote(&col.name)));
                values.push(to_value(value.clone(), col.type_oid)?);
            }
        }
        if conditions.is_empty() {
            return Err(CdcError::Identity);
        }
        Ok((conditions.join(" AND "), values))
    }
}

// pgoutput sends text by default. Only decode binary formats with a known
// wire representation; storing arbitrary network bytes as native data is lossy.
fn to_value(value: TupleValue, type_oid: u32) -> Result<Value> {
    Ok(match value {
        TupleValue::Null => Value::Null,
        TupleValue::UnchangedToast => return Err(CdcError::Tuple),
        TupleValue::Text(text) if type_oid == 17 => {
            let hex = text.strip_prefix("\\x").ok_or(CdcError::Tuple)?;
            if !hex.len().is_multiple_of(2) || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(CdcError::Tuple);
            }
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(|_| CdcError::Tuple))
                .collect::<Result<_>>()?;
            Value::Blob(bytes)
        }
        TupleValue::Text(text) => Value::Text(text),
        TupleValue::Binary(bytes) => match type_oid {
            16 => match bytes.as_slice() {
                [0] => Value::Boolean(false),
                [1] => Value::Boolean(true),
                _ => return Err(CdcError::Tuple),
            },
            17 => Value::Blob(bytes),
            20 => Value::BigInt(i64::from_be_bytes(
                bytes.try_into().map_err(|_| CdcError::Tuple)?,
            )),
            21 => Value::SmallInt(i16::from_be_bytes(
                bytes.try_into().map_err(|_| CdcError::Tuple)?,
            )),
            23 => Value::Int(i32::from_be_bytes(
                bytes.try_into().map_err(|_| CdcError::Tuple)?,
            )),
            25 | 1043 => Value::Text(String::from_utf8(bytes).map_err(|_| CdcError::Tuple)?),
            700 => Value::Float(f32::from_be_bytes(
                bytes.try_into().map_err(|_| CdcError::Tuple)?,
            )),
            701 => Value::Double(f64::from_be_bytes(
                bytes.try_into().map_err(|_| CdcError::Tuple)?,
            )),
            _ => return Err(CdcError::Tuple),
        },
    })
}
