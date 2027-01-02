use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    io::Read,
    ops::ControlFlow,
    path::Path,
};

use archway_data_core::{fs_safe::protect_duckdb_files, pyfmt::sha256_hex};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use duckdb::{Config, Connection, OptionalExt, params, types::Value as SqlValue};
use serde_json::Value;
use tokio::sync::mpsc::Receiver;

use crate::{
    ChildTableSpec, ColumnType, RestError, RestStreamSpec, Result, WriteDisposition, private_dir,
    spec::{MAX_PROMOTED_COLUMNS, field, identifier, parse_iso_timestamp, scalar},
};

pub(crate) enum Batch {
    Page(Vec<Value>),
    Checkpoint,
    /// The parent keys a fan-out child must visit, persisted in the durable worklist
    /// ([`PENDING_PARENTS`]) before any of their child pages are fetched.
    Pending(Vec<Value>),
    /// Parent keys that another (descendant) stream must visit, collected from rows of
    /// worklist parents this stream completed. They commit with those rows, so a resumed
    /// run still fans out below parents an earlier run already finished.
    Queue {
        stream: String,
        keys: Vec<Value>,
    },
    /// One worklist parent whose child pages were all fetched. Its completion commits
    /// together with its rows, in batches of [`WORKLIST_COMMIT_EVERY`] parents. A
    /// `replace_by_parent` stream deletes the parent's previous children in that same
    /// transaction, so each parent's replacement is atomic and survives a resume.
    ParentDone(Value),
    /// Every worklist parent finished untruncated: clear the stream's worklist.
    Drained,
    Commit(Option<String>),
}

/// How complete one extraction is, carried from the loader and executor to whoever
/// decides whether the written database may replace a production generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadOutcome {
    /// Every stream finished without hitting a page, record or parent cap.
    Complete,
    /// At least one stream stopped at a cap: the data is partial.
    Incomplete,
    /// An explicitly requested preview, complete or not; never a production generation.
    Preview,
}

/// Durable per-child-stream list of parent keys still to fan out (staging or state DB).
pub(crate) const PENDING_PARENTS: &str = "_archway_pending_parents";

/// Completed worklist parents commit with their rows after this many parents.
pub(crate) const WORKLIST_COMMIT_EVERY: usize = 250;

/// Salted digests of customer IDs erased by `customers/redact`.
pub const REDACTED_CUSTOMERS: &str = "_archway_redacted_customers";
/// Salted digests of order IDs erased by `customers/redact`.
pub const REDACTED_ORDERS: &str = "_archway_redacted_orders";
/// Holds the per-database random salt of the erasure digests.
pub const ERASURE_META: &str = "_archway_erasure_meta";

/// Fields cleared (at any depth) on order-linked records of an erased customer. Keys
/// compare case-insensitively, so REST (`first_name`) and GraphQL (`firstName`) spellings
/// both appear.
const ERASED_FIELDS: &[&str] = &[
    "email",
    "phone",
    "note",
    "shipping_address",
    "shippingaddress",
    "billing_address",
    "billingaddress",
    "customer_email",
    "contact_email",
    "first_name",
    "firstname",
    "last_name",
    "lastname",
    "default_address",
    "defaultaddress",
    "addresses",
    // Shopify GraphQL nests fulfillment tracking as `trackingInfo { company number url }`.
    "trackinginfo",
    "trackingcompany",
];

/// Shipment PII on fulfillments: cleared on the REST raw JSON and projected columns, and
/// by the `customers/redact` webhook on the `fulfillments` table.
pub const FULFILLMENT_PII: &[&str] = &[
    "tracking_number",
    "tracking_numbers",
    "tracking_url",
    "tracking_urls",
    "tracking_company",
];

/// Fields cleared only inside a fulfillment: its shipping `destination` address and the
/// `name` Shopify shows with it (elsewhere `name` is an order or product label).
const FULFILLMENT_ONLY_FIELDS: &[&str] = &["destination", "name"];

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn schema(conn: &Connection, dataset: &str) -> Result<String> {
    // A schema and the database file can have the same name.
    let catalog: String = conn.query_row("SELECT current_database()", [], |r| r.get(0))?;
    Ok(format!("{}.{}", quote(&catalog), quote(dataset)))
}

pub(crate) fn open(path: &Path, dataset: &str) -> Result<Connection> {
    let path = std::path::absolute(path)?;
    private_dir(path.parent().ok_or(RestError::Io)?)?;
    protect_duckdb_files(&path).map_err(|_| RestError::Io)?;
    let config = Config::default()
        .threads(1)?
        .enable_external_access(false)?
        .with("allow_persistent_secrets", "false")?
        .with("autoinstall_known_extensions", "false")?
        .with("autoload_known_extensions", "false")?
        .with("storage_compatibility_version", "v1.4.0")?;
    let conn = Connection::open_with_flags(&path, config)?;
    protect_duckdb_files(&path).map_err(|_| RestError::Io)?;
    let schema = schema(&conn, dataset)?;
    conn.execute_batch(&format!(
        "CREATE SCHEMA IF NOT EXISTS {schema};
         CREATE TABLE IF NOT EXISTS {schema}._archway_rest_state (
           stream_name VARCHAR PRIMARY KEY, cursor_value VARCHAR,
           updated_at_utc VARCHAR, rows_total BIGINT
         )"
    ))?;
    protect_duckdb_files(&path).map_err(|_| RestError::Io)?;
    Ok(conn)
}

pub(crate) fn cursor(conn: &Connection, dataset: &str, stream: &str) -> Result<Option<String>> {
    let schema = schema(conn, dataset)?;
    Ok(conn
        .query_row(
            &format!("SELECT cursor_value FROM {schema}._archway_rest_state WHERE stream_name = ?"),
            [stream],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten())
}

pub(crate) fn set_cursor(
    conn: &Connection,
    dataset: &str,
    stream: &str,
    cursor: &str,
) -> Result<()> {
    let schema = schema(conn, dataset)?;
    conn.execute(
        &format!("UPDATE {schema}._archway_rest_state SET cursor_value = ? WHERE stream_name = ?"),
        params![cursor, stream],
    )?;
    Ok(())
}

fn table_exists(conn: &Connection, dataset: &str, table: &str) -> Result<bool> {
    let n: i64 = conn.query_row(
        "SELECT count(*) FROM duckdb_tables() WHERE database_name = current_database() \
         AND schema_name = ? AND table_name = ?",
        params![dataset, table],
        |r| r.get(0),
    )?;
    Ok(n > 0)
}

/// A child stream's durable worklist: keys already completed and keys still pending,
/// both in the order they were first queued. Empty when no worklist exists.
pub(crate) fn worklist(
    conn: &Connection,
    dataset: &str,
    stream: &str,
) -> Result<(HashSet<Value>, Vec<Value>)> {
    let mut completed = HashSet::new();
    let mut pending = Vec::new();
    if !table_exists(conn, dataset, PENDING_PARENTS)? {
        return Ok((completed, pending));
    }
    let schema = schema(conn, dataset)?;
    let mut stmt = conn.prepare(&format!(
        "SELECT parent_key, completed FROM {schema}.{PENDING_PARENTS} \
         WHERE stream_name = ? ORDER BY seq"
    ))?;
    let rows = stmt.query_map([stream], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
    })?;
    for row in rows {
        let (key, done) = row?;
        let key: Value = serde_json::from_str(&key)
            .map_err(|_| RestError::Response("invalid pending parent key"))?;
        if done {
            completed.insert(key);
        } else {
            pending.push(key);
        }
    }
    Ok((completed, pending))
}

fn queue_parents(conn: &Connection, dataset: &str, stream: &str, keys: &[Value]) -> Result<()> {
    let schema = schema(conn, dataset)?;
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {schema}.{PENDING_PARENTS} (
           stream_name VARCHAR, parent_key VARCHAR, completed BOOLEAN NOT NULL, seq BIGINT,
           PRIMARY KEY (stream_name, parent_key)
         )"
    ))?;
    let next: i64 = conn.query_row(
        &format!("SELECT coalesce(max(seq), 0) FROM {schema}.{PENDING_PARENTS}"),
        [],
        |r| r.get(0),
    )?;
    let mut insert = conn.prepare(&format!(
        "INSERT INTO {schema}.{PENDING_PARENTS} VALUES (?, ?, false, ?) \
         ON CONFLICT (stream_name, parent_key) DO NOTHING"
    ))?;
    for (i, key) in keys.iter().enumerate() {
        insert.execute(params![stream, key.to_string(), next + 1 + i as i64])?;
    }
    Ok(())
}

fn complete_parents(conn: &Connection, dataset: &str, stream: &str, keys: &[Value]) -> Result<()> {
    let schema = schema(conn, dataset)?;
    let mut update = conn.prepare(&format!(
        "UPDATE {schema}.{PENDING_PARENTS} SET completed = true \
         WHERE stream_name = ? AND parent_key = ?"
    ))?;
    for key in keys {
        update.execute(params![stream, key.to_string()])?;
    }
    Ok(())
}

/// Delete worklists of streams outside `keep` (and of `drained`), dropping the table once
/// empty so a complete generation never carries worklist bookkeeping.
pub(crate) fn prune_worklists(conn: &Connection, dataset: &str, keep: &[&str]) -> Result<()> {
    if !table_exists(conn, dataset, PENDING_PARENTS)? {
        return Ok(());
    }
    let schema = schema(conn, dataset)?;
    let names: Vec<String> = conn
        .prepare(&format!(
            "SELECT DISTINCT stream_name FROM {schema}.{PENDING_PARENTS}"
        ))?
        .query_map([], |r| r.get(0))?
        .collect::<duckdb::Result<_>>()?;
    for name in names.iter().filter(|n| !keep.contains(&n.as_str())) {
        conn.execute(
            &format!("DELETE FROM {schema}.{PENDING_PARENTS} WHERE stream_name = ?"),
            [name],
        )?;
    }
    drop_empty_worklist(conn, &schema)
}

fn drop_empty_worklist(conn: &Connection, schema: &str) -> Result<()> {
    let left: i64 = conn.query_row(
        &format!("SELECT count(*) FROM {schema}.{PENDING_PARENTS}"),
        [],
        |r| r.get(0),
    )?;
    if left == 0 {
        conn.execute_batch(&format!("DROP TABLE {schema}.{PENDING_PARENTS}"))?;
    }
    Ok(())
}

/// Unfinished worklist parents in a database, across every child stream. Opens the
/// database read-write only when it holds a worklist table; a missing file holds none.
pub(crate) fn pending_parent_count(path: &Path, dataset: &str) -> Result<u64> {
    if !path.is_file() {
        return Ok(0);
    }
    let conn = open(path, dataset)?;
    let count = if table_exists(&conn, dataset, PENDING_PARENTS)? {
        let schema = schema(&conn, dataset)?;
        conn.query_row(
            &format!("SELECT count(*) FROM {schema}.{PENDING_PARENTS} WHERE NOT completed"),
            [],
            |r| r.get::<_, i64>(0),
        )? as u64
    } else {
        0
    };
    conn.execute_batch("CHECKPOINT;")?;
    conn.close().map_err(|_| RestError::Database)?;
    Ok(count)
}

/// Whether any worklist row (completed or pending) exists. Opens the database only when
/// the file exists, and checkpoints it.
pub(crate) fn has_worklist_rows(path: &Path, dataset: &str) -> Result<bool> {
    if !path.is_file() {
        return Ok(false);
    }
    let conn = open(path, dataset)?;
    let rows = if table_exists(&conn, dataset, PENDING_PARENTS)? {
        let schema = schema(&conn, dataset)?;
        conn.query_row(
            &format!("SELECT count(*) FROM {schema}.{PENDING_PARENTS}"),
            [],
            |r| r.get::<_, i64>(0),
        )?
    } else {
        0
    };
    conn.execute_batch("CHECKPOINT;")?;
    conn.close().map_err(|_| RestError::Database)?;
    Ok(rows > 0)
}

/// Read-only connection (no writes, no checkpoint): a production database is inspected
/// without changing a byte of it.
pub(crate) fn open_read_only(path: &Path) -> Result<Connection> {
    let config = Config::default()
        .access_mode(duckdb::AccessMode::ReadOnly)?
        .threads(1)?
        .enable_external_access(false)?
        .with("allow_persistent_secrets", "false")?
        .with("autoinstall_known_extensions", "false")?
        .with("autoload_known_extensions", "false")?;
    Ok(Connection::open_with_flags(path, config)?)
}

/// A value of the `_archway_rest_state` row `name`, read-only; `None` when the database,
/// the table or the row is missing.
pub(crate) fn state_value(path: &Path, dataset: &str, name: &str) -> Result<Option<String>> {
    if !path.is_file() {
        return Ok(None);
    }
    let conn = open_read_only(path)?;
    if !table_exists(&conn, dataset, "_archway_rest_state")? {
        return Ok(None);
    }
    Ok(conn
        .query_row(
            &format!(
                "SELECT cursor_value FROM {}._archway_rest_state WHERE stream_name = ?",
                schema(&conn, dataset)?
            ),
            [name],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten())
}

/// Upsert `_archway_rest_state` rows `(name, value)`, then checkpoint and close.
pub(crate) fn set_state_values(path: &Path, dataset: &str, rows: &[(&str, &str)]) -> Result<()> {
    let mut conn = open(path, dataset)?;
    let tx = conn.transaction()?;
    let state = format!("{}._archway_rest_state", schema(&tx, dataset)?);
    for (name, value) in rows {
        tx.execute(
            &format!(
                "INSERT INTO {state} VALUES (?, ?, ?, NULL) ON CONFLICT (stream_name) \
                 DO UPDATE SET cursor_value = excluded.cursor_value, \
                 updated_at_utc = excluded.updated_at_utc"
            ),
            params![name, value, Utc::now().to_rfc3339()],
        )?;
    }
    tx.commit()?;
    conn.execute_batch("CHECKPOINT;")?;
    conn.close().map_err(|_| RestError::Database)
}

/// Merge every committed WAL frame of an existing database into its main file
/// (`FORCE CHECKPOINT`) and close it, without creating any schema or table.
pub(crate) fn force_checkpoint(path: &Path) -> Result<()> {
    let config = Config::default()
        .threads(1)?
        .enable_external_access(false)?
        .with("allow_persistent_secrets", "false")?
        .with("autoinstall_known_extensions", "false")?
        .with("autoload_known_extensions", "false")?;
    let conn = Connection::open_with_flags(path, config)?;
    conn.execute_batch("FORCE CHECKPOINT;")?;
    conn.close().map_err(|_| RestError::Database)
}

/// Create an empty REST database at `fresh` that carries over only the erasure registry
/// of `source` (salted digests, the salt, and legacy receipts with their resolution):
/// no business row, cursor or worklist. `source` is opened read-only.
pub(crate) fn seed_fresh(source: &Path, fresh: &Path, dataset: &str) -> Result<()> {
    let conn = open(fresh, dataset)?;
    if source.is_file() {
        let src = open_read_only(source)?;
        let from = schema(&src, dataset)?;
        let to = schema(&conn, dataset)?;
        for table in [
            ERASURE_META,
            REDACTED_CUSTOMERS,
            REDACTED_ORDERS,
            LEGACY_ERASURE_LOG,
            LEGACY_ERASURE_RESOLVED,
        ] {
            if !table_exists(&src, dataset, table)? {
                continue;
            }
            let columns: Vec<(String, String)> = src
                .prepare(
                    "SELECT column_name, data_type FROM duckdb_columns() \
                     WHERE database_name = current_database() AND schema_name = ? \
                     AND table_name = ? ORDER BY column_index",
                )?
                .query_map(params![dataset, table], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<duckdb::Result<_>>()?;
            let ddl: String = src.query_row(
                "SELECT sql FROM duckdb_tables() WHERE database_name = current_database() \
                 AND schema_name = ? AND table_name = ?",
                params![dataset, table],
                |r| r.get(0),
            )?;
            // Recreate the table with its constraints (primary keys), in `fresh`'s schema.
            let body = ddl
                .find('(')
                .map(|i| &ddl[i..])
                .ok_or(RestError::Response("invalid erasure table definition"))?;
            conn.execute_batch(&format!("CREATE TABLE {to}.{} {body}", quote(table)))?;
            let select = columns
                .iter()
                .map(|(c, _)| format!("CAST({} AS VARCHAR)", quote(c)))
                .collect::<Vec<_>>()
                .join(", ");
            let values = columns
                .iter()
                .map(|(_, ty)| format!("CAST(? AS {ty})"))
                .collect::<Vec<_>>()
                .join(", ");
            let mut read = src.prepare(&format!("SELECT {select} FROM {from}.{}", quote(table)))?;
            let rows = read
                .query_map([], |r| {
                    (0..columns.len())
                        .map(|i| r.get::<_, Option<String>>(i))
                        .collect::<duckdb::Result<Vec<_>>>()
                })?
                .collect::<duckdb::Result<Vec<_>>>()?;
            let mut insert = conn.prepare(&format!(
                "INSERT INTO {to}.{} VALUES ({values})",
                quote(table)
            ))?;
            for row in rows {
                insert.execute(duckdb::params_from_iter(row))?;
            }
        }
    }
    conn.execute_batch("CHECKPOINT;")?;
    conn.close().map_err(|_| RestError::Database)
}

/// The erasure registry of one dataset: a salt and the salted digests of erased IDs.
pub(crate) struct Erasure {
    salt: String,
    customers: HashSet<String>,
    orders: HashSet<String>,
    /// Keyed receipts of customers erased before the salted registry existed
    /// (`_archway_erasure_log`), consulted only when the webhook signing key is known.
    legacy: Option<(LegacyErasureKey, HashSet<String>)>,
    /// Customers matched by a legacy receipt, as `(salted digest, receipt)`: the digest
    /// joins the salted registry and the receipt is marked resolved at the next commit, so
    /// later loads no longer need the key.
    migrated: Vec<(String, String)>,
}

/// Table of keyed (HMAC-SHA256) customer erasure receipts written by `customers/redact`
/// before v0.4.1.
pub const LEGACY_ERASURE_LOG: &str = "_archway_erasure_log";

/// Receipts of [`LEGACY_ERASURE_LOG`] whose customer is already in the salted registry
/// (migrated by a load, or recorded there by the webhook that wrote the receipt).
pub const LEGACY_ERASURE_RESOLVED: &str = "_archway_erasure_log_resolved";

/// [`ERASURE_META`] key of the legacy key verifier: an HMAC of a fixed label under the
/// webhook secret, never of any customer ID.
pub const LEGACY_KEY_CHECK: &str = "legacy_key_check";

/// Refusal while unresolved legacy receipts exist and the key is missing, has no
/// independently established verifier, or fails it.
pub const LEGACY_ERASURE_KEY_REQUIRED: &str = "unmigrated legacy customer erasure receipts \
    require the original SHOPIFY_WEBHOOK_SECRET to prevent GDPR replay, verified by a \
    recorded key check (a verified key migration must establish it first)";

/// The Shopify webhook signing secret, held as its HMAC-SHA256 key block so it stays
/// `Copy` inside [`crate::ExecutionOptions`]. Legacy erasure receipts are
/// `hex(HMAC-SHA256(secret, customer_id))`; this key recomputes them without keeping the
/// secret's bytes anywhere else. `Debug` never prints the key.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct LegacyErasureKey([u8; 64]);

impl std::fmt::Debug for LegacyErasureKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LegacyErasureKey(..)")
    }
}

impl LegacyErasureKey {
    /// `None` for an empty secret, which the webhook also refuses.
    pub fn new(secret: &[u8]) -> Option<Self> {
        if secret.is_empty() {
            return None;
        }
        let mut block = [0u8; 64];
        if secret.len() > block.len() {
            block[..32].copy_from_slice(&sha256_raw(secret));
        } else {
            block[..secret.len()].copy_from_slice(secret);
        }
        Some(Self(block))
    }

    /// The non-PII verifier recorded under [`LEGACY_KEY_CHECK`]: the key's HMAC of a
    /// fixed label, so a later load can tell the original secret from another one.
    pub fn key_check(&self) -> String {
        self.receipt("archway:legacy-erasure-key-check/1")
    }

    /// The legacy receipt of `customer` (canonical decimal text): hex HMAC-SHA256.
    pub fn receipt(&self, customer: &str) -> String {
        let pad = |byte: u8| self.0.map(|b| b ^ byte);
        let mut inner = pad(0x36).to_vec();
        inner.extend_from_slice(customer.as_bytes());
        let mut outer = pad(0x5c).to_vec();
        outer.extend_from_slice(&sha256_raw(&inner));
        sha256_hex(&outer)
    }
}

fn sha256_raw(data: &[u8]) -> [u8; 32] {
    let hex = sha256_hex(data);
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap_or_default();
    }
    out
}

/// Canonical text of a customer or order ID: a JSON integer or string, with Shopify
/// GraphQL GIDs (`gid://shopify/Order/21`) reduced to their numeric tail.
pub fn erasure_id(value: &Value) -> Option<String> {
    let text = match value {
        Value::Number(n) => n.to_string(),
        Value::String(s) => {
            let tail = s.rsplit('/').next().unwrap_or(s);
            tail.split('?').next().unwrap_or(tail).trim().to_owned()
        }
        _ => return None,
    };
    (!text.is_empty()).then_some(text)
}

/// The salted SHA-256 digest recorded for an erased ID. `kind` is `customer` or `order`.
/// DuckDB computes the same value as `sha256('<salt>:<kind>:' || id)`.
pub fn erasure_digest(salt: &str, kind: &str, id: &str) -> String {
    sha256_hex(format!("{salt}:{kind}:{id}").as_bytes())
}

/// Create the erasure registry in `dataset` (inside an open transaction) and return its
/// salt: 32 random bytes from the OS, hex-encoded, generated once per database. The
/// registry stores only salted digests, never raw customer or order IDs.
pub fn ensure_erasure_registry(conn: &Connection, dataset: &str) -> Result<String> {
    let schema = schema(conn, dataset)?;
    conn.execute_batch(&format!(
        "CREATE SCHEMA IF NOT EXISTS {schema};
         CREATE TABLE IF NOT EXISTS {schema}.{ERASURE_META} (
           key VARCHAR PRIMARY KEY, value VARCHAR NOT NULL);
         CREATE TABLE IF NOT EXISTS {schema}.{REDACTED_CUSTOMERS} (
           customer_id_hmac VARCHAR PRIMARY KEY, redacted_at_utc VARCHAR)"
    ))?;
    let salt: Option<String> = conn
        .query_row(
            &format!("SELECT value FROM {schema}.{ERASURE_META} WHERE key = 'salt'"),
            [],
            |r| r.get(0),
        )
        .optional()?;
    let salt = match salt {
        Some(salt) => salt,
        None => {
            let mut bytes = [0u8; 32];
            std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
            let salt: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            conn.execute(
                &format!("INSERT INTO {schema}.{ERASURE_META} VALUES ('salt', ?)"),
                [&salt],
            )?;
            salt
        }
    };
    let legacy = conn
        .prepare(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ?",
        )?
        .query_map(params![dataset, REDACTED_ORDERS], |r| r.get::<_, String>(0))?
        .collect::<duckdb::Result<HashSet<_>>>()?;
    if legacy.contains("order_id") {
        // Webhook registries before v0.4.1 kept raw order IDs: keep only their digests.
        conn.execute_batch(&format!(
            "CREATE TEMP TABLE _archway_legacy_redacted AS
               SELECT DISTINCT sha256('{salt}:order:' || CAST(order_id AS VARCHAR)) AS h
               FROM {schema}.{REDACTED_ORDERS} WHERE order_id IS NOT NULL;
             DROP TABLE {schema}.{REDACTED_ORDERS};"
        ))?;
    }
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {schema}.{REDACTED_ORDERS} (
           order_id_hmac VARCHAR PRIMARY KEY, redacted_at_utc VARCHAR)"
    ))?;
    if legacy.contains("order_id") {
        conn.execute(
            &format!(
                "INSERT INTO {schema}.{REDACTED_ORDERS} SELECT h, ? FROM _archway_legacy_redacted
                 ON CONFLICT DO NOTHING"
            ),
            [Utc::now().to_rfc3339()],
        )?;
        conn.execute_batch("DROP TABLE _archway_legacy_redacted")?;
    }
    Ok(salt)
}

/// Record erased customer and order IDs (raw IDs in, salted digests stored).
pub fn record_erasure(
    conn: &Connection,
    dataset: &str,
    customers: &[String],
    orders: &[String],
) -> Result<()> {
    let salt = ensure_erasure_registry(conn, dataset)?;
    let schema = schema(conn, dataset)?;
    let now = Utc::now().to_rfc3339();
    for (table, kind, ids) in [
        (REDACTED_CUSTOMERS, "customer", customers),
        (REDACTED_ORDERS, "order", orders),
    ] {
        let mut insert = conn.prepare(&format!(
            "INSERT INTO {schema}.{table} VALUES (?, ?) ON CONFLICT DO NOTHING"
        ))?;
        for id in ids {
            insert.execute(params![erasure_digest(&salt, kind, id), now])?;
        }
    }
    Ok(())
}

/// Mark legacy receipts resolved: their customers are in the salted registry.
pub fn resolve_legacy_receipts(
    conn: &Connection,
    dataset: &str,
    receipts: &[String],
) -> Result<()> {
    let schema = schema(conn, dataset)?;
    conn.execute_batch(&format!(
        "CREATE SCHEMA IF NOT EXISTS {schema};
         CREATE TABLE IF NOT EXISTS {schema}.{LEGACY_ERASURE_RESOLVED} (
           customer_id_hash VARCHAR PRIMARY KEY)"
    ))?;
    let mut insert = conn.prepare(&format!(
        "INSERT INTO {schema}.{LEGACY_ERASURE_RESOLVED} VALUES (?) ON CONFLICT DO NOTHING"
    ))?;
    for receipt in receipts {
        insert.execute([receipt])?;
    }
    Ok(())
}

/// Explicit, verified migration of the webhook secret that keys legacy receipts: record
/// its verifier only when `key` provably is that secret, because it reproduces the legacy
/// receipt of `erased_customer` (a customer the operator knows the legacy webhook erased;
/// canonical decimal ID). A recorded verifier is never replaced. Returns whether `key` is
/// (now) the recorded secret; nothing is written otherwise. Loads never record a verifier
/// themselves, so a first secret is never trusted merely because it was supplied.
pub fn record_legacy_key_check(
    conn: &Connection,
    dataset: &str,
    key: &LegacyErasureKey,
    erased_customer: &str,
) -> Result<bool> {
    if let Some(check) = legacy_key_check(conn, dataset)? {
        return Ok(check == key.key_check());
    }
    let receipt = key.receipt(erased_customer.trim());
    if !table_exists(conn, dataset, LEGACY_ERASURE_LOG)? {
        return Ok(false);
    }
    let schema = schema(conn, dataset)?;
    let proven: i64 = conn.query_row(
        &format!("SELECT count(*) FROM {schema}.{LEGACY_ERASURE_LOG} WHERE customer_id_hash = ?"),
        [&receipt],
        |r| r.get(0),
    )?;
    if proven == 0 {
        return Ok(false);
    }
    ensure_erasure_registry(conn, dataset)?;
    conn.execute(
        &format!("INSERT INTO {schema}.{ERASURE_META} VALUES (?, ?)"),
        params![LEGACY_KEY_CHECK, key.key_check()],
    )?;
    Ok(true)
}

/// The recorded legacy key verifier, if any. Read-only: creates nothing.
fn legacy_key_check(conn: &Connection, dataset: &str) -> Result<Option<String>> {
    if !table_exists(conn, dataset, ERASURE_META)? {
        return Ok(None);
    }
    let schema = schema(conn, dataset)?;
    Ok(conn
        .query_row(
            &format!("SELECT value FROM {schema}.{ERASURE_META} WHERE key = ?"),
            [LEGACY_KEY_CHECK],
            |r| r.get(0),
        )
        .optional()?)
}

/// Legacy receipts not yet resolved into the salted registry.
fn unresolved_legacy_receipts(conn: &Connection, dataset: &str) -> Result<HashSet<String>> {
    if !table_exists(conn, dataset, LEGACY_ERASURE_LOG)? {
        return Ok(HashSet::new());
    }
    let schema = schema(conn, dataset)?;
    let resolved = if table_exists(conn, dataset, LEGACY_ERASURE_RESOLVED)? {
        format!(
            " WHERE customer_id_hash NOT IN \
             (SELECT customer_id_hash FROM {schema}.{LEGACY_ERASURE_RESOLVED})"
        )
    } else {
        String::new()
    };
    Ok(conn
        .prepare(&format!(
            "SELECT customer_id_hash FROM {schema}.{LEGACY_ERASURE_LOG}{resolved}"
        ))?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<duckdb::Result<_>>()?)
}

/// Load the registry when either erasure table exists or unresolved legacy receipts do;
/// `None` otherwise. Unresolved legacy receipts can only be matched with the original
/// webhook secret, and only a verifier established independently of the load (by
/// [`record_legacy_key_check`]'s verified migration) can tell that secret from another.
/// So while unresolved receipts exist, the load is refused without a key, without a
/// recorded verifier, or with a key that fails it, instead of trusting a first secret and
/// reinserting an erased customer. A refusal writes nothing.
pub(crate) fn erasure(
    conn: &Connection,
    dataset: &str,
    legacy_key: Option<LegacyErasureKey>,
) -> Result<Option<Erasure>> {
    let customers = table_exists(conn, dataset, REDACTED_CUSTOMERS)?;
    let orders = table_exists(conn, dataset, REDACTED_ORDERS)?;
    let unresolved = unresolved_legacy_receipts(conn, dataset)?;
    let legacy = if unresolved.is_empty() {
        None
    } else {
        let key = legacy_key.ok_or(RestError::Invalid(LEGACY_ERASURE_KEY_REQUIRED))?;
        if legacy_key_check(conn, dataset)?.is_none_or(|check| check != key.key_check()) {
            return Err(RestError::Invalid(LEGACY_ERASURE_KEY_REQUIRED));
        }
        Some((key, unresolved))
    };
    if !customers && !orders && legacy.is_none() {
        return Ok(None);
    }
    let salt = ensure_erasure_registry(conn, dataset)?;
    let schema = schema(conn, dataset)?;
    let read = |table: &str, column: &str| -> Result<HashSet<String>> {
        Ok(conn
            .prepare(&format!("SELECT {column} FROM {schema}.{table}"))?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<duckdb::Result<_>>()?)
    };
    Ok(Some(Erasure {
        customers: read(REDACTED_CUSTOMERS, "customer_id_hmac")?,
        orders: read(REDACTED_ORDERS, "order_id_hmac")?,
        legacy,
        migrated: Vec::new(),
        salt,
    }))
}

enum Erase {
    Keep,
    Drop,
    /// Scrub PII; `Some(order)` also registers a newly linked order digest.
    Scrub(Option<String>),
}

/// Where each stream's records carry a customer or order ID, before column mapping: REST
/// fields (`id`, `customer_id`, `customer.id`) and Shopify GraphQL fields
/// (`legacyResourceId`, `customer.legacyResourceId`, GIDs such as
/// `gid://shopify/Customer/201`). Any raw path a stream maps onto the canonical column
/// (`id`, `customer_id`, `order_id`) counts as well.
const RECORD_IDS: &[&str] = &["id", "legacyResourceId"];
const CUSTOMER_IDS: &[&str] = &[
    "customer_id",
    "customer.id",
    "customer.legacyResourceId",
    "customerId",
];
const ORDER_IDS: &[&str] = &["order_id", "order.id", "order.legacyResourceId", "orderId"];

fn candidates<'r>(
    stream: &RestStreamSpec,
    record: &'r Value,
    raw: &[&str],
    canonical: &str,
) -> Vec<&'r Value> {
    let mapped = stream
        .column_map
        .iter()
        .filter(|(_, target)| target.eq_ignore_ascii_case(canonical))
        .map(|(source, _)| source.as_str());
    raw.iter()
        .copied()
        .chain(mapped)
        .filter_map(|path| field(record, path, true))
        .filter(|v| !v.is_null())
        .collect()
}

impl Erasure {
    /// Whether any candidate ID is an erased customer. A customer known only by a legacy
    /// receipt is migrated into the salted registry.
    fn customer(&mut self, ids: &[&Value]) -> bool {
        for id in ids.iter().filter_map(|v| erasure_id(v)) {
            let digest = erasure_digest(&self.salt, "customer", &id);
            if self.customers.contains(&digest) {
                return true;
            }
            if let Some((key, receipts)) = &self.legacy {
                let receipt = key.receipt(&id);
                if receipts.contains(&receipt) {
                    self.customers.insert(digest.clone());
                    self.migrated.push((digest, receipt));
                    return true;
                }
            }
        }
        false
    }

    /// The digest of the first order ID, and whether any candidate is a redacted order.
    fn order(&self, ids: &[&Value]) -> (Option<String>, bool) {
        let digests: Vec<String> = ids
            .iter()
            .filter_map(|v| erasure_id(v))
            .map(|id| erasure_digest(&self.salt, "order", &id))
            .collect();
        let known = digests.iter().any(|d| self.orders.contains(d));
        (digests.into_iter().next(), known)
    }

    fn classify(&mut self, stream: &RestStreamSpec, record: &Value) -> Erase {
        let customer = |erasure: &mut Self, raw: &[&str], canonical: &str| {
            erasure.customer(&candidates(stream, record, raw, canonical))
        };
        match stream.name.as_str() {
            "customers" => {
                if customer(self, RECORD_IDS, "id") {
                    Erase::Drop
                } else {
                    Erase::Keep
                }
            }
            "orders" => {
                let (order, known) = self.order(&candidates(stream, record, RECORD_IDS, "id"));
                if known {
                    Erase::Scrub(None)
                } else if customer(self, CUSTOMER_IDS, "customer_id") {
                    Erase::Scrub(order)
                } else {
                    Erase::Keep
                }
            }
            "refunds" | "order_refunds" | "fulfillments" | "order_fulfillments" => {
                let (_, known) = self.order(&candidates(stream, record, ORDER_IDS, "order_id"));
                if known {
                    Erase::Scrub(None)
                } else {
                    Erase::Keep
                }
            }
            "abandoned_checkouts" | "checkouts" => {
                if customer(self, CUSTOMER_IDS, "customer_id") {
                    Erase::Scrub(None)
                } else {
                    Erase::Keep
                }
            }
            _ => Erase::Keep,
        }
    }
}

/// Null every PII field of an erased record, at any depth. Inside a fulfillment (a
/// `fulfillments` stream record, or an element of a nested `fulfillments` array) the
/// shipment's tracking, destination and name go too.
fn scrub_erased(value: &mut Value, fulfillment: bool) {
    match value {
        Value::Object(fields) => {
            for (key, field) in fields.iter_mut() {
                let key = key.to_ascii_lowercase();
                let key = key.as_str();
                if ERASED_FIELDS.contains(&key)
                    || FULFILLMENT_PII.contains(&key)
                    || (fulfillment && FULFILLMENT_ONLY_FIELDS.contains(&key))
                {
                    *field = Value::Null;
                } else {
                    scrub_erased(field, fulfillment || key == "fulfillments");
                }
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| scrub_erased(item, fulfillment)),
        _ => {}
    }
}

impl ColumnType {
    pub fn duckdb_ddl(self) -> &'static str {
        match self {
            Self::Varchar => "VARCHAR",
            Self::Bigint => "BIGINT",
            Self::Double => "DOUBLE",
            Self::Decimal => "DECIMAL(18,4)",
            Self::Boolean => "BOOLEAN",
            Self::Date => "DATE",
            Self::Timestamptz => "TIMESTAMPTZ",
            Self::Json => "JSON",
        }
    }

    pub fn matches_existing(self, data_type: &str) -> bool {
        let data_type = data_type.trim();
        data_type.eq_ignore_ascii_case(self.duckdb_ddl())
            || (self == Self::Timestamptz
                && data_type.eq_ignore_ascii_case("TIMESTAMP WITH TIME ZONE"))
    }

    fn encode(self, value: &Value) -> Result<Option<String>> {
        if value.is_null()
            || (self != Self::Varchar && value.as_str().is_some_and(|s| s.trim().is_empty()))
        {
            return Ok(None);
        }
        let invalid = || RestError::Response("invalid declared column value");
        let text = match self {
            Self::Json => value.to_string(),
            Self::Timestamptz => return utc_timestamp(value),
            Self::Varchar => scalar(value).ok_or_else(invalid)?,
            Self::Bigint => value
                .as_i64()
                .or_else(|| value.as_str()?.trim().parse::<i64>().ok())
                .ok_or_else(invalid)?
                .to_string(),
            Self::Double => value
                .as_f64()
                .or_else(|| value.as_str()?.trim().parse::<f64>().ok())
                .filter(|n| n.is_finite())
                .ok_or_else(invalid)?
                .to_string(),
            Self::Decimal if value.is_number() => value.to_string(),
            Self::Decimal => {
                let text = value.as_str().ok_or_else(invalid)?.trim();
                let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
                let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
                if let Some((whole, fraction)) = unsigned.split_once('.') {
                    if !digits(whole) || !digits(fraction) {
                        return Err(invalid());
                    }
                } else if !digits(unsigned) {
                    return Err(invalid());
                }
                text.to_owned()
            }
            Self::Boolean => match value {
                Value::Bool(flag) => flag.to_string(),
                Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" => "true".into(),
                    "false" | "0" => "false".into(),
                    _ => return Err(invalid()),
                },
                _ => return Err(invalid()),
            },
            Self::Date => {
                let raw = scalar(value).ok_or_else(invalid)?;
                let text = raw.trim();
                let date = match text.len() {
                    8 => NaiveDate::parse_from_str(text, "%Y%m%d"),
                    10 => NaiveDate::parse_from_str(text, "%Y-%m-%d"),
                    19 if text.as_bytes()[10] == b' ' => {
                        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").map(|dt| dt.date())
                    }
                    _ => parse_iso_timestamp(text).map(|dt| dt.date_naive()),
                }
                .map_err(|_| invalid())?;
                date.to_string()
            }
        };
        Ok(Some(text))
    }
}

struct Column {
    declared_type: Option<ColumnType>,
    name: String,
    existing_type: Option<String>,
    batch_type: Option<&'static str>,
}

type Columns = BTreeMap<String, Column>;

struct Table<'a> {
    name: &'a str,
    keys: &'a [String],
    aliases: &'a BTreeMap<String, String>,
    targets: BTreeSet<String>,
    projected: bool,
    injected: Option<&'a str>,
    columns: Columns,
}

impl<'a> Table<'a> {
    fn new(
        conn: &Connection,
        dataset: &str,
        stream: &'a RestStreamSpec,
        child: Option<&'a ChildTableSpec>,
    ) -> Result<Self> {
        let (name, keys, aliases, types, injected) = match child {
            Some(c) => (
                &c.name,
                &c.primary_key,
                &c.column_map,
                &c.column_types,
                Some(c.parent_fk_column.as_str()),
            ),
            None => (
                &stream.name,
                &stream.primary_key,
                &stream.column_map,
                &stream.column_types,
                stream
                    .parent_stream
                    .as_ref()
                    .and_then(|p| p.inject_field.as_deref()),
            ),
        };
        let mut columns = table_columns(conn, dataset, name)?;
        for name in aliases.values().map(String::as_str).chain(injected) {
            columns
                .entry(name.to_ascii_lowercase())
                .or_insert_with(|| Column::new(name));
        }
        for (name, ty) in types {
            let column = columns
                .entry(name.to_ascii_lowercase())
                .or_insert_with(|| Column::new(name));
            column.declared_type = Some(*ty);
        }
        if columns.len() > MAX_PROMOTED_COLUMNS
            && (!types.is_empty() || !aliases.is_empty() || injected.is_some())
        {
            return Err(RestError::Invalid("promoted column limit"));
        }
        Ok(Self {
            name,
            keys,
            aliases,
            projected: stream.projection.is_some(),
            injected,
            targets: aliases
                .values()
                .map(|target| target.to_ascii_lowercase())
                .collect(),
            columns,
        })
    }

    fn key_parts<'r>(&self, record: &'r Value, v2: bool) -> Result<Vec<&'r Value>> {
        self.keys
            .iter()
            .map(|path| {
                if self.projected {
                    let source = self
                        .aliases
                        .iter()
                        .find(|(_, target)| *target == path)
                        .map_or(path.as_str(), |(key, _)| key.as_str());
                    return field(record, source, v2)
                        .filter(|v| scalar(v).is_some())
                        .ok_or(RestError::Response("missing projected primary key"));
                }
                field(record, path, v2)
                    .filter(|v| !v.is_object() && !v.is_array())
                    .or_else(|| {
                        let (source, _) =
                            self.aliases.iter().find(|(_, target)| *target == path)?;
                        field(record, source, v2)
                    })
                    .filter(|v| v.is_boolean() || v.is_number() || v.is_string())
                    .ok_or(RestError::Response("missing or non-scalar primary key"))
            })
            .collect()
    }

    fn promoted(&mut self, record: &Value, v2: bool) -> Result<BTreeMap<String, String>> {
        let fields = record
            .as_object()
            .ok_or(RestError::Response("record must be an object"))?;
        let mut values = BTreeMap::new();
        for (source, target) in self.aliases {
            if let Some(value) = field(record, source, v2).filter(|v| !v.is_null()) {
                promote(
                    target,
                    value,
                    &mut self.columns,
                    &mut values,
                    true,
                    self.projected,
                )?;
            }
        }
        for (name, value) in fields {
            if self.projected && self.injected != Some(name.as_str()) {
                continue;
            }
            if identifier(name).is_err() || self.aliases.contains_key(name) {
                continue;
            }
            let key = name.to_ascii_lowercase();
            if self.targets.contains(&key)
                && ((!value.is_object() && !value.is_array())
                    || self
                        .columns
                        .get(&key)
                        .is_some_and(|c| c.declared_type == Some(ColumnType::Json)))
            {
                return Err(RestError::Response("mapped column collision"));
            }
            promote(
                name,
                value,
                &mut self.columns,
                &mut values,
                false,
                self.projected,
            )?;
        }
        Ok(values)
    }
}

impl Column {
    fn new(name: &str) -> Self {
        Self {
            declared_type: None,
            name: name.to_owned(),
            existing_type: None,
            batch_type: None,
        }
    }
}

fn promote(
    name: &str,
    value: &Value,
    columns: &mut Columns,
    values: &mut BTreeMap<String, String>,
    mapped: bool,
    projected: bool,
) -> Result<()> {
    let key = name.to_ascii_lowercase();
    if let Some(ty) = columns.get(&key).and_then(|c| c.declared_type) {
        if let Some(text) = ty.encode(value)? {
            values.entry(key).or_insert(text);
        }
        return Ok(());
    }
    if mapped && (value.is_array() || value.is_object()) {
        return Err(RestError::Response("non-scalar mapped field"));
    }
    let timestamp;
    let value = if mapped && projected && name.ends_with("_at") {
        let Some(text) = utc_timestamp(value)? else {
            return Ok(());
        };
        timestamp = Value::String(text);
        &timestamp
    } else {
        value
    };
    let sql_type = match value {
        Value::Bool(_) => "BOOLEAN",
        Value::Number(n) if n.is_i64() => "BIGINT",
        Value::Number(n) if n.is_f64() => "DOUBLE",
        Value::Number(_) | Value::String(_) => "VARCHAR",
        _ => return Ok(()),
    };
    if columns.len() >= MAX_PROMOTED_COLUMNS && !columns.contains_key(&key) {
        return Ok(());
    }
    let column = columns
        .entry(key.clone())
        .or_insert_with(|| Column::new(name));
    let batch_type = column.batch_type.get_or_insert(sql_type);
    if *batch_type != sql_type {
        *batch_type = "VARCHAR";
    }
    values
        .entry(key)
        .or_insert_with(|| scalar(value).unwrap_or_default());
    Ok(())
}

fn utc_timestamp(value: &Value) -> Result<Option<String>> {
    use chrono::SecondsFormat;
    let invalid = || RestError::Response("invalid projected timestamp");
    let text = scalar(value).ok_or_else(invalid)?;
    if text.trim().is_empty() {
        return Ok(None);
    }
    let time = if let Ok(n) = text.parse::<i64>() {
        if text.trim_start_matches('-').len() > 10 {
            DateTime::from_timestamp_millis(n)
        } else {
            DateTime::from_timestamp(n, 0)
        }
        .ok_or_else(invalid)?
    } else {
        parse_iso_timestamp(&text)
            .or_else(|_| DateTime::parse_from_str(&text, "%Y-%m-%dT%H:%M:%S%.f%z"))
            .map_err(|_| invalid())?
            .to_utc()
    };
    Ok(Some(time.to_rfc3339_opts(SecondsFormat::AutoSi, true)))
}

fn encode_key(parts: &[&Value]) -> Result<Option<String>> {
    if parts.is_empty() {
        return Ok(None);
    }
    serde_json::to_string(parts)
        .map(Some)
        .map_err(|_| RestError::Database)
}

/// Per-load state the stage loop hands back to [`load`] at each commit.
#[derive(Default)]
struct Progress {
    /// Worklist parents completed since the last commit.
    done: Vec<Value>,
    drained: bool,
    erasure: Option<Erasure>,
    /// Order digests newly linked to an erased customer, registered at the next commit.
    erased_orders: Vec<String>,
}

fn stage(
    conn: &Connection,
    dataset: &str,
    stream: &RestStreamSpec,
    pages: &mut Receiver<Batch>,
    tables: &mut [Table<'_>],
    progress: &mut Progress,
    v2: bool,
) -> Result<ControlFlow<Option<String>>> {
    conn.execute_batch(
        "CREATE TEMP TABLE _archway_rest_stage (
           table_id BIGINT, seq BIGINT, parent_seq BIGINT, _archway_parent_pk VARCHAR,
           _archway_array_index BIGINT, _archway_pk VARCHAR, _archway_cursor VARCHAR,
           _archway_extracted_at VARCHAR, _archway_raw_json VARCHAR, fields MAP(VARCHAR, VARCHAR),
           _archway_row_hash VARCHAR, changed BOOLEAN
         )",
    )?;
    let mut appender = conn.appender_to_catalog_and_db("_archway_rest_stage", "temp", "main")?;
    let mut seq = 0_i64;
    let mut page_count = 0_u64;
    let ads_customer = stream.ads_report_customer();
    while let Some(batch) = pages.blocking_recv() {
        let records = match batch {
            Batch::Page(records) => {
                page_count += 1;
                records
            }
            // A report or a per-parent child set must retain all pages until its
            // replacement commits.
            Batch::Checkpoint if stream.replace_window.is_some() || stream.replace_by_parent => {
                continue;
            }
            Batch::Pending(keys) => {
                queue_parents(conn, dataset, &stream.name, &keys)?;
                continue;
            }
            Batch::Queue { stream, keys } => {
                queue_parents(conn, dataset, &stream, &keys)?;
                continue;
            }
            Batch::ParentDone(key) => {
                progress.done.push(key);
                if progress.done.len() >= WORKLIST_COMMIT_EVERY {
                    appender.flush()?;
                    return Ok(ControlFlow::Continue(()));
                }
                continue;
            }
            Batch::Drained => {
                progress.drained = true;
                continue;
            }
            Batch::Checkpoint => {
                appender.flush()?;
                return Ok(ControlFlow::Continue(()));
            }
            Batch::Commit(cursor) => {
                // Commit carries no truncation flag. At the page cap a complete
                // report is indistinguishable from a truncated one.
                if stream.replace_window.is_some()
                    && page_count >= u64::from(stream.max_pages)
                    && !matches!(stream.pagination, crate::PaginationSpec::None)
                {
                    return Err(RestError::Response("window reached the page limit"));
                }
                appender.flush()?;
                return Ok(ControlFlow::Break(cursor));
            }
        };
        let extracted = Utc::now().to_rfc3339();
        let history = stream.write_disposition == WriteDisposition::Scd2;
        for mut record in records {
            if let Some(erasure) = &mut progress.erasure {
                match erasure.classify(stream, &record) {
                    Erase::Keep => {}
                    Erase::Drop => continue,
                    Erase::Scrub(order) => {
                        let fulfillment = stream.name.contains("fulfillment");
                        scrub_erased(&mut record, fulfillment);
                        progress.erased_orders.extend(order);
                    }
                }
            }
            if history {
                // JSON columns can contain objects inside arrays, with arbitrary key order.
                record.sort_all_objects();
            }
            // Every row, refreshed or truncated, stores the key the delete will match, so
            // "01" never lands as BIGINT 1 and JSON 1 and "1" share one `_archway_pk`.
            if let Some((fk, ty)) = stream.replaced_parent_key() {
                let fields = record
                    .as_object_mut()
                    .ok_or(RestError::Response("expected record object"))?;
                let key = fields
                    .get(fk)
                    .ok_or(RestError::Response("missing parent key"))?;
                let key = canonical_parent_value(ty, key)?;
                fields.insert(fk.to_owned(), key);
            }
            let parts = tables[0].key_parts(&record, v2)?;
            let parent_pk = encode_key(&parts)?;
            let parent_seq = seq;
            let cursor = if let Some(projection) = &stream.projection {
                let mapped = stream
                    .column_map
                    .iter()
                    .find(|(_, target)| Some(*target) == projection.cursor_field.as_ref());
                match mapped
                    .and_then(|(source, target)| Some((field(&record, source, v2)?, target)))
                {
                    Some((value, target)) => match stream.column_types.get(target) {
                        Some(ty) => ty.encode(value)?,
                        None if target.ends_with("_at") && !value.is_null() => {
                            utc_timestamp(value)?
                        }
                        None => scalar(value),
                    },
                    None => None,
                }
            } else {
                stream
                    .incremental
                    .as_ref()
                    .and_then(|inc| field(&record, &inc.cursor_field, v2))
                    .and_then(scalar)
            };
            let mut append = |table_id: usize,
                              row: &Value,
                              pk: &Option<String>,
                              index: Option<i64>,
                              values: BTreeMap<String, String>|
             -> Result<()> {
                let hash = if history {
                    Some(row_hash(&values)?)
                } else {
                    None
                };
                let fields = if values.is_empty() {
                    SqlValue::Null
                } else {
                    let entries = values
                        .into_iter()
                        .map(|(key, value)| (SqlValue::Text(key), SqlValue::Text(value)))
                        .collect::<Vec<_>>();
                    SqlValue::Map(entries.into())
                };
                appender.append_row(params![
                    table_id as i64,
                    seq,
                    parent_seq,
                    parent_pk,
                    index,
                    pk,
                    cursor,
                    extracted,
                    row.to_string(),
                    fields,
                    hash,
                    true
                ])?;
                seq += 1;
                Ok(())
            };
            let values = tables[0].promoted(&record, v2)?;
            if let Some(window) = &stream.replace_window
                && std::iter::once(&window.date_column)
                    .chain(&window.partition_columns)
                    .any(|key| !values.contains_key(&key.to_ascii_lowercase()))
            {
                return Err(RestError::Response("missing window date or partition"));
            }
            if let Some(customer) = ads_customer
                && values.get("customer_id").map(String::as_str) != Some(customer)
            {
                return Err(RestError::Response("report customer differs from request"));
            }
            append(0, &record, &parent_pk, None, values)?;
            for (i, child) in stream.child_tables.iter().enumerate() {
                let items = match field(&record, &child.array_path, v2) {
                    None | Some(Value::Null) if stream.projection.is_none() => continue,
                    Some(Value::Array(items)) => items,
                    _ => return Err(RestError::Response("expected child array")),
                };
                if stream.projection.is_some()
                    && let Some((path, _)) = child.array_path.rsplit_once('.')
                    && let Some(envelope) = field(&record, path, v2)
                    && (envelope.get("has_more") == Some(&Value::Bool(true))
                        || envelope.pointer("/pageInfo/hasNextPage") == Some(&Value::Bool(true))
                        || ["total", "total_count"].iter().any(|key| {
                            envelope
                                .get(key)
                                .and_then(Value::as_u64)
                                .is_some_and(|n| n > items.len() as u64)
                        }))
                {
                    return Err(RestError::Response("partial child collection"));
                }
                let fk = match parts.as_slice() {
                    [part] => (*part).clone(),
                    [_, id] if stream.projection.is_some() && stream.child_fk_index() == 1 => {
                        (*id).clone()
                    }
                    _ => Value::String(
                        parent_pk
                            .clone()
                            .ok_or(RestError::Invalid("missing parent key"))?,
                    ),
                };
                let table = &mut tables[i + 1];
                for (index, item) in items.iter().enumerate() {
                    let mut row = if stream.projection.is_some() && scalar(item).is_some() {
                        serde_json::json!({"value": item})
                    } else {
                        item.clone()
                    };
                    let obj = row
                        .as_object_mut()
                        .ok_or(RestError::Response("expected child object"))?;
                    if obj.keys().any(|key| {
                        key.eq_ignore_ascii_case(&child.parent_fk_column)
                            || key.eq_ignore_ascii_case("_archway_array_index")
                    }) {
                        return Err(RestError::Response("child column collision"));
                    }
                    obj.insert(child.parent_fk_column.clone(), fk.clone());
                    obj.insert("_archway_array_index".to_owned(), Value::from(index));
                    let pk = encode_key(&table.key_parts(&row, v2)?)?;
                    append(
                        i + 1,
                        &row,
                        &pk,
                        Some(index as i64),
                        table.promoted(&row, v2)?,
                    )?;
                }
            }
        }
    }
    Err(RestError::Response("unfinished stream"))
}

fn table_columns(conn: &Connection, dataset: &str, stream: &str) -> Result<Columns> {
    Ok(conn
        .prepare(
            "SELECT column_name, data_type FROM information_schema.columns
         WHERE table_catalog = current_database() AND lower(table_schema) = lower(?)
           AND lower(table_name) = lower(?) AND NOT starts_with(lower(column_name), '_archway_')",
        )?
        .query_map([dataset, stream], |r| {
            let name: String = r.get(0)?;
            Ok((
                name.to_ascii_lowercase(),
                Column {
                    name,
                    declared_type: None,
                    existing_type: Some(r.get(1)?),
                    batch_type: None,
                },
            ))
        })?
        .collect::<duckdb::Result<_>>()?)
}

fn evolve(
    conn: &Connection,
    target: &str,
    columns: &mut Columns,
    child: bool,
    parent_key: Option<&str>,
) -> Result<String> {
    let metadata = if child {
        ", _archway_parent_pk VARCHAR, _archway_array_index BIGINT"
    } else {
        ""
    };
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {target} (
          _archway_pk VARCHAR, _archway_cursor VARCHAR, _archway_extracted_at VARCHAR,
          _archway_raw_json VARCHAR{metadata}
         )"
    ))?;
    let mut select =
        String::from("_archway_pk, _archway_cursor, _archway_extracted_at, _archway_raw_json");
    if child {
        select.push_str(", _archway_parent_pk, _archway_array_index");
    }
    for (key, column) in columns {
        let Some(sql_type) = column
            .declared_type
            .map(ColumnType::duckdb_ddl)
            .or(column.batch_type.take())
        else {
            continue;
        };
        let name = quote(&column.name);
        match column.existing_type.as_deref() {
            None => {
                conn.execute_batch(&format!(
                    "ALTER TABLE {target} ADD COLUMN {name} {sql_type}"
                ))?;
                column.existing_type = Some(sql_type.into());
            }
            Some(old) => {
                let change = match column.declared_type {
                    Some(ty) => (!ty.matches_existing(old)).then_some(sql_type),
                    None => (old != sql_type && old != "VARCHAR").then_some("VARCHAR"),
                };
                // Casting "01" and "1" to one BIGINT, or 1 back to text, would merge or
                // split parents before the replace deletes by key.
                if change.is_some()
                    && parent_key.is_some_and(|fk| fk.eq_ignore_ascii_case(&column.name))
                {
                    return Err(RestError::Invalid(
                        "replace_by_parent parent column type differs from the existing table",
                    ));
                }
                if let Some(ddl) = change {
                    conn.execute_batch(&format!(
                        "ALTER TABLE {target} ALTER COLUMN {name} TYPE {ddl}"
                    ))?;
                    column.existing_type = Some(ddl.into());
                }
            }
        }
        if column.declared_type.is_some() {
            select.push_str(&format!(", CAST(fields['{key}'] AS {sql_type}) AS {name}"));
        } else {
            select.push_str(&format!(", fields['{key}'] AS {name}"));
        }
    }
    Ok(select)
}

fn row_hash(values: &BTreeMap<String, String>) -> Result<String> {
    let canonical = serde_json::to_vec(values).map_err(|_| RestError::Database)?;
    Ok(sha256_hex(&canonical))
}

fn initialize_history(
    tx: &Connection,
    target: &str,
    table: &mut Table<'_>,
    v2: bool,
) -> Result<()> {
    tx.execute_batch(&format!(
        "ALTER TABLE {target} ADD COLUMN IF NOT EXISTS _archway_valid_from VARCHAR;
         ALTER TABLE {target} ADD COLUMN IF NOT EXISTS _archway_valid_to VARCHAR;
         ALTER TABLE {target} ADD COLUMN IF NOT EXISTS _archway_is_current BOOLEAN;
         ALTER TABLE {target} ADD COLUMN IF NOT EXISTS _archway_row_hash VARCHAR"
    ))?;
    // Reproject the saved input. SQL casts alone would change the original
    // decimal spelling and the order of keys in nested JSON.
    let mut stmt = tx.prepare(&format!(
        "SELECT _archway_pk, _archway_raw_json FROM {target} WHERE _archway_is_current IS NULL"
    ))?;
    let mut rows = stmt.query([])?;
    let Some(mut row) = rows.next()? else {
        return Ok(());
    };
    tx.execute_batch("CREATE TEMP TABLE _archway_history_seed (pk VARCHAR, digest VARCHAR)")?;
    {
        let mut hashes = tx.appender_to_catalog_and_db("_archway_history_seed", "temp", "main")?;
        loop {
            let mut raw: Value =
                serde_json::from_str(&row.get::<_, String>(1)?).map_err(|_| RestError::Database)?;
            raw.sort_all_objects();
            let digest = row_hash(&table.promoted(&raw, v2)?)?;
            hashes.append_row(params![row.get::<_, String>(0)?, digest])?;
            let Some(next) = rows.next()? else { break };
            row = next;
        }
        hashes.flush()?;
    }
    tx.execute_batch(&format!(
        "UPDATE {target} AS t SET _archway_valid_from = t._archway_extracted_at,
          _archway_is_current = true, _archway_row_hash = seed.digest
         FROM _archway_history_seed AS seed
         WHERE t._archway_is_current IS NULL AND t._archway_pk = seed.pk;
         DROP TABLE _archway_history_seed"
    ))?;
    Ok(())
}

fn replace_window(
    tx: &Connection,
    target: &str,
    stream: &RestStreamSpec,
    window: &crate::ReplaceWindowSpec,
) -> Result<()> {
    replace_window_at(tx, target, stream, window, Utc::now())
}

/// Delete the rows of the report days `[start, end)` the window replaces as of `now`, so
/// dates after the local today (or before the window) survive.
fn replace_window_at(
    tx: &Connection,
    target: &str,
    stream: &RestStreamSpec,
    window: &crate::ReplaceWindowSpec,
    now: DateTime<Utc>,
) -> Result<()> {
    let (start, end) = stream.window_dates(window, now)?;
    let (start, end) = (start.to_string(), end.to_string());
    let date = quote(&window.date_column);
    let mut sql = format!(
        "DELETE FROM {target} AS t WHERE t.{date} >= CAST(? AS DATE) AND t.{date} < CAST(? AS DATE)"
    );
    if let Some(customer) = stream.ads_report_customer() {
        sql.push_str(" AND t.customer_id = CAST(? AS BIGINT)");
        tx.execute(&sql, params![start, end, customer])?;
        return Ok(());
    }
    if !window.partition_columns.is_empty() {
        let mut filters = Vec::new();
        for column in &window.partition_columns {
            let ty = stream.column_types[column].duckdb_ddl();
            let key = column.to_ascii_lowercase();
            filters.push(format!(
                "t.{} = CAST(s.fields['{key}'] AS {ty})",
                quote(column)
            ));
        }
        sql.push_str(&format!(
            " AND EXISTS (SELECT 1 FROM _archway_rest_stage s WHERE s.table_id = 0 AND {})",
            filters.join(" AND ")
        ));
    }
    tx.execute(&sql, params![start, end])?;
    Ok(())
}

/// Delete the current child rows of every refreshed parent. The typed keys go through a
/// temporary table, never into SQL text, so any number of parents binds safely.
fn replace_parents(
    tx: &Connection,
    target: &str,
    stream: &RestStreamSpec,
    keys: &[Value],
) -> Result<()> {
    let (fk, ty) = stream.replaced_parent_key().ok_or(RestError::Invalid(
        "replace_by_parent needs a typed parent key column",
    ))?;
    tx.execute_batch("CREATE TEMP TABLE _archway_refreshed_parents (parent_key VARCHAR)")?;
    {
        let mut appender =
            tx.appender_to_catalog_and_db("_archway_refreshed_parents", "temp", "main")?;
        for key in keys {
            let key = canonical_parent_key(ty, key)
                .ok_or(RestError::Response("non-canonical parent key"))?;
            appender.append_row([key])?;
        }
        appender.flush()?;
    }
    tx.execute_batch(&format!(
        "DELETE FROM {target} WHERE {} IN
           (SELECT CAST(parent_key AS {}) FROM _archway_refreshed_parents);
         DROP TABLE _archway_refreshed_parents",
        quote(fk),
        ty.duckdb_ddl()
    ))?;
    Ok(())
}

/// Rows written before parent keys were canonical may hold `[1, "a"]` or `["01", "a"]`
/// for parent 1. A merge would duplicate them beside `["1", "a"]` and a refresh would
/// delete `"01"` rows by their BIGINT value, so the load stops before touching either.
fn refuse_legacy_parent_keys(tx: &Connection, target: &str, stream: &RestStreamSpec) -> Result<()> {
    let Some((fk, _)) = stream.replaced_parent_key() else {
        return Ok(());
    };
    let Some(index) = stream.primary_key.iter().position(|key| key == fk) else {
        return Ok(());
    };
    let fk = quote(fk);
    let path = format!("'$[{index}]'");
    let element = format!("json_extract(_archway_pk, {path})");
    // Every row is checked, NULL parents included: a NULL parent column beside a
    // non-null key element would escape the delete and duplicate on the next merge.
    let legacy: i64 = tx.query_row(
        &format!(
            "SELECT count(*) FROM {target} WHERE NOT coalesce(CASE
               WHEN {fk} IS NULL THEN {element} IS NULL OR json_type({element}) = 'NULL'
               ELSE json_type({element}) = 'VARCHAR'
                    AND json_extract_string(_archway_pk, {path}) = CAST({fk} AS VARCHAR)
             END, false)"
        ),
        [],
        |r| r.get(0),
    )?;
    if legacy > 0 {
        return Err(RestError::Invalid(
            "existing replace_by_parent rows store a non-canonical parent key",
        ));
    }
    Ok(())
}

/// Return the key only when its SQL value cannot equal another parent's, so `"01"` and
/// `"1"` never share a BIGINT and a number never poses as a VARCHAR.
pub(crate) fn canonical_parent_key(ty: ColumnType, key: &Value) -> Option<String> {
    match (ty, key) {
        (ColumnType::Bigint, Value::Number(n)) => n.as_i64().map(|n| n.to_string()),
        (ColumnType::Bigint, Value::String(s)) => s
            .parse::<i64>()
            .ok()
            .map(|n| n.to_string())
            .filter(|n| n == s),
        (ColumnType::Varchar, Value::String(s)) => Some(s.clone()),
        _ => None,
    }
}

/// The one JSON spelling of a `replace_by_parent` key: a string, as Shopify's
/// `legacyResourceId` already is, so JSON `1` and `"1"` share an `_archway_pk`.
pub(crate) fn canonical_parent_value(ty: ColumnType, key: &Value) -> Result<Value> {
    canonical_parent_key(ty, key)
        .map(Value::String)
        .ok_or(RestError::Response("non-canonical parent key"))
}

fn write_table(
    tx: &Connection,
    target: &str,
    table_id: usize,
    table: &mut Table<'_>,
    stream: &RestStreamSpec,
    refreshed: Option<&[Value]>,
    v2: bool,
) -> Result<()> {
    let child = table_id != 0;
    let disposition = stream.write_disposition;
    let parent_key = stream
        .replaced_parent_key()
        .filter(|_| !child)
        .map(|(fk, _)| fk);
    let mut select = evolve(tx, target, &mut table.columns, child, parent_key)?;
    let rows = format!("FROM _archway_rest_stage WHERE table_id = {table_id}");
    if child {
        // A discarded parent version must never contribute children.
        tx.execute_batch(&format!(
            "DELETE {rows} AND parent_seq NOT IN
             (SELECT seq FROM _archway_rest_stage WHERE table_id = 0)"
        ))?;
    }
    if disposition.requires_primary_key() {
        tx.execute_batch(&format!(
            "DELETE {rows} AND seq NOT IN (SELECT max(seq) {rows} GROUP BY _archway_pk)"
        ))?;
    }
    match disposition {
        WriteDisposition::Merge => {
            if !child {
                refuse_legacy_parent_keys(tx, target, stream)?;
            }
            if let Some(window) = &stream.replace_window {
                replace_window(tx, target, stream, window)?;
            }
            if let (false, Some(keys)) = (child, refreshed.filter(|k| !k.is_empty())) {
                replace_parents(tx, target, stream, keys)?;
            }
            if child {
                tx.execute_batch(&format!(
                    "DELETE FROM {target} WHERE _archway_parent_pk IN
                     (SELECT _archway_pk FROM _archway_rest_stage WHERE table_id = 0)"
                ))?;
            }
            tx.execute_batch(&format!(
                "DELETE FROM {target} WHERE _archway_pk IN (SELECT _archway_pk {rows})"
            ))?;
        }
        WriteDisposition::Scd2 => {
            initialize_history(tx, target, table, v2)?;
            // Keep unchanged parents in the stage so their child arrays still refresh.
            tx.execute_batch(&format!(
                "UPDATE _archway_rest_stage AS s SET changed = false
                   FROM {target} AS t
                  WHERE s.table_id = {table_id} AND t._archway_is_current
                    AND t._archway_pk = s._archway_pk AND t._archway_row_hash = s._archway_row_hash;
                 UPDATE {target} AS t SET _archway_valid_to = s._archway_extracted_at,
                                          _archway_is_current = false
                   FROM _archway_rest_stage AS s
                  WHERE s.table_id = {table_id} AND s.changed
                    AND t._archway_is_current AND t._archway_pk = s._archway_pk"
            ))?;
            if child {
                tx.execute_batch(&format!(
                    "UPDATE {target} AS t SET _archway_valid_to = p._archway_extracted_at,
                                              _archway_is_current = false
                       FROM _archway_rest_stage AS p
                      WHERE p.table_id = 0 AND t._archway_parent_pk = p._archway_pk
                        AND t._archway_is_current AND NOT EXISTS
                          (SELECT 1 {rows} AND _archway_pk = t._archway_pk)"
                ))?;
            }
            select.push_str(
                ", _archway_extracted_at AS _archway_valid_from,
                NULL AS _archway_valid_to, true AS _archway_is_current, _archway_row_hash",
            );
        }
        WriteDisposition::Replace => tx.execute_batch(&format!("DELETE FROM {target}"))?,
        WriteDisposition::InsertOnly => {
            let key = "coalesce(_archway_pk, _archway_raw_json)";
            tx.execute_batch(&format!(
                "DELETE {rows} AND seq NOT IN (SELECT min(seq) {rows} GROUP BY {key});
                 DELETE {rows} AND {key} IN (SELECT {key} FROM {target})"
            ))?;
        }
        WriteDisposition::Append => {}
    }
    tx.execute_batch(&format!(
        "INSERT INTO {target} BY NAME SELECT {select} {rows} AND changed"
    ))?;
    Ok(())
}

/// The distinct IANA time zones in `<dataset>.accounts.time_zone`, as Google Ads fills it
/// from `customer.timeZone`. Empty when the table or column is absent. Blank values and
/// values that are not IANA zone names are ignored. At most two zones are returned,
/// enough to tell one account zone from several.
pub(crate) fn account_time_zones(conn: &Connection, dataset: &str) -> Result<Vec<String>> {
    let has_column: bool = conn.query_row(
        "SELECT count(*) > 0 FROM information_schema.columns
         WHERE table_catalog = current_database() AND table_schema = ?
           AND table_name = 'accounts' AND column_name = 'time_zone'",
        [dataset],
        |r| r.get(0),
    )?;
    if !has_column {
        return Ok(Vec::new());
    }
    let schema = schema(conn, dataset)?;
    let mut stmt = conn.prepare(&format!(
        "SELECT DISTINCT trim(CAST(time_zone AS VARCHAR)) AS zone
         FROM {schema}.accounts WHERE time_zone IS NOT NULL ORDER BY zone"
    ))?;
    let mut zones = Vec::new();
    for zone in stmt.query_map([], |r| r.get::<_, String>(0))? {
        let zone = zone?;
        if archway_data_core::parse_iana_timezone(&zone).is_ok() {
            zones.push(zone);
            if zones.len() == 2 {
                break;
            }
        }
    }
    Ok(zones)
}

/// Returns the rows loaded, the bytes written and the instant the load's report window
/// was fixed at.
pub(crate) fn load(
    conn: &mut Connection,
    dataset: &str,
    stream: &RestStreamSpec,
    mut pages: Receiver<Batch>,
    v2: bool,
    legacy_key: Option<LegacyErasureKey>,
) -> Result<(u64, u64, DateTime<Utc>)> {
    let schema = schema(conn, dataset)?;
    let target = format!("{schema}.{}", quote(&stream.name));
    let started_at = Utc::now();
    let mut rows_loaded = 0;
    let mut bytes_written = 0;
    let mut tx = conn.transaction()?;
    let mut tables = std::iter::once(None)
        .chain(stream.child_tables.iter().map(Some))
        .map(|child| Table::new(&tx, dataset, stream, child))
        .collect::<Result<Vec<_>>>()?;
    let mut progress = Progress {
        erasure: erasure(&tx, dataset, legacy_key)?,
        ..Progress::default()
    };
    loop {
        let end = stage(
            &tx,
            dataset,
            stream,
            &mut pages,
            &mut tables,
            &mut progress,
            v2,
        )?;
        for (id, table) in tables.iter_mut().enumerate() {
            // Project every mapped column, including columns missing from the first batch.
            if table.projected {
                for c in table
                    .columns
                    .values_mut()
                    .filter(|c| c.existing_type.is_none())
                {
                    c.batch_type.get_or_insert(
                        c.declared_type
                            .map(ColumnType::duckdb_ddl)
                            .unwrap_or("VARCHAR"),
                    );
                }
            }
            write_table(
                &tx,
                &format!("{schema}.{}", quote(table.name)),
                id,
                table,
                stream,
                stream.replace_by_parent.then_some(progress.done.as_slice()),
                v2,
            )?;
        }
        if !progress.done.is_empty() {
            complete_parents(&tx, dataset, &stream.name, &progress.done)?;
            progress.done.clear();
        }
        let (migrated, receipts): (Vec<String>, Vec<String>) = progress
            .erasure
            .as_mut()
            .map(|e| std::mem::take(&mut e.migrated))
            .unwrap_or_default()
            .into_iter()
            .unzip();
        if !receipts.is_empty() {
            resolve_legacy_receipts(&tx, dataset, &receipts)?;
        }
        for (table, digests) in [
            (REDACTED_ORDERS, std::mem::take(&mut progress.erased_orders)),
            (REDACTED_CUSTOMERS, migrated),
        ] {
            if digests.is_empty() {
                continue;
            }
            let mut insert = tx.prepare(&format!(
                "INSERT INTO {schema}.{table} VALUES (?, ?) ON CONFLICT DO NOTHING"
            ))?;
            let now = Utc::now().to_rfc3339();
            for digest in digests {
                insert.execute(params![digest, now])?;
            }
        }
        let (rows, bytes): (u64, u64) = tx.query_row(
            "SELECT count(*),coalesce(sum(strlen(_archway_raw_json)),0)::BIGINT
             FROM _archway_rest_stage WHERE table_id = 0 AND changed",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        tx.execute_batch("DROP TABLE _archway_rest_stage")?;
        let finished = end.is_break();
        if finished && progress.drained && table_exists(&tx, dataset, PENDING_PARENTS)? {
            tx.execute(
                &format!("DELETE FROM {schema}.{PENDING_PARENTS} WHERE stream_name = ?"),
                [&stream.name],
            )?;
            drop_empty_worklist(&tx, &schema)?;
        }
        tx.execute(
            &format!(
                "INSERT INTO {schema}._archway_rest_state
                 VALUES (?, ?, ?, (SELECT count(*) FROM {target}))
                 ON CONFLICT (stream_name) DO UPDATE SET
                   cursor_value=CASE WHEN ? THEN excluded.cursor_value ELSE _archway_rest_state.cursor_value END,
                   updated_at_utc=excluded.updated_at_utc,
                   rows_total=excluded.rows_total"
            ),
            params![stream.name, end.break_value().flatten(), Utc::now().to_rfc3339(), finished],
        )?;
        // Relative report dates may have shifted between pages. Roll back the
        // transaction rather than clear a day that the report did not request.
        if let Some(window) = &stream.replace_window
            && stream.window_dates(window, started_at)?
                != stream.window_dates(window, Utc::now())?
        {
            return Err(RestError::Response("report crossed local midnight"));
        }
        tx.commit()?;
        rows_loaded += rows;
        bytes_written += bytes;
        if finished {
            return Ok((rows_loaded, bytes_written, started_at));
        }
        tx = conn.transaction()?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parent_keys_must_be_canonical_so_distinct_parents_never_collide() {
        use ColumnType::{Bigint, Varchar};
        for (ty, key, expected) in [
            (Bigint, json!(1), "1"),
            (Bigint, json!("1"), "1"),
            (Bigint, json!("-7"), "-7"),
            (Varchar, json!("01"), "01"),
        ] {
            assert_eq!(canonical_parent_key(ty, &key).as_deref(), Some(expected));
        }
        for (ty, key) in [
            (Bigint, json!("01")),
            (Bigint, json!("+1")),
            (Bigint, json!(" 1")),
            (Bigint, json!("-0")),
            (Bigint, json!(1.5)),
            (Bigint, json!(u64::MAX)),
            (Bigint, json!(true)),
            (Varchar, json!(1)),
            (Varchar, json!(true)),
            (ColumnType::Double, json!(1)),
            (ColumnType::Decimal, json!("1.00001")),
        ] {
            assert_eq!(canonical_parent_key(ty, &key), None, "{ty:?} {key}");
        }
    }

    fn variants(ty: ColumnType) -> RestStreamSpec {
        RestStreamSpec {
            name: "variants".into(),
            primary_key: vec!["product_id".into(), "id".into()],
            write_disposition: WriteDisposition::Merge,
            parent_stream: Some(crate::ParentStreamSpec {
                stream: "products".into(),
                parent_key: "id".into(),
                placeholder: "product_id".into(),
                inject_field: Some("product_id".into()),
                max_parents: None,
            }),
            column_types: BTreeMap::from([("product_id".into(), ty)]),
            replace_by_parent: true,
            ..RestStreamSpec::default()
        }
    }

    /// Load one run: `rows` as a single page, completing every `refreshed` parent (when
    /// the run fetched them to the end) so their previous children are replaced.
    fn run(
        conn: &mut Connection,
        stream: &RestStreamSpec,
        rows: Vec<Value>,
        refreshed: Option<Vec<Value>>,
    ) -> Result<(u64, u64)> {
        let refreshed = refreshed.unwrap_or_default();
        let (tx, rx) = tokio::sync::mpsc::channel(refreshed.len() + 4);
        tx.blocking_send(Batch::Pending(refreshed.clone())).unwrap();
        tx.blocking_send(Batch::Page(rows)).unwrap();
        for key in refreshed {
            tx.blocking_send(Batch::ParentDone(key)).unwrap();
        }
        tx.blocking_send(Batch::Drained).unwrap();
        tx.blocking_send(Batch::Commit(None)).unwrap();
        drop(tx);
        load(conn, "src", stream, rx, true, None).map(|(rows, bytes, _)| (rows, bytes))
    }

    fn stored(conn: &Connection) -> Vec<String> {
        conn.prepare(
            "SELECT concat_ws('|', product_id, id, _archway_pk) FROM src.variants ORDER BY 1",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap()
    }

    fn database() -> (tempfile::TempDir, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
        let conn = open(&path, "src").unwrap();
        (dir, conn)
    }

    #[test]
    fn json_number_and_string_parent_keys_are_one_parent() {
        let (_dir, mut conn) = database();
        let stream = variants(ColumnType::Bigint);
        let rows = vec![
            json!({"product_id": 1, "id": "a"}),
            json!({"product_id": "1", "id": "a"}),
            json!({"product_id": "2", "id": "x"}),
        ];
        run(&mut conn, &stream, rows, None).unwrap();
        let expected = [r#"1|a|["1","a"]"#, r#"2|x|["2","x"]"#];
        assert_eq!(stored(&conn), expected);
        // Refreshing parent 1 with its other spelling replaces its row and keeps parent 2.
        let rows = vec![json!({"product_id": 1, "id": "a"})];
        run(&mut conn, &stream, rows, Some(vec![json!("1")])).unwrap();
        assert_eq!(stored(&conn), expected);
        let rows = vec![json!({"product_id": "1", "id": "b"})];
        run(&mut conn, &stream, rows, Some(vec![json!("1")])).unwrap();
        assert_eq!(stored(&conn), [r#"1|b|["1","b"]"#, r#"2|x|["2","x"]"#]);
    }

    #[test]
    fn truncated_run_refuses_a_non_canonical_parent_key() {
        let (_dir, mut conn) = database();
        let stream = variants(ColumnType::Bigint);
        run(
            &mut conn,
            &stream,
            vec![json!({"product_id": "1", "id": "a"})],
            None,
        )
        .unwrap();
        for key in [
            json!("01"),
            json!("+1"),
            json!(1.0),
            json!(true),
            Value::Null,
        ] {
            let rows = vec![json!({"product_id": key, "id": "b"})];
            let failed = run(&mut conn, &stream, rows, None);
            assert!(
                matches!(failed, Err(RestError::Response("non-canonical parent key"))),
                "{key}: {failed:?}"
            );
        }
        let failed = run(&mut conn, &stream, vec![json!({"id": "b"})], None);
        assert!(matches!(
            failed,
            Err(RestError::Response("missing parent key"))
        ));
        let failed = run(
            &mut conn,
            &variants(ColumnType::Varchar),
            vec![json!({"product_id": 1, "id": "b"})],
            None,
        );
        assert!(matches!(
            failed,
            Err(RestError::Response("non-canonical parent key"))
        ));
        assert_eq!(stored(&conn), [r#"1|a|["1","a"]"#]);
    }

    #[test]
    fn legacy_non_canonical_parent_keys_refuse_every_replace_by_parent_load() {
        for legacy in [r#"[1,"a"]"#, r#"["01","a"]"#] {
            let (_dir, mut conn) = database();
            let stream = variants(ColumnType::Bigint);
            let rows = vec![
                json!({"product_id": "1", "id": "a"}),
                json!({"product_id": "2", "id": "x"}),
            ];
            run(&mut conn, &stream, rows, None).unwrap();
            conn.execute(
                "UPDATE src.variants SET _archway_pk = ? WHERE id = 'a'",
                [legacy],
            )
            .unwrap();
            let before = stored(&conn);
            for refreshed in [None, Some(vec![json!("1")])] {
                let rows = vec![json!({"product_id": "1", "id": "a"})];
                let failed = run(&mut conn, &stream, rows, refreshed.clone());
                assert!(
                    matches!(failed, Err(RestError::Invalid(m)) if m.contains("non-canonical parent key")),
                    "{legacy} {refreshed:?}: {failed:?}"
                );
                assert_eq!(stored(&conn), before, "{legacy} {refreshed:?}");
            }
        }
        // A NULL parent column is checked too: its key element must be a JSON null, or
        // the delete by parent would miss the row and the merge would duplicate it.
        for (legacy, product_id) in [
            (r#"[1,"a"]"#, None),
            (r#"["01","a"]"#, None),
            (r#"["1","a"]"#, None),
            (r#"[null,"a"]"#, Some(1)),
        ] {
            let (_dir, mut conn) = database();
            let stream = variants(ColumnType::Bigint);
            run(
                &mut conn,
                &stream,
                vec![json!({"product_id": "2", "id": "x"})],
                None,
            )
            .unwrap();
            conn.execute(
                "INSERT INTO src.variants (_archway_pk, product_id, id) VALUES (?, ?, 'a')",
                duckdb::params![legacy, product_id],
            )
            .unwrap();
            let before = stored(&conn);
            for refreshed in [None, Some(vec![json!("1")])] {
                let rows = vec![json!({"product_id": "1", "id": "a"})];
                let failed = run(&mut conn, &stream, rows, refreshed.clone());
                assert!(
                    matches!(failed, Err(RestError::Invalid(m)) if m.contains("non-canonical parent key")),
                    "{legacy} {product_id:?} {refreshed:?}: {failed:?}"
                );
                assert_eq!(stored(&conn), before, "{legacy} {refreshed:?}");
            }
        }
        // Canonical rows, including a NULL parent, load as before.
        let (_dir, mut conn) = database();
        let stream = variants(ColumnType::Bigint);
        run(
            &mut conn,
            &stream,
            vec![json!({"product_id": "1", "id": "a"})],
            None,
        )
        .unwrap();
        conn.execute_batch(
            "INSERT INTO src.variants (_archway_pk, id) VALUES ('[null,\"n\"]', 'n')",
        )
        .unwrap();
        let rows = vec![json!({"product_id": 1, "id": "b"})];
        run(&mut conn, &stream, rows, Some(vec![json!("1")])).unwrap();
        assert_eq!(stored(&conn), [r#"1|b|["1","b"]"#, r#"n|[null,"n"]"#]);
    }

    #[test]
    fn parent_column_type_change_is_refused_without_touching_rows() {
        let (_dir, mut conn) = database();
        let rows = vec![
            json!({"product_id": "01", "id": "a"}),
            json!({"product_id": "1", "id": "a"}),
        ];
        run(&mut conn, &variants(ColumnType::Varchar), rows, None).unwrap();
        let before = stored(&conn);
        assert_eq!(before.len(), 2);
        let rows = vec![json!({"product_id": "1", "id": "a"})];
        let failed = run(
            &mut conn,
            &variants(ColumnType::Bigint),
            rows,
            Some(vec![json!("1")]),
        );
        assert!(matches!(failed, Err(RestError::Invalid(m)) if m.contains("parent column type")));
        assert_eq!(stored(&conn), before);
        let ty: String = conn
            .query_row(
                "SELECT data_type FROM information_schema.columns
                 WHERE table_schema = 'src' AND table_name = 'variants' AND column_name = 'product_id'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ty, "VARCHAR");

        let (_dir, mut conn) = database();
        let rows = vec![json!({"product_id": "7", "id": "a"})];
        run(&mut conn, &variants(ColumnType::Bigint), rows.clone(), None).unwrap();
        let failed = run(&mut conn, &variants(ColumnType::Varchar), rows, None);
        assert!(matches!(failed, Err(RestError::Invalid(m)) if m.contains("parent column type")));
        assert_eq!(stored(&conn), [r#"7|a|["7","a"]"#]);
    }

    #[test]
    fn timestamps_assume_utc_only_when_the_offset_is_missing() {
        for (input, expected) in [
            ("2026-01-01T12:00:00", "2026-01-01T12:00:00Z"),
            ("2026-01-01T12:00:00.123", "2026-01-01T12:00:00.123Z"),
            ("2026-01-01T12:00:00+02:00", "2026-01-01T10:00:00Z"),
        ] {
            let value = ColumnType::Timestamptz.encode(&json!(input)).unwrap();
            assert_eq!(value.as_deref(), Some(expected));
        }
        for bad in [
            "2026-02-29T00:00:00",
            "2026-01-15T25:00:00",
            "2026-01-15T00:00:00junk",
        ] {
            for ty in [ColumnType::Date, ColumnType::Timestamptz] {
                assert!(matches!(
                    ty.encode(&json!(bad)),
                    Err(RestError::Response(_))
                ));
            }
        }
    }

    #[test]
    fn typed_values_preserve_dates_and_decimal_text() {
        for (ty, input, expected) in [
            (ColumnType::Decimal, json!(" -4.25 "), "-4.25"),
            (ColumnType::Decimal, json!("+19.00"), "+19.00"),
            (ColumnType::Decimal, json!(0), "0"),
            (
                ColumnType::Decimal,
                serde_json::from_str("1.25e-3").unwrap(),
                "1.25e-3",
            ),
            (ColumnType::Date, json!("2024-02-29"), "2024-02-29"),
            (ColumnType::Date, json!("2024-02-29 23:59:59"), "2024-02-29"),
            (ColumnType::Date, json!("2026-01-15T00:00:00"), "2026-01-15"),
            (
                ColumnType::Date,
                json!("2024-02-29T23:30:00-05:00"),
                "2024-02-29",
            ),
            (ColumnType::Json, json!([1,{"n":2}]), r#"[1,{"n":2}]"#),
            (ColumnType::Boolean, json!("0"), "false"),
            (ColumnType::Boolean, json!("1"), "true"),
        ] {
            assert_eq!(ty.encode(&input).unwrap().as_deref(), Some(expected));
        }
        for (ty, bad) in [
            (ColumnType::Bigint, json!("9223372036854775808")),
            (ColumnType::Bigint, json!(2.5)),
            (ColumnType::Double, json!("NaN")),
            (ColumnType::Double, json!("Infinity")),
            (ColumnType::Decimal, json!("1e30")),
            (ColumnType::Decimal, json!("1.2.0")),
            (ColumnType::Boolean, json!("sometimes")),
            (ColumnType::Date, json!("20230229")),
            (ColumnType::Date, json!("2024-02-29 25:00:00")),
            (ColumnType::Timestamptz, json!("broken")),
            (ColumnType::Varchar, json!({"unexpected":true})),
        ] {
            assert!(matches!(ty.encode(&bad), Err(RestError::Response(_))));
        }
    }

    #[test]
    fn empty_google_reports_clear_thirty_calendar_dates_across_dst() {
        let (_dir, conn) = database();
        let spec = crate::generate_erd_pack("ga4").unwrap().spec;
        for (zone, instant, today) in [
            ("America/Los_Angeles", "2026-03-09T07:00:00Z", "2026-03-09"),
            ("America/Los_Angeles", "2026-11-02T07:59:59Z", "2026-11-01"),
            ("Pacific/Auckland", "2026-04-05T11:59:59Z", "2026-04-05"),
            ("Pacific/Auckland", "2026-09-27T11:00:00Z", "2026-09-28"),
        ] {
            let env = BTreeMap::from([
                ("GA4_PROPERTY_ID".into(), "123".into()),
                ("GA4_TIMEZONE".into(), zone.into()),
            ]);
            let resolved = crate::vars::resolve(&spec, Some(&env)).unwrap();
            let stream = &resolved.streams[0];
            conn.execute(
                "CREATE OR REPLACE TABLE src.report AS
                 SELECT CAST(? AS DATE) + i::INTEGER AS date, i FROM range(-31, 2) t(i)",
                [today],
            )
            .unwrap();
            replace_window_at(
                &conn,
                "src.report",
                stream,
                stream.replace_window.as_ref().unwrap(),
                instant.parse().unwrap(),
            )
            .unwrap();
            let left: Vec<i64> = conn
                .prepare("SELECT i FROM src.report ORDER BY i")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<duckdb::Result<_>>()
                .unwrap();
            assert_eq!(left, [-31, 0, 1], "{zone} {instant}");
        }
    }

    #[test]
    fn report_window_replaces_only_its_own_local_days() {
        let (_dir, conn) = database();
        conn.execute_batch(
            "CREATE TABLE src.report (date DATE, clicks BIGINT);
             INSERT INTO src.report VALUES
               ('2026-03-06', 1), ('2026-03-07', 2), ('2026-03-09', 3),
               ('2026-03-10', 4), ('2026-03-11', 5), ('2027-01-01', 6)",
        )
        .unwrap();
        let window = crate::ReplaceWindowSpec {
            date_column: "date".into(),
            lookback_days: 0,
            partition_columns: vec![],
            timezone: Some("America/New_York".into()),
            exact_window_days: Some(3),
            include_today: true,
        };
        let stream = RestStreamSpec {
            name: "report".into(),
            replace_window: Some(window.clone()),
            ..RestStreamSpec::default()
        };
        // 2026-03-10 03:00 UTC is still 2026-03-09 in New York, so the window is
        // 2026-03-07 ..= 2026-03-09 local: earlier and later (future) dates survive.
        let now = "2026-03-10T03:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let (start, end) = window.date_range(now).unwrap();
        assert_eq!(
            (start.to_string(), end.to_string()),
            ("2026-03-07".into(), "2026-03-10".into())
        );
        replace_window_at(&conn, "src.report", &stream, &window, now).unwrap();
        let left: Vec<String> = conn
            .prepare("SELECT CAST(date AS VARCHAR) FROM src.report ORDER BY date")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<duckdb::Result<_>>()
            .unwrap();
        assert_eq!(
            left,
            ["2026-03-06", "2026-03-10", "2026-03-11", "2027-01-01"]
        );
    }
}
