//! Transport-qualified Postgres destination.
//!
//! The destination validates the DSN held in `dsn_env` (never echoing it), derives the
//! target schema `{schema_prefix}_{connector_name}`, and publishes tables in one transaction:
//!
//! 0. Before any transport call, a read-only pre-pass over the pinned source snapshot
//!    computes each table's row count and content digest (the same digest the stream
//!    produces) and from them the request fingerprint ([`crate::request_fingerprint`]).
//! 1. `BEGIN`; create the schema and the idempotency journal
//!    `_archway_publish_journal(publish_id PRIMARY KEY, connector, table_count,
//!    committed_at, request_fingerprint, outcome)`. A journal from the earlier
//!    four-column layout is migrated explicitly (`ALTER TABLE .. ADD COLUMN`) inside the
//!    same transaction; any other layout is refused. If the journal already holds this
//!    `publish_id`, verify the fingerprint before applying any requested views. A replay
//!    skips table writes and returns the original table metrics.
//! 2. Generate **run-scoped** staging / backup names `<table>__as_<token>` /
//!    `<table>__ao_<token>` (`token` derived from the `publish_id`), validated against the
//!    63-byte identifier limit and checked against every existing table and every other
//!    name in the batch before any DDL runs.
//! 3. Stream each table's rows from the pinned source snapshot into its staging table in
//!    bounded `INSERT` batches; verify the staged row count and that the streamed digest
//!    equals the pre-pass digest.
//! 4. Swap in (replace: rename old → backup, stage → table, drop backup) or append with
//!    explicit quoted column lists on both sides after verifying the destination's column
//!    types. Before replacing existing tables, release the requested views' dependencies
//!    with the plan's explicit `DROP VIEW IF EXISTS` statements, then drop, deepest first
//!    and without `CASCADE`, any view left in the dedicated compatibility schema that still
//!    reads a replaced table directly or through other views. This runs even when the plan
//!    has no views left.
//! 5. Create the requested views, record the table outcome in the journal and `COMMIT`.
//!    A transport error on `COMMIT` is [`DestinationError::CommitUncertain`]: retry with
//!    the same `publish_id`.
//!
//! Any other failure issues `ROLLBACK`. All network I/O goes through
//! [`PostgresTransport`]; [`InMemoryPostgresTransport`] simulates it for offline tests.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv6Addr};
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use archway_data_core::secret_variants;
use archway_data_manifest::DestinationSpec;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{
    DestinationError, Result, TransportError, TransportErrorCode, transport as tx_err,
};
use crate::export::{SourceColumn, SourceTable, TextRow, for_each_text_batch, inspect_source};
use crate::fingerprint::{FingerprintTable, request_fingerprint};
use crate::util::{
    hex, publish_token, quote_ident, quote_literal, require_env, require_identifier,
};
use crate::{
    CompatViewsPlan, DestinationBackend, DestinationCapability, DestinationPublishReceipt,
    DestinationPublishRequest, PostPublishVerification, PublishProgress, WriteMode,
    settle_verification,
};

/// Rows per `INSERT` statement (also the streaming batch size).
pub const INSERT_BATCH_ROWS: usize = 500;
/// Postgres identifier limit (`NAMEDATALEN - 1`).
pub const MAX_IDENTIFIER_BYTES: usize = 63;
/// Idempotency journal table (in the target schema).
pub const JOURNAL_TABLE: &str = "_archway_publish_journal";
/// Journal columns of the earlier layout (no fingerprint): migrated explicitly on contact.
const JOURNAL_COLUMNS_LEGACY: [&str; 4] =
    ["publish_id", "connector", "table_count", "committed_at"];
/// Journal columns of the current layout, in ordinal order.
const JOURNAL_COLUMNS: [&str; 6] = [
    "publish_id",
    "connector",
    "table_count",
    "committed_at",
    "request_fingerprint",
    "outcome",
];
const MAX_DSN_BYTES: usize = 4096;

/// Transport error (closed code only; see [`TransportError`]).
pub type PostgresTransportError = TransportError;
type TResult<T> = std::result::Result<T, TransportError>;

/// Rows carried by an `INSERT` op. `Debug` prints the count only (cells are customer data).
#[derive(Clone, PartialEq, Eq, Default)]
pub struct RowBatch(pub Vec<Vec<Option<String>>>);

impl std::fmt::Debug for RowBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RowBatch(<{} rows>)", self.0.len())
    }
}

/// One destination column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresColumn {
    /// Column name.
    pub name: String,
    /// Postgres type (`text`, `numeric(12,2)`, ...).
    pub pg_type: String,
    /// Whether NULL is allowed.
    pub nullable: bool,
}

/// Structured effect of a statement (lets transports and audits reason about the plan
/// without parsing SQL). Real transports send `sql`; the op is informational.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostgresOp {
    /// `BEGIN`.
    Begin,
    /// `COMMIT`.
    Commit,
    /// `ROLLBACK`.
    Rollback,
    /// `CREATE SCHEMA IF NOT EXISTS`.
    CreateSchema {
        /// Schema.
        schema: String,
    },
    /// One DDL statement from a compatibility view plan.
    ApplyCompatViews {
        /// Compatibility schema.
        schema: String,
        /// Views in the plan, or zero for dependency removal before a swap.
        count: usize,
    },
    /// Read-only query for every view in `view_schema` that still reads one of `tables`
    /// in `schema`, such as a compatibility view renamed or removed since the last publish.
    FindStaleCompatViews {
        /// Compatibility schema, the only schema whose views are dropped.
        view_schema: String,
        /// Target schema.
        schema: String,
        /// Tables about to be replaced.
        tables: Vec<String>,
    },
    /// `DROP VIEW IF EXISTS` of one stale compatibility view, never with `CASCADE`.
    DropStaleCompatView {
        /// Compatibility schema.
        view_schema: String,
        /// View.
        view: String,
    },
    /// `CREATE TABLE IF NOT EXISTS` of the publish journal.
    CreateJournal {
        /// Schema.
        schema: String,
    },
    /// `ALTER TABLE` adding `request_fingerprint` / `outcome` to a legacy journal.
    MigrateJournal {
        /// Schema.
        schema: String,
    },
    /// `CREATE TABLE` (fails if the table exists).
    CreateTable {
        /// Schema.
        schema: String,
        /// Table.
        table: String,
        /// Columns.
        columns: Vec<PostgresColumn>,
    },
    /// `CREATE TABLE .. (LIKE .. INCLUDING ALL)`.
    CreateTableLike {
        /// Schema.
        schema: String,
        /// New table.
        table: String,
        /// Template table.
        like: String,
    },
    /// `DROP TABLE` (no `IF EXISTS`: only tables this run created are dropped).
    DropTable {
        /// Schema.
        schema: String,
        /// Table.
        table: String,
    },
    /// `INSERT INTO .. (cols) VALUES ..`.
    Insert {
        /// Schema.
        schema: String,
        /// Table.
        table: String,
        /// Target columns.
        columns: Vec<String>,
        /// Rows.
        rows: RowBatch,
    },
    /// `INSERT INTO t (cols) SELECT cols FROM stage`.
    InsertSelect {
        /// Schema.
        schema: String,
        /// Target table.
        table: String,
        /// Source table.
        from: String,
        /// Column list, used on both sides.
        columns: Vec<String>,
    },
    /// `ALTER TABLE .. RENAME TO ..`.
    RenameTable {
        /// Schema.
        schema: String,
        /// Current name.
        from: String,
        /// New name.
        to: String,
    },
    /// `INSERT INTO _archway_publish_journal ..`.
    JournalInsert {
        /// Schema.
        schema: String,
        /// Publish id.
        publish_id: String,
        /// Connector.
        connector: String,
        /// Tables in the publish.
        table_count: u64,
        /// Request fingerprint ([`crate::request_fingerprint`]).
        request_fingerprint: String,
        /// Committed outcome JSON (tables, rows, bytes, checksums, table outcomes).
        outcome: String,
    },
}

/// One planned SQL statement.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresStatement {
    /// SQL text (may contain row literals: never log it).
    pub sql: String,
    /// Structured effect.
    pub op: PostgresOp,
}

impl std::fmt::Debug for PostgresStatement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresStatement")
            .field("op", &self.op)
            .finish_non_exhaustive()
    }
}

impl PostgresStatement {
    fn new(sql: impl Into<String>, op: PostgresOp) -> Self {
        PostgresStatement {
            sql: sql.into(),
            op,
        }
    }
}

/// Minimal Postgres client surface used by [`PostgresDestination`]. Implementations must
/// map driver errors through [`TransportError::from_driver`] / [`TransportError::with_code`]
/// (never carrying driver text), and report a lost `COMMIT` acknowledgement as an error.
pub trait PostgresTransport: Send {
    /// Execute statements in order on one session; stop at the first failure.
    fn execute_batch(&mut self, statements: &[PostgresStatement]) -> TResult<()>;
    /// `SELECT count(*)` of `schema.table` within the current session.
    fn table_row_count(&mut self, schema: &str, table: &str) -> TResult<u64>;
    /// Names of the tables currently in `schema`.
    fn list_tables(&mut self, schema: &str) -> TResult<BTreeSet<String>>;
    /// `(column, type)` of `schema.table` in ordinal order (`format_type` spelling).
    fn table_columns(&mut self, schema: &str, table: &str) -> TResult<Vec<(String, String)>>;
    /// The publish journal row for `publish_id` in `schema`, if any
    /// (`SELECT request_fingerprint, outcome::text .. WHERE publish_id = $1`).
    fn journal_entry(&mut self, schema: &str, publish_id: &str) -> TResult<Option<JournalEntry>>;
    /// Rows of a [`plan_stale_compat_view_query`] query: each stale view, with one stale
    /// view it reads or `None` (one row per edge).
    fn stale_compat_views(
        &mut self,
        query: &PostgresStatement,
    ) -> TResult<Vec<(String, Option<String>)>>;
}

/// A publish journal row as read back by [`PostgresTransport::journal_entry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalEntry {
    /// Request fingerprint; `None` for rows written by the legacy journal layout.
    pub request_fingerprint: Option<String>,
    /// Committed outcome JSON; `None` for rows written by the legacy journal layout.
    pub outcome: Option<String>,
}

/// What a publish committed, persisted in the journal and returned verbatim on replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CommittedOutcome {
    tables_published: Vec<String>,
    rows_exported: u64,
    bytes_written: u64,
    checksums: BTreeMap<String, String>,
    table_outcomes: BTreeMap<String, String>,
}

impl CommittedOutcome {
    fn of(receipt: &DestinationPublishReceipt) -> Self {
        CommittedOutcome {
            tables_published: receipt.tables_published.clone(),
            rows_exported: receipt.rows_exported,
            bytes_written: receipt.bytes_written,
            checksums: receipt.checksums.clone(),
            table_outcomes: receipt.table_outcomes.clone(),
        }
    }

    /// Report the original metrics; each originally committed table is `already_committed`
    /// (the receipt-wide replay outcome shared with the other journaled backends).
    fn apply_to(self, receipt: &mut DestinationPublishReceipt) {
        receipt.tables_published = self.tables_published;
        receipt.rows_exported = self.rows_exported;
        receipt.bytes_written = self.bytes_written;
        receipt.checksums = self.checksums;
        receipt.table_outcomes = self
            .table_outcomes
            .into_keys()
            .map(|t| (t, "already_committed".to_string()))
            .collect();
    }
}

/// Decide a replay of an already-journaled `publish_id`: only an identical request
/// (same fingerprint) replays, returning what was originally committed.
fn verify_replay(
    publish_id: &str,
    fingerprint: &str,
    entry: JournalEntry,
) -> Result<CommittedOutcome> {
    let (Some(recorded), Some(outcome)) = (entry.request_fingerprint, entry.outcome) else {
        return Err(DestinationError::InvalidConfig(format!(
            "publish_id {publish_id} was committed before request fingerprints were journaled; \
             refusing to replay it unverified (use a new publish_id)"
        )));
    };
    if recorded != fingerprint {
        return Err(DestinationError::InvalidConfig(format!(
            "publish_id {publish_id} was already committed for a different request (table \
             selection, schema, write mode or source content changed); refusing to replay it \
             (use a new publish_id)"
        )));
    }
    serde_json::from_str(&outcome).map_err(|_| {
        DestinationError::Catalog(format!(
            "publish journal entry for {publish_id} is unreadable; refusing to replay it"
        ))
    })
}

/// Postgres destination.
pub struct PostgresDestination {
    dsn_env: String,
    schema_prefix: String,
    dsn: Option<String>,
    transport: Option<Box<dyn PostgresTransport>>,
    last_verification: Option<PostPublishVerification>,
}

impl std::fmt::Debug for PostgresDestination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresDestination")
            .field("dsn_env", &self.dsn_env)
            .field("schema_prefix", &self.schema_prefix)
            .field(
                "dsn",
                &self.dsn.as_ref().map(|_| archway_data_core::REDACTED),
            )
            .field("transport", &self.transport.is_some())
            .finish()
    }
}

/// Validate a `postgres://` / `postgresql://` DSN without echoing it.
///
/// Accepted: optional non-empty userinfo; a host list `host[:port][,host[:port]]` whose
/// entries are hostnames / IPv4 literals, bracketed IPv6 literals (parsed by
/// [`Ipv6Addr`]) or percent-encoded absolute socket paths; ports of 1-5 ASCII digits in
/// `1..=65535`; `key=value` query parameters where `host` (comma-separated hostnames, IP
/// literals, bracketed IPv6 or absolute socket paths), `hostaddr` (comma-separated IP
/// literals) and `port` (comma-separated ports) are validated strictly and may appear
/// once; a `port` list longer than one entry must match the host count; no fragment.
/// Every refusal is [`DestinationError::InvalidConfig`] naming only `env_name`.
pub fn validate_postgres_dsn(env_name: &str, dsn: &str) -> Result<()> {
    let bad = |why: &str| Err(DestinationError::InvalidConfig(format!("{env_name} {why}")));
    if dsn.len() > MAX_DSN_BYTES {
        return bad("exceeds the maximum DSN length");
    }
    if dsn.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return bad("must not contain whitespace or control characters");
    }
    let lower = dsn.to_ascii_lowercase();
    let Some(rest) = ["postgresql://", "postgres://"]
        .iter()
        .find_map(|p| lower.strip_prefix(p).map(|_| &dsn[p.len()..]))
    else {
        return bad("must be a postgres:// or postgresql:// DSN");
    };
    if rest.contains('#') {
        return bad("must not contain a fragment");
    }
    let (before_query, query) = match rest.split_once('?') {
        Some((a, q)) => (a, Some(q)),
        None => (rest, None),
    };
    let authority = before_query.split('/').next().unwrap_or("");
    let hostlist = match authority.rsplit_once('@') {
        Some((userinfo, hosts)) => {
            if userinfo.is_empty() || userinfo.starts_with(':') {
                return bad("has malformed userinfo");
            }
            hosts
        }
        None => authority,
    };
    let mut query_hosts: Option<usize> = None;
    let mut query_ports: Option<usize> = None;
    let mut seen = BTreeSet::new();
    for pair in query.into_iter().flat_map(|q| q.split('&')) {
        let Some((k, v)) = pair.split_once('=') else {
            return bad("has a malformed query parameter");
        };
        if k.is_empty() {
            return bad("has a malformed query parameter");
        }
        if !matches!(k, "host" | "hostaddr" | "port") {
            continue;
        }
        if !seen.insert(k) {
            return bad("repeats a host, hostaddr or port parameter");
        }
        let decoded = archway_data_core::pyfmt::py_unquote(v);
        if decoded.chars().any(char::is_control) {
            return bad("has a control character in a host or port parameter");
        }
        let items: Vec<&str> = decoded.split(',').collect();
        let (ok, why) = match k {
            "host" => (
                items.iter().all(|h| query_host_ok(h)),
                "has an empty or malformed host parameter",
            ),
            "hostaddr" => (
                items.iter().all(|h| ip_literal(h).is_some()),
                "has an empty or malformed hostaddr parameter",
            ),
            _ => (
                items.iter().all(|p| port_ok(p)),
                "has an empty or invalid port parameter",
            ),
        };
        if !ok {
            return bad(why);
        }
        if k == "port" {
            query_ports = Some(items.len());
        } else {
            if query_hosts.is_some_and(|n| n != items.len()) {
                return bad("has host and hostaddr parameters of different lengths");
            }
            query_hosts = Some(items.len());
        }
    }
    if hostlist.is_empty() && query_hosts.is_none() {
        return bad("must name a host");
    }
    if !hostlist.is_empty() {
        for entry in hostlist.split(',') {
            if let Err(why) = uri_host_entry_ok(entry) {
                return bad(why);
            }
        }
    }
    let host_count = query_hosts.unwrap_or_else(|| hostlist.split(',').count());
    if let Some(ports) = query_ports
        && ports > 1
        && ports != host_count
    {
        return bad("has a port list whose length differs from the host list");
    }
    Ok(())
}

/// A port: 1-5 ASCII digits in `1..=65535` (no sign, no whitespace).
fn port_ok(p: &str) -> bool {
    (1..=5).contains(&p.len())
        && p.bytes().all(|b| b.is_ascii_digit())
        && p.parse::<u32>().is_ok_and(|n| (1..=65535).contains(&n))
}

/// A DNS hostname or dotted IPv4 literal: non-empty `[A-Za-z0-9_-]` labels joined by `.`.
fn hostname_ok(h: &str) -> bool {
    !h.is_empty()
        && h.len() <= 253
        && h.split('.').all(|l| {
            !l.is_empty()
                && l.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        })
}

/// An IP literal, IPv6 optionally bracketed.
fn ip_literal(s: &str) -> Option<IpAddr> {
    match s.strip_prefix('[') {
        Some(inner) => inner
            .strip_suffix(']')
            .and_then(|a| Ipv6Addr::from_str(a).ok())
            .map(IpAddr::V6),
        None => IpAddr::from_str(s).ok(),
    }
}

/// One element of a (decoded) `host=` query parameter.
fn query_host_ok(h: &str) -> bool {
    if h.starts_with('/') {
        return true;
    }
    if h.starts_with('[') || h.contains(':') {
        return ip_literal(h).is_some_and(|ip| ip.is_ipv6());
    }
    hostname_ok(h)
}

/// One entry of the URI host list: `name[:port]` or `[ipv6][:port]`, where `name` is a
/// hostname / IPv4 literal or a percent-encoded absolute socket path.
fn uri_host_entry_ok(entry: &str) -> std::result::Result<(), &'static str> {
    let (host_ok, port) = match entry.strip_prefix('[') {
        Some(v6) => {
            let (addr, tail) = v6.split_once(']').ok_or("has a malformed IPv6 host")?;
            if Ipv6Addr::from_str(addr).is_err() {
                return Err("has a malformed IPv6 host");
            }
            let port = match tail {
                "" => None,
                t => Some(t.strip_prefix(':').ok_or("has a malformed host")?),
            };
            (true, port)
        }
        None => {
            let (h, port) = match entry.split_once(':') {
                Some((h, p)) => (h, Some(p)),
                None => (entry, None),
            };
            let decoded = archway_data_core::pyfmt::py_unquote(h);
            let socket = decoded.starts_with('/') && !decoded.chars().any(char::is_control);
            (socket || hostname_ok(h), port)
        }
    };
    if !host_ok {
        return Err("has an empty or malformed host");
    }
    match port {
        Some(p) if !port_ok(p) => Err("has an invalid port"),
        _ => Ok(()),
    }
}

/// Secret variants of a DSN: the whole DSN, its userinfo password and any `password=`
/// query parameter. (Values under 4 characters are skipped by the shared scrubber; they are
/// protected structurally instead: transport failures never carry driver text.)
pub(crate) fn dsn_secrets(dsn: &str) -> Vec<String> {
    let mut out: BTreeSet<String> = secret_variants(dsn);
    let mut add = |pw: &str| {
        if !pw.is_empty() {
            out.extend(secret_variants(pw));
            out.extend(secret_variants(&archway_data_core::pyfmt::py_unquote(pw)));
        }
    };
    if let Some(rest) = dsn.split_once("://").map(|(_, r)| r) {
        if let Some((userinfo, _)) = rest.split(['/', '?']).next().unwrap_or("").rsplit_once('@')
            && let Some((_, password)) = userinfo.split_once(':')
        {
            add(password);
        }
        if let Some((_, q)) = rest.split_once('?') {
            for pair in q.split('&') {
                if let Some(("password", v)) = pair.split_once('=') {
                    add(v);
                }
            }
        }
    }
    out.into_iter().collect()
}

/// DuckDB → Postgres column type.
fn pg_type(col: &SourceColumn) -> Result<String> {
    let t = col.duckdb_type.to_ascii_uppercase();
    let mapped = match t.as_str() {
        "BOOLEAN" => "boolean".to_string(),
        "TINYINT" | "SMALLINT" | "UTINYINT" => "smallint".into(),
        "INTEGER" | "USMALLINT" => "integer".into(),
        "BIGINT" | "UINTEGER" => "bigint".into(),
        "UBIGINT" => "numeric(20,0)".into(),
        // Signed 128-bit: up to 39 decimal digits (|-2^127| = 1.7e38).
        "HUGEINT" => "numeric(39,0)".into(),
        "UHUGEINT" => "numeric(39,0)".into(),
        "FLOAT" | "REAL" => "real".into(),
        "DOUBLE" => "double precision".into(),
        "VARCHAR" => "text".into(),
        "JSON" => "jsonb".into(),
        "DATE" => "date".into(),
        "TIME" => "time".into(),
        "TIMESTAMP" | "TIMESTAMP_S" | "TIMESTAMP_MS" | "TIMESTAMP_NS" => "timestamp".into(),
        "TIMESTAMP WITH TIME ZONE" => "timestamptz".into(),
        "BLOB" => "bytea".into(),
        "UUID" => "uuid".into(),
        "INTERVAL" => "interval".into(),
        other if other.starts_with("DECIMAL(") && other.ends_with(')') => {
            let inner = &other["DECIMAL(".len()..other.len() - 1];
            if inner.split(',').all(|p| p.trim().parse::<u8>().is_ok()) {
                format!("numeric({})", inner.replace(' ', ""))
            } else {
                return Err(unsupported(col));
            }
        }
        _ => return Err(unsupported(col)),
    };
    Ok(mapped)
}

/// Normalise a `format_type` spelling to the form [`pg_type`] produces.
fn normalize_pg_type(t: &str) -> String {
    let t = t.trim().to_ascii_lowercase();
    let t = match t.as_str() {
        "timestamp without time zone" => "timestamp".to_string(),
        "timestamp with time zone" => "timestamptz".to_string(),
        "time without time zone" => "time".to_string(),
        "int4" | "int" => "integer".to_string(),
        "int8" => "bigint".to_string(),
        "int2" => "smallint".to_string(),
        "float4" => "real".to_string(),
        "float8" => "double precision".to_string(),
        "bool" => "boolean".to_string(),
        _ => t,
    };
    t.replace(", ", ",")
}

fn unsupported(col: &SourceColumn) -> DestinationError {
    DestinationError::Unsupported(format!(
        "column {} has DuckDB type {} with no Postgres mapping",
        col.name, col.duckdb_type
    ))
}

/// The final, staging and backup names of one table in one publish run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresTableNames {
    /// Final table.
    pub table: String,
    /// Run-scoped staging table (`<table>__as_<token>`).
    pub stage: String,
    /// Run-scoped backup of the previous table during a replace (`<table>__ao_<token>`).
    pub backup: String,
}

impl PostgresTableNames {
    /// Names for `table` in publish `publish_id`; every identifier must fit 63 bytes.
    pub fn new(table: &str, publish_id: &str) -> Result<Self> {
        require_identifier("table name", table)?;
        let token = publish_token(publish_id);
        let names = PostgresTableNames {
            table: table.to_string(),
            stage: format!("{table}__as_{token}"),
            backup: format!("{table}__ao_{token}"),
        };
        for n in [&names.table, &names.stage, &names.backup] {
            if n.len() > MAX_IDENTIFIER_BYTES {
                return Err(DestinationError::InvalidConfig(format!(
                    "table {table}: generated identifier {n} exceeds Postgres' {MAX_IDENTIFIER_BYTES}-byte limit"
                )));
            }
        }
        Ok(names)
    }
}

/// Destination columns for a source table.
pub fn plan_columns(table: &SourceTable) -> Result<Vec<PostgresColumn>> {
    table
        .columns
        .iter()
        .map(|c| {
            Ok(PostgresColumn {
                name: c.name.clone(),
                pg_type: pg_type(c)?,
                nullable: c.nullable,
            })
        })
        .collect()
}

/// Deterministic DDL for one table's staging load (no `DROP`: the run-scoped staging name
/// was verified absent; `CREATE TABLE` fails rather than reuse anything).
pub fn plan_staging_ddl(
    schema: &str,
    names: &PostgresTableNames,
    columns: &[PostgresColumn],
) -> Result<Vec<PostgresStatement>> {
    require_identifier("schema", schema)?;
    let cols = columns
        .iter()
        .map(|c| {
            format!(
                "{} {}{}",
                quote_ident(&c.name),
                c.pg_type,
                if c.nullable { "" } else { " NOT NULL" }
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(vec![PostgresStatement::new(
        format!(
            "CREATE TABLE {}.{} ({cols})",
            quote_ident(schema),
            quote_ident(&names.stage)
        ),
        PostgresOp::CreateTable {
            schema: schema.into(),
            table: names.stage.clone(),
            columns: columns.to_vec(),
        },
    )])
}

/// Deterministic swap of the verified staging table into place. `target_exists` comes from
/// the pre-DDL table listing; only this run's staging / backup tables are ever dropped.
pub fn plan_swap(
    schema: &str,
    names: &PostgresTableNames,
    columns: &[String],
    mode: WriteMode,
    target_exists: bool,
) -> Vec<PostgresStatement> {
    let (qs, qt, qstage, qold) = (
        quote_ident(schema),
        quote_ident(&names.table),
        quote_ident(&names.stage),
        quote_ident(&names.backup),
    );
    let s = || schema.to_string();
    match mode {
        WriteMode::Replace => {
            let mut out = Vec::new();
            if target_exists {
                out.push(PostgresStatement::new(
                    format!("ALTER TABLE {qs}.{qt} RENAME TO {qold}"),
                    PostgresOp::RenameTable {
                        schema: s(),
                        from: names.table.clone(),
                        to: names.backup.clone(),
                    },
                ));
            }
            out.push(PostgresStatement::new(
                format!("ALTER TABLE {qs}.{qstage} RENAME TO {qt}"),
                PostgresOp::RenameTable {
                    schema: s(),
                    from: names.stage.clone(),
                    to: names.table.clone(),
                },
            ));
            if target_exists {
                out.push(PostgresStatement::new(
                    format!("DROP TABLE {qs}.{qold}"),
                    PostgresOp::DropTable {
                        schema: s(),
                        table: names.backup.clone(),
                    },
                ));
            }
            out
        }
        WriteMode::Append => {
            let mut out = Vec::new();
            if !target_exists {
                out.push(PostgresStatement::new(
                    format!("CREATE TABLE {qs}.{qt} (LIKE {qs}.{qstage} INCLUDING ALL)"),
                    PostgresOp::CreateTableLike {
                        schema: s(),
                        table: names.table.clone(),
                        like: names.stage.clone(),
                    },
                ));
            }
            let list = columns
                .iter()
                .map(|c| quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            out.push(PostgresStatement::new(
                format!("INSERT INTO {qs}.{qt} ({list}) SELECT {list} FROM {qs}.{qstage}"),
                PostgresOp::InsertSelect {
                    schema: s(),
                    table: names.table.clone(),
                    from: names.stage.clone(),
                    columns: columns.to_vec(),
                },
            ));
            out.push(PostgresStatement::new(
                format!("DROP TABLE {qs}.{qstage}"),
                PostgresOp::DropTable {
                    schema: s(),
                    table: names.stage.clone(),
                },
            ));
            out
        }
    }
}

fn journal_ddl(schema: &str) -> PostgresStatement {
    // `request_fingerprint` / `outcome` are nullable so a freshly created journal and a
    // migrated legacy one share one layout; publishes always write both, and a row
    // lacking them is refused on replay.
    PostgresStatement::new(
        format!(
            "CREATE TABLE IF NOT EXISTS {}.{} (publish_id text PRIMARY KEY, connector text NOT NULL, \
             table_count integer NOT NULL, committed_at timestamptz NOT NULL, \
             request_fingerprint text, outcome jsonb)",
            quote_ident(schema),
            quote_ident(JOURNAL_TABLE)
        ),
        PostgresOp::CreateJournal {
            schema: schema.into(),
        },
    )
}

/// Fail closed unless `value` is a safe identifier PostgreSQL keeps whole. Past
/// `NAMEDATALEN - 1` bytes the server truncates silently, so a long compatibility schema
/// could name, and drop views in, a different schema.
fn require_pg_identifier(field: &str, value: &str) -> Result<()> {
    require_identifier(field, value)?;
    if value.len() > MAX_IDENTIFIER_BYTES {
        return Err(DestinationError::InvalidConfig(format!(
            "{field} exceeds Postgres' 63-byte identifier limit"
        )));
    }
    Ok(())
}

/// A view left from an earlier compatibility plan would pin the renamed backup table and
/// make its `DROP TABLE` fail, directly or through another compatibility view (such as
/// `inventory_quantity` reading `inventory_level`). This one query finds every plain view
/// in the dedicated `view_schema` that reads a replaced table at any depth, with each
/// stale view it reads. `UNION` visits each view once, so a wide or diamond-shaped view
/// graph costs O(V + E) with no depth cap. A user view elsewhere still blocks the swap
/// rather than disappear.
pub fn plan_stale_compat_view_query(
    view_schema: &str,
    schema: &str,
    tables: &[String],
) -> Result<Option<PostgresStatement>> {
    require_pg_identifier("compat view schema", view_schema)?;
    require_pg_identifier("schema", schema)?;
    let mut names = Vec::with_capacity(tables.len());
    for table in tables {
        require_pg_identifier("table name", table)?;
        names.push(quote_literal(table));
    }
    if view_schema == schema || tables.is_empty() {
        return Ok(None);
    }
    let sql = format!(
        "WITH RECURSIVE compat_edges(parent_oid, child_oid) AS ( \
         SELECT DISTINCT d.refobjid, r.ev_class FROM pg_depend d \
         JOIN pg_rewrite r ON r.oid = d.objid \
         JOIN pg_class vc ON vc.oid = r.ev_class \
         JOIN pg_namespace vn ON vn.oid = vc.relnamespace \
         WHERE d.classid = 'pg_rewrite'::regclass AND d.refclassid = 'pg_class'::regclass \
         AND d.refobjid <> r.ev_class AND vc.relkind = 'v' AND vn.nspname = {views}), \
         reachable(oid) AS ( \
         SELECT e.child_oid FROM compat_edges e \
         JOIN pg_class t ON t.oid = e.parent_oid \
         JOIN pg_namespace tn ON tn.oid = t.relnamespace \
         WHERE tn.nspname = {schema} AND t.relname IN ({tables}) \
         UNION \
         SELECT e.child_oid FROM reachable r JOIN compat_edges e ON e.parent_oid = r.oid) \
         SELECT vc.relname::text, pc.relname::text FROM reachable r \
         JOIN pg_class vc ON vc.oid = r.oid \
         LEFT JOIN compat_edges e ON e.child_oid = r.oid \
         AND e.parent_oid IN (SELECT oid FROM reachable) \
         LEFT JOIN pg_class pc ON pc.oid = e.parent_oid \
         ORDER BY 1, 2",
        views = quote_literal(view_schema),
        schema = quote_literal(schema),
        tables = names.join(", "),
    );
    Ok(Some(PostgresStatement::new(
        sql,
        PostgresOp::FindStaleCompatViews {
            view_schema: view_schema.into(),
            schema: schema.into(),
            tables: tables.to_vec(),
        },
    )))
}

/// Kahn's sort over `(view, stale view it reads)` rows: a view is dropped only once every
/// view reading it is gone, ties broken by name, so `DROP VIEW` never needs `CASCADE`.
pub fn stale_compat_view_drop_order(edges: &[(String, Option<String>)]) -> Result<Vec<String>> {
    let views: BTreeSet<&str> = edges.iter().map(|(view, _)| view.as_str()).collect();
    let mut readers: BTreeMap<&str, usize> = views.iter().map(|view| (*view, 0)).collect();
    let mut reads: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (view, parent) in edges {
        let Some(parent) = parent.as_deref() else {
            continue;
        };
        if parent != view
            && views.contains(parent)
            && reads.entry(view.as_str()).or_default().insert(parent)
            && let Some(count) = readers.get_mut(parent)
        {
            *count += 1;
        }
    }
    let mut ready: BTreeSet<&str> = readers
        .iter()
        .filter(|(_, count)| **count == 0)
        .map(|(view, _)| *view)
        .collect();
    let mut order = Vec::with_capacity(views.len());
    while let Some(view) = ready.pop_first() {
        order.push(view.to_owned());
        for parent in reads.get(view).into_iter().flatten() {
            if let Some(count) = readers.get_mut(parent) {
                *count -= 1;
                if *count == 0 {
                    ready.insert(parent);
                }
            }
        }
    }
    if order.len() != views.len() {
        return Err(DestinationError::Unsupported(
            "compat view dependencies form a cycle".into(),
        ));
    }
    Ok(order)
}

/// One PostgreSQL token. Whitespace and comments are dropped.
#[derive(Debug, PartialEq, Eq)]
enum PgToken {
    /// Unquoted word, ASCII-lowercased as PostgreSQL folds it.
    Word(String),
    /// `"..."` identifier, exactly as named.
    Quoted(String),
    /// A string literal of any kind, or a dollar-quoted body.
    Literal,
    /// A number or `$n` parameter.
    Number,
    /// Any other single character, `;` included.
    Punct(char),
}

/// `scan.l`'s `space`: exactly these six ASCII bytes. U+00A0 and other Unicode spaces
/// are identifier bytes to PostgreSQL, not whitespace.
fn pg_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0B' | '\x0C')
}

/// `scan.l`'s `ident_start`: `[A-Za-z\200-\377_]`. Every byte of a non-ASCII character
/// is in `\200-\377`, so the whole character belongs to the identifier.
fn pg_ident_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_' || !c.is_ascii()
}

fn pg_ident_char(c: char) -> bool {
    pg_ident_start(c) || c.is_ascii_digit() || c == '$'
}

fn dollar_tag_char(c: char) -> bool {
    pg_ident_start(c) || c.is_ascii_digit()
}

/// Index just past the quote closing a string literal whose body starts at `i`. A plain
/// string refuses backslashes: with `standard_conforming_strings = off` the server would
/// read `'a\''` as one string and everything after it as more SQL.
fn pg_string_end(
    c: &[char],
    mut i: usize,
    escapes: bool,
) -> std::result::Result<usize, &'static str> {
    loop {
        match (c.get(i), c.get(i + 1)) {
            (Some('\''), Some('\'')) => i += 2,
            (Some('\''), _) => return Ok(i + 1),
            (Some('\\'), Some(_)) if escapes => i += 2,
            (Some('\\'), _) if !escapes => return Err("backslash in a standard string"),
            (Some(_), _) => i += 1,
            (None, _) => return Err("unterminated string"),
        }
    }
}

/// Tokenize `sql` as PostgreSQL's lexer does, so no quote, comment or dollar tag can hide
/// a `;` from the statement checks.
fn lex_pg(sql: &str) -> std::result::Result<Vec<PgToken>, &'static str> {
    let c: Vec<char> = sql.chars().collect();
    let at = |i: usize| c.get(i).copied();
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(ch) = at(i) {
        let next = at(i + 1);
        if pg_space(ch) {
            i += 1;
        } else if ch == '-' && next == Some('-') {
            while at(i).is_some_and(|c| c != '\n' && c != '\r') {
                i += 1;
            }
        } else if ch == '/' && next == Some('*') {
            let mut depth = 0usize;
            loop {
                match (at(i), at(i + 1)) {
                    (Some('/'), Some('*')) => {
                        depth += 1;
                        i += 2;
                    }
                    (Some('*'), Some('/')) => {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    }
                    (Some(_), _) => i += 1,
                    (None, _) => return Err("unterminated comment"),
                }
            }
        } else if matches!(ch, 'u' | 'U')
            && next == Some('&')
            && matches!(at(i + 2), Some('\'' | '"'))
        {
            return Err("Unicode escapes are refused");
        } else if matches!(ch, 'e' | 'E') && next == Some('\'') {
            i = pg_string_end(&c, i + 2, true)?;
            out.push(PgToken::Literal);
        } else if ch == '\'' {
            i = pg_string_end(&c, i + 1, false)?;
            out.push(PgToken::Literal);
        } else if ch == '"' {
            let mut name = String::new();
            i += 1;
            loop {
                match (at(i), at(i + 1)) {
                    (Some('"'), Some('"')) => {
                        name.push('"');
                        i += 2;
                    }
                    (Some('"'), _) => {
                        i += 1;
                        break;
                    }
                    (Some(c), _) => {
                        name.push(c);
                        i += 1;
                    }
                    (None, _) => return Err("unterminated quoted identifier"),
                }
            }
            if name.is_empty() {
                return Err("empty quoted identifier");
            }
            out.push(PgToken::Quoted(name));
        } else if ch == '$' && next.is_some_and(|c| c.is_ascii_digit()) {
            i += 1;
            while at(i).is_some_and(|c| c.is_ascii_digit()) {
                i += 1;
            }
            out.push(PgToken::Number);
        } else if ch == '$' {
            let mut j = i + 1;
            if at(j).is_some_and(pg_ident_start) {
                while at(j).is_some_and(dollar_tag_char) {
                    j += 1;
                }
            }
            if at(j) != Some('$') {
                return Err("stray $");
            }
            let tag = &c[i..=j];
            let body = j + 1;
            let end = (body..=c.len().saturating_sub(tag.len()))
                .find(|&k| c[k..k + tag.len()] == *tag)
                .ok_or("unterminated dollar-quoted string")?;
            i = end + tag.len();
            out.push(PgToken::Literal);
        } else if pg_ident_start(ch) {
            let start = i;
            while at(i).is_some_and(pg_ident_char) {
                i += 1;
            }
            let word: String = c[start..i].iter().collect();
            out.push(PgToken::Word(word.to_ascii_lowercase()));
        } else if ch.is_ascii_digit() || (ch == '.' && next.is_some_and(|c| c.is_ascii_digit())) {
            while at(i).is_some_and(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_') {
                i += 1;
            }
            out.push(PgToken::Number);
        } else {
            out.push(PgToken::Punct(ch));
            i += 1;
        }
    }
    Ok(out)
}

/// Which list of a [`CompatViewsPlan`] a statement came from.
#[derive(Clone, Copy)]
enum CompatKind {
    Schema,
    Drop,
    Create,
}

const COMPAT_SHAPE: &str = "compat view statements must be CREATE SCHEMA [IF NOT EXISTS] <schema>, \
     DROP VIEW [IF EXISTS] <schema>.<view> [RESTRICT] or CREATE [OR REPLACE] VIEW <schema>.<view> AS <query>";

struct CompatTokens {
    tokens: Vec<PgToken>,
    pos: usize,
}

impl CompatTokens {
    fn keyword(&mut self, word: &str) -> bool {
        let matched = matches!(self.tokens.get(self.pos), Some(PgToken::Word(w)) if w == word);
        self.pos += usize::from(matched);
        matched
    }

    fn ident(&mut self) -> Option<String> {
        let name = match self.tokens.get(self.pos)? {
            PgToken::Word(w) | PgToken::Quoted(w) => w.clone(),
            _ => return None,
        };
        self.pos += 1;
        Some(name)
    }

    fn qualified(&mut self) -> Option<[String; 2]> {
        let schema = self.ident()?;
        if self.tokens.get(self.pos) != Some(&PgToken::Punct('.')) {
            return None;
        }
        self.pos += 1;
        Some([schema, self.ident()?])
    }

    fn done(&self) -> bool {
        self.pos == self.tokens.len()
    }
}

/// Check one compatibility statement and return the view it drops or creates. It must be
/// exactly one statement of its list's shape, naming only `view_schema` and names
/// PostgreSQL keeps whole, because `batch_execute` runs every `;`-separated statement and
/// `CREATE SCHEMA` accepts embedded `CREATE VIEW`, `CREATE TABLE` and `GRANT`.
fn compat_statement_target(sql: &str, kind: CompatKind, view_schema: &str) -> Result<String> {
    let shape = || DestinationError::InvalidConfig(COMPAT_SHAPE.into());
    let mut tokens = lex_pg(sql).map_err(|reason| {
        DestinationError::InvalidConfig(format!(
            "compat view statements must be plain PostgreSQL DDL ({reason})"
        ))
    })?;
    if let Some(end) = tokens.iter().position(|t| *t == PgToken::Punct(';')) {
        if end + 1 != tokens.len() {
            return Err(DestinationError::InvalidConfig(
                "compat view statements must be single statements".into(),
            ));
        }
        tokens.pop();
    }
    let mut s = CompatTokens { tokens, pos: 0 };
    let names = match kind {
        CompatKind::Schema => {
            if !(s.keyword("create") && s.keyword("schema")) {
                return Err(shape());
            }
            if s.keyword("if") && !(s.keyword("not") && s.keyword("exists")) {
                return Err(shape());
            }
            let schema = s.ident().ok_or_else(shape)?;
            [schema.clone(), schema]
        }
        CompatKind::Drop => {
            if !(s.keyword("drop") && s.keyword("view")) {
                return Err(shape());
            }
            if s.keyword("if") && !s.keyword("exists") {
                return Err(shape());
            }
            let names = s.qualified().ok_or_else(shape)?;
            s.keyword("restrict");
            names
        }
        CompatKind::Create => {
            if !s.keyword("create") || (s.keyword("or") && !s.keyword("replace")) {
                return Err(shape());
            }
            if !s.keyword("view") {
                return Err(shape());
            }
            let names = s.qualified().ok_or_else(shape)?;
            if !s.keyword("as") {
                return Err(shape());
            }
            let query = matches!(
                s.tokens.get(s.pos),
                Some(PgToken::Word(w)) if matches!(w.as_str(), "select" | "with" | "values" | "table")
            ) || s.tokens.get(s.pos) == Some(&PgToken::Punct('('));
            if !query {
                return Err(shape());
            }
            s.pos = s.tokens.len();
            names
        }
    };
    if !s.done() {
        return Err(shape());
    }
    if names.iter().any(|name| name.len() > MAX_IDENTIFIER_BYTES) {
        return Err(DestinationError::InvalidConfig(
            "compat view identifier exceeds Postgres' 63-byte identifier limit".into(),
        ));
    }
    let [schema, view] = names;
    if schema != view_schema {
        return Err(DestinationError::InvalidConfig(
            "compat view statements must name only the compat view schema".into(),
        ));
    }
    Ok(view)
}

/// `CompatViewsPlan` is public and carries caller-written SQL. Every statement is checked
/// before any SQL runs: a second statement, an embedded schema element, another schema,
/// or a name PostgreSQL would truncate to a different object is refused outright. So is
/// a blank or comment-only entry. Only a zero-view cleanup plan may leave
/// `schema_statement` empty, and `view_count` must count the `CREATE VIEW` statements.
fn require_compat_view_statements(plan: &CompatViewsPlan) -> Result<()> {
    let schema = if plan.schema_statement.is_empty() {
        &[][..]
    } else {
        std::slice::from_ref(&plan.schema_statement)
    };
    let lists = [
        (CompatKind::Schema, schema),
        (CompatKind::Drop, plan.drop_statements.as_slice()),
        (CompatKind::Create, plan.create_statements.as_slice()),
    ];
    for (kind, statements) in lists {
        for sql in statements {
            compat_statement_target(sql, kind, &plan.view_schema)?;
        }
    }
    if plan.view_count != plan.create_statements.len() {
        return Err(DestinationError::InvalidConfig(
            "compat view_count must equal the number of CREATE VIEW statements".into(),
        ));
    }
    if schema.is_empty() && !plan.create_statements.is_empty() {
        return Err(DestinationError::InvalidConfig(
            "compat view plans that create views must carry a CREATE SCHEMA statement".into(),
        ));
    }
    Ok(())
}

/// The plan's `CREATE SCHEMA`, skipped when no view remains to live in it.
fn compat_schema_ddl(plan: &CompatViewsPlan) -> impl Iterator<Item = &String> {
    (plan.view_count > 0)
        .then_some(&plan.schema_statement)
        .into_iter()
}

fn apply_compat_views<'a>(
    transport: &mut dyn PostgresTransport,
    schema: &str,
    count: usize,
    statements: impl IntoIterator<Item = &'a String>,
) -> Result<()> {
    for sql in statements {
        let stmt = PostgresStatement::new(
            sql,
            PostgresOp::ApplyCompatViews {
                schema: schema.to_owned(),
                count,
            },
        );
        transport
            .execute_batch(&[stmt])
            .map_err(tx_err("apply_compat_views"))?;
    }
    Ok(())
}

fn journal_migration(schema: &str) -> PostgresStatement {
    PostgresStatement::new(
        format!(
            "ALTER TABLE {}.{} ADD COLUMN request_fingerprint text, ADD COLUMN outcome jsonb",
            quote_ident(schema),
            quote_ident(JOURNAL_TABLE)
        ),
        PostgresOp::MigrateJournal {
            schema: schema.into(),
        },
    )
}

/// Bring the journal to the current layout: a legacy four-column journal is migrated
/// explicitly; any other layout is refused.
fn ensure_journal_layout(transport: &mut dyn PostgresTransport, schema: &str) -> Result<()> {
    let columns: Vec<String> = transport
        .table_columns(schema, JOURNAL_TABLE)
        .map_err(tx_err("journal_columns"))?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    if columns == JOURNAL_COLUMNS {
        return Ok(());
    }
    if columns == JOURNAL_COLUMNS_LEGACY {
        return transport
            .execute_batch(&[journal_migration(schema)])
            .map_err(tx_err("journal_migrate"));
    }
    Err(DestinationError::Catalog(format!(
        "publish journal {schema}.{JOURNAL_TABLE} has an unrecognised column layout; refusing to publish"
    )))
}

fn journal_insert(
    schema: &str,
    publish_id: &str,
    connector: &str,
    table_count: u64,
    request_fingerprint: &str,
    outcome: &str,
) -> PostgresStatement {
    PostgresStatement::new(
        format!(
            "INSERT INTO {}.{} (publish_id, connector, table_count, committed_at, request_fingerprint, outcome) \
             VALUES ({}, {}, {table_count}, now(), {}, {}::jsonb)",
            quote_ident(schema),
            quote_ident(JOURNAL_TABLE),
            quote_literal(publish_id),
            quote_literal(connector),
            quote_literal(request_fingerprint),
            quote_literal(outcome)
        ),
        PostgresOp::JournalInsert {
            schema: schema.into(),
            publish_id: publish_id.into(),
            connector: connector.into(),
            table_count,
            request_fingerprint: request_fingerprint.into(),
            outcome: outcome.into(),
        },
    )
}

/// Fold rows into a table content digest (identical in the pre-pass and the stream).
fn hash_rows(hasher: &mut Sha256, rows: &[TextRow]) -> Result<()> {
    for row in rows {
        hasher.update(
            serde_json::to_vec(row)
                .map_err(|_| DestinationError::Io("cannot encode row".into()))?,
        );
        hasher.update(b"\n");
    }
    Ok(())
}

fn sql_value(cell: Option<&String>) -> Result<String> {
    match cell {
        None => Ok("NULL".into()),
        Some(v) if v.contains('\0') => Err(DestinationError::Unsupported(
            "Postgres text cannot contain NUL bytes".into(),
        )),
        Some(v) => Ok(quote_literal(v)),
    }
}

/// One `INSERT` for a batch of rows into the staging table.
fn insert_statement(
    schema: &str,
    stage: &str,
    columns: &[String],
    rows: Vec<Vec<Option<String>>>,
) -> Result<PostgresStatement> {
    let cols = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let values = rows
        .iter()
        .map(|row| {
            Ok(format!(
                "({})",
                row.iter()
                    .map(|c| sql_value(c.as_ref()))
                    .collect::<Result<Vec<_>>>()?
                    .join(", ")
            ))
        })
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let sql = format!(
        "INSERT INTO {}.{} ({cols}) VALUES {values}",
        quote_ident(schema),
        quote_ident(stage)
    );
    Ok(PostgresStatement::new(
        sql,
        PostgresOp::Insert {
            schema: schema.into(),
            table: stage.into(),
            columns: columns.to_vec(),
            rows: RowBatch(rows),
        },
    ))
}

struct TablePlan<'a> {
    table: &'a SourceTable,
    names: PostgresTableNames,
    columns: Vec<PostgresColumn>,
    /// Rows in the pinned snapshot (pre-pass).
    rows: u64,
    /// Hex content digest of the pinned snapshot (pre-pass).
    content_sha256: String,
}

/// Resolve the PostgreSQL table schema without opening a connection.
pub fn target_schema(schema_prefix: &str, connector_name: &str) -> Result<String> {
    require_identifier("connector_name", connector_name)?;
    let schema = format!("{schema_prefix}_{connector_name}").to_ascii_lowercase();
    require_identifier("schema", &schema)?;
    if schema.len() > MAX_IDENTIFIER_BYTES {
        return Err(DestinationError::InvalidConfig(
            "target schema exceeds Postgres' 63-byte identifier limit".into(),
        ));
    }
    Ok(schema)
}

impl PostgresDestination {
    /// Build from a manifest `postgres` destination, the scoped environment and an
    /// optional transport (without one the backend is `PreflightOnly`).
    pub fn from_spec(
        spec: &DestinationSpec,
        env: &BTreeMap<String, String>,
        transport: Option<Box<dyn PostgresTransport>>,
    ) -> Result<Self> {
        let DestinationSpec::Postgres {
            dsn_env,
            schema_prefix,
        } = spec
        else {
            return Err(DestinationError::InvalidConfig(format!(
                "expected a postgres destination, got {}",
                spec.kind()
            )));
        };
        Ok(PostgresDestination {
            dsn_env: dsn_env.clone(),
            schema_prefix: schema_prefix.clone(),
            dsn: env.get(dsn_env).cloned(),
            transport,
            last_verification: None,
        })
    }

    /// Secret strings to scrub from anything this destination surfaces.
    pub fn secrets(&self) -> Vec<String> {
        self.dsn.as_deref().map(dsn_secrets).unwrap_or_default()
    }

    /// Target schema for a connector: `{schema_prefix}_{connector}` (lowercase, ≤ 63 bytes).
    pub fn target_schema(&self, connector_name: &str) -> Result<String> {
        target_schema(&self.schema_prefix, connector_name)
    }

    fn publish_inner(
        &mut self,
        req: &DestinationPublishRequest,
        progress: &mut PublishProgress,
    ) -> Result<DestinationPublishReceipt> {
        let started = Instant::now();
        req.validate()?;
        let schema = self.target_schema(&req.connector_name)?;
        let pinned = req.pin_source()?;
        let tables = inspect_source(pinned.path(), &req.source_schema, req.tables.as_deref())?;
        // Names, types and the source content digests are settled before any transport
        // call: invalid input fails closed early, and the request fingerprint is known
        // before a replay decision so a mismatched replay writes nothing.
        let mut plans = Vec::with_capacity(tables.len());
        for table in &tables {
            if table.name == JOURNAL_TABLE {
                return Err(DestinationError::InvalidConfig(format!(
                    "table name {JOURNAL_TABLE} is reserved"
                )));
            }
            let names = PostgresTableNames::new(&table.name, &req.publish_id)?;
            let columns = plan_columns(table)?;
            let mut hasher = Sha256::new();
            let rows = for_each_text_batch(
                pinned.path(),
                &req.source_schema,
                table,
                INSERT_BATCH_ROWS,
                |batch| hash_rows(&mut hasher, &batch),
            )?;
            plans.push(TablePlan {
                table,
                names,
                columns,
                rows,
                content_sha256: hex(&hasher.finalize()),
            });
        }
        let mut generated = BTreeSet::new();
        let finals: BTreeSet<&str> = plans.iter().map(|p| p.names.table.as_str()).collect();
        for p in &plans {
            for n in [&p.names.stage, &p.names.backup] {
                if finals.contains(n.as_str()) || !generated.insert(n.clone()) || n == JOURNAL_TABLE
                {
                    return Err(DestinationError::InvalidConfig(format!(
                        "generated name {n} collides with another table in the batch"
                    )));
                }
            }
        }
        let fingerprint = request_fingerprint(
            req.write_mode,
            &plans
                .iter()
                .map(|p| FingerprintTable {
                    name: &p.table.name,
                    columns: &p.table.columns,
                    row_count: p.rows,
                    content_sha256: &p.content_sha256,
                })
                .collect::<Vec<_>>(),
        );
        progress.plan(plans.iter().map(|p| p.table.name.as_str()));
        let transport = self
            .transport
            .as_mut()
            .ok_or_else(|| DestinationError::TransportUnavailable("postgres".into()))?;
        let mut receipt =
            DestinationPublishReceipt::new("postgres", req, format!("pg-{}", req.publish_id));
        // A dedicated compatibility schema is reconciled even when no view remains, so
        // views from an earlier plan cannot pin the tables this publish replaces.
        let compat = req
            .compat_views
            .as_ref()
            .filter(|plan| plan.view_count > 0 || plan.view_schema != schema);
        if let Some(plan) = compat {
            require_pg_identifier("compat view schema", &plan.view_schema)?;
        }
        if let Some(plan) = &req.compat_views {
            require_compat_view_statements(plan)?;
        }
        let run = |transport: &mut Box<dyn PostgresTransport>,
                   receipt: &mut DestinationPublishReceipt|
         -> Result<()> {
            transport
                .execute_batch(&[
                    PostgresStatement::new("BEGIN", PostgresOp::Begin),
                    PostgresStatement::new(
                        format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(&schema)),
                        PostgresOp::CreateSchema {
                            schema: schema.clone(),
                        },
                    ),
                    journal_ddl(&schema),
                ])
                .map_err(tx_err("begin"))?;
            ensure_journal_layout(transport.as_mut(), &schema)?;
            if let Some(entry) = transport
                .journal_entry(&schema, &req.publish_id)
                .map_err(tx_err("journal_lookup"))?
            {
                verify_replay(&req.publish_id, &fingerprint, entry)?.apply_to(receipt);
                receipt.replayed = true;
                receipt.warnings.push(
                    "Tables already committed for this publish_id. Returning the original table metrics.".into(),
                );
                if let Some(plan) = compat {
                    apply_compat_views(
                        transport.as_mut(),
                        &plan.view_schema,
                        plan.view_count,
                        compat_schema_ddl(plan)
                            .chain(&plan.drop_statements)
                            .chain(&plan.create_statements),
                    )?;
                }
                return Ok(());
            }
            let existing = transport
                .list_tables(&schema)
                .map_err(tx_err("list_tables"))?;
            for p in &plans {
                for n in [&p.names.stage, &p.names.backup] {
                    if existing.contains(n) {
                        return Err(DestinationError::InvalidConfig(format!(
                            "generated name {n} collides with an existing table in schema {schema}; refusing to touch it"
                        )));
                    }
                }
                if req.write_mode == WriteMode::Append && existing.contains(&p.names.table) {
                    let got = transport
                        .table_columns(&schema, &p.names.table)
                        .map_err(tx_err("table_columns"))?;
                    let have: BTreeMap<String, String> = got
                        .into_iter()
                        .map(|(n, t)| (n, normalize_pg_type(&t)))
                        .collect();
                    let want: BTreeMap<String, String> = p
                        .columns
                        .iter()
                        .map(|c| (c.name.clone(), normalize_pg_type(&c.pg_type)))
                        .collect();
                    if have != want {
                        return Err(DestinationError::Unsupported(format!(
                            "destination table {schema}.{} columns/types differ from the source; refusing to append",
                            p.names.table
                        )));
                    }
                }
            }
            for p in &plans {
                transport
                    .execute_batch(&plan_staging_ddl(&schema, &p.names, &p.columns)?)
                    .map_err(tx_err("create_staging"))?;
                let names: Vec<String> = p.columns.iter().map(|c| c.name.clone()).collect();
                let mut hasher = Sha256::new();
                let mut bytes = 0u64;
                let streamed = for_each_text_batch(
                    pinned.path(),
                    &req.source_schema,
                    p.table,
                    INSERT_BATCH_ROWS,
                    |batch| {
                        hash_rows(&mut hasher, &batch)?;
                        let stmt = insert_statement(&schema, &p.names.stage, &names, batch)?;
                        bytes += stmt.sql.len() as u64;
                        transport
                            .execute_batch(std::slice::from_ref(&stmt))
                            .map_err(tx_err("insert"))
                    },
                )?;
                let got = transport
                    .table_row_count(&schema, &p.names.stage)
                    .map_err(tx_err("row_count"))?;
                if got != streamed {
                    return Err(DestinationError::Parity(format!(
                        "staging table for {} has {got} rows, expected {streamed}",
                        p.table.name
                    )));
                }
                let digest = hex(&hasher.finalize());
                if streamed != p.rows || digest != p.content_sha256 {
                    return Err(DestinationError::Parity(format!(
                        "streamed content of {} differs from the pinned snapshot pre-pass",
                        p.table.name
                    )));
                }
                receipt.tables_published.push(p.table.name.clone());
                receipt.rows_exported += streamed;
                receipt.bytes_written += bytes;
                receipt
                    .checksums
                    .insert(format!("{schema}.{}", p.table.name), digest);
            }
            // PostgreSQL keeps views bound to the renamed backup until they are dropped.
            // Stale views go first, deepest first: a removed `inventory_quantity` that reads
            // the kept `inventory_level` would otherwise make the plan's own drop fail.
            if let Some(plan) = compat {
                let replaced: Vec<String> = plans
                    .iter()
                    .filter(|p| {
                        req.write_mode == WriteMode::Replace && existing.contains(&p.names.table)
                    })
                    .map(|p| p.names.table.clone())
                    .collect();
                let mut dropped_stale = BTreeSet::new();
                if let Some(query) =
                    plan_stale_compat_view_query(&plan.view_schema, &schema, &replaced)?
                {
                    let edges = transport
                        .stale_compat_views(&query)
                        .map_err(tx_err("find_stale_compat_views"))?;
                    let drops: Vec<PostgresStatement> = stale_compat_view_drop_order(&edges)?
                        .into_iter()
                        .map(|view| {
                            let sql = format!(
                                "DROP VIEW IF EXISTS {}.{}",
                                quote_ident(&plan.view_schema),
                                quote_ident(&view)
                            );
                            dropped_stale.insert(view.clone());
                            let op = PostgresOp::DropStaleCompatView {
                                view_schema: plan.view_schema.clone(),
                                view,
                            };
                            PostgresStatement::new(sql, op)
                        })
                        .collect();
                    if !drops.is_empty() {
                        transport
                            .execute_batch(&drops)
                            .map_err(tx_err("drop_stale_compat_views"))?;
                    }
                }
                // A plain `DROP VIEW` of a view the sweep already dropped would fail.
                let drops = plan.drop_statements.iter().filter(|sql| {
                    compat_statement_target(sql, CompatKind::Drop, &plan.view_schema)
                        .map_or(true, |view| !dropped_stale.contains(&view))
                });
                apply_compat_views(transport.as_mut(), &plan.view_schema, 0, drops)?;
            }
            for p in &plans {
                let names: Vec<String> = p.columns.iter().map(|c| c.name.clone()).collect();
                let swap = plan_swap(
                    &schema,
                    &p.names,
                    &names,
                    req.write_mode,
                    existing.contains(&p.names.table),
                );
                transport.execute_batch(&swap).map_err(tx_err("swap"))?;
            }
            if let Some(plan) = compat {
                let creates = compat_schema_ddl(plan).chain(&plan.create_statements);
                apply_compat_views(
                    transport.as_mut(),
                    &plan.view_schema,
                    plan.view_count,
                    creates,
                )?;
            }
            for p in &plans {
                receipt
                    .table_outcomes
                    .insert(p.table.name.clone(), "committed".into());
            }
            let outcome = serde_json::to_string(&CommittedOutcome::of(receipt))
                .map_err(|_| DestinationError::Io("cannot encode publish outcome".into()))?;
            transport
                .execute_batch(&[journal_insert(
                    &schema,
                    &req.publish_id,
                    &req.connector_name,
                    plans.len() as u64,
                    &fingerprint,
                    &outcome,
                )])
                .map_err(tx_err("journal_insert"))?;
            Ok(())
        };
        let result = run(transport, &mut receipt);
        if receipt.replayed {
            // An earlier publish with this ID committed the tables.
            progress.all_visible();
        }
        if result.is_err() || (receipt.replayed && compat.is_none()) {
            let _ = transport
                .execute_batch(&[PostgresStatement::new("ROLLBACK", PostgresOp::Rollback)]);
            result?;
        } else {
            let replayed = receipt.replayed;
            transport
                .execute_batch(&[PostgresStatement::new("COMMIT", PostgresOp::Commit)])
                .map_err(|_| {
                    if replayed {
                        // The journal already proves the tables; only the view replay is unknown.
                        progress.views_uncertain();
                    } else {
                        for table in progress.planned().to_vec() {
                            progress.uncertain(&table);
                        }
                    }
                    DestinationError::CommitUncertain {
                        publish_id: req.publish_id.clone(),
                    }
                })?;
            progress.all_visible();
            if let Some(plan) = compat {
                receipt.compat_views_applied = plan.view_count;
            }
        }
        receipt.wall_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(receipt)
    }
}

impl DestinationBackend for PostgresDestination {
    fn kind(&self) -> &'static str {
        "postgres"
    }

    fn capability(&self) -> DestinationCapability {
        if self.transport.is_some() {
            DestinationCapability::ActiveWithTransport
        } else {
            DestinationCapability::PreflightOnly
        }
    }

    fn preflight(&self) -> Result<()> {
        require_identifier("destination.schema_prefix", &self.schema_prefix)?;
        let mut env = BTreeMap::new();
        if let Some(d) = &self.dsn {
            env.insert(self.dsn_env.clone(), d.clone());
        }
        let dsn = require_env(&env, &self.dsn_env)?;
        validate_postgres_dsn(&self.dsn_env, dsn).map_err(|e| e.scrub(&self.secrets()))
    }

    fn publish(
        &mut self,
        request: &DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt> {
        self.preflight()?;
        if self.transport.is_none() {
            return Err(DestinationError::TransportUnavailable("postgres".into()));
        }
        let mut progress = PublishProgress::default();
        let mut result = self.publish_inner(request, &mut progress);
        let mut verification = settle_verification("postgres", &progress, &mut result);
        let secrets = self.secrets();
        verification.scrub(&secrets);
        self.last_verification = Some(verification);
        result.map_err(|e| e.scrub(&secrets))
    }

    fn post_publish_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}

// ---------------------------------------------------------------- in-memory simulator

/// In-memory table state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MemoryTable {
    /// `(name, type)` in physical order.
    pub columns: Vec<(String, String)>,
    /// Rows in physical column order.
    pub rows: Vec<Vec<Option<String>>>,
}

impl MemoryTable {
    /// Row count.
    pub fn row_count(&self) -> u64 {
        self.rows.len() as u64
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JournalLayout {
    Legacy,
    Current,
}

impl JournalLayout {
    fn columns(self) -> Vec<(String, String)> {
        let names: &[&str] = match self {
            JournalLayout::Legacy => &JOURNAL_COLUMNS_LEGACY,
            JournalLayout::Current => &JOURNAL_COLUMNS,
        };
        names
            .iter()
            .map(|n| {
                let ty = match *n {
                    "table_count" => "integer",
                    "committed_at" => "timestamp with time zone",
                    "outcome" => "jsonb",
                    _ => "text",
                };
                (n.to_string(), ty.to_string())
            })
            .collect()
    }
}

#[derive(Debug, Clone, Default)]
struct MemoryDb {
    schemas: BTreeSet<String>,
    compat_views: Vec<PostgresStatement>,
    stale_views: Vec<(String, Option<String>)>,
    tables: BTreeMap<(String, String), MemoryTable>,
    journal_layouts: BTreeMap<String, JournalLayout>,
    journal: BTreeMap<(String, String), JournalEntry>,
}

#[derive(Debug, Default)]
struct MemoryState {
    committed: MemoryDb,
    tx: Option<MemoryDb>,
    insert_count: usize,
    fail_on_insert: Option<(usize, TransportErrorCode)>,
    lose_commit_ack: bool,
    executed: Vec<String>,
    created: Vec<String>,
}

/// Offline transactional Postgres simulator. Clone handles share state, so tests keep
/// one handle for inspection after moving another into the destination.
#[derive(Debug, Clone, Default)]
pub struct InMemoryPostgresTransport {
    state: Arc<Mutex<MemoryState>>,
}

impl InMemoryPostgresTransport {
    /// Fresh empty database.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, MemoryState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Fail the `n`th (1-based, cumulative) `INSERT` as a driver would with `raw_driver_text`
    /// (classified into a code, then discarded).
    pub fn fail_on_insert(&self, n: usize, raw_driver_text: impl Into<String>) {
        let mut s = self.lock();
        s.insert_count = 0;
        s.fail_on_insert = Some((n, TransportError::from_driver(&raw_driver_text.into()).code));
    }

    /// Apply the next `COMMIT` but report its acknowledgement as lost.
    pub fn lose_next_commit_ack(&self) {
        self.lock().lose_commit_ack = true;
    }

    /// Clear any injected failure.
    pub fn clear_failure(&self) {
        let mut s = self.lock();
        s.fail_on_insert = None;
        s.lose_commit_ack = false;
    }

    /// Create a committed table directly (simulates pre-existing user tables).
    pub fn seed_table(
        &self,
        schema: &str,
        table: &str,
        columns: &[(&str, &str)],
        rows: Vec<Vec<Option<String>>>,
    ) {
        let mut s = self.lock();
        s.committed.schemas.insert(schema.into());
        s.committed.tables.insert(
            (schema.into(), table.into()),
            MemoryTable {
                columns: columns
                    .iter()
                    .map(|(n, t)| (n.to_string(), t.to_string()))
                    .collect(),
                rows,
            },
        );
    }

    /// Committed tables.
    pub fn committed_tables(&self) -> BTreeMap<(String, String), MemoryTable> {
        self.lock().committed.tables.clone()
    }

    /// Committed schemas.
    pub fn committed_schemas(&self) -> BTreeSet<String> {
        self.lock().committed.schemas.clone()
    }

    /// Seed stale compatibility views as `(view, stale view it reads)` rows, returned by
    /// the next [`PostgresTransport::stale_compat_views`] query until each is dropped.
    pub fn seed_stale_compat_views(&self, edges: &[(&str, Option<&str>)]) {
        self.lock().committed.stale_views = edges
            .iter()
            .map(|(view, parent)| ((*view).to_owned(), parent.map(str::to_owned)))
            .collect();
    }

    /// Compatibility DDL in commit order, including schema creation.
    pub fn committed_compat_views(&self) -> Vec<PostgresStatement> {
        self.lock().committed.compat_views.clone()
    }

    /// Create a committed journal in the legacy four-column layout holding `publish_id`
    /// (simulates a journal written before request fingerprints existed).
    pub fn seed_legacy_journal(&self, schema: &str, publish_id: &str) {
        let mut s = self.lock();
        s.committed.schemas.insert(schema.into());
        s.committed
            .journal_layouts
            .insert(schema.into(), JournalLayout::Legacy);
        s.committed.journal.insert(
            (schema.into(), publish_id.into()),
            JournalEntry {
                request_fingerprint: None,
                outcome: None,
            },
        );
    }

    /// Committed journal row for `publish_id` in `schema`.
    pub fn committed_journal_entry(&self, schema: &str, publish_id: &str) -> Option<JournalEntry> {
        self.lock()
            .committed
            .journal
            .get(&(schema.to_string(), publish_id.to_string()))
            .cloned()
    }

    /// Committed journal publish ids per schema.
    pub fn journal(&self, schema: &str) -> Vec<String> {
        self.lock()
            .committed
            .journal
            .keys()
            .filter(|(s, _)| s == schema)
            .map(|(_, id)| id.clone())
            .collect()
    }

    /// Whether a transaction is open.
    pub fn in_transaction(&self) -> bool {
        self.lock().tx.is_some()
    }

    /// SQL verbs executed so far (first word of each statement; never row data).
    pub fn executed_verbs(&self) -> Vec<String> {
        self.lock().executed.clone()
    }

    /// Every table name passed to `CREATE TABLE` so far.
    pub fn created_tables(&self) -> Vec<String> {
        self.lock().created.clone()
    }
}

fn apply(db: &mut MemoryDb, stmt: &PostgresStatement, created: &mut Vec<String>) -> TResult<()> {
    let err = |code| Err(TransportError::new(code));
    let key = |s: &str, t: &str| (s.to_string(), t.to_string());
    match &stmt.op {
        PostgresOp::Begin | PostgresOp::Commit | PostgresOp::Rollback => Ok(()),
        PostgresOp::CreateSchema { schema } => {
            db.schemas.insert(schema.clone());
            Ok(())
        }
        PostgresOp::ApplyCompatViews { schema, count } => {
            if *count > 0 {
                db.schemas.insert(schema.clone());
            }
            db.compat_views.push(stmt.clone());
            Ok(())
        }
        PostgresOp::FindStaleCompatViews { .. } => {
            db.compat_views.push(stmt.clone());
            Ok(())
        }
        PostgresOp::DropStaleCompatView { view, .. } => {
            db.stale_views.retain(|(stale, _)| stale != view);
            db.compat_views.push(stmt.clone());
            Ok(())
        }
        PostgresOp::CreateJournal { schema } => {
            if !db.schemas.contains(schema) {
                return err(TransportErrorCode::TableNotFound);
            }
            db.journal_layouts
                .entry(schema.clone())
                .or_insert(JournalLayout::Current);
            Ok(())
        }
        PostgresOp::MigrateJournal { schema } => match db.journal_layouts.get_mut(schema) {
            Some(layout @ JournalLayout::Legacy) => {
                *layout = JournalLayout::Current;
                Ok(())
            }
            // `ADD COLUMN` of an existing column / missing table.
            Some(JournalLayout::Current) => err(TransportErrorCode::ConstraintViolation),
            None => err(TransportErrorCode::TableNotFound),
        },
        PostgresOp::CreateTable {
            schema,
            table,
            columns,
        } => {
            if !db.schemas.contains(schema) {
                return err(TransportErrorCode::TableNotFound);
            }
            if db.tables.contains_key(&key(schema, table)) {
                return err(TransportErrorCode::ConstraintViolation);
            }
            created.push(table.clone());
            db.tables.insert(
                key(schema, table),
                MemoryTable {
                    columns: columns
                        .iter()
                        .map(|c| (c.name.clone(), c.pg_type.clone()))
                        .collect(),
                    rows: vec![],
                },
            );
            Ok(())
        }
        PostgresOp::CreateTableLike {
            schema,
            table,
            like,
        } => {
            if db.tables.contains_key(&key(schema, table)) {
                return err(TransportErrorCode::ConstraintViolation);
            }
            let cols = match db.tables.get(&key(schema, like)) {
                Some(t) => t.columns.clone(),
                None => return err(TransportErrorCode::TableNotFound),
            };
            created.push(table.clone());
            db.tables.insert(
                key(schema, table),
                MemoryTable {
                    columns: cols,
                    rows: vec![],
                },
            );
            Ok(())
        }
        PostgresOp::DropTable { schema, table } => match db.tables.remove(&key(schema, table)) {
            Some(_) => Ok(()),
            None => err(TransportErrorCode::TableNotFound),
        },
        PostgresOp::Insert {
            schema,
            table,
            columns,
            rows,
        } => {
            let Some(t) = db.tables.get_mut(&key(schema, table)) else {
                return err(TransportErrorCode::TableNotFound);
            };
            for row in &rows.0 {
                let mut phys = vec![None; t.columns.len()];
                for (c, v) in columns.iter().zip(row) {
                    let Some(i) = t.columns.iter().position(|(n, _)| n == c) else {
                        return err(TransportErrorCode::TableNotFound);
                    };
                    phys[i] = v.clone();
                }
                t.rows.push(phys);
            }
            Ok(())
        }
        PostgresOp::InsertSelect {
            schema,
            table,
            from,
            columns,
        } => {
            // Positional semantics of `INSERT INTO t (list) SELECT list FROM s`: the i-th
            // selected source column feeds the i-th listed target column.
            let Some(src) = db.tables.get(&key(schema, from)).cloned() else {
                return err(TransportErrorCode::TableNotFound);
            };
            let Some(dst) = db.tables.get_mut(&key(schema, table)) else {
                return err(TransportErrorCode::TableNotFound);
            };
            let mut src_idx = Vec::new();
            let mut dst_idx = Vec::new();
            for c in columns {
                match (
                    src.columns.iter().position(|(n, _)| n == c),
                    dst.columns.iter().position(|(n, _)| n == c),
                ) {
                    (Some(s), Some(d)) => {
                        src_idx.push(s);
                        dst_idx.push(d);
                    }
                    _ => return err(TransportErrorCode::TableNotFound),
                }
            }
            for row in &src.rows {
                let mut phys = vec![None; dst.columns.len()];
                for (s, d) in src_idx.iter().zip(&dst_idx) {
                    phys[*d] = row[*s].clone();
                }
                dst.rows.push(phys);
            }
            Ok(())
        }
        PostgresOp::RenameTable { schema, from, to } => {
            if db.tables.contains_key(&key(schema, to)) {
                return err(TransportErrorCode::ConstraintViolation);
            }
            match db.tables.remove(&key(schema, from)) {
                Some(t) => {
                    db.tables.insert(key(schema, to), t);
                    Ok(())
                }
                None => err(TransportErrorCode::TableNotFound),
            }
        }
        PostgresOp::JournalInsert {
            schema,
            publish_id,
            request_fingerprint,
            outcome,
            ..
        } => {
            // A legacy journal lacks the columns this insert names.
            if db.journal_layouts.get(schema) != Some(&JournalLayout::Current) {
                return err(TransportErrorCode::TableNotFound);
            }
            let k = key(schema, publish_id);
            if db.journal.contains_key(&k) {
                return err(TransportErrorCode::ConstraintViolation);
            }
            db.journal.insert(
                k,
                JournalEntry {
                    request_fingerprint: Some(request_fingerprint.clone()),
                    outcome: Some(outcome.clone()),
                },
            );
            Ok(())
        }
    }
}

impl PostgresTransport for InMemoryPostgresTransport {
    fn execute_batch(&mut self, statements: &[PostgresStatement]) -> TResult<()> {
        let mut s = self.lock();
        for st in statements {
            s.executed
                .push(st.sql.split_whitespace().next().unwrap_or("").to_string());
            match &st.op {
                PostgresOp::Begin => {
                    if s.tx.is_some() {
                        return Err(TransportError::new(TransportErrorCode::InvalidResponse));
                    }
                    s.tx = Some(s.committed.clone());
                }
                PostgresOp::Commit => {
                    let tx =
                        s.tx.take()
                            .ok_or(TransportError::new(TransportErrorCode::InvalidResponse))?;
                    s.committed = tx;
                    if std::mem::take(&mut s.lose_commit_ack) {
                        return Err(TransportError::new(TransportErrorCode::ConnectionFailed));
                    }
                }
                PostgresOp::Rollback => {
                    s.tx = None;
                }
                op => {
                    if let PostgresOp::Insert { .. } = op {
                        s.insert_count += 1;
                        if let Some((n, code)) = s.fail_on_insert
                            && s.insert_count == n
                        {
                            return Err(TransportError::new(code));
                        }
                    }
                    let state = &mut *s;
                    let db = state.tx.as_mut().unwrap_or(&mut state.committed);
                    apply(db, st, &mut state.created)?;
                }
            }
        }
        Ok(())
    }

    fn table_row_count(&mut self, schema: &str, table: &str) -> TResult<u64> {
        let s = self.lock();
        let db = s.tx.as_ref().unwrap_or(&s.committed);
        db.tables
            .get(&(schema.to_string(), table.to_string()))
            .map(MemoryTable::row_count)
            .ok_or(TransportError::new(TransportErrorCode::TableNotFound))
    }

    fn list_tables(&mut self, schema: &str) -> TResult<BTreeSet<String>> {
        let s = self.lock();
        let db = s.tx.as_ref().unwrap_or(&s.committed);
        let mut out: BTreeSet<String> = db
            .tables
            .keys()
            .filter(|(sc, _)| sc == schema)
            .map(|(_, t)| t.clone())
            .collect();
        out.insert(JOURNAL_TABLE.to_string());
        Ok(out)
    }

    fn table_columns(&mut self, schema: &str, table: &str) -> TResult<Vec<(String, String)>> {
        let s = self.lock();
        let db = s.tx.as_ref().unwrap_or(&s.committed);
        if table == JOURNAL_TABLE {
            return db
                .journal_layouts
                .get(schema)
                .map(|l| l.columns())
                .ok_or(TransportError::new(TransportErrorCode::TableNotFound));
        }
        db.tables
            .get(&(schema.to_string(), table.to_string()))
            .map(|t| t.columns.clone())
            .ok_or(TransportError::new(TransportErrorCode::TableNotFound))
    }

    fn journal_entry(&mut self, schema: &str, publish_id: &str) -> TResult<Option<JournalEntry>> {
        let s = self.lock();
        let db = s.tx.as_ref().unwrap_or(&s.committed);
        Ok(db
            .journal
            .get(&(schema.to_string(), publish_id.to_string()))
            .cloned())
    }

    fn stale_compat_views(
        &mut self,
        query: &PostgresStatement,
    ) -> TResult<Vec<(String, Option<String>)>> {
        let mut s = self.lock();
        let db =
            s.tx.as_mut()
                .ok_or(TransportError::new(TransportErrorCode::InvalidResponse))?;
        db.compat_views.push(query.clone());
        Ok(db.stale_views.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compat_view_statements_keep_every_name_within_63_bytes() {
        // An empty `drop` or `create` leaves that list empty.
        let plan = |schema: &str, view_schema: &str, drop: &str, create: &str| {
            let list = |sql: &str| -> Vec<String> {
                Some(sql)
                    .filter(|s| !s.is_empty())
                    .map(Into::into)
                    .into_iter()
                    .collect()
            };
            CompatViewsPlan {
                view_schema: view_schema.into(),
                schema_statement: schema.into(),
                drop_statements: list(drop),
                create_statements: list(create),
                view_count: usize::from(!create.is_empty()),
            }
        };
        let fits = "v".repeat(63);
        let long = "v".repeat(64);
        // Two-byte characters: 32 of them are 64 bytes even though only 32 characters.
        let wide = "é".repeat(32);
        let quoted_quote = format!("{}\"\"", "v".repeat(62));
        for ok in [
            plan(
                "CREATE SCHEMA IF NOT EXISTS shop_fivetran",
                "shop_fivetran",
                "DROP VIEW IF EXISTS shop_fivetran.orders",
                "CREATE VIEW shop_fivetran.orders AS SELECT 1",
            ),
            plan(
                &format!(r#"create schema "{fits}";"#),
                &fits,
                &format!(r#"DROP VIEW "{fits}".{fits} RESTRICT ; -- done"#),
                &format!(r#"CREATE OR REPLACE VIEW "{fits}"."{quoted_quote}" AS SELECT 1;"#),
            ),
            plan(
                r#"CREATE SCHEMA "Shop""#,
                "Shop",
                r#"drop view "Shop"."Orders""#,
                "CREATE VIEW \"Shop\".v AS SELECT ';', $x$;$x$, E'\\';', /* ; /* ; */ */ \"a;b\" -- ;\n FROM t",
            ),
        ] {
            require_compat_view_statements(&ok).unwrap();
        }
        for name in [long.clone(), format!(r#""{long}""#), format!(r#""{wide}""#)] {
            for bad in [
                plan(&format!("CREATE SCHEMA {name}"), "s", "", ""),
                plan(&format!("CREATE SCHEMA IF NOT EXISTS {name}"), "s", "", ""),
                plan("", "s", &format!("DROP VIEW IF EXISTS s.{name}"), ""),
                plan("", "s", "", &format!("CREATE VIEW s.{name} AS SELECT 1")),
                plan(
                    "",
                    "s",
                    "",
                    &format!("CREATE OR REPLACE VIEW {name}.v AS SELECT 1"),
                ),
            ] {
                let err = require_compat_view_statements(&bad).unwrap_err();
                assert!(
                    matches!(&err, DestinationError::InvalidConfig(m) if m.contains("63-byte")),
                    "{name}: {err:?}"
                );
            }
        }
        for (schema, drop, create) in [
            ("CREATE SCHEMA s; DROP TABLE t", "", ""),
            ("CREATE SCHEMA s CREATE VIEW v AS SELECT 1", "", ""),
            ("CREATE SCHEMA s GRANT SELECT ON TABLES TO public", "", ""),
            ("CREATE SCHEMA s AUTHORIZATION bob", "", ""),
            ("CREATE SCHEMA other", "", ""),
            ("", "DROP VIEW s.a, s.b", ""),
            ("", "DROP VIEW s.a CASCADE", ""),
            ("", "DROP VIEW a", ""),
            ("", "DROP VIEW other.a", ""),
            ("", "DROP VIEW s.a; DROP TABLE t", ""),
            ("", "DROP TABLE s.orders", ""),
            ("", "CREATE VIEW s.v AS SELECT 1", ""),
            ("", "", "DROP VIEW s.v"),
            ("", "", "CREATE VIEW s.v AS SELECT 1; DROP TABLE t"),
            ("", "", "CREATE VIEW s.v AS SELECT 1;;"),
            (
                "",
                "",
                "CREATE VIEW s.v AS SELECT $$;$$; GRANT ALL ON t TO public",
            ),
            ("", "", "CREATE TEMP VIEW s.v AS SELECT 1"),
            ("", "", "CREATE VIEW s.v (n) AS SELECT 1"),
            ("", "", "CREATE VIEW s.v AS"),
            ("", "", "CREATE VIEW v AS SELECT 1"),
            ("", "", "CREATE OR VIEW s.v AS SELECT 1"),
            ("", "", "CREATE TABLE s.t (id int)"),
            ("", "", r#"CREATE VIEW s.U&"d\0061t" AS SELECT 1"#),
            ("", "", r#"CREATE VIEW s.v AS SELECT u&'\0061'"#),
            ("", "", r#"CREATE VIEW "s"."unterminated AS SELECT 1"#),
            (
                "",
                "",
                r#"CREATE VIEW s.v AS SELECT 'a\'' ; DROP TABLE t; --'"#,
            ),
            ("", "", "CREATE VIEW s.v AS SELECT 1 /* unterminated"),
            ("", "", "CREATE VIEW s.v AS SELECT $tag$ unterminated $x$"),
            ("", "", "GRANT SELECT ON s.v TO public"),
            ("CREATE SCHEMA s", "", "CREATE VIEW s.v AS 42"),
            ("CREATE SCHEMA s", "", "CREATE VIEW s.v AS s.t"),
            ("CREATE SCHEMA s", "", "CREATE VIEW s.v AS ;"),
        ] {
            let err = require_compat_view_statements(&plan(schema, "s", drop, create)).unwrap_err();
            assert!(
                matches!(&err, DestinationError::InvalidConfig(m) if m.contains("must")),
                "{schema} {drop} {create}: {err:?}"
            );
        }
    }

    #[test]
    fn compat_plans_refuse_blank_entries_and_non_query_bodies() {
        let base = CompatViewsPlan {
            view_schema: "s".into(),
            schema_statement: "CREATE SCHEMA IF NOT EXISTS s".into(),
            drop_statements: vec!["DROP VIEW IF EXISTS s.v".into()],
            create_statements: vec!["CREATE VIEW s.v AS SELECT 1".into()],
            view_count: 1,
        };
        require_compat_view_statements(&base).unwrap();
        for body in [
            "(SELECT 1)",
            "WITH cte AS (SELECT 1) SELECT * FROM cte",
            "VALUES (1)",
            "TABLE s.t",
            "select 1",
        ] {
            let ok = CompatViewsPlan {
                create_statements: vec![format!("CREATE VIEW s.v AS {body}")],
                ..base.clone()
            };
            require_compat_view_statements(&ok).unwrap();
        }
        // A zero-view cleanup plan may omit the schema statement.
        require_compat_view_statements(&CompatViewsPlan {
            schema_statement: String::new(),
            create_statements: vec![],
            view_count: 0,
            ..base.clone()
        })
        .unwrap();
        let mut bad = Vec::new();
        for blank in ["", "   ", "\t\n", "-- comment", "/* c */", "\u{a0}"] {
            bad.push(CompatViewsPlan {
                create_statements: vec![blank.into()],
                ..base.clone()
            });
            bad.push(CompatViewsPlan {
                drop_statements: vec![blank.into()],
                ..base.clone()
            });
            if !blank.is_empty() {
                bad.push(CompatViewsPlan {
                    schema_statement: blank.into(),
                    ..base.clone()
                });
            }
        }
        bad.push(CompatViewsPlan {
            schema_statement: String::new(),
            ..base.clone()
        });
        bad.push(CompatViewsPlan {
            view_count: 2,
            ..base.clone()
        });
        bad.push(CompatViewsPlan {
            view_count: 0,
            ..base.clone()
        });
        for plan in bad {
            let err = require_compat_view_statements(&plan).unwrap_err();
            assert!(
                matches!(&err, DestinationError::InvalidConfig(m) if m.contains("must")),
                "{plan:?}: {err:?}"
            );
        }
    }

    #[test]
    fn lexer_uses_scan_l_whitespace_and_identifier_bytes() {
        // U+00A0 is two identifier bytes to PostgreSQL, never whitespace.
        let nbsp = format!("\u{a0}{}", "v".repeat(62));
        assert_eq!(nbsp.len(), 64);
        assert_eq!(
            lex_pg(&format!("a{nbsp}")).unwrap(),
            [PgToken::Word(format!("a{nbsp}"))]
        );
        assert_eq!(
            lex_pg("a \t\n\r\x0B\x0Cb").unwrap(),
            [PgToken::Word("a".into()), PgToken::Word("b".into())]
        );
        assert_eq!(
            lex_pg("\u{2003}x").unwrap(),
            [PgToken::Word("\u{2003}x".into())]
        );
        let v62 = "v".repeat(62);
        for (schema, view_schema, drop, create) in [
            (
                format!("CREATE SCHEMA {nbsp}"),
                v62.clone(),
                String::new(),
                String::new(),
            ),
            (
                String::new(),
                "s".into(),
                format!("DROP VIEW s.{nbsp}"),
                String::new(),
            ),
            (
                "CREATE SCHEMA s".into(),
                "s".into(),
                String::new(),
                format!("CREATE VIEW s.{nbsp} AS SELECT 1"),
            ),
            (
                String::new(),
                v62.clone(),
                format!("DROP VIEW {nbsp}.v"),
                String::new(),
            ),
        ] {
            let plan = CompatViewsPlan {
                view_schema,
                schema_statement: schema,
                view_count: usize::from(!create.is_empty()),
                drop_statements: Some(drop).filter(|s| !s.is_empty()).into_iter().collect(),
                create_statements: Some(create).filter(|s| !s.is_empty()).into_iter().collect(),
            };
            let err = require_compat_view_statements(&plan).unwrap_err();
            assert!(
                matches!(&err, DestinationError::InvalidConfig(m) if m.contains("63-byte")),
                "{plan:?}: {err:?}"
            );
        }
    }

    #[test]
    fn lexer_hides_no_semicolon_inside_quotes_comments_or_dollar_tags() {
        let semicolons = |sql: &str| {
            lex_pg(sql)
                .unwrap()
                .iter()
                .filter(|t| **t == PgToken::Punct(';'))
                .count()
        };
        assert_eq!(semicolons("SELECT 'it''s;' , \"a\"\";\""), 0);
        assert_eq!(semicolons("SELECT E'\\'; x' , $a$ $b$;$b$ ; $a$"), 0);
        assert_eq!(semicolons("SELECT /* a /* ; */ ; */ 1 -- ;\n"), 0);
        assert_eq!(semicolons("SELECT $1, a$b; SELECT 2"), 1);
        assert_eq!(
            lex_pg(r#"SELECT Foo, "Foo""#).unwrap()[1..],
            [
                PgToken::Word("foo".into()),
                PgToken::Punct(','),
                PgToken::Quoted("Foo".into())
            ]
        );
    }

    #[test]
    fn stale_views_drop_after_every_view_that_reads_them() {
        let edge = |v: &str, p: Option<&str>| (v.to_owned(), p.map(str::to_owned));
        // base <- left, right <- top (a diamond), plus an unrelated leaf and a self row.
        let edges = [
            edge("base", None),
            edge("left", Some("base")),
            edge("right", Some("base")),
            edge("top", Some("left")),
            edge("top", Some("right")),
            edge("top", Some("right")),
            edge("alone", None),
            edge("alone", Some("alone")),
            edge("left", Some("not_stale")),
        ];
        assert_eq!(
            stale_compat_view_drop_order(&edges).unwrap(),
            ["alone", "top", "left", "right", "base"]
        );
        let cycle = [edge("a", Some("b")), edge("b", Some("a"))];
        assert!(stale_compat_view_drop_order(&cycle).is_err());
        assert!(stale_compat_view_drop_order(&[]).unwrap().is_empty());
    }

    #[test]
    fn dsn_validation_and_secrets() {
        for ok in [
            "postgresql://u:p@db.example.invalid:5432/x?sslmode=require",
            "postgres:///analytics?host=/var/run/postgresql",
            "postgres://u@[::1]:5432/x",
            "postgres://h1:5432,h2:5433/x",
        ] {
            validate_postgres_dsn("E", ok).unwrap();
        }
        for bad in [
            "postgres:///x?host=",
            "postgres:///x",
            "postgres://u:p@/x",
            "postgres://h:99999/x",
            "postgres://h:abc/x",
            "postgres://h/x?novalue",
            "postgres://h/x#frag",
            "postgres://[zz/x",
            "postgres://h1,,h2/x",
        ] {
            assert!(validate_postgres_dsn("E", bad).is_err(), "{bad}");
        }
        let secrets = dsn_secrets("postgres://h/x?user=u&password=s3cretpw&sslmode=require");
        assert!(secrets.contains(&"s3cretpw".to_string()));
    }

    #[test]
    fn dsn_validation_is_strict_about_hosts_and_ports() {
        for ok in [
            "postgres://[::1]/db",
            "postgres://u@[::1]:5432/db",
            "postgres://[2001:db8::1]:65535,[::ffff:10.0.0.1]/db",
            "postgres:///db?host=/var/run/postgresql",
            "postgres:///db?host=%2Fvar%2Frun%2Fpostgresql&port=5433",
            "postgres://%2Fvar%2Frun%2Fpostgresql/db",
            "postgres://db.example.invalid/db",
            "postgres://db-1.example.invalid:1/db",
            "postgres://10.0.0.1:5432/db",
            "postgres:///db?host=h1,h2&port=5432,5433",
            "postgres:///db?host=h1,h2&port=5432",
            "postgres:///db?host=[::1]",
            "postgres:///db?host=::1",
            "postgres:///db?hostaddr=10.0.0.1,::1&port=5432",
            "postgres://h/db?sslmode=require&port=6543",
        ] {
            assert!(validate_postgres_dsn("E", ok).is_ok(), "{ok}");
        }
        for bad in [
            "postgres://[abc]/db",
            "postgres://[]/db",
            "postgres://[::1/db",
            "postgres://[::1]x/db",
            "postgres://[::1]:0/db",
            "postgres://::1/db",
            "postgres://h:0/db",
            "postgres://h:70000/db",
            "postgres://h:65536/db",
            "postgres://h:+5432/db",
            "postgres://h:/db",
            "postgres://h:5432:1/db",
            "postgres://:5432/db",
            "postgres://h..x/db",
            "postgres://h/db?port=abc",
            "postgres://h/db?port=0",
            "postgres://h/db?port=",
            "postgres://h/db?port=5432,",
            "postgres://h/db?port=1&port=2",
            "postgres:///db?host=",
            "postgres:///db?host=[zz]",
            "postgres:///db?host=[::1",
            "postgres:///db?host=h1,,h2",
            "postgres:///db?host=zz:zz",
            "postgres:///db?host=a&host=b",
            "postgres:///db?host=h1,h2&port=1,2,3",
            "postgres:///db?hostaddr=not-an-ip",
            "postgres:///db?hostaddr=",
            "postgres:///db?host=h1,h2&hostaddr=10.0.0.1",
            "postgres:///db?host=%00x",
        ] {
            let err = validate_postgres_dsn("PG_DSN", bad).unwrap_err();
            assert!(matches!(err, DestinationError::InvalidConfig(_)), "{bad}");
            let text = err.to_string();
            assert!(text.contains("PG_DSN"), "{bad}: {text}");
            assert!(
                !text.contains("postgres://") && !text.contains("db?"),
                "{bad}: {text}"
            );
        }
    }

    #[test]
    fn hugeint_maps_to_39_digits() {
        let c = SourceColumn {
            name: "h".into(),
            duckdb_type: "HUGEINT".into(),
            nullable: true,
        };
        assert_eq!(pg_type(&c).unwrap(), "numeric(39,0)");
    }
}
