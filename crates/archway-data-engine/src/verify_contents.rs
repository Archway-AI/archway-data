//! Read-only destination-content verification (`archway.content-verification/1`).
//!
//! Each connector's raw DuckDB is opened `READ_ONLY` with external access and extension
//! autoloading disabled, pinned by file digest and metadata before and after, and never
//! written. Every row is hashed inside DuckDB; only row-hash digests, counts and exact
//! money totals leave it, so the receipt carries no customer values or raw keys.

use crate::shadow_diff::{file_digest, verify_snapshot};
use crate::{EngineError, check_source, ident, valid_identifier, wal_path};
use archway_data_core::pyfmt::hex_lower;
use archway_data_core::trusted_system_root;
use duckdb::{AccessMode, Config, Connection, params};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

pub const CONTENT_VERIFICATION_SCHEMA: &str = "archway.content-verification/1";

/// Column names summed as money when they hold a numeric type or numeric text.
pub const MONEY_COLUMNS: &[&str] = &[
    "total_price",
    "subtotal_price",
    "net_sales",
    "gross_sales",
    "total_refunded",
    "amount",
    "spend",
    "spend_micro",
    "cost_micros",
    "fee",
    "net",
    "value",
    "price",
    "total_discounts",
    "total_tax",
];

const CURRENCY_COLUMNS: &[&str] = &["currency", "currency_code", "presentment_currency"];
const SCD2_COLUMNS: [&str; 3] = ["_fivetran_active", "_fivetran_start", "_fivetran_end"];
const NUMERIC_TYPES: &[&str] = &[
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "UHUGEINT",
    "FLOAT",
    "DOUBLE",
    "REAL",
];

/// One connector to verify. `primary_keys` maps lower-case table names to their declared
/// key columns; tables without an entry fall back to the loader's `_archway_pk` column.
#[derive(Debug, Clone, Default)]
pub struct ContentTarget {
    pub connector: String,
    pub provider: String,
    pub dataset_name: String,
    pub db_path: PathBuf,
    pub primary_keys: BTreeMap<String, Vec<String>>,
    pub generation_sha256: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ContentVerificationReport {
    pub schema: &'static str,
    pub status: &'static str,
    pub connectors: Vec<ConnectorContentReport>,
}

#[derive(Debug, Serialize)]
pub struct ConnectorContentReport {
    pub connector: String,
    pub provider: String,
    pub dataset_name: String,
    pub db_sha256: String,
    pub generation_sha256: Option<String>,
    /// Whether the file still matches the latest generation the ledger recorded.
    pub generation_matches: Option<bool>,
    pub status: &'static str,
    pub tables: Vec<TableContentReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<&'static str>,
}

#[derive(Debug, Default, Serialize)]
pub struct TableContentReport {
    pub table: String,
    pub status: &'static str,
    pub row_count: i64,
    pub primary_key_columns: Vec<String>,
    /// `spec` (declared), `archway_pk` (loader key column) or `none`.
    pub primary_key_source: &'static str,
    /// Rows beyond the first per key (0 means unique). `None` without a usable key.
    pub duplicate_pk_rows: Option<i64>,
    pub null_pk_rows: Option<i64>,
    pub content_sha256: String,
    /// Set only for tables carrying the Fivetran history-mode columns.
    pub scd2_multiple_active_rows: Option<i64>,
    pub scd2_overlap_rows: Option<i64>,
    pub monetary_totals: Vec<MonetaryTotal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct MonetaryTotal {
    pub column: String,
    /// ISO code, `UNSCOPED` without a currency column, `UNKNOWN` for NULL and
    /// `INVALID` for a value that is not three upper-case letters.
    pub currency: String,
    /// Exact `DECIMAL(38,4)` sum of the values that parse as numbers.
    pub total: String,
    pub non_null_count: i64,
    /// Non-null values excluded from `total` because they are not numbers (or overflow).
    pub non_numeric_count: i64,
}

type Columns = Vec<(String, String)>;

fn open(path: &std::path::Path) -> Result<Connection, EngineError> {
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)?
        .enable_external_access(false)?
        .enable_autoload_extension(false)?
        .threads(1)?
        .with("autoinstall_known_extensions", "false")?
        .with("allow_persistent_secrets", "false")?
        .with("allow_community_extensions", "false")?
        .with("lock_configuration", "true")?;
    Ok(Connection::open_with_flags(path, config)?)
}

fn user_tables(db: &Connection, schema: &str) -> Result<Vec<String>, EngineError> {
    let mut stmt = db.prepare(
        "SELECT table_name FROM information_schema.tables
         WHERE table_catalog = current_database() AND table_schema = ?
           AND table_type = 'BASE TABLE'
         ORDER BY table_name",
    )?;
    let names = stmt
        .query_map(params![schema], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(names
        .into_iter()
        .filter(|n| !n.starts_with("_archway_") && !n.starts_with("_dlt_"))
        .collect())
}

fn table_columns(db: &Connection, schema: &str, table: &str) -> Result<Columns, EngineError> {
    let mut stmt = db.prepare(
        "SELECT column_name, data_type FROM information_schema.columns
         WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ?
         ORDER BY ordinal_position",
    )?;
    Ok(stmt
        .query_map(params![schema, table], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<Vec<_>, _>>()?)
}

fn find<'c>(columns: &'c Columns, name: &str) -> Option<&'c (String, String)> {
    columns.iter().find(|(c, _)| c.eq_ignore_ascii_case(name))
}

fn numeric(data_type: &str) -> bool {
    data_type.starts_with("DECIMAL") || NUMERIC_TYPES.contains(&data_type)
}

/// Declared key (all columns present), else the loader key, else none.
fn resolve_key(
    declared: Option<&Vec<String>>,
    columns: &Columns,
) -> Result<(Vec<String>, &'static str), &'static str> {
    if let Some(keys) = declared.filter(|k| !k.is_empty()) {
        let mut resolved = Vec::with_capacity(keys.len());
        for key in keys {
            let (name, _) = find(columns, key).ok_or("declared primary key column is missing")?;
            resolved.push(name.clone());
        }
        return Ok((resolved, "spec"));
    }
    match find(columns, "_archway_pk") {
        Some((name, _)) => Ok((vec![name.clone()], "archway_pk")),
        None => Ok((Vec::new(), "none")),
    }
}

fn key_list(keys: &[String]) -> String {
    keys.iter().map(|k| ident(k)).collect::<Vec<_>>().join(", ")
}

fn duplicates(db: &Connection, relation: &str, keys: &[String]) -> Result<(i64, i64), EngineError> {
    let nulls = keys
        .iter()
        .map(|k| format!("{} IS NULL", ident(k)))
        .collect::<Vec<_>>()
        .join(" OR ");
    let sql = format!(
        "SELECT coalesce(sum(n - 1), 0)::BIGINT, coalesce(sum(n) FILTER (WHERE has_null), 0)::BIGINT
         FROM (SELECT count(*) AS n, bool_or({nulls}) AS has_null FROM {relation}
               GROUP BY {})",
        key_list(keys)
    );
    Ok(db.query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))?)
}

/// Loader bookkeeping that changes on every load of identical data.
fn bookkeeping(column: &str) -> bool {
    let column = column.to_ascii_lowercase();
    column.starts_with("_archway_") || column.starts_with("_dlt_") || column == "_fivetran_synced"
}

/// SHA-256 over the sorted per-row SHA-256 of each row's canonical text: every business
/// column (bookkeeping excluded), in name order, as `<chars>:<text>` (or `N` for NULL),
/// joined by `|`. The bundled DuckDB has no JSON extension, and this encoding is
/// unambiguous without one.
fn content_digest(
    db: &Connection,
    relation: &str,
    columns: &Columns,
) -> Result<String, EngineError> {
    let mut names: Vec<&String> = columns
        .iter()
        .map(|(name, _)| name)
        .filter(|name| !bookkeeping(name))
        .collect();
    names.sort_by_key(|name| name.to_ascii_lowercase());
    let fields = names
        .iter()
        .map(|name| {
            let text = format!("CAST({} AS VARCHAR)", ident(name));
            format!("coalesce(CAST(length({text}) AS VARCHAR) || ':' || {text}, 'N')")
        })
        .collect::<Vec<_>>()
        .join(" || '|' || ");
    let row = if fields.is_empty() {
        "''".to_owned()
    } else {
        fields
    };
    let sql = format!("SELECT sha256({row}) AS h FROM {relation} ORDER BY h");
    let mut stmt = db.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut digest = Sha256::new();
    while let Some(row) = rows.next()? {
        let hash: String = row.get(0)?;
        digest.update(hash.as_bytes());
        digest.update(b"\n");
    }
    Ok(hex_lower(&digest.finalize()))
}

/// `(multiple_active_rows, overlap_rows)` per business key (the key without
/// `_fivetran_start`). Intervals are `[start, end)`; a NULL end is open-ended.
fn scd2(
    db: &Connection,
    relation: &str,
    business: &[String],
    history: &[String; 3],
) -> Result<(i64, i64), EngineError> {
    let [active, start, end] = history.each_ref().map(|c| ident(c));
    let bk = key_list(business);
    let sql = format!(
        "SELECT
           (SELECT coalesce(sum(n - 1), 0)::BIGINT FROM
              (SELECT count(*) AS n FROM {relation} WHERE {active} GROUP BY {bk})),
           (SELECT count(*) FROM
              (SELECT {end} AS e, lead({start}) OVER (PARTITION BY {bk} ORDER BY {start}, {end})
                      AS next_start FROM {relation})
            WHERE next_start IS NOT NULL AND (e IS NULL OR next_start < e))"
    );
    Ok(db.query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))?)
}

fn money(
    db: &Connection,
    relation: &str,
    columns: &Columns,
) -> Result<Vec<MonetaryTotal>, EngineError> {
    let money: Vec<&String> = columns
        .iter()
        .filter(|(name, ty)| {
            (numeric(ty) || ty == "VARCHAR")
                && MONEY_COLUMNS.iter().any(|m| m.eq_ignore_ascii_case(name))
        })
        .map(|(name, _)| name)
        .collect();
    if money.is_empty() {
        return Ok(Vec::new());
    }
    let currency = CURRENCY_COLUMNS.iter().find_map(|c| find(columns, c));
    let code = currency.map_or_else(
        || "'UNSCOPED'".to_owned(),
        |(name, _)| {
            let c = format!("CAST({} AS VARCHAR)", ident(name));
            format!(
                "CASE WHEN {c} IS NULL THEN 'UNKNOWN' \
                 WHEN regexp_full_match({c}, '[A-Z]{{3}}') THEN {c} ELSE 'INVALID' END"
            )
        },
    );
    let sums = money
        .iter()
        .map(|name| {
            let col = ident(name);
            let value = format!("TRY_CAST({col} AS DECIMAL(38,4))");
            format!(
                "count({col}), count({value}), \
                 coalesce(CAST(sum({value}) AS VARCHAR), '0.0000')"
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {code} AS code, {sums} FROM {relation} GROUP BY 1 ORDER BY 1");
    let mut stmt = db.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut totals = Vec::new();
    while let Some(row) = rows.next()? {
        let currency: String = row.get(0)?;
        for (i, column) in money.iter().enumerate() {
            let non_null_count: i64 = row.get(1 + 3 * i)?;
            let numeric_count: i64 = row.get(2 + 3 * i)?;
            totals.push(MonetaryTotal {
                column: (*column).clone(),
                currency: currency.clone(),
                non_null_count,
                non_numeric_count: non_null_count - numeric_count,
                total: row.get(3 + 3 * i)?,
            });
        }
    }
    // A text column none of whose values is a number is not money (a metafield `value`).
    let parsed: BTreeSet<String> = totals
        .iter()
        .filter(|t| t.non_null_count > t.non_numeric_count)
        .map(|t| t.column.clone())
        .collect();
    totals.retain(|t| {
        let text = columns
            .iter()
            .any(|(n, ty)| *n == t.column && ty == "VARCHAR");
        !text || parsed.contains(&t.column)
    });
    totals.sort_by(|a, b| (&a.column, &a.currency).cmp(&(&b.column, &b.currency)));
    Ok(totals)
}

fn verify_table(
    db: &Connection,
    schema: &str,
    table: &str,
    declared: Option<&Vec<String>>,
) -> Result<TableContentReport, EngineError> {
    let columns = table_columns(db, schema, table)?;
    let relation = format!("{}.{}", ident(schema), ident(table));
    let mut report = TableContentReport {
        table: table.to_owned(),
        row_count: db.query_row(&format!("SELECT count(*) FROM {relation}"), [], |r| {
            r.get(0)
        })?,
        primary_key_source: "none",
        content_sha256: content_digest(db, &relation, &columns)?,
        monetary_totals: money(db, &relation, &columns)?,
        ..Default::default()
    };
    let keys = match resolve_key(declared, &columns) {
        Ok((keys, source)) => {
            report.primary_key_source = source;
            keys
        }
        Err(reason) => {
            report.error = Some(reason);
            Vec::new()
        }
    };
    if !keys.is_empty() {
        let (dups, nulls) = duplicates(db, &relation, &keys)?;
        report.duplicate_pk_rows = Some(dups);
        report.null_pk_rows = Some(nulls);
    }
    let history = SCD2_COLUMNS.map(|name| find(&columns, name).map(|(c, _)| c.clone()));
    if let [Some(active), Some(start), Some(end)] = history {
        // The business key is the primary key without the history start.
        let business: Vec<String> = keys
            .iter()
            .filter(|k| !k.eq_ignore_ascii_case("_fivetran_start") && *k != "_archway_pk")
            .cloned()
            .collect();
        if business.is_empty() {
            // History without a business key cannot be proven free of overlaps.
            report
                .error
                .get_or_insert("history table has no business key");
        } else {
            let (active, overlap) = scd2(db, &relation, &business, &[active, start, end])?;
            report.scd2_multiple_active_rows = Some(active);
            report.scd2_overlap_rows = Some(overlap);
        }
    }
    report.primary_key_columns = keys;
    let clean = |value: Option<i64>| value.unwrap_or(0) == 0;
    report.status = if report.error.is_none()
        && clean(report.duplicate_pk_rows)
        && clean(report.null_pk_rows)
        && clean(report.scd2_multiple_active_rows)
        && clean(report.scd2_overlap_rows)
    {
        "ok"
    } else {
        "failed"
    };
    Ok(report)
}

/// Verify one connector's raw DuckDB without writing to it.
pub fn verify_connector_contents(
    target: &ContentTarget,
) -> Result<ConnectorContentReport, EngineError> {
    if !valid_identifier(&target.dataset_name) {
        return Err(EngineError::InvalidInput);
    }
    let path = trusted_system_root(&target.db_path);
    check_source(&path)?;
    if wal_path(&path).try_exists()? {
        return Err(EngineError::ActiveWal);
    }
    let (db_sha256, before) = file_digest(&path)?;
    let db = open(&path)?;
    let mut tables = Vec::new();
    for table in user_tables(&db, &target.dataset_name)? {
        let declared = target.primary_keys.get(&table.to_ascii_lowercase());
        tables.push(verify_table(&db, &target.dataset_name, &table, declared)?);
    }
    db.close().map_err(|_| EngineError::Database)?;
    verify_snapshot(&path, &before)?;
    let generation_matches = target
        .generation_sha256
        .as_ref()
        .map(|generation| *generation == db_sha256);
    Ok(ConnectorContentReport {
        connector: target.connector.clone(),
        provider: target.provider.clone(),
        dataset_name: target.dataset_name.clone(),
        db_sha256,
        generation_sha256: target.generation_sha256.clone(),
        generation_matches,
        status: if !tables.is_empty() && tables.iter().all(|t| t.status == "ok") {
            "ok"
        } else {
            "failed"
        },
        error: tables.is_empty().then_some("raw schema has no tables"),
        tables,
    })
}

/// Verify every target; the first unreadable database fails the whole run.
pub fn verify_contents(
    targets: &[ContentTarget],
) -> Result<ContentVerificationReport, EngineError> {
    let connectors = targets
        .iter()
        .map(verify_connector_contents)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ContentVerificationReport {
        schema: CONTENT_VERIFICATION_SCHEMA,
        status: if connectors.iter().all(|c| c.status == "ok") {
            "ok"
        } else {
            "failed"
        },
        connectors,
    })
}
