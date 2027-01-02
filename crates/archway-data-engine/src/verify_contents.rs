//! Read-only destination-content verification (`archway.content-verification/1`).
//!
//! Each connector's raw DuckDB is opened `READ_ONLY` with external access and extension
//! autoloading disabled, pinned by device, inode, length, timestamps and full-file SHA-256
//! before the run and re-hashed after the database closed, and never written. Every row
//! is hashed inside DuckDB; only row-hash digests, counts and exact money totals leave it,
//! so the receipt carries no customer values or raw keys.

use crate::shadow_diff::{FileIdentity, verify_snapshot};
use crate::{EngineError, check_source, ident, valid_identifier, wal_path};
use archway_data_core::pyfmt::hex_lower;
use archway_data_core::trusted_system_root;
use duckdb::{AccessMode, Config, Connection, params};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub const CONTENT_VERIFICATION_SCHEMA: &str = "archway.content-verification/1";

/// Versioned header that binds the ordered column names and logical types into every
/// table's `content_sha256`.
pub const CONTENT_DIGEST_SCHEMA: &str = "archway.content-digest/2";

/// Connector anomaly when the verified file is not the generation the ledger promoted.
pub const GENERATION_MISMATCH: &str = "database digest does not match active ledger generation";

/// Name tokens with unambiguous monetary meaning. A column is money when its final
/// name token (after a unit suffix such as `micros`, and singularized) is one of these.
/// Bare `value`/`val` are deliberately absent: metafields and attributes use them.
const MONEY_TOKENS: &[&str] = &[
    "amount", "total", "subtotal", "price", "tax", "discount", "shipping", "refund", "refunded",
    "fee", "net", "gross", "cost", "revenue", "balance", "spent", "spend", "payout", "tip", "duty",
    "credit", "debit", "charge", "captured", "settled", "sales",
];

/// Unit suffixes that keep the preceding token's monetary meaning (`cost_micros`).
const MONEY_UNITS: &[&str] = &["micros", "micro", "cents"];

/// Any of these tokens anywhere in the name means the column is not an amount.
const NON_MONEY_TOKENS: &[&str] = &[
    "id",
    "ids",
    "count",
    "qty",
    "quantity",
    "pct",
    "percent",
    "percentage",
    "rate",
    "at",
    "date",
    "code",
    "currency",
    "name",
    "status",
    "type",
    "number",
    "key",
    "hash",
    "url",
    "version",
];

const CURRENCY_COLUMNS: &[&str] = &["currency", "currency_code", "presentment_currency"];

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

/// The two slowly-changing-dimension (type 2) column layouts.
#[derive(Debug, Clone, Copy)]
struct HistoryLayout {
    name: &'static str,
    start: &'static str,
    end: &'static str,
    active: &'static str,
}

/// The native loader's history columns (`write_disposition: scd2`).
const NATIVE_SCD2: HistoryLayout = HistoryLayout {
    name: "archway",
    start: "_archway_valid_from",
    end: "_archway_valid_to",
    active: "_archway_is_current",
};

/// Fivetran history mode.
const FIVETRAN_SCD2: HistoryLayout = HistoryLayout {
    name: "fivetran",
    start: "_fivetran_start",
    end: "_fivetran_end",
    active: "_fivetran_active",
};

/// One connector to verify. `primary_keys` maps lower-case table names to their declared
/// key columns; tables without an entry fall back to the loader's `_archway_pk` column.
#[derive(Debug, Clone, Default)]
pub struct ContentTarget {
    pub connector: String,
    pub provider: String,
    pub dataset_name: String,
    pub db_path: PathBuf,
    pub primary_keys: BTreeMap<String, Vec<String>>,
    /// Lower-case names of tables the source loads with `write_disposition: scd2`. They
    /// must carry the native history columns; other tables are still checked as history
    /// when they carry a complete native or Fivetran history layout.
    pub scd2_tables: BTreeSet<String>,
    pub generation_sha256: Option<String>,
    /// Lower-case names of every table the connector's declared spec loads. `None` when
    /// the source declares no static table list (`expected_tables_source: undeclared`).
    /// Any declared table absent from the database is an anomaly.
    pub expected_tables: Option<BTreeSet<String>>,
}

/// Connector anomaly when a declared table is absent from the raw database.
pub const MISSING_EXPECTED_TABLES: &str = "declared tables are missing from the raw database";

/// Which declared tables the raw database holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableCoverage {
    /// `rest_source_spec` when the spec declares the tables, else `undeclared`.
    pub expected_tables_source: &'static str,
    pub required_tables: Vec<String>,
    pub verified_tables: Vec<String>,
    pub missing_tables: Vec<String>,
    pub extra_tables: Vec<String>,
    /// No declared table is missing. Always `false` when nothing is declared.
    pub complete: bool,
}

impl TableCoverage {
    fn of(expected: Option<&BTreeSet<String>>, present: &[TableContentReport]) -> Self {
        let present: BTreeSet<String> = present
            .iter()
            .map(|t| t.table.to_ascii_lowercase())
            .collect();
        let Some(expected) = expected else {
            return Self {
                expected_tables_source: "undeclared",
                required_tables: Vec::new(),
                verified_tables: present.into_iter().collect(),
                missing_tables: Vec::new(),
                extra_tables: Vec::new(),
                complete: false,
            };
        };
        let missing: Vec<String> = expected.difference(&present).cloned().collect();
        Self {
            expected_tables_source: "rest_source_spec",
            required_tables: expected.iter().cloned().collect(),
            verified_tables: present.intersection(expected).cloned().collect(),
            extra_tables: present.difference(expected).cloned().collect(),
            complete: missing.is_empty(),
            missing_tables: missing,
        }
    }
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
    /// `Some(false)` is an anomaly: the file is not the generation the ledger promoted.
    /// `None` means no generation is recorded (standalone verification).
    pub generation_matches: Option<bool>,
    /// `ok` or `anomaly`.
    pub status: &'static str,
    /// Connector-level reasons for an `anomaly` (table reasons stay on the table).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub anomalies: Vec<&'static str>,
    /// Declared versus present tables.
    pub coverage: TableCoverage,
    pub tables: Vec<TableContentReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<&'static str>,
}

#[derive(Debug, Default, Serialize)]
pub struct TableContentReport {
    pub table: String,
    /// `ok` or `anomaly`.
    pub status: &'static str,
    pub row_count: i64,
    /// The uniqueness key: the declared or loader key, or for history tables the
    /// version key (business key plus the interval start).
    pub primary_key_columns: Vec<String>,
    /// `spec` (declared), `duckdb_primary_key` (physical `PRIMARY KEY` constraint),
    /// `archway_pk` (loader key column) or `none`.
    pub primary_key_source: &'static str,
    /// Rows beyond the first per key (0 means unique). `None` without a usable key.
    pub duplicate_pk_rows: Option<i64>,
    pub null_pk_rows: Option<i64>,
    /// `archway.content-digest/2`: column names and logical types, then sorted row hashes.
    pub content_sha256: String,
    /// `archway` or `fivetran` for history tables.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scd2_layout: Option<&'static str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub scd2_business_key_columns: Vec<String>,
    /// Active rows beyond the first per business key.
    pub scd2_multiple_active_rows: Option<i64>,
    /// Intervals that start before the latest end of an earlier interval of the same key.
    pub scd2_overlap_rows: Option<i64>,
    /// NULL or malformed starts, malformed non-NULL ends and reversed (`end < start`) rows.
    pub scd2_invalid_interval_rows: Option<i64>,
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
    /// Exact `DECIMAL(38,6)` sum of the values that convert without loss.
    pub total: String,
    /// Non-NULL, non-blank values.
    pub non_null_count: i64,
    /// Values that are not plain decimal numbers, are non-finite or overflow
    /// `DECIMAL(38,6)`. Excluded from `total`; any makes the table an anomaly.
    pub malformed_count: i64,
    /// Values with non-zero digits beyond six decimal places. Excluded from `total`;
    /// any makes the table an anomaly.
    pub precision_loss_count: i64,
}

type Columns = Vec<(String, String)>;

fn open(path: &Path) -> Result<Connection, EngineError> {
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

/// Loader and replication bookkeeping columns: never content keys or money.
fn system_column(column: &str) -> bool {
    let column = column.to_ascii_lowercase();
    column.starts_with("_archway_")
        || column.starts_with("_dlt_")
        || column.starts_with("_fivetran_")
}

/// Bookkeeping that changes on every load of identical data (excluded from the digest).
fn bookkeeping(column: &str) -> bool {
    let column = column.to_ascii_lowercase();
    column.starts_with("_archway_") || column.starts_with("_dlt_") || column == "_fivetran_synced"
}

/// Lower-case name tokens, split on non-alphanumerics and camelCase boundaries.
fn name_tokens(name: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut previous_lower = false;
    for c in name.chars() {
        if !c.is_ascii_alphanumeric() {
            tokens.extend((!current.is_empty()).then(|| std::mem::take(&mut current)));
            previous_lower = false;
            continue;
        }
        if c.is_ascii_uppercase() && previous_lower {
            tokens.push(std::mem::take(&mut current));
        }
        previous_lower = c.is_ascii_lowercase() || c.is_ascii_digit();
        current.push(c.to_ascii_lowercase());
    }
    tokens.extend((!current.is_empty()).then_some(current));
    tokens
}

/// Whether a column name reliably denotes a monetary amount. System columns, bare
/// `value`, identifiers, counts, rates, timestamps and codes never do.
pub fn is_money_column(name: &str) -> bool {
    if system_column(name) {
        return false;
    }
    let mut tokens = name_tokens(name);
    if tokens
        .iter()
        .any(|t| NON_MONEY_TOKENS.contains(&t.as_str()))
    {
        return false;
    }
    if tokens.len() > 1
        && tokens
            .last()
            .is_some_and(|t| MONEY_UNITS.contains(&t.as_str()))
    {
        tokens.pop();
    }
    let Some(last) = tokens.last() else {
        return false;
    };
    // A bare plural (`refunds`, `charges`, `discounts`) names a collection, usually a JSON
    // array; a qualified one (`total_discounts`) names an amount.
    let plural_ok = tokens.len() > 1;
    let singular = [
        Some(last.clone()),
        last.strip_suffix("ies").map(|stem| format!("{stem}y")),
        last.strip_suffix("es").map(str::to_owned),
        last.strip_suffix('s').map(str::to_owned),
    ];
    singular
        .into_iter()
        .enumerate()
        .filter(|(i, _)| *i == 0 || plural_ok)
        .filter_map(|(_, t)| t)
        .any(|t| MONEY_TOKENS.contains(&t.as_str()))
}

/// Columns of the table's physical DuckDB `PRIMARY KEY` constraint, in key order (empty
/// when it has none), such as the `sql_source` loader's merge-table keys.
fn physical_primary_key(
    db: &Connection,
    schema: &str,
    table: &str,
) -> Result<Vec<String>, EngineError> {
    let mut stmt = db.prepare(
        "SELECT c FROM (
           SELECT constraint_index, unnest(constraint_column_names) AS c,
                  generate_subscripts(constraint_column_names, 1) AS i
           FROM duckdb_constraints()
           WHERE database_name = current_database() AND schema_name = ? AND table_name = ?
             AND constraint_type = 'PRIMARY KEY')
         ORDER BY constraint_index, i",
    )?;
    Ok(stmt
        .query_map(params![schema, table], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?)
}

/// Declared key (all columns present), else the physical DuckDB `PRIMARY KEY`, else the
/// loader key, else none.
fn resolve_key(
    declared: Option<&Vec<String>>,
    physical: &[String],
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
    if !physical.is_empty() {
        let resolved = physical
            .iter()
            .map(|key| find(columns, key).map(|(name, _)| name.clone()))
            .collect::<Option<Vec<_>>>()
            .ok_or("physical primary key column is missing")?;
        return Ok((resolved, "duckdb_primary_key"));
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

/// Canonical per-column text: hex for binary, DuckDB's deterministic `VARCHAR` rendering
/// for everything else (including `LIST`, `STRUCT`, `MAP` and `JSON`).
fn canonical_text(name: &str, data_type: &str) -> String {
    if data_type == "BLOB" || data_type.starts_with("BIT") {
        format!("hex(CAST({} AS BLOB))", ident(name))
    } else {
        format!("CAST({} AS VARCHAR)", ident(name))
    }
}

fn frame(digest: &mut Sha256, field: &str) {
    digest.update(field.len().to_string().as_bytes());
    digest.update(b":");
    digest.update(field.as_bytes());
    digest.update(b"\n");
}

/// `archway.content-digest/2`: SHA-256 over a length-framed header naming every business
/// column (bookkeeping excluded) with its logical type, in case-insensitive name order,
/// followed by the sorted per-row SHA-256 of each row's canonical text. A row is each
/// column's text as `<chars>:<text>` (or `N` for NULL) joined by `|`, so neither a
/// delimiter inside a value nor NULL versus empty can collide. Renaming a column,
/// changing its type or the column set changes the digest even for empty tables.
fn content_digest(
    db: &Connection,
    relation: &str,
    columns: &Columns,
) -> Result<String, EngineError> {
    let mut business: Vec<&(String, String)> = columns
        .iter()
        .filter(|(name, _)| !bookkeeping(name))
        .collect();
    business
        .sort_by(|(a, _), (b, _)| (a.to_ascii_lowercase(), a).cmp(&(b.to_ascii_lowercase(), b)));
    let mut digest = Sha256::new();
    frame(&mut digest, CONTENT_DIGEST_SCHEMA);
    frame(&mut digest, &business.len().to_string());
    for (name, data_type) in &business {
        frame(&mut digest, name);
        frame(&mut digest, data_type);
    }
    let fields = business
        .iter()
        .map(|(name, data_type)| {
            let text = canonical_text(name, data_type);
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
    while let Some(row) = rows.next()? {
        let hash: String = row.get(0)?;
        digest.update(hash.as_bytes());
        digest.update(b"\n");
    }
    Ok(hex_lower(&digest.finalize()))
}

/// Largest `HUGEINT`: the end of an open-ended (`+∞`) interval in epoch nanoseconds.
const OPEN_END_NS: &str = "170141183460469231731687303715884105727::HUGEINT";

/// SQL for a column's exact UTC instant in epoch nanoseconds as `HUGEINT`, NULL when
/// absent or malformed. `TIMESTAMP_NS` keeps its nanoseconds (`epoch_ns`); `TIMESTAMP`,
/// `TIMESTAMPTZ`, `TIMESTAMP_S`, `TIMESTAMP_MS` and `DATE` are exact microseconds scaled
/// by 1,000. Works without the ICU extension: ISO-8601 text with an explicit `Z`/`±HH[:MM]`
/// offset after a time of day goes through the core `TIMESTAMPTZ` parser (the offset
/// fixes the instant), offset-less ISO-8601 text is read as UTC wall time. DuckDB's text
/// casts truncate below a microsecond, so the 0..=9 fractional digits are split off,
/// right-padded to nine and added as nanoseconds to the whole-second instant; more than
/// nine digits, any other text or a non-finite value is malformed. Text is never compared
/// lexically.
fn utc_nanos(name: &str, data_type: &str) -> Option<String> {
    let col = ident(name);
    let finite = |value: &str, ns: &str| format!("CASE WHEN isfinite({value}) THEN {ns} END");
    let micros = |value: &str| format!("epoch_us({value})::HUGEINT * 1000");
    if data_type.starts_with("TIMESTAMP WITH TIME ZONE") {
        return Some(finite(&col, &micros(&col)));
    }
    if data_type == "TIMESTAMP_NS" {
        return Some(finite(&col, &format!("epoch_ns({col})::HUGEINT")));
    }
    if data_type == "DATE" {
        return Some(finite(
            &col,
            &format!(
                "CAST(datediff('day', DATE '1970-01-01', {col}) AS HUGEINT) * 86400000000000::HUGEINT"
            ),
        ));
    }
    if data_type.starts_with("TIMESTAMP") {
        return Some(finite(&col, &micros(&format!("CAST({col} AS TIMESTAMP)"))));
    }
    if data_type != "VARCHAR" {
        return None;
    }
    let text = format!("trim({col})");
    // The instant without its fraction, and the fraction as nanoseconds.
    let whole = format!("regexp_replace({text}, '\\.[0-9]+', '')");
    let frac_ns =
        format!("CAST(rpad(regexp_extract({text}, '\\.([0-9]+)', 1), 9, '0') AS HUGEINT)");
    let instant = |cast: &str| {
        let original = format!("TRY_CAST({text} AS {cast})");
        let parsed = format!("TRY_CAST({whole} AS {cast})");
        format!(
            "CASE WHEN {original} IS NOT NULL AND isfinite({original}) AND isfinite({parsed})                   THEN {} + {frac_ns} END",
            micros(&parsed)
        )
    };
    // Only full ISO-8601 shapes: DuckDB's core `TIMESTAMP` cast would otherwise ignore a
    // trailing zone name and read `... America/New_York` as UTC, and stripping a fraction
    // from `24:00:00.123Z` would otherwise turn invalid time past midnight into 24:00:00 + 123ms.
    let date = "[0-9]{4}-[0-9]{2}-[0-9]{2}";
    let time =
        "[T ](([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\\.[0-9]{1,9})?)?|24:00(:00(\\.0{1,9})?)?)";
    let offset = "\\s*([Zz]|[+-][0-9]{2}(:?[0-9]{2})?)";
    Some(format!(
        "CASE WHEN regexp_full_match({text}, '{date}{time}{offset}') THEN {} \
              WHEN regexp_full_match({text}, '{date}({time})?') THEN {} END",
        instant("TIMESTAMPTZ"),
        instant("TIMESTAMP")
    ))
}

#[derive(Debug, Default, PartialEq, Eq)]
struct HistoryCounts {
    multiple_active: i64,
    overlaps: i64,
    invalid_intervals: i64,
}

/// SCD2 integrity per business key over half-open `[start, end)` intervals in UTC, a
/// NULL end being open-ended (`+∞`):
/// - more than one active row per key;
/// - invalid rows: NULL or malformed start, malformed non-NULL end, `end < start`
///   (a zero-length `[t, t)` is allowed, and touching `prev_end == next_start` is valid);
/// - overlaps among the valid non-empty rows: ordered by `(start, end NULLS LAST)`, a row
///   whose start is before the running maximum end of every earlier row of its key, so a
///   long interval that contains several later ones flags each of them. A zero-length
///   `[t, t)` is the empty set and can neither overlap nor be overlapped; it still counts
///   for validity, active-row and version-key uniqueness.
///
/// Instants are exact UTC epoch nanoseconds (`utc_nanos`).
fn scd2(
    db: &Connection,
    relation: &str,
    business: &[String],
    start: (&str, &str),
    end: (&str, &str),
    active: &str,
) -> Result<Result<HistoryCounts, &'static str>, EngineError> {
    let (Some(s), Some(e)) = (utc_nanos(start.0, start.1), utc_nanos(end.0, end.1)) else {
        return Ok(Err("history interval columns have an unsupported type"));
    };
    let proj_keys: Vec<String> = (0..business.len()).map(|i| format!("__k{i}")).collect();
    let select_bk = business
        .iter()
        .zip(&proj_keys)
        .map(|(col, alias)| format!("{} AS {}", ident(col), ident(alias)))
        .collect::<Vec<_>>()
        .join(", ");
    let bk = key_list(&proj_keys);
    let end_col = ident(end.0);
    let active = ident(active);
    let sql = format!(
        "WITH n AS (
           SELECT {select_bk}, {s} AS \"__s\", {e} AS \"__e\", {end_col} IS NULL AS \"__open_end\",
                  TRY_CAST({active} AS BOOLEAN) IS TRUE AS \"__is_active\"
           FROM {relation}),
         v AS (
           SELECT *, \"__s\" IS NOT NULL AND (\"__open_end\" OR (\"__e\" IS NOT NULL AND \"__e\" >= \"__s\")) AS \"__valid\",
                  CASE WHEN \"__open_end\" THEN {OPEN_END_NS} ELSE \"__e\" END AS \"__e_inf\"
           FROM n),
         o AS (
           SELECT \"__s\", max(\"__e_inf\") OVER (PARTITION BY {bk} ORDER BY \"__s\", \"__e_inf\"
                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS \"__prev_end\"
           FROM v WHERE \"__valid\" AND \"__e_inf\" > \"__s\")
         SELECT
           (SELECT coalesce(sum(k - 1), 0)::BIGINT FROM
              (SELECT count(*) AS k FROM v WHERE \"__is_active\" GROUP BY {bk})),
           (SELECT count(*) FROM o WHERE \"__prev_end\" IS NOT NULL AND \"__s\" < \"__prev_end\"),
           (SELECT count(*) FROM v WHERE NOT \"__valid\")"
    );
    let counts = db.query_row(&sql, [], |r| {
        Ok(HistoryCounts {
            multiple_active: r.get(0)?,
            overlaps: r.get(1)?,
            invalid_intervals: r.get(2)?,
        })
    })?;
    Ok(Ok(counts))
}

/// Per-value SQL for a money column: `(present, exact DECIMAL(38,6) or NULL, lossy)`.
fn money_value(name: &str, data_type: &str) -> (String, String, String) {
    let col = ident(name);
    let decimal = |v: &str| format!("TRY_CAST({v} AS DECIMAL(38,6))");
    // Non-zero digits beyond the sixth decimal place of a plain decimal rendering.
    let extra_digits = |text: &str| format!("regexp_matches({text}, '\\.[0-9]{{6}}[0-9]*[1-9]')");
    if data_type == "VARCHAR" {
        let text = format!("trim({col})");
        let plain = format!("regexp_full_match({text}, '[+-]?([0-9]+(\\.[0-9]*)?|\\.[0-9]+)')");
        return (
            format!("({col} IS NOT NULL AND {text} <> '')"),
            format!("CASE WHEN {plain} THEN {} END", decimal(&text)),
            extra_digits(&text),
        );
    }
    let lossy = if data_type.starts_with("DECIMAL") {
        extra_digits(&format!("CAST({col} AS VARCHAR)"))
    } else if matches!(data_type, "FLOAT" | "DOUBLE" | "REAL") {
        format!("(CAST({} AS DOUBLE) <> {col})", decimal(&col))
    } else {
        "false".to_owned()
    };
    (format!("({col} IS NOT NULL)"), decimal(&col), lossy)
}

/// Exact per-currency totals of the recognized money columns, excluding every key and
/// system column, with malformed and lossy values counted instead of silently dropped.
fn money(
    db: &Connection,
    relation: &str,
    columns: &Columns,
    keys: &BTreeSet<String>,
) -> Result<Vec<MonetaryTotal>, EngineError> {
    let money: Vec<&(String, String)> = columns
        .iter()
        .filter(|(name, ty)| {
            (numeric(ty) || ty == "VARCHAR")
                && !keys.contains(&name.to_ascii_lowercase())
                && is_money_column(name)
        })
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
        .map(|(name, ty)| {
            let (present, value, lossy) = money_value(name, ty);
            let exact = format!("({value} IS NOT NULL AND NOT coalesce({lossy}, false))");
            format!(
                "count(*) FILTER (WHERE {present}), \
                 count(*) FILTER (WHERE {present} AND {value} IS NULL), \
                 count(*) FILTER (WHERE {present} AND {value} IS NOT NULL AND coalesce({lossy}, false)), \
                 coalesce(CAST(sum({value}) FILTER (WHERE {exact}) AS VARCHAR), '0.000000')"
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
        for (i, (column, _)) in money.iter().enumerate() {
            totals.push(MonetaryTotal {
                column: column.clone(),
                currency: currency.clone(),
                non_null_count: row.get(1 + 4 * i)?,
                malformed_count: row.get(2 + 4 * i)?,
                precision_loss_count: row.get(3 + 4 * i)?,
                total: row.get(4 + 4 * i)?,
            });
        }
    }
    totals.sort_by(|a, b| (&a.column, &a.currency).cmp(&(&b.column, &b.currency)));
    Ok(totals)
}

/// The history layout a table carries, or why it cannot be verified as history.
fn history_layout(
    columns: &Columns,
    declared_scd2: bool,
) -> Result<Option<HistoryLayout>, &'static str> {
    let present = |layout: &HistoryLayout| {
        [layout.start, layout.end, layout.active]
            .iter()
            .filter(|c| find(columns, c).is_some())
            .count()
    };
    let native = present(&NATIVE_SCD2);
    if declared_scd2 || native > 0 {
        return if native == 3 {
            Ok(Some(NATIVE_SCD2))
        } else {
            Err("history table is missing native SCD2 columns")
        };
    }
    match present(&FIVETRAN_SCD2) {
        0 => Ok(None),
        3 => Ok(Some(FIVETRAN_SCD2)),
        _ => Err("history table is missing Fivetran SCD2 columns"),
    }
}

fn verify_table(
    db: &Connection,
    schema: &str,
    table: &str,
    declared: Option<&Vec<String>>,
    declared_scd2: bool,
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
        ..Default::default()
    };
    // Keys first: they are excluded from money aggregation below. Every declared name and
    // every physical `PRIMARY KEY` column is excluded whether or not the key resolves, so
    // a failed resolution never turns a key value into a printed total.
    let physical = physical_primary_key(db, schema, table)?;
    let mut excluded: BTreeSet<String> = declared
        .into_iter()
        .flatten()
        .chain(&physical)
        .map(|k| k.to_ascii_lowercase())
        .collect();
    let mut keys = match resolve_key(declared, &physical, &columns) {
        Ok((keys, source)) => {
            report.primary_key_source = source;
            keys
        }
        Err(reason) => {
            report.error = Some(reason);
            Vec::new()
        }
    };
    let layout = match history_layout(&columns, declared_scd2) {
        Ok(layout) => layout,
        Err(reason) => {
            report.error.get_or_insert(reason);
            None
        }
    };
    let mut history = None;
    if let Some(layout) = layout {
        report.scd2_layout = Some(layout.name);
        let column = |name: &str| find(&columns, name).cloned().unwrap_or_default();
        let (start, end, active) = (
            column(layout.start),
            column(layout.end),
            column(layout.active),
        );
        // The business key is the uniqueness key without the interval start. A Fivetran
        // table's loader `_archway_pk` hashes the version key, so it is never a business key.
        let business: Vec<String> = keys
            .iter()
            .filter(|k| !k.eq_ignore_ascii_case(&start.0))
            .filter(|k| layout.name == NATIVE_SCD2.name || !k.eq_ignore_ascii_case("_archway_pk"))
            .cloned()
            .collect();
        if business.is_empty() {
            // History without a business key cannot be proven free of overlaps.
            report
                .error
                .get_or_insert("history table has no business key");
        } else {
            keys = business.iter().cloned().chain([start.0.clone()]).collect();
            report.scd2_business_key_columns = business.clone();
            history = Some((business, start, end, active));
        }
    }
    excluded.extend(keys.iter().map(|k| k.to_ascii_lowercase()));
    if !keys.is_empty() {
        let (mut dups, nulls) = duplicates(db, &relation, &keys)?;
        // A version is unique per business key and UTC start instant, not per start
        // text: `10:00+02:00` and `08:00Z` are the same version. Rows whose start is NULL
        // or malformed are already invalid intervals and are left out here.
        if let Some((business, start, _, _)) = &history
            && let Some(start_ns) = utc_nanos(&start.0, &start.1)
        {
            let proj_keys: Vec<String> = (0..business.len()).map(|i| format!("__k{i}")).collect();
            let select_keys = business
                .iter()
                .zip(&proj_keys)
                .map(|(col, alias)| format!("{} AS {}", ident(col), ident(alias)))
                .collect::<Vec<_>>()
                .join(", ");
            let version = format!(
                "(SELECT {select_keys}, {start_ns} AS \"__vstart\" FROM {relation} WHERE {start_ns} IS NOT NULL)",
            );
            let mut version_key = proj_keys;
            version_key.push("__vstart".to_owned());
            dups = duplicates(db, &version, &version_key)?.0;
        }
        report.duplicate_pk_rows = Some(dups);
        report.null_pk_rows = Some(nulls);
    }
    if let Some((business, start, end, active)) = history {
        let counts = scd2(
            db,
            &relation,
            &business,
            (&start.0, &start.1),
            (&end.0, &end.1),
            &active.0,
        )?;
        match counts {
            Ok(counts) => {
                report.scd2_multiple_active_rows = Some(counts.multiple_active);
                report.scd2_overlap_rows = Some(counts.overlaps);
                report.scd2_invalid_interval_rows = Some(counts.invalid_intervals);
            }
            Err(reason) => {
                report.error.get_or_insert(reason);
            }
        }
    }
    report.monetary_totals = money(db, &relation, &columns, &excluded)?;
    report.primary_key_columns = keys;
    let clean = |value: Option<i64>| value.unwrap_or(0) == 0;
    let money_clean = report
        .monetary_totals
        .iter()
        .all(|m| m.malformed_count == 0 && m.precision_loss_count == 0);
    report.status = if report.error.is_none()
        && clean(report.duplicate_pk_rows)
        && clean(report.null_pk_rows)
        && clean(report.scd2_multiple_active_rows)
        && clean(report.scd2_overlap_rows)
        && clean(report.scd2_invalid_interval_rows)
        && money_clean
    {
        "ok"
    } else {
        "anomaly"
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
    let before = FileIdentity::capture(&path)?;
    let db = open(&path)?;
    let mut tables = Vec::new();
    for table in user_tables(&db, &target.dataset_name)? {
        let lower = table.to_ascii_lowercase();
        let declared = target.primary_keys.get(&lower);
        let scd2 = target.scd2_tables.contains(&lower);
        tables.push(verify_table(
            &db,
            &target.dataset_name,
            &table,
            declared,
            scd2,
        )?);
    }
    db.close().map_err(|_| EngineError::Database)?;
    // Re-hash the whole file after DuckDB closed: any change fails the run.
    verify_snapshot(&path, &before)?;
    let db_sha256 = before.sha256;
    let generation_matches = target
        .generation_sha256
        .as_ref()
        .map(|generation| *generation == db_sha256);
    let mut anomalies = Vec::new();
    if generation_matches == Some(false) {
        anomalies.push(GENERATION_MISMATCH);
    }
    let coverage = TableCoverage::of(target.expected_tables.as_ref(), &tables);
    if !coverage.missing_tables.is_empty() {
        anomalies.push(MISSING_EXPECTED_TABLES);
    }
    let error = tables.is_empty().then_some("raw schema has no tables");
    let ok = error.is_none() && anomalies.is_empty() && tables.iter().all(|t| t.status == "ok");
    Ok(ConnectorContentReport {
        connector: target.connector.clone(),
        provider: target.provider.clone(),
        dataset_name: target.dataset_name.clone(),
        db_sha256,
        generation_sha256: target.generation_sha256.clone(),
        generation_matches,
        status: if ok { "ok" } else { "anomaly" },
        anomalies,
        coverage,
        error,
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
            "anomaly"
        },
        connectors,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory(sql: &str) -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(sql).unwrap();
        db
    }

    /// History counts for `(id, start, end, active)` rows of the given column type.
    fn history(ty: &str, rows: &[(i64, Option<&str>, Option<&str>, bool)]) -> HistoryCounts {
        let values = rows
            .iter()
            .map(|(id, s, e, a)| {
                let text = |v: &Option<&str>| v.map_or("NULL".to_owned(), |v| format!("'{v}'"));
                format!("({id}, {}, {}, {a})", text(s), text(e))
            })
            .collect::<Vec<_>>()
            .join(", ");
        let db = memory(&format!(
            "CREATE TABLE h (id BIGINT, s {ty}, e {ty}, a BOOLEAN);
             INSERT INTO h VALUES {values};"
        ));
        // The type name as information_schema reports it.
        let reported = if ty == "TIMESTAMPTZ" {
            "TIMESTAMP WITH TIME ZONE"
        } else {
            ty
        };
        scd2(
            &db,
            "h",
            &["id".into()],
            ("s", reported),
            ("e", reported),
            "a",
        )
        .unwrap()
        .unwrap()
    }

    fn counts(multiple_active: i64, overlaps: i64, invalid_intervals: i64) -> HistoryCounts {
        HistoryCounts {
            multiple_active,
            overlaps,
            invalid_intervals,
        }
    }

    #[test]
    fn offset_equivalent_text_timestamps_are_compared_as_utc_instants() {
        // 10:00+02:00 is 08:00Z: [08:00Z, 08:30Z) then [08:30Z, ∞) touch but never overlap,
        // although the first start sorts after the second lexically.
        let rows = [
            (
                1,
                Some("2026-01-01T10:00:00+02:00"),
                Some("2026-01-01T08:30:00Z"),
                false,
            ),
            (1, Some("2026-01-01T08:30:00Z"), None, true),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 0, 0));
        // -05:00 and fractional seconds: 03:30:00.5-05:00 is 08:30:00.5Z, inside the first.
        let rows = [
            (
                1,
                Some("2026-01-01T08:00:00Z"),
                Some("2026-01-01T09:00:00Z"),
                false,
            ),
            (1, Some("2026-01-01T03:30:00.5-05:00"), None, true),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 1, 0));
        // The native loader's `to_rfc3339()` shape: nanoseconds and `+00:00`.
        let rows = [
            (
                1,
                Some("2026-01-01T08:30:00.123456789+00:00"),
                Some("2026-01-01T08:30:00.223456789+00:00"),
                false,
            ),
            (1, Some("2026-01-01T08:30:00.223456789+00:00"), None, true),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 0, 0));
        let rows = [(
            1,
            Some("2026-01-01T08:30:00.323456789+00:00"),
            Some("2026-01-01T08:30:00.223456789+00:00"),
            true,
        )];
        assert_eq!(history("VARCHAR", &rows), counts(0, 0, 1));
    }

    #[test]
    fn touching_half_open_intervals_are_valid() {
        for ty in ["VARCHAR", "TIMESTAMP", "TIMESTAMPTZ"] {
            let rows = [
                (
                    1,
                    Some("2026-01-01 08:00:00Z"),
                    Some("2026-01-01 09:00:00Z"),
                    false,
                ),
                (
                    1,
                    Some("2026-01-01 09:00:00Z"),
                    Some("2026-01-01 10:00:00Z"),
                    false,
                ),
                (
                    1,
                    Some("2026-01-01 10:00:00Z"),
                    Some("2026-01-01 10:00:00Z"),
                    false,
                ),
                (1, Some("2026-01-01 10:00:00Z"), None, true),
            ];
            assert_eq!(history(ty, &rows), counts(0, 0, 0), "{ty}");
        }
        let dates = [
            (1, Some("2026-01-01"), Some("2026-01-02"), false),
            (1, Some("2026-01-02"), None, true),
        ];
        assert_eq!(history("DATE", &dates), counts(0, 0, 0));
    }

    #[test]
    fn every_interval_nested_in_an_earlier_one_is_an_overlap() {
        // [00, 10) contains [01, 02) and [03, 04): LAG would miss the second.
        let rows = [
            (
                1,
                Some("2026-01-01T00:00:00Z"),
                Some("2026-01-01T10:00:00Z"),
                false,
            ),
            (
                1,
                Some("2026-01-01T01:00:00Z"),
                Some("2026-01-01T02:00:00Z"),
                false,
            ),
            (
                1,
                Some("2026-01-01T03:00:00Z"),
                Some("2026-01-01T04:00:00Z"),
                false,
            ),
            (2, Some("2026-01-01T00:00:00Z"), None, true),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 2, 0));
    }

    #[test]
    fn an_open_ended_interval_followed_by_another_is_an_overlap() {
        let rows = [
            (1, Some("2026-01-01T00:00:00Z"), None, false),
            (
                1,
                Some("2026-01-02T00:00:00Z"),
                Some("2026-01-03T00:00:00Z"),
                true,
            ),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 1, 0));
        // Same start: the bounded one sorts first and the open one overlaps it.
        let rows = [
            (1, Some("2026-01-01T00:00:00Z"), None, true),
            (
                1,
                Some("2026-01-01T00:00:00Z"),
                Some("2026-01-02T00:00:00Z"),
                false,
            ),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 1, 0));
    }

    #[test]
    fn reversed_malformed_and_missing_bounds_are_invalid() {
        let rows = [
            (
                1,
                Some("2026-01-02T00:00:00Z"),
                Some("2026-01-01T00:00:00Z"),
                false,
            ),
            (2, None, Some("2026-01-01T00:00:00Z"), false),
            (3, Some("yesterday"), None, true),
            (4, Some("2026-01-01T00:00:00Z"), Some("soon"), true),
            (5, Some("2026-02-30T00:00:00Z"), None, true),
            (6, Some("2026-01-01T00:00:00 Mars/Olympus"), None, true),
            (7, Some("2026-01-01T00:00:00 America/New_York"), None, true),
            (8, Some("2026-01-01T00:00:00Z"), None, true),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 0, 7));
        // Reversed in UTC although not lexically: 09:00+02:00 is 07:00Z, before 08:00Z.
        let rows = [(
            1,
            Some("2026-01-01T08:00:00Z"),
            Some("2026-01-01T09:00:00+02:00"),
            true,
        )];
        assert_eq!(history("VARCHAR", &rows), counts(0, 0, 1));
        let db = memory(
            "CREATE TABLE h (id BIGINT, s TIMESTAMP, e TIMESTAMP, a BOOLEAN);
                         INSERT INTO h VALUES (1, 'infinity', NULL, true);",
        );
        let found = scd2(
            &db,
            "h",
            &["id".into()],
            ("s", "TIMESTAMP"),
            ("e", "TIMESTAMP"),
            "a",
        );
        assert_eq!(found.unwrap().unwrap(), counts(0, 0, 1));
    }

    #[test]
    fn multiple_active_rows_per_business_key_are_counted() {
        let rows = [
            (
                1,
                Some("2026-01-01T00:00:00Z"),
                Some("2026-01-02T00:00:00Z"),
                true,
            ),
            (1, Some("2026-01-02T00:00:00Z"), None, true),
            (2, Some("2026-01-01T00:00:00Z"), None, true),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(1, 0, 0));
    }

    #[test]
    fn non_temporal_interval_columns_are_refused() {
        let db = memory("CREATE TABLE h (id BIGINT, s BIGINT, e BIGINT, a BOOLEAN);");
        let found = scd2(
            &db,
            "h",
            &["id".into()],
            ("s", "BIGINT"),
            ("e", "BIGINT"),
            "a",
        );
        assert!(found.unwrap().is_err());
    }

    fn digest_of(sql: &str) -> String {
        let db = memory(sql);
        let columns: Columns = db
            .prepare(
                "SELECT column_name, data_type FROM information_schema.columns
                 WHERE table_name = 't' ORDER BY ordinal_position",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        content_digest(&db, "t", &columns).unwrap()
    }

    #[test]
    fn the_content_digest_binds_column_names_types_and_framing() {
        // Delimiter ambiguity.
        assert_ne!(
            digest_of("CREATE TABLE t AS SELECT 'a' AS x, 'bc' AS y"),
            digest_of("CREATE TABLE t AS SELECT 'ab' AS x, 'c' AS y")
        );
        assert_ne!(
            digest_of("CREATE TABLE t AS SELECT 'a|1:b' AS x, 'c' AS y"),
            digest_of("CREATE TABLE t AS SELECT 'a' AS x, 'b|1:c' AS y")
        );
        // NULL versus empty text.
        assert_ne!(
            digest_of("CREATE TABLE t AS SELECT NULL::VARCHAR AS x"),
            digest_of("CREATE TABLE t AS SELECT ''::VARCHAR AS x")
        );
        // Renamed column, same values.
        assert_ne!(
            digest_of("CREATE TABLE t AS SELECT 42 AS amount"),
            digest_of("CREATE TABLE t AS SELECT 42 AS quantity")
        );
        // Type change with the same text.
        assert_ne!(
            digest_of("CREATE TABLE t AS SELECT 42::BIGINT AS x"),
            digest_of("CREATE TABLE t AS SELECT '42'::VARCHAR AS x")
        );
        assert_ne!(
            digest_of("CREATE TABLE t AS SELECT 42::INTEGER AS x"),
            digest_of("CREATE TABLE t AS SELECT 42::BIGINT AS x")
        );
        // Two empty tables with different schemas.
        assert_ne!(
            digest_of("CREATE TABLE t (a BIGINT)"),
            digest_of("CREATE TABLE t (b BIGINT)")
        );
        assert_ne!(
            digest_of("CREATE TABLE t (a BIGINT)"),
            digest_of("CREATE TABLE t (a BIGINT, b VARCHAR)")
        );
        // Bookkeeping columns stay out; identical schema and rows reproduce exactly.
        assert_eq!(
            digest_of("CREATE TABLE t AS SELECT 1 AS a, 'x' AS _archway_extracted_at"),
            digest_of("CREATE TABLE t AS SELECT 1 AS a")
        );
        // Complex types and blobs are rendered deterministically.
        let complex = "CREATE TABLE t AS SELECT [1, 2] AS l, {'k': 'v'} AS s,
                       MAP {'a': 1} AS m, '\\x00\\xFF'::BLOB AS b";
        assert_eq!(digest_of(complex), digest_of(complex));
        assert_ne!(
            digest_of(complex),
            digest_of(&complex.replace("[1, 2]", "[1, 3]"))
        );
    }

    #[test]
    fn money_columns_need_an_unambiguous_monetary_name() {
        for money in [
            "amount",
            "total_price",
            "subtotal_price",
            "total_tax",
            "total_discounts",
            "total_refunded",
            "net_sales",
            "gross_sales",
            "spend",
            "spend_micro",
            "cost_micros",
            "fee",
            "total_fees",
            "net",
            "price",
            "total_spent",
            "total_taxes",
            "total_duties",
            "balance_transaction_fees",
            "shipping",
            "totalPrice",
            "store_credit",
            "payout",
            "tip",
            "balance",
        ] {
            assert!(is_money_column(money), "{money}");
        }
        for other in [
            "value",
            "val",
            "id",
            "amount_id",
            "price_rule_id",
            "line_count",
            "refund_count",
            "quantity",
            "qty",
            "tax_rate",
            "discount_pct",
            "discount_percent",
            "captured_at",
            "refund_date",
            "discount_code",
            "currency",
            "shipping_name",
            "refund_status",
            "charge_type",
            "shipping_address",
            "tax_lines",
            "total_tax_set",
            "weight",
            "_archway_pk",
            "_fivetran_synced",
            "_dlt_id",
            "email",
            "price_currency",
            "refunds",
            "charges",
            "discounts",
            "prices",
            "payouts",
            "fees",
            "taxes",
        ] {
            assert!(!is_money_column(other), "{other}");
        }
    }

    fn totals(sql: &str, keys: &[&str]) -> Vec<MonetaryTotal> {
        let db = memory(sql);
        let columns: Columns = db
            .prepare(
                "SELECT column_name, data_type FROM information_schema.columns
                 WHERE table_name = 't' ORDER BY ordinal_position",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let keys = keys.iter().map(|k| k.to_string()).collect();
        money(&db, "t", &columns, &keys).unwrap()
    }

    fn summary(t: &MonetaryTotal) -> (&str, i64, i64, i64) {
        (
            t.total.as_str(),
            t.non_null_count,
            t.malformed_count,
            t.precision_loss_count,
        )
    }

    #[test]
    fn money_is_exact_to_six_places_and_flags_loss_and_malformed_values() {
        let micro = totals(
            "CREATE TABLE t AS SELECT * FROM (VALUES ('0.000001'), ('0.000001')) v(amount)",
            &[],
        );
        assert_eq!(summary(&micro[0]), ("0.000002", 2, 0, 0));
        let decimal = totals(
            "CREATE TABLE t AS SELECT * FROM (VALUES (0.000001::DECIMAL(18,6)), (0.000001)) v(amount)",
            &[],
        );
        assert_eq!(summary(&decimal[0]), ("0.000002", 2, 0, 0));
        for sql in [
            "CREATE TABLE t AS SELECT * FROM (VALUES ('0.0000005'), ('1.5')) v(amount)",
            "CREATE TABLE t AS SELECT * FROM (VALUES (0.0000005::DECIMAL(18,7)), (1.5)) v(amount)",
            "CREATE TABLE t AS SELECT * FROM (VALUES (0.0000005::DOUBLE), (1.5)) v(amount)",
        ] {
            let lossy = totals(sql, &[]);
            assert_eq!(summary(&lossy[0]), ("1.500000", 2, 0, 1), "{sql}");
        }
        // Trailing zeros beyond six places lose nothing.
        let zeros = totals(
            "CREATE TABLE t AS SELECT * FROM (VALUES ('1.2500000000'), (NULL), ('  ')) v(amount)",
            &[],
        );
        assert_eq!(summary(&zeros[0]), ("1.250000", 1, 0, 0));
        // An all-malformed text money column is kept and counted.
        let text = totals(
            "CREATE TABLE t AS SELECT * FROM (VALUES ('not-a-number'), ('1e-7'), ('1,000')) v(amount)",
            &[],
        );
        assert_eq!(summary(&text[0]), ("0.000000", 3, 3, 0));
        let overflow = totals(
            "CREATE TABLE t AS SELECT * FROM (VALUES ('1e40'::DOUBLE), ('NaN'::DOUBLE),
               ('100000000000000000000000000000000000'::HUGEINT::DOUBLE)) v(amount)",
            &[],
        );
        assert_eq!(summary(&overflow[0]), ("0.000000", 3, 3, 0));
    }

    #[test]
    fn keys_and_system_columns_are_never_money() {
        let sql = "CREATE TABLE t AS SELECT 987654321 AS amount, 5 AS price,
                   7 AS _archway_amount, 9 AS _fivetran_price, 11 AS _dlt_total";
        let found = totals(sql, &["amount"]);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].column, "price");
        assert!(totals("CREATE TABLE t AS SELECT 555123456 AS value", &[]).is_empty());
    }

    /// Nanosecond-precision instants on 2026-01-01T00:00:00 UTC.
    fn ns(n: u32) -> String {
        format!("2026-01-01T00:00:00.{n:09}Z")
    }

    #[test]
    fn sub_microsecond_intervals_keep_nanosecond_precision() {
        for ty in ["VARCHAR", "TIMESTAMP_NS"] {
            let at = |n: u32| {
                if ty == "VARCHAR" {
                    ns(n)
                } else {
                    format!("2026-01-01 00:00:00.{n:09}")
                }
            };
            let (n1, n2, n5, n8, n9) = (at(1), at(2), at(5), at(8), at(9));
            // Reversed by 8ns: microsecond truncation would read an empty interval.
            let reversed = [(1, Some(n9.as_str()), Some(n1.as_str()), false)];
            assert_eq!(history(ty, &reversed), counts(0, 0, 1), "{ty}");
            // [2ns, 8ns) and [5ns, 9ns) overlap by 3ns.
            let overlap = [
                (1, Some(n2.as_str()), Some(n8.as_str()), false),
                (1, Some(n5.as_str()), Some(n9.as_str()), false),
            ];
            assert_eq!(history(ty, &overlap), counts(0, 1, 0), "{ty}");
            // [1ns, 5ns) and [5ns, 9ns) touch.
            let touching = [
                (1, Some(n1.as_str()), Some(n5.as_str()), false),
                (1, Some(n5.as_str()), Some(n9.as_str()), true),
            ];
            assert_eq!(history(ty, &touching), counts(0, 0, 0), "{ty}");
        }
        // More than nine fractional digits is malformed, as a start or as an end.
        let rows = [
            (1, Some("2026-01-01T00:00:00.1234567891Z"), None, true),
            (
                2,
                Some("2026-01-01T00:00:00Z"),
                Some("2026-01-01T00:00:01.1234567891Z"),
                false,
            ),
            (3, Some("2026-01-01T00:00:00.123456789Z"), None, true),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 0, 2));
    }

    #[test]
    fn every_temporal_type_normalizes_to_exact_utc_nanoseconds() {
        let db = memory(
            "CREATE TABLE t (ns TIMESTAMP_NS, us TIMESTAMP, ms TIMESTAMP_MS, s TIMESTAMP_S,
                             tz TIMESTAMPTZ, d DATE, v VARCHAR);
             INSERT INTO t VALUES ('2026-01-01 00:00:00.123456789', '2026-01-01 00:00:00.123456',
               '2026-01-01 00:00:00.123', '2026-01-01 00:00:01', '2026-01-01 02:00:00.5+02',
               '2026-01-02', '2026-01-01T02:00:00.000000007+02:00');",
        );
        let value = |name: &str, ty: &str| -> String {
            let sql = format!(
                "SELECT CAST({} AS VARCHAR) FROM t",
                utc_nanos(name, ty).unwrap()
            );
            db.query_row(&sql, [], |r| r.get(0)).unwrap()
        };
        assert_eq!(value("ns", "TIMESTAMP_NS"), "1767225600123456789");
        assert_eq!(value("us", "TIMESTAMP"), "1767225600123456000");
        assert_eq!(value("ms", "TIMESTAMP_MS"), "1767225600123000000");
        assert_eq!(value("s", "TIMESTAMP_S"), "1767225601000000000");
        assert_eq!(
            value("tz", "TIMESTAMP WITH TIME ZONE"),
            "1767225600500000000"
        );
        assert_eq!(value("d", "DATE"), "1767312000000000000");
        assert_eq!(value("v", "VARCHAR"), "1767225600000000007");
    }

    #[test]
    fn an_empty_interval_inside_another_is_not_an_overlap() {
        let rows = [
            (
                1,
                Some("2026-01-01T01:00:00Z"),
                Some("2026-01-01T04:00:00Z"),
                false,
            ),
            (
                1,
                Some("2026-01-01T02:00:00Z"),
                Some("2026-01-01T02:00:00Z"),
                false,
            ),
            (1, Some("2026-01-01T04:00:00Z"), None, true),
        ];
        assert_eq!(history("VARCHAR", &rows), counts(0, 0, 0));
        let db = memory(
            "CREATE TABLE h (id BIGINT, _fivetran_start VARCHAR, _fivetran_end VARCHAR,
                             _fivetran_active BOOLEAN);
             INSERT INTO h VALUES
               (1, '2026-01-01T01:00:00Z', '2026-01-01T04:00:00Z', false),
               (1, '2026-01-01T02:00:00Z', '2026-01-01T02:00:00Z', false);",
        );
        let report = table_report(&db, "h", Some(&["id", "_fivetran_start"]));
        assert_eq!(report.scd2_overlap_rows, Some(0));
        assert_eq!(report.scd2_invalid_interval_rows, Some(0));
        assert_eq!(report.duplicate_pk_rows, Some(0));
        assert_eq!(report.status, "ok", "{report:?}");
    }

    fn table_report(db: &Connection, table: &str, declared: Option<&[&str]>) -> TableContentReport {
        let declared = declared.map(|keys| keys.iter().map(|k| (*k).to_owned()).collect());
        verify_table(db, "main", table, declared.as_ref(), false).unwrap()
    }

    #[test]
    fn history_versions_are_unique_per_utc_start_instant_not_start_text() {
        let db = memory(
            "CREATE TABLE h (id BIGINT, _fivetran_start VARCHAR, _fivetran_end VARCHAR,
                             _fivetran_active BOOLEAN);
             INSERT INTO h VALUES
               (1, '2026-01-01T10:00:00+02:00', '2026-01-01T10:00:00+02:00', false),
               (1, '2026-01-01T08:00:00Z', '2026-01-01T08:00:00Z', false);",
        );
        let report = table_report(&db, "h", Some(&["id", "_fivetran_start"]));
        assert_eq!(report.primary_key_columns, ["id", "_fivetran_start"]);
        assert_eq!(report.duplicate_pk_rows, Some(1), "{report:?}");
        assert_eq!(report.scd2_overlap_rows, Some(0));
        assert_eq!(report.scd2_invalid_interval_rows, Some(0));
        assert_eq!(report.status, "anomaly");
        // Distinct instants 1ns apart stay distinct versions.
        let db = memory(&format!(
            "CREATE TABLE h (id BIGINT, _fivetran_start VARCHAR, _fivetran_end VARCHAR,
                             _fivetran_active BOOLEAN);
             INSERT INTO h VALUES (1, '{}', '{}', false), (1, '{}', NULL, true);",
            ns(1),
            ns(2),
            ns(2)
        ));
        let report = table_report(&db, "h", Some(&["id"]));
        assert_eq!(report.duplicate_pk_rows, Some(0), "{report:?}");
        assert_eq!(report.status, "ok");
    }

    #[test]
    fn a_composite_key_that_fails_to_resolve_still_keeps_its_columns_out_of_money() {
        let db = memory(
            "CREATE TABLE t (amount BIGINT, note VARCHAR);
             INSERT INTO t VALUES (987654321, 'ok');",
        );
        let report = table_report(&db, "t", Some(&["AMOUNT", "missing_id"]));
        assert_eq!(report.error, Some("declared primary key column is missing"));
        assert_eq!(report.status, "anomaly");
        assert!(report.monetary_totals.is_empty(), "{report:?}");
        let text = serde_json::to_string(&report).unwrap();
        assert!(!text.contains("987654321"), "{text}");
    }

    #[test]
    fn physical_duckdb_primary_keys_are_verified_and_never_money() {
        let db = memory(
            "CREATE SCHEMA src_sql;
             CREATE TABLE src_sql.orders (amount BIGINT PRIMARY KEY, note VARCHAR);
             INSERT INTO src_sql.orders VALUES (987654321, 'ok');",
        );
        let report = verify_table(&db, "src_sql", "orders", None, false).unwrap();
        assert_eq!(report.primary_key_columns, ["amount"]);
        assert_eq!(report.primary_key_source, "duckdb_primary_key");
        assert_eq!(report.duplicate_pk_rows, Some(0));
        assert_eq!(report.null_pk_rows, Some(0));
        assert!(report.monetary_totals.is_empty(), "{report:?}");
        assert_eq!(report.status, "ok");
        assert!(
            !serde_json::to_string(&report)
                .unwrap()
                .contains("987654321")
        );
        // A declared key elsewhere still leaves the physical key column out of money.
        let declared = vec!["note".to_owned()];
        let report = verify_table(&db, "src_sql", "orders", Some(&declared), false).unwrap();
        assert_eq!(report.primary_key_source, "spec");
        assert!(report.monetary_totals.is_empty(), "{report:?}");
        // Composite physical keys keep their declared order.
        let db = memory("CREATE TABLE u (x BIGINT, y BIGINT, total BIGINT, PRIMARY KEY (y, x));");
        assert_eq!(physical_primary_key(&db, "main", "u").unwrap(), ["y", "x"]);
        assert_eq!(table_report(&db, "u", None).primary_key_columns, ["y", "x"]);
    }

    #[test]
    fn the_post_close_digest_check_detects_modification() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("x.duckdb");
        std::fs::write(&path, b"original bytes").unwrap();
        let before = FileIdentity::capture(&path).unwrap();
        verify_snapshot(&path, &before).unwrap();
        // Same metadata but a different recorded digest: the fresh hash must catch it.
        let mut stale = before.clone();
        stale.sha256 = "0".repeat(64);
        assert!(matches!(
            verify_snapshot(&path, &stale),
            Err(EngineError::Changed)
        ));
        // A same-length rewrite.
        std::fs::write(&path, b"modified bytes").unwrap();
        assert!(matches!(
            verify_snapshot(&path, &before),
            Err(EngineError::Changed)
        ));
        // A replaced file.
        let other = dir.path().canonicalize().unwrap().join("y.duckdb");
        std::fs::write(&other, b"original bytes").unwrap();
        std::fs::rename(&other, &path).unwrap();
        assert!(matches!(
            verify_snapshot(&path, &before),
            Err(EngineError::Changed)
        ));
    }
}
