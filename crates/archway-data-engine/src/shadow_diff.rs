use crate::{EngineError, check_source, ident, literal, valid_identifier, wal_path};
use archway_data_core::pyfmt::{hex_lower, sha256_hex};
use archway_data_core::trusted_system_root;
use duckdb::{Config, Connection, params};
use rust_decimal::Decimal;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    fs::{Metadata, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub const SHADOW_DIFF_SCHEMA: &str = "archway.shadow-diff/1";

#[derive(Debug, Clone, Copy)]
pub enum ShadowDiffPreset {
    ShopifyFivetran,
}

struct PresetTable {
    name: &'static str,
    gid_type: &'static str,
    money: &'static [&'static str],
}

impl PresetTable {
    fn spec(&self) -> ShadowTableSpec {
        ShadowTableSpec::new(self.name, vec!["id".into()])
    }
}

impl ShadowDiffPreset {
    fn tables(self) -> &'static [PresetTable] {
        match self {
            Self::ShopifyFivetran => &[
                PresetTable {
                    name: "order",
                    gid_type: "Order",
                    money: &[
                        "total_price",
                        "subtotal_price",
                        "total_tax",
                        "total_discounts",
                        "total_refunded",
                    ],
                },
                PresetTable {
                    name: "order_line",
                    gid_type: "LineItem",
                    money: &["price", "total_discount"],
                },
                PresetTable {
                    name: "refund",
                    gid_type: "Refund",
                    money: &["total_refunded", "amount"],
                },
                PresetTable {
                    name: "customer",
                    gid_type: "Customer",
                    money: &["total_spent"],
                },
                PresetTable {
                    name: "product",
                    gid_type: "Product",
                    money: &[],
                },
                PresetTable {
                    name: "transaction",
                    gid_type: "OrderTransaction",
                    money: &["amount"],
                },
            ],
        }
    }

    fn table(self, name: &str) -> Option<&'static PresetTable> {
        self.tables()
            .iter()
            .find(|table| table.name.eq_ignore_ascii_case(name))
    }

    pub fn table_spec(self, name: &str) -> Option<ShadowTableSpec> {
        self.table(name).map(PresetTable::spec)
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ShadowTableSpec {
    pub archway_name: String,
    pub reference_name: String,
    pub primary_key: Vec<String>,
    pub money_columns: Vec<String>,
    pub date_column: Option<String>,
    pub currency_column: Option<String>,
}

impl ShadowTableSpec {
    pub fn new(name: &str, primary_key: Vec<String>) -> Self {
        Self {
            archway_name: name.into(),
            reference_name: name.into(),
            primary_key,
            ..Self::default()
        }
    }

    fn columns(&self) -> impl Iterator<Item = &String> {
        self.primary_key
            .iter()
            .chain(&self.money_columns)
            .chain(&self.date_column)
            .chain(&self.currency_column)
    }

    fn validate(&self) -> Result<(), EngineError> {
        let mut names = [&self.archway_name, &self.reference_name]
            .into_iter()
            .chain(self.columns());
        if self.primary_key.is_empty() || names.any(|name| !valid_identifier(name)) {
            return Err(EngineError::InvalidInput);
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ShadowDiffOptions {
    pub archway_db: PathBuf,
    pub reference_db: PathBuf,
    pub archway_schema: String,
    pub reference_schema: String,
    pub preset: Option<ShadowDiffPreset>,
    pub tables: Vec<ShadowTableSpec>,
    pub tolerance: Decimal,
    pub sample_limit: usize,
    /// Identity the caller pinned for `archway_db` (e.g. at MCP confinement); the run
    /// fails with [`EngineError::Changed`] unless the file still has it, before and after.
    pub pinned_archway: Option<FileIdentity>,
    /// Same as `pinned_archway`, for `reference_db`.
    pub pinned_reference: Option<FileIdentity>,
    /// Accept a matching partial comparison as `ready_to_cutover_partial`. Without it,
    /// any omitted table or one-sided money column makes the verdict `incomplete`.
    pub allow_partial: bool,
}

impl Default for ShadowDiffOptions {
    fn default() -> Self {
        Self {
            archway_db: PathBuf::new(),
            reference_db: PathBuf::new(),
            archway_schema: String::new(),
            reference_schema: String::new(),
            preset: None,
            tables: Vec::new(),
            tolerance: Decimal::ZERO,
            sample_limit: 10,
            pinned_archway: None,
            pinned_reference: None,
            allow_partial: false,
        }
    }
}

impl ShadowDiffOptions {
    pub fn set_tolerance(&mut self, value: &str) -> Result<(), EngineError> {
        if !value.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
            return Err(EngineError::InvalidInput);
        }
        self.tolerance = Decimal::from_str_exact(value).map_err(|_| EngineError::InvalidInput)?;
        Ok(())
    }
}

#[derive(Debug, Serialize)]
pub struct ShadowDiffReport {
    pub schema: &'static str,
    pub archway_schema: String,
    pub reference_schema: String,
    pub archway_db_sha256: String,
    pub reference_db_sha256: String,
    pub tolerance: String,
    pub tables_compared: usize,
    pub skipped_preset_tables: Vec<String>,
    pub tables: Vec<ShadowTableReport>,
    /// What the comparison covered. Only `complete` coverage can be `ready_to_cutover`.
    pub coverage: ShadowCoverage,
    pub verdict: &'static str,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub certificate_sha256: String,
}

/// Machine-readable scope of a shadow comparison.
#[derive(Debug, Clone, Serialize)]
pub struct ShadowCoverage {
    /// `full_preset` when the built-in preset ran, else `custom_tables`.
    pub mode: &'static str,
    pub requested_tables: Vec<String>,
    pub compared_tables: Vec<String>,
    /// Requested tables missing from either snapshot (or both).
    pub omitted_tables: Vec<String>,
    /// Preset money columns found on only one side of a compared table.
    pub one_sided_money_columns: Vec<OneSidedMoneyColumn>,
    /// Nothing requested was omitted and no money column was one-sided.
    pub complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OneSidedMoneyColumn {
    pub table: String,
    pub column: String,
    /// `archway_only` or `reference_only`.
    pub present_on: &'static str,
}

#[derive(Debug, Default, Serialize)]
pub struct ShadowTableReport {
    #[serde(flatten)]
    pub spec: ShadowTableSpec,
    pub status: &'static str,
    pub archway_rows: i64,
    pub reference_rows: i64,
    pub row_delta: i64,
    pub archway_duplicate_pk_rows: i64,
    pub reference_duplicate_pk_rows: i64,
    pub only_in_archway_count: i64,
    pub only_in_reference_count: i64,
    pub only_in_archway_key_hashes: Vec<String>,
    pub only_in_reference_key_hashes: Vec<String>,
    pub one_sided_money_columns: Vec<String>,
    pub money_comparisons: Vec<ShadowMoneyComparison>,
    /// Side holding each entry of `one_sided_money_columns`.
    #[serde(skip)]
    one_sided_present_on: BTreeMap<String, &'static str>,
}

#[derive(Debug, Serialize)]
pub struct ShadowMoneyComparison {
    pub event_date: String,
    pub currency: String,
    pub column: String,
    pub archway: String,
    pub reference: String,
    pub archway_non_null_count: i64,
    pub reference_non_null_count: i64,
    pub delta: String,
    pub within_tolerance: bool,
}

pub(crate) fn file_digest(path: &Path) -> Result<(String, Metadata), EngineError> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(EngineError::InvalidInput);
    }
    let mut digest = Sha256::new();
    let mut buffer = vec![0; 1 << 20];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    Ok((hex_lower(&digest.finalize()), metadata))
}

/// A file's pinned identity: device, inode, length, modification and change times and the
/// full SHA-256 of its bytes. Two captures are equal only if nothing observable changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileIdentity {
    pub dev: u64,
    pub ino: u64,
    pub len: u64,
    pub mtime_ns: i128,
    pub ctime_ns: i128,
    pub sha256: String,
}

impl FileIdentity {
    fn of(sha256: String, metadata: &Metadata) -> Self {
        let ns = |secs: i64, nsec: i64| i128::from(secs) * 1_000_000_000 + i128::from(nsec);
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
            len: metadata.len(),
            mtime_ns: ns(metadata.mtime(), metadata.mtime_nsec()),
            ctime_ns: ns(metadata.ctime(), metadata.ctime_nsec()),
            sha256,
        }
    }

    /// Hash `path` (never following a final symlink) and record its metadata.
    pub fn capture(path: &Path) -> Result<Self, EngineError> {
        let (sha256, metadata) = file_digest(path)?;
        Ok(Self::of(sha256, &metadata))
    }
}

/// The identity captured before a read-only pass, re-checked after the database closed:
/// the path is still a plain file with no WAL, its metadata is unchanged, and a fresh
/// full-file SHA-256 equals the first. Any difference is [`EngineError::Changed`].
pub(crate) fn verify_snapshot(path: &Path, before: &FileIdentity) -> Result<(), EngineError> {
    check_source(path)?;
    if wal_path(path).try_exists()? {
        return Err(EngineError::ActiveWal);
    }
    let after = path.symlink_metadata()?;
    // Cheap metadata first, then the full digest, which catches same-size rewrites whose
    // timestamps were restored.
    if FileIdentity::of(before.sha256.clone(), &after) != *before
        || FileIdentity::capture(path)? != *before
    {
        return Err(EngineError::Changed);
    }
    Ok(())
}

type ColumnTypes = BTreeMap<String, String>;
type Columns = BTreeMap<String, ColumnTypes>;

fn columns(db: &Connection, catalog: &str, schema: &str) -> Result<Columns, EngineError> {
    let mut statement = db.prepare(
        "SELECT lower(table_name), lower(column_name), data_type FROM information_schema.columns
         WHERE table_catalog = ? AND lower(table_schema) = lower(?)",
    )?;
    let mut rows = statement.query(params![catalog, schema])?;
    let mut columns = Columns::new();
    while let Some(row) = rows.next()? {
        columns
            .entry(row.get(0)?)
            .or_default()
            .insert(row.get(1)?, row.get(2)?);
    }
    Ok(columns)
}

/// Record a money column present on only one side, without summing it on either side.
fn record_one_sided(table: &mut ShadowTableReport, column: &str, on_archway: bool) {
    let column = column.to_ascii_lowercase();
    let side = if on_archway {
        "archway_only"
    } else {
        "reference_only"
    };
    if table
        .one_sided_present_on
        .insert(column.clone(), side)
        .is_none()
    {
        table.one_sided_money_columns.push(column);
    }
}

/// `both_tables` is whether the table exists on both sides. Only then can a column be
/// judged one-sided: an explicitly requested money column on exactly one side moves to
/// the coverage report, while one on neither side stays requested and is refused later.
fn infer_columns(
    table: &mut ShadowTableReport,
    preset: Option<&PresetTable>,
    left: &ColumnTypes,
    right: &ColumnTypes,
    both_tables: bool,
) {
    if both_tables {
        for column in std::mem::take(&mut table.spec.money_columns) {
            let name = column.to_ascii_lowercase();
            match (left.contains_key(&name), right.contains_key(&name)) {
                (true, false) => record_one_sided(table, &name, true),
                (false, true) => record_one_sided(table, &name, false),
                _ => table.spec.money_columns.push(column),
            }
        }
    }
    let shared = |column: &str| left.contains_key(column) && right.contains_key(column);
    let either = |column: &str| left.contains_key(column) || right.contains_key(column);
    if let Some(preset) = preset {
        for &column in preset.money {
            if left.contains_key(column) != right.contains_key(column) {
                record_one_sided(table, column, left.contains_key(column));
            } else if shared(column)
                && !table
                    .spec
                    .money_columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(column))
            {
                table.spec.money_columns.push(column.into());
            }
        }
    }
    table.one_sided_money_columns.sort();
    let spec = &mut table.spec;
    if preset.is_some()
        && !spec.money_columns.is_empty()
        && spec.date_column.is_none()
        && either("created_at")
    {
        spec.date_column = Some("created_at".into());
    }
    if !spec.money_columns.is_empty() && spec.currency_column.is_none() {
        spec.currency_column = if preset.is_none() && either("currency") {
            Some("currency".into())
        } else {
            ["currency", "presentment_currency", "currency_code"]
                .into_iter()
                .find(|name| shared(name))
                .map(str::to_owned)
        };
    }
    spec.money_columns.sort();
}

fn compare_keys(
    db: &Connection,
    a: &str,
    r: &str,
    table: &mut ShadowTableReport,
    limit: usize,
    preset: Option<&PresetTable>,
) -> Result<(), EngineError> {
    let key = table
        .spec
        .primary_key
        .iter()
        .map(|column| {
            let mut value = format!("{}::VARCHAR", ident(column));
            if let Some(preset) = preset
                && column.eq_ignore_ascii_case("id")
            {
                let gid_type = preset.gid_type;
                value = format!(
                    r"regexp_replace({value}, '^gid://shopify/{gid_type}/([0-9]+)$', '\1')"
                );
            }
            format!("length({value})::VARCHAR || ':' || {value}")
        })
        .collect::<Vec<_>>()
        .join(" || ");
    let samples = |missing: &str| {
        if limit == 0 {
            "NULL::VARCHAR".to_owned()
        } else {
            format!("array_to_string(min(sha256(k), {limit}) FILTER (WHERE {missing} = 0), ',')")
        }
    };
    let sql = format!(
        "WITH keys_by_side(k, is_archway) AS (
            SELECT {key}, true FROM {a}
            UNION ALL
            SELECT {key}, false FROM {r}
         ), counts AS (
            SELECT k, count(*) FILTER (WHERE is_archway) AS na,
                      count(*) FILTER (WHERE NOT is_archway) AS nr
            FROM keys_by_side GROUP BY k
         )
         SELECT count(*) FILTER (WHERE k IS NULL),
                coalesce(sum(na), 0)::BIGINT, coalesce(sum(nr), 0)::BIGINT,
                count(*) FILTER (WHERE na > 0), count(*) FILTER (WHERE nr > 0),
                count(*) FILTER (WHERE nr = 0), count(*) FILTER (WHERE na = 0),
                {}, {}
         FROM counts",
        samples("nr"),
        samples("na")
    );
    let nulls: i64 = db.query_row(&sql, [], |row| {
        let samples = |index: usize| -> duckdb::Result<Vec<String>> {
            let text: Option<String> = row.get(index)?;
            Ok(text
                .unwrap_or_default()
                .split_terminator(',')
                .map(str::to_owned)
                .collect())
        };
        table.archway_rows = row.get(1)?;
        table.reference_rows = row.get(2)?;
        table.row_delta = table.archway_rows - table.reference_rows;
        table.archway_duplicate_pk_rows = table.archway_rows - row.get::<_, i64>(3)?;
        table.reference_duplicate_pk_rows = table.reference_rows - row.get::<_, i64>(4)?;
        table.only_in_archway_count = row.get(5)?;
        table.only_in_reference_count = row.get(6)?;
        table.only_in_archway_key_hashes = samples(7)?;
        table.only_in_reference_key_hashes = samples(8)?;
        row.get(0)
    })?;
    if nulls != 0 {
        return Err(EngineError::InvalidInput);
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct MoneyTotal {
    sum: Decimal,
    non_null_count: i64,
}

type MoneyTotals = BTreeMap<(String, String, String), MoneyTotal>;

fn money_totals(
    db: &Connection,
    relation: &str,
    spec: &ShadowTableSpec,
    columns: &ColumnTypes,
) -> Result<MoneyTotals, EngineError> {
    let date = spec.date_column.as_deref().map_or_else(
        || "'ALL'".to_owned(),
        |name| {
            let col = ident(name);
            let key = name.to_ascii_lowercase();
            let utc = match columns[&key].as_str() {
                "TIMESTAMP WITH TIME ZONE" => format!("make_timestamp(epoch_us({col}))"),
                "VARCHAR" => format!("make_timestamp(epoch_us({col}::TIMESTAMPTZ))"),
                _ => col,
            };
            format!("coalesce(CAST(CAST({utc} AS DATE) AS VARCHAR), 'UNKNOWN')")
        },
    );
    let currency = spec.currency_column.as_deref().map_or_else(
        || "NULL::VARCHAR".to_owned(),
        |name| format!("CAST({} AS VARCHAR)", ident(name)),
    );
    let sums = spec
        .money_columns
        .iter()
        .map(|name| {
            let col = ident(name);
            format!(
                "COUNT({col}), COALESCE(CAST(SUM(CAST({col} AS DECIMAL(38,6))) AS VARCHAR), '0')"
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {date}, {currency}, {sums} FROM {relation} GROUP BY 1, 2");
    let mut stmt = db.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut totals = MoneyTotals::new();
    while let Some(row) = rows.next()? {
        let date: String = row.get(0)?;
        let currency = match row.get::<_, Option<String>>(1)? {
            None if spec.currency_column.is_none() => "UNSCOPED".to_owned(),
            None => "UNKNOWN".to_owned(),
            Some(code) if code.len() == 3 && code.bytes().all(|b| b.is_ascii_uppercase()) => code,
            Some(_) => return Err(EngineError::InvalidInput),
        };
        for (i, column) in spec.money_columns.iter().enumerate() {
            let non_null_count = row.get(2 + 2 * i)?;
            let value: String = row.get(3 + 2 * i)?;
            let sum = Decimal::from_str_exact(&value).map_err(|_| EngineError::Database)?;
            totals.insert(
                (date.clone(), currency.clone(), column.clone()),
                MoneyTotal {
                    sum,
                    non_null_count,
                },
            );
        }
    }
    Ok(totals)
}

fn format_money(value: Decimal) -> String {
    if value.normalize().scale() <= 4 {
        format!("{value:.4}")
    } else {
        value.to_string()
    }
}

fn compare_money(
    left: MoneyTotals,
    right: MoneyTotals,
    tolerance: Decimal,
) -> Result<Vec<ShadowMoneyComparison>, EngineError> {
    let mut comparisons = Vec::new();
    for key in left.keys().chain(right.keys()).collect::<BTreeSet<_>>() {
        let (event_date, currency, column) = key;
        let a = left.get(key).copied().unwrap_or_default();
        let r = right.get(key).copied().unwrap_or_default();
        let delta = a
            .sum
            .checked_sub(r.sum)
            .filter(|d| d.scale() == a.sum.scale().max(r.sum.scale()))
            .ok_or(EngineError::Database)?;
        comparisons.push(ShadowMoneyComparison {
            event_date: event_date.clone(),
            currency: currency.clone(),
            column: column.clone(),
            archway: format_money(a.sum),
            reference: format_money(r.sum),
            archway_non_null_count: a.non_null_count,
            reference_non_null_count: r.non_null_count,
            delta: format_money(delta),
            within_tolerance: left.contains_key(key)
                && right.contains_key(key)
                && a.non_null_count == r.non_null_count
                && delta.abs() <= tolerance,
        });
    }
    Ok(comparisons)
}

fn compare_table(
    db: &Connection,
    options: &ShadowDiffOptions,
    reference_catalog: &str,
    left: &Columns,
    right: &Columns,
    spec: ShadowTableSpec,
) -> Result<ShadowTableReport, EngineError> {
    let mut table = ShadowTableReport {
        spec,
        status: "missing_archway",
        ..Default::default()
    };
    let spec = &table.spec;
    if reference_catalog == "archway"
        && options
            .archway_schema
            .eq_ignore_ascii_case(&options.reference_schema)
        && spec.archway_name.eq_ignore_ascii_case(&spec.reference_name)
    {
        return Err(EngineError::InvalidInput);
    }
    let a_cols = left.get(&spec.archway_name.to_ascii_lowercase());
    let r_cols = right.get(&spec.reference_name.to_ascii_lowercase());
    let preset = options.preset.and_then(|p| p.table(&spec.archway_name));
    let empty = ColumnTypes::new();
    infer_columns(
        &mut table,
        preset,
        a_cols.unwrap_or(&empty),
        r_cols.unwrap_or(&empty),
        a_cols.is_some() && r_cols.is_some(),
    );
    let spec = &table.spec;
    if spec.money_columns.iter().any(|column| {
        spec.primary_key
            .iter()
            .any(|key| key.eq_ignore_ascii_case(column))
    }) {
        return Err(EngineError::InvalidInput);
    }
    let Some(a_cols) = a_cols else {
        return Ok(table);
    };
    let Some(r_cols) = r_cols else {
        table.status = "missing_reference";
        return Ok(table);
    };
    for column in spec.columns() {
        let name = column.to_ascii_lowercase();
        if !a_cols.contains_key(&name) || !r_cols.contains_key(&name) {
            return Err(EngineError::InvalidInput);
        }
    }
    let a = format!(
        "archway.{}.{}",
        ident(&options.archway_schema),
        ident(&spec.archway_name)
    );
    let r = format!(
        "{reference_catalog}.{}.{}",
        ident(&options.reference_schema),
        ident(&spec.reference_name)
    );
    compare_keys(db, &a, &r, &mut table, options.sample_limit.min(50), preset)?;
    if !table.spec.money_columns.is_empty() {
        table.money_comparisons = compare_money(
            money_totals(db, &a, &table.spec, a_cols)?,
            money_totals(db, &r, &table.spec, r_cols)?,
            options.tolerance,
        )?;
    }
    table.status = if table.row_delta == 0
        && table.only_in_archway_count == 0
        && table.only_in_reference_count == 0
        && table.archway_duplicate_pk_rows == 0
        && table.reference_duplicate_pk_rows == 0
        && table.money_comparisons.iter().all(|m| m.within_tolerance)
    {
        "match"
    } else {
        "mismatch"
    };
    Ok(table)
}

pub fn shadow_diff(options: &ShadowDiffOptions) -> Result<ShadowDiffReport, EngineError> {
    if !valid_identifier(&options.archway_schema)
        || !valid_identifier(&options.reference_schema)
        || options.tolerance < Decimal::ZERO
        || (options.tables.is_empty() && options.preset.is_none())
    {
        return Err(EngineError::InvalidInput);
    }
    let mut specs = BTreeMap::new();
    for spec in &options.tables {
        spec.validate()?;
        if specs
            .insert(spec.archway_name.to_ascii_lowercase(), spec.clone())
            .is_some()
        {
            return Err(EngineError::InvalidInput);
        }
    }
    let archway_db = trusted_system_root(&options.archway_db);
    let reference_db = trusted_system_root(&options.reference_db);
    check_source(&archway_db)?;
    check_source(&reference_db)?;
    let a = archway_db.canonicalize()?;
    let r = reference_db.canonicalize()?;
    if wal_path(&a).try_exists()? || wal_path(&r).try_exists()? {
        return Err(EngineError::ActiveWal);
    }
    let a_id = FileIdentity::capture(&a)?;
    let r_id = if a == r {
        a_id.clone()
    } else {
        FileIdentity::capture(&r)?
    };
    for (pinned, actual) in [
        (&options.pinned_archway, &a_id),
        (&options.pinned_reference, &r_id),
    ] {
        if pinned.as_ref().is_some_and(|pin| pin != actual) {
            return Err(EngineError::Changed);
        }
    }
    let archway_db_sha256 = a_id.sha256.clone();
    let reference_db_sha256 = r_id.sha256.clone();
    let config = Config::default()
        .with("autoinstall_known_extensions", "false")?
        .enable_autoload_extension(false)?
        .with("allow_persistent_secrets", "false")?
        .threads(1)?;
    let db = Connection::open_in_memory_with_flags(config)?;
    db.execute_batch(&format!("ATTACH {} AS archway (READ_ONLY)", literal(&a)?))?;
    let reference_catalog = if a_id.dev == r_id.dev && a_id.ino == r_id.ino {
        "archway"
    } else {
        db.execute_batch(&format!("ATTACH {} AS reference (READ_ONLY)", literal(&r)?))?;
        "reference"
    };
    db.execute_batch("SET enable_external_access = false")?;

    let left = columns(&db, "archway", &options.archway_schema)?;
    let right = columns(&db, reference_catalog, &options.reference_schema)?;
    let mut skipped_preset_tables = Vec::new();
    if let Some(preset) = options.preset {
        for table in preset.tables() {
            let name = table.name;
            if !left.contains_key(name) && !right.contains_key(name) && !specs.contains_key(name) {
                skipped_preset_tables.push(name.to_owned());
            } else {
                specs.entry(name.into()).or_insert_with(|| table.spec());
            }
        }
    }
    let mut tables = Vec::new();
    for spec in specs.into_values() {
        tables.push(compare_table(
            &db,
            options,
            reference_catalog,
            &left,
            &right,
            spec,
        )?);
    }
    db.close().map_err(|_| EngineError::Database)?;
    verify_snapshot(&a, &a_id)?;
    verify_snapshot(&r, &r_id)?;
    let tables_compared = tables
        .iter()
        .filter(|t| matches!(t.status, "match" | "mismatch"))
        .count();
    let coverage = coverage(options, &tables, &skipped_preset_tables);
    let compared: Vec<_> = tables
        .iter()
        .filter(|t| matches!(t.status, "match" | "mismatch"))
        .collect();
    // Fail closed: an omitted table or one-sided money column is never a full cutover.
    let verdict = if compared.is_empty() || (!coverage.complete && !options.allow_partial) {
        "incomplete"
    } else if compared
        .iter()
        .all(|t| t.archway_rows == 0 && t.reference_rows == 0)
    {
        "unverified_empty"
    } else if compared.iter().all(|t| t.status == "match") {
        if coverage.complete {
            "ready_to_cutover"
        } else {
            "ready_to_cutover_partial"
        }
    } else {
        "mismatch"
    };
    let mut report = ShadowDiffReport {
        schema: SHADOW_DIFF_SCHEMA,
        archway_schema: options.archway_schema.clone(),
        reference_schema: options.reference_schema.clone(),
        archway_db_sha256,
        reference_db_sha256,
        tolerance: options.tolerance.normalize().to_string(),
        skipped_preset_tables,
        tables_compared,
        tables,
        coverage,
        verdict,
        certificate_sha256: String::new(),
    };
    let mut payload = serde_json::to_value(&report).map_err(|_| EngineError::InvalidInput)?;
    payload.sort_all_objects();
    report.certificate_sha256 =
        sha256_hex(&serde_json::to_vec(&payload).map_err(|_| EngineError::InvalidInput)?);
    Ok(report)
}

fn coverage(
    options: &ShadowDiffOptions,
    tables: &[ShadowTableReport],
    skipped_preset_tables: &[String],
) -> ShadowCoverage {
    let mut requested: Vec<String> = tables
        .iter()
        .map(|t| t.spec.archway_name.to_ascii_lowercase())
        .chain(skipped_preset_tables.iter().cloned())
        .collect();
    requested.sort();
    let mut compared = Vec::new();
    let mut omitted: Vec<String> = skipped_preset_tables.to_vec();
    let mut one_sided = Vec::new();
    for table in tables {
        let name = table.spec.archway_name.to_ascii_lowercase();
        if !matches!(table.status, "match" | "mismatch") {
            omitted.push(name);
            continue;
        }
        for (column, side) in &table.one_sided_present_on {
            one_sided.push(OneSidedMoneyColumn {
                table: name.clone(),
                column: column.clone(),
                present_on: side,
            });
        }
        compared.push(name);
    }
    compared.sort();
    omitted.sort();
    ShadowCoverage {
        mode: if options.preset.is_some() {
            "full_preset"
        } else {
            "custom_tables"
        },
        complete: omitted.is_empty() && one_sided.is_empty(),
        requested_tables: requested,
        compared_tables: compared,
        omitted_tables: omitted,
        one_sided_money_columns: one_sided,
    }
}

pub fn render_shadow_diff_markdown(report: &ShadowDiffReport) -> String {
    let mut md = format!(
        "# Cutover readiness certificate\n\nVerdict `{}`\n\nCompared {} of {} tables with a money tolerance of {}.\n\n\
         Certificate SHA-256 `{}`\n\n\
         | Database | Schema | File SHA-256 |\n| --- | --- | --- |\n\
         | Archway | `{}` | `{}` |\n| Reference | `{}` | `{}` |\n\n\
         ## Table differences\n\n\
         Deltas subtract reference from Archway. Duplicate counts include rows beyond the first per key.\n\n\
         | Archway table | Reference table | Status | Archway rows | Reference rows | Row delta | Only in Archway | Only in reference | Archway duplicates | Reference duplicates |\n\
         | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n",
        report.verdict,
        report.tables_compared,
        report.tables.len() + report.skipped_preset_tables.len(),
        report.tolerance,
        report.certificate_sha256,
        report.archway_schema,
        report.archway_db_sha256,
        report.reference_schema,
        report.reference_db_sha256,
    );
    for t in &report.tables {
        let _ = write!(
            md,
            "| `{}` | `{}` | `{}` |",
            t.spec.archway_name, t.spec.reference_name, t.status
        );
        if t.status.starts_with("missing_") {
            md.push_str(" - | - | - | - | - | - | - |\n");
        } else {
            let _ = writeln!(
                md,
                " {} | {} | {} | {} | {} | {} | {} |",
                t.archway_rows,
                t.reference_rows,
                t.row_delta,
                t.only_in_archway_count,
                t.only_in_reference_count,
                t.archway_duplicate_pk_rows,
                t.reference_duplicate_pk_rows
            );
        }
    }
    let _ = writeln!(
        md,
        "\nCoverage `{}` is {}. Omitted tables: {}. One-sided money columns: {}.",
        report.coverage.mode,
        if report.coverage.complete {
            "complete"
        } else {
            "incomplete"
        },
        list_or_none(report.coverage.omitted_tables.iter().map(String::as_str)),
        list_or_none(
            report
                .coverage
                .one_sided_money_columns
                .iter()
                .map(|c| format!("{}.{} ({})", c.table, c.column, c.present_on))
        ),
    );
    if !report.skipped_preset_tables.is_empty() {
        let _ = writeln!(
            md,
            "\nSkipped `{}` because both snapshots omit these preset tables.",
            report.skipped_preset_tables.join("`, `")
        );
    }
    for table in &report.tables {
        if !table.one_sided_money_columns.is_empty() {
            let _ = writeln!(
                md,
                "\nFor `{}`, skipped money columns found on only one side (`{}`).",
                table.spec.archway_name,
                table.one_sided_money_columns.join("`, `")
            );
        }
    }
    md.push_str("\n## Money totals\n\n`UNSCOPED` means no shared currency column. Currency `ALL` means Albanian lek.\n\nA match requires equal non-null counts and a delta within tolerance.\n\n| Table | Event date | Currency | Column | Archway | Reference | Archway non-null | Reference non-null | Delta | Within tolerance |\n\
                 | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |\n");
    for table in &report.tables {
        for m in &table.money_comparisons {
            let _ = writeln!(
                md,
                "| `{}` | {} | {} | `{}` | {} | {} | {} | {} | {} | {} |",
                table.spec.archway_name,
                m.event_date,
                m.currency,
                m.column,
                m.archway,
                m.reference,
                m.archway_non_null_count,
                m.reference_non_null_count,
                m.delta,
                if m.within_tolerance { "yes" } else { "no" }
            );
        }
    }
    md.push_str("\nThe certificate excludes customer rows and raw keys. JSON key samples contain only SHA-256 hashes.\n");
    md
}

fn list_or_none<T: AsRef<str>>(items: impl Iterator<Item = T>) -> String {
    let items: Vec<String> = items.map(|i| format!("`{}`", i.as_ref())).collect();
    if items.is_empty() {
        "none".into()
    } else {
        items.join(", ")
    }
}
