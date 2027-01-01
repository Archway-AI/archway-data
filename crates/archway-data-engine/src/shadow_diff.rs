use crate::{EngineError, check_source, ident, literal, valid_identifier, wal_path};
use archway_data_core::pyfmt::{hex_lower, sha256_hex};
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
    str::FromStr,
};

pub const SHADOW_DIFF_SCHEMA: &str = "archway.shadow-diff/1";

#[derive(Debug, Clone, Copy)]
pub enum ShadowDiffPreset {
    ShopifyFivetran,
}

impl ShadowDiffPreset {
    fn tables(self) -> &'static [(&'static str, &'static [&'static str])] {
        match self {
            Self::ShopifyFivetran => &[
                (
                    "order",
                    &[
                        "total_price",
                        "subtotal_price",
                        "total_tax",
                        "total_discounts",
                        "total_refunded",
                    ],
                ),
                ("order_line", &["price", "total_discount"]),
                ("refund", &["total_refunded", "amount"]),
                ("customer", &["total_spent"]),
                ("product", &[]),
                ("transaction", &["amount"]),
            ],
        }
    }

    pub fn table_spec(self, name: &str) -> Option<ShadowTableSpec> {
        self.tables()
            .iter()
            .find(|(table, _)| table.eq_ignore_ascii_case(name))
            .map(|(table, _)| ShadowTableSpec::new(table, vec!["id".into()]))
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
    pub tables: Vec<ShadowTableReport>,
    pub verdict: &'static str,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub certificate_sha256: String,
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
    pub money_comparisons: Vec<ShadowMoneyComparison>,
}

#[derive(Debug, Serialize)]
pub struct ShadowMoneyComparison {
    pub event_date: String,
    pub currency: String,
    pub column: String,
    pub archway: String,
    pub reference: String,
    pub delta: String,
    pub within_tolerance: bool,
}

fn file_digest(path: &Path) -> Result<(String, Metadata), EngineError> {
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

fn verify_snapshot(path: &Path, before: &Metadata) -> Result<(), EngineError> {
    check_source(path)?;
    if wal_path(path).try_exists()? {
        return Err(EngineError::ActiveWal);
    }
    let after = path.symlink_metadata()?;
    if before.dev() != after.dev()
        || before.ino() != after.ino()
        || before.len() != after.len()
        || before.modified()? != after.modified()?
        || before.ctime() != after.ctime()
        || before.ctime_nsec() != after.ctime_nsec()
    {
        return Err(EngineError::File);
    }
    Ok(())
}

type Columns = BTreeMap<String, BTreeSet<String>>;

fn columns(db: &Connection, catalog: &str, schema: &str) -> Result<Columns, EngineError> {
    let mut statement = db.prepare(
        "SELECT lower(table_name), lower(column_name) FROM information_schema.columns
         WHERE table_catalog = ? AND lower(table_schema) = lower(?)",
    )?;
    let mut rows = statement.query(params![catalog, schema])?;
    let mut columns = Columns::new();
    while let Some(row) = rows.next()? {
        columns.entry(row.get(0)?).or_default().insert(row.get(1)?);
    }
    Ok(columns)
}

fn resolve_tables(
    mut tables: BTreeMap<String, ShadowTableSpec>,
    preset: Option<ShadowDiffPreset>,
    a: &Columns,
    r: &Columns,
) -> Vec<ShadowTableSpec> {
    if let Some(preset) = preset {
        for &(name, candidates) in preset.tables() {
            if !a.contains_key(name) && !r.contains_key(name) && !tables.contains_key(name) {
                continue;
            }
            let spec = tables
                .entry(name.into())
                .or_insert_with(|| ShadowTableSpec::new(name, vec!["id".into()]));
            let (Some(left), Some(right)) = (
                a.get(name),
                r.get(&spec.reference_name.to_ascii_lowercase()),
            ) else {
                continue;
            };
            let present = |column: &str| left.contains(column) || right.contains(column);
            for &column in candidates {
                if present(column)
                    && !spec
                        .money_columns
                        .iter()
                        .any(|c| c.eq_ignore_ascii_case(column))
                {
                    spec.money_columns.push(column.into());
                }
            }
            if !spec.money_columns.is_empty() && spec.date_column.is_none() && present("created_at")
            {
                spec.date_column = Some("created_at".into());
            }
        }
    }
    for (name, spec) in &mut tables {
        if !spec.money_columns.is_empty()
            && spec.currency_column.is_none()
            && [
                a.get(name),
                r.get(&spec.reference_name.to_ascii_lowercase()),
            ]
            .into_iter()
            .flatten()
            .any(|cols| cols.contains("currency"))
        {
            spec.currency_column = Some("currency".into());
        }
        spec.money_columns.sort();
    }
    tables.into_values().collect()
}

fn compare_keys(
    db: &Connection,
    a: &str,
    r: &str,
    table: &mut ShadowTableReport,
    limit: usize,
) -> Result<(), EngineError> {
    let key = table
        .spec
        .primary_key
        .iter()
        .map(|column| {
            let col = ident(column);
            format!("length({col}::VARCHAR)::VARCHAR || ':' || {col}::VARCHAR")
        })
        .collect::<Vec<_>>()
        .join(" || ");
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
                array_to_string(min(sha256(k), {limit}) FILTER (WHERE nr = 0), ','),
                array_to_string(min(sha256(k), {limit}) FILTER (WHERE na = 0), ',')
         FROM counts"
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

type MoneyTotals = BTreeMap<(String, String, String), Decimal>;

fn money_totals(
    db: &Connection,
    relation: &str,
    spec: &ShadowTableSpec,
) -> Result<MoneyTotals, EngineError> {
    let date = spec.date_column.as_deref().map_or_else(
        || "'ALL'".to_owned(),
        |name| {
            format!(
                "coalesce(CAST(CAST({} AS DATE) AS VARCHAR), 'UNKNOWN')",
                ident(name)
            )
        },
    );
    let currency = spec.currency_column.as_deref().map_or_else(
        || "'ALL'".to_owned(),
        |name| format!("coalesce(CAST({} AS VARCHAR), 'UNKNOWN')", ident(name)),
    );
    let sums = spec
        .money_columns
        .iter()
        .map(|name| {
            format!(
                "CAST(SUM(CAST({} AS DECIMAL(18,4))) AS VARCHAR)",
                ident(name)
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
        let currency: String = row.get(1)?;
        if !(currency == "UNKNOWN"
            || currency.len() == 3 && currency.bytes().all(|b| b.is_ascii_uppercase()))
        {
            return Err(EngineError::InvalidInput);
        }
        for (i, column) in spec.money_columns.iter().enumerate() {
            let value: String = row.get(i + 2)?;
            let total = Decimal::from_str(&value).map_err(|_| EngineError::Database)?;
            if total.to_string() != value {
                return Err(EngineError::Database);
            }
            totals.insert((date.clone(), currency.clone(), column.clone()), total);
        }
    }
    Ok(totals)
}

fn compare_money(
    left: MoneyTotals,
    right: MoneyTotals,
    tolerance: Decimal,
) -> Result<Vec<ShadowMoneyComparison>, EngineError> {
    let mut comparisons = Vec::new();
    let zero = Decimal::new(0, 4);
    for key in left.keys().chain(right.keys()).collect::<BTreeSet<_>>() {
        let (event_date, currency, column) = key;
        let a = left.get(key).copied().unwrap_or(zero);
        let r = right.get(key).copied().unwrap_or(zero);
        let delta = a
            .checked_sub(r)
            .filter(|d| d.scale() == 4)
            .ok_or(EngineError::Database)?;
        comparisons.push(ShadowMoneyComparison {
            event_date: event_date.clone(),
            currency: currency.clone(),
            column: column.clone(),
            archway: format!("{a:.4}"),
            reference: format!("{r:.4}"),
            delta: format!("{delta:.4}"),
            within_tolerance: delta.abs() <= tolerance,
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
    if spec.money_columns.iter().any(|column| {
        spec.primary_key
            .iter()
            .any(|key| key.eq_ignore_ascii_case(column))
    }) {
        return Err(EngineError::InvalidInput);
    }
    let Some(a_cols) = left.get(&spec.archway_name.to_ascii_lowercase()) else {
        return Ok(table);
    };
    let Some(r_cols) = right.get(&spec.reference_name.to_ascii_lowercase()) else {
        table.status = "missing_reference";
        return Ok(table);
    };
    for column in spec.columns() {
        let name = column.to_ascii_lowercase();
        if !a_cols.contains(&name) || !r_cols.contains(&name) {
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
    compare_keys(db, &a, &r, &mut table, options.sample_limit.clamp(1, 50))?;
    if !table.spec.money_columns.is_empty() {
        table.money_comparisons = compare_money(
            money_totals(db, &a, &table.spec)?,
            money_totals(db, &r, &table.spec)?,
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
    check_source(&options.archway_db)?;
    check_source(&options.reference_db)?;
    let a = options.archway_db.canonicalize()?;
    let r = options.reference_db.canonicalize()?;
    if wal_path(&a).try_exists()? || wal_path(&r).try_exists()? {
        return Err(EngineError::ActiveWal);
    }
    let (archway_db_sha256, a_meta) = file_digest(&a)?;
    let (reference_db_sha256, r_meta) = if a == r {
        (archway_db_sha256.clone(), a_meta.clone())
    } else {
        file_digest(&r)?
    };
    let config = Config::default()
        .with("autoinstall_known_extensions", "false")?
        .with("autoload_known_extensions", "false")?
        .with("allow_persistent_secrets", "false")?
        .threads(1)?;
    let db = Connection::open_in_memory_with_flags(config)?;
    db.execute_batch(&format!("ATTACH {} AS archway (READ_ONLY)", literal(&a)?))?;
    let reference_catalog = if a == r {
        "archway"
    } else {
        db.execute_batch(&format!("ATTACH {} AS reference (READ_ONLY)", literal(&r)?))?;
        "reference"
    };
    db.execute_batch("SET enable_external_access = false")?;

    let left = columns(&db, "archway", &options.archway_schema)?;
    let right = columns(&db, reference_catalog, &options.reference_schema)?;
    let mut tables = Vec::new();
    for spec in resolve_tables(specs, options.preset, &left, &right) {
        tables.push(compare_table(
            &db,
            options,
            reference_catalog,
            &left,
            &right,
            spec,
        )?);
    }
    verify_snapshot(&a, &a_meta)?;
    verify_snapshot(&r, &r_meta)?;
    let tables_compared = tables
        .iter()
        .filter(|t| matches!(t.status, "match" | "mismatch"))
        .count();
    let verdict = if tables_compared == 0 || tables_compared != tables.len() {
        "incomplete"
    } else if tables.iter().all(|t| t.status == "match") {
        "ready_to_cutover"
    } else {
        "mismatch"
    };
    let mut report = ShadowDiffReport {
        schema: SHADOW_DIFF_SCHEMA,
        archway_schema: options.archway_schema.clone(),
        reference_schema: options.reference_schema.clone(),
        archway_db_sha256,
        reference_db_sha256,
        tolerance: options.tolerance.to_string(),
        tables_compared,
        tables,
        verdict,
        certificate_sha256: String::new(),
    };
    let mut payload = serde_json::to_value(&report).map_err(|_| EngineError::InvalidInput)?;
    payload.sort_all_objects();
    report.certificate_sha256 =
        sha256_hex(&serde_json::to_vec(&payload).map_err(|_| EngineError::InvalidInput)?);
    Ok(report)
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
        report.tables.len(),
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
    md.push_str("\n## Money totals\n\n| Table | Event date | Currency | Column | Archway | Reference | Delta | Within tolerance |\n\
                 | --- | --- | --- | --- | ---: | ---: | ---: | --- |\n");
    for table in &report.tables {
        for m in &table.money_comparisons {
            let _ = writeln!(
                md,
                "| `{}` | {} | {} | `{}` | {} | {} | {} | {} |",
                table.spec.archway_name,
                m.event_date,
                m.currency,
                m.column,
                m.archway,
                m.reference,
                m.delta,
                if m.within_tolerance { "yes" } else { "no" }
            );
        }
    }
    md.push_str("\nThe certificate excludes customer rows and raw keys. JSON key samples contain only SHA-256 hashes.\n");
    md
}
