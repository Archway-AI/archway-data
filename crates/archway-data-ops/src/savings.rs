//! Transparent, editable estimate of what a store's sync volume would cost on Fivetran and
//! Airbyte compared with self-hosting `archway-data` (`archway.savings/1`).
//!
//! Monthly active rows (MAR) are measured strictly read-only from the connectors' raw
//! DuckDB files: distinct `_archway_pk` values whose `_archway_extracted_at` falls in the
//! trailing 30 days, per table, summed per connector. A table without that timestamp is
//! counted by its full row count and labeled `table_row_count_upper_bound`. A what-if mode
//! prices any MAR figure without local data. Every price is an editable assumption; the
//! report is an estimate, never a quote.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::Duration;

use archway_data_core::{OperationLock, refuse_symlink, refuse_symlink_components};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{StoreManifest, connector_db_path};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use duckdb::{AccessMode, Config, Connection};
use rustix::fs::{Mode, OFlags, open};
use serde::Serialize;

pub const SAVINGS_SCHEMA: &str = "archway.savings/1";
pub const WINDOW_DAYS: i64 = 30;
pub const DEFAULT_FIVETRAN_USD_PER_MILLION_MAR: f64 = 500.0;
pub const DEFAULT_AIRBYTE_USD_PER_MILLION_ROWS: f64 = 15.0;
pub const DEFAULT_HOST_MONTHLY_USD: f64 = 12.0;
pub const FIVETRAN_PRICING_URL: &str =
    "https://fivetran.com/docs/core-concepts/usage-based-pricing";
pub const AIRBYTE_PRICING_URL: &str = "https://airbyte.com/pricing";
/// Upper bound for `--mar` and for any single price, to keep the arithmetic meaningful.
pub const MAX_WHAT_IF_MAR: u64 = 1_000_000_000_000;
pub const MAX_PRICE_USD: f64 = 1_000_000.0;
const LOCK_WAIT: Duration = Duration::from_secs(5);

pub const DISCLAIMER: &str = "Estimates only. Vendor prices vary by plan, tier, volume discounts, connector type, minimums and contract; Fivetran bills MAR per connection with tiered rates and Airbyte Cloud bills synced volume, which repeats for rows synced more than once. The defaults are illustrative and every rate is a flag. Self-hosting excludes engineering time. Ask each vendor for a quote before deciding.";

/// Failures never include SQL, paths' contents or row data.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SavingsError {
    #[error("expected a regular DuckDB file without symlinks")]
    InvalidFile,
    #[error("cannot open DuckDB read-only")]
    Open,
    #[error("cannot read DuckDB table metadata or counts")]
    Read,
    #[error("invalid pricing assumption: {0}")]
    InvalidPricing(&'static str),
    #[error("--mar must be at most {MAX_WHAT_IF_MAR}")]
    InvalidMar,
}

/// Editable pricing model. Every field maps to a CLI flag.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Pricing {
    pub fivetran_usd_per_million_mar: f64,
    pub airbyte_usd_per_million_rows: f64,
    pub host_monthly_usd: f64,
}

impl Default for Pricing {
    fn default() -> Self {
        Self {
            fivetran_usd_per_million_mar: DEFAULT_FIVETRAN_USD_PER_MILLION_MAR,
            airbyte_usd_per_million_rows: DEFAULT_AIRBYTE_USD_PER_MILLION_ROWS,
            host_monthly_usd: DEFAULT_HOST_MONTHLY_USD,
        }
    }
}

impl Pricing {
    pub fn validate(&self) -> Result<(), SavingsError> {
        for (value, name) in [
            (
                self.fivetran_usd_per_million_mar,
                "fivetran_usd_per_million_mar",
            ),
            (
                self.airbyte_usd_per_million_rows,
                "airbyte_usd_per_million_rows",
            ),
            (self.host_monthly_usd, "host_monthly_usd"),
        ] {
            if !value.is_finite() || !(0.0..=MAX_PRICE_USD).contains(&value) {
                return Err(SavingsError::InvalidPricing(name));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MarMethod {
    /// Distinct `_archway_pk` (plus key-less rows) extracted in the trailing window.
    #[serde(rename = "distinct_pk_trailing_30d")]
    DistinctPkTrailing30d,
    /// Rows extracted in the trailing window; the table has no `_archway_pk`.
    #[serde(rename = "rows_trailing_30d")]
    RowsTrailing30d,
    /// No usable `_archway_extracted_at`: every row counts (an upper bound).
    TableRowCountUpperBound,
    /// `--mar` supplied by the user.
    WhatIf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableMar {
    pub schema: String,
    pub table: String,
    pub method: MarMethod,
    pub mar: u64,
    pub table_rows: u64,
}

/// Latest `connector_telemetry` observation from the read-only SQLite ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LedgerCrossCheck {
    pub source: &'static str,
    pub recorded_at_utc: String,
    pub within_window: bool,
    pub latest_rows_loaded: u64,
    pub latest_total_rows: u64,
    /// MAR can never exceed the rows the connector's tables hold.
    pub mar_within_total_rows: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConnectorMar {
    pub connector: String,
    /// `measured`, `no_local_database` or `what_if`.
    pub status: &'static str,
    /// The weakest method used by any table (`None` when nothing was measured).
    pub method: Option<MarMethod>,
    pub mar: u64,
    pub tables: Vec<TableMar>,
    pub ledger_cross_check: Option<LedgerCrossCheck>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Cost {
    pub monthly_usd: f64,
    pub annual_usd: f64,
}

impl Cost {
    fn monthly(usd: f64) -> Self {
        Self {
            monthly_usd: cents(usd),
            annual_usd: cents(usd * 12.0),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Costs {
    pub fivetran: Cost,
    pub airbyte: Cost,
    pub archway_self_hosted: Cost,
}

/// Vendor cost minus the self-hosted cost. Negative means self-hosting costs more.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct SavingsSummary {
    pub vs_fivetran_monthly_usd: f64,
    pub vs_fivetran_annual_usd: f64,
    pub vs_airbyte_monthly_usd: f64,
    pub vs_airbyte_annual_usd: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Assumption {
    pub name: &'static str,
    pub flag: &'static str,
    pub value: f64,
    pub unit: &'static str,
    pub source_url: Option<&'static str>,
    pub note: &'static str,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SavingsReport {
    pub schema: &'static str,
    /// `measured` (local DuckDB files) or `what_if` (`--mar`).
    pub mode: &'static str,
    pub estimates_only: bool,
    pub as_of_utc: String,
    pub window_days: i64,
    pub connectors: Vec<ConnectorMar>,
    pub total_mar: u64,
    /// True when any connector's MAR is a full-table upper bound.
    pub includes_upper_bounds: bool,
    pub costs: Costs,
    pub savings: SavingsSummary,
    pub pricing: Pricing,
    pub assumptions: Vec<Assumption>,
    pub warnings: Vec<String>,
    pub disclaimer: &'static str,
}

fn cents(usd: f64) -> f64 {
    (usd * 100.0).round() / 100.0
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn timestamp(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// Refuse symlinks anywhere in the path (and the WAL sidecar), then prove the final
/// component is a regular file with an `O_NOFOLLOW` open before DuckDB touches it.
fn checked_file(path: &Path) -> Result<(), SavingsError> {
    let mut wal = path.as_os_str().to_owned();
    wal.push(".wal");
    let wal = PathBuf::from(wal);
    refuse_symlink_components(path).map_err(|_| SavingsError::InvalidFile)?;
    refuse_symlink(&wal).map_err(|_| SavingsError::InvalidFile)?;
    let fd = open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| SavingsError::InvalidFile)?;
    let meta = File::from(fd)
        .metadata()
        .map_err(|_| SavingsError::InvalidFile)?;
    if !meta.is_file() || (wal.try_exists().unwrap_or(true) && !wal.is_file()) {
        return Err(SavingsError::InvalidFile);
    }
    Ok(())
}

fn open_read_only(path: &Path) -> Result<Connection, SavingsError> {
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)
        .and_then(|c| c.enable_external_access(false))
        .and_then(|c| c.enable_autoload_extension(false))
        .and_then(|c| c.threads(1))
        .map_err(|_| SavingsError::Open)?;
    Connection::open_with_flags(path, config).map_err(|_| SavingsError::Open)
}

const TABLES: &str = "
    SELECT table_schema, table_name,
           max(CASE WHEN lower(column_name) = '_archway_pk' THEN column_name END),
           max(CASE WHEN lower(column_name) = '_archway_extracted_at' THEN column_name END)
    FROM information_schema.columns
    JOIN information_schema.tables USING (table_catalog, table_schema, table_name)
    WHERE table_catalog = current_database() AND table_type = 'BASE TABLE'
      AND NOT starts_with(lower(table_name), '_archway_')
      AND NOT starts_with(lower(table_name), '_dlt_')
      AND NOT ends_with(lower(table_schema), '_staging')
    GROUP BY table_schema, table_name
    ORDER BY table_schema, table_name";

/// Per-table MAR of one raw DuckDB file over the `WINDOW_DAYS` days ending at `as_of`.
/// Opens the file read-only under the shared connector lock; never creates or writes a
/// file (including the lock sidecar).
pub fn measure_duckdb_mar(
    path: &Path,
    as_of: DateTime<Utc>,
) -> Result<Vec<TableMar>, SavingsError> {
    checked_file(path)?;
    let _guard = OperationLock::acquire_shared_readonly(path, LOCK_WAIT)
        .map_err(|_| SavingsError::InvalidFile)?;
    let db = open_read_only(path)?;
    let read = |_| SavingsError::Read;
    let catalog: String = db
        .query_row("SELECT current_database()", [], |r| r.get(0))
        .map_err(read)?;
    let tables = db
        .prepare(TABLES)
        .map_err(read)?
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })
        .map_err(read)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(read)?;
    let (start, end) = (
        timestamp(as_of - TimeDelta::days(WINDOW_DAYS)),
        timestamp(as_of),
    );
    let mut out = Vec::with_capacity(tables.len());
    for (schema, table, pk, extracted) in tables {
        let target = format!("{}.{}.{}", quote(&catalog), quote(&schema), quote(&table));
        let (method, mar, rows) = match extracted {
            Some(ts) => {
                let ts = format!("TRY_CAST({} AS TIMESTAMPTZ)", quote(&ts));
                let window =
                    format!("{ts} >= CAST(?1 AS TIMESTAMPTZ) AND {ts} <= CAST(?2 AS TIMESTAMPTZ)");
                let (method, mar) = match &pk {
                    Some(pk) => (
                        MarMethod::DistinctPkTrailing30d,
                        format!(
                            "count(DISTINCT {pk}) FILTER (WHERE {window})
                             + count(*) FILTER (WHERE {pk} IS NULL AND {window})",
                            pk = quote(pk)
                        ),
                    ),
                    None => (
                        MarMethod::RowsTrailing30d,
                        format!("count(*) FILTER (WHERE {window})"),
                    ),
                };
                let sql = format!("SELECT count(*), count({ts}), {mar} FROM {target}");
                let (rows, parsed, mar): (i64, i64, i64) = db
                    .query_row(&sql, [&start, &end], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })
                    .map_err(read)?;
                if rows > 0 && parsed == 0 {
                    (MarMethod::TableRowCountUpperBound, rows, rows)
                } else {
                    (method, mar, rows)
                }
            }
            None => {
                let rows: i64 = db
                    .query_row(&format!("SELECT count(*) FROM {target}"), [], |r| r.get(0))
                    .map_err(read)?;
                (MarMethod::TableRowCountUpperBound, rows, rows)
            }
        };
        out.push(TableMar {
            schema,
            table,
            method,
            mar: mar.max(0) as u64,
            table_rows: rows.max(0) as u64,
        });
    }
    Ok(out)
}

fn connector(name: &str, tables: Vec<TableMar>) -> ConnectorMar {
    ConnectorMar {
        connector: name.to_owned(),
        status: "measured",
        method: tables.iter().map(|t| t.method).max(),
        mar: tables.iter().map(|t| t.mar).sum(),
        tables,
        ledger_cross_check: None,
    }
}

/// Measure one raw DuckDB file as a connector named `name`.
pub fn measure_database(
    name: &str,
    path: &Path,
    as_of: DateTime<Utc>,
) -> Result<ConnectorMar, SavingsError> {
    Ok(connector(name, measure_duckdb_mar(path, as_of)?))
}

/// Measure every connector in `manifest` that has a local raw DuckDB file, and cross-check
/// each against the latest read-only `connector_telemetry` observation when the ledger has
/// one. Connectors without a local file are listed as `no_local_database`.
pub fn measure_manifest(
    manifest: &StoreManifest,
    as_of: DateTime<Utc>,
    warnings: &mut Vec<String>,
) -> Result<Vec<ConnectorMar>, SavingsError> {
    let telemetry = match SyncLedger::open_read_only(&manifest.state_root)
        .and_then(|ledger| ledger.telemetry_metrics())
    {
        Ok(metrics) => metrics.latest,
        Err(_) => {
            warnings.push("ledger telemetry unavailable; cross-check skipped".into());
            Default::default()
        }
    };
    let cutoff = as_of - TimeDelta::days(WINDOW_DAYS);
    let mut out = Vec::with_capacity(manifest.connectors.len());
    for spec in &manifest.connectors {
        let path = match connector_db_path(manifest, spec) {
            Ok(path) if path.try_exists().unwrap_or(false) => path,
            _ => {
                out.push(ConnectorMar {
                    connector: spec.name.clone(),
                    status: "no_local_database",
                    method: None,
                    mar: 0,
                    tables: Vec::new(),
                    ledger_cross_check: None,
                });
                continue;
            }
        };
        let mut measured = measure_database(&spec.name, &path, as_of)?;
        measured.ledger_cross_check = telemetry.get(&spec.name).map(|t| LedgerCrossCheck {
            source: "connector_telemetry.latest",
            within_window: DateTime::parse_from_rfc3339(&t.recorded_at_utc)
                .is_ok_and(|at| at >= cutoff && at <= as_of),
            recorded_at_utc: t.recorded_at_utc.clone(),
            latest_rows_loaded: t.rows_loaded,
            latest_total_rows: t.total_rows,
            mar_within_total_rows: measured.mar <= t.total_rows,
        });
        if let Some(check) = &measured.ledger_cross_check
            && !check.mar_within_total_rows
        {
            warnings.push(format!(
                "{}: measured MAR exceeds the ledger's latest total_rows",
                spec.name
            ));
        }
        out.push(measured);
    }
    Ok(out)
}

fn assumptions(p: &Pricing) -> Vec<Assumption> {
    vec![
        Assumption {
            name: "fivetran_usd_per_million_mar",
            flag: "--fivetran-usd-per-million-mar",
            value: p.fivetran_usd_per_million_mar,
            unit: "USD per 1,000,000 monthly active rows",
            source_url: Some(FIVETRAN_PRICING_URL),
            note: "Illustrative Standard-tier midpoint; real rates are tiered per connection and fall with volume.",
        },
        Assumption {
            name: "airbyte_usd_per_million_rows",
            flag: "--airbyte-usd-per-million-rows",
            value: p.airbyte_usd_per_million_rows,
            unit: "USD per 1,000,000 rows synced",
            source_url: Some(AIRBYTE_PRICING_URL),
            note: "Illustrative Cloud volume rate applied to MAR, a lower bound on rows synced; database sources may bill by GB or capacity instead.",
        },
        Assumption {
            name: "host_monthly_usd",
            flag: "--host-monthly-usd",
            value: p.host_monthly_usd,
            unit: "USD per month",
            source_url: None,
            note: "A 2 vCPU / 4 GiB self-hosted VPS running archway-data; excludes engineering time.",
        },
    ]
}

/// Price `connectors` with `pricing`.
pub fn estimate(
    mode: &'static str,
    connectors: Vec<ConnectorMar>,
    pricing: Pricing,
    as_of: DateTime<Utc>,
    warnings: Vec<String>,
) -> Result<SavingsReport, SavingsError> {
    pricing.validate()?;
    let total_mar: u64 = connectors.iter().map(|c| c.mar).sum();
    let millions = total_mar as f64 / 1_000_000.0;
    let costs = Costs {
        fivetran: Cost::monthly(millions * pricing.fivetran_usd_per_million_mar),
        airbyte: Cost::monthly(millions * pricing.airbyte_usd_per_million_rows),
        archway_self_hosted: Cost::monthly(pricing.host_monthly_usd),
    };
    let own = costs.archway_self_hosted;
    let savings = SavingsSummary {
        vs_fivetran_monthly_usd: cents(costs.fivetran.monthly_usd - own.monthly_usd),
        vs_fivetran_annual_usd: cents(costs.fivetran.annual_usd - own.annual_usd),
        vs_airbyte_monthly_usd: cents(costs.airbyte.monthly_usd - own.monthly_usd),
        vs_airbyte_annual_usd: cents(costs.airbyte.annual_usd - own.annual_usd),
    };
    Ok(SavingsReport {
        schema: SAVINGS_SCHEMA,
        mode,
        estimates_only: true,
        as_of_utc: timestamp(as_of),
        window_days: WINDOW_DAYS,
        includes_upper_bounds: connectors
            .iter()
            .any(|c| c.method == Some(MarMethod::TableRowCountUpperBound)),
        connectors,
        total_mar,
        costs,
        savings,
        assumptions: assumptions(&pricing),
        pricing,
        warnings,
        disclaimer: DISCLAIMER,
    })
}

/// Price a user-supplied MAR without any local data.
pub fn what_if(
    mar: u64,
    pricing: Pricing,
    as_of: DateTime<Utc>,
) -> Result<SavingsReport, SavingsError> {
    if mar > MAX_WHAT_IF_MAR {
        return Err(SavingsError::InvalidMar);
    }
    let connector = ConnectorMar {
        connector: "what_if".into(),
        status: "what_if",
        method: Some(MarMethod::WhatIf),
        mar,
        tables: Vec::new(),
        ledger_cross_check: None,
    };
    estimate("what_if", vec![connector], pricing, as_of, Vec::new())
}

fn grouped(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

fn usd(v: f64) -> String {
    let c = (v * 100.0).round() as i64;
    let sign = if c < 0 { "-" } else { "" };
    let a = c.unsigned_abs();
    format!("{sign}${}.{:02}", grouped(a / 100), a % 100)
}

fn method_label(m: Option<MarMethod>) -> &'static str {
    match m {
        Some(MarMethod::DistinctPkTrailing30d) => "distinct_pk_trailing_30d",
        Some(MarMethod::RowsTrailing30d) => "rows_trailing_30d",
        Some(MarMethod::TableRowCountUpperBound) => "table_row_count_upper_bound",
        Some(MarMethod::WhatIf) => "what_if",
        None => "-",
    }
}

/// Human-readable table of the same report.
pub fn render_table(r: &SavingsReport) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "archway-data estimate-savings · ESTIMATES ONLY · {} · trailing {} days to {}\n",
        r.mode, r.window_days, r.as_of_utc
    );
    let width = r
        .connectors
        .iter()
        .map(|c| c.connector.len())
        .max()
        .unwrap_or(0)
        .max(16);
    let _ = writeln!(out, "{:<width$}  {:>15}  Method", "Connector", "MAR");
    for c in &r.connectors {
        let method = if c.status == "no_local_database" {
            "no local database"
        } else {
            method_label(c.method)
        };
        let _ = writeln!(
            out,
            "{:<width$}  {:>15}  {method}",
            c.connector,
            grouped(c.mar)
        );
    }
    let _ = writeln!(out, "{:<width$}  {:>15}", "Total MAR", grouped(r.total_mar));
    if r.includes_upper_bounds {
        out.push_str("(includes full-table upper bounds where _archway_extracted_at is absent)\n");
    }
    let _ = writeln!(
        out,
        "\n{:<24}  {:>14}  {:>16}",
        "Estimated cost", "Monthly", "Annual"
    );
    for (label, cost) in [
        ("Fivetran", r.costs.fivetran),
        ("Airbyte Cloud", r.costs.airbyte),
        ("Archway (self-hosted)", r.costs.archway_self_hosted),
    ] {
        let _ = writeln!(
            out,
            "{label:<24}  {:>14}  {:>16}",
            usd(cost.monthly_usd),
            usd(cost.annual_usd)
        );
    }
    let s = &r.savings;
    let _ = writeln!(
        out,
        "\nEstimated annual savings: {} vs Fivetran · {} vs Airbyte Cloud",
        usd(s.vs_fivetran_annual_usd),
        usd(s.vs_airbyte_annual_usd)
    );
    out.push_str("\nAssumptions (override any with its flag):\n");
    for a in &r.assumptions {
        let _ = writeln!(
            out,
            "  {} = {} ({}){}",
            a.flag,
            a.value,
            a.unit,
            a.source_url.map(|u| format!(" · {u}")).unwrap_or_default()
        );
    }
    for w in &r.warnings {
        let _ = writeln!(out, "warning: {w}");
    }
    let _ = writeln!(out, "\n{}", r.disclaimer);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formatting_groups_digits_and_signs() {
        assert_eq!(grouped(0), "0");
        assert_eq!(grouped(1_234_567), "1,234,567");
        assert_eq!(usd(1234.5), "$1,234.50");
        assert_eq!(usd(-87.3), "-$87.30");
    }

    #[test]
    fn pricing_rejects_negative_and_non_finite() {
        assert!(Pricing::default().validate().is_ok());
        for bad in [-1.0, f64::NAN, f64::INFINITY, MAX_PRICE_USD * 2.0] {
            let p = Pricing {
                host_monthly_usd: bad,
                ..Pricing::default()
            };
            assert_eq!(
                p.validate(),
                Err(SavingsError::InvalidPricing("host_monthly_usd"))
            );
        }
    }
}
