//! `archway-data estimate-savings`: price measured (or what-if) monthly active rows on
//! Fivetran and Airbyte against a self-hosted `archway-data` host. Read-only.
//!
//! Wire into `main.rs` with `mod savings;`, a
//! `EstimateSavings(savings::EstimateSavingsArgs)` subcommand variant and
//! `Command::EstimateSavings(args) => savings::run_estimate_savings(&args)`.

use std::collections::BTreeSet;
use std::path::PathBuf;

use archway_data_manifest::load_manifest;
use archway_data_ops::savings::{
    self, DEFAULT_AIRBYTE_USD_PER_MILLION_ROWS, DEFAULT_FIVETRAN_USD_PER_MILLION_MAR,
    DEFAULT_HOST_MONTHLY_USD, Pricing, SavingsReport,
};
use chrono::{DateTime, Utc};

use crate::util::{CliError, json_line};

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum SavingsFormat {
    /// One line of sorted `archway.savings/1` JSON.
    Json,
    /// A human-readable table.
    Table,
}

/// Estimate Fivetran / Airbyte cost versus self-hosting from local MAR, or from `--mar`.
#[derive(clap::Args, Debug, Clone)]
pub struct EstimateSavingsArgs {
    /// Measure every connector's raw DuckDB file in this manifest (read-only).
    #[arg(long, conflicts_with = "mar")]
    pub manifest: Option<PathBuf>,
    /// Measure this raw DuckDB file (repeatable; the connector name is the file stem). A file
    /// already measured through `--manifest` or an earlier `--database` is counted once.
    #[arg(long = "database", conflicts_with = "mar")]
    pub databases: Vec<PathBuf>,
    /// What-if mode: price this many monthly active rows without any local data.
    #[arg(long)]
    pub mar: Option<u64>,
    /// Fivetran USD per million MAR (illustrative; see the printed source URL).
    #[arg(long, default_value_t = DEFAULT_FIVETRAN_USD_PER_MILLION_MAR)]
    pub fivetran_usd_per_million_mar: f64,
    /// Airbyte Cloud USD per million rows synced (illustrative; see the printed source URL).
    #[arg(long, default_value_t = DEFAULT_AIRBYTE_USD_PER_MILLION_ROWS)]
    pub airbyte_usd_per_million_rows: f64,
    /// Monthly cost of the self-hosted archway-data host.
    #[arg(long, default_value_t = DEFAULT_HOST_MONTHLY_USD)]
    pub host_monthly_usd: f64,
    /// End of the trailing 30-day window (RFC 3339). Defaults to now.
    #[arg(long)]
    pub as_of: Option<String>,
    #[arg(long, value_enum, default_value_t = SavingsFormat::Json)]
    pub format: SavingsFormat,
}

impl EstimateSavingsArgs {
    fn pricing(&self) -> Pricing {
        Pricing {
            fivetran_usd_per_million_mar: self.fivetran_usd_per_million_mar,
            airbyte_usd_per_million_rows: self.airbyte_usd_per_million_rows,
            host_monthly_usd: self.host_monthly_usd,
        }
    }

    fn as_of(&self) -> Result<DateTime<Utc>, CliError> {
        match &self.as_of {
            None => Ok(Utc::now()),
            Some(s) => DateTime::parse_from_rfc3339(s)
                .map(|t| t.with_timezone(&Utc))
                .map_err(|_| CliError::failure("--as-of expects an RFC 3339 timestamp")),
        }
    }
}

fn failure(e: impl std::fmt::Display) -> CliError {
    CliError::failure(e.to_string())
}

/// Build the report without printing it.
pub fn estimate_savings(args: &EstimateSavingsArgs) -> Result<SavingsReport, CliError> {
    let pricing = args.pricing();
    pricing.validate().map_err(failure)?;
    let as_of = args.as_of()?;
    if let Some(mar) = args.mar {
        return savings::what_if(mar, pricing, as_of).map_err(failure);
    }
    if args.manifest.is_none() && args.databases.is_empty() {
        return Err(CliError::failure(
            "pass --mar <N> for a what-if estimate, or --manifest / --database to measure local DuckDB files",
        ));
    }
    let mut warnings = Vec::new();
    let mut connectors = Vec::new();
    if let Some(path) = &args.manifest {
        let manifest = load_manifest(path).map_err(failure)?;
        connectors
            .extend(savings::measure_manifest(&manifest, as_of, &mut warnings).map_err(failure)?);
    }
    let mut seen: BTreeSet<PathBuf> = connectors
        .iter()
        .filter_map(|c| c.database.clone())
        .collect();
    for path in &args.databases {
        let name = path
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| CliError::failure("--database expects a UTF-8 file name"))?;
        let measured = savings::measure_database(name, path, as_of).map_err(failure)?;
        if let Some(db) = &measured.database
            && !seen.insert(db.clone())
        {
            warnings.push(format!(
                "{name}: --database names a file already measured; not counted twice"
            ));
            continue;
        }
        connectors.push(measured);
    }
    savings::estimate("measured", connectors, pricing, as_of, warnings).map_err(failure)
}

/// Render `report` in `format` (JSON is one line of sorted keys).
pub fn render(report: &SavingsReport, format: SavingsFormat) -> Result<String, CliError> {
    Ok(match format {
        SavingsFormat::Json => json_line(&serde_json::to_value(report).map_err(failure)?),
        SavingsFormat::Table => savings::render_table(report).trim_end().to_owned(),
    })
}

/// Run the command: print the report to stdout and return exit status `0`.
pub fn run_estimate_savings(args: &EstimateSavingsArgs) -> Result<i32, CliError> {
    let report = estimate_savings(args)?;
    println!("{}", render(&report, args.format)?);
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use serde_json::Value;

    #[derive(Parser)]
    struct Harness {
        #[command(flatten)]
        args: EstimateSavingsArgs,
    }

    fn parse(argv: &[&str]) -> Result<EstimateSavingsArgs, clap::Error> {
        Harness::try_parse_from(std::iter::once("estimate-savings").chain(argv.iter().copied()))
            .map(|h| h.args)
    }

    fn json(argv: &[&str]) -> Value {
        let args = parse(argv).unwrap();
        let line = render(&estimate_savings(&args).unwrap(), SavingsFormat::Json).unwrap();
        assert!(!line.contains('\n'));
        serde_json::from_str(&line).unwrap()
    }

    #[test]
    fn what_if_uses_transparent_defaults() {
        let v = json(&["--mar", "5000000", "--as-of", "2026-12-31T00:00:00Z"]);
        assert_eq!(v["schema"], "archway.savings/1");
        assert_eq!(v["mode"], "what_if");
        assert_eq!(v["estimates_only"], true);
        assert_eq!(v["total_mar"], 5_000_000);
        assert_eq!(v["as_of_utc"], "2026-12-31T00:00:00Z");
        assert_eq!(v["costs"]["fivetran"]["monthly_usd"], 2500.0);
        assert_eq!(v["costs"]["fivetran"]["annual_usd"], 30000.0);
        assert_eq!(v["costs"]["airbyte"]["monthly_usd"], 75.0);
        assert_eq!(v["costs"]["archway_self_hosted"]["annual_usd"], 144.0);
        assert_eq!(v["savings"]["vs_fivetran_annual_usd"], 29856.0);
        assert_eq!(v["savings"]["vs_airbyte_annual_usd"], 756.0);
        let flags: Vec<_> = v["assumptions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["flag"].as_str().unwrap())
            .collect();
        assert_eq!(
            flags,
            [
                "--fivetran-usd-per-million-mar",
                "--airbyte-usd-per-million-rows",
                "--host-monthly-usd"
            ]
        );
        assert!(v["disclaimer"].as_str().unwrap().contains("Estimates only"));
    }

    #[test]
    fn pricing_flags_override_every_rate() {
        let v = json(&[
            "--mar",
            "2000000",
            "--fivetran-usd-per-million-mar",
            "250",
            "--airbyte-usd-per-million-rows",
            "10",
            "--host-monthly-usd",
            "40",
        ]);
        assert_eq!(v["costs"]["fivetran"]["monthly_usd"], 500.0);
        assert_eq!(v["costs"]["airbyte"]["monthly_usd"], 20.0);
        assert_eq!(v["costs"]["archway_self_hosted"]["monthly_usd"], 40.0);
        assert_eq!(v["savings"]["vs_airbyte_monthly_usd"], -20.0);
        assert_eq!(v["pricing"]["host_monthly_usd"], 40.0);
    }

    #[test]
    fn table_format_is_human_readable() {
        let args = parse(&["--mar", "1234567", "--format", "table"]).unwrap();
        let text = render(&estimate_savings(&args).unwrap(), args.format).unwrap();
        assert!(text.contains("ESTIMATES ONLY"));
        assert!(text.contains("1,234,567"));
        assert!(text.contains("Fivetran"));
        assert!(text.contains("$617.28"));
        assert!(text.contains("https://fivetran.com/docs/core-concepts/usage-based-pricing"));
        assert!(text.contains("https://airbyte.com/pricing"));
    }

    #[test]
    fn invalid_inputs_fail_with_exit_2() {
        let none = parse(&[]).unwrap();
        assert_eq!(estimate_savings(&none).unwrap_err().code, 2);
        let negative = parse(&["--mar", "1", "--host-monthly-usd=-1"]).unwrap();
        assert_eq!(estimate_savings(&negative).unwrap_err().code, 2);
        let nan = parse(&["--mar", "1", "--fivetran-usd-per-million-mar", "NaN"]).unwrap();
        assert_eq!(estimate_savings(&nan).unwrap_err().code, 2);
        let as_of = parse(&["--mar", "1", "--as-of", "yesterday"]).unwrap();
        assert_eq!(estimate_savings(&as_of).unwrap_err().code, 2);
        assert!(parse(&["--mar", "-5"]).is_err());
        assert!(parse(&["--mar", "5", "--manifest", "m.json"]).is_err());
        let missing = parse(&["--database", "does-not-exist.duckdb"]).unwrap();
        assert_eq!(estimate_savings(&missing).unwrap_err().code, 2);
    }

    #[test]
    fn measures_a_local_database_read_only() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("shopify_raw.duckdb");
        duckdb::Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TABLE orders (_archway_pk VARCHAR, _archway_extracted_at VARCHAR);
                 INSERT INTO orders VALUES ('1', '2026-12-30T00:00:00Z'),
                   ('1', '2026-12-30T01:00:00Z'), ('2', '2026-10-01T00:00:00Z');
                 CHECKPOINT;",
            )
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        let db = path.to_str().unwrap();
        let v = json(&["--database", db, "--as-of", "2026-12-31T00:00:00Z"]);
        assert_eq!(v["mode"], "measured");
        assert_eq!(v["total_mar"], 1);
        assert_eq!(v["connectors"][0]["connector"], "shopify_raw");
        assert_eq!(v["connectors"][0]["method"], "distinct_pk_trailing_30d");
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);

        // The same file named twice (once through `.`) is measured once.
        let again = root.join(".").join("shopify_raw.duckdb");
        let v = json(&[
            "--database",
            db,
            "--database",
            again.to_str().unwrap(),
            "--as-of",
            "2026-12-31T00:00:00Z",
        ]);
        assert_eq!(v["total_mar"], 1);
        assert_eq!(v["connectors"].as_array().unwrap().len(), 1);
        assert!(
            v["warnings"][0]
                .as_str()
                .unwrap()
                .contains("not counted twice")
        );
    }
}
