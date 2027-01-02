use crate::{CliError, cli_error, print};
use archway_data_core::{atomic_write_0600, refuse_symlink_components, trusted_system_root};
use archway_data_engine::{
    ShadowDiffOptions, ShadowDiffPreset, ShadowTableSpec, render_shadow_diff_markdown, shadow_diff,
};
use clap::ValueEnum;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, ValueEnum)]
enum Preset {
    ShopifyFivetran,
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Json,
    Markdown,
}

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    archway_db: PathBuf,
    #[arg(long)]
    reference_db: PathBuf,
    /// Defaults to shopify_fivetran with the Shopify preset.
    #[arg(long, required_unless_present = "preset")]
    archway_schema: Option<String>,
    /// Defaults to shopify with the Shopify preset.
    #[arg(long, required_unless_present = "preset")]
    reference_schema: Option<String>,
    #[arg(long, value_enum, required_unless_present = "table")]
    preset: Option<Preset>,
    /// Repeat for each required table. Use name=reference_name:pk for a mapping.
    #[arg(long, value_name = "NAME:PK1,PK2")]
    table: Vec<String>,
    #[arg(long, value_name = "TABLE:COLUMN")]
    money_col: Vec<String>,
    #[arg(long, value_name = "TABLE:COLUMN")]
    date_col: Vec<String>,
    #[arg(long, value_name = "TABLE:COLUMN")]
    currency_col: Vec<String>,
    /// Maximum absolute difference per date, currency and money column.
    #[arg(long, default_value = "0", value_name = "DECIMAL")]
    tolerance: String,
    /// Number of key hashes per side and table, capped at 50. Use 0 to omit samples.
    #[arg(long, default_value_t = 10)]
    sample_limit: usize,
    #[arg(long, value_enum, default_value = "json")]
    format: Format,
    /// Also write a private Markdown certificate.
    #[arg(long, value_name = "PATH")]
    out_md: Option<PathBuf>,
    /// Accept a matching comparison with omitted tables or one-sided money columns as
    /// `ready_to_cutover_partial` (exit 0). Without it such a run is `incomplete` (exit 1).
    #[arg(long)]
    allow_partial: bool,
}

fn table_specs(
    args: &Args,
    preset: Option<ShadowDiffPreset>,
) -> Result<Vec<ShadowTableSpec>, CliError> {
    let mut tables = BTreeMap::new();
    for arg in &args.table {
        let (names, keys) = arg
            .split_once(':')
            .ok_or_else(|| CliError::failure("expected --table name:pk"))?;
        let (name, reference) = names.split_once('=').unwrap_or((names, names));
        let mut spec = ShadowTableSpec::new(name, keys.split(',').map(str::to_owned).collect());
        spec.reference_name = reference.into();
        if tables.insert(name.to_ascii_lowercase(), spec).is_some() {
            return Err(CliError::failure("duplicate table"));
        }
    }
    for (kind, args) in [
        ("money", &args.money_col),
        ("date", &args.date_col),
        ("currency", &args.currency_col),
    ] {
        for arg in args {
            let (name, col) = arg
                .split_once(':')
                .ok_or_else(|| CliError::failure("expected table:column"))?;
            let spec = match tables.entry(name.to_ascii_lowercase()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => entry.insert(
                    preset
                        .and_then(|p| p.table_spec(name))
                        .ok_or_else(|| CliError::failure("column requires a declared table"))?,
                ),
            };
            match kind {
                "money" => spec.money_columns.push(col.into()),
                "date" if spec.date_column.is_none() => spec.date_column = Some(col.into()),
                "currency" if spec.currency_column.is_none() => {
                    spec.currency_column = Some(col.into())
                }
                _ => return Err(CliError::failure("duplicate date or currency column")),
            }
        }
    }
    Ok(tables.into_values().collect())
}

fn check_output(path: &Path, options: &ShadowDiffOptions) -> Result<(), CliError> {
    let source_path = |flag: &str, db: &Path| {
        let invalid = || {
            CliError::failure(format!(
                "{flag} source database is missing or not a regular file"
            ))
        };
        if !db.symlink_metadata().is_ok_and(|meta| meta.is_file()) {
            return Err(invalid());
        }
        db.canonicalize().map_err(|_| invalid())
    };
    let sources = [
        source_path("--archway-db", &options.archway_db)?,
        source_path("--reference-db", &options.reference_db)?,
    ];
    let invalid = || CliError::failure("invalid certificate output path");
    refuse_symlink_components(path).map_err(|_| invalid())?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let output = parent
        .canonicalize()
        .map_err(|_| invalid())?
        .join(path.file_name().ok_or_else(invalid)?);
    for source in sources {
        let mut wal = source.as_os_str().to_owned();
        wal.push(".wal");
        if output == source || output == Path::new(&wal) {
            return Err(invalid());
        }
    }
    Ok(())
}

pub fn run(args: Args) -> Result<i32, CliError> {
    let preset = args.preset.map(|p| match p {
        Preset::ShopifyFivetran => ShadowDiffPreset::ShopifyFivetran,
    });
    let out_md = args.out_md.as_deref().map(trusted_system_root);
    let mut options = ShadowDiffOptions {
        tables: table_specs(&args, preset)?,
        archway_db: trusted_system_root(&args.archway_db),
        reference_db: trusted_system_root(&args.reference_db),
        archway_schema: args
            .archway_schema
            .unwrap_or_else(|| "shopify_fivetran".into()),
        reference_schema: args.reference_schema.unwrap_or_else(|| "shopify".into()),
        preset,
        sample_limit: args.sample_limit,
        allow_partial: args.allow_partial,
        ..Default::default()
    };
    options
        .set_tolerance(&args.tolerance)
        .map_err(|_| CliError::failure("expected a nonnegative decimal tolerance"))?;
    if let Some(path) = &out_md {
        check_output(path, &options)?;
    }
    let report = shadow_diff(&options).map_err(cli_error)?;
    if out_md.is_some() || matches!(args.format, Format::Markdown) {
        let md = render_shadow_diff_markdown(&report);
        if let Some(path) = out_md {
            atomic_write_0600(&path, md.as_bytes())
                .map_err(|_| CliError::failure("cannot write certificate"))?;
        }
        if matches!(args.format, Format::Markdown) {
            print!("{md}");
        }
    }
    if matches!(args.format, Format::Json) {
        print(&serde_json::to_value(&report).map_err(cli_error)?);
    }
    let passed = match report.verdict {
        "ready_to_cutover" => true,
        "ready_to_cutover_partial" => args.allow_partial,
        _ => false,
    };
    Ok(i32::from(!passed))
}
