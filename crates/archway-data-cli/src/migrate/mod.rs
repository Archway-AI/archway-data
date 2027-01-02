//! Convert an export to a project without carrying over any user-supplied text.
//! Only the selected templates and their positions survive inventory parsing.

mod assessment;
mod inventory;
mod report;
mod yaml;

use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use archway_data_core::refuse_symlink_components;
use archway_data_ledger::{LEDGER_FILENAME, SyncLedger};
use archway_data_manifest::Provider;
use serde_json::Value;

type Result<T> = std::result::Result<T, &'static str>;
const MANIFEST: &str = "store-manifest.json";
const IO_ERROR: &str = "cannot write migration project";
const INVALID: &str = "generated project failed validation";
const MAX_BYTES: usize = 1024 * 1024;

#[derive(clap::Args)]
#[command(
    after_help = "Example: archway-data migrate --from fivetran --input sources.yml --output-dir ./project\n         archway-data migrate --from fivetran --input connectors.json --assess --format text\n\nUse strict JSON or one YAML document with maps, lists and quoted or plain values. YAML anchors, aliases and tags are unsupported. Only connector types are imported. Review the generated specs and disabled connectors before syncing."
)]
pub struct Args {
    #[arg(long, value_parser = ["airbyte", "fivetran"])]
    from: String,
    /// Connection export, connector inventory or dbt sources.yml (up to 1 MiB, 1-64 sources).
    #[arg(long, alias = "input-file")]
    input: PathBuf,
    /// Project directory. Existing directories must be empty unless --force is used.
    #[arg(long, required_unless_present = "assess")]
    output_dir: Option<PathBuf>,
    /// Replace generated files without removing unrelated files.
    #[arg(long)]
    force: bool,
    /// Print a read-only migration readiness assessment and write no files.
    #[arg(long, conflicts_with_all = ["output_dir", "force"])]
    assess: bool,
    /// Assessment output format.
    #[arg(long, value_parser = ["json", "text"], default_value = "json", requires = "assess")]
    format: String,
    /// Accept that history-mode tables with an scd2 profile keep row versions only from
    /// cutover on (earlier versions are not migrated). Tables without one stay blocked.
    #[arg(long, requires = "assess")]
    accept_prospective_history: bool,
}

impl Args {
    /// Whether the report should be printed as plain text.
    pub fn text(&self) -> bool {
        self.format == "text"
    }
}

#[derive(Clone, Copy)]
enum Source {
    Rest(&'static str),
    Sql(&'static str),
    Package(Provider),
    Stub,
}

impl Source {
    fn provider(self) -> &'static str {
        match self {
            Self::Rest(name) | Self::Sql(name) => name,
            Self::Package(provider) => provider.as_str(),
            Self::Stub => "custom_rest",
        }
    }
}

fn safe_path(path: &Path) -> Result<()> {
    refuse_symlink_components(path).map_err(|_| "inaccessible path or symlink component")
}

fn directory(path: &Path) -> Result<()> {
    safe_path(path)?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .map_err(|_| IO_ERROR)
}

pub fn run(args: Args) -> Result<Value> {
    safe_path(&args.input)?;
    if args.assess {
        return assessment::report(&args);
    }
    let (sources, scrubbed) = inventory::sources(&args)?;
    let output_dir = args
        .output_dir
        .as_deref()
        .ok_or("--output-dir is required")?;
    directory(output_dir)?;
    let root = output_dir.canonicalize().map_err(|_| IO_ERROR)?;
    if root.to_str().is_none() {
        return Err("the project directory must have a UTF-8 path");
    }
    if !args.force && fs::read_dir(&root).map_err(|_| IO_ERROR)?.next().is_some() {
        return Err("output directory is not empty. Use --force to replace generated files");
    }
    let stage = tempfile::tempdir_in(&root).map_err(|_| IO_ERROR)?;
    let dir = stage.path();
    directory(&dir.join("sources"))?;
    report::generate(&args, &sources, scrubbed, &root, dir)
}

fn install(input: &Path, root: &Path, dir: &Path, files: Vec<String>) -> Result<()> {
    let input = input
        .canonicalize()
        .map_err(|_| "cannot resolve input file")?;
    for file in &files {
        let path = root.join(file);
        safe_path(&path)?;
        if path == input || (path.exists() && !path.is_file()) {
            return Err("output file conflicts with input or an existing directory");
        }
    }
    // Publish only a validated project, with the manifest last.
    for name in ["sources", "work", "state", "receipts"] {
        directory(&root.join(name))?;
    }
    let state = root.join("state");
    let ledger = state.join(LEDGER_FILENAME);
    safe_path(&ledger)?;
    if !ledger.try_exists().map_err(|_| IO_ERROR)? {
        for suffix in [
            "-wal",
            "-shm",
            "-journal",
            archway_data_core::LOCK_SIDECAR_SUFFIX,
        ] {
            let sidecar = state.join(format!("{LEDGER_FILENAME}{suffix}"));
            safe_path(&sidecar)?;
            if sidecar == input || sidecar.try_exists().map_err(|_| IO_ERROR)? {
                return Err("cannot initialize ledger over existing sidecars");
            }
        }
        SyncLedger::open(state).map_err(|_| IO_ERROR)?;
    }
    for file in files {
        let path = root.join(&file);
        directory(path.parent().ok_or(IO_ERROR)?)?;
        safe_path(&path)?;
        fs::rename(dir.join(file), path).map_err(|_| IO_ERROR)?;
    }
    Ok(())
}

/// Plain-text rendering of an assessment report.
pub fn render_text(report: &Value) -> String {
    report::text(report)
}
