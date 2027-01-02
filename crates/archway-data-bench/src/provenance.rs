use crate::fixtures::err;
use archway_data_core::pyfmt::py_isoformat_utc_z;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::fmt::Write;
use std::path::Path;
use std::time::SystemTime;

fn binary_sha256(path: &Path) -> Result<String, String> {
    let hash_error = |e| format!("cannot hash {}: {e}", path.display());
    let mut file = std::fs::File::open(path).map_err(hash_error)?;
    let mut hasher = Sha256::new();
    std::io::copy(&mut file, &mut hasher).map_err(hash_error)?;
    Ok(format!("{:x}", hasher.finalize()))
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum Dirty {
    Known(bool),
    Unknown(&'static str),
}

#[derive(Debug, Serialize)]
pub(crate) struct Provenance {
    git_commit: &'static str,
    git_dirty: Dirty,
    cli_binary_sha256: String,
    bench_binary_sha256: String,
    workload_id: String,
    recorded_at_utc: String,
}

impl Provenance {
    pub(crate) fn record(cli: &Path, workload_id: String) -> Result<Self, String> {
        let bench = std::env::current_exe().map_err(err)?;
        Ok(Self {
            git_commit: env!("ARCHWAY_BENCH_GIT_COMMIT"),
            git_dirty: match env!("ARCHWAY_BENCH_GIT_DIRTY").parse() {
                Ok(value) => Dirty::Known(value),
                Err(_) => Dirty::Unknown("unknown"),
            },
            cli_binary_sha256: binary_sha256(cli)?,
            bench_binary_sha256: binary_sha256(&bench)?,
            workload_id,
            recorded_at_utc: py_isoformat_utc_z(&SystemTime::now().into()),
        })
    }

    pub(crate) fn markdown(&self, out: &mut String) {
        let _ = writeln!(out, "| Git commit | {} |", self.git_commit);
        let _ = writeln!(out, "| Git dirty | {} |", env!("ARCHWAY_BENCH_GIT_DIRTY"));
        let _ = writeln!(out, "| CLI SHA-256 | {} |", self.cli_binary_sha256);
        let _ = writeln!(out, "| Bench SHA-256 | {} |", self.bench_binary_sha256);
        let _ = writeln!(out, "| Workload ID | {} |", self.workload_id);
        let _ = writeln!(out, "| Recorded at UTC | {} |", self.recorded_at_utc);
    }
}
