use crate::fixtures::err;
use archway_data_core::pyfmt::{py_isoformat_utc_z, sha256_hex};
use serde::Serialize;
use std::fmt::Write;
use std::path::Path;
use std::process::Command;
use std::time::SystemTime;

fn binary_sha256(path: &Path) -> Result<String, String> {
    let file =
        std::fs::File::open(path).map_err(|e| format!("cannot hash {}: {e}", path.display()))?;
    #[cfg(target_os = "linux")]
    let mut command = Command::new("/usr/bin/sha256sum");
    #[cfg(target_os = "macos")]
    let mut command = Command::new("/usr/bin/shasum");
    #[cfg(target_os = "macos")]
    command.args(["-a", "256"]);
    match command.env_clear().stdin(file).output() {
        Ok(output) if output.status.success() => {
            let text = std::str::from_utf8(&output.stdout).map_err(err)?;
            if let Some(hash) = text.split_whitespace().next()
                && hash.len() == 64
                && hash.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Ok(hash.into());
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(sha256_hex(&std::fs::read(path).map_err(err)?));
        }
        _ => {}
    }
    Err(format!("cannot hash {}", path.display()))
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
