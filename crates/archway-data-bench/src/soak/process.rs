use super::{DB, production_sha};
use crate::fixtures::err;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!("The soak benchmark requires Linux or macOS for SIGKILL and RSS monitoring");

pub(super) const RSS_METHOD: &str = if cfg!(target_os = "linux") {
    "Linux /proc/<pid>/status VmHWM sampled"
} else {
    "macOS ps -o rss= sampled"
};

const CHILD_TIMEOUT: Duration = Duration::from_secs(if cfg!(debug_assertions) { 240 } else { 120 });

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn stderr_tail(mut file: fs::File) -> std::io::Result<String> {
    const LIMIT: u64 = 4096;
    let offset = file.metadata()?.len().saturating_sub(LIMIT);
    file.seek(SeekFrom::Start(offset))?;
    let mut tail = Vec::new();
    file.take(LIMIT).read_to_end(&mut tail)?;
    Ok(String::from_utf8_lossy(&tail).into_owned())
}

pub(super) fn bytes(dir: &Path) -> std::io::Result<u64> {
    let mut total = 0;
    let entries = match fs::read_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        other => other?,
    };
    for entry in entries {
        let entry = entry?;
        let meta = match entry.metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            other => other?,
        };
        if meta.is_dir() {
            total += bytes(&entry.path())?;
        } else if meta.is_file() {
            total += meta.len();
        }
    }
    Ok(total)
}

pub(super) struct Cli {
    pub(super) binary: PathBuf,
    pub(super) peak_rss: u64,
    pub(super) cycle_rss: u64,
    pub(super) peak_disk: u64,
}

impl Cli {
    pub(super) fn new(binary: Option<PathBuf>) -> Result<Self, String> {
        let binary = match binary {
            Some(p) => p,
            None => std::env::current_exe()
                .map_err(err)?
                .with_file_name("archway-data"),
        };
        let binary = binary.canonicalize().map_err(|e| {
            format!(
                "archway-data missing at {} ({e}). Build archway-data-cli or pass --binary PATH",
                binary.display()
            )
        })?;
        Ok(Self {
            binary,
            peak_rss: 0,
            cycle_rss: 0,
            peak_disk: 0,
        })
    }

    pub(super) fn run(
        &mut self,
        root: &Path,
        args: &[&str],
        gate: Option<&mpsc::Receiver<()>>,
    ) -> Result<(ExitStatus, String, String), String> {
        let mut stdout = tempfile::tempfile_in(root).map_err(err)?;
        let stderr = tempfile::tempfile_in(root).map_err(err)?;
        let mut command = Command::new(&self.binary);
        command
            .env_clear()
            .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
            .current_dir(root)
            .args(args)
            .stdin(Stdio::null())
            .stdout(stdout.try_clone().map_err(err)?)
            .stderr(stderr.try_clone().map_err(err)?);
        let start = Instant::now();
        let mut child = ChildGuard(
            command
                .spawn()
                .map_err(|e| format!("cannot start archway-data: {e}"))?,
        );
        let work = root.join("work");
        let db = root.join(DB);
        let mut before = None;
        #[cfg(target_os = "macos")]
        let mut next_sample = start;
        let status = loop {
            #[cfg(target_os = "linux")]
            if let Some(rss) = crate::shopify_100k::linux_vmhwm(child.0.id()) {
                self.cycle_rss = self.cycle_rss.max(rss);
            }
            // Avoid spawning ps on every pagination barrier poll.
            #[cfg(target_os = "macos")]
            if Instant::now() >= next_sample {
                if let Some(rss) = crate::shopify_100k::ps_rss(child.0.id()) {
                    self.cycle_rss = self.cycle_rss.max(rss);
                }
                next_sample = Instant::now() + Duration::from_millis(25);
            }
            self.peak_disk = self.peak_disk.max(bytes(&work).map_err(err)?);
            if let Some(status) = child.0.try_wait().map_err(err)? {
                break status;
            }
            if start.elapsed() > CHILD_TIMEOUT {
                drop(child);
                return Err(format!(
                    "archway-data {} timed out: {}",
                    args[0],
                    stderr_tail(stderr).map_err(err)?
                ));
            }
            if gate.is_some_and(|g| g.try_recv().is_ok()) {
                let sha = production_sha(&db)?;
                let stage = db.with_file_name("shopify.resume.duckdb");
                let wal = stage.with_extension("duckdb.wal");
                if !stage.is_file()
                    || !(wal.metadata().is_ok_and(|m| m.len() > 0)
                        || production_sha(&stage)? != sha)
                {
                    return Err("no staged writes at pagination barrier".into());
                }
                before = Some(sha);
                child.0.kill().map_err(err)?;
            }
            std::thread::sleep(Duration::from_millis(3));
        };
        self.peak_rss = self.peak_rss.max(self.cycle_rss);
        let stderr = stderr_tail(stderr).map_err(err)?;
        #[cfg(unix)]
        if gate.is_some() {
            use std::os::unix::process::ExitStatusExt;
            if status.signal() != Some(9) || before.as_ref() != Some(&production_sha(&db)?) {
                return Err(format!(
                    "SIGKILL or production preservation failed ({status}): {stderr}"
                ));
            }
        }
        stdout.rewind().map_err(err)?;
        let mut text = String::new();
        stdout
            .read_to_string(&mut text)
            .map_err(|e| format!("cannot read archway-data stdout ({status}): {e}: {stderr}"))?;
        Ok((status, text, stderr))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failing_child_preserves_only_the_last_4_kib_of_stderr() {
        let root = tempfile::tempdir().unwrap();
        let mut cli = Cli::new(Some("/bin/sh".into())).unwrap();
        let (status, stdout, stderr) = cli
            .run(
                root.path(),
                &["-c", "printf 'prefix%8192sdiagnostic' '' >&2; exit 42"],
                None,
            )
            .unwrap();
        assert_eq!(status.code(), Some(42));
        assert!(stdout.is_empty());
        assert_eq!(stderr.len(), 4096);
        assert!(stderr.ends_with("diagnostic"));
    }

    #[test]
    fn guard_kills_and_reaps_on_unwind() {
        let mut pid = None;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let guard = ChildGuard(
                Command::new("/bin/sleep")
                    .env_clear()
                    .arg("60")
                    .spawn()
                    .unwrap(),
            );
            pid = Some(guard.0.id());
            panic!("interrupted");
        }));
        assert!(result.is_err());
        let status = Command::new("/bin/kill")
            .args(["-0", &pid.unwrap().to_string()])
            .env_clear()
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(!status.success());
    }
}
