use super::{DB, production_sha};
use crate::fixtures::err;
use std::fs;
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
pub(super) const RSS_METHOD: &str = "Linux /proc/<pid>/status VmHWM sampled";
#[cfg(target_os = "macos")]
pub(super) const RSS_METHOD: &str = "macOS Python os.wait4 ru_maxrss";

// std::process::Child does not expose wait4's rusage. Forward the kill request
// to the child's parent so the same wait4 observes both its signal and RSS.
#[cfg(target_os = "macos")]
const WAIT4: &str = r#"
import os, signal, sys
pid = os.fork()
if pid == 0:
    os.dup2(os.open(os.devnull, os.O_WRONLY), 2)
    os.execv(sys.argv[1], sys.argv[1:])
signal.signal(signal.SIGUSR1, lambda *_: os.kill(pid, signal.SIGKILL))
_, status, usage = os.wait4(pid, 0)
print(f"[{status},{usage.ru_maxrss}]", file=sys.stderr)
"#;

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        #[cfg(target_os = "macos")]
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            // The wrapper and CLI are the only members of this new process group.
            let _ = signal("-9", &format!("-{}", self.0.id()));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(target_os = "macos")]
fn signal(sig: &str, target: &str) -> Result<(), String> {
    if Command::new("/bin/kill")
        .args([sig, target])
        .env_clear()
        .status()
        .map_err(err)?
        .success()
    {
        Ok(())
    } else {
        Err("could not kill CLI".into())
    }
}

fn bytes(dir: &Path) -> std::io::Result<u64> {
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
    binary: PathBuf,
    pub(super) peak_rss: u64,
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
            peak_disk: 0,
        })
    }

    pub(super) fn run(
        &mut self,
        root: &Path,
        args: &[&str],
        gate: Option<&mpsc::Receiver<()>>,
    ) -> Result<(ExitStatus, String), String> {
        let mut stdout = tempfile::tempfile_in(root).map_err(err)?;
        #[cfg(target_os = "linux")]
        let mut command = Command::new(&self.binary);
        #[cfg(target_os = "macos")]
        let mut usage = tempfile::tempfile_in(root).map_err(err)?;
        #[cfg(target_os = "macos")]
        let mut command = {
            use std::os::unix::process::CommandExt;
            let mut c = Command::new("/usr/bin/python3");
            c.args(["-I", "-B", "-c", WAIT4])
                .arg(&self.binary)
                .process_group(0);
            c
        };
        command
            .env_clear()
            .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
            .current_dir(root)
            .args(args)
            .stdin(Stdio::null())
            .stdout(stdout.try_clone().map_err(err)?)
            .stderr(Stdio::null());
        #[cfg(target_os = "macos")]
        command.stderr(usage.try_clone().map_err(err)?);
        let start = Instant::now();
        let mut child = ChildGuard(
            command
                .spawn()
                .map_err(|e| format!("cannot start archway-data: {e}"))?,
        );
        let work = root.join("work");
        let db = root.join(DB);
        let mut before = None;
        let status = loop {
            #[cfg(target_os = "linux")]
            if let Some(rss) = crate::shopify_100k::linux_vmhwm(child.0.id()) {
                self.peak_rss = self.peak_rss.max(rss);
            }
            self.peak_disk = self.peak_disk.max(bytes(&work).map_err(err)?);
            if let Some(status) = child.0.try_wait().map_err(err)? {
                break status;
            }
            if start.elapsed() > Duration::from_secs(120) {
                return Err(format!("archway-data {} timed out", args[0]));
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
                #[cfg(target_os = "linux")]
                child.0.kill().map_err(err)?;
                #[cfg(target_os = "macos")]
                signal("-USR1", &child.0.id().to_string())?;
            }
            std::thread::sleep(Duration::from_millis(3));
        };
        #[cfg(target_os = "macos")]
        let status = {
            use std::os::unix::process::ExitStatusExt;
            if !status.success() {
                return Err(format!("macOS wait4 monitor failed ({status})"));
            }
            usage.rewind().map_err(err)?;
            let (raw, rss): (i32, u64) = serde_json::from_reader(usage).map_err(err)?;
            self.peak_rss = self.peak_rss.max(rss);
            ExitStatus::from_raw(raw)
        };
        if gate.is_some() {
            use std::os::unix::process::ExitStatusExt;
            if status.signal() != Some(9) || before.as_ref() != Some(&production_sha(&db)?) {
                return Err(format!(
                    "SIGKILL or production preservation failed ({status})"
                ));
            }
        }
        stdout.rewind().map_err(err)?;
        let mut text = String::new();
        stdout.read_to_string(&mut text).map_err(err)?;
        Ok((status, text))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
